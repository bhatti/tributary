// SPDX-License-Identifier: AGPL-3.0-or-later

use std::sync::{Arc, Mutex};

use object_store::memory::InMemory;
use proptest::prelude::{any, prop_assert_eq, prop_oneof, Just};
use proptest::{collection::vec, proptest};
use tributary_kernel::{check_in, start_rollout, NodeAttributes};
use tributary_proto::fleet::prv::{ApplyResult, ApplyStatus, ConfigState};
use tributary_proto::fleet::v1::{rollout_policy::Strategy, Canary, HealthGate, Rolling};

use super::*;

const TTL: Duration = Duration::from_secs(30);
const T0: u64 = 1_000_000;
/// A small fleet: the smallest shard count.
const FLEET: usize = 300;

fn policy(canary: bool, max_concurrent: u32) -> RolloutPolicy {
    let then = Rolling {
        max_unavailable_percent: 100,
        max_concurrent,
        pause_between_batches: None,
    };
    RolloutPolicy {
        strategy: Some(if canary {
            Strategy::Canary(Canary {
                cohort_selector: None,
                percent: 40,
                bake_time: Some(prost_types::Duration {
                    seconds: 5,
                    nanos: 0,
                }),
                then: Some(then),
            })
        } else {
            Strategy::Rolling(then)
        }),
        health_gate: Some(HealthGate {
            max_failed_percent: 50,
            min_healthy_time: Some(prost_types::Duration {
                seconds: 2,
                nanos: 0,
            }),
        }),
        ..Default::default()
    }
}

fn report(running: &str, failed: bool) -> ConfigState {
    ConfigState {
        running_sha256: running.into(),
        last_apply: failed.then(|| ApplyResult {
            version: "v2".into(),
            status: ApplyStatus::ApplyStatusRolledBack as i32,
            detail: "bad".into(),
            time: None,
        }),
        ..Default::default()
    }
}

/// One check-in: (node index, already on v2, last apply failed, milliseconds that passed).
fn steps() -> impl proptest::strategy::Strategy<Value = Vec<(usize, bool, bool, u64)>> {
    vec(
        (
            0usize..12,
            any::<bool>(),
            prop_oneof![Just(false), Just(false), Just(true)],
            0u64..20_000,
        ),
        1..60,
    )
}

proptest! {
    // Oracle: the single-object scheduler, which the sharded layout must agree with on every
    // grant and on the phase after every check-in.
    #[test]
    fn sharded_state_decides_exactly_as_one_object_does(
        steps in steps(), canary in any::<bool>(), max_concurrent in 1u32..4,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        rt.block_on(async {
            let pol = policy(canary, max_concurrent);
            let rollouts = Rollouts::new(Store::new(Arc::new(InMemory::new()), "tenants/t"));
            let mut single = start_rollout("edge", "etag", &pol, T0);
            let attrs = NodeAttributes::default();
            let mut now = T0;
            for (n, on_v2, failed, dt) in steps {
                now += dt;
                let id = format!("node-{n}");
                let state = report(if on_v2 { "v2" } else { "v1" }, failed && !on_v2);
                let view = NodeView { id: &id, attributes: &attrs, state: &state, desired_sha256: "v2" };
                let want = check_in(&mut single, &pol, &view, now, TTL, || "G".into());
                let got = rollouts
                    .check_in("tenants/t/groups/edge", "etag", 1, &pol, &view, now, TTL, FLEET)
                    .await
                    .unwrap();
                prop_assert_eq!(got.hint.is_some(), want.is_some(), "grant for {} at {}", id, now);
                let header = rollouts.header("tenants/t/groups/edge").await.unwrap().unwrap();
                prop_assert_eq!(header.phase, single.phase, "phase after {} at {}", id, now);
            }
            Ok(())
        })?;
    }
}

fn view<'a>(id: &'a str, attrs: &'a NodeAttributes, state: &'a ConfigState) -> NodeView<'a> {
    NodeView {
        id,
        attributes: attrs,
        state,
        desired_sha256: "v2",
    }
}

#[tokio::test]
async fn the_header_stays_small_and_a_check_in_writes_only_its_own_shard() {
    let store = Store::new(Arc::new(InMemory::new()), "tenants/t");
    let rollouts = Rollouts::new(store.clone());
    let pol = policy(false, 1000);
    let attrs = NodeAttributes::default();
    let state = report("v1", false);
    for n in 0..300 {
        let id = format!("node-{n}");
        rollouts
            .check_in(
                "tenants/t/groups/edge",
                "etag",
                1,
                &pol,
                &view(&id, &attrs, &state),
                T0,
                TTL,
                FLEET,
            )
            .await
            .unwrap();
    }
    let header = rollouts
        .header("tenants/t/groups/edge")
        .await
        .unwrap()
        .unwrap();
    // 300 nodes over the shards: every record is in a shard, none in the header.
    let known: u64 = header.counts.values().map(|c| c.known).sum();
    assert_eq!(known, 300);
    // The header does not grow with the fleet: tallies are per shard and slots per holder.
    use prost::Message as _;
    assert!(
        header.encoded_len() < 16_000,
        "{} bytes",
        header.encoded_len()
    );
    let mut in_shards = 0;
    for k in 0..MIN_SHARDS {
        if let Some((_, s)) = store
            .latest::<RolloutShard>(&rollout_shard_key("tenants/t/groups/edge", k))
            .await
            .unwrap()
        {
            in_shards += s.nodes.len();
            assert_eq!(
                s.counts.unwrap().known,
                s.nodes.len() as u64,
                "tally agrees with records"
            );
        }
    }
    assert_eq!(in_shards, 300);
}

#[tokio::test]
async fn a_slot_taken_by_a_grant_whose_record_was_never_written_frees_when_the_grant_would_expire()
{
    // The crash window: the header holds node a's slot but its record was never written.
    let store = Store::new(Arc::new(InMemory::new()), "tenants/t");
    let rollouts = Rollouts::new(store.clone());
    let pol = policy(false, 1);
    let attrs = NodeAttributes::default();
    let state = report("v1", false);
    let group = "tenants/t/groups/edge";
    // Start the release with node c, which is granted nothing yet is known (limit 1, c takes it).
    let c = rollouts
        .check_in(
            group,
            "etag",
            1,
            &pol,
            &view("node-c", &attrs, &state),
            T0,
            TTL,
            FLEET,
        )
        .await
        .unwrap();
    assert!(c.hint.is_some());
    // Replace c's slot by a phantom holder, as a crash after the header write would leave.
    let (v, mut header) = store
        .latest::<RolloutHeader>(&rollout_key(group))
        .await
        .unwrap()
        .unwrap();
    header.slots.clear();
    header.slots.insert("phantom".into(), T0 + 30_000);
    store.append(&rollout_key(group), v, &header).await.unwrap();
    let held = rollouts
        .check_in(
            group,
            "etag",
            1,
            &pol,
            &view("node-d", &attrs, &state),
            T0 + 1,
            TTL,
            FLEET,
        )
        .await
        .unwrap();
    assert!(held.hint.is_none(), "the phantom still holds the only slot");
    let freed = rollouts
        .check_in(
            group,
            "etag",
            1,
            &pol,
            &view("node-d", &attrs, &state),
            T0 + 30_000,
            TTL,
            FLEET,
        )
        .await
        .unwrap();
    assert!(
        freed.hint.is_some(),
        "the slot frees when the grant would have expired"
    );
}

#[tokio::test]
async fn a_tally_the_header_does_not_show_is_repaired_by_the_next_check_in_of_that_shard() {
    let store = Store::new(Arc::new(InMemory::new()), "tenants/t");
    let rollouts = Rollouts::new(store.clone());
    let pol = policy(false, 1000);
    let attrs = NodeAttributes::default();
    let state = report("v1", false);
    let group = "tenants/t/groups/edge";
    rollouts
        .check_in(
            group,
            "etag",
            1,
            &pol,
            &view("node-a", &attrs, &state),
            T0,
            TTL,
            FLEET,
        )
        .await
        .unwrap();
    // The crash window the other way: the shard says 1 known but the header lost its tally.
    let (v, mut header) = store
        .latest::<RolloutHeader>(&rollout_key(group))
        .await
        .unwrap()
        .unwrap();
    header.counts.clear();
    store.append(&rollout_key(group), v, &header).await.unwrap();
    rollouts
        .check_in(
            group,
            "etag",
            1,
            &pol,
            &view("node-a", &attrs, &state),
            T0 + 1,
            TTL,
            FLEET,
        )
        .await
        .unwrap();
    let header = rollouts.header(group).await.unwrap().unwrap();
    assert_eq!(header.counts.values().map(|c| c.known).sum::<u64>(), 1);
}
/// What a reader of the rollout state has seen: the versions only grow, and so does the number
/// of nodes a shard records.
#[derive(Default)]
struct Seen {
    header: u64,
    shards: HashMap<u32, (u64, usize)>,
}

impl Seen {
    async fn observe(&mut self, store: &Store, group: &str) {
        if let Some(v) = store.newest_version(&rollout_key(group)).await.unwrap() {
            assert!(
                v >= self.header,
                "header went from {} back to {v}",
                self.header
            );
            self.header = v;
        }
        for k in 0..MIN_SHARDS {
            let Some((v, s)) = store
                .latest::<RolloutShard>(&rollout_shard_key(group, k))
                .await
                .unwrap()
            else {
                continue;
            };
            let (last_v, last_n) = self.shards.get(&k).copied().unwrap_or_default();
            assert!(
                v >= last_v,
                "shard {k} went from version {last_v} back to {v}"
            );
            assert!(
                s.nodes.len() >= last_n,
                "shard {k} lost nodes: {last_n} then {}",
                s.nodes.len()
            );
            self.shards.insert(k, (v, s.nodes.len()));
        }
    }
}

proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(6))]

    /// Replicas check nodes in concurrently, each one reloaded (a fresh `Rollouts` over the
    /// same store, as after a restart) every few nodes, while a reader polls the stored state.
    /// The reader never sees a version or a shard's node count go down, and when the writers
    /// finish every node is recorded exactly once.
    #[test]
    fn interleaved_saves_and_reloads_never_publish_an_older_state(
        replicas in 2usize..5, per_replica in 3usize..20, reload_every in 1usize..6,
    ) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .unwrap();
        let total = runtime.block_on(async move {
            let group = "tenants/t/groups/edge";
            let store = Store::new(Arc::new(InMemory::new()), "tenants/t");
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let reader = {
                let (store, done) = (store.clone(), done.clone());
                tokio::spawn(async move {
                    let mut seen = Seen::default();
                    while !done.load(std::sync::atomic::Ordering::SeqCst) {
                        seen.observe(&store, group).await;
                        tokio::task::yield_now().await;
                    }
                    seen.observe(&store, group).await;
                })
            };
            let writers: Vec<_> = (0..replicas)
                .map(|r| {
                    let store = store.clone();
                    tokio::spawn(async move {
                        let pol = policy(false, 1000);
                        let attrs = NodeAttributes::default();
                        let state = report("v1", false);
                        let mut rollouts = Rollouts::new(store.clone());
                        for i in 0..per_replica {
                            if i % reload_every == 0 {
                                rollouts = Rollouts::new(store.clone());
                            }
                            let id = format!("node-{r}-{i}");
                            // A contended check-in is retried, as the agent's next heartbeat does.
                            loop {
                                match rollouts
                                    .check_in(group, "etag", 1, &pol, &view(&id, &attrs, &state), T0, TTL, FLEET)
                                    .await
                                {
                                    Ok(_) => break,
                                    Err(LeaderError::Contended(_)) => tokio::task::yield_now().await,
                                    Err(e) => panic!("check-in failed: {e}"),
                                }
                            }
                        }
                    })
                })
                .collect();
            for w in writers {
                w.await.unwrap();
            }
            done.store(true, std::sync::atomic::Ordering::SeqCst);
            reader.await.unwrap();
            let mut recorded = 0;
            for k in 0..MIN_SHARDS {
                if let Some((_, s)) = store
                    .latest::<RolloutShard>(&rollout_shard_key(group, k))
                    .await
                    .unwrap()
                {
                    recorded += s.nodes.len();
                }
            }
            recorded
        });
        prop_assert_eq!(total, replicas * per_replica);
    }
}

/// (fleet size, shards): the oracle is the rule written out, not the function.
#[test]
fn the_shard_count_follows_the_fleet_in_powers_of_two() {
    let table = [
        (0, 256),
        (1, 256),
        (10_000, 256),
        (128_000, 256),
        (128_001, 512),
        (256_000, 512),
        (256_001, 1024),
        (500_000, 1024),
        (1_000_000, 2048),
        (2_000_000, 4096),
        (4_096_000, 8192),
        (4_096_001, 8192),
        (1_000_000_000, 8192),
    ];
    for (fleet, shards) in table {
        assert_eq!(shards_for(fleet), shards, "fleet {fleet}");
    }
}

proptest! {
    #[test]
    fn the_shard_count_is_a_power_of_two_within_the_clamp_and_never_shrinks_with_the_fleet(
        a in 0usize..10_000_000, b in 0usize..10_000_000,
    ) {
        let (small, large) = (a.min(b), a.max(b));
        let (s, l) = (shards_for(small), shards_for(large));
        for n in [s, l] {
            prop_assert_eq!(n.count_ones(), 1);
            proptest::prop_assert!((MIN_SHARDS..=MAX_SHARDS).contains(&n));
        }
        proptest::prop_assert!(s <= l);
    }
}

#[tokio::test]
async fn a_rollout_keeps_the_shard_count_it_started_with_when_the_fleet_grows() {
    let rollouts = Rollouts::new(Store::new(Arc::new(InMemory::new()), "tenants/t"));
    let pol = policy(false, 1000);
    let attrs = NodeAttributes::default();
    let state = report("v1", false);
    let group = "tenants/t/groups/edge";
    let start = |id: &str, etag: &str, revision: u64, fleet: usize| {
        let rollouts = &rollouts;
        let (pol, attrs, state) = (pol.clone(), attrs.clone(), state.clone());
        let (id, etag) = (id.to_owned(), etag.to_owned());
        async move {
            rollouts
                .check_in(
                    group,
                    &etag,
                    revision,
                    &pol,
                    &view(&id, &attrs, &state),
                    T0,
                    TTL,
                    fleet,
                )
                .await
                .unwrap();
        }
    };
    start("node-a", "etag", 1, 10_000).await;
    assert_eq!(rollouts.header(group).await.unwrap().unwrap().shards, 256);
    // The fleet grew sixty-fold; the running rollout still places nodes by its own count.
    start("node-b", "etag", 1, 600_000).await;
    let header = rollouts.header(group).await.unwrap().unwrap();
    assert_eq!(header.shards, 256);
    assert!(header.counts.keys().all(|k| *k < 256));
    // A new release is a new rollout and is sized to the fleet as it is then.
    start("node-a", "etag2", 2, 600_000).await;
    assert_eq!(rollouts.header(group).await.unwrap().unwrap().shards, 2048);
}

#[tokio::test]
async fn a_replica_that_has_seen_no_nodes_sizes_a_new_rollout_as_the_last_one_was() {
    let store = Store::new(Arc::new(InMemory::new()), "tenants/t");
    let (a, b) = (Rollouts::new(store.clone()), Rollouts::new(store.clone()));
    let (pol, attrs, state) = (
        policy(false, 1000),
        NodeAttributes::default(),
        report("v1", false),
    );
    let group = "tenants/t/groups/edge";
    // Replica A knows a fleet of 500,000 nodes and starts the first rollout.
    a.check_in(
        group,
        "etag1",
        1,
        &pol,
        &view("node-a", &attrs, &state),
        T0,
        TTL,
        500_000,
    )
    .await
    .unwrap();
    let sized = a.header(group).await.unwrap().unwrap().shards;
    assert_eq!(sized, 1024);
    // Replica B has just started: its node table is empty, and it starts the next rollout.
    b.check_in(
        group,
        "etag2",
        2,
        &pol,
        &view("node-b", &attrs, &state),
        T0 + 1,
        TTL,
        0,
    )
    .await
    .unwrap();
    let header = b.header(group).await.unwrap().unwrap();
    assert_eq!((header.version.as_str(), header.shards), ("etag2", sized));
}

#[tokio::test]
async fn a_check_in_from_an_older_catalog_never_resets_a_newer_rollout() {
    let store = Store::new(Arc::new(InMemory::new()), "tenants/t");
    // Replica A holds revision 2 of the group; replica B has not seen it and holds revision 1.
    let (a, b) = (Rollouts::new(store.clone()), Rollouts::new(store.clone()));
    let (pol, attrs, state) = (
        policy(false, 1),
        NodeAttributes::default(),
        report("v1", false),
    );
    let group = "tenants/t/groups/edge";
    let granted = a
        .check_in(
            group,
            "etag2",
            2,
            &pol,
            &view("node-a", &attrs, &state),
            T0,
            TTL,
            FLEET,
        )
        .await
        .unwrap();
    assert!(granted.hint.is_some(), "node-a takes the only slot");
    let before = store.newest_version(&rollout_key(group)).await.unwrap();
    let header_before = a.header(group).await.unwrap().unwrap();
    // The stale replica answers a node: nothing is granted and nothing is written.
    let stale = b
        .check_in(
            group,
            "etag1",
            1,
            &pol,
            &view("node-b", &attrs, &state),
            T0 + 1,
            TTL,
            FLEET,
        )
        .await
        .unwrap();
    assert!(stale.hint.is_none() && !stale.settled);
    assert_eq!(
        store.newest_version(&rollout_key(group)).await.unwrap(),
        before
    );
    assert_eq!(a.header(group).await.unwrap().unwrap(), header_before);
    // The slot limit holds: the only slot is still node-a's, and node-b waits on the current one.
    let waits = a
        .check_in(
            group,
            "etag2",
            2,
            &pol,
            &view("node-b", &attrs, &state),
            T0 + 2,
            TTL,
            FLEET,
        )
        .await
        .unwrap();
    assert!(waits.hint.is_none());
    let header = a.header(group).await.unwrap().unwrap();
    assert_eq!(header.version, "etag2");
    assert_eq!(header.slots.keys().collect::<Vec<_>>(), vec!["node-a"]);
}

/// Holds writes at a gate: each one announces itself and waits for a permit.
#[derive(Debug)]
struct Gate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

/// A store that counts the bytes `get` handed out (what a check-in has to decode), logs every
/// write attempt, can hold writes at a gate, and can refuse every write to paths containing a
/// given part.
#[derive(Debug, Default)]
struct Metered {
    inner: InMemory,
    read: Arc<std::sync::atomic::AtomicU64>,
    refuse: Mutex<Option<String>>,
    attempts: Mutex<Vec<String>>,
    gate: Mutex<Option<Arc<Gate>>>,
    /// Writes that have started and not yet finished, and the most there ever were at once.
    in_flight: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
}

/// Counts one write as in flight while it is held.
struct InFlight<'a>(&'a Metered);

impl<'a> InFlight<'a> {
    fn enter(store: &'a Metered) -> Self {
        use std::sync::atomic::Ordering::SeqCst;
        let now = store.in_flight.fetch_add(1, SeqCst) + 1;
        store.peak.fetch_max(now, SeqCst);
        Self(store)
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl std::fmt::Display for Metered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Metered")
    }
}

#[tonic::async_trait]
impl object_store::ObjectStore for Metered {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.attempts.lock().unwrap().push(location.to_string());
        let _in_flight = InFlight::enter(self);
        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.acquire().await.unwrap().forget();
        }
        let refused = self
            .refuse
            .lock()
            .unwrap()
            .as_deref()
            .is_some_and(|part| location.as_ref().contains(part));
        if refused {
            return Err(object_store::Error::Generic {
                store: "Metered",
                source: "write refused".into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let got = self.inner.get_opts(location, options).await?;
        self.read
            .fetch_add(got.meta.size, std::sync::atomic::Ordering::SeqCst);
        Ok(got)
    }

    async fn get_ranges(
        &self,
        location: &object_store::path::Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[tokio::test]
async fn no_node_is_recorded_before_the_shard_count_of_a_new_rollout_is_stored() {
    // Replicas that size a new rollout differently race to write its header; a record placed
    // by the loser's count would sit in a shard the winner's count never looks at.
    let metered = Arc::new(Metered::default());
    *metered.refuse.lock().unwrap() = Some("rollouts/".into());
    let store = Store::new(metered.clone(), "tenants/t");
    let rollouts = Rollouts::new(store.clone());
    // A node already on the target takes no grant, so only the new rollout orders the writes.
    let (attrs, state) = (NodeAttributes::default(), report("v2", false));
    let group = "tenants/t/groups/edge";
    let failed = rollouts
        .check_in(
            group,
            "etag",
            1,
            &policy(false, 1000),
            &view("node-a", &attrs, &state),
            T0,
            TTL,
            FLEET,
        )
        .await;
    assert!(failed.is_err());
    let shard_key = rollout_shard_key(group, shard_of("node-a", MIN_SHARDS));
    assert!(store.newest_version(&shard_key).await.unwrap().is_none());
}

/// A rollout over `fleet` nodes that all have a record, then the bytes one cold check-in of a
/// node it has not seen reads from the store (the header and the node's shard).
async fn bytes_read_by_a_cold_check_in(fleet: usize) -> u64 {
    let metered = Arc::new(Metered::default());
    let read = metered.read.clone();
    let store = Store::new(metered, "tenants/t");
    let rollouts = Rollouts::new(store.clone());
    let (pol, attrs, state) = (
        policy(false, 1000),
        NodeAttributes::default(),
        report("v1", false),
    );
    let group = "tenants/t/groups/edge";
    // The first check-in starts the rollout and so fixes the shard count.
    rollouts
        .check_in(
            group,
            "etag",
            1,
            &pol,
            &view("node-0", &attrs, &state),
            T0,
            TTL,
            fleet,
        )
        .await
        .unwrap();
    let (hver, mut header) = store
        .latest::<RolloutHeader>(&rollout_key(group))
        .await
        .unwrap()
        .unwrap();
    // Every other node of the fleet is recorded in its shard, as after a cold start.
    let mut shards: HashMap<u32, RolloutShard> = HashMap::new();
    for n in 1..fleet {
        let id = format!("node-{n}");
        let shard = shards
            .entry(shard_of(&id, header.shards))
            .or_insert_with(|| RolloutShard {
                version: "etag".into(),
                ..Default::default()
            });
        shard.nodes.insert(
            id,
            NodeRollout {
                status: NodeStep::NodeStepPending as i32,
                ..Default::default()
            },
        );
    }
    for (k, mut shard) in shards {
        let counts = ShardCounts {
            known: shard.nodes.len() as u64,
            ..Default::default()
        };
        shard.counts = Some(counts);
        header.counts.insert(k, counts);
        let key = rollout_shard_key(group, k);
        let at = store.newest_version(&key).await.unwrap().unwrap_or(0);
        store.append(&key, at, &shard).await.unwrap();
    }
    store
        .append(&rollout_key(group), hver, &header)
        .await
        .unwrap();
    read.store(0, std::sync::atomic::Ordering::SeqCst);
    rollouts
        .check_in(
            group,
            "etag",
            1,
            &pol,
            &view("cold-node", &attrs, &state),
            T0,
            TTL,
            fleet,
        )
        .await
        .unwrap();
    read.load(std::sync::atomic::Ordering::SeqCst)
}

#[tokio::test]
async fn the_bytes_a_cold_check_in_decodes_grow_far_slower_than_the_fleet() {
    let small = bytes_read_by_a_cold_check_in(10_000).await;
    let large = bytes_read_by_a_cold_check_in(500_000).await;
    // The fleet is fifty times larger. A header tally per shard and a record per node make
    // the cost grow with the square root of the fleet at best (about 7x); a fixed 256
    // shards made it grow with the fleet (about 13x at these sizes).
    eprintln!("cold check-in reads: 10k nodes {small} bytes, 500k nodes {large} bytes");
    assert!(large <= small * 8, "{small} bytes at 10k, {large} at 500k");
}

const EDGE: &str = "tenants/t/groups/edge";

/// A check-in of `id` that waits for the writer, as the leader would queue it.
fn owned((id, running, failed, now): (&str, &str, bool, u64), pol: &RolloutPolicy) -> Owned {
    let (attrs, state) = (NodeAttributes::default(), report(running, failed));
    Owned::of(&Req {
        etag: "etag",
        revision: 1,
        policy: pol,
        node: view(id, &attrs, &state),
        now_ms: now,
        grant_ttl: TTL,
        fleet: FLEET,
    })
}

/// What a reader sees of the stored rollout: the header and the records of its own version,
/// with the grant ids (random ulids) blanked.
async fn effective(
    store: &Store,
) -> Option<(RolloutHeader, std::collections::BTreeMap<u32, RolloutShard>)> {
    let (_, header) = store
        .latest::<RolloutHeader>(&rollout_key(EDGE))
        .await
        .unwrap()?;
    let mut shards = std::collections::BTreeMap::new();
    for k in 0..header.shards {
        if let Some((_, mut s)) = store
            .latest::<RolloutShard>(&rollout_shard_key(EDGE, k))
            .await
            .unwrap()
            .filter(|(_, s)| is_current(s, &header))
        {
            s.nodes.values_mut().for_each(|n| n.grant_id.clear());
            shards.insert(k, s);
        }
    }
    Some((header, shards))
}

fn fresh_store() -> Store {
    Store::new(Arc::new(InMemory::new()), "tenants/t")
}

proptest! {
    // Oracle: the single-object scheduler, which decides each check-in in turn; the batches
    // must give the same grant to every check-in and the same phase after every batch, and
    // leave what the same check-ins made one at a time leave.
    #[test]
    fn batches_decide_and_store_exactly_as_the_same_check_ins_one_at_a_time(
        steps in steps(), canary in any::<bool>(), max_concurrent in 1u32..4, chunk in 1usize..9,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        rt.block_on(async {
            let pol = policy(canary, max_concurrent);
            let (batched_store, single_store) = (fresh_store(), fresh_store());
            let (batched, single) = (Rollouts::new(batched_store.clone()), Rollouts::new(single_store.clone()));
            let mut now = T0;
            let mut timed = Vec::new();
            for (n, on_v2, failed, dt) in steps {
                now += dt;
                timed.push(owned((&format!("node-{n}"), if on_v2 { "v2" } else { "v1" }, failed && !on_v2, now), &pol));
            }
            let mut oracle = start_rollout("edge", "etag", &pol, T0);
            let (mut grants, mut phases) = (Vec::new(), Vec::new());
            for r in &timed {
                let q = r.req();
                grants.push(check_in(&mut oracle, &pol, &q.node, r.now_ms, TTL, || "G".into()).is_some());
                phases.push(oracle.phase);
            }
            let mut at = 0;
            let mut batched_settled = Vec::new();
            for batch in timed.chunks(chunk) {
                let got = batched.commit(EDGE, batch).await.unwrap();
                for (i, o) in got.iter().enumerate() {
                    prop_assert_eq!(o.hint.is_some(), grants[at + i], "grant for check-in {}", at + i);
                    batched_settled.push(o.settled);
                }
                at += batch.len();
                let header = batched.header(EDGE).await.unwrap().unwrap();
                prop_assert_eq!(header.phase, phases[at - 1], "phase after {} check-ins", at);
            }
            let mut single_settled = Vec::new();
            for r in &timed {
                let got = single.commit(EDGE, std::slice::from_ref(r)).await.unwrap();
                single_settled.push(got[0].settled);
            }
            prop_assert_eq!(batched_settled, single_settled);
            prop_assert_eq!(effective(&batched_store).await, effective(&single_store).await);
            Ok(())
        })?;
    }
}

#[tokio::test]
async fn a_batch_writes_each_touched_shard_once_and_the_header_once() {
    let metered = Arc::new(Metered::default());
    let rollouts = Rollouts::new(Store::new(metered.clone(), "tenants/t"));
    let pol = policy(false, 1000);
    // More first contacts than shards, so some shards take several nodes.
    let ids: Vec<String> = (0..600).map(|n| format!("node-{n}")).collect();
    let batch: Vec<Owned> = ids
        .iter()
        .map(|id| owned((id, "v2", false, T0), &pol))
        .collect();
    rollouts.commit(EDGE, &batch).await.unwrap();
    let touched: std::collections::BTreeSet<u32> =
        ids.iter().map(|id| shard_of(id, MIN_SHARDS)).collect();
    assert!(touched.len() < ids.len(), "the batch shares shards");
    let mut want: Vec<String> = touched
        .iter()
        .map(|k| format!("tenants/t/{}/{:020}.pb", rollout_shard_key(EDGE, *k), 1))
        .collect();
    want.push(format!("tenants/t/{}/{:020}.pb", rollout_key(EDGE), 1));
    want.sort();
    let mut wrote = metered.attempts.lock().unwrap().clone();
    wrote.sort();
    assert_eq!(wrote, want);
    // Every node is recorded, in the shard its id hashes to.
    let (header, shards) = effective(&rollouts.store).await.unwrap();
    assert_eq!(header.counts.values().map(|c| c.known).sum::<u64>(), 600);
    assert_eq!(shards.values().map(|s| s.nodes.len()).sum::<usize>(), 600);
}

/// Spawns a check-in of an already-current node (it takes no grant; only its record is written).
fn spawn_check_in(
    rollouts: &Arc<Rollouts>,
    id: String,
) -> tokio::task::JoinHandle<Result<Outcome, LeaderError>> {
    let rollouts = rollouts.clone();
    tokio::spawn(async move {
        let (pol, attrs, state) = (
            policy(false, 1000),
            NodeAttributes::default(),
            report("v2", false),
        );
        rollouts
            .check_in(
                EDGE,
                "etag",
                1,
                &pol,
                &view(&id, &attrs, &state),
                T0,
                TTL,
                FLEET,
            )
            .await
    })
}

/// Waits until `count` check-ins wait for the writer and `done` of `tasks` have returned.
async fn wait_until_queued<T>(
    rollouts: &Rollouts,
    count: usize,
    tasks: &[tokio::task::JoinHandle<T>],
    done: usize,
) {
    let key = rollout_key(EDGE);
    for _ in 0..1_000_000 {
        let queued = rollouts.group(&key).queue.lock().unwrap().len();
        if queued == count && tasks.iter().filter(|t| t.is_finished()).count() == done {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the check-ins never queued");
}

#[tokio::test]
async fn a_failed_batch_write_reaches_every_waiter_and_stores_nothing() {
    let metered = Arc::new(Metered::default());
    let gate = Arc::new(Gate::default());
    *metered.gate.lock().unwrap() = Some(gate.clone());
    // The header of a new rollout is written first and is refused.
    *metered.refuse.lock().unwrap() = Some("rollouts/".into());
    let rollouts = Arc::new(Rollouts::new(Store::new(metered.clone(), "tenants/t")));
    let first = spawn_check_in(&rollouts, "node-0".into());
    gate.entered.notified().await;
    // The first batch is in flight; these wait for the writer and become the second batch.
    let waiting: Vec<_> = (1..=20)
        .map(|n| spawn_check_in(&rollouts, format!("node-{n}")))
        .collect();
    wait_until_queued(&rollouts, 20, &waiting, 0).await;
    gate.release.add_permits(1_000);
    let mut shared = Vec::new();
    for task in std::iter::once(first).chain(waiting) {
        let Some(LeaderError::SharedStore(e)) = task.await.unwrap().err() else {
            panic!("every check-in is answered with the store's error");
        };
        shared.push(e);
    }
    // Two writes were tried (one per batch), and the second batch's 20 share one error.
    assert_eq!(metered.attempts.lock().unwrap().len(), 2);
    assert!(shared[1..].iter().all(|e| Arc::ptr_eq(e, &shared[1])));
    // Nothing is half-visible: no header, no shard.
    use futures::TryStreamExt;
    let stored: Vec<_> = object_store::ObjectStore::list(&metered.inner, None)
        .try_collect()
        .await
        .unwrap();
    assert!(stored.is_empty(), "{stored:?}");
}

#[tokio::test]
async fn a_full_queue_sheds_the_next_check_in_with_a_hint_and_counts_it() {
    use metrics_exporter_prometheus::PrometheusBuilder;
    const SHED: usize = 16;
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let metered = Arc::new(Metered::default());
    let gate = Arc::new(Gate::default());
    *metered.gate.lock().unwrap() = Some(gate.clone());
    let rollouts = Arc::new(Rollouts::new(Store::new(metered.clone(), "tenants/t")));
    let series = "tributary_rollout_checkins_shed_total{reason=\"queue_full\"}";
    assert!(handle.render().contains(&format!("{series} 0")));
    let first = spawn_check_in(&rollouts, "node-0".into());
    gate.entered.notified().await;
    let rest: Vec<_> = (1..=MAX_QUEUED + SHED)
        .map(|n| spawn_check_in(&rollouts, format!("node-{n}")))
        .collect();
    wait_until_queued(&rollouts, MAX_QUEUED, &rest, SHED).await;
    gate.release.add_permits(1_000_000);
    assert!(first.await.unwrap().is_ok());
    let (mut shed, mut recorded) = (0, 0);
    for task in rest {
        match task.await.unwrap() {
            Ok(_) => recorded += 1,
            Err(LeaderError::Throttled { retry_after }) => {
                assert_eq!(retry_after, SHED_RETRY_AFTER);
                shed += 1;
            }
            Err(e) => panic!("unexpected {e}"),
        }
    }
    assert_eq!((shed, recorded), (SHED, MAX_QUEUED));
    assert!(handle.render().contains(&format!("{series} {SHED}")));
    // What was not shed is recorded, none twice: the one in flight and the queued ones.
    let header = rollouts.header(EDGE).await.unwrap().unwrap();
    assert_eq!(
        header.counts.values().map(|c| c.known).sum::<u64>(),
        1 + MAX_QUEUED as u64
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_slot_limit_holds_when_check_ins_race_on_two_replicas() {
    // Trimming is real: versions past the newest four go once they are older than the safety age,
    // and the clock does not move here, so a writer that stalls while others publish more than
    // four versions finds the versions it expects still there and is refused, not lost.
    let (clock, _now) = crate::log::testing::wall_clock();
    let store = Store::new(Arc::new(Metered::default()), "tenants/t").with_clock(clock);
    let replicas = [
        Arc::new(Rollouts::new(store.clone())),
        Arc::new(Rollouts::new(store.clone())),
    ];
    let pol = Arc::new(policy(false, 3));
    let tasks: Vec<_> = (0..400)
        .map(|n| {
            let (rollouts, pol) = (replicas[n % 2].clone(), pol.clone());
            tokio::spawn(async move {
                let (attrs, state) = (NodeAttributes::default(), report("v1", false));
                let id = format!("node-{n}");
                loop {
                    match rollouts
                        .check_in(
                            EDGE,
                            "etag",
                            1,
                            &pol,
                            &view(&id, &attrs, &state),
                            T0,
                            TTL,
                            FLEET,
                        )
                        .await
                    {
                        Ok(o) => return o.hint.is_some(),
                        Err(LeaderError::Contended(_)) => tokio::task::yield_now().await,
                        Err(e) => panic!("check-in failed: {e}"),
                    }
                }
            })
        })
        .collect();
    let mut granted = 0;
    for t in tasks {
        granted += usize::from(t.await.unwrap());
    }
    assert_eq!(granted, 3, "exactly the limit is granted, in one instant");
    let (header, shards) = effective(&store).await.unwrap();
    assert_eq!(header.slots.len(), 3);
    let held = shards
        .values()
        .flat_map(|s| s.nodes.values())
        .filter(|n| n.status == NodeStep::NodeStepGranted as i32)
        .count();
    assert_eq!(held, 3);
    assert_eq!(header.counts.values().map(|c| c.known).sum::<u64>(), 400);
}

#[tokio::test]
async fn check_ins_whose_writer_was_cancelled_mid_batch_are_written_by_the_next_one() {
    let metered = Arc::new(Metered::default());
    let gate = Arc::new(Gate::default());
    *metered.gate.lock().unwrap() = Some(gate.clone());
    let rollouts = Arc::new(Rollouts::new(Store::new(metered.clone(), "tenants/t")));
    let first = spawn_check_in(&rollouts, "node-0".into());
    gate.entered.notified().await;
    let waiting: Vec<_> = (1..=10)
        .map(|n| spawn_check_in(&rollouts, format!("node-{n}")))
        .collect();
    wait_until_queued(&rollouts, 10, &waiting, 0).await;
    // The first batch (header, then shard) completes; the first waiter then takes the writer,
    // drains the other nine with its own, and stops at its first write.
    gate.release.add_permits(2);
    assert!(first.await.unwrap().is_ok());
    // The second batch has no header change to order first, so its shards are all attempted.
    let writes: std::collections::BTreeSet<u32> = (1..=10)
        .map(|n| shard_of(&format!("node-{n}"), MIN_SHARDS))
        .collect();
    let attempts = || metered.attempts.lock().unwrap().len();
    for _ in 0..1_000_000 {
        if attempts() == 2 + writes.len() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(attempts(), 2 + writes.len(), "the second batch is writing");
    waiting[0].abort();
    gate.release.add_permits(1_000);
    let mut recorded = 1;
    let mut tasks = waiting.into_iter();
    assert!(tasks
        .next()
        .unwrap()
        .await
        .err()
        .is_some_and(|e| e.is_cancelled()));
    for task in tasks {
        assert!(
            task.await.unwrap().is_ok(),
            "an orphaned check-in is queued again"
        );
        recorded += 1;
    }
    let header = rollouts.header(EDGE).await.unwrap().unwrap();
    assert_eq!(
        header.counts.values().map(|c| c.known).sum::<u64>(),
        recorded
    );
}

/// Node ids of one shard of the smallest shard count, then one id of another.
fn ids_of_one_shard_and_another() -> (String, String, String) {
    let id = |n: usize| format!("node-{n}");
    let target = shard_of(&id(0), MIN_SHARDS);
    let same = (1..)
        .map(id)
        .find(|i| shard_of(i, MIN_SHARDS) == target)
        .unwrap();
    let other = (1..)
        .map(id)
        .find(|i| shard_of(i, MIN_SHARDS) != target)
        .unwrap();
    (id(0), same, other)
}

#[tokio::test]
async fn records_of_an_earlier_run_of_the_same_config_are_not_those_of_the_current_run() {
    // The same config can roll out twice with another in between (an etag is a digest of the
    // content). A shard the middle rollout never wrote still holds the first run's records, and
    // its version label matches again; only the rollout's own revision tells them apart.
    let store = fresh_store();
    let rollouts = Rollouts::new(store.clone());
    let (pol, attrs, state) = (
        policy(false, 1000),
        NodeAttributes::default(),
        report("v2", false),
    );
    let (q, r, p) = ids_of_one_shard_and_another();
    let check = |etag: &'static str, revision: u64, id: &str| {
        let (rollouts, pol, attrs, state, id) = (&rollouts, &pol, &attrs, &state, id.to_owned());
        async move {
            rollouts
                .check_in(
                    EDGE,
                    etag,
                    revision,
                    pol,
                    &view(&id, attrs, state),
                    T0,
                    TTL,
                    FLEET,
                )
                .await
                .unwrap()
        }
    };
    check("a", 1, &q).await;
    check("a", 1, &r).await;
    // The second rollout touches another shard only.
    check("b", 2, &p).await;
    // The first config rolls out again.
    check("a", 3, &q).await;
    let header = rollouts.header(EDGE).await.unwrap().unwrap();
    assert_eq!((header.version.as_str(), header.revision), ("a", 3));
    assert_eq!(
        header.counts.values().map(|c| c.known).sum::<u64>(),
        1,
        "only the node that has checked in during this rollout is counted"
    );
    let (_, shards) = effective(&store).await.unwrap();
    let recorded: Vec<&String> = shards.values().flat_map(|s| s.nodes.keys()).collect();
    assert_eq!(recorded, [&q], "the first run's record of {r} is gone");
}

#[tokio::test]
async fn a_batch_never_has_more_than_the_write_concurrency_in_flight() {
    let metered = Arc::new(Metered::default());
    let gate = Arc::new(Gate::default());
    *metered.gate.lock().unwrap() = Some(gate.clone());
    let rollouts = Arc::new(Rollouts::new(Store::new(metered.clone(), "tenants/t")));
    let pol = policy(false, 1000);
    let batch: Vec<Owned> = (0..600)
        .map(|n| owned((&format!("node-{n}"), "v2", false, T0), &pol))
        .collect();
    let touched: std::collections::BTreeSet<u32> = (0..600)
        .map(|n| shard_of(&format!("node-{n}"), MIN_SHARDS))
        .collect();
    assert!(touched.len() > 2 * WRITE_CONCURRENCY);
    let writer = {
        let rollouts = rollouts.clone();
        tokio::spawn(async move { rollouts.commit(EDGE, &batch).await.map(|o| o.len()) })
    };
    // The header of a new rollout goes first, alone.
    gate.entered.notified().await;
    gate.release.add_permits(1);
    let attempts = || metered.attempts.lock().unwrap().len();
    let wait_for = |n: usize| async move {
        for _ in 0..1_000_000 {
            if attempts() == n {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("{} writes started, not {n}", attempts());
    };
    wait_for(1 + WRITE_CONCURRENCY).await;
    // The rest wait until one of the 32 finishes.
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
    assert_eq!(attempts(), 1 + WRITE_CONCURRENCY);
    gate.release.add_permits(1_000_000);
    assert_eq!(writer.await.unwrap().unwrap(), 600);
    assert_eq!(attempts(), 1 + touched.len());
    assert_eq!(
        metered.peak.load(std::sync::atomic::Ordering::SeqCst),
        WRITE_CONCURRENCY
    );
}

#[tokio::test(start_paused = true)]
async fn a_commit_whose_slow_calls_add_up_past_the_deadline_fails_as_a_timeout() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let slow = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let store = Store::new(slow.clone(), "tenants/t");
    let rollouts = Rollouts::new(store.clone());
    let pol = policy(false, 1000);
    let (a, same, other) = ids_of_one_shard_and_another();
    rollouts
        .commit(
            EDGE,
            &[
                owned((&a, "v2", false, T0), &pol),
                owned((&other, "v2", false, T0), &pol),
            ],
        )
        .await
        .unwrap();
    // Each read is under the call timeout; the header and two shards are three of them.
    let each = crate::log::STORE_CALL_TIMEOUT - Duration::from_secs(1);
    assert!(each * 3 > COMMIT_DEADLINE && each * 2 < COMMIT_DEADLINE);
    slow.config_mut(|c| c.wait_get_per_call = each);
    let started = tokio::time::Instant::now();
    let failed = rollouts
        .commit(
            EDGE,
            &[
                owned((&same, "v2", false, T0), &pol),
                owned((&other, "v2", false, T0), &pol),
            ],
        )
        .await;
    assert!(matches!(failed, Err(StoreError::DeadlineExceeded { .. })));
    assert_eq!(started.elapsed(), COMMIT_DEADLINE);
}

#[test]
fn a_failed_commit_is_counted_under_one_of_the_closed_reasons() {
    let key = || "k".to_owned();
    let backend = StoreError::Backend {
        key: key(),
        source: object_store::Error::Generic {
            store: "t",
            source: "x".into(),
        },
    };
    let reasons: Vec<&str> = [
        StoreError::Conflict {
            key: key(),
            version: 1,
        },
        backend,
        StoreError::DeadlineExceeded { key: key() },
    ]
    .iter()
    .map(failure_reason)
    .collect();
    assert_eq!(reasons, ["conflict", "store_error", "timeout"]);
}

#[tokio::test]
async fn commits_are_measured_and_failures_counted_by_reason() {
    use metrics_exporter_prometheus::PrometheusBuilder;
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let metered = Arc::new(Metered::default());
    let rollouts = Arc::new(Rollouts::new(Store::new(metered.clone(), "tenants/t")));
    let failures = |reason: &str| format!("{COMMIT_FAILURES}{{reason=\"{reason}\"}}");
    let rendered = handle.render();
    for reason in ["conflict", "store_error", "timeout"] {
        assert!(
            rendered.contains(&format!("{} 0", failures(reason))),
            "{rendered}"
        );
    }
    assert!(rendered.contains(&format!("{QUEUE_DEPTH} 0")));
    spawn_check_in(&rollouts, "node-0".into())
        .await
        .unwrap()
        .unwrap();
    let rendered = handle.render();
    assert!(
        rendered.contains(&format!("{COMMIT_DURATION}_count 1")),
        "{rendered}"
    );
    assert!(rendered.contains(&format!("{QUEUE_DEPTH} 1")), "{rendered}");
    assert!(rendered.contains(&format!("{} 0", failures("store_error"))));
    *metered.refuse.lock().unwrap() = Some("rollouts/".into());
    assert!(spawn_check_in(&rollouts, "node-1".into())
        .await
        .unwrap()
        .is_err());
    let rendered = handle.render();
    assert!(
        rendered.contains(&format!("{} 1", failures("store_error"))),
        "{rendered}"
    );
    assert!(
        rendered.contains(&format!("{COMMIT_DURATION}_count 2")),
        "{rendered}"
    );
}
