// SPDX-License-Identifier: AGPL-3.0-or-later
//! Where a release's rollout state lives, and how a check-in reads and writes it.
//!
//! Theory of operation: the pure rules are `tributary_kernel::decide`. They need this node's
//! record and a few totals about all other nodes, not the other nodes' records. So the state is a
//! small header (phase, per-shard tallies, the table of nodes that hold a concurrency slot) and
//! `SHARDS` shard objects holding the node records, chosen by a hash of the node id. A check-in
//! reads the header and one shard, decides, and writes at most the header and that shard, each as
//! a compare-and-swap on a create-only versioned object, so any replica can take over and a lost
//! race is re-decided.
//!
//! Invariants: the header's slot table is the only place the concurrency limit is checked, and a
//! grant is written there before the node's record, so a crash between the two can only leak a
//! slot until the grant would have expired, never exceed the limit. Tallies are written absolute
//! (a shard's counts replace its entry), so a repeated or repaired write cannot double count; a
//! shard whose tally the header does not yet show is repaired by the next check-in of any of its
//! nodes. Records of another config version are stale and read as empty, so a new release starts
//! clean without deleting anything.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tributary_kernel::{decide, shard_of, slot_until, NodeView, Totals};
use tributary_proto::fleet::prv::{
    NodeRollout, NodeStep, RolloutHeader, RolloutPhase, RolloutShard, RolloutState, ShardCounts,
    TaskHint,
};
use tributary_proto::fleet::v1::RolloutPolicy;

use crate::catalog::{rollout_key, rollout_shard_key};
use crate::leader::LeaderError;
use crate::{Store, StoreError};

/// Shards per rollout: at a million nodes a shard holds about four thousand records.
pub(crate) const SHARDS: u32 = 256;

const WRITE_ATTEMPTS: usize = 5;

/// Versions kept of each header and shard. Only the newest is ever read; the rest would make
/// every read list ever more objects.
const KEPT: u64 = 4;

/// What a check-in decided.
pub(crate) struct Outcome {
    /// The slot granted to the node, if any.
    pub(crate) hint: Option<TaskHint>,
    /// The node has reached a completed rollout's target: it needs no further check-in work.
    pub(crate) settled: bool,
}

/// The rollout state of every group, in the control store.
pub(crate) struct Rollouts {
    store: Store,
    writers: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

fn totals_of(c: &ShardCounts) -> Totals {
    Totals {
        known: c.known,
        applied: c.applied,
        failed: c.failed,
        canary_known: c.canary_known,
        canary_applied: c.canary_applied,
        busy: 0,
    }
}

/// `counts` with `before` taken out and `after` put in.
fn adjust(
    counts: &ShardCounts,
    before: Option<&NodeRollout>,
    after: Option<&NodeRollout>,
) -> ShardCounts {
    let mut t = totals_of(counts);
    let tally = |n: Option<&NodeRollout>| {
        let mut t = Totals::default();
        if let Some(n) = n {
            t.add(n);
        }
        t
    };
    let (out, put) = (tally(before), tally(after));
    let sub = |a: u64, b: u64, c: u64| a.saturating_sub(b) + c;
    t.known = sub(t.known, out.known, put.known);
    t.applied = sub(t.applied, out.applied, put.applied);
    t.failed = sub(t.failed, out.failed, put.failed);
    t.canary_known = sub(t.canary_known, out.canary_known, put.canary_known);
    t.canary_applied = sub(t.canary_applied, out.canary_applied, put.canary_applied);
    ShardCounts {
        known: t.known,
        applied: t.applied,
        failed: t.failed,
        canary_known: t.canary_known,
        canary_applied: t.canary_applied,
    }
}

/// A header for a release that has just begun.
fn new_header(group: &str, etag: &str, policy: &RolloutPolicy, now_ms: u64) -> RolloutHeader {
    let state = tributary_kernel::start_rollout(group, etag, policy, now_ms);
    RolloutHeader {
        release: state.release,
        version: state.version,
        phase: state.phase,
        phase_started: state.phase_started,
        shards: SHARDS,
        ..Default::default()
    }
}

fn is_new_grant(before: Option<&NodeRollout>, after: Option<&NodeRollout>) -> bool {
    let granted = |n: Option<&NodeRollout>| {
        n.filter(|n| n.status == NodeStep::NodeStepGranted as i32)
            .map(|n| n.grant_id.clone())
    };
    granted(after).is_some() && granted(before) != granted(after)
}

impl Rollouts {
    pub(crate) fn new(store: Store) -> Self {
        Self {
            store,
            writers: Mutex::new(HashMap::new()),
        }
    }

    fn writer(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut writers = self
            .writers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        writers.entry(key.to_owned()).or_default().clone()
    }

    /// The header of a group's rollout, if one has started.
    pub(crate) async fn header(&self, group: &str) -> Result<Option<RolloutHeader>, StoreError> {
        Ok(self
            .store
            .latest::<RolloutHeader>(&rollout_key(group))
            .await?
            .map(|(_, h)| h))
    }

    /// When the grant `grant_id` of `node_id` expires, if it is still outstanding for `etag`.
    pub(crate) async fn grant_expiry(
        &self,
        group: &str,
        etag: &str,
        node_id: &str,
        grant_id: &str,
        now_ms: u64,
    ) -> Result<Option<prost_types::Timestamp>, StoreError> {
        let Some(header) = self.header(group).await?.filter(|h| h.version == etag) else {
            return Ok(None);
        };
        let shard = shard_of(node_id, header.shards);
        let Some((_, shard)) = self
            .store
            .latest::<RolloutShard>(&rollout_shard_key(group, shard))
            .await?
            .filter(|(_, s)| s.version == etag)
        else {
            return Ok(None);
        };
        // The rules' own redeem check, on a one-node state.
        let state = RolloutState {
            nodes: shard.nodes.clone(),
            ..Default::default()
        };
        Ok(
            tributary_kernel::grant_valid(&state, node_id, grant_id, now_ms)
                .then(|| shard.nodes.get(node_id).and_then(|n| n.grant_expires))
                .flatten(),
        )
    }

    /// One node's check-in: decides and, when the state changed, writes it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn check_in(
        &self,
        group: &str,
        etag: &str,
        policy: &RolloutPolicy,
        node: &NodeView<'_>,
        now_ms: u64,
        grant_ttl: Duration,
    ) -> Result<Outcome, LeaderError> {
        let hkey = rollout_key(group);
        // Deciding is read-only and runs unlocked; a change is made under this replica's one
        // writer for the group (the decision is redone after taking it).
        let writer = self.writer(&hkey);
        let mut one_writer = None;
        for _ in 0..WRITE_ATTEMPTS {
            let (hver, header, fresh) = match self.store.latest::<RolloutHeader>(&hkey).await? {
                Some((v, h)) if h.version == etag => (v, h, false),
                Some((v, _)) => (v, new_header(group, etag, policy, now_ms), true),
                None => (0, new_header(group, etag, policy, now_ms), true),
            };
            let shard_no = shard_of(node.id, header.shards);
            let skey = rollout_shard_key(group, shard_no);
            let (sver, shard) = match self.store.latest::<RolloutShard>(&skey).await? {
                Some((v, s)) if s.version == etag => (v, s),
                Some((v, _)) => (
                    v,
                    RolloutShard {
                        version: etag.to_owned(),
                        ..Default::default()
                    },
                ),
                None => (
                    0,
                    RolloutShard {
                        version: etag.to_owned(),
                        ..Default::default()
                    },
                ),
            };
            let before = shard.nodes.get(node.id).cloned();
            let own_counts = shard.counts.unwrap_or_default();

            // Totals of the other nodes: other shards from the header, this shard from itself.
            let mut others = Totals::default();
            for (k, c) in &header.counts {
                if *k != shard_no {
                    let c = totals_of(c);
                    others.known += c.known;
                    others.applied += c.applied;
                    others.failed += c.failed;
                    others.canary_known += c.canary_known;
                    others.canary_applied += c.canary_applied;
                }
            }
            let rest = adjust(&own_counts, before.as_ref(), None);
            let rest = totals_of(&rest);
            others.known += rest.known;
            others.applied += rest.applied;
            others.failed += rest.failed;
            others.canary_known += rest.canary_known;
            others.canary_applied += rest.canary_applied;
            others.busy = header
                .slots
                .iter()
                .filter(|(id, until)| id.as_str() != node.id && **until > now_ms)
                .count() as u64;

            let mut phase = RolloutState {
                release: header.release.clone(),
                version: header.version.clone(),
                phase: header.phase,
                phase_started: header.phase_started,
                ..Default::default()
            };
            let mut entry = before.clone();
            let hint = decide(
                &mut phase,
                &mut entry,
                &others,
                policy,
                node,
                now_ms,
                grant_ttl,
                || ulid::Ulid::new().to_string(),
            );

            let mut new_header = header.clone();
            new_header.phase = phase.phase;
            new_header.phase_started = phase.phase_started;
            new_header
                .slots
                .retain(|id, until| id != node.id && *until > now_ms);
            if let Some(until) = entry.as_ref().and_then(|e| slot_until(e, policy)) {
                if until > now_ms {
                    new_header.slots.insert(node.id.to_owned(), until);
                }
            }
            let new_counts = adjust(&own_counts, before.as_ref(), entry.as_ref());
            new_header.counts.insert(shard_no, new_counts);
            let mut new_shard = shard.clone();
            if let Some(e) = &entry {
                new_shard.nodes.insert(node.id.to_owned(), e.clone());
            }
            new_shard.counts = Some(new_counts);

            let shard_changed = entry != before || new_shard.counts != shard.counts;
            let header_changed = fresh || new_header != header;
            let settled = entry
                .as_ref()
                .is_some_and(|e| e.status == NodeStep::NodeStepApplied as i32)
                && phase.phase == RolloutPhase::RolloutPhaseComplete as i32;
            if !shard_changed && !header_changed {
                return Ok(Outcome { hint, settled });
            }
            if one_writer.is_none() {
                one_writer = Some(writer.lock().await);
                continue;
            }
            // A grant takes its slot in the header first; everything else records the node first.
            let grant_first = is_new_grant(before.as_ref(), entry.as_ref());
            let wrote = if grant_first {
                self.put_header(&hkey, hver, header_changed, &new_header)
                    .await
                    .and(self.put_shard(&skey, sver, shard_changed, &new_shard).await)
            } else {
                self.put_shard(&skey, sver, shard_changed, &new_shard)
                    .await
                    .and(
                        self.put_header(&hkey, hver, header_changed, &new_header)
                            .await,
                    )
            };
            match wrote {
                Ok(()) => return Ok(Outcome { hint, settled }),
                Err(StoreError::Conflict { .. }) => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(LeaderError::Contended(hkey))
    }

    async fn put_header(
        &self,
        key: &str,
        version: u64,
        changed: bool,
        h: &RolloutHeader,
    ) -> Result<(), StoreError> {
        if changed {
            let next = self.store.append(key, version, h).await?;
            self.trim(key, next).await;
        }
        Ok(())
    }

    async fn put_shard(
        &self,
        key: &str,
        version: u64,
        changed: bool,
        s: &RolloutShard,
    ) -> Result<(), StoreError> {
        if changed {
            let next = self.store.append(key, version, s).await?;
            self.trim(key, next).await;
        }
        Ok(())
    }

    /// Drops old versions; a failure only leaves them for the next write to remove.
    async fn trim(&self, key: &str, newest: u64) {
        if let Err(e) = self
            .store
            .trim_before(key, newest.saturating_sub(KEPT))
            .await
        {
            tracing::warn!(key, error = %e, "could not trim old rollout versions");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use proptest::prelude::{any, prop_assert_eq, prop_oneof, Just};
    use proptest::{collection::vec, proptest};
    use tributary_kernel::{check_in, start_rollout, NodeAttributes};
    use tributary_proto::fleet::prv::{ApplyResult, ApplyStatus, ConfigState};
    use tributary_proto::fleet::v1::{rollout_policy::Strategy, Canary, HealthGate, Rolling};

    use super::*;

    const TTL: Duration = Duration::from_secs(30);
    const T0: u64 = 1_000_000;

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
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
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
                        .check_in("tenants/t/groups/edge", "etag", &pol, &view, now, TTL)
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
                    &pol,
                    &view(&id, &attrs, &state),
                    T0,
                    TTL,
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
        for k in 0..SHARDS {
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
    async fn a_slot_taken_by_a_grant_whose_record_was_never_written_frees_when_the_grant_would_expire(
    ) {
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
                &pol,
                &view("node-c", &attrs, &state),
                T0,
                TTL,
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
                &pol,
                &view("node-d", &attrs, &state),
                T0 + 1,
                TTL,
            )
            .await
            .unwrap();
        assert!(held.hint.is_none(), "the phantom still holds the only slot");
        let freed = rollouts
            .check_in(
                group,
                "etag",
                &pol,
                &view("node-d", &attrs, &state),
                T0 + 30_000,
                TTL,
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
                &pol,
                &view("node-a", &attrs, &state),
                T0,
                TTL,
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
                &pol,
                &view("node-a", &attrs, &state),
                T0 + 1,
                TTL,
            )
            .await
            .unwrap();
        let header = rollouts.header(group).await.unwrap().unwrap();
        assert_eq!(header.counts.values().map(|c| c.known).sum::<u64>(), 1);
    }
}
