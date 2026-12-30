// SPDX-License-Identifier: AGPL-3.0-or-later
//! Leader side of fleet sync: answers Hello, Heartbeat and TaskRequest from the shared state in
//! the object store.
//!
//! Theory of operation: the leader keeps no durable state of its own. Groups, config fragment
//! versions and rollout states are objects in the store, so any replica can answer any agent.
//! Per heartbeat it (1) checks the agent's hello hash (unknown hash means the leader lost the
//! Hello, so it asks again), (2) composes the node's config from the groups that select it and
//! hashes it, (3) runs the pure scheduler (`tributary_kernel::check_in`) on the rollout state of
//! the node's primary group (the lowest group name that selects it) and writes the state back
//! with a create-only put, retrying when another replica wrote first, and (4) answers with a
//! [`TaskHint`](tributary_proto::fleet::prv::TaskHint) only if the scheduler granted a slot. Only
//! the replica holding the scheduler lease hands out hints. A task body is built on the separate
//! [`Leader::task`] call, which re-checks the grant.
//!
//! Cost note: composing reads the groups and fragment versions on every heartbeat; a cache keyed
//! by the store's newest versions belongs to the performance pass.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prost::Message;
use tributary_kernel::{check_in, grant_valid, matches, start_rollout, NodeAttributes, NodeView};
use tributary_proto::config::v1::Capability;
use tributary_proto::fleet::prv::{
    task, ConfigOffer, ConfigState, Heartbeat, HeartbeatReply, Hello, RolloutState, Task, TaskKind,
    TaskRequest,
};
use tributary_proto::fleet::v1::Group;

use tributary_proto::fleet::prv::{DesiredConfig, KnownNode, TaskHint, TaskOutcome, TaskResult};

use crate::catalog::ensure_resolved;
use crate::identity;
use crate::jobs;
use crate::pacer::Pacer;
use crate::rollouts::Rollouts;
use crate::snapshot::{Catalog, DesiredError, Snapshot};
use crate::{sha256_hex, Store, StoreError};

/// Writers retry this often after losing a create-only race before giving up.
const WRITE_ATTEMPTS: usize = 5;
/// How long a successful credential check is trusted before the store is read again.
const AUTH_CACHE_MS: u64 = 15_000;
/// Heartbeat interval for an agent that must send its Hello again (short, so it recovers fast).
const HELLO_RETRY: Duration = Duration::from_secs(2);

/// Tunables of a leader replica.
#[derive(Debug, Clone)]
pub struct LeaderOptions {
    /// How long a task hint stays valid before the slot is freed.
    pub grant_ttl: Duration,
    /// Interval agents are told to use between heartbeats when the replica is idle.
    pub heartbeat: Duration,
    /// Longest interval agents are told under load.
    pub max_heartbeat: Duration,
    /// Utilization at which the replica sheds heartbeats; 0 means the default (1.5).
    pub shed_utilization: f64,
}

/// Why a leader call failed.
#[derive(Debug, thiserror::Error)]
pub enum LeaderError {
    /// The object store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The node's config could not be composed (conflict, unknown fragment, invalid result).
    #[error("cannot compose config for node '{node}': {reason}")]
    Compose {
        /// Node id.
        node: String,
        /// Why composition failed.
        reason: String,
    },
    /// A message could not be decoded.
    #[error("invalid message: {0}")]
    Invalid(String),
    /// The task id is not an outstanding grant for this node.
    #[error("task '{task}' is not granted to node '{node}'")]
    NotGranted {
        /// Node id.
        node: String,
        /// Task id.
        task: String,
    },
    /// The replica is overloaded and shed this heartbeat without deciding it; nothing changed.
    #[error("control plane is busy; retry in {retry_after:?}")]
    Throttled {
        /// The earliest the node should try again.
        retry_after: Duration,
    },
    /// The scheduler state kept changing under concurrent writers.
    #[error("rollout state for '{0}' is contended; try again on the next heartbeat")]
    Contended(String),
}

/// A credential check that succeeded: secret digest, labels, time checked (ms).
type AuthEntry = (String, BTreeMap<String, String>, u64);

/// What composition needs to know about a node: the proto `KnownNode` (hello, trusted labels,
/// facts), kept in memory per node and re-sent by the node when lost.
type Ctx = KnownNode;

/// Reads of the always-present hello of a `KnownNode` built by the leader.
trait KnownExt {
    fn hello(&self) -> &Hello;
}

impl KnownExt for KnownNode {
    fn hello(&self) -> &Hello {
        static EMPTY: std::sync::OnceLock<Hello> = std::sync::OnceLock::new();
        self.hello
            .as_ref()
            .unwrap_or_else(|| EMPTY.get_or_init(Hello::default))
    }
}

/// Reads of the group of a `DesiredConfig` built by the leader.
trait DesiredExt {
    fn group(&self) -> &Group;
    fn target(&self) -> String;
    fn view_of(&self, reported: &ConfigState, running_version: &str) -> ConfigState;
    fn kind(&self, running_version: &str) -> TaskKind;
}

impl DesiredExt for DesiredConfig {
    fn group(&self) -> &Group {
        static EMPTY: std::sync::OnceLock<Group> = std::sync::OnceLock::new();
        self.group
            .as_ref()
            .unwrap_or_else(|| EMPTY.get_or_init(Group::default))
    }

    /// What the scheduler compares: the config digest, joined with the version when the group
    /// manages software, so one rollout covers both and "up to date" means both match.
    fn target(&self) -> String {
        match &self.software {
            Some(o) => combined(&self.sha256, &o.version),
            None => self.sha256.clone(),
        }
    }

    /// The node's report in the same terms as [`Desired::target`]. A failed apply of this
    /// release (config digest or software version) is attributed to the target so it halts.
    fn view_of(&self, reported: &ConfigState, running_version: &str) -> ConfigState {
        let mut state = reported.clone();
        if let Some(o) = &self.software {
            state.running_sha256 = combined(&reported.running_sha256, running_version);
            if let Some(a) = state.last_apply.as_mut() {
                if a.version == o.version || a.version == self.sha256 {
                    a.version = self.target();
                }
            }
        }
        state
    }

    /// The kind of work the node needs next: software first, then config.
    fn kind(&self, running_version: &str) -> TaskKind {
        match &self.software {
            Some(o) if o.version != running_version => TaskKind::TaskKindSoftwareUpdate,
            Some(_) | None => TaskKind::TaskKindConfigUpdate,
        }
    }
}

/// The first 64 bits of a hex digest (0 when it is not one), a cheap stand-in for the whole.
fn fingerprint(digest: &str) -> u64 {
    digest
        .get(..16)
        .and_then(|h| u64::from_str_radix(h, 16).ok())
        .unwrap_or(0)
}

fn combined(config_sha256: &str, version: &str) -> String {
    sha256_hex(format!("{config_sha256}\n{version}").as_bytes())
}

/// One leader replica.
pub struct Leader {
    store: Store,
    opts: LeaderOptions,
    nodes: Mutex<HashMap<String, KnownNode>>,
    catalog: Catalog,
    pacer: Pacer,
    /// node id to (secret digest, labels, time checked).
    auth: Mutex<HashMap<String, AuthEntry>>,
    /// The rollout state of every group (header and shards).
    rollouts: Rollouts,
}

impl Leader {
    /// A replica over `store`.
    pub fn new(store: Store, opts: LeaderOptions) -> Self {
        Self {
            catalog: Catalog::new(store.clone()),
            rollouts: Rollouts::new(store.clone()),
            pacer: Pacer::new(
                opts.heartbeat,
                opts.max_heartbeat,
                if opts.shed_utilization > 0.0 {
                    opts.shed_utilization
                } else {
                    crate::pacer::DEFAULT_SHED
                },
            ),
            store,
            opts,
            nodes: Mutex::new(HashMap::new()),
            auth: Mutex::new(HashMap::new()),
        }
    }

    /// Enrolls a node with a one-time token; returns the node's secret.
    pub async fn enroll(
        &self,
        token: &str,
        node_id: &str,
        now_ms: u64,
    ) -> Result<String, identity::IdentityError> {
        identity::enroll(&self.store, token, node_id, now_ms).await
    }

    /// Checks a node's credentials and returns its enrolled labels. Successful checks are cached
    /// for [`AUTH_CACHE_MS`], so a revocation takes effect within that time.
    pub async fn authenticate(
        &self,
        node_id: &str,
        secret: &str,
        now_ms: u64,
    ) -> Result<BTreeMap<String, String>, identity::IdentityError> {
        let digest = sha256_hex(secret.as_bytes());
        {
            let cache = self.auth.lock().expect("auth lock");
            if let Some((hash, labels, at)) = cache.get(node_id) {
                if *hash == digest && now_ms < at + AUTH_CACHE_MS {
                    return Ok(labels.clone());
                }
            }
        }
        let record = identity::authenticate(&self.store, node_id, secret).await?;
        let labels: BTreeMap<String, String> = record.labels.into_iter().collect();
        self.auth
            .lock()
            .expect("auth lock")
            .insert(node_id.to_owned(), (digest, labels.clone(), now_ms));
        Ok(labels)
    }

    /// Records a node's Hello (the raw bytes the node sent, so both sides hash the same input)
    /// and returns the hash the node must put in its heartbeats.
    pub fn hello(
        &self,
        raw: &[u8],
        labels: BTreeMap<String, String>,
    ) -> Result<String, LeaderError> {
        let hello = Hello::decode(raw).map_err(|e| LeaderError::Invalid(e.to_string()))?;
        let hash = sha256_hex(raw);
        let mut nodes = self.nodes.lock().expect("nodes lock");
        nodes.insert(
            hello.node_id.clone(),
            KnownNode {
                hash: hash.clone(),
                hello: Some(hello),
                labels,
                facts_version: 0,
                facts: BTreeMap::new(),
                settled_target: 0,
            },
        );
        Ok(hash)
    }

    fn reply(&self, hello_needed: bool, next: Duration) -> HeartbeatReply {
        HeartbeatReply {
            next_heartbeat: Some(prost_types::Duration {
                seconds: next.as_secs() as i64,
                nanos: next.subsec_nanos() as i32,
            }),
            hello_needed,
            tasks: Vec::new(),
        }
    }

    /// Answers a heartbeat: pacing, a Hello request, and at most one task hint. An overloaded
    /// replica sheds it with [`LeaderError::Throttled`] before doing any work; otherwise the
    /// reply's interval stretches with the replica's load (see `pacer`).
    pub async fn heartbeat(
        &self,
        hb: &Heartbeat,
        now_ms: u64,
    ) -> Result<HeartbeatReply, LeaderError> {
        if self.pacer.overloaded(now_ms) {
            metrics::counter!("tributary_fleet_heartbeats_throttled_total").increment(1);
            return Err(LeaderError::Throttled {
                retry_after: self.pacer.interval(now_ms),
            });
        }
        let started = std::time::Instant::now();
        let reply = self.decide(hb, now_ms).await;
        self.pacer.observe(now_ms, started.elapsed());
        let told = self.pacer.interval(now_ms);
        metrics::gauge!("tributary_fleet_heartbeat_interval_seconds").set(told.as_secs_f64());
        reply.map(|mut r| {
            if !r.hello_needed {
                r.next_heartbeat = Some(prost_types::Duration {
                    seconds: told.as_secs() as i64,
                    nanos: told.subsec_nanos() as i32,
                });
            }
            r
        })
    }

    async fn decide(&self, hb: &Heartbeat, now_ms: u64) -> Result<HeartbeatReply, LeaderError> {
        let known = {
            let mut nodes = self.nodes.lock().expect("nodes lock");
            match nodes.get_mut(&hb.node_id) {
                Some(k) if k.hash == hb.hello_hash => {
                    if hb.facts_version == k.facts_version {
                        Some(k.clone())
                    } else if hb.facts.is_empty() && hb.facts_version > 0 {
                        // Facts changed but were not sent (leader lost them): ask for a Hello.
                        None
                    } else {
                        k.facts_version = hb.facts_version;
                        k.facts = hb
                            .facts
                            .iter()
                            .map(|(a, b)| (a.clone(), b.clone()))
                            .collect();
                        Some(k.clone())
                    }
                }
                Some(_) | None => None,
            }
        };
        let Some(ctx) = known else {
            return Ok(self.reply(true, HELLO_RETRY));
        };
        let snapshot = self.catalog.get(now_ms).await?;
        let mut reply = self.reply(false, self.opts.heartbeat);
        reply
            .tasks
            .extend(self.config_hint(&snapshot, &ctx, hb, now_ms).await?);
        reply
            .tasks
            .extend(self.job_hints(&snapshot, &ctx, now_ms).await?);
        Ok(reply)
    }

    /// The config or software rollout slot for this node, if the scheduler grants one.
    async fn config_hint(
        &self,
        snapshot: &Snapshot,
        ctx: &Ctx,
        hb: &Heartbeat,
        now_ms: u64,
    ) -> Result<Option<TaskHint>, LeaderError> {
        let Some(desired) = self.desired(snapshot, ctx).await? else {
            return Ok(None);
        };
        if snapshot.is_paused(&desired.group().name) {
            return Ok(None);
        }
        let running_version = ctx.hello().software_version.as_str();
        let config = desired.view_of(&hb.config.clone().unwrap_or_default(), running_version);
        let target = desired.target();
        let attrs = attributes(ctx);
        let view = NodeView {
            id: &ctx.hello().node_id,
            attributes: &attrs,
            state: &config,
            desired_sha256: &target,
        };
        let fingerprint = fingerprint(&target);
        if fingerprint != 0 && ctx.settled_target == fingerprint && config.running_sha256 == target
        {
            // Reached the target while the rollout was complete and still there: nothing to decide.
            return Ok(None);
        }
        let kind = desired.kind(running_version);
        let policy = desired.group().rollout.clone().unwrap_or_default();
        let outcome = self
            .rollouts
            .check_in(
                &desired.group().name,
                &desired.group().etag,
                &policy,
                &view,
                now_ms,
                self.opts.grant_ttl,
            )
            .await?;
        // The scheduler grants slots; what the slot is used for follows from the node's version.
        let hint = outcome.hint.map(|mut h| {
            h.kind = kind as i32;
            h
        });
        if hint.is_some() {
            ensure_resolved(
                &self.store,
                &desired.sha256,
                &desired.config.clone().unwrap_or_default(),
                desired.fragment_versions.clone(),
            )
            .await?;
        }
        if outcome.settled && config.running_sha256 == target {
            self.remember_settled(view.id, fingerprint);
        }
        Ok(hint)
    }

    /// Notes that a node has reached the target of a completed rollout, so its next heartbeats
    /// can skip the rollout state until the target or the node's report changes.
    fn remember_settled(&self, node_id: &str, fingerprint: u64) {
        if let Ok(mut nodes) = self.nodes.lock() {
            if let Some(k) = nodes.get_mut(node_id) {
                k.settled_target = fingerprint;
            }
        }
    }

    /// Slots for the jobs that select this node.
    async fn job_hints(
        &self,
        snapshot: &Snapshot,
        ctx: &Ctx,
        now_ms: u64,
    ) -> Result<Vec<TaskHint>, LeaderError> {
        let attrs = attributes(ctx);
        let mut hints = Vec::new();
        for op in snapshot.active_jobs(now_ms) {
            let selector = op.selector.clone().unwrap_or_default();
            let selected = matches(&selector, &attrs).map_err(|e| LeaderError::Compose {
                node: ctx.hello().node_id.clone(),
                reason: e.to_string(),
            })?;
            if !selected {
                continue;
            }
            let id = jobs::id_of(&op.name).to_owned();
            let key = jobs::state_key(&id);
            let policy = jobs::policy(op);
            let running = ConfigState::default();
            let view = NodeView {
                id: &ctx.hello().node_id,
                attributes: &attrs,
                state: &running,
                desired_sha256: &id,
            };
            let Some((kind, _)) = op.spec.as_ref().and_then(jobs::node_task) else {
                continue;
            };
            let mut done = false;
            for _ in 0..WRITE_ATTEMPTS {
                let (version, mut state, fresh) =
                    match self.store.latest::<RolloutState>(&key).await? {
                        Some((v, s)) => (v, s, false),
                        None => (0, start_rollout(&op.name, "", &policy, now_ms), true),
                    };
                let before = state.clone();
                jobs::exhaust(&mut state, op, now_ms);
                let hint = check_in(
                    &mut state,
                    &policy,
                    &view,
                    now_ms,
                    self.opts.grant_ttl,
                    || ulid::Ulid::new().to_string(),
                )
                .map(|mut h| {
                    h.kind = kind as i32;
                    h
                });
                if fresh || state != before {
                    match self.store.append(&key, version, &state).await {
                        Ok(_) => {}
                        Err(StoreError::Conflict { .. }) => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
                hints.extend(hint);
                done = true;
                break;
            }
            if !done {
                return Err(LeaderError::Contended(key));
            }
        }
        Ok(hints)
    }

    /// The task body of a granted job, if `req` redeems one.
    async fn job_task(
        &self,
        snapshot: &Snapshot,
        req: &TaskRequest,
        now_ms: u64,
    ) -> Result<Option<Task>, LeaderError> {
        for op in snapshot.active_jobs(now_ms) {
            let id = jobs::id_of(&op.name);
            let Some((_, state)) = self
                .store
                .latest::<RolloutState>(&jobs::state_key(id))
                .await?
            else {
                continue;
            };
            if !grant_valid(&state, &req.node_id, &req.task_id, now_ms) {
                continue;
            }
            let expires = state.nodes.get(&req.node_id).and_then(|n| n.grant_expires);
            let Some((_, action)) = op.spec.as_ref().and_then(jobs::node_task) else {
                continue;
            };
            return Ok(Some(Task {
                id: req.task_id.clone(),
                expires,
                action: Some(action),
            }));
        }
        Ok(None)
    }

    /// Records a node's result of a task; only job tasks need it (config and software
    /// tasks are judged by what the node reports in its heartbeat).
    pub async fn task_result(
        &self,
        node_id: &str,
        result: &TaskResult,
        now_ms: u64,
    ) -> Result<(), LeaderError> {
        let ok = result.outcome == TaskOutcome::TaskOutcomeCompleted as i32;
        jobs::complete(
            &self.store,
            node_id,
            &result.task_id,
            ok,
            &result.detail,
            &result.output,
            now_ms,
        )
        .await?;
        Ok(())
    }

    /// Redeems a task hint: re-checks the grant and returns the work.
    pub async fn task(&self, req: &TaskRequest, now_ms: u64) -> Result<Task, LeaderError> {
        let not_granted = || LeaderError::NotGranted {
            node: req.node_id.clone(),
            task: req.task_id.clone(),
        };
        let ctx = {
            let nodes = self.nodes.lock().expect("nodes lock");
            nodes.get(&req.node_id).ok_or_else(not_granted)?.clone()
        };
        let snapshot = self.catalog.get(now_ms).await?;
        if let Some(task) = self.job_task(&snapshot, req, now_ms).await? {
            return Ok(task);
        }
        let desired = self
            .desired(&snapshot, &ctx)
            .await?
            .ok_or_else(not_granted)?;
        let expires = self
            .rollouts
            .grant_expiry(
                &desired.group().name,
                &desired.group().etag,
                &req.node_id,
                &req.task_id,
                now_ms,
            )
            .await?
            .ok_or_else(not_granted)?;
        let action = match (
            desired.kind(&ctx.hello().software_version),
            desired.software.clone(),
        ) {
            (TaskKind::TaskKindSoftwareUpdate, Some(offer)) => task::Action::SoftwareUpdate(offer),
            _ => task::Action::ConfigUpdate(ConfigOffer {
                version: desired.sha256.clone(),
                sha256: desired.sha256.clone(),
                config_yaml: desired.yaml.clone(),
                ..Default::default()
            }),
        };
        Ok(Task {
            id: req.task_id.clone(),
            expires: Some(expires),
            action: Some(action),
        })
    }

    /// The node's composed config (cached per class in the snapshot); `None` if no group selects it.
    async fn desired(
        &self,
        snapshot: &Snapshot,
        ctx: &Ctx,
    ) -> Result<Option<Arc<DesiredConfig>>, LeaderError> {
        let hello = ctx.hello();
        let caps: Vec<Capability> = hello
            .capabilities
            .iter()
            .filter_map(|c| Capability::try_from(*c).ok())
            .collect();
        let composed = snapshot
            .desired(&self.store, &attributes(ctx), &caps)
            .await
            .map_err(|e| match e {
                DesiredError::Compose(reason) => LeaderError::Compose {
                    node: hello.node_id.clone(),
                    reason,
                },
                DesiredError::Store(e) => LeaderError::Store(e),
            })?;
        Ok(composed)
    }
}

fn attributes(ctx: &Ctx) -> NodeAttributes {
    NodeAttributes {
        labels: ctx.labels.clone(),
        facts: ctx.facts.clone(),
    }
}

impl tributary_kernel::Classify for LeaderError {
    fn class(&self) -> tributary_kernel::ErrorClass {
        use tributary_kernel::ErrorClass as C;
        match self {
            LeaderError::Store(e) => e.class(),
            LeaderError::Compose { .. } | LeaderError::Invalid(_) => C::ErrorClassValidation,
            LeaderError::NotGranted { .. } => C::ErrorClassFailedPrecondition,
            LeaderError::Contended(_) | LeaderError::Throttled { .. } => C::ErrorClassTransient,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use tributary_proto::config::v1::{
        sink, source, ConfigComponents, FileSink, OtlpGrpcSource, Pipeline, Route, Sink, Source,
    };
    use tributary_proto::fleet::prv::{
        ApplyResult, ApplyStatus, ConfigState, HealthState, NodeHealth, SoftwareOffer,
    };
    use tributary_proto::fleet::v1::job::Spec;
    use tributary_proto::fleet::v1::{
        ConfigFragmentVersion, FragmentRef, NodeSelector, Rolling, RolloutPolicy,
    };

    use super::*;
    use crate::catalog::{put_fragment_version, put_group};

    const FRAGMENT: &str = "tenants/acme/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const GROUP: &str = "tenants/acme/groups/edge";

    fn opts() -> LeaderOptions {
        LeaderOptions {
            grant_ttl: Duration::from_secs(30),
            heartbeat: Duration::from_secs(10),
            max_heartbeat: Duration::from_secs(120),
            shed_utilization: 0.0,
        }
    }

    /// A store holding one group (`role=edge`, one slot at a time) and its fragment.
    async fn catalog() -> Store {
        catalog_on(Arc::new(InMemory::new())).await
    }

    async fn catalog_on(inner: Arc<InMemory>) -> Store {
        let store = Store::new(inner, "tenants/acme");
        let comps = ConfigComponents {
            sources: vec![Source {
                id: "in".into(),
                kind: Some(source::Kind::OtlpGrpc(OtlpGrpcSource {
                    listen: "127.0.0.1:0".into(),
                })),
            }],
            sinks: vec![Sink {
                id: "file".into(),
                kind: Some(sink::Kind::File(FileSink {
                    path: "/tmp/out.ndjson".into(),
                })),
                ..Default::default()
            }],
            pipelines: vec![Pipeline {
                id: "pass".into(),
                outputs: vec![tributary_proto::config::v1::Output {
                    sink: "file".into(),
                    filter: String::new(),
                }],
                ..Default::default()
            }],
            routes: vec![Route {
                source: "in".into(),
                pipeline: "pass".into(),
                ..Default::default()
            }],
        };
        put_fragment_version(
            &store,
            &ConfigFragmentVersion {
                name: FRAGMENT.into(),
                fragment: Some(comps),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        put_group(
            &store,
            &Group {
                name: GROUP.into(),
                selector: Some(NodeSelector {
                    match_labels: [("role".to_string(), "edge".to_string())].into(),
                    requirements: vec![],
                }),
                fragments: vec![FragmentRef {
                    fragment_version: FRAGMENT.into(),
                    params: Default::default(),
                }],
                rollout: Some(RolloutPolicy {
                    strategy: Some(
                        tributary_proto::fleet::v1::rollout_policy::Strategy::Rolling(Rolling {
                            max_unavailable_percent: 100,
                            max_concurrent: 1,
                            pause_between_batches: None,
                        }),
                    ),
                    ..Default::default()
                }),
                etag: "e1".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        store
    }

    fn hello_bytes(id: &str) -> Vec<u8> {
        Hello {
            node_id: id.into(),
            boot_id: ulid::Ulid::new().to_string(),
            software_version: "1.0.0".into(),
            capabilities: vec![Capability::CapabilityData as i32],
            ..Default::default()
        }
        .encode_to_vec()
    }

    /// The labels an enrollment record would carry.
    fn labels(role: &str) -> BTreeMap<String, String> {
        [("role".to_string(), role.to_string())].into()
    }

    fn beat(id: &str, hash: &str, running: &str) -> Heartbeat {
        Heartbeat {
            node_id: id.into(),
            hello_hash: hash.into(),
            config: Some(ConfigState {
                running_sha256: running.into(),
                ..Default::default()
            }),
            health: Some(NodeHealth {
                state: HealthState::HealthStateHealthy as i32,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn leader(store: &Store) -> Leader {
        Leader::new(store.clone(), opts())
    }

    #[tokio::test]
    async fn an_unknown_hello_hash_asks_for_the_hello() {
        let store = catalog().await;
        let l = leader(&store);
        let r = l
            .heartbeat(&beat("n1", &"0".repeat(64), ""), 1)
            .await
            .unwrap();
        assert!(r.hello_needed && r.tasks.is_empty());
    }

    #[tokio::test]
    async fn two_replicas_share_the_one_slot_and_neither_grants_twice() {
        let store = catalog().await;
        let (a, b) = (leader(&store), leader(&store));
        let ha = a.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let hb = b.hello(&hello_bytes("n2"), labels("edge")).unwrap();
        let got_a = a.heartbeat(&beat("n1", &ha, ""), 1).await.unwrap();
        let got_b = b.heartbeat(&beat("n2", &hb, ""), 2).await.unwrap();
        // The group allows one node at a time: the second replica sees the first one's grant.
        assert_eq!(got_a.tasks.len(), 1);
        assert!(got_b.tasks.is_empty());
    }

    #[tokio::test]
    async fn a_node_no_group_selects_gets_no_task() {
        let store = catalog().await;
        let l = leader(&store);
        let hash = l.hello(&hello_bytes("n1"), labels("gateway")).unwrap();
        assert!(l
            .heartbeat(&beat("n1", &hash, ""), 1)
            .await
            .unwrap()
            .tasks
            .is_empty());
    }

    #[tokio::test]
    async fn a_selected_node_is_granted_a_config_it_can_verify() {
        let store = catalog().await;
        let l = leader(&store);
        let hash = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let r = l.heartbeat(&beat("n1", &hash, ""), 1).await.unwrap();
        let hint = r.tasks.first().expect("a hint");
        let task = l
            .task(
                &TaskRequest {
                    node_id: "n1".into(),
                    task_id: hint.id.clone(),
                },
                2,
            )
            .await
            .unwrap();
        let Some(task::Action::ConfigUpdate(offer)) = task.action else {
            panic!("expected a config update")
        };
        assert_eq!(offer.sha256, sha256_hex(offer.config_yaml.as_bytes()));
        assert!(offer.config_yaml.contains("pass"));
        // A retry returns the same hint, so a lost reply never takes a second slot.
        let again = l.heartbeat(&beat("n1", &hash, ""), 3).await.unwrap();
        assert_eq!(again.tasks[0].id, hint.id);
        // Once the node runs the config it needs nothing.
        let done = l
            .heartbeat(&beat("n1", &hash, &offer.sha256), 4)
            .await
            .unwrap();
        assert!(done.tasks.is_empty());
    }

    #[tokio::test]
    async fn a_paused_release_grants_nothing_until_it_is_resumed() {
        use tributary_proto::fleet::v1::ReleaseState;
        let store = catalog().await;
        let l = leader(&store);
        let hash = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let (ulid, _) = crate::release::current(&store, "edge")
            .await
            .unwrap()
            .unwrap();
        crate::release::set_state(
            &store,
            "edge",
            &ulid,
            ReleaseState::ReleaseStatePaused,
            "hold",
        )
        .await
        .unwrap();
        let r = l.heartbeat(&beat("n1", &hash, ""), 1).await.unwrap();
        assert!(r.tasks.is_empty());
        crate::release::set_state(&store, "edge", &ulid, ReleaseState::ReleaseStatePending, "")
            .await
            .unwrap();
        let r = l
            .heartbeat(&beat("n1", &hash, ""), 2 + crate::snapshot::REFRESH_MS)
            .await
            .unwrap();
        assert_eq!(r.tasks.len(), 1);
    }

    /// A node that reached the target of a completed rollout costs no rollout state: with the
    /// stored state made unreadable it is still answered, while a node that has not reached the
    /// target does read it (and fails), which shows the garbage is really there.
    #[tokio::test]
    async fn a_settled_node_does_not_read_the_rollout_state() {
        use object_store::{path::Path, ObjectStoreExt as _, PutPayload};
        let inner = Arc::new(InMemory::new());
        let store = catalog_on(inner.clone()).await;
        let l = leader(&store);
        let hash = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let hint = l.heartbeat(&beat("n1", &hash, ""), 1).await.unwrap();
        let task = l
            .task(
                &TaskRequest {
                    node_id: "n1".into(),
                    task_id: hint.tasks[0].id.clone(),
                },
                2,
            )
            .await
            .unwrap();
        let Some(task::Action::ConfigUpdate(offer)) = task.action else {
            panic!("expected a config update")
        };
        // The node runs it: the rollout completes and the node is remembered as settled.
        l.heartbeat(&beat("n1", &hash, &offer.sha256), 3)
            .await
            .unwrap();
        let newest = store
            .newest_version("rollouts/edge")
            .await
            .unwrap()
            .unwrap();
        inner
            .put(
                &Path::from(format!("tenants/acme/rollouts/edge/{:020}.pb", newest + 1)),
                PutPayload::from(vec![0xff, 0xff, 0xff]),
            )
            .await
            .unwrap();
        let settled = l.heartbeat(&beat("n1", &hash, &offer.sha256), 4).await;
        assert!(settled.is_ok(), "a settled node must not read the state");
        let behind = l.heartbeat(&beat("n1", &hash, "other"), 5).await;
        assert!(
            matches!(behind, Err(LeaderError::Store(StoreError::Corrupt { .. }))),
            "a node that is not on the target does read it"
        );
    }

    fn told(r: &HeartbeatReply) -> Duration {
        let d = r.next_heartbeat.as_ref().expect("a pacing interval");
        Duration::new(d.seconds as u64, d.nanos as u32)
    }

    /// Pacing: an idle replica tells the configured interval; one that has been busy tells
    /// proportionally longer, never more than the ceiling; one past what stretching absorbs sheds
    /// the heartbeat without deciding it; all of it drains away as the load leaves the window.
    #[tokio::test]
    async fn a_busy_replica_stretches_the_interval_then_sheds_and_recovers() {
        let store = catalog().await;
        let l = leader(&store);
        let hash = l.hello(&hello_bytes("n1"), labels("gateway")).unwrap();
        let r = l.heartbeat(&beat("n1", &hash, ""), 0).await.unwrap();
        assert_eq!(told(&r), Duration::from_secs(10));
        // A second of 100 percent load in every second of the window: twice the target.
        for s in 0..10 {
            l.pacer.observe(s * 1000, Duration::from_millis(1000));
        }
        let r = l.heartbeat(&beat("n1", &hash, ""), 9_999).await.unwrap();
        assert!(told(&r) >= Duration::from_secs(20) && told(&r) <= Duration::from_secs(120));
        // Far past it: shed, with a retry hint, and nothing was decided.
        for s in 0..10 {
            l.pacer.observe(s * 1000, Duration::from_millis(3000));
        }
        let shed = l.heartbeat(&beat("n1", &hash, ""), 9_999).await;
        let Err(LeaderError::Throttled { retry_after }) = shed else {
            panic!("expected the heartbeat to be shed")
        };
        assert!(retry_after > Duration::from_secs(60) && retry_after <= Duration::from_secs(120));
        // The window drains: back to the configured interval.
        let r = l.heartbeat(&beat("n1", &hash, ""), 60_000).await.unwrap();
        assert_eq!(told(&r), Duration::from_secs(10));
    }

    /// A heartbeat decides from the in-memory snapshot: a catalog change made elsewhere is not
    /// seen before the refresh interval has passed, and is seen once it has (bounded staleness).
    #[tokio::test]
    async fn a_catalog_change_is_seen_after_the_refresh_interval_and_not_before() {
        use tributary_proto::fleet::v1::ReleaseState;
        let store = catalog().await;
        let l = leader(&store);
        let hash = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let (ulid, _) = crate::release::current(&store, "edge")
            .await
            .unwrap()
            .unwrap();
        let set = |state| crate::release::set_state(&store, "edge", &ulid, state, "");
        set(ReleaseState::ReleaseStatePaused).await.unwrap();
        let r = l.heartbeat(&beat("n1", &hash, ""), 0).await.unwrap();
        assert!(r.tasks.is_empty(), "paused");
        set(ReleaseState::ReleaseStatePending).await.unwrap();
        let r = l
            .heartbeat(&beat("n1", &hash, ""), crate::snapshot::REFRESH_MS - 1)
            .await
            .unwrap();
        assert!(r.tasks.is_empty(), "the snapshot is still the paused one");
        let r = l
            .heartbeat(&beat("n1", &hash, ""), crate::snapshot::REFRESH_MS)
            .await
            .unwrap();
        assert_eq!(
            r.tasks.len(),
            1,
            "the resumed release is seen after the interval"
        );
    }

    #[tokio::test]
    async fn the_config_a_node_is_granted_is_kept_once_as_a_resolved_config() {
        let store = catalog().await;
        let l = leader(&store);
        let hash = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let r = l.heartbeat(&beat("n1", &hash, ""), 1).await.unwrap();
        let task = l
            .task(
                &TaskRequest {
                    node_id: "n1".into(),
                    task_id: r.tasks[0].id.clone(),
                },
                2,
            )
            .await
            .unwrap();
        let Some(task::Action::ConfigUpdate(offer)) = task.action else {
            panic!("expected a config update")
        };
        let (_, pointer) = store
            .latest::<tributary_proto::fleet::v1::ResolvedConfig>(&format!(
                "config-index/{}",
                offer.sha256
            ))
            .await
            .unwrap()
            .expect("indexed by digest");
        let stored = crate::catalog::get_resolved(&store, &pointer.name)
            .await
            .unwrap()
            .expect("stored");
        assert_eq!(stored.sha256, offer.sha256);
        assert_eq!(stored.fragment_versions, [FRAGMENT]);
        assert_eq!(
            tributary_config::to_yaml(&stored.config.unwrap()),
            offer.config_yaml
        );
        // A second node with the same config reuses the record.
        let h2 = l.hello(&hello_bytes("n2"), labels("edge")).unwrap();
        l.heartbeat(&beat("n2", &h2, ""), 3).await.unwrap();
        assert_eq!(store.children("config-versions").await.unwrap().len(), 1);
    }

    const OLD: &str = "1.0.0";
    const NEW: &str = "2.0.0";

    fn offer(version: &str) -> SoftwareOffer {
        SoftwareOffer {
            version: version.into(),
            artifact_uri: format!("file:///artifacts/{version}"),
            sha256: "a".repeat(64),
            signature: vec![1, 2, 3].into(),
            health_deadline: Some(prost_types::Duration {
                seconds: 60,
                nanos: 0,
            }),
        }
    }

    /// The edge group, now asking for software `NEW` (registered in the store).
    async fn software_catalog() -> Store {
        let store = catalog().await;
        crate::catalog::put_software(&store, &offer(NEW))
            .await
            .unwrap();
        let mut g = store
            .latest::<Group>("groups/edge")
            .await
            .unwrap()
            .unwrap()
            .1;
        g.desired_software_version = NEW.into();
        put_group(&store, &g).await.unwrap();
        store
    }

    fn hello_with(id: &str, version: &str) -> Vec<u8> {
        Hello {
            node_id: id.into(),
            boot_id: ulid::Ulid::new().to_string(),
            software_version: version.into(),
            capabilities: vec![Capability::CapabilityData as i32],
            ..Default::default()
        }
        .encode_to_vec()
    }

    async fn redeem(l: &Leader, id: &str, hint: &TaskHint, now: u64) -> Task {
        l.task(
            &TaskRequest {
                node_id: id.into(),
                task_id: hint.id.clone(),
            },
            now,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_node_on_an_old_version_is_offered_the_registered_artifact() {
        let store = software_catalog().await;
        let l = leader(&store);
        let hash = l.hello(&hello_with("n1", OLD), labels("edge")).unwrap();
        let r = l.heartbeat(&beat("n1", &hash, ""), 1).await.unwrap();
        let hint = r.tasks.first().expect("a hint");
        assert_eq!(hint.kind, TaskKind::TaskKindSoftwareUpdate as i32);
        let task = redeem(&l, "n1", hint, 2).await;
        let Some(task::Action::SoftwareUpdate(o)) = task.action else {
            panic!("expected a software update")
        };
        assert_eq!(o, offer(NEW));
    }

    #[tokio::test]
    async fn after_the_update_the_same_grant_carries_on_with_the_config() {
        let store = software_catalog().await;
        let l = leader(&store);
        let old = l.hello(&hello_with("n1", OLD), labels("edge")).unwrap();
        let first = l
            .heartbeat(&beat("n1", &old, ""), 1)
            .await
            .unwrap()
            .tasks
            .remove(0);
        // The node restarted into the new version and said hello again; the grant is still its own.
        let new = l.hello(&hello_with("n1", NEW), labels("edge")).unwrap();
        let next = l
            .heartbeat(&beat("n1", &new, ""), 2)
            .await
            .unwrap()
            .tasks
            .remove(0);
        assert_eq!(next.id, first.id);
        assert_eq!(next.kind, TaskKind::TaskKindConfigUpdate as i32);
        let Some(task::Action::ConfigUpdate(c)) = redeem(&l, "n1", &next, 3).await.action else {
            panic!("expected a config update")
        };
        // Both match: nothing left to do.
        let done = l.heartbeat(&beat("n1", &new, &c.sha256), 4).await.unwrap();
        assert!(done.tasks.is_empty());
    }

    #[tokio::test]
    async fn a_failed_update_halts_the_rollout_instead_of_retrying() {
        let store = software_catalog().await;
        let l = leader(&store);
        let old = l.hello(&hello_with("n1", OLD), labels("edge")).unwrap();
        l.heartbeat(&beat("n1", &old, ""), 1).await.unwrap();
        // The node came back on the old version and reports the failed update.
        let mut b = beat("n1", &old, "");
        b.config.as_mut().unwrap().last_apply = Some(ApplyResult {
            version: NEW.into(),
            status: ApplyStatus::ApplyStatusRolledBack as i32,
            detail: "the new version did not confirm in time".into(),
            time: None,
        });
        let r = l.heartbeat(&b, 2).await.unwrap();
        assert!(r.tasks.is_empty());
        let header = crate::catalog::rollouts(&store).await.unwrap().remove(0).1;
        assert_eq!(crate::release::convergence(&header).failed, 1);
        assert_eq!(
            header.phase,
            tributary_proto::fleet::prv::RolloutPhase::RolloutPhaseHalted as i32
        );
    }

    #[tokio::test]
    async fn a_group_without_a_software_version_leaves_the_version_alone() {
        let store = catalog().await;
        let l = leader(&store);
        let hash = l.hello(&hello_with("n1", OLD), labels("edge")).unwrap();
        let hint = l
            .heartbeat(&beat("n1", &hash, ""), 1)
            .await
            .unwrap()
            .tasks
            .remove(0);
        assert_eq!(hint.kind, TaskKind::TaskKindConfigUpdate as i32);
    }

    #[tokio::test]
    async fn an_unregistered_software_version_is_an_error_not_a_silent_skip() {
        let store = catalog().await;
        let mut g = store
            .latest::<Group>("groups/edge")
            .await
            .unwrap()
            .unwrap()
            .1;
        g.desired_software_version = "9.9.9".into();
        put_group(&store, &g).await.unwrap();
        let l = leader(&store);
        let hash = l.hello(&hello_with("n1", OLD), labels("edge")).unwrap();
        let err = l.heartbeat(&beat("n1", &hash, ""), 1).await.unwrap_err();
        assert!(matches!(err, LeaderError::Compose { .. }), "{err}");
    }

    async fn job(store: &Store, spec: Spec, selector: Option<NodeSelector>, now: u64) -> String {
        let op = jobs::create(
            store,
            tributary_proto::fleet::v1::Job {
                spec: Some(spec),
                selector,
                max_concurrent: 1,
                ..Default::default()
            },
            now,
        )
        .await
        .unwrap();
        jobs::id_of(&op.name).to_owned()
    }

    fn edge_selector() -> Option<NodeSelector> {
        Some(NodeSelector {
            match_labels: [("role".to_string(), "edge".to_string())].into(),
            requirements: vec![],
        })
    }

    fn only_op(r: &HeartbeatReply) -> Vec<&TaskHint> {
        r.tasks
            .iter()
            .filter(|h| h.kind != TaskKind::TaskKindConfigUpdate as i32)
            .collect()
    }

    #[tokio::test]
    async fn a_job_reaches_each_selected_node_once_through_its_slots() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let l = leader(&store);
        let id = job(&store, jobs::specs::restart(), edge_selector(), 1).await;
        let h1 = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let h2 = l.hello(&hello_bytes("n2"), labels("edge")).unwrap();
        let h3 = l.hello(&hello_bytes("n3"), labels("gateway")).unwrap();

        let r1 = l.heartbeat(&beat("n1", &h1, ""), 2).await.unwrap();
        let hint = only_op(&r1)[0].clone();
        assert_eq!(hint.kind, TaskKind::TaskKindRestart as i32);
        // One slot: the second node waits, an unselected node is never asked.
        assert!(only_op(&l.heartbeat(&beat("n2", &h2, ""), 3).await.unwrap()).is_empty());
        assert!(l
            .heartbeat(&beat("n3", &h3, ""), 4)
            .await
            .unwrap()
            .tasks
            .is_empty());
        // A retry returns the same grant.
        assert_eq!(
            only_op(&l.heartbeat(&beat("n1", &h1, ""), 5).await.unwrap())[0].id,
            hint.id
        );

        let task = redeem(&l, "n1", &hint, 6).await;
        assert!(matches!(task.action, Some(task::Action::Restart(_))));
        l.task_result(
            "n1",
            &TaskResult {
                task_id: hint.id.clone(),
                outcome: TaskOutcome::TaskOutcomeCompleted as i32,
                detail: String::new(),
                ..Default::default()
            },
            7,
        )
        .await
        .unwrap();

        // The slot is free: n2 acts; n1 is done and is not asked again.
        assert_eq!(
            only_op(&l.heartbeat(&beat("n2", &h2, ""), 8).await.unwrap()).len(),
            1
        );
        assert!(only_op(&l.heartbeat(&beat("n1", &h1, ""), 9).await.unwrap()).is_empty());
        let op = jobs::get(&store, &id, 1_000).await.unwrap().unwrap();
        assert_eq!((op.completed, op.granted), (1, 1));
    }

    #[tokio::test]
    async fn a_drain_carries_its_timeout_and_is_retried_with_backoff_until_it_gives_up() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let l = leader(&store);
        let id = job(&store, jobs::specs::drain(), None, 1).await;
        let h = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let fail = |task_id: String| TaskResult {
            task_id,
            outcome: TaskOutcome::TaskOutcomeFailed as i32,
            detail: "flush timed out".into(),
            ..Default::default()
        };
        let hint = only_op(&l.heartbeat(&beat("n1", &h, ""), 2).await.unwrap())[0].clone();
        assert_eq!(hint.kind, TaskKind::TaskKindDrain as i32);
        let Some(task::Action::Drain(d)) = redeem(&l, "n1", &hint, 3).await.action else {
            panic!("expected a drain")
        };
        assert_eq!(d.timeout.unwrap().seconds, 7);
        // First failure: back off 5 s, not failed yet.
        l.task_result("n1", &fail(hint.id), 4).await.unwrap();
        assert!(only_op(&l.heartbeat(&beat("n1", &h, ""), 5).await.unwrap()).is_empty());
        let op = jobs::get(&store, &id, 1_000).await.unwrap().unwrap();
        assert_eq!((op.pending, op.failed), (1, 0));
        // Second try after the backoff, which doubles; the third failure is final (3 attempts).
        let second = only_op(&l.heartbeat(&beat("n1", &h, ""), 5_004).await.unwrap())[0].clone();
        l.task_result("n1", &fail(second.id), 5_005).await.unwrap();
        assert!(only_op(&l.heartbeat(&beat("n1", &h, ""), 15_000).await.unwrap()).is_empty());
        let third = only_op(&l.heartbeat(&beat("n1", &h, ""), 15_005).await.unwrap())[0].clone();
        l.task_result("n1", &fail(third.id), 15_006).await.unwrap();
        assert!(only_op(&l.heartbeat(&beat("n1", &h, ""), 100_000).await.unwrap()).is_empty());
        let op = jobs::get(&store, &id, 100_001).await.unwrap().unwrap();
        assert_eq!((op.failed, op.completed, op.pending), (1, 0, 0));
        assert_eq!(
            op.state,
            tributary_proto::fleet::v1::JobState::JobStateCompleted as i32
        );
        // Every attempt's result is kept; the newest is read back.
        assert_eq!(jobs::results(&store, &id).await.unwrap().len(), 1);
        // A manual retry gives the failed node a fresh set; this time it works.
        let jobs::Retried::Done(again) = jobs::retry(&store, &id, 100_002).await.unwrap() else {
            panic!("a failed job can be retried")
        };
        assert_eq!((again.pending, again.failed), (1, 0));
        let hint = only_op(&l.heartbeat(&beat("n1", &h, ""), 100_003).await.unwrap())[0].clone();
        l.task_result(
            "n1",
            &TaskResult {
                task_id: hint.id,
                outcome: TaskOutcome::TaskOutcomeCompleted as i32,
                ..Default::default()
            },
            100_004,
        )
        .await
        .unwrap();
        let op = jobs::get(&store, &id, 100_005).await.unwrap().unwrap();
        assert_eq!((op.completed, op.failed, op.pending), (1, 0, 0));
        assert!(jobs::results(&store, &id).await.unwrap()[0].succeeded);
    }

    #[tokio::test]
    async fn a_job_stops_applying_after_a_day_and_a_stale_grant_is_refused() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let l = leader(&store);
        job(&store, jobs::specs::restart(), None, 1).await;
        l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let day = jobs::JOB_TTL_MS;
        let l2 = leader(&store);
        let h2 = l2.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        assert!(only_op(&l2.heartbeat(&beat("n1", &h2, ""), day + 11).await.unwrap()).is_empty());
        let forged = TaskHint {
            id: ulid::Ulid::new().to_string(),
            ..Default::default()
        };
        assert!(matches!(
            l2.task(
                &TaskRequest {
                    node_id: "n1".into(),
                    task_id: forged.id
                },
                day + 12
            )
            .await,
            Err(LeaderError::NotGranted { .. })
        ));
    }

    #[tokio::test]
    async fn a_node_that_was_offline_when_the_job_was_created_gets_it_when_it_returns() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let id = job(&store, jobs::specs::restart(), None, 1).await;
        // The node first checks in long after creation but inside the ttl.
        let l = leader(&store);
        let h = l.hello(&hello_bytes("late"), labels("edge")).unwrap();
        let reply = l.heartbeat(&beat("late", &h, ""), 3_600_000).await.unwrap();
        assert_eq!(only_op(&reply).len(), 1);
        let j = jobs::get(&store, &id, 3_600_001).await.unwrap().unwrap();
        assert_eq!(j.granted, 1);
    }

    #[tokio::test]
    async fn a_node_that_keeps_losing_the_job_is_given_up_on_after_max_attempts() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let id = job(&store, jobs::specs::restart(), None, 1).await;
        let l = leader(&store);
        let h = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        // Three grants (the default limit) lapse one after another, each 31 s after the last.
        let mut now = 2;
        for _ in 0..3 {
            let reply = l.heartbeat(&beat("n1", &h, ""), now).await.unwrap();
            assert_eq!(only_op(&reply).len(), 1);
            now += 31_000;
        }
        let reply = l.heartbeat(&beat("n1", &h, ""), now).await.unwrap();
        assert!(only_op(&reply).is_empty(), "no fourth grant");
        let j = jobs::get(&store, &id, now + 1).await.unwrap().unwrap();
        assert_eq!((j.failed, j.granted, j.pending), (1, 0, 0));
        assert_eq!(
            j.state,
            tributary_proto::fleet::v1::JobState::JobStateCompleted as i32
        );
    }

    #[tokio::test]
    async fn a_node_that_dies_holding_a_grant_is_given_the_job_again_after_the_lease() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        job(&store, jobs::specs::restart(), None, 1).await;
        let l = leader(&store);
        let h = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let first = l.heartbeat(&beat("n1", &h, ""), 2).await.unwrap();
        let first_id = only_op(&first)[0].id.clone();
        // The node vanishes without a result; grant_ttl is 30 s. After it, the node (or its
        // replacement process) checks in again and the one slot is granted anew, exactly once.
        let again = l.heartbeat(&beat("n1", &h, ""), 31_000).await.unwrap();
        let hints = only_op(&again);
        assert_eq!(
            hints.len(),
            1,
            "the lapsed grant is replaced, not duplicated"
        );
        assert_ne!(hints[0].id, first_id, "a new grant id fences the old one");
        assert!(matches!(
            l.task(
                &TaskRequest {
                    node_id: "n1".into(),
                    task_id: first_id
                },
                31_001
            )
            .await,
            Err(LeaderError::NotGranted { .. })
        ));
    }

    #[tokio::test]
    async fn another_replica_accepts_the_result_of_a_grant_the_first_one_made() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let id = job(&store, jobs::specs::restart(), None, 1).await;
        let a = leader(&store);
        let h = a.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let reply = a.heartbeat(&beat("n1", &h, ""), 2).await.unwrap();
        let grant = only_op(&reply)[0].id.clone();
        // Replica `a` is gone before the result arrives; `b` shares only the store.
        let b = leader(&store);
        b.task_result(
            "n1",
            &TaskResult {
                task_id: grant,
                outcome: TaskOutcome::TaskOutcomeCompleted as i32,
                ..Default::default()
            },
            3,
        )
        .await
        .unwrap();
        let j = jobs::get(&store, &id, 4).await.unwrap().unwrap();
        assert_eq!((j.completed, j.granted), (1, 0));
    }

    #[tokio::test]
    async fn a_collect_diagnostics_job_keeps_each_nodes_output_once() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let id = job(&store, jobs::specs::diagnostics(), None, 1).await;
        let l = leader(&store);
        let h = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let reply = l.heartbeat(&beat("n1", &h, ""), 2).await.unwrap();
        let hint = only_op(&reply)[0].clone();
        assert_eq!(hint.kind, TaskKind::TaskKindCollectDiagnostics as i32);
        assert!(matches!(
            redeem(&l, "n1", &hint, 3).await.action,
            Some(task::Action::CollectDiagnostics(_))
        ));
        let result = TaskResult {
            task_id: hint.id.clone(),
            outcome: TaskOutcome::TaskOutcomeCompleted as i32,
            output: b"tributary_events_total 7\n".to_vec().into(),
            ..Default::default()
        };
        l.task_result("n1", &result, 4).await.unwrap();
        // The same report again (a retry after a lost reply) changes nothing.
        l.task_result("n1", &result, 5).await.unwrap();
        let all = jobs::results(&store, &id).await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].node_id, "n1");
        assert!(all[0].succeeded);
        assert_eq!(&all[0].output[..], b"tributary_events_total 7\n");
    }

    #[tokio::test]
    async fn a_jobs_own_ttl_replaces_the_default_day() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let created = jobs::create(
            &store,
            tributary_proto::fleet::v1::Job {
                spec: Some(jobs::specs::restart()),
                max_concurrent: 1,
                ttl: Some(prost_types::Duration {
                    seconds: 60,
                    nanos: 0,
                }),
                ..Default::default()
            },
            1_000,
        )
        .await
        .unwrap();
        assert_eq!(
            created.expire_time.map(|t| t.seconds),
            Some(61),
            "expiry is creation plus the job's ttl"
        );
        let l = leader(&store);
        let h = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        assert!(
            only_op(&l.heartbeat(&beat("n1", &h, ""), 61_001).await.unwrap()).is_empty(),
            "a node checking in after the ttl is not granted the job"
        );
    }

    #[tokio::test]
    async fn a_cancelled_job_grants_nothing_new_and_reads_cancelled() {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let id = job(&store, jobs::specs::restart(), None, 1).await;
        let l = leader(&store);
        let h = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        jobs::cancel(&store, &id, 2).await.unwrap();
        assert!(only_op(&l.heartbeat(&beat("n1", &h, ""), 3).await.unwrap()).is_empty());
        let j = jobs::get(&store, &id, 4).await.unwrap().unwrap();
        assert_eq!(
            j.state,
            tributary_proto::fleet::v1::JobState::JobStateCancelled as i32
        );
        assert!(matches!(
            jobs::cancel(&store, "01ARZ3NDEKTSV4RRFFQ69G5FAV", 5).await,
            Ok(None)
        ));
    }

    #[tokio::test]
    async fn a_job_reads_running_then_completed_then_expired() {
        use tributary_proto::fleet::v1::JobState;
        let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let id = job(&store, jobs::specs::restart(), None, 1).await;
        let l = leader(&store);
        let h = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let reply = l.heartbeat(&beat("n1", &h, ""), 2).await.unwrap();
        let hint = only_op(&reply);
        assert_eq!(hint.len(), 1);
        let state = |now| {
            let (store, id) = (store.clone(), id.clone());
            async move {
                JobState::try_from(jobs::get(&store, &id, now).await.unwrap().unwrap().state)
                    .unwrap()
            }
        };
        assert_eq!(state(3).await, JobState::JobStateRunning);
        l.task_result(
            "n1",
            &TaskResult {
                task_id: hint[0].id.clone(),
                outcome: TaskOutcome::TaskOutcomeCompleted as i32,
                ..Default::default()
            },
            4,
        )
        .await
        .unwrap();
        assert_eq!(state(5).await, JobState::JobStateCompleted);
        let other = job(&store, jobs::specs::drain(), None, 1).await;
        assert_eq!(
            JobState::try_from(
                jobs::get(&store, &other, jobs::JOB_TTL_MS + 2)
                    .await
                    .unwrap()
                    .unwrap()
                    .state
            )
            .unwrap(),
            JobState::JobStateExpired,
            "a job nobody finished reads expired after its ttl"
        );
    }

    #[tokio::test]
    async fn the_slot_limit_holds_across_nodes() {
        let store = catalog().await;
        let l = leader(&store);
        let h1 = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let h2 = l.hello(&hello_bytes("n2"), labels("edge")).unwrap();
        assert_eq!(
            l.heartbeat(&beat("n1", &h1, ""), 1)
                .await
                .unwrap()
                .tasks
                .len(),
            1
        );
        assert!(l
            .heartbeat(&beat("n2", &h2, ""), 2)
            .await
            .unwrap()
            .tasks
            .is_empty());
    }

    #[tokio::test]
    async fn a_redeem_needs_the_right_grant() {
        let store = catalog().await;
        let l = leader(&store);
        let h1 = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        let hint = l
            .heartbeat(&beat("n1", &h1, ""), 1)
            .await
            .unwrap()
            .tasks
            .remove(0);
        let wrong = TaskRequest {
            node_id: "n1".into(),
            task_id: ulid::Ulid::new().to_string(),
        };
        assert!(matches!(
            l.task(&wrong, 2).await,
            Err(LeaderError::NotGranted { .. })
        ));
        let expired = TaskRequest {
            node_id: "n1".into(),
            task_id: hint.id,
        };
        assert!(matches!(
            l.task(&expired, 31_001).await,
            Err(LeaderError::NotGranted { .. })
        ));
    }

    #[tokio::test]
    async fn a_second_replica_continues_from_the_stored_rollout() {
        let store = catalog().await;
        let a = leader(&store);
        let raw = hello_bytes("n1");
        let ha = a.hello(&raw, labels("edge")).unwrap();
        let first = a
            .heartbeat(&beat("n1", &ha, ""), 1)
            .await
            .unwrap()
            .tasks
            .remove(0);

        // Replica B knows nothing in memory and continues from the stored rollout.
        let b = leader(&store);
        let r = b.heartbeat(&beat("n1", &ha, ""), 6_001).await.unwrap();
        assert!(r.hello_needed);
        let hb = b.hello(&raw, labels("edge")).unwrap();
        let again = b.heartbeat(&beat("n1", &hb, ""), 6_002).await.unwrap();
        assert_eq!(again.tasks[0].id, first.id);
    }

    /// A catalog like [`catalog`] whose group uses a canary on `role=edge` nodes labelled
    /// `canary=true`, with a 60 s bake time.
    async fn canary_catalog() -> Store {
        let store = catalog().await;
        let mut g = store
            .latest::<Group>("groups/edge")
            .await
            .unwrap()
            .unwrap()
            .1;
        g.rollout = Some(RolloutPolicy {
            strategy: Some(
                tributary_proto::fleet::v1::rollout_policy::Strategy::Canary(
                    tributary_proto::fleet::v1::Canary {
                        cohort_selector: Some(NodeSelector {
                            match_labels: [("canary".to_string(), "true".to_string())].into(),
                            requirements: vec![],
                        }),
                        percent: 0,
                        bake_time: Some(prost_types::Duration {
                            seconds: 60,
                            nanos: 0,
                        }),
                        then: Some(Rolling {
                            max_unavailable_percent: 100,
                            max_concurrent: 0,
                            pause_between_batches: None,
                        }),
                    },
                ),
            ),
            ..Default::default()
        });
        put_group(&store, &g).await.unwrap();
        store
    }

    fn canary_labels(canary: bool) -> BTreeMap<String, String> {
        let mut l = labels("edge");
        if canary {
            l.insert("canary".into(), "true".into());
        }
        l
    }

    #[tokio::test]
    async fn a_canary_node_goes_first_and_the_rest_wait_for_the_bake_time() {
        let store = canary_catalog().await;
        let l = leader(&store);
        let hc = l.hello(&hello_bytes("can"), canary_labels(true)).unwrap();
        let hw = l.hello(&hello_bytes("web"), canary_labels(false)).unwrap();
        assert!(l
            .heartbeat(&beat("web", &hw, ""), 1)
            .await
            .unwrap()
            .tasks
            .is_empty());
        let hint = l
            .heartbeat(&beat("can", &hc, ""), 2)
            .await
            .unwrap()
            .tasks
            .remove(0);
        let task = l
            .task(
                &TaskRequest {
                    node_id: "can".into(),
                    task_id: hint.id,
                },
                3,
            )
            .await
            .unwrap();
        let Some(task::Action::ConfigUpdate(offer)) = task.action else {
            panic!("config update")
        };
        // The canary applies; baking starts and nobody else is granted until it is over.
        assert!(l
            .heartbeat(&beat("can", &hc, &offer.sha256), 10)
            .await
            .unwrap()
            .tasks
            .is_empty());
        assert!(l
            .heartbeat(&beat("web", &hw, ""), 59_000)
            .await
            .unwrap()
            .tasks
            .is_empty());
        assert_eq!(
            l.heartbeat(&beat("web", &hw, ""), 70_000)
                .await
                .unwrap()
                .tasks
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn rollouts_lists_progress_for_status() {
        let store = catalog().await;
        let l = leader(&store);
        let h = l.hello(&hello_bytes("n1"), labels("edge")).unwrap();
        l.heartbeat(&beat("n1", &h, ""), 1).await.unwrap();
        let all = crate::catalog::rollouts(&store).await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].0, "edge");
        assert_eq!(crate::release::convergence(&all[0].1).members, 1);
    }

    #[tokio::test]
    async fn a_revocation_takes_effect_when_the_credential_cache_expires() {
        let store = catalog().await;
        let l = leader(&store);
        let token = crate::identity::create_token(&store, labels("edge"), 0, 600_000, 0)
            .await
            .unwrap();
        let secret = l.enroll(&token, "n1", 1).await.unwrap();
        assert_eq!(
            l.authenticate("n1", &secret, 2).await.unwrap(),
            labels("edge")
        );
        crate::identity::revoke(&store, "n1").await.unwrap();
        // Inside the cache window the earlier check still holds; after it the store decides.
        assert!(l.authenticate("n1", &secret, 14_000).await.is_ok());
        assert!(matches!(
            l.authenticate("n1", &secret, 16_001).await,
            Err(crate::identity::IdentityError::Refused)
        ));
        // A wrong secret is never served from the cache.
        assert!(l.authenticate("n1", "wrong", 3).await.is_err());
    }
}
