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
//! [`TaskHint`](tributary_proto::fleet::prv::TaskHint) only if the scheduler granted a slot. Every
//! replica does all of this (none is elected); the create-only writes keep their grants consistent.
//! A task body is built on the separate [`Leader::task`] call, which re-checks the grant.
//!
//! Cost note: composing reads the groups and fragment versions on every heartbeat; a cache keyed
//! by the store's newest versions belongs to the performance pass.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use prost::Message;
use tributary_kernel::{check_in, grant_valid, matches, start_rollout, NodeAttributes, NodeView};
use tributary_proto::config::v1::Capability;
use tributary_proto::fleet::prv::{
    task, ConfigOffer, ConfigState, Heartbeat, HeartbeatReply, Hello, RolloutState, Task, TaskKind,
    TaskRequest, UsageAck, UsageReport,
};
use tributary_proto::fleet::v1::Group;

use tributary_proto::fleet::prv::{DesiredConfig, KnownNode, TaskHint, TaskOutcome, TaskResult};

use crate::catalog::ensure_resolved;
use crate::identity;
use crate::jobs;
use crate::pacer::Pacer;
use crate::quota::{NodeQuota, DEFAULT_USAGE_BURST, DEFAULT_USAGE_PER_MINUTE, MAX_TRACKED_NODES};
use crate::rollouts::Rollouts;
use crate::snapshot::{Catalog, DesiredError, Snapshot};
use crate::usage;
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
    /// Usage reports one node may send per minute; 0 means the default (4).
    pub usage_reports_per_minute: u32,
    /// Usage reports one node may send at once; 0 means the default (20).
    pub usage_burst: u32,
}

/// Why a leader call failed.
#[derive(Debug, thiserror::Error)]
pub enum LeaderError {
    /// The object store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The object store failed one batched write that answered several check-ins.
    #[error(transparent)]
    SharedStore(std::sync::Arc<StoreError>),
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
    /// The node has not introduced itself to this replica yet, so its group is not known.
    #[error(
        "node '{0}' has not sent its hello to this replica; try again after its next heartbeat"
    )]
    UnknownNode(String),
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
    /// How fast each node may send usage reports.
    usage_quota: NodeQuota,
}

impl Leader {
    /// A replica over `store`.
    pub fn new(store: Store, opts: LeaderOptions) -> Self {
        // A rate over the first interval is exact only if the counters exist from the start.
        metrics::counter!("tributary_fleet_heartbeats_received_total").increment(0);
        metrics::counter!("tributary_fleet_heartbeats_throttled_total").increment(0);
        crate::usage::zero_series();
        for reason in ["rate_limited", "tracking_full"] {
            metrics::counter!("tributary_usage_reports_refused_total", "reason" => reason)
                .increment(0);
        }
        let or_default = |n: u32, default: u32| if n == 0 { default } else { n };
        Self {
            usage_quota: NodeQuota::new(
                or_default(opts.usage_reports_per_minute, DEFAULT_USAGE_PER_MINUTE),
                or_default(opts.usage_burst, DEFAULT_USAGE_BURST),
                MAX_TRACKED_NODES,
            ),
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
            let cache = self.auth.lock().unwrap_or_else(PoisonError::into_inner);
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
            .unwrap_or_else(PoisonError::into_inner)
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
        let mut nodes = self.known_nodes();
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
        let took = started.elapsed();
        metrics::histogram!("tributary_leader_heartbeat_duration_seconds")
            .record(took.as_secs_f64());
        self.pacer.observe(now_ms, took);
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
            let mut nodes = self.known_nodes();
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

    /// Stores the usage windows `node_id` reported. The group is the node's primary group as this
    /// replica sees it now; the node never claims one.
    pub async fn usage(
        &self,
        node_id: &str,
        report: UsageReport,
        now_ms: u64,
    ) -> Result<UsageAck, LeaderError> {
        let known = self
            .known_nodes()
            .get(node_id)
            .cloned()
            .ok_or_else(|| LeaderError::UnknownNode(node_id.to_owned()))?;
        // Before any store read: a node sending reports faster than it may costs a map lookup.
        if let Err(refusal) = self.usage_quota.admit(node_id, now_ms) {
            metrics::counter!("tributary_usage_reports_refused_total", "reason" => refusal.reason())
                .increment(1);
            return Err(LeaderError::Throttled {
                retry_after: refusal.retry_after(),
            });
        }
        let snapshot = self.catalog.get(now_ms).await?;
        let group = match self.desired(&snapshot, &known).await {
            Ok(Some(d)) => d
                .group()
                .name
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_owned(),
            // No group selects the node, or its config does not compose: still billable.
            Ok(None) | Err(LeaderError::Compose { .. }) => String::new(),
            Err(e) => return Err(e),
        };
        Ok(usage::ingest(&self.store, node_id, &group, report, now_ms).await?)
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
        // The nodes this replica knows: an upper bound of the group, free to read, and only used
        // to size a rollout that starts now.
        let fleet = self.known_nodes().len();
        let outcome = self
            .rollouts
            .check_in(
                &desired.group().name,
                &desired.group().etag,
                snapshot.revision(&desired.group().name),
                &policy,
                &view,
                now_ms,
                self.opts.grant_ttl,
                fleet,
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
        if let Some(k) = self.known_nodes().get_mut(node_id) {
            k.settled_target = fingerprint;
        }
    }

    /// The nodes that said hello to this replica. A holder that panicked left a map that is still
    /// valid (every write is one insert or one field), so poisoning is tolerated.
    fn known_nodes(&self) -> std::sync::MutexGuard<'_, HashMap<String, KnownNode>> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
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
            let nodes = self.known_nodes();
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
        let config_update = || {
            task::Action::ConfigUpdate(ConfigOffer {
                version: desired.sha256.clone(),
                sha256: desired.sha256.clone(),
                config_yaml: desired.yaml.clone(),
                ..Default::default()
            })
        };
        let action = match (
            desired.kind(&ctx.hello().software_version),
            desired.software.clone(),
        ) {
            (TaskKind::TaskKindSoftwareUpdate, Some(offer)) => task::Action::SoftwareUpdate(offer),
            (TaskKind::TaskKindSoftwareUpdate, None)
            | (
                TaskKind::TaskKindUnspecified
                | TaskKind::TaskKindConfigUpdate
                | TaskKind::TaskKindRestart
                | TaskKind::TaskKindDrain
                | TaskKind::TaskKindCollectDiagnostics,
                _,
            ) => config_update(),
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
            LeaderError::SharedStore(e) => e.class(),
            LeaderError::Compose { .. } | LeaderError::Invalid(_) => C::ErrorClassValidation,
            LeaderError::NotGranted { .. } => C::ErrorClassFailedPrecondition,
            LeaderError::Contended(_)
            | LeaderError::Throttled { .. }
            | LeaderError::UnknownNode(_) => C::ErrorClassTransient,
        }
    }
}

#[cfg(test)]
mod tests;
