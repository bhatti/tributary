// SPDX-License-Identifier: AGPL-3.0-or-later
//! Jobs: one-shot work on the nodes a selector picks, or on the control plane.
//!
//! Theory of operation: a job is an immutable record; its progress is a rollout state kept
//! beside it (`job-states/<id>`), driven by the same pure scheduler as config rollouts so
//! the slot limit, grant expiry and idempotent retry behave identically. The difference is how a
//! node is "done": there is no digest to compare, so the node's task result marks it
//! (`complete`). A node that checks in is added to the state; nodes that have never checked in
//! are not counted. A job stops applying 24 hours after it was created.

use prost_types::{Duration, Timestamp};
use tributary_proto::fleet::prv::{
    task, CollectDiagnostics, Drain, NodeStep, Restart, RolloutState, TaskKind,
};
use tributary_proto::fleet::v1::job::Spec;
use tributary_proto::fleet::v1::{
    rollout_policy::Strategy, HealthGate, Job, JobResult, JobState, Rolling, RolloutPolicy,
};

use tributary_kernel::backoff_ceiling;

use crate::{Store, StoreError};

/// How long a job keeps applying when it names no `ttl`.
pub const JOB_TTL_MS: u64 = 24 * 3_600 * 1_000;

fn ttl_ms(job: &Job) -> u64 {
    job.ttl
        .as_ref()
        .map(|d| d.seconds.max(0) as u64 * 1000 + d.nanos.max(0) as u64 / 1_000_000)
        .filter(|ms| *ms > 0)
        .unwrap_or(JOB_TTL_MS)
}

pub(crate) fn expires_ms(job: &Job) -> u64 {
    millis(job.create_time.as_ref()) + ttl_ms(job)
}

pub(crate) fn job_key(id: &str) -> String {
    format!("jobs/{id}")
}

pub(crate) fn state_key(id: &str) -> String {
    format!("job-states/{id}")
}

fn at(ms: u64) -> Timestamp {
    Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

fn millis(t: Option<&Timestamp>) -> u64 {
    t.map_or(0, |t| t.seconds as u64 * 1000 + t.nanos as u64 / 1_000_000)
}

/// The id (last segment) of a job name.
pub fn id_of(name: &str) -> &str {
    name.rsplit('/').next().unwrap_or(name)
}

/// The scheduling policy of a job: `max_concurrent` slots, applied nodes free theirs at
/// once, and failures never halt the rest.
pub(crate) fn policy(op: &Job) -> RolloutPolicy {
    RolloutPolicy {
        strategy: Some(Strategy::Rolling(Rolling {
            max_unavailable_percent: 100,
            max_concurrent: op.max_concurrent.max(1),
            pause_between_batches: None,
        })),
        health_gate: Some(HealthGate {
            max_failed_percent: 100,
            // One nanosecond: the scheduler treats a zero duration as "use the default".
            min_healthy_time: Some(Duration {
                seconds: 0,
                nanos: 1,
            }),
        }),
        ..Default::default()
    }
}

/// Stores a new job under `root` (the tenant name) and returns it with its name filled in.
pub async fn create(store: &Store, op: Job, now_ms: u64) -> Result<Job, StoreError> {
    create_with_id(store, ulid::Ulid::new().to_string(), op, now_ms).await
}

/// Like [`create`] with a caller-chosen id (a ULID). Creating the same id twice conflicts, which
/// is what makes a client's `request_id` an exact idempotency key: the id is the job's.
pub async fn create_with_id(
    store: &Store,
    id: String,
    mut op: Job,
    now_ms: u64,
) -> Result<Job, StoreError> {
    op.name = format!("{}/jobs/{id}", store.root());
    op.create_time = Some(at(now_ms));
    op.expire_time = Some(at(expires_ms(&op)));
    op.state = JobState::JobStateRunning as i32;
    op.pending = 0;
    op.granted = 0;
    op.completed = 0;
    op.failed = 0;
    store.create(&job_key(&id), 1, &op).await?;
    crate::catalog::touch(store, &format!("job {id}")).await?;
    let kind = op.spec.as_ref().map_or("unspecified", kind_label);
    metrics::counter!("tributary_jobs_created_total", "kind" => kind).increment(1);
    Ok(op)
}

/// Deletes the job and everything kept for it (state and results); returns whether it existed.
pub(crate) async fn delete(store: &Store, id: &str) -> Result<bool, StoreError> {
    // The job object is what listings and retention find the rest through, so it goes last: a
    // failure part way leaves a job that a later pass deletes completely.
    store.remove(&state_key(id)).await?;
    store.remove(&format!("job-results/{id}")).await?;
    let existed = store.remove(&job_key(id)).await? > 0;
    crate::catalog::touch(store, &format!("job {id}")).await?;
    Ok(existed)
}

/// Bounded metric label for a spec arm.
pub fn kind_label(spec: &Spec) -> &'static str {
    match spec {
        Spec::Restart(_) => "restart",
        Spec::Drain(_) => "drain",
        Spec::CollectDiagnostics(_) => "collect_diagnostics",
        Spec::PreviewFleet(_) => "preview_fleet",
        Spec::PruneJobs(_) => "prune_jobs",
    }
}

/// The job with its current counts and state at `now_ms`, and how many of the first
/// [`UNREACHED_SCAN`] enrolled nodes it still waits for.
pub async fn get(store: &Store, id: &str, now_ms: u64) -> Result<Option<Job>, StoreError> {
    load(store, id, now_ms, true).await
}

/// The job as a list shows it: [`get`] without counting unreached nodes, which reads node records
/// and would make a page cost the size of the fleet.
pub(crate) async fn summary(
    store: &Store,
    id: &str,
    now_ms: u64,
) -> Result<Option<Job>, StoreError> {
    load(store, id, now_ms, false).await
}

async fn load(
    store: &Store,
    id: &str,
    now_ms: u64,
    count_unreached: bool,
) -> Result<Option<Job>, StoreError> {
    let Some((_, mut op)) = store.latest::<Job>(&job_key(id)).await? else {
        return Ok(None);
    };
    let cancelled = op.state == JobState::JobStateCancelled as i32;
    let leader_job = op
        .spec
        .as_ref()
        .is_some_and(|s| target(s) == Target::Leader);
    let mut seen = std::collections::BTreeSet::new();
    if let Some((_, state)) = store.latest::<RolloutState>(&state_key(id)).await? {
        for (node, n) in &state.nodes {
            seen.insert(node.clone());
            match NodeStep::try_from(n.status) {
                Ok(NodeStep::NodeStepPending) => op.pending += 1,
                Ok(NodeStep::NodeStepGranted) => op.granted += 1,
                Ok(NodeStep::NodeStepApplied) => op.completed += 1,
                Ok(NodeStep::NodeStepFailed) => op.failed += 1,
                Ok(NodeStep::NodeStepUnspecified) | Err(_) => {}
            }
        }
    }
    if leader_job {
        // The control plane is the only "node": waiting until a replica takes it up.
        if seen.is_empty() {
            op.pending = 1;
        }
    } else if count_unreached {
        op.unreached = unreached(store, &op, &seen).await?;
    }
    let outstanding = op.pending + op.granted;
    let state = if cancelled {
        JobState::JobStateCancelled
    } else if outstanding > 0 && now_ms >= expires_ms(&op) {
        JobState::JobStateExpired
    } else if outstanding == 0 && op.completed + op.failed > 0 {
        JobState::JobStateCompleted
    } else if now_ms >= expires_ms(&op) {
        JobState::JobStateExpired
    } else {
        JobState::JobStateRunning
    };
    op.state = state as i32;
    Ok(Some(op))
}

/// Result key node name of a control-plane job.
pub(crate) const LEADER: &str = "leader";

/// How many enrolled nodes `unreached` looks at: its cost is this many node records, however large
/// the fleet is, so a fleet larger than this has more waiting nodes than the count says.
pub const UNREACHED_SCAN: usize = 1000;

/// Enrolled, unrevoked nodes among the first [`UNREACHED_SCAN`] (by id) whose labels the selector
/// matches that never checked in for the job. Selectors on self-reported facts cannot be judged
/// for a node that never reported, so those nodes are not counted.
async fn unreached(
    store: &Store,
    job: &Job,
    seen: &std::collections::BTreeSet<String>,
) -> Result<u32, StoreError> {
    let selector = job.selector.clone().unwrap_or_default();
    let mut count = 0;
    for id in store.names_after("nodes", "", UNREACHED_SCAN).await? {
        let Some(n) = crate::identity::get(store, &id).await? else {
            continue;
        };
        if n.revoked || seen.contains(&n.node_id) {
            continue;
        }
        let attrs = tributary_kernel::NodeAttributes {
            labels: n.labels.clone(),
            facts: Default::default(),
        };
        if tributary_kernel::matches(&selector, &attrs).unwrap_or(false) {
            count += 1;
        }
    }
    Ok(count)
}

/// Stops granting the job to more nodes. `None` when there is no such job; cancelling twice is
/// a no-op. Retries when another replica wrote first.
pub async fn cancel(store: &Store, id: &str, now_ms: u64) -> Result<Option<Job>, StoreError> {
    for _ in 0..5 {
        let Some((version, mut op)) = store.latest::<Job>(&job_key(id)).await? else {
            return Ok(None);
        };
        if op.state != JobState::JobStateCancelled as i32 {
            op.state = JobState::JobStateCancelled as i32;
            match store.append(&job_key(id), version, &op).await {
                Ok(_) => crate::catalog::touch(store, &format!("job {id}")).await?,
                Err(StoreError::Conflict { .. }) => continue,
                Err(e) => return Err(e),
            }
        }
        return get(store, id, now_ms).await;
    }
    Err(StoreError::Conflict {
        key: job_key(id),
        version: 0,
    })
}

/// What `retry` did.
#[derive(Debug)]
pub enum Retried {
    /// No such job.
    NoSuchJob,
    /// The job is cancelled or expired; retrying it would not run.
    Refused(JobState),
    /// Failed nodes were given a fresh set of attempts; the job as it reads now.
    Done(Box<Job>),
}

/// Gives every failed node (or the failed control-plane run) of a running or completed job a fresh
/// set of attempts. Nodes that completed are not run again. Cancelled and expired jobs refuse.
pub async fn retry(store: &Store, id: &str, now_ms: u64) -> Result<Retried, StoreError> {
    let Some(job) = get(store, id, now_ms).await? else {
        return Ok(Retried::NoSuchJob);
    };
    let state = JobState::try_from(job.state).unwrap_or(JobState::JobStateUnspecified);
    if matches!(
        state,
        JobState::JobStateCancelled | JobState::JobStateExpired
    ) {
        return Ok(Retried::Refused(state));
    }
    for _ in 0..5 {
        let Some((version, mut rollout)) = store.latest::<RolloutState>(&state_key(id)).await?
        else {
            return Ok(Retried::Done(Box::new(job)));
        };
        let mut changed = false;
        for n in rollout.nodes.values_mut() {
            if n.status == NodeStep::NodeStepFailed as i32 {
                n.status = NodeStep::NodeStepPending as i32;
                n.attempts = 0;
                n.not_before = None;
                n.detail.clear();
                changed = true;
            }
        }
        if changed {
            match store.append(&state_key(id), version, &rollout).await {
                Ok(_) => {}
                Err(StoreError::Conflict { .. }) => continue,
                Err(e) => return Err(e),
            }
        }
        return Ok(get(store, id, now_ms)
            .await?
            .map_or(Retried::NoSuchJob, |j| Retried::Done(Box::new(j))));
    }
    Err(StoreError::Conflict {
        key: state_key(id),
        version: 0,
    })
}

/// Where a job runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// On every selected node, delivered by heartbeat.
    Nodes,
    /// On the control plane (an asynchronous API call), claimed by a replica with a lease.
    Leader,
}

/// Where `spec` runs. The one place that knows which arms are node work and which are control work.
pub fn target(spec: &Spec) -> Target {
    match spec {
        Spec::Restart(_) | Spec::Drain(_) | Spec::CollectDiagnostics(_) => Target::Nodes,
        Spec::PreviewFleet(_) | Spec::PruneJobs(_) => Target::Leader,
    }
}

/// The heartbeat task kind and body of a node job; `None` for control-plane jobs. The agent
/// registers a handler per task action.
pub(crate) fn node_task(spec: &Spec) -> Option<(TaskKind, task::Action)> {
    Some(match spec {
        Spec::Restart(_) => (TaskKind::TaskKindRestart, task::Action::Restart(Restart {})),
        Spec::Drain(d) => (
            TaskKind::TaskKindDrain,
            task::Action::Drain(Drain {
                timeout: d.timeout.or(Some(Duration {
                    seconds: 30,
                    nanos: 0,
                })),
            }),
        ),
        Spec::CollectDiagnostics(_) => (
            TaskKind::TaskKindCollectDiagnostics,
            task::Action::CollectDiagnostics(CollectDiagnostics {}),
        ),
        Spec::PreviewFleet(_) | Spec::PruneJobs(_) => return None,
    })
}

/// Wait before a failed node tries again: 5 s after the first failure, doubling, at most 5 minutes.
pub(crate) fn backoff_ms(attempts: u32) -> u64 {
    let wait = backoff_ceiling(
        std::time::Duration::from_secs(5),
        std::time::Duration::from_secs(300),
        attempts,
    );
    u64::try_from(wait.as_millis()).unwrap_or(u64::MAX)
}

/// How many grants one node may get before the job gives up on it.
pub(crate) const DEFAULT_MAX_ATTEMPTS: u32 = 3;

/// Marks nodes that were granted `max_attempts` times and are pending again or whose last grant
/// lapsed (no result) as failed, so a node that keeps losing the job stops holding a slot.
pub(crate) fn exhaust(state: &mut RolloutState, job: &Job, now_ms: u64) {
    let max = attempts_limit(job);
    for n in state.nodes.values_mut() {
        let lapsed = n.status == NodeStep::NodeStepPending as i32
            || (n.status == NodeStep::NodeStepGranted as i32
                && millis(n.grant_expires.as_ref()) <= now_ms);
        if lapsed && n.attempts >= max {
            n.grant_id.clear();
            n.grant_expires = None;
            n.status = NodeStep::NodeStepFailed as i32;
            n.detail = format!("no result after {max} attempts");
        }
    }
}

fn result_key(job: &str, node: &str) -> String {
    format!("job-results/{job}/{node}")
}

/// Keeps what the node reported, one object per node so a large fleet does not grow one record.
/// A repeated report of the same grant never reaches here: the grant is consumed first.
pub(crate) async fn record_result(
    store: &Store,
    job: &str,
    node: &str,
    ok: bool,
    detail: &str,
    output: &[u8],
    now_ms: u64,
) -> Result<(), StoreError> {
    let result = JobResult {
        name: format!("{}/jobs/{job}/results/{node}", store.root()),
        node_id: node.to_owned(),
        succeeded: ok,
        detail: detail.to_owned(),
        output: output.to_vec().into(),
        finish_time: Some(at(now_ms)),
    };
    // Every attempt is kept as a new version; the newest is what readers see.
    for _ in 0..5 {
        let written = match store.latest::<JobResult>(&result_key(job, node)).await? {
            None => store.create(&result_key(job, node), 1, &result).await,
            Some((v, _)) => store
                .append(&result_key(job, node), v, &result)
                .await
                .map(|_| ()),
        };
        match written {
            Ok(()) => return Ok(()),
            Err(StoreError::Conflict { .. }) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(StoreError::Conflict {
        key: result_key(job, node),
        version: 0,
    })
}

/// What `node` reported for `job`.
pub(crate) async fn result_of(
    store: &Store,
    job: &str,
    node: &str,
) -> Result<Option<JobResult>, StoreError> {
    Ok(store
        .latest::<JobResult>(&result_key(job, node))
        .await?
        .map(|(_, r)| r))
}

/// The collection of a job's results, by node id.
pub(crate) fn results_prefix(job: &str) -> String {
    format!("job-results/{job}")
}

/// Every result of the job, by node id (tests read whole collections; the API pages).
#[cfg(test)]
pub(crate) async fn results(store: &Store, job: &str) -> Result<Vec<JobResult>, StoreError> {
    let mut out = Vec::new();
    for node in store.children(&results_prefix(job)).await? {
        out.extend(result_of(store, job, &node).await?);
    }
    Ok(out)
}

async fn max_attempts(store: &Store, id: &str) -> Result<u32, StoreError> {
    let job = store.latest::<Job>(&job_key(id)).await?;
    Ok(job.map_or(DEFAULT_MAX_ATTEMPTS, |(_, j)| attempts_limit(&j)))
}

fn attempts_limit(job: &Job) -> u32 {
    if job.max_attempts == 0 {
        DEFAULT_MAX_ATTEMPTS
    } else {
        job.max_attempts
    }
}

/// Records a node's result for the job whose outstanding grant is `grant_id`; returns
/// whether a job was found. Retries when another replica wrote first.
pub(crate) async fn complete(
    store: &Store,
    node_id: &str,
    grant_id: &str,
    ok: bool,
    detail: &str,
    output: &[u8],
    now_ms: u64,
) -> Result<bool, StoreError> {
    for id in store.children("job-states").await? {
        for _ in 0..5 {
            let Some((version, mut state)) = store.latest::<RolloutState>(&state_key(&id)).await?
            else {
                break;
            };
            let Some(entry) = state.nodes.get_mut(node_id) else {
                break;
            };
            if entry.grant_id != grant_id || entry.status != NodeStep::NodeStepGranted as i32 {
                break;
            }
            let retry = !ok && entry.attempts < max_attempts(store, &id).await?;
            entry.status = if ok {
                NodeStep::NodeStepApplied as i32
            } else if retry {
                NodeStep::NodeStepPending as i32
            } else {
                NodeStep::NodeStepFailed as i32
            };
            entry.not_before = retry.then(|| at(now_ms + backoff_ms(entry.attempts)));
            entry.applied_at = Some(at(now_ms));
            entry.detail = detail.to_owned();
            entry.grant_id.clear();
            entry.grant_expires = None;
            match store.append(&state_key(&id), version, &state).await {
                Ok(_) => {
                    let outcome = match (ok, retry) {
                        (true, _) => "ok",
                        (false, true) => "retry",
                        (false, false) => "failed",
                    };
                    metrics::counter!("tributary_job_attempts_total", "outcome" => outcome)
                        .increment(1);
                    record_result(store, &id, node_id, ok, detail, output, now_ms).await?;
                    return Ok(true);
                }
                Err(StoreError::Conflict { .. }) => continue,
                Err(e) => return Err(e),
            }
        }
    }
    Ok(false)
}

/// Spec arms for tests.
#[cfg(test)]
pub(crate) mod specs {
    use tributary_proto::fleet::v1::job::Spec;
    use tributary_proto::fleet::v1::{CollectDiagnosticsSpec, DrainSpec, RestartSpec};

    pub(crate) fn restart() -> Spec {
        Spec::Restart(RestartSpec {})
    }
    pub(crate) fn drain() -> Spec {
        Spec::Drain(DrainSpec {
            timeout: Some(prost_types::Duration {
                seconds: 7,
                nanos: 0,
            }),
        })
    }
    pub(crate) fn diagnostics() -> Spec {
        Spec::CollectDiagnostics(CollectDiagnosticsSpec {})
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use tributary_proto::fleet::prv::NodeRollout;
    use tributary_proto::fleet::v1::NodeSelector;

    use super::*;

    fn store() -> Store {
        Store::new(Arc::new(InMemory::new()), "tenants/acme")
    }

    async fn enrol(s: &Store, node: &str, role: &str) {
        let labels: BTreeMap<String, String> = [("role".to_owned(), role.to_owned())].into();
        let token = crate::identity::create_token(s, labels, 0, 1_000_000, 0)
            .await
            .unwrap();
        crate::identity::enroll(s, &token, node, 1).await.unwrap();
    }

    #[test]
    fn a_failed_node_waits_5_seconds_doubling_to_5_minutes() {
        let waits: Vec<u64> = [0, 1, 2, 3, 6, 7, 40].map(backoff_ms).into();
        assert_eq!(
            waits,
            [5_000, 5_000, 10_000, 20_000, 160_000, 300_000, 300_000]
        );
    }

    #[tokio::test]
    async fn enrolled_matching_nodes_that_never_checked_in_are_unreached() {
        let s = store();
        enrol(&s, "e1", "edge").await;
        enrol(&s, "e2", "edge").await;
        enrol(&s, "g1", "gateway").await;
        let job = create(
            &s,
            Job {
                spec: Some(specs::restart()),
                selector: Some(NodeSelector {
                    match_labels: [("role".to_owned(), "edge".to_owned())].into(),
                    requirements: vec![],
                }),
                ..Default::default()
            },
            10,
        )
        .await
        .unwrap();
        let id = id_of(&job.name).to_owned();
        assert_eq!(get(&s, &id, 11).await.unwrap().unwrap().unreached, 2);
        // e1 checks in; only e2 is still unreached. A revoked node is not counted.
        let mut state = RolloutState::default();
        state.nodes.insert(
            "e1".to_owned(),
            NodeRollout {
                status: NodeStep::NodeStepPending as i32,
                ..Default::default()
            },
        );
        s.create(&state_key(&id), 1, &state).await.unwrap();
        assert_eq!(get(&s, &id, 12).await.unwrap().unwrap().unreached, 1);
        crate::identity::revoke(&s, "e2").await.unwrap();
        assert_eq!(get(&s, &id, 13).await.unwrap().unwrap().unreached, 0);
    }

    /// An in-memory store that refuses to delete anything under a path part, once told to.
    #[derive(Debug, Default)]
    struct RefuseDelete {
        inner: InMemory,
        part: std::sync::Mutex<Option<String>>,
    }

    impl std::fmt::Display for RefuseDelete {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("RefuseDelete")
        }
    }

    #[tonic::async_trait]
    impl object_store::ObjectStore for RefuseDelete {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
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
            self.inner.get_opts(location, options).await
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
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            use futures::StreamExt;
            let part = self.part.lock().unwrap().clone();
            let allowed = locations.map(move |l| match (l, &part) {
                (Ok(l), Some(part)) if l.as_ref().contains(part.as_str()) => {
                    Err(object_store::Error::Generic {
                        store: "RefuseDelete",
                        source: "delete refused".into(),
                    })
                }
                (l, _) => l,
            });
            self.inner.delete_stream(allowed.boxed())
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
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
    async fn a_delete_that_fails_part_way_leaves_the_job_for_the_next_pass_to_finish() {
        let backend = Arc::new(RefuseDelete::default());
        let s = Store::new(backend.clone(), "tenants/acme");
        let job = create(
            &s,
            Job {
                spec: Some(specs::restart()),
                ..Default::default()
            },
            10,
        )
        .await
        .unwrap();
        let id = id_of(&job.name).to_owned();
        s.create(&state_key(&id), 1, &RolloutState::default())
            .await
            .unwrap();
        s.create(&format!("job-results/{id}/n1"), 1, &RolloutState::default())
            .await
            .unwrap();
        *backend.part.lock().unwrap() = Some("job-results".into());
        assert!(delete(&s, &id).await.is_err());
        // Listings and retention still find it, so a later pass can finish.
        assert_eq!(s.children("jobs").await.unwrap(), std::slice::from_ref(&id));
        *backend.part.lock().unwrap() = None;
        assert!(delete(&s, &id).await.unwrap());
        assert!(s.children("jobs").await.unwrap().is_empty());
        assert!(s.children("job-results").await.unwrap().is_empty());
        assert!(s.children("job-states").await.unwrap().is_empty());
    }

    #[test]
    fn a_node_whose_grants_keep_lapsing_fails_after_max_attempts() {
        let job = Job {
            max_attempts: 2,
            ..Default::default()
        };
        let mut state = RolloutState::default();
        let node = |status: NodeStep, attempts: u32, expires_ms: u64| NodeRollout {
            status: status as i32,
            attempts,
            grant_expires: Some(at(expires_ms)),
            ..Default::default()
        };
        state
            .nodes
            .insert("tried-once".into(), node(NodeStep::NodeStepPending, 1, 0));
        state
            .nodes
            .insert("tried-twice".into(), node(NodeStep::NodeStepPending, 2, 0));
        state
            .nodes
            .insert("live".into(), node(NodeStep::NodeStepGranted, 2, 9_000));
        state
            .nodes
            .insert("lapsed".into(), node(NodeStep::NodeStepGranted, 2, 100));
        exhaust(&mut state, &job, 1_000);
        let status = |n: &str| state.nodes[n].status;
        assert_eq!(status("tried-once"), NodeStep::NodeStepPending as i32);
        assert_eq!(status("tried-twice"), NodeStep::NodeStepFailed as i32);
        assert_eq!(status("live"), NodeStep::NodeStepGranted as i32);
        assert_eq!(status("lapsed"), NodeStep::NodeStepFailed as i32);
        assert_eq!(state.nodes["lapsed"].detail, "no result after 2 attempts");
    }
}
