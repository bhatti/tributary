// SPDX-License-Identifier: AGPL-3.0-or-later
//! Jobs that run on the control plane: the asynchronous half of the Admin API.
//!
//! Theory of operation: a leader job is the same stored `Job` as a fleet job, with a spec arm whose
//! [`jobs::target`] is `Leader`. The control plane is one pseudo-node named `leader` in the job's
//! ordinary per-node state, so a replica "checks in" for it, receives an expiring grant and runs the
//! handler; the result goes through `jobs::complete` like a node's. Attempts, retry backoff,
//! giving up, manual retry and cancel are therefore the fleet-job mechanism, not a second one. A
//! replica that dies mid-run lets its grant lapse and another replica runs the job again (at least
//! once). Nothing assumes a replica stays up: all state is in the store and the runner is a
//! periodic `run_pending` call.

use std::time::Duration;

use tributary_config::ConfigError;
use tributary_kernel::{check_in, start_rollout, NodeAttributes, NodeView};
use tributary_proto::config::v1::Capability;
use tributary_proto::fleet::prv::{ConfigState, NodeStep, RolloutState};
use tributary_proto::fleet::v1::job::Spec;
use tributary_proto::fleet::v1::{JobState, PruneJobsSpec};

use crate::catalog::{groups, pinned_versions};
use crate::jobs::{self, Target};
use crate::{identity, Store, StoreError};

/// Largest result a job may keep (matches `JobResult.output`).
const MAX_OUTPUT: usize = 65_536;
/// Times a pass re-reads the state after another replica wrote first.
const WRITE_ATTEMPTS: usize = 5;

/// Takes the job for this pass if it is due: the control plane is one pseudo-node (`leader`) in the
/// same per-node state a fleet job uses, so attempts, backoff, give-up, retry and cancel are the
/// one mechanism. Returns the grant id when this replica should run it now. A grant another replica
/// holds (not yet expired) is left alone; an expired one (that replica died) is granted anew.
async fn take(
    store: &Store,
    job: &tributary_proto::fleet::v1::Job,
    now_ms: u64,
    lease: Duration,
) -> Result<Option<String>, StoreError> {
    let id = jobs::id_of(&job.name);
    let key = jobs::state_key(id);
    let policy = jobs::policy(job);
    for _ in 0..WRITE_ATTEMPTS {
        let (version, mut state, fresh) = match store.latest::<RolloutState>(&key).await? {
            Some((v, s)) => (v, s, false),
            None => (0, start_rollout(&job.name, "", &policy, now_ms), true),
        };
        let held = state.nodes.get(jobs::LEADER).is_some_and(|n| {
            n.status == NodeStep::NodeStepGranted as i32
                && n.grant_expires
                    .as_ref()
                    .map_or(0, |t| t.seconds as u64 * 1000 + t.nanos as u64 / 1_000_000)
                    > now_ms
        });
        if held {
            return Ok(None);
        }
        let before = state.clone();
        jobs::exhaust(&mut state, job, now_ms);
        let attrs = NodeAttributes::default();
        let running = ConfigState::default();
        let view = NodeView {
            id: jobs::LEADER,
            attributes: &attrs,
            state: &running,
            desired_sha256: id,
        };
        let grant = check_in(&mut state, &policy, &view, now_ms, lease, || {
            ulid::Ulid::new().to_string()
        });
        if fresh || state != before {
            match store.append(&key, version, &state).await {
                Ok(_) => {}
                Err(StoreError::Conflict { .. }) => continue,
                Err(e) => return Err(e),
            }
        }
        return Ok(grant.map(|g| g.id));
    }
    Ok(None)
}

/// Runs every due, uncancelled, unexpired control-plane job this replica can take once; returns
/// how many ran. Call it periodically; `lease` is how long a replica may hold a run before another
/// may take over.
pub async fn run_pending(store: &Store, now_ms: u64, lease: Duration) -> Result<usize, StoreError> {
    let mut ran = 0;
    for id in store.children("jobs").await? {
        let Some(job) = jobs::get(store, &id, now_ms).await? else {
            continue;
        };
        let Some(spec) = job.spec.as_ref() else {
            continue;
        };
        if jobs::target(spec) != Target::Leader || job.state != JobState::JobStateRunning as i32 {
            continue;
        }
        let Some(grant) = take(store, &job, now_ms, lease).await? else {
            continue;
        };
        let (ok, detail, output) = handle(store, spec, now_ms).await?;
        jobs::complete(store, jobs::LEADER, &grant, ok, &detail, &output, now_ms).await?;
        ran += 1;
    }
    Ok(ran)
}

/// Runs [`run_pending`] every `every` until `stop` resolves. A failed pass is logged and retried
/// on the next tick; the store is the only state, so nothing is lost by skipping one.
pub async fn serve(
    store: Store,
    clock: crate::admin::Clock,
    every: std::time::Duration,
    lease: std::time::Duration,
    stop: impl std::future::Future<Output = ()>,
) {
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tokio::pin!(stop);
    loop {
        tokio::select! {
            () = &mut stop => return,
            _ = tick.tick() => {}
        }
        if let Err(error) = run_pending(&store, clock(), lease).await {
            tracing::warn!(%error, "control-plane job pass failed");
        }
    }
}

/// The handler for each control-plane spec arm. Node arms are never claimed here.
async fn handle(
    store: &Store,
    spec: &Spec,
    now_ms: u64,
) -> Result<(bool, String, Vec<u8>), StoreError> {
    match spec {
        Spec::PreviewFleet(_) => preview_fleet(store).await,
        Spec::PruneJobs(p) => prune_jobs(store, p, now_ms).await,
        Spec::Restart(_) | Spec::Drain(_) | Spec::CollectDiagnostics(_) => {
            Ok((false, "not a control-plane job".to_owned(), Vec::new()))
        }
    }
}

/// Retention when a prune job names none.
const DEFAULT_RETENTION_MS: u64 = 7 * 24 * 3_600 * 1_000;

/// Deletes jobs that are no longer running and were created more than the retention ago. A running
/// job (the prune job itself included) is never touched.
async fn prune_jobs(
    store: &Store,
    spec: &PruneJobsSpec,
    now_ms: u64,
) -> Result<(bool, String, Vec<u8>), StoreError> {
    let retention = spec.retention.as_ref().map_or(DEFAULT_RETENTION_MS, |d| {
        (d.seconds.max(0) as u64) * 1000 + (d.nanos.max(0) as u64) / 1_000_000
    });
    let mut removed = 0u32;
    for id in store.children("jobs").await? {
        let Some(job) = jobs::get(store, &id, now_ms).await? else {
            continue;
        };
        let created = job
            .create_time
            .as_ref()
            .map_or(0, |t| t.seconds as u64 * 1000 + t.nanos as u64 / 1_000_000);
        if job.state != JobState::JobStateRunning as i32
            && created.saturating_add(retention) <= now_ms
            && jobs::delete(store, &id).await?
        {
            removed += 1;
        }
    }
    Ok((true, format!("{removed} jobs removed"), Vec::new()))
}

/// Composes the config of every enrolled, unrevoked node from the current groups, one line each.
async fn preview_fleet(store: &Store) -> Result<(bool, String, Vec<u8>), StoreError> {
    let all = groups(store).await?;
    let versions = pinned_versions(store, &all).await?;
    let nodes = match identity::nodes(store).await {
        Ok(n) => n,
        Err(identity::IdentityError::Store(e)) => return Err(e),
        Err(_) => Vec::new(),
    };
    let caps = [Capability::CapabilityData];
    let (mut text, mut checked, mut problems) = (String::new(), 0u32, 0u32);
    let mut truncated = 0u32;
    for n in nodes.iter().filter(|n| !n.revoked) {
        checked += 1;
        let attrs = NodeAttributes {
            labels: n.labels.clone(),
            facts: Default::default(),
        };
        let line = match tributary_config::preview(&attrs, &caps, &all, &versions) {
            Ok(p) => format!("node={} groups={} ok\n", n.node_id, p.matched_groups.len()),
            Err(ConfigError::Conflicts(found)) => {
                problems += 1;
                format!("node={} conflicts={}\n", n.node_id, found.len())
            }
            Err(e) => {
                problems += 1;
                format!("node={} error={e}\n", n.node_id)
            }
        };
        if text.len() + line.len() <= MAX_OUTPUT - 64 {
            text.push_str(&line);
        } else {
            truncated += 1;
        }
    }
    if truncated > 0 {
        text.push_str(&format!("... and {truncated} more nodes\n"));
    }
    Ok((
        true,
        format!("{checked} nodes previewed, {problems} with problems"),
        text.into_bytes(),
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use tributary_proto::fleet::v1::PreviewFleetSpec;
    use tributary_proto::fleet::v1::{job::Spec, Job};

    use super::*;

    const LEASE: Duration = Duration::from_secs(10);

    fn store() -> Store {
        Store::new(Arc::new(InMemory::new()), "tenants/acme")
    }

    async fn preview_job(s: &Store, now: u64) -> String {
        let job = Job {
            spec: Some(Spec::PreviewFleet(PreviewFleetSpec {})),
            ..Default::default()
        };
        let made = jobs::create(s, job, now).await.unwrap();
        jobs::id_of(&made.name).to_owned()
    }

    async fn enrol(s: &Store, node: &str, role: &str) {
        let labels: BTreeMap<String, String> = [("role".to_owned(), role.to_owned())].into();
        let token = identity::create_token(s, labels, 0, 1_000_000, 0)
            .await
            .unwrap();
        identity::enroll(s, &token, node, 1).await.unwrap();
    }

    #[tokio::test]
    async fn a_control_plane_job_runs_once_and_reads_back_as_completed() {
        let s = store();
        enrol(&s, "n1", "edge").await;
        enrol(&s, "n2", "edge").await;
        let id = preview_job(&s, 10).await;
        assert_eq!(jobs::get(&s, &id, 11).await.unwrap().unwrap().pending, 1);
        assert_eq!(run_pending(&s, 20, LEASE).await.unwrap(), 1);
        // Done: no replica runs it again.
        assert_eq!(run_pending(&s, 30, LEASE).await.unwrap(), 0);
        let job = jobs::get(&s, &id, 31).await.unwrap().unwrap();
        assert_eq!(job.state, JobState::JobStateCompleted as i32);
        assert_eq!((job.completed, job.failed, job.pending), (1, 0, 0));
        // An unreached count only makes sense for nodes.
        assert_eq!(job.unreached, 0);
        let results = jobs::results(&s, &id).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].node_id, jobs::LEADER);
        assert_eq!(results[0].detail, "2 nodes previewed, 0 with problems");
        let text = String::from_utf8(results[0].output.to_vec()).unwrap();
        assert_eq!(text, "node=n1 groups=0 ok\nnode=n2 groups=0 ok\n");
    }

    #[tokio::test]
    async fn a_live_grant_keeps_other_replicas_off_and_a_lapsed_one_hands_the_job_over() {
        let s = store();
        let id = preview_job(&s, 10).await;
        // Replica a takes it and "crashes" before reporting.
        let grant = take(
            &s,
            &jobs::get(&s, &id, 20).await.unwrap().unwrap(),
            20,
            LEASE,
        )
        .await
        .unwrap();
        assert!(grant.is_some());
        assert_eq!(run_pending(&s, 25, LEASE).await.unwrap(), 0, "b stays off");
        // After the lease lapses b takes over and finishes the job.
        assert_eq!(run_pending(&s, 20 + 10_000, LEASE).await.unwrap(), 1);
        let job = jobs::get(&s, &id, 20_002).await.unwrap().unwrap();
        assert_eq!(job.state, JobState::JobStateCompleted as i32);
    }

    #[tokio::test]
    async fn a_failed_run_is_retried_after_a_backoff_then_given_up_and_can_be_retried_by_hand() {
        let s = store();
        let id = preview_job(&s, 10).await;
        let take_now = |now| {
            let s = s.clone();
            let id = id.clone();
            async move {
                let job = jobs::get(&s, &id, now).await.unwrap().unwrap();
                take(&s, &job, now, LEASE).await.unwrap()
            }
        };
        // Attempt 1 fails: pending again, but not before its backoff.
        let g1 = take_now(20).await.unwrap();
        jobs::complete(&s, jobs::LEADER, &g1, false, "boom", b"", 21)
            .await
            .unwrap();
        assert!(take_now(22).await.is_none(), "still backing off");
        // Attempts 2 and 3 fail; the third is final.
        let g2 = take_now(21 + 5_000).await.unwrap();
        jobs::complete(&s, jobs::LEADER, &g2, false, "boom", b"", 5_100)
            .await
            .unwrap();
        let g3 = take_now(5_100 + 10_000).await.unwrap();
        jobs::complete(&s, jobs::LEADER, &g3, false, "boom", b"", 15_200)
            .await
            .unwrap();
        assert!(take_now(1_000_000).await.is_none());
        let job = jobs::get(&s, &id, 1_000_000).await.unwrap().unwrap();
        assert_eq!((job.failed, job.pending), (1, 0));
        assert_eq!(job.state, JobState::JobStateCompleted as i32);
        // A manual retry starts over and a replica finishes it.
        assert!(matches!(
            jobs::retry(&s, &id, 1_000_001).await.unwrap(),
            jobs::Retried::Done(_)
        ));
        assert_eq!(run_pending(&s, 1_000_002, LEASE).await.unwrap(), 1);
        let job = jobs::get(&s, &id, 1_000_003).await.unwrap().unwrap();
        assert_eq!((job.completed, job.failed), (1, 0));
    }

    #[tokio::test]
    async fn a_cancelled_control_plane_job_never_runs_and_cannot_be_retried() {
        let s = store();
        let id = preview_job(&s, 10).await;
        jobs::cancel(&s, &id, 11).await.unwrap();
        assert_eq!(run_pending(&s, 20, LEASE).await.unwrap(), 0);
        let job = jobs::get(&s, &id, 21).await.unwrap().unwrap();
        assert_eq!(job.state, JobState::JobStateCancelled as i32);
        assert!(matches!(
            jobs::retry(&s, &id, 22).await.unwrap(),
            jobs::Retried::Refused(JobState::JobStateCancelled)
        ));
    }

    #[tokio::test]
    async fn a_job_past_its_ttl_is_not_run_or_retried() {
        let s = store();
        let made = jobs::create(
            &s,
            Job {
                spec: Some(Spec::PreviewFleet(PreviewFleetSpec {})),
                ttl: Some(prost_types::Duration {
                    seconds: 1,
                    nanos: 0,
                }),
                ..Default::default()
            },
            0,
        )
        .await
        .unwrap();
        let id = jobs::id_of(&made.name);
        assert_eq!(run_pending(&s, 5_000, LEASE).await.unwrap(), 0);
        let job = jobs::get(&s, id, 5_000).await.unwrap().unwrap();
        assert_eq!(job.state, JobState::JobStateExpired as i32);
        assert!(matches!(
            jobs::retry(&s, id, 5_001).await.unwrap(),
            jobs::Retried::Refused(JobState::JobStateExpired)
        ));
    }

    #[tokio::test]
    async fn pruning_removes_finished_jobs_past_retention_and_keeps_the_rest() {
        let s = store();
        let day = 24 * 3_600 * 1_000u64;
        let spec = PruneJobsSpec {
            retention: Some(prost_types::Duration {
                seconds: 7 * 24 * 3_600,
                nanos: 0,
            }),
        };
        let old_done = preview_job(&s, 0).await;
        run_pending(&s, 10, LEASE).await.unwrap();
        let old_cancelled = preview_job(&s, 20).await;
        jobs::cancel(&s, &old_cancelled, 21).await.unwrap();
        // Finished, but younger than the retention.
        let recent = preview_job(&s, 8 * day).await;
        run_pending(&s, 8 * day + 1, LEASE).await.unwrap();
        // Still running (created just now, not yet claimed).
        let running = preview_job(&s, 8 * day + 2).await;
        let now = 8 * day + 3;
        let (ok, detail, _) = prune_jobs(&s, &spec, now).await.unwrap();
        assert!(ok);
        assert_eq!(detail, "2 jobs removed");
        assert!(jobs::get(&s, &old_done, now).await.unwrap().is_none());
        assert!(jobs::get(&s, &old_cancelled, now).await.unwrap().is_none());
        assert!(jobs::results(&s, &old_done).await.unwrap().is_empty());
        assert!(jobs::get(&s, &recent, now).await.unwrap().is_some());
        assert!(jobs::get(&s, &running, now).await.unwrap().is_some());
        // Nothing left to prune the second time.
        assert_eq!(
            prune_jobs(&s, &spec, now).await.unwrap().1,
            "0 jobs removed"
        );
    }

    #[tokio::test]
    async fn a_prune_job_runs_like_any_control_plane_job() {
        let s = store();
        let old = preview_job(&s, 0).await;
        run_pending(&s, 10, LEASE).await.unwrap();
        let day = 24 * 3_600 * 1_000u64;
        let made = jobs::create(
            &s,
            Job {
                spec: Some(Spec::PruneJobs(PruneJobsSpec::default())),
                ..Default::default()
            },
            8 * day,
        )
        .await
        .unwrap();
        assert_eq!(run_pending(&s, 8 * day + 1, LEASE).await.unwrap(), 1);
        assert!(jobs::get(&s, &old, 8 * day + 2).await.unwrap().is_none());
        let id = jobs::id_of(&made.name);
        let results = jobs::results(&s, id).await.unwrap();
        assert_eq!(results[0].detail, "1 jobs removed");
    }
}
