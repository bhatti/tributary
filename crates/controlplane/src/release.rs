// SPDX-License-Identifier: AGPL-3.0-or-later
//! Releases: the immutable snapshot of what a group applies.
//!
//! Theory of operation: every change to a group's fragments, software version or rollout policy
//! creates a release (`releases/{group}/{ulid}`, a log); a selector or display-name change does
//! not, because it changes who is selected, not what they run. The stored record holds the
//! snapshot and the operator-visible state (`PENDING`, `PAUSED`, `ROLLED_BACK`, `COMPLETED`).
//! While a release is the group's current one, the state shown is derived from the rollout state
//! the scheduler keeps, so progress has one source of truth. A paused release stops new grants;
//! it never edits the rollout. A release that fails its health gate is `FAILED`; the way out is a
//! rollback or a new release, because the failing nodes would report the same failure again.

use tributary_proto::fleet::prv::{RolloutHeader, RolloutPhase};
use tributary_proto::fleet::v1::{Convergence, Group, Release, ReleaseState};

use crate::catalog::{rollout_key, short};
use crate::{Store, StoreError};

pub(crate) fn release_key(group: &str, ulid: &str) -> String {
    format!("{}/{ulid}", releases_prefix(group))
}

/// The collection of the releases of a group (ULID names, oldest first).
pub(crate) fn releases_prefix(group: &str) -> String {
    format!("releases/{group}")
}

fn timestamp_of(ulid: &str) -> Option<prost_types::Timestamp> {
    let ms = ulid::Ulid::from_string(ulid).ok()?.timestamp_ms();
    Some(prost_types::Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    })
}

fn same_snapshot(release: &Release, group: &Group) -> bool {
    release.fragments == group.fragments
        && release.software_version == group.desired_software_version
        && release.rollout == group.rollout
}

/// The newest release of `group_id` and its id.
pub async fn current(
    store: &Store,
    group_id: &str,
) -> Result<Option<(String, Release)>, StoreError> {
    let Some(ulid) = store.children(&format!("releases/{group_id}")).await?.pop() else {
        return Ok(None);
    };
    Ok(get(store, group_id, &ulid).await?.map(|r| (ulid, r)))
}

/// The stored record of one release.
pub async fn get(store: &Store, group_id: &str, ulid: &str) -> Result<Option<Release>, StoreError> {
    Ok(store
        .latest::<Release>(&release_key(group_id, ulid))
        .await?
        .map(|(_, r)| r))
}

/// Every release of `group_id`, oldest first.
pub async fn list(store: &Store, group_id: &str) -> Result<Vec<(String, Release)>, StoreError> {
    let mut out = Vec::new();
    for ulid in store.children(&format!("releases/{group_id}")).await? {
        if let Some(r) = get(store, group_id, &ulid).await? {
            out.push((ulid, r));
        }
    }
    Ok(out)
}

/// Records a new state (and its reason) as the next version of the release's log; `None` if
/// there is no such release.
pub async fn set_state(
    store: &Store,
    group_id: &str,
    ulid: &str,
    state: ReleaseState,
    reason: &str,
) -> Result<Option<Release>, StoreError> {
    let key = release_key(group_id, ulid);
    let Some((version, mut release)) = store.latest::<Release>(&key).await? else {
        return Ok(None);
    };
    release.state = state as i32;
    release.state_reason = reason.to_owned();
    store.append(&key, version, &release).await?;
    crate::catalog::touch(store, &format!("release {group_id}")).await?;
    Ok(Some(release))
}

/// Whether the group's current release is paused (the scheduler grants nothing then).
pub async fn paused(store: &Store, group_id: &str) -> Result<bool, StoreError> {
    Ok(current(store, group_id)
        .await?
        .is_some_and(|(_, r)| r.state == ReleaseState::ReleaseStatePaused as i32))
}

/// Creates a release for `group` when its snapshot differs from the newest one, and settles the
/// release it supersedes. `prior_etag` is the etag the group had before this revision.
pub(crate) async fn record(
    store: &Store,
    group: &Group,
    prior_etag: Option<&str>,
) -> Result<(), StoreError> {
    let id = short(&group.name);
    let latest = current(store, id).await?;
    if latest
        .as_ref()
        .is_some_and(|(_, r)| same_snapshot(r, group))
    {
        return Ok(());
    }
    if let (Some((ulid, r)), Some(etag)) = (&latest, prior_etag) {
        supersede(store, id, ulid, r, etag).await?;
    }
    let ulid = next_id(latest.as_ref().map(|(u, _)| u.as_str())).to_string();
    let release = Release {
        name: format!("{}/releases/{ulid}", group.name),
        fragments: group.fragments.clone(),
        software_version: group.desired_software_version.clone(),
        rollout: group.rollout.clone(),
        state: ReleaseState::ReleaseStatePending as i32,
        state_reason: String::new(),
        previous: latest.map(|(_, r)| r.name).unwrap_or_default(),
        progress: None,
        create_time: timestamp_of(&ulid),
    };
    store.create(&release_key(id, &ulid), 1, &release).await?;
    crate::catalog::touch(store, &format!("release {id}")).await
}

/// A new id that sorts after `last`: ids created in the same millisecond are not ordered by
/// `Ulid::new`, and the newest release is the greatest id.
fn next_id(last: Option<&str>) -> ulid::Ulid {
    let fresh = ulid::Ulid::new();
    match last.and_then(|l| ulid::Ulid::from_string(l).ok()) {
        Some(l) if l >= fresh => l.increment().unwrap_or(fresh),
        Some(_) | None => fresh,
    }
}

/// A release that gets replaced is settled: `COMPLETED` if it finished, else `ROLLED_BACK`.
async fn supersede(
    store: &Store,
    group_id: &str,
    ulid: &str,
    release: &Release,
    etag: &str,
) -> Result<(), StoreError> {
    let open = release.state == ReleaseState::ReleaseStatePending as i32
        || release.state == ReleaseState::ReleaseStatePaused as i32;
    if !open {
        return Ok(());
    }
    let rollout = store
        .latest::<RolloutHeader>(&rollout_key(group_id))
        .await?
        .map(|(_, s)| s)
        .filter(|s| s.version == etag);
    let done = rollout.is_some_and(|s| s.phase == RolloutPhase::RolloutPhaseComplete as i32);
    let (state, reason) = if done {
        (ReleaseState::ReleaseStateCompleted, "")
    } else {
        (
            ReleaseState::ReleaseStateRolledBack,
            "superseded before it completed",
        )
    };
    set_state(store, group_id, ulid, state, reason).await?;
    Ok(())
}

/// The release as an operator sees it: while it is the group's current one and not paused or
/// rolled back, its state and progress come from the rollout.
pub fn view(mut release: Release, is_current: bool, rollout: Option<&RolloutHeader>) -> Release {
    let Some(rollout) = rollout.filter(|_| is_current) else {
        return release;
    };
    release.progress = Some(convergence(rollout));
    if release.state != ReleaseState::ReleaseStatePending as i32 {
        return release;
    }
    let (state, reason) = match RolloutPhase::try_from(rollout.phase) {
        Ok(RolloutPhase::RolloutPhaseCanary | RolloutPhase::RolloutPhaseBaking) => {
            (ReleaseState::ReleaseStateCanary, "")
        }
        Ok(RolloutPhase::RolloutPhaseRolling) => (ReleaseState::ReleaseStateRolling, ""),
        Ok(RolloutPhase::RolloutPhaseComplete) => (ReleaseState::ReleaseStateCompleted, ""),
        Ok(RolloutPhase::RolloutPhaseHalted) => (
            ReleaseState::ReleaseStateFailed,
            "the health gate halted the rollout",
        ),
        Ok(RolloutPhase::RolloutPhaseUnspecified) | Err(_) => {
            (ReleaseState::ReleaseStatePending, "")
        }
    };
    release.state = state as i32;
    release.state_reason = reason.to_owned();
    release
}

/// Node counts of a rollout in the API's terms: the sum of its shards' tallies.
pub fn convergence(rollout: &RolloutHeader) -> Convergence {
    let (mut known, mut applied, mut failed) = (0u64, 0u64, 0u64);
    for c in rollout.counts.values() {
        known += c.known;
        applied += c.applied;
        failed += c.failed;
    }
    let count = |n: u64| u32::try_from(n).unwrap_or(u32::MAX);
    Convergence {
        members: count(known),
        on_desired: count(applied),
        failed: count(failed),
        pending: count(known.saturating_sub(applied + failed)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use tributary_proto::fleet::prv::{NodeStep, ShardCounts};
    use tributary_proto::fleet::v1::{FragmentRef, NodeSelector};

    use super::*;
    use crate::catalog::put_group;

    const GROUP: &str = "tenants/acme/groups/edge";

    fn store() -> Store {
        Store::new(Arc::new(InMemory::new()), "tenants/acme")
    }

    fn group(fragment: &str) -> Group {
        Group {
            name: GROUP.into(),
            fragments: vec![FragmentRef {
                fragment_version: fragment.into(),
                params: Default::default(),
            }],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_new_group_gets_its_first_release() {
        let s = store();
        put_group(&s, &group("a")).await.unwrap();
        let (ulid, r) = current(&s, "edge").await.unwrap().unwrap();
        assert_eq!(r.name, format!("{GROUP}/releases/{ulid}"));
        assert_eq!(r.state, ReleaseState::ReleaseStatePending as i32);
        assert_eq!(r.previous, "");
        assert!(r.create_time.is_some());
    }

    #[tokio::test]
    async fn a_selector_change_creates_no_release() {
        let s = store();
        put_group(&s, &group("a")).await.unwrap();
        let mut g = group("a");
        g.selector = Some(NodeSelector {
            match_labels: [("role".to_string(), "edge".to_string())].into(),
            requirements: vec![],
        });
        put_group(&s, &g).await.unwrap();
        assert_eq!(list(&s, "edge").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_changed_snapshot_links_to_and_settles_the_previous_release() {
        let s = store();
        put_group(&s, &group("a")).await.unwrap();
        put_group(&s, &group("b")).await.unwrap();
        let all = list(&s, "edge").await.unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[1].1.previous, all[0].1.name);
        // Nothing rolled out for the first one, so it never completed.
        assert_eq!(all[0].1.state, ReleaseState::ReleaseStateRolledBack as i32);
        assert_eq!(all[1].1.state, ReleaseState::ReleaseStatePending as i32);
    }

    #[tokio::test]
    async fn a_release_that_completed_is_settled_as_completed() {
        let s = store();
        put_group(&s, &group("a")).await.unwrap();
        let etag = s
            .latest::<Group>("groups/edge")
            .await
            .unwrap()
            .unwrap()
            .1
            .etag;
        let done = RolloutHeader {
            release: GROUP.into(),
            version: etag,
            phase: RolloutPhase::RolloutPhaseComplete as i32,
            ..Default::default()
        };
        s.create(&rollout_key(GROUP), 1, &done).await.unwrap();
        put_group(&s, &group("b")).await.unwrap();
        let all = list(&s, "edge").await.unwrap();
        assert_eq!(all[0].1.state, ReleaseState::ReleaseStateCompleted as i32);
    }

    #[tokio::test]
    async fn pausing_is_visible_to_the_scheduler_and_resuming_clears_it() {
        let s = store();
        put_group(&s, &group("a")).await.unwrap();
        let (ulid, _) = current(&s, "edge").await.unwrap().unwrap();
        assert!(!paused(&s, "edge").await.unwrap());
        set_state(&s, "edge", &ulid, ReleaseState::ReleaseStatePaused, "hold")
            .await
            .unwrap();
        assert!(paused(&s, "edge").await.unwrap());
        set_state(&s, "edge", &ulid, ReleaseState::ReleaseStatePending, "")
            .await
            .unwrap();
        assert!(!paused(&s, "edge").await.unwrap());
    }

    fn rollout(phase: RolloutPhase, steps: &[NodeStep]) -> RolloutHeader {
        let n = |step: NodeStep| steps.iter().filter(|s| **s == step).count() as u64;
        let counts = ShardCounts {
            known: steps.len() as u64,
            applied: n(NodeStep::NodeStepApplied),
            failed: n(NodeStep::NodeStepFailed),
            ..Default::default()
        };
        RolloutHeader {
            phase: phase as i32,
            counts: [(0, counts)].into(),
            ..Default::default()
        }
    }

    fn pending() -> Release {
        Release {
            state: ReleaseState::ReleaseStatePending as i32,
            ..Default::default()
        }
    }

    #[test]
    fn the_state_of_the_current_release_follows_the_rollout() {
        let cases = [
            (
                RolloutPhase::RolloutPhaseCanary,
                ReleaseState::ReleaseStateCanary,
            ),
            (
                RolloutPhase::RolloutPhaseBaking,
                ReleaseState::ReleaseStateCanary,
            ),
            (
                RolloutPhase::RolloutPhaseRolling,
                ReleaseState::ReleaseStateRolling,
            ),
            (
                RolloutPhase::RolloutPhaseComplete,
                ReleaseState::ReleaseStateCompleted,
            ),
            (
                RolloutPhase::RolloutPhaseHalted,
                ReleaseState::ReleaseStateFailed,
            ),
        ];
        for (phase, want) in cases {
            let v = view(
                pending(),
                true,
                Some(&rollout(phase, &[NodeStep::NodeStepPending])),
            );
            assert_eq!(v.state, want as i32, "{phase:?}");
        }
    }

    #[test]
    fn a_paused_or_older_release_keeps_its_stored_state() {
        let r = rollout(
            RolloutPhase::RolloutPhaseRolling,
            &[NodeStep::NodeStepApplied],
        );
        let mut paused = pending();
        paused.state = ReleaseState::ReleaseStatePaused as i32;
        assert_eq!(
            view(paused, true, Some(&r)).state,
            ReleaseState::ReleaseStatePaused as i32
        );
        assert_eq!(
            view(pending(), false, Some(&r)).state,
            ReleaseState::ReleaseStatePending as i32
        );
    }

    #[test]
    fn convergence_counts_nodes_by_step() {
        let c = convergence(&rollout(
            RolloutPhase::RolloutPhaseRolling,
            &[
                NodeStep::NodeStepApplied,
                NodeStep::NodeStepApplied,
                NodeStep::NodeStepFailed,
                NodeStep::NodeStepPending,
                NodeStep::NodeStepGranted,
            ],
        ));
        assert_eq!((c.members, c.on_desired, c.failed, c.pending), (5, 2, 1, 2));
    }
}
