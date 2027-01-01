// SPDX-License-Identifier: AGPL-3.0-or-later
//! Rollout scheduler: pure rules that decide which node may update now.
//!
//! Theory of operation: the control plane keeps one [`RolloutState`] per release. Every node
//! check-in calls [`check_in`], which (1) records what the node reports, (2) frees expired
//! grants, (3) advances the phase (canary, bake, rolling, complete, halted) and (4) returns a
//! [`Grant`] only when the policy leaves a free slot for this node. No grant means the node does
//! nothing. The function is deterministic in its inputs (time and ids are passed in), so the
//! same state can be replayed by any control-plane replica that takes over.
//!
//! Invariants: outstanding grants plus nodes inside their healthy window never exceed the
//! concurrency limit; a halted rollout never grants; a node holding an unexpired grant gets the
//! same grant again on retry, so a lost reply never leaks a slot. Scale limit: the rules scan
//! the node map per check-in when the whole state is one object (jobs); a release keeps its node
//! records in shards and calls [`decide`] with [`Totals`] kept as counters, which is the same
//! rules without the scan.
//!
//! Known members are the nodes that have checked in during this release; percentages apply to
//! that set. `Rolling.pause_between_batches` is not applied yet.

use std::time::Duration;

use prost_types::Timestamp;
use tributary_proto::fleet::prv::{
    ApplyStatus, ConfigState, NodeRollout, NodeStep, RolloutPhase, RolloutState, TaskHint, TaskKind,
};
use tributary_proto::fleet::v1::{rollout_policy::Strategy, Canary, Rolling, RolloutPolicy};

use crate::compose::{matches, NodeAttributes};

/// Default share of known nodes allowed to update at once.
const DEFAULT_UNAVAILABLE_PERCENT: u32 = 10;
/// Default share of nodes used as the canary cohort when no selector is given.
const DEFAULT_CANARY_PERCENT: u32 = 5;
/// Default time the canary must stay healthy before the rest continue.
const DEFAULT_BAKE: Duration = Duration::from_secs(600);
/// Default time a node must report healthy after applying.
const DEFAULT_HEALTHY: Duration = Duration::from_secs(60);

/// What the scheduler sees of one checking-in node.
#[derive(Debug, Clone)]
pub struct NodeView<'a> {
    /// PlexSpaces node id.
    pub id: &'a str,
    /// Labels and facts used by the canary selector.
    pub attributes: &'a NodeAttributes,
    /// The node's own report (running digest and last apply).
    pub state: &'a ConfigState,
    /// SHA-256 of the config this node should run, composed by the control plane for this node.
    pub desired_sha256: &'a str,
}

/// A fresh state for a release; the first phase follows the policy's strategy.
pub fn start(release: &str, version: &str, policy: &RolloutPolicy, now_ms: u64) -> RolloutState {
    let phase = match policy.strategy {
        Some(Strategy::Canary(_)) => RolloutPhase::RolloutPhaseCanary,
        Some(Strategy::AllAtOnce(_)) | Some(Strategy::Rolling(_)) | None => {
            RolloutPhase::RolloutPhaseRolling
        }
    };
    RolloutState {
        release: release.to_owned(),
        version: version.to_owned(),
        phase: phase as i32,
        phase_started: Some(at(now_ms)),
        nodes: Default::default(),
    }
}

/// What the rules need to know about the nodes other than the one checking in. A single-object
/// state computes it by scanning ([`Totals::of`]); sharded state keeps it as counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Totals {
    /// Nodes that have checked in during this release.
    pub known: u64,
    /// Nodes that run the target.
    pub applied: u64,
    /// Nodes that failed to apply it.
    pub failed: u64,
    /// Members of the canary cohort seen so far.
    pub canary_known: u64,
    /// Canary members that applied.
    pub canary_applied: u64,
    /// Slots in use: outstanding grants plus applied nodes inside their healthy window.
    pub busy: u64,
}

impl Totals {
    /// The totals of every node in `state` but `except`.
    pub fn of(state: &RolloutState, policy: &RolloutPolicy, except: &str, now_ms: u64) -> Self {
        let mut t = Totals::default();
        for (id, n) in &state.nodes {
            if id != except {
                t.add(n);
                t.busy += u64::from(slot_until(n, policy).is_some_and(|until| until > now_ms));
            }
        }
        t
    }

    /// Counts one node (its slot is tracked apart: see [`slot_until`]).
    pub fn add(&mut self, n: &NodeRollout) {
        self.known += 1;
        let applied = n.status == NodeStep::NodeStepApplied as i32;
        self.applied += u64::from(applied);
        self.failed += u64::from(n.status == NodeStep::NodeStepFailed as i32);
        self.canary_known += u64::from(n.canary);
        self.canary_applied += u64::from(n.canary && applied);
    }
}

/// When the slot this node holds frees: a grant holds it until the grant expires, a node that
/// applied after a grant until its healthy window has passed; other nodes hold none.
pub fn slot_until(n: &NodeRollout, policy: &RolloutPolicy) -> Option<u64> {
    match NodeStep::try_from(n.status) {
        Ok(NodeStep::NodeStepGranted) => Some(millis(n.grant_expires.as_ref())),
        // A node that was never granted a slot (it already ran the target) holds none.
        Ok(NodeStep::NodeStepApplied) if n.attempts > 0 => {
            Some(millis(n.applied_at.as_ref()) + healthy_window(policy))
        }
        Ok(NodeStep::NodeStepApplied) => None,
        Ok(NodeStep::NodeStepPending)
        | Ok(NodeStep::NodeStepFailed)
        | Ok(NodeStep::NodeStepUnspecified)
        | Err(_) => None,
    }
}

fn healthy_window(policy: &RolloutPolicy) -> u64 {
    duration_of(
        policy
            .health_gate
            .as_ref()
            .and_then(|g| g.min_healthy_time.as_ref()),
        DEFAULT_HEALTHY,
    )
    .as_millis() as u64
}

/// Records a node's check-in, advances the rollout and returns a grant when this node may update.
/// The state holds every node; see [`decide`] for the rules themselves.
pub fn check_in(
    state: &mut RolloutState,
    policy: &RolloutPolicy,
    node: &NodeView<'_>,
    now_ms: u64,
    grant_ttl: Duration,
    new_grant_id: impl FnOnce() -> String,
) -> Option<TaskHint> {
    free_expired(state, now_ms);
    let others = Totals::of(state, policy, node.id, now_ms);
    let mut entry = state.nodes.remove(node.id);
    let hint = decide(
        state,
        &mut entry,
        &others,
        policy,
        node,
        now_ms,
        grant_ttl,
        new_grant_id,
    );
    if let Some(entry) = entry {
        state.nodes.insert(node.id.to_owned(), entry);
    }
    hint
}

/// The scheduler's rules for one check-in. `phase` is the release's header (its `nodes` are not
/// used), `entry` is this node's record (None until it first checks in) and `others` describes all
/// other nodes. Only the header and this node's entry change, so a sharded store can keep
/// each node's entry in one shard and the rest as counters.
#[allow(clippy::too_many_arguments)]
pub fn decide(
    phase: &mut RolloutState,
    entry: &mut Option<NodeRollout>,
    others: &Totals,
    policy: &RolloutPolicy,
    node: &NodeView<'_>,
    now_ms: u64,
    grant_ttl: Duration,
    new_grant_id: impl FnOnce() -> String,
) -> Option<TaskHint> {
    let me = entry.get_or_insert_with(|| NodeRollout {
        status: NodeStep::NodeStepPending as i32,
        canary: is_canary(policy, node),
        ..Default::default()
    });
    free_expired_entry(me, now_ms);
    record(me, node, now_ms);
    let mut totals = *others;
    totals.add(me);
    advance(phase, policy, now_ms, &totals);
    let eligible = match phase_of(phase) {
        RolloutPhase::RolloutPhaseCanary => me.canary,
        RolloutPhase::RolloutPhaseRolling => true,
        RolloutPhase::RolloutPhaseBaking
        | RolloutPhase::RolloutPhaseComplete
        | RolloutPhase::RolloutPhaseHalted
        | RolloutPhase::RolloutPhaseUnspecified => false,
    };
    match NodeStep::try_from(me.status).unwrap_or(NodeStep::NodeStepUnspecified) {
        NodeStep::NodeStepGranted => {
            // Idempotent retry: hand back the outstanding grant instead of a second one.
            return Some(grant_of(me));
        }
        NodeStep::NodeStepPending => {}
        NodeStep::NodeStepApplied | NodeStep::NodeStepFailed | NodeStep::NodeStepUnspecified => {
            return None
        }
    }
    let backing_off = millis(me.not_before.as_ref()) > now_ms;
    if !eligible || backing_off || others.busy as usize >= limit(phase, policy, totals.known) {
        return None;
    }
    me.status = NodeStep::NodeStepGranted as i32;
    me.grant_id = new_grant_id();
    me.grant_expires = Some(at(now_ms + grant_ttl.as_millis() as u64));
    me.attempts += 1;
    Some(grant_of(me))
}

/// Whether the grant `grant_id` is still outstanding for `node_id` (checked when the node redeems it).
pub fn grant_valid(state: &RolloutState, node_id: &str, grant_id: &str, now_ms: u64) -> bool {
    state.nodes.get(node_id).is_some_and(|n| {
        n.status == NodeStep::NodeStepGranted as i32
            && n.grant_id == grant_id
            && millis(n.grant_expires.as_ref()) > now_ms
    })
}

fn grant_of(entry: &NodeRollout) -> TaskHint {
    TaskHint {
        id: entry.grant_id.clone(),
        kind: TaskKind::TaskKindConfigUpdate as i32,
        expires: entry.grant_expires,
        not_before: None,
    }
}

/// Expired grants return their node to pending, which frees the slot.
fn free_expired(state: &mut RolloutState, now_ms: u64) {
    for n in state.nodes.values_mut() {
        free_expired_entry(n, now_ms);
    }
}

fn free_expired_entry(n: &mut NodeRollout, now_ms: u64) {
    if n.status == NodeStep::NodeStepGranted as i32 && millis(n.grant_expires.as_ref()) <= now_ms {
        n.status = NodeStep::NodeStepPending as i32;
        n.grant_id.clear();
        n.grant_expires = None;
    }
}

/// Folds the node's own report into the state.
fn record(entry: &mut NodeRollout, node: &NodeView<'_>, now_ms: u64) {
    if node.state.running_sha256 == node.desired_sha256 {
        if entry.status != NodeStep::NodeStepApplied as i32 {
            entry.status = NodeStep::NodeStepApplied as i32;
            entry.applied_at = Some(at(now_ms));
            entry.grant_id.clear();
            entry.grant_expires = None;
        }
        return;
    }
    let failed = node.state.last_apply.as_ref().filter(|a| {
        a.version == node.desired_sha256
            && matches!(
                ApplyStatus::try_from(a.status),
                Ok(ApplyStatus::ApplyStatusRejected) | Ok(ApplyStatus::ApplyStatusRolledBack)
            )
    });
    if let Some(a) = failed {
        entry.status = NodeStep::NodeStepFailed as i32;
        entry.detail = a.detail.clone();
        entry.grant_id.clear();
        entry.grant_expires = None;
    }
}

/// Moves the rollout between phases; halting is sticky. `totals` covers every node.
fn advance(state: &mut RolloutState, policy: &RolloutPolicy, now_ms: u64, totals: &Totals) {
    if phase_of(state) == RolloutPhase::RolloutPhaseHalted {
        return;
    }
    let (applied, failed) = (totals.applied as usize, totals.failed as usize);
    let gate = policy.health_gate.unwrap_or_default();
    let total_tried = applied + failed;
    if failed * 100 > gate.max_failed_percent as usize * total_tried {
        set_phase(state, RolloutPhase::RolloutPhaseHalted, now_ms);
        return;
    }
    match phase_of(state) {
        RolloutPhase::RolloutPhaseCanary => {
            if totals.canary_known > 0 && totals.canary_applied == totals.canary_known {
                set_phase(state, RolloutPhase::RolloutPhaseBaking, now_ms);
            }
        }
        RolloutPhase::RolloutPhaseBaking => {
            let bake = match &policy.strategy {
                Some(Strategy::Canary(c)) => duration_of(c.bake_time.as_ref(), DEFAULT_BAKE),
                _ => Duration::ZERO,
            };
            let since = millis(state.phase_started.as_ref());
            if now_ms >= since + bake.as_millis() as u64 {
                set_phase(state, RolloutPhase::RolloutPhaseRolling, now_ms);
            }
        }
        RolloutPhase::RolloutPhaseRolling => {
            if totals.known > 0 && totals.applied == totals.known {
                set_phase(state, RolloutPhase::RolloutPhaseComplete, now_ms);
            }
        }
        RolloutPhase::RolloutPhaseComplete => {
            // A node that joins after completion still converges: the rollout reopens.
            if totals.applied != totals.known {
                set_phase(state, RolloutPhase::RolloutPhaseRolling, now_ms);
            }
        }
        RolloutPhase::RolloutPhaseHalted | RolloutPhase::RolloutPhaseUnspecified => {}
    }
}

fn set_phase(state: &mut RolloutState, phase: RolloutPhase, now_ms: u64) {
    state.phase = phase as i32;
    state.phase_started = Some(at(now_ms));
}

fn phase_of(state: &RolloutState) -> RolloutPhase {
    RolloutPhase::try_from(state.phase).unwrap_or(RolloutPhase::RolloutPhaseUnspecified)
}

/// Concurrency limit for the current phase.
fn limit(state: &RolloutState, policy: &RolloutPolicy, known: u64) -> usize {
    let rolling = match &policy.strategy {
        Some(Strategy::AllAtOnce(_)) => return usize::MAX,
        Some(Strategy::Rolling(r)) => *r,
        Some(Strategy::Canary(c)) => {
            if phase_of(state) == RolloutPhase::RolloutPhaseCanary {
                return usize::MAX;
            }
            c.then.unwrap_or_default()
        }
        None => Rolling::default(),
    };
    let percent = if rolling.max_unavailable_percent == 0 {
        DEFAULT_UNAVAILABLE_PERCENT
    } else {
        rolling.max_unavailable_percent
    } as usize;
    let by_percent = (known as usize * percent).div_ceil(100).max(1);
    if rolling.max_concurrent == 0 {
        by_percent
    } else {
        by_percent.min(rolling.max_concurrent as usize)
    }
}

fn is_canary(policy: &RolloutPolicy, node: &NodeView<'_>) -> bool {
    match &policy.strategy {
        Some(Strategy::Canary(Canary {
            cohort_selector: Some(sel),
            ..
        })) => matches(sel, node.attributes).unwrap_or(false),
        Some(Strategy::Canary(c)) => fnv1a(node.id) % 100 < percent_of(c) as u64,
        Some(Strategy::AllAtOnce(_)) | Some(Strategy::Rolling(_)) | None => false,
    }
}

fn percent_of(c: &Canary) -> u32 {
    if c.percent == 0 {
        DEFAULT_CANARY_PERCENT
    } else {
        c.percent
    }
}

/// The shard (of `shards`) that holds a node's record: a stable hash of its id, so every replica
/// agrees and a node never moves between shards during a release.
pub fn shard_of(node_id: &str, shards: u32) -> u32 {
    (fnv1a(node_id) % u64::from(shards.max(1))) as u32
}

/// FNV-1a: a stable hash, so cohort membership never changes between builds.
fn fnv1a(s: &str) -> u64 {
    s.bytes().fold(0xcbf29ce484222325, |h, b| {
        (h ^ b as u64).wrapping_mul(0x100000001b3)
    })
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

fn duration_of(d: Option<&prost_types::Duration>, default: Duration) -> Duration {
    match d {
        Some(d) if d.seconds > 0 || d.nanos > 0 => Duration::new(d.seconds as u64, d.nanos as u32),
        Some(_) | None => default,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::{any, prop_assert};
    use proptest::proptest;
    use tributary_proto::fleet::prv::ApplyResult;
    use tributary_proto::fleet::v1::{HealthGate, NodeSelector};

    const T0: u64 = 1_000_000;
    const TTL: Duration = Duration::from_secs(30);

    fn rolling(max_concurrent: u32) -> RolloutPolicy {
        RolloutPolicy {
            strategy: Some(Strategy::Rolling(Rolling {
                max_unavailable_percent: 100,
                max_concurrent,
                pause_between_batches: None,
            })),
            health_gate: Some(HealthGate {
                max_failed_percent: 0,
                min_healthy_time: Some(prost_types::Duration {
                    seconds: 1,
                    nanos: 0,
                }),
            }),
            ..Default::default()
        }
    }

    fn report(version: &str, last: Option<(&str, ApplyStatus)>) -> ConfigState {
        ConfigState {
            running_sha256: version.into(),
            last_apply: last.map(|(v, s)| ApplyResult {
                version: v.into(),
                status: s as i32,
                detail: "bad".into(),
                time: None,
            }),
            ..Default::default()
        }
    }

    /// One check-in of node `id` reporting `running`; returns the grant.
    fn visit(
        st: &mut RolloutState,
        pol: &RolloutPolicy,
        id: &str,
        running: &str,
        at_ms: u64,
    ) -> Option<TaskHint> {
        let attrs = NodeAttributes::default();
        let state = report(running, None);
        let n = NodeView {
            id,
            attributes: &attrs,
            state: &state,
            desired_sha256: "v2",
        };
        check_in(st, pol, &n, at_ms, TTL, || format!("G-{id}-{at_ms}"))
    }

    #[test]
    fn rolling_never_grants_more_than_max_concurrent() {
        let pol = rolling(2);
        let mut st = start("r1", "v2", &pol, T0);
        let granted: Vec<bool> = ["a", "b", "c", "d"]
            .iter()
            .map(|id| visit(&mut st, &pol, id, "v1", T0).is_some())
            .collect();
        assert_eq!(granted, [true, true, false, false]);
    }

    #[test]
    fn a_retry_returns_the_same_grant_and_takes_no_second_slot() {
        let pol = rolling(1);
        let mut st = start("r1", "v2", &pol, T0);
        let first = visit(&mut st, &pol, "a", "v1", T0).unwrap();
        let again = visit(&mut st, &pol, "a", "v1", T0 + 1).unwrap();
        assert_eq!(first.id, again.id);
        assert!(visit(&mut st, &pol, "b", "v1", T0 + 2).is_none());
    }

    #[test]
    fn a_node_backing_off_is_not_granted_until_its_not_before_and_counts_attempts() {
        let pol = rolling(1);
        let mut st = start("r1", "v2", &pol, T0);
        let first = visit(&mut st, &pol, "a", "v1", T0).unwrap();
        assert_eq!(st.nodes["a"].attempts, 1);
        // The grant lapses back to pending with a retry time in the future.
        st.nodes.get_mut("a").unwrap().status = NodeStep::NodeStepPending as i32;
        st.nodes.get_mut("a").unwrap().not_before = Some(at(T0 + 5_000));
        assert!(visit(&mut st, &pol, "a", "v1", T0 + 4_999).is_none());
        let second = visit(&mut st, &pol, "a", "v1", T0 + 5_000).unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(st.nodes["a"].attempts, 2);
    }

    #[test]
    fn a_node_already_on_the_target_takes_no_slot() {
        let pol = rolling(1);
        let mut st = start("r1", "v2", &pol, T0);
        // `a` joins already running the target; it must not hold the only slot for `b`.
        assert!(visit(&mut st, &pol, "a", "v2", T0).is_none());
        assert!(visit(&mut st, &pol, "b", "v1", T0 + 1).is_some());
    }

    #[test]
    fn an_expired_grant_frees_its_slot() {
        let pol = rolling(1);
        let mut st = start("r1", "v2", &pol, T0);
        assert!(visit(&mut st, &pol, "a", "v1", T0).is_some());
        assert!(visit(&mut st, &pol, "b", "v1", T0 + 29_999).is_none());
        // `a` never reported back; thirty seconds later its slot is free.
        assert!(visit(&mut st, &pol, "b", "v1", T0 + 30_000).is_some());
    }

    #[test]
    fn an_applied_node_holds_its_slot_until_the_healthy_window_passes() {
        let pol = rolling(1);
        let mut st = start("r1", "v2", &pol, T0);
        visit(&mut st, &pol, "a", "v1", T0).unwrap();
        visit(&mut st, &pol, "a", "v2", T0 + 100); // applied; healthy window is 1 s
        assert!(visit(&mut st, &pol, "b", "v1", T0 + 500).is_none());
        assert!(visit(&mut st, &pol, "b", "v1", T0 + 1_100).is_some());
    }

    #[test]
    fn a_grant_is_redeemable_once_and_only_by_its_node() {
        let pol = rolling(1);
        let mut st = start("r1", "v2", &pol, T0);
        let g = visit(&mut st, &pol, "a", "v1", T0).unwrap();
        assert!(grant_valid(&st, "a", &g.id, T0 + 1));
        assert!(!grant_valid(&st, "b", &g.id, T0 + 1));
        assert!(!grant_valid(&st, "a", "other", T0 + 1));
        assert!(!grant_valid(&st, "a", &g.id, T0 + 30_000));
    }

    fn canary_policy(selector: Option<NodeSelector>) -> RolloutPolicy {
        RolloutPolicy {
            strategy: Some(Strategy::Canary(Canary {
                cohort_selector: selector,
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
            })),
            health_gate: Some(HealthGate {
                max_failed_percent: 0,
                min_healthy_time: Some(prost_types::Duration {
                    seconds: 1,
                    nanos: 0,
                }),
            }),
            ..Default::default()
        }
    }

    fn canary_selector() -> NodeSelector {
        NodeSelector {
            match_labels: [("canary".to_string(), "true".to_string())].into(),
            requirements: vec![],
        }
    }

    fn visit_with(
        st: &mut RolloutState,
        pol: &RolloutPolicy,
        id: &str,
        canary: bool,
        running: &str,
        at_ms: u64,
    ) -> Option<TaskHint> {
        let mut attrs = NodeAttributes::default();
        if canary {
            attrs.labels.insert("canary".into(), "true".into());
        }
        let state = report(running, None);
        let n = NodeView {
            id,
            attributes: &attrs,
            state: &state,
            desired_sha256: "v2",
        };
        check_in(st, pol, &n, at_ms, TTL, || format!("G-{id}-{at_ms}"))
    }

    #[test]
    fn canary_goes_first_then_bakes_then_the_rest_roll() {
        let pol = canary_policy(Some(canary_selector()));
        let mut st = start("r1", "v2", &pol, T0);
        // Non-canary nodes wait; the canary node is granted.
        assert!(visit_with(&mut st, &pol, "web1", false, "v1", T0).is_none());
        assert!(visit_with(&mut st, &pol, "can1", true, "v1", T0).is_some());
        // Canary applies: baking starts, nobody is granted during bake time.
        assert!(visit_with(&mut st, &pol, "can1", true, "v2", T0 + 10).is_none());
        assert!(visit_with(&mut st, &pol, "web1", false, "v1", T0 + 59_000).is_none());
        // Bake time (60 s from the start of baking) has passed: the rest are granted.
        assert!(visit_with(&mut st, &pol, "web1", false, "v1", T0 + 60_010).is_some());
        assert!(visit_with(&mut st, &pol, "web2", false, "v1", T0 + 60_020).is_some());
    }

    #[test]
    fn a_failed_canary_halts_the_rollout() {
        let pol = canary_policy(Some(canary_selector()));
        let mut st = start("r1", "v2", &pol, T0);
        visit_with(&mut st, &pol, "can1", true, "v1", T0).unwrap();
        let attrs = NodeAttributes::default();
        let state = report("v1", Some(("v2", ApplyStatus::ApplyStatusRejected)));
        let n = NodeView {
            id: "can1",
            attributes: &attrs,
            state: &state,
            desired_sha256: "v2",
        };
        assert!(check_in(&mut st, &pol, &n, T0 + 5, TTL, || "x".into()).is_none());
        assert_eq!(st.phase, RolloutPhase::RolloutPhaseHalted as i32);
        assert!(visit_with(&mut st, &pol, "web1", false, "v1", T0 + 10).is_none());
        assert_eq!(st.nodes["can1"].detail, "bad");
    }

    #[test]
    fn the_rollout_completes_when_every_known_node_runs_the_version() {
        let pol = rolling(10);
        let mut st = start("r1", "v2", &pol, T0);
        visit(&mut st, &pol, "a", "v1", T0).unwrap();
        visit(&mut st, &pol, "b", "v1", T0).unwrap();
        visit(&mut st, &pol, "a", "v2", T0 + 1);
        visit(&mut st, &pol, "b", "v2", T0 + 2);
        assert_eq!(st.phase, RolloutPhase::RolloutPhaseComplete as i32);
    }

    #[test]
    fn all_at_once_grants_everyone() {
        let pol = RolloutPolicy {
            strategy: Some(Strategy::AllAtOnce(Default::default())),
            ..Default::default()
        };
        let mut st = start("r1", "v2", &pol, T0);
        for id in ["a", "b", "c", "d", "e"] {
            assert!(visit(&mut st, &pol, id, "v1", T0).is_some());
        }
    }

    #[test]
    fn the_percent_cohort_is_stable_for_a_node_id() {
        let pol = RolloutPolicy {
            strategy: Some(Strategy::Canary(Canary {
                percent: 50,
                ..Default::default()
            })),
            ..Default::default()
        };
        let attrs = NodeAttributes::default();
        let state = report("v1", None);
        let n = NodeView {
            id: "node-17",
            attributes: &attrs,
            state: &state,
            desired_sha256: "v2",
        };
        let first = is_canary(&pol, &n);
        assert!((0..100).all(|_| is_canary(&pol, &n) == first));
    }

    proptest! {
        // Spec: at no point may more nodes hold a grant than max_concurrent allows.
        #[test]
        fn outstanding_grants_never_exceed_the_limit(
            limit in 1u32..5,
            visits in proptest::collection::vec((0usize..12, 0u64..40_000, any::<bool>()), 1..80),
        ) {
            let pol = rolling(limit);
            let mut st = start("r1", "v2", &pol, 0);
            let mut now = 0u64;
            for (node, dt, applied) in visits {
                now += dt;
                let id = format!("n{node}");
                visit(&mut st, &pol, &id, if applied { "v2" } else { "v1" }, now);
                let granted = st.nodes.values().filter(|n| n.status == NodeStep::NodeStepGranted as i32).count();
                prop_assert!(granted <= limit as usize);
            }
        }
    }

    /// Test vectors of the FNV-1a 64-bit hash, from its specification.
    #[test]
    fn the_hash_matches_the_published_fnv1a_vectors() {
        assert_eq!(fnv1a(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a("foobar"), 0x8594_4171_f739_67e8);
    }

    #[test]
    fn a_node_lives_in_the_shard_of_its_hash_and_zero_shards_means_one() {
        // 0xaf63dc4c8601ec8c % 64 = 12 and 0x85944171f73967e8 % 10 = 8, from arbitrary-precision arithmetic.
        assert_eq!(shard_of("a", 64), 12);
        assert_eq!(shard_of("foobar", 10), 8);
        assert_eq!(shard_of("foobar", 0), 0);
        assert_eq!(shard_of("foobar", 1), 0);
    }

    fn canary(percent: u32) -> RolloutPolicy {
        RolloutPolicy {
            strategy: Some(Strategy::Canary(Canary {
                percent,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn in_canary(policy: &RolloutPolicy, id: &str) -> bool {
        let (attrs, state) = (NodeAttributes::default(), report("v1", None));
        is_canary(
            policy,
            &NodeView {
                id,
                attributes: &attrs,
                state: &state,
                desired_sha256: "v2",
            },
        )
    }

    /// A node is in the canary when its hash modulo 100 is below the percent: "a" hashes to 96,
    /// "node-1" to 43 and "node-2" to 54, worked from the FNV-1a vectors.
    #[test]
    fn the_canary_cohort_is_the_nodes_whose_hash_is_under_the_percent() {
        assert!(!in_canary(&canary(96), "a"));
        assert!(in_canary(&canary(97), "a"));
        assert!(!in_canary(&canary(43), "node-1"));
        assert!(in_canary(&canary(44), "node-1"));
        assert!(in_canary(&canary(100), "node-2"));
        // 0% means the default of 5%: a hash of 4 is in, 5 is out.
        assert_eq!(percent_of(&Canary::default()), 5);
        assert_eq!(
            percent_of(&Canary {
                percent: 40,
                ..Default::default()
            }),
            40
        );
        assert!(!in_canary(&canary(0), "node-1"));
    }

    fn rolling_policy(percent: u32, max_concurrent: u32) -> RolloutPolicy {
        RolloutPolicy {
            strategy: Some(Strategy::Rolling(Rolling {
                max_unavailable_percent: percent,
                max_concurrent,
                pause_between_batches: None,
            })),
            ..Default::default()
        }
    }

    #[test]
    fn the_concurrency_limit_is_a_percent_of_known_nodes_rounded_up_and_at_least_one() {
        let st = start("r", "v2", &rolling_policy(30, 0), T0);
        assert_eq!(limit(&st, &rolling_policy(30, 0), 10), 3);
        assert_eq!(limit(&st, &rolling_policy(30, 0), 7), 3); // 2.1 rounds up
        assert_eq!(limit(&st, &rolling_policy(30, 0), 0), 1);
        assert_eq!(limit(&st, &rolling_policy(30, 2), 10), 2, "the cap wins");
        assert_eq!(
            limit(&st, &rolling_policy(30, 9), 10),
            3,
            "the percent wins"
        );
        // Unset means 10%.
        assert_eq!(limit(&st, &rolling_policy(0, 0), 100), 10);
        let all = RolloutPolicy {
            strategy: Some(Strategy::AllAtOnce(Default::default())),
            ..Default::default()
        };
        assert_eq!(limit(&st, &all, 10), usize::MAX);
    }

    #[test]
    fn a_canary_rollout_is_unlimited_while_canarying_and_rolling_after() {
        let pol = RolloutPolicy {
            strategy: Some(Strategy::Canary(Canary {
                then: Some(Rolling {
                    max_unavailable_percent: 30,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut st = start("r", "v2", &pol, T0);
        st.phase = RolloutPhase::RolloutPhaseCanary as i32;
        assert_eq!(limit(&st, &pol, 10), usize::MAX);
        st.phase = RolloutPhase::RolloutPhaseRolling as i32;
        assert_eq!(limit(&st, &pol, 10), 3);
    }

    fn gated(max_failed_percent: u32) -> RolloutPolicy {
        RolloutPolicy {
            health_gate: Some(tributary_proto::fleet::v1::HealthGate {
                max_failed_percent,
                min_healthy_time: None,
            }),
            ..rolling_policy(100, 0)
        }
    }

    fn phase_after(applied: u64, failed: u64, max_failed_percent: u32) -> RolloutPhase {
        let pol = gated(max_failed_percent);
        let mut st = start("r", "v2", &pol, T0);
        st.phase = RolloutPhase::RolloutPhaseRolling as i32;
        let totals = Totals {
            known: applied + failed + 5,
            applied,
            failed,
            ..Default::default()
        };
        advance(&mut st, &pol, T0, &totals);
        phase_of(&st)
    }

    /// The gate halts when failures exceed the percent of the nodes tried, strictly.
    #[test]
    fn the_health_gate_halts_only_above_its_percent_of_the_nodes_tried() {
        let halted = RolloutPhase::RolloutPhaseHalted;
        assert_ne!(phase_after(1, 1, 50), halted, "50% failed is at the limit");
        assert_eq!(phase_after(1, 2, 50), halted);
        assert_eq!(phase_after(0, 1, 50), halted);
        assert_ne!(phase_after(9, 1, 10), halted, "10% failed is at the limit");
        assert_eq!(phase_after(8, 1, 10), halted);
        assert_eq!(
            phase_after(5, 1, 0),
            halted,
            "no failures are tolerated at 0%"
        );
        assert_ne!(phase_after(5, 0, 0), halted);
    }

    #[test]
    fn a_rollout_with_no_known_nodes_is_not_complete() {
        let pol = rolling_policy(100, 0);
        let mut st = start("r", "v2", &pol, T0);
        st.phase = RolloutPhase::RolloutPhaseRolling as i32;
        advance(&mut st, &pol, T0, &Totals::default());
        assert_eq!(phase_of(&st), RolloutPhase::RolloutPhaseRolling);
        let done = Totals {
            known: 3,
            applied: 3,
            ..Default::default()
        };
        advance(&mut st, &pol, T0, &done);
        assert_eq!(phase_of(&st), RolloutPhase::RolloutPhaseComplete);
    }

    #[test]
    fn baking_ends_exactly_when_the_bake_time_has_passed() {
        let pol = RolloutPolicy {
            strategy: Some(Strategy::Canary(Canary {
                bake_time: Some(prost_types::Duration {
                    seconds: 5,
                    nanos: 0,
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut st = start("r", "v2", &pol, T0);
        st.phase = RolloutPhase::RolloutPhaseBaking as i32;
        st.phase_started = Some(at(T0));
        advance(&mut st, &pol, T0 + 4_999, &Totals::default());
        assert_eq!(phase_of(&st), RolloutPhase::RolloutPhaseBaking);
        advance(&mut st, &pol, T0 + 5_000, &Totals::default());
        assert_eq!(phase_of(&st), RolloutPhase::RolloutPhaseRolling);
    }

    #[test]
    fn time_conversions_keep_milliseconds_and_defaults() {
        assert_eq!(at(1_500).nanos, 500_000_000);
        assert_eq!(at(1_500).seconds, 1);
        assert_eq!(
            millis(Some(&Timestamp {
                seconds: 1,
                nanos: 500_000_000
            })),
            1_500
        );
        assert_eq!(millis(None), 0);
        let d = |seconds, nanos| prost_types::Duration { seconds, nanos };
        let default = Duration::from_secs(9);
        assert_eq!(
            duration_of(Some(&d(0, 0)), default),
            default,
            "zero means unset"
        );
        assert_eq!(duration_of(None, default), default);
        assert_eq!(duration_of(Some(&d(1, 0)), default), Duration::from_secs(1));
        assert_eq!(
            duration_of(Some(&d(0, 5)), default),
            Duration::from_nanos(5)
        );
        assert_eq!(duration_of(Some(&d(2, 5)), default), Duration::new(2, 5));
        assert_eq!(
            duration_of(Some(&d(0, -5)), default),
            default,
            "negative is unset"
        );
    }

    fn after_apply(last: Option<(&str, ApplyStatus)>) -> i32 {
        let mut entry = NodeRollout::default();
        let (attrs, state) = (NodeAttributes::default(), report("v1", last));
        let node = NodeView {
            id: "n",
            attributes: &attrs,
            state: &state,
            desired_sha256: "v2",
        };
        record(&mut entry, &node, T0);
        entry.status
    }

    /// Only a rejection or rollback of the version being rolled out marks a node failed.
    #[test]
    fn a_node_fails_only_for_its_own_failed_apply_of_the_target() {
        let failed = NodeStep::NodeStepFailed as i32;
        assert_eq!(
            after_apply(Some(("v2", ApplyStatus::ApplyStatusRejected))),
            failed
        );
        assert_eq!(
            after_apply(Some(("v2", ApplyStatus::ApplyStatusRolledBack))),
            failed
        );
        assert_ne!(
            after_apply(Some(("v1", ApplyStatus::ApplyStatusRejected))),
            failed
        );
        assert_ne!(
            after_apply(Some(("v2", ApplyStatus::ApplyStatusApplied))),
            failed
        );
        assert_ne!(after_apply(None), failed);
    }
}
