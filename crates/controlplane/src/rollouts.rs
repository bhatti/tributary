// SPDX-License-Identifier: AGPL-3.0-or-later
//! Where a release's rollout state lives, and how a check-in reads and writes it.
//!
//! Theory of operation: the pure rules are `tributary_kernel::decide`. They need this node's
//! record and a few totals about all other nodes, not the other nodes' records. So the state is a
//! small header (phase, per-shard tallies, the table of nodes that hold a concurrency slot) and
//! shard objects holding the node records, chosen by a hash of the node id; the shard count is
//! sized to the fleet when the rollout starts (`shards_for`) and kept in the header for the
//! rollout's whole life. A check-in reads the header and one shard and decides; if that changes
//! nothing it is answered there, unlocked. A change is queued to the group's one writer on this
//! replica (group commit): whichever caller gets the writer drains everything queued meanwhile,
//! decides the requests one after another against an in-memory copy of the header and of each
//! touched shard, then writes each changed shard once and the header once, each a
//! compare-and-swap on a create-only versioned object, so any replica can take over and a lost
//! race re-decides the whole batch. A batch is whatever accumulated while the previous write was
//! in flight: nothing waits to fill it, so a lone check-in pays no extra latency. Deciding in
//! order against the evolving copy gives the result of the same check-ins made one by one.
//!
//! Invariants: the header's slot table is the only place the concurrency limit is checked, and a
//! grant (or a new rollout, which settles the shard count) is written there before any record, so
//! a crash between the writes can only leak a slot until the grant would have expired, never
//! exceed the limit. Tallies are written absolute (a shard's counts replace its entry), so a
//! repeated or repaired write cannot double count; a shard whose tally the header does not yet
//! show is repaired by the next check-in of any of its nodes. Records of another rollout (another
//! config version, or the same one rolled out earlier: a shard carries the header's revision) are
//! stale and read as empty, so a new release starts clean without deleting anything. A batch
//! whose write fails answers every waiter with that error; what was written before the failure
//! is an ordinary partial write, which the agents' retries repair. The queue is bounded
//! (`MAX_QUEUED` per group): a check-in that finds it full is shed with a retry hint and counted.
//! A writer cancelled mid-batch drops its waiters' reply channels; each notices and queues again.
//!
//! A commit attempt (read the header and shards, decide, write) has a deadline,
//! [`COMMIT_DEADLINE`], well under the log's safety age (see `log`): the version a writer creates
//! is only safe against trimming if it is created soon after the newest version was read, and the
//! per-call timeouts alone would let several slow calls add up. A batch writes at most
//! [`WRITE_CONCURRENCY`] objects at a time. A failed commit is counted by reason
//! (`tributary_rollout_commit_failures_total`); the commit's duration and the number of check-ins
//! drained for it are exported too.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::oneshot;
use tributary_kernel::{decide, shard_of, slot_until, NodeAttributes, NodeView, Totals};
use tributary_proto::fleet::prv::{
    ConfigState, NodeRollout, NodeStep, RolloutHeader, RolloutPhase, RolloutShard, RolloutState,
    ShardCounts, TaskHint,
};
use tributary_proto::fleet::v1::RolloutPolicy;

use crate::catalog::{rollout_key, rollout_shard_key};
use crate::leader::LeaderError;
use crate::log::TRIM_SAFETY_AGE;
use crate::{Store, StoreError};

/// Fewest shards a rollout uses, however small the fleet.
const MIN_SHARDS: u32 = 256;

/// Most shards a rollout uses: the header carries a tally per shard, so it bounds the header.
const MAX_SHARDS: u32 = 8192;

/// Nodes per shard the count aims at. A check-in decodes the header (a tally per shard) and one
/// shard (a record per node), so the cost is smallest where the two are about equal in size.
const NODES_PER_SHARD: usize = 500;

/// The shard count for a rollout over `fleet` nodes: a power of two near `NODES_PER_SHARD` nodes
/// per shard, within `MIN_SHARDS..=MAX_SHARDS`. Chosen once, at the start of the rollout: it
/// decides which shard holds each node, so it cannot change while the rollout runs.
pub(crate) fn shards_for(fleet: usize) -> u32 {
    let wanted = fleet
        .div_ceil(NODES_PER_SHARD)
        .clamp(MIN_SHARDS as usize, MAX_SHARDS as usize);
    // `wanted` is at most `MAX_SHARDS`, a power of two, so rounding up stays in range.
    wanted.next_power_of_two() as u32
}

const WRITE_ATTEMPTS: usize = 5;

/// How long one commit attempt may take from its first read to its last write. A tenth of the
/// log's safety age and twice the per-call timeout, so a few slow calls still fit.
const COMMIT_DEADLINE: Duration = Duration::from_secs(120);
const _: () = assert!(COMMIT_DEADLINE.as_secs() * 4 <= TRIM_SAFETY_AGE.as_secs());

/// Most objects one batch writes at once: a batch can touch thousands of shards, each write also
/// trims (a listing and a delete), and the store should not see thousands of requests at a time.
const WRITE_CONCURRENCY: usize = 32;

const COMMIT_DURATION: &str = "tributary_rollout_commit_duration_seconds";
const QUEUE_DEPTH: &str = "tributary_rollout_queue_depth";
const COMMIT_FAILURES: &str = "tributary_rollout_commit_failures_total";

/// Why a batch's commit failed (label values of `tributary_rollout_commit_failures_total`; a shed
/// check-in is counted separately).
const FAIL_CONFLICT: &str = "conflict";
const FAIL_STORE_ERROR: &str = "store_error";
const FAIL_TIMEOUT: &str = "timeout";

fn failure_reason(e: &StoreError) -> &'static str {
    match e {
        StoreError::Conflict { .. } => FAIL_CONFLICT,
        StoreError::DeadlineExceeded { .. } => FAIL_TIMEOUT,
        StoreError::Backend { .. } | StoreError::Corrupt { .. } => FAIL_STORE_ERROR,
    }
}

/// Check-ins one group may have waiting for the writer on this replica. A full queue sheds the
/// next one; each waiting entry holds a copy of the node's report, so this bounds memory.
const MAX_QUEUED: usize = 4096;

/// What a shed check-in is told: the agent tries again after this, spread over the interval by
/// the agents' own jitter.
const SHED_RETRY_AFTER: Duration = Duration::from_secs(5);

/// Why a check-in was shed (label values of `tributary_rollout_checkins_shed_total`).
const SHED_QUEUE_FULL: &str = "queue_full";

/// Newest versions of each header and shard that a trim always keeps. Only the newest is ever
/// read; older ones go once past the store's safety age, or every read would list ever more
/// objects.
const KEPT: usize = 4;

/// What a check-in decided.
pub(crate) struct Outcome {
    /// The slot granted to the node, if any.
    pub(crate) hint: Option<TaskHint>,
    /// The node has reached a completed rollout's target: it needs no further check-in work.
    pub(crate) settled: bool,
}

/// One check-in as the rules read it.
struct Req<'a> {
    etag: &'a str,
    revision: u64,
    policy: &'a RolloutPolicy,
    node: NodeView<'a>,
    now_ms: u64,
    grant_ttl: Duration,
    fleet: usize,
}

/// A check-in that waits for the writer: the same fields, owned.
struct Owned {
    etag: String,
    revision: u64,
    policy: RolloutPolicy,
    id: String,
    attributes: NodeAttributes,
    state: ConfigState,
    desired_sha256: String,
    now_ms: u64,
    grant_ttl: Duration,
    fleet: usize,
}

impl Owned {
    fn of(r: &Req<'_>) -> Self {
        Self {
            etag: r.etag.to_owned(),
            revision: r.revision,
            policy: r.policy.clone(),
            id: r.node.id.to_owned(),
            attributes: r.node.attributes.clone(),
            state: r.node.state.clone(),
            desired_sha256: r.node.desired_sha256.to_owned(),
            now_ms: r.now_ms,
            grant_ttl: r.grant_ttl,
            fleet: r.fleet,
        }
    }

    fn req(&self) -> Req<'_> {
        Req {
            etag: &self.etag,
            revision: self.revision,
            policy: &self.policy,
            node: NodeView {
                id: &self.id,
                attributes: &self.attributes,
                state: &self.state,
                desired_sha256: &self.desired_sha256,
            },
            now_ms: self.now_ms,
            grant_ttl: self.grant_ttl,
            fleet: self.fleet,
        }
    }
}

/// A queued check-in and where its answer goes.
struct Queued {
    request: Owned,
    reply: oneshot::Sender<Result<Outcome, LeaderError>>,
}

/// One group's writer on this replica: the lock only one batch at a time holds, and the check-ins
/// waiting for it.
#[derive(Default)]
struct Group {
    writer: tokio::sync::Mutex<()>,
    queue: Mutex<VecDeque<Queued>>,
}

/// The rollout state of every group, in the control store.
pub(crate) struct Rollouts {
    store: Store,
    groups: Mutex<HashMap<String, Arc<Group>>>,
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

/// A header for a release that has just begun. Its shard count is the one for `fleet` nodes, or
/// the group's previous rollout's (`previous`, read by the same check-in) if that was larger: a
/// replica that has seen few nodes (it just started or took over) must not size a fleet-wide
/// rollout as if the fleet were small.
fn new_header(
    group: &str,
    etag: &str,
    revision: u64,
    policy: &RolloutPolicy,
    now_ms: u64,
    fleet: usize,
    previous: Option<&RolloutHeader>,
) -> RolloutHeader {
    let state = tributary_kernel::start_rollout(group, etag, policy, now_ms);
    RolloutHeader {
        release: state.release,
        version: state.version,
        phase: state.phase,
        phase_started: state.phase_started,
        shards: shards_for(fleet).max(previous.map_or(0, |h| h.shards)),
        revision,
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

fn empty_shard(etag: &str, revision: u64) -> RolloutShard {
    RolloutShard {
        version: etag.to_owned(),
        revision,
        ..Default::default()
    }
}

/// Whether `shard` holds records of the rollout `header` describes. The etag is a digest, so the
/// same config rolled out twice (with another rollout between) has the same one both times; the
/// header's revision is what tells the runs apart.
fn is_current(shard: &RolloutShard, header: &RolloutHeader) -> bool {
    shard.version == header.version && shard.revision == header.revision
}

/// A shard as read, with the store version it was read at.
struct Slot {
    version: u64,
    shard: RolloutShard,
    changed: bool,
}

/// A group's stored rollout state as check-ins see it while they are decided one after another:
/// the header and the shards they touched, changed in memory, and what must be written back.
struct Working {
    /// Store version the header was read at (0: none stored).
    header_version: u64,
    header: Option<RolloutHeader>,
    header_changed: bool,
    /// The header must be written before any shard: a grant or a new rollout is in this batch.
    header_first: bool,
    /// Ordered by shard number, so writes happen in one order.
    shards: BTreeMap<u32, Slot>,
}

impl Working {
    async fn load(store: &Store, hkey: &str) -> Result<Self, StoreError> {
        let (header_version, header) = match store.latest::<RolloutHeader>(hkey).await? {
            Some((v, h)) => (v, Some(h)),
            None => (0, None),
        };
        Ok(Self {
            header_version,
            header,
            header_changed: false,
            header_first: false,
            shards: BTreeMap::new(),
        })
    }

    fn is_changed(&self) -> bool {
        self.header_changed || self.shards.values().any(|s| s.changed)
    }

    /// Decides one check-in against the state as the check-ins before it left it, and applies
    /// the change to the copy.
    async fn apply(
        &mut self,
        store: &Store,
        group: &str,
        r: &Req<'_>,
    ) -> Result<Outcome, StoreError> {
        let current = match self.header.take() {
            Some(h) if h.version == r.etag => h,
            Some(h) if h.revision >= r.revision => {
                self.header = Some(h);
                return Ok(Outcome {
                    hint: None,
                    settled: false,
                });
            }
            previous => {
                // A new rollout: records read so far belong to an older one, which reads as empty.
                for slot in self.shards.values_mut() {
                    slot.shard = empty_shard(r.etag, r.revision);
                    slot.changed = false;
                }
                self.header_changed = true;
                self.header_first = true;
                new_header(
                    group,
                    r.etag,
                    r.revision,
                    r.policy,
                    r.now_ms,
                    r.fleet,
                    previous.as_ref(),
                )
            }
        };
        let header = self.header.insert(current);
        let id = r.node.id;
        let shard_no = shard_of(id, header.shards);
        let slot = match self.shards.entry(shard_no) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => {
                let (version, shard) = match store
                    .latest::<RolloutShard>(&rollout_shard_key(group, shard_no))
                    .await?
                {
                    Some((v, s)) if is_current(&s, header) => (v, s),
                    Some((v, _)) => (v, empty_shard(r.etag, header.revision)),
                    None => (0, empty_shard(r.etag, header.revision)),
                };
                e.insert(Slot {
                    version,
                    shard,
                    changed: false,
                })
            }
        };
        let before = slot.shard.nodes.get(id).cloned();
        let own_counts = slot.shard.counts.unwrap_or_default();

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
        let rest = totals_of(&adjust(&own_counts, before.as_ref(), None));
        others.known += rest.known;
        others.applied += rest.applied;
        others.failed += rest.failed;
        others.canary_known += rest.canary_known;
        others.canary_applied += rest.canary_applied;
        others.busy = header
            .slots
            .iter()
            .filter(|(holder, until)| holder.as_str() != id && **until > r.now_ms)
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
            r.policy,
            &r.node,
            r.now_ms,
            r.grant_ttl,
            || ulid::Ulid::new().to_string(),
        );

        let mut changed = false;
        if (phase.phase, phase.phase_started) != (header.phase, header.phase_started) {
            header.phase = phase.phase;
            header.phase_started = phase.phase_started;
            changed = true;
        }
        // Expired holders go; this node's own entry is set to what it now holds, if anything.
        let held = header.slots.len();
        header
            .slots
            .retain(|holder, until| holder == id || *until > r.now_ms);
        changed |= header.slots.len() != held;
        let own = entry
            .as_ref()
            .and_then(|e| slot_until(e, r.policy))
            .filter(|until| *until > r.now_ms);
        if header.slots.get(id).copied() != own {
            match own {
                Some(until) => header.slots.insert(id.to_owned(), until),
                None => header.slots.remove(id),
            };
            changed = true;
        }
        let new_counts = adjust(&own_counts, before.as_ref(), entry.as_ref());
        if header.counts.get(&shard_no) != Some(&new_counts) {
            header.counts.insert(shard_no, new_counts);
            changed = true;
        }
        self.header_changed |= changed;

        if entry != before {
            slot.changed = true;
        }
        if let Some(e) = &entry {
            slot.shard.nodes.insert(id.to_owned(), e.clone());
        }
        if slot.shard.counts != Some(new_counts) {
            slot.shard.counts = Some(new_counts);
            slot.changed = true;
        }
        self.header_first |= is_new_grant(before.as_ref(), entry.as_ref());
        let settled = entry
            .as_ref()
            .is_some_and(|e| e.status == NodeStep::NodeStepApplied as i32)
            && phase.phase == RolloutPhase::RolloutPhaseComplete as i32;
        Ok(Outcome { hint, settled })
    }
}

impl Rollouts {
    pub(crate) fn new(store: Store) -> Self {
        // A rate over the first interval is exact only if the counters exist from the start.
        for name in [
            "tributary_rollout_commits_total",
            "tributary_rollout_commit_checkins_total",
        ] {
            metrics::counter!(name).increment(0);
        }
        metrics::counter!("tributary_rollout_checkins_shed_total", "reason" => SHED_QUEUE_FULL)
            .increment(0);
        for reason in [FAIL_CONFLICT, FAIL_STORE_ERROR, FAIL_TIMEOUT] {
            metrics::counter!(COMMIT_FAILURES, "reason" => reason).increment(0);
        }
        metrics::gauge!(QUEUE_DEPTH).set(0.0);
        Self {
            store,
            groups: Mutex::new(HashMap::new()),
        }
    }

    fn group(&self, key: &str) -> Arc<Group> {
        let mut groups = self
            .groups
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        groups.entry(key.to_owned()).or_default().clone()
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
            .filter(|(_, s)| is_current(s, &header))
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

    /// One node's check-in: decides and, when the state changed, writes it (with whatever other
    /// check-ins of the group are waiting). `revision` is the version of the group's log the
    /// caller's catalog snapshot holds; a check-in from an older one than the stored rollout's
    /// changes nothing (a rollout never moves backwards). `fleet` is how many nodes the replica
    /// knows; with the previous rollout's count it sizes the shards only when this check-in
    /// starts the rollout.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn check_in(
        &self,
        group: &str,
        etag: &str,
        revision: u64,
        policy: &RolloutPolicy,
        node: &NodeView<'_>,
        now_ms: u64,
        grant_ttl: Duration,
        fleet: usize,
    ) -> Result<Outcome, LeaderError> {
        let hkey = rollout_key(group);
        let req = Req {
            etag,
            revision,
            policy,
            node: node.clone(),
            now_ms,
            grant_ttl,
            fleet,
        };
        // Deciding is read-only and runs unlocked; only a change goes to the writer.
        let mut view = Working::load(&self.store, &hkey).await?;
        let outcome = view.apply(&self.store, group, &req).await?;
        if !view.is_changed() {
            return Ok(outcome);
        }
        let writer = self.group(&hkey);
        for _ in 0..WRITE_ATTEMPTS {
            let (reply, mut answer) = oneshot::channel();
            {
                let mut queue = writer
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if queue.len() >= MAX_QUEUED {
                    metrics::counter!("tributary_rollout_checkins_shed_total", "reason" => SHED_QUEUE_FULL)
                        .increment(1);
                    return Err(LeaderError::Throttled {
                        retry_after: SHED_RETRY_AFTER,
                    });
                }
                queue.push_back(Queued {
                    request: Owned::of(&req),
                    reply,
                });
            }
            // Either another caller's batch answers this one, or this caller gets the writer and
            // writes the batch it is in.
            let answered = tokio::select! {
                answered = &mut answer => answered.ok(),
                held = writer.writer.lock() => {
                    match answer.try_recv() {
                        Ok(a) => Some(a),
                        Err(oneshot::error::TryRecvError::Closed) => None,
                        Err(oneshot::error::TryRecvError::Empty) => {
                            self.write_queued(group, &hkey, &writer).await;
                            drop(held);
                            answer.try_recv().ok()
                        }
                    }
                }
            };
            // No answer: the writer that took this check-in was cancelled; queue it again.
            if let Some(answered) = answered {
                return answered;
            }
        }
        Err(LeaderError::Contended(hkey))
    }

    /// Writes everything queued for the group as one batch and answers each waiter. Called with
    /// the group's writer held.
    async fn write_queued(&self, group: &str, hkey: &str, writer: &Group) {
        let batch: Vec<Queued> = writer
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain(..)
            .collect();
        if batch.is_empty() {
            return;
        }
        let (requests, replies): (Vec<Owned>, Vec<_>) =
            batch.into_iter().map(|q| (q.request, q.reply)).unzip();
        metrics::gauge!(QUEUE_DEPTH).set(requests.len() as f64);
        let started = tokio::time::Instant::now();
        metrics::counter!("tributary_rollout_commits_total").increment(1);
        metrics::counter!("tributary_rollout_commit_checkins_total")
            .increment(requests.len() as u64);
        // A waiter that gave up has dropped its receiver; there is nobody to tell.
        let committed = self.commit(group, &requests).await;
        metrics::histogram!(COMMIT_DURATION).record(started.elapsed().as_secs_f64());
        if let Err(e) = &committed {
            metrics::counter!(COMMIT_FAILURES, "reason" => failure_reason(e)).increment(1);
        }
        match committed {
            Ok(outcomes) => {
                for (reply, outcome) in replies.into_iter().zip(outcomes) {
                    reply.send(Ok(outcome)).ok();
                }
            }
            Err(StoreError::Conflict { .. }) => {
                for reply in replies {
                    reply
                        .send(Err(LeaderError::Contended(hkey.to_owned())))
                        .ok();
                }
            }
            Err(e) => {
                let shared = Arc::new(e);
                for reply in replies {
                    reply
                        .send(Err(LeaderError::SharedStore(shared.clone())))
                        .ok();
                }
            }
        }
    }

    /// Decides `requests` in order against the stored state and writes the result: every changed
    /// shard once and the header once. A lost race re-reads and decides them all again.
    async fn commit(&self, group: &str, requests: &[Owned]) -> Result<Vec<Outcome>, StoreError> {
        let hkey = rollout_key(group);
        let mut lost = None;
        for _ in 0..WRITE_ATTEMPTS {
            let attempt = self.attempt(group, &hkey, requests);
            match tokio::time::timeout(COMMIT_DEADLINE, attempt).await {
                Ok(Ok(outcomes)) => return Ok(outcomes),
                Ok(Err(e @ StoreError::Conflict { .. })) => lost = Some(e),
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err(StoreError::DeadlineExceeded { key: hkey }),
            }
        }
        Err(lost.unwrap_or_else(|| StoreError::Conflict {
            key: hkey,
            version: 0,
        }))
    }

    /// One read, decide and write of a batch.
    async fn attempt(
        &self,
        group: &str,
        hkey: &str,
        requests: &[Owned],
    ) -> Result<Vec<Outcome>, StoreError> {
        let mut view = Working::load(&self.store, hkey).await?;
        let mut outcomes = Vec::with_capacity(requests.len());
        for request in requests {
            outcomes.push(view.apply(&self.store, group, &request.req()).await?);
        }
        self.write(group, hkey, view).await?;
        Ok(outcomes)
    }

    /// The changed header and shards of `view`. When the header goes first, the shards are written
    /// only if it succeeded; otherwise the header is written only if every shard was.
    async fn write(&self, group: &str, hkey: &str, view: Working) -> Result<(), StoreError> {
        let header = view
            .header
            .as_ref()
            .filter(|_| view.header_changed)
            .map(|h| self.put(hkey, view.header_version, h));
        // Every write runs even if one fails, so what is left is an ordinary partial write.
        let puts: Vec<_> = view
            .shards
            .iter()
            .filter(|(_, s)| s.changed)
            .map(|(k, s)| self.put_shard(group, *k, s))
            .collect();
        let shards = async {
            first_error(
                futures::stream::iter(puts)
                    .buffer_unordered(WRITE_CONCURRENCY)
                    .collect()
                    .await,
            )
        };
        if view.header_first {
            if let Some(header) = header {
                header.await?;
            }
            shards.await
        } else {
            shards.await?;
            match header {
                Some(header) => header.await,
                None => Ok(()),
            }
        }
    }

    async fn put_shard(&self, group: &str, shard_no: u32, slot: &Slot) -> Result<(), StoreError> {
        self.put(
            &rollout_shard_key(group, shard_no),
            slot.version,
            &slot.shard,
        )
        .await
    }

    async fn put<M: prost::Message + Default>(
        &self,
        key: &str,
        version: u64,
        m: &M,
    ) -> Result<(), StoreError> {
        self.store.append(key, version, m).await?;
        self.trim(key).await;
        Ok(())
    }

    /// Drops old versions; a failure only leaves them for the next write to remove.
    async fn trim(&self, key: &str) {
        if let Err(e) = self.store.trim(key, KEPT).await {
            tracing::warn!(key, error = %e, "could not trim old rollout versions");
        }
    }
}

/// The first failure of a set of writes that all ran: a lost race (retried by the caller) only if
/// nothing worse happened.
fn first_error(results: Vec<Result<(), StoreError>>) -> Result<(), StoreError> {
    let mut lost = None;
    for r in results {
        match r {
            Ok(()) => {}
            Err(e @ StoreError::Conflict { .. }) => lost = Some(e),
            Err(e) => return Err(e),
        }
    }
    lost.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests;
