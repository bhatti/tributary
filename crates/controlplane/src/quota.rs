// SPDX-License-Identifier: AGPL-3.0-or-later
//! Token buckets: the request quota of the Admin API and the per-node quota of usage reports.
//!
//! Theory of operation: a bucket holds up to `burst` requests and refills at a steady rate; a
//! request takes one, and one that finds none is refused with the time until a token exists, so a
//! well-behaved client waits exactly as long as needed. [`Quota`] is one bucket per tenant (an
//! `Admin` serves one tenant, so memory is constant): a runaway script cannot starve the leader of
//! the nodes' own heartbeats (the node protocol is paced separately, see `pacer`). [`NodeQuota`]
//! is one bucket per node id, so a buggy or hostile node cannot make the leader write unbounded
//! usage objects; its map is bounded: a bucket that has refilled to full is the same as no bucket,
//! so idle ones are dropped, and when the map is still full a new node is refused (counted by the
//! caller) rather than the map growing. Tokens are counted in 1/60000 so refill needs no floating
//! point at any rate up to per minute: the bucket gains `elapsed_ms * per_minute` units. The clock
//! is injected, so tests control time.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use crate::apierr::ApiError;

/// Requests per second when the config names none.
pub const DEFAULT_PER_SECOND: u32 = 50;
/// Burst when the config names none.
pub const DEFAULT_BURST: u32 = 100;
/// Usage reports per minute one node may send when the config names none.
pub const DEFAULT_USAGE_PER_MINUTE: u32 = 4;
/// Usage reports one node may send at once when the config names none.
pub const DEFAULT_USAGE_BURST: u32 = 20;
/// Units of a token per request: a token is 60000 units, so a rate of `n` per minute adds `n`
/// units per millisecond.
const COST: u64 = 60_000;
/// Distinct nodes a [`NodeQuota`] tracks at once (about 100 MB at the limit).
pub const MAX_TRACKED_NODES: usize = 1 << 20;
/// Idle buckets are dropped at most this often.
const SWEEP_EVERY_MS: u64 = 60_000;
/// A full map is swept again no sooner than this, so a flood of new nodes costs one pass a second.
const FULL_SWEEP_EVERY_MS: u64 = 1_000;

struct Bucket {
    /// Units of a token.
    tokens: u64,
    at_ms: u64,
}

impl Bucket {
    fn full(capacity: u64, now_ms: u64) -> Self {
        Self {
            tokens: capacity,
            at_ms: now_ms,
        }
    }

    /// Refills to `now_ms` (a clock that steps back mints nothing).
    fn refill(&mut self, now_ms: u64, per_minute: u64, capacity: u64) {
        let elapsed = now_ms.saturating_sub(self.at_ms);
        self.at_ms = self.at_ms.max(now_ms);
        self.tokens = self
            .tokens
            .saturating_add(elapsed.saturating_mul(per_minute))
            .min(capacity);
    }

    /// Takes one request's worth at `now_ms`, or says how long until it can be taken.
    fn take(&mut self, now_ms: u64, per_minute: u64, capacity: u64) -> Result<(), Duration> {
        self.refill(now_ms, per_minute, capacity);
        if self.tokens >= COST {
            self.tokens -= COST;
            return Ok(());
        }
        Err(Duration::from_millis(
            (COST - self.tokens).div_ceil(per_minute),
        ))
    }
}

/// A token bucket for one tenant's Admin API requests.
pub struct Quota {
    per_minute: u64,
    capacity: u64,
    bucket: Mutex<Bucket>,
}

impl Quota {
    /// A full bucket of `burst` requests refilled at `per_second` (both at least 1), starting at
    /// `now_ms`.
    pub fn new(per_second: u32, burst: u32, now_ms: u64) -> Self {
        Self::per_minute(per_second.saturating_mul(60), burst, now_ms)
    }

    /// A full bucket of `burst` requests refilled at `per_minute` (both at least 1).
    pub fn per_minute(per_minute: u32, burst: u32, now_ms: u64) -> Self {
        let capacity = u64::from(burst.max(1)) * COST;
        Self {
            per_minute: u64::from(per_minute.max(1)),
            capacity,
            bucket: Mutex::new(Bucket::full(capacity, now_ms)),
        }
    }

    /// Takes one request's worth at `now_ms`, or says how long until it can be taken.
    pub fn admit(&self, now_ms: u64) -> Result<(), ApiError> {
        self.bucket
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take(now_ms, self.per_minute, self.capacity)
            .map_err(|retry_after| ApiError::Throttled { retry_after })
    }
}

/// Why a node's request was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRefusal {
    /// The node used its burst and is over its rate.
    RateLimited {
        /// Until a token exists.
        retry_after: Duration,
    },
    /// The control plane tracks as many nodes as it will and this one is new.
    TrackingFull {
        /// Until the map is swept again.
        retry_after: Duration,
    },
}

impl NodeRefusal {
    /// The metric label of the reason.
    pub fn reason(&self) -> &'static str {
        match self {
            NodeRefusal::RateLimited { .. } => "rate_limited",
            NodeRefusal::TrackingFull { .. } => "tracking_full",
        }
    }

    /// How long the node should wait.
    pub fn retry_after(&self) -> Duration {
        match self {
            NodeRefusal::RateLimited { retry_after }
            | NodeRefusal::TrackingFull { retry_after } => *retry_after,
        }
    }
}

struct Nodes {
    buckets: HashMap<String, Bucket>,
    swept_ms: u64,
}

/// One token bucket per node id, in a map of at most `max_nodes` entries.
pub struct NodeQuota {
    per_minute: u64,
    capacity: u64,
    max_nodes: usize,
    nodes: Mutex<Nodes>,
}

impl NodeQuota {
    /// Buckets of `burst` requests refilled at `per_minute` (both at least 1) for at most
    /// `max_nodes` nodes (at least 1).
    pub fn new(per_minute: u32, burst: u32, max_nodes: usize) -> Self {
        Self {
            per_minute: u64::from(per_minute.max(1)),
            capacity: u64::from(burst.max(1)) * COST,
            max_nodes: max_nodes.max(1),
            nodes: Mutex::new(Nodes {
                buckets: HashMap::new(),
                swept_ms: 0,
            }),
        }
    }

    /// Takes one request's worth for `node` at `now_ms`.
    pub fn admit(&self, node: &str, now_ms: u64) -> Result<(), NodeRefusal> {
        let mut nodes = self
            .nodes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (per_minute, capacity) = (self.per_minute, self.capacity);
        if let Some(b) = nodes.buckets.get_mut(node) {
            return b
                .take(now_ms, per_minute, capacity)
                .map_err(|retry_after| NodeRefusal::RateLimited { retry_after });
        }
        let since = now_ms.saturating_sub(nodes.swept_ms);
        let full = nodes.buckets.len() >= self.max_nodes;
        if since >= SWEEP_EVERY_MS || (full && since >= FULL_SWEEP_EVERY_MS) {
            nodes.swept_ms = now_ms;
            nodes.buckets.retain(|_, b| {
                b.refill(now_ms, per_minute, capacity);
                b.tokens < capacity
            });
        }
        if nodes.buckets.len() >= self.max_nodes {
            return Err(NodeRefusal::TrackingFull {
                retry_after: Duration::from_millis(FULL_SWEEP_EVERY_MS),
            });
        }
        nodes
            .buckets
            .entry(node.to_owned())
            .or_insert_with(|| Bucket::full(capacity, now_ms))
            .take(now_ms, per_minute, capacity)
            .map_err(|retry_after| NodeRefusal::RateLimited { retry_after })
    }

    /// Nodes tracked now.
    pub fn tracked(&self) -> usize {
        self.nodes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .buckets
            .len()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn a_burst_is_served_then_requests_wait_for_the_refill() {
        let q = Quota::new(10, 3, 1_000);
        for _ in 0..3 {
            q.admit(1_000).unwrap();
        }
        // Empty: a token takes 100 ms at 10 per second.
        assert_eq!(
            q.admit(1_000),
            Err(ApiError::Throttled {
                retry_after: Duration::from_millis(100)
            })
        );
        // Halfway through the wait the hint shrinks; at the end the request is served.
        assert_eq!(
            q.admit(1_040),
            Err(ApiError::Throttled {
                retry_after: Duration::from_millis(60)
            })
        );
        q.admit(1_100).unwrap();
        assert!(q.admit(1_100).is_err());
    }

    #[test]
    fn an_idle_bucket_never_holds_more_than_the_burst() {
        let q = Quota::new(100, 2, 0);
        q.admit(0).unwrap();
        q.admit(0).unwrap();
        // A day later only the burst is available.
        q.admit(86_400_000).unwrap();
        q.admit(86_400_000).unwrap();
        assert!(q.admit(86_400_000).is_err());
    }

    #[test]
    fn a_clock_that_steps_back_does_not_mint_tokens() {
        let q = Quota::new(10, 1, 5_000);
        q.admit(5_000).unwrap();
        assert!(q.admit(4_000).is_err());
        assert!(q.admit(5_000).is_err());
    }

    #[test]
    fn a_rate_per_minute_refills_exactly_and_hints_the_exact_wait() {
        // 4 per minute: a token takes 15 s.
        let q = Quota::per_minute(4, 1, 0);
        q.admit(0).unwrap();
        assert_eq!(
            q.admit(5_000),
            Err(ApiError::Throttled {
                retry_after: Duration::from_millis(10_000)
            })
        );
        q.admit(15_000).unwrap();
    }

    #[test]
    fn each_node_has_its_own_bucket() {
        let q = NodeQuota::new(4, 2, 10);
        q.admit("a", 0).unwrap();
        q.admit("a", 0).unwrap();
        assert_eq!(
            q.admit("a", 0),
            Err(NodeRefusal::RateLimited {
                retry_after: Duration::from_secs(15)
            })
        );
        // Another node is not affected by a's use.
        q.admit("b", 0).unwrap();
        q.admit("a", 15_000).unwrap();
    }

    #[test]
    fn the_map_is_bounded_and_idle_buckets_make_room() {
        let q = NodeQuota::new(60, 1, 2);
        q.admit("a", 0).unwrap();
        q.admit("b", 0).unwrap();
        // Both buckets are empty (burst 1), so nothing can be dropped and a third node is refused.
        let refused = q.admit("c", 500).unwrap_err();
        assert_eq!(refused.reason(), "tracking_full");
        assert_eq!(refused.retry_after(), Duration::from_secs(1));
        assert_eq!(q.tracked(), 2);
        // At one second a and b are full again (60 per minute is one a second): they are dropped
        // and c fits.
        q.admit("c", 1_000).unwrap();
        assert_eq!(q.tracked(), 1);
    }

    #[test]
    fn idle_buckets_are_dropped_even_when_the_map_is_not_full() {
        let q = NodeQuota::new(4, 5, 100);
        for i in 0..50 {
            q.admit(&format!("n{i}"), 0).unwrap();
        }
        assert_eq!(q.tracked(), 50);
        // A new node a minute later sweeps every bucket that has refilled: one token refills in
        // 15 s.
        q.admit("late", SWEEP_EVERY_MS).unwrap();
        assert_eq!(q.tracked(), 1);
    }

    proptest! {
        /// A node's served requests never exceed burst plus its refill, whatever other nodes do.
        #[test]
        fn a_node_never_exceeds_its_share_whatever_the_others_do(
            per_minute in 1u32..600,
            burst in 1u32..30,
            steps in proptest::collection::vec((0u64..20_000, 0usize..4), 1..300),
        ) {
            let q = NodeQuota::new(per_minute, burst, 3);
            let (mut now, mut served) = (0u64, [0u64; 4]);
            for (gap, node) in steps {
                now += gap;
                if q.admit(&format!("n{node}"), now).is_ok() {
                    served[node] += 1;
                }
            }
            for s in served {
                prop_assert!(s <= u64::from(burst) + now * u64::from(per_minute) / 60_000);
            }
        }

        /// Over any arrival pattern the number served never exceeds burst plus the refill earned.
        #[test]
        fn served_requests_never_exceed_what_the_bucket_earned(
            per_second in 1u32..200,
            burst in 1u32..50,
            gaps in proptest::collection::vec(0u64..500, 1..200),
        ) {
            let q = Quota::new(per_second, burst, 0);
            let (mut now, mut served) = (0u64, 0u64);
            for gap in gaps {
                now += gap;
                if q.admit(now).is_ok() {
                    served += 1;
                }
            }
            prop_assert!(served <= u64::from(burst) + now * u64::from(per_second) / 1000);
        }
    }
}
