// SPDX-License-Identifier: AGPL-3.0-or-later

//! Tells nodes how long to wait before their next heartbeat, and lengthens it when the replica is
//! busy.
//!
//! Theory of operation. The replica measures how long it spends deciding heartbeats and keeps the
//! busy time of the last [`WINDOW_SECS`] seconds in one-second buckets. Utilization is busy time
//! over wall time (above 1 when callers run in parallel). While it stays at or below
//! [`TARGET`] the nodes get the configured interval; above it the interval is stretched in
//! proportion (utilization / target), up to the configured ceiling, so the offered load falls to
//! what the replica can serve instead of queueing until requests time out. Nodes slow down on
//! their own and speed up again as the window drains. No heartbeat is refused and no state is
//! kept per node.

use std::sync::Mutex;
use std::time::Duration;

/// Seconds of history the utilization is computed over.
const WINDOW_SECS: usize = 10;
/// Utilization the replica is comfortable at; above it the interval is stretched.
const TARGET: f64 = 0.5;
/// Utilization at which the replica stops deciding heartbeats and sheds them (answers "throttled"
/// at once, changing nothing), because stretching the interval is no longer enough, unless
/// configured otherwise.
pub(crate) const DEFAULT_SHED: f64 = 1.5;

#[derive(Clone, Copy, Default)]
struct Bucket {
    second: u64,
    busy_us: u64,
}

/// The interval to tell nodes, given the load the replica has seen.
pub(crate) struct Pacer {
    base: Duration,
    ceiling: Duration,
    shed: f64,
    buckets: Mutex<[Bucket; WINDOW_SECS]>,
}

impl Pacer {
    /// `base` is the interval when idle; `ceiling` the longest one ever told (at least `base`).
    pub(crate) fn new(base: Duration, ceiling: Duration, shed: f64) -> Self {
        Self {
            base,
            ceiling: ceiling.max(base),
            shed,
            buckets: Mutex::new([Bucket::default(); WINDOW_SECS]),
        }
    }

    /// Records that deciding one heartbeat took `busy` at wall time `now_ms`.
    pub(crate) fn observe(&self, now_ms: u64, busy: Duration) {
        let second = now_ms / 1000;
        let mut buckets = self
            .buckets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let b = &mut buckets[(second as usize) % WINDOW_SECS];
        if b.second != second {
            *b = Bucket { second, busy_us: 0 };
        }
        b.busy_us = b
            .busy_us
            .saturating_add(u64::try_from(busy.as_micros()).unwrap_or(u64::MAX));
    }

    /// Busy time per wall time over the window ending at `now_ms`.
    pub(crate) fn utilization(&self, now_ms: u64) -> f64 {
        let now = now_ms / 1000;
        let buckets = self
            .buckets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let busy_us: u64 = buckets
            .iter()
            .filter(|b| b.second + WINDOW_SECS as u64 > now && b.second <= now)
            .map(|b| b.busy_us)
            .sum();
        busy_us as f64 / (WINDOW_SECS as f64 * 1_000_000.0)
    }

    /// Whether the replica is past what stretching the interval can absorb.
    pub(crate) fn overloaded(&self, now_ms: u64) -> bool {
        self.utilization(now_ms) >= self.shed
    }

    /// The interval to tell a node now.
    pub(crate) fn interval(&self, now_ms: u64) -> Duration {
        let factor = (self.utilization(now_ms) / TARGET).max(1.0);
        self.base.mul_f64(factor).min(self.ceiling)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const BASE: Duration = Duration::from_secs(10);
    const CEILING: Duration = Duration::from_secs(120);

    /// Busy for `ms_per_second` milliseconds in each of `seconds` seconds starting at `from`.
    fn load(p: &Pacer, from: u64, seconds: u64, ms_per_second: u64) {
        for s in from..from + seconds {
            p.observe(s * 1000, Duration::from_millis(ms_per_second));
        }
    }

    #[test]
    fn an_idle_replica_tells_the_configured_interval() {
        let p = Pacer::new(BASE, CEILING, DEFAULT_SHED);
        assert_eq!(p.interval(5_000), BASE);
        load(&p, 0, 10, 100); // 10% busy
        assert_eq!(p.interval(10_000), BASE);
    }

    #[test]
    fn a_busy_replica_stretches_the_interval_in_proportion() {
        let p = Pacer::new(BASE, CEILING, DEFAULT_SHED);
        load(&p, 0, 10, 1000); // 100% busy: twice the target
        let told = p.interval(9_999);
        assert_eq!(told, BASE * 2);
    }

    #[test]
    fn the_interval_never_passes_the_ceiling() {
        let p = Pacer::new(BASE, CEILING, DEFAULT_SHED);
        load(&p, 0, 10, 1000);
        // Eight callers in parallel: utilization 8, far past the ceiling.
        for s in 0..10 {
            for _ in 0..7 {
                p.observe(s * 1000, Duration::from_millis(1000));
            }
        }
        assert_eq!(p.interval(9_999), CEILING);
    }

    #[test]
    fn the_interval_recovers_when_the_load_leaves_the_window() {
        let p = Pacer::new(BASE, CEILING, DEFAULT_SHED);
        load(&p, 0, 10, 1000);
        assert!(p.interval(9_999) > BASE);
        assert_eq!(p.interval(25_000), BASE);
    }

    #[test]
    fn a_replica_past_the_shed_level_is_overloaded_and_recovers() {
        let p = Pacer::new(BASE, CEILING, DEFAULT_SHED);
        load(&p, 0, 10, 1000);
        assert!(!p.overloaded(9_999));
        for s in 0..10 {
            p.observe(s * 1000, Duration::from_millis(600));
        }
        assert!(p.overloaded(9_999));
        assert!(!p.overloaded(25_000));
    }

    proptest! {
        /// Oracle: the told interval is `base * max(1, utilization / target)` clamped to the
        /// ceiling, never below the base and never above the ceiling, whatever the load.
        #[test]
        fn the_interval_stays_between_base_and_ceiling_and_follows_load(
            busy in proptest::collection::vec((0u64..10, 0u64..3000), 0..50),
        ) {
            let p = Pacer::new(BASE, CEILING, DEFAULT_SHED);
            let mut total_us = 0u64;
            for (s, ms) in &busy {
                p.observe(s * 1000, Duration::from_millis(*ms));
                total_us += ms * 1000;
            }
            let util = total_us as f64 / 10_000_000.0;
            let want = BASE.mul_f64((util / 0.5).max(1.0)).min(CEILING);
            let got = p.interval(9_999);
            prop_assert!(got >= BASE && got <= CEILING);
            prop_assert!((got.as_secs_f64() - want.as_secs_f64()).abs() < 1e-6);
        }
    }
}
