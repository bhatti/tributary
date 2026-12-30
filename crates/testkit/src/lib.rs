// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Test support shared by every crate: a deterministic clock so tests never sleep.
//!
//! # Architecture Context
//! Domain code takes a `Clock` capability (an effect trait defined in `kernel`, added in I1).
//! Tests inject [`ManualClock`]; the composition root injects the system clock.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// A clock that only moves when a test advances it.
///
/// # Examples
/// ```
/// use std::time::Duration;
/// use tributary_testkit::ManualClock;
/// let clock = ManualClock::new();
/// clock.advance(Duration::from_millis(100));
/// assert_eq!(clock.now_millis(), 100);
/// ```
#[derive(Debug, Default)]
pub struct ManualClock {
    millis: AtomicU64,
}

impl ManualClock {
    /// Creates a clock at time zero.
    pub fn new() -> Self {
        Self::default()
    }

    /// Current time in milliseconds since the clock's epoch.
    pub fn now_millis(&self) -> u64 {
        self.millis.load(Ordering::SeqCst)
    }

    /// Moves time forward by `by`.
    pub fn advance(&self, by: Duration) {
        self.millis
            .fetch_add(by.as_millis() as u64, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starts_at_zero() {
        assert_eq!(ManualClock::new().now_millis(), 0);
    }

    #[test]
    fn advances_only_when_told() {
        let c = ManualClock::new();
        c.advance(Duration::from_secs(2));
        c.advance(Duration::from_millis(5));
        assert_eq!(c.now_millis(), 2005);
    }
}
