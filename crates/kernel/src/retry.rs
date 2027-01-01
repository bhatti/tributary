// SPDX-License-Identifier: AGPL-3.0-or-later

//! Retry decisions as pure functions (design rule 11): exponential backoff with full jitter,
//! a bounded number of attempts, and a clear end state. The caller supplies the random number,
//! so every property is testable without a clock or an RNG.

use std::time::Duration;

pub use tributary_proto::config::v1::RetryPolicy;

fn to_std(d: &prost_types::Duration) -> Duration {
    Duration::new(
        u64::try_from(d.seconds).unwrap_or(0),
        u32::try_from(d.nanos).unwrap_or(0),
    )
}

/// The longest wait after `attempt` failures in a row (1 for the first): `initial` doubled per
/// failure, never above `max`. The one exponential schedule behind every retry in the system;
/// callers add their own jitter or floor on top.
pub fn backoff_ceiling(initial: Duration, max: Duration, attempt: u32) -> Duration {
    let doublings = attempt.saturating_sub(1).min(31);
    initial.saturating_mul(1u32 << doublings).min(max)
}

/// What to do after a failed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// Wait this long, then try again.
    After(Duration),
    /// Stop; the batch goes to the dead-letter path or is counted as dropped.
    GiveUp,
}

/// Whether a failure is worth retrying.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// May succeed later (receiver busy, network).
    Transient,
    /// Will not succeed (invalid data, refused).
    Permanent,
}

/// Behaviour on the proto `RetryPolicy`; an unset or zero field means its default.
pub trait RetryPolicyExt {
    /// Base delay (default 100 ms).
    fn initial_backoff(&self) -> Duration;
    /// Upper bound on any delay (default 30 s).
    fn max_backoff(&self) -> Duration;
    /// Total tries including the first (default 5).
    fn max_attempts(&self) -> u32;
    /// Decides after `attempt` (1 = the first try) failed. `jitter` is uniform in `[0, 1]`.
    fn after_failure(&self, attempt: u32, failure: Failure, jitter: f64) -> Retry;
}

impl RetryPolicyExt for RetryPolicy {
    fn initial_backoff(&self) -> Duration {
        self.initial_backoff
            .as_ref()
            .map(to_std)
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_millis(100))
    }

    fn max_backoff(&self) -> Duration {
        self.max_backoff
            .as_ref()
            .map(to_std)
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(30))
    }

    fn max_attempts(&self) -> u32 {
        if self.max_attempts == 0 {
            5
        } else {
            self.max_attempts
        }
    }

    fn after_failure(&self, attempt: u32, failure: Failure, jitter: f64) -> Retry {
        match failure {
            Failure::Permanent => Retry::GiveUp,
            Failure::Transient if attempt >= self.max_attempts() => Retry::GiveUp,
            Failure::Transient => {
                let ceiling = backoff_ceiling(self.initial_backoff(), self.max_backoff(), attempt);
                Retry::After(ceiling.mul_f64(jitter.clamp(0.0, 1.0)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn policy_of(base_ms: u64, cap_ms: u64, max: u32) -> RetryPolicy {
        let d = |ms: u64| prost_types::Duration {
            seconds: (ms / 1000) as i64,
            nanos: ((ms % 1000) * 1_000_000) as i32,
        };
        RetryPolicy {
            initial_backoff: Some(d(base_ms)),
            max_backoff: Some(d(cap_ms)),
            max_attempts: max,
        }
    }

    fn policy() -> RetryPolicy {
        policy_of(100, 2000, 4)
    }

    #[test]
    fn permanent_failures_are_never_retried() {
        assert_eq!(
            policy().after_failure(1, Failure::Permanent, 0.5),
            Retry::GiveUp
        );
    }

    #[test]
    fn gives_up_exactly_at_max_attempts() {
        let p = policy();
        assert!(matches!(
            p.after_failure(3, Failure::Transient, 1.0),
            Retry::After(_)
        ));
        assert_eq!(p.after_failure(4, Failure::Transient, 1.0), Retry::GiveUp);
    }

    #[test]
    fn the_ceiling_doubles_per_failure_up_to_the_cap() {
        let at = |n| backoff_ceiling(Duration::from_secs(5), Duration::from_secs(300), n);
        assert_eq!(at(0), Duration::from_secs(5));
        assert_eq!(at(1), Duration::from_secs(5));
        assert_eq!(at(2), Duration::from_secs(10));
        assert_eq!(at(7), Duration::from_secs(300));
        assert_eq!(at(u32::MAX), Duration::from_secs(300));
    }

    proptest! {
        /// Oracle: min(initial * 2^(n-1), max) in wide integers, with no overflow to hide behind.
        #[test]
        fn the_ceiling_matches_exact_arithmetic(n in 0u32..80, initial_ms in 1u64..10_000, cap_ms in 1u64..1_000_000) {
            let want = (u128::from(initial_ms) << n.saturating_sub(1).min(60)).min(u128::from(cap_ms));
            let got = backoff_ceiling(Duration::from_millis(initial_ms), Duration::from_millis(cap_ms), n);
            prop_assert_eq!(got.as_millis(), want);
        }
    }

    #[test]
    fn full_jitter_bounds_the_delay_by_the_exponential_ceiling() {
        let p = policy();
        assert_eq!(
            p.after_failure(1, Failure::Transient, 1.0),
            Retry::After(Duration::from_millis(100))
        );
        assert_eq!(
            p.after_failure(2, Failure::Transient, 1.0),
            Retry::After(Duration::from_millis(200))
        );
        assert_eq!(
            p.after_failure(3, Failure::Transient, 0.5),
            Retry::After(Duration::from_millis(200))
        );
        assert_eq!(
            p.after_failure(1, Failure::Transient, 0.0),
            Retry::After(Duration::ZERO)
        );
    }

    proptest! {
        /// Whatever the attempt and jitter, the delay never exceeds the cap and attempts are bounded.
        #[test]
        fn delay_never_exceeds_the_cap(attempt in 1u32..200, jitter in 0.0f64..=1.0, cap_ms in 1u64..100_000, base_ms in 1u64..10_000, max in 1u32..50) {
            let p = policy_of(base_ms, cap_ms, max);
            match p.after_failure(attempt, Failure::Transient, jitter) {
                Retry::After(d) => { prop_assert!(d <= p.max_backoff()); prop_assert!(attempt < max); }
                Retry::GiveUp => prop_assert!(attempt >= max),
            }
        }
    }

    #[test]
    fn configured_backoffs_are_used_and_unset_or_negative_ones_fall_back() {
        let d = |seconds, nanos| Some(prost_types::Duration { seconds, nanos });
        let p = RetryPolicy {
            initial_backoff: d(0, 250_000_000),
            max_backoff: d(2, 0),
            ..Default::default()
        };
        assert_eq!(p.initial_backoff(), Duration::from_millis(250));
        assert_eq!(p.max_backoff(), Duration::from_secs(2));
        let unset = RetryPolicy::default();
        assert_eq!(unset.initial_backoff(), Duration::from_millis(100));
        assert_eq!(unset.max_backoff(), Duration::from_secs(30));
        let negative = RetryPolicy {
            initial_backoff: d(-1, 0),
            max_backoff: d(0, 0),
            ..Default::default()
        };
        assert_eq!(negative.initial_backoff(), Duration::from_millis(100));
        assert_eq!(negative.max_backoff(), Duration::from_secs(30));
    }
}
