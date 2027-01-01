// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! The pure rules of usage accounting: window alignment, deltas of cumulative counters with
//! epoch (restart or counter reset) handling, the lateness and clock-skew classes, and the object
//! key a stored window set lives under.
//!
//! # Theory of operation
//! A node counts with monotonic counters. Every `window_seconds` (a divisor of 60, so windows
//! nest in minutes and hours) it subtracts the totals it saw at the previous close from the totals
//! now: that delta belongs to the window that just ended. The window identity is
//! `(epoch, window_start, dimension)` and is owned by the node: the control plane stores it as
//! sent and never moves a window to the time it received it. A counter that goes down means the
//! counters restarted from zero; the tracker then starts a new epoch and counts the whole current
//! total as the delta, so nothing is lost and nothing is counted twice. Windows with zero events
//! and zero bytes are not reported.
//!
//! The control plane classifies how late a window arrived ([`Lateness`]) and whether the node's
//! clock disagrees with its own ([`skewed`]); both are only counted, never used to change a time.

use std::collections::BTreeMap;

pub use tributary_proto::fleet::prv::UsageKind;

/// Window length when none is configured.
pub const DEFAULT_WINDOW_SECONDS: u32 = 60;

/// Window lengths that divide a minute: a window never straddles a minute, an hour or a day.
pub const WINDOW_SECONDS: [u32; 12] = [1, 2, 3, 4, 5, 6, 10, 12, 15, 20, 30, 60];

/// A clock disagreement beyond this is counted as skew (milliseconds).
pub const SKEW_TOLERANCE_MS: u64 = 300_000;

/// 2020-01-01 UTC: a window that starts earlier was measured by a clock that was not set, and the
/// control plane refuses the whole report that carries it (the bound in `usage.proto`).
pub const MIN_WINDOW_START_MS: u64 = 1_577_836_800_000;

/// A window that reaches the control plane within this long after it closed is on time (ms).
const ON_TIME_MS: u64 = 300_000;

/// Whether `seconds` is a window length the protocol allows.
pub fn valid_window_seconds(seconds: u32) -> bool {
    WINDOW_SECONDS.contains(&seconds)
}

/// The start of the window of `window_seconds` that contains `ms` (milliseconds since the epoch).
pub fn align_down(ms: u64, window_seconds: u32) -> u64 {
    let len = u64::from(window_seconds.max(1)) * 1000;
    ms - ms % len
}

/// A calendar hour in UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Civil {
    /// Year.
    pub year: i64,
    /// Month, 1 to 12.
    pub month: u32,
    /// Day of month, 1 to 31.
    pub day: u32,
    /// Hour, 0 to 23.
    pub hour: u32,
}

/// The UTC calendar hour of `ms` (days-from-civil algorithm, proleptic Gregorian).
pub fn civil(ms: u64) -> Civil {
    let secs = ms / 1000;
    let (days, rem) = ((secs / 86_400) as i64, secs % 86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    Civil {
        year,
        month,
        day,
        hour: (rem / 3600) as u32,
    }
}

/// The partition directory (`dt=YYYY-MM-DD/hour=HH`) of a window start.
pub fn partition(window_start_ms: u64) -> String {
    let c = civil(window_start_ms);
    format!(
        "dt={:04}-{:02}-{:02}/hour={:02}",
        c.year, c.month, c.day, c.hour
    )
}

/// The start of the hour that contains `ms`.
pub fn hour_start(ms: u64) -> u64 {
    ms - ms % 3_600_000
}

/// Where a set of windows of one hour is stored. `digest` is derived from the content, so a
/// resend of the same windows maps to the same key. The node id is made path-safe here; the
/// object itself carries the real one.
pub fn object_key(
    tenant: &str,
    node: &str,
    epoch: &str,
    first_window_ms: u64,
    digest: &str,
) -> String {
    let node: String = node
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!(
        "usage/tenant={tenant}/{}/{node}-{epoch}-{}-{digest}.pb",
        partition(first_window_ms),
        first_window_ms / 1000
    )
}

/// The prefix that holds the objects of the hour containing `ms`.
pub fn hour_prefix(tenant: &str, ms: u64) -> String {
    format!("usage/tenant={tenant}/{}", partition(ms))
}

/// How long after a window closed it reached the control plane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Lateness {
    /// Within 5 minutes of the close.
    OnTime,
    /// Up to an hour.
    UnderHour,
    /// Up to a day.
    UnderDay,
    /// A day or more.
    OverDay,
}

impl Lateness {
    /// Every bucket, for series that must exist before the first window arrives.
    pub const ALL: [Lateness; 4] = [
        Lateness::OnTime,
        Lateness::UnderHour,
        Lateness::UnderDay,
        Lateness::OverDay,
    ];

    /// The metric label value.
    pub fn label(self) -> &'static str {
        match self {
            Lateness::OnTime => "on_time",
            Lateness::UnderHour => "under_1h",
            Lateness::UnderDay => "under_1d",
            Lateness::OverDay => "over_1d",
        }
    }

    /// Whether the window counts as late.
    pub fn is_late(self) -> bool {
        self != Lateness::OnTime
    }
}

/// How late a window that closed at `window_end_ms` was received at `received_ms`. A window
/// "received before it closed" (the node's clock is ahead) is on time here and shows up as skew.
pub fn lateness(received_ms: u64, window_end_ms: u64) -> Lateness {
    match received_ms.saturating_sub(window_end_ms) {
        lag if lag <= ON_TIME_MS => Lateness::OnTime,
        lag if lag < 3_600_000 => Lateness::UnderHour,
        lag if lag < 86_400_000 => Lateness::UnderDay,
        _ => Lateness::OverDay,
    }
}

/// Whether a node that says it sent at `node_ms` disagrees with the control plane's `now_ms` by
/// more than [`SKEW_TOLERANCE_MS`].
pub fn skewed(node_ms: u64, now_ms: u64) -> bool {
    node_ms.abs_diff(now_ms) > SKEW_TOLERANCE_MS
}

/// What is counted: a kind, a stage and, for drops, a reason.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct DimKey {
    /// What is counted.
    pub kind: UsageKind,
    /// The stage, for example `source:web`.
    pub stage: String,
    /// The drop reason; empty for other kinds.
    pub reason: String,
}

/// A pair of counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counters {
    /// Events.
    pub events: u64,
    /// Bytes.
    pub bytes: u64,
}

impl Counters {
    fn is_zero(self) -> bool {
        self == Counters::default()
    }
}

/// Cumulative totals per dimension, as read from the node's metrics.
pub type UsageTotals = BTreeMap<DimKey, Counters>;

/// The deltas of one close, in one epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Closed {
    /// The epoch the deltas belong to.
    pub epoch: String,
    /// Non-zero deltas, by dimension.
    pub deltas: Vec<(DimKey, Counters)>,
}

/// Turns successive cumulative totals into per-window deltas.
#[derive(Debug)]
pub struct Tracker {
    epoch: String,
    last: UsageTotals,
}

impl Tracker {
    /// A tracker whose counters started from zero in `epoch` (a ULID made at process start).
    pub fn new(epoch: String) -> Self {
        Self {
            epoch,
            last: UsageTotals::new(),
        }
    }

    /// The current epoch.
    pub fn epoch(&self) -> &str {
        &self.epoch
    }

    /// Closes a window: the delta between `current` and the totals at the previous close. If any
    /// counter went down the counters restarted: a new epoch (`fresh_epoch`) begins and the whole
    /// of `current` is the delta.
    pub fn close(&mut self, current: &UsageTotals, fresh_epoch: impl FnOnce() -> String) -> Closed {
        let reset = current.iter().any(|(k, now)| {
            self.last
                .get(k)
                .is_some_and(|before| now.events < before.events || now.bytes < before.bytes)
        });
        if reset {
            self.epoch = fresh_epoch();
            self.last.clear();
        }
        let deltas = current
            .iter()
            .filter_map(|(k, now)| {
                let before = self.last.get(k).copied().unwrap_or_default();
                let d = Counters {
                    events: now.events - before.events,
                    bytes: now.bytes - before.bytes,
                };
                (!d.is_zero()).then(|| (k.clone(), d))
            })
            .collect();
        self.last.clone_from(current);
        Closed {
            epoch: self.epoch.clone(),
            deltas,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn dim(stage: &str) -> DimKey {
        DimKey {
            kind: UsageKind::UsageKindSourceReceived,
            stage: stage.to_owned(),
            reason: String::new(),
        }
    }

    fn totals(rows: &[(&str, u64, u64)]) -> UsageTotals {
        rows.iter()
            .map(|(s, events, bytes)| {
                (
                    dim(s),
                    Counters {
                        events: *events,
                        bytes: *bytes,
                    },
                )
            })
            .collect()
    }

    #[test]
    fn windows_align_to_their_length() {
        // 2024-02-29 13:45:27.500 UTC.
        let ms = 1_709_214_327_500;
        assert_eq!(align_down(ms, 60), 1_709_214_300_000);
        assert_eq!(align_down(ms, 1), 1_709_214_327_000);
        assert_eq!(align_down(ms, 30), 1_709_214_300_000);
        assert_eq!(align_down(1_709_214_300_000, 60), 1_709_214_300_000);
    }

    #[test]
    fn only_divisors_of_a_minute_are_window_lengths() {
        for s in 1..=120u32 {
            assert_eq!(valid_window_seconds(s), 60 % s == 0 && s <= 60, "{s}");
        }
    }

    #[test]
    fn the_partition_of_a_leap_day_and_a_month_boundary_is_the_calendar_one() {
        assert_eq!(partition(1_709_214_327_500), "dt=2024-02-29/hour=13");
        // The last second of January and the first of February, UTC.
        assert_eq!(partition(1_706_745_599_000), "dt=2024-01-31/hour=23");
        assert_eq!(partition(1_706_745_600_000), "dt=2024-02-01/hour=00");
        assert_eq!(partition(0), "dt=1970-01-01/hour=00");
    }

    proptest! {
        /// Oracle: chrono's calendar, independent of the algorithm used here.
        #[test]
        fn the_calendar_hour_matches_chrono(ms in 0u64..4_102_444_800_000) {
            use chrono::{Datelike, Timelike};
            let want = chrono::DateTime::from_timestamp_millis(ms as i64).expect("in range");
            let got = civil(ms);
            prop_assert_eq!(
                (got.year, got.month, got.day, got.hour),
                (i64::from(want.year()), want.month(), want.day(), want.hour())
            );
        }

        #[test]
        fn an_aligned_window_never_straddles_an_hour(ms in 0u64..4_102_444_800_000, i in 0usize..12) {
            let secs = WINDOW_SECONDS[i];
            let start = align_down(ms, secs);
            prop_assert!(start <= ms && ms < start + u64::from(secs) * 1000);
            prop_assert_eq!(hour_start(start), hour_start(start + u64::from(secs) * 1000 - 1));
        }

        /// Oracle: the sum of the deltas of any series of closes is the final total (plus whatever
        /// each reset discarded from `last`, which the new epoch counts from zero again).
        #[test]
        fn deltas_of_a_growing_counter_add_up_to_its_total(steps in proptest::collection::vec((0u64..1000, 0u64..5000), 1..30)) {
            let mut t = Tracker::new("E1".into());
            let (mut ev, mut by, mut sum) = (0u64, 0u64, Counters::default());
            for (de, db) in steps {
                ev += de;
                by += db;
                let closed = t.close(&totals(&[("source:a", ev, by)]), || unreachable!("no reset"));
                prop_assert_eq!(closed.epoch.as_str(), "E1");
                for (_, d) in closed.deltas {
                    sum.events += d.events;
                    sum.bytes += d.bytes;
                }
            }
            prop_assert_eq!(sum, Counters { events: ev, bytes: by });
        }
    }

    #[test]
    fn the_first_close_counts_everything_since_the_process_started() {
        let mut t = Tracker::new("E1".into());
        let c = t.close(&totals(&[("source:a", 7, 70)]), || unreachable!());
        assert_eq!(
            c.deltas,
            vec![(
                dim("source:a"),
                Counters {
                    events: 7,
                    bytes: 70
                }
            )]
        );
    }

    #[test]
    fn an_idle_window_reports_nothing() {
        let mut t = Tracker::new("E1".into());
        t.close(&totals(&[("source:a", 7, 70)]), || unreachable!());
        let c = t.close(&totals(&[("source:a", 7, 70)]), || unreachable!());
        assert!(c.deltas.is_empty());
    }

    #[test]
    fn a_new_stage_counts_from_zero() {
        let mut t = Tracker::new("E1".into());
        t.close(&totals(&[("source:a", 7, 70)]), || unreachable!());
        let c = t.close(
            &totals(&[("source:a", 7, 70), ("source:b", 3, 30)]),
            || unreachable!(),
        );
        assert_eq!(
            c.deltas,
            vec![(
                dim("source:b"),
                Counters {
                    events: 3,
                    bytes: 30
                }
            )]
        );
    }

    #[test]
    fn a_counter_that_goes_down_starts_a_new_epoch_and_counts_the_whole_total() {
        let mut t = Tracker::new("E1".into());
        t.close(
            &totals(&[("source:a", 100, 1000), ("source:b", 5, 50)]),
            || unreachable!(),
        );
        // `a` restarted from zero and reached 4; `b` kept growing.
        let c = t.close(&totals(&[("source:a", 4, 40), ("source:b", 9, 90)]), || {
            "E2".into()
        });
        assert_eq!(c.epoch, "E2");
        assert_eq!(
            c.deltas,
            vec![
                (
                    dim("source:a"),
                    Counters {
                        events: 4,
                        bytes: 40
                    }
                ),
                (
                    dim("source:b"),
                    Counters {
                        events: 9,
                        bytes: 90
                    }
                ),
            ]
        );
        // The next close continues in E2 with ordinary deltas.
        let c = t.close(
            &totals(&[("source:a", 6, 60), ("source:b", 9, 90)]),
            || unreachable!(),
        );
        assert_eq!(c.epoch, "E2");
        assert_eq!(
            c.deltas,
            vec![(
                dim("source:a"),
                Counters {
                    events: 2,
                    bytes: 20
                }
            )]
        );
    }

    #[test]
    fn the_object_key_names_tenant_hour_node_epoch_first_window_and_content() {
        let key = object_key(
            "acme",
            "edge-1",
            "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            1_709_214_300_000,
            "abcd",
        );
        assert_eq!(
            key,
            "usage/tenant=acme/dt=2024-02-29/hour=13/edge-1-01ARZ3NDEKTSV4RRFFQ69G5FAV-1709214300-abcd.pb"
        );
        assert!(object_key("acme", "../x/y", "E", 0, "d").contains("/.._x_y-E-0-d.pb"));
        assert_eq!(
            hour_prefix("acme", 1_709_214_300_000),
            "usage/tenant=acme/dt=2024-02-29/hour=13"
        );
    }

    #[test]
    fn lateness_is_how_long_after_the_close_the_window_arrived() {
        let end = 1_000_000_000;
        assert_eq!(lateness(end + 300_000, end), Lateness::OnTime);
        assert_eq!(lateness(end + 300_001, end), Lateness::UnderHour);
        assert_eq!(lateness(end + 3_599_999, end), Lateness::UnderHour);
        assert_eq!(lateness(end + 3_600_000, end), Lateness::UnderDay);
        assert_eq!(lateness(end + 86_400_000, end), Lateness::OverDay);
        // Received "before" it closed: the sender's clock is ahead, which skew reports.
        assert_eq!(lateness(end - 5, end), Lateness::OnTime);
        assert!(!Lateness::OnTime.is_late() && Lateness::UnderHour.is_late());
    }

    #[test]
    fn skew_is_a_disagreement_beyond_five_minutes_in_either_direction() {
        let now = 10_000_000;
        assert!(!skewed(now + 300_000, now));
        assert!(skewed(now + 300_001, now));
        assert!(skewed(now - 300_001, now));
        assert!(!skewed(now, now));
    }

    #[test]
    fn lateness_labels_are_the_documented_metric_values() {
        assert_eq!(Lateness::OnTime.label(), "on_time");
        assert_eq!(Lateness::UnderHour.label(), "under_1h");
        assert_eq!(Lateness::UnderDay.label(), "under_1d");
        assert_eq!(Lateness::OverDay.label(), "over_1d");
    }

    #[test]
    fn the_hour_starts_at_the_last_whole_hour() {
        assert_eq!(hour_start(0), 0);
        assert_eq!(hour_start(3_599_999), 0);
        assert_eq!(hour_start(3_600_000), 3_600_000);
        assert_eq!(hour_start(5 * 3_600_000 + 1_234), 5 * 3_600_000);
    }

    /// Leap days at the edges of the 400-year cycle, which the random range of the property test
    /// never lands on: the days the century corrections of the algorithm act on.
    #[test]
    fn the_calendar_is_right_on_century_leap_days_and_far_dates() {
        use chrono::{Datelike, Timelike};
        // 13:00 UTC on each date, from an independent calendar.
        for ms in [
            951_829_200_000_i64, // 2000-02-29, a century leap year
            4_107_589_200_000,   // 2100-03-01, 2100 is not a leap year
            13_574_610_000_000,  // 2400-02-29
            9_999_999_999_999,   // year 2286
            15_000_000_000_000,  // year 2445
        ] {
            let want = chrono::DateTime::from_timestamp_millis(ms).expect("in range");
            let got = civil(ms as u64);
            assert_eq!(
                (got.year, got.month, got.day, got.hour),
                (
                    i64::from(want.year()),
                    want.month(),
                    want.day(),
                    want.hour()
                ),
                "{ms}"
            );
        }
        assert_eq!(partition(951_829_200_000), "dt=2000-02-29/hour=13");
        assert_eq!(partition(4_107_589_200_000), "dt=2100-03-01/hour=13");
    }

    #[test]
    fn the_tracker_names_its_epoch_and_a_drop_in_either_counter_starts_a_new_one() {
        let mut t = Tracker::new("E1".into());
        assert_eq!(t.epoch(), "E1");
        t.close(&totals(&[("source:a", 10, 100)]), || {
            unreachable!("no reset")
        });
        // Only the bytes went down: a reset.
        let closed = t.close(&totals(&[("source:a", 20, 50)]), || "E2".into());
        assert_eq!((t.epoch(), closed.epoch.as_str()), ("E2", "E2"));
        assert_eq!(closed.deltas[0].1.bytes, 50);
        // Only the events went down: a reset.
        let closed = t.close(&totals(&[("source:a", 5, 60)]), || "E3".into());
        assert_eq!((t.epoch(), closed.epoch.as_str()), ("E3", "E3"));
        // Both grew: the same epoch.
        t.close(&totals(&[("source:a", 6, 70)]), || unreachable!("no reset"));
        assert_eq!(t.epoch(), "E3");
    }
}
