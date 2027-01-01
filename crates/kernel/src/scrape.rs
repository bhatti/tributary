// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Reads the Prometheus text exposition format (what `/metrics` serves) into samples, and answers
//! the questions the operator tools ask of two samples of the same node: how much a counter grew,
//! how a histogram's buckets grew, and the quantile of that growth.
//!
//! # Theory of operation
//! A [`Scrape`] is a flat list of samples; a series is identified by its name and its complete
//! label set. Growth between two scrapes pairs series by that identity: a series that is new
//! counts from zero, one that went down restarted from zero (so its whole value is the growth).
//! This is the `increase()` rule of Prometheus, so numbers from `tributary top` and from the
//! shipped PromQL agree. No clock is read here: the caller passes the interval it measured.

use crate::prometheus_text::{self, Sample};
use std::collections::BTreeMap;

/// Why a scrape could not be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScrapeError {
    /// Lines that are neither comments nor valid samples.
    #[error("{lines} lines are not valid exposition text")]
    Malformed {
        /// How many.
        lines: u64,
    },
}

/// The samples of one scrape of a node.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Scrape {
    samples: Vec<Sample>,
}

impl Scrape {
    /// Samples obtained some other way (the Prometheus query API).
    pub fn from_samples(mut samples: Vec<Sample>) -> Self {
        // Pairing a series across two scrapes compares its label set, so the order is fixed.
        for s in &mut samples {
            s.labels.sort();
        }
        Self { samples }
    }

    /// Parses exposition text with the one parser the scrape connector also uses; a node's own
    /// `/metrics` must be fully valid, so any bad line is an error.
    pub fn parse(text: &str) -> Result<Self, ScrapeError> {
        let parsed = prometheus_text::parse(text);
        if parsed.invalid > 0 {
            return Err(ScrapeError::Malformed {
                lines: parsed.invalid,
            });
        }
        Ok(Self::from_samples(parsed.samples))
    }

    /// The samples named `name` whose labels include every pair of `filter`.
    pub fn series<'a>(
        &'a self,
        name: &'a str,
        filter: &'a [(&'a str, &'a str)],
    ) -> impl Iterator<Item = &'a Sample> + 'a {
        self.samples
            .iter()
            .filter(move |s| s.name == name && filter.iter().all(|(k, v)| s.label(k) == Some(*v)))
    }

    /// Sum of the matching series (0 when there are none).
    pub fn sum(&self, name: &str, filter: &[(&str, &str)]) -> f64 {
        self.series(name, filter)
            .fold(0.0, |total, s| total + s.value)
    }

    /// Whether any series of `name` exists.
    pub fn has(&self, name: &str) -> bool {
        self.samples.iter().any(|s| s.name == name)
    }

    /// The distinct values of label `key` across the series of `name`, in order.
    pub fn label_values(&self, name: &str, key: &str) -> Vec<String> {
        let mut v: Vec<String> = self
            .samples
            .iter()
            .filter(|s| s.name == name)
            .filter_map(|s| s.label(key).map(str::to_owned))
            .collect();
        v.sort();
        v.dedup();
        v
    }

    /// Every sample.
    pub fn samples(&self) -> &[Sample] {
        &self.samples
    }

    /// How much the matching counter series grew since `prev`.
    pub fn increase(&self, prev: &Scrape, name: &str, filter: &[(&str, &str)]) -> f64 {
        let before: BTreeMap<&[(String, String)], f64> = prev
            .series(name, filter)
            .map(|s| (s.labels.as_slice(), s.value))
            .collect();
        self.series(name, filter).fold(0.0, |total, s| {
            total + growth(before.get(s.labels.as_slice()).copied(), s.value)
        })
    }

    /// Cumulative bucket counts of histogram `base` for the matching series, as grown since
    /// `prev`, ordered by upper bound. A series that is new counts from zero.
    pub fn bucket_increase(
        &self,
        prev: &Scrape,
        base: &str,
        filter: &[(&str, &str)],
    ) -> Vec<(f64, f64)> {
        let name = format!("{base}_bucket");
        let before: BTreeMap<&[(String, String)], f64> = prev
            .series(&name, filter)
            .map(|s| (s.labels.as_slice(), s.value))
            .collect();
        let mut by_bound: Vec<(f64, f64)> = Vec::new();
        for s in self.series(&name, filter) {
            let Some(le) = s.label("le").and_then(parse_value) else {
                continue;
            };
            let g = growth(before.get(s.labels.as_slice()).copied(), s.value);
            match by_bound.iter_mut().find(|(b, _)| *b == le) {
                Some((_, c)) => *c += g,
                None => by_bound.push((le, g)),
            }
        }
        by_bound.sort_by(|a, b| a.0.total_cmp(&b.0));
        by_bound
    }
}

/// How much a counter grew; a sample that is not a number (NaN, infinite) is no growth, so one
/// bad series cannot poison a sum.
fn growth(before: Option<f64>, now: f64) -> f64 {
    if !now.is_finite() {
        return 0.0;
    }
    match before.filter(|b| b.is_finite()) {
        Some(b) if now >= b => now - b,
        _ => now,
    }
}

/// The `q` quantile (0 to 1) of cumulative `buckets` (upper bound, count), interpolated linearly
/// inside the bucket that holds it, as PromQL's `histogram_quantile` does. `None` when there are
/// no observations; the highest finite bound when the quantile falls in the `+Inf` bucket.
pub fn quantile(buckets: &[(f64, f64)], q: f64) -> Option<f64> {
    // Counts must not decrease with the bound; a torn read could break that.
    let mut cumulative = Vec::with_capacity(buckets.len());
    let mut running = 0.0_f64;
    for (bound, count) in buckets {
        running = running.max(*count);
        cumulative.push((*bound, running));
    }
    let total = cumulative.last()?.1;
    if total <= 0.0 {
        return None;
    }
    let rank = q.clamp(0.0, 1.0) * total;
    let i = cumulative.iter().position(|(_, c)| *c >= rank)?;
    let (bound, count) = cumulative[i];
    if bound.is_infinite() {
        return cumulative[..i].last().map(|(b, _)| *b);
    }
    let (lower, lower_count) = if i == 0 {
        (0.0, 0.0)
    } else {
        cumulative[i - 1]
    };
    let in_bucket = count - lower_count;
    if in_bucket <= 0.0 {
        return Some(bound);
    }
    Some(lower + (bound - lower) * (rank - lower_count) / in_bucket)
}

fn parse_value(s: &str) -> Option<f64> {
    match s {
        "+Inf" | "Inf" | "inf" | "+inf" => Some(f64::INFINITY),
        other => other.parse().ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn a_sample_that_is_not_a_number_is_no_growth_and_never_poisons_a_sum() {
        let two = |a1: &str, a2: &str| {
            Scrape::parse(&format!("c{{a=\"1\"}} {a1}\nc{{a=\"2\"}} {a2}\n")).unwrap()
        };
        for bad in ["NaN", "+Inf", "-Inf"] {
            // The bad series adds nothing; the good one still counts 10 - 4.
            assert_eq!(
                two(bad, "10").increase(&two("0", "4"), "c", &[]),
                6.0,
                "{bad} now"
            );
            // A bad earlier value is as if the series were new: it counts from zero.
            assert_eq!(
                two("5", "10").increase(&two(bad, "4"), "c", &[]),
                11.0,
                "{bad} before"
            );
        }
    }

    const TEXT: &str = r#"# HELP tributary_events_received_total events
# TYPE tributary_events_received_total counter
tributary_events_received_total{stage="source:otlp"} 100
tributary_events_received_total{stage="pipeline:main"} 80 1700000000000

tributary_build_info{version="0.1.0"} 1
tributary_weird{a="x \"y\" \\ z",b="1"} 2.5
tributary_gauge NaN
"#;

    #[test]
    fn parses_names_labels_escapes_values_and_optional_timestamps() {
        let s = Scrape::parse(TEXT).unwrap();
        assert_eq!(s.samples().len(), 5);
        assert_eq!(s.sum("tributary_events_received_total", &[]), 180.0);
        assert_eq!(
            s.sum(
                "tributary_events_received_total",
                &[("stage", "pipeline:main")]
            ),
            80.0
        );
        let w = s.series("tributary_weird", &[]).next().unwrap();
        assert_eq!(w.label("a"), Some("x \"y\" \\ z"));
        assert!(s
            .series("tributary_gauge", &[])
            .next()
            .unwrap()
            .value
            .is_nan());
        assert_eq!(
            s.label_values("tributary_events_received_total", "stage"),
            vec!["pipeline:main", "source:otlp"]
        );
    }

    #[test]
    fn malformed_lines_are_errors_with_their_count() {
        for (text, lines) in [
            ("a{b=\"1\" 3\n", 1),
            ("ok 1\nname\n", 1),
            ("ok 1\n\nm{k=v} 1\nm{k=\"v\"} abc\n", 2),
            ("m 1 2 3\n", 1),
            ("m{k=\"a\\q\"} 1\n", 1),
            ("{k=\"v\"} 1\n", 1),
        ] {
            assert_eq!(
                Scrape::parse(text),
                Err(ScrapeError::Malformed { lines }),
                "{text:?}"
            );
        }
    }

    /// An empty float sum is negative zero in Rust; it would print as `-0.0`.
    #[test]
    fn nothing_matching_sums_to_positive_zero() {
        let s = Scrape::default();
        assert!(s.sum("x", &[]).is_sign_positive());
        assert!(s.increase(&Scrape::default(), "x", &[]).is_sign_positive());
    }

    #[test]
    fn counter_growth_pairs_series_and_handles_new_series_and_resets() {
        let prev = Scrape::from_samples(vec![
            Sample::new("c", &[("stage", "a")], 10.0),
            Sample::new("c", &[("stage", "b")], 50.0),
        ]);
        let cur = Scrape::from_samples(vec![
            Sample::new("c", &[("stage", "a")], 25.0),
            Sample::new("c", &[("stage", "b")], 7.0), // restarted
            Sample::new("c", &[("stage", "c")], 3.0), // new
        ]);
        assert_eq!(cur.increase(&prev, "c", &[("stage", "a")]), 15.0);
        assert_eq!(cur.increase(&prev, "c", &[("stage", "b")]), 7.0);
        assert_eq!(cur.increase(&prev, "c", &[("stage", "c")]), 3.0);
        assert_eq!(cur.increase(&prev, "c", &[]), 25.0);
    }

    #[test]
    fn bucket_growth_merges_series_by_bound() {
        let b = |le: &str, r: &str, v: f64| {
            Sample::new("h_bucket", &[("le", le), ("result", r), ("stage", "s")], v)
        };
        let prev = Scrape::from_samples(vec![b("0.1", "ok", 1.0), b("+Inf", "ok", 1.0)]);
        let cur = Scrape::from_samples(vec![
            b("0.1", "ok", 4.0),
            b("+Inf", "ok", 6.0),
            b("0.1", "error", 2.0),
            b("+Inf", "error", 2.0),
        ]);
        let got = cur.bucket_increase(&prev, "h", &[("stage", "s")]);
        assert_eq!(got, vec![(0.1, 5.0), (f64::INFINITY, 7.0)]);
    }

    #[test]
    fn quantile_matches_the_documented_interpolation() {
        // 10 observations: 4 in (0,1], 4 in (1,2], 2 in (2,5].
        let b = [(1.0, 4.0), (2.0, 8.0), (5.0, 10.0), (f64::INFINITY, 10.0)];
        assert_eq!(quantile(&b, 0.5), Some(1.0 + 1.0 * (5.0 - 4.0) / 4.0));
        assert_eq!(quantile(&b, 0.9), Some(2.0 + 3.0 * (9.0 - 8.0) / 2.0));
        assert_eq!(quantile(&[(1.0, 0.0), (f64::INFINITY, 0.0)], 0.5), None);
        assert_eq!(quantile(&[], 0.5), None);
        // The quantile falls in +Inf: the largest finite bound.
        let tail = [(1.0, 1.0), (f64::INFINITY, 10.0)];
        assert_eq!(quantile(&tail, 0.99), Some(1.0));
    }

    proptest! {
        /// Oracle: sort the raw observations; the estimate must lie in the bucket that holds the
        /// nearest-rank observation, so it can never be off by more than one bucket width.
        #[test]
        fn quantile_stays_inside_the_bucket_of_the_true_value(
            obs in proptest::collection::vec(0.0f64..9.0, 1..200),
            q in 0.01f64..1.0,
        ) {
            let bounds = [0.5, 1.0, 2.0, 4.0, 8.0];
            let mut buckets: Vec<(f64, f64)> = bounds
                .iter()
                .map(|b| (*b, obs.iter().filter(|o| **o <= *b).count() as f64))
                .collect();
            buckets.push((f64::INFINITY, obs.len() as f64));
            let mut sorted = obs.clone();
            sorted.sort_by(f64::total_cmp);
            let rank = ((q * obs.len() as f64).ceil() as usize).clamp(1, obs.len());
            let truth = sorted[rank - 1];
            let est = quantile(&buckets, q).unwrap();
            let upper = bounds.iter().copied().find(|b| truth <= *b);
            match upper {
                Some(u) => {
                    let lower = bounds.iter().copied().filter(|b| *b < u).fold(0.0, f64::max);
                    prop_assert!(est >= lower - 1e-9 && est <= u + 1e-9, "est {est} truth {truth}");
                }
                // True value above the last finite bound: reported as that bound.
                None => prop_assert_eq!(est, 8.0),
            }
        }

        #[test]
        fn growth_is_never_negative_and_matches_the_difference_without_resets(
            before in 0.0f64..1e9, delta in 0.0f64..1e9,
        ) {
            let prev = Scrape::from_samples(vec![Sample::new("c", &[], before)]);
            let cur = Scrape::from_samples(vec![Sample::new("c", &[], before + delta)]);
            let g = cur.increase(&prev, "c", &[]);
            prop_assert!(g >= 0.0);
            prop_assert!((g - delta).abs() <= 1e-3);
        }
    }
}
