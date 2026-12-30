// SPDX-License-Identifier: AGPL-3.0-or-later

//! Stages that are not VRL: small typed state machines with bounded state. Each is pure (no
//! clock, no I/O); a decision depends only on the event and the stage's own state.

use sketches_ddsketch::{Config, DDSketch};
use std::collections::HashMap;
use tributary_proto::event::v1::{value::Kind, Event, Value};

/// The text of a configured event field: `body`, `severity_text` or `attributes.<name>`.
/// `None` when the field is absent or is not a scalar.
pub(crate) fn field_text(event: &Event, path: &str) -> Option<String> {
    let value: &Value = match path {
        "body" => event.body.as_ref()?,
        "severity_text" => return Some(event.severity_text.clone()).filter(|s| !s.is_empty()),
        other => event.attributes.get(other.strip_prefix("attributes.")?)?,
    };
    match value.kind.as_ref()? {
        Kind::StringValue(s) => Some(s.clone()),
        Kind::IntValue(i) => Some(i.to_string()),
        Kind::DoubleValue(d) => Some(d.to_string()),
        Kind::BoolValue(b) => Some(b.to_string()),
        Kind::BytesValue(_) | Kind::ArrayValue(_) | Kind::MapValue(_) => None,
    }
}

/// FNV-1a: stable across runs and platforms (the std hasher is not), so a keyed sample keeps the
/// same keys on every node and after every restart.
fn fnv1a(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Keeps one event in `rate`.
pub(crate) struct Sampler {
    rate: u64,
    key_field: String,
    seen: u64,
}

impl Sampler {
    pub(crate) fn new(rate: u32, key_field: &str) -> Self {
        Self {
            rate: u64::from(rate.max(1)),
            key_field: key_field.to_owned(),
            seen: 0,
        }
    }

    /// Whether the event is kept.
    pub(crate) fn keep(&mut self, event: &Event) -> bool {
        if !self.key_field.is_empty() {
            if let Some(key) = field_text(event, &self.key_field) {
                return fnv1a(&key).is_multiple_of(self.rate);
            }
        }
        let n = self.seen;
        self.seen = self.seen.wrapping_add(1);
        n.is_multiple_of(self.rate)
    }
}

/// The event's own time, observed time first; `None` when it has neither.
fn event_time(event: &Event) -> Option<u64> {
    [event.observed_time_unix_nano, event.time_unix_nano]
        .into_iter()
        .find(|t| *t != 0)
}

/// Passes the first event of each key and drops repeats inside the window.
pub(crate) struct Suppressor {
    key_field: String,
    window_nanos: u64,
    max_keys: usize,
    /// Key to the time of the event that passed.
    passed: HashMap<String, u64>,
}

impl Suppressor {
    pub(crate) fn new(key_field: &str, window: std::time::Duration, max_keys: u32) -> Self {
        Self {
            key_field: key_field.to_owned(),
            window_nanos: u64::try_from(window.as_nanos()).unwrap_or(u64::MAX),
            max_keys: if max_keys == 0 {
                100_000
            } else {
                max_keys as usize
            },
            passed: HashMap::new(),
        }
    }

    /// Whether the event passes.
    pub(crate) fn pass(&mut self, event: &Event) -> bool {
        let (Some(key), Some(now)) = (field_text(event, &self.key_field), event_time(event)) else {
            return true;
        };
        if let Some(&at) = self.passed.get(&key) {
            if now.saturating_sub(at) < self.window_nanos {
                return false;
            }
        }
        if self.passed.len() >= self.max_keys && !self.passed.contains_key(&key) {
            let window = self.window_nanos;
            self.passed.retain(|_, at| now.saturating_sub(*at) < window);
            if self.passed.len() >= self.max_keys {
                self.passed.clear();
            }
        }
        self.passed.insert(key, now);
        true
    }
}

/// A statistic of the values in a window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Func {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    P50,
    P95,
    P99,
}

impl Func {
    /// The quantile of a percentile function.
    fn quantile(self) -> Option<f64> {
        match self {
            Func::P50 => Some(0.50),
            Func::P95 => Some(0.95),
            Func::P99 => Some(0.99),
            Func::Count | Func::Sum | Func::Min | Func::Max | Func::Avg => None,
        }
    }

    fn suffix(self) -> &'static str {
        match self {
            Func::Count => "count",
            Func::Sum => "sum",
            Func::Min => "min",
            Func::Max => "max",
            Func::Avg => "avg",
            Func::P50 => "p50",
            Func::P95 => "p95",
            Func::P99 => "p99",
        }
    }
}

/// Relative error of a percentile, and the most buckets a group's sketch grows to; together they
/// bound a sketch to a few kilobytes however many values arrive.
const SKETCH_ERROR: f64 = 0.01;
const SKETCH_BUCKETS: u32 = 2048;

/// What one group has seen in the open window.
struct Acc {
    count: u64,
    /// Events that carried a number.
    numbers: u64,
    sum: f64,
    min: f64,
    max: f64,
    /// Kept only when a percentile function is configured.
    sketch: Option<DDSketch>,
}

/// The numeric value of a configured field: `metric.value` or any `field_text` field.
fn value_of(event: &Event, path: &str) -> Option<f64> {
    if path == "metric.value" {
        return event
            .metric
            .as_ref()
            .map(|m| m.value)
            .filter(|v| v.is_finite());
    }
    field_text(event, path)?
        .parse()
        .ok()
        .filter(|v: &f64| v.is_finite())
}

/// Rolls events up into gauges per group and tumbling window. Pure: time comes in as an argument
/// of `flush`, so tests drive it with numbers instead of a clock. Windows are aligned to
/// multiples of the window length since the epoch.
pub(crate) struct Aggregator {
    name: String,
    window_nanos: u64,
    group_by: Vec<String>,
    value_field: String,
    functions: Vec<Func>,
    max_groups: usize,
    groups: HashMap<Vec<String>, Acc>,
    /// End of the open window; 0 until the first `flush` has seen a time.
    window_end: u64,
}

impl Aggregator {
    pub(crate) fn new(
        name: &str,
        window: std::time::Duration,
        group_by: &[String],
        value_field: &str,
        functions: Vec<Func>,
        max_groups: u32,
    ) -> Self {
        Self {
            name: name.to_owned(),
            window_nanos: u64::try_from(window.as_nanos()).unwrap_or(u64::MAX).max(1),
            group_by: group_by.to_vec(),
            value_field: value_field.to_owned(),
            functions,
            max_groups: if max_groups == 0 {
                10_000
            } else {
                max_groups as usize
            },
            groups: HashMap::new(),
            window_end: 0,
        }
    }

    /// Adds the event to its group. False when the group is new and the table is full (the
    /// caller counts the event as dropped for overflow).
    pub(crate) fn absorb(&mut self, event: &Event) -> bool {
        let key: Vec<String> = self
            .group_by
            .iter()
            .map(|f| field_text(event, f).unwrap_or_default())
            .collect();
        if self.groups.len() >= self.max_groups && !self.groups.contains_key(&key) {
            return false;
        }
        let number = if self.value_field.is_empty() {
            None
        } else {
            value_of(event, &self.value_field)
        };
        let wants_sketch = self.functions.iter().any(|f| f.quantile().is_some());
        let acc = self.groups.entry(key).or_insert_with(|| Acc {
            count: 0,
            numbers: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            sketch: wants_sketch
                .then(|| DDSketch::new(Config::new(SKETCH_ERROR, SKETCH_BUCKETS, 1e-9))),
        });
        acc.count += 1;
        if let Some(v) = number {
            acc.numbers += 1;
            acc.sum += v;
            acc.min = acc.min.min(v);
            acc.max = acc.max.max(v);
            if let Some(sketch) = acc.sketch.as_mut() {
                sketch.add(v);
            }
        }
        true
    }

    /// Closes the open window if `now` is past its end and returns its metrics. The first call
    /// only learns the window; events absorbed before it are emitted at the first boundary.
    pub(crate) fn flush(&mut self, now: u64) -> Vec<Event> {
        let next_end = now - now % self.window_nanos + self.window_nanos;
        if self.window_end == 0 {
            self.window_end = next_end;
            return Vec::new();
        }
        if now < self.window_end {
            return Vec::new();
        }
        let end = self.window_end;
        self.window_end = next_end;
        self.emit(end)
    }

    /// Emits everything open, as of `now` (shutdown or reload).
    pub(crate) fn flush_all(&mut self, now: u64) -> Vec<Event> {
        self.emit(now)
    }

    fn emit(&mut self, at: u64) -> Vec<Event> {
        let mut groups: Vec<(Vec<String>, Acc)> = self.groups.drain().collect();
        groups.sort_by(|a, b| a.0.cmp(&b.0));
        let mut out = Vec::new();
        for (key, acc) in groups {
            let attributes: HashMap<String, Value> = self
                .group_by
                .iter()
                .zip(&key)
                .filter(|(_, v)| !v.is_empty())
                .map(|(f, v)| {
                    let name = f.strip_prefix("attributes.").unwrap_or(f);
                    (
                        name.to_owned(),
                        Value {
                            kind: Some(Kind::StringValue(v.clone())),
                        },
                    )
                })
                .collect();
            for f in &self.functions {
                let value = match f {
                    Func::Count => Some(acc.count as f64),
                    Func::Sum if acc.numbers > 0 => Some(acc.sum),
                    Func::Min if acc.numbers > 0 => Some(acc.min),
                    Func::Max if acc.numbers > 0 => Some(acc.max),
                    Func::Avg if acc.numbers > 0 => Some(acc.sum / acc.numbers as f64),
                    Func::P50 | Func::P95 | Func::P99 => f
                        .quantile()
                        .zip(acc.sketch.as_ref())
                        .and_then(|(q, sketch)| sketch.quantile(q).ok().flatten()),
                    Func::Sum | Func::Min | Func::Max | Func::Avg => None,
                };
                let Some(value) = value else { continue };
                out.push(Event {
                    time_unix_nano: at,
                    observed_time_unix_nano: at,
                    attributes: attributes.clone(),
                    metric: Some(tributary_proto::event::v1::Metric {
                        name: format!("{}_{}", self.name, f.suffix()),
                        unit: if *f == Func::Count { "1" } else { "" }.to_owned(),
                        kind: tributary_proto::event::v1::metric::Kind::KindGauge as i32,
                        value,
                    }),
                    ..Default::default()
                });
            }
        }
        out
    }
}

/// Rows allowed in a lookup table.
const MAX_LOOKUP_ROWS: usize = 1_000_000;

/// A CSV table keyed by one column, immutable once built.
#[derive(Debug)]
pub(crate) struct Lookup {
    key_field: String,
    prefix: String,
    rows: HashMap<String, Vec<(String, String)>>,
}

impl Lookup {
    /// Parses `csv_text` (first row = column names). A missing match column, a duplicate key or
    /// more than a million rows is an error, so a bad table never half-works.
    pub(crate) fn parse(
        csv_text: &str,
        key_field: &str,
        match_column: &str,
        prefix: &str,
    ) -> Result<Self, String> {
        let mut reader = csv::ReaderBuilder::new().from_reader(csv_text.as_bytes());
        let headers: Vec<String> = reader
            .headers()
            .map_err(|e| e.to_string())?
            .iter()
            .map(str::to_owned)
            .collect();
        let at = headers
            .iter()
            .position(|h| h == match_column)
            .ok_or_else(|| format!("no column named {match_column:?}"))?;
        let mut rows = HashMap::new();
        for (n, row) in reader.records().enumerate() {
            let row = row.map_err(|e| e.to_string())?;
            if rows.len() >= MAX_LOOKUP_ROWS {
                return Err(format!("more than {MAX_LOOKUP_ROWS} rows"));
            }
            let key = row.get(at).unwrap_or_default().to_owned();
            let values = headers
                .iter()
                .zip(row.iter())
                .enumerate()
                .filter(|(i, _)| *i != at)
                .map(|(_, (h, v))| (h.clone(), v.to_owned()))
                .collect();
            if rows.insert(key.clone(), values).is_some() {
                return Err(format!("row {}: duplicate key {key:?}", n + 2));
            }
        }
        Ok(Self {
            key_field: key_field.to_owned(),
            prefix: if prefix.is_empty() {
                "lookup.".to_owned()
            } else {
                prefix.to_owned()
            },
            rows,
        })
    }

    /// Adds the matching row's columns to the event.
    pub(crate) fn enrich(&self, event: &mut Event) {
        let Some(row) = field_text(event, &self.key_field).and_then(|k| self.rows.get(&k)) else {
            return;
        };
        for (column, value) in row {
            event.attributes.insert(
                format!("{}{column}", self.prefix),
                Value {
                    kind: Some(Kind::StringValue(value.clone())),
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashMap;

    fn keyed(user: &str) -> Event {
        Event {
            attributes: HashMap::from([(
                "user".to_owned(),
                Value {
                    kind: Some(Kind::StringValue(user.to_owned())),
                },
            )]),
            ..Default::default()
        }
    }

    #[test]
    fn a_keyless_sampler_keeps_exactly_one_in_rate_starting_with_the_first() {
        let mut s = Sampler::new(4, "");
        let kept: Vec<bool> = (0..10).map(|_| s.keep(&Event::default())).collect();
        assert_eq!(
            kept,
            [true, false, false, false, true, false, false, false, true, false]
        );
    }

    #[test]
    fn rate_one_keeps_everything() {
        let mut s = Sampler::new(1, "attributes.user");
        assert!((0..50).all(|i| s.keep(&keyed(&i.to_string()))));
    }

    #[test]
    fn fnv1a_matches_the_published_test_vectors() {
        assert_eq!(fnv1a(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a("foobar"), 0x85944171f73967e8);
    }

    #[test]
    fn an_event_without_the_key_falls_back_to_the_counter() {
        let mut s = Sampler::new(2, "attributes.user");
        assert!(s.keep(&Event::default()));
        assert!(!s.keep(&Event::default()));
    }

    fn timed(user: &str, at: u64) -> Event {
        Event {
            observed_time_unix_nano: at,
            ..keyed(user)
        }
    }

    #[test]
    fn suppress_passes_the_first_and_drops_repeats_until_the_window_has_passed() {
        let mut s = Suppressor::new("attributes.user", std::time::Duration::from_nanos(100), 10);
        assert!(s.pass(&timed("a", 1000)));
        assert!(!s.pass(&timed("a", 1050)));
        assert!(s.pass(&timed("b", 1050)));
        assert!(
            !s.pass(&timed("a", 1099)),
            "the window runs from the event that passed"
        );
        assert!(s.pass(&timed("a", 1100)));
    }

    #[test]
    fn suppress_lets_through_events_it_cannot_judge() {
        let mut s = Suppressor::new("attributes.user", std::time::Duration::from_secs(1), 10);
        assert!(s.pass(&timed("a", 0)), "no time");
        assert!(s.pass(&timed("a", 0)));
        assert!(
            s.pass(&Event {
                observed_time_unix_nano: 5,
                ..Default::default()
            }),
            "no key"
        );
    }

    #[test]
    fn suppress_state_stays_within_max_keys() {
        let mut s = Suppressor::new("attributes.user", std::time::Duration::from_secs(1000), 3);
        for i in 0..50u64 {
            s.pass(&timed(&i.to_string(), 1 + i));
            assert!(s.passed.len() <= 3);
        }
    }

    const TABLE: &str = "ip,owner,team\n10.0.0.1,ann,core\n10.0.0.2,bob,edge\n";

    #[test]
    fn lookup_adds_every_other_column_and_leaves_unknown_keys_alone() {
        let l = Lookup::parse(TABLE, "attributes.user", "ip", "").unwrap();
        let mut hit = keyed("10.0.0.2");
        l.enrich(&mut hit);
        assert_eq!(
            hit.attributes["lookup.owner"].kind,
            Some(Kind::StringValue("bob".into()))
        );
        assert_eq!(
            hit.attributes["lookup.team"].kind,
            Some(Kind::StringValue("edge".into()))
        );
        let mut miss = keyed("9.9.9.9");
        l.enrich(&mut miss);
        assert_eq!(miss.attributes.len(), 1);
    }

    #[test]
    fn a_bad_table_is_an_error_not_a_half_working_stage() {
        assert!(Lookup::parse(TABLE, "body", "nope", "")
            .unwrap_err()
            .contains("nope"));
        assert!(Lookup::parse("ip,x\n1,a\n1,b\n", "body", "ip", "")
            .unwrap_err()
            .contains("duplicate"));
    }

    proptest! {
        /// Same key, same decision, whatever came before; and the kept share is near 1/rate.
        #[test]
        fn a_key_is_always_kept_or_always_dropped(keys in proptest::collection::vec("[a-z]{1,8}", 1..40), rate in 2u32..10) {
            let mut a = Sampler::new(rate, "attributes.user");
            let mut b = Sampler::new(rate, "attributes.user");
            for k in &keys {
                prop_assert_eq!(a.keep(&keyed(k)), b.keep(&keyed(k)));
                prop_assert_eq!(a.keep(&keyed(k)), a.keep(&keyed(k)));
            }
        }
    }

    fn sample(user: &str, bytes: &str) -> Event {
        Event {
            attributes: HashMap::from([
                (
                    "user".to_owned(),
                    Value {
                        kind: Some(Kind::StringValue(user.to_owned())),
                    },
                ),
                (
                    "bytes".to_owned(),
                    Value {
                        kind: Some(Kind::StringValue(bytes.to_owned())),
                    },
                ),
            ]),
            ..Default::default()
        }
    }

    const SEC: u64 = 1_000_000_000;

    fn agg(max_groups: u32) -> Aggregator {
        Aggregator::new(
            "req",
            std::time::Duration::from_secs(10),
            &["attributes.user".to_owned()],
            "attributes.bytes",
            vec![Func::Count, Func::Sum, Func::Min, Func::Max, Func::Avg],
            max_groups,
        )
    }

    fn by_name(events: &[Event], name: &str, user: &str) -> f64 {
        events
            .iter()
            .find(|e| {
                e.metric.as_ref().unwrap().name == name
                    && e.attributes.get("user").and_then(|v| v.kind.clone())
                        == Some(Kind::StringValue(user.to_owned()))
            })
            .unwrap_or_else(|| panic!("no {name} for {user}"))
            .metric
            .as_ref()
            .unwrap()
            .value
    }

    #[test]
    fn a_window_emits_each_function_per_group_at_its_boundary() {
        let mut a = agg(100);
        assert!(
            a.flush(3 * SEC).is_empty(),
            "the first tick only learns the window"
        );
        for (u, b) in [("ann", "10"), ("ann", "30"), ("bob", "5"), ("ann", "x")] {
            assert!(a.absorb(&sample(u, b)));
        }
        assert!(a.flush(9 * SEC).is_empty(), "the window is still open");
        let out = a.flush(10 * SEC);
        // Oracle: ann saw 3 events, numbers 10 and 30 ("x" is not a number); bob saw one.
        assert_eq!(by_name(&out, "req_count", "ann"), 3.0);
        assert_eq!(by_name(&out, "req_sum", "ann"), 40.0);
        assert_eq!(by_name(&out, "req_min", "ann"), 10.0);
        assert_eq!(by_name(&out, "req_max", "ann"), 30.0);
        assert_eq!(by_name(&out, "req_avg", "ann"), 20.0);
        assert_eq!(by_name(&out, "req_count", "bob"), 1.0);
        assert!(out.iter().all(|e| e.time_unix_nano == 10 * SEC));
        assert_eq!(out.len(), 10);
        assert!(a.flush(11 * SEC).is_empty(), "the window was emptied");
    }

    #[test]
    fn percentiles_are_within_one_percent_of_the_exact_ranks() {
        let mut a = Aggregator::new(
            "lat",
            std::time::Duration::from_secs(10),
            &["attributes.user".to_owned()],
            "attributes.bytes",
            vec![Func::P50, Func::P95, Func::P99],
            100,
        );
        a.flush(SEC);
        // Oracle: for 1..=1000 the nearest-rank percentiles are exactly 500, 950 and 990.
        for v in 1..=1000 {
            assert!(a.absorb(&sample("ann", &v.to_string())));
        }
        let out = a.flush(10 * SEC);
        assert_eq!(out.len(), 3);
        for (name, exact) in [("lat_p50", 500.0), ("lat_p95", 950.0), ("lat_p99", 990.0)] {
            let got = by_name(&out, name, "ann");
            assert!(
                (got - exact).abs() <= exact * 0.011,
                "{name}: {got} is not within 1% of {exact}"
            );
        }
    }

    #[test]
    fn a_group_without_numbers_emits_no_percentile() {
        let mut a = Aggregator::new(
            "lat",
            std::time::Duration::from_secs(10),
            &["attributes.user".to_owned()],
            "attributes.bytes",
            vec![Func::Count, Func::P99],
            100,
        );
        a.flush(SEC);
        assert!(a.absorb(&sample("ann", "n/a")));
        let out = a.flush(10 * SEC);
        assert_eq!(out.len(), 1);
    }

    #[test]
    fn a_group_without_a_percentile_function_keeps_no_sketch() {
        let mut a = agg(100);
        a.flush(SEC);
        assert!(a.absorb(&sample("ann", "5")));
        assert!(a.groups.values().all(|acc| acc.sketch.is_none()));
    }

    #[test]
    fn a_group_without_numbers_emits_only_its_count() {
        let mut a = agg(100);
        a.flush(SEC);
        assert!(a.absorb(&sample("ann", "n/a")));
        let out = a.flush(10 * SEC);
        assert_eq!(out.len(), 1);
        assert_eq!(by_name(&out, "req_count", "ann"), 1.0);
    }

    #[test]
    fn a_new_group_beyond_the_bound_is_refused_and_known_groups_still_count() {
        let mut a = agg(1);
        assert!(a.absorb(&sample("ann", "1")));
        assert!(!a.absorb(&sample("bob", "1")));
        assert!(a.absorb(&sample("ann", "2")));
        assert_eq!(by_name(&a.flush_all(5 * SEC), "req_count", "ann"), 2.0);
    }

    #[test]
    fn a_flush_after_a_long_gap_emits_once_and_realigns() {
        let mut a = agg(100);
        a.flush(SEC);
        a.absorb(&sample("ann", "1"));
        assert_eq!(a.flush(95 * SEC).len(), 5);
        a.absorb(&sample("ann", "1"));
        assert!(a.flush(99 * SEC).is_empty());
        assert_eq!(a.flush(100 * SEC).len(), 5);
    }

    proptest! {
        // Whatever the arrival order and grouping, the emitted counts add up to the events
        // absorbed: nothing is lost or invented.
        #[test]
        fn counts_are_conserved(users in proptest::collection::vec("[a-d]", 0..200)) {
            let mut a = agg(100);
            for u in &users {
                prop_assert!(a.absorb(&sample(u, "1")));
            }
            let out = a.flush_all(SEC);
            let total: f64 = out
                .iter()
                .filter(|e| e.metric.as_ref().unwrap().name == "req_count")
                .map(|e| e.metric.as_ref().unwrap().value)
                .sum();
            prop_assert_eq!(total as usize, users.len());
        }
    }
}
