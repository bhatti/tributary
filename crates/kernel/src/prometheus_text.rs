// SPDX-License-Identifier: AGPL-3.0-or-later

//! The Prometheus text exposition format (version 0.0.4, which OpenMetrics text also extends), as
//! flat samples. Pure: bytes in, samples out. A line that does not parse is counted and skipped,
//! never fatal, so one bad line cannot hide a whole target.
//!
//! Histograms and summaries stay as their series (`x_bucket{le=..}`, `x_sum`, `x_count`,
//! `x{quantile=..}`) instead of being folded into one object: every sink then carries them
//! without a second data model. Kind comes from the `# TYPE` line: counters and the cumulative
//! parts of histograms and summaries are counters, everything else (including untyped) a gauge.

use std::collections::HashMap;

/// How successive samples of a series relate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A value that goes up and down (and every untyped series).
    Gauge,
    /// A cumulative value that only grows (counters, histogram and summary parts).
    Counter,
}

/// One sample line.
#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    /// Metric name, with its `_bucket`, `_sum` or `_count` suffix for histogram parts.
    pub name: String,
    /// Label names and values.
    pub labels: Vec<(String, String)>,
    /// The value.
    pub value: f64,
    /// The sample's own timestamp in milliseconds, when the line has one.
    pub timestamp_ms: Option<i64>,
    /// Whether the series is cumulative.
    pub kind: Kind,
}

impl Sample {
    /// A gauge sample without a timestamp, for series that did not come from text (the Prometheus
    /// query API). Labels are sorted, so equal series compare equal.
    pub fn new(name: &str, labels: &[(&str, &str)], value: f64) -> Self {
        let mut labels: Vec<(String, String)> = labels
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        labels.sort();
        Self {
            name: name.to_owned(),
            labels,
            value,
            timestamp_ms: None,
            kind: Kind::Gauge,
        }
    }

    /// The value of label `key`.
    pub fn label(&self, key: &str) -> Option<&str> {
        self.labels
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }
}

/// What one response holds.
#[derive(Debug, Default, PartialEq)]
pub struct Parsed {
    /// The valid sample lines, in order.
    pub samples: Vec<Sample>,
    /// Lines that were neither comments, blank, nor a valid sample.
    pub invalid: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Declared {
    Counter,
    Gauge,
    Histogram,
    Summary,
}

/// Parses a whole response; a bad line is counted in [`Parsed::invalid`], never fatal.
pub fn parse(text: &str) -> Parsed {
    let mut types: HashMap<&str, Declared> = HashMap::new();
    let mut out = Parsed::default();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix('#') {
            let mut words = rest.split_whitespace();
            if words.next() == Some("TYPE") {
                if let (Some(name), Some(kind)) = (words.next(), words.next()) {
                    let declared = match kind {
                        "counter" => Some(Declared::Counter),
                        "gauge" => Some(Declared::Gauge),
                        "histogram" => Some(Declared::Histogram),
                        "summary" => Some(Declared::Summary),
                        _ => None,
                    };
                    if let Some(d) = declared {
                        types.insert(name, d);
                    }
                }
            }
            continue;
        }
        match sample(line) {
            Some((name, labels, value, timestamp_ms)) => {
                let kind = kind_of(&types, name, &labels);
                out.samples.push(Sample {
                    name: name.to_owned(),
                    labels,
                    value,
                    timestamp_ms,
                    kind,
                });
            }
            None => out.invalid += 1,
        }
    }
    out
}

fn kind_of(types: &HashMap<&str, Declared>, name: &str, labels: &[(String, String)]) -> Kind {
    if let Some(d) = types.get(name) {
        return match d {
            Declared::Counter => Kind::Counter,
            Declared::Gauge => Kind::Gauge,
            // A bare histogram or summary name only carries quantiles here: a gauge.
            Declared::Histogram | Declared::Summary => {
                if labels.iter().any(|(k, _)| k == "quantile") {
                    Kind::Gauge
                } else {
                    Kind::Counter
                }
            }
        };
    }
    for suffix in ["_bucket", "_sum", "_count"] {
        if let Some(base) = name.strip_suffix(suffix) {
            if matches!(
                types.get(base),
                Some(Declared::Histogram | Declared::Summary)
            ) {
                return Kind::Counter;
            }
        }
    }
    if let Some(base) = name.strip_suffix("_total") {
        if types.get(base) == Some(&Declared::Counter) {
            return Kind::Counter;
        }
    }
    Kind::Gauge
}

type Line<'a> = (&'a str, Vec<(String, String)>, f64, Option<i64>);

/// `name[{labels}] value [timestamp_ms]`.
fn sample(line: &str) -> Option<Line<'_>> {
    let name_end = line.find(['{', ' ', '\t']).unwrap_or(line.len());
    let (name, mut rest) = line.split_at(name_end);
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b':')
        || name.as_bytes()[0].is_ascii_digit()
    {
        return None;
    }
    let mut labels = Vec::new();
    if let Some(body) = rest.strip_prefix('{') {
        let (parsed, after) = labels_of(body)?;
        labels = parsed;
        rest = after;
    }
    let mut fields = rest.split_whitespace();
    let value = number(fields.next()?)?;
    let timestamp_ms = match fields.next() {
        None => None,
        Some(t) => Some(t.parse::<i64>().ok()?),
    };
    if fields.next().is_some() {
        return None;
    }
    Some((name, labels, value, timestamp_ms))
}

fn number(text: &str) -> Option<f64> {
    match text {
        "NaN" | "nan" => Some(f64::NAN),
        "+Inf" | "Inf" | "inf" | "+inf" => Some(f64::INFINITY),
        "-Inf" | "-inf" => Some(f64::NEG_INFINITY),
        other => other.parse().ok(),
    }
}

/// Reads `k="v",k2="v2"}` and returns the labels and what follows the closing brace.
fn labels_of(mut s: &str) -> Option<(Vec<(String, String)>, &str)> {
    let mut labels = Vec::new();
    loop {
        s = s.trim_start();
        if let Some(after) = s.strip_prefix('}') {
            return Some((labels, after));
        }
        let eq = s.find('=')?;
        let key = s[..eq].trim();
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        s = s[eq + 1..].trim_start().strip_prefix('"')?;
        let mut value = String::new();
        let mut chars = s.char_indices();
        let end = loop {
            let (i, c) = chars.next()?;
            match c {
                '"' => break i,
                '\\' => match chars.next()?.1 {
                    '\\' => value.push('\\'),
                    '"' => value.push('"'),
                    'n' => value.push('\n'),
                    _ => return None,
                },
                other => value.push(other),
            }
        };
        labels.push((key.to_owned(), value));
        s = s[end + 1..].trim_start();
        s = s.strip_prefix(',').unwrap_or(s);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example from the Prometheus exposition format documentation.
    const DOC_EXAMPLE: &str = r#"
# HELP http_requests_total The total number of HTTP requests.
# TYPE http_requests_total counter
http_requests_total{method="post",code="200"} 1027 1395066363000
http_requests_total{method="post",code="400"}    3 1395066363000

# Escaping in label values:
msdos_file_access_time_seconds{path="C:\\DIR\\FILE.TXT",error="Cannot find file:\n\"FILE.TXT\""} 1.458255915e9

# A histogram, which has a pretty complex representation in the text format:
# TYPE http_request_duration_seconds histogram
http_request_duration_seconds_bucket{le="0.05"} 24054
http_request_duration_seconds_bucket{le="+Inf"} 144320
http_request_duration_seconds_sum 53423
http_request_duration_seconds_count 144320

# Finally a summary, which has a complex representation, too:
# TYPE rpc_duration_seconds summary
rpc_duration_seconds{quantile="0.01"} 3102
rpc_duration_seconds{quantile="0.99"} 76656
rpc_duration_seconds_sum 1.7560473e+07
rpc_duration_seconds_count 2693
"#;

    fn find<'a>(p: &'a Parsed, name: &str, label: Option<(&str, &str)>) -> &'a Sample {
        p.samples
            .iter()
            .find(|s| {
                s.name == name
                    && label.is_none_or(|(k, v)| s.labels.iter().any(|(a, b)| a == k && b == v))
            })
            .unwrap_or_else(|| panic!("no sample {name}"))
    }

    #[test]
    fn the_documentation_example_parses_completely() {
        let p = parse(DOC_EXAMPLE);
        assert_eq!(p.invalid, 0);
        assert_eq!(p.samples.len(), 11);
        let post = find(&p, "http_requests_total", Some(("code", "200")));
        assert_eq!(
            (post.value, post.timestamp_ms, post.kind),
            (1027.0, Some(1_395_066_363_000), Kind::Counter)
        );
        let escaped = find(&p, "msdos_file_access_time_seconds", None);
        assert_eq!(
            escaped.labels[0],
            ("path".to_owned(), "C:\\DIR\\FILE.TXT".to_owned())
        );
        assert_eq!(escaped.labels[1].1, "Cannot find file:\n\"FILE.TXT\"");
        assert_eq!(escaped.value, 1.458255915e9);
        assert_eq!(escaped.kind, Kind::Gauge, "untyped is a gauge");
    }

    #[test]
    fn histogram_and_summary_series_keep_their_kinds() {
        let p = parse(DOC_EXAMPLE);
        assert_eq!(
            find(
                &p,
                "http_request_duration_seconds_bucket",
                Some(("le", "+Inf"))
            )
            .value,
            144320.0
        );
        for name in [
            "http_request_duration_seconds_bucket",
            "http_request_duration_seconds_sum",
            "http_request_duration_seconds_count",
            "rpc_duration_seconds_sum",
            "rpc_duration_seconds_count",
        ] {
            assert_eq!(find(&p, name, None).kind, Kind::Counter, "{name}");
        }
        assert_eq!(
            find(&p, "rpc_duration_seconds", Some(("quantile", "0.99"))).kind,
            Kind::Gauge
        );
    }

    #[test]
    fn special_values_and_a_trailing_comma_parse() {
        let p = parse("a NaN\nb +Inf\nc -Inf\nd{x=\"1\",} 2\n");
        assert_eq!(p.invalid, 0);
        assert!(p.samples[0].value.is_nan());
        assert_eq!(p.samples[1].value, f64::INFINITY);
        assert_eq!(p.samples[2].value, f64::NEG_INFINITY);
        assert_eq!(p.samples[3].labels, [("x".to_owned(), "1".to_owned())]);
    }

    #[test]
    fn open_metrics_counters_declared_without_the_total_suffix_are_counters() {
        let p = parse("# TYPE requests counter\nrequests_total 5\n");
        assert_eq!(p.samples[0].kind, Kind::Counter);
    }

    #[test]
    fn bad_lines_are_counted_and_the_rest_still_parses() {
        let p = parse("good 1\n9bad 2\nname{unclosed=\"x 3\nname value\nname 1 notatime\nname 1 2 3\nalso_good 4\n");
        assert_eq!(p.samples.len(), 2);
        assert_eq!(p.invalid, 5);
    }
}
