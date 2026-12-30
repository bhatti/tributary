// SPDX-License-Identifier: AGPL-3.0-or-later

//! Request bodies of the HTTP sink, one pure function per destination format. Pure: the current
//! time comes in as an argument, so every format is tested against fixed documents written from
//! the destination's published API, not from this code.

use super::otlp::batch_to_request;
use super::sinks::event_json;
use prost::Message as _;
use serde_json::{json, Value as Json};
use std::collections::{BTreeMap, HashMap};
use tributary_proto::config::v1::http_sink::Format;
use tributary_proto::event::v1::{value::Kind, EventBatch, Value};
use tributary_proto::runtime::prv::{Label, Sample, TimeSeries, WriteRequest};

/// What a format needs besides the batch.
pub(crate) struct Options<'a> {
    pub(crate) index: &'a str,
    pub(crate) labels: &'a HashMap<String, String>,
    pub(crate) now_nanos: u64,
}

/// A request body and how to describe it.
#[derive(Debug, PartialEq)]
pub(crate) struct Encoded {
    pub(crate) body: Vec<u8>,
    pub(crate) content_type: &'static str,
    /// The body is already compressed with this `Content-Encoding` (remote write).
    pub(crate) encoding: Option<&'static str>,
    /// Further fixed headers the destination expects.
    pub(crate) headers: &'static [(&'static str, &'static str)],
}

fn plain(body: Vec<u8>, content_type: &'static str) -> Encoded {
    Encoded {
        body,
        content_type,
        encoding: None,
        headers: &[],
    }
}

/// Whether the format carries metric events (`true`) or log events (`false`), or both (`None`).
fn carries(format: Format) -> Option<bool> {
    match format {
        Format::FormatNdjson | Format::FormatJsonArray => None,
        Format::FormatPrometheusRemoteWrite => Some(true),
        Format::FormatSplunkHec
        | Format::FormatElasticBulk
        | Format::FormatLokiPush
        | Format::FormatOtlpHttp => Some(false),
        Format::FormatUnspecified => None,
    }
}

/// Refuses a batch the format cannot carry: dropping the other kind silently would lose data.
pub(crate) fn check(format: Format, batch: &EventBatch) -> Result<(), String> {
    let Some(metrics) = carries(format) else {
        return Ok(());
    };
    if batch.events.iter().any(|e| e.metric.is_some() != metrics) {
        return Err(format!(
            "this http format carries {} only; the batch has {} (route them elsewhere with an output filter)",
            if metrics { "metric events" } else { "log events" },
            if metrics { "log events" } else { "metric events" },
        ));
    }
    Ok(())
}

fn time_or(e: &tributary_proto::event::v1::Event, now: u64) -> u64 {
    [e.time_unix_nano, e.observed_time_unix_nano]
        .into_iter()
        .find(|t| *t != 0)
        .unwrap_or(now)
}

/// A value as the text a line or a label shows.
fn value_text(v: &Value) -> String {
    match v.kind.as_ref() {
        None => String::new(),
        Some(Kind::StringValue(s)) => s.clone(),
        Some(Kind::IntValue(i)) => i.to_string(),
        Some(Kind::DoubleValue(d)) => d.to_string(),
        Some(Kind::BoolValue(b)) => b.to_string(),
        Some(Kind::BytesValue(_) | Kind::ArrayValue(_) | Kind::MapValue(_)) => {
            super::sinks::value_json(v).to_string()
        }
    }
}

/// Prometheus names: anything outside `[a-zA-Z0-9_]` (and `:` in metric names) becomes `_`, and a
/// leading digit gets a `_` in front.
pub(crate) fn prometheus_name(name: &str, colon: bool) -> String {
    let mut out: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || (colon && c == ':') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

fn lines(items: impl Iterator<Item = Json>) -> Vec<u8> {
    let mut out = Vec::new();
    for item in items {
        out.extend(item.to_string().into_bytes());
        out.push(b'\n');
    }
    out
}

/// The request body of `batch` in `format`.
pub(crate) fn encode(
    format: Format,
    batch: &EventBatch,
    opts: &Options<'_>,
) -> Result<Encoded, String> {
    check(format, batch)?;
    Ok(match format {
        Format::FormatNdjson => plain(
            lines(batch.events.iter().map(|e| event_json(batch, e))),
            "application/x-ndjson",
        ),
        Format::FormatJsonArray => plain(
            Json::Array(batch.events.iter().map(|e| event_json(batch, e)).collect())
                .to_string()
                .into_bytes(),
            "application/json",
        ),
        Format::FormatSplunkHec => {
            // HEC takes concatenated JSON objects; the time is seconds with a fraction.
            let mut body = Vec::new();
            for e in &batch.events {
                let t = time_or(e, opts.now_nanos);
                body.extend(
                    json!({
                        "time": t as f64 / 1e9,
                        "source": batch.source,
                        "sourcetype": "_json",
                        "event": event_json(batch, e),
                    })
                    .to_string()
                    .into_bytes(),
                );
            }
            plain(body, "application/json")
        }
        Format::FormatElasticBulk => {
            if opts.index.is_empty() {
                return Err("the elastic_bulk format needs `index`".to_owned());
            }
            // The id makes a redelivered batch overwrite its documents instead of duplicating them.
            let mut body = Vec::new();
            for (i, e) in batch.events.iter().enumerate() {
                let action =
                    json!({"index": {"_index": opts.index, "_id": format!("{}-{i}", batch.id)}});
                body.extend(lines([action, event_json(batch, e)].into_iter()));
            }
            plain(body, "application/x-ndjson")
        }
        Format::FormatLokiPush => {
            let mut stream: BTreeMap<&str, &str> = opts
                .labels
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            stream.insert("source", &batch.source);
            let values: Vec<Json> = batch
                .events
                .iter()
                .map(|e| {
                    let line = match e.body.as_ref().and_then(|b| b.kind.as_ref()) {
                        Some(Kind::StringValue(s)) => s.clone(),
                        Some(_) => value_text(e.body.as_ref().unwrap_or(&Value::default())),
                        None => event_json(batch, e).to_string(),
                    };
                    json!([time_or(e, opts.now_nanos).to_string(), line])
                })
                .collect();
            plain(
                json!({"streams": [{"stream": stream, "values": values}]})
                    .to_string()
                    .into_bytes(),
                "application/json",
            )
        }
        Format::FormatOtlpHttp => plain(
            batch_to_request(batch).encode_to_vec(),
            "application/x-protobuf",
        ),
        Format::FormatPrometheusRemoteWrite => {
            type Key = (String, Vec<(String, String)>);
            let mut series: BTreeMap<Key, Vec<Sample>> = BTreeMap::new();
            for e in &batch.events {
                let Some(m) = e.metric.as_ref() else { continue };
                let mut labels: Vec<(String, String)> = e
                    .attributes
                    .iter()
                    .map(|(k, v)| (prometheus_name(k, false), value_text(v)))
                    .collect();
                labels.sort();
                series
                    .entry((prometheus_name(&m.name, true), labels))
                    .or_default()
                    .push(Sample {
                        value: m.value,
                        timestamp: i64::try_from(time_or(e, opts.now_nanos) / 1_000_000)
                            .unwrap_or(i64::MAX),
                    });
            }
            let request = WriteRequest {
                timeseries: series
                    .into_iter()
                    .map(|((name, labels), samples)| {
                        let mut all = vec![Label {
                            name: "__name__".to_owned(),
                            value: name,
                        }];
                        all.extend(
                            labels
                                .into_iter()
                                .map(|(name, value)| Label { name, value }),
                        );
                        all.sort_by(|a, b| a.name.cmp(&b.name));
                        TimeSeries {
                            labels: all,
                            samples,
                        }
                    })
                    .collect(),
            };
            let body = snap::raw::Encoder::new()
                .compress_vec(&request.encode_to_vec())
                .map_err(|e| e.to_string())?;
            Encoded {
                body,
                content_type: "application/x-protobuf",
                encoding: Some("snappy"),
                headers: &[("x-prometheus-remote-write-version", "0.1.0")],
            }
        }
        Format::FormatUnspecified => return Err("the http sink has no format".to_owned()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tributary_proto::event::v1::{metric::Kind as MKind, Event, Metric};

    fn text(s: &str) -> Value {
        Value {
            kind: Some(Kind::StringValue(s.to_owned())),
        }
    }

    fn log(body: &str, t: u64) -> Event {
        Event {
            time_unix_nano: t,
            body: Some(text(body)),
            ..Default::default()
        }
    }

    fn metric(name: &str, value: f64, t: u64, attr: (&str, &str)) -> Event {
        Event {
            time_unix_nano: t,
            attributes: HashMap::from([(attr.0.to_owned(), text(attr.1))]),
            metric: Some(Metric {
                name: name.to_owned(),
                unit: String::new(),
                kind: MKind::KindGauge as i32,
                value,
            }),
            ..Default::default()
        }
    }

    fn batch(events: Vec<Event>) -> EventBatch {
        EventBatch {
            id: "B1".into(),
            source: "app".into(),
            events,
            ..Default::default()
        }
    }

    fn opts<'a>(labels: &'a HashMap<String, String>, index: &'a str) -> Options<'a> {
        Options {
            index,
            labels,
            now_nanos: 5_000_000_000,
        }
    }

    fn json_of(e: &Encoded) -> Json {
        serde_json::from_slice(&e.body).unwrap()
    }

    #[test]
    fn ndjson_is_one_event_per_line_and_json_array_is_an_array() {
        let b = batch(vec![log("a", 1), log("b", 2)]);
        let none = HashMap::new();
        let n = encode(Format::FormatNdjson, &b, &opts(&none, "")).unwrap();
        assert_eq!(n.content_type, "application/x-ndjson");
        let text = String::from_utf8(n.body).unwrap();
        assert_eq!(text.lines().count(), 2);
        assert!(text.ends_with('\n'));
        let a = encode(Format::FormatJsonArray, &b, &opts(&none, "")).unwrap();
        assert_eq!(json_of(&a).as_array().unwrap().len(), 2);
    }

    #[test]
    fn splunk_hec_has_time_in_seconds_source_sourcetype_and_the_event() {
        let none = HashMap::new();
        let e = encode(
            Format::FormatSplunkHec,
            &batch(vec![log("hi", 1_500_000_000)]),
            &opts(&none, ""),
        )
        .unwrap();
        let v = json_of(&e);
        assert_eq!(v["time"], 1.5);
        assert_eq!(
            (v["source"].as_str(), v["sourcetype"].as_str()),
            (Some("app"), Some("_json"))
        );
        assert_eq!(v["event"]["body"], "hi");
    }

    #[test]
    fn elastic_bulk_pairs_an_action_with_each_document_and_ids_follow_the_batch() {
        let none = HashMap::new();
        let e = encode(
            Format::FormatElasticBulk,
            &batch(vec![log("a", 1), log("b", 2)]),
            &opts(&none, "logs"),
        )
        .unwrap();
        let rows: Vec<Json> = String::from_utf8(e.body)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0], json!({"index": {"_index": "logs", "_id": "B1-0"}}));
        assert_eq!(rows[2]["index"]["_id"], "B1-1");
        assert_eq!(rows[3]["body"], "b");
        assert!(encode(
            Format::FormatElasticBulk,
            &batch(vec![log("a", 1)]),
            &opts(&none, "")
        )
        .is_err());
    }

    #[test]
    fn loki_push_is_one_stream_of_timestamp_and_line_with_source_and_configured_labels() {
        let labels = HashMap::from([("env".to_owned(), "prod".to_owned())]);
        let e = encode(
            Format::FormatLokiPush,
            &batch(vec![log("hello", 42), log("late", 0)]),
            &opts(&labels, ""),
        )
        .unwrap();
        assert_eq!(
            json_of(&e),
            json!({"streams": [{
                "stream": {"env": "prod", "source": "app"},
                "values": [["42", "hello"], ["5000000000", "late"]]
            }]})
        );
    }

    #[test]
    fn otlp_http_is_the_protobuf_export_request() {
        let none = HashMap::new();
        let b = batch(vec![log("x", 1)]);
        let e = encode(Format::FormatOtlpHttp, &b, &opts(&none, "")).unwrap();
        assert_eq!(e.content_type, "application/x-protobuf");
        assert_eq!(e.body, batch_to_request(&b).encode_to_vec());
    }

    #[test]
    fn remote_write_groups_samples_by_series_sanitises_names_and_sorts_labels() {
        let none = HashMap::new();
        let b = batch(vec![
            metric(
                "system.cpu.utilization",
                0.5,
                2_000_000,
                ("host.name", "h1"),
            ),
            metric(
                "system.cpu.utilization",
                0.7,
                3_000_000,
                ("host.name", "h1"),
            ),
            metric("1st.metric", 1.0, 1_000_000, ("a", "b")),
        ]);
        let e = encode(Format::FormatPrometheusRemoteWrite, &b, &opts(&none, "")).unwrap();
        assert_eq!(e.encoding, Some("snappy"));
        let raw = snap::raw::Decoder::new().decompress_vec(&e.body).unwrap();
        let req = WriteRequest::decode(raw.as_slice()).unwrap();
        assert_eq!(req.timeseries.len(), 2);
        let cpu = req
            .timeseries
            .iter()
            .find(|t| t.labels.iter().any(|l| l.value == "system_cpu_utilization"))
            .unwrap();
        let names: Vec<&str> = cpu.labels.iter().map(|l| l.name.as_str()).collect();
        assert_eq!(names, ["__name__", "host_name"], "sorted, dots replaced");
        assert_eq!(
            cpu.samples
                .iter()
                .map(|s| (s.value, s.timestamp))
                .collect::<Vec<_>>(),
            [(0.5, 2), (0.7, 3)]
        );
        assert!(req
            .timeseries
            .iter()
            .any(|t| t.labels[0].value == "_1st_metric"));
    }

    #[test]
    fn a_format_refuses_the_kind_of_event_it_cannot_carry() {
        let none = HashMap::new();
        let mixed = batch(vec![log("a", 1), metric("m", 1.0, 1, ("k", "v"))]);
        for f in [
            Format::FormatSplunkHec,
            Format::FormatElasticBulk,
            Format::FormatLokiPush,
            Format::FormatOtlpHttp,
        ] {
            assert!(
                encode(f, &mixed, &opts(&none, "i"))
                    .unwrap_err()
                    .contains("log events only"),
                "{f:?}"
            );
        }
        assert!(encode(
            Format::FormatPrometheusRemoteWrite,
            &mixed,
            &opts(&none, "")
        )
        .unwrap_err()
        .contains("metric events only"));
        assert!(encode(Format::FormatNdjson, &mixed, &opts(&none, "")).is_ok());
    }
}
