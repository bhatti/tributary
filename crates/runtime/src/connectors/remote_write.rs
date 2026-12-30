// SPDX-License-Identifier: AGPL-3.0-or-later

//! The Prometheus remote-write source: `POST /api/v1/write` takes a Snappy-compressed
//! `WriteRequest` and hands its samples to the router as one batch of metric events.
//! Replies: 204 accepted, 400 undecodable, 413 too large (compressed or decompressed), 429 with
//! `Retry-After` when the pipeline is full (Prometheus retries a 429 and a 5xx, so delivery is
//! at-least-once), 503 while the node shuts down.
//!
//! The request carries no metric types, so the kind comes from the name: series that end in
//! `_total`, `_count`, `_sum` or `_bucket` are counters, everything else gauges. NaN samples
//! (including Prometheus stale markers) are counted as dropped `filtered`.

use super::out::now_nanos;
use crate::adapters::source::{BatchSink, Rejected};
use crate::telemetry::{events_dropped, events_in, source_request};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use prost::Message as _;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tributary_kernel::DropReason;
use tributary_proto::event::v1::{
    metric::Kind, value::Kind as ValueKind, Event, EventBatch, Metric, Value,
};
use tributary_proto::runtime::prv::WriteRequest;

struct Shared {
    source: String,
    stage: String,
    sink: Arc<dyn BatchSink>,
    sequence: AtomicU64,
    max_bytes: usize,
}

/// The router of one remote-write source.
pub(crate) fn router(
    source: &str,
    sink: Arc<dyn BatchSink>,
    max_body_bytes: usize,
) -> axum::Router {
    let state = Arc::new(Shared {
        source: source.to_owned(),
        stage: format!("source:{source}"),
        sink,
        sequence: AtomicU64::new(0),
        max_bytes: max_body_bytes,
    });
    axum::Router::new()
        .route("/api/v1/write", post(write))
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .with_state(state)
}

fn counter_name(name: &str) -> bool {
    ["_total", "_count", "_sum", "_bucket"]
        .iter()
        .any(|s| name.ends_with(s))
}

/// What a request holds: its metric events, the NaN samples (counted `filtered`) and the samples
/// of nameless series (counted `invalid`).
struct Decoded {
    events: Vec<Event>,
    stale: u64,
    invalid: u64,
}

fn events_of(req: WriteRequest, observed: u64) -> Decoded {
    let mut events = Vec::new();
    let (mut stale, mut invalid) = (0, 0);
    for series in req.timeseries {
        let mut name = String::new();
        let mut attributes: HashMap<String, Value> = HashMap::new();
        for l in series.labels {
            if l.name == "__name__" {
                name = l.value;
            } else {
                attributes.insert(
                    l.name,
                    Value {
                        kind: Some(ValueKind::StringValue(l.value)),
                    },
                );
            }
        }
        if name.is_empty() {
            invalid += series.samples.len() as u64;
            continue;
        }
        let kind = if counter_name(&name) {
            Kind::KindCounter
        } else {
            Kind::KindGauge
        };
        for s in series.samples {
            if s.value.is_nan() {
                stale += 1;
                continue;
            }
            events.push(Event {
                time_unix_nano: u64::try_from(s.timestamp)
                    .map_or(observed, |ms| ms.saturating_mul(1_000_000)),
                observed_time_unix_nano: observed,
                attributes: attributes.clone(),
                metric: Some(Metric {
                    name: name.clone(),
                    unit: String::new(),
                    kind: kind as i32,
                    value: s.value,
                }),
                ..Default::default()
            });
        }
    }
    Decoded {
        events,
        stale,
        invalid,
    }
}

async fn write(State(s): State<Arc<Shared>>, body: Bytes) -> Response {
    let refuse = |code: StatusCode, why: &'static str| {
        source_request(&s.source, "4xx");
        (code, why).into_response()
    };
    let Ok(size) = snap::raw::decompress_len(&body) else {
        return refuse(StatusCode::BAD_REQUEST, "the body is not Snappy\n");
    };
    if size > s.max_bytes {
        return refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            "the decompressed body is too large\n",
        );
    }
    let Ok(raw) = snap::raw::Decoder::new().decompress_vec(&body) else {
        return refuse(StatusCode::BAD_REQUEST, "the body is not Snappy\n");
    };
    let Ok(req) = WriteRequest::decode(raw.as_slice()) else {
        return refuse(StatusCode::BAD_REQUEST, "the body is not a WriteRequest\n");
    };
    let Decoded {
        events,
        stale,
        invalid,
    } = events_of(req, now_nanos());
    if stale > 0 {
        events_in(&s.stage, stale);
        events_dropped(&s.stage, DropReason::DropReasonFiltered, stale);
    }
    if invalid > 0 {
        events_in(&s.stage, invalid);
        events_dropped(&s.stage, DropReason::DropReasonInvalid, invalid);
    }
    if events.is_empty() {
        source_request(&s.source, "2xx");
        return StatusCode::NO_CONTENT.into_response();
    }
    let batch = EventBatch {
        id: ulid::Ulid::new().to_string(),
        sequence: s.sequence.fetch_add(1, Ordering::SeqCst),
        source: s.source.clone(),
        resource: Default::default(),
        events,
    };
    match s.sink.accept(&s.source, batch).await {
        Ok(()) => {
            source_request(&s.source, "2xx");
            StatusCode::NO_CONTENT.into_response()
        }
        Err(Rejected::Busy) => {
            source_request(&s.source, "4xx");
            (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "1")],
                "the pipeline is full, retry later\n",
            )
                .into_response()
        }
        Err(Rejected::ShuttingDown) => {
            source_request(&s.source, "5xx");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "the node is shutting down\n",
            )
                .into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tributary_proto::runtime::prv::{Label, Sample, TimeSeries};

    fn series(name: &str, labels: &[(&str, &str)], samples: &[(f64, i64)]) -> TimeSeries {
        let mut l = vec![Label {
            name: "__name__".into(),
            value: name.into(),
        }];
        l.extend(labels.iter().map(|(k, v)| Label {
            name: (*k).into(),
            value: (*v).into(),
        }));
        TimeSeries {
            labels: l,
            samples: samples
                .iter()
                .map(|(value, timestamp)| Sample {
                    value: *value,
                    timestamp: *timestamp,
                })
                .collect(),
        }
    }

    #[test]
    fn samples_become_metric_events_with_labels_time_and_a_kind_from_the_name() {
        let req = WriteRequest {
            timeseries: vec![
                series(
                    "http_requests_total",
                    &[("code", "200")],
                    &[(5.0, 1_000), (6.0, 2_000)],
                ),
                series("queue_depth", &[], &[(3.0, 3_000)]),
            ],
        };
        let Decoded {
            events,
            stale,
            invalid,
        } = events_of(req, 9);
        assert_eq!((events.len(), stale, invalid), (3, 0, 0));
        let m = events[0].metric.as_ref().unwrap();
        assert_eq!(
            (m.name.as_str(), m.value, m.kind),
            ("http_requests_total", 5.0, Kind::KindCounter as i32)
        );
        assert_eq!(events[0].time_unix_nano, 1_000_000_000);
        assert_eq!(
            events[0].attributes["code"].kind,
            Some(ValueKind::StringValue("200".into()))
        );
        assert_eq!(
            events[2].metric.as_ref().unwrap().kind,
            Kind::KindGauge as i32
        );
    }

    #[test]
    fn nan_and_stale_samples_are_counted_not_delivered() {
        let stale_marker = f64::from_bits(0x7ff0_0000_0000_0002);
        let req = WriteRequest {
            timeseries: vec![series(
                "x",
                &[],
                &[(1.0, 1), (stale_marker, 2), (f64::NAN, 3)],
            )],
        };
        let d = events_of(req, 9);
        assert_eq!((d.events.len(), d.stale, d.invalid), (1, 2, 0));
    }

    #[test]
    fn a_series_without_a_name_is_invalid() {
        let nameless = TimeSeries {
            labels: vec![],
            samples: vec![
                Sample {
                    value: 1.0,
                    timestamp: 1,
                },
                Sample {
                    value: 2.0,
                    timestamp: 2,
                },
            ],
        };
        let d = events_of(
            WriteRequest {
                timeseries: vec![nameless],
            },
            9,
        );
        assert_eq!((d.events.len(), d.invalid), (0, 2));
    }
}
