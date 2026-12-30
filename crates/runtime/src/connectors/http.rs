// SPDX-License-Identifier: AGPL-3.0-or-later

//! The HTTP source: `POST /v1/events` takes JSON events (see `http_events`) and `POST /v1/logs`
//! takes OTLP/HTTP logs (protobuf body, optionally gzip), each handed to the router as batches.
//! Replies: 202 accepted, 400 nothing usable, 413 too large,
//! 429 with `Retry-After` when the pipeline is full (the client retries the whole request, so
//! delivery is at-least-once), 503 while the node shuts down.

use super::http_events::parse;
use crate::adapters::otlp::request_to_batches;
use crate::adapters::source::{BatchSink, Rejected};
use crate::telemetry::{events_dropped, events_in, source_request};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use prost::Message;
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tributary_kernel::DropReason;
use tributary_proto::event::v1::EventBatch;

struct State_ {
    source: String,
    stage: String,
    sink: Arc<dyn BatchSink>,
    sequence: AtomicU64,
    max_body_bytes: usize,
}

/// The router of one HTTP source.
pub(crate) fn router(
    source: &str,
    sink: Arc<dyn BatchSink>,
    max_body_bytes: usize,
) -> axum::Router {
    let state = Arc::new(State_ {
        source: source.to_owned(),
        stage: format!("source:{source}"),
        sink,
        sequence: AtomicU64::new(0),
        max_body_bytes,
    });
    axum::Router::new()
        .route("/v1/events", post(events))
        .route("/v1/logs", post(otlp_logs))
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .with_state(state)
}

fn now_nanos() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// The body of an OTLP/HTTP request, decompressed within the same size limit as the raw body (a
/// small compressed body cannot expand past it).
fn otlp_body(headers: &HeaderMap, body: &Bytes, max: usize) -> Result<Vec<u8>, StatusCode> {
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("identity");
    match encoding {
        "identity" => Ok(body.to_vec()),
        "gzip" => {
            let mut out = Vec::new();
            flate2::read::GzDecoder::new(body.as_ref())
                .take(max as u64 + 1)
                .read_to_end(&mut out)
                .map_err(|_| StatusCode::BAD_REQUEST)?;
            if out.len() > max {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            Ok(out)
        }
        _ => Err(StatusCode::UNSUPPORTED_MEDIA_TYPE),
    }
}

/// OTLP/HTTP logs: a protobuf `ExportLogsServiceRequest`. The reply to success is the protobuf
/// response with 200, as the OTLP specification says; refusals carry `Retry-After`.
async fn otlp_logs(State(s): State<Arc<State_>>, headers: HeaderMap, body: Bytes) -> Response {
    let is_protobuf = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/x-protobuf"));
    if !is_protobuf {
        source_request(&s.source, "4xx");
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "OTLP/HTTP logs take Content-Type: application/x-protobuf\n",
        )
            .into_response();
    }
    let raw = match otlp_body(&headers, &body, s.max_body_bytes) {
        Ok(raw) => raw,
        Err(status) => {
            source_request(&s.source, "4xx");
            return status.into_response();
        }
    };
    let Ok(request) = ExportLogsServiceRequest::decode(raw.as_slice()) else {
        source_request(&s.source, "4xx");
        return (StatusCode::BAD_REQUEST, "not an ExportLogsServiceRequest\n").into_response();
    };
    // As for gRPC, a refusal of any part fails the request and the client resends all of it.
    let mut refused = None;
    for mut batch in request_to_batches(request, &s.source) {
        batch.sequence = s.sequence.fetch_add(1, Ordering::SeqCst);
        if let Err(why) = s.sink.accept(&s.source, batch).await {
            refused.get_or_insert(why);
        }
    }
    match refused {
        None => {
            source_request(&s.source, "2xx");
            (
                [(header::CONTENT_TYPE, "application/x-protobuf")],
                ExportLogsServiceResponse::default().encode_to_vec(),
            )
                .into_response()
        }
        Some(why) => refusal(&s.source, why),
    }
}

fn refusal(source: &str, why: Rejected) -> Response {
    match why {
        Rejected::Busy => {
            source_request(source, "4xx");
            (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "1")],
                "the pipeline is full, retry later\n",
            )
                .into_response()
        }
        Rejected::ShuttingDown => {
            source_request(source, "5xx");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "the node is shutting down\n",
            )
                .into_response()
        }
    }
}

async fn events(State(s): State<Arc<State_>>, headers: HeaderMap, body: Bytes) -> Response {
    let ndjson = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("ndjson"));
    let parsed = parse(&body, ndjson, now_nanos());
    if parsed.events.is_empty() {
        source_request(&s.source, "4xx");
        // Entries that were not JSON are counted: nothing disappears without a reason.
        if parsed.invalid > 0 {
            events_in(&s.stage, parsed.invalid);
            events_dropped(&s.stage, DropReason::DropReasonInvalid, parsed.invalid);
        }
        return (StatusCode::BAD_REQUEST, "no usable events in the body\n").into_response();
    }
    let accepted = parsed.events.len();
    let batch = EventBatch {
        id: ulid::Ulid::new().to_string(),
        sequence: s.sequence.fetch_add(1, Ordering::SeqCst),
        source: s.source.clone(),
        resource: Default::default(),
        events: parsed.events,
    };
    match s.sink.accept(&s.source, batch).await {
        Ok(()) => {
            if parsed.invalid > 0 {
                events_in(&s.stage, parsed.invalid);
                events_dropped(&s.stage, DropReason::DropReasonInvalid, parsed.invalid);
            }
            source_request(&s.source, "2xx");
            (
                StatusCode::ACCEPTED,
                axum::Json(serde_json::json!({"accepted": accepted, "invalid": parsed.invalid})),
            )
                .into_response()
        }
        Err(why) => refusal(&s.source, why),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sink that answers with a fixed verdict.
    struct Verdict(Result<(), Rejected>);

    #[async_trait::async_trait]
    impl BatchSink for Verdict {
        async fn accept(&self, _source: &str, _batch: EventBatch) -> Result<(), Rejected> {
            self.0
        }

        async fn settled(&self, _source: &str) {}
    }

    async fn call(
        verdict: Result<(), Rejected>,
        body: &'static str,
        max: usize,
    ) -> reqwest::Response {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router("t", Arc::new(Verdict(verdict)), max);
        tokio::spawn(async move { axum::serve(listener, app).await });
        reqwest::Client::new()
            .post(format!("http://{addr}/v1/events"))
            .body(body)
            .send()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_full_pipeline_is_429_with_retry_after_and_a_stopping_node_is_503() {
        let busy = call(Err(Rejected::Busy), r#"{"message":"a"}"#, 1024).await;
        assert_eq!(busy.status(), 429);
        assert_eq!(busy.headers()["retry-after"], "1");
        let stopping = call(Err(Rejected::ShuttingDown), r#"{"message":"a"}"#, 1024).await;
        assert_eq!(stopping.status(), 503);
    }

    #[tokio::test]
    async fn accepted_events_are_202_and_an_oversized_body_is_413() {
        let ok = call(Ok(()), r#"[{"message":"a"},{"message":"b"}]"#, 1024).await;
        assert_eq!(ok.status(), 202);
        let body: serde_json::Value = serde_json::from_slice(&ok.bytes().await.unwrap()).unwrap();
        assert_eq!(body["accepted"], 2);
        let big = call(
            Ok(()),
            r#"{"message":"this body is longer than the limit"}"#,
            8,
        )
        .await;
        assert_eq!(big.status(), 413);
    }

    /// A sink that keeps what it accepts.
    #[derive(Default)]
    struct Keep(std::sync::Mutex<Vec<EventBatch>>);

    #[async_trait::async_trait]
    impl BatchSink for Keep {
        async fn accept(&self, _source: &str, batch: EventBatch) -> Result<(), Rejected> {
            self.0.lock().unwrap().push(batch);
            Ok(())
        }

        async fn settled(&self, _source: &str) {}
    }

    fn export_request(n: usize) -> Vec<u8> {
        use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue};
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: (0..n)
                        .map(|i| LogRecord {
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(format!("line {i}"))),
                            }),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec()
    }

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut w = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        w.write_all(bytes).unwrap();
        w.finish().unwrap()
    }

    async fn post_logs(
        sink: Arc<dyn BatchSink>,
        content_type: &str,
        encoding: Option<&str>,
        body: Vec<u8>,
        max: usize,
    ) -> reqwest::Response {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router("t", sink, max);
        tokio::spawn(async move { axum::serve(listener, app).await });
        let mut req = reqwest::Client::new()
            .post(format!("http://{addr}/v1/logs"))
            .header("content-type", content_type)
            .body(body);
        if let Some(e) = encoding {
            req = req.header("content-encoding", e);
        }
        req.send().await.unwrap()
    }

    #[tokio::test]
    async fn otlp_http_logs_are_accepted_plain_and_gzip_with_the_protobuf_reply() {
        for (encoding, body) in [
            (None, export_request(3)),
            (Some("gzip"), gzip(&export_request(3))),
        ] {
            let keep = Arc::new(Keep::default());
            let r = post_logs(
                keep.clone(),
                "application/x-protobuf",
                encoding,
                body,
                1 << 20,
            )
            .await;
            assert_eq!(r.status(), 200, "{encoding:?}");
            assert_eq!(r.headers()["content-type"], "application/x-protobuf");
            ExportLogsServiceResponse::decode(r.bytes().await.unwrap()).unwrap();
            let got = keep.0.lock().unwrap();
            assert_eq!(got.iter().map(|b| b.events.len()).sum::<usize>(), 3);
        }
    }

    #[tokio::test]
    async fn otlp_http_refusals_use_the_standard_statuses() {
        let ok = Arc::new(Verdict(Ok(())));
        let json = post_logs(ok.clone(), "application/json", None, b"{}".to_vec(), 1024).await;
        assert_eq!(json.status(), 415);
        let junk = post_logs(
            ok.clone(),
            "application/x-protobuf",
            None,
            vec![0xff; 16],
            1024,
        )
        .await;
        assert_eq!(junk.status(), 400);
        let zstd = post_logs(
            ok.clone(),
            "application/x-protobuf",
            Some("zstd"),
            export_request(1),
            1 << 20,
        )
        .await;
        assert_eq!(zstd.status(), 415);
        // A tiny gzip body that expands past the limit is refused, not inflated.
        let bomb = gzip(&vec![0u8; 1 << 20]);
        assert!(bomb.len() < 4096);
        let big = post_logs(ok, "application/x-protobuf", Some("gzip"), bomb, 4096).await;
        assert_eq!(big.status(), 413);
        let busy = post_logs(
            Arc::new(Verdict(Err(Rejected::Busy))),
            "application/x-protobuf",
            None,
            export_request(1),
            1 << 20,
        )
        .await;
        assert_eq!(busy.status(), 429);
        assert_eq!(busy.headers()["retry-after"], "1");
    }
}
