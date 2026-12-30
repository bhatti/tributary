// SPDX-License-Identifier: AGPL-3.0-or-later

//! Self-metrics on open standards: the `metrics` facade with a Prometheus (OpenMetrics-style
//! text) recorder, served over HTTP by the app. Names:
//! `tributary_events_received_total{stage}`, `tributary_events_sent_total{stage}`,
//! `tributary_events_dropped_total{stage,reason}` and `tributary_events_dead_lettered_total{stage}`;
//! for every stage, received = sent + dropped + dead_lettered. Sinks add
//! `tributary_sink_retries_total{stage}`, `tributary_sink_write_duration_seconds{stage,result}`
//! (histogram) and `tributary_sink_circuit_open{stage}` (gauge, 1 while the breaker refuses calls) and
//! `tributary_sink_queued_events{stage}` (gauge, events accepted and not yet delivered or dropped).
//! `tributary_bytes_received_total{stage}` and `tributary_bytes_sent_total{stage}` count the bytes
//! (node encoding) accepted by sources and delivered by sinks: the usage accounting series.
//! `tributary_build_info{version}` is always 1. Naming follows the Prometheus/OpenMetrics
//! conventions: `_total` counters, base units in the name, bounded label values.

use crate::otlp_metrics::{Fanout, OtlpExport, OtlpExportError, DURATION_BUCKETS};
use metrics::{counter, gauge, histogram};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use std::sync::Mutex;
use tributary_kernel::{drop_label, DropReason};

/// Handle that renders the scrape text.
pub type MetricsHandle = PrometheusHandle;

/// Installs the process-wide recorder once (a `metrics` recorder is process-global by design)
/// and returns the handle. Later calls return the same handle.
pub fn install_metrics() -> MetricsHandle {
    // Without an OTLP export there is nothing that can fail to build.
    install_metrics_with(None).expect("recorder without OTLP export cannot fail")
}

/// As [`install_metrics`], also pushing every series over OTLP when `otlp` is set. The first
/// call decides; settings passed to later calls are ignored.
pub fn install_metrics_with(otlp: Option<&OtlpExport>) -> Result<MetricsHandle, OtlpExportError> {
    // Held for the whole install so concurrent first calls cannot both set the global recorder.
    static HANDLE: Mutex<Option<PrometheusHandle>> = Mutex::new(None);
    let mut installed = HANDLE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(h) = installed.as_ref() {
        return Ok(h.clone());
    }
    let prom = PrometheusBuilder::new()
        .set_buckets_for_metric(
            Matcher::Suffix("_duration_seconds".to_owned()),
            &DURATION_BUCKETS,
        )
        .expect("bucket list is non-empty")
        .build_recorder();
    let handle = prom.handle();
    let fanout = Fanout::new(prom, otlp)?;
    // A second recorder would be a startup bug; fail loudly rather than lose metrics.
    metrics::set_global_recorder(fanout).expect("metrics recorder installed twice");
    gauge!("tributary_build_info", "version" => env!("CARGO_PKG_VERSION")).set(1.0);
    *installed = Some(handle.clone());
    Ok(handle)
}

pub(crate) fn events_in(stage: &str, n: u64) {
    counter!("tributary_events_received_total", "stage" => stage.to_owned()).increment(n);
}

/// A batch taken by one copy (`shard`) of a pipeline; shows whether sharding spreads the load.
pub(crate) fn pipeline_batch(stage: &str, shard: u32) {
    counter!("tributary_pipeline_batches_total", "stage" => stage.to_owned(), "shard" => shard.to_string()).increment(1);
}

pub(crate) fn events_out(stage: &str, n: u64) {
    counter!("tributary_events_sent_total", "stage" => stage.to_owned()).increment(n);
}

/// Bytes of accepted events at a stage: the size of the batches in the node's own encoding,
/// the same for every source and sink so usage is comparable across protocols.
pub(crate) fn bytes_in(stage: &str, n: usize) {
    counter!("tributary_bytes_received_total", "stage" => stage.to_owned()).increment(n as u64);
}

/// Bytes delivered by a stage, as counted by [`bytes_in`].
pub(crate) fn bytes_out(stage: &str, n: usize) {
    counter!("tributary_bytes_sent_total", "stage" => stage.to_owned()).increment(n as u64);
}

/// One scrape of a pull source ended `ok` or with an `error`.
pub(crate) fn source_scrape(source: &str, ok: bool) {
    counter!("tributary_source_scrapes_total", "source" => source.to_owned(), "result" => if ok { "ok" } else { "error" })
        .increment(1);
}

/// An object of an object store source ended `ok`, `skipped` (never readable) or `error` (retried).
pub(crate) fn source_objects(source: &str, result: &'static str) {
    counter!("tributary_source_objects_total", "source" => source.to_owned(), "result" => result)
        .increment(1);
}

/// One request to a pull-less source (HTTP) ended with `code`: the HTTP status class label
/// (`2xx`, `4xx`, `5xx`), a closed set.
pub(crate) fn source_request(source: &str, code: &'static str) {
    counter!("tributary_source_requests_total", "source" => source.to_owned(), "code" => code)
        .increment(1);
}

/// A TCP connection to a source was accepted or refused (the connection limit).
pub(crate) fn source_connection(source: &str, accepted: bool) {
    counter!("tributary_source_connections_total", "source" => source.to_owned(), "result" => if accepted { "accepted" } else { "refused" }).increment(1);
}

/// A followed file was truncated and is read again from its start.
pub(crate) fn source_file_truncated(source: &str) {
    counter!("tributary_source_file_truncations_total", "source" => source.to_owned()).increment(1);
}

/// A file tail checkpoint could not be read or saved.
pub(crate) fn source_checkpoint_error(source: &str) {
    counter!("tributary_source_checkpoint_errors_total", "source" => source.to_owned())
        .increment(1);
}

pub(crate) fn sink_retry(stage: &str) {
    counter!("tributary_sink_retries_total", "stage" => stage.to_owned()).increment(1);
}

pub(crate) fn circuit_rejected(stage: &str) {
    counter!("tributary_sink_circuit_rejections_total", "stage" => stage.to_owned()).increment(1);
}

pub(crate) fn events_recovered(stage: &str, n: u64) {
    counter!("tributary_events_recovered_total", "stage" => stage.to_owned()).increment(n);
}

pub(crate) fn events_dead_lettered(stage: &str, n: u64) {
    counter!("tributary_events_dead_lettered_total", "stage" => stage.to_owned()).increment(n);
}

pub(crate) fn events_dropped(stage: &str, reason: DropReason, n: u64) {
    counter!("tributary_events_dropped_total", "stage" => stage.to_owned(), "reason" => drop_label(reason)).increment(n);
}

pub(crate) fn sink_write_seconds(stage: &str, ok: bool, seconds: f64) {
    histogram!("tributary_sink_write_duration_seconds", "stage" => stage.to_owned(), "result" => if ok { "ok" } else { "error" }).record(seconds);
}

pub(crate) fn sink_circuit_open(stage: &str, open: bool) {
    gauge!("tributary_sink_circuit_open", "stage" => stage.to_owned()).set(if open {
        1.0
    } else {
        0.0
    });
}

pub(crate) fn sink_queued_events(stage: &str, n: u64) {
    gauge!("tributary_sink_queued_events", "stage" => stage.to_owned()).set(n as f64);
}

/// Label value of a supervised child kind (closed set).
fn child_kind_label(kind: tributary_proto::runtime::prv::ChildKind) -> &'static str {
    use tributary_proto::runtime::prv::ChildKind;
    match kind {
        ChildKind::ChildKindUnspecified => "unspecified",
        ChildKind::ChildKindPipeline => "pipeline",
        ChildKind::ChildKindSink => "sink",
        ChildKind::ChildKindRelay => "relay",
        ChildKind::ChildKindJobRunner => "job_runner",
        ChildKind::ChildKindSource => "source",
        ChildKind::ChildKindTicker => "ticker",
    }
}

/// A supervised child was restarted.
pub(crate) fn supervisor_restart(kind: tributary_proto::runtime::prv::ChildKind) {
    counter!("tributary_supervisor_restarts_total", "child_kind" => child_kind_label(kind))
        .increment(1);
}

/// A supervisor gave up on a child (restart limit exceeded).
pub(crate) fn supervisor_gave_up(kind: tributary_proto::runtime::prv::ChildKind) {
    counter!("tributary_supervisor_gave_up_total", "child_kind" => child_kind_label(kind))
        .increment(1);
}
