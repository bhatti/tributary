// SPDX-License-Identifier: AGPL-3.0-or-later

//! Self-observability contract of a running node: every series starts at zero, label values come
//! from closed sets whatever the workload, and a degraded node keeps serving `/live`, `/ready` and
//! `/metrics`. One test, because the metrics recorder is process-wide and the bounds are about the
//! whole scrape.

mod common;

use common::{client, request};
use std::collections::BTreeMap;
use std::time::Duration;
use tributary_kernel::{drop_label, Scrape, DROP_REASONS};
use tributary_runtime::{install_metrics, BatchWriter, Runtime, SinkError, StartOptions};

/// Fails every write with a transient error: a destination that is down.
struct Down;

#[async_trait::async_trait]
impl BatchWriter for Down {
    async fn write(
        &mut self,
        _batch: &tributary_proto::event::v1::EventBatch,
    ) -> Result<(), SinkError> {
        Err(SinkError::Other {
            message: "destination down".into(),
            failure: tributary_kernel::Failure::Transient,
        })
    }
}

async fn get(addr: std::net::SocketAddr, path: &str) -> reqwest::Response {
    reqwest::get(format!("http://{addr}{path}"))
        .await
        .expect("http get")
}

async fn scrape(addr: std::net::SocketAddr) -> Scrape {
    let response = get(addr, "/metrics").await;
    assert_eq!(response.status(), 200);
    Scrape::parse(&response.text().await.expect("body")).expect("valid exposition text")
}

/// Polls `/metrics` until `ready` holds (bounded by the test timeout, never a fixed delay).
async fn until(addr: std::net::SocketAddr, what: &str, ready: impl Fn(&Scrape) -> bool) -> Scrape {
    for _ in 0..20_000 {
        let s = scrape(addr).await;
        if ready(&s) {
            return s;
        }
        tokio::task::yield_now().await;
    }
    panic!("timed out waiting for {what}");
}

/// Series that must exist, at zero, before any event arrives.
fn assert_zero(s: &Scrape, name: &str, filter: &[(&str, &str)]) {
    let found: Vec<_> = s.series(name, filter).collect();
    assert_eq!(found.len(), 1, "{name}{filter:?} must exist once at start");
    assert_eq!(found[0].value, 0.0, "{name}{filter:?} starts at zero");
}

#[tokio::test]
async fn series_start_at_zero_labels_stay_closed_and_a_down_sink_does_not_silence_the_node() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks:
  - {{id: good, file: {{path: "{}"}}}}
  - {{id: down, retry: {{initialBackoff: "0.001s", maxBackoff: "0.005s", maxAttempts: 100}}, circuitBreaker: {{failureThreshold: 2, openFor: "600s"}}, file: {{path: "/dev/null"}}}}
pipelines: [{{id: main, outputs: [{{sink: good}}, {{sink: down}}]}}]
routes: [{{source: in, pipeline: main, filter: ".severity_number >= 9"}}]
telemetry: {{metricsListen: "127.0.0.1:0"}}
"#,
        out.display()
    ))
    .unwrap();
    let writers: std::collections::HashMap<String, Box<dyn BatchWriter>> =
        [("down".to_owned(), Box::new(Down) as Box<dyn BatchWriter>)].into();
    let node = Runtime::start_with_sinks(cfg, StartOptions::new("observability", m), writers)
        .await
        .unwrap();
    let metrics = node.metrics_addr().unwrap();

    // Zero emission: a rate over the first interval is exact.
    let start = scrape(metrics).await;
    for stage in ["source:in", "pipeline:main", "sink:good", "sink:down"] {
        for name in [
            "tributary_events_received_total",
            "tributary_events_sent_total",
            "tributary_events_dead_lettered_total",
        ] {
            assert_zero(&start, name, &[("stage", stage)]);
        }
        for reason in DROP_REASONS {
            assert_zero(
                &start,
                "tributary_events_dropped_total",
                &[("stage", stage), ("reason", drop_label(reason))],
            );
        }
    }
    for reason in ["busy", "shutting_down"] {
        assert_zero(
            &start,
            "tributary_source_rejected_total",
            &[("source", "in"), ("reason", reason)],
        );
    }

    // A mixed workload: filtered events, a healthy sink and a sink that is down.
    let mut c = client(node.source_addr("in").unwrap()).await;
    for _ in 0..10 {
        c.export(request(30, "svc")).await.unwrap();
    }
    // Degraded: the circuit of the down sink is open, and the node still answers everything.
    let degraded = until(metrics, "the down sink's circuit to open", |s| {
        s.sum("tributary_sink_circuit_open", &[("stage", "sink:down")]) == 1.0
            && s.sum("tributary_events_sent_total", &[("stage", "sink:good")]) == 200.0
    })
    .await;
    assert_eq!(get(metrics, "/live").await.status(), 200);
    assert_eq!(get(metrics, "/ready").await.status(), 200);
    // Metrics keep reporting: more traffic still moves the healthy sink's counters.
    c.export(request(30, "svc")).await.unwrap();
    let later = until(metrics, "the healthy sink to keep delivering", |s| {
        s.sum("tributary_events_sent_total", &[("stage", "sink:good")]) == 220.0
    })
    .await;
    assert!(later.sum("tributary_sink_queued_events", &[("stage", "sink:down")]) > 0.0);
    assert!(degraded.has("tributary_sink_queue_age_seconds"));
    assert!(
        later.sum(
            "tributary_stage_process_duration_seconds_count",
            &[("stage", "pipeline:main")]
        ) >= 1.0
    );
    // The timer-lag sampler reports while the node runs.
    until(metrics, "the poll delay to be sampled", |s| {
        s.sum("tributary_runtime_poll_delay_seconds_count", &[]) >= 1.0
    })
    .await;

    // Cardinality: every label name is from the known vocabulary, no value is an identifier, and
    // the distinct values of a label per metric stay under its bound. The bounds follow the
    // closed sets: stages of this config (4 plus the node), drop reasons, small enums.
    let vocabulary: BTreeMap<&str, usize> = BTreeMap::from([
        ("stage", 5),
        ("source", 1),
        ("reason", DROP_REASONS.len()),
        ("result", 8),
        ("le", 16),
        ("shard", 1),
        ("version", 1),
        ("code", 8),
        ("outcome", 8),
        ("status", 8),
        ("kind", 8),
        ("method", 64),
        ("protocol", 2),
        ("bucket", 8),
    ]);
    let mut seen: BTreeMap<(String, String), std::collections::BTreeSet<String>> = BTreeMap::new();
    for sample in later
        .samples()
        .iter()
        .filter(|s| s.name.starts_with("tributary_"))
    {
        for (label, value) in &sample.labels {
            let looks_like_an_id = value.len() == 26
                && value
                    .chars()
                    .all(|c| c.is_ascii_digit() || c.is_ascii_uppercase());
            assert!(
                !looks_like_an_id,
                "{}{{{label}={value}}} is an identifier used as a label value",
                sample.name
            );
            assert!(
                vocabulary.contains_key(label.as_str()),
                "{} uses label '{label}', which is not in the closed vocabulary",
                sample.name
            );
            seen.entry((sample.name.clone(), label.clone()))
                .or_default()
                .insert(value.clone());
        }
    }
    for ((name, label), values) in &seen {
        let bound = vocabulary[label.as_str()];
        assert!(
            values.len() <= bound,
            "{name}: label '{label}' has {} values {values:?}, bound {bound}",
            values.len()
        );
    }

    // The platform's own series share the registry; we do not own their names, but their labels
    // must not grow with the workload either.
    for (name, label, values) in platform_labels(&later) {
        assert!(
            values.len() <= PLATFORM_LABEL_BOUND,
            "{name}: label '{label}' has {} values {values:?}",
            values.len()
        );
    }

    // The sink that is down cannot drain; stop with a short budget and accept its timeout.
    match node.shutdown(Duration::from_millis(500)).await {
        Ok(()) | Err(tributary_runtime::RuntimeError::DrainTimeout { .. }) => {}
        Err(e) => panic!("shutdown: {e}"),
    }
    assert_eq!(lines(&out), 220);
}

/// A full data path refuses the source with RESOURCE_EXHAUSTED and counts the refusal by reason.
#[tokio::test]
async fn a_full_data_path_refuses_the_source_and_counts_the_reason() {
    let m = install_metrics();
    let cfg = tributary_config::load_yaml(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks:
  - {id: down, retry: {initialBackoff: "0.001s", maxBackoff: "0.005s", maxAttempts: 100}, circuitBreaker: {failureThreshold: 2, openFor: "600s"}, file: {path: "/dev/null"}}
pipelines: [{id: main, outputs: [{sink: down}]}]
routes: [{source: in, pipeline: main}]
telemetry: {metricsListen: "127.0.0.1:0"}
"#,
    )
    .unwrap();
    let writers: std::collections::HashMap<String, Box<dyn BatchWriter>> =
        [("down".to_owned(), Box::new(Down) as Box<dyn BatchWriter>)].into();
    let mut opts = StartOptions::new("observability-busy", m);
    opts.max_in_flight_batches = 1;
    opts.accept_wait = Duration::from_millis(20);
    let node = Runtime::start_with_sinks(cfg, opts, writers).await.unwrap();
    let metrics = node.metrics_addr().unwrap();
    let mut c = client(node.source_addr("in").unwrap()).await;

    // The destination never accepts, so the queue and the in-flight window fill and a request
    // is refused; the bound is the loop length, not a delay.
    let mut refused = None;
    for _ in 0..10_000 {
        if let Err(status) = c.export(request(30, "svc")).await {
            refused = Some(status);
            break;
        }
    }
    let status = refused.expect("a bounded data path must refuse at some point");
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    let s = scrape(metrics).await;
    assert!(
        s.sum(
            "tributary_source_rejected_total",
            &[("source", "in"), ("reason", "busy")]
        ) >= 1.0
    );
    assert_eq!(
        s.sum(
            "tributary_source_rejected_total",
            &[("source", "in"), ("reason", "shutting_down")]
        ),
        0.0
    );
    match node.shutdown(Duration::from_millis(500)).await {
        Ok(()) | Err(tributary_runtime::RuntimeError::DrainTimeout { .. }) => {}
        Err(e) => panic!("shutdown: {e}"),
    }
}

/// Fleet and usage series are zero-emitted by the code that owns them, in closed label sets: a
/// leader and an agent that have done nothing show every refusal code, task kind, outcome and
/// usage reject reason at 0, and a workload (an agent that syncs, one that is refused) creates no
/// series that was not already there. One scrape comparison covers every family at once.
#[tokio::test]
async fn fleet_and_usage_series_start_at_zero_and_a_workload_creates_no_new_series() {
    use object_store::memory::InMemory;
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use tributary_controlplane::Store;
    use tributary_runtime::{AgentOptions, ControlOptions, FleetAgent, Platform};

    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let store = Store::new(Arc::new(InMemory::new()), "tenants/tributary");
    let port = common::free_port();
    let leader = Runtime::start(
        tributary_config::load_yaml("capabilities: [CAPABILITY_CONTROL]").unwrap(),
        StartOptions::new("fleet_obs_leader", m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
            .with_control(ControlOptions {
                store: store.clone(),
                grant_ttl: Duration::from_secs(30),
                heartbeat: Duration::from_secs(10),
                max_heartbeat: Duration::from_secs(120),
                shed_utilization: 0.0,
                usage_reports_per_minute: 0,
                usage_burst: 0,
            }),
    )
    .await
    .unwrap();
    let edge = Runtime::start(
        tributary_config::load_yaml(&format!(
            "capabilities: [CAPABILITY_DATA]\ncluster: {{peers: [{{nodeId: leader_obs, address: \"http://127.0.0.1:{port}\"}}]}}"
        ))
        .unwrap(),
        StartOptions::new("fleet_obs_edge", m.clone()),
    )
    .await
    .unwrap();
    let options = |state: &str, token: String| AgentOptions {
        leader: "leader_obs".into(),
        state_dir: dir.path().join(state),
        ask_timeout: Duration::from_secs(5),
        drain_budget: Duration::from_secs(5),
        enroll_token: Some(token),
        capabilities: vec![tributary_proto::config::v1::Capability::CapabilityData],
        software_key: None,
        usage_window_seconds: 0,
    };
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let good = tributary_controlplane::identity::create_token(
        &store,
        [("role".to_string(), "edge".to_string())].into(),
        now_ms,
        3_600_000,
        0,
    )
    .await
    .unwrap();
    let mut synced = FleetAgent::new(&edge, options("synced", good), String::new())
        .await
        .unwrap();
    let mut refused = FleetAgent::new(
        &edge,
        options("refused", "not-a-token".into()),
        String::new(),
    )
    .await
    .unwrap();

    // Before any request: every series of the closed sets exists, at zero.
    let start = Scrape::parse(&m.render()).expect("valid exposition text");
    for code in [
        "NotGranted",
        "Invalid",
        "Unavailable",
        "Unauthenticated",
        "Throttled",
        "TooLarge",
    ] {
        assert_zero(&start, "tributary_fleet_refused_total", &[("code", code)]);
    }
    for outcome in [
        "TaskOutcomeAccepted",
        "TaskOutcomeCompleted",
        "TaskOutcomeFailed",
        "TaskOutcomeExpired",
        "TaskOutcomeDuplicate",
    ] {
        assert_zero(
            &start,
            "tributary_fleet_task_results_total",
            &[("outcome", outcome)],
        );
    }
    for kind in [
        "TaskKindConfigUpdate",
        "TaskKindRestart",
        "TaskKindDrain",
        "TaskKindSoftwareUpdate",
        "TaskKindCollectDiagnostics",
    ] {
        for result in ["completed", "failed"] {
            assert_zero(
                &start,
                "tributary_fleet_tasks_total",
                &[("kind", kind), ("result", result)],
            );
        }
    }
    for result in [
        "ok",
        "unreachable",
        "refused",
        "throttled",
        "not_enrolled",
        "error",
    ] {
        assert_zero(
            &start,
            "tributary_fleet_heartbeats_total",
            &[("result", result)],
        );
    }
    for status in [
        "ApplyStatusApplied",
        "ApplyStatusRejected",
        "ApplyStatusRolledBack",
    ] {
        assert_zero(
            &start,
            "tributary_fleet_config_apply_total",
            &[("status", status)],
        );
    }
    for result in ["staged", "refused"] {
        assert_zero(
            &start,
            "tributary_fleet_software_updates_total",
            &[("result", result)],
        );
    }
    for name in [
        "tributary_fleet_cache_rejected_total",
        "tributary_fleet_cache_write_errors_total",
        "tributary_usage_windows_stored_total",
        "tributary_usage_windows_duplicate_total",
        "tributary_usage_clock_skew_total",
    ] {
        assert_zero(&start, name, &[]);
    }
    for reason in [
        "UsageRejectReasonTenantMismatch",
        "UsageRejectReasonMisaligned",
        "UsageRejectReasonOutOfRange",
    ] {
        assert_zero(
            &start,
            "tributary_usage_windows_rejected_total",
            &[("reason", reason)],
        );
    }
    for bucket in ["on_time", "under_1h", "under_1d", "over_1d"] {
        assert_zero(
            &start,
            "tributary_usage_windows_late_total",
            &[("bucket", bucket)],
        );
    }

    // A workload: one agent enrolls and syncs, another is turned away.
    synced.step(&edge).await.unwrap();
    assert!(refused.step(&edge).await.is_err());
    let later = Scrape::parse(&m.render()).expect("valid exposition text");
    assert_eq!(
        later.sum("tributary_fleet_heartbeats_total", &[("result", "ok")]),
        1.0
    );
    assert_eq!(
        later.sum(
            "tributary_fleet_refused_total",
            &[("code", "Unauthenticated")]
        ) + later.sum("tributary_fleet_refused_total", &[("code", "Invalid")]),
        1.0,
        "the turned-away agent is counted under one refusal code"
    );

    // No counter of these families appears that was not there at the start (gauges such as the
    // heartbeat interval have no value before the first heartbeat, so they are not zero-emitted).
    let identity = |s: &Scrape| -> BTreeSet<String> {
        s.samples()
            .iter()
            .filter(|x| {
                x.name.ends_with("_total")
                    && (x.name.starts_with("tributary_fleet_")
                        || x.name.starts_with("tributary_usage_"))
            })
            .map(|x| format!("{}{:?}", x.name, x.labels))
            .collect()
    };
    let before = identity(&start);
    let appeared: Vec<_> = identity(&later).difference(&before).cloned().collect();
    assert!(
        appeared.is_empty(),
        "series created by the workload, not at zero before it: {appeared:?}"
    );

    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
}

fn lines(path: &std::path::Path) -> usize {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .count()
}

/// Distinct values of every label of the platform's (non-`tributary_`) series.
fn platform_labels(s: &Scrape) -> Vec<(String, String, std::collections::BTreeSet<String>)> {
    let mut seen: BTreeMap<(String, String), std::collections::BTreeSet<String>> = BTreeMap::new();
    for sample in s
        .samples()
        .iter()
        .filter(|s| !s.name.starts_with("tributary_"))
    {
        for (label, value) in &sample.labels {
            seen.entry((sample.name.clone(), label.clone()))
                .or_default()
                .insert(value.clone());
        }
    }
    seen.into_iter().map(|((n, l), v)| (n, l, v)).collect()
}

/// Generous: the platform has a handful of message and actor kinds in this config.
const PLATFORM_LABEL_BOUND: usize = 32;
