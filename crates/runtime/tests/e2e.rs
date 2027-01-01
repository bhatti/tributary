// SPDX-License-Identifier: AGPL-3.0-or-later

//! End-to-end data path tests: real OTLP gRPC in, real files out, real metrics scrape. Fleet
//! sync is in `fleet.rs`, connectors (HTTP, syslog, tail, scrape, sinks) in `connectors.rs`.

mod common;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use std::time::Duration;
use tributary_runtime::{install_metrics, MetricsHandle, Platform, Runtime, StartOptions};

use common::*;

/// Standard OTLP exporters compress with gzip by default and zstd on request; the receiver must
/// take both, and every event arrives exactly once.
#[tokio::test]
async fn the_otlp_receiver_accepts_gzip_and_zstd_requests() {
    use tonic::codec::CompressionEncoding;
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&config("z", out.to_str().unwrap())).unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-z", m.clone()))
        .await
        .unwrap();
    let addr = node.source_addr("in_z").unwrap();
    for encoding in [CompressionEncoding::Gzip, CompressionEncoding::Zstd] {
        let mut c = client(addr).await.send_compressed(encoding);
        c.export(request(3, "checkout")).await.unwrap();
    }
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    // 2 requests of 3 events (severities 5, 9, 17): the debug one is filtered.
    assert_eq!(lines(&out).len(), 4);
}

/// The sink's `compression` setting is what goes on the wire: a receiver that records the
/// `grpc-encoding` of each request sees gzip, then zstd, and uncompressed when nothing is set.
#[tokio::test]
async fn the_otlp_sink_compresses_exports_as_configured() {
    use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
        LogsService, LogsServiceServer,
    };
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
    use std::sync::{Arc, Mutex};
    use tonic::codec::CompressionEncoding;

    struct Recorder(Arc<Mutex<Vec<String>>>);
    #[async_trait::async_trait]
    impl LogsService for Recorder {
        async fn export(
            &self,
            request: tonic::Request<ExportLogsServiceRequest>,
        ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
            let encoding = request
                .metadata()
                .get("grpc-encoding")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("identity")
                .to_owned();
            self.0.lock().unwrap().push(encoding);
            Ok(tonic::Response::new(ExportLogsServiceResponse::default()))
        }
    }

    for (setting, want) in [
        ("COMPRESSION_GZIP", "gzip"),
        ("COMPRESSION_ZSTD", "zstd"),
        ("COMPRESSION_NONE", "identity"),
    ] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(
                    LogsServiceServer::new(Recorder(seen.clone()))
                        .accept_compressed(CompressionEncoding::Gzip)
                        .accept_compressed(CompressionEncoding::Zstd),
                )
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let m = install_metrics();
        let cfg = tributary_config::load_yaml(&format!(
            r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out, otlpGrpc: {{endpoint: "http://{addr}", compression: {setting}}}}}]
pipelines: [{{id: main, outputs: [{{sink: out}}]}}]
routes: [{{source: in, pipeline: main}}]
"#
        ))
        .unwrap();
        let node = Runtime::start(cfg, StartOptions::new(format!("e2e-oc-{want}"), m))
            .await
            .unwrap();
        client(node.source_addr("in").unwrap())
            .await
            .export(request(3, "checkout"))
            .await
            .unwrap();
        node.shutdown(Duration::from_secs(10)).await.unwrap();
        server.abort();
        assert_eq!(*seen.lock().unwrap(), vec![want.to_owned()], "{setting}");
    }
}

/// A pipeline with `shards: 4` delivers exactly the events a single copy does, and every copy
/// takes work. Oracle: the same requests through `shards: 1`.
#[tokio::test]
async fn a_sharded_pipeline_delivers_what_one_copy_does_and_every_shard_works() {
    let m = install_metrics();
    let mut delivered = Vec::new();
    for shards in [1u32, 4] {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.ndjson");
        let id = format!("sh{shards}");
        let yaml = config(&id, out.to_str().unwrap()).replace(
            &format!("- id: main_{id}\n"),
            &format!("- id: main_{id}\n    shards: {shards}\n"),
        );
        let node = Runtime::start(
            tributary_config::load_yaml(&yaml).unwrap(),
            StartOptions::new(format!("e2e-{id}"), m.clone()),
        )
        .await
        .unwrap();
        let mut c = client(node.source_addr(&format!("in_{id}")).unwrap()).await;
        for _ in 0..8 {
            c.export(request(30, "checkout")).await.unwrap();
        }
        node.shutdown(Duration::from_secs(10)).await.unwrap();
        let mut bodies: Vec<String> = lines(&out)
            .iter()
            .map(|e| e["body"].as_str().unwrap().to_owned())
            .collect();
        bodies.sort();
        // 8 requests of 30 events; the route keeps severity >= 9 (20 of each 30).
        assert_eq!(bodies.len(), 160, "{shards} shards");
        delivered.push(bodies);
        for shard in 0..shards {
            let taken = metric(
                &m,
                "tributary_pipeline_batches_total",
                &[
                    &format!("pipeline:main_{id}"),
                    &format!("shard=\"{shard}\""),
                ],
            );
            // Round-robin over 8 requests: 8 for one shard, 2 each for four.
            assert_eq!(taken, 8 / u64::from(shards), "shard {shard} of {shards}");
        }
    }
    assert_eq!(delivered[0], delivered[1], "the same events arrive");
}

#[tokio::test]
async fn filter_rename_and_write_with_exact_accounting() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&config("a", out.to_str().unwrap())).unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-a", m.clone()))
        .await
        .unwrap();

    let mut c = client(node.source_addr("in_a").unwrap()).await;
    c.export(request(300, "checkout")).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();

    let got = lines(&out);
    // 300 events cycle severities 5, 9, 17: the 100 debug events are filtered by the route.
    assert_eq!(got.len(), 200);
    assert!(got
        .iter()
        .all(|e| e["severity_number"].as_i64().unwrap() >= 9));
    assert!(got.iter().all(|e| e["attributes"]["env"] == "prod"
        && e["attributes"]["service"] == "api"
        && e["attributes"].get("svc").is_none()));
    assert!(got
        .iter()
        .all(|e| e["resource"]["service.name"] == "checkout"));

    // in = out + dropped at every stage
    let src = "source:in_a";
    assert_eq!(metric(&m, "tributary_events_received_total", &[src]), 300);
    assert_eq!(metric(&m, "tributary_events_sent_total", &[src]), 200);
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &[src, "reason=\"filtered\""]
        ),
        100
    );
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["sink:out_a"]),
        200
    );
    assert_eq!(
        metric(&m, "tributary_events_sent_total", &["sink:out_a"]),
        200
    );
}

/// Rule 22: self-metrics follow Prometheus/OpenMetrics conventions and cover rate, errors and duration.
#[tokio::test]
async fn self_metrics_follow_prometheus_conventions() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&config("conv", out.to_str().unwrap())).unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-conv", m.clone()))
        .await
        .unwrap();
    let mut c = client(node.source_addr("in_conv").unwrap()).await;
    c.export(request(30, "checkout")).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();

    let text = m.render();
    for line in text.lines().filter(|l| l.starts_with("# TYPE tributary_")) {
        let parts: Vec<&str> = line.split_whitespace().collect();
        let (name, kind) = (parts[2], parts[3]);
        match kind {
            "counter" => assert!(
                name.ends_with("_total"),
                "counter {name} must end in _total"
            ),
            "histogram" => assert!(
                name.ends_with("_seconds"),
                "histogram {name} must carry its unit"
            ),
            "gauge" => assert!(
                !name.ends_with("_total"),
                "gauge {name} must not end in _total"
            ),
            other => panic!("unexpected metric type {other} for {name}"),
        }
    }
    assert!(text.contains("tributary_build_info{version="), "{text}");
    assert!(
        text.contains(
            "tributary_sink_write_duration_seconds_bucket{stage=\"sink:out_conv\",result=\"ok\""
        ),
        "sink write duration histogram missing"
    );
    assert!(
        text.contains("tributary_sink_circuit_open{stage=\"sink:out_conv\"} 0"),
        "circuit gauge missing"
    );
    // After a clean drain nothing is left queued.
    assert!(
        text.contains("tributary_sink_queued_events{stage=\"sink:out_conv\"} 0"),
        "queue depth gauge missing"
    );
}

#[tokio::test]
async fn two_nodes_chained_over_otlp() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("b.ndjson");
    let b_cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_b, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_b, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_b, outputs: [{{sink: out_b}}]}}]
routes: [{{source: in_b, pipeline: pass_b}}]
"#,
        out.display()
    ))
    .unwrap();
    let b = Runtime::start(b_cfg, StartOptions::new("e2e-b", m.clone()))
        .await
        .unwrap();
    let b_addr = b.source_addr("in_b").unwrap();

    let a_cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_c, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: to_b, otlpGrpc: {{endpoint: "http://{b_addr}"}}}}]
pipelines: [{{id: tag_c, outputs: [{{sink: to_b}}], transforms: [{{vrl: {{source: '.attributes.hop = "a"'}}}}]}}]
routes: [{{source: in_c, pipeline: tag_c}}]
"#
    ))
    .unwrap();
    let a = Runtime::start(a_cfg, StartOptions::new("e2e-c", m.clone()))
        .await
        .unwrap();
    client(a.source_addr("in_c").unwrap())
        .await
        .export(request(60, "svc"))
        .await
        .unwrap();

    a.shutdown(Duration::from_secs(10)).await.unwrap();
    b.shutdown(Duration::from_secs(10)).await.unwrap();
    let got = lines(&out);
    assert_eq!(got.len(), 60);
    assert!(got.iter().all(|e| e["attributes"]["hop"] == "a"));
}

#[tokio::test]
async fn drain_loses_nothing_that_was_accepted() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("d.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_d, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_d, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_d, outputs: [{{sink: out_d}}]}}]
routes: [{{source: in_d, pipeline: pass_d}}]
"#,
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-d", m.clone()))
        .await
        .unwrap();
    let mut c = client(node.source_addr("in_d").unwrap()).await;
    let mut accepted = 0;
    for _ in 0..50 {
        c.export(request(100, "svc")).await.unwrap();
        accepted += 100;
    }
    // Shut down immediately: events still queued must be written before the node stops.
    node.shutdown(Duration::from_secs(20)).await.unwrap();
    assert_eq!(lines(&out).len(), accepted);
}

#[tokio::test]
async fn health_endpoints_tell_the_truth() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let cfg =
        tributary_config::load_yaml(&config("h", dir.path().join("h.ndjson").to_str().unwrap()))
            .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-h", m))
        .await
        .unwrap();
    let addr = node.metrics_addr().unwrap();
    let get = |path: &'static str| async move {
        reqwest::get(format!("http://{addr}{path}"))
            .await
            .expect("http get")
    };
    assert_eq!(get("/live").await.status(), 200);
    assert_eq!(get("/ready").await.status(), 200);
    let scrape = get("/metrics").await;
    assert_eq!(scrape.status(), 200);
    node.shutdown(Duration::from_secs(5)).await.unwrap();
}

/// A writer that blocks until a gate opens, then records what it was given.
struct Gated {
    gate: std::sync::Arc<tokio::sync::Semaphore>,
    seen: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

#[async_trait::async_trait]
impl tributary_runtime::BatchWriter for Gated {
    async fn write(
        &mut self,
        batch: &tributary_proto::event::v1::EventBatch,
    ) -> Result<(), tributary_runtime::SinkError> {
        // Holding a permit per batch = the sink is slow until the test releases permits.
        self.gate.acquire().await.expect("gate open").forget();
        self.seen.fetch_add(
            batch.events.len() as u64,
            std::sync::atomic::Ordering::SeqCst,
        );
        Ok(())
    }
}

fn gated_node_config(id: &str) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_{id}, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_{id}, file: {{path: "/dev/null"}}}}]
pipelines: [{{id: pass_{id}, outputs: [{{sink: out_{id}}}]}}]
routes: [{{source: in_{id}, pipeline: pass_{id}}}]
"#
    ))
    .unwrap()
}

#[tokio::test]
async fn shutdown_waits_for_a_slow_sink_and_refuses_new_data_meanwhile() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    let m = install_metrics();
    let (gate, seen) = (
        Arc::new(tokio::sync::Semaphore::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_g1".to_owned(),
        Box::new(Gated {
            gate: gate.clone(),
            seen: seen.clone(),
        }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(
        gated_node_config("g1"),
        StartOptions::new("e2e-g1", m),
        writers,
    )
    .await
    .unwrap();
    let mut c = client(node.source_addr("in_g1").unwrap()).await;
    for _ in 0..5 {
        c.export(request(20, "svc")).await.unwrap(); // accepted: 100 events now sit behind a closed gate
    }
    assert_eq!(seen.load(Ordering::SeqCst), 0);

    let stopping = tokio::spawn(node.shutdown(Duration::from_secs(30)));
    // Wait on a condition, not a sleep: the node refuses new data once it is draining.
    loop {
        match c.export(request(1, "svc")).await {
            Err(status) => {
                assert_eq!(status.code(), tonic::Code::Unavailable);
                break;
            }
            Ok(_) => tokio::task::yield_now().await,
        }
    }
    assert!(
        !stopping.is_finished(),
        "shutdown must wait for the slow sink"
    );
    gate.add_permits(1000);
    stopping.await.unwrap().unwrap();
    assert!(
        seen.load(Ordering::SeqCst) >= 100,
        "every accepted event reached the sink, saw {}",
        seen.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn drain_budget_exceeded_counts_the_remainder_as_dropped_and_says_so() {
    use std::sync::Arc;
    let m = install_metrics();
    let gate = Arc::new(tokio::sync::Semaphore::new(0)); // never opens
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_g2".to_owned(),
        Box::new(Gated {
            gate,
            seen: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(
        gated_node_config("g2"),
        StartOptions::new("e2e-g2", m.clone()),
        writers,
    )
    .await
    .unwrap();
    client(node.source_addr("in_g2").unwrap())
        .await
        .export(request(40, "svc"))
        .await
        .unwrap();
    let before = metric(
        &m,
        "tributary_events_dropped_total",
        &["stage=\"node\"", "reason=\"shutdown\""],
    );
    match node.shutdown(Duration::from_millis(300)).await {
        Err(tributary_runtime::RuntimeError::DrainTimeout { remaining }) => {
            assert_eq!(remaining, 40);
            assert_eq!(
                metric(
                    &m,
                    "tributary_events_dropped_total",
                    &["stage=\"node\"", "reason=\"shutdown\""]
                ),
                before + 40
            );
        }
        other => panic!("expected DrainTimeout, got {other:?}"),
    }
}

/// Golden test: a stored OTLP JSON request goes through a real node; the output file must match
/// `tests/golden/expected.ndjson` byte for byte. Regenerate with `UPDATE_GOLDEN=1` and review the diff.
#[tokio::test]
async fn golden_otlp_json_in_expected_ndjson_out() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("golden.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_gold, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_gold, file: {{path: "{}"}}}}]
pipelines:
  - id: main_gold
    outputs: [{{sink: out_gold}}]
    transforms:
      - vrl: {{source: '.attributes.env = "prod"'}}
      - vrl: {{source: '.attributes.service = del(.attributes.svc)'}}
routes: [{{source: in_gold, pipeline: main_gold, filter: '.severity_number >= 9'}}]
"#,
        out.display()
    ))
    .unwrap();
    let golden = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden");
    let input: ExportLogsServiceRequest =
        serde_json::from_str(&std::fs::read_to_string(golden.join("input.otlp.json")).unwrap())
            .unwrap();

    let node = Runtime::start(cfg, StartOptions::new("e2e-gold", m))
        .await
        .unwrap();
    client(node.source_addr("in_gold").unwrap())
        .await
        .export(input)
        .await
        .unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();

    let got = std::fs::read_to_string(&out).unwrap();
    let expected_path = golden.join("expected.ndjson");
    if std::env::var("UPDATE_GOLDEN").is_ok() {
        std::fs::write(&expected_path, &got).unwrap();
    }
    let expected = std::fs::read_to_string(&expected_path)
        .expect("expected.ndjson (run with UPDATE_GOLDEN=1 once and review it)");
    assert_eq!(got, expected);
}

fn retry_config(id: &str, dead_letter: Option<&std::path::Path>) -> tributary_config::NodeConfig {
    let dl = dead_letter
        .map(|p| format!("deadLetterPath: \"{}\",", p.display()))
        .unwrap_or_default();
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_{id}, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_{id}, {dl} retry: {{initialBackoff: "0.001s", maxBackoff: "0.005s", maxAttempts: 4}}, file: {{path: "/dev/null"}}}}]
pipelines: [{{id: pass_{id}, outputs: [{{sink: out_{id}}}]}}]
routes: [{{source: in_{id}, pipeline: pass_{id}}}]
"#
    ))
    .unwrap()
}

async fn run_flaky(
    id: &str,
    fail_first: u64,
    failure: tributary_kernel::Failure,
    dead_letter: Option<&std::path::Path>,
) -> (u64, u64, MetricsHandle) {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    use std::sync::Arc;
    let m = install_metrics();
    let (calls, delivered) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let writer = Flaky {
        fail_first,
        failure,
        calls: calls.clone(),
        delivered: delivered.clone(),
    };
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        format!("out_{id}"),
        Box::new(writer) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(
        retry_config(id, dead_letter),
        StartOptions::new(format!("e2e-{id}"), m.clone()),
        writers,
    )
    .await
    .unwrap();
    client(node.source_addr(&format!("in_{id}")).unwrap())
        .await
        .export(request(30, "svc"))
        .await
        .unwrap();
    node.shutdown(Duration::from_secs(20)).await.unwrap();
    (calls.load(SeqCst), delivered.load(SeqCst), m)
}

#[tokio::test]
async fn transient_failures_are_retried_until_delivered() {
    let (calls, delivered, m) =
        run_flaky("r1", 3, tributary_kernel::Failure::Transient, None).await;
    assert_eq!(
        (calls, delivered),
        (4, 30),
        "three failures, then the fourth call delivers every event once"
    );
    assert_eq!(
        metric(&m, "tributary_sink_retries_total", &["sink:out_r1"]),
        3
    );
    assert_eq!(
        metric(&m, "tributary_events_sent_total", &["sink:out_r1"]),
        30
    );
}

#[tokio::test]
async fn exhausted_retries_with_a_dead_letter_path_keep_every_event_and_say_why() {
    let dir = tempfile::tempdir().unwrap();
    let dlq = dir.path().join("dead.ndjson");
    let (calls, delivered, m) = run_flaky(
        "r2",
        u64::MAX,
        tributary_kernel::Failure::Transient,
        Some(&dlq),
    )
    .await;
    assert_eq!(
        (calls, delivered),
        (4, 0),
        "max_attempts = 4 tries, nothing delivered"
    );
    let rows = lines(&dlq);
    assert_eq!(rows.len(), 30);
    assert!(rows.iter().all(|r| r["attempts"] == 4
        && r["reason"]
            .as_str()
            .unwrap()
            .contains("receiver unavailable")));
    assert_eq!(
        metric(&m, "tributary_events_dead_lettered_total", &["sink:out_r2"]),
        30
    );
    assert_eq!(
        metric(&m, "tributary_events_dropped_total", &["sink:out_r2"]),
        0
    );
}

#[tokio::test]
async fn permanent_failure_is_not_retried_and_without_a_dead_letter_path_is_counted_as_dropped() {
    let (calls, delivered, m) =
        run_flaky("r3", u64::MAX, tributary_kernel::Failure::Permanent, None).await;
    assert_eq!(
        (calls, delivered),
        (1, 0),
        "a permanent failure is tried once"
    );
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &["sink:out_r3", "reason=\"sink_failed\""]
        ),
        30
    );
    assert_eq!(
        metric(&m, "tributary_sink_retries_total", &["sink:out_r3"]),
        0
    );
}

#[tokio::test]
async fn real_otlp_sink_to_a_dead_receiver_retries_then_dead_letters() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let dlq = dir.path().join("dead.ndjson");
    // Reserve a port, then close it, so nothing is listening there.
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_r4, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_r4, deadLetterPath: "{}", retry: {{initialBackoff: "0.001s", maxBackoff: "0.005s", maxAttempts: 3}}, otlpGrpc: {{endpoint: "http://{closed}"}}}}]
pipelines: [{{id: pass_r4, outputs: [{{sink: out_r4}}]}}]
routes: [{{source: in_r4, pipeline: pass_r4}}]
"#,
        dlq.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-r4", m.clone()))
        .await
        .unwrap();
    client(node.source_addr("in_r4").unwrap())
        .await
        .export(request(12, "svc"))
        .await
        .unwrap();
    node.shutdown(Duration::from_secs(20)).await.unwrap();
    assert_eq!(lines(&dlq).len(), 12);
    assert_eq!(
        metric(&m, "tributary_sink_retries_total", &["sink:out_r4"]),
        2
    );
    assert_eq!(
        metric(&m, "tributary_events_dead_lettered_total", &["sink:out_r4"]),
        12
    );
}

fn queue_config(
    id: &str,
    queue: &std::path::Path,
    max_attempts: u32,
) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_{id}, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_{id}, queuePath: "{}", retry: {{initialBackoff: "0.001s", maxBackoff: "0.005s", maxAttempts: {max_attempts}}}, file: {{path: "/dev/null"}}}}]
pipelines: [{{id: pass_{id}, outputs: [{{sink: out_{id}}}]}}]
routes: [{{source: in_{id}, pipeline: pass_{id}}}]
"#,
        queue.display()
    ))
    .unwrap()
}

/// The durable queue is the guarantee: a node whose sink is down accepts data, stops cleanly
/// with the batches on disk, and a restarted node delivers every one of them.
#[tokio::test]
async fn durable_queue_survives_a_restart_and_delivers_everything_once_the_sink_recovers() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    use std::sync::Arc;
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let queue = dir.path().join("q.db");

    // Run 1: the sink always fails (transient), the retry budget is huge, so nothing is lost or given up.
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_q1".to_owned(),
        Box::new(Flaky {
            fail_first: u64::MAX,
            failure: tributary_kernel::Failure::Transient,
            calls: Arc::new(AtomicU64::new(0)),
            delivered: Arc::new(AtomicU64::new(0)),
        }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(
        queue_config("q1", &queue, 100),
        StartOptions::new("e2e-q1", m.clone()),
        writers,
    )
    .await
    .unwrap();
    client(node.source_addr("in_q1").unwrap())
        .await
        .export(request(30, "svc"))
        .await
        .unwrap();
    // The queue is durable, so a short budget is enough: shutdown must not report loss.
    node.shutdown(Duration::from_millis(500)).await.unwrap();
    assert_eq!(
        metric(&m, "tributary_events_dropped_total", &["sink:out_q1"]),
        0
    );

    // Run 2: same queue file, healthy sink.
    let delivered = Arc::new(AtomicU64::new(0));
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_q1".to_owned(),
        Box::new(Flaky {
            fail_first: 0,
            failure: tributary_kernel::Failure::Transient,
            calls: Arc::new(AtomicU64::new(0)),
            delivered: delivered.clone(),
        }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(
        queue_config("q1", &queue, 100),
        StartOptions::new("e2e-q1b", m.clone()),
        writers,
    )
    .await
    .unwrap();
    // Wait on the condition, not on time: the sink counter reaches 30.
    while delivered.load(SeqCst) < 30 {
        tokio::task::yield_now().await;
    }
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        delivered.load(SeqCst),
        30,
        "every event of the first run is delivered exactly once"
    );
    assert_eq!(
        metric(&m, "tributary_events_recovered_total", &["sink:out_q1"]),
        30
    );
}

#[tokio::test]
async fn durable_queue_exhausted_retries_still_dead_letter_with_the_reason() {
    let dir = tempfile::tempdir().unwrap();
    let dlq = dir.path().join("dead.ndjson");
    let queue = dir.path().join("q.db");
    let m = install_metrics();
    let mut cfg = queue_config("q2", &queue, 3);
    cfg.sinks[0].dead_letter_path = dlq.display().to_string();
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_q2".to_owned(),
        Box::new(Flaky {
            fail_first: u64::MAX,
            failure: tributary_kernel::Failure::Transient,
            calls: Default::default(),
            delivered: Default::default(),
        }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(cfg, StartOptions::new("e2e-q2", m.clone()), writers)
        .await
        .unwrap();
    client(node.source_addr("in_q2").unwrap())
        .await
        .export(request(10, "svc"))
        .await
        .unwrap();
    node.shutdown(Duration::from_secs(20)).await.unwrap();
    let rows = lines(&dlq);
    assert_eq!(rows.len(), 10);
    assert!(rows.iter().all(|r| r["attempts"] == 3));
    assert_eq!(
        metric(&m, "tributary_events_dead_lettered_total", &["sink:out_q2"]),
        10
    );
}

/// Records when each call happens; fails the first `fail_first`.
struct Stamped {
    fail_first: usize,
    calls: std::sync::Arc<std::sync::Mutex<Vec<std::time::Instant>>>,
}

#[async_trait::async_trait]
impl tributary_runtime::BatchWriter for Stamped {
    async fn write(
        &mut self,
        _batch: &tributary_proto::event::v1::EventBatch,
    ) -> Result<(), tributary_runtime::SinkError> {
        let mut calls = self.calls.lock().unwrap();
        calls.push(std::time::Instant::now());
        if calls.len() <= self.fail_first {
            return Err(tributary_runtime::SinkError::Other {
                message: "down".into(),
                failure: tributary_kernel::Failure::Transient,
            });
        }
        Ok(())
    }
}

/// After `failureThreshold` consecutive failures the sink is not called again until the circuit's
/// open period ends (a lower bound, so the assertion cannot flake); the batch is then delivered
/// and the refusals did not use up its retry budget (maxAttempts 5, many more refusals happen).
#[tokio::test]
async fn circuit_breaker_stops_calling_a_failing_sink_and_recovers_with_a_probe() {
    let m = install_metrics();
    let cfg = tributary_config::load_yaml(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{id: in_cb, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks: [{id: out_cb, retry: {initialBackoff: "0.001s", maxBackoff: "0.005s", maxAttempts: 5}, circuitBreaker: {failureThreshold: 3, openFor: "1s"}, file: {path: "/dev/null"}}]
pipelines: [{id: pass_cb, outputs: [{sink: out_cb}]}]
routes: [{source: in_cb, pipeline: pass_cb}]
"#,
    )
    .unwrap();
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_cb".to_owned(),
        Box::new(Stamped {
            fail_first: 3,
            calls: calls.clone(),
        }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(cfg, StartOptions::new("e2e-cb", m.clone()), writers)
        .await
        .unwrap();
    client(node.source_addr("in_cb").unwrap())
        .await
        .export(request(10, "svc"))
        .await
        .unwrap();
    node.shutdown(Duration::from_secs(20)).await.unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        4,
        "three failures, then one probe that succeeds"
    );
    assert!(
        calls[3].duration_since(calls[2]) >= Duration::from_secs(1),
        "the probe waited for the open period"
    );
    assert!(
        metric(
            &m,
            "tributary_sink_circuit_rejections_total",
            &["sink:out_cb"]
        ) > 0
    );
    assert_eq!(
        metric(&m, "tributary_events_sent_total", &["sink:out_cb"]),
        10
    );
    assert_eq!(
        metric(&m, "tributary_sink_circuit_open", &["sink:out_cb"]),
        0,
        "the circuit reads closed once the probe succeeded"
    );
}

// ---- object-store sink and batching ----

fn parquet_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, out);
            } else if p.extension().is_some_and(|x| x == "parquet") {
                out.push(p);
            }
        }
    }
    let mut out = Vec::new();
    walk(root, &mut out);
    out.sort();
    out
}

fn parquet_rows(path: &std::path::Path) -> Vec<arrow_array::RecordBatch> {
    let bytes = bytes::Bytes::from(std::fs::read(path).unwrap());
    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn object_store_config(
    id: &str,
    root: &std::path::Path,
    batching: &str,
) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_{id}, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_{id}, {batching} objectStore: {{url: "file://{}"}}}}]
pipelines: [{{id: pass_{id}, outputs: [{{sink: out_{id}}}]}}]
routes: [{{source: in_{id}, pipeline: pass_{id}}}]
"#,
        root.display()
    ))
    .unwrap()
}

/// Many small requests become few Parquet objects; shutdown flushes what is still open; every
/// event is in exactly one object and is counted in = out.
#[tokio::test]
async fn object_store_sink_writes_coalesced_parquet_and_shutdown_flushes_open_batches() {
    use arrow_array::Array;
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    // 10 requests x 50 events, merged up to 200 events; max_delay is long so only size and shutdown flush.
    let cfg = object_store_config(
        "os1",
        dir.path(),
        "batching: {maxEvents: 200, maxDelay: \"30s\"},",
    );
    let node = Runtime::start(cfg, StartOptions::new("e2e-os1", m.clone()))
        .await
        .unwrap();
    let mut c = client(node.source_addr("in_os1").unwrap()).await;
    for _ in 0..10 {
        c.export(request(50, "svc")).await.unwrap();
    }
    node.shutdown(Duration::from_secs(20)).await.unwrap();

    let files = parquet_files(dir.path());
    let rows: usize = files
        .iter()
        .map(|f| {
            parquet_rows(f)
                .iter()
                .map(arrow_array::RecordBatch::num_rows)
                .sum::<usize>()
        })
        .sum();
    assert_eq!(rows, 500, "every event is in exactly one object");
    assert!(
        files.len() <= 3 && files.len() >= 2,
        "500 events at <= 200 per object: {} files",
        files.len()
    );
    assert!(
        files[0].to_string_lossy().contains("/dt=")
            && files[0].to_string_lossy().contains("/hour="),
        "{files:?}"
    );
    let first = &parquet_rows(&files[0])[0];
    let resource = first
        .column_by_name("resource")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap()
        .value(0)
        .to_owned();
    assert_eq!(resource, r#"{"service.name":"svc"}"#);
    assert_eq!(
        metric(&m, "tributary_events_sent_total", &["sink:out_os1"]),
        500
    );
    assert_eq!(
        metric(&m, "tributary_events_dropped_total", &["sink:out_os1"]),
        0
    );
}

/// A batch that does not fill up is flushed by the delay, not only at shutdown.
#[tokio::test]
async fn object_store_sink_flushes_a_partial_batch_after_max_delay() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let cfg = object_store_config(
        "os2",
        dir.path(),
        "batching: {maxEvents: 100000, maxDelay: \"0.2s\"},",
    );
    let node = Runtime::start(cfg, StartOptions::new("e2e-os2", m.clone()))
        .await
        .unwrap();
    client(node.source_addr("in_os2").unwrap())
        .await
        .export(request(30, "svc"))
        .await
        .unwrap();
    // Wait for the condition (the object exists), not for a fixed time.
    while parquet_files(dir.path()).is_empty() {
        tokio::task::yield_now().await;
    }
    assert_eq!(parquet_files(dir.path()).len(), 1);
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        metric(&m, "tributary_events_sent_total", &["sink:out_os2"]),
        30
    );
}

/// A destination that cannot work (bad bucket path on a file store) is a permanent failure:
/// tried once and counted, not retried for minutes.
#[tokio::test]
async fn object_store_permanent_failure_is_not_retried() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    // A regular file where a directory is needed makes every write fail.
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, b"x").unwrap();
    let cfg = object_store_config("os3", &blocker, "");
    let node = Runtime::start(cfg, StartOptions::new("e2e-os3", m.clone()))
        .await
        .unwrap();
    client(node.source_addr("in_os3").unwrap())
        .await
        .export(request(12, "svc"))
        .await
        .unwrap();
    node.shutdown(Duration::from_secs(20)).await.unwrap();
    let dropped = metric(
        &m,
        "tributary_events_dropped_total",
        &["sink:out_os3", "reason=\"sink_failed\""],
    );
    let dead = metric(
        &m,
        "tributary_events_dead_lettered_total",
        &["sink:out_os3"],
    );
    assert_eq!(
        dropped + dead,
        12,
        "nothing is lost silently: dropped {dropped}, dead-lettered {dead}"
    );
}

// ---- actors as the inter-node transport ----

/// Receiving node: an actor source feeding a file.
fn center_config(id: &str, out: &str) -> String {
    format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: from_edge_{id}, actor: {{}}}}]
sinks: [{{id: out_c_{id}, file: {{path: "{out}"}}}}]
pipelines: [{{id: pass_c_{id}, outputs: [{{sink: out_c_{id}}}]}}]
routes: [{{source: from_edge_{id}, pipeline: pass_c_{id}}}]
"#
    )
}

/// Sending node: OTLP in, actor sink to the center.
fn edge_config(id: &str, center_port: u16) -> String {
    format!(
        r#"
capabilities: [CAPABILITY_DATA]
cluster: {{peers: [{{nodeId: center_{id}, address: "http://127.0.0.1:{center_port}"}}]}}
sources: [{{id: in_e_{id}, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks:
  - id: to_center_{id}
    retry: {{initialBackoff: "0.01s", maxBackoff: "0.05s", maxAttempts: 100}}
    actor: {{peer: center_{id}, source: from_edge_{id}, ackTimeout: "2s"}}
pipelines: [{{id: tag_e_{id}, outputs: [{{sink: to_center_{id}}}], transforms: [{{vrl: {{source: '.attributes.hop = "edge"'}}}}]}}]
routes: [{{source: in_e_{id}, pipeline: tag_e_{id}}}]
"#
    )
}

#[tokio::test]
async fn batches_cross_nodes_as_actor_messages() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("center.ndjson");
    let port = free_port();
    let center = Runtime::start(
        tributary_config::load_yaml(&center_config("x1", out.to_str().unwrap())).unwrap(),
        StartOptions::new("center_x1", m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}"))),
    )
    .await
    .unwrap();
    let edge = Runtime::start(
        tributary_config::load_yaml(&edge_config("x1", port)).unwrap(),
        StartOptions::new("edge_x1", m.clone()),
    )
    .await
    .unwrap();

    let mut c = client(edge.source_addr("in_e_x1").unwrap()).await;
    c.export(request(90, "checkout")).await.unwrap();
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    center.shutdown(Duration::from_secs(10)).await.unwrap();

    let got = lines(&out);
    assert_eq!(got.len(), 90);
    assert!(got.iter().all(|e| e["attributes"]["hop"] == "edge"));
    assert_eq!(
        metric(&m, "tributary_events_sent_total", &["sink:to_center_x1"]),
        90
    );
    assert_eq!(
        metric(
            &m,
            "tributary_events_received_total",
            &["source:from_edge_x1"]
        ),
        90
    );
}

#[tokio::test]
async fn the_sender_keeps_batches_until_the_receiver_is_up() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("late.ndjson");
    let port = free_port();
    // The edge starts first and sends while its peer does not exist yet.
    let edge = Runtime::start(
        tributary_config::load_yaml(&edge_config("x2", port)).unwrap(),
        StartOptions::new("edge_x2", m.clone()),
    )
    .await
    .unwrap();
    let mut c = client(edge.source_addr("in_e_x2").unwrap()).await;
    c.export(request(30, "checkout")).await.unwrap();
    // The sink merges small requests briefly, so wait until it has tried the absent peer.
    tokio::time::timeout(Duration::from_secs(30), async {
        while metric(&m, "tributary_sink_retries_total", &["sink:to_center_x2"]) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the sender tried and failed while the receiver was absent");

    let center = Runtime::start(
        tributary_config::load_yaml(&center_config("x2", out.to_str().unwrap())).unwrap(),
        StartOptions::new("center_x2", m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}"))),
    )
    .await
    .unwrap();
    // Wait for the retries to land instead of sleeping.
    tokio::time::timeout(Duration::from_secs(30), async {
        while metric(&m, "tributary_events_sent_total", &["sink:to_center_x2"]) < 30 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the batch is delivered once the receiver is up");
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    center.shutdown(Duration::from_secs(10)).await.unwrap();

    assert_eq!(lines(&out).len(), 30);
    assert!(metric(&m, "tributary_sink_retries_total", &["sink:to_center_x2"]) > 0);
}

/// A sink whose first write panics (a bug in sink code), then behaves.
struct PanicsOnce {
    calls: std::sync::Arc<std::sync::atomic::AtomicU64>,
    delivered: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

#[async_trait::async_trait]
impl tributary_runtime::BatchWriter for PanicsOnce {
    async fn write(
        &mut self,
        batch: &tributary_proto::event::v1::EventBatch,
    ) -> Result<(), tributary_runtime::SinkError> {
        use std::sync::atomic::Ordering::SeqCst;
        assert!(
            self.calls.fetch_add(1, SeqCst) > 0,
            "sink bug: first write panics"
        );
        self.delivered.fetch_add(batch.events.len() as u64, SeqCst);
        Ok(())
    }
}

/// A panic in a sink write ends the queue's relay task. Without supervision the queue then
/// stalls forever with nothing reported; supervised, the relay is restarted over the same durable
/// queue, the unfinished batch is delivered, and the restart is counted.
#[tokio::test]
async fn a_panicking_sink_write_restarts_the_relay_and_loses_nothing() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    use std::sync::Arc;
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let (calls, delivered) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_p1".to_owned(),
        Box::new(PanicsOnce {
            calls: calls.clone(),
            delivered: delivered.clone(),
        }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(
        queue_config("p1", &dir.path().join("q.db"), 100),
        StartOptions::new("e2e-p1", m.clone()),
        writers,
    )
    .await
    .unwrap();
    client(node.source_addr("in_p1").unwrap())
        .await
        .export(request(30, "svc"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        while delivered.load(SeqCst) < 30 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(
        "the batch was never delivered: the relay died with the panic and nothing restarted it",
    );
    assert!(
        calls.load(SeqCst) >= 2,
        "the panicking write must have been retried"
    );
    node.shutdown(Duration::from_secs(20)).await.unwrap();
    assert_eq!(
        metric(&m, "tributary_supervisor_restarts_total", &["relay"]),
        1
    );
    assert_eq!(
        metric(&m, "tributary_events_dropped_total", &["sink:out_p1"]),
        0
    );
}

/// A sink whose every write panics.
struct AlwaysPanics;

#[async_trait::async_trait]
impl tributary_runtime::BatchWriter for AlwaysPanics {
    async fn write(
        &mut self,
        _batch: &tributary_proto::event::v1::EventBatch,
    ) -> Result<(), tributary_runtime::SinkError> {
        panic!("sink bug: every write panics");
    }
}

/// A component that keeps failing is not restarted forever: the supervisor gives up, counts it,
/// and the node learns of it, so the embedder can stop it for the process supervisor to restart.
#[tokio::test]
async fn a_relay_that_keeps_panicking_is_given_up_on_and_the_node_is_told() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_p1".to_owned(),
        Box::new(AlwaysPanics) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(
        queue_config("p1", &dir.path().join("q.db"), 100),
        StartOptions::new("e2e-p1-giveup", m.clone()),
        writers,
    )
    .await
    .unwrap();
    client(node.source_addr("in_p1").unwrap())
        .await
        .export(request(10, "svc"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), node.gave_up())
        .await
        .expect("the supervisor never gave up on a relay that panics on every write");
    assert_eq!(
        metric(&m, "tributary_supervisor_gave_up_total", &["relay"]),
        1
    );
    assert_eq!(
        metric(&m, "tributary_supervisor_restarts_total", &["relay"]),
        5
    );
    node.shutdown(Duration::from_secs(5)).await.unwrap();
}
