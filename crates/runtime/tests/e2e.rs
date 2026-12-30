// SPDX-License-Identifier: AGPL-3.0-or-later

//! End-to-end data path tests: real OTLP gRPC in, real files out, real metrics scrape.

mod adapters;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use std::time::Duration;
use tributary_runtime::{install_metrics, MetricsHandle, Platform, Runtime, StartOptions};

fn kv(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: k.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(v.into())),
        }),
        key_strindex: 0,
    }
}

fn request(count: usize, svc: &str) -> ExportLogsServiceRequest {
    let log_records = (0..count)
        .map(|i| LogRecord {
            time_unix_nano: 1_000 + i as u64,
            // 5 = DEBUG, 9 = INFO, 17 = ERROR, cycling
            severity_number: [5, 9, 17][i % 3],
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue(format!("message {i}"))),
            }),
            attributes: vec![kv("svc", "api")],
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![kv("service.name", svc)],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

async fn client(addr: std::net::SocketAddr) -> LogsServiceClient<tonic::transport::Channel> {
    LogsServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("connect")
}

fn config(id: &str, out_path: &str) -> String {
    format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_{id}, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_{id}, file: {{path: "{out_path}"}}}}]
pipelines:
  - id: main_{id}
    outputs: [{{sink: out_{id}}}]
    transforms:
      - vrl: {{source: '.attributes.env = "prod"'}}
      - vrl: {{source: '.attributes.service = del(.attributes.svc)'}}
routes: [{{source: in_{id}, pipeline: main_{id}, filter: '.severity_number >= 9'}}]
telemetry: {{metricsListen: "127.0.0.1:0"}}
"#
    )
}

fn lines(path: &std::path::Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json line"))
        .collect()
}

fn metric(metrics: &MetricsHandle, name: &str, wants: &[&str]) -> u64 {
    metrics
        .render()
        .lines()
        .find(|l| l.starts_with(name) && wants.iter().all(|w| l.contains(w)))
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse::<f64>().ok())
        .map(|v| v as u64)
        .unwrap_or(0)
}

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

/// Fails the first `fail_first` calls with the given class, then succeeds.
struct Flaky {
    fail_first: u64,
    failure: tributary_kernel::Failure,
    calls: std::sync::Arc<std::sync::atomic::AtomicU64>,
    delivered: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

#[async_trait::async_trait]
impl tributary_runtime::BatchWriter for Flaky {
    async fn write(
        &mut self,
        batch: &tributary_proto::event::v1::EventBatch,
    ) -> Result<(), tributary_runtime::SinkError> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.calls.fetch_add(1, SeqCst) < self.fail_first {
            return Err(tributary_runtime::SinkError::Other {
                message: "receiver unavailable".into(),
                failure: self.failure,
            });
        }
        self.delivered.fetch_add(batch.events.len() as u64, SeqCst);
        Ok(())
    }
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

// ---- reload: blue/green generations ----

fn reload_config(
    id: &str,
    out: &std::path::Path,
    generation: &str,
    listen: &str,
    extra_sink: &str,
) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_{id}, otlpGrpc: {{listen: "{listen}"}}}}]
sinks: [{{id: out_{id}, {extra_sink} file: {{path: "{}"}}}}]
pipelines:
  - id: main_{id}
    outputs: [{{sink: out_{id}}}]
    transforms:
      - vrl: {{source: '.attributes.generation = "{generation}"'}}
routes: [{{source: in_{id}, pipeline: main_{id}}}]
"#,
        out.display()
    ))
    .unwrap()
}

fn generation_counts(path: &std::path::Path) -> (usize, usize) {
    let rows = lines(path);
    let by = |g: &str| {
        rows.iter()
            .filter(|r| r["attributes"]["generation"] == g)
            .count()
    };
    (by("blue"), by("green"))
}

/// Traffic keeps flowing while the config is replaced: every event is delivered exactly once, by
/// the old generation or the new one, and everything sent after the reload returns is new.
#[tokio::test]
async fn reload_under_load_loses_and_duplicates_nothing_and_new_traffic_uses_the_new_config() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        reload_config("rl1", &out, "blue", "127.0.0.1:0", ""),
        StartOptions::new("e2e-rl1", m),
    )
    .await
    .unwrap();
    let addr = node.source_addr("in_rl1").unwrap();

    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let sender = tokio::spawn(async move {
        let mut c = client(addr).await;
        let (mut sent, mut started_tx) = (0usize, Some(started_tx));
        while stop_rx.try_recv().is_err() {
            // Busy responses are retried by a real client; this one stops at the first rejection.
            c.export(request(20, "svc")).await.expect("accepted");
            sent += 20;
            if let Some(tx) = started_tx.take() {
                tx.send(()).unwrap();
            }
        }
        sent
    });
    started_rx.await.unwrap(); // traffic is flowing before the reload starts
    let report = node
        .reload(
            reload_config("rl1", &out, "green", "127.0.0.1:0", ""),
            Duration::from_secs(20),
        )
        .await
        .unwrap();
    assert_eq!(report.generation, 2);
    stop_tx.send(()).unwrap();
    let sent = sender.await.unwrap();

    // After the reload returned, new requests are handled by the new generation only.
    let before = generation_counts(&out);
    client(addr).await.export(request(10, "svc")).await.unwrap();
    node.shutdown(Duration::from_secs(20)).await.unwrap();
    let (blue, green) = generation_counts(&out);
    assert_eq!(
        blue + green,
        sent + 10,
        "every accepted event is delivered exactly once"
    );
    assert_eq!(
        blue, before.0,
        "nothing is handled by the old generation after the reload returned"
    );
    assert!(
        green >= before.1 + 10 && blue > 0 && green > 10,
        "both generations handled traffic: blue {blue}, green {green}"
    );
}

/// A config that does not build is refused as a whole; the running generation is untouched.
#[tokio::test]
async fn failed_reload_keeps_the_running_generation() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        reload_config("rl2", &out, "blue", "127.0.0.1:0", ""),
        StartOptions::new("e2e-rl2", m),
    )
    .await
    .unwrap();
    let addr = node.source_addr("in_rl2").unwrap();
    // The sink's output directory does not exist, so building the new generation fails.
    let bad = reload_config(
        "rl2",
        &dir.path().join("missing-dir/out.ndjson"),
        "green",
        "127.0.0.1:0",
        "",
    );
    assert!(node.reload(bad, Duration::from_secs(5)).await.is_err());
    client(addr).await.export(request(7, "svc")).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(generation_counts(&out), (7, 0));
}

/// A source whose address changed moves: the new address serves, the old one is closed.
#[tokio::test]
async fn reload_moves_a_source_to_a_new_address() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string()
    };
    let (a, b) = (free(), free());
    let node = Runtime::start(
        reload_config("rl3", &out, "blue", &a, ""),
        StartOptions::new("e2e-rl3", m),
    )
    .await
    .unwrap();
    node.reload(
        reload_config("rl3", &out, "green", &b, ""),
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert_eq!(node.source_addr("in_rl3").unwrap().to_string(), b);
    client(b.parse().unwrap())
        .await
        .export(request(5, "svc"))
        .await
        .unwrap();
    assert!(
        LogsServiceClient::connect(format!("http://{a}"))
            .await
            .is_err(),
        "the old address is closed"
    );
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(generation_counts(&out), (0, 5));
}

/// A durable queue is shared across generations: batches the old generation could not deliver are
/// delivered by the new one from the same file, once, and counted once.
#[tokio::test]
async fn reload_hands_a_durable_queue_to_the_new_generation() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    use std::sync::Arc;
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let queue = format!("queuePath: \"{}\", retry: {{initialBackoff: \"0.001s\", maxBackoff: \"0.005s\", maxAttempts: 100}},", dir.path().join("q.db").display());
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_rl4".to_owned(),
        Box::new(Flaky {
            fail_first: u64::MAX,
            failure: tributary_kernel::Failure::Transient,
            calls: Default::default(),
            delivered: Default::default(),
        }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(
        reload_config("rl4", &out, "blue", "127.0.0.1:0", &queue),
        StartOptions::new("e2e-rl4", m.clone()),
        writers,
    )
    .await
    .unwrap();
    client(node.source_addr("in_rl4").unwrap())
        .await
        .export(request(30, "svc"))
        .await
        .unwrap();

    let delivered = Arc::new(AtomicU64::new(0));
    let healthy: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_rl4".to_owned(),
        Box::new(Flaky {
            fail_first: 0,
            failure: tributary_kernel::Failure::Transient,
            calls: Default::default(),
            delivered: delivered.clone(),
        }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    node.reload_with_sinks(
        reload_config("rl4", &out, "green", "127.0.0.1:0", &queue),
        Duration::from_secs(10),
        healthy,
    )
    .await
    .unwrap();
    while delivered.load(SeqCst) < 30 {
        tokio::task::yield_now().await;
    }
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(delivered.load(SeqCst), 30, "delivered once");
    assert_eq!(
        metric(&m, "tributary_events_dropped_total", &["sink:out_rl4"]),
        0
    );
    assert_eq!(
        metric(&m, "tributary_events_recovered_total", &["sink:out_rl4"]),
        0,
        "same process: not a recovery"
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

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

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

// ---- fleet sync -------------------------------------------------------------------------

mod fleet {
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use tributary_controlplane::catalog::{put_fragment_version, put_group};
    use tributary_controlplane::Store;
    use tributary_proto::config::v1::{
        sink, source, Capability, ConfigComponents, FileSink, OtlpGrpcSource, Pipeline, Route,
        Sink, Source,
    };
    use tributary_proto::fleet::v1::{
        rollout_policy::Strategy, AllAtOnce, ConfigFragmentVersion, FragmentRef, Group,
        NodeSelector, RolloutPolicy,
    };
    use tributary_runtime::{AgentError, AgentOptions, ControlOptions, FleetAgent};

    use super::*;

    const FRAGMENT: &str =
        "tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const GROUP: &str = "tenants/tributary/groups/edge";

    /// Leader state: one group selecting `role=edge`, applying one fragment that serves OTLP on
    /// source `in` and writes to `out`.
    async fn leader_store(out: &str) -> Store {
        let store = Store::new(Arc::new(InMemory::new()), "tenants/tributary");
        let comps = ConfigComponents {
            sources: vec![Source {
                id: "in".into(),
                kind: Some(source::Kind::OtlpGrpc(OtlpGrpcSource {
                    listen: "127.0.0.1:0".into(),
                })),
            }],
            sinks: vec![Sink {
                id: "file".into(),
                kind: Some(sink::Kind::File(FileSink { path: out.into() })),
                ..Default::default()
            }],
            pipelines: vec![Pipeline {
                id: "pass".into(),
                outputs: vec![tributary_proto::config::v1::Output {
                    sink: "file".into(),
                    filter: String::new(),
                }],
                ..Default::default()
            }],
            routes: vec![Route {
                source: "in".into(),
                pipeline: "pass".into(),
                ..Default::default()
            }],
        };
        put_fragment_version(
            &store,
            &ConfigFragmentVersion {
                name: FRAGMENT.into(),
                fragment: Some(comps),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        put_group(
            &store,
            &Group {
                name: GROUP.into(),
                selector: Some(NodeSelector {
                    match_labels: [("role".to_string(), "edge".to_string())].into(),
                    requirements: vec![],
                }),
                fragments: vec![FragmentRef {
                    fragment_version: FRAGMENT.into(),
                    params: Default::default(),
                }],
                rollout: Some(RolloutPolicy {
                    strategy: Some(Strategy::AllAtOnce(AllAtOnce {})),
                    ..Default::default()
                }),
                etag: "e1".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        store
    }

    fn control_options(store: Store) -> ControlOptions {
        ControlOptions {
            store,
            grant_ttl: Duration::from_secs(30),
            heartbeat: Duration::from_secs(10),
            max_heartbeat: Duration::from_secs(120),
            shed_utilization: 0.0,
        }
    }

    fn leader_config() -> tributary_config::NodeConfig {
        tributary_config::load_yaml("capabilities: [CAPABILITY_CONTROL]").unwrap()
    }

    /// What an agent starts with before its first sync: it can reach the leader and nothing else.
    fn bootstrap(id: &str, leader_port: u16) -> tributary_config::NodeConfig {
        tributary_config::load_yaml(&format!(
            r#"
capabilities: [CAPABILITY_DATA]
cluster: {{peers: [{{nodeId: leader_{id}, address: "http://127.0.0.1:{leader_port}"}}]}}
"#
        ))
        .unwrap()
    }

    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }

    /// An enrollment token whose node gets `role`.
    async fn token(store: &Store, role: &str) -> String {
        tributary_controlplane::identity::create_token(
            store,
            [("role".to_string(), role.to_string())].into(),
            now_ms(),
            3_600_000,
            0,
        )
        .await
        .unwrap()
    }

    fn agent_options(id: &str, state: &std::path::Path, token: Option<String>) -> AgentOptions {
        AgentOptions {
            leader: format!("leader_{id}"),
            state_dir: state.to_owned(),
            ask_timeout: Duration::from_secs(5),
            drain_budget: Duration::from_secs(5),
            enroll_token: token,
            capabilities: vec![Capability::CapabilityData],
            software_key: None,
        }
    }

    #[tokio::test]
    async fn an_agent_applies_the_config_its_leader_grants_and_caches_it() {
        let m = install_metrics();
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.ndjson");
        let port = free_port();
        let store = leader_store(out.to_str().unwrap()).await;
        let leader = Runtime::start(
            leader_config(),
            StartOptions::new("leader_f1", m.clone())
                .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
                .with_control(control_options(store.clone())),
        )
        .await
        .unwrap();
        // The metrics endpoint is host bootstrap (probes need it), not fleet config.
        let mut boot = bootstrap("f1", port);
        boot.telemetry = Some(tributary_proto::config::v1::Telemetry {
            metrics_listen: "127.0.0.1:0".into(),
            ..Default::default()
        });
        let edge = Runtime::start(boot, StartOptions::new("edge_f1", m.clone()))
            .await
            .unwrap();
        assert!(
            edge.source_addr("in").is_none(),
            "bootstrap config serves nothing yet"
        );
        assert!(edge.metrics_addr().is_some());

        let mut agent = FleetAgent::new(
            &edge,
            agent_options(
                "f1",
                &dir.path().join("state"),
                Some(token(&store, "edge").await),
            ),
            String::new(),
        )
        .await
        .unwrap();
        let first = agent.step(&edge).await.unwrap();
        assert_eq!(first.tasks, 1, "the leader granted one config update");
        let addr = edge
            .source_addr("in")
            .expect("the synced config is running");
        let (sha, cached) = agent.cached().expect("the applied config is cached");
        assert_eq!(cached.sources.len(), 1);
        assert_eq!(sha.len(), 64);
        assert!(
            edge.metrics_addr().is_some(),
            "a synced config must not take the metrics endpoint away"
        );

        // Up to date now: the next round is only a heartbeat.
        assert_eq!(agent.step(&edge).await.unwrap().tasks, 0);

        // The synced config carries data end to end.
        client(addr)
            .await
            .export(request(5, "checkout"))
            .await
            .unwrap();
        edge.shutdown(Duration::from_secs(10)).await.unwrap();
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
        assert_eq!(lines(&out).len(), 5);
        // The recorder is process-wide and other tests apply configs too, so only a floor holds.
        assert!(
            metric(
                &m,
                "tributary_fleet_config_apply_total",
                &["ApplyStatusApplied"]
            ) >= 1
        );
    }

    use ring::rand::SystemRandom;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    /// Registers `version` (an artifact file signed with `pair`) and makes the group want it.
    async fn want_software(
        store: &Store,
        dir: &std::path::Path,
        version: &str,
        pair: &Ed25519KeyPair,
    ) {
        let bytes = format!("binary {version}");
        let artifact = dir.join("artifact");
        std::fs::write(&artifact, &bytes).unwrap();
        let sha = {
            let mut c = ring::digest::Context::new(&ring::digest::SHA256);
            c.update(bytes.as_bytes());
            c.finish()
                .as_ref()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        tributary_controlplane::catalog::put_software(
            store,
            &tributary_proto::fleet::prv::SoftwareOffer {
                version: version.into(),
                artifact_uri: format!("file://{}", artifact.display()),
                signature: pair.sign(sha.as_bytes()).as_ref().to_vec().into(),
                sha256: sha,
                health_deadline: Some(prost_types::Duration {
                    seconds: 60,
                    nanos: 0,
                }),
            },
        )
        .await
        .unwrap();
        let mut g = store
            .latest::<Group>("groups/edge")
            .await
            .unwrap()
            .unwrap()
            .1;
        g.desired_software_version = version.into();
        put_group(store, &g).await.unwrap();
    }

    fn signing_pair() -> Ed25519KeyPair {
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap()
    }

    #[tokio::test]
    async fn an_agent_stages_a_signed_release_and_asks_the_process_to_restart() {
        let m = install_metrics();
        let dir = tempfile::tempdir().unwrap();
        let port = free_port();
        let store = leader_store(dir.path().join("out.ndjson").to_str().unwrap()).await;
        let pair = signing_pair();
        want_software(&store, dir.path(), "9.9.9", &pair).await;
        let leader = Runtime::start(
            leader_config(),
            StartOptions::new("leader_f7", m.clone())
                .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
                .with_control(control_options(store.clone())),
        )
        .await
        .unwrap();
        let edge = Runtime::start(
            bootstrap("f7", port),
            StartOptions::new("edge_f7", m.clone()),
        )
        .await
        .unwrap();
        let state = dir.path().join("state");
        let mut opts = agent_options("f7", &state, Some(token(&store, "edge").await));
        opts.software_key = Some(pair.public_key().as_ref().to_vec());
        let mut agent = FleetAgent::new(&edge, opts, String::new()).await.unwrap();

        let report = agent.step(&edge).await.unwrap();
        assert_eq!(report.exit, Some(tributary_runtime::ExitRequest::Restart));
        let software = tributary_runtime::SoftwareStore::new(&state);
        assert_eq!(software.current().as_deref(), Some("9.9.9"));
        assert_eq!(
            std::fs::read(software.current_binary()).unwrap(),
            b"binary 9.9.9"
        );
        assert!(
            software.pending(),
            "the new version must still confirm itself"
        );
        edge.shutdown(Duration::from_secs(10)).await.unwrap();
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
    }

    #[tokio::test]
    async fn an_agent_without_the_signing_key_refuses_the_release_and_keeps_running() {
        let m = install_metrics();
        let dir = tempfile::tempdir().unwrap();
        let port = free_port();
        let store = leader_store(dir.path().join("out.ndjson").to_str().unwrap()).await;
        want_software(&store, dir.path(), "9.9.9", &signing_pair()).await;
        let leader = Runtime::start(
            leader_config(),
            StartOptions::new("leader_f8", m.clone())
                .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
                .with_control(control_options(store.clone())),
        )
        .await
        .unwrap();
        let edge = Runtime::start(
            bootstrap("f8", port),
            StartOptions::new("edge_f8", m.clone()),
        )
        .await
        .unwrap();
        let state = dir.path().join("state");
        let mut agent = FleetAgent::new(
            &edge,
            agent_options("f8", &state, Some(token(&store, "edge").await)),
            String::new(),
        )
        .await
        .unwrap();
        let report = agent.step(&edge).await.unwrap();
        assert_eq!(report.exit, None);
        assert_eq!(report.tasks, 1);
        let software = tributary_runtime::SoftwareStore::new(&state);
        assert!(software.current().is_none() && !software.pending());
        // The refusal is reported on the next heartbeat and halts the rollout.
        agent.step(&edge).await.unwrap();
        let (_, rollout) = store
            .latest::<tributary_proto::fleet::prv::RolloutHeader>("rollouts/edge")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            rollout.phase,
            tributary_proto::fleet::prv::RolloutPhase::RolloutPhaseHalted as i32
        );
        edge.shutdown(Duration::from_secs(10)).await.unwrap();
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
    }

    /// A leader that sheds answers THROTTLED over the wire; a real agent gets the retry hint and
    /// nothing changes on it. The shed point is the documented `control.shedUtilization` setting,
    /// set so low that the leader's own first decisions put it past it.
    #[tokio::test]
    async fn a_shedding_leader_throttles_a_real_agent_with_a_retry_hint() {
        let m = install_metrics();
        let dir = tempfile::tempdir().unwrap();
        let port = free_port();
        let store = leader_store(dir.path().join("out.ndjson").to_str().unwrap()).await;
        let leader = Runtime::start(
            leader_config(),
            StartOptions::new("leader_f9", m.clone())
                .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
                .with_control(ControlOptions {
                    shed_utilization: 0.0001,
                    ..control_options(store.clone())
                }),
        )
        .await
        .unwrap();
        let edge = Runtime::start(
            bootstrap("f9", port),
            StartOptions::new("edge_f9", m.clone()),
        )
        .await
        .unwrap();
        let state = dir.path().join("state");
        let mut agent = FleetAgent::new(
            &edge,
            agent_options("f9", &state, Some(token(&store, "edge").await)),
            String::new(),
        )
        .await
        .unwrap();
        // Bounded polling of a condition: the leader's own work makes it busy, then it sheds.
        let mut told = None;
        for _ in 0..500 {
            if let Err(AgentError::Throttled { retry_after }) = agent.step(&edge).await {
                told = Some(retry_after);
                break;
            }
        }
        let retry_after = told.expect("the leader sheds once it has done some work");
        assert!(retry_after >= Duration::from_secs(1), "{retry_after:?}");
        assert!(m
            .render()
            .contains("tributary_fleet_refused_total{code=\"Throttled\"}"));
        edge.shutdown(Duration::from_secs(10)).await.unwrap();
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
    }

    /// A fleet of real agents (one node each) against one leader: every one enrolls and applies
    /// the granted config, the leader counts each exactly once, and after the leader restarts on
    /// the same address with the same store every agent is served again (a reconnect storm).
    /// Rounds are bounded polls of a condition; a throttled or unreachable round is retried.
    async fn swarm(agents: usize) -> std::time::Duration {
        let m = install_metrics();
        let dir = tempfile::tempdir().unwrap();
        let port = free_port();
        let store = leader_store(dir.path().join("out.ndjson").to_str().unwrap()).await;
        let start_leader = |id: &str| {
            let (m, store) = (m.clone(), store.clone());
            let id = id.to_owned();
            async move {
                Runtime::start(
                    leader_config(),
                    StartOptions::new(id, m)
                        .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
                        .with_control(control_options(store)),
                )
                .await
                .unwrap()
            }
        };
        let started = std::time::Instant::now();
        let mut leader = start_leader("leader_sw").await;
        let mut fleet = Vec::with_capacity(agents);
        for i in 0..agents {
            let edge = Runtime::start(
                bootstrap("sw", port),
                StartOptions::new(format!("edge_sw_{i}"), m.clone()),
            )
            .await
            .unwrap();
            let mut opts = agent_options(
                "sw",
                &dir.path().join(format!("state{i}")),
                Some(token(&store, "edge").await),
            );
            opts.ask_timeout = Duration::from_secs(2);
            let agent = FleetAgent::new(&edge, opts, String::new()).await.unwrap();
            fleet.push((edge, agent));
        }

        // Round after round until every agent has applied the config and the leader counts it.
        let mut converged = false;
        for _ in 0..200 {
            for (edge, agent) in fleet.iter_mut() {
                // Throttled and unreachable rounds are the retry path under test.
                agent.step(edge).await.ok();
            }
            let (_, header) = store
                .latest::<tributary_proto::fleet::prv::RolloutHeader>("rollouts/edge")
                .await
                .unwrap()
                .unwrap();
            let c = tributary_controlplane::release::convergence(&header);
            if usize::try_from(c.on_desired).unwrap() == agents {
                assert_eq!(usize::try_from(c.members).unwrap(), agents);
                assert_eq!(c.failed, 0);
                converged = true;
                break;
            }
        }
        assert!(converged, "{agents} agents converge within the bound");
        assert!(fleet.iter().all(|(e, _)| e.source_addr("in").is_some()));

        // The leader goes away and comes back: every agent is served again.
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
        leader = start_leader("leader_sw").await;
        let mut served = vec![false; agents];
        for _ in 0..200 {
            for (i, (edge, agent)) in fleet.iter_mut().enumerate() {
                if !served[i] {
                    served[i] = agent.step(edge).await.is_ok();
                }
            }
            if served.iter().all(|s| *s) {
                break;
            }
        }
        assert!(served.iter().all(|s| *s), "every agent is served again");
        let (_, header) = store
            .latest::<tributary_proto::fleet::prv::RolloutHeader>("rollouts/edge")
            .await
            .unwrap()
            .unwrap();
        let c = tributary_controlplane::release::convergence(&header);
        assert_eq!(
            usize::try_from(c.members).unwrap(),
            agents,
            "none counted twice"
        );
        let elapsed = started.elapsed();
        for (edge, _) in fleet {
            edge.shutdown(Duration::from_secs(10)).await.unwrap();
        }
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
        elapsed
    }

    #[tokio::test]
    async fn a_small_fleet_converges_and_survives_a_leader_restart() {
        swarm(12).await;
    }

    /// Footprint run for the benchmark notes: `SWARM_AGENTS=500 cargo test -p tributary-runtime
    /// --test e2e -- --ignored --nocapture a_large_fleet`.
    #[tokio::test]
    #[ignore = "sized by SWARM_AGENTS; numbers are recorded, not asserted"]
    async fn a_large_fleet_converges_and_survives_a_leader_restart() {
        let agents = std::env::var("SWARM_AGENTS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(200);
        let took = swarm(agents).await;
        println!("swarm: {agents} agents converged and re-synced in {took:?}");
    }

    #[tokio::test]
    async fn a_dead_leader_leaves_the_agent_running_and_its_cache_restarts_it() {
        let m = install_metrics();
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.ndjson");
        let state = dir.path().join("state");
        let port = free_port();
        let store = leader_store(out.to_str().unwrap()).await;
        let leader = Runtime::start(
            leader_config(),
            StartOptions::new("leader_f2", m.clone())
                .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
                .with_control(control_options(store.clone())),
        )
        .await
        .unwrap();
        let edge = Runtime::start(
            bootstrap("f2", port),
            StartOptions::new("edge_f2", m.clone()),
        )
        .await
        .unwrap();
        let mut opts = agent_options("f2", &state, Some(token(&store, "edge").await));
        opts.ask_timeout = Duration::from_millis(500);
        let mut agent = FleetAgent::new(&edge, opts, String::new()).await.unwrap();
        agent.step(&edge).await.unwrap();
        let addr = edge.source_addr("in").unwrap();

        // The leader goes away. The round fails, and the data path does not notice.
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
        assert!(matches!(
            agent.step(&edge).await,
            Err(AgentError::Unreachable(_))
        ));
        client(addr)
            .await
            .export(request(7, "checkout"))
            .await
            .unwrap();

        // The agent process restarts while the leader is still down: it starts from its cache.
        edge.shutdown(Duration::from_secs(10)).await.unwrap();
        let (_, cached) = tributary_runtime::ConfigCache::new(&state)
            .unwrap()
            .load()
            .unwrap();
        let again = Runtime::start(cached, StartOptions::new("edge_f2", m.clone()))
            .await
            .unwrap();
        client(again.source_addr("in").unwrap())
            .await
            .export(request(3, "checkout"))
            .await
            .unwrap();
        again.shutdown(Duration::from_secs(10)).await.unwrap();
        assert_eq!(lines(&out).len(), 10);
    }

    /// A leader with the standard catalog and an agent bootstrap pointing at it.
    async fn leader_and_edge(
        id: &str,
        dir: &std::path::Path,
    ) -> (
        tributary_runtime::RunningNode,
        tributary_runtime::RunningNode,
        Store,
    ) {
        let m = install_metrics();
        let port = free_port();
        let store = leader_store(dir.join("out.ndjson").to_str().unwrap()).await;
        let leader = Runtime::start(
            leader_config(),
            StartOptions::new(format!("leader_{id}"), m.clone())
                .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
                .with_control(control_options(store.clone())),
        )
        .await
        .unwrap();
        let edge = Runtime::start(
            bootstrap(id, port),
            StartOptions::new(format!("edge_{id}"), m),
        )
        .await
        .unwrap();
        (leader, edge, store)
    }

    #[tokio::test]
    async fn labels_come_from_the_enrollment_token_not_from_the_agent() {
        let dir = tempfile::tempdir().unwrap();
        let (leader, edge, store) = leader_and_edge("f3", dir.path()).await;
        // The group selects role=edge; this node enrolled with role=other.
        let opts = agent_options(
            "f3",
            &dir.path().join("state"),
            Some(token(&store, "other").await),
        );
        let mut agent = FleetAgent::new(&edge, opts, String::new()).await.unwrap();
        assert_eq!(agent.step(&edge).await.unwrap().tasks, 0);
        assert!(edge.source_addr("in").is_none());
        edge.shutdown(Duration::from_secs(10)).await.unwrap();
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
    }

    #[tokio::test]
    async fn a_node_without_valid_credentials_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (leader, edge, store) = leader_and_edge("f4", dir.path()).await;
        // No secret and no token.
        let mut none = FleetAgent::new(
            &edge,
            agent_options("f4", &dir.path().join("a"), None),
            String::new(),
        )
        .await
        .unwrap();
        assert!(matches!(
            none.step(&edge).await,
            Err(AgentError::NotEnrolled)
        ));
        // A token that was never issued.
        let bogus = Some(format!("{}.{}", ulid::Ulid::new(), "0".repeat(64)));
        let mut forged = FleetAgent::new(
            &edge,
            agent_options("f4", &dir.path().join("b"), bogus),
            String::new(),
        )
        .await
        .unwrap();
        assert!(
            matches!(forged.step(&edge).await, Err(AgentError::BadReply(m)) if m.contains("Unauthenticated"))
        );
        // A token works once: the second node using it is refused.
        let t = token(&store, "edge").await;
        let mut first = FleetAgent::new(
            &edge,
            agent_options("f4", &dir.path().join("c"), Some(t.clone())),
            String::new(),
        )
        .await
        .unwrap();
        first.step(&edge).await.unwrap();
        let mut reuse = FleetAgent::new(
            &edge,
            agent_options("f4", &dir.path().join("d"), Some(t)),
            String::new(),
        )
        .await
        .unwrap();
        assert!(reuse.step(&edge).await.is_err());
        edge.shutdown(Duration::from_secs(10)).await.unwrap();
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
    }

    #[tokio::test]
    async fn a_restarted_agent_reuses_its_secret_and_needs_no_token() {
        let dir = tempfile::tempdir().unwrap();
        let (leader, edge, store) = leader_and_edge("f5", dir.path()).await;
        let state = dir.path().join("state");
        let mut first = FleetAgent::new(
            &edge,
            agent_options("f5", &state, Some(token(&store, "edge").await)),
            String::new(),
        )
        .await
        .unwrap();
        first.step(&edge).await.unwrap();
        let secret = std::fs::metadata(state.join("node-secret")).unwrap();
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(secret.permissions().mode() & 0o777, 0o600);
        // A new process: no token, only the saved secret.
        let mut again = FleetAgent::new(&edge, agent_options("f5", &state, None), String::new())
            .await
            .unwrap();
        assert!(again.step(&edge).await.is_ok());
        edge.shutdown(Duration::from_secs(10)).await.unwrap();
        leader.shutdown(Duration::from_secs(10)).await.unwrap();
    }

    #[tokio::test]
    async fn a_damaged_cache_is_ignored_and_counted() {
        let m = install_metrics();
        let dir = tempfile::tempdir().unwrap();
        let cache = tributary_runtime::ConfigCache::new(dir.path()).unwrap();
        let yaml = "capabilities: [CAPABILITY_DATA]\n";
        cache.store(&"0".repeat(64), yaml).unwrap(); // digest does not match the content
        assert!(cache.load().is_none());
        assert!(metric(&m, "tributary_fleet_cache_rejected_total", &[]) >= 1);
        let good = tributary_controlplane::sha256_hex(yaml.as_bytes());
        cache.store(&good, yaml).unwrap();
        assert!(cache.load().is_some());
    }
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

fn http_config(listen: &str, max_body: u32, out: &std::path::Path) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: h1, http: {{listen: "{listen}", maxBodyBytes: {max_body}}}}}]
sinks: [{{id: out_h1, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_h1, outputs: [{{sink: out_h1}}]}}]
routes: [{{source: h1, pipeline: pass_h1}}]
"#,
        out.display()
    ))
    .unwrap()
}

async fn post(addr: std::net::SocketAddr, content_type: &str, body: Vec<u8>) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{addr}/v1/events"))
        .header("content-type", content_type)
        .body(body)
        .send()
        .await
        .unwrap()
}

async fn wait_for_lines(path: &std::path::Path, n: usize) -> Vec<String> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let lines: Vec<String> = std::fs::read_to_string(path)
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect();
            if lines.len() >= n {
                return lines;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("fewer than {n} lines arrived in {}", path.display()))
}

/// The HTTP source end to end: JSON lines in, events out with their fields, a bad line counted as
/// invalid (never lost silently), the counting rule balanced, and a body with nothing usable
/// refused.
#[tokio::test]
async fn http_source_delivers_json_events_and_counts_what_it_could_not_parse() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        http_config("127.0.0.1:0", 0, &out),
        StartOptions::new("e2e-http", m.clone()),
    )
    .await
    .unwrap();
    let addr = node.source_addr("h1").expect("the http source listens");
    let body = b"{\"message\":\"disk full\",\"level\":\"error\",\"host\":\"a1\"}\nnot json\n{\"message\":\"ok\",\"code\":7}\n{\"message\":\"third\"}\n";
    let reply = post(addr, "application/x-ndjson", body.to_vec()).await;
    assert_eq!(reply.status(), 202);
    let lines = wait_for_lines(&out, 3).await;
    assert!(lines
        .iter()
        .any(|l| l.contains("disk full") && l.contains("a1")));
    assert_eq!(
        post(addr, "application/json", b"nope".to_vec())
            .await
            .status(),
        400
    );
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["source:h1"]),
        5
    );
    assert_eq!(metric(&m, "tributary_events_sent_total", &["source:h1"]), 3);
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &["source:h1", "invalid"]
        ),
        2
    );
    assert_eq!(
        metric(&m, "tributary_source_requests_total", &["h1", "2xx"]),
        1
    );
    assert_eq!(
        metric(&m, "tributary_source_requests_total", &["h1", "4xx"]),
        1
    );
}

/// A reload that changes the source's limit restarts the connector on the same address; one that
/// removes the source closes it.
#[tokio::test]
async fn reload_restarts_a_changed_http_source_on_the_same_address_and_stops_a_removed_one() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        http_config("127.0.0.1:0", 0, &out),
        StartOptions::new("e2e-http-reload", m.clone()),
    )
    .await
    .unwrap();
    let addr = node.source_addr("h1").unwrap();
    let big = vec![b' '; 4096];
    assert_eq!(
        post(addr, "application/json", big.clone()).await.status(),
        400
    );
    node.reload(
        http_config("127.0.0.1:0", 1024, &out),
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert_eq!(node.source_addr("h1"), Some(addr));
    assert_eq!(post(addr, "application/json", big).await.status(), 413);
    let quiet = tributary_config::load_yaml("capabilities: [CAPABILITY_DATA]\n").unwrap();
    node.reload(quiet, Duration::from_secs(10)).await.unwrap();
    let gone = reqwest::Client::new()
        .post(format!("http://{addr}/v1/events"))
        .body("{}")
        .send()
        .await;
    assert!(gone.is_err(), "the removed source still answers");
    node.shutdown(Duration::from_secs(10)).await.unwrap();
}

fn syslog_config(
    id: &str,
    listen: &str,
    transport: &str,
    out: &std::path::Path,
) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: {id}, syslog: {{listen: "{listen}", transport: {transport}}}}}]
sinks: [{{id: out_{id}, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_{id}, outputs: [{{sink: out_{id}}}]}}]
routes: [{{source: {id}, pipeline: pass_{id}}}]
"#,
        out.display()
    ))
    .unwrap()
}

/// Syslog over TCP: newline framing and octet-counting framing on separate connections both
/// deliver, with the parsed fields in the output.
#[tokio::test]
async fn syslog_tcp_delivers_newline_and_octet_counted_messages() {
    use tokio::io::AsyncWriteExt;
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        syslog_config("tcp1", "127.0.0.1:0", "TRANSPORT_TCP", &out),
        StartOptions::new("e2e-syslog-tcp", m.clone()),
    )
    .await
    .unwrap();
    let addr = node.source_addr("tcp1").expect("the syslog source listens");
    let mut a = adapters::tcp_client(addr).await.unwrap();
    a.write_all(b"<11>1 2026-12-25T10:00:00Z web1 nginx 42 ID1 - upstream timed out\n<14>Dec 25 10:00:01 web2 cron[7]: job done\n")
        .await
        .unwrap();
    a.shutdown().await.unwrap();
    let mut b = adapters::tcp_client(addr).await.unwrap();
    let framed = "<13>1 2026-12-25T10:00:02Z web3 app 1 - - counted frame";
    b.write_all(format!("{} {framed}", framed.len()).as_bytes())
        .await
        .unwrap();
    b.shutdown().await.unwrap();
    let lines = wait_for_lines(&out, 3).await;
    assert!(lines
        .iter()
        .any(|l| l.contains("upstream timed out") && l.contains("web1")));
    assert!(lines.iter().any(|l| l.contains("job done")));
    assert!(lines.iter().any(|l| l.contains("counted frame")));
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["source:tcp1"]),
        3
    );
}

/// Syslog over UDP: one datagram, one event.
#[tokio::test]
async fn syslog_udp_delivers_one_event_per_datagram() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        syslog_config("udp1", "127.0.0.1:0", "TRANSPORT_UDP", &out),
        StartOptions::new("e2e-syslog-udp", m.clone()),
    )
    .await
    .unwrap();
    let addr = node.source_addr("udp1").expect("the syslog source listens");
    let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for text in [
        "<11>1 2026-12-25T10:00:00Z h a 1 - - first datagram",
        "<9>1 2026-12-25T10:00:01Z h a 1 - - second datagram",
    ] {
        client.send_to(text.as_bytes(), addr).await.unwrap();
    }
    let lines = wait_for_lines(&out, 2).await;
    assert!(lines.iter().any(|l| l.contains("first datagram")));
    assert!(lines.iter().any(|l| l.contains("second datagram")));
    node.shutdown(Duration::from_secs(10)).await.unwrap();
}

/// A reload that only changes the size limit keeps the same bound socket; removing the source
/// closes it.
#[tokio::test]
async fn reload_keeps_a_syslog_socket_when_the_address_is_unchanged() {
    use tokio::io::AsyncWriteExt;
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        syslog_config("rl1", "127.0.0.1:0", "TRANSPORT_TCP", &out),
        StartOptions::new("e2e-syslog-reload", m.clone()),
    )
    .await
    .unwrap();
    let addr = node.source_addr("rl1").unwrap();
    let changed = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: rl1, syslog: {{listen: "127.0.0.1:0", transport: TRANSPORT_TCP, maxMessageBytes: 2048}}}}]
sinks: [{{id: out_rl1, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_rl1, outputs: [{{sink: out_rl1}}]}}]
routes: [{{source: rl1, pipeline: pass_rl1}}]
"#,
        out.display()
    ))
    .unwrap();
    node.reload(changed, Duration::from_secs(10)).await.unwrap();
    assert_eq!(node.source_addr("rl1"), Some(addr));
    let mut c = adapters::tcp_client(addr).await.unwrap();
    c.write_all(b"<14>1 2026-12-25T10:00:00Z h a 1 - - after reload\n")
        .await
        .unwrap();
    c.shutdown().await.unwrap();
    wait_for_lines(&out, 1).await;
    let quiet = tributary_config::load_yaml("capabilities: [CAPABILITY_DATA]\n").unwrap();
    node.reload(quiet, Duration::from_secs(10)).await.unwrap();
    assert!(
        adapters::tcp_client(addr).await.is_err(),
        "the removed source still accepts"
    );
    node.shutdown(Duration::from_secs(10)).await.unwrap();
}

fn tail_config(
    id: &str,
    dir: &std::path::Path,
    state: &std::path::Path,
    start: &str,
    out: &std::path::Path,
) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: {id}, fileTail: {{include: ["{}/*.log"], stateDir: "{}", start: {start}, pollInterval: "0.02s"}}}}]
sinks: [{{id: out_{id}, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_{id}, outputs: [{{sink: out_{id}}}]}}]
routes: [{{source: {id}, pipeline: pass_{id}}}]
"#,
        dir.display(),
        state.display(),
        out.display()
    ))
    .unwrap()
}

fn append(path: &std::path::Path, text: &str) {
    use std::io::Write as _;
    std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(path)
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
}

fn bodies(lines: &[String]) -> Vec<String> {
    let mut v: Vec<String> = lines
        .iter()
        .map(|l| {
            let j: serde_json::Value = serde_json::from_str(l).unwrap();
            j.to_string()
        })
        .collect();
    v.sort();
    v
}

fn has(lines: &[String], body: &str) -> bool {
    lines.iter().any(|l| l.contains(&format!("\"{body}\"")))
}

/// A tailed file: whole lines only (a partial line waits for its newline), a rename is followed to
/// the end of the old file and the new file at the old name is read, a truncation restarts the
/// file and is counted.
#[tokio::test]
async fn file_tail_follows_appends_rotation_and_truncation() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    std::fs::create_dir(&logs).unwrap();
    let out = dir.path().join("out.ndjson");
    std::fs::write(logs.join("a.log"), "one\ntwo\npart").unwrap();
    let node = Runtime::start(
        tail_config(
            "tail_a",
            &logs,
            &dir.path().join("state"),
            "START_POSITION_BEGINNING",
            &out,
        ),
        StartOptions::new("e2e-tail-a", m.clone()),
    )
    .await
    .unwrap();
    let lines = wait_for_lines(&out, 2).await;
    assert!(has(&lines, "one") && has(&lines, "two"));
    append(&logs.join("a.log"), "ial\n");
    let lines = wait_for_lines(&out, 3).await;
    assert!(has(&lines, "partial"), "a partial line is delivered whole");
    // Rotation: the old file is renamed (no pattern matches its new name) and still gains a line.
    std::fs::rename(logs.join("a.log"), logs.join("a.old")).unwrap();
    append(&logs.join("a.old"), "last\n");
    append(&logs.join("a.log"), "fresh\n");
    let lines = wait_for_lines(&out, 5).await;
    assert!(has(&lines, "last"), "the rotated file is read to its end");
    assert!(has(&lines, "fresh"), "the new file at the old name is read");
    // Truncation: the file becomes shorter than the position.
    std::fs::write(logs.join("a.log"), "x\n").unwrap();
    let lines = wait_for_lines(&out, 6).await;
    assert!(has(&lines, "x"));
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        metric(&m, "tributary_source_file_truncations_total", &["tail_a"]),
        1
    );
    assert_eq!(bodies(&wait_for_lines(&out, 6).await).len(), 6);
}

/// After a clean stop the checkpoint is exact: the next start reads only what was appended since,
/// no duplicates and no gap.
#[tokio::test]
async fn file_tail_resumes_from_its_checkpoint() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    std::fs::create_dir(&logs).unwrap();
    let state = dir.path().join("state");
    std::fs::write(logs.join("a.log"), "a1\na2\na3\n").unwrap();
    let out1 = dir.path().join("out1.ndjson");
    let node = Runtime::start(
        tail_config("tail_r", &logs, &state, "START_POSITION_BEGINNING", &out1),
        StartOptions::new("e2e-tail-r1", m.clone()),
    )
    .await
    .unwrap();
    wait_for_lines(&out1, 3).await;
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    append(&logs.join("a.log"), "b1\nb2\n");
    let out2 = dir.path().join("out2.ndjson");
    let node = Runtime::start(
        tail_config("tail_r", &logs, &state, "START_POSITION_BEGINNING", &out2),
        StartOptions::new("e2e-tail-r2", m.clone()),
    )
    .await
    .unwrap();
    wait_for_lines(&out2, 2).await;
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let second = std::fs::read_to_string(&out2).unwrap();
    let lines: Vec<String> = second.lines().map(str::to_owned).collect();
    assert_eq!(lines.len(), 2, "only the appended lines: {second}");
    assert!(has(&lines, "b1") && has(&lines, "b2"));
}

/// `END` skips what exists at the first start and delivers only what is appended.
#[tokio::test]
async fn file_tail_can_start_at_the_end() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    std::fs::create_dir(&logs).unwrap();
    std::fs::write(logs.join("a.log"), "old1\nold2\n").unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        tail_config(
            "tail_e",
            &logs,
            &dir.path().join("state"),
            "START_POSITION_END",
            &out,
        ),
        StartOptions::new("e2e-tail-e", m.clone()),
    )
    .await
    .unwrap();
    append(&logs.join("a.log"), "new1\n");
    let lines = wait_for_lines(&out, 1).await;
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert!(has(&lines, "new1"));
    assert_eq!(std::fs::read_to_string(&out).unwrap().lines().count(), 1);
}

/// A sink that waits for a gate before it accepts a write, and says when one is waiting.
struct HeldSink {
    waiting: tokio::sync::mpsc::UnboundedSender<()>,
    open: tokio::sync::watch::Receiver<bool>,
}

#[async_trait::async_trait]
impl tributary_runtime::BatchWriter for HeldSink {
    async fn write(
        &mut self,
        _batch: &tributary_proto::event::v1::EventBatch,
    ) -> Result<(), tributary_runtime::SinkError> {
        self.waiting.send(()).unwrap();
        self.open.wait_for(|o| *o).await.unwrap();
        Ok(())
    }
}

fn checkpoint_offsets(path: &std::path::Path) -> Vec<u64> {
    use prost::Message as _;
    let bytes = std::fs::read(path).unwrap_or_default();
    tributary_proto::runtime::prv::TailCheckpoint::decode(bytes.as_slice())
        .unwrap()
        .files
        .iter()
        .map(|f| f.offset)
        .collect()
}

/// The checkpoint moves only past events that are final: while the sink holds the lines it still
/// says 0, so a crash at that moment would read them again; once the sink takes them it says the
/// file length.
#[tokio::test]
async fn file_tail_checkpoint_waits_until_the_events_are_final() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    std::fs::create_dir(&logs).unwrap();
    let state = dir.path().join("state");
    std::fs::write(logs.join("a.log"), "l1\nl2\nl3\n").unwrap();
    let (waiting, mut writes) = tokio::sync::mpsc::unbounded_channel();
    let (gate, open) = tokio::sync::watch::channel(false);
    let writers: std::collections::HashMap<String, Box<dyn tributary_runtime::BatchWriter>> = [(
        "out_tail_g".to_owned(),
        Box::new(HeldSink { waiting, open }) as Box<dyn tributary_runtime::BatchWriter>,
    )]
    .into();
    let node = Runtime::start_with_sinks(
        tail_config(
            "tail_g",
            &logs,
            &state,
            "START_POSITION_BEGINNING",
            &dir.path().join("unused"),
        ),
        StartOptions::new("e2e-tail-g", m.clone()),
        writers,
    )
    .await
    .unwrap();
    writes.recv().await.expect("the sink never got the lines");
    let checkpoint = state.join("tail_g.tail");
    assert_eq!(
        checkpoint_offsets(&checkpoint),
        vec![0],
        "the checkpoint moved before the events were final"
    );
    gate.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while checkpoint_offsets(&checkpoint) != vec![9] {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the checkpoint never reached the end of the file");
    node.shutdown(Duration::from_secs(10)).await.unwrap();
}

fn stream_config(id: &str, source: &str, out: &std::path::Path) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: {id}, {source}}}]
sinks: [{{id: out_{id}, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_{id}, outputs: [{{sink: out_{id}}}]}}]
routes: [{{source: {id}, pipeline: pass_{id}}}]
"#,
        out.display()
    ))
    .unwrap()
}

fn events(lines: &[String]) -> Vec<serde_json::Value> {
    lines
        .iter()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// A TCP stream cut by a multiline breaker: a stack trace stays one event; the record still open
/// when the sender goes quiet is delivered after the flush time, and the peer address is recorded.
#[tokio::test]
async fn tcp_multiline_keeps_a_stack_trace_together_and_flushes_the_open_record_when_idle() {
    use tokio::io::AsyncWriteExt;
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        stream_config(
            "ml1",
            r#"tcp: {listen: "127.0.0.1:0", breaker: {multiline: {startPattern: '^\d{4}-\d{2}-\d{2}', flushAfter: "0.1s"}}}"#,
            &out,
        ),
        StartOptions::new("e2e-tcp-multiline", m.clone()),
    )
    .await
    .unwrap();
    let addr = node.source_addr("ml1").expect("the tcp source listens");
    let mut c = adapters::tcp_client(addr).await.unwrap();
    c.write_all(b"2026-12-27 boom\n  at a\n  at b\n2026-12-27 open\n  more\n")
        .await
        .unwrap();
    // The connection stays open: the first record is complete, the second is flushed when idle.
    let lines = wait_for_lines(&out, 2).await;
    let got = events(&lines);
    let bodies: Vec<&str> = got.iter().map(|e| e["body"].as_str().unwrap()).collect();
    assert_eq!(bodies[0], "2026-12-27 boom\n  at a\n  at b");
    assert_eq!(bodies[1], "2026-12-27 open\n  more");
    assert!(lines[0].contains("network.peer.address"));
    drop(c);
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["source:ml1"]),
        2
    );
}

/// JSON lines over TCP become structured bodies; a line that is not JSON is delivered as text and
/// flagged, never dropped.
#[tokio::test]
async fn tcp_json_format_structures_bodies_and_flags_what_does_not_parse() {
    use tokio::io::AsyncWriteExt;
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        stream_config(
            "js1",
            r#"tcp: {listen: "127.0.0.1:0", breaker: {json: {}}}"#,
            &out,
        ),
        StartOptions::new("e2e-tcp-json", m.clone()),
    )
    .await
    .unwrap();
    let addr = node.source_addr("js1").expect("the tcp source listens");
    let mut c = adapters::tcp_client(addr).await.unwrap();
    c.write_all(b"{\"user\":\"ann\",\"n\":3}\nnot json\n")
        .await
        .unwrap();
    c.shutdown().await.unwrap();
    let got = events(&wait_for_lines(&out, 2).await);
    let structured = got
        .iter()
        .find(|e| e["body"].is_object())
        .expect("a structured body");
    assert_eq!(structured["body"]["user"], "ann");
    assert_eq!(structured["body"]["n"], 3);
    let flagged = got
        .iter()
        .find(|e| e["body"] == "not json")
        .expect("the text record");
    assert!(flagged.to_string().contains("breaker.parse_error"));
    node.shutdown(Duration::from_secs(10)).await.unwrap();
}

/// A UDP datagram of CSV rows becomes one event per row with the declared column names.
#[tokio::test]
async fn udp_csv_rows_become_events_with_named_fields() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        stream_config(
            "csv1",
            r#"udp: {listen: "127.0.0.1:0", breaker: {csv: {columns: [ip, msg]}}}"#,
            &out,
        ),
        StartOptions::new("e2e-udp-csv", m.clone()),
    )
    .await
    .unwrap();
    let addr = node.source_addr("csv1").expect("the udp source listens");
    let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client
        .send_to(b"10.0.0.1,\"hello, world\"\n10.0.0.2,bye\n", addr)
        .await
        .unwrap();
    let got = events(&wait_for_lines(&out, 2).await);
    assert!(got
        .iter()
        .any(|e| e["body"]["ip"] == "10.0.0.1" && e["body"]["msg"] == "hello, world"));
    assert!(got
        .iter()
        .any(|e| e["body"]["ip"] == "10.0.0.2" && e["body"]["msg"] == "bye"));
    node.shutdown(Duration::from_secs(10)).await.unwrap();
}

/// A bad multiline pattern refuses the config at load, naming the source.
#[test]
fn a_breaker_that_cannot_compile_refuses_the_config() {
    let e = tributary_config::load_yaml(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{id: bad, tcp: {listen: "127.0.0.1:0", breaker: {multiline: {startPattern: "("}}}}]
sinks: [{id: o, file: {path: /tmp/x}}]
pipelines: [{id: p, outputs: [{sink: o}]}]
routes: [{source: bad, pipeline: p}]
"#,
    )
    .unwrap_err();
    assert!(e.to_string().contains("sources[bad]"), "{e}");
}

/// A tailed file cut by a multiline breaker: records are final only when closed, the checkpoint
/// stays before the open record across a restart, and nothing repeats or is lost.
#[tokio::test]
async fn file_tail_multiline_checkpoints_before_the_open_record() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("logs");
    std::fs::create_dir(&logs).unwrap();
    let out = dir.path().join("out.ndjson");
    let state = dir.path().join("state");
    let cfg = || {
        tributary_config::load_yaml(&format!(
            r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: mt, fileTail: {{include: ["{}/*.log"], stateDir: "{}", pollInterval: "0.02s", breaker: {{multiline: {{startPattern: '^E', flushAfter: "3600s"}}}}}}}}]
sinks: [{{id: out_mt, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_mt, outputs: [{{sink: out_mt}}]}}]
routes: [{{source: mt, pipeline: pass_mt}}]
"#,
            logs.display(),
            state.display(),
            out.display()
        ))
        .unwrap()
    };
    std::fs::write(logs.join("a.log"), "E1\n c1\nE2\n c2\n").unwrap();
    let node = Runtime::start(cfg(), StartOptions::new("e2e-tail-ml", m.clone()))
        .await
        .unwrap();
    let lines = wait_for_lines(&out, 1).await;
    assert!(lines[0].contains("E1\\n c1"));
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    // E2 was still open at the stop (flush time is an hour), so it was neither delivered nor
    // checkpointed: after the restart it is read again, closed by E3, and delivered once.
    append(&logs.join("a.log"), "E3\n");
    let node = Runtime::start(cfg(), StartOptions::new("e2e-tail-ml2", m.clone()))
        .await
        .unwrap();
    let lines = wait_for_lines(&out, 2).await;
    assert!(lines[1].contains("E2\\n c2"), "{lines:?}");
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(std::fs::read_to_string(&out).unwrap().lines().count(), 2);
}

/// A sample stage keeps exactly one event in N and the counting rule stays balanced: everything
/// it drops is counted with reason `filtered`, and the kept events carry the VRL edits after it.
#[tokio::test]
async fn sample_keeps_one_in_n_and_counts_every_dropped_event() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_s, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_s, file: {{path: "{}"}}}}]
pipelines:
  - id: main_s
    outputs: [{{sink: out_s}}]
    transforms:
      - sample: {{rate: 10}}
      - vrl: {{source: '.attributes.sampled = 10'}}
routes: [{{source: in_s, pipeline: main_s}}]
"#,
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-sample", m.clone()))
        .await
        .unwrap();
    let mut c = client(node.source_addr("in_s").unwrap()).await;
    c.export(request(200, "checkout")).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let got = lines(&out);
    assert_eq!(got.len(), 20);
    assert!(got.iter().all(|e| e["attributes"]["sampled"] == 10));
    let stage = "pipeline:main_s";
    assert_eq!(metric(&m, "tributary_events_received_total", &[stage]), 200);
    assert_eq!(metric(&m, "tributary_events_sent_total", &[stage]), 20);
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &[stage, "reason=\"filtered\""]
        ),
        180
    );
}

/// A sample rate of zero is refused at load, naming the field.
#[test]
fn a_sample_rate_of_zero_refuses_the_config() {
    let e = tributary_config::load_yaml(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{id: s, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks: [{id: o, file: {path: /tmp/x}}]
pipelines: [{id: p, outputs: [{sink: o}], transforms: [{sample: {rate: 0}}]}]
routes: [{source: s, pipeline: p}]
"#,
    )
    .unwrap_err();
    assert!(e.to_string().contains("rate"), "{e}");
}

fn stage_config(id: &str, transforms: &str, out: &std::path::Path) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_{id}, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_{id}, file: {{path: "{}"}}}}]
pipelines: [{{id: main_{id}, outputs: [{{sink: out_{id}}}], transforms: {transforms}}}]
routes: [{{source: in_{id}, pipeline: main_{id}}}]
"#,
        out.display()
    ))
    .unwrap()
}

/// Suppress passes the first event of a key and counts the repeats as dropped.
#[tokio::test]
async fn suppress_passes_the_first_event_of_a_key_and_counts_the_repeats() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = stage_config(
        "sup",
        r#"[{suppress: {keyField: attributes.svc, window: "3600s"}}]"#,
        &out,
    );
    let node = Runtime::start(cfg, StartOptions::new("e2e-suppress", m.clone()))
        .await
        .unwrap();
    let mut c = client(node.source_addr("in_sup").unwrap()).await;
    c.export(request(200, "checkout")).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(lines(&out).len(), 1);
    let stage = "pipeline:main_sup";
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &[stage, "reason=\"filtered\""]
        ),
        199
    );
}

/// Lookup enriches from a CSV file; a missing file refuses the start instead of running without
/// the table.
#[tokio::test]
async fn lookup_enriches_from_a_csv_table_and_a_missing_table_refuses_the_start() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let table = dir.path().join("teams.csv");
    std::fs::write(&table, "svc,team,pager\napi,payments,p1\n").unwrap();
    let transforms = |path: &std::path::Path| {
        format!(
            r#"[{{lookup: {{path: "{}", keyField: attributes.svc, matchColumn: svc}}}}]"#,
            path.display()
        )
    };
    let node = Runtime::start(
        stage_config("lk", &transforms(&table), &out),
        StartOptions::new("e2e-lookup", m.clone()),
    )
    .await
    .unwrap();
    let mut c = client(node.source_addr("in_lk").unwrap()).await;
    c.export(request(30, "checkout")).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let got = lines(&out);
    assert_eq!(got.len(), 30);
    assert!(got
        .iter()
        .all(|e| e["attributes"]["lookup.team"] == "payments"
            && e["attributes"]["lookup.pager"] == "p1"));

    let missing = dir.path().join("none.csv");
    let refused = Runtime::start(
        stage_config("lk2", &transforms(&missing), &out),
        StartOptions::new("e2e-lookup2", m.clone()),
    )
    .await;
    assert!(
        refused.is_err(),
        "a missing lookup table must refuse the start"
    );
}

/// One pipeline, three outputs: everything to an archive, errors only to an alert sink, and a
/// third whose filter matches nothing. Each sink keeps its own copy; the stage's counts stay
/// balanced with each extra copy counted as an event entering the stage.
#[tokio::test]
async fn outputs_fan_out_with_filters_and_the_counting_rule_balances() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let (all, errors, none) = (
        dir.path().join("all.ndjson"),
        dir.path().join("errors.ndjson"),
        dir.path().join("none.ndjson"),
    );
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_fo, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks:
  - {{id: all_fo, file: {{path: "{}"}}}}
  - {{id: errors_fo, file: {{path: "{}"}}}}
  - {{id: none_fo, file: {{path: "{}"}}}}
pipelines:
  - id: main_fo
    outputs:
      - {{sink: all_fo}}
      - {{sink: errors_fo, filter: '.severity_number >= 17'}}
      - {{sink: none_fo, filter: '.severity_number > 100'}}
routes: [{{source: in_fo, pipeline: main_fo}}]
"#,
        all.display(),
        errors.display(),
        none.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-fanout", m.clone()))
        .await
        .unwrap();
    let mut c = client(node.source_addr("in_fo").unwrap()).await;
    c.export(request(300, "checkout")).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(lines(&all).len(), 300);
    let errs = lines(&errors);
    assert_eq!(errs.len(), 100);
    assert!(errs
        .iter()
        .all(|e| e["severity_number"].as_i64().unwrap() >= 17));
    assert!(lines(&none).is_empty());
    // 300 events + 100 extra copies in, 400 copies out, nothing dropped.
    let stage = "pipeline:main_fo";
    assert_eq!(metric(&m, "tributary_events_received_total", &[stage]), 400);
    assert_eq!(metric(&m, "tributary_events_sent_total", &[stage]), 400);
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["sink:all_fo"]),
        300
    );
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["sink:errors_fo"]),
        100
    );
}

/// An event no output wants is dropped and counted as filtered, and the batch's window slot is
/// released: a second batch still flows.
#[tokio::test]
async fn an_event_that_matches_no_output_is_dropped_as_filtered_and_frees_its_slot() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_nm, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: only_nm, file: {{path: "{}"}}}}]
pipelines: [{{id: main_nm, outputs: [{{sink: only_nm, filter: '.severity_number == 17'}}]}}]
routes: [{{source: in_nm, pipeline: main_nm}}]
"#,
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-nomatch", m.clone()))
        .await
        .unwrap();
    let mut c = client(node.source_addr("in_nm").unwrap()).await;
    c.export(request(30, "a")).await.unwrap();
    c.export(request(30, "a")).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(lines(&out).len(), 20);
    let stage = "pipeline:main_nm";
    assert_eq!(metric(&m, "tributary_events_received_total", &[stage]), 60);
    assert_eq!(metric(&m, "tributary_events_sent_total", &[stage]), 20);
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &[stage, "reason=\"filtered\""]
        ),
        40
    );
}

/// The config check names an unknown output sink, a repeated one and a filter that does not
/// compile.
#[test]
fn outputs_are_checked_at_load() {
    let with = |outputs: &str| {
        tributary_config::load_yaml(&format!(
            r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: s, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: o, file: {{path: /tmp/x}}}}]
pipelines: [{{id: p, outputs: {outputs}}}]
routes: [{{source: s, pipeline: p}}]
"#
        ))
        .unwrap_err()
        .to_string()
    };
    assert!(with("[{sink: ghost}]").contains("unknown sink 'ghost'"));
    assert!(with("[{sink: o}, {sink: o}]").contains("more than once"));
    assert!(with("[{sink: o, filter: '!!!'}]").contains("pipelines[p].outputs[0].filter"));
    assert!(with("[]").contains("outputs"));
}

/// Usage accounting: bytes are counted where events enter (source) and leave (sink) with the
/// same measure, so the two agree, a fan-out copy is billed to its own sink, and a filtered-out
/// event adds no bytes.
#[tokio::test]
async fn usage_bytes_are_counted_at_sources_and_sinks_with_the_same_measure() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_u, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks:
  - {{id: a_u, file: {{path: "{}"}}}}
  - {{id: b_u, file: {{path: "{}"}}}}
pipelines: [{{id: main_u, outputs: [{{sink: a_u}}, {{sink: b_u}}]}}]
routes: [{{source: in_u, pipeline: main_u}}]
"#,
        dir.path().join("a.ndjson").display(),
        dir.path().join("b.ndjson").display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-usage", m.clone()))
        .await
        .unwrap();
    let mut c = client(node.source_addr("in_u").unwrap()).await;
    c.export(request(500, "checkout")).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let src = metric(&m, "tributary_bytes_received_total", &["source:in_u"]);
    let a = metric(&m, "tributary_bytes_sent_total", &["sink:a_u"]);
    let b = metric(&m, "tributary_bytes_sent_total", &["sink:b_u"]);
    assert!(
        src > 500 * 20,
        "a 500-event batch is more than 10 KB: {src}"
    );
    assert_eq!(a, b, "both copies are the same events");
    assert!(
        a.abs_diff(src) <= 64,
        "source {src} and sink {a} measure the same events"
    );
    assert_eq!(
        metric(&m, "tributary_bytes_sent_total", &["source:in_u"]),
        src,
        "everything a source accepted was handed to a pipeline"
    );
}

/// Serves one fixed Prometheus exposition body to every connection until the test ends.
async fn serve_exposition(body: &'static str) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                if s.read(&mut buf).await.is_err() {
                    return;
                }
                let reply = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/plain; version=0.0.4\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                // A client that hung up is not an error for the fixture.
                drop(s.write_all(reply.as_bytes()).await);
            });
        }
    });
    addr
}

/// Prometheus scrape: samples become metric events with kind, labels and `server.address`; a dead
/// target is counted as an error without stopping the live one; the counting rule holds.
#[tokio::test]
async fn prometheus_scrape_delivers_samples_and_counts_a_dead_target() {
    const BODY: &str =
        "# TYPE jobs_total counter\njobs_total{queue=\"a\"} 7\n# TYPE depth gauge\ndepth 3.5\n";
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let live = serve_exposition(BODY).await;
    let dead = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources:
  - id: scr
    prometheus_scrape:
      targets: ["http://{live}/metrics", "http://{dead}/metrics"]
      interval: 1s
      labels: {{env: test}}
sinks: [{{id: out_scr, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_scr, outputs: [{{sink: out_scr}}]}}]
routes: [{{source: scr, pipeline: pass_scr}}]
"#,
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-scrape", m.clone()))
        .await
        .unwrap();
    let lines = wait_for_lines(&out, 2).await;
    let jobs: serde_json::Value = lines
        .iter()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .find(|v| v["metric"]["name"] == "jobs_total")
        .expect("the counter sample was delivered");
    assert_eq!(jobs["metric"]["value"], 7.0);
    assert_eq!(jobs["metric"]["kind"], "counter");
    assert_eq!(jobs["attributes"]["queue"], "a");
    assert_eq!(jobs["attributes"]["env"], "test");
    assert_eq!(jobs["attributes"]["server.address"], live.to_string());
    // The dead target is counted as an error; bounded polling on the metric, no fixed delay.
    for _ in 0..600 {
        if metric(
            &m,
            "tributary_source_scrapes_total",
            &["source=\"scr\"", "result=\"error\""],
        ) > 0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        metric(
            &m,
            "tributary_source_scrapes_total",
            &["source=\"scr\"", "result=\"error\""]
        ) > 0,
        "the dead target is counted"
    );
    assert!(
        metric(
            &m,
            "tributary_source_scrapes_total",
            &["source=\"scr\"", "result=\"ok\""]
        ) > 0
    );
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let rx = metric(&m, "tributary_events_received_total", &["source:scr"]);
    let tx = metric(&m, "tributary_events_sent_total", &["source:scr"]);
    assert!(
        rx >= 2 && rx == tx,
        "every sample accepted was handed on: {rx}/{tx}"
    );
}

/// StatsD over UDP: lines become metric events (sampled counters scaled, tags as attributes);
/// unsupported lines are counted as invalid, so in = out + dropped.
#[tokio::test]
async fn statsd_delivers_metric_events_and_counts_refused_lines() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: sd, statsd: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_sd, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_sd, outputs: [{{sink: out_sd}}]}}]
routes: [{{source: sd, pipeline: pass_sd}}]
"#,
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-statsd", m.clone()))
        .await
        .unwrap();
    let addr = node.source_addr("sd").expect("the statsd source listens");
    let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client
        .send_to(
            b"hits:3|c|@0.1|#env:prod\nlatency:320|ms\nusers:5|s\nnot a metric\n",
            addr,
        )
        .await
        .unwrap();
    let lines = wait_for_lines(&out, 2).await;
    let rows: Vec<serde_json::Value> = lines
        .iter()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let hits = rows.iter().find(|r| r["metric"]["name"] == "hits").unwrap();
    assert_eq!(hits["metric"]["value"], 30.0);
    assert_eq!(hits["metric"]["kind"], "counter");
    assert_eq!(hits["attributes"]["env"], "prod");
    let lat = rows
        .iter()
        .find(|r| r["metric"]["name"] == "latency")
        .unwrap();
    assert_eq!(lat["metric"]["unit"], "ms");
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["source:sd"]),
        4
    );
    assert_eq!(metric(&m, "tributary_events_sent_total", &["source:sd"]), 2);
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &["source:sd", "reason=\"invalid\""]
        ),
        2
    );
}

fn aggregate_config(
    pipeline: &str,
    window: &str,
    out: &std::path::Path,
) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: sd, statsd: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_ag, file: {{path: "{}"}}}}]
pipelines:
  - id: {pipeline}
    outputs: [{{sink: out_ag}}]
    transforms:
      - aggregate:
          name: latency
          window: {window}
          groupBy: ["attributes.env"]
          valueField: metric.value
          functions: [FUNCTION_COUNT, FUNCTION_SUM, FUNCTION_MAX]
routes: [{{source: sd, pipeline: {pipeline}}}]
"#,
        out.display()
    ))
    .unwrap()
}

async fn send_statsd(node: &tributary_runtime::RunningNode, lines: &[u8]) {
    let addr = node.source_addr("sd").expect("the statsd source listens");
    let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.send_to(lines, addr).await.unwrap();
}

fn value_of(rows: &[serde_json::Value], name: &str, env: &str) -> f64 {
    rows.iter()
        .find(|r| r["metric"]["name"] == name && r["attributes"]["env"] == env)
        .unwrap_or_else(|| panic!("no {name} for {env}"))["metric"]["value"]
        .as_f64()
        .unwrap()
}

/// Open windows are emitted when the node drains, so a clean stop loses no rolled-up metric, and
/// the counting rule holds: absorbed events are `aggregated`, the emitted metrics enter and leave.
#[tokio::test]
async fn aggregate_windows_are_flushed_when_the_node_drains() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        aggregate_config("roll_drain", "3600s", &out),
        StartOptions::new("e2e-agg-drain", m.clone()),
    )
    .await
    .unwrap();
    send_statsd(&node, b"l:10|ms|#env:a\nl:30|ms|#env:a\nl:5|ms|#env:b\n").await;
    // The three samples are in the pipeline when its stage has counted them in.
    for _ in 0..600 {
        if metric(
            &m,
            "tributary_events_dropped_total",
            &["pipeline:roll_drain", "reason=\"aggregated\""],
        ) == 3
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let rows: Vec<serde_json::Value> = lines(&out);
    assert_eq!(rows.len(), 6, "two groups times count, sum and max");
    assert_eq!(value_of(&rows, "latency_count", "a"), 2.0);
    assert_eq!(value_of(&rows, "latency_sum", "a"), 40.0);
    assert_eq!(value_of(&rows, "latency_max", "a"), 30.0);
    assert_eq!(value_of(&rows, "latency_count", "b"), 1.0);
    let stage = "pipeline:roll_drain";
    assert_eq!(
        metric(&m, "tributary_events_received_total", &[stage]),
        3 + 6
    );
    assert_eq!(metric(&m, "tributary_events_sent_total", &[stage]), 6);
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &[stage, "reason=\"aggregated\""]
        ),
        3
    );
}

/// A window closes by itself on the tick, without new events and without a shutdown.
#[tokio::test]
async fn an_aggregate_window_closes_on_the_tick() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let node = Runtime::start(
        aggregate_config("roll_tick", "1s", &out),
        StartOptions::new("e2e-agg-tick", m.clone()),
    )
    .await
    .unwrap();
    send_statsd(&node, b"l:7|ms|#env:a\n").await;
    let lines = wait_for_lines(&out, 3).await;
    let rows: Vec<serde_json::Value> = lines
        .iter()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(value_of(&rows, "latency_count", "a"), 1.0);
    assert_eq!(value_of(&rows, "latency_sum", "a"), 7.0);
    node.shutdown(Duration::from_secs(10)).await.unwrap();
}

/// Prometheus remote write: a Snappy-compressed request becomes metric events; a body that is not
/// Snappy is a 400; stale samples are counted as filtered; the counting rule holds.
#[tokio::test]
async fn remote_write_delivers_samples_and_refuses_garbage() {
    use prost::Message as _;
    use tributary_proto::runtime::prv::{Label, Sample, TimeSeries, WriteRequest};
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: rw, prometheusRemoteWrite: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_rw, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_rw, outputs: [{{sink: out_rw}}]}}]
routes: [{{source: rw, pipeline: pass_rw}}]
"#,
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-rw", m.clone()))
        .await
        .unwrap();
    let addr = node
        .source_addr("rw")
        .expect("the remote-write source listens");
    let label = |n: &str, v: &str| Label {
        name: n.into(),
        value: v.into(),
    };
    let req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![label("__name__", "jobs_total"), label("queue", "a")],
            samples: vec![
                Sample {
                    value: 7.0,
                    timestamp: 1_700_000_000_000,
                },
                Sample {
                    value: f64::NAN,
                    timestamp: 1_700_000_001_000,
                },
            ],
        }],
    };
    let body = snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .unwrap();
    let http = reqwest::Client::new();
    let url = format!("http://{addr}/api/v1/write");
    let ok = http.post(&url).body(body).send().await.unwrap();
    assert_eq!(ok.status(), 204);
    let bad = http
        .post(&url)
        .body("not snappy at all")
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);
    let lines = wait_for_lines(&out, 1).await;
    let row: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
    assert_eq!(row["metric"]["name"], "jobs_total");
    assert_eq!(row["metric"]["kind"], "counter");
    assert_eq!(row["metric"]["value"], 7.0);
    assert_eq!(row["attributes"]["queue"], "a");
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["source:rw"]),
        2
    );
    assert_eq!(metric(&m, "tributary_events_sent_total", &["source:rw"]), 1);
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &["source:rw", "reason=\"filtered\""]
        ),
        1
    );
}

/// Host metrics read the real host: memory and CPU metrics arrive with plausible values and the
/// configured label, and the counting rule holds.
#[tokio::test]
async fn host_metrics_report_the_real_host() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources:
  - id: host
    hostMetrics: {{interval: 1s, collectors: [COLLECTOR_MEMORY, COLLECTOR_CPU], labels: {{env: test}}}}
sinks: [{{id: out_host, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_host, outputs: [{{sink: out_host}}]}}]
routes: [{{source: host, pipeline: pass_host}}]
"#,
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-host", m.clone()))
        .await
        .unwrap();
    let lines = wait_for_lines(&out, 3).await;
    let rows: Vec<serde_json::Value> = lines
        .iter()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let used = rows
        .iter()
        .find(|r| {
            r["metric"]["name"] == "system.memory.usage"
                && r["attributes"]["system.memory.state"] == "used"
        })
        .expect("memory usage reported");
    assert!(used["metric"]["value"].as_f64().unwrap() > 0.0);
    assert_eq!(used["metric"]["unit"], "By");
    assert_eq!(used["attributes"]["env"], "test");
    assert!(used["attributes"].get("host.name").is_some());
    let cpu = rows
        .iter()
        .find(|r| r["metric"]["name"] == "system.cpu.utilization")
        .expect("cpu reported");
    let v = cpu["metric"]["value"].as_f64().unwrap();
    assert!((0.0..=1.0).contains(&v), "a ratio: {v}");
    assert!(rows
        .iter()
        .all(|r| r["attributes"].get("system.device").is_none()));
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let rx = metric(&m, "tributary_events_received_total", &["source:host"]);
    assert!(rx >= 3);
    assert_eq!(
        rx,
        metric(&m, "tributary_events_sent_total", &["source:host"])
    );
}

/// Kubernetes logs: CRI lines of two pods are read from a kubelet-style tree; partial lines are
/// joined, the line time is the event time, the path names the pod, a namespace filter keeps the
/// other namespace out, and the counting rule holds.
#[tokio::test]
async fn kubernetes_logs_reads_cri_lines_and_describes_the_pod() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let pods = dir.path().join("pods");
    for (pod_dir, container, text) in [
        (
            "shop_cart-1_uid-a",
            "web",
            "2026-12-27T10:00:00.5Z stdout P hello \n2026-12-27T10:00:00.6Z stdout F world\n2026-12-27T10:00:01Z stderr F oops\n",
        ),
        (
            "other_db-1_uid-b",
            "pg",
            "2026-12-27T10:00:00Z stdout F not wanted\n",
        ),
    ] {
        let d = pods.join(pod_dir).join(container);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("0.log"), text).unwrap();
    }
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources:
  - id: kube
    kubernetesLogs: {{path: "{}", stateDir: "{}", namespaces: [shop], pollInterval: 0.05s}}
sinks: [{{id: out_k, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_k, outputs: [{{sink: out_k}}]}}]
routes: [{{source: kube, pipeline: pass_k}}]
"#,
        pods.display(),
        dir.path().join("state").display(),
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-kube", m.clone()))
        .await
        .unwrap();
    let lines = wait_for_lines(&out, 2).await;
    let rows: Vec<serde_json::Value> = lines
        .iter()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let first = rows
        .iter()
        .find(|r| r["body"] == "hello world")
        .expect("partials joined");
    assert_eq!(first["time_unix_nano"], 1_798_365_600_500_000_000_u64);
    assert_eq!(first["attributes"]["k8s.namespace.name"], "shop");
    assert_eq!(first["attributes"]["k8s.pod.name"], "cart-1");
    assert_eq!(first["attributes"]["k8s.container.name"], "web");
    assert_eq!(first["attributes"]["log.iostream"], "stdout");
    let err = rows.iter().find(|r| r["body"] == "oops").unwrap();
    assert_eq!(err["attributes"]["log.iostream"], "stderr");
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(lines.len(), 2, "the other namespace is not read");
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["source:kube"]),
        2
    );
    assert_eq!(
        metric(&m, "tributary_events_sent_total", &["source:kube"]),
        2
    );
}

/// A fake Kubernetes API server: answers each GET by calling `reply(path_with_query, token)`; a
/// request without the expected bearer token is a 401.
async fn fake_api(
    token: &'static str,
    reply: impl Fn(&str) -> String + Send + Sync + 'static,
) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let reply = std::sync::Arc::new(reply);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let reply = reply.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let Ok(n) = s.read(&mut buf).await else {
                    return;
                };
                let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                let path = request
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_owned();
                let authorized = request
                    .to_lowercase()
                    .contains(&format!("authorization: bearer {token}"));
                let (status, body) = if authorized {
                    ("200 OK", reply(&path))
                } else {
                    ("401 Unauthorized", String::new())
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                drop(s.write_all(response.as_bytes()).await);
            });
        }
    });
    addr
}

/// Kubernetes events: the first list only records what exists; an event that appears later is
/// delivered once with its severity and object; the bearer token is sent; the counting rule holds.
#[tokio::test]
async fn kubernetes_events_deliver_only_what_appears_after_the_first_list() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "secret-token\n").unwrap();
    let out = dir.path().join("out.ndjson");
    let item = |uid: &str, msg: &str, kind: &str| {
        serde_json::json!({
            "metadata": {"uid": uid, "resourceVersion": "1", "name": uid, "namespace": "shop"},
            "type": kind, "reason": "BackOff", "message": msg,
            "involvedObject": {"kind": "Pod", "name": "cart-1"},
            "lastTimestamp": "2026-12-27T10:00:00Z"
        })
    };
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen_calls = calls.clone();
    let addr = fake_api("secret-token", move |path| {
        assert!(path.starts_with("/api/v1/events"), "{path}");
        let n = seen_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut items = vec![item("old", "already there", "Normal")];
        if n >= 1 {
            items.push(item("new", "Back-off restarting", "Warning"));
        }
        serde_json::json!({"items": items, "metadata": {}}).to_string()
    })
    .await;
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources:
  - id: ev
    kubernetesEvents: {{api: {{url: "http://{addr}", tokenFile: "{}"}}, interval: 1s}}
sinks: [{{id: out_ev, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_ev, outputs: [{{sink: out_ev}}]}}]
routes: [{{source: ev, pipeline: pass_ev}}]
"#,
        token.display(),
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-kube-events", m.clone()))
        .await
        .unwrap();
    let lines = wait_for_lines(&out, 1).await;
    let row: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
    assert_eq!(row["body"], "Back-off restarting");
    assert_eq!(row["severity_number"], 13);
    assert_eq!(row["attributes"]["k8s.object.name"], "cart-1");
    assert_eq!(row["attributes"]["k8s.event.reason"], "BackOff");
    // One more list happens before shutdown only if we wait for it; the dedup is proven by the
    // set: after at least three lists the event is still delivered exactly once.
    for _ in 0..600 {
        if calls.load(std::sync::atomic::Ordering::SeqCst) >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(
        lines_count(&out),
        1,
        "the old event and the repeat were not delivered"
    );
    assert_eq!(
        metric(&m, "tributary_events_received_total", &["source:ev"]),
        1
    );
    assert!(
        metric(
            &m,
            "tributary_source_scrapes_total",
            &["source=\"ev\"", "result=\"ok\""]
        ) >= 3
    );
}

fn lines_count(path: &std::path::Path) -> usize {
    lines(path).len()
}

/// Kubernetes metrics: the kubelet summary read through the API server's node proxy becomes node
/// and pod gauges. The node name comes from an environment variable cargo sets for every test.
#[tokio::test]
async fn kubernetes_metrics_read_the_node_summary_through_the_api_proxy() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "tok").unwrap();
    let out = dir.path().join("out.ndjson");
    let node_name = std::env::var("CARGO_PKG_NAME").unwrap();
    let expected = format!("/api/v1/nodes/{node_name}/proxy/stats/summary");
    let addr = fake_api("tok", move |path| {
        assert_eq!(path, expected);
        serde_json::json!({
            "node": {"nodeName": "n1", "cpu": {"usageNanoCores": 2_000_000_000u64}, "memory": {"workingSetBytes": 1000}},
            "pods": [{"podRef": {"name": "cart-1", "namespace": "shop", "uid": "u1"},
                      "cpu": {"usageNanoCores": 500_000_000u64}, "memory": {"workingSetBytes": 64}}]
        })
        .to_string()
    })
    .await;
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources:
  - id: km
    kubernetesMetrics: {{api: {{url: "http://{addr}", tokenFile: "{}"}}, nodeNameEnv: CARGO_PKG_NAME, interval: 1s}}
sinks: [{{id: out_km, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_km, outputs: [{{sink: out_km}}]}}]
routes: [{{source: km, pipeline: pass_km}}]
"#,
        token.display(),
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-kube-metrics", m.clone()))
        .await
        .unwrap();
    let lines = wait_for_lines(&out, 4).await;
    let rows: Vec<serde_json::Value> = lines
        .iter()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let pod_cpu = rows
        .iter()
        .find(|r| r["metric"]["name"] == "k8s.pod.cpu.usage")
        .unwrap();
    assert_eq!(pod_cpu["metric"]["value"], 0.5);
    assert_eq!(pod_cpu["attributes"]["k8s.pod.name"], "cart-1");
    let node_cpu = rows
        .iter()
        .find(|r| r["metric"]["name"] == "k8s.node.cpu.usage")
        .unwrap();
    assert_eq!(node_cpu["metric"]["value"], 2.0);
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let rx = metric(&m, "tributary_events_received_total", &["source:km"]);
    assert_eq!(
        rx,
        metric(&m, "tributary_events_sent_total", &["source:km"])
    );
}

type Captured = std::sync::Arc<std::sync::Mutex<Vec<(String, String, Vec<u8>)>>>;

/// A fake HTTP receiver: records (path, lower-cased headers, body) of each POST and answers with
/// the status `status(n)` chosen for the n-th request.
async fn fake_receiver(
    status: impl Fn(usize) -> u16 + Send + Sync + 'static,
) -> (std::net::SocketAddr, Captured) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let captured: Captured = Default::default();
    let seen = captured.clone();
    let status = std::sync::Arc::new(status);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let (seen, status) = (seen.clone(), status.clone());
            tokio::spawn(async move {
                let mut data = Vec::new();
                let mut buf = vec![0u8; 65536];
                let (head_end, length) = loop {
                    let Ok(n) = s.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    data.extend_from_slice(&buf[..n]);
                    if let Some(p) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&data[..p]).to_lowercase();
                        let length = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length: "))
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        break (p + 4, length);
                    }
                };
                while data.len() < head_end + length {
                    let Ok(n) = s.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    data.extend_from_slice(&buf[..n]);
                }
                // The request line keeps its case (paths and queries are case-sensitive); the
                // headers are lowercased for matching.
                let raw = String::from_utf8_lossy(&data[..head_end]).into_owned();
                let head = raw.to_lowercase();
                let path = raw.split_whitespace().nth(1).unwrap_or_default().to_owned();
                let n = {
                    let mut g = seen.lock().unwrap();
                    g.push((path, head, data[head_end..head_end + length].to_vec()));
                    g.len()
                };
                let code = status(n);
                let reply =
                    format!("HTTP/1.1 {code} X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                drop(s.write_all(reply.as_bytes()).await);
            });
        }
    });
    (addr, captured)
}

fn http_sink_config(
    url: &str,
    extra: &str,
    source: &str,
    out_dead: &std::path::Path,
) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
{source}
sinks:
  - id: net
    retry: {{initialBackoff: "0.001s", maxBackoff: "0.005s", maxAttempts: 4}}
    deadLetterPath: "{}"
    http: {{url: "{url}", {extra}}}
pipelines: [{{id: pass_h, outputs: [{{sink: net}}]}}]
routes: [{{source: in_h, pipeline: pass_h}}]
"#,
        out_dead.display()
    ))
    .unwrap()
}

/// Loki push over HTTP: the request has the right path, headers and body; a 503 is retried until
/// the receiver accepts; nothing is dead-lettered.
#[tokio::test]
async fn http_sink_posts_loki_and_retries_a_503() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let dead = dir.path().join("dead.ndjson");
    let (addr, captured) = fake_receiver(|n| if n <= 2 { 503 } else { 204 }).await;
    let cfg = http_sink_config(
        &format!("http://{addr}/loki/api/v1/push"),
        r#"format: FORMAT_LOKI_PUSH, headers: {x-scope-orgid: acme}, labels: {env: prod}"#,
        r#"sources: [{id: in_h, http: {listen: "127.0.0.1:0"}}]"#,
        &dead,
    );
    let node = Runtime::start(cfg, StartOptions::new("e2e-http-loki", m.clone()))
        .await
        .unwrap();
    let src = node.source_addr("in_h").unwrap();
    let r = reqwest::Client::new()
        .post(format!("http://{src}/v1/events"))
        .body(r#"{"message":"hello loki"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
    for _ in 0..600 {
        if captured.lock().unwrap().len() >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let got = captured.lock().unwrap().clone();
    assert_eq!(got.len(), 3, "two 503s then the accepted attempt");
    let (path, head, body) = &got[2];
    assert_eq!(path, "/loki/api/v1/push");
    assert!(
        head.contains("x-scope-orgid: acme") && head.contains("content-type: application/json")
    );
    let v: serde_json::Value = serde_json::from_slice(body).unwrap();
    assert_eq!(v["streams"][0]["stream"]["env"], "prod");
    assert!(v["streams"][0]["values"][0][1]
        .as_str()
        .unwrap()
        .contains("hello loki"));
    assert!(!dead.exists() || std::fs::read_to_string(&dead).unwrap().is_empty());
    assert_eq!(metric(&m, "tributary_events_sent_total", &["sink:net"]), 1);
}

/// A 400 is permanent: no retry, the batch is dead-lettered with the reason.
#[tokio::test]
async fn http_sink_dead_letters_a_4xx_without_retrying() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let dead = dir.path().join("dead.ndjson");
    let (addr, captured) = fake_receiver(|_| 400).await;
    let cfg = http_sink_config(
        &format!("http://{addr}/ingest"),
        "format: FORMAT_NDJSON, compression: COMPRESSION_GZIP",
        r#"sources: [{id: in_h, http: {listen: "127.0.0.1:0"}}]"#,
        &dead,
    );
    let node = Runtime::start(cfg, StartOptions::new("e2e-http-400", m.clone()))
        .await
        .unwrap();
    let src = node.source_addr("in_h").unwrap();
    reqwest::Client::new()
        .post(format!("http://{src}/v1/events"))
        .body(r#"{"message":"nope"}"#)
        .send()
        .await
        .unwrap();
    for _ in 0..600 {
        if dead.exists()
            && !std::fs::read_to_string(&dead)
                .unwrap_or_default()
                .is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(captured.lock().unwrap().len(), 1, "a 4xx is not retried");
    {
        use std::io::Read as _;
        let got = captured.lock().unwrap();
        assert!(got[0].1.contains("content-encoding: gzip"));
        let mut text = String::new();
        flate2::read::GzDecoder::new(got[0].2.as_slice())
            .read_to_string(&mut text)
            .unwrap();
        assert!(text.contains("nope"), "the gzip body is the NDJSON event");
    }
    let text = std::fs::read_to_string(&dead).unwrap();
    assert!(text.contains("400"), "{text}");
}

/// Remote write end to end: node A turns StatsD samples into a remote-write request through the
/// http sink, node B receives it with the remote-write source and writes the metrics to a file.
#[tokio::test]
async fn remote_write_travels_from_the_http_sink_to_the_remote_write_source() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let b = Runtime::start(
        tributary_config::load_yaml(&format!(
            r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: rw_b, prometheusRemoteWrite: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_b, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_b, outputs: [{{sink: out_b}}]}}]
routes: [{{source: rw_b, pipeline: pass_b}}]
"#,
            out.display()
        ))
        .unwrap(),
        StartOptions::new("e2e-rw-b", m.clone()),
    )
    .await
    .unwrap();
    let url = format!("http://{}/api/v1/write", b.source_addr("rw_b").unwrap());
    let a = Runtime::start(
        tributary_config::load_yaml(&format!(
            r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: sd_a, statsd: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: net_a, http: {{url: "{url}", format: FORMAT_PROMETHEUS_REMOTE_WRITE}}}}]
pipelines: [{{id: pass_a, outputs: [{{sink: net_a}}]}}]
routes: [{{source: sd_a, pipeline: pass_a}}]
"#
        ))
        .unwrap(),
        StartOptions::new("e2e-rw-a", m.clone()),
    )
    .await
    .unwrap();
    let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client
        .send_to(b"jobs.done:7|c|#queue:a\n", a.source_addr("sd_a").unwrap())
        .await
        .unwrap();
    let lines = wait_for_lines(&out, 1).await;
    let row: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
    assert_eq!(
        row["metric"]["name"], "jobs_done",
        "dots became underscores"
    );
    assert_eq!(row["metric"]["value"], 7.0);
    assert_eq!(row["attributes"]["queue"], "a");
    a.shutdown(Duration::from_secs(10)).await.unwrap();
    b.shutdown(Duration::from_secs(10)).await.unwrap();
}

fn syslog_sink_config(
    id: &str,
    sink: &str,
    attempts: u32,
    dead: &std::path::Path,
) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_s, http: {{listen: "127.0.0.1:0"}}}}]
sinks:
  - id: {id}
    retry: {{initialBackoff: "0.05s", maxBackoff: "0.05s", maxAttempts: {attempts}}}
    deadLetterPath: "{}"
    syslog: {{{sink}}}
pipelines: [{{id: pass_s, outputs: [{{sink: {id}}}]}}]
routes: [{{source: in_s, pipeline: pass_s}}]
"#,
        dead.display()
    ))
    .unwrap()
}

async fn post_event(node: &tributary_runtime::RunningNode, body: &str) {
    let src = node.source_addr("in_s").unwrap();
    let r = reqwest::Client::new()
        .post(format!("http://{src}/v1/events"))
        .body(body.to_owned())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
}

/// Reads one octet-counted frame (RFC 6587) off a stream.
async fn read_frame(s: &mut tokio::net::TcpStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut len = String::new();
    loop {
        let b = s.read_u8().await.unwrap();
        if b == b' ' {
            break;
        }
        len.push(b as char);
    }
    let mut buf = vec![0u8; len.parse().unwrap()];
    s.read_exact(&mut buf).await.unwrap();
    String::from_utf8(buf).unwrap()
}

/// Events leave as octet-counted RFC 5424 messages; the receiver starting after the first failed
/// connection is covered by the retry (the batch is delivered once it is up, nothing dead-lettered).
#[tokio::test]
async fn syslog_sink_delivers_rfc5424_over_tcp_once_the_receiver_is_up() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let dead = dir.path().join("dead.ndjson");
    // Reserve a port, then free it so the first connection attempts are refused.
    let port = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    };
    let cfg = syslog_sink_config(
        "syslog_tcp",
        &format!(r#"endpoint: "127.0.0.1:{port}", appName: shipper, facility: 16"#),
        100,
        &dead,
    );
    let node = Runtime::start(cfg, StartOptions::new("e2e-syslog-tcp", m.clone()))
        .await
        .unwrap();
    post_event(
        &node,
        r#"{"message":"disk full","level":"error","host.name":"web1"}"#,
    )
    .await;
    for _ in 0..600 {
        if metric(&m, "tributary_sink_retries_total", &["sink:syslog_tcp"]) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(metric(&m, "tributary_sink_retries_total", &["sink:syslog_tcp"]) >= 1);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .unwrap();
    let (mut stream, _) = listener.accept().await.unwrap();
    let frame = read_frame(&mut stream).await;
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    // facility 16 (local0) * 8 + severity 3 (error)
    assert!(frame.starts_with("<131>1 "), "{frame}");
    assert!(
        frame.contains(" web1 shipper - - [attributes@32473 "),
        "{frame}"
    );
    assert!(frame.ends_with("] disk full"), "{frame}");
    assert!(!dead.exists() || std::fs::read_to_string(&dead).unwrap().is_empty());
    assert_eq!(
        metric(&m, "tributary_events_sent_total", &["sink:syslog_tcp"]),
        1
    );
}

/// One datagram per event over UDP.
#[tokio::test]
async fn syslog_sink_sends_one_datagram_per_event_over_udp() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let dead = dir.path().join("dead.ndjson");
    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let cfg = syslog_sink_config(
        "syslog_udp",
        &format!(
            r#"endpoint: "{}", transport: TRANSPORT_UDP"#,
            socket.local_addr().unwrap()
        ),
        4,
        &dead,
    );
    let node = Runtime::start(cfg, StartOptions::new("e2e-syslog-udp", m.clone()))
        .await
        .unwrap();
    post_event(&node, r#"{"message":"hello udp"}"#).await;
    let mut buf = vec![0u8; 2048];
    let n = socket.recv(&mut buf).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let msg = String::from_utf8(buf[..n].to_vec()).unwrap();
    // facility 1 (user, default) * 8 + severity 6 (unspecified reads as informational)
    assert!(msg.starts_with("<14>1 "), "{msg}");
    assert!(msg.contains(" tributary - - "), "{msg}");
    assert!(msg.ends_with("hello udp"), "{msg}");
}

/// Syslog carries logs only: a metric batch is dead-lettered once, not retried.
#[tokio::test]
async fn syslog_sink_refuses_metric_events_permanently() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let dead = dir.path().join("dead.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_s, statsd: {{listen: "127.0.0.1:0"}}}}]
sinks:
  - id: syslog_met
    retry: {{initialBackoff: "0.001s", maxBackoff: "0.005s", maxAttempts: 4}}
    deadLetterPath: "{}"
    syslog: {{endpoint: "127.0.0.1:9"}}
pipelines: [{{id: pass_m, outputs: [{{sink: syslog_met}}]}}]
routes: [{{source: in_s, pipeline: pass_m}}]
"#,
        dead.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("e2e-syslog-metrics", m.clone()))
        .await
        .unwrap();
    let addr = node.source_addr("in_s").unwrap();
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    udp.send_to(b"jobs:1|c", addr).await.unwrap();
    for _ in 0..600 {
        if dead.exists()
            && !std::fs::read_to_string(&dead)
                .unwrap_or_default()
                .is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    assert!(std::fs::read_to_string(&dead)
        .unwrap()
        .contains("carries log events only"));
    assert_eq!(
        metric(&m, "tributary_sink_retries_total", &["sink:syslog_met"]),
        0
    );
}

/// ClickHouse is the NDJSON format with its INSERT in the query string: the query reaches the
/// server untouched and each line is one JSONEachRow row.
#[tokio::test]
async fn http_sink_keeps_the_query_string_for_a_clickhouse_insert() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let dead = dir.path().join("dead.ndjson");
    let (addr, captured) = fake_receiver(|_| 200).await;
    let cfg = http_sink_config(
        &format!("http://{addr}/?query=INSERT%20INTO%20logs%20FORMAT%20JSONEachRow&input_format_skip_unknown_fields=1"),
        "format: FORMAT_NDJSON",
        r#"sources: [{id: in_h, http: {listen: "127.0.0.1:0"}}]"#,
        &dead,
    );
    let node = Runtime::start(cfg, StartOptions::new("e2e-http-clickhouse", m.clone()))
        .await
        .unwrap();
    let src = node.source_addr("in_h").unwrap();
    reqwest::Client::new()
        .post(format!("http://{src}/v1/events"))
        .body(r#"{"message":"row one"}"#)
        .send()
        .await
        .unwrap();
    for _ in 0..600 {
        if !captured.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let got = captured.lock().unwrap().clone();
    let (path, _, body) = &got[0];
    assert_eq!(
        path,
        "/?query=INSERT%20INTO%20logs%20FORMAT%20JSONEachRow&input_format_skip_unknown_fields=1"
    );
    let row: serde_json::Value =
        serde_json::from_slice(body.split(|b| *b == b'\n').next().unwrap()).unwrap();
    assert_eq!(row["body"], "row one");
}

fn object_source_config(
    id: &str,
    dir: &std::path::Path,
    state: &std::path::Path,
    out: &std::path::Path,
) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: arch_{id}, objectStore: {{url: "file://{}", stateDir: "{}", interval: "1s"}}}}]
sinks: [{{id: out_o_{id}, file: {{path: "{}"}}}}]
pipelines: [{{id: pass_o_{id}, outputs: [{{sink: out_o_{id}}}]}}]
routes: [{{source: arch_{id}, pipeline: pass_o_{id}}}]
"#,
        dir.display(),
        state.display(),
        out.display()
    ))
    .unwrap()
}

/// Lines of the output file, once at least `n` are there.
async fn wait_lines(out: &std::path::Path, n: usize) -> Vec<serde_json::Value> {
    for _ in 0..1000 {
        let lines: Vec<serde_json::Value> = std::fs::read_to_string(out)
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        if lines.len() >= n {
            return lines;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("fewer than {n} events arrived");
}

/// The object-store archive replays through a pipeline: a Parquet object round-trips (resource,
/// attributes, ids), gzip JSON lines are read with a bad line counted, an unknown extension is
/// skipped, and after a restart only a new object is delivered.
#[tokio::test]
async fn object_store_source_replays_an_archive_and_remembers_what_it_delivered() {
    use std::io::Write as _;
    use tributary_proto::event::v1::{value::Kind, Event, EventBatch, Value};
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let (arch, state, out) = (
        dir.path().join("archive"),
        dir.path().join("state"),
        dir.path().join("out.ndjson"),
    );
    std::fs::create_dir_all(arch.join("dt=2026-12-28")).unwrap();
    let text = |s: &str| Value {
        kind: Some(Kind::StringValue(s.to_owned())),
    };
    let batch = EventBatch {
        id: "B".into(),
        source: "app".into(),
        sequence: 0,
        resource: [("service.name".to_owned(), text("api"))].into(),
        events: vec![Event {
            time_unix_nano: 1_700_000_000_000_000_001,
            severity_number: 17,
            severity_text: "ERROR".into(),
            body: Some(text("boom")),
            attributes: [("host".to_owned(), text("web1"))].into(),
            trace_id: vec![0xab; 16].into(),
            span_id: vec![1; 8].into(),
            ..Default::default()
        }],
    };
    std::fs::write(
        arch.join("dt=2026-12-28/a.parquet"),
        tributary_runtime::adapters::parquet::encode(&batch).unwrap(),
    )
    .unwrap();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(b"{\"message\":\"from gzip\",\"level\":\"warn\"}\nnot json\n")
        .unwrap();
    std::fs::write(arch.join("b.ndjson.gz"), gz.finish().unwrap()).unwrap();
    std::fs::write(arch.join("c.csv"), "ignored").unwrap();

    let cfg = object_source_config("one", &arch, &state, &out);
    let node = Runtime::start(cfg, StartOptions::new("e2e-object-1", m.clone()))
        .await
        .unwrap();
    let lines = wait_lines(&out, 2).await;
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    let archived = lines.iter().find(|l| l["body"] == "boom").unwrap();
    assert_eq!(archived["time_unix_nano"], 1_700_000_000_000_000_001u64);
    assert_eq!(archived["severity_text"], "ERROR");
    assert_eq!(archived["attributes"]["host"], "web1");
    assert_eq!(archived["resource"]["service.name"], "api");
    assert_eq!(archived["trace_id"], "ab".repeat(16));
    let gzipped = lines.iter().find(|l| l["body"] == "from gzip").unwrap();
    assert_eq!(gzipped["severity_number"], 13);
    assert_eq!(lines.len(), 2);
    assert_eq!(
        metric(
            &m,
            "tributary_events_dropped_total",
            &["source:arch_one", "invalid"]
        ),
        1
    );
    assert_eq!(
        metric(&m, "tributary_source_objects_total", &["arch_one", "ok"]),
        2
    );
    assert_eq!(
        metric(
            &m,
            "tributary_source_objects_total",
            &["arch_one", "skipped"]
        ),
        1
    );

    // A restart delivers nothing again; a new object is delivered alone.
    std::fs::write(arch.join("d.ndjson"), "{\"message\":\"later\"}\n").unwrap();
    let node = Runtime::start(
        object_source_config("one", &arch, &state, &out),
        StartOptions::new("e2e-object-2", m.clone()),
    )
    .await
    .unwrap();
    wait_lines(&out, 3).await;
    node.shutdown(Duration::from_secs(10)).await.unwrap();
    // The drain has finished, so a repeated delivery would be in the file by now.
    let lines: Vec<serde_json::Value> = std::fs::read_to_string(&out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 3, "only the new object was delivered");
    assert_eq!(lines[2]["body"], "later");
}
