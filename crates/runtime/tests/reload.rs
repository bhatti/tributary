// SPDX-License-Identifier: AGPL-3.0-or-later

//! End-to-end reload tests: blue/green generations under load, a failed reload, a moved source and a
//! durable queue handed to the new generation.

mod common;

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use std::time::Duration;
use tributary_runtime::{install_metrics, Runtime, StartOptions};

use common::*;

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
