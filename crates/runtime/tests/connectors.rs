// SPDX-License-Identifier: AGPL-3.0-or-later

//! End-to-end connector tests: Prometheus scrape, statsd, remote write, host metrics, Kubernetes and
//! object-store sources.

mod common;

use std::time::Duration;
use tributary_runtime::{install_metrics, Runtime, StartOptions};

use common::*;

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
