// SPDX-License-Identifier: AGPL-3.0-or-later

//! End-to-end sink tests: HTTP (Loki, ClickHouse, remote write) and syslog, each against a real receiver.

mod common;

use std::time::Duration;
use tributary_runtime::{install_metrics, Runtime, StartOptions};

use common::*;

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
