// SPDX-License-Identifier: AGPL-3.0-or-later

//! End-to-end source tests: HTTP, syslog, file tail and TCP/UDP streams, each against a real peer.

mod adapters;
mod common;

use std::time::Duration;
use tributary_runtime::{install_metrics, Runtime, StartOptions};

use common::*;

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
