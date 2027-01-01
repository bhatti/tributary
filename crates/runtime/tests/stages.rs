// SPDX-License-Identifier: AGPL-3.0-or-later

//! End-to-end stage tests: sampling, suppression, lookups, fan-out outputs, usage bytes and aggregation.

mod common;

use std::time::Duration;
use tributary_runtime::{install_metrics, Runtime, StartOptions};

use common::*;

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
