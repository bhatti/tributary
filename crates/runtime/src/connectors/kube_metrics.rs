// SPDX-License-Identifier: AGPL-3.0-or-later

//! The Kubernetes metrics source: the kubelet's stats summary of this node (read through the API
//! server's node proxy, so no kubelet certificate is needed) as gauges named after the
//! OpenTelemetry Kubernetes conventions. The mapping from the summary document is pure.

use super::kube_api::Api;
use super::out::{now_nanos, Out};
use crate::adapters::source::BatchSink;
use crate::telemetry::source_scrape;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tributary_proto::event::v1::{metric::Kind, value::Kind as ValueKind, Event, Metric, Value};

const MAX_BATCH: usize = 256;

/// What a kubelet metrics source reads.
#[derive(Clone)]
pub(crate) struct Settings {
    pub(crate) api: Api,
    pub(crate) node: String,
    pub(crate) interval: Duration,
}

fn text(s: &str) -> Value {
    Value {
        kind: Some(ValueKind::StringValue(s.to_owned())),
    }
}

fn number(v: &serde_json::Value, path: &[&str]) -> Option<f64> {
    path.iter()
        .try_fold(v, |v, k| v.get(k))
        .and_then(serde_json::Value::as_f64)
}

fn name_at<'a>(v: &'a serde_json::Value, path: &[&str]) -> &'a str {
    path.iter()
        .try_fold(v, |v, k| v.get(k))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
}

/// The gauges of a node's stats summary: CPU in use (CPUs) and memory working set (bytes) of the
/// node and of each pod. A figure the kubelet did not report is left out, never made zero.
pub(crate) fn events(summary: &serde_json::Value, now: u64) -> Vec<Event> {
    let mut out = Vec::new();
    let node = name_at(summary, &["node", "nodeName"]);
    let mut push = |name: &str, unit: &str, value: f64, attrs: &[(&str, &str)]| {
        let mut attributes: HashMap<String, Value> =
            HashMap::from([("k8s.node.name".to_owned(), text(node))]);
        for (k, v) in attrs {
            attributes.insert((*k).to_owned(), text(v));
        }
        out.push(Event {
            time_unix_nano: now,
            observed_time_unix_nano: now,
            attributes,
            metric: Some(Metric {
                name: name.to_owned(),
                unit: unit.to_owned(),
                kind: Kind::KindGauge as i32,
                value,
            }),
            ..Default::default()
        });
    };
    if let Some(n) = number(summary, &["node", "cpu", "usageNanoCores"]) {
        push("k8s.node.cpu.usage", "{cpu}", n / 1e9, &[]);
    }
    if let Some(b) = number(summary, &["node", "memory", "workingSetBytes"]) {
        push("k8s.node.memory.working_set", "By", b, &[]);
    }
    for pod in summary
        .get("pods")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
    {
        let attrs = [
            ("k8s.namespace.name", name_at(pod, &["podRef", "namespace"])),
            ("k8s.pod.name", name_at(pod, &["podRef", "name"])),
            ("k8s.pod.uid", name_at(pod, &["podRef", "uid"])),
        ];
        if let Some(n) = number(pod, &["cpu", "usageNanoCores"]) {
            push("k8s.pod.cpu.usage", "{cpu}", n / 1e9, &attrs);
        }
        if let Some(b) = number(pod, &["memory", "workingSetBytes"]) {
            push("k8s.pod.memory.working_set", "By", b, &attrs);
        }
    }
    out
}

/// Reads until the task is dropped.
pub(crate) async fn run(source: String, settings: Settings, sink: Arc<dyn BatchSink>) {
    let out = Out::new(source, sink);
    let path = format!("/api/v1/nodes/{}/proxy/stats/summary", settings.node);
    let mut tick = tokio::time::interval(settings.interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let summary = match settings.api.get(&path, &[]).await {
            Ok(s) => {
                source_scrape(&out.source, true);
                s
            }
            Err(e) => {
                tracing::warn!(source = %out.source, error = %e, "reading the kubelet summary failed");
                source_scrape(&out.source, false);
                continue;
            }
        };
        let mut batch = events(&summary, now_nanos());
        while !batch.is_empty() {
            let rest = batch.split_off(batch.len().min(MAX_BATCH));
            if !out.deliver(std::mem::replace(&mut batch, rest)).await {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_summary_maps_to_node_and_pod_gauges_and_skips_missing_figures() {
        let summary = json!({
            "node": {"nodeName": "n1", "cpu": {"usageNanoCores": 1_500_000_000u64}, "memory": {"workingSetBytes": 4096}},
            "pods": [
                {"podRef": {"name": "cart-1", "namespace": "shop", "uid": "u1"},
                 "cpu": {"usageNanoCores": 250_000_000u64}, "memory": {"workingSetBytes": 1024}},
                {"podRef": {"name": "idle", "namespace": "shop", "uid": "u2"}, "memory": {"workingSetBytes": 8}}
            ]
        });
        let e = events(&summary, 9);
        let find = |name: &str, pod: Option<&str>| {
            e.iter()
                .find(|x| {
                    x.metric.as_ref().unwrap().name == name
                        && pod.is_none_or(|p| x.attributes.get("k8s.pod.name") == Some(&text(p)))
                })
                .map(|x| x.metric.as_ref().unwrap().value)
        };
        assert_eq!(find("k8s.node.cpu.usage", None), Some(1.5));
        assert_eq!(find("k8s.node.memory.working_set", None), Some(4096.0));
        assert_eq!(find("k8s.pod.cpu.usage", Some("cart-1")), Some(0.25));
        assert_eq!(find("k8s.pod.memory.working_set", Some("idle")), Some(8.0));
        assert_eq!(
            find("k8s.pod.cpu.usage", Some("idle")),
            None,
            "no figure, no zero"
        );
        assert!(e
            .iter()
            .all(|x| x.attributes["k8s.node.name"] == text("n1") && x.time_unix_nano == 9));
        assert_eq!(e.len(), 5);
    }

    #[test]
    fn an_empty_or_foreign_document_yields_nothing() {
        assert!(events(&json!({}), 1).is_empty());
        assert!(events(&json!({"pods": "nope"}), 1).is_empty());
    }
}
