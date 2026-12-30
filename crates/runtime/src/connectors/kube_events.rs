// SPDX-License-Identifier: AGPL-3.0-or-later

//! The Kubernetes events source. Theory of operation: every `interval` it lists the cluster's
//! events (paged) and delivers those whose `(uid, resourceVersion)` it has not seen. The set of
//! seen events is replaced by each list, so it is as large as the cluster's own event list
//! (events expire after an hour) and never grows without bound. The first list only fills the set,
//! so a restart does not repeat the past; an event that happens and expires while the collector is
//! down is lost. A listing is simpler and more robust than a watch (no resume tokens, no stream
//! reconnects), at the price of up to one interval of latency.

use super::kube_api::Api;
use super::out::{now_nanos, Out};
use crate::adapters::source::BatchSink;
use crate::telemetry::source_scrape;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tributary_pipeline::rfc3339_nanos;
use tributary_proto::event::v1::{value::Kind, Event, Value};

/// Events per page of the list.
const PAGE: usize = 500;
/// Pages read in one list, a bound against a cluster that never ends a listing.
const MAX_PAGES: usize = 200;
/// Events in one batch.
const MAX_BATCH: usize = 256;

/// What a events source reads.
#[derive(Clone)]
pub(crate) struct Settings {
    pub(crate) api: Api,
    pub(crate) namespaces: Vec<String>,
    pub(crate) interval: Duration,
}

fn text(s: &str) -> Value {
    Value {
        kind: Some(Kind::StringValue(s.to_owned())),
    }
}

fn str_at<'a>(v: &'a serde_json::Value, path: &[&str]) -> &'a str {
    path.iter()
        .try_fold(v, |v, k| v.get(k))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
}

/// One Kubernetes event object as a log event, with its identity `(uid, resourceVersion)`.
pub(crate) fn event_of(
    item: &serde_json::Value,
    observed: u64,
) -> Option<((String, String), Event)> {
    let uid = str_at(item, &["metadata", "uid"]);
    if uid.is_empty() {
        return None;
    }
    let version = str_at(item, &["metadata", "resourceVersion"]);
    let time = ["lastTimestamp", "eventTime", "firstTimestamp"]
        .iter()
        .map(|k| str_at(item, &[k]))
        .chain(std::iter::once(str_at(
            item,
            &["metadata", "creationTimestamp"],
        )))
        .find_map(rfc3339_nanos)
        .unwrap_or(observed);
    let warning = str_at(item, &["type"]) == "Warning";
    let mut attributes: HashMap<String, Value> = HashMap::new();
    let mut set = |k: &str, v: &str| {
        if !v.is_empty() {
            attributes.insert(k.to_owned(), text(v));
        }
    };
    set("k8s.event.reason", str_at(item, &["reason"]));
    set("k8s.event.name", str_at(item, &["metadata", "name"]));
    set(
        "k8s.namespace.name",
        str_at(item, &["metadata", "namespace"]),
    );
    set("k8s.object.kind", str_at(item, &["involvedObject", "kind"]));
    set("k8s.object.name", str_at(item, &["involvedObject", "name"]));
    if let Some(n) = item.get("count").and_then(serde_json::Value::as_i64) {
        attributes.insert(
            "k8s.event.count".to_owned(),
            Value {
                kind: Some(Kind::IntValue(n)),
            },
        );
    }
    Some((
        (uid.to_owned(), version.to_owned()),
        Event {
            time_unix_nano: time,
            observed_time_unix_nano: observed,
            severity_number: if warning { 13 } else { 9 },
            severity_text: if warning { "WARN" } else { "INFO" }.to_owned(),
            body: Some(text(str_at(item, &["message"]))),
            attributes,
            ..Default::default()
        },
    ))
}

/// What a list returned: every event's identity and the ones that are new.
pub(crate) struct Listing {
    pub(crate) seen: HashMap<String, String>,
    pub(crate) fresh: Vec<Event>,
}

/// Compares a list of items with what was seen before.
pub(crate) fn diff(
    items: &[serde_json::Value],
    before: &HashMap<String, String>,
    observed: u64,
) -> Listing {
    let mut seen = HashMap::new();
    let mut fresh = Vec::new();
    for item in items {
        let Some(((uid, version), event)) = event_of(item, observed) else {
            continue;
        };
        if before.get(&uid) != Some(&version) {
            fresh.push(event);
        }
        seen.insert(uid, version);
    }
    Listing { seen, fresh }
}

async fn list(
    api: &Api,
    namespace: Option<&str>,
) -> Result<Vec<serde_json::Value>, super::kube_api::ApiError> {
    let base = match namespace {
        Some(ns) => format!("/api/v1/namespaces/{ns}/events"),
        None => "/api/v1/events".to_owned(),
    };
    let mut items = Vec::new();
    let mut token = String::new();
    for _ in 0..MAX_PAGES {
        let limit = PAGE.to_string();
        let mut query = vec![("limit", limit.as_str())];
        if !token.is_empty() {
            query.push(("continue", token.as_str()));
        }
        let page = api.get(&base, &query).await?;
        if let Some(list) = page.get("items").and_then(serde_json::Value::as_array) {
            items.extend(list.iter().cloned());
        }
        token = str_at(&page, &["metadata", "continue"]).to_owned();
        if token.is_empty() {
            break;
        }
    }
    Ok(items)
}

/// Lists until the task is dropped.
pub(crate) async fn run(source: String, settings: Settings, sink: Arc<dyn BatchSink>) {
    let out = Out::new(source, sink);
    let mut seen: HashMap<String, String> = HashMap::new();
    let mut first = true;
    let mut tick = tokio::time::interval(settings.interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let scopes: Vec<Option<&str>> = if settings.namespaces.is_empty() {
            vec![None]
        } else {
            settings
                .namespaces
                .iter()
                .map(|n| Some(n.as_str()))
                .collect()
        };
        let mut items = Vec::new();
        let mut failed = false;
        for scope in scopes {
            match list(&settings.api, scope).await {
                Ok(i) => items.extend(i),
                Err(e) => {
                    tracing::warn!(source = %out.source, error = %e, "listing events failed");
                    failed = true;
                }
            }
        }
        source_scrape(&out.source, !failed);
        if failed {
            // A partial list would forget events and deliver them again next time.
            continue;
        }
        let listing = diff(&items, &seen, now_nanos());
        seen = listing.seen;
        if std::mem::take(&mut first) {
            continue;
        }
        let mut events = listing.fresh;
        while !events.is_empty() {
            let rest = events.split_off(events.len().min(MAX_BATCH));
            if !out.deliver(std::mem::replace(&mut events, rest)).await {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn item(uid: &str, version: &str, kind: &str, message: &str) -> serde_json::Value {
        json!({
            "metadata": {"uid": uid, "resourceVersion": version, "name": "e1", "namespace": "shop"},
            "type": kind, "reason": "BackOff", "message": message, "count": 3,
            "involvedObject": {"kind": "Pod", "name": "cart-1"},
            "lastTimestamp": "2026-12-27T10:00:00Z"
        })
    }

    #[test]
    fn an_event_object_becomes_a_log_event_with_severity_and_identity() {
        let ((uid, version), e) = event_of(&item("u1", "7", "Warning", "restarting"), 5).unwrap();
        assert_eq!((uid.as_str(), version.as_str()), ("u1", "7"));
        assert_eq!((e.severity_number, e.severity_text.as_str()), (13, "WARN"));
        assert_eq!(e.time_unix_nano, 1_798_365_600_000_000_000);
        assert_eq!(e.body, Some(text("restarting")));
        assert_eq!(e.attributes["k8s.event.reason"], text("BackOff"));
        assert_eq!(e.attributes["k8s.object.kind"], text("Pod"));
        assert_eq!(e.attributes["k8s.object.name"], text("cart-1"));
        assert_eq!(
            e.attributes["k8s.event.count"].kind,
            Some(Kind::IntValue(3))
        );
        let (_, normal) = event_of(&item("u2", "1", "Normal", "ok"), 5).unwrap();
        assert_eq!(normal.severity_number, 9);
        assert!(event_of(&json!({"metadata": {}}), 5).is_none());
    }

    #[test]
    fn only_new_or_updated_events_are_fresh_and_expired_ones_leave_the_set() {
        let first = diff(
            &[item("a", "1", "Normal", "x"), item("b", "1", "Normal", "y")],
            &HashMap::new(),
            1,
        );
        assert_eq!(first.fresh.len(), 2);
        // `a` unchanged, `b` updated (new version), `c` new; nothing is fresh twice.
        let second = diff(
            &[
                item("a", "1", "Normal", "x"),
                item("b", "2", "Normal", "y"),
                item("c", "1", "Normal", "z"),
            ],
            &first.seen,
            2,
        );
        assert_eq!(second.fresh.len(), 2);
        // `a` and `b` expired: the set shrinks to what the cluster still lists.
        let third = diff(&[item("c", "1", "Normal", "z")], &second.seen, 3);
        assert_eq!((third.fresh.len(), third.seen.len()), (0, 1));
    }
}
