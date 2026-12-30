// SPDX-License-Identifier: AGPL-3.0-or-later

//! File tail records to events. Pure: the caller supplies the path and the observed time.

use super::out::event_of;
use std::collections::HashMap;
use tributary_pipeline::Broken;
use tributary_proto::event::v1::{value::Kind, Event, Value};

fn text(s: &str) -> Value {
    Value {
        kind: Some(Kind::StringValue(s.to_owned())),
    }
}

/// What the kubelet's log path says about the container:
/// `.../<namespace>_<pod>_<uid>/<container>/<restart count>.log`. `None` for any other path.
pub(crate) fn pod_attributes(path: &str) -> Option<HashMap<String, Value>> {
    let mut parts = path.rsplit('/');
    let restart = parts.next()?.strip_suffix(".log")?;
    let container = parts.next()?;
    let pod_dir = parts.next()?;
    let mut ids = pod_dir.splitn(3, '_');
    let (namespace, pod, uid) = (ids.next()?, ids.next()?, ids.next()?);
    Some(HashMap::from([
        ("k8s.namespace.name".to_owned(), text(namespace)),
        ("k8s.pod.name".to_owned(), text(pod)),
        ("k8s.pod.uid".to_owned(), text(uid)),
        ("k8s.container.name".to_owned(), text(container)),
        (
            "k8s.container.restart_count".to_owned(),
            Value {
                kind: Some(Kind::IntValue(restart.parse().ok()?)),
            },
        ),
    ]))
}

/// One record as an event: the record is the body and the file path is the `log.file.path`
/// attribute; with `kubernetes` the pod the path names is described too.
pub(crate) fn event(path: &str, record: Broken, observed: u64, kubernetes: bool) -> Event {
    let mut attributes = HashMap::from([("log.file.path".to_owned(), text(path))]);
    if kubernetes {
        attributes.extend(pod_attributes(path).unwrap_or_default());
    }
    event_of(record, observed, attributes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_event_carries_body_path_and_observed_time() {
        let record = Broken {
            body: Value {
                kind: Some(Kind::StringValue("hi".to_owned())),
            },
            ..Default::default()
        };
        let e = event("/var/log/a.log", record, 7, false);
        assert_eq!(e.observed_time_unix_nano, 7);
        assert_eq!(
            e.body,
            Some(Value {
                kind: Some(Kind::StringValue("hi".to_owned()))
            })
        );
        assert!(e.attributes.contains_key("log.file.path"));
        assert!(!e.attributes.contains_key("breaker.parse_error"));
    }

    #[test]
    fn the_kubelet_path_names_the_pod_and_container() {
        let a = pod_attributes("/var/log/pods/shop_cart-7d9_1b2c3d4e/web/3.log").unwrap();
        assert_eq!(a["k8s.namespace.name"], text("shop"));
        assert_eq!(a["k8s.pod.name"], text("cart-7d9"));
        assert_eq!(a["k8s.pod.uid"], text("1b2c3d4e"));
        assert_eq!(a["k8s.container.name"], text("web"));
        assert_eq!(
            a["k8s.container.restart_count"].kind,
            Some(Kind::IntValue(3))
        );
        for bad in [
            "/var/log/a.log",
            "/x/ns_pod/web/0.log",
            "/x/ns_pod_uid/web/zero.log",
            "/x/ns_pod_uid/web/0.txt",
        ] {
            assert!(pod_attributes(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn a_record_that_did_not_parse_is_flagged() {
        let record = Broken {
            body: Value {
                kind: Some(Kind::StringValue("x".to_owned())),
            },
            parse_error: true,
            ..Default::default()
        };
        let e = event("/a", record, 1, false);
        assert_eq!(
            e.attributes["breaker.parse_error"].kind,
            Some(Kind::BoolValue(true))
        );
    }
}
