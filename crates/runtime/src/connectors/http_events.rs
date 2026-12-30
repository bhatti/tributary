// SPDX-License-Identifier: AGPL-3.0-or-later

//! JSON request bodies to events. Pure: the caller supplies the observed time.
//!
//! Mapping (see `docs/configuration.md`): an object becomes one event; its `message` string is
//! the body (when absent, the object's compact JSON text is), `level`/`severity` set the severity,
//! every other field is an attribute. A body is one object, an array, or newline-delimited
//! objects; a line that is not valid JSON counts as invalid, never as a silent drop.

use std::collections::HashMap;
use tributary_proto::event::v1::{value::Kind, Event, Value, ValueArray, ValueMap};

/// The events of one request body and how many entries were unusable.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Parsed {
    pub(crate) events: Vec<Event>,
    pub(crate) invalid: u64,
}

/// Parses `body`; `ndjson` forces line-by-line parsing.
pub(crate) fn parse(body: &[u8], ndjson: bool, observed: u64) -> Parsed {
    let mut out = Parsed::default();
    if !ndjson {
        match serde_json::from_slice::<serde_json::Value>(body) {
            Ok(serde_json::Value::Array(items)) => {
                for v in items {
                    out.events.push(event(v, observed));
                }
                return out;
            }
            Ok(v) => {
                out.events.push(event(v, observed));
                return out;
            }
            Err(_) => {}
        }
    }
    for line in body.split(|b| *b == b'\n') {
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        match serde_json::from_slice::<serde_json::Value>(line) {
            Ok(v) => out.events.push(event(v, observed)),
            Err(_) => out.invalid += 1,
        }
    }
    out
}

fn event(v: serde_json::Value, observed: u64) -> Event {
    let mut e = Event {
        observed_time_unix_nano: observed,
        ..Default::default()
    };
    match v {
        serde_json::Value::Object(mut map) => {
            let compact = serde_json::Value::Object(map.clone()).to_string();
            let message = match map.remove("message") {
                Some(serde_json::Value::String(s)) => s,
                Some(other) => {
                    map.insert("message".to_owned(), other);
                    compact
                }
                None => compact,
            };
            let level = ["level", "severity"]
                .iter()
                .find_map(|k| match map.get(*k) {
                    Some(serde_json::Value::String(s)) => Some((*k, s.clone())),
                    _ => None,
                });
            if let Some((key, text)) = level {
                map.remove(key);
                e.severity_number = severity(&text);
                e.severity_text = text;
            }
            e.attributes = map.into_iter().map(|(k, v)| (k, value(v))).collect();
            e.body = Some(Value {
                kind: Some(Kind::StringValue(message)),
            });
        }
        other @ (serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_)
        | serde_json::Value::Array(_)) => e.body = Some(value(other)),
    }
    e
}

/// OTLP severity numbers for the common level names (case-insensitive); 0 when unknown.
fn severity(text: &str) -> i32 {
    match text.to_ascii_lowercase().as_str() {
        "trace" => 1,
        "debug" => 5,
        "info" | "information" | "notice" => 9,
        "warn" | "warning" => 13,
        "error" | "err" => 17,
        "fatal" | "critical" | "crit" | "alert" | "emergency" | "emerg" => 21,
        _ => 0,
    }
}

pub(crate) fn value(v: serde_json::Value) -> Value {
    let kind = match v {
        serde_json::Value::Null => None,
        serde_json::Value::Bool(b) => Some(Kind::BoolValue(b)),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(Kind::IntValue)
            .or_else(|| n.as_f64().map(Kind::DoubleValue)),
        serde_json::Value::String(s) => Some(Kind::StringValue(s)),
        serde_json::Value::Array(a) => Some(Kind::ArrayValue(ValueArray {
            values: a.into_iter().map(value).collect(),
        })),
        serde_json::Value::Object(o) => Some(Kind::MapValue(ValueMap {
            fields: o
                .into_iter()
                .map(|(k, v)| (k, value(v)))
                .collect::<HashMap<_, _>>(),
        })),
    };
    Value { kind }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> Value {
        Value {
            kind: Some(Kind::StringValue(v.to_owned())),
        }
    }

    #[test]
    fn an_object_becomes_one_event_with_message_level_and_attributes() {
        let p = parse(
            br#"{"message":"disk full","level":"ERROR","host":"a1","code":507,"ok":false,"ratio":0.5,"tags":["x"],"ctx":{"k":"v"}}"#,
            false,
            42,
        );
        assert_eq!(p.invalid, 0);
        let [e] = p.events.as_slice() else {
            panic!("one event expected")
        };
        assert_eq!(e.observed_time_unix_nano, 42);
        assert_eq!(e.body, Some(s("disk full")));
        assert_eq!((e.severity_number, e.severity_text.as_str()), (17, "ERROR"));
        assert_eq!(e.attributes["host"], s("a1"));
        assert_eq!(e.attributes["code"].kind, Some(Kind::IntValue(507)));
        assert_eq!(e.attributes["ok"].kind, Some(Kind::BoolValue(false)));
        assert_eq!(e.attributes["ratio"].kind, Some(Kind::DoubleValue(0.5)));
        assert!(matches!(
            e.attributes["tags"].kind,
            Some(Kind::ArrayValue(_))
        ));
        assert!(matches!(e.attributes["ctx"].kind, Some(Kind::MapValue(_))));
        assert!(!e.attributes.contains_key("message") && !e.attributes.contains_key("level"));
    }

    #[test]
    fn an_object_without_message_keeps_its_json_text_as_the_body() {
        let p = parse(br#"{"a":1}"#, false, 0);
        assert_eq!(p.events[0].body, Some(s(r#"{"a":1}"#)));
        assert_eq!(p.events[0].attributes["a"].kind, Some(Kind::IntValue(1)));
    }

    #[test]
    fn an_array_is_one_event_per_element_and_a_scalar_is_a_body() {
        let p = parse(br#"[{"message":"a"},{"message":"b"},"plain",7]"#, false, 0);
        let bodies: Vec<_> = p
            .events
            .iter()
            .map(|e| e.body.clone().unwrap().kind)
            .collect();
        assert_eq!(
            bodies,
            vec![
                Some(Kind::StringValue("a".into())),
                Some(Kind::StringValue("b".into())),
                Some(Kind::StringValue("plain".into())),
                Some(Kind::IntValue(7)),
            ]
        );
    }

    #[test]
    fn ndjson_counts_bad_lines_as_invalid_and_skips_blank_ones() {
        let p = parse(
            b"{\"message\":\"a\"}\n\nnot json\n{\"message\":\"b\"}\n",
            true,
            0,
        );
        assert_eq!((p.events.len(), p.invalid), (2, 1));
    }

    #[test]
    fn lines_are_parsed_one_by_one_when_the_whole_body_is_not_json() {
        let p = parse(b"{\"message\":\"a\"}\n{\"message\":\"b\"}", false, 0);
        assert_eq!((p.events.len(), p.invalid), (2, 0));
    }

    #[test]
    fn level_names_map_to_otlp_severities() {
        for (name, n) in [
            ("trace", 1),
            ("DEBUG", 5),
            ("Info", 9),
            ("warning", 13),
            ("error", 17),
            ("critical", 21),
            ("loud", 0),
        ] {
            let p = parse(format!(r#"{{"severity":"{name}"}}"#).as_bytes(), false, 0);
            assert_eq!(p.events[0].severity_number, n, "{name}");
        }
    }

    #[test]
    fn a_non_string_message_stays_an_attribute() {
        let p = parse(br#"{"message":5}"#, false, 0);
        assert_eq!(
            p.events[0].attributes["message"].kind,
            Some(Kind::IntValue(5))
        );
    }
}
