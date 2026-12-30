// SPDX-License-Identifier: AGPL-3.0-or-later

//! OTLP logs <-> `EventBatch`. Field for field, no interpretation (the event model follows the
//! OTLP log record).

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    any_value, AnyValue, ArrayValue, KeyValue, KeyValueList,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use std::collections::HashMap;
use tributary_proto::event::v1::{value::Kind, Event, EventBatch, Value, ValueArray, ValueMap};

fn from_any(v: Option<AnyValue>) -> Value {
    let kind = v.and_then(|a| a.value).and_then(|k| match k {
        any_value::Value::StringValue(s) => Some(Kind::StringValue(s)),
        any_value::Value::BoolValue(b) => Some(Kind::BoolValue(b)),
        any_value::Value::IntValue(i) => Some(Kind::IntValue(i)),
        any_value::Value::DoubleValue(d) => Some(Kind::DoubleValue(d)),
        any_value::Value::ArrayValue(a) => Some(Kind::ArrayValue(ValueArray {
            values: a.values.into_iter().map(|x| from_any(Some(x))).collect(),
        })),
        any_value::Value::KvlistValue(l) => Some(Kind::MapValue(ValueMap {
            fields: from_kvs(l.values),
        })),
        any_value::Value::BytesValue(b) => Some(Kind::BytesValue(b.into())),
        // An index into a string table used only by the profiles signal; meaningless for logs.
        any_value::Value::StringValueStrindex(_) => None,
    });
    Value { kind }
}

fn from_kvs(kvs: Vec<KeyValue>) -> HashMap<String, Value> {
    kvs.into_iter()
        .map(|kv| (kv.key, from_any(kv.value)))
        .collect()
}

fn to_any(v: &Value) -> AnyValue {
    let value = v.kind.as_ref().map(|k| match k {
        Kind::StringValue(s) => any_value::Value::StringValue(s.clone()),
        Kind::IntValue(i) => any_value::Value::IntValue(*i),
        Kind::DoubleValue(d) => any_value::Value::DoubleValue(*d),
        Kind::BoolValue(b) => any_value::Value::BoolValue(*b),
        Kind::BytesValue(b) => any_value::Value::BytesValue(b.to_vec()),
        Kind::ArrayValue(a) => any_value::Value::ArrayValue(ArrayValue {
            values: a.values.iter().map(to_any).collect(),
        }),
        Kind::MapValue(m) => any_value::Value::KvlistValue(KeyValueList {
            values: to_kvs(&m.fields),
        }),
    });
    AnyValue { value }
}

fn to_kvs(m: &HashMap<String, Value>) -> Vec<KeyValue> {
    let mut kvs: Vec<KeyValue> = m
        .iter()
        .map(|(k, v)| KeyValue {
            key: k.clone(),
            value: Some(to_any(v)),
            key_strindex: 0,
        })
        .collect();
    kvs.sort_by(|a, b| a.key.cmp(&b.key));
    kvs
}

/// Converts one export request into batches, one per resource (so `resource` is batch-wide).
/// `sequence` is stamped by the caller.
pub fn request_to_batches(req: ExportLogsServiceRequest, source: &str) -> Vec<EventBatch> {
    req.resource_logs
        .into_iter()
        .map(|rl| {
            let resource = rl
                .resource
                .map(|r| from_kvs(r.attributes))
                .unwrap_or_default();
            let events = rl
                .scope_logs
                .into_iter()
                .flat_map(|sl| sl.log_records)
                .map(|r| Event {
                    time_unix_nano: r.time_unix_nano,
                    observed_time_unix_nano: r.observed_time_unix_nano,
                    severity_number: r.severity_number,
                    severity_text: r.severity_text,
                    body: r.body.map(|b| from_any(Some(b))),
                    attributes: from_kvs(r.attributes),
                    trace_id: r.trace_id.into(),
                    span_id: r.span_id.into(),
                    metric: None,
                })
                .collect();
            EventBatch {
                id: ulid::Ulid::new().to_string(),
                sequence: 0,
                source: source.to_owned(),
                resource,
                events,
            }
        })
        .collect()
}

/// Converts a batch into an export request (one resource, one scope).
pub fn batch_to_request(batch: &EventBatch) -> ExportLogsServiceRequest {
    let log_records = batch
        .events
        .iter()
        .map(|e| LogRecord {
            time_unix_nano: e.time_unix_nano,
            observed_time_unix_nano: e.observed_time_unix_nano,
            severity_number: e.severity_number,
            severity_text: e.severity_text.clone(),
            body: e.body.as_ref().map(to_any),
            attributes: to_kvs(&e.attributes),
            trace_id: e.trace_id.to_vec(),
            span_id: e.span_id.to_vec(),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: to_kvs(&batch.resource),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> EventBatch {
        let mut resource = HashMap::new();
        resource.insert(
            "service.name".to_owned(),
            Value {
                kind: Some(Kind::StringValue("api".into())),
            },
        );
        let mut attributes = HashMap::new();
        attributes.insert(
            "n".to_owned(),
            Value {
                kind: Some(Kind::IntValue(7)),
            },
        );
        attributes.insert(
            "ok".to_owned(),
            Value {
                kind: Some(Kind::BoolValue(true)),
            },
        );
        let event = Event {
            time_unix_nano: 42,
            severity_number: 17,
            severity_text: "ERROR".into(),
            body: Some(Value {
                kind: Some(Kind::StringValue("boom".into())),
            }),
            attributes,
            trace_id: vec![1; 16].into(),
            span_id: vec![2; 8].into(),
            ..Default::default()
        };
        EventBatch {
            id: "x".into(),
            sequence: 0,
            source: "in".into(),
            resource,
            events: vec![event],
        }
    }

    #[test]
    fn batch_survives_a_round_trip_through_otlp() {
        let original = sample();
        let back = request_to_batches(batch_to_request(&original), "in");
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].events, original.events);
        assert_eq!(back[0].resource, original.resource);
    }

    #[test]
    fn one_batch_per_resource() {
        let mut req = batch_to_request(&sample());
        req.resource_logs.push(req.resource_logs[0].clone());
        assert_eq!(request_to_batches(req, "in").len(), 2);
    }
}
