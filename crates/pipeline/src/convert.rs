// SPDX-License-Identifier: AGPL-3.0-or-later

//! Event <-> VRL value. The VRL view of an event is an object with the fields of the proto
//! `Event`; `trace_id` and `span_id` are lowercase hex strings.

use bytes::Bytes;
use tributary_proto::event::v1::{
    metric, value::Kind, Event, Metric, Value as PValue, ValueArray, ValueMap,
};
use vrl::value::{KeyString, ObjectMap, Value};

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Result<Vec<u8>, String> {
    if !s.len().is_multiple_of(2) {
        return Err("odd-length hex".into());
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(|e| e.to_string()))
        .collect()
}

fn pv_to_vrl(v: &PValue) -> Value {
    match &v.kind {
        None => Value::Null,
        Some(Kind::StringValue(s)) => Value::Bytes(Bytes::from(s.clone())),
        Some(Kind::IntValue(i)) => Value::Integer(*i),
        Some(Kind::DoubleValue(d)) => Value::from_f64_or_zero(*d),
        Some(Kind::BoolValue(b)) => Value::Boolean(*b),
        Some(Kind::BytesValue(b)) => Value::Bytes(b.clone()),
        Some(Kind::ArrayValue(a)) => Value::Array(a.values.iter().map(pv_to_vrl).collect()),
        Some(Kind::MapValue(m)) => Value::Object(map_to_vrl(&m.fields)),
    }
}

fn map_to_vrl(m: &std::collections::HashMap<String, PValue>) -> ObjectMap {
    m.iter()
        .map(|(k, v)| (KeyString::from(k.as_str()), pv_to_vrl(v)))
        .collect()
}

fn vrl_to_pv(v: &Value) -> Result<PValue, String> {
    let kind = match v {
        Value::Null => return Ok(PValue { kind: None }),
        Value::Bytes(b) => match std::str::from_utf8(b) {
            Ok(s) => Kind::StringValue(s.to_owned()),
            Err(_) => Kind::BytesValue(b.clone()),
        },
        Value::String(s) => Kind::StringValue(s.to_string()),
        Value::Integer(i) => Kind::IntValue(*i),
        Value::Float(f) => Kind::DoubleValue(f.into_inner()),
        Value::Boolean(b) => Kind::BoolValue(*b),
        Value::Timestamp(t) => Kind::StringValue(t.to_rfc3339()),
        Value::Regex(r) => Kind::StringValue(r.as_str().to_owned()),
        Value::Array(a) => Kind::ArrayValue(ValueArray {
            values: a.iter().map(vrl_to_pv).collect::<Result<_, _>>()?,
        }),
        Value::Object(o) => Kind::MapValue(ValueMap {
            fields: obj_to_map(o)?,
        }),
    };
    Ok(PValue { kind: Some(kind) })
}

fn obj_to_map(o: &ObjectMap) -> Result<std::collections::HashMap<String, PValue>, String> {
    o.iter()
        .map(|(k, v)| Ok((k.to_string(), vrl_to_pv(v)?)))
        .collect()
}

pub(crate) fn event_to_vrl(e: &Event) -> Value {
    let mut o = ObjectMap::new();
    o.insert(
        "time_unix_nano".into(),
        Value::Integer(e.time_unix_nano as i64),
    );
    o.insert(
        "observed_time_unix_nano".into(),
        Value::Integer(e.observed_time_unix_nano as i64),
    );
    o.insert(
        "severity_number".into(),
        Value::Integer(e.severity_number as i64),
    );
    o.insert(
        "severity_text".into(),
        Value::Bytes(Bytes::from(e.severity_text.clone())),
    );
    o.insert(
        "body".into(),
        e.body.as_ref().map(pv_to_vrl).unwrap_or(Value::Null),
    );
    o.insert(
        "attributes".into(),
        Value::Object(map_to_vrl(&e.attributes)),
    );
    o.insert(
        "trace_id".into(),
        Value::Bytes(Bytes::from(hex(&e.trace_id))),
    );
    o.insert("span_id".into(), Value::Bytes(Bytes::from(hex(&e.span_id))));
    o.insert(
        "metric".into(),
        e.metric.as_ref().map_or(Value::Null, metric_to_vrl),
    );
    Value::Object(o)
}

/// `{name, unit, kind: "gauge" | "counter", value}`.
fn metric_to_vrl(m: &Metric) -> Value {
    let mut o = ObjectMap::new();
    o.insert("name".into(), Value::Bytes(Bytes::from(m.name.clone())));
    o.insert("unit".into(), Value::Bytes(Bytes::from(m.unit.clone())));
    let kind = match metric::Kind::try_from(m.kind) {
        Ok(metric::Kind::KindCounter) => "counter",
        Ok(metric::Kind::KindGauge | metric::Kind::KindUnspecified) | Err(_) => "gauge",
    };
    o.insert("kind".into(), Value::Bytes(Bytes::from(kind)));
    o.insert("value".into(), Value::from_f64_or_zero(m.value));
    Value::Object(o)
}

fn metric_of(o: &ObjectMap) -> Result<Option<Metric>, String> {
    let m = match o.get("metric") {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(m)) => m,
        Some(other) => {
            return Err(format!(
                "metric must be an object, got {}",
                other.kind_str()
            ))
        }
    };
    let kind = match text(m, "kind")?.as_str() {
        "gauge" => metric::Kind::KindGauge,
        "counter" => metric::Kind::KindCounter,
        other => {
            return Err(format!(
                "metric.kind must be gauge or counter, got {other:?}"
            ))
        }
    };
    let value = match m.get("value") {
        Some(Value::Float(f)) => f.into_inner(),
        Some(Value::Integer(i)) => *i as f64,
        Some(other) => {
            return Err(format!(
                "metric.value must be a number, got {}",
                other.kind_str()
            ))
        }
        None => return Err("metric.value is required".into()),
    };
    let name = text(m, "name")?;
    if name.is_empty() {
        return Err("metric.name must not be empty".into());
    }
    Ok(Some(Metric {
        name,
        unit: text(m, "unit")?,
        kind: kind as i32,
        value,
    }))
}

fn int(o: &ObjectMap, k: &str) -> Result<i64, String> {
    match o.get(k) {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Integer(i)) => Ok(*i),
        Some(other) => Err(format!("{k} must be an integer, got {}", other.kind_str())),
    }
}

fn text(o: &ObjectMap, k: &str) -> Result<String, String> {
    match o.get(k) {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::Bytes(b)) => {
            String::from_utf8(b.to_vec()).map_err(|_| format!("{k} is not UTF-8"))
        }
        Some(Value::String(s)) => Ok(s.to_string()),
        Some(other) => Err(format!("{k} must be a string, got {}", other.kind_str())),
    }
}

fn id(o: &ObjectMap, k: &str, len: usize) -> Result<Vec<u8>, String> {
    let b = unhex(&text(o, k)?).map_err(|e| format!("{k}: {e}"))?;
    if !b.is_empty() && b.len() != len {
        return Err(format!("{k} must be {len} bytes"));
    }
    Ok(b)
}

/// Reads the (possibly modified) VRL object back into an `Event`. A wrong shape or type is an
/// error the caller turns into a counted `Invalid` drop.
pub(crate) fn vrl_to_event(v: &Value) -> Result<Event, String> {
    let Value::Object(o) = v else {
        return Err(format!("event must remain an object, got {}", v.kind_str()));
    };
    let nonneg = |k: &str| {
        int(o, k).and_then(|i| u64::try_from(i).map_err(|_| format!("{k} must not be negative")))
    };
    let sev = int(o, "severity_number")?;
    if !(0..=24).contains(&sev) {
        return Err("severity_number must be 0-24".into());
    }
    let attributes = match o.get("attributes") {
        None | Some(Value::Null) => Default::default(),
        Some(Value::Object(a)) => obj_to_map(a)?,
        Some(other) => {
            return Err(format!(
                "attributes must be an object, got {}",
                other.kind_str()
            ))
        }
    };
    Ok(Event {
        time_unix_nano: nonneg("time_unix_nano")?,
        observed_time_unix_nano: nonneg("observed_time_unix_nano")?,
        severity_number: sev as i32,
        severity_text: text(o, "severity_text")?,
        body: match o.get("body") {
            None => None,
            Some(b) => Some(vrl_to_pv(b)?),
        },
        attributes,
        trace_id: id(o, "trace_id", 16)?.into(),
        span_id: id(o, "span_id", 8)?.into(),
        metric: metric_of(o)?,
    })
}
