// SPDX-License-Identifier: AGPL-3.0-or-later

//! Parquet encoding of an `EventBatch` for the object-store sink. One file per batch, zstd,
//! columns chosen so any engine (DuckDB, Athena, ClickHouse, Spark) reads them without a
//! schema registry: attributes and resource are JSON text.

use super::sinks::{map_json, value_json};
use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use std::sync::Arc;
use tributary_proto::event::v1::{value::Kind, EventBatch};

/// Why a batch could not be encoded.
#[derive(Debug, thiserror::Error)]
pub enum EncodeError {
    /// Arrow rejected the columns (a bug in this module).
    #[error("arrow: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    /// The Parquet writer or reader failed.
    #[error("parquet: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    /// The file is Parquet but not the layout [`encode`] writes.
    #[error("not an archive written by the object-store sink: {0}")]
    Layout(String),
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("time_unix_nano", DataType::UInt64, false),
        Field::new("severity_number", DataType::Int32, false),
        Field::new("severity_text", DataType::Utf8, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("attributes", DataType::Utf8, false),
        Field::new("resource", DataType::Utf8, false),
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("source", DataType::Utf8, false),
    ]))
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Encodes `batch` as one Parquet file.
pub fn encode(batch: &EventBatch) -> Result<Vec<u8>, EncodeError> {
    let resource = map_json(&batch.resource).to_string();
    let events = &batch.events;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from_iter_values(
            events.iter().map(|e| e.time_unix_nano),
        )),
        Arc::new(Int32Array::from_iter_values(
            events.iter().map(|e| e.severity_number),
        )),
        Arc::new(StringArray::from_iter_values(
            events.iter().map(|e| e.severity_text.as_str()),
        )),
        Arc::new(StringArray::from_iter(events.iter().map(|e| {
            e.body.as_ref().map(|b| match b.kind.as_ref() {
                Some(Kind::StringValue(s)) => s.clone(),
                _ => value_json(b).to_string(),
            })
        }))),
        Arc::new(StringArray::from_iter_values(
            events.iter().map(|e| map_json(&e.attributes).to_string()),
        )),
        Arc::new(StringArray::from_iter_values(
            events.iter().map(|_| resource.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            events.iter().map(|e| hex(&e.trace_id)),
        )),
        Arc::new(StringArray::from_iter_values(
            events.iter().map(|e| hex(&e.span_id)),
        )),
        Arc::new(StringArray::from_iter_values(
            events.iter().map(|_| batch.source.as_str()),
        )),
    ];
    let record = RecordBatch::try_new(schema(), columns)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema(), Some(props))?;
    writer.write(&record)?;
    writer.close()?;
    Ok(out)
}

/// The events and resource of a file [`encode`] wrote. A body comes back as text (a non-text body
/// was stored as its JSON text), attributes and resource as typed values.
pub fn decode(
    bytes: Vec<u8>,
) -> Result<
    (
        std::collections::HashMap<String, tributary_proto::event::v1::Value>,
        Vec<tributary_proto::event::v1::Event>,
    ),
    EncodeError,
> {
    use arrow_array::Array as _;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use tributary_proto::event::v1::{Event, Value};
    let layout = |what: &str| EncodeError::Layout(what.to_owned());
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))?.build()?;
    let mut resource = std::collections::HashMap::new();
    let mut events = Vec::new();
    for record in reader {
        let record = record?;
        let strings = |name: &str| -> Result<&StringArray, EncodeError> {
            record
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| layout(&format!("column {name} is missing or not text")))
        };
        let times = record
            .column_by_name("time_unix_nano")
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| layout("column time_unix_nano"))?;
        let severities = record
            .column_by_name("severity_number")
            .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
            .ok_or_else(|| layout("column severity_number"))?;
        let (text, body, attrs, res, trace, span) = (
            strings("severity_text")?,
            strings("body")?,
            strings("attributes")?,
            strings("resource")?,
            strings("trace_id")?,
            strings("span_id")?,
        );
        let map = |json: &str| -> Result<std::collections::HashMap<String, Value>, EncodeError> {
            match serde_json::from_str::<serde_json::Value>(json) {
                Ok(serde_json::Value::Object(o)) => Ok(o
                    .into_iter()
                    .map(|(k, v)| (k, crate::connectors::json_value(v)))
                    .collect()),
                _ => Err(layout("attributes or resource is not a JSON object")),
            }
        };
        for i in 0..record.num_rows() {
            if resource.is_empty() {
                resource = map(res.value(i))?;
            }
            events.push(Event {
                time_unix_nano: times.value(i),
                severity_number: severities.value(i),
                severity_text: text.value(i).to_owned(),
                body: (!body.is_null(i)).then(|| Value {
                    kind: Some(Kind::StringValue(body.value(i).to_owned())),
                }),
                attributes: map(attrs.value(i))?,
                trace_id: unhex(trace.value(i)).into(),
                span_id: unhex(span.value(i)).into(),
                ..Default::default()
            });
        }
    }
    Ok((resource, events))
}

fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .chunks(2)
        .filter_map(|p| u8::from_str_radix(std::str::from_utf8(p).ok()?, 16).ok())
        .collect()
}

/// Hive-style partition path for a write time, UTC: `dt=YYYY-MM-DD/hour=HH`.
pub fn partition(unix_secs: i64) -> String {
    let days = unix_secs.div_euclid(86_400);
    let hour = unix_secs.rem_euclid(86_400) / 3600;
    // Civil-from-days (Howard Hinnant's algorithm), proleptic Gregorian.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("dt={year:04}-{month:02}-{day:02}/hour={hour:02}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use tributary_proto::event::v1::{Event, Value};

    fn s(v: &str) -> Value {
        Value {
            kind: Some(Kind::StringValue(v.into())),
        }
    }

    #[test]
    fn partitions_are_utc_dates_and_hours() {
        assert_eq!(partition(0), "dt=1970-01-01/hour=00");
        assert_eq!(partition(1_700_000_000), "dt=2023-11-14/hour=22");
        assert_eq!(partition(1_709_164_799), "dt=2024-02-28/hour=23");
        assert_eq!(
            partition(1_709_164_800),
            "dt=2024-02-29/hour=00",
            "leap day"
        );
        assert_eq!(partition(-1), "dt=1969-12-31/hour=23");
    }

    #[test]
    fn a_batch_round_trips_through_parquet() {
        let batch = EventBatch {
            id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
            source: "in".into(),
            sequence: 0,
            resource: [("service.name".to_owned(), s("api"))].into(),
            events: vec![
                Event {
                    time_unix_nano: u64::MAX,
                    severity_number: 17,
                    severity_text: "ERROR".into(),
                    body: Some(s("boom")),
                    attributes: [(
                        "k".to_owned(),
                        Value {
                            kind: Some(Kind::IntValue(7)),
                        },
                    )]
                    .into(),
                    trace_id: vec![0xab; 16].into(),
                    span_id: vec![1; 8].into(),
                    ..Default::default()
                },
                Event {
                    time_unix_nano: 2,
                    severity_number: 9,
                    body: Some(Value {
                        kind: Some(Kind::BoolValue(true)),
                    }),
                    ..Default::default()
                },
                Event {
                    time_unix_nano: 3,
                    ..Default::default()
                },
            ],
        };
        let bytes = encode(&batch).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let rows: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        let r = &rows[0];
        let col = |name: &str| r.column_by_name(name).unwrap().clone();
        let times = col("time_unix_nano");
        assert_eq!(
            times
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            u64::MAX
        );
        let body = col("body");
        let body = body.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((body.value(0), body.value(1)), ("boom", "true"));
        assert!(body.is_null(2), "an event without a body has a null body");
        let attrs = col("attributes");
        assert_eq!(
            attrs
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            r#"{"k":7}"#
        );
        let resource = col("resource");
        assert_eq!(
            resource
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(2),
            r#"{"service.name":"api"}"#
        );
        let trace = col("trace_id");
        assert_eq!(
            trace
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "ab".repeat(16)
        );
    }

    #[test]
    fn decode_returns_what_encode_was_given() {
        let batch = EventBatch {
            id: "B".into(),
            source: "in".into(),
            sequence: 0,
            resource: [("service.name".to_owned(), s("api"))].into(),
            events: vec![
                Event {
                    time_unix_nano: u64::MAX,
                    severity_number: 17,
                    severity_text: "ERROR".into(),
                    body: Some(s("boom")),
                    attributes: [
                        (
                            "n".to_owned(),
                            Value {
                                kind: Some(Kind::IntValue(7)),
                            },
                        ),
                        ("host".to_owned(), s("web1")),
                    ]
                    .into(),
                    trace_id: vec![0xab; 16].into(),
                    span_id: vec![1; 8].into(),
                    ..Default::default()
                },
                Event {
                    time_unix_nano: 3,
                    body: Some(Value {
                        kind: Some(Kind::BoolValue(true)),
                    }),
                    ..Default::default()
                },
                Event::default(),
            ],
        };
        let (resource, events) = decode(encode(&batch).unwrap()).unwrap();
        assert_eq!(resource, batch.resource);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0], batch.events[0]);
        // A non-text body was stored as its JSON text; no body stays no body.
        assert_eq!(events[1].body, Some(s("true")));
        assert_eq!(events[2].body, None);
    }

    #[test]
    fn a_parquet_file_with_another_layout_is_refused() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let record =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1]))])
                .unwrap();
        let mut out = Vec::new();
        let mut w = ArrowWriter::try_new(&mut out, schema, None).unwrap();
        w.write(&record).unwrap();
        w.close().unwrap();
        assert!(matches!(decode(out), Err(EncodeError::Layout(_))));
    }
}
