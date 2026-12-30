// SPDX-License-Identifier: AGPL-3.0-or-later

//! Dead-letter files: one `DeadLetterRecord` per line in the standard proto3 JSON mapping, so a
//! record survives a round trip exactly (bytes, integers, nested values) and can be read by any
//! protobuf-aware tool. `tributary dlq` summarises and replays them.

use prost::Message as _;
use prost_reflect::{DescriptorPool, DynamicMessage};
use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::time::SystemTime;
use tributary_proto::event::v1::{DeadLetterRecord, EventBatch};

/// Why a dead-letter file could not be written or read.
#[derive(Debug, thiserror::Error)]
pub enum DlqError {
    /// A record could not be turned into JSON.
    #[error("cannot encode record: {0}")]
    Encode(String),
    /// A line is not a valid record.
    #[error("line {line}: {reason}")]
    Line {
        /// 1-based line number.
        line: usize,
        /// What is wrong with it.
        reason: String,
    },
}

fn pool() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| {
        DescriptorPool::decode(tributary_proto::DESCRIPTOR_SET)
            .expect("embedded descriptor set is valid")
    })
}

fn descriptor() -> prost_reflect::MessageDescriptor {
    pool()
        .get_message_by_name("tributary.event.v1.DeadLetterRecord")
        .expect("DeadLetterRecord is in the descriptor set")
}

fn timestamp(t: SystemTime) -> prost_types::Timestamp {
    let d = t.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default();
    prost_types::Timestamp {
        seconds: i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        nanos: i32::try_from(d.subsec_nanos()).unwrap_or(0),
    }
}

/// The NDJSON bytes (one line per event) for a batch that a sink gave up on.
pub fn encode_batch(
    stage: &str,
    attempts: u32,
    reason: &str,
    batch: &EventBatch,
    failed_at: SystemTime,
) -> Result<Vec<u8>, DlqError> {
    let desc = descriptor();
    let mut out = Vec::new();
    for event in &batch.events {
        let record = DeadLetterRecord {
            stage: stage.to_owned(),
            attempts,
            reason: reason.to_owned(),
            failed_at: Some(timestamp(failed_at)),
            source: batch.source.clone(),
            resource: batch.resource.clone(),
            event: Some(event.clone()),
        };
        let dynamic = DynamicMessage::decode(desc.clone(), record.encode_to_vec().as_slice())
            .map_err(|e| DlqError::Encode(e.to_string()))?;
        serde_json::to_writer(&mut out, &dynamic).map_err(|e| DlqError::Encode(e.to_string()))?;
        out.push(b'\n');
    }
    Ok(out)
}

/// Parses a dead-letter file. Blank lines are skipped; the first bad line is an error that names it.
pub fn read_records(text: &str) -> Result<Vec<DeadLetterRecord>, DlqError> {
    let desc = descriptor();
    let mut records = Vec::new();
    for (i, line) in text
        .lines()
        .enumerate()
        .filter(|(_, l)| !l.trim().is_empty())
    {
        let bad = |reason: String| DlqError::Line {
            line: i + 1,
            reason,
        };
        let mut de = serde_json::Deserializer::from_str(line);
        let dynamic =
            DynamicMessage::deserialize(desc.clone(), &mut de).map_err(|e| bad(e.to_string()))?;
        de.end().map_err(|e| bad(e.to_string()))?;
        let record = DeadLetterRecord::decode(dynamic.encode_to_vec().as_slice())
            .map_err(|e| bad(e.to_string()))?;
        records.push(record);
    }
    Ok(records)
}

/// What is in a dead-letter file.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Summary {
    /// Number of dead-lettered events.
    pub events: u64,
    /// Events per (stage, reason).
    pub by_cause: BTreeMap<(String, String), u64>,
    /// Earliest and latest `failed_at` (RFC 3339-ish seconds since epoch), if any record has one.
    pub failed_between: Option<(i64, i64)>,
}

/// Counts records by cause.
pub fn summarize(records: &[DeadLetterRecord]) -> Summary {
    let mut s = Summary::default();
    for r in records {
        s.events += 1;
        *s.by_cause
            .entry((r.stage.clone(), r.reason.clone()))
            .or_default() += 1;
        if let Some(t) = r.failed_at.as_ref() {
            s.failed_between = Some(s.failed_between.map_or((t.seconds, t.seconds), |(a, b)| {
                (a.min(t.seconds), b.max(t.seconds))
            }));
        }
    }
    s
}

/// Groups records back into batches: consecutive events with the same source and resource share a
/// batch of at most `max_events`. Order is preserved.
pub fn into_batches(records: Vec<DeadLetterRecord>, max_events: usize) -> Vec<EventBatch> {
    let max_events = max_events.max(1);
    let mut batches: Vec<EventBatch> = Vec::new();
    for r in records {
        let Some(event) = r.event else { continue };
        let fits = batches.last().is_some_and(|b| {
            b.source == r.source && b.resource == r.resource && b.events.len() < max_events
        });
        if fits {
            if let Some(b) = batches.last_mut() {
                b.events.push(event);
            }
        } else {
            batches.push(EventBatch {
                id: ulid::Ulid::new().to_string(),
                sequence: batches.len() as u64,
                source: r.source,
                resource: r.resource,
                events: vec![event],
            });
        }
    }
    batches
}

#[cfg(test)]
mod tests {
    use super::*;
    use tributary_proto::event::v1::{value::Kind, Event, Value};

    fn v(kind: Kind) -> Value {
        Value { kind: Some(kind) }
    }

    fn rich_event(i: u64) -> Event {
        Event {
            time_unix_nano: 1_700_000_000_000_000_000 + i,
            severity_number: 17,
            severity_text: "ERROR".into(),
            body: Some(v(Kind::StringValue(format!("msg {i}")))),
            attributes: [
                ("int".to_owned(), v(Kind::IntValue(i64::MAX))),
                ("float".to_owned(), v(Kind::DoubleValue(0.1))),
                ("bool".to_owned(), v(Kind::BoolValue(true))),
                (
                    "bytes".to_owned(),
                    v(Kind::BytesValue(vec![0, 255, 7].into())),
                ),
            ]
            .into(),
            trace_id: vec![1; 16].into(),
            span_id: vec![2; 8].into(),
            ..Default::default()
        }
    }

    fn batch(source: &str, n: u64) -> EventBatch {
        EventBatch {
            id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
            sequence: 3,
            source: source.into(),
            resource: [(
                "service.name".to_owned(),
                v(Kind::StringValue("api".into())),
            )]
            .into(),
            events: (0..n).map(rich_event).collect(),
        }
    }

    #[test]
    fn records_round_trip_losslessly() {
        let b = batch("in", 3);
        let bytes =
            encode_batch("sink:out", 4, "receiver down", &b, SystemTime::UNIX_EPOCH).unwrap();
        let records = read_records(std::str::from_utf8(&bytes).unwrap()).unwrap();
        assert_eq!(records.len(), 3);
        assert!(records
            .iter()
            .all(|r| r.stage == "sink:out" && r.attempts == 4 && r.reason == "receiver down"));
        let back = into_batches(records, 100);
        assert_eq!(back.len(), 1);
        assert_eq!(
            back[0].events, b.events,
            "every value kind survives, including i64::MAX and bytes"
        );
        assert_eq!(
            (back[0].source.as_str(), &back[0].resource),
            (b.source.as_str(), &b.resource)
        );
    }

    #[test]
    fn batches_split_at_the_limit_and_when_the_source_changes() {
        let mut bytes = encode_batch("s", 1, "r", &batch("a", 5), SystemTime::UNIX_EPOCH).unwrap();
        bytes.extend(encode_batch("s", 1, "r", &batch("b", 2), SystemTime::UNIX_EPOCH).unwrap());
        let batches = into_batches(
            read_records(std::str::from_utf8(&bytes).unwrap()).unwrap(),
            2,
        );
        let shape: Vec<(String, usize)> = batches
            .iter()
            .map(|b| (b.source.clone(), b.events.len()))
            .collect();
        assert_eq!(
            shape,
            [
                ("a".into(), 2),
                ("a".into(), 2),
                ("a".into(), 1),
                ("b".into(), 2)
            ]
        );
    }

    #[test]
    fn a_bad_line_is_named_and_blank_lines_are_ignored() {
        let good = String::from_utf8(
            encode_batch("s", 1, "r", &batch("a", 1), SystemTime::UNIX_EPOCH).unwrap(),
        )
        .unwrap();
        let text = format!("\n{good}\nnot json\n");
        match read_records(&text) {
            Err(DlqError::Line { line, .. }) => assert_eq!(
                line, 4,
                "the good record ends in a newline, so the bad text is on line 4"
            ),
            other => panic!("expected a line error, got {other:?}"),
        }
        assert_eq!(read_records(&format!("\n{good}\n")).unwrap().len(), 1);
    }

    #[test]
    fn summary_counts_by_cause_and_time() {
        let a = encode_batch("sink:x", 3, "down", &batch("a", 2), SystemTime::UNIX_EPOCH).unwrap();
        let b = encode_batch(
            "sink:x",
            3,
            "refused",
            &batch("a", 1),
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(60),
        )
        .unwrap();
        let text = String::from_utf8([a, b].concat()).unwrap();
        let s = summarize(&read_records(&text).unwrap());
        assert_eq!(s.events, 3);
        assert_eq!(s.by_cause[&("sink:x".to_owned(), "down".to_owned())], 2);
        assert_eq!(s.failed_between, Some((0, 60)));
    }
}
