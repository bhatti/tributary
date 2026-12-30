// SPDX-License-Identifier: AGPL-3.0-or-later

//! The object store source. Theory of operation: every `interval` it lists the prefix, drops from
//! its delivered set what the listing no longer has (so the set is as large as the prefix), and
//! delivers the events of up to `max_objects_per_poll` objects it has not delivered, oldest key
//! first. An object counts as delivered only after its events are final downstream
//! (`BatchSink::settled`), and the set is saved after each object, so a crash re-reads at most
//! the object in flight. A failed read leaves the object for the next poll; an object that can
//! never be read (unknown extension, too large, damaged) is skipped, counted and remembered, so a
//! poll does not fail on it forever.

use super::object_state;
use super::out::{now_nanos, Out};
use crate::adapters::parquet;
use crate::adapters::source::BatchSink;
use crate::telemetry::{events_dropped, events_in, source_objects, source_scrape};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt as _};
use std::collections::{HashMap, HashSet};
use std::io::Read as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio_stream::StreamExt as _;
use tributary_kernel::DropReason;
use tributary_proto::event::v1::{Event, Value};

/// Events in one batch.
const MAX_BATCH: usize = 256;
/// Listed objects beyond this are not looked at (and nothing is pruned that poll).
const MAX_LISTED: usize = 1_000_000;

/// What an object source reads.
#[derive(Clone)]
pub(crate) struct Settings {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) prefix: object_store::path::Path,
    pub(crate) interval: Duration,
    pub(crate) state: PathBuf,
    pub(crate) max_object_bytes: u64,
    pub(crate) per_poll: usize,
}

/// How an object's bytes are read, chosen by its name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Format {
    /// The archive the object-store sink writes.
    Parquet,
    /// JSON lines, optionally gzip-compressed.
    Lines { gzip: bool },
}

/// The format of an object, or `None` when its name is not one this source reads.
pub(crate) fn format_of(location: &str) -> Option<Format> {
    let name = location.to_ascii_lowercase();
    let (stem, gzip) = match name.strip_suffix(".gz") {
        Some(s) => (s, true),
        None => (name.as_str(), false),
    };
    if !gzip && stem.ends_with(".parquet") {
        return Some(Format::Parquet);
    }
    [".ndjson", ".jsonl", ".json", ".log"]
        .iter()
        .any(|e| stem.ends_with(e))
        .then_some(Format::Lines { gzip })
}

/// Identity of one version of an object: its location and entity tag (or size and time).
pub(crate) fn version_key(m: &ObjectMeta) -> String {
    let version = m.e_tag.clone().unwrap_or_else(|| {
        format!(
            "{}-{}",
            m.size,
            m.last_modified.timestamp_nanos_opt().unwrap_or(0)
        )
    });
    format!("{}\0{version}", m.location)
}

/// What a poll does with a listing: the objects to deliver (oldest key first, at most `limit`) and
/// the delivered set pruned to what is still listed.
pub(crate) fn plan(
    listing: &[ObjectMeta],
    delivered: &HashSet<String>,
    limit: usize,
) -> (Vec<ObjectMeta>, HashSet<String>) {
    let keys: HashMap<String, &ObjectMeta> = listing.iter().map(|m| (version_key(m), m)).collect();
    let kept = delivered
        .iter()
        .filter(|k| keys.contains_key(*k))
        .cloned()
        .collect();
    let mut todo: Vec<ObjectMeta> = keys
        .into_iter()
        .filter(|(k, _)| !delivered.contains(k))
        .map(|(_, m)| m.clone())
        .collect();
    todo.sort_by(|a, b| a.location.cmp(&b.location));
    todo.truncate(limit);
    (todo, kept)
}

/// What one object holds.
#[derive(Debug, Default)]
pub(crate) struct Decoded {
    pub(crate) resource: HashMap<String, Value>,
    pub(crate) events: Vec<Event>,
    pub(crate) invalid: u64,
}

/// Decodes an object; the error says why it can never be read.
pub(crate) fn decode(
    format: Format,
    bytes: Vec<u8>,
    max: u64,
    observed: u64,
) -> Result<Decoded, String> {
    // A compressed object is limited by its decompressed size (below), not by its stored size.
    if !matches!(format, Format::Lines { gzip: true }) && bytes.len() as u64 > max {
        return Err(format!("object is larger than {max} bytes"));
    }
    match format {
        Format::Parquet => parquet::decode(bytes)
            .map(|(resource, events)| Decoded {
                resource,
                events,
                invalid: 0,
            })
            .map_err(|e| e.to_string()),
        Format::Lines { gzip } => {
            let text = if gzip {
                let mut out = Vec::new();
                flate2::read::GzDecoder::new(bytes.as_slice())
                    .take(max + 1)
                    .read_to_end(&mut out)
                    .map_err(|e| format!("gzip: {e}"))?;
                if out.len() as u64 > max {
                    return Err(format!("object is larger than {max} bytes uncompressed"));
                }
                out
            } else {
                bytes
            };
            let parsed = super::http_events::parse(&text, true, observed);
            Ok(Decoded {
                resource: HashMap::new(),
                events: parsed.events,
                invalid: parsed.invalid,
            })
        }
    }
}

async fn list(settings: &Settings) -> Result<Option<Vec<ObjectMeta>>, object_store::Error> {
    let mut stream = settings.store.list(Some(&settings.prefix));
    let mut all = Vec::new();
    while let Some(meta) = stream.next().await {
        all.push(meta?);
        if all.len() >= MAX_LISTED {
            return Ok(None);
        }
    }
    Ok(Some(all))
}

/// Delivers one object; `Ok(true)` when it is final downstream, `Ok(false)` when the node is
/// stopping, `Err` when the read failed and the object should be tried again.
async fn deliver_object(
    out: &Out,
    settings: &Settings,
    meta: &ObjectMeta,
) -> Result<bool, object_store::Error> {
    let location = meta.location.to_string();
    let Some(format) = format_of(&location) else {
        tracing::warn!(source = %out.source, object = %location, "object has no readable extension; skipped");
        source_objects(&out.source, "skipped");
        return Ok(true);
    };
    if meta.size > settings.max_object_bytes && !matches!(format, Format::Lines { gzip: true }) {
        tracing::warn!(source = %out.source, object = %location, size = meta.size, "object is too large; skipped");
        source_objects(&out.source, "skipped");
        return Ok(true);
    }
    let bytes = settings
        .store
        .get(&meta.location)
        .await?
        .bytes()
        .await?
        .to_vec();
    let max = settings.max_object_bytes;
    let observed = now_nanos();
    let decoded = tokio::task::spawn_blocking(move || decode(format, bytes, max, observed))
        .await
        .unwrap_or_else(|e| Err(format!("decoder stopped: {e}")));
    let mut decoded = match decoded {
        Ok(d) => d,
        Err(reason) => {
            tracing::warn!(source = %out.source, object = %location, %reason, "object cannot be read; skipped");
            source_objects(&out.source, "skipped");
            return Ok(true);
        }
    };
    if decoded.invalid > 0 {
        events_in(&out.stage, decoded.invalid);
        events_dropped(&out.stage, DropReason::DropReasonInvalid, decoded.invalid);
    }
    let resource = std::mem::take(&mut decoded.resource);
    let mut events = decoded.events;
    while !events.is_empty() {
        let rest = events.split_off(events.len().min(MAX_BATCH));
        let batch = std::mem::replace(&mut events, rest);
        if !out.deliver_with(resource.clone(), batch).await {
            return Ok(false);
        }
    }
    out.sink.settled(&out.source).await;
    source_objects(&out.source, "ok");
    Ok(true)
}

/// Lists and delivers until the task is dropped.
pub(crate) async fn run(source: String, settings: Settings, sink: Arc<dyn BatchSink>) {
    let out = Out::new(source, sink);
    let mut delivered = match object_state::load(&settings.state) {
        Ok(d) => d,
        Err(e) => {
            tracing::error!(source = %out.source, error = %e, "object checkpoint is unusable");
            return;
        }
    };
    let mut tick = tokio::time::interval(settings.interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let listing = match list(&settings).await {
            Ok(l) => l,
            Err(e) => {
                tracing::warn!(source = %out.source, error = %e, "listing objects failed");
                source_scrape(&out.source, false);
                continue;
            }
        };
        source_scrape(&out.source, true);
        let Some(listing) = listing else {
            tracing::warn!(source = %out.source, limit = MAX_LISTED, "prefix has too many objects; use a narrower prefix");
            continue;
        };
        let (todo, kept) = plan(&listing, &delivered, settings.per_poll);
        if kept.len() != delivered.len() {
            delivered = kept;
            if let Err(e) = object_state::save(&settings.state, &delivered) {
                tracing::error!(source = %out.source, error = %e, "saving the object checkpoint failed");
            }
        }
        for meta in todo {
            match deliver_object(&out, &settings, &meta).await {
                Ok(true) => {
                    delivered.insert(version_key(&meta));
                    if let Err(e) = object_state::save(&settings.state, &delivered) {
                        tracing::error!(source = %out.source, error = %e, "saving the object checkpoint failed");
                    }
                }
                Ok(false) => return,
                Err(e) => {
                    tracing::warn!(source = %out.source, object = %meta.location, error = %e, "reading the object failed; retried next poll");
                    source_objects(&out.source, "error");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    /// The listing entry of a freshly written object (the store assigns the entity tag).
    async fn put(store: &object_store::memory::InMemory, location: &str, body: &str) -> ObjectMeta {
        let path = object_store::path::Path::from(location);
        store
            .put(&path, object_store::PutPayload::from(body.to_owned()))
            .await
            .unwrap();
        store.head(&path).await.unwrap()
    }

    #[test]
    fn the_format_follows_the_extension() {
        let f = |s| format_of(s);
        assert_eq!(f("a/b.parquet"), Some(Format::Parquet));
        assert_eq!(f("a/B.NDJSON"), Some(Format::Lines { gzip: false }));
        assert_eq!(f("a/x.jsonl.gz"), Some(Format::Lines { gzip: true }));
        assert_eq!(f("x.log"), Some(Format::Lines { gzip: false }));
        assert_eq!(f("x.parquet.gz"), None);
        assert_eq!(f("x.csv"), None);
        assert_eq!(f("noext"), None);
    }

    #[tokio::test]
    async fn a_poll_takes_the_oldest_undelivered_and_prunes_the_gone() {
        let store = object_store::memory::InMemory::new();
        let a = put(&store, "p/a.ndjson", "1").await;
        let b = put(&store, "p/b.ndjson", "22").await;
        let c = put(&store, "p/c.ndjson", "333").await;
        let gone = "p/old.ndjson\0e0".to_owned();
        let delivered: HashSet<String> = [version_key(&a), gone].into();
        let (todo, kept) = plan(&[c.clone(), b.clone(), a.clone()], &delivered, 1);
        assert_eq!(todo, vec![b]);
        assert_eq!(kept, HashSet::from([version_key(&a)]));
        // A new version of a delivered object (another entity tag) is delivered again.
        let a2 = put(&store, "p/a.ndjson", "rewritten").await;
        let (todo, _) = plan(std::slice::from_ref(&a2), &delivered, 10);
        assert_eq!(todo, vec![a2]);
    }

    #[test]
    fn lines_are_parsed_and_gzip_is_read_within_the_limit() {
        let text = b"{\"message\":\"one\"}\nnot json\n{\"message\":\"two\"}\n".to_vec();
        let plain = decode(Format::Lines { gzip: false }, text.clone(), 1 << 20, 5).unwrap();
        assert_eq!((plain.events.len(), plain.invalid), (2, 1));
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&text).unwrap();
        let zipped = gz.finish().unwrap();
        let back = decode(Format::Lines { gzip: true }, zipped.clone(), 1 << 20, 5).unwrap();
        assert_eq!((back.events.len(), back.invalid), (2, 1));
        // A decompressed size over the limit is refused even though the file is small.
        assert!(decode(
            Format::Lines { gzip: true },
            zipped,
            text.len() as u64 - 1,
            5
        )
        .unwrap_err()
        .contains("uncompressed"));
        assert!(decode(Format::Lines { gzip: false }, text, 4, 5)
            .unwrap_err()
            .contains("larger"));
    }
}
