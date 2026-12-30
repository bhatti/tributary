// SPDX-License-Identifier: AGPL-3.0-or-later

//! The file tail source.
//!
//! Theory of operation. A round discovers the files matching the patterns, reads what each has
//! gained (whole lines only), hands the lines to the node, then waits until the node says all of
//! them are final (`BatchSink::settled`: written, durable in a sink queue, or dropped and
//! counted) and only then moves the checkpoint to the offsets it read. A crash therefore
//! re-reads at most one round and never skips a line: delivery is at-least-once, and the file is
//! the durable buffer. Files are tracked by device and inode, and an open handle is kept for each,
//! so a file renamed by log rotation is read to its end even when no pattern matches its new name,
//! then forgotten. A file shorter than its offset was truncated: it restarts at 0 and is counted.
//! A file without a checkpoint is read from its start, except at node start when the source says
//! `END`. The initial position of a new file is checkpointed before it is read, so a restart in
//! the middle of the first round cannot mistake a file that appeared later for one that existed
//! at start.

use super::out::{now_nanos, Out};
use super::tail_events::event;
use super::tail_state::{load, save, FileId};
use crate::adapters::source::BatchSink;
use crate::telemetry::{source_checkpoint_error, source_file_truncated};
use std::collections::HashMap;
use std::os::unix::fs::MetadataExt as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
use tributary_pipeline::Breaker;
use tributary_proto::event::v1::Event;

/// Bytes read from one file in one go (and at least what the breaker needs to make progress).
const CHUNK: usize = 1 << 20;
/// Bytes taken from one file in one round, so a large backlog does not starve the other files
/// or delay the checkpoint.
const ROUND_BYTES_PER_FILE: u64 = 8 << 20;
/// Lines in one batch.
const MAX_BATCH: usize = 1000;

/// Where a file with no checkpoint starts when the node starts.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    Beginning,
    End,
}

/// What a tail source needs to run.
#[derive(Clone)]
pub(crate) struct Settings {
    pub(crate) include: Vec<String>,
    pub(crate) state: PathBuf,
    pub(crate) start: Start,
    pub(crate) breaker: Breaker,
    pub(crate) poll: Duration,
    /// Describe the pod a kubelet log path names (the Kubernetes logs source).
    pub(crate) kubernetes: bool,
}

struct Tracked {
    file: tokio::fs::File,
    path: String,
    /// Bytes read and handed over (not necessarily final yet).
    read: u64,
    /// The file length last seen and since when it has been that long (idle flush of an open
    /// multiline record).
    seen: (u64, Instant),
}

/// The files the patterns match now.
fn discover(patterns: &[String]) -> Vec<(FileId, String, u64)> {
    let mut found: HashMap<FileId, (String, u64)> = HashMap::new();
    for pattern in patterns {
        let Ok(paths) = glob::glob(pattern) else {
            continue;
        };
        for path in paths.flatten() {
            let Ok(meta) = std::fs::metadata(&path) else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            let id = FileId {
                device: meta.dev(),
                inode: meta.ino(),
            };
            found
                .entry(id)
                .or_insert_with(|| (path.to_string_lossy().into_owned(), meta.len()));
        }
    }
    let mut out: Vec<_> = found.into_iter().map(|(id, (p, l))| (id, p, l)).collect();
    out.sort_by(|a, b| a.1.cmp(&b.1));
    out
}

/// Follows the files until the task is dropped.
pub(crate) async fn run(source: String, settings: Settings, sink: Arc<dyn BatchSink>) {
    let out = Out::new(source, sink);
    let mut committed = loop {
        match load(&settings.state) {
            Ok(c) => break c,
            Err(e) => {
                tracing::error!(source = %out.source, error = %e, "file tail checkpoint unreadable");
                source_checkpoint_error(&out.source);
                tokio::time::sleep(settings.poll).await;
            }
        }
    };
    let mut tracked: HashMap<FileId, Tracked> = HashMap::new();
    let mut buf = vec![0u8; CHUNK.max(settings.breaker.window())];
    let mut first = true;
    loop {
        let found = discover(&settings.include);
        let mut changed = false;
        for (id, path, len) in &found {
            if let Some(t) = tracked.get_mut(id) {
                t.path.clone_from(path);
                continue;
            }
            let Ok(file) = tokio::fs::File::open(path).await else {
                continue;
            };
            let offset = match committed.get(id) {
                Some(&o) => o,
                None if first && settings.start == Start::End => *len,
                None => 0,
            };
            if !committed.contains_key(id) {
                committed.insert(*id, offset);
                changed = true;
            }
            tracked.insert(
                *id,
                Tracked {
                    file,
                    path: path.clone(),
                    read: offset,
                    seen: (*len, Instant::now()),
                },
            );
        }
        first = false;
        if changed {
            persist(&out, &settings, &committed);
        }
        let live: Vec<FileId> = found.iter().map(|(id, _, _)| *id).collect();
        let mut progressed = false;
        let mut finished: Vec<FileId> = Vec::new();
        for (id, t) in &mut tracked {
            let orphan = !live.contains(id);
            match read_file(&out, &settings, t, orphan, &mut buf).await {
                Some(Read { advanced, eof }) => {
                    progressed |= advanced;
                    if orphan && eof {
                        finished.push(*id);
                    }
                }
                None => return,
            }
        }
        if progressed || !finished.is_empty() {
            out.sink.settled(&out.source).await;
            for (id, t) in &tracked {
                committed.insert(*id, t.read);
            }
            for id in &finished {
                tracked.remove(id);
                committed.remove(id);
            }
            persist(&out, &settings, &committed);
        } else {
            tokio::time::sleep(settings.poll).await;
        }
    }
}

fn persist(out: &Out, settings: &Settings, committed: &HashMap<FileId, u64>) {
    if let Err(e) = save(&settings.state, committed) {
        tracing::error!(source = %out.source, error = %e, "file tail checkpoint not saved; it will be retried");
        source_checkpoint_error(&out.source);
    }
}

/// Whether `t` has been at length `len` for at least the flush time.
fn idle(t: &mut Tracked, len: u64, settings: &Settings) -> bool {
    if t.seen.0 != len {
        t.seen = (len, Instant::now());
    }
    t.seen.1.elapsed() >= settings.breaker.flush_after()
}

struct Read {
    /// Lines were handed over.
    advanced: bool,
    /// The file has nothing more to give right now.
    eof: bool,
}

/// Reads what `t` has gained, up to the round limit. `None` when the node is shutting down.
async fn read_file(
    out: &Out,
    settings: &Settings,
    t: &mut Tracked,
    orphan: bool,
    buf: &mut [u8],
) -> Option<Read> {
    let mut advanced = false;
    let Ok(meta) = t.file.metadata().await else {
        return Some(Read {
            advanced,
            eof: orphan,
        });
    };
    if meta.len() < t.read {
        tracing::warn!(source = %out.source, path = %t.path, "file was truncated; reading it again from the start");
        source_file_truncated(&out.source);
        t.read = 0;
    }
    let mut taken = 0u64;
    while taken < ROUND_BYTES_PER_FILE {
        if t.file.seek(std::io::SeekFrom::Start(t.read)).await.is_err() {
            break;
        }
        let n = match t.file.read(buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        // A rotated file will not grow: its last record ends with the data.
        let flush = orphan && n < buf.len();
        let mut chunk = settings.breaker.take(&buf[..n], flush);
        // A live file that has stopped growing delivers the record it holds open.
        if chunk.consumed < n
            && !flush
            && settings.breaker.holds_records_open()
            && idle(t, meta.len(), settings)
        {
            chunk = settings.breaker.take(&buf[..n], true);
        }
        if chunk.consumed == 0 {
            break;
        }
        let observed = now_nanos();
        let mut batch: Vec<Event> = Vec::with_capacity(MAX_BATCH);
        for record in chunk.records {
            batch.push(event(&t.path, record, observed, settings.kubernetes));
            if batch.len() == MAX_BATCH {
                if !out.deliver(std::mem::take(&mut batch)).await {
                    return None;
                }
                advanced = true;
            }
        }
        if !batch.is_empty() {
            if !out.deliver(batch).await {
                return None;
            }
            advanced = true;
        }
        t.read += chunk.consumed as u64;
        taken += chunk.consumed as u64;
    }
    let eof = t.file.metadata().await.map_or(true, |m| m.len() <= t.read);
    Some(Read { advanced, eof })
}
