// SPDX-License-Identifier: AGPL-3.0-or-later

//! Coalescing: many small batches become few large ones before a sink, because remote sinks
//! (object stores, ClickHouse) are efficient only with big writes. Pure: the caller supplies the
//! time and the byte size, and sends what comes out.
//!
//! Batches merge only when they carry the same `source` and `resource`, so no event ever changes
//! its resource attributes. Order within one (source, resource) is preserved.

use prost::Message as _;
use tributary_proto::config::v1::Batching;
use tributary_proto::event::v1::EventBatch;

/// Flush rule for one accumulation (the first limit reached closes it), from the proto
/// `Batching` with its defaults applied: 256 events, 1 MiB, 100 ms.
#[derive(Debug, Clone, Copy)]
struct Limits {
    max_events: usize,
    max_bytes: usize,
    max_delay_ms: u64,
}

impl From<&Batching> for Limits {
    fn from(b: &Batching) -> Self {
        let delay_ms = b.max_delay.as_ref().map_or(0, |d| {
            u64::try_from(d.seconds).unwrap_or(0) * 1000
                + u64::try_from(d.nanos).unwrap_or(0) / 1_000_000
        });
        Self {
            max_events: if b.max_events == 0 {
                256
            } else {
                b.max_events as usize
            },
            max_bytes: if b.max_bytes == 0 {
                1 << 20
            } else {
                b.max_bytes as usize
            },
            max_delay_ms: if delay_ms == 0 { 100 } else { delay_ms },
        }
    }
}

/// Distinct (source, resource) accumulations kept open at once; opening one more flushes the
/// oldest, so memory is bounded by `MAX_OPEN * max_bytes`.
pub const MAX_OPEN: usize = 64;

/// A merged batch and how many input batches it holds.
#[derive(Debug, Clone, PartialEq)]
pub struct Group {
    /// The merged batch (id and sequence of the first input, which keeps the id unique and stable).
    pub batch: EventBatch,
    /// Input batches merged (the caller releases that many flow-control credits).
    pub batches: u32,
}

#[derive(Debug)]
struct Open {
    key: Vec<u8>,
    group: Group,
    bytes: usize,
    opened_at_ms: u64,
}

/// Merges batches. One per sink.
#[derive(Debug)]
pub struct Coalescer {
    limits: Limits,
    open: Vec<Open>,
}

/// Identity of a (source, resource) pair: deterministic for scalar resource attributes.
fn key_of(batch: &EventBatch) -> Vec<u8> {
    let mut key = batch.source.as_bytes().to_vec();
    let mut pairs: Vec<_> = batch.resource.iter().collect();
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    for (k, v) in pairs {
        key.push(0);
        key.extend_from_slice(k.as_bytes());
        key.push(0);
        key.extend_from_slice(&v.encode_to_vec());
    }
    key
}

impl Coalescer {
    /// Longest the oldest event waits, in milliseconds.
    pub fn max_delay_ms(&self) -> u64 {
        self.limits.max_delay_ms
    }

    /// A coalescer with no open accumulation.
    pub fn new(limits: &Batching) -> Self {
        Self {
            limits: limits.into(),
            open: Vec::new(),
        }
    }

    /// Adds `batch` (`bytes` is its encoded size, known to the caller for free) and returns the
    /// merged batches this closed.
    pub fn push(&mut self, batch: EventBatch, bytes: usize, now_ms: u64) -> Vec<Group> {
        let key = key_of(&batch);
        let mut closed = Vec::new();
        let idx = match self.open.iter().position(|o| o.key == key) {
            Some(i) => {
                let o = &self.open[i];
                // Close first if this batch would overflow the open one.
                if o.group.batch.events.len() + batch.events.len() > self.limits.max_events
                    || o.bytes + bytes > self.limits.max_bytes
                {
                    closed.push(self.open.remove(i).group);
                    None
                } else {
                    Some(i)
                }
            }
            None => None,
        };
        match idx {
            Some(i) => {
                let o = &mut self.open[i];
                o.group.batch.events.extend(batch.events);
                o.group.batches += 1;
                o.bytes += bytes;
            }
            None => {
                if self.open.len() >= MAX_OPEN {
                    // Oldest first: entries are appended, so index 0 opened earliest.
                    closed.push(self.open.remove(0).group);
                }
                let group = Group { batch, batches: 1 };
                self.open.push(Open {
                    key,
                    group,
                    bytes,
                    opened_at_ms: now_ms,
                });
            }
        }
        // A merged batch that is now full does not wait for the timer.
        if let Some(i) = self.open.iter().position(|o| {
            o.group.batch.events.len() >= self.limits.max_events || o.bytes >= self.limits.max_bytes
        }) {
            closed.push(self.open.remove(i).group);
        }
        closed
    }

    /// Closes accumulations whose oldest event has waited `max_delay_ms`.
    pub fn poll(&mut self, now_ms: u64) -> Vec<Group> {
        let max = self.limits.max_delay_ms;
        let (expired, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut self.open)
            .into_iter()
            .partition(|o| now_ms.saturating_sub(o.opened_at_ms) >= max);
        self.open = keep;
        expired.into_iter().map(|o| o.group).collect()
    }

    /// Closes everything (shutdown, drain).
    pub fn drain(&mut self) -> Vec<Group> {
        std::mem::take(&mut self.open)
            .into_iter()
            .map(|o| o.group)
            .collect()
    }

    /// Events currently held.
    pub fn pending_events(&self) -> usize {
        self.open.iter().map(|o| o.group.batch.events.len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tributary_proto::event::v1::{value::Kind, Event, Value};

    fn batch(source: &str, svc: &str, first: u64, n: u64) -> EventBatch {
        EventBatch {
            id: format!("{first}"),
            source: source.into(),
            resource: [(
                "service.name".to_owned(),
                Value {
                    kind: Some(Kind::StringValue(svc.into())),
                },
            )]
            .into(),
            events: (first..first + n)
                .map(|i| Event {
                    time_unix_nano: i,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    fn limits(max_events: usize) -> Batching {
        Batching {
            max_events: max_events as u32,
            ..Default::default()
        }
    }

    #[test]
    fn small_batches_with_the_same_resource_merge_until_the_limit() {
        let mut c = Coalescer::new(&limits(10));
        assert!(c.push(batch("in", "a", 0, 4), 100, 0).is_empty());
        assert!(c.push(batch("in", "a", 4, 4), 100, 1).is_empty());
        let out = c.push(batch("in", "a", 8, 4), 100, 2); // would make 12 > 10: closes the 8
        assert_eq!(out.len(), 1);
        assert_eq!((out[0].batch.events.len(), out[0].batches), (8, 2));
        assert_eq!(c.pending_events(), 4);
    }

    #[test]
    fn different_resources_never_merge() {
        let mut c = Coalescer::new(&limits(100));
        c.push(batch("in", "a", 0, 1), 10, 0);
        c.push(batch("in", "b", 1, 1), 10, 0);
        c.push(batch("other", "a", 2, 1), 10, 0);
        let out = c.drain();
        assert_eq!(out.len(), 3);
        assert!(out.iter().all(|g| g.batches == 1));
    }

    #[test]
    fn a_batch_larger_than_the_limit_goes_out_alone() {
        let mut c = Coalescer::new(&limits(5));
        let out = c.push(batch("in", "a", 0, 50), 10, 0);
        assert_eq!((out.len(), out[0].batch.events.len()), (1, 50));
        assert_eq!(c.pending_events(), 0);
    }

    #[test]
    fn the_byte_limit_closes_too() {
        let mut c = Coalescer::new(&Batching {
            max_events: 1000,
            max_bytes: 250,
            ..Default::default()
        });
        assert!(c.push(batch("in", "a", 0, 1), 100, 0).is_empty());
        assert!(c.push(batch("in", "a", 1, 1), 100, 0).is_empty());
        let out = c.push(batch("in", "a", 2, 1), 100, 0);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].batch.events.len(), 2);
    }

    #[test]
    fn the_delay_counts_from_the_oldest_event() {
        let mut c = Coalescer::new(&limits(1000));
        c.push(batch("in", "a", 0, 1), 10, 1000);
        c.push(batch("in", "a", 1, 1), 10, 1090);
        assert!(c.poll(1099).is_empty());
        let out = c.poll(1100);
        assert_eq!(
            (out.len(), out[0].batch.events.len(), out[0].batches),
            (1, 2, 2)
        );
        assert!(c.poll(9999).is_empty());
    }

    #[test]
    fn opening_too_many_accumulations_flushes_the_oldest() {
        let mut c = Coalescer::new(&limits(1000));
        for i in 0..MAX_OPEN {
            assert!(c
                .push(batch("in", &format!("svc{i}"), i as u64, 1), 10, 0)
                .is_empty());
        }
        let out = c.push(batch("in", "one-more", 999, 1), 10, 0);
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].batch.resource["service.name"].kind,
            Some(Kind::StringValue("svc0".into()))
        );
    }

    proptest! {
        /// Whatever the arrival pattern, every event comes out exactly once, in order within its
        /// resource, and no merged batch exceeds the limit unless one input batch alone did.
        #[test]
        fn every_event_comes_out_exactly_once_in_order(
            plan in proptest::collection::vec((0u8..4, 1u64..8), 1..60),
            max_events in 1usize..20,
            polls in proptest::collection::vec(any::<bool>(), 60),
        ) {
            let mut c = Coalescer::new(&limits(max_events));
            let (mut out, mut next, mut now) = (Vec::new(), 0u64, 0u64);
            for (i, (svc, n)) in plan.iter().enumerate() {
                now += 30;
                out.extend(c.push(batch("in", &format!("s{svc}"), next, *n), 10, now));
                next += n;
                if polls[i] {
                    out.extend(c.poll(now));
                }
            }
            out.extend(c.drain());
            let mut all: Vec<u64> = out.iter().flat_map(|g| g.batch.events.iter().map(|e| e.time_unix_nano)).collect();
            all.sort_unstable();
            prop_assert_eq!(all, (0..next).collect::<Vec<_>>());
            for g in &out {
                let times: Vec<u64> = g.batch.events.iter().map(|e| e.time_unix_nano).collect();
                prop_assert!(times.windows(2).all(|w| w[0] < w[1]), "order within a group");
                prop_assert!(g.batch.events.len() <= max_events || g.batches == 1);
            }
            for svc in 0u8..4 {
                let name = format!("s{svc}");
                let seq: Vec<u64> = out.iter().filter(|g| g.batch.resource["service.name"].kind == Some(Kind::StringValue(name.clone()))).flat_map(|g| g.batch.events.iter().map(|e| e.time_unix_nano)).collect();
                prop_assert!(seq.windows(2).all(|w| w[0] < w[1]), "order across groups of one resource");
            }
        }
    }
}
