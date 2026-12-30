// SPDX-License-Identifier: AGPL-3.0-or-later

//! Group commit for a sink: deliveries that arrive while a write is in progress are merged into
//! the next write instead of each paying for its own.
//!
//! Theory of operation: a delivery adds its batch to `pending`, then takes the writer lock. The
//! holder takes everything pending, merges neighbours that share a source and resource, writes
//! each merged batch once, and hands every constituent the result. A delivery whose batch was
//! already written by the previous holder finds its answer waiting and returns it. Nothing is
//! acknowledged before its write finished, so the durable queue still owns every batch until
//! then, and a crash loses nothing the queue held. There is no timer: batching happens only when
//! the sink is slower than the arrivals, so an idle sink adds no latency. A holder that is
//! cancelled mid-write drops its waiters' senders; they see `Cancelled` and are retried like any
//! transient failure.

use std::sync::Arc;

use tokio::sync::{oneshot, Mutex};
use tributary_proto::event::v1::EventBatch;

use crate::adapters::sinks::{Sink, SinkError};

/// What a batch writer does; the sink enum and test doubles implement it.
#[async_trait::async_trait]
pub(crate) trait Write: Send + 'static {
    /// Writes one batch.
    async fn write(&mut self, batch: &EventBatch) -> Result<(), SinkError>;
}

#[async_trait::async_trait]
impl Write for Sink {
    async fn write(&mut self, batch: &EventBatch) -> Result<(), SinkError> {
        Sink::write(self, batch).await
    }
}

/// The outcome of the write a batch took part in.
pub(crate) struct Written {
    /// `None` on success; shared by every batch merged into the failed write.
    pub(crate) error: Option<Arc<SinkError>>,
    /// Whether this caller performed the write (it records the circuit verdict and timing once).
    pub(crate) led: bool,
    /// How long the write took, for the leader.
    pub(crate) took: std::time::Duration,
}

struct Waiting {
    batch: EventBatch,
    done: oneshot::Sender<Written>,
}

/// A sink writer shared by concurrent deliveries.
pub(crate) struct GroupWriter<W: Write> {
    writer: Mutex<W>,
    pending: std::sync::Mutex<Vec<Waiting>>,
}

fn same_stream(a: &EventBatch, b: &EventBatch) -> bool {
    a.source == b.source && a.resource == b.resource
}

impl<W: Write> GroupWriter<W> {
    pub(crate) fn new(writer: W) -> Self {
        Self {
            writer: Mutex::new(writer),
            pending: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Batches waiting for the next write.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Writes `batch`, together with whatever else is waiting when the writer is free. `None`
    /// means the write was abandoned (its leader was cancelled).
    pub(crate) async fn write(&self, batch: EventBatch) -> Option<Written> {
        let (done, mine) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Waiting { batch, done });
        let mut mine = mine;
        let mut writer = self.writer.lock().await;
        if let Ok(answer) = mine.try_recv() {
            return Some(answer);
        }
        let taken = std::mem::take(
            &mut *self
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let mut waiting = taken.into_iter().peekable();
        while let Some(first) = waiting.next() {
            let mut merged = first.batch;
            let mut members = vec![first.done];
            while let Some(next) = waiting.next_if(|n| same_stream(&merged, &n.batch)) {
                merged.events.extend(next.batch.events);
                members.push(next.done);
            }
            let started = std::time::Instant::now();
            let error = writer.write(&merged).await.err().map(Arc::new);
            let took = started.elapsed();
            for (i, member) in members.into_iter().enumerate() {
                // A member that gave up (its delivery was cancelled) just misses its answer.
                let _unused = member.send(Written {
                    error: error.clone(),
                    led: i == 0,
                    took,
                });
            }
        }
        drop(writer);
        mine.await.ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tributary_proto::event::v1::Event;

    /// Records each write's size; the first one blocks until released.
    struct Probe {
        sizes: Arc<std::sync::Mutex<Vec<usize>>>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Semaphore>,
        first: bool,
    }

    #[async_trait::async_trait]
    impl Write for Probe {
        async fn write(&mut self, batch: &EventBatch) -> Result<(), SinkError> {
            self.sizes.lock().unwrap().push(batch.events.len());
            if self.first {
                self.first = false;
                self.entered.notify_one();
                self.release.acquire().await.unwrap().forget();
            }
            Ok(())
        }
    }

    fn batch(source: &str, n: usize) -> EventBatch {
        EventBatch {
            source: source.to_owned(),
            events: vec![Event::default(); n],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn deliveries_that_pile_up_behind_a_write_are_merged_into_one_next_write() {
        let sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (entered, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Semaphore::new(0)),
        );
        let gw = Arc::new(GroupWriter::new(Probe {
            sizes: sizes.clone(),
            entered: entered.clone(),
            release: release.clone(),
            first: true,
        }));
        let first = tokio::spawn({
            let gw = gw.clone();
            async move { gw.write(batch("in", 1)).await }
        });
        entered.notified().await; // the first write is in progress and holds the writer
        let rest: Vec<_> = (0..5)
            .map(|_| {
                let gw = gw.clone();
                tokio::spawn(async move { gw.write(batch("in", 2)).await })
            })
            .collect();
        while gw.waiting() < 5 {
            tokio::task::yield_now().await;
        }
        release.add_permits(1);
        let led_first = first.await.unwrap().unwrap();
        assert!(led_first.led && led_first.error.is_none());
        let mut led = 0;
        for r in rest {
            let w = r.await.unwrap().unwrap();
            assert!(w.error.is_none());
            led += usize::from(w.led);
        }
        assert_eq!(led, 1, "exactly one delivery performed the merged write");
        assert_eq!(
            *sizes.lock().unwrap(),
            vec![1, 10],
            "five batches of two became one write of ten"
        );
    }

    #[tokio::test]
    async fn batches_of_different_sources_are_written_separately_in_one_pass() {
        let sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (entered, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Semaphore::new(0)),
        );
        let gw = Arc::new(GroupWriter::new(Probe {
            sizes: sizes.clone(),
            entered: entered.clone(),
            release: release.clone(),
            first: true,
        }));
        let first = tokio::spawn({
            let gw = gw.clone();
            async move { gw.write(batch("a", 1)).await }
        });
        entered.notified().await;
        let others: Vec<_> = ["a", "b", "b"]
            .into_iter()
            .map(|s| {
                let gw = gw.clone();
                tokio::spawn(async move { gw.write(batch(s, 3)).await })
            })
            .collect();
        while gw.waiting() < 3 {
            tokio::task::yield_now().await;
        }
        release.add_permits(1);
        first.await.unwrap().unwrap();
        for o in others {
            o.await.unwrap().unwrap();
        }
        assert_eq!(*sizes.lock().unwrap(), vec![1, 3, 6]);
    }
}
