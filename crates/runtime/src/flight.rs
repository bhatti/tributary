// SPDX-License-Identifier: AGPL-3.0-or-later

//! Counts events that entered the data path but have not finished (written or dropped), so
//! shutdown can wait for exactly that to reach zero instead of sleeping.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Notify;

/// Events in flight.
#[derive(Debug, Default)]
pub(crate) struct InFlight {
    events: AtomicU64,
    changed: Notify,
}

impl InFlight {
    pub(crate) fn enter(&self, n: u64) {
        self.events.fetch_add(n, Ordering::SeqCst);
    }

    pub(crate) fn leave(&self, n: u64) {
        self.events.fetch_sub(n, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    pub(crate) fn current(&self) -> u64 {
        self.events.load(Ordering::SeqCst)
    }

    /// Resolves when nothing is in flight.
    pub(crate) async fn drained(&self) {
        loop {
            let notified = self.changed.notified();
            if self.current() == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// A generation's in-flight events, in total (shutdown and reload drain on it) and per source. A
/// source waits on its own count to learn that everything it handed over is final: written, made
/// durable in a queue, or dropped. That is the acknowledgement a replayable source (file tail)
/// gates its checkpoint on. The per-source counters are fixed when the generation is built, so a
/// batch pays one hash lookup and no lock.
#[derive(Debug, Default)]
pub(crate) struct Flights {
    total: InFlight,
    sources: HashMap<String, InFlight>,
}

impl Flights {
    pub(crate) fn new<'a>(sources: impl IntoIterator<Item = &'a str>) -> Self {
        Self {
            total: InFlight::default(),
            sources: sources
                .into_iter()
                .map(|s| (s.to_owned(), InFlight::default()))
                .collect(),
        }
    }

    pub(crate) fn enter(&self, source: &str, n: u64) {
        self.total.enter(n);
        if let Some(f) = self.sources.get(source) {
            f.enter(n);
        }
    }

    pub(crate) fn leave(&self, source: &str, n: u64) {
        if let Some(f) = self.sources.get(source) {
            f.leave(n);
        }
        self.total.leave(n);
    }

    pub(crate) fn current(&self) -> u64 {
        self.total.current()
    }

    pub(crate) async fn drained(&self) {
        self.total.drained().await;
    }

    /// Resolves when everything `source` handed over is final. A source this generation does not
    /// route has nothing in flight.
    pub(crate) async fn settled(&self, source: &str) {
        if let Some(f) = self.sources.get(source) {
            f.drained().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn drained_resolves_only_when_everything_left() {
        let f = Arc::new(InFlight::default());
        f.enter(3);
        let waiter = tokio::spawn({
            let f = f.clone();
            async move { f.drained().await }
        });
        f.leave(2);
        assert!(!waiter.is_finished());
        f.leave(1);
        waiter.await.unwrap();
        assert_eq!(f.current(), 0);
    }

    #[tokio::test]
    async fn drained_is_immediate_when_empty() {
        InFlight::default().drained().await;
    }

    #[tokio::test]
    async fn a_source_settles_independently_of_the_others() {
        let f = Flights::new(["a", "b"]);
        f.enter("a", 2);
        f.enter("b", 5);
        f.leave("a", 2);
        f.settled("a").await;
        assert_eq!(f.current(), 5);
        f.leave("b", 5);
        f.settled("b").await;
        f.drained().await;
    }

    #[tokio::test]
    async fn settling_waits_for_the_last_event_of_that_source() {
        let f = std::sync::Arc::new(Flights::new(["a"]));
        f.enter("a", 1);
        let waiter = tokio::spawn({
            let f = f.clone();
            async move { f.settled("a").await }
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        f.leave("a", 1);
        waiter.await.unwrap();
    }

    #[tokio::test]
    async fn an_unknown_source_counts_in_total_only() {
        let f = Flights::new(["a"]);
        f.enter("zzz", 3);
        assert_eq!(f.current(), 3);
        f.leave("zzz", 3);
        f.settled("zzz").await;
        f.drained().await;
    }
}
