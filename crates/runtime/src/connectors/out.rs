// SPDX-License-Identifier: AGPL-3.0-or-later

//! What every connector shares: handing batches of one source to the node's sink.

use crate::adapters::source::{BatchSink, Rejected};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tributary_pipeline::Broken;
use tributary_proto::event::v1::{value::Kind, Event, EventBatch, Value};

/// How long a reader waits before offering a refused batch again.
pub(super) const RETRY_DELAY: Duration = Duration::from_millis(50);

/// Wall-clock time as nanoseconds since the epoch (the observed time of an event).
pub(super) fn now_nanos() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// One source's way into the node.
pub(super) struct Out {
    pub(super) source: String,
    pub(super) stage: String,
    pub(super) sink: Arc<dyn BatchSink>,
    sequence: AtomicU64,
}

impl Out {
    pub(super) fn new(source: String, sink: Arc<dyn BatchSink>) -> Self {
        Self {
            stage: format!("source:{source}"),
            source,
            sink,
            sequence: AtomicU64::new(0),
        }
    }

    pub(super) fn batch(&self, events: Vec<Event>) -> EventBatch {
        self.batch_with(HashMap::new(), events)
    }

    fn batch_with(&self, resource: HashMap<String, Value>, events: Vec<Event>) -> EventBatch {
        EventBatch {
            id: ulid::Ulid::new().to_string(),
            sequence: self.sequence.fetch_add(1, Ordering::SeqCst),
            source: self.source.clone(),
            resource,
            events,
        }
    }

    /// Offers `events` until the pipeline takes them (backpressure: the caller reads no further
    /// meanwhile). False when the node is shutting down.
    pub(super) async fn deliver(&self, events: Vec<Event>) -> bool {
        self.deliver_with(HashMap::new(), events).await
    }

    /// [`Out::deliver`] with resource attributes shared by the events (an archive's).
    pub(super) async fn deliver_with(
        &self,
        resource: HashMap<String, Value>,
        events: Vec<Event>,
    ) -> bool {
        loop {
            match self
                .sink
                .accept(
                    &self.source,
                    self.batch_with(resource.clone(), events.clone()),
                )
                .await
            {
                Ok(()) => return true,
                Err(Rejected::Busy) => tokio::time::sleep(RETRY_DELAY).await,
                Err(Rejected::ShuttingDown) => return false,
            }
        }
    }
}

/// A record cut by an event breaker as an event: the record is the body; a record that did not
/// fit its format also carries `breaker.parse_error`.
pub(super) fn event_of(
    record: Broken,
    observed: u64,
    mut attributes: HashMap<String, Value>,
) -> Event {
    attributes.extend(record.attributes);
    if record.parse_error {
        attributes.insert(
            "breaker.parse_error".to_owned(),
            Value {
                kind: Some(Kind::BoolValue(true)),
            },
        );
    }
    Event {
        time_unix_nano: record.time_unix_nano,
        observed_time_unix_nano: observed,
        body: Some(record.body),
        attributes,
        ..Default::default()
    }
}
