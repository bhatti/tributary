// SPDX-License-Identifier: AGPL-3.0-or-later

//! The two actor kinds of the data path. Messages carry one prost-encoded `EventBatch`.
//! Accounting: every event that enters a stage leaves it as `out` or as a counted drop.

use crate::flight::Flights;
use crate::queue::SinkQueue;
use crate::telemetry::{events_dropped, events_in, events_out, pipeline_batch, stage_processed};
use async_trait::async_trait;
use plexspaces_actor::{
    Actor, ActorContext, ActorError, ActorRefError, BehaviorError, BehaviorType, ExitReason,
};
use plexspaces_proto::common::v1::Message;
use plexspaces_sdk::{ActorRef, RequestContext};
use prost::Message as _;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tributary_kernel::{DropReason, TransformResult};
use tributary_pipeline::{Pipeline, RouteFilter};
use tributary_proto::event::v1::{Event, EventBatch};

/// Why the runtime could not start or stop cleanly.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    /// The config is not valid.
    #[error("config: {0}")]
    Config(#[from] tributary_config::ConfigError),
    /// A sink could not be built.
    #[error("{0}")]
    Sink(#[from] crate::adapters::sinks::SinkBuildError),
    /// A VRL stage did not compile (the loader normally catches this first).
    #[error("pipeline '{pipeline}': {source}")]
    Pipeline {
        /// The pipeline id.
        pipeline: String,
        /// The compile error.
        source: tributary_pipeline::CompileError,
    },
    /// A route filter did not compile.
    #[error("route filter: {0}")]
    Filter(String),
    /// A listen address could not be bound.
    #[error("cannot listen on {addr}: {source}")]
    Bind {
        /// The address.
        addr: String,
        /// The I/O error.
        source: std::io::Error,
    },
    /// The PlexSpaces node failed to start or spawn an actor.
    #[error("node: {0}")]
    Node(String),
    /// The platform (PlexSpaces release file or node) could not be loaded or started.
    #[error("platform: {0}")]
    Platform(String),
    /// Shutdown budget ran out with events still in flight; they were counted as dropped.
    #[error(
        "drain timed out with {remaining} events still in flight (counted as dropped: shutdown)"
    )]
    DrainTimeout {
        /// Events not delivered.
        remaining: u64,
    },
}

/// Hands a batch to an actor whose mailbox blocks the sender while it is full (see
/// `spawn_actor`), waiting up to `budget`. Returns false if the budget ran out (the caller
/// decides what that means).
pub(crate) async fn tell_batch(
    target: &ActorRef,
    ctx: &RequestContext,
    batch: &EventBatch,
    budget: Duration,
) -> Result<Option<usize>, ActorRefError> {
    let payload = batch.encode_to_vec();
    let bytes = payload.len();
    let msg = Message {
        id: ulid::Ulid::new().to_string(),
        payload,
        ..Default::default()
    };
    match tokio::time::timeout(budget, target.tell(ctx, msg)).await {
        Ok(Ok(())) => Ok(Some(bytes)),
        Ok(Err(e)) => Err(e),
        Err(_elapsed) => Ok(None),
    }
}

fn decode(msg: &Message) -> Result<EventBatch, BehaviorError> {
    EventBatch::decode(msg.payload.as_slice())
        .map_err(|e| BehaviorError::ProcessingError(format!("undecodable batch: {e}")))
}

/// One destination of a pipeline: a sink actor and the filter that picks its events.
pub(crate) struct OutputRef {
    pub(crate) sink: ActorRef,
    pub(crate) filter: Option<RouteFilter>,
}

/// Runs a pipeline's transform chain over a batch and forwards survivors to every output whose
/// filter matches.
///
/// Counting: an event that goes to k outputs is k copies, and each extra copy is counted as an
/// event entering this stage (and holds its own slot of the in-flight window), so
/// `in = out + dropped` holds with `out` counting delivered copies.
pub(crate) struct PipelineActor {
    pub(crate) stage: String,
    /// Which copy of a sharded pipeline this is (0 when it is not sharded).
    pub(crate) shard: u32,
    pub(crate) pipeline: Pipeline,
    pub(crate) outputs: Vec<OutputRef>,
    pub(crate) ctx: RequestContext,
    pub(crate) flight: Arc<Flights>,
    pub(crate) window: Arc<Semaphore>,
    pub(crate) forward_budget: Duration,
}

impl plexspaces_sdk::DeclaredFacets for PipelineActor {
    fn declared_facets() -> &'static [&'static str] {
        &[]
    }
}

#[async_trait]
impl Actor for PipelineActor {
    async fn handle_message(
        &mut self,
        _ctx: &ActorContext,
        msg: Message,
    ) -> Result<(), BehaviorError> {
        match msg.message_type.as_str() {
            TICK => {
                let events = self.pipeline.flush(now_of(&msg));
                self.emit(events).await;
                return Ok(());
            }
            FLUSH => {
                let events = self.pipeline.flush_all(now_of(&msg));
                self.emit(events).await;
                // The sender counted this flush as in flight so a drain waits for it.
                self.flight.leave("", 1);
                return Ok(());
            }
            _ => {}
        }
        let batch = decode(&msg)?;
        let n = batch.events.len() as u64;
        events_in(&self.stage, n);
        pipeline_batch(&self.stage, self.shard);
        let mut out = Vec::with_capacity(batch.events.len());
        let mut dropped = 0u64;
        let started = std::time::Instant::now();
        for event in batch.events {
            match self.pipeline.run(event) {
                TransformResult::Pass(e) => out.push(e),
                TransformResult::Split(es) => out.extend(es),
                TransformResult::Drop(reason) => {
                    events_dropped(&self.stage, reason, 1);
                    dropped += 1;
                }
            }
        }
        stage_processed(&self.stage, started.elapsed().as_secs_f64());
        // In flight now: n minus drops that already left. A split makes `out` longer than that.
        self.flight.leave(&batch.source, dropped);
        let produced = out.len() as u64;
        self.flight
            .enter(&batch.source, produced.saturating_sub(n - dropped));
        if out.is_empty() {
            self.window.add_permits(1);
            return Ok(());
        }
        self.forward(&batch.source, batch.sequence, &batch.resource, out, true)
            .await;
        Ok(())
    }

    fn behavior_type(&self) -> BehaviorType {
        BehaviorType::Custom("TributaryPipeline".to_owned())
    }
}

/// Message type of the periodic tick that closes aggregate windows; the payload is the time.
pub(crate) const TICK: &str = "tick";
/// Message type that emits every open window (drain); the sender counts it in flight first.
pub(crate) const FLUSH: &str = "flush";

/// The time a tick or flush carries (nanoseconds since the epoch), big-endian in the payload.
fn now_of(msg: &Message) -> u64 {
    msg.payload
        .as_slice()
        .try_into()
        .map(u64::from_be_bytes)
        .unwrap_or_default()
}

/// The payload of a tick or flush sent now.
pub(crate) fn now_payload() -> Vec<u8> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    nanos.to_be_bytes().to_vec()
}

impl PipelineActor {
    /// Sends the metrics a window flush produced. They enter this stage here (no source batch
    /// made them) and take their own window slots.
    async fn emit(&mut self, events: Vec<Event>) {
        if events.is_empty() {
            return;
        }
        let n = events.len() as u64;
        events_in(&self.stage, n);
        self.flight.enter("", n);
        self.forward("", 0, &Default::default(), events, false)
            .await;
    }

    /// Sends `out` to the outputs whose filter matches. `permit_held` says whether the caller
    /// already holds a window slot (a batch from a source does; a window flush does not and
    /// takes one per copy).
    async fn forward(
        &mut self,
        source: &str,
        sequence: u64,
        resource: &std::collections::HashMap<String, tributary_proto::event::v1::Value>,
        out: Vec<Event>,
        mut permit_held: bool,
    ) {
        let produced = out.len() as u64;
        // Pick the outputs of each event.
        let mut copies: Vec<Vec<Event>> = vec![Vec::new(); self.outputs.len()];
        let (mut unrouted, mut filter_failed) = (0u64, 0u64);
        for event in out {
            let mut taken = false;
            let mut failed = false;
            for (i, output) in self.outputs.iter_mut().enumerate() {
                let wanted = match output.filter.as_mut() {
                    None => true,
                    Some(f) => f.matches(&event).unwrap_or_else(|_| {
                        failed = true;
                        false
                    }),
                };
                if wanted {
                    copies[i].push(event.clone());
                    taken = true;
                }
            }
            if !taken {
                unrouted += 1;
                filter_failed += u64::from(failed);
            }
        }
        if unrouted > 0 {
            // A filter that errors on an event keeps it from that output, counted as invalid.
            let invalid = filter_failed.min(unrouted);
            events_dropped(&self.stage, DropReason::DropReasonInvalid, invalid);
            events_dropped(
                &self.stage,
                DropReason::DropReasonFiltered,
                unrouted - invalid,
            );
            self.flight.leave(source, unrouted);
        }
        let routed = produced - unrouted;
        let total: u64 = copies.iter().map(|c| c.len() as u64).sum();
        if total > routed {
            events_in(&self.stage, total - routed);
            self.flight.enter(source, total - routed);
        }
        let mut delivered = 0u64;
        for (events, output) in copies.into_iter().zip(&self.outputs) {
            if events.is_empty() {
                continue;
            }
            let n = events.len() as u64;
            // The batch's own slot goes to the first copy; every further copy takes one.
            if !permit_held {
                match tokio::time::timeout(self.forward_budget, self.window.acquire()).await {
                    Ok(Ok(p)) => p.forget(),
                    Ok(Err(_)) | Err(_) => {
                        events_dropped(&self.stage, DropReason::DropReasonOverflow, n);
                        self.flight.leave(source, n);
                        continue;
                    }
                }
            }
            permit_held = false;
            let forwarded = EventBatch {
                id: ulid::Ulid::new().to_string(),
                sequence,
                source: source.to_owned(),
                resource: resource.clone(),
                events,
            };
            match tell_batch(&output.sink, &self.ctx, &forwarded, self.forward_budget).await {
                Ok(Some(_)) => delivered += n,
                Ok(None) | Err(_) => {
                    events_dropped(&self.stage, DropReason::DropReasonOverflow, n);
                    self.flight.leave(&forwarded.source, n);
                    self.window.add_permits(1);
                }
            }
        }
        if permit_held {
            // Every event was unrouted: the batch's slot is free.
            self.window.add_permits(1);
        }
        events_out(&self.stage, delivered);
    }
}

/// Hands batches to one sink's queue; the queue's [`RelayActor`] delivers them (see `queue.rs`).
pub(crate) struct SinkActor {
    pub(crate) stage: String,
    pub(crate) queue: Arc<SinkQueue>,
}

impl plexspaces_sdk::DeclaredFacets for SinkActor {
    fn declared_facets() -> &'static [&'static str] {
        &[]
    }
}

#[async_trait]
impl Actor for SinkActor {
    async fn handle_message(
        &mut self,
        _ctx: &ActorContext,
        msg: Message,
    ) -> Result<(), BehaviorError> {
        let batch = decode(&msg)?;
        let n = batch.events.len() as u64;
        events_in(&self.stage, n);
        self.queue.enqueue(batch, n, msg.payload.len()).await;
        Ok(())
    }

    fn behavior_type(&self) -> BehaviorType {
        BehaviorType::Custom("TributarySink".to_owned())
    }
}

/// Message type a watcher sends a [`RelayActor`] when its queue's relay or flush task died.
pub(crate) const RELAY_FAILED: &str = "relay-failed";

/// Runs one sink queue's relay and flush tasks. It is a supervised child: when a task dies (a sink
/// write panicked) the watcher tells it so, it fails on purpose, and the supervisor starts a fresh
/// one whose `init` restarts delivery over the same queue (see `supervision.rs`).
pub(crate) struct RelayActor {
    pub(crate) queue: Arc<SinkQueue>,
}

impl plexspaces_sdk::DeclaredFacets for RelayActor {
    fn declared_facets() -> &'static [&'static str] {
        &[]
    }
}

#[async_trait]
impl Actor for RelayActor {
    async fn init(&mut self, _ctx: &ActorContext) -> Result<(), ActorError> {
        self.queue
            .spawn()
            .await
            .map_err(|e| ActorError::InvalidState(e.to_string()))
    }

    async fn terminate(
        &mut self,
        _ctx: &ActorContext,
        reason: &ExitReason,
    ) -> Result<(), ActorError> {
        if matches!(reason, ExitReason::Error(_)) {
            // A restart follows: stop the tasks but keep the queue open for the next `init`.
            self.queue.halt().await;
        } else {
            self.queue.stop().await;
        }
        Ok(())
    }

    async fn handle_message(
        &mut self,
        _ctx: &ActorContext,
        msg: Message,
    ) -> Result<(), BehaviorError> {
        if msg.message_type == RELAY_FAILED {
            return Err(BehaviorError::InstancePoisoned(
                "the queue's relay task ended".to_owned(),
            ));
        }
        Ok(())
    }

    fn behavior_type(&self) -> BehaviorType {
        BehaviorType::Custom("TributaryRelay".to_owned())
    }
}

/// Runs one long-lived task as a supervised child (see `supervision.rs`): `init` starts it, a
/// watcher's [`RELAY_FAILED`] message after the task panicked makes the actor fail on purpose so
/// the supervisor starts a new one, and `terminate` ends it.
pub(crate) struct TaskActor {
    pub(crate) life: Arc<crate::supervision::Lifecycle>,
    pub(crate) start: Box<dyn Fn() -> tokio::task::JoinHandle<()> + Send + Sync>,
    pub(crate) task: Option<tokio::task::JoinHandle<()>>,
}

impl plexspaces_sdk::DeclaredFacets for TaskActor {
    fn declared_facets() -> &'static [&'static str] {
        &[]
    }
}

#[async_trait]
impl Actor for TaskActor {
    async fn init(&mut self, _ctx: &ActorContext) -> Result<(), ActorError> {
        self.task = Some((self.start)());
        Ok(())
    }

    async fn terminate(
        &mut self,
        _ctx: &ActorContext,
        reason: &ExitReason,
    ) -> Result<(), ActorError> {
        if !matches!(reason, ExitReason::Error(_)) {
            self.life.close();
        }
        if let Some(t) = self.task.take() {
            t.abort();
        }
        Ok(())
    }

    async fn handle_message(
        &mut self,
        _ctx: &ActorContext,
        msg: Message,
    ) -> Result<(), BehaviorError> {
        if msg.message_type == RELAY_FAILED {
            return Err(BehaviorError::InstancePoisoned(
                "the supervised task ended".to_owned(),
            ));
        }
        Ok(())
    }

    fn behavior_type(&self) -> BehaviorType {
        BehaviorType::Custom("TributaryTask".to_owned())
    }
}
