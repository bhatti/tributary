// SPDX-License-Identifier: AGPL-3.0-or-later

//! The sink queue: a PlexSpaces channel (SQLite file when `queue_path` is set, in-memory
//! otherwise) drained by PlexSpaces' `OutboxRelay` into the sink. The channel gives durability and
//! at-least-once delivery, the relay gives backoff (nack with delay) and AIMD concurrency.
//! This module only adds what the relay cannot know: the sink's own failure classes, the
//! readable dead-letter file, and exact per-event accounting.

use crate::actors::RuntimeError;
use crate::adapters::sinks::{Sink, SinkError};
use crate::flight::{Flights, InFlight};
use crate::group_write::GroupWriter;
use crate::supervision::Lifecycle;
use crate::telemetry::{
    bytes_out, circuit_rejected, events_dead_lettered, events_dropped, events_in, events_out,
    events_recovered, sink_circuit_open, sink_retry, sink_write_seconds,
};
use crate::telemetry::{sink_queue_age, sink_queued_events};
use plexspaces_channel::outbox::{ConcurrencyLimiter, DeliveryError, MessageDelivery, OutboxRelay};
use plexspaces_channel::{Channel, ChannelScope, InMemoryChannel, SqlChannel};
use plexspaces_common::circuit_breaker::CircuitBreaker;
use plexspaces_proto::channel::v1::{
    channel_config, ChannelConfig, ChannelProvider, DeliveryGuarantee, SqliteConfig,
};
use plexspaces_proto::circuitbreaker::prv::CircuitBreakerConfig;
use plexspaces_proto::common::v1::{Message, RetryPolicy as ProtoRetryPolicy};
use plexspaces_proto::outbox::v1::{ConcurrencyConfig, OutboxConfig};
use plexspaces_sdk::RequestContext;
use prost::Message as _;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore};
use tributary_kernel::{
    Batching, Coalescer, DropReason, Failure, Group, Retry, RetryPolicy, RetryPolicyExt,
};
use tributary_proto::event::v1::EventBatch;

/// Batches a durable queue may hold when the config does not say.
const DEFAULT_MAX_QUEUED_BATCHES: u32 = 10_000;
/// The relay never decides to give up itself; the delivery wrapper does (it knows failure classes).
const RELAY_NEVER_GIVES_UP: u32 = 1_000_000;

/// Bounds on how long an idle relay waits before re-reading its queue.
const MIN_IDLE_POLL: Duration = Duration::from_millis(50);
const MAX_IDLE_POLL: Duration = Duration::from_secs(1);

/// How long a stopping queue waits for an in-progress delivery before abandoning it.
const STOP_GRACE: Duration = Duration::from_secs(1);

/// What happens to the node-wide accounting when a batch reaches its final state.
#[derive(Clone)]
pub(crate) struct Settle {
    flight: Arc<Flights>,
    window: Arc<Semaphore>,
    /// Present for a durable queue: batches have already left flight (they are on disk), and this
    /// bounds how many may wait there.
    queue_permits: Option<Arc<Semaphore>>,
    /// Events accepted into queues during this run and not yet final (shutdown waits on it).
    queued: Arc<InFlight>,
    /// This sink's share of `queued`, exported as the queue depth gauge.
    depth: Arc<InFlight>,
    stage: String,
}

impl Settle {
    /// An event batch was accepted into this sink's queue.
    fn enter(&self, events: u64) {
        self.queued.enter(events);
        self.depth.enter(events);
        sink_queued_events(&self.stage, self.depth.current());
    }

    fn leave_queue(&self, events: u64) {
        self.queued.leave(events);
        self.depth.leave(events);
        let depth = self.depth.current();
        sink_queued_events(&self.stage, depth);
        if depth == 0 {
            sink_queue_age(&self.stage, 0.0);
        }
    }

    /// `batches` is how many accepted batches the finished message merged.
    fn finished(&self, source: &str, events: u64, batches: usize) {
        self.leave_queue(events);
        match &self.queue_permits {
            Some(permits) => permits.add_permits(1),
            None => {
                self.flight.leave(source, events);
                self.window.add_permits(batches);
            }
        }
    }

    /// A batch that never became a queue message: it is over for the node's accounting.
    fn abandoned(&self, source: &str, events: u64, batches: usize) {
        self.leave_queue(events);
        self.flight.leave(source, events);
        self.window.add_permits(batches);
    }
}

struct Delivery {
    stage: String,
    sink: GroupWriter<Sink>,
    retry: RetryPolicy,
    dead_letter: Mutex<Option<tokio::io::BufWriter<tokio::fs::File>>>,
    settle: Settle,
    /// Identifies this run; batches stamped with another epoch were queued before a restart.
    epoch: String,
    /// Recovered batches already counted this run (a batch may be attempted many times).
    recovered_seen: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Calls made to the sink per batch this run. The channel's delivery count also counts
    /// refusals by the circuit breaker, which must not use up the retry budget.
    attempts: std::sync::Mutex<HashMap<String, u32>>,
    breaker: CircuitBreaker,
}

impl Delivery {
    fn forget(&self, id: &str) {
        self.attempts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
        self.recovered_seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
    }

    async fn dead_letter(&self, batch: &EventBatch, n: u64, attempts: u32, error: &SinkError) {
        tracing::error!(stage = %self.stage, attempts, error = %error, "sink gave up on a batch");
        let mut guard = self.dead_letter.lock().await;
        let Some(w) = guard.as_mut() else {
            return events_dropped(&self.stage, DropReason::DropReasonSinkFailed, n);
        };
        let buf = match crate::dlq::encode_batch(
            &self.stage,
            attempts,
            &error.to_string(),
            batch,
            std::time::SystemTime::now(),
        ) {
            Ok(b) => b,
            Err(e) => {
                tracing::error!(stage = %self.stage, error = %e, "dead-letter record could not be encoded; batch counted as dropped");
                return events_dropped(&self.stage, DropReason::DropReasonSinkFailed, n);
            }
        };
        use tokio::io::AsyncWriteExt;
        match w.write_all(&buf).await.and(w.flush().await) {
            Ok(()) => events_dead_lettered(&self.stage, n),
            Err(io) => {
                tracing::error!(stage = %self.stage, error = %io, "dead-letter write failed; batch counted as dropped");
                events_dropped(&self.stage, DropReason::DropReasonSinkFailed, n);
            }
        }
    }
}

impl Delivery {
    /// Reports whether the breaker is refusing calls, after a verdict may have changed it.
    async fn publish_circuit(&self) {
        let open = matches!(
            self.breaker.get_state().await,
            plexspaces_proto::circuitbreaker::prv::CircuitState::CircuitStateOpen
        );
        sink_circuit_open(&self.stage, open);
    }
}

#[async_trait::async_trait]
impl MessageDelivery for Delivery {
    async fn deliver(&self, msg: &Message) -> Result<(), DeliveryError> {
        let batch = match EventBatch::decode(msg.payload.as_slice()) {
            Ok(b) => b,
            Err(e) => {
                // An undecodable queue entry can never succeed; count it and let the relay ack it.
                tracing::error!(stage = %self.stage, error = %e, "undecodable queued batch");
                let n: u64 = msg
                    .headers
                    .get("events")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(1);
                events_dropped(&self.stage, DropReason::DropReasonSinkFailed, n);
                self.settle.finished(source_of(msg), n, batches_of(msg));
                return Ok(());
            }
        };
        let n = batch.events.len() as u64;
        if let Some(age) = queue_age_seconds(msg, unix_ms()) {
            sink_queue_age(&self.stage, age);
        }
        let recovered = msg.headers.get("epoch").is_none_or(|e| *e != self.epoch);
        let first_sight = recovered
            && self
                .recovered_seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(msg.id.clone());
        if first_sight {
            events_in(&self.stage, n);
            events_recovered(&self.stage, n);
            // Queued by a previous process: it was never entered into this run's count.
            self.settle.enter(n);
        }
        let Some(epoch) = self.breaker.admit().await else {
            circuit_rejected(&self.stage);
            sink_circuit_open(&self.stage, true);
            return Err(DeliveryError::Transient("circuit open".to_owned()));
        };
        // A cancelled delivery must give back its half-open probe slot.
        let mut probe = ProbeSlot {
            breaker: &self.breaker,
            epoch,
            settled: false,
        };
        let attempt = {
            let mut attempts = self
                .attempts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let a = attempts.entry(msg.id.clone()).or_insert(0);
            *a += 1;
            *a
        };
        let Some(written) = self.sink.write(batch).await else {
            // The delivery that was writing this batch was cancelled; the relay tries again.
            return Err(DeliveryError::Transient("sink write abandoned".to_owned()));
        };
        probe.settled = true;
        if written.led {
            sink_write_seconds(
                &self.stage,
                written.error.is_none(),
                written.took.as_secs_f64(),
            );
        }
        let Some(error) = written.error else {
            if written.led {
                self.breaker.record_success().await;
            }
            self.publish_circuit().await;
            events_out(&self.stage, n);
            bytes_out(&self.stage, msg.payload.len());
            self.forget(&msg.id);
            self.settle.finished(source_of(msg), n, batches_of(msg));
            return Ok(());
        };
        // A permanent failure is an answer from a live destination; only transient ones count
        // against its health. One verdict per write, however many batches it merged.
        if written.led {
            match error.failure() {
                Failure::Transient => self.breaker.record_failure().await,
                Failure::Permanent => self.breaker.record_success().await,
            }
        }
        self.publish_circuit().await;
        match self
            .retry
            .after_failure(attempt, error.failure(), fastrand::f64())
        {
            Retry::After(wait) => {
                sink_retry(&self.stage);
                tracing::warn!(stage = %self.stage, attempt, error = %error, ?wait, "sink failed; will retry");
                Err(match &*error {
                    SinkError::Otlp {
                        code: tonic::Code::ResourceExhausted,
                        message,
                    }
                    | SinkError::Http {
                        status: Some(429),
                        message,
                    } => DeliveryError::Capacity {
                        message: message.clone(),
                        retry_after_ms: wait.as_millis() as u64,
                    },
                    SinkError::Otlp { .. }
                    | SinkError::Http { .. }
                    | SinkError::File(_)
                    | SinkError::ObjectStore(_)
                    | SinkError::Encode(_)
                    | SinkError::Other { .. } => DeliveryError::Transient(error.to_string()),
                })
            }
            Retry::GiveUp => {
                // The batch itself went into the merged write; the queue entry still has it.
                match EventBatch::decode(msg.payload.as_slice()) {
                    Ok(batch) => self.dead_letter(&batch, n, attempt, &error).await,
                    Err(_) => events_dropped(&self.stage, DropReason::DropReasonSinkFailed, n),
                }
                self.forget(&msg.id);
                self.settle.finished(source_of(msg), n, batches_of(msg));
                Ok(())
            }
        }
    }
}

/// Returns the half-open probe slot if the delivery future is dropped before a verdict.
struct ProbeSlot<'a> {
    breaker: &'a CircuitBreaker,
    epoch: u64,
    settled: bool,
}

impl Drop for ProbeSlot<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.breaker.release_probe(self.epoch);
        }
    }
}

/// Milliseconds since the Unix epoch; a clock before it reads as 0.
fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Seconds a queued message has waited, from its `enqueued_ms` header; `None` for an entry
/// written without one.
fn queue_age_seconds(msg: &Message, now_ms: u64) -> Option<f64> {
    let enqueued: u64 = msg.headers.get("enqueued_ms")?.parse().ok()?;
    Some(now_ms.saturating_sub(enqueued) as f64 / 1000.0)
}

/// The source a queued message came from; empty for an entry written without one.
fn source_of(msg: &Message) -> &str {
    msg.headers.get("source").map_or("", String::as_str)
}

fn batches_of(msg: &Message) -> usize {
    msg.headers
        .get("batches")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

fn to_proto_duration(d: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: d.as_secs() as i64,
        nanos: d.subsec_nanos() as i32,
    }
}

/// A sink's queue and the task that drains it.
pub(crate) struct SinkQueue {
    channel: Arc<dyn Channel>,
    /// The relay currently draining the channel; each (re)start builds a fresh one, because a
    /// stopped relay stays stopped.
    relay: std::sync::Mutex<Arc<OutboxRelay>>,
    relay_parts: RelayParts,
    /// Tells the relay's watcher about a task that ended without `stop`, and about `stop`.
    life: Arc<Lifecycle>,
    /// True once `spawn` ran: a later `spawn` is a restart after a failure.
    spawned_before: std::sync::atomic::AtomicBool,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    epoch: String,
    settle: Settle,
    stage: String,
    /// Merges small batches before they are queued; `None` passes them through.
    coalescer: Option<std::sync::Mutex<Coalescer>>,
    started: std::time::Instant,
    /// Set by the generation when it starts draining: open batches are flushed at once.
    draining: Arc<std::sync::atomic::AtomicBool>,
    tick: Duration,
    stopping: tokio::sync::Notify,
    ticker: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// What a relay is built from, kept so a restart can build the next one.
struct RelayParts {
    ctx: RequestContext,
    outbox: OutboxConfig,
    limiter: Arc<ConcurrencyLimiter>,
    delivery: Arc<Delivery>,
    idle_ceiling: Duration,
}

impl RelayParts {
    fn build(&self, channel: &Arc<dyn Channel>) -> Result<Arc<OutboxRelay>, RuntimeError> {
        Ok(Arc::new(
            OutboxRelay::new(
                &self.ctx,
                &self.outbox,
                channel.clone(),
                self.limiter.clone(),
                self.delivery.clone(),
            )
            .map_err(node_error)?
            .with_idle_ceiling(self.idle_ceiling),
        ))
    }
}

/// How a sink's queue is configured.
pub(crate) struct QueueSpec<'a> {
    pub(crate) stage: String,
    pub(crate) sink_id: &'a str,
    pub(crate) path: &'a str,
    pub(crate) max_batches: u32,
    pub(crate) retry: RetryPolicy,
    pub(crate) dead_letter_path: &'a str,
    pub(crate) breaker: CircuitBreakerConfig,
    /// Identifies this process; shared by every generation so a batch queued by an earlier
    /// generation is not mistaken for one recovered after a restart.
    pub(crate) epoch: String,
    pub(crate) batching: Option<Batching>,
    pub(crate) draining: Arc<std::sync::atomic::AtomicBool>,
}

fn node_error(e: impl std::fmt::Debug) -> RuntimeError {
    RuntimeError::Node(format!("{e:?}"))
}

impl SinkQueue {
    /// Opens the queue (a durable one keeps whatever a previous run left in it). Delivery starts
    /// with [`SinkQueue::spawn`].
    pub(crate) async fn start(
        spec: QueueSpec<'_>,
        sink: Sink,
        ctx: &RequestContext,
        flight: Arc<Flights>,
        window: Arc<Semaphore>,
        queued: Arc<InFlight>,
    ) -> Result<Self, RuntimeError> {
        let durable = !spec.path.is_empty();
        let proto_retry = ProtoRetryPolicy {
            max_attempts: RELAY_NEVER_GIVES_UP,
            backoff_multiplier: 2.0,
            initial_delay: Some(to_proto_duration(spec.retry.initial_backoff())),
            max_delay: Some(to_proto_duration(spec.retry.max_backoff())),
            jitter_ratio: 0.5,
            ..Default::default()
        };
        let config = ChannelConfig {
            name: format!("sink-{}", spec.sink_id),
            provider: if durable {
                ChannelProvider::ChannelProviderSqlite
            } else {
                ChannelProvider::ChannelProviderInMemory
            } as i32,
            // Claim-and-ack delivery; the in-memory provider defaults to at-most-once, where a nack loses the batch.
            delivery: DeliveryGuarantee::DeliveryGuaranteeAtLeastOnce as i32,
            dlq_enabled: true,
            retry_policy: Some(proto_retry.clone()),
            backend_config: durable.then(|| {
                channel_config::BackendConfig::Sqlite(SqliteConfig {
                    database_path: spec.path.to_owned(),
                    ..Default::default()
                })
            }),
            ..Default::default()
        };
        let scope = ChannelScope::new("tributary", "data");
        let channel: Arc<dyn Channel> = if durable {
            Arc::new(
                SqlChannel::open_sqlite(&scope, config)
                    .await
                    .map_err(node_error)?,
            )
        } else {
            Arc::new(
                InMemoryChannel::new(&scope, config)
                    .await
                    .map_err(node_error)?,
            )
        };
        let queue_permits = if durable {
            let max = u64::from(if spec.max_batches == 0 {
                DEFAULT_MAX_QUEUED_BATCHES
            } else {
                spec.max_batches
            });
            let pending = channel
                .get_stats()
                .await
                .map_err(node_error)?
                .messages_pending;
            Some(Arc::new(Semaphore::new(
                max.saturating_sub(pending) as usize
            )))
        } else {
            None
        };
        let dead_letter = if spec.dead_letter_path.is_empty() {
            None
        } else {
            let f = tokio::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(spec.dead_letter_path)
                .await
                .map_err(|source| RuntimeError::Bind {
                    addr: spec.dead_letter_path.to_owned(),
                    source,
                })?;
            Some(tokio::io::BufWriter::new(f))
        };
        let settle = Settle {
            flight,
            window,
            queue_permits,
            queued,
            depth: Arc::default(),
            stage: spec.stage.clone(),
        };
        let epoch = spec.epoch.clone();
        let delivery = Arc::new(Delivery {
            stage: spec.stage.clone(),
            sink: GroupWriter::new(sink),
            retry: spec.retry,
            dead_letter: Mutex::new(dead_letter),
            settle: settle.clone(),
            epoch: epoch.clone(),
            recovered_seen: Default::default(),
            attempts: Default::default(),
            breaker: CircuitBreaker::new(spec.breaker),
        });
        let limiter = Arc::new(
            ConcurrencyLimiter::new(ctx, &ConcurrencyConfig::default()).map_err(node_error)?,
        );
        let outbox = OutboxConfig {
            retry_policy: Some(proto_retry),
            ..Default::default()
        };
        // A retry is a delayed message and nothing wakes the relay when its delay ends, so an idle
        // relay re-reads at least this often: retries are never later than the policy's own
        // maximum backoff (bounded to keep an idle poll cheap and shutdown responsive).
        let idle_ceiling = spec.retry.max_backoff().clamp(MIN_IDLE_POLL, MAX_IDLE_POLL);
        let relay_parts = RelayParts {
            ctx: ctx.clone(),
            outbox,
            limiter,
            delivery,
            idle_ceiling,
        };
        let relay = relay_parts.build(&channel)?;
        let coalescer = spec.batching.as_ref().map(Coalescer::new);
        let tick = coalescer.as_ref().map_or(Duration::from_millis(100), |c| {
            Duration::from_millis(c.max_delay_ms() / 4)
                .clamp(Duration::from_millis(5), Duration::from_millis(250))
        });
        Ok(Self {
            channel,
            relay: std::sync::Mutex::new(relay),
            relay_parts,
            life: Arc::default(),
            spawned_before: std::sync::atomic::AtomicBool::new(false),
            task: Mutex::new(None),
            epoch,
            settle,
            stage: spec.stage,
            coalescer: coalescer.map(std::sync::Mutex::new),
            started: std::time::Instant::now(),
            draining: spec.draining,
            tick,
            stopping: tokio::sync::Notify::new(),
            ticker: Mutex::new(None),
        })
    }

    /// Starts draining the queue (and flushing open batches on a timer) with a fresh relay.
    /// Called from the relay actor's `init`, so a restart of that actor restarts delivery over the
    /// same channel: a batch claimed but not acknowledged is redelivered.
    pub(crate) async fn spawn(self: &Arc<Self>) -> Result<(), RuntimeError> {
        let mut task = self.task.lock().await;
        if task.as_ref().is_some_and(|t| !t.is_finished()) {
            return Ok(());
        }
        if self
            .spawned_before
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            // Our previous relay ended abnormally, so the batch it had claimed will never be
            // settled: give it back now instead of waiting for the claim to expire. (A shared
            // queue file can have another generation's live relay during a reload; the worst case
            // is a duplicate, which at-least-once delivery allows.)
            let released = self.channel.release_claims().await.map_err(node_error)?;
            tracing::warn!(stage = %self.stage, released, "relay restarted; its unsettled batches were given back");
        }
        let relay = self.relay_parts.build(&self.channel)?;
        *self
            .relay
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = relay.clone();
        let guard = self.life.guard();
        *task = Some(tokio::spawn(async move {
            relay.run().await;
            guard.finish();
        }));
        if self.coalescer.is_some() {
            let mut ticker = self.ticker.lock().await;
            if ticker
                .as_ref()
                .is_none_or(tokio::task::JoinHandle::is_finished)
            {
                let queue = self.clone();
                let guard = self.life.guard();
                *ticker = Some(tokio::spawn(async move {
                    queue.flush_loop().await;
                    guard.finish();
                }));
            }
        }
        Ok(())
    }

    /// The signals a watcher listens to.
    pub(crate) fn lifecycle(&self) -> Arc<Lifecycle> {
        self.life.clone()
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Flushes batches that waited `max_delay` (or everything while the generation drains).
    async fn flush_loop(&self) {
        let mut interval = tokio::time::interval(self.tick);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = self.stopping.notified() => break,
            }
            let groups = self.with_coalescer(|c, now| {
                if self.draining.load(std::sync::atomic::Ordering::SeqCst) {
                    c.drain()
                } else {
                    c.poll(now)
                }
            });
            self.commit_all(groups).await;
        }
        // Whatever is still open goes to the queue before the queue stops.
        let groups = self.with_coalescer(|c, _| c.drain());
        self.commit_all(groups).await;
    }

    fn with_coalescer(&self, f: impl FnOnce(&mut Coalescer, u64) -> Vec<Group>) -> Vec<Group> {
        let Some(c) = &self.coalescer else {
            return Vec::new();
        };
        let mut guard = c.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard, self.now_ms())
    }

    async fn commit_all(&self, groups: Vec<Group>) {
        for g in groups {
            self.commit(g).await;
        }
    }

    /// Accepts one batch (`bytes` is its encoded size). With batching it joins an open merged
    /// batch; otherwise it is queued as it is. Waits (so pressure reaches the caller) while a
    /// durable queue is full. Failures are counted here: nothing is returned to the caller
    /// because a merged batch may hold other batches' events.
    pub(crate) async fn enqueue(&self, batch: EventBatch, n: u64, bytes: usize) {
        self.settle.enter(n);
        let groups = match &self.coalescer {
            None => vec![Group { batch, batches: 1 }],
            Some(_) => self.with_coalescer(|c, now| c.push(batch, bytes, now)),
        };
        self.commit_all(groups).await;
    }

    /// Puts one (possibly merged) batch into the channel.
    async fn commit(&self, group: Group) {
        let events = group.batch.events.len() as u64;
        let batches = group.batches as usize;
        if let Some(permits) = &self.settle.queue_permits {
            // The semaphore is never closed, so acquisition only fails if that invariant breaks.
            match permits.acquire().await {
                Ok(p) => p.forget(),
                Err(e) => return self.reject(&group.batch.source, events, batches, &e.to_string()),
            }
        }
        let msg = Message {
            id: ulid::Ulid::new().to_string(),
            payload: group.batch.encode_to_vec(),
            headers: HashMap::from([
                ("events".to_owned(), events.to_string()),
                ("batches".to_owned(), batches.to_string()),
                ("source".to_owned(), group.batch.source.clone()),
                ("epoch".to_owned(), self.epoch.clone()),
                ("enqueued_ms".to_owned(), unix_ms().to_string()),
            ]),
            ..Default::default()
        };
        if let Err(e) = self.channel.send(msg).await {
            if let Some(permits) = &self.settle.queue_permits {
                permits.add_permits(1);
            }
            return self.reject(&group.batch.source, events, batches, &e.to_string());
        }
        if self.settle.queue_permits.is_some() {
            // Durable now: it no longer needs to hold the node's in-flight window.
            self.settle.flight.leave(&group.batch.source, events);
            self.settle.window.add_permits(batches);
        }
        self.current_relay().wake();
    }

    fn current_relay(&self) -> Arc<OutboxRelay> {
        self.relay
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn reject(&self, source: &str, events: u64, batches: usize, reason: &str) {
        tracing::error!(stage = %self.stage, reason, "queue rejected a batch; its events are counted as dropped");
        events_dropped(&self.stage, DropReason::DropReasonSinkFailed, events);
        self.settle.abandoned(source, events, batches);
    }

    /// Stops for good: no restart follows. Anything still queued stays in a durable queue for the
    /// next start.
    pub(crate) async fn stop(&self) {
        self.life.close();
        self.halt().await;
    }

    /// Stops the relay and flush tasks; `spawn` can start them again (a supervised restart).
    pub(crate) async fn halt(&self) {
        // Open batches go into the queue first.
        if let Some(t) = self.ticker.lock().await.take() {
            if !t.is_finished() {
                self.stopping.notify_one();
            }
            if let Err(e) = t.await {
                tracing::error!(stage = %self.stage, error = %e, "queue flush task failed");
            }
        }
        self.current_relay().stop();
        let Some(mut task) = self.task.lock().await.take() else {
            return;
        };
        match tokio::time::timeout(STOP_GRACE, &mut task).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::error!(stage = %self.stage, error = %e, "queue relay task failed")
            }
            Err(_) => {
                // A delivery is stuck in the sink. Abandoning it is safe for a durable queue: the
                // batch was never acknowledged, so it is redelivered after restart (at-least-once).
                tracing::warn!(stage = %self.stage, "sink delivery still running after the stop grace period; abandoning it");
                task.abort();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(headers: &[(&str, &str)]) -> Message {
        Message {
            headers: headers
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_queued_message_ages_from_the_time_it_was_enqueued() {
        let m = message(&[("enqueued_ms", "10000")]);
        assert_eq!(queue_age_seconds(&m, 12_500), Some(2.5));
        // A clock that stepped back never gives a negative age.
        assert_eq!(queue_age_seconds(&m, 9_000), Some(0.0));
    }

    #[test]
    fn an_entry_without_a_usable_timestamp_has_no_age() {
        assert_eq!(queue_age_seconds(&message(&[]), 5), None);
        assert_eq!(
            queue_age_seconds(&message(&[("enqueued_ms", "soon")]), 5),
            None
        );
    }
}
