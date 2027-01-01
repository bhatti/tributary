// SPDX-License-Identifier: AGPL-3.0-or-later

//! Wiring: PlexSpaces node, actors, OTLP listeners, router, `/metrics` `/live` `/ready`, drain.

use super::actor_link::{ingest_name, ActorWriter, IngestActor};
use super::fleet::{ControlActor, CONTROL_ACTOR};
use super::fleet_metrics::zero_control_series;
use super::sinks::{BatchWriter, Sink};
use super::source::{BatchSink, OtlpLogs, Rejected};
use crate::actors::{tell_batch, OutputRef, PipelineActor, RuntimeError, SinkActor};
use crate::connectors;
use crate::flight::{Flights, InFlight};
use crate::platform::Platform;
use crate::queue::{QueueSpec, SinkQueue};
use crate::supervision::{default_intensity, Tree, Watch};
use crate::telemetry::{
    bytes_in, bytes_out, events_dropped, events_in, events_out, source_rejected, source_started,
    spawn_poll_delay_sampler, stage_started, MetricsHandle,
};
use arc_swap::ArcSwap;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsServiceServer;
use plexspaces_proto::common::v1::BackpressureStrategy;
use plexspaces_proto::mailbox::v1::MailboxConfig;
use plexspaces_sdk::{
    spawn_with_options, ActorRef, DeclaredFacets, RequestContext, RequestContextExt, SpawnOptions,
};
use prost_types as prost_types_duration;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{oneshot, Semaphore};
use tokio::task::JoinHandle;
use tributary_controlplane::{Leader, LeaderOptions, Store};
use tributary_kernel::{DropReason, SourceId};
use tributary_pipeline::{Pipeline, RouteFilter};
use tributary_proto::config::v1::{sink, source, NodeConfig};
use tributary_proto::event::v1::{Event, EventBatch};
pub use tributary_proto::runtime::prv::ReloadReport;

/// Knobs that are not part of the config schema.
#[derive(Clone)]
pub struct StartOptions {
    /// PlexSpaces node id.
    pub node_id: String,
    /// Batches allowed inside the data path at once (memory bound).
    pub max_in_flight_batches: usize,
    /// How long a source waits for room before telling the client to retry.
    pub accept_wait: Duration,
    /// Handle that renders `/metrics`.
    pub metrics: MetricsHandle,
    /// How the PlexSpaces node is built (release file, or embedded defaults).
    pub platform: Platform,
    /// Set on a control-plane node: serves fleet sync from this store.
    pub control: Option<ControlOptions>,
}

/// Where a control-plane node keeps its shared state and how it paces agents.
#[derive(Clone)]
pub struct ControlOptions {
    /// The object store holding groups, fragments, and rollout state.
    pub store: Store,
    /// How long a task hint stays valid.
    pub grant_ttl: Duration,
    /// Heartbeat interval agents are told to use when the replica is idle.
    pub heartbeat: Duration,
    /// Longest interval agents are told when the replica is busy.
    pub max_heartbeat: Duration,
    /// Utilization at which the replica sheds heartbeats; 0 means the default.
    pub shed_utilization: f64,
    /// Usage reports one node may send per minute; 0 means the default.
    pub usage_reports_per_minute: u32,
    /// Usage reports one node may send at once; 0 means the default.
    pub usage_burst: u32,
}

impl StartOptions {
    /// Defaults: 256 batches in flight, 1 s wait.
    pub fn new(node_id: impl Into<String>, metrics: MetricsHandle) -> Self {
        Self {
            node_id: node_id.into(),
            max_in_flight_batches: 256,
            accept_wait: Duration::from_secs(1),
            metrics,
            platform: Platform::embedded(),
            control: None,
        }
    }

    /// Makes this node a control-plane node serving fleet sync from `control`.
    pub fn with_control(mut self, control: ControlOptions) -> Self {
        self.control = Some(control);
        self
    }

    /// Replaces the platform (a release file, or an embedded node on a fixed address).
    pub fn with_platform(mut self, platform: Platform) -> Self {
        self.platform = platform;
        self
    }
}

/// Filters are stateful (VRL runtime state), so concurrent requests each borrow one from the
/// pool instead of queueing on a single lock. The pool grows to the request concurrency.
struct FilterPool {
    source: String,
    idle: Mutex<Vec<RouteFilter>>,
}

impl FilterPool {
    fn new(source: &str) -> Result<Self, RuntimeError> {
        RouteFilter::compile(source).map_err(RuntimeError::Filter)?; // fail at start, not per request
        Ok(Self {
            source: source.to_owned(),
            idle: Mutex::new(Vec::new()),
        })
    }

    fn matches(&self, event: &Event) -> Result<bool, tributary_pipeline::FilterError> {
        let borrowed = self.idle.lock().map(|mut v| v.pop()).unwrap_or(None);
        let mut filter = match borrowed {
            Some(f) => f,
            None => RouteFilter::compile(&self.source)
                .map_err(|_| tributary_pipeline::FilterError::Runtime)?,
        };
        let decided = filter.matches(event);
        if let Ok(mut v) = self.idle.lock() {
            v.push(filter);
        }
        decided
    }
}

/// Where a source's batches for one pipeline go: the pipeline's shard actors in turn.
struct Route {
    filter: FilterPool,
    targets: Vec<ActorRef>,
    next: AtomicUsize,
}

impl Route {
    /// The shard that takes the next batch (round-robin; one shard is the common case).
    fn target(&self) -> &ActorRef {
        let i = self.next.fetch_add(1, Ordering::Relaxed) % self.targets.len();
        &self.targets[i]
    }
}

/// One complete, self-contained set of pipeline and sink actors built from one config. A reload
/// builds the next generation next to the running one, routes new requests to it, drains the old
/// one, and stops its actors. Generations share nothing but the node, the metrics, and (when the
/// config names the same `queuePath`) a durable queue file, which is safe because queue claims
/// are exclusive.
struct Generation {
    id: u64,
    routes: HashMap<String, Vec<Route>>,
    flight: Arc<Flights>,
    window: Arc<Semaphore>,
    pipelines: Vec<ActorRef>,
    /// The pipelines that end in an aggregate: their windows are flushed when the generation drains.
    aggregating: Vec<ActorRef>,
    sinks: Vec<ActorRef>,
    /// The supervised relay of each sink queue; taken when the generation stops.
    relays: std::sync::Mutex<Vec<Watch>>,
    /// Set when this generation starts draining, so open merged batches flush at once.
    draining: Arc<AtomicBool>,
}

impl Generation {
    /// Stops pipelines, then sinks, then the relays (so the sinks' last batches are queued and
    /// open merged batches are flushed before the queues stop).
    async fn stop(&self, node: &Arc<plexspaces_node::Node>, ctx: &RequestContext, tree: &Tree) {
        stop_actors(node, ctx, &self.pipelines).await;
        stop_actors(node, ctx, &self.sinks).await;
        let relays = std::mem::take(
            &mut *self
                .relays
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for r in relays {
            r.stop(tree).await;
        }
    }

    /// Waits until everything accepted is final, within `budget`. Aggregate windows are closed
    /// first (after the pipelines have taken every batch they were handed), so their metrics are
    /// part of what is waited for.
    async fn drain(&self, ctx: &RequestContext, budget: Duration) -> bool {
        let wait = async {
            self.flight.drained().await;
            for a in &self.aggregating {
                // The flush counts as in flight until the pipeline has emitted it.
                self.flight.enter("", 1);
                let msg = plexspaces_proto::common::v1::Message {
                    message_type: crate::actors::FLUSH.to_owned(),
                    payload: crate::actors::now_payload(),
                    ..Default::default()
                };
                if let Err(e) = a.tell(ctx, msg).await {
                    tracing::error!(error = %e, "could not flush an aggregate pipeline; its open windows are lost");
                    self.flight.leave("", 1);
                }
            }
            self.flight.drained().await;
        };
        tokio::time::timeout(budget, wait).await.is_ok()
    }

    /// Splits a batch by first matching route. Pure with respect to counters; the caller counts.
    fn route(
        &self,
        source: &str,
        batch: &EventBatch,
    ) -> (Vec<(usize, Vec<Event>)>, Vec<DropReason>) {
        let mut groups: Vec<(usize, Vec<Event>)> = Vec::new();
        let mut dropped = Vec::new();
        let routes = self.routes.get(source).map(Vec::as_slice).unwrap_or(&[]);
        for event in &batch.events {
            let mut chosen = None;
            let mut failed = false;
            for (i, r) in routes.iter().enumerate() {
                match r.filter.matches(event) {
                    Ok(true) => {
                        chosen = Some(i);
                        break;
                    }
                    Ok(false) => {}
                    Err(_) => {
                        failed = true;
                        break;
                    }
                }
            }
            match (chosen, failed) {
                (Some(i), _) => match groups.iter_mut().find(|(g, _)| *g == i) {
                    Some((_, v)) => v.push(event.clone()),
                    None => groups.push((i, vec![event.clone()])),
                },
                (None, true) => dropped.push(DropReason::DropReasonInvalid),
                (None, false) => dropped.push(DropReason::DropReasonFiltered),
            }
        }
        (groups, dropped)
    }
}

/// What the sources hand batches to. It holds the current generation; a reload replaces it with
/// one atomic swap, and requests already holding the old generation finish on it.
struct Router {
    current: ArcSwap<Generation>,
    ctx: RequestContext,
    accept_wait: Duration,
    draining: AtomicBool,
}

impl Router {
    /// Routes one batch to its pipelines; the refusal, if any, is counted by the caller.
    async fn route_batch(&self, source: &str, batch: EventBatch) -> Result<(), Rejected> {
        if self.draining.load(Ordering::SeqCst) {
            return Err(Rejected::ShuttingDown);
        }
        let generation = self.current.load_full();
        let stage = format!("source:{source}");
        let (groups, dropped) = generation.route(source, &batch);
        for (idx, events) in groups {
            let route = &generation.routes[source][idx];
            let permit =
                match tokio::time::timeout(self.accept_wait, generation.window.acquire()).await {
                    Ok(Ok(p)) => p,
                    Ok(Err(_)) => return Err(Rejected::ShuttingDown),
                    Err(_) => return Err(Rejected::Busy),
                };
            permit.forget(); // released by the actor that finishes the batch
            let n = events.len() as u64;
            generation.flight.enter(source, n);
            let routed = EventBatch {
                id: ulid::Ulid::new().to_string(),
                sequence: batch.sequence,
                source: batch.source.clone(),
                resource: batch.resource.clone(),
                events,
            };
            match tell_batch(route.target(), &self.ctx, &routed, self.accept_wait).await {
                Ok(Some(bytes)) => {
                    events_in(&stage, n);
                    events_out(&stage, n);
                    bytes_in(&stage, bytes);
                    bytes_out(&stage, bytes);
                }
                Ok(None) | Err(_) => {
                    generation.flight.leave(source, n);
                    generation.window.add_permits(1);
                    return Err(Rejected::Busy);
                }
            }
        }
        let mut by_reason: Vec<(DropReason, u64)> = Vec::new();
        for r in dropped {
            match by_reason.iter_mut().find(|(k, _)| *k == r) {
                Some((_, c)) => *c += 1,
                None => by_reason.push((r, 1)),
            }
        }
        for (reason, count) in by_reason {
            events_in(&stage, count);
            events_dropped(&stage, reason, count);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl BatchSink for Router {
    async fn accept(&self, source: &str, batch: EventBatch) -> Result<(), Rejected> {
        let accepted = self.route_batch(source, batch).await;
        if let Err(why) = &accepted {
            source_rejected(
                source,
                match why {
                    Rejected::Busy => "busy",
                    Rejected::ShuttingDown => "shutting_down",
                },
            );
        }
        accepted
    }

    async fn settled(&self, source: &str) {
        let generation = self.current.load_full();
        generation.flight.settled(source).await;
    }
}

fn duration(d: &prost_types_duration::Duration) -> Duration {
    Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
}

fn breaker_config(
    c: Option<&tributary_proto::config::v1::CircuitBreaker>,
) -> plexspaces_proto::circuitbreaker::prv::CircuitBreakerConfig {
    const DEFAULT_THRESHOLD: u32 = 5;
    const DEFAULT_OPEN_SECS: i64 = 10;
    let threshold = c.map_or(0, |c| c.failure_threshold);
    let open_secs = c.and_then(|c| c.open_for.as_ref()).map_or(0, |d| d.seconds);
    plexspaces_proto::circuitbreaker::prv::CircuitBreakerConfig {
        name: "sink".to_owned(),
        failure_threshold: if threshold == 0 {
            DEFAULT_THRESHOLD
        } else {
            threshold
        },
        success_threshold: 1,
        timeout: Some(prost_types_duration::Duration {
            seconds: if open_secs == 0 {
                DEFAULT_OPEN_SECS
            } else {
                open_secs
            },
            nanos: 0,
        }),
        max_half_open_requests: 1,
        ..Default::default()
    }
}

/// A bound TCP server and the handle to stop it gracefully (in-flight requests finish).
struct Listener {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Listener {
    async fn stop(self) {
        // The server may already be gone; either way it is stopping.
        self.stop.send(()).unwrap_or(());
        self.task.await.unwrap_or(());
    }
}

/// A listener that is bound but not serving yet, so a reload can fail on a bad address before it
/// changes anything, and start serving only once the new generation is routable.
struct Bound {
    id: String,
    key: String,
    listener: tokio::net::TcpListener,
}

impl Bound {
    fn serve_otlp(self, router: Arc<Router>) -> Result<(String, String, Listener), RuntimeError> {
        let addr = self
            .listener
            .local_addr()
            .map_err(|source| RuntimeError::Bind {
                addr: self.key.clone(),
                source,
            })?;
        // Standard exporters compress with gzip by default; zstd is the other common choice.
        let svc = LogsServiceServer::new(OtlpLogs::new(self.id.clone(), router))
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
            .accept_compressed(tonic::codec::CompressionEncoding::Zstd);
        let (tx, rx) = oneshot::channel::<()>();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(self.listener);
        let task = tokio::spawn(async move {
            // Either a stop signal or a dropped sender ends the server.
            let served = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming_shutdown(incoming, async { rx.await.unwrap_or(()) });
            if let Err(e) = served.await {
                tracing::error!(error = %e, "otlp source stopped with an error");
            }
        });
        Ok((
            self.id,
            self.key,
            Listener {
                addr,
                stop: tx,
                task,
            },
        ))
    }

    fn serve_metrics(
        self,
        handle: MetricsHandle,
        ready: Arc<AtomicBool>,
    ) -> Result<(String, Listener), RuntimeError> {
        let addr = self
            .listener
            .local_addr()
            .map_err(|source| RuntimeError::Bind {
                addr: self.key.clone(),
                source,
            })?;
        let app = axum::Router::new()
            .route(
                "/metrics",
                axum::routing::get(move || {
                    let h = handle.clone();
                    async move { h.render() }
                }),
            )
            .route("/live", axum::routing::get(|| async { "ok" }))
            .route(
                "/ready",
                axum::routing::get(move || {
                    let r = ready.clone();
                    async move {
                        if r.load(Ordering::SeqCst) {
                            (axum::http::StatusCode::OK, "ready")
                        } else {
                            (axum::http::StatusCode::SERVICE_UNAVAILABLE, "not ready")
                        }
                    }
                }),
            );
        let (tx, rx) = oneshot::channel::<()>();
        let listener = self.listener;
        let task = tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, app)
                .with_graceful_shutdown(async { rx.await.unwrap_or(()) })
                .await
            {
                tracing::error!(error = %e, "metrics server stopped with an error");
            }
        });
        Ok((
            self.key,
            Listener {
                addr,
                stop: tx,
                task,
            },
        ))
    }
}

/// Servers whose configuration is the address they listen on. A reload keeps the ones whose
/// address is unchanged.
#[derive(Default)]
struct Servers {
    /// Ingest actors of actor sources, by source id. Node-level (not per generation) so senders
    /// keep one stable address across reloads.
    ingest: HashMap<String, ActorRef>,
    /// The fleet endpoint of a control-plane node.
    control: Option<ActorRef>,
    sources: HashMap<String, (String, Listener)>,
    /// Supervised connectors (HTTP), by source id.
    connectors: HashMap<String, connectors::Running>,
    metrics: Option<(String, Listener)>,
}

/// Addresses readable without taking the reload lock.
#[derive(Default)]
struct Addresses {
    sources: HashMap<String, SocketAddr>,
    metrics: Option<SocketAddr>,
}

/// A running node. Call [`RunningNode::shutdown`] to drain and stop; [`RunningNode::reload`] to
/// replace the config without stopping.
pub struct RunningNode {
    node: Arc<plexspaces_node::Node>,
    router: Arc<Router>,
    ctx: RequestContext,
    opts: StartOptions,
    /// Node-wide: events accepted into sink queues and not yet final, across generations.
    queued: Arc<InFlight>,
    /// Identifies this process for queue recovery accounting; shared by every generation.
    epoch: String,
    /// Supervises the long-lived tasks that are not actors' own (sink relays).
    tree: Tree,
    /// Cluster settings the process started with.
    cluster: tributary_proto::config::v1::Cluster,
    /// Telemetry settings the process started with.
    telemetry: Option<tributary_proto::config::v1::Telemetry>,
    ready: Arc<AtomicBool>,
    addresses: Mutex<Addresses>,
    /// Samples how late the runtime wakes timers; stopped with the node.
    poll_delay: tokio::task::JoinHandle<()>,
    /// Serialises reloads and shutdown; holds the servers.
    servers: tokio::sync::Mutex<Servers>,
}

/// Entry point.
pub struct Runtime;

async fn bind(addr: &str) -> Result<tokio::net::TcpListener, RuntimeError> {
    tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|source| RuntimeError::Bind {
            addr: addr.to_owned(),
            source,
        })
}

async fn spawn_actor<A: plexspaces_actor::Actor + DeclaredFacets + 'static>(
    node: &Arc<plexspaces_node::Node>,
    ctx: &RequestContext,
    name: String,
    actor: A,
) -> Result<ActorRef, RuntimeError> {
    // Producers (sources, pipelines) wait at the consumer's pace instead of spinning on a full
    // mailbox; the actors form a one-way chain, so blocking cannot deadlock.
    let mailbox = MailboxConfig {
        backpressure_strategy: BackpressureStrategy::BackpressureStrategyBlock as i32,
        ..Default::default()
    };
    let options = SpawnOptions::new()
        .with_facets(vec![])
        .with_mailbox(mailbox);
    spawn_with_options(ctx, node.service_locator(), name, "data", actor, options)
        .await
        .map_err(|e| RuntimeError::Node(format!("{e:?}")))
}

async fn stop_actors(node: &Arc<plexspaces_node::Node>, ctx: &RequestContext, actors: &[ActorRef]) {
    let Some(factory) = node.service_locator().get_actor_factory().await else {
        tracing::error!("actor factory unavailable; actors will stop with the node");
        return;
    };
    for a in actors {
        if let Err(e) = factory.stop_actor(ctx, a.id()).await {
            tracing::error!(actor = %a.id(), error = %e, "could not stop actor");
        }
    }
}

struct Shared<'a> {
    node: &'a Arc<plexspaces_node::Node>,
    ctx: &'a RequestContext,
    opts: &'a StartOptions,
    queued: &'a Arc<InFlight>,
    epoch: &'a str,
    tree: &'a Tree,
}

impl Generation {
    /// Builds and starts every sink and pipeline actor of `cfg`. On failure nothing it started is
    /// left running.
    async fn build(
        id: u64,
        cfg: &NodeConfig,
        shared: &Shared<'_>,
        mut external: HashMap<String, Box<dyn BatchWriter>>,
    ) -> Result<Generation, RuntimeError> {
        let flight = Arc::new(Flights::new(cfg.sources.iter().map(|s| s.id.as_str())));
        for source in &cfg.sources {
            stage_started(&format!("source:{}", source.id));
            source_started(&source.id);
        }
        let window = Arc::new(Semaphore::new(shared.opts.max_in_flight_batches));
        let draining = Arc::new(AtomicBool::new(false));
        let (mut sinks, mut relays, mut pipelines, mut aggregating) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        match Self::build_inner(
            id,
            cfg,
            shared,
            &mut external,
            &flight,
            &window,
            &draining,
            &mut sinks,
            &mut relays,
            &mut pipelines,
            &mut aggregating,
        )
        .await
        {
            Ok(routes) => Ok(Generation {
                id,
                routes,
                flight,
                window,
                pipelines,
                aggregating,
                sinks,
                relays: std::sync::Mutex::new(relays),
                draining,
            }),
            Err(e) => {
                stop_actors(shared.node, shared.ctx, &pipelines).await;
                stop_actors(shared.node, shared.ctx, &sinks).await;
                for r in relays {
                    r.stop(shared.tree).await;
                }
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_inner(
        id: u64,
        cfg: &NodeConfig,
        shared: &Shared<'_>,
        external: &mut HashMap<String, Box<dyn BatchWriter>>,
        flight: &Arc<Flights>,
        window: &Arc<Semaphore>,
        draining: &Arc<AtomicBool>,
        sinks: &mut Vec<ActorRef>,
        relays: &mut Vec<Watch>,
        pipelines: &mut Vec<ActorRef>,
        aggregating: &mut Vec<ActorRef>,
    ) -> Result<HashMap<String, Vec<Route>>, RuntimeError> {
        let (node, ctx) = (shared.node, shared.ctx);
        let mut sink_refs: HashMap<String, ActorRef> = HashMap::new();
        for s in &cfg.sinks {
            let sink = match (external.remove(&s.id), s.kind.as_ref()) {
                (Some(w), _) => Sink::External(w),
                (None, Some(sink::Kind::Actor(a))) => {
                    Sink::External(Box::new(actor_writer(node, ctx, s, a).await?))
                }
                (None, _) => Sink::build(s).await?,
            };
            let stage = format!("sink:{}", s.id);
            stage_started(&stage);
            let spec = QueueSpec {
                stage: stage.clone(),
                sink_id: &s.id,
                path: &s.queue_path,
                max_batches: s.max_queued_batches,
                retry: s.retry.unwrap_or_default(),
                dead_letter_path: &s.dead_letter_path,
                breaker: breaker_config(s.circuit_breaker.as_ref()),
                epoch: shared.epoch.to_owned(),
                batching: s.batching,
                draining: draining.clone(),
            };
            let queue = Arc::new(
                SinkQueue::start(
                    spec,
                    sink,
                    ctx,
                    flight.clone(),
                    window.clone(),
                    shared.queued.clone(),
                )
                .await?,
            );
            relays.push(
                shared
                    .tree
                    .add_relay(&format!("relay-{}-g{id}", s.id), queue.clone())
                    .await?,
            );
            let actor = SinkActor { stage, queue };
            let r = spawn_actor(node, ctx, format!("sink-{}-g{id}", s.id), actor).await?;
            sinks.push(r.clone());
            sink_refs.insert(s.id.clone(), r);
        }
        let mut pipeline_refs: HashMap<String, Vec<ActorRef>> = HashMap::new();
        for p in &cfg.pipelines {
            // Each shard is a full copy of the chain; a config check keeps stages that remember
            // events (aggregate, suppress, sample) to one shard.
            let mut shards = Vec::new();
            for shard in 0..p.shards.max(1) {
                let pipeline = Pipeline::build(&p.transforms, &|path| {
                    std::fs::read_to_string(path).map_err(|e| e.to_string())
                })
                .map_err(|source| RuntimeError::Pipeline {
                    pipeline: p.id.clone(),
                    source,
                })?;
                let outputs = p
                    .outputs
                    .iter()
                    .map(|o| {
                        let sink = sink_refs.get(&o.sink).cloned().ok_or_else(|| {
                            RuntimeError::Node(format!(
                                "pipeline '{}' sink '{}' missing",
                                p.id, o.sink
                            ))
                        })?;
                        let filter = if o.filter.is_empty() {
                            None
                        } else {
                            Some(RouteFilter::compile(&o.filter).map_err(RuntimeError::Filter)?)
                        };
                        Ok(OutputRef { sink, filter })
                    })
                    .collect::<Result<Vec<_>, RuntimeError>>()?;
                let aggregates = pipeline.aggregates();
                let stage = format!("pipeline:{}", p.id);
                stage_started(&stage);
                let actor = PipelineActor {
                    stage,
                    shard,
                    pipeline,
                    outputs,
                    ctx: ctx.clone(),
                    flight: flight.clone(),
                    window: window.clone(),
                    forward_budget: shared.opts.accept_wait,
                };
                let r = spawn_actor(
                    node,
                    ctx,
                    format!("pipeline-{}-s{shard}-g{id}", p.id),
                    actor,
                )
                .await?;
                pipelines.push(r.clone());
                if aggregates {
                    aggregating.push(r.clone());
                    relays.push(
                        shared
                            .tree
                            .add_task(
                                tributary_proto::runtime::prv::ChildKind::ChildKindTicker,
                                &format!("tick-{}-g{id}", p.id),
                                tick_task(r.clone(), ctx.clone()),
                            )
                            .await?,
                    );
                }
                shards.push(r);
            }
            pipeline_refs.insert(p.id.clone(), shards);
        }
        let mut routes: HashMap<String, Vec<Route>> = HashMap::new();
        for r in &cfg.routes {
            let filter = FilterPool::new(&r.filter)?;
            let targets = pipeline_refs.get(&r.pipeline).cloned().ok_or_else(|| {
                RuntimeError::Node(format!("route pipeline '{}' missing", r.pipeline))
            })?;
            routes.entry(r.source.clone()).or_default().push(Route {
                filter,
                targets,
                next: AtomicUsize::new(0),
            });
        }
        Ok(routes)
    }
}

/// How often aggregate windows are checked; windows are at least a second long.
const TICK_EVERY: Duration = Duration::from_secs(1);

/// The supervised loop that tells `pipeline` the time every [`TICK_EVERY`], so aggregate windows
/// close even when no event arrives. It ends when the pipeline actor is gone.
fn tick_task(
    pipeline: ActorRef,
    ctx: RequestContext,
) -> impl Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync + 'static
{
    move || {
        let (pipeline, ctx) = (pipeline.clone(), ctx.clone());
        Box::pin(async move {
            let mut every = tokio::time::interval(TICK_EVERY);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                let msg = plexspaces_proto::common::v1::Message {
                    message_type: crate::actors::TICK.to_owned(),
                    payload: crate::actors::now_payload(),
                    ..Default::default()
                };
                if pipeline.tell(&ctx, msg).await.is_err() {
                    return;
                }
            }
        })
    }
}

/// Tells the node where its peers listen. Registering again is harmless, so a reload may add peers.
async fn register_peers(
    node: &Arc<plexspaces_node::Node>,
    cluster: &tributary_proto::config::v1::Cluster,
) -> Result<(), RuntimeError> {
    if cluster.peers.is_empty() {
        return Ok(());
    }
    use plexspaces_actor::ServiceLocator as _;
    let locator = node.service_locator();
    let registry = locator
        .get_node_registry()
        .await
        .ok_or_else(|| RuntimeError::Node("node registry unavailable".to_owned()))?;
    // Node-registry entries are node-scoped, not tenant data: the system context is the right scope.
    let system = locator.request_context_for_system_operations().await;
    for p in &cluster.peers {
        let registration = plexspaces_proto::node::v1::NodeRegistration {
            node_id: p.node_id.clone(),
            node_address: p.address.clone(),
            ..Default::default()
        };
        registry
            .register_node(&system, registration)
            .await
            .map_err(|e| RuntimeError::Node(format!("peer '{}': {e}", p.node_id)))?;
    }
    Ok(())
}

/// Starts an ingest actor for every actor source that does not have one yet.
async fn spawn_ingest(
    node: &Arc<plexspaces_node::Node>,
    ctx: &RequestContext,
    router: &Arc<Router>,
    cfg: &NodeConfig,
    running: &mut HashMap<String, ActorRef>,
) -> Result<(), RuntimeError> {
    for s in &cfg.sources {
        if !matches!(s.kind, Some(source::Kind::Actor(_))) || running.contains_key(&s.id) {
            continue;
        }
        SourceId::parse(&s.id).map_err(|e| RuntimeError::Node(e.to_string()))?;
        let actor = IngestActor {
            source: s.id.clone(),
            sink: router.clone(),
        };
        let r = spawn_actor(node, ctx, ingest_name(&s.id), actor).await?;
        running.insert(s.id.clone(), r);
    }
    Ok(())
}

/// The writer for an actor sink: asks the peer's ingest actor and waits for its acknowledgement.
async fn actor_writer(
    node: &Arc<plexspaces_node::Node>,
    ctx: &RequestContext,
    sink: &tributary_proto::config::v1::Sink,
    cfg: &tributary_proto::config::v1::ActorSink,
) -> Result<ActorWriter, RuntimeError> {
    const DEFAULT_ACK: Duration = Duration::from_secs(5);
    let registry = node
        .service_locator()
        .actor_registry()
        .await
        .ok_or_else(|| RuntimeError::Node("actor registry unavailable".to_owned()))?;
    let ack = cfg
        .ack_timeout
        .as_ref()
        .map(duration)
        .unwrap_or(DEFAULT_ACK);
    ActorWriter::new(registry, ctx.clone(), &cfg.peer, &cfg.source, ack)
        .map_err(|e| RuntimeError::Node(format!("sink '{}': {e}", sink.id)))
}

/// The OTLP sources of `cfg` as (id, listen address).
fn otlp_sources(cfg: &NodeConfig) -> Result<Vec<(String, String)>, RuntimeError> {
    let mut out = Vec::new();
    for s in &cfg.sources {
        let Some(source::Kind::OtlpGrpc(o)) = s.kind.as_ref() else {
            continue;
        };
        SourceId::parse(&s.id).map_err(|e| RuntimeError::Node(e.to_string()))?;
        out.push((s.id.clone(), o.listen.clone()));
    }
    Ok(out)
}

impl Runtime {
    /// Starts everything in `cfg` (already validated by `tributary_config`).
    pub async fn start(cfg: NodeConfig, opts: StartOptions) -> Result<RunningNode, RuntimeError> {
        Self::start_with_sinks(cfg, opts, HashMap::new()).await
    }

    /// Like [`Runtime::start`], with embedder-supplied writers that replace the configured sink
    /// of the same id (the config must still declare that sink).
    pub async fn start_with_sinks(
        cfg: NodeConfig,
        opts: StartOptions,
        external: HashMap<String, Box<dyn BatchWriter>>,
    ) -> Result<RunningNode, RuntimeError> {
        let cluster = cfg.cluster.clone().unwrap_or_default();
        let node = opts.platform.start(&opts.node_id).await?;
        node.wait_ready()
            .await
            .map_err(|e| RuntimeError::Node(format!("{e:?}")))?;
        let ctx = RequestContext::new_without_auth("tributary".to_owned(), "data".to_owned());
        register_peers(&node, &cluster).await?;
        let tree = Tree::start(&node, "node", &default_intensity()).await?;
        let queued = Arc::new(InFlight::default());
        let epoch = ulid::Ulid::new().to_string();
        let shared = Shared {
            node: &node,
            ctx: &ctx,
            opts: &opts,
            queued: &queued,
            epoch: &epoch,
            tree: &tree,
        };
        let generation = Generation::build(1, &cfg, &shared, external).await?;
        let router = Arc::new(Router {
            current: ArcSwap::from_pointee(generation),
            ctx: ctx.clone(),
            accept_wait: opts.accept_wait,
            draining: AtomicBool::new(false),
        });

        let ready = Arc::new(AtomicBool::new(false));
        let (mut servers, mut addresses) = (Servers::default(), Addresses::default());
        spawn_ingest(&node, &ctx, &router, &cfg, &mut servers.ingest).await?;
        if let Some(c) = &opts.control {
            {
                let leader = Arc::new(Leader::new(
                    c.store.clone(),
                    LeaderOptions {
                        grant_ttl: c.grant_ttl,
                        heartbeat: c.heartbeat,
                        max_heartbeat: c.max_heartbeat,
                        shed_utilization: c.shed_utilization,
                        usage_reports_per_minute: c.usage_reports_per_minute,
                        usage_burst: c.usage_burst,
                    },
                ));
                zero_control_series();
                let actor = ControlActor { leader };
                servers.control =
                    Some(spawn_actor(&node, &ctx, CONTROL_ACTOR.to_owned(), actor).await?);
            }
        }
        for (id, listen) in otlp_sources(&cfg)? {
            let listener = bind(&listen).await?;
            let (id, key, l) = Bound {
                id,
                key: listen,
                listener,
            }
            .serve_otlp(router.clone())?;
            addresses.sources.insert(id.clone(), l.addr);
            servers.sources.insert(id, (key, l));
        }
        for planned in connectors::plan(&cfg, &servers.connectors)?.start {
            let (id, running) = planned.start(&tree, router.clone()).await?;
            if let Some(addr) = running.addr() {
                addresses.sources.insert(id.clone(), addr);
            }
            servers.connectors.insert(id, running);
        }
        if let Some(t) = cfg
            .telemetry
            .as_ref()
            .filter(|t| !t.metrics_listen.is_empty())
        {
            let listener = bind(&t.metrics_listen).await?;
            let (key, l) = Bound {
                id: String::new(),
                key: t.metrics_listen.clone(),
                listener,
            }
            .serve_metrics(opts.metrics.clone(), ready.clone())?;
            addresses.metrics = Some(l.addr);
            servers.metrics = Some((key, l));
        }
        ready.store(true, Ordering::SeqCst);
        Ok(RunningNode {
            node,
            router,
            ctx,
            opts,
            queued,
            epoch,
            tree,
            cluster,
            telemetry: cfg.telemetry.clone(),
            ready,
            addresses: Mutex::new(addresses),
            poll_delay: spawn_poll_delay_sampler(),
            servers: tokio::sync::Mutex::new(servers),
        })
    }
}

impl RunningNode {
    /// Resolves once the supervisor gave up restarting a component (see the Supervision section of
    /// the operations guide). The node keeps running; the caller decides, normally to shut down
    /// and exit so the process supervisor starts the node again.
    pub async fn gave_up(&self) {
        self.tree.wait_gave_up().await;
    }

    /// Runs `run()` as a supervised child of this node: a run that panics is started again, one
    /// that returns is done. The child is stopped with the node.
    pub async fn supervise_task<F>(
        &self,
        kind: tributary_proto::runtime::prv::ChildKind,
        name: &str,
        run: impl Fn() -> F + Send + Sync + 'static,
    ) -> Result<(), RuntimeError>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        self.tree.add_task(kind, name, run).await.map(drop)
    }

    /// The node's own metrics in Prometheus text, cut to `max` bytes at a line boundary.
    pub fn metrics_snapshot(&self, max: usize) -> String {
        let text = self.opts.metrics.render();
        if text.len() <= max {
            return text;
        }
        let cut = text[..max].rfind('\n').map_or(0, |i| i + 1);
        text[..cut].to_owned()
    }

    /// The node's metrics recorder, readable after the node was shut down.
    pub fn metrics_handle(&self) -> MetricsHandle {
        self.opts.metrics.clone()
    }

    pub(crate) fn node_id(&self) -> &str {
        &self.opts.node_id
    }

    pub(crate) fn request_context(&self) -> &RequestContext {
        &self.ctx
    }

    pub(crate) fn cluster(&self) -> &tributary_proto::config::v1::Cluster {
        &self.cluster
    }

    pub(crate) fn telemetry(&self) -> Option<&tributary_proto::config::v1::Telemetry> {
        self.telemetry.as_ref()
    }

    pub(crate) fn queued_events(&self) -> u64 {
        self.queued.current()
    }

    pub(crate) async fn actor_registry(&self) -> Option<Arc<plexspaces_actor::ActorRegistry>> {
        self.node.service_locator().actor_registry().await
    }

    /// Bound address of an OTLP source (useful with port 0).
    pub fn source_addr(&self, id: &str) -> Option<SocketAddr> {
        self.addresses
            .lock()
            .ok()
            .and_then(|a| a.sources.get(id).copied())
    }

    /// Bound address of the metrics/health server, if configured.
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.addresses.lock().ok().and_then(|a| a.metrics)
    }

    /// Replaces the running config with `cfg`, blue/green: the new generation is built beside the
    /// running one; if anything fails to build or bind, nothing changed. Otherwise new requests go
    /// to the new generation, the old one finishes what it accepted (up to `drain_budget`), and its
    /// actors are stopped. Sources and the metrics server whose address did not change keep
    /// serving without interruption. Nothing in the config requires a restart.
    pub async fn reload(
        &self,
        cfg: NodeConfig,
        drain_budget: Duration,
    ) -> Result<ReloadReport, RuntimeError> {
        self.reload_with_sinks(cfg, drain_budget, HashMap::new())
            .await
    }

    /// [`RunningNode::reload`] with embedder-supplied writers (see [`Runtime::start_with_sinks`]).
    pub async fn reload_with_sinks(
        &self,
        cfg: NodeConfig,
        drain_budget: Duration,
        external: HashMap<String, Box<dyn BatchWriter>>,
    ) -> Result<ReloadReport, RuntimeError> {
        let mut servers = self.servers.lock().await;
        let cluster = cfg.cluster.clone().unwrap_or_default();
        if cluster != self.cluster {
            // Peers may be added; nothing else about the cluster is fleet config.
            register_peers(&self.node, &cluster).await?;
        }
        let old = self.router.current.load_full();
        let id = old.id + 1;
        let shared = Shared {
            node: &self.node,
            ctx: &self.ctx,
            opts: &self.opts,
            queued: &self.queued,
            epoch: &self.epoch,
            tree: &self.tree,
        };
        let green = Generation::build(id, &cfg, &shared, external).await?;

        if let Err(e) = spawn_ingest(
            &self.node,
            &self.ctx,
            &self.router,
            &cfg,
            &mut servers.ingest,
        )
        .await
        {
            return self.abort_build(green, e).await;
        }
        // Bind what changed before anything is swapped, so a bad address changes nothing.
        let wanted = match otlp_sources(&cfg) {
            Ok(w) => w,
            Err(e) => return self.abort_build(green, e).await,
        };
        let mut new_sources = Vec::new();
        for (sid, listen) in &wanted {
            if servers
                .sources
                .get(sid)
                .is_some_and(|(key, _)| key == listen)
            {
                continue;
            }
            match bind(listen).await {
                Ok(listener) => new_sources.push(Bound {
                    id: sid.clone(),
                    key: listen.clone(),
                    listener,
                }),
                Err(e) => return self.abort_build(green, e).await,
            }
        }
        let wanted_metrics = cfg
            .telemetry
            .as_ref()
            .map(|t| t.metrics_listen.clone())
            .filter(|l| !l.is_empty());
        let mut new_metrics = None;
        if let Some(listen) = wanted_metrics
            .as_ref()
            .filter(|l| servers.metrics.as_ref().is_none_or(|(key, _)| key != *l))
        {
            match bind(listen).await {
                Ok(listener) => {
                    new_metrics = Some(Bound {
                        id: String::new(),
                        key: listen.clone(),
                        listener,
                    })
                }
                Err(e) => return self.abort_build(green, e).await,
            }
        }

        let connector_plan = match connectors::plan(&cfg, &servers.connectors) {
            Ok(p) => p,
            Err(e) => return self.abort_build(green, e).await,
        };

        // The swap: from here new requests are handled by the new generation.
        self.router.current.store(Arc::new(green));
        for id in connector_plan.stop {
            if let Some(running) = servers.connectors.remove(&id) {
                running.stop(&self.tree).await;
            }
        }
        for planned in connector_plan.start {
            let (id, running) = planned.start(&self.tree, self.router.clone()).await?;
            if let Ok(mut a) = self.addresses.lock() {
                if let Some(addr) = running.addr() {
                    a.sources.insert(id.clone(), addr);
                }
            }
            servers.connectors.insert(id, running);
        }
        for b in new_sources {
            let (sid, key, l) = b.serve_otlp(self.router.clone())?;
            if let Ok(mut a) = self.addresses.lock() {
                a.sources.insert(sid.clone(), l.addr);
            }
            if let Some((_, previous)) = servers.sources.insert(sid, (key, l)) {
                previous.stop().await;
            }
        }
        let kept: Vec<&str> = cfg
            .sources
            .iter()
            .filter(|s| matches!(s.kind, Some(source::Kind::Actor(_))))
            .map(|s| s.id.as_str())
            .collect();
        let gone: Vec<String> = servers
            .ingest
            .keys()
            .filter(|k| !kept.contains(&k.as_str()))
            .cloned()
            .collect();
        for sid in gone {
            if let Some(a) = servers.ingest.remove(&sid) {
                stop_actors(&self.node, &self.ctx, &[a]).await;
            }
        }
        let removed: Vec<String> = servers
            .sources
            .keys()
            .filter(|k| !wanted.iter().any(|(id, _)| id == *k))
            .cloned()
            .collect();
        for sid in removed {
            if let Some((_, l)) = servers.sources.remove(&sid) {
                l.stop().await;
            }
            if let Ok(mut a) = self.addresses.lock() {
                a.sources.remove(&sid);
            }
        }
        if let Some(b) = new_metrics {
            let (key, l) = b.serve_metrics(self.opts.metrics.clone(), self.ready.clone())?;
            if let Ok(mut a) = self.addresses.lock() {
                a.metrics = Some(l.addr);
            }
            if let Some((_, previous)) = servers.metrics.replace((key, l)) {
                previous.stop().await;
            }
        } else if wanted_metrics.is_none() {
            if let Some((_, l)) = servers.metrics.take() {
                l.stop().await;
            }
            if let Ok(mut a) = self.addresses.lock() {
                a.metrics = None;
            }
        }

        // Drain blue. A durable queue's batches left flight when they became durable and are
        // claimed by whichever generation's relay is running, so only accepted-but-unqueued
        // events and memory queues are waited on.
        old.draining.store(true, Ordering::SeqCst);
        let abandoned = match old.drain(&self.ctx, drain_budget).await {
            true => 0,
            false => {
                let remaining = old.flight.current();
                events_dropped("node", DropReason::DropReasonShutdown, remaining);
                tracing::error!(generation = old.id, remaining, "old generation did not drain within the budget; its events were counted as dropped");
                remaining
            }
        };
        old.stop(&self.node, &self.ctx, &self.tree).await;
        tracing::info!(generation = id, abandoned, "config reloaded");
        Ok(ReloadReport {
            generation: id,
            abandoned_events: abandoned,
        })
    }

    async fn abort_build(
        &self,
        green: Generation,
        error: RuntimeError,
    ) -> Result<ReloadReport, RuntimeError> {
        green.stop(&self.node, &self.ctx, &self.tree).await;
        Err(error)
    }

    /// Stops accepting, waits for in-flight events to finish (up to `budget`), then stops.
    /// Events still in flight when the budget ends are counted as dropped (`shutdown`) and
    /// reported in the error; nothing disappears uncounted.
    pub async fn shutdown(self, budget: Duration) -> Result<(), RuntimeError> {
        let mut servers = self.servers.lock().await; // waits for a reload in progress
        self.ready.store(false, Ordering::SeqCst);
        self.router.draining.store(true, Ordering::SeqCst);
        let current = self.router.current.load_full();
        current.draining.store(true, Ordering::SeqCst);
        let started = tokio::time::Instant::now();
        let drained = current.drain(&self.ctx, budget).await;
        let remaining = current.flight.current();
        if !drained && remaining > 0 {
            events_dropped("node", DropReason::DropReasonShutdown, remaining);
        }
        // Batches already in a queue are safe if the queue is durable; give delivery the rest of
        // the budget anyway so a clean stop leaves nothing behind when the sink is healthy.
        let left = budget.saturating_sub(started.elapsed());
        if tokio::time::timeout(left, self.queued.drained())
            .await
            .is_err()
        {
            tracing::warn!(
                events = self.queued.current(),
                "events still queued at shutdown; durable queues keep them for the next start"
            );
        }
        for (_, (_, l)) in servers.sources.drain() {
            l.stop().await;
        }
        let mut ingest: Vec<ActorRef> = servers.ingest.drain().map(|(_, a)| a).collect();
        ingest.extend(servers.control.take());
        stop_actors(&self.node, &self.ctx, &ingest).await;
        if let Some((_, l)) = servers.metrics.take() {
            l.stop().await;
        }
        self.poll_delay.abort();
        let current = self.router.current.load_full();
        current.stop(&self.node, &self.ctx, &self.tree).await;
        if let Err(e) = self.tree.stop().await {
            tracing::error!(error = %e, "supervision tree did not stop cleanly");
        }
        self.node
            .shutdown(Duration::from_secs(5))
            .await
            .map_err(|e| RuntimeError::Node(format!("{e:?}")))?;
        if !drained && remaining > 0 {
            return Err(RuntimeError::DrainTimeout { remaining });
        }
        Ok(())
    }
}
