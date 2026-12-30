// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Fleet sync over actor messages: a [`ControlActor`] on the control-plane node serves agents,
//! and a [`FleetAgent`] on every other node announces itself, heartbeats, pulls granted tasks,
//! applies configs through the blue/green reload and keeps the last applied config on disk.
//!
//! # Architecture Context
//! Actors are the only IPC: the agent `ask`s the leader's `fleet-control` actor with one message
//! type (`FleetRequest`) and reads a `FleetResponse` from the reply payload. The agent is driven
//! by [`FleetAgent::step`], one heartbeat round; the CLI calls it on a timer and tests call it
//! directly, so neither depends on sleeps. The leader keeps no durable state of its own (see
//! `tributary_controlplane::Leader`).
//!
//! # Invariants
//! - A failed or refused apply keeps the running generation and is reported, never retried
//!   silently: the scheduler sees the failure and halts or continues per policy.
//! - Only a config that verifies (digest, schema, semantics) and applies is cached, so the cache
//!   always holds something that has run. An unreadable or mismatching cache is ignored and
//!   counted; the bootstrap config is used instead.
//! - A leader that is down or unreachable never stops the data path: the agent keeps its running
//!   generation and durable queues, and retries on its own schedule.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use plexspaces_actor::{
    Actor, ActorContext, ActorId, ActorRef as RawActorRef, BehaviorError, BehaviorType,
};
use plexspaces_proto::actor::v1::ActorVisibility;
use plexspaces_proto::common::v1::Message;
use plexspaces_sdk::RequestContext;
use prost::Message as _;
use tributary_controlplane::identity::IdentityError;
use tributary_controlplane::{sha256_hex, Leader, LeaderError};
use tributary_proto::config::v1::{Capability, NodeConfig};
use tributary_proto::fleet::prv::{
    fleet_request, fleet_response, task, ApplyResult, ApplyStatus, ConfigOffer, ConfigState,
    Enroll, Enrolled, FleetError, FleetErrorCode, FleetRequest, FleetResponse, HealthState,
    Heartbeat, HeartbeatReply, Hello, HelloAck, NodeHealth, SoftwareOffer, Task, TaskKind,
    TaskOutcome, TaskRequest, TaskResult, TaskResultAck,
};

use super::runtime::RunningNode;
use super::software::{SoftwareStore, StartOutcome, VERSION};

/// Actor name of the control-plane fleet endpoint.
pub(crate) const CONTROL_ACTOR: &str = "fleet-control";
const ACTOR_TYPE: &str = "FleetControl";
const NAMESPACE: &str = "data";
const REQUEST: &str = "fleet";
/// How long a new version has to confirm when the offer names no deadline.
const DEFAULT_HEALTH_DEADLINE: Duration = Duration::from_secs(300);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Serves `FleetRequest`s from agents.
pub(crate) struct ControlActor {
    pub(crate) leader: Arc<Leader>,
}

/// What a task handler reports: the outcome sent back, plus an optional request to leave.
struct Done {
    outcome: TaskOutcome,
    detail: String,
    output: Vec<u8>,
    exit: Option<ExitRequest>,
}

impl Done {
    fn ok() -> Self {
        Self {
            outcome: TaskOutcome::TaskOutcomeCompleted,
            detail: String::new(),
            output: Vec::new(),
            exit: None,
        }
    }
    fn failed(detail: String) -> Self {
        Self {
            outcome: TaskOutcome::TaskOutcomeFailed,
            detail,
            ..Self::ok()
        }
    }
    fn exit(request: ExitRequest) -> Self {
        Self {
            exit: Some(request),
            ..Self::ok()
        }
    }
}

impl ControlActor {
    async fn serve(&self, req: FleetRequest) -> FleetResponse {
        use fleet_request::Body as Req;
        use fleet_response::Body as Res;
        let refuse = |code: FleetErrorCode, detail: String| {
            metrics::counter!("tributary_fleet_refused_total", "code" => format!("{code:?}"))
                .increment(1);
            Res::Error(FleetError {
                code: code as i32,
                detail,
                retry_after: None,
            })
        };
        let unauthenticated = || {
            refuse(
                FleetErrorCode::FleetErrorCodeUnauthenticated,
                "credentials refused".into(),
            )
        };
        let FleetRequest {
            body,
            node_id,
            secret,
        } = req;
        let now = now_ms();
        let body = match body {
            None => {
                return reply(refuse(
                    FleetErrorCode::FleetErrorCodeInvalid,
                    "empty request".into(),
                ))
            }
            Some(b) => b,
        };
        if let Req::Enroll(e) = &body {
            let res = match self.leader.enroll(&e.token, &node_id, now).await {
                Ok(node_secret) => Res::Enrolled(Enrolled { node_secret }),
                Err(IdentityError::Refused) => unauthenticated(),
                Err(e) => refuse(FleetErrorCode::FleetErrorCodeUnavailable, e.to_string()),
            };
            return reply(res);
        }
        let labels = match self.leader.authenticate(&node_id, &secret, now).await {
            Ok(l) => l,
            Err(IdentityError::Refused) => return reply(unauthenticated()),
            Err(e) => {
                return reply(refuse(
                    FleetErrorCode::FleetErrorCodeUnavailable,
                    e.to_string(),
                ))
            }
        };
        // The id in the body must be the authenticated sender's, so one node cannot act as another.
        let claimed = match &body {
            Req::Hello(h) => &h.node_id,
            Req::Heartbeat(h) => &h.node_id,
            Req::TaskRequest(t) => &t.node_id,
            Req::TaskResult(_) | Req::Enroll(_) => &node_id,
        };
        if *claimed != node_id {
            return reply(refuse(
                FleetErrorCode::FleetErrorCodeInvalid,
                "node id does not match the sender".into(),
            ));
        }
        let res = match body {
            Req::Enroll(_) => unauthenticated(),
            Req::Hello(h) => match self.leader.hello(&h.encode_to_vec(), labels) {
                Ok(hello_hash) => Res::Hello(HelloAck { hello_hash }),
                Err(e) => refuse(FleetErrorCode::FleetErrorCodeInvalid, e.to_string()),
            },
            Req::Heartbeat(hb) => match self.leader.heartbeat(&hb, now).await {
                Ok(r) => {
                    metrics::counter!("tributary_fleet_heartbeats_received_total").increment(1);
                    Res::Heartbeat(r)
                }
                Err(LeaderError::Throttled { retry_after }) => {
                    metrics::counter!("tributary_fleet_refused_total", "code" => "Throttled")
                        .increment(1);
                    Res::Error(FleetError {
                        code: FleetErrorCode::FleetErrorCodeThrottled as i32,
                        detail: "control plane is busy".into(),
                        retry_after: Some(prost_types::Duration {
                            seconds: retry_after.as_secs() as i64,
                            nanos: retry_after.subsec_nanos() as i32,
                        }),
                    })
                }
                Err(e) => refuse(FleetErrorCode::FleetErrorCodeUnavailable, e.to_string()),
            },
            Req::TaskRequest(t) => match self.leader.task(&t, now).await {
                Ok(task) => Res::Task(task),
                Err(e @ LeaderError::NotGranted { .. }) => {
                    refuse(FleetErrorCode::FleetErrorCodeNotGranted, e.to_string())
                }
                Err(e) => refuse(FleetErrorCode::FleetErrorCodeUnavailable, e.to_string()),
            },
            Req::TaskResult(r) => {
                metrics::counter!(
                    "tributary_fleet_task_results_total",
                    "outcome" => format!("{:?}", TaskOutcome::try_from(r.outcome).unwrap_or_default())
                )
                .increment(1);
                match self.leader.task_result(&node_id, &r, now).await {
                    Ok(()) => Res::TaskResult(TaskResultAck {}),
                    Err(e) => refuse(FleetErrorCode::FleetErrorCodeUnavailable, e.to_string()),
                }
            }
        };
        reply(res)
    }
}

fn reply(body: fleet_response::Body) -> FleetResponse {
    FleetResponse { body: Some(body) }
}

impl plexspaces_sdk::DeclaredFacets for ControlActor {
    fn declared_facets() -> &'static [&'static str] {
        &[]
    }
}

#[async_trait]
impl Actor for ControlActor {
    async fn handle_message(
        &mut self,
        ctx: &ActorContext,
        msg: Message,
    ) -> Result<(), BehaviorError> {
        let response = match FleetRequest::decode(msg.payload.as_slice()) {
            Ok(req) => self.serve(req).await,
            Err(e) => FleetResponse {
                body: Some(fleet_response::Body::Error(FleetError {
                    code: FleetErrorCode::FleetErrorCodeInvalid as i32,
                    detail: e.to_string(),
                    retry_after: None,
                })),
            },
        };
        if msg.sender_id.is_empty() {
            return Ok(());
        }
        let reply = Message {
            id: ulid::Ulid::new().to_string(),
            payload: response.encode_to_vec(),
            ..Default::default()
        };
        let correlation = (!msg.correlation_id.is_empty()).then_some(msg.correlation_id.as_str());
        ctx.send_reply(correlation, &msg.sender_id, ctx.actor_id().clone(), reply)
            .await
            .map_err(|e| BehaviorError::ProcessingError(format!("reply failed: {e}")))
    }

    fn behavior_type(&self) -> BehaviorType {
        BehaviorType::Custom(ACTOR_TYPE.to_owned())
    }
}

/// Last applied config on disk: one file, `<sha256>\n<yaml>`, replaced by atomic rename so a
/// crash leaves either the old or the new content and never a mix.
pub struct ConfigCache {
    path: PathBuf,
}

impl ConfigCache {
    /// A cache in `dir` (created if missing).
    pub fn new(dir: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        Ok(Self {
            path: dir.join("last-known-good.yaml"),
        })
    }

    /// Saves `yaml` (whose digest is `sha256`).
    pub fn store(&self, sha256: &str, yaml: &str) -> std::io::Result<()> {
        use std::io::Write;
        let tmp = self.path.with_extension("tmp");
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(format!("{sha256}\n{yaml}").as_bytes())?;
        f.sync_all()?;
        std::fs::rename(&tmp, &self.path)
    }

    /// The cached config and its digest, if present, intact and valid. A damaged cache is
    /// counted and ignored so the caller falls back to its bootstrap config.
    pub fn load(&self) -> Option<(String, NodeConfig)> {
        let text = std::fs::read_to_string(&self.path).ok()?;
        let damaged = || {
            metrics::counter!("tributary_fleet_cache_rejected_total").increment(1);
            None
        };
        let Some((sha, yaml)) = text.split_once('\n') else {
            return damaged();
        };
        if sha256_hex(yaml.as_bytes()) != sha {
            return damaged();
        }
        match tributary_config::load_yaml(yaml) {
            Ok(cfg) => Some((sha.to_owned(), cfg)),
            Err(_) => damaged(),
        }
    }
}

/// The config a fleet agent starts with: the last applied one from `state_dir` when it is intact,
/// otherwise `bootstrap`. Returns it with the digest it runs (empty for the bootstrap config).
/// A cached config that names no peers or telemetry keeps the bootstrap's: peers are how the node
/// finds its leader, telemetry is what its probes and scrapes talk to.
pub fn initial_config(
    bootstrap: NodeConfig,
    state_dir: &Path,
) -> std::io::Result<(NodeConfig, String)> {
    let Some((sha, mut cfg)) = ConfigCache::new(state_dir)?.load() else {
        return Ok((bootstrap, String::new()));
    };
    if cfg.cluster.is_none() {
        cfg.cluster = bootstrap.cluster;
    }
    if cfg.telemetry.is_none() {
        cfg.telemetry = bootstrap.telemetry;
    }
    Ok((cfg, sha))
}

/// What an agent needs to know about its host and leader.
#[derive(Debug, Clone)]
pub struct AgentOptions {
    /// PlexSpaces node id of the control-plane node (must be in `cluster.peers`).
    pub leader: String,
    /// Directory for the last-known-good config.
    pub state_dir: PathBuf,
    /// How long one request to the leader may take.
    pub ask_timeout: Duration,
    /// Time allowed for the old generation to drain on an applied config.
    pub drain_budget: Duration,
    /// One-time enrollment token; used only when the node has no secret yet.
    pub enroll_token: Option<String>,
    /// Roles this node runs, sent in the Hello.
    pub capabilities: Vec<Capability>,
    /// Ed25519 public key (32 bytes) that software artifacts must be signed with; without one
    /// the node refuses software updates.
    pub software_key: Option<Vec<u8>>,
}

/// Largest task output a node reports (the `TaskResult.output` limit).
const MAX_TASK_OUTPUT: usize = 65_536;

/// Why the agent wants the process to stop; the caller drains the node, then exits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitRequest {
    /// Exit with [`EXIT_RESTART`](super::software::EXIT_RESTART) so the supervisor starts the
    /// process again (restart, new software version, or a revert).
    Restart,
    /// Flush within the given time, then exit 0: stopped on purpose, not to be restarted.
    Drain(Duration),
}

/// Longest wait after repeated failures (a told `retry_after` can still be longer).
const MAX_BACKOFF: Duration = Duration::from_secs(300);
/// Failures after which the backoff stops growing (1 s doubled nine times passes [`MAX_BACKOFF`]).
const MAX_BACKOFF_STEPS: u32 = 10;

/// How long to wait after a successful round: the interval the leader told, plus up to 10%
/// random jitter (`unit` in `[0, 1)`), so a fleet that restarted together drifts apart.
pub fn next_delay(told: Duration, unit: f64) -> Duration {
    told + told.mul_f64(0.1 * unit.clamp(0.0, 1.0))
}

/// How long to wait after the `failures`-th failed round in a row (1 for the first): exponential
/// backoff from 1 s, at least what the leader asked (`told`, from a throttled reply), at most
/// [`MAX_BACKOFF`] unless the leader asked for longer, with "equal jitter": the delay is random
/// in `[base/2, base]` (`unit` in `[0, 1)`), so agents refused together do not come back
/// together and never come back sooner than half the backoff.
pub fn retry_delay(failures: u32, told: Option<Duration>, unit: f64) -> Duration {
    let steps = failures.clamp(1, MAX_BACKOFF_STEPS);
    let exponential = Duration::from_secs(1 << (steps - 1)).min(MAX_BACKOFF);
    let base = exponential.max(told.unwrap_or_default());
    base.mul_f64(0.5 + 0.5 * unit.clamp(0.0, 1.0))
}

/// Why a heartbeat round did not complete.
#[derive(Debug, thiserror::Error)]
pub enum AgentError {
    /// The leader could not be reached or did not answer in time.
    #[error("leader unreachable: {0}")]
    Unreachable(String),
    /// The leader answered with something this agent cannot use.
    #[error("leader sent an unusable reply: {0}")]
    BadReply(String),
    /// The control plane is busy and shed the request; try again after `retry_after`.
    #[error("control plane is busy; retry in {retry_after:?}")]
    Throttled {
        /// The earliest the control plane asked the node to come back.
        retry_after: Duration,
    },
    /// The cache directory could not be used.
    #[error("state directory: {0}")]
    State(#[from] std::io::Error),
    /// The node has no secret and no enrollment token.
    #[error("not enrolled: start with --enroll-token once")]
    NotEnrolled,
    /// The remote actor id could not be formed.
    #[error("leader actor id: {0}")]
    Id(String),
    /// The software update state on disk could not be read or written.
    #[error("software update state: {0}")]
    Software(String),
}

/// Result of one heartbeat round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepReport {
    /// How long to wait before the next round (without jitter).
    pub next: Duration,
    /// Number of tasks run in this round.
    pub tasks: usize,
    /// Set when the process should stop now (see [`ExitRequest`]).
    pub exit: Option<ExitRequest>,
}

/// Talks to the leader and applies what it grants.
pub struct FleetAgent {
    opts: AgentOptions,
    cache: ConfigCache,
    target: RawActorRef,
    ctx: RequestContext,
    hello: Hello,
    hello_hash: Option<String>,
    /// The node's secret from enrollment.
    secret: Option<String>,
    running_sha256: String,
    last_apply: Option<ApplyResult>,
    generation: u64,
    software: SoftwareStore,
    /// A revert found at start: the first round asks the process to restart into the old version.
    exit_on_start: Option<ExitRequest>,
}

impl FleetAgent {
    /// An agent for `node`; `running_sha256` is the digest of the config the node started with
    /// (the cache's digest when it started from the cache, empty for the bootstrap config).
    pub async fn new(
        node: &RunningNode,
        opts: AgentOptions,
        running_sha256: String,
    ) -> Result<Self, AgentError> {
        let cache = ConfigCache::new(&opts.state_dir)?;
        let canonical = format!("{CONTROL_ACTOR}//{ACTOR_TYPE}::{NAMESPACE}@{}", opts.leader);
        let id = ActorId::from_canonical(&canonical).map_err(|e| AgentError::Id(e.to_string()))?;
        let target = RawActorRef::remote(
            id,
            plexspaces_actor::RequestContextExt::tenant_id(node.request_context()).to_owned(),
            NAMESPACE,
            &opts.leader,
            node.actor_registry()
                .await
                .ok_or_else(|| AgentError::Id("actor registry unavailable".into()))?,
            ActorVisibility::ActorVisibilityPublic,
        );
        let hello = Hello {
            node_id: node.node_id().to_owned(),
            boot_id: ulid::Ulid::new().to_string(),
            software_version: VERSION.to_owned(),
            os: std::env::consts::OS.to_owned(),
            arch: std::env::consts::ARCH.to_owned(),
            capabilities: opts.capabilities.iter().map(|c| *c as i32).collect(),
            started: None,
        };
        let secret = read_secret(&opts.state_dir)?;
        let software = SoftwareStore::new(&opts.state_dir);
        let exit_on_start = match software.on_start(VERSION) {
            Ok(StartOutcome::Reverted) => Some(ExitRequest::Restart),
            Ok(StartOutcome::Normal) | Ok(StartOutcome::Confirming) => None,
            Err(e) => return Err(AgentError::Software(e.to_string())),
        };
        Ok(Self {
            software,
            exit_on_start,
            cache,
            target,
            ctx: node.request_context().clone(),
            hello,
            hello_hash: None,
            secret,
            running_sha256,
            last_apply: None,
            generation: 1,
            opts,
        })
    }

    /// The last applied config on disk, if intact.
    pub fn cached(&self) -> Option<(String, NodeConfig)> {
        self.cache.load()
    }

    async fn call(&self, body: fleet_request::Body) -> Result<fleet_response::Body, AgentError> {
        let request = Message {
            id: ulid::Ulid::new().to_string(),
            message_type: REQUEST.to_owned(),
            payload: FleetRequest {
                body: Some(body),
                node_id: self.hello.node_id.clone(),
                secret: self.secret.clone().unwrap_or_default(),
            }
            .encode_to_vec(),
            ..Default::default()
        };
        let reply = self
            .target
            .ask(&self.ctx, request, self.opts.ask_timeout)
            .await
            .map_err(|e| AgentError::Unreachable(e.to_string()))?;
        let response = FleetResponse::decode(reply.payload.as_slice())
            .map_err(|e| AgentError::BadReply(e.to_string()))?;
        match response.body {
            Some(fleet_response::Body::Error(e))
                if e.code == FleetErrorCode::FleetErrorCodeThrottled as i32 =>
            {
                Err(AgentError::Throttled {
                    retry_after: e.retry_after.map_or(Duration::ZERO, |d| {
                        Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
                    }),
                })
            }
            Some(fleet_response::Body::Error(e)) => Err(AgentError::BadReply(format!(
                "{:?}: {}",
                FleetErrorCode::try_from(e.code).unwrap_or_default(),
                e.detail
            ))),
            Some(body) => Ok(body),
            None => Err(AgentError::BadReply("empty reply".into())),
        }
    }

    /// One heartbeat round: Hello if needed, Heartbeat, then every granted task.
    pub async fn step(&mut self, node: &RunningNode) -> Result<StepReport, AgentError> {
        let result = self.round(node).await;
        let label = match &result {
            Ok(_) => "ok",
            Err(AgentError::Unreachable(_)) => "unreachable",
            Err(AgentError::BadReply(_)) => "refused",
            Err(AgentError::Throttled { .. }) => "throttled",
            Err(AgentError::NotEnrolled) => "not_enrolled",
            Err(AgentError::State(_)) | Err(AgentError::Id(_)) | Err(AgentError::Software(_)) => {
                "error"
            }
        };
        metrics::counter!("tributary_fleet_heartbeats_total", "result" => label).increment(1);
        result
    }

    /// Enrolls with the one-time token when the node has no secret yet, and keeps the secret.
    async fn ensure_enrolled(&mut self) -> Result<(), AgentError> {
        if self.secret.is_some() {
            return Ok(());
        }
        let token = self
            .opts
            .enroll_token
            .clone()
            .ok_or(AgentError::NotEnrolled)?;
        let reply = self
            .call(fleet_request::Body::Enroll(Enroll { token }))
            .await?;
        let secret = as_enrolled(reply)?.node_secret;
        write_secret(&self.opts.state_dir, &secret)?;
        self.secret = Some(secret);
        Ok(())
    }

    async fn round(&mut self, node: &RunningNode) -> Result<StepReport, AgentError> {
        let software = |e: super::software::SoftwareError| AgentError::Software(e.to_string());
        let leave = |exit| StepReport {
            next: Duration::ZERO,
            tasks: 0,
            exit: Some(exit),
        };
        if let Some(exit) = self.exit_on_start {
            return Ok(leave(exit));
        }
        // An update that has not confirmed by its deadline goes back, even if the leader is away.
        if self.software.check_deadline().map_err(software)? {
            return Ok(leave(ExitRequest::Restart));
        }
        self.ensure_enrolled().await?;
        if self.hello_hash.is_none() {
            let reply = self
                .call(fleet_request::Body::Hello(self.hello.clone()))
                .await?;
            self.hello_hash = Some(as_hello(reply)?.hello_hash);
        }
        let beat = Heartbeat {
            node_id: self.hello.node_id.clone(),
            hello_hash: self.hello_hash.clone().unwrap_or_default(),
            config: Some(ConfigState {
                running_sha256: self.running_sha256.clone(),
                // A failed software update is reported until the next attempt; it is what halts
                // the rollout.
                last_apply: self.software.failure().or_else(|| self.last_apply.clone()),
                ..Default::default()
            }),
            health: Some(NodeHealth {
                state: HealthState::HealthStateHealthy as i32,
                generation: self.generation,
                queued_events: node.queued_events(),
                uptime: None,
                detail: String::new(),
            }),
            facts_version: 0,
            facts: Default::default(),
        };
        let reply = as_heartbeat(self.call(fleet_request::Body::Heartbeat(beat)).await?)?;
        let next = reply
            .next_heartbeat
            .as_ref()
            .map_or(Duration::from_secs(10), |d| {
                Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
            });
        if reply.hello_needed {
            self.hello_hash = None;
            return Ok(StepReport {
                next,
                tasks: 0,
                exit: None,
            });
        }
        // The leader answered a heartbeat from a running node: a pending new version is healthy.
        if self.software.confirming(VERSION) {
            self.software.confirm().map_err(software)?;
        }
        let mut ran = 0;
        for hint in &reply.tasks {
            let exit = self.run_task(node, &hint.id, hint.kind).await?;
            ran += 1;
            if exit.is_some() {
                return Ok(StepReport {
                    next,
                    tasks: ran,
                    exit,
                });
            }
        }
        Ok(StepReport {
            next,
            tasks: ran,
            exit: None,
        })
    }

    async fn run_task(
        &mut self,
        node: &RunningNode,
        task_id: &str,
        kind: i32,
    ) -> Result<Option<ExitRequest>, AgentError> {
        let request = TaskRequest {
            node_id: self.hello.node_id.clone(),
            task_id: task_id.to_owned(),
        };
        let task = as_task(self.call(fleet_request::Body::TaskRequest(request)).await?)?;
        // One handler per task action. The match is exhaustive on the proto oneof, so adding a
        // kind without a handler does not compile.
        let done = match task.action {
            Some(task::Action::ConfigUpdate(offer)) => self.task_config_update(node, &offer).await,
            Some(task::Action::Restart(_)) => Done::exit(ExitRequest::Restart),
            Some(task::Action::Drain(d)) => {
                let budget = d.timeout.map_or(self.opts.drain_budget, |t| {
                    Duration::new(t.seconds.max(0) as u64, t.nanos.max(0) as u32)
                });
                Done::exit(ExitRequest::Drain(budget))
            }
            Some(task::Action::CollectDiagnostics(_)) => Done {
                output: node.metrics_snapshot(MAX_TASK_OUTPUT).into_bytes(),
                ..Done::ok()
            },
            Some(task::Action::SoftwareUpdate(offer)) => match self.update_software(&offer).await {
                Ok(()) => Done::exit(ExitRequest::Restart),
                Err(detail) => Done::failed(detail),
            },
            None => Done::failed(format!(
                "task kind {:?} has no action",
                TaskKind::try_from(kind).unwrap_or_default()
            )),
        };
        let Done {
            outcome,
            detail,
            output,
            exit,
        } = done;
        metrics::counter!(
            "tributary_fleet_tasks_total",
            "kind" => format!("{:?}", TaskKind::try_from(kind).unwrap_or_default()),
            "result" => if outcome == TaskOutcome::TaskOutcomeCompleted { "completed" } else { "failed" }
        )
        .increment(1);
        let result = TaskResult {
            task_id: task_id.to_owned(),
            outcome: outcome as i32,
            detail,
            output: output.into(),
        };
        as_task_result(self.call(fleet_request::Body::TaskResult(result)).await?)?;
        Ok(exit)
    }

    async fn task_config_update(&mut self, node: &RunningNode, offer: &ConfigOffer) -> Done {
        match self.apply(node, &offer.sha256, &offer.config_yaml).await {
            Ok(()) => Done::ok(),
            Err(detail) => Done::failed(detail),
        }
    }

    /// Verifies and stages the offered release and points `current` at it. The process exits
    /// afterwards; the supervisor starts the new version, which must confirm before its deadline.
    async fn update_software(&mut self, offer: &SoftwareOffer) -> Result<(), String> {
        let deadline = offer
            .health_deadline
            .as_ref()
            .map_or(DEFAULT_HEALTH_DEADLINE, |d| {
                Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
            });
        let attempt: Result<(), super::software::SoftwareError> = async {
            self.software
                .stage(offer, self.opts.software_key.as_deref())
                .await?;
            self.software.switch(&offer.version, VERSION, deadline)
        }
        .await;
        let status = if attempt.is_ok() { "staged" } else { "refused" };
        metrics::counter!("tributary_fleet_software_updates_total", "result" => status)
            .increment(1);
        if let Err(e) = &attempt {
            // Remembered on disk so the heartbeat reports it and the rollout halts.
            if let Err(io) = self.software.record_failure(&offer.version, &e.to_string()) {
                tracing::warn!(error = %io, "could not record the refused software update");
            }
        }
        attempt.map_err(|e| e.to_string())
    }

    /// Verifies and applies an offered config; the outcome is remembered for the next heartbeat.
    async fn apply(&mut self, node: &RunningNode, sha256: &str, yaml: &str) -> Result<(), String> {
        let attempt = self.try_apply(node, sha256, yaml).await;
        let (status, detail) = match &attempt {
            Ok(()) => (ApplyStatus::ApplyStatusApplied, String::new()),
            Err(d) => (ApplyStatus::ApplyStatusRejected, d.clone()),
        };
        metrics::counter!("tributary_fleet_config_apply_total", "status" => format!("{status:?}"))
            .increment(1);
        self.last_apply = Some(ApplyResult {
            version: sha256.to_owned(),
            status: status as i32,
            detail,
            time: None,
        });
        attempt
    }

    async fn try_apply(
        &mut self,
        node: &RunningNode,
        sha256: &str,
        yaml: &str,
    ) -> Result<(), String> {
        if sha256_hex(yaml.as_bytes()) != sha256 {
            return Err("config digest does not match the offer".to_owned());
        }
        let mut cfg = tributary_config::load_yaml(yaml).map_err(|e| e.to_string())?;
        // The leader's address is host bootstrap, not fleet config: a synced config that does
        // not name peers keeps the ones the node started with, and likewise its telemetry.
        if cfg.cluster.is_none() {
            cfg.cluster = Some(node.cluster().clone());
        }
        if cfg.telemetry.is_none() {
            cfg.telemetry = node.telemetry().cloned();
        }
        let report = node
            .reload(cfg, self.opts.drain_budget)
            .await
            .map_err(|e| e.to_string())?;
        self.generation = report.generation;
        self.running_sha256 = sha256.to_owned();
        // The config is running; a cache that cannot be written costs only restart-time
        // resilience, so it is counted and logged, not reported as a failed apply.
        if let Err(e) = self.cache.store(sha256, yaml) {
            metrics::counter!("tributary_fleet_cache_write_errors_total").increment(1);
            tracing::warn!(error = %e, "could not write the last-known-good config");
        }
        Ok(())
    }
}

fn unexpected(want: &str) -> AgentError {
    AgentError::BadReply(format!("expected a {want} reply"))
}

fn as_hello(b: fleet_response::Body) -> Result<HelloAck, AgentError> {
    match b {
        fleet_response::Body::Hello(a) => Ok(a),
        fleet_response::Body::Heartbeat(_)
        | fleet_response::Body::Task(_)
        | fleet_response::Body::TaskResult(_)
        | fleet_response::Body::Enrolled(_)
        | fleet_response::Body::Error(_) => Err(unexpected("hello")),
    }
}

fn as_heartbeat(b: fleet_response::Body) -> Result<HeartbeatReply, AgentError> {
    match b {
        fleet_response::Body::Heartbeat(r) => Ok(r),
        fleet_response::Body::Hello(_)
        | fleet_response::Body::Task(_)
        | fleet_response::Body::TaskResult(_)
        | fleet_response::Body::Enrolled(_)
        | fleet_response::Body::Error(_) => Err(unexpected("heartbeat")),
    }
}

fn as_task(b: fleet_response::Body) -> Result<Task, AgentError> {
    match b {
        fleet_response::Body::Task(t) => Ok(t),
        fleet_response::Body::Hello(_)
        | fleet_response::Body::Heartbeat(_)
        | fleet_response::Body::TaskResult(_)
        | fleet_response::Body::Enrolled(_)
        | fleet_response::Body::Error(_) => Err(unexpected("task")),
    }
}

fn as_task_result(b: fleet_response::Body) -> Result<(), AgentError> {
    match b {
        fleet_response::Body::TaskResult(_) => Ok(()),
        fleet_response::Body::Hello(_)
        | fleet_response::Body::Heartbeat(_)
        | fleet_response::Body::Task(_)
        | fleet_response::Body::Enrolled(_)
        | fleet_response::Body::Error(_) => Err(unexpected("task result")),
    }
}

fn as_enrolled(b: fleet_response::Body) -> Result<Enrolled, AgentError> {
    match b {
        fleet_response::Body::Enrolled(e) => Ok(e),
        fleet_response::Body::Hello(_)
        | fleet_response::Body::Heartbeat(_)
        | fleet_response::Body::Task(_)
        | fleet_response::Body::TaskResult(_)
        | fleet_response::Body::Error(_) => Err(unexpected("enrollment")),
    }
}

const SECRET_FILE: &str = "node-secret";

/// The node secret saved by a previous enrollment, if any.
fn read_secret(dir: &Path) -> std::io::Result<Option<String>> {
    match std::fs::read_to_string(dir.join(SECRET_FILE)) {
        Ok(s) => Ok(Some(s.trim().to_owned()).filter(|s| !s.is_empty())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Saves the secret readable by the owner only, replacing any file atomically.
fn write_secret(dir: &Path, secret: &str) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = dir.join(format!("{SECRET_FILE}.tmp"));
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    f.write_all(secret.as_bytes())?;
    f.sync_all()?;
    std::fs::rename(&tmp, dir.join(SECRET_FILE))
}

#[cfg(test)]
mod backoff_tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn a_success_waits_the_told_interval_plus_at_most_ten_percent() {
        let told = Duration::from_secs(10);
        assert_eq!(next_delay(told, 0.0), told);
        assert_eq!(next_delay(told, 1.0), Duration::from_secs(11));
    }

    #[test]
    fn failures_back_off_exponentially_to_a_cap() {
        let at = |n| retry_delay(n, None, 1.0);
        assert_eq!(at(1), Duration::from_secs(1));
        assert_eq!(at(2), Duration::from_secs(2));
        assert_eq!(at(5), Duration::from_secs(16));
        assert_eq!(at(9), MAX_BACKOFF.min(Duration::from_secs(256)));
        assert_eq!(at(10), MAX_BACKOFF);
        assert_eq!(at(1000), MAX_BACKOFF);
    }

    #[test]
    fn a_throttled_reply_is_never_retried_sooner_than_half_of_what_it_asked() {
        let told = Some(Duration::from_secs(60));
        assert_eq!(retry_delay(1, told, 0.0), Duration::from_secs(30));
        assert_eq!(retry_delay(1, told, 1.0), Duration::from_secs(60));
        // Asked for longer than the cap: the ask wins.
        assert_eq!(
            retry_delay(1, Some(Duration::from_secs(900)), 1.0),
            Duration::from_secs(900)
        );
    }

    proptest! {
        /// Oracle: delay is in [base/2, base], base = max(min(2^(n-1) s, cap), told).
        #[test]
        fn the_delay_stays_inside_its_jitter_band(
            failures in 0u32..40, told_s in 0u64..1000, unit in 0.0f64..1.0,
        ) {
            let told = Duration::from_secs(told_s);
            let base = Duration::from_secs(1 << (failures.clamp(1, MAX_BACKOFF_STEPS) - 1)).min(MAX_BACKOFF).max(told);
            let d = retry_delay(failures, Some(told), unit);
            prop_assert!(d >= base / 2 - Duration::from_micros(1));
            prop_assert!(d <= base);
        }
    }
}
