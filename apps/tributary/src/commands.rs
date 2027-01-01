// SPDX-License-Identifier: AGPL-3.0-or-later

//! Command implementations. Each returns an exit code: 0 success, 1 runtime failure,
//! 2 invalid input.

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use tributary_runtime::{install_metrics_with, OtlpExport, Runtime, StartOptions};

/// Where the admin API is and who is calling it.
#[derive(clap::Args, Clone)]
pub struct Api {
    /// The control node's address (its release file's `listen_addr`), for example https://control:9090.
    #[arg(long, env = "TRIBUTARY_ADMIN")]
    pub admin: String,
    /// Bearer token: an API token, or a role token from `fleet token-sign`. Prefer the
    /// environment variable: arguments show up in process listings.
    #[arg(long, env = "TRIBUTARY_ADMIN_TOKEN", hide_env_values = true)]
    pub token: String,
    /// CA certificate (PEM) that signed the admin API's certificate, when it is not a public CA.
    #[arg(long, env = "TRIBUTARY_ADMIN_CA")]
    pub admin_ca: Option<PathBuf>,
}

pub(crate) const INVALID: u8 = 2;
pub(crate) const FAILED: u8 = 1;

fn read_config(path: &PathBuf) -> Result<tributary_config::NodeConfig, ExitCode> {
    let text = std::fs::read_to_string(path).map_err(|e| {
        eprintln!("cannot read {}: {e}", path.display());
        ExitCode::from(INVALID)
    })?;
    tributary_config::load_yaml(&text).map_err(|e| {
        eprintln!("invalid config {}: {e}", path.display());
        ExitCode::from(INVALID)
    })
}

/// `tributary validate`.
pub fn validate(path: PathBuf) -> ExitCode {
    match read_config(&path) {
        Ok(cfg) => {
            println!(
                "OK: {} sources, {} sinks, {} pipelines, {} routes",
                cfg.sources.len(),
                cfg.sinks.len(),
                cfg.pipelines.len(),
                cfg.routes.len()
            );
            ExitCode::SUCCESS
        }
        Err(code) => code,
    }
}

pub(crate) fn pairs(
    items: &[String],
    what: &str,
) -> Result<std::collections::BTreeMap<String, String>, ExitCode> {
    items
        .iter()
        .map(|i| {
            i.split_once('=')
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .ok_or_else(|| {
                    eprintln!("--{what} '{i}' must be key=value");
                    ExitCode::from(INVALID)
                })
        })
        .collect()
}

pub(crate) fn read_all<T>(
    paths: &[PathBuf],
    load: impl Fn(&str) -> Result<T, tributary_config::ConfigError>,
) -> Result<Vec<T>, ExitCode> {
    paths
        .iter()
        .map(|p| {
            let text = std::fs::read_to_string(p).map_err(|e| {
                eprintln!("cannot read {}: {e}", p.display());
                ExitCode::from(INVALID)
            })?;
            load(&text).map_err(|e| {
                eprintln!("invalid {}: {e}", p.display());
                ExitCode::from(INVALID)
            })
        })
        .collect()
}

/// `tributary preview`: dry-run composition for one node; prints the matched groups and the config.
pub fn preview(
    groups: Vec<PathBuf>,
    fragments: Vec<PathBuf>,
    labels: Vec<String>,
    facts: Vec<String>,
    capabilities: Vec<String>,
) -> ExitCode {
    use tributary_proto::config::v1::Capability;
    let run = || -> Result<(), ExitCode> {
        let caps = capabilities
            .iter()
            .map(|c| match c.as_str() {
                "data" => Ok(Capability::CapabilityData),
                "control" => Ok(Capability::CapabilityControl),
                "relay" => Ok(Capability::CapabilityRelay),
                other => {
                    eprintln!("unknown capability '{other}' (data, control, relay)");
                    Err(ExitCode::from(INVALID))
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let node = tributary_kernel::NodeAttributes {
            labels: pairs(&labels, "label")?,
            facts: pairs(&facts, "fact")?,
        };
        let groups = read_all(&groups, tributary_config::load_group)?;
        let versions = read_all(&fragments, tributary_config::load_fragment_version)?;
        let p = tributary_config::preview(&node, &caps, &groups, &versions).map_err(|e| {
            eprintln!("preview failed: {e}");
            ExitCode::from(INVALID)
        })?;
        eprintln!(
            "matched groups: {}",
            if p.matched_groups.is_empty() {
                "(none)".to_string()
            } else {
                p.matched_groups.join(", ")
            }
        );
        print!(
            "{}",
            tributary_config::to_yaml(&p.config.unwrap_or_default())
        );
        Ok(())
    };
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => code,
    }
}

/// OTLP push settings from `telemetry`, if an endpoint is set.
fn otlp_export(cfg: &tributary_config::NodeConfig) -> Option<OtlpExport> {
    const DEFAULT_INTERVAL: Duration = Duration::from_secs(10);
    let t = cfg
        .telemetry
        .as_ref()
        .filter(|t| !t.otlp_endpoint.is_empty())?;
    let interval = t
        .otlp_interval
        .as_ref()
        .and_then(|d| Duration::try_from(*d).ok())
        .unwrap_or(DEFAULT_INTERVAL);
    Some(OtlpExport {
        endpoint: t.otlp_endpoint.clone(),
        interval,
    })
}

/// Fleet settings of `run` (all optional: without them the node is standalone).
pub struct FleetArgs {
    /// Node id of the control-plane node to sync from (agent).
    pub leader: Option<String>,
    /// Where an agent keeps its last applied config.
    pub state_dir: Option<PathBuf>,
    /// Object store of a control-plane node.
    pub control_store: Option<String>,
    /// One-time enrollment token (first start only).
    pub enroll_token: Option<String>,
    /// Public key (hex) software releases must be signed with.
    pub software_key: Option<String>,
}

/// Tenant that owns the control-plane state of a deployment.
pub(crate) const TENANT_ROOT: &str = "tenants/tributary";

/// The PlexSpaces tenant of the same deployment, as it appears in a token.
pub(crate) const TENANT_ID: &str = "tributary";

/// The startup line that tells an operator or a script where a source listens: the connector
/// kind is the key (`otlp_grpc=`, `http=`, `syslog=`, `tcp=`, `udp=`).
fn listening_line(s: &tributary_proto::config::v1::Source, addr: std::net::SocketAddr) -> String {
    use tributary_proto::config::v1::source::Kind;
    let kind = match s.kind {
        Some(Kind::Http(_)) => "http",
        Some(Kind::Syslog(_)) => "syslog",
        Some(Kind::FileTail(_)) => "file_tail",
        Some(Kind::Tcp(_)) => "tcp",
        Some(Kind::Udp(_)) => "udp",
        Some(Kind::PrometheusScrape(_)) => "prometheus_scrape",
        Some(Kind::Statsd(_)) => "statsd",
        Some(Kind::KubernetesEvents(_)) => "kubernetes_events",
        Some(Kind::KubernetesMetrics(_)) => "kubernetes_metrics",
        Some(Kind::KubernetesLogs(_)) => "kubernetes_logs",
        Some(Kind::HostMetrics(_)) => "host_metrics",
        Some(Kind::ObjectStore(_)) => "object_store",
        Some(Kind::PrometheusRemoteWrite(_)) => "prometheus_remote_write",
        Some(Kind::OtlpGrpc(_)) | Some(Kind::Actor(_)) | None => "otlp_grpc",
    };
    format!("listening source={} {kind}={addr}", s.id)
}

/// Heartbeat interval agents are told when the control plane is idle.
const DEFAULT_HEARTBEAT: Duration = Duration::from_secs(10);
/// Longest interval agents are told when the control plane is busy.
const DEFAULT_MAX_HEARTBEAT: Duration = Duration::from_secs(120);

fn control_duration(configured: Option<&prost_types::Duration>, default: Duration) -> Duration {
    configured.map_or(default, |d| {
        Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
    })
}

/// `tributary run`.
pub async fn run(
    path: PathBuf,
    drain_timeout: u64,
    release_config: Option<PathBuf>,
    fleet: FleetArgs,
) -> ExitCode {
    let bootstrap = match read_config(&path) {
        Ok(c) => c,
        Err(code) => return code,
    };
    if (fleet.leader.is_some() || fleet.control_store.is_some()) && release_config.is_none() {
        eprintln!("--leader and --control-store need --release-config: peers must be able to reach this node");
        return ExitCode::from(INVALID);
    }
    // An agent starts from its last applied config when it has one, else from the bootstrap file.
    let (cfg, running_sha) = match (&fleet.leader, &fleet.state_dir) {
        (Some(_), Some(dir)) => match tributary_runtime::initial_config(bootstrap, dir) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("cannot use --state-dir: {e}");
                return ExitCode::from(FAILED);
            }
        },
        _ => (bootstrap, String::new()),
    };
    // The metrics recorder is process-wide, so OTLP export is fixed at start; a reload keeps it.
    let metrics = match install_metrics_with(otlp_export(&cfg).as_ref()) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("cannot start: {e}");
            return ExitCode::from(FAILED);
        }
    };
    let platform = match &release_config {
        Some(p) => match tributary_runtime::Platform::from_release_file(p).await {
            Ok(platform) => platform,
            Err(e) => {
                eprintln!("cannot start: {e}");
                return ExitCode::from(INVALID);
            }
        },
        None => tributary_runtime::Platform::embedded(),
    };
    // A fleet node needs a stable id (it is the identity the leader enrolled), so the release
    // file's id wins over the per-process fallback.
    let node_id = platform.node_id().map_or_else(
        || format!("tributary-{}", std::process::id()),
        str::to_owned,
    );
    let mut options = StartOptions::new(node_id, metrics).with_platform(platform);
    let mut admin_store = None;
    if let Some(spec) = &fleet.control_store {
        let store = match tributary_controlplane::Store::open(spec, TENANT_ROOT) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("cannot open --control-store: {e}");
                return ExitCode::from(FAILED);
            }
        };
        admin_store = Some(store.clone());
        // The Admin API is mounted on the node before it starts (PlexSpaces accepts embedder
        // services only then), so it is built here, from the same store.
        let admin =
            tributary_controlplane::admin::Admin::new(store.clone(), std::sync::Arc::new(now_ms));
        let admin = match cfg.control.as_ref() {
            Some(c) => admin.with_quota(
                if c.admin_requests_per_second == 0 {
                    tributary_controlplane::quota::DEFAULT_PER_SECOND
                } else {
                    c.admin_requests_per_second
                },
                if c.admin_burst == 0 {
                    tributary_controlplane::quota::DEFAULT_BURST
                } else {
                    c.admin_burst
                },
            ),
            None => admin,
        };
        options.platform = options
            .platform
            .with_extension(tributary_controlplane::mount::extend(admin));
        options = options.with_control(tributary_runtime::ControlOptions {
            store,
            grant_ttl: Duration::from_secs(60),
            heartbeat: control_duration(
                cfg.control
                    .as_ref()
                    .and_then(|c| c.heartbeat_interval.as_ref()),
                DEFAULT_HEARTBEAT,
            ),
            max_heartbeat: control_duration(
                cfg.control
                    .as_ref()
                    .and_then(|c| c.max_heartbeat_interval.as_ref()),
                DEFAULT_MAX_HEARTBEAT,
            ),
            shed_utilization: cfg.control.as_ref().map_or(0.0, |c| c.shed_utilization),
            usage_reports_per_minute: cfg
                .control
                .as_ref()
                .map_or(0, |c| c.usage_reports_per_minute),
            usage_burst: cfg.control.as_ref().map_or(0, |c| c.usage_burst),
        });
    }
    let node = match Runtime::start(cfg.clone(), options).await {
        Ok(n) => n,
        Err(e) => {
            eprintln!("cannot start: {e}");
            return ExitCode::from(FAILED);
        }
    };
    for s in &cfg.sources {
        if let Some(a) = node.source_addr(&s.id) {
            println!("{}", listening_line(s, a));
        }
    }
    if let Some(a) = node.metrics_addr() {
        println!("listening metrics={a}");
    }
    // Control-plane jobs (asynchronous API calls) run beside the node until it stops.
    let jobs_stop = match admin_store {
        Some(store) => match start_job_runner(&node, store).await {
            Ok(stop) => Some(stop),
            Err(e) => {
                eprintln!("cannot start the job runner: {e}");
                return ExitCode::from(FAILED);
            }
        },
        None => None,
    };
    let mut agent = match (&fleet.leader, &fleet.state_dir) {
        (Some(leader), Some(dir)) => {
            let software_key = match fleet
                .software_key
                .as_deref()
                .map(tributary_runtime::parse_hex)
            {
                None => None,
                Some(Some(k)) if k.len() == 32 => Some(k),
                Some(_) => {
                    eprintln!("--software-key must be 64 hex characters");
                    return ExitCode::from(INVALID);
                }
            };
            let opts = tributary_runtime::AgentOptions {
                leader: leader.clone(),
                state_dir: dir.clone(),
                ask_timeout: Duration::from_secs(5),
                drain_budget: Duration::from_secs(drain_timeout),
                enroll_token: fleet.enroll_token.clone(),
                capabilities: cfg.capabilities().collect(),
                software_key,
                usage_window_seconds: cfg.usage.as_ref().map_or(0, |u| u.window_seconds),
            };
            match tributary_runtime::FleetAgent::new(&node, opts, running_sha).await {
                Ok(a) => Some(a),
                Err(e) => {
                    eprintln!("cannot start the fleet agent: {e}");
                    return ExitCode::from(FAILED);
                }
            }
        }
        _ => None,
    };
    println!("version {}", tributary_runtime::VERSION);
    println!("ready");
    let Some(mut signals) = Signals::install() else {
        // Without signal handlers the node could never be stopped cleanly.
        eprintln!("cannot install signal handlers");
        return ExitCode::from(FAILED);
    };
    let mut timers = Timers::new(agent.is_some());
    let mut leader_down = false;
    let mut exit = None;
    let mut gave_up = false;
    let mut drain = Duration::from_secs(drain_timeout);
    loop {
        tokio::select! {
            () = node.gave_up() => {
                // A component keeps failing: stop cleanly and exit non-zero so the process
                // supervisor starts the node again (durable queues keep their batches).
                eprintln!("a supervised component keeps failing; stopping so the node is restarted");
                gave_up = true;
                break;
            }
            signal = signals.next() => match signal {
                Signal::Stop => break,
                Signal::Reload if agent.is_some() => {
                    eprintln!("reload ignored: this node's config is managed by its leader");
                }
                Signal::Reload => reload(&node, &path, drain_timeout).await,
            },
            () = usage_due(agent.as_ref()) => {
                if let Some(a) = agent.as_mut() {
                    a.usage_tick(&node).await;
                }
            }
            _ = timers.next_due() => {
                if let (true, Some(a)) = (timers.agent_due(), agent.as_mut()) {
                    match a.step(&node).await {
                        Ok(r) => {
                            if std::mem::take(&mut leader_down) {
                                println!("fleet sync: leader reachable again");
                            }
                            if r.tasks > 0 {
                                println!("applied {} task(s) from the leader", r.tasks);
                                if let Some((_, applied)) = a.cached() {
                                    for s in &applied.sources {
                                        if let Some(addr) = node.source_addr(&s.id) {
                                            println!("{}", listening_line(s, addr));
                                        }
                                    }
                                }
                            }
                            a.usage_tick(&node).await;
                            timers.agent_done(Pacing::Told(r.next));
                            if let Some(request) = r.exit {
                                if let tributary_runtime::ExitRequest::Drain(budget) = request {
                                    drain = budget;
                                }
                                exit = Some(request);
                                break;
                            }
                        }
                        Err(e) => {
                            leader_down = true;
                            eprintln!("fleet sync: {e}; running the current config");
                            timers.agent_done(Pacing::Failed(match &e {
                                tributary_runtime::AgentError::Throttled { retry_after } => {
                                    Some(*retry_after)
                                }
                                tributary_runtime::AgentError::Unreachable(_)
                                | tributary_runtime::AgentError::BadReply(_)
                                | tributary_runtime::AgentError::State(_)
                                | tributary_runtime::AgentError::NotEnrolled
                                | tributary_runtime::AgentError::Id(_)
                                | tributary_runtime::AgentError::Software(_) => None,
                            }));
                        }
                    }
                }
            }
        }
    }
    if let Some(stop) = jobs_stop {
        stop.notify_one();
    }
    eprintln!(
        "shutting down: draining in-flight events (up to {}s)",
        drain.as_secs()
    );
    let metrics = node.metrics_handle();
    let stopped = node.shutdown(drain).await;
    if let Some(a) = agent.as_mut() {
        a.usage_final(&metrics).await;
    }
    match stopped {
        Ok(()) => {
            println!("stopped cleanly");
            if gave_up {
                return ExitCode::from(FAILED);
            }
            match exit {
                Some(tributary_runtime::ExitRequest::Restart) => {
                    println!("restart requested");
                    ExitCode::from(tributary_runtime::EXIT_RESTART as u8)
                }
                Some(tributary_runtime::ExitRequest::Drain(_)) | None => ExitCode::SUCCESS,
            }
        }
        Err(e) => {
            eprintln!("shutdown: {e}");
            ExitCode::from(FAILED)
        }
    }
}

/// Runs the control-plane jobs as a supervised child of the node; notify the returned handle to
/// stop them.
async fn start_job_runner(
    node: &tributary_runtime::RunningNode,
    store: tributary_controlplane::Store,
) -> Result<std::sync::Arc<tokio::sync::Notify>, String> {
    let clock: tributary_controlplane::admin::Clock = std::sync::Arc::new(now_ms);
    let stop = std::sync::Arc::new(tokio::sync::Notify::new());
    node.supervise_task(
        tributary_proto::runtime::prv::ChildKind::ChildKindJobRunner,
        "job-runner",
        {
            let (store, clock, stop) = (store, clock, stop.clone());
            move || {
                let (store, clock, stop) = (store.clone(), clock.clone(), stop.clone());
                tributary_controlplane::leader_jobs::serve(
                    store,
                    clock,
                    Duration::from_secs(1),
                    Duration::from_secs(60),
                    async move { stop.notified().await },
                )
            }
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(stop)
}

/// When the agent heartbeat is next due. Heartbeats carry random jitter so
/// a fleet that restarts together does not call the leader in step; failures back off exponentially.
/// Resolves when the usage window being counted ends; pends forever for a node that keeps no
/// ledger.
async fn usage_due(agent: Option<&tributary_runtime::FleetAgent>) {
    match agent.and_then(tributary_runtime::FleetAgent::next_usage_close_ms) {
        Some(at) => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64);
            tokio::time::sleep(Duration::from_millis(at.saturating_sub(now))).await
        }
        None => std::future::pending().await,
    }
}

struct Timers {
    agent: Option<tokio::time::Instant>,
    failures: u32,
}

impl Timers {
    fn new(agent: bool) -> Self {
        let now = tokio::time::Instant::now();
        Self {
            agent: agent.then_some(now),
            failures: 0,
        }
    }

    /// Resolves when the heartbeat is due; pends forever for a node that is not an agent.
    async fn next_due(&self) {
        match self.agent {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    }

    fn agent_due(&self) -> bool {
        self.agent.is_some_and(|t| t <= tokio::time::Instant::now())
    }

    /// Schedules the next round: after a success by the interval the leader told, after a
    /// failure by exponential backoff that also honours a throttled reply's `retry_after`;
    /// both with random jitter (see `tributary_runtime::next_delay` and `retry_delay`).
    fn agent_done(&mut self, pacing: Pacing) {
        let unit = (ulid::Ulid::new().random() % 1_000_000) as f64 / 1_000_000.0;
        let delay = match pacing {
            Pacing::Told(told) => {
                self.failures = 0;
                tributary_runtime::next_delay(told, unit)
            }
            Pacing::Failed(retry_after) => {
                self.failures = self.failures.saturating_add(1);
                tributary_runtime::retry_delay(self.failures, retry_after, unit)
            }
        };
        self.agent = Some(tokio::time::Instant::now() + delay);
    }
}

/// What the last round says about when to come back.
enum Pacing {
    /// It succeeded; the leader told this interval.
    Told(Duration),
    /// It failed; the leader may have said when to retry (throttled).
    Failed(Option<Duration>),
}

/// SIGHUP: load the file again and replace the running config (blue/green). An invalid file or a
/// generation that cannot be built leaves the running config untouched and says so.
async fn reload(node: &tributary_runtime::RunningNode, path: &PathBuf, drain_timeout: u64) {
    let cfg = match read_config(path) {
        Ok(c) => c,
        Err(_) => return eprintln!("reload refused; still running the previous config"),
    };
    match node
        .reload(cfg.clone(), Duration::from_secs(drain_timeout))
        .await
    {
        Ok(r) => {
            for s in &cfg.sources {
                if let Some(a) = node.source_addr(&s.id) {
                    println!("{}", listening_line(s, a));
                }
            }
            println!(
                "reloaded generation={} abandoned_events={}",
                r.generation, r.abandoned_events
            );
        }
        Err(e) => eprintln!("reload failed ({e}); still running the previous config"),
    }
}

enum Signal {
    Stop,
    Reload,
}

struct Signals {
    term: tokio::signal::unix::Signal,
    int: tokio::signal::unix::Signal,
    hup: tokio::signal::unix::Signal,
}

impl Signals {
    fn install() -> Option<Self> {
        use tokio::signal::unix::{signal, SignalKind};
        Some(Self {
            term: signal(SignalKind::terminate()).ok()?,
            int: signal(SignalKind::interrupt()).ok()?,
            hup: signal(SignalKind::hangup()).ok()?,
        })
    }

    async fn next(&mut self) -> Signal {
        tokio::select! {
            _ = self.term.recv() => Signal::Stop,
            _ = self.int.recv() => Signal::Stop,
            _ = self.hup.recv() => Signal::Reload,
        }
    }
}

fn kv(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: k.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(v.into())),
        }),
        key_strindex: 0,
    }
}

/// `tributary send-test`: severities cycle DEBUG(5), INFO(9), ERROR(17). Prints the achieved rate.
pub async fn send_test(
    endpoint: String,
    count: usize,
    batch: usize,
    service: String,
    concurrency: usize,
    rate: usize,
) -> ExitCode {
    let workers = concurrency.max(1);
    let per_worker_rate = rate / workers;
    let start = std::time::Instant::now();
    let tasks: Vec<_> = (0..workers)
        .map(|w| {
            let share = count / workers + usize::from(w < count % workers);
            tokio::spawn(send_share(
                endpoint.clone(),
                share,
                batch.max(1),
                service.clone(),
                per_worker_rate,
            ))
        })
        .collect();
    let mut sent = 0usize;
    for t in tasks {
        match t.await {
            Ok(Ok(n)) => sent += n,
            Ok(Err(msg)) => {
                eprintln!("{msg}");
                return ExitCode::from(FAILED);
            }
            Err(e) => {
                eprintln!("sender task failed: {e}");
                return ExitCode::from(FAILED);
            }
        }
    }
    let secs = start.elapsed().as_secs_f64();
    println!(
        "sent {sent} events to {endpoint} in {secs:.2}s ({:.0} events/s)",
        sent as f64 / secs
    );
    ExitCode::SUCCESS
}

async fn send_share(
    endpoint: String,
    count: usize,
    batch: usize,
    service: String,
    rate: usize,
) -> Result<usize, String> {
    let begun = tokio::time::Instant::now();
    let mut client = LogsServiceClient::connect(endpoint.clone())
        .await
        .map_err(|e| format!("cannot connect to {endpoint}: {e}"))?;
    let mut sent = 0usize;
    while sent < count {
        let n = batch.min(count - sent);
        let log_records = (sent..sent + n)
            .map(|i| LogRecord {
                time_unix_nano: 1_700_000_000_000_000_000 + i as u64,
                severity_number: [5, 9, 17][i % 3],
                severity_text: ["DEBUG", "INFO", "ERROR"][i % 3].to_owned(),
                body: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(format!(
                        "test message {i} with a typical amount of text in the body"
                    ))),
                }),
                attributes: vec![
                    kv("seq", &i.to_string()),
                    kv("svc", "cart"),
                    kv("region", "eu-west-1"),
                ],
                ..Default::default()
            })
            .collect();
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv("service.name", &service)],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records,
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        // A full pipeline answers RESOURCE_EXHAUSTED; a well-behaved client retries.
        loop {
            match client.export(req.clone()).await {
                Ok(_) => break,
                Err(s) if s.code() == tonic::Code::ResourceExhausted => {
                    tokio::task::yield_now().await
                }
                Err(e) => return Err(format!("export failed after {sent} events: {e}")),
            }
        }
        sent += n;
        if rate > 0 {
            // Pace against the schedule, not the last send, so a slow export is made up for.
            tokio::time::sleep_until(begun + Duration::from_secs_f64(sent as f64 / rate as f64))
                .await;
        }
    }
    Ok(sent)
}

fn read_dead_letters(
    file: &PathBuf,
) -> Result<Vec<tributary_proto::event::v1::DeadLetterRecord>, ExitCode> {
    let text = std::fs::read_to_string(file).map_err(|e| {
        eprintln!("cannot read {}: {e}", file.display());
        ExitCode::from(INVALID)
    })?;
    tributary_runtime::dlq::read_records(&text).map_err(|e| {
        eprintln!("{}: {e}", file.display());
        ExitCode::from(INVALID)
    })
}

/// `tributary dlq summary`.
pub fn dlq_summary(file: PathBuf) -> ExitCode {
    let records = match read_dead_letters(&file) {
        Ok(r) => r,
        Err(code) => return code,
    };
    let s = tributary_runtime::dlq::summarize(&records);
    println!("{} dead-lettered events", s.events);
    for ((stage, reason), n) in &s.by_cause {
        println!("  {n:>8}  {stage}  {reason}");
    }
    if let Some((first, last)) = s.failed_between {
        println!("failed between unix time {first} and {last}");
    }
    ExitCode::SUCCESS
}

fn metric_events(batches: &[tributary_proto::event::v1::EventBatch]) -> usize {
    batches
        .iter()
        .map(|b| b.events.iter().filter(|e| e.metric.is_some()).count())
        .sum()
}

/// `tributary dlq replay`: stops at the first batch the receiver refuses and says how far it got,
/// so `--skip` can resume without sending anything twice.
pub async fn dlq_replay(file: PathBuf, endpoint: String, batch: usize, skip: usize) -> ExitCode {
    let records = match read_dead_letters(&file) {
        Ok(r) => r,
        Err(code) => return code,
    };
    let total = records.len();
    let batches =
        tributary_runtime::dlq::into_batches(records.into_iter().skip(skip).collect(), batch);
    // Replay speaks OTLP logs, which cannot carry metric events; refuse instead of sending
    // them as empty logs.
    let metrics = metric_events(&batches);
    if metrics > 0 {
        eprintln!("{metrics} dead-lettered events are metrics; replay carries logs only (use a file with logs, or re-ingest the metrics from their source)");
        return ExitCode::from(FAILED);
    }
    let mut client = match LogsServiceClient::connect(endpoint.clone()).await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("cannot connect to {endpoint}: {e}");
            return ExitCode::from(FAILED);
        }
    };
    let mut sent = skip;
    for b in batches {
        let n = b.events.len();
        if let Err(e) = client
            .export(tributary_runtime::adapters::otlp::batch_to_request(&b))
            .await
        {
            eprintln!("receiver refused a batch: {e}");
            eprintln!("replayed {sent} of {total} events; resume with --skip {sent}");
            return ExitCode::from(FAILED);
        }
        sent += n;
    }
    println!(
        "replayed {} of {total} events (skipped {skip})",
        sent - skip
    );
    ExitCode::SUCCESS
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// `30m`, `24h`, `7d` or plain seconds.
pub(crate) fn parse_ttl(text: &str) -> Option<u64> {
    let (digits, unit) = match text.char_indices().last()? {
        (i, c @ ('s' | 'm' | 'h' | 'd')) => (&text[..i], c),
        _ => (text, 's'),
    };
    let n: u64 = digits.parse().ok()?;
    let mult = match unit {
        'm' => 60,
        'h' => 3_600,
        'd' => 86_400,
        _ => 1,
    };
    n.checked_mul(mult)?.checked_mul(1000)
}

/// Where `tributary gateway-token` puts its tokens.
pub struct TokenFiles {
    /// One file (one node).
    pub out: Option<PathBuf>,
    /// A directory of `<node>.token` files.
    pub out_dir: Option<PathBuf>,
    /// A Kubernetes manifest of one Secret per node.
    pub secret_manifest: Option<PathBuf>,
}

/// Kubernetes object names: lowercase alphanumerics, `-` and `.`, starting and ending alphanumeric.
fn is_k8s_name(s: &str) -> bool {
    let ok = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    !s.is_empty()
        && s.len() <= 200
        && s.starts_with(ok)
        && s.ends_with(ok)
        && s.chars().all(|c| ok(c) || c == '-' || c == '.')
}

/// `tributary gateway-token`: one token on stdout, or files kept fresh until the process stops.
pub async fn gateway_token(
    key_file: PathBuf,
    tenant: String,
    node_ids: Vec<String>,
    ttl: String,
    files: TokenFiles,
    renew_every: Option<String>,
) -> ExitCode {
    let TokenFiles {
        out,
        out_dir,
        secret_manifest,
    } = files;
    if secret_manifest.is_some() && !node_ids.iter().all(|n| is_k8s_name(n)) {
        eprintln!("--secret-manifest needs node ids that are valid Kubernetes names");
        return ExitCode::from(INVALID);
    }
    let Some(ttl_ms) = parse_ttl(&ttl) else {
        eprintln!("--ttl must look like 30m or 1h");
        return ExitCode::from(INVALID);
    };
    let renew_ms = match renew_every.as_deref().map(parse_ttl) {
        None => None,
        Some(Some(ms)) => Some(ms),
        Some(None) => {
            eprintln!("--renew-every must look like 20m");
            return ExitCode::from(INVALID);
        }
    };
    let ttl = Duration::from_millis(ttl_ms);
    // (node, file) pairs; without a file the single token goes to stdout.
    let targets: Vec<(String, Option<PathBuf>)> = match (&out, &out_dir) {
        (Some(file), _) if node_ids.len() == 1 => {
            vec![(node_ids[0].clone(), Some(file.clone()))]
        }
        (Some(_), _) => {
            eprintln!("--out takes one --node-id; use --out-dir for several");
            return ExitCode::from(INVALID);
        }
        (None, Some(dir)) => node_ids
            .iter()
            .map(|n| (n.clone(), Some(dir.join(format!("{n}.token")))))
            .collect(),
        (None, None) if secret_manifest.is_some() => {
            node_ids.iter().map(|n| (n.clone(), None)).collect()
        }
        (None, None) if node_ids.len() == 1 => vec![(node_ids[0].clone(), None)],
        (None, None) => {
            eprintln!("several --node-id need --out-dir");
            return ExitCode::from(INVALID);
        }
    };
    let writes = out.is_some() || out_dir.is_some() || secret_manifest.is_some();
    loop {
        let mut manifest = String::new();
        for (node, file) in &targets {
            let token = match tributary_runtime::mint_gateway_token(
                &key_file,
                &tenant,
                node,
                ttl,
                std::time::SystemTime::now(),
            ) {
                Ok(t) => t,
                Err(e) => {
                    eprintln!("cannot make the token for {node}: {e}");
                    return ExitCode::from(INVALID);
                }
            };
            if secret_manifest.is_some() {
                manifest.push_str(&format!(
                    "---\napiVersion: v1\nkind: Secret\nmetadata:\n  name: gateway-token-{node}\ntype: Opaque\nstringData:\n  token: {token}\n"
                ));
            }
            match file {
                None if secret_manifest.is_some() => {}
                None => println!("{token}"),
                Some(path) => {
                    if let Err(e) = tributary_runtime::write_gateway_token(path, &token) {
                        eprintln!("cannot write the token: {e}");
                        return ExitCode::from(INVALID);
                    }
                    tracing::info!(file = %path.display(), "gateway token written");
                }
            }
        }
        if let Some(path) = &secret_manifest {
            if let Err(e) = tributary_runtime::write_gateway_token(path, &manifest) {
                eprintln!("cannot write the manifest: {e}");
                return ExitCode::from(INVALID);
            }
        }
        let Some(every) = renew_ms.filter(|_| writes) else {
            return ExitCode::SUCCESS;
        };
        tokio::select! {
            () = tokio::time::sleep(Duration::from_millis(every)) => {}
            _ = tokio::signal::ctrl_c() => return ExitCode::SUCCESS,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{metric_events, parse_ttl};
    use tributary_proto::event::v1::{metric::Kind, Event, EventBatch, Metric};

    #[test]
    fn a_dead_lettered_metric_survives_the_file_and_is_counted_for_replay() {
        let metric = Event {
            metric: Some(Metric {
                name: "jobs_total".into(),
                unit: "1".into(),
                kind: Kind::KindCounter as i32,
                value: 7.0,
            }),
            ..Default::default()
        };
        let batch = EventBatch {
            source: "scr".into(),
            events: vec![metric, Event::default()],
            ..Default::default()
        };
        let bytes = tributary_runtime::dlq::encode_batch(
            "sink:x",
            1,
            "permanent",
            &batch,
            std::time::SystemTime::UNIX_EPOCH,
        )
        .unwrap();
        let records =
            tributary_runtime::dlq::read_records(std::str::from_utf8(&bytes).unwrap()).unwrap();
        let batches = tributary_runtime::dlq::into_batches(records, 10);
        assert_eq!(metric_events(&batches), 1);
        let m = batches[0]
            .events
            .iter()
            .find_map(|e| e.metric.clone())
            .unwrap();
        assert_eq!((m.name.as_str(), m.value), ("jobs_total", 7.0));
    }

    #[test]
    fn ttl_accepts_units_and_rejects_nonsense() {
        assert_eq!(parse_ttl("30m"), Some(1_800_000));
        assert_eq!(parse_ttl("24h"), Some(86_400_000));
        assert_eq!(parse_ttl("7d"), Some(604_800_000));
        assert_eq!(parse_ttl("90"), Some(90_000));
        assert_eq!(parse_ttl("h"), None);
        assert_eq!(parse_ttl("1x"), None);
        assert_eq!(parse_ttl(""), None);
    }
}
