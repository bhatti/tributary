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

const INVALID: u8 = 2;
const FAILED: u8 = 1;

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

fn pairs(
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

fn read_all<T>(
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
const TENANT_ROOT: &str = "tenants/tributary";

/// The PlexSpaces tenant of the same deployment, as it appears in a token.
const TENANT_ID: &str = "tributary";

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
    match node.shutdown(drain).await {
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

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// `30m`, `24h`, `7d` or plain seconds.
fn parse_ttl(text: &str) -> Option<u64> {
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

/// A connection to the admin API (TLS when the URL is https).
async fn api_channel(api: &Api) -> Result<tonic::transport::Channel, ExitCode> {
    let invalid = |e: String| {
        eprintln!("--admin '{}': {e}", api.admin);
        ExitCode::from(INVALID)
    };
    let mut endpoint = tonic::transport::Endpoint::from_shared(api.admin.clone())
        .map_err(|e| invalid(e.to_string()))?;
    if api.admin.starts_with("https://") {
        let mut tls = tonic::transport::ClientTlsConfig::new().with_enabled_roots();
        if let Some(ca) = &api.admin_ca {
            let pem = std::fs::read(ca).map_err(|e| invalid(format!("{}: {e}", ca.display())))?;
            tls = tls.ca_certificate(tonic::transport::Certificate::from_pem(pem));
        }
        endpoint = endpoint
            .tls_config(tls)
            .map_err(|e| invalid(e.to_string()))?;
    }
    endpoint.connect().await.map_err(|e| {
        eprintln!("cannot reach the admin API at {}: {e}", api.admin);
        ExitCode::from(FAILED)
    })
}

fn with_token<T>(token: &str, message: T) -> Result<tonic::Request<T>, ExitCode> {
    let mut request = tonic::Request::new(message);
    let value = format!("Bearer {token}").parse().map_err(|_| {
        eprintln!("the token contains characters that cannot be sent");
        ExitCode::from(INVALID)
    })?;
    request.metadata_mut().insert("authorization", value);
    Ok(request)
}

/// Prints an API failure the way an operator needs it and picks the exit code.
fn api_failure(what: &str, status: &tonic::Status) -> ExitCode {
    eprintln!("{what}: {}: {}", status.code(), status.message());
    match status.code() {
        tonic::Code::InvalidArgument | tonic::Code::NotFound | tonic::Code::AlreadyExists => {
            ExitCode::from(INVALID)
        }
        tonic::Code::Ok
        | tonic::Code::Cancelled
        | tonic::Code::Unknown
        | tonic::Code::DeadlineExceeded
        | tonic::Code::PermissionDenied
        | tonic::Code::ResourceExhausted
        | tonic::Code::FailedPrecondition
        | tonic::Code::Aborted
        | tonic::Code::OutOfRange
        | tonic::Code::Unimplemented
        | tonic::Code::Internal
        | tonic::Code::Unavailable
        | tonic::Code::DataLoss
        | tonic::Code::Unauthenticated => ExitCode::from(FAILED),
    }
}

/// `tributary fleet token-create`: prints the token once.
pub async fn fleet_token_create(
    api: Api,
    labels: Vec<String>,
    ttl: String,
    max_uses: u32,
) -> ExitCode {
    let labels = match pairs(&labels, "label") {
        Ok(l) => l,
        Err(c) => return c,
    };
    let Some(ttl_ms) = parse_ttl(&ttl) else {
        eprintln!("--ttl '{ttl}' must look like 30m, 24h or 7d");
        return ExitCode::from(INVALID);
    };
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::enrollment_token_service_client::EnrollmentTokenServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::CreateEnrollmentTokenRequest {
            parent: TENANT_ROOT.to_owned(),
            labels: labels.into_iter().collect(),
            ttl: Some(prost_types::Duration {
                seconds: (ttl_ms / 1000) as i64,
                nanos: 0,
            }),
            max_uses,
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.create_enrollment_token(request).await {
        Ok(r) => {
            println!("{}", r.into_inner().token);
            ExitCode::SUCCESS
        }
        Err(s) => api_failure("cannot create the token", &s),
    }
}

/// `tributary fleet nodes`.
pub async fn fleet_nodes(api: Api) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::node_service_client::NodeServiceClient::new(channel);
    let mut page_token = String::new();
    loop {
        let request = match with_token(
            &api.token,
            tributary_proto::fleet::v1::ListNodesRequest {
                parent: TENANT_ROOT.to_owned(),
                page_size: 1000,
                page_token: page_token.clone(),
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let page = match client.list_nodes(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot list nodes", &s),
        };
        for n in page.nodes {
            let labels: Vec<String> = n.labels.iter().map(|(k, v)| format!("{k}={v}")).collect();
            let id = n.name.rsplit('/').next().unwrap_or_default();
            println!(
                "node={id} revoked={} labels={}",
                n.revoked,
                labels.join(",")
            );
        }
        if page.next_page_token.is_empty() {
            return ExitCode::SUCCESS;
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet operate restart|drain|diagnostics`.
/// Retry and idempotency options of `fleet operate`.
pub struct Tries {
    /// Tries per node (0 = the server default).
    pub max_attempts: u32,
    /// Idempotency key (a ULID).
    pub request_id: Option<String>,
}

pub async fn fleet_operate(
    api: Api,
    action: String,
    labels: Vec<String>,
    max_concurrent: u32,
    drain_timeout: String,
    retention: String,
    tries: Tries,
) -> ExitCode {
    use tributary_proto::fleet::v1::job::Spec;
    use tributary_proto::fleet::v1::{
        CollectDiagnosticsSpec, DrainSpec, Job, NodeSelector, RestartSpec,
    };
    let labels = match pairs(&labels, "label") {
        Ok(l) => l,
        Err(c) => return c,
    };
    let Some(drain_ms) = parse_ttl(&drain_timeout) else {
        eprintln!("--drain-timeout must look like 30s or 5m");
        return ExitCode::from(INVALID);
    };
    let spec = match action.as_str() {
        "restart" => Spec::Restart(RestartSpec {}),
        "drain" => Spec::Drain(DrainSpec {
            timeout: Some(prost_types::Duration {
                seconds: (drain_ms / 1000) as i64,
                nanos: 0,
            }),
        }),
        "diagnostics" => Spec::CollectDiagnostics(CollectDiagnosticsSpec {}),
        "preview" => Spec::PreviewFleet(tributary_proto::fleet::v1::PreviewFleetSpec {}),
        "prune" => {
            let Some(keep_ms) = parse_ttl(&retention) else {
                eprintln!("--retention must look like 7d or 36h");
                return ExitCode::from(INVALID);
            };
            Spec::PruneJobs(tributary_proto::fleet::v1::PruneJobsSpec {
                retention: Some(prost_types::Duration {
                    seconds: (keep_ms / 1000) as i64,
                    nanos: 0,
                }),
            })
        }
        _ => {
            eprintln!("the action must be restart, drain, diagnostics, preview or prune");
            return ExitCode::from(INVALID);
        }
    };
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::CreateJobRequest {
            parent: TENANT_ROOT.to_owned(),
            request_id: tries.request_id.unwrap_or_default(),
            job: Some(Job {
                max_attempts: tries.max_attempts,
                spec: Some(spec),
                selector: Some(NodeSelector {
                    match_labels: labels.into_iter().collect(),
                    requirements: vec![],
                }),
                max_concurrent,
                ..Default::default()
            }),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.create_job(request).await {
        Ok(r) => {
            println!("{}", r.into_inner().name);
            ExitCode::SUCCESS
        }
        Err(s) => api_failure("cannot create the job", &s),
    }
}

/// `tributary fleet job-cancel ID`.
pub async fn fleet_job_cancel(api: Api, id: String) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::CancelJobRequest {
            name: format!("{TENANT_ROOT}/jobs/{id}"),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.cancel_job(request).await {
        Ok(r) => {
            println!("{}", r.into_inner().name);
            ExitCode::SUCCESS
        }
        Err(s) => api_failure("cannot cancel the job", &s),
    }
}

/// `tributary fleet job-retry ID`.
pub async fn fleet_job_retry(api: Api, id: String) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::RetryJobRequest {
            name: format!("{TENANT_ROOT}/jobs/{id}"),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.retry_job(request).await {
        Ok(r) => {
            println!("{}", r.into_inner().name);
            ExitCode::SUCCESS
        }
        Err(s) => api_failure("cannot retry the job", &s),
    }
}

/// `tributary fleet job-results ID`: what each node reported, with the output text.
pub async fn fleet_job_results(api: Api, id: String) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let mut page_token = String::new();
    loop {
        let request = match with_token(
            &api.token,
            tributary_proto::fleet::v1::ListJobResultsRequest {
                parent: format!("{TENANT_ROOT}/jobs/{id}"),
                page_size: 1000,
                page_token: page_token.clone(),
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let page = match client.list_job_results(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot list the job results", &s),
        };
        for r in page.results {
            println!(
                "node={} succeeded={} detail={:?} output_bytes={}",
                r.node_id,
                r.succeeded,
                r.detail,
                r.output.len()
            );
            if !r.output.is_empty() {
                println!("{}", String::from_utf8_lossy(&r.output));
            }
        }
        if page.next_page_token.is_empty() {
            return ExitCode::SUCCESS;
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet job-wait`: polls `google.longrunning.Operations/GetOperation` until the job is
/// done or `timeout` passes.
pub async fn fleet_job_wait(api: Api, id: String, timeout: String) -> ExitCode {
    use tributary_proto::google::longrunning::{
        operation::Result as Outcome, operations_client::OperationsClient, GetOperationRequest,
    };
    let Some(timeout_ms) = parse_ttl(&timeout) else {
        eprintln!("--timeout must look like 30s or 5m");
        return ExitCode::from(INVALID);
    };
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = OperationsClient::new(channel);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        let request = match with_token(
            &api.token,
            GetOperationRequest {
                name: format!("{TENANT_ROOT}/jobs/{id}"),
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let op = match client.get_operation(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot read the operation", &s),
        };
        match op.result {
            Some(Outcome::Response(_)) => {
                println!("done {}", op.name);
                return ExitCode::SUCCESS;
            }
            Some(Outcome::Error(e)) => {
                eprintln!("failed {}: {} (code {})", op.name, e.message, e.code);
                return ExitCode::from(FAILED);
            }
            None => {}
        }
        if tokio::time::Instant::now() >= deadline {
            eprintln!("timed out waiting for {}", op.name);
            return ExitCode::from(FAILED);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// `tributary fleet jobs`.
pub async fn fleet_jobs(api: Api) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let mut page_token = String::new();
    loop {
        let request = match with_token(
            &api.token,
            tributary_proto::fleet::v1::ListJobsRequest {
                parent: TENANT_ROOT.to_owned(),
                page_size: 1000,
                page_token: page_token.clone(),
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let page = match client.list_jobs(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot list jobs", &s),
        };
        for o in page.jobs {
            let kind = o
                .spec
                .as_ref()
                .map_or("unknown", tributary_controlplane::jobs::kind_label);
            let state = tributary_proto::fleet::v1::JobState::try_from(o.state)
                .map_or("unknown".to_owned(), |k| format!("{k:?}"));
            println!(
                "job={} kind={kind} state={state} pending={} granted={} completed={} failed={}",
                o.name.rsplit('/').next().unwrap_or_default(),
                o.pending,
                o.granted,
                o.completed,
                o.failed
            );
        }
        if page.next_page_token.is_empty() {
            return ExitCode::SUCCESS;
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet audit`.
pub async fn fleet_audit(api: Api) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::audit_service_client::AuditServiceClient::new(channel);
    let mut page_token = String::new();
    loop {
        let request = match with_token(
            &api.token,
            tributary_proto::fleet::v1::ListAuditEntriesRequest {
                parent: TENANT_ROOT.to_owned(),
                page_size: 1000,
                page_token: page_token.clone(),
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let page = match client.list_audit_entries(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot list the audit trail", &s),
        };
        for e in page.entries {
            let at = e.time.map_or(0, |t| t.seconds);
            println!(
                "time={at} caller={} method={} resource={}",
                e.caller, e.method, e.resource
            );
        }
        if page.next_page_token.is_empty() {
            return ExitCode::SUCCESS;
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet revoke NODE`.
pub async fn fleet_revoke(api: Api, node_id: String) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::node_service_client::NodeServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::RevokeNodeRequest {
            name: format!("{TENANT_ROOT}/nodes/{node_id}"),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.revoke_node(request).await {
        Ok(_) => {
            println!("revoked {node_id}");
            ExitCode::SUCCESS
        }
        Err(s) => api_failure(&format!("cannot revoke '{node_id}'"), &s),
    }
}

/// `tributary fleet token-sign`: signs a role token with the node's JWT key file (bootstrap: it
/// proves the caller holds the node's key, so it needs no identity provider).
pub fn fleet_token_sign(key_file: PathBuf, role: String, subject: String, ttl: String) -> ExitCode {
    use plexspaces_grpc_middleware::jwt::{sign_jwt_with_keypair, JwtClaims};
    if !["viewer", "operator", "admin"].contains(&role.as_str()) {
        eprintln!("--role must be viewer, operator or admin");
        return ExitCode::from(INVALID);
    }
    let Some(ttl_secs) = parse_ttl(&ttl) else {
        eprintln!("--ttl '{ttl}' must look like 24h or 30d");
        return ExitCode::from(INVALID);
    };
    let key = match plexspaces_grpc_middleware::JwtKeyPair::load_or_generate(&key_file) {
        Ok(k) => k,
        Err(e) => {
            eprintln!("cannot read {}: {e}", key_file.display());
            return ExitCode::from(FAILED);
        }
    };
    let now = (now_ms() / 1000) as i64;
    let claims = JwtClaims {
        sub: subject,
        iat: now,
        exp: now + ttl_secs as i64,
        iss: "plexspaces".into(),
        tenant_id: TENANT_ID.into(),
        is_admin: role == "admin",
        roles: vec![role],
        namespaces: vec!["*".into()],
        ..Default::default()
    };
    match sign_jwt_with_keypair(&key, &claims) {
        Ok(token) => {
            println!("{token}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("cannot sign the token: {e}");
            ExitCode::from(FAILED)
        }
    }
}

/// `tributary fleet software-keygen`: writes the private key (0600) and prints the public key.
pub fn fleet_software_keygen(out: PathBuf) -> ExitCode {
    let (private, public) = match tributary_runtime::generate_signing_key() {
        Ok(k) => k,
        Err(e) => {
            eprintln!("cannot create a key: {e}");
            return ExitCode::from(FAILED);
        }
    };
    if let Err(e) = write_private(&out, &private) {
        eprintln!("cannot write {}: {e}", out.display());
        return ExitCode::from(FAILED);
    }
    println!("{}", tributary_runtime::to_hex(&public));
    ExitCode::SUCCESS
}

/// Creates the file with mode 0600 and refuses to overwrite an existing key.
fn write_private(path: &PathBuf, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)?.write_all(bytes)
}

/// `tributary fleet software-register`.
pub async fn fleet_software_register(
    api: Api,
    version: String,
    artifact: PathBuf,
    uri: String,
    key: PathBuf,
    health_deadline: String,
) -> ExitCode {
    let Some(deadline_ms) = parse_ttl(&health_deadline) else {
        eprintln!("--health-deadline must look like 90s, 5m or 1h");
        return ExitCode::from(INVALID);
    };
    let signed = std::fs::read(&key)
        .map_err(|e| format!("cannot read {}: {e}", key.display()))
        .and_then(|pkcs8| {
            let sha = tributary_runtime::digest_file(&artifact)
                .map_err(|e| format!("cannot read {}: {e}", artifact.display()))?;
            let signature =
                tributary_runtime::sign_digest(&pkcs8, &sha).map_err(|e| e.to_string())?;
            Ok((sha, signature))
        });
    let (sha256, signature) = match signed {
        Ok(v) => v,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(INVALID);
        }
    };
    // The signature is made here, with the private key, so the control plane never holds it.
    let release = tributary_proto::fleet::v1::SoftwareRelease {
        artifact_uri: uri,
        sha256: sha256.clone(),
        signature: signature.into(),
        health_deadline: Some(prost_types::Duration {
            seconds: (deadline_ms / 1000) as i64,
            nanos: 0,
        }),
        ..Default::default()
    };
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::software_release_service_client::SoftwareReleaseServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::CreateSoftwareReleaseRequest {
            parent: TENANT_ROOT.to_owned(),
            software_release_id: version.clone(),
            software_release: Some(release),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.create_software_release(request).await {
        Ok(_) => {
            println!("software {version} sha256={sha256}");
            ExitCode::SUCCESS
        }
        Err(s) => api_failure(&format!("cannot register '{version}'"), &s),
    }
}

/// `tributary fleet apply`: creates or updates fragments and groups through the admin API. A
/// fragment file is a new immutable version; a group file is the new content of that group.
pub async fn fleet_apply(api: Api, groups: Vec<PathBuf>, fragments: Vec<PathBuf>) -> ExitCode {
    match apply(&api, &groups, &fragments).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => code,
    }
}

async fn apply(api: &Api, groups: &[PathBuf], fragments: &[PathBuf]) -> Result<(), ExitCode> {
    use tributary_proto::fleet::v1::config_fragment_service_client::ConfigFragmentServiceClient;
    use tributary_proto::fleet::v1::group_service_client::GroupServiceClient;
    use tributary_proto::fleet::v1::{
        CreateConfigFragmentRequest, CreateConfigFragmentVersionRequest, CreateGroupRequest,
        GetGroupRequest, UpdateGroupRequest,
    };
    let channel = api_channel(api).await?;
    let mut fragment_client = ConfigFragmentServiceClient::new(channel.clone());
    let mut group_client = GroupServiceClient::new(channel);
    let read = |f: &PathBuf| {
        std::fs::read_to_string(f).map_err(|e| {
            eprintln!("{}: {e}", f.display());
            ExitCode::from(INVALID)
        })
    };
    for f in fragments {
        let version = tributary_config::load_fragment_version(&read(f)?).map_err(|e| {
            eprintln!("{}: {e}", f.display());
            ExitCode::from(INVALID)
        })?;
        let Some((parent, _)) = version.name.split_once("/versions/") else {
            eprintln!(
                "{}: the version name must be <fragment>/versions/<ULID>",
                f.display()
            );
            return Err(ExitCode::from(INVALID));
        };
        let parent = parent.to_owned();
        let created = fragment_client
            .create_config_fragment(with_token(
                &api.token,
                CreateConfigFragmentRequest {
                    parent: TENANT_ROOT.to_owned(),
                    config_fragment_id: parent.rsplit('/').next().unwrap_or_default().to_owned(),
                    config_fragment: Some(Default::default()),
                    request_id: String::new(),
                },
            )?)
            .await;
        // The container exists after the first version; only a real failure stops the apply.
        if let Err(s) = created {
            if s.code() != tonic::Code::AlreadyExists {
                return Err(api_failure(&format!("{}", f.display()), &s));
            }
        }
        fragment_client
            .create_config_fragment_version(with_token(
                &api.token,
                CreateConfigFragmentVersionRequest {
                    parent,
                    fragment_version: Some(version.clone()),
                    request_id: String::new(),
                },
            )?)
            .await
            .map_err(|s| api_failure(&format!("{}", f.display()), &s))?;
        println!("fragment version {}", version.name);
    }
    for f in groups {
        let mut group = tributary_config::load_group(&read(f)?).map_err(|e| {
            eprintln!("{}: {e}", f.display());
            ExitCode::from(INVALID)
        })?;
        if group.name.is_empty() {
            eprintln!("{}: a group file needs a name", f.display());
            return Err(ExitCode::from(INVALID));
        }
        let id = group.name.rsplit('/').next().unwrap_or_default().to_owned();
        group.name = format!("{TENANT_ROOT}/groups/{id}");
        let exists = group_client
            .get_group(with_token(
                &api.token,
                GetGroupRequest {
                    name: group.name.clone(),
                },
            )?)
            .await;
        let result = match exists {
            Ok(_) => {
                group_client
                    .update_group(with_token(
                        &api.token,
                        UpdateGroupRequest {
                            group: Some(group.clone()),
                            update_mask: None,
                            request_id: String::new(),
                        },
                    )?)
                    .await
            }
            Err(s) if s.code() == tonic::Code::NotFound => {
                group_client
                    .create_group(with_token(
                        &api.token,
                        CreateGroupRequest {
                            parent: TENANT_ROOT.to_owned(),
                            group_id: id,
                            group: Some(group.clone()),
                            request_id: String::new(),
                        },
                    )?)
                    .await
            }
            Err(s) => return Err(api_failure(&format!("{}", f.display()), &s)),
        };
        result.map_err(|s| api_failure(&format!("{}", f.display()), &s))?;
        println!("group {}", group.name);
    }
    Ok(())
}

fn state_name(state: i32) -> String {
    tributary_proto::fleet::v1::ReleaseState::try_from(state)
        .map(|s| {
            s.as_str_name()
                .trim_start_matches("RELEASE_STATE_")
                .to_lowercase()
        })
        .unwrap_or_else(|_| "unknown".to_owned())
}

/// `tributary fleet status`: each group's current release, its state and node counts.
pub async fn fleet_status(api: Api) -> ExitCode {
    match status(&api).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => code,
    }
}

async fn status(api: &Api) -> Result<(), ExitCode> {
    use tributary_proto::fleet::v1::group_service_client::GroupServiceClient;
    use tributary_proto::fleet::v1::{GetReleaseRequest, ListGroupsRequest};
    let mut client = GroupServiceClient::new(api_channel(api).await?);
    let mut page_token = String::new();
    loop {
        let page = client
            .list_groups(with_token(
                &api.token,
                ListGroupsRequest {
                    parent: TENANT_ROOT.to_owned(),
                    page_size: 1000,
                    page_token: page_token.clone(),
                },
            )?)
            .await
            .map_err(|s| api_failure("cannot list groups", &s))?
            .into_inner();
        for g in page.groups {
            let id = g.name.rsplit('/').next().unwrap_or_default();
            let release = if g.current_release.is_empty() {
                None
            } else {
                Some(
                    client
                        .get_release(with_token(
                            &api.token,
                            GetReleaseRequest {
                                name: g.current_release.clone(),
                            },
                        )?)
                        .await
                        .map_err(|s| api_failure("cannot read the release", &s))?
                        .into_inner(),
                )
            };
            let c = g.convergence.unwrap_or_default();
            println!(
                "group={id} release={} state={} members={} on_desired={} failed={} pending={}",
                g.current_release.rsplit('/').next().unwrap_or("none"),
                release.map_or_else(|| "none".to_owned(), |r| state_name(r.state)),
                c.members,
                c.on_desired,
                c.failed,
                c.pending,
            );
        }
        if page.next_page_token.is_empty() {
            return Ok(());
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet release pause|resume|rollback`: acts on the group's current release.
pub async fn fleet_release(api: Api, action: String, group: String, reason: String) -> ExitCode {
    match release_action(&api, &action, &group, reason).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => code,
    }
}

async fn release_action(
    api: &Api,
    action: &str,
    group: &str,
    reason: String,
) -> Result<(), ExitCode> {
    use tributary_proto::fleet::v1::group_service_client::GroupServiceClient;
    use tributary_proto::fleet::v1::{GetGroupRequest, ReleaseActionRequest};
    if !["pause", "resume", "rollback"].contains(&action) {
        eprintln!("the action must be pause, resume or rollback");
        return Err(ExitCode::from(INVALID));
    }
    let mut client = GroupServiceClient::new(api_channel(api).await?);
    let current = client
        .get_group(with_token(
            &api.token,
            GetGroupRequest {
                name: format!("{TENANT_ROOT}/groups/{group}"),
            },
        )?)
        .await
        .map_err(|s| api_failure("cannot read the group", &s))?
        .into_inner()
        .current_release;
    let request = with_token(
        &api.token,
        ReleaseActionRequest {
            name: current,
            reason,
        },
    )?;
    let released = match action {
        "pause" => client.pause_release(request).await,
        "resume" => client.resume_release(request).await,
        _ => client.rollback_release(request).await,
    }
    .map_err(|s| api_failure(&format!("cannot {action} the release"), &s))?
    .into_inner();
    println!(
        "release {} state={}",
        released.name,
        state_name(released.state)
    );
    Ok(())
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
