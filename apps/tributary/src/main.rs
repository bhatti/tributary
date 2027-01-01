// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! The single `tributary` binary. This file is the composition root: it parses the command
//! line, loads and validates the config, and starts the runtime. It is the only place that
//! decides what a node does from its capabilities.
//!
//! # Commands
//! - `tributary run --config FILE`: run a node until SIGINT/SIGTERM, then drain and exit.
//! - `tributary validate --config FILE`: check a config; exit 0 if valid, 2 if not.
//! - `tributary dlq summary|replay FILE`: inspect or resend dead-lettered events.
//! - `tributary send-test --endpoint URL`: send synthetic OTLP logs (a tiny load generator).
//! - `tributary top --endpoint HOST:PORT`: per-stage rates, latency, saturation and the bottleneck.

mod adapters;
mod api_tokens;
mod commands;
mod fleet_cli;
mod top;
mod usage;
use adapters::supervise;
use commands::Api;

// The data path allocates many small short-lived objects; jemalloc is measurably faster and
// leaner than the system allocator for that (internal benchmarks).
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(name = "tributary", version, about = "Telemetry pipeline node")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a node until SIGINT or SIGTERM, then drain in-flight events and exit.
    Run {
        /// Path to the YAML config.
        #[arg(long)]
        config: PathBuf,
        /// Seconds to wait for in-flight events on shutdown.
        #[arg(long, default_value_t = 30)]
        drain_timeout: u64,
        /// PlexSpaces release file for this host: node id, listen address, database, auth and
        /// keys, shutdown. Without it the node runs embedded (in-memory, no auth, loopback).
        #[arg(long)]
        release_config: Option<PathBuf>,
        /// Fleet agent: node id of the control-plane node to sync config from. It must be listed
        /// in `cluster.peers` of the config. Requires `--state-dir` and `--release-config`.
        #[arg(long, requires = "state_dir")]
        leader: Option<String>,
        /// Directory where an agent keeps the last applied config; on start it runs that config
        /// (when intact) instead of `--config`, so a dead leader never stops the node.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Control-plane node: directory or URL (file://, s3://, gs://, az://) holding groups,
        /// config fragments and rollout state. The config must have the control capability.
        #[arg(long)]
        control_store: Option<String>,
        /// Enrollment token from `fleet token-create`; needed only the first time. The node then
        /// keeps the secret it receives in `--state-dir`. Prefer the environment variable:
        /// arguments show up in process listings.
        #[arg(long, env = "TRIBUTARY_ENROLL_TOKEN", hide_env_values = true)]
        enroll_token: Option<String>,
        /// Public key (64 hex characters, from `fleet software-keygen`) that software releases
        /// must be signed with. Without it this node refuses software updates.
        #[arg(long)]
        software_key: Option<String>,
    },
    /// Run the node under a supervisor: start it, start it again when it exits with 75, and go
    /// back to the previous software version when a new one crashes before it confirms. Put this
    /// (not the node) under systemd or your init system.
    Supervise {
        /// The node's `--state-dir` (where `software/current` lives).
        #[arg(long)]
        state_dir: PathBuf,
        /// The arguments of the node, for example `run --config node.yaml ...`.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        args: Vec<String>,
    },
    /// Manage fleet state in the control-plane store.
    Fleet {
        #[command(subcommand)]
        action: FleetCommand,
    },
    /// Sign a short-lived token a thin worker presents to its leader (needs the cluster key).
    GatewayToken {
        /// The cluster ES256 key (PEM); defaults to `PLEXSPACES_JWT_PRIVATE_KEY_FILE`.
        #[arg(long, env = "PLEXSPACES_JWT_PRIVATE_KEY_FILE")]
        key_file: PathBuf,
        /// Tenant the worker runs in.
        #[arg(long, default_value = "tributary")]
        tenant: String,
        /// The worker's node id.
        #[arg(long, env = "PLEXSPACES_NODE_ID", required = true)]
        node_id: Vec<String>,
        /// Token lifetime, such as 1h (at most 24h).
        #[arg(long, default_value = "1h")]
        ttl: String,
        /// Write the token to this file (atomically, mode 0600) instead of printing it.
        #[arg(long, conflicts_with = "out_dir")]
        out: Option<PathBuf>,
        /// Write one `<node-id>.token` file per node into this directory (several `--node-id`).
        #[arg(long)]
        out_dir: Option<PathBuf>,
        /// Also write a Kubernetes manifest of one Secret `gateway-token-<node-id>` (key `token`)
        /// per node, for `kubectl apply -f`; node ids must be valid Kubernetes names.
        #[arg(long)]
        secret_manifest: Option<PathBuf>,
        /// With `--out`, `--out-dir` or `--secret-manifest`, write a fresh token this often until stopped, such as 20m.
        #[arg(long)]
        renew_every: Option<String>,
    },
    /// Validate a config file and exit (0 valid, 2 invalid).
    Validate {
        /// Path to the YAML config.
        #[arg(long)]
        config: PathBuf,
    },
    /// Show the config a node would get from groups and config fragments (dry run, offline).
    Preview {
        /// Group file (YAML or JSON of a fleet `Group`); repeat for several groups.
        #[arg(long = "group", required = true)]
        groups: Vec<PathBuf>,
        /// Config fragment version file; repeat. A group pins one by its `name`.
        #[arg(long = "fragment", required = true)]
        fragments: Vec<PathBuf>,
        /// Node label `key=value` (assigned by the control plane); repeatable.
        #[arg(long = "label")]
        labels: Vec<String>,
        /// Node fact `key=value` (self-reported); repeatable.
        #[arg(long = "fact")]
        facts: Vec<String>,
        /// Node capability: data, control or relay; repeatable.
        #[arg(long = "capability", default_values_t = ["data".to_string()])]
        capabilities: Vec<String>,
    },
    /// Report the usage nodes counted (events and bytes in and out), from the control plane.
    Usage {
        #[command(subcommand)]
        action: UsageAction,
    },
    /// Inspect and replay a sink's dead-letter file.
    Dlq {
        #[command(subcommand)]
        action: DlqAction,
    },
    /// Per-stage events/s, MiB/s, errors, drops, queue, latency and saturation of a node, with
    /// the bottleneck marked; for a leader also its heartbeat rate, latency and shed counts.
    /// Reads the node's `/metrics` (or a Prometheus server) twice, `--interval` apart.
    Top {
        /// The node's metrics address, `host:port` of `telemetry.metricsListen` (or a URL).
        #[arg(
            long,
            conflicts_with = "prometheus",
            required_unless_present = "prometheus"
        )]
        endpoint: Option<String>,
        /// A Prometheus server URL that scrapes the node, for example http://127.0.0.1:9090
        #[arg(long)]
        prometheus: Option<String>,
        /// Seconds between the two samples the rates are computed from.
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=3600))]
        interval: u64,
        /// Print again every N seconds until interrupted (the rates then span N seconds).
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..=3600))]
        watch: Option<u64>,
    },
    /// Send synthetic OTLP logs to a receiver.
    SendTest {
        /// Receiver URL, for example http://127.0.0.1:4317
        #[arg(long)]
        endpoint: String,
        /// Number of log events.
        #[arg(long, default_value_t = 1000)]
        count: usize,
        /// Events per export request.
        #[arg(long, default_value_t = 100)]
        batch: usize,
        /// Value of the service.name resource attribute.
        #[arg(long, default_value = "send-test")]
        service: String,
        /// Parallel connections, each sending count/concurrency events.
        #[arg(long, default_value_t = 1)]
        concurrency: usize,
        /// Total events per second across all connections; 0 sends as fast as the receiver accepts.
        #[arg(long, default_value_t = 0)]
        rate: usize,
    },
}

#[derive(Subcommand)]
enum UsageAction {
    /// Events and bytes received by sources, delivered by sinks, dropped and dead-lettered, summed
    /// per time window as the nodes measured them (a node that was offline shows up in the right
    /// minute).
    Report {
        #[command(flatten)]
        api: commands::Api,
        /// Tenant name.
        #[arg(long, default_value = "tributary")]
        tenant: String,
        /// Start of the range: RFC 3339, `now`, or `now-30m` / `now-2h` / `now-7d`.
        #[arg(long, default_value = "now-1h")]
        from: String,
        /// End of the range (at most 32 days after --from).
        #[arg(long, default_value = "now")]
        to: String,
        /// Columns to group by, comma separated: group, node, stage, kind, reason, window, hour, day.
        #[arg(long, value_delimiter = ',', default_value = "stage,kind")]
        group_by: Vec<String>,
        /// Keep matching windows: `stage = "source:web" AND kind = DROPPED` (fields group, node,
        /// stage, kind, reason).
        #[arg(long, default_value = "")]
        filter: String,
        /// Newest rows first.
        #[arg(long)]
        desc: bool,
    },
}

#[derive(Subcommand)]
enum DlqAction {
    /// Count dead-lettered events by sink and reason.
    Summary {
        /// The dead-letter file (`deadLetterPath` of the sink).
        file: PathBuf,
    },
    /// Send the dead-lettered events to an OTLP receiver again, in order.
    Replay {
        /// The dead-letter file.
        file: PathBuf,
        /// Receiver URL, for example http://127.0.0.1:4317
        #[arg(long)]
        endpoint: String,
        /// Events per export request.
        #[arg(long, default_value_t = 500)]
        batch: usize,
        /// Skip this many events first (to resume after a failed replay).
        #[arg(long, default_value_t = 0)]
        skip: usize,
    },
}

#[derive(Subcommand)]
enum FleetCommand {
    /// Validate groups and config fragment versions and send them to the control plane (operator
    /// role). Versions are immutable; a group file is the new content of that group.
    Apply {
        #[command(flatten)]
        api: Api,
        /// Group file (YAML or JSON of a fleet `Group`); repeatable.
        #[arg(long = "group")]
        groups: Vec<PathBuf>,
        /// Config fragment version file; repeatable.
        #[arg(long = "fragment")]
        fragments: Vec<PathBuf>,
    },
    /// Create a one-time enrollment token; the node that redeems it gets these labels.
    TokenCreate {
        #[command(flatten)]
        api: Api,
        /// Label `key=value` the enrolled node receives; repeatable.
        #[arg(long = "label")]
        labels: Vec<String>,
        /// How long the token can be redeemed, such as 30m, 24h or 7d.
        #[arg(long, default_value = "24h")]
        ttl: String,
        /// How many distinct nodes may enroll with it (pods created from one manifest).
        #[arg(long, default_value_t = 1)]
        max_uses: u32,
    },
    /// List enrolled nodes and their labels.
    Nodes {
        #[command(flatten)]
        api: Api,
    },
    /// Revoke a node: its requests are refused from then on.
    Revoke {
        #[command(flatten)]
        api: Api,
        /// Node id to revoke.
        node_id: String,
    },
    /// Restart or drain the nodes selected by labels, a few at a time (operator role).
    Operate {
        #[command(flatten)]
        api: Api,
        /// restart (exit 75, the supervisor starts it again), drain (flush and stop) diagnostics (report a metrics snapshot) preview (control-plane job: compose every enrolled node's config and report problems) or prune (control-plane job: delete finished jobs older than `--retention`); the control-plane jobs take no labels.
        action: String,
        /// Select nodes with this enrollment label `key=value`; repeatable; none selects all.
        #[arg(long = "label")]
        labels: Vec<String>,
        /// How many nodes act at once.
        #[arg(long, default_value_t = 1)]
        max_concurrent: u32,
        /// Flush time before a node exits, such as 30s or 5m.
        #[arg(long, default_value = "30s")]
        drain_timeout: String,
        /// How long `prune` keeps a finished job, such as 7d.
        #[arg(long, default_value = "7d")]
        retention: String,
        /// Tries per node (grants that lapse and failures count; failures back off); 0 means 3.
        #[arg(long, default_value_t = 0)]
        max_attempts: u32,
        /// A ULID that makes the call safe to repeat: the same id returns the same job.
        #[arg(long)]
        request_id: Option<String>,
    },
    /// Give the failed nodes (or failed control-plane run) of a job a fresh set of attempts (operator role).
    JobRetry {
        #[command(flatten)]
        api: Api,
        /// The job id (the ULID printed by `operate`).
        id: String,
    },
    /// Show what each node reported for a job, with its output (viewer role).
    JobResults {
        #[command(flatten)]
        api: Api,
        /// The job id (the ULID printed by `operate`).
        id: String,
    },
    /// Wait until a job is done, through the standard long-running operations API (viewer role);
    /// exit 0 when it succeeded, 1 when it failed, expired or was cancelled or the wait ran out.
    JobWait {
        #[command(flatten)]
        api: Api,
        /// The job id (the ULID printed by `operate`).
        id: String,
        /// Longest wait, such as 30s or 5m.
        #[arg(long, default_value = "60s")]
        timeout: String,
    },
    /// Stop granting a job to more nodes (operator role).
    JobCancel {
        #[command(flatten)]
        api: Api,
        /// The job id (the ULID printed by `operate`).
        id: String,
    },
    /// Show jobs with how many nodes are pending, granted, completed or failed.
    Jobs {
        #[command(flatten)]
        api: Api,
    },
    /// List the audit trail of admin calls (admin role).
    Audit {
        #[command(flatten)]
        api: Api,
    },
    /// Sign a role token (viewer, operator or admin) with the control node's JWT key file. The
    /// token is the bearer token of the other `fleet` commands; whoever holds the key file can
    /// mint one, which is how the first administrator gets in.
    TokenSign {
        /// The control node's JWT private key (PEM), as in its release file.
        #[arg(long)]
        key_file: PathBuf,
        /// viewer, operator or admin.
        #[arg(long, default_value = "admin")]
        role: String,
        /// Who the token is for; it appears in the audit trail.
        #[arg(long, default_value = "bootstrap")]
        subject: String,
        /// How long the token works, such as 1h or 7d.
        #[arg(long, default_value = "1h")]
        ttl: String,
    },
    /// Create a long-lived API token for a user of the control node (printed once). Needs the node's
    /// JWT key file; the user comes from `runtime.security.bootstrap_admin` or an identity provider.
    ApiTokenCreate {
        #[command(flatten)]
        node: api_tokens::NodeKey,
        /// Email of the user the token belongs to.
        #[arg(long)]
        user: String,
        /// Name shown in `api-token-list`.
        #[arg(long)]
        name: String,
        /// Roles the token carries, comma separated: viewer, operator or admin (admin needs an admin user).
        #[arg(long, value_delimiter = ',', required = true)]
        roles: Vec<String>,
        /// How long the token works, such as 30d, 12h or 90m (default: the node's default).
        #[arg(long)]
        ttl: Option<String>,
    },
    /// List the API tokens of a user (ids, names, roles, expiry).
    ApiTokenList {
        #[command(flatten)]
        node: api_tokens::NodeKey,
        /// Email of the user.
        #[arg(long)]
        user: String,
    },
    /// Revoke an API token: calls with it are refused from then on.
    ApiTokenRevoke {
        #[command(flatten)]
        node: api_tokens::NodeKey,
        /// The token id printed by `api-token-create` or `api-token-list`.
        token_id: String,
    },
    /// Create a signing key for software releases. The private key file stays with the release
    /// process; the public key (printed) goes to every node as `--software-key`.
    SoftwareKeygen {
        /// File to write the private key to (mode 0600).
        #[arg(long)]
        out: PathBuf,
    },
    /// Register a software release: digest, signature and where nodes download it. Groups select
    /// it with `desiredSoftwareVersion`.
    SoftwareRegister {
        #[command(flatten)]
        api: Api,
        /// Version name, such as 1.4.0 (letters, digits, `.`, `_`, `+`, `-`).
        #[arg(long)]
        version: String,
        /// The release binary, to compute its digest.
        #[arg(long)]
        artifact: PathBuf,
        /// Where nodes download it from (file://, s3://, gs://, az://).
        #[arg(long)]
        uri: String,
        /// Private key file from `software-keygen`.
        #[arg(long)]
        key: PathBuf,
        /// How long the new version has to confirm itself before the node reverts.
        #[arg(long, default_value = "5m")]
        health_deadline: String,
    },
    /// Show the rollout of every group: phase and how many nodes are pending, granted, applied
    /// or failed.
    Status {
        #[command(flatten)]
        api: Api,
    },
    /// Pause, resume or roll back the current release of a group (operator role). A paused
    /// release grants nothing new; a rollback applies the previous release again as a new one.
    Release {
        #[command(flatten)]
        api: Api,
        /// pause, resume or rollback.
        action: String,
        /// Group id.
        #[arg(long)]
        group: String,
        /// Why; kept with the release.
        #[arg(long, default_value = "")]
        reason: String,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    match Cli::parse().command {
        Command::Run {
            config,
            drain_timeout,
            release_config,
            leader,
            state_dir,
            control_store,
            enroll_token,
            software_key,
        } => {
            let fleet = commands::FleetArgs {
                leader,
                state_dir,
                control_store,
                enroll_token,
                software_key,
            };
            commands::run(config, drain_timeout, release_config, fleet).await
        }
        Command::Fleet {
            action:
                FleetCommand::Apply {
                    api,
                    groups,
                    fragments,
                },
        } => fleet_cli::fleet_apply(api, groups, fragments).await,
        Command::Fleet {
            action: FleetCommand::Status { api },
        } => fleet_cli::fleet_status(api).await,
        Command::Fleet {
            action:
                FleetCommand::Release {
                    api,
                    action,
                    group,
                    reason,
                },
        } => fleet_cli::fleet_release(api, action, group, reason).await,
        Command::Fleet {
            action:
                FleetCommand::TokenCreate {
                    api,
                    labels,
                    ttl,
                    max_uses,
                },
        } => fleet_cli::fleet_token_create(api, labels, ttl, max_uses).await,
        Command::Fleet {
            action: FleetCommand::Nodes { api },
        } => fleet_cli::fleet_nodes(api).await,
        Command::Fleet {
            action: FleetCommand::Revoke { api, node_id },
        } => fleet_cli::fleet_revoke(api, node_id).await,
        Command::Fleet {
            action:
                FleetCommand::TokenSign {
                    key_file,
                    role,
                    subject,
                    ttl,
                },
        } => fleet_cli::fleet_token_sign(key_file, role, subject, ttl),
        Command::Fleet {
            action:
                FleetCommand::ApiTokenCreate {
                    node,
                    user,
                    name,
                    roles,
                    ttl,
                },
        } => api_tokens::create(node, user, name, roles, ttl).await,
        Command::Fleet {
            action: FleetCommand::ApiTokenList { node, user },
        } => api_tokens::list(node, user).await,
        Command::Fleet {
            action: FleetCommand::ApiTokenRevoke { node, token_id },
        } => api_tokens::revoke(node, token_id).await,
        Command::Fleet {
            action:
                FleetCommand::Operate {
                    api,
                    action,
                    labels,
                    max_concurrent,
                    drain_timeout,
                    retention,
                    max_attempts,
                    request_id,
                },
        } => {
            let tries = fleet_cli::Tries {
                max_attempts,
                request_id,
            };
            fleet_cli::fleet_operate(
                api,
                action,
                labels,
                max_concurrent,
                drain_timeout,
                retention,
                tries,
            )
            .await
        }
        Command::Fleet {
            action: FleetCommand::JobRetry { api, id },
        } => fleet_cli::fleet_job_retry(api, id).await,
        Command::Fleet {
            action: FleetCommand::Jobs { api },
        } => fleet_cli::fleet_jobs(api).await,
        Command::Fleet {
            action: FleetCommand::JobResults { api, id },
        } => fleet_cli::fleet_job_results(api, id).await,
        Command::Fleet {
            action: FleetCommand::JobWait { api, id, timeout },
        } => fleet_cli::fleet_job_wait(api, id, timeout).await,
        Command::Fleet {
            action: FleetCommand::JobCancel { api, id },
        } => fleet_cli::fleet_job_cancel(api, id).await,
        Command::Fleet {
            action: FleetCommand::Audit { api },
        } => fleet_cli::fleet_audit(api).await,
        Command::Fleet {
            action: FleetCommand::SoftwareKeygen { out },
        } => fleet_cli::fleet_software_keygen(out),
        Command::Fleet {
            action:
                FleetCommand::SoftwareRegister {
                    api,
                    version,
                    artifact,
                    uri,
                    key,
                    health_deadline,
                },
        } => {
            fleet_cli::fleet_software_register(api, version, artifact, uri, key, health_deadline)
                .await
        }
        Command::Supervise { state_dir, args } => supervise::run(state_dir, args).await,
        Command::GatewayToken {
            key_file,
            tenant,
            node_id,
            ttl,
            out,
            out_dir,
            secret_manifest,
            renew_every,
        } => {
            let files = commands::TokenFiles {
                out,
                out_dir,
                secret_manifest,
            };
            commands::gateway_token(key_file, tenant, node_id, ttl, files, renew_every).await
        }
        Command::Validate { config } => commands::validate(config),
        Command::Preview {
            groups,
            fragments,
            labels,
            facts,
            capabilities,
        } => commands::preview(groups, fragments, labels, facts, capabilities),
        Command::Usage {
            action:
                UsageAction::Report {
                    api,
                    tenant,
                    from,
                    to,
                    group_by,
                    filter,
                    desc,
                },
        } => fleet_cli::usage_report(api, tenant, from, to, group_by, filter, desc).await,
        Command::Dlq {
            action: DlqAction::Summary { file },
        } => commands::dlq_summary(file),
        Command::Dlq {
            action:
                DlqAction::Replay {
                    file,
                    endpoint,
                    batch,
                    skip,
                },
        } => commands::dlq_replay(file, endpoint, batch, skip).await,
        Command::Top {
            endpoint,
            prometheus,
            interval,
            watch,
        } => {
            let source = match (endpoint, prometheus) {
                (Some(e), None) => top::Source::Node(e),
                (None, Some(p)) => top::Source::Prometheus(p),
                // clap guarantees exactly one of the two.
                (Some(_), Some(_)) | (None, None) => return ExitCode::from(2),
            };
            top::run(
                source,
                std::time::Duration::from_secs(interval),
                watch.map(std::time::Duration::from_secs),
            )
            .await
        }
        Command::SendTest {
            endpoint,
            count,
            batch,
            service,
            concurrency,
            rate,
        } => commands::send_test(endpoint, count, batch, service, concurrency, rate).await,
    }
}
