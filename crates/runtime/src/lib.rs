// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Turns a validated `NodeConfig` into running data flow on native PlexSpaces actors:
//! OTLP source -> router -> pipeline actor (VRL) -> sink actor, with counters per stage and a
//! drain on shutdown.
//!
//! # Architecture Context
//! This is the only crate that touches PlexSpaces and the network for the data path
//! (`adapters/` hold the I/O). Decisions live in `tributary-kernel` and `tributary-pipeline`.
//! One IPC: actors in process, gRPC between nodes (design rule 2).

mod actors;
pub mod adapters;
mod connectors;
pub mod dlq;
mod flight;
mod group_write;
mod otlp_metrics;
mod platform;
mod queue;
mod supervision;
mod telemetry;
mod usage;

pub use actors::RuntimeError;
pub use adapters::fleet::{
    initial_config, next_delay, retry_delay, AgentError, AgentOptions, ConfigCache, ExitRequest,
    FleetAgent, StepReport,
};
pub use adapters::gateway_token::{
    mint as mint_gateway_token, write_atomic as write_gateway_token, GatewayTokenError,
};
pub use adapters::runtime::{ControlOptions, ReloadReport, RunningNode, Runtime, StartOptions};
pub use adapters::sinks::{BatchWriter, SinkError};
pub use adapters::software::{
    digest_file, generate_signing_key, parse_hex, sign_digest, to_hex, SoftwareError,
    SoftwareStore, EXIT_RESTART, VERSION,
};
pub use otlp_metrics::{OtlpExport, OtlpExportError};
pub use platform::Platform;
pub use telemetry::{install_metrics, install_metrics_with, MetricsHandle};
