// SPDX-License-Identifier: AGPL-3.0-or-later

//! I/O adapters: OTLP conversion, OTLP gRPC source, sinks, and the runtime wiring.

pub(crate) mod actor_link;
pub mod fleet;
pub(crate) mod fleet_metrics;
pub mod gateway_token;
pub(crate) mod http_encode;
pub mod otlp;
pub mod parquet;
pub mod runtime;
pub mod sinks;
pub mod software;
pub mod source;
pub(crate) mod syslog_encode;
