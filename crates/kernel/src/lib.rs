// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! The pure core of the data path: the [`Clock`] effect, the [`TransformResult`] algebra that every
//! function returns, the [`Coalescer`] and retry decisions. No I/O, no actors, no async.
//!
//! # Architecture Context
//! Adapters (runtime, ingest, sinks) implement the effects; this crate only decides.
//! Every discarded event carries a [`DropReason`], so nothing is lost silently (rule 6).

mod capabilities;
mod coalesce;
mod compose;
mod error_class;
mod ids;
pub mod prometheus_text;
mod result;
mod retry;
mod rollout;
mod scrape;
mod top;
mod usage;

pub use capabilities::{Capabilities, Capability, CapabilityError};
pub use coalesce::{Coalescer, Group, MAX_OPEN};
pub use compose::{compose, matches, resolve_params, ComponentKind, ComposeError, NodeAttributes};
pub use error_class::{label as error_class_label, Classify, ErrorClass};
pub use ids::{IdError, PipelineId, SinkId, SourceId};
pub use result::{drop_label, Clock, TransformResult, DROP_REASONS};
pub use retry::{backoff_ceiling, Failure, Retry, RetryPolicy, RetryPolicyExt};
pub use rollout::{
    check_in, decide, grant_valid, shard_of, slot_until, start as start_rollout, NodeView, Totals,
};
pub use scrape::{quantile, Scrape, ScrapeError};
pub use top::{report as top_report, LeaderReport, Report, StageKind, StageReport};
pub use tributary_proto::config::v1::Batching;
pub use tributary_proto::event::v1::DropReason;
pub use usage::{
    align_down, civil, hour_prefix, hour_start, lateness, object_key, partition, skewed,
    valid_window_seconds, Civil, Closed, Counters, DimKey, Lateness, Tracker, UsageKind,
    UsageTotals, DEFAULT_WINDOW_SECONDS, MIN_WINDOW_START_MS, SKEW_TOLERANCE_MS, WINDOW_SECONDS,
};
