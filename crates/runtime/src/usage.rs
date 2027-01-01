// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! The agent's usage ledger: every window it closes the deltas of the node's own counters (events
//! and bytes received per source and sent per sink, drops by reason, dead letters), keeps the
//! closed windows in a durable spool and delivers them to the leader, deleting a spooled window
//! only after the leader acknowledged it.
//!
//! # Theory of operation
//! The pure rules (alignment, deltas, epochs) are in `tributary_kernel::usage`. This module is the
//! edge: it reads the counters from the node's metrics text, and owns the spool. The spool is the
//! same SQLite-backed PlexSpaces channel the sink queues use: one message per close (the closed
//! windows of one instant), claimed on delivery, acked when the leader acks, given back untouched
//! when the leader cannot be reached. A process that dies with claims outstanding gives them back
//! when it opens the spool, so nothing is stranded.
//!
//! Delivery is one report in flight, at most 1000 windows, oldest first, so a node that was
//! disconnected for hours catches up in bounded chunks without starving the heartbeat. The leader
//! stores windows under the time the node measured them, so a late delivery lands in the right
//! minute. A leader that answers THROTTLED (the node reported faster than its quota) keeps the
//! windows spooled and is not asked again until its `retry_after` has passed. The spool is bounded
//! in windows (7 days of closes for a node with up to [`SERIES_BUDGET`] series, see
//! [`spool_bound`]); when full the oldest messages are dropped and counted as
//! `tributary_usage_windows_dropped_total{reason="spool_full"}`: a counted loss, never a silent
//! one. The windows pending are counted once when the spool opens and kept as messages come and
//! go, so the bound costs no read per close.
//!
//! A close consumes the counters' delta, so what it cannot spool is lost and counted
//! (`reason="spool_error"`), and the window it was stamped with is never used again: the next
//! window starts before the close is attempted, so one (epoch, start, dimension) never carries two
//! different values. A window that began before 2020 (the node's clock was not set yet) is dropped
//! and counted at once (`reason="out_of_range"`): the leader would refuse the whole report.
//!
//! A close is driven by the caller with the time and the totals, so tests need no clock.
//! Counters that live only in memory die with the process: a kill loses at most the window being
//! counted; a graceful stop closes it first ([`UsageLedger::close_open`]).

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use plexspaces_channel::{Channel, ChannelScope, SqlChannel};
use plexspaces_proto::channel::v1::{
    channel_config, ChannelConfig, ChannelProvider, DeliveryGuarantee, SqliteConfig,
};
use plexspaces_proto::common::v1::{Message, RetryPolicy};
use prost::Message as _;
use tributary_kernel::{
    align_down, Counters, DimKey, Tracker, UsageKind, UsageTotals, DEFAULT_WINDOW_SECONDS,
    MIN_WINDOW_START_MS,
};
use tributary_proto::fleet::prv::{UsageAck, UsageDimension, UsageReport, UsageWindow};

use crate::adapters::fleet::AgentError;
use tributary_kernel::prometheus_text;

/// Most windows in one report (the proto limit).
const MAX_WINDOWS_PER_REPORT: usize = 1000;
/// Messages claimed from the spool at once.
const CLAIM_BATCH: u32 = 64;
/// Reports one flush sends before it yields to the heartbeat.
const MAX_REPORTS_PER_FLUSH: usize = 16;
/// How long a disconnected node keeps its windows.
const SPOOL_DAYS: u64 = 7;
/// The series (stage and kind) a node may have and still keep [`SPOOL_DAYS`] of windows: a few
/// sources and sinks, each counted received or sent, plus drops by reason. A node with more keeps
/// proportionally less, and what it loses is counted.
const SERIES_BUDGET: u64 = 64;
/// A claimed message returns to the spool after this long if nobody settles it.
const CLAIM_TIMEOUT: Duration = Duration::from_secs(600);
/// Attempts the spool allows a message; a spooled window is never given up by count.
const NEVER_GIVE_UP: u32 = 1_000_000;

/// Why the ledger could not do something.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LedgerError {
    /// The spool could not be read or written.
    #[error("usage spool: {0}")]
    Spool(String),
    /// The leader did not take the report; the windows stay spooled.
    #[error("usage report not delivered: {0}")]
    Leader(#[from] AgentError),
}

fn spool_error(e: impl std::fmt::Display) -> LedgerError {
    LedgerError::Spool(e.to_string())
}

/// Where a report goes: the leader, through the fleet actor in production.
#[async_trait]
pub(crate) trait ReportSink: Send + Sync {
    /// Sends one report and returns the leader's acknowledgement.
    async fn deliver(&self, report: UsageReport) -> Result<UsageAck, AgentError>;
}

/// The window length for a configured value (0 means the default).
pub(crate) fn window_seconds(configured: u32) -> u32 {
    if configured == 0 {
        DEFAULT_WINDOW_SECONDS
    } else {
        configured
    }
}

/// Windows the spool may hold for `window_seconds`: [`SPOOL_DAYS`] of closes of [`SERIES_BUDGET`]
/// series.
pub(crate) fn spool_bound(window_seconds: u32) -> u64 {
    SPOOL_DAYS * 86_400 / u64::from(window_seconds.max(1)) * SERIES_BUDGET
}

/// Closes windows and delivers them (see the module docs).
pub(crate) struct UsageLedger {
    tenant: String,
    window_seconds: u32,
    tracker: Tracker,
    /// Start of the window being counted.
    open_start_ms: u64,
    spool: Arc<dyn Channel>,
    max_windows: u64,
    /// Windows in spooled messages (claimed ones included) that were not acknowledged or dropped.
    pending_windows: AtomicU64,
    /// Until when the leader asked not to be sent reports (milliseconds since the epoch).
    retry_at_ms: AtomicU64,
}

impl UsageLedger {
    /// Opens the spool in `dir` (created if needed; windows a previous run left are delivered) and
    /// starts counting a window at `now_ms`. `window_seconds` 0 means the default. The spool keeps
    /// at most `max_windows` windows.
    pub(crate) async fn open(
        dir: &Path,
        tenant: &str,
        window_seconds: u32,
        max_windows: u64,
        now_ms: u64,
    ) -> Result<Self, LedgerError> {
        let window_seconds = self::window_seconds(window_seconds);
        std::fs::create_dir_all(dir).map_err(spool_error)?;
        let config = ChannelConfig {
            name: "usage-spool".to_owned(),
            provider: ChannelProvider::ChannelProviderSqlite as i32,
            delivery: DeliveryGuarantee::DeliveryGuaranteeAtLeastOnce as i32,
            retry_policy: Some(RetryPolicy {
                max_attempts: NEVER_GIVE_UP,
                ..Default::default()
            }),
            visibility_timeout: Some(prost_types::Duration {
                seconds: CLAIM_TIMEOUT.as_secs() as i64,
                nanos: 0,
            }),
            backend_config: Some(channel_config::BackendConfig::Sqlite(SqliteConfig {
                database_path: dir.join("usage-spool.db").to_string_lossy().into_owned(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let spool = SqlChannel::open_sqlite(&ChannelScope::new("tributary", "data"), config)
            .await
            .map_err(spool_error)?;
        // The previous process may have died holding claims; this ledger is the only consumer.
        spool.release_claims().await.map_err(spool_error)?;
        let pending = pending_windows(&spool).await?;
        for name in [
            "tributary_usage_windows_closed_total",
            "tributary_usage_windows_spooled_total",
            "tributary_usage_windows_acked_total",
        ] {
            metrics::counter!(name).increment(0);
        }
        for reason in [
            "spool_full",
            "spool_error",
            "out_of_range",
            "corrupt",
            "rejected",
        ] {
            metrics::counter!("tributary_usage_windows_dropped_total", "reason" => reason)
                .increment(0);
        }
        for result in ["ok", "throttled", "error"] {
            metrics::counter!("tributary_usage_flushes_total", "result" => result).increment(0);
        }
        Ok(Self {
            tenant: tenant.to_owned(),
            window_seconds,
            tracker: Tracker::new(ulid::Ulid::new().to_string()),
            open_start_ms: align_down(now_ms, window_seconds),
            spool: Arc::new(spool),
            max_windows,
            pending_windows: AtomicU64::new(pending),
            retry_at_ms: AtomicU64::new(0),
        })
    }

    /// When the window being counted ends (milliseconds since the epoch).
    pub(crate) fn next_close_ms(&self) -> u64 {
        self.open_start_ms + u64::from(self.window_seconds) * 1000
    }

    /// Closes the open window if `now_ms` is past its end; returns how many windows it made.
    /// The delta since the last close belongs to the window that just ended, even when the call
    /// is late.
    pub(crate) async fn close_due(
        &mut self,
        now_ms: u64,
        totals: impl FnOnce() -> UsageTotals,
    ) -> Result<usize, LedgerError> {
        if now_ms < self.next_close_ms() {
            return Ok(0);
        }
        // The next window starts before this one is spooled: the delta is consumed either way, and
        // a failed close must not leave the next delta under this window's identity.
        let start_ms = self.open_start_ms;
        self.open_start_ms = align_down(now_ms, self.window_seconds);
        self.close(start_ms, &totals()).await
    }

    /// Closes the open window now, partial as it is (a graceful stop), and starts none: a second
    /// call would belong to the window after it.
    pub(crate) async fn close_open(&mut self, totals: &UsageTotals) -> Result<usize, LedgerError> {
        let start_ms = self.open_start_ms;
        self.open_start_ms = self.next_close_ms();
        self.close(start_ms, totals).await
    }

    /// Spools the deltas since the last close as the windows starting at `start_ms`.
    async fn close(&mut self, start_ms: u64, totals: &UsageTotals) -> Result<usize, LedgerError> {
        let closed = self.tracker.close(totals, || ulid::Ulid::new().to_string());
        let windows: Vec<UsageWindow> = closed
            .deltas
            .into_iter()
            .map(|(dim, c)| UsageWindow {
                epoch: closed.epoch.clone(),
                window_start: Some(timestamp(start_ms)),
                window_seconds: self.window_seconds,
                dimension: Some(UsageDimension {
                    kind: dim.kind as i32,
                    stage: dim.stage,
                    reason: dim.reason,
                }),
                events: c.events,
                bytes: c.bytes,
            })
            .collect();
        let made = windows.len();
        if start_ms < MIN_WINDOW_START_MS {
            // The clock was not set when the window began: the leader would refuse the whole
            // report, and one such window at the front would block every later one behind it.
            metrics::counter!("tributary_usage_windows_dropped_total", "reason" => "out_of_range")
                .increment(made as u64);
            return Ok(0);
        }
        metrics::counter!("tributary_usage_windows_closed_total").increment(made as u64);
        let closed_ms = start_ms.saturating_add(u64::from(self.window_seconds) * 1000);
        let mut spooled = 0;
        for chunk in windows.chunks(MAX_WINDOWS_PER_REPORT) {
            if let Err(e) = self.spool_chunk(chunk, closed_ms).await {
                metrics::counter!("tributary_usage_windows_dropped_total", "reason" => "spool_error")
                    .increment((made - spooled) as u64);
                return Err(e);
            }
            spooled += chunk.len();
        }
        Ok(made)
    }

    async fn spool_chunk(&self, chunk: &[UsageWindow], closed_ms: u64) -> Result<(), LedgerError> {
        self.make_room(chunk.len() as u64).await?;
        let message = Message {
            id: ulid::Ulid::new().to_string(),
            payload: UsageReport {
                tenant: self.tenant.clone(),
                windows: chunk.to_vec(),
                ..Default::default()
            }
            .encode_to_vec(),
            headers: [
                ("closed_ms".to_owned(), closed_ms.to_string()),
                ("windows".to_owned(), chunk.len().to_string()),
            ]
            .into(),
            ..Default::default()
        };
        self.spool.send(message).await.map_err(spool_error)?;
        self.pending_windows
            .fetch_add(chunk.len() as u64, Ordering::SeqCst);
        metrics::counter!("tributary_usage_windows_spooled_total").increment(chunk.len() as u64);
        Ok(())
    }

    /// Drops the oldest messages until `incoming` more windows fit, counting what goes.
    async fn make_room(&self, incoming: u64) -> Result<(), LedgerError> {
        while self
            .pending_windows
            .load(Ordering::SeqCst)
            .saturating_add(incoming)
            > self.max_windows
        {
            let oldest = self.spool.try_receive(1).await.map_err(spool_error)?;
            let Some(m) = oldest.into_iter().next() else {
                return Ok(());
            };
            self.spool.ack(&m.id).await.map_err(spool_error)?;
            let dropped = windows_of(&m);
            self.forget(dropped);
            metrics::counter!("tributary_usage_windows_dropped_total", "reason" => "spool_full")
                .increment(dropped);
        }
        Ok(())
    }

    /// Takes `windows` out of the pending count.
    fn forget(&self, windows: u64) {
        self.pending_windows
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |p| {
                Some(p.saturating_sub(windows))
            })
            .unwrap_or_else(|p| p);
    }

    /// Sends spooled windows, oldest first, one report at a time, until the spool is empty, the
    /// per-call limit is reached or the leader fails. A report's windows are deleted only after its
    /// acknowledgement; on failure they are given back untouched.
    pub(crate) async fn flush(
        &self,
        sink: &dyn ReportSink,
        now_ms: u64,
    ) -> Result<(), LedgerError> {
        // A leader that asked for time is not asked again before it has passed. The age gauge keeps
        // the value of the flush that was refused.
        let wait = self
            .retry_at_ms
            .load(Ordering::SeqCst)
            .saturating_sub(now_ms);
        if wait > 0 {
            return Err(AgentError::Throttled {
                retry_after: Duration::from_millis(wait),
            }
            .into());
        }
        let mut oldest_closed: Option<u64> = None;
        let result = self.flush_reports(sink, now_ms, &mut oldest_closed).await;
        let age = oldest_closed.map_or(0.0, |c| now_ms.saturating_sub(c) as f64 / 1000.0);
        metrics::gauge!("tributary_usage_spool_age_seconds").set(age);
        result
    }

    async fn flush_reports(
        &self,
        sink: &dyn ReportSink,
        now_ms: u64,
        oldest_closed: &mut Option<u64>,
    ) -> Result<(), LedgerError> {
        for _ in 0..MAX_REPORTS_PER_FLUSH {
            let claimed = self
                .spool
                .try_receive(CLAIM_BATCH)
                .await
                .map_err(spool_error)?;
            if claimed.is_empty() {
                *oldest_closed = None;
                return Ok(());
            }
            let mut ids = Vec::new();
            let mut windows = Vec::new();
            let mut surplus = Vec::new();
            for m in claimed {
                if oldest_closed.is_none() {
                    *oldest_closed = m.headers.get("closed_ms").and_then(|v| v.parse().ok());
                }
                match UsageReport::decode(m.payload.as_slice()) {
                    Ok(r)
                        if ids.is_empty()
                            || windows.len() + r.windows.len() <= MAX_WINDOWS_PER_REPORT =>
                    {
                        windows.extend(r.windows);
                        ids.push(m.id);
                    }
                    Ok(_) => surplus.push(m.id),
                    Err(e) => {
                        // Unreadable windows cannot be sent; keeping them would block the spool.
                        tracing::error!(error = %e, "dropping a corrupt usage spool message");
                        metrics::counter!("tributary_usage_windows_dropped_total", "reason" => "corrupt")
                            .increment(windows_of(&m));
                        self.spool.ack(&m.id).await.map_err(spool_error)?;
                        self.forget(windows_of(&m));
                    }
                }
            }
            for id in &surplus {
                self.spool.release(id, None).await.map_err(spool_error)?;
            }
            if ids.is_empty() {
                continue;
            }
            let sent = windows.len() as u64;
            let report = UsageReport {
                report_id: ulid::Ulid::new().to_string(),
                tenant: self.tenant.clone(),
                node_sent_at: Some(timestamp(now_ms)),
                windows,
            };
            match sink.deliver(report).await {
                Ok(ack) => {
                    self.spool.ack_many(&ids).await.map_err(spool_error)?;
                    self.forget(sent);
                    let rejected: u64 = ack.rejections.iter().map(|r| u64::from(r.windows)).sum();
                    metrics::counter!("tributary_usage_windows_acked_total")
                        .increment(sent.saturating_sub(rejected));
                    if rejected > 0 {
                        // A refused window would be refused again: it is over, and counted.
                        tracing::warn!(rejected, "the leader refused usage windows");
                        metrics::counter!("tributary_usage_windows_dropped_total", "reason" => "rejected")
                            .increment(rejected);
                    }
                }
                Err(e) => {
                    for id in &ids {
                        self.spool.release(id, None).await.map_err(spool_error)?;
                    }
                    if let AgentError::Throttled { retry_after } = &e {
                        let wait = u64::try_from(retry_after.as_millis()).unwrap_or(u64::MAX);
                        self.retry_at_ms
                            .store(now_ms.saturating_add(wait), Ordering::SeqCst);
                    }
                    return Err(e.into());
                }
            }
        }
        Ok(())
    }
}

/// The windows in the messages of `spool`, counted without settling any of them.
async fn pending_windows(spool: &SqlChannel) -> Result<u64, LedgerError> {
    let mut total = 0u64;
    loop {
        let batch = spool.try_receive(CLAIM_BATCH).await.map_err(spool_error)?;
        if batch.is_empty() {
            break;
        }
        total = total.saturating_add(batch.iter().map(windows_of).sum());
    }
    spool.release_claims().await.map_err(spool_error)?;
    Ok(total)
}

fn windows_of(m: &Message) -> u64 {
    m.headers
        .get("windows")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn timestamp(ms: u64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

/// The usage counters of a node from its metrics text (Prometheus exposition): events and bytes
/// received by sources and sent by sinks, drops by reason, dead letters.
pub(crate) fn totals_from(text: &str) -> UsageTotals {
    let mut totals = UsageTotals::new();
    for s in prometheus_text::parse(text).samples {
        if !s.value.is_finite() || s.value < 0.0 {
            continue;
        }
        let label = |name: &str| {
            s.labels
                .iter()
                .find(|(k, _)| k == name)
                .map_or("", |(_, v)| v.as_str())
        };
        let stage = label("stage");
        let (kind, reason, is_bytes) = match s.name.as_str() {
            "tributary_events_received_total" if stage.starts_with("source:") => {
                (UsageKind::UsageKindSourceReceived, "", false)
            }
            "tributary_bytes_received_total" if stage.starts_with("source:") => {
                (UsageKind::UsageKindSourceReceived, "", true)
            }
            "tributary_events_sent_total" if stage.starts_with("sink:") => {
                (UsageKind::UsageKindSinkSent, "", false)
            }
            "tributary_bytes_sent_total" if stage.starts_with("sink:") => {
                (UsageKind::UsageKindSinkSent, "", true)
            }
            "tributary_events_dropped_total" => {
                (UsageKind::UsageKindDropped, label("reason"), false)
            }
            "tributary_events_dead_lettered_total" => (UsageKind::UsageKindDeadLettered, "", false),
            _ => continue,
        };
        let entry: &mut Counters = totals
            .entry(DimKey {
                kind,
                stage: stage.to_owned(),
                reason: reason.to_owned(),
            })
            .or_default();
        if is_bytes {
            entry.bytes += s.value as u64;
        } else {
            entry.events += s.value as u64;
        }
    }
    totals
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;

    use metrics_exporter_prometheus::PrometheusBuilder;
    use object_store::memory::InMemory;
    use tributary_controlplane::{usage, Leader, LeaderOptions, Store};
    use tributary_proto::fleet::prv::Hello;
    use tributary_proto::fleet::v1::{GetUsageSummaryRequest, ListUsageRequest, UsageGroupBy};

    use futures::stream::BoxStream;
    use plexspaces_channel::{ChannelError, ChannelResult};
    use plexspaces_proto::channel::v1::ChannelStats;

    use super::*;

    const MIN: u64 = 60_000;
    /// 2024-02-29 13:00:00 UTC.
    const T0: u64 = 1_709_211_600_000;
    const NODE: &str = "edge-1";

    fn backend() -> Arc<InMemory> {
        Arc::new(InMemory::new())
    }

    async fn leader(backend: &Arc<InMemory>) -> Arc<Leader> {
        leader_with_quota(backend, 0, 0).await
    }

    /// A leader that lets a node send `burst` reports at once and `per_minute` after that.
    async fn leader_with_quota(
        backend: &Arc<InMemory>,
        per_minute: u32,
        burst: u32,
    ) -> Arc<Leader> {
        let leader = Arc::new(Leader::new(
            Store::new(backend.clone(), "tenants/acme"),
            LeaderOptions {
                grant_ttl: Duration::from_secs(30),
                heartbeat: Duration::from_secs(10),
                max_heartbeat: Duration::from_secs(120),
                shed_utilization: 0.0,
                usage_reports_per_minute: per_minute,
                usage_burst: burst,
            },
        ));
        introduce(&leader);
        leader
    }

    fn introduce(leader: &Leader) {
        let hello = Hello {
            node_id: NODE.into(),
            boot_id: ulid::Ulid::new().to_string(),
            software_version: "1".into(),
            ..Default::default()
        };
        leader
            .hello(&hello.encode_to_vec(), BTreeMap::new())
            .expect("hello");
    }

    /// The leader as the agent reaches it, with the failures a network has.
    struct Wire {
        leader: Mutex<Arc<Leader>>,
        now: AtomicU64,
        down: AtomicBool,
        lose_ack: AtomicBool,
        sizes: Mutex<Vec<usize>>,
    }

    impl Wire {
        fn new(leader: Arc<Leader>) -> Self {
            Self {
                leader: Mutex::new(leader),
                now: AtomicU64::new(T0),
                down: AtomicBool::new(false),
                lose_ack: AtomicBool::new(false),
                sizes: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl ReportSink for Wire {
        async fn deliver(&self, report: UsageReport) -> Result<UsageAck, AgentError> {
            if self.down.load(Ordering::SeqCst) {
                return Err(AgentError::Unreachable("leader down".into()));
            }
            self.sizes.lock().unwrap().push(report.windows.len());
            let leader = self.leader.lock().unwrap().clone();
            let ack = leader
                .usage(NODE, report, self.now.load(Ordering::SeqCst))
                .await
                .map_err(|e| {
                    // What the fleet actor answers and the agent's link turns back into an error.
                    if let tributary_controlplane::LeaderError::Throttled { retry_after } = e {
                        AgentError::Throttled { retry_after }
                    } else {
                        AgentError::BadReply(e.to_string())
                    }
                })?;
            if self.lose_ack.load(Ordering::SeqCst) {
                return Err(AgentError::Unreachable("ack lost".into()));
            }
            Ok(ack)
        }
    }

    fn totals(rows: &[(UsageKind, &str, &str, u64, u64)]) -> UsageTotals {
        rows.iter()
            .map(|(kind, stage, reason, events, bytes)| {
                (
                    DimKey {
                        kind: *kind,
                        stage: (*stage).to_owned(),
                        reason: (*reason).to_owned(),
                    },
                    Counters {
                        events: *events,
                        bytes: *bytes,
                    },
                )
            })
            .collect()
    }

    fn received(events: u64) -> UsageTotals {
        totals(&[(
            UsageKind::UsageKindSourceReceived,
            "source:web",
            "",
            events,
            events * 10,
        )])
    }

    async fn open(dir: &Path, tenant: &str, max: u64, now: u64) -> UsageLedger {
        UsageLedger::open(dir, tenant, 60, max, now).await.unwrap()
    }

    fn range_request(by: &[UsageGroupBy]) -> ListUsageRequest {
        ListUsageRequest {
            parent: "tenants/acme".into(),
            start_time: Some(timestamp(T0 - 3_600_000)),
            end_time: Some(timestamp(T0 + 4 * 3_600_000)),
            group_by: by.iter().map(|g| *g as i32).collect(),
            page_size: 1000,
            ..Default::default()
        }
    }

    async fn summary(backend: &Arc<InMemory>) -> tributary_proto::fleet::v1::UsageSummary {
        usage::summary(
            &Store::new(backend.clone(), "tenants/acme"),
            &GetUsageSummaryRequest {
                parent: "tenants/acme".into(),
                start_time: Some(timestamp(T0 - 3_600_000)),
                end_time: Some(timestamp(T0 + 4 * 3_600_000)),
                filter: String::new(),
            },
        )
        .await
        .unwrap()
    }

    #[test]
    fn the_metrics_text_gives_the_usage_counters_of_sources_sinks_drops_and_dead_letters() {
        // Hand-written exposition text, as a node serves it.
        let text = r#"
# TYPE tributary_events_received_total counter
tributary_events_received_total{stage="source:web"} 200
tributary_events_received_total{stage="sink:out"} 190
tributary_bytes_received_total{stage="source:web"} 9000
tributary_events_sent_total{stage="sink:out"} 150
tributary_bytes_sent_total{stage="sink:out"} 7000
tributary_events_dropped_total{stage="source:web",reason="filtered"} 30
tributary_events_dropped_total{stage="sink:out",reason="sink_failed"} 4
tributary_events_dead_lettered_total{stage="sink:out"} 6
tributary_sink_retries_total{stage="sink:out"} 99
tributary_events_received_total{stage="source:bad"} NaN
"#;
        let t = totals_from(text);
        let get = |kind, stage: &str, reason: &str| {
            t.get(&DimKey {
                kind,
                stage: stage.into(),
                reason: reason.into(),
            })
            .copied()
        };
        let c = |events, bytes| Some(Counters { events, bytes });
        assert_eq!(
            get(UsageKind::UsageKindSourceReceived, "source:web", ""),
            c(200, 9000)
        );
        assert_eq!(
            get(UsageKind::UsageKindSinkSent, "sink:out", ""),
            c(150, 7000)
        );
        assert_eq!(
            get(UsageKind::UsageKindDropped, "source:web", "filtered"),
            c(30, 0)
        );
        assert_eq!(
            get(UsageKind::UsageKindDropped, "sink:out", "sink_failed"),
            c(4, 0)
        );
        assert_eq!(
            get(UsageKind::UsageKindDeadLettered, "sink:out", ""),
            c(6, 0)
        );
        // A sink's own received counter and unrelated series are not usage; NaN is skipped.
        assert_eq!(t.len(), 5);
    }

    #[tokio::test]
    async fn a_node_disconnected_for_thirty_minutes_delivers_every_window_in_its_own_minute() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        wire.down.store(true, Ordering::SeqCst);
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path(), "acme", 10_080, T0).await;
        let mut cumulative = 0;
        for j in 0..30u64 {
            cumulative += 100 + j;
            let now = T0 + (j + 1) * MIN;
            ledger
                .close_due(now, || received(cumulative))
                .await
                .unwrap();
            // Every minute the node tries and cannot reach the leader.
            assert!(ledger.flush(&wire, now).await.is_err());
        }
        // Thirty windows closed and spooled; the oldest closed at minute 1 and is 29 minutes old.
        let text = handle.render();
        assert!(
            text.contains("tributary_usage_windows_closed_total 30"),
            "{text}"
        );
        assert!(
            text.contains("tributary_usage_windows_spooled_total 30"),
            "{text}"
        );
        assert!(
            text.contains("tributary_usage_windows_acked_total 0"),
            "{text}"
        );
        assert!(
            text.contains("tributary_usage_spool_age_seconds 1740"),
            "{text}"
        );
        // The leader is back 31 minutes in.
        wire.down.store(false, Ordering::SeqCst);
        wire.now.store(T0 + 31 * MIN, Ordering::SeqCst);
        ledger.flush(&wire, T0 + 31 * MIN).await.unwrap();

        let store = Store::new(backend.clone(), "tenants/acme");
        let rows = usage::list(&store, &range_request(&[UsageGroupBy::UsageGroupByWindow]))
            .await
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 30);
        for (j, r) in rows.iter().enumerate() {
            let start = r.window_start.as_ref().unwrap().seconds as u64 * 1000;
            assert_eq!(
                start,
                T0 + j as u64 * MIN,
                "window {j} is not in its own minute"
            );
            assert_eq!(r.events, 100 + j as u64);
        }
        let text = handle.render();
        assert!(
            text.contains("tributary_usage_windows_acked_total 30"),
            "{text}"
        );
        assert!(
            text.contains("tributary_usage_spool_age_seconds 0"),
            "{text}"
        );
        // Reconciliation: the stored windows add up to the node's counters.
        let s = summary(&backend).await;
        assert_eq!(
            (s.received_events, s.received_bytes),
            (cumulative, cumulative * 10)
        );
        assert_eq!(s.windows, 30);
        // Nothing was filed under the minute it arrived in.
        assert!(rows
            .iter()
            .all(|r| (r.window_start.as_ref().unwrap().seconds as u64 * 1000) < T0 + 30 * MIN));
    }

    #[tokio::test]
    async fn a_lost_acknowledgement_makes_a_resend_that_never_double_counts() {
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path(), "acme", 10_080, T0).await;
        ledger.close_due(T0 + MIN, || received(40)).await.unwrap();
        // The leader stores the windows, but the answer never reaches the node.
        wire.lose_ack.store(true, Ordering::SeqCst);
        assert!(ledger.flush(&wire, T0 + MIN).await.is_err());
        assert_eq!(summary(&backend).await.received_events, 40);
        // The node resends; the leader reports duplicates and the node can finally delete.
        wire.lose_ack.store(false, Ordering::SeqCst);
        ledger.flush(&wire, T0 + 2 * MIN).await.unwrap();
        assert_eq!(summary(&backend).await.received_events, 40);
        assert_eq!(wire.sizes.lock().unwrap().len(), 2, "sent twice");
        // Delivered and deleted: another flush sends nothing.
        ledger.flush(&wire, T0 + 3 * MIN).await.unwrap();
        assert_eq!(wire.sizes.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_leader_that_restarts_between_the_write_and_the_answer_loses_nothing() {
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path(), "acme", 10_080, T0).await;
        ledger.close_due(T0 + MIN, || received(25)).await.unwrap();
        wire.lose_ack.store(true, Ordering::SeqCst);
        assert!(ledger.flush(&wire, T0 + MIN).await.is_err());
        // A new leader process over the same objects; it has not heard from the node yet.
        let restarted = Arc::new(Leader::new(
            Store::new(backend.clone(), "tenants/acme"),
            LeaderOptions {
                grant_ttl: Duration::from_secs(30),
                heartbeat: Duration::from_secs(10),
                max_heartbeat: Duration::from_secs(120),
                shed_utilization: 0.0,
                usage_reports_per_minute: 0,
                usage_burst: 0,
            },
        ));
        *wire.leader.lock().unwrap() = restarted.clone();
        wire.lose_ack.store(false, Ordering::SeqCst);
        // Until the node says hello again the leader cannot name its group, so it asks to wait.
        assert!(ledger.flush(&wire, T0 + 2 * MIN).await.is_err());
        introduce(&restarted);
        ledger.flush(&wire, T0 + 3 * MIN).await.unwrap();
        assert_eq!(summary(&backend).await.received_events, 25);
    }

    #[tokio::test]
    async fn a_process_restart_is_a_new_epoch_and_the_totals_stay_right() {
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        {
            let mut first = open(dir.path(), "acme", 10_080, T0 + 5_000).await;
            // Stopped 20 seconds into the minute, before anything was delivered: the partial
            // window is closed as it is and stays in the spool.
            first.close_open(&received(70)).await.unwrap();
        }
        // The next process starts in the same minute; its counters start from zero again.
        let mut second = open(dir.path(), "acme", 10_080, T0 + 30_000).await;
        second.close_due(T0 + MIN, || received(30)).await.unwrap();
        second.flush(&wire, T0 + MIN).await.unwrap();
        let s = summary(&backend).await;
        assert_eq!(
            s.received_events, 100,
            "both runs count, neither replaces the other"
        );
        assert_eq!(s.windows, 2);
        let store = Store::new(backend.clone(), "tenants/acme");
        let rows = usage::list(&store, &range_request(&[UsageGroupBy::UsageGroupByWindow]))
            .await
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1, "the same minute holds both runs");
        assert_eq!(
            rows[0].window_start.as_ref().unwrap().seconds as u64 * 1000,
            T0
        );
        assert_eq!((rows[0].events, rows[0].windows), (100, 2));
    }

    #[tokio::test]
    async fn a_counter_that_goes_back_to_zero_starts_a_new_epoch_without_losing_or_repeating() {
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path(), "acme", 10_080, T0).await;
        ledger.close_due(T0 + MIN, || received(100)).await.unwrap();
        // The counters restarted and reached 7.
        ledger
            .close_due(T0 + 2 * MIN, || received(7))
            .await
            .unwrap();
        ledger
            .close_due(T0 + 3 * MIN, || received(10))
            .await
            .unwrap();
        ledger.flush(&wire, T0 + 3 * MIN).await.unwrap();
        assert_eq!(summary(&backend).await.received_events, 100 + 7 + 3);
    }

    #[tokio::test]
    async fn a_full_spool_drops_the_oldest_windows_and_counts_them() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        // Room for 6 windows: three closes of two.
        let mut ledger = open(dir.path(), "acme", 6, T0).await;
        let two = |n| {
            totals(&[
                (UsageKind::UsageKindSourceReceived, "source:web", "", n, n),
                (UsageKind::UsageKindSinkSent, "sink:out", "", n, n),
            ])
        };
        for i in 1..=5u64 {
            ledger
                .close_due(T0 + i * MIN, || two(i * 10))
                .await
                .unwrap();
        }
        ledger.flush(&wire, T0 + 6 * MIN).await.unwrap();
        // Minutes 0 and 1 (two windows each) were dropped; 2, 3 and 4 arrived.
        let text = handle.render();
        assert!(
            text.contains(r#"tributary_usage_windows_dropped_total{reason="spool_full"} 4"#),
            "{text}"
        );
        let s = summary(&backend).await;
        assert_eq!(s.received_events, 10 * 3);
        assert_eq!(s.windows, 6);
    }

    #[tokio::test]
    async fn more_than_a_thousand_windows_go_in_bounded_reports() {
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path(), "acme", 10_080, T0).await;
        let stages: Vec<String> = (0..2500).map(|i| format!("source:s{i}")).collect();
        let big: UsageTotals = stages
            .iter()
            .map(|s| {
                (
                    DimKey {
                        kind: UsageKind::UsageKindSourceReceived,
                        stage: s.clone(),
                        reason: String::new(),
                    },
                    Counters {
                        events: 1,
                        bytes: 2,
                    },
                )
            })
            .collect();
        ledger.close_due(T0 + MIN, || big).await.unwrap();
        ledger.flush(&wire, T0 + MIN).await.unwrap();
        assert_eq!(*wire.sizes.lock().unwrap(), vec![1000, 1000, 500]);
        assert_eq!(summary(&backend).await.received_events, 2500);
    }

    #[tokio::test]
    async fn the_window_open_at_a_graceful_stop_is_spooled_and_delivered_by_the_next_run() {
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        {
            let mut ledger = open(dir.path(), "acme", 10_080, T0 + 5_000).await;
            // Stopped 20 seconds into the minute: the partial window is closed as it is.
            ledger.close_open(&received(12)).await.unwrap();
        }
        let ledger = open(dir.path(), "acme", 10_080, T0 + 10 * MIN).await;
        ledger.flush(&wire, T0 + 10 * MIN).await.unwrap();
        let store = Store::new(backend.clone(), "tenants/acme");
        let rows = usage::list(&store, &range_request(&[UsageGroupBy::UsageGroupByWindow]))
            .await
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].window_start.as_ref().unwrap().seconds as u64 * 1000,
            T0
        );
        assert_eq!(rows[0].events, 12);
    }

    #[tokio::test]
    async fn windows_a_leader_refuses_are_counted_and_do_not_block_the_spool() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        // This node claims a tenant the leader does not serve.
        let mut ledger = open(dir.path(), "rival", 10_080, T0).await;
        ledger.close_due(T0 + MIN, || received(9)).await.unwrap();
        ledger.flush(&wire, T0 + MIN).await.unwrap();
        assert_eq!(summary(&backend).await.windows, 0);
        let text = handle.render();
        assert!(
            text.contains(r#"tributary_usage_windows_dropped_total{reason="rejected"} 1"#),
            "{text}"
        );
        // The refused window is gone from the spool: the next flush sends nothing.
        ledger.flush(&wire, T0 + 2 * MIN).await.unwrap();
        assert_eq!(wire.sizes.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn nothing_closes_before_the_window_ends_and_idle_windows_report_nothing() {
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path(), "acme", 10_080, T0 + 10_000).await;
        assert_eq!(ledger.next_close_ms(), T0 + MIN);
        assert_eq!(
            ledger
                .close_due(T0 + MIN - 1, || unreachable!("not due"))
                .await
                .unwrap(),
            0
        );
        assert_eq!(ledger.close_due(T0 + MIN, || received(5)).await.unwrap(), 1);
        assert_eq!(ledger.next_close_ms(), T0 + 2 * MIN);
        // A quiet minute makes no window.
        assert_eq!(
            ledger
                .close_due(T0 + 2 * MIN, || received(5))
                .await
                .unwrap(),
            0
        );
        ledger.flush(&wire, T0 + 2 * MIN).await.unwrap();
        assert_eq!(wire.sizes.lock().unwrap().len(), 1);
    }

    /// The real SQLite spool with sends that can be made to fail from the nth one on.
    struct Flaky {
        inner: Arc<dyn Channel>,
        sends: AtomicU64,
        fail_from: AtomicU64,
    }

    #[async_trait]
    impl Channel for Flaky {
        async fn send(&self, message: Message) -> ChannelResult<String> {
            let n = self.sends.fetch_add(1, Ordering::SeqCst) + 1;
            if n >= self.fail_from.load(Ordering::SeqCst) {
                return Err(ChannelError::BackendError("disk full".into()));
            }
            self.inner.send(message).await
        }
        async fn receive(&self, max: u32) -> ChannelResult<Vec<Message>> {
            self.inner.receive(max).await
        }
        async fn try_receive(&self, max: u32) -> ChannelResult<Vec<Message>> {
            self.inner.try_receive(max).await
        }
        async fn subscribe(
            &self,
            group: Option<String>,
        ) -> ChannelResult<BoxStream<'static, Message>> {
            self.inner.subscribe(group).await
        }
        async fn publish(&self, message: Message) -> ChannelResult<u32> {
            self.inner.publish(message).await
        }
        async fn ack(&self, id: &str) -> ChannelResult<()> {
            self.inner.ack(id).await
        }
        async fn ack_many(&self, ids: &[String]) -> ChannelResult<()> {
            self.inner.ack_many(ids).await
        }
        async fn nack(
            &self,
            id: &str,
            requeue: bool,
            delay: Option<Duration>,
        ) -> ChannelResult<()> {
            self.inner.nack(id, requeue, delay).await
        }
        async fn release(&self, id: &str, delay: Option<Duration>) -> ChannelResult<()> {
            self.inner.release(id, delay).await
        }
        async fn release_claims(&self) -> ChannelResult<u64> {
            self.inner.release_claims().await
        }
        async fn expedite(&self) -> ChannelResult<u64> {
            self.inner.expedite().await
        }
        async fn get_stats(&self) -> ChannelResult<ChannelStats> {
            self.inner.get_stats().await
        }
        async fn close(&self) -> ChannelResult<()> {
            self.inner.close().await
        }
        fn is_closed(&self) -> bool {
            self.inner.is_closed()
        }
        fn get_config(&self) -> &ChannelConfig {
            self.inner.get_config()
        }
    }

    fn series(n: usize, events: u64) -> UsageTotals {
        (0..n)
            .map(|i| {
                (
                    DimKey {
                        kind: UsageKind::UsageKindSourceReceived,
                        stage: format!("source:s{i:04}"),
                        reason: String::new(),
                    },
                    Counters { events, bytes: 0 },
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn a_close_the_spool_cannot_hold_is_counted_and_never_reuses_its_window() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path(), "acme", 10_080, T0).await;
        let flaky = Arc::new(Flaky {
            inner: ledger.spool.clone(),
            sends: AtomicU64::new(0),
            // The first close sends two messages (1000 and 500 windows); the second close sends
            // its first message and then the disk fails.
            fail_from: AtomicU64::new(4),
        });
        ledger.spool = flaky.clone();
        // 1500 series whose counters read 1, 3 and 6 at the three closes.
        ledger
            .close_due(T0 + MIN, || series(1500, 1))
            .await
            .unwrap();
        assert!(ledger
            .close_due(T0 + 2 * MIN, || series(1500, 3))
            .await
            .is_err());
        // The disk works again; the next close is its own window, not the failed one's.
        flaky.fail_from.store(u64::MAX, Ordering::SeqCst);
        ledger
            .close_due(T0 + 3 * MIN, || series(1500, 6))
            .await
            .unwrap();
        ledger.flush(&wire, T0 + 3 * MIN).await.unwrap();

        // 500 windows of the failed close were lost and counted, not silently.
        let text = handle.render();
        assert!(
            text.contains(r#"tributary_usage_windows_dropped_total{reason="spool_error"} 500"#),
            "{text}"
        );
        // Every window of the leader has one value: the 1000 that were spooled under the failed
        // close's start are not repeated under it, so the totals are what the counters say minus
        // exactly the 500 lost windows of 2 events.
        let store = Store::new(backend.clone(), "tenants/acme");
        let rows = usage::list(&store, &range_request(&[UsageGroupBy::UsageGroupByWindow]))
            .await
            .unwrap()
            .rows;
        let at = |from: u64| {
            rows.iter()
                .find(|r| r.window_start.as_ref().unwrap().seconds as u64 * 1000 == from)
                .map(|r| (r.windows, r.events))
        };
        // Stored windows and their events per start: the failed close's start holds the 1000 it
        // spooled and nothing else, and the close after it has a start of its own.
        assert_eq!(at(T0), Some((1500, 1500)));
        assert_eq!(at(T0 + MIN), Some((1000, 1000 * 2)));
        assert_eq!(at(T0 + 2 * MIN), Some((1500, 1500 * 3)));
        assert_eq!(summary(&backend).await.received_events, 6 * 1500 - 500 * 2);
    }

    #[test]
    fn a_window_or_send_time_outside_2020_to_2100_is_invalid_by_the_proto_rules() {
        let at = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        let report = |start, sent| UsageReport {
            report_id: ulid::Ulid::new().to_string(),
            tenant: "acme".into(),
            node_sent_at: at(sent),
            windows: vec![UsageWindow {
                epoch: ulid::Ulid::new().to_string(),
                window_start: at(start),
                window_seconds: 60,
                dimension: Some(UsageDimension {
                    kind: UsageKind::UsageKindSourceReceived as i32,
                    stage: "source:web".into(),
                    reason: String::new(),
                }),
                events: 1,
                bytes: 1,
            }],
        };
        let check = |r: &UsageReport| {
            tributary_config::first_violated_field("tributary.fleet.prv.UsageReport", r)
        };
        let good = 1_709_211_600;
        assert_eq!(check(&report(good, good)), Ok(()));
        // The first and last instants the rule allows.
        assert_eq!(check(&report(1_577_836_800, good)), Ok(()));
        assert_eq!(check(&report(4_102_444_799, good)), Ok(()));
        for (start, sent) in [
            (1_577_836_799, good),
            (4_102_444_800, good),
            (good, 3_600),
            (i64::MAX, good),
            (good, i64::MIN),
        ] {
            assert!(check(&report(start, sent)).is_err(), "{start} {sent}");
        }
    }

    #[tokio::test]
    async fn windows_measured_before_the_clock_was_set_are_dropped_and_counted_not_spooled() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        // The node boots with its clock at 1970 and learns the time a few minutes later.
        let mut ledger = open(dir.path(), "acme", 10_080, 5_000).await;
        assert_eq!(ledger.close_due(65_000, || received(10)).await.unwrap(), 0);
        // The window that began in 1970 ends when the clock jumps: lost too, and counted.
        assert_eq!(
            ledger.close_due(T0 + MIN, || received(25)).await.unwrap(),
            0
        );
        // The window after it began with a good clock.
        assert_eq!(
            ledger
                .close_due(T0 + 2 * MIN, || received(40))
                .await
                .unwrap(),
            1
        );
        ledger.flush(&wire, T0 + 2 * MIN).await.unwrap();
        let text = handle.render();
        assert!(
            text.contains(r#"tributary_usage_windows_dropped_total{reason="out_of_range"} 2"#),
            "{text}"
        );
        // Delivered: only the window with a valid start, with its own delta.
        let s = summary(&backend).await;
        assert_eq!((s.windows, s.received_events), (1, 15));
        assert_eq!(wire.sizes.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn the_spool_bound_counts_windows_not_closes() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let backend = backend();
        let wire = Wire::new(leader(&backend).await);
        let dir = tempfile::tempdir().unwrap();
        // Room for 10 windows: one close of 8 fits, a second close of 8 pushes the first out. A
        // bound of 10 closes would have held both.
        let mut ledger = open(dir.path(), "acme", 10, T0).await;
        ledger.close_due(T0 + MIN, || series(8, 1)).await.unwrap();
        ledger
            .close_due(T0 + 2 * MIN, || series(8, 2))
            .await
            .unwrap();
        let text = handle.render();
        assert!(
            text.contains(r#"tributary_usage_windows_dropped_total{reason="spool_full"} 8"#),
            "{text}"
        );
        // The count survives a restart: the spool holds 8 windows when it is opened again, so
        // another close of 8 drops them again.
        drop(ledger);
        let mut ledger = open(dir.path(), "acme", 10, T0 + 2 * MIN).await;
        ledger
            .close_due(T0 + 3 * MIN, || series(8, 1))
            .await
            .unwrap();
        let text = handle.render();
        assert!(
            text.contains(r#"tributary_usage_windows_dropped_total{reason="spool_full"} 16"#),
            "{text}"
        );
        // What is left is the newest close, and it is delivered.
        ledger.flush(&wire, T0 + 3 * MIN).await.unwrap();
        assert_eq!(summary(&backend).await.windows, 8);
    }

    #[tokio::test]
    async fn a_throttled_agent_waits_out_the_leaders_hint_and_delivers_everything() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let backend = backend();
        // Two reports at once, then one every 15 seconds.
        let wire = Wire::new(leader_with_quota(&backend, 4, 2).await);
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path(), "acme", 10_080, T0).await;
        // 2500 windows go as three reports of 1000, 1000 and 500.
        ledger
            .close_due(T0 + MIN, || series(2500, 1))
            .await
            .unwrap();
        let now = T0 + MIN;
        wire.now.store(now, Ordering::SeqCst);
        let throttled = ledger.flush(&wire, now).await.unwrap_err();
        let LedgerError::Leader(AgentError::Throttled { retry_after }) = throttled else {
            panic!("the third report is refused as throttled: {throttled}");
        };
        assert_eq!(retry_after, Duration::from_secs(15));
        assert_eq!(
            wire.sizes.lock().unwrap().len(),
            3,
            "two taken, one refused"
        );
        assert_eq!(summary(&backend).await.windows, 2000);
        // Asked again a second later, the agent does not call the leader.
        wire.now.store(now + 1_000, Ordering::SeqCst);
        assert!(ledger.flush(&wire, now + 1_000).await.is_err());
        assert_eq!(
            wire.sizes.lock().unwrap().len(),
            3,
            "no call during the wait"
        );
        // After the hint it sends what is left, and nothing is lost.
        wire.now.store(now + 15_000, Ordering::SeqCst);
        ledger.flush(&wire, now + 15_000).await.unwrap();
        assert_eq!(*wire.sizes.lock().unwrap(), vec![1000, 1000, 500, 500]);
        assert_eq!(summary(&backend).await.received_events, 2500);
        let text = handle.render();
        assert!(
            text.contains(r#"tributary_usage_reports_refused_total{reason="rate_limited"} 1"#),
            "{text}"
        );
    }
}
