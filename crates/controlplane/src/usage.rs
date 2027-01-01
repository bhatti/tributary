// SPDX-License-Identifier: AGPL-3.0-or-later
//! Usage windows on the object store: ingest from agents, query for the Usage API.
//!
//! Theory of operation: an agent sends closed windows it owns the identity of (`epoch`,
//! `window_start`, dimension). [`ingest`] splits a report by hour and epoch and writes each part
//! as one create-only object `usage/tenant=<t>/dt=<day>/hour=<hh>/<node>-<epoch>-<first>-<digest>.pb`
//! whose key is derived from its content: a resend after a lost acknowledgement maps to the same
//! key, finds it taken and counts as a duplicate, never as an error. The acknowledgement is
//! returned only after every part is durable, so a leader that dies between the write and the
//! reply makes the agent resend, and the resend is a duplicate. Window times are stored exactly as
//! sent; the control plane adds only what it knows itself (receipt time, the node's group) and
//! counts lateness and clock skew without moving anything. A report whose tenant is not this
//! store's is refused whole: one node cannot bill another tenant.
//!
//! [`list`] and [`summary`] read the hours of the requested range (at most 32 days), drop windows
//! seen twice (the same node, epoch, start and dimension, which only a resend with a different
//! batching can produce), and sum them in a deterministic order. A page costs reading the range,
//! not the store; hourly rollups are the growth path if ranges get long.

use std::collections::BTreeMap;

use prost::Message;
use tributary_kernel::{
    align_down, hour_prefix, hour_start, lateness, object_key, skewed, Lateness, SKEW_TOLERANCE_MS,
};
use tributary_proto::fleet::prv as p;
use tributary_proto::fleet::v1 as v;

use crate::listing::{self, Terms};
use crate::{sha256_hex, Store, StoreError};

/// Creates every series [`ingest`] can touch at zero, so a rate over the first interval is exact.
/// The label sets are closed: reasons come from the proto enum, buckets from [`Lateness`].
pub(crate) fn zero_series() {
    for name in [
        "tributary_usage_windows_stored_total",
        "tributary_usage_windows_duplicate_total",
        "tributary_usage_clock_skew_total",
    ] {
        metrics::counter!(name).increment(0);
    }
    for n in 0.. {
        let Ok(reason) = p::UsageRejectReason::try_from(n) else {
            break;
        };
        metrics::counter!("tributary_usage_windows_rejected_total", "reason" => format!("{reason:?}"))
            .increment(0);
    }
    for bucket in Lateness::ALL {
        metrics::counter!("tributary_usage_windows_late_total", "bucket" => bucket.label())
            .increment(0);
    }
}

/// How far past its receipt time a window may start: the node's clock may run ahead, a day of it
/// is a broken clock and not usage.
const MAX_FUTURE_MS: u64 = 86_400_000;
/// The longest range one query may cover.
const MAX_RANGE_MS: u64 = 32 * 86_400_000;

/// Why a usage call failed.
#[derive(Debug, thiserror::Error)]
pub enum UsageError {
    /// A field of the request is not valid (bad range, filter or page token).
    #[error("the {field} is not valid")]
    Invalid {
        /// The request field.
        field: &'static str,
    },
    /// The object store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl tributary_kernel::Classify for UsageError {
    fn class(&self) -> tributary_kernel::ErrorClass {
        match self {
            UsageError::Invalid { .. } => tributary_kernel::ErrorClass::ErrorClassValidation,
            UsageError::Store(e) => e.class(),
        }
    }
}

/// Milliseconds since the epoch; negative times are 0 and times past `u64` saturate.
fn millis(t: Option<&prost_types::Timestamp>) -> u64 {
    t.map_or(0, |t| {
        u64::try_from(t.seconds)
            .unwrap_or(0)
            .saturating_mul(1000)
            .saturating_add(u64::try_from(t.nanos).unwrap_or(0) / 1_000_000)
    })
}

fn timestamp(ms: u64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

/// The tenant a store serves: its root is `tenants/<tenant>`.
fn tenant_of(store: &Store) -> &str {
    store
        .root()
        .strip_prefix("tenants/")
        .unwrap_or_else(|| store.root())
}

/// Stores the windows of `report` that `node_id` (authenticated by the caller) sent, and returns
/// the acknowledgement. `group` is the node's group as the control plane sees it.
pub async fn ingest(
    store: &Store,
    node_id: &str,
    group: &str,
    report: p::UsageReport,
    now_ms: u64,
) -> Result<p::UsageAck, StoreError> {
    let tenant = tenant_of(store);
    let mut ack = p::UsageAck {
        report_id: report.report_id.clone(),
        ..Default::default()
    };
    let refuse = |ack: &mut p::UsageAck, reason: p::UsageRejectReason, n: usize| {
        if n > 0 {
            metrics::counter!("tributary_usage_windows_rejected_total", "reason" => format!("{reason:?}"))
                .increment(n as u64);
            ack.rejections.push(p::UsageRejection {
                reason: reason as i32,
                windows: n as u32,
            });
        }
    };
    if report.tenant != tenant {
        refuse(
            &mut ack,
            p::UsageRejectReason::UsageRejectReasonTenantMismatch,
            report.windows.len(),
        );
        return Ok(ack);
    }
    let sent_ms = millis(report.node_sent_at.as_ref());
    let (mut misaligned, mut out_of_range) = (0, 0);
    let mut future = false;
    // One object per (hour, epoch): the hour is the partition, the epoch is in the key.
    let mut parts: BTreeMap<(u64, String), Vec<p::UsageWindow>> = BTreeMap::new();
    for w in report.windows {
        let (start, len) = (millis(w.window_start.as_ref()), u64::from(w.window_seconds));
        if len == 0 || start != align_down(start, w.window_seconds) {
            misaligned += 1;
            continue;
        }
        if start > now_ms.saturating_add(MAX_FUTURE_MS) {
            out_of_range += 1;
            continue;
        }
        let end = start.saturating_add(len * 1000);
        future |= end > now_ms.saturating_add(SKEW_TOLERANCE_MS);
        metrics::counter!("tributary_usage_windows_late_total", "bucket" => lateness(now_ms, end).label())
            .increment(1);
        parts
            .entry((hour_start(start), w.epoch.clone()))
            .or_default()
            .push(w);
    }
    refuse(
        &mut ack,
        p::UsageRejectReason::UsageRejectReasonMisaligned,
        misaligned,
    );
    refuse(
        &mut ack,
        p::UsageRejectReason::UsageRejectReasonOutOfRange,
        out_of_range,
    );
    if skewed(sent_ms, now_ms) || future {
        metrics::counter!("tributary_usage_clock_skew_total").increment(1);
    }
    for ((_, epoch), mut windows) in parts {
        windows.sort_by_key(|w| millis(w.window_start.as_ref()));
        let first = windows
            .first()
            .map_or(0, |w| millis(w.window_start.as_ref()));
        let content: Vec<u8> = windows
            .iter()
            .flat_map(|w| w.encode_length_delimited_to_vec())
            .collect();
        let digest = &sha256_hex(&content)[..16];
        let count = windows.len() as u32;
        let object = p::UsageObject {
            report_id: report.report_id.clone(),
            node_id: node_id.to_owned(),
            tenant: tenant.to_owned(),
            group: group.to_owned(),
            received_at: Some(timestamp(now_ms)),
            node_sent_at: report.node_sent_at,
            windows,
        };
        if store
            .put_once(&object_key(tenant, node_id, &epoch, first, digest), &object)
            .await?
        {
            ack.stored += count;
            metrics::counter!("tributary_usage_windows_stored_total").increment(u64::from(count));
        } else {
            ack.duplicate += count;
            metrics::counter!("tributary_usage_windows_duplicate_total")
                .increment(u64::from(count));
        }
    }
    Ok(ack)
}

/// A window flattened with what the control plane knows about it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    node: String,
    group: String,
    received_ms: u64,
    epoch: String,
    start_ms: u64,
    seconds: u32,
    kind: p::UsageKind,
    stage: String,
    reason: String,
    events: u64,
    bytes: u64,
}

impl Seen {
    fn late(&self) -> bool {
        lateness(
            self.received_ms,
            self.start_ms.saturating_add(u64::from(self.seconds) * 1000),
        )
        .is_late()
    }
}

/// Every window stored for hours overlapping `[from_ms, to_ms)` whose start is in the range, each
/// once. The result is sorted by window identity so it does not depend on listing order.
async fn scan(store: &Store, from_ms: u64, to_ms: u64) -> Result<Vec<Seen>, UsageError> {
    let tenant = tenant_of(store);
    let mut seen: BTreeMap<(String, String, u64, i32, String, String), Seen> = BTreeMap::new();
    let mut hour = hour_start(from_ms);
    while hour < to_ms {
        let prefix = hour_prefix(tenant, hour);
        for name in store.object_names(&prefix).await? {
            let key = format!("{prefix}/{name}");
            let Some(object) = store.read_object::<p::UsageObject>(&key).await? else {
                continue;
            };
            let received_ms = millis(object.received_at.as_ref());
            for w in object.windows {
                let start_ms = millis(w.window_start.as_ref());
                if start_ms < from_ms || start_ms >= to_ms {
                    continue;
                }
                let d = w.dimension.unwrap_or_default();
                let kind = p::UsageKind::try_from(d.kind).unwrap_or_default();
                seen.entry((
                    object.node_id.clone(),
                    w.epoch.clone(),
                    start_ms,
                    kind as i32,
                    d.stage.clone(),
                    d.reason.clone(),
                ))
                .or_insert(Seen {
                    node: object.node_id.clone(),
                    group: object.group.clone(),
                    received_ms,
                    epoch: w.epoch,
                    start_ms,
                    seconds: w.window_seconds,
                    kind,
                    stage: d.stage,
                    reason: d.reason,
                    events: w.events,
                    bytes: w.bytes,
                });
            }
        }
        hour = hour.saturating_add(3_600_000);
    }
    Ok(seen.into_values().collect())
}

/// A parsed `filter`: every term must match.
#[derive(Debug, Default, PartialEq, Eq)]
struct Filter {
    group: Option<String>,
    node: Option<String>,
    stage: Option<String>,
    reason: Option<String>,
    kind: Option<p::UsageKind>,
}

fn bad(field: &'static str) -> UsageError {
    UsageError::Invalid { field }
}

impl Filter {
    /// Terms `field = "value"` joined by `AND` (see [`crate::listing::Terms`]) over the usage columns.
    fn parse(text: &str) -> Result<Self, UsageError> {
        let terms = Terms::parse(text, |f| {
            ["group", "node", "stage", "reason", "kind"].contains(&f)
        })
        .map_err(|_| bad("filter"))?;
        let kind = terms
            .get("kind")
            .map(|k| kind_named(k).ok_or_else(|| bad("filter")))
            .transpose()?;
        let text = |field: &str| terms.get(field).map(str::to_owned);
        Ok(Filter {
            group: text("group"),
            node: text("node"),
            stage: text("stage"),
            reason: text("reason"),
            kind,
        })
    }

    fn keeps(&self, w: &Seen) -> bool {
        self.group.as_ref().is_none_or(|g| *g == w.group)
            && self.node.as_ref().is_none_or(|n| *n == w.node)
            && self.stage.as_ref().is_none_or(|s| *s == w.stage)
            && self.reason.as_ref().is_none_or(|r| *r == w.reason)
            && self.kind.is_none_or(|k| k == w.kind)
    }
}

fn kind_named(name: &str) -> Option<p::UsageKind> {
    let name = name.strip_prefix("USAGE_KIND_").unwrap_or(name);
    match name {
        "SOURCE_RECEIVED" => Some(p::UsageKind::UsageKindSourceReceived),
        "SINK_SENT" => Some(p::UsageKind::UsageKindSinkSent),
        "DROPPED" => Some(p::UsageKind::UsageKindDropped),
        "DEAD_LETTERED" => Some(p::UsageKind::UsageKindDeadLettered),
        _ => None,
    }
}

fn kind_v1(kind: p::UsageKind) -> v::UsageKind {
    match kind {
        p::UsageKind::UsageKindUnspecified => v::UsageKind::UsageKindUnspecified,
        p::UsageKind::UsageKindSourceReceived => v::UsageKind::UsageKindSourceReceived,
        p::UsageKind::UsageKindSinkSent => v::UsageKind::UsageKindSinkSent,
        p::UsageKind::UsageKindDropped => v::UsageKind::UsageKindDropped,
        p::UsageKind::UsageKindDeadLettered => v::UsageKind::UsageKindDeadLettered,
    }
}

/// The range of a request, checked.
fn range(
    start: Option<&prost_types::Timestamp>,
    end: Option<&prost_types::Timestamp>,
) -> Result<(u64, u64), UsageError> {
    let (from, to) = (millis(start), millis(end));
    if to <= from {
        return Err(bad("end_time"));
    }
    if to - from > MAX_RANGE_MS {
        return Err(bad("end_time"));
    }
    Ok((from, to))
}

/// The columns of a row, in the order rows are sorted by.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RowKey {
    group: String,
    node: String,
    stage: String,
    kind: i32,
    reason: String,
    time_ms: u64,
}

#[derive(Debug, Default)]
struct Sum {
    events: u64,
    bytes: u64,
    windows: u64,
    late: u64,
}

fn key_of(w: &Seen, by: &[v::UsageGroupBy]) -> RowKey {
    let has = |c: v::UsageGroupBy| by.contains(&c);
    let time_ms = if has(v::UsageGroupBy::UsageGroupByWindow) {
        w.start_ms
    } else if has(v::UsageGroupBy::UsageGroupByHour) {
        hour_start(w.start_ms)
    } else if has(v::UsageGroupBy::UsageGroupByDay) {
        w.start_ms - w.start_ms % 86_400_000
    } else {
        0
    };
    RowKey {
        group: if has(v::UsageGroupBy::UsageGroupByGroup) {
            w.group.clone()
        } else {
            String::new()
        },
        node: if has(v::UsageGroupBy::UsageGroupByNode) {
            w.node.clone()
        } else {
            String::new()
        },
        stage: if has(v::UsageGroupBy::UsageGroupByStage) {
            w.stage.clone()
        } else {
            String::new()
        },
        kind: if has(v::UsageGroupBy::UsageGroupByKind) {
            kind_v1(w.kind) as i32
        } else {
            0
        },
        reason: if has(v::UsageGroupBy::UsageGroupByReason) {
            w.reason.clone()
        } else {
            String::new()
        },
        time_ms,
    }
}

/// Sums `windows` that pass `filter` by the columns in `by`; rows come out sorted by their key.
fn aggregate(windows: &[Seen], filter: &Filter, by: &[v::UsageGroupBy]) -> BTreeMap<RowKey, Sum> {
    let mut rows: BTreeMap<RowKey, Sum> = BTreeMap::new();
    for w in windows.iter().filter(|w| filter.keeps(w)) {
        let s = rows.entry(key_of(w, by)).or_default();
        s.events = s.events.saturating_add(w.events);
        s.bytes = s.bytes.saturating_add(w.bytes);
        s.windows = s.windows.saturating_add(1);
        s.late = s.late.saturating_add(u64::from(w.late()));
    }
    rows
}

fn row_of(key: RowKey, s: Sum) -> v::UsageRow {
    v::UsageRow {
        group: key.group,
        node: key.node,
        stage: key.stage,
        kind: key.kind,
        reason: key.reason,
        window_start: (key.time_ms > 0).then(|| timestamp(key.time_ms)),
        events: s.events,
        bytes: s.bytes,
        windows: s.windows,
        late_windows: s.late,
    }
}

/// The fingerprint a page token must agree with the request on.
fn query_hash(req: &v::ListUsageRequest) -> String {
    let (start, end) = (
        millis(req.start_time.as_ref()).to_string(),
        millis(req.end_time.as_ref()).to_string(),
    );
    let by: Vec<String> = req.group_by.iter().map(ToString::to_string).collect();
    let mut parts = vec![
        "ListUsage",
        req.parent.as_str(),
        start.as_str(),
        end.as_str(),
        req.filter.as_str(),
        req.order_by.as_str(),
    ];
    parts.extend(by.iter().map(String::as_str));
    listing::query_hash(&parts)
}

fn cursor_of(hash: &str, key: &RowKey) -> String {
    listing::seal(
        hash,
        &p::UsageCursor {
            group: key.group.clone(),
            node: key.node.clone(),
            stage: key.stage.clone(),
            kind: key.kind,
            reason: key.reason.clone(),
            time_ms: key.time_ms,
        },
    )
}

fn key_from(token: &str, hash: &str) -> Result<RowKey, UsageError> {
    let c = listing::open::<p::UsageCursor>(hash, token).map_err(|_| bad("page_token"))?;
    Ok(RowKey {
        group: c.group,
        node: c.node,
        stage: c.stage,
        kind: c.kind,
        reason: c.reason,
        time_ms: c.time_ms,
    })
}

/// One page of usage rows for a `ListUsage` request already checked against its proto rules.
pub async fn list(
    store: &Store,
    req: &v::ListUsageRequest,
) -> Result<v::ListUsageResponse, UsageError> {
    let (from, to) = range(req.start_time.as_ref(), req.end_time.as_ref())?;
    let filter = Filter::parse(&req.filter)?;
    let by: Vec<v::UsageGroupBy> = req
        .group_by
        .iter()
        .filter_map(|g| v::UsageGroupBy::try_from(*g).ok())
        .collect();
    let hash = query_hash(req);
    let after = if req.page_token.is_empty() {
        None
    } else {
        Some(key_from(&req.page_token, &hash)?)
    };
    let size = listing::page_size(req.page_size);
    let rows = aggregate(&scan(store, from, to).await?, &filter, &by);
    let ordered: Box<dyn Iterator<Item = (RowKey, Sum)>> = if req.order_by == "desc" {
        Box::new(rows.into_iter().rev())
    } else {
        Box::new(rows.into_iter())
    };
    let descending = req.order_by == "desc";
    let mut page: Vec<(RowKey, Sum)> = ordered
        .filter(|(k, _)| match &after {
            None => true,
            Some(a) if descending => k < a,
            Some(a) => k > a,
        })
        .take(size + 1)
        .collect();
    let more = page.len() > size;
    page.truncate(size);
    let next_page_token = match (more, page.last()) {
        (true, Some((k, _))) => cursor_of(&hash, k),
        _ => String::new(),
    };
    Ok(v::ListUsageResponse {
        rows: page.into_iter().map(|(k, s)| row_of(k, s)).collect(),
        next_page_token,
    })
}

/// Totals over a range for `GetUsageSummary`.
pub async fn summary(
    store: &Store,
    req: &v::GetUsageSummaryRequest,
) -> Result<v::UsageSummary, UsageError> {
    let (from, to) = range(req.start_time.as_ref(), req.end_time.as_ref())?;
    let filter = Filter::parse(&req.filter)?;
    let mut out = v::UsageSummary::default();
    let (mut first, mut last): (Option<u64>, Option<u64>) = (None, None);
    for w in scan(store, from, to)
        .await?
        .iter()
        .filter(|w| filter.keeps(w))
    {
        match w.kind {
            p::UsageKind::UsageKindSourceReceived => {
                out.received_events = out.received_events.saturating_add(w.events);
                out.received_bytes = out.received_bytes.saturating_add(w.bytes);
            }
            p::UsageKind::UsageKindSinkSent => {
                out.sent_events = out.sent_events.saturating_add(w.events);
                out.sent_bytes = out.sent_bytes.saturating_add(w.bytes);
            }
            p::UsageKind::UsageKindDropped => {
                out.dropped_events = out.dropped_events.saturating_add(w.events);
            }
            p::UsageKind::UsageKindDeadLettered => {
                out.dead_lettered_events = out.dead_lettered_events.saturating_add(w.events);
            }
            p::UsageKind::UsageKindUnspecified => {}
        }
        out.windows = out.windows.saturating_add(1);
        out.late_windows = out.late_windows.saturating_add(u64::from(w.late()));
        first = Some(first.map_or(w.start_ms, |f| f.min(w.start_ms)));
        last = Some(last.map_or(w.start_ms, |l| l.max(w.start_ms)));
    }
    out.first_window = first.map(timestamp);
    out.last_window = last.map(timestamp);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use metrics_exporter_prometheus::PrometheusBuilder;
    use object_store::memory::InMemory;
    use proptest::strategy::Strategy as _;

    use super::*;

    const MIN: u64 = 60_000;
    /// 2024-02-29 13:00:00 UTC, a leap day.
    const T0: u64 = 1_709_211_600_000;
    const EPOCH: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

    fn store() -> Store {
        Store::new(Arc::new(InMemory::new()), "tenants/acme")
    }

    fn win(epoch: &str, start: u64, stage: &str, events: u64) -> p::UsageWindow {
        p::UsageWindow {
            epoch: epoch.to_owned(),
            window_start: Some(timestamp(start)),
            window_seconds: 60,
            dimension: Some(p::UsageDimension {
                kind: p::UsageKind::UsageKindSourceReceived as i32,
                stage: stage.to_owned(),
                reason: String::new(),
            }),
            events,
            bytes: events.saturating_mul(10),
        }
    }

    fn report(tenant: &str, sent: u64, windows: Vec<p::UsageWindow>) -> p::UsageReport {
        p::UsageReport {
            report_id: ulid::Ulid::new().to_string(),
            tenant: tenant.to_owned(),
            node_sent_at: Some(timestamp(sent)),
            windows,
        }
    }

    fn request(by: &[v::UsageGroupBy]) -> v::ListUsageRequest {
        v::ListUsageRequest {
            parent: "tenants/acme".into(),
            start_time: Some(timestamp(T0 - 3_600_000)),
            end_time: Some(timestamp(T0 + 3_600_000 * 4)),
            group_by: by.iter().map(|g| *g as i32).collect(),
            ..Default::default()
        }
    }

    async fn total(store: &Store) -> (u64, u64) {
        let rows = list(store, &request(&[])).await.unwrap().rows;
        rows.first().map_or((0, 0), |r| (r.events, r.windows))
    }

    #[tokio::test]
    async fn windows_of_a_node_that_was_disconnected_land_in_their_own_minutes() {
        let store = store();
        // Thirty minutes of windows, all delivered at T0 + 31 minutes.
        let windows: Vec<_> = (0..30)
            .map(|i| win(EPOCH, T0 + i * MIN, "source:web", 100 + i))
            .collect();
        let now = T0 + 31 * MIN;
        let ack = ingest(&store, "edge-1", "edge", report("acme", now, windows), now)
            .await
            .unwrap();
        assert_eq!(
            (ack.stored, ack.duplicate, ack.rejections.len()),
            (30, 0, 0)
        );
        let rows = list(&store, &request(&[v::UsageGroupBy::UsageGroupByWindow]))
            .await
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 30);
        for (i, r) in rows.iter().enumerate() {
            let start = r.window_start.as_ref().unwrap().seconds as u64 * 1000;
            assert_eq!(start, T0 + i as u64 * MIN, "window {i} moved");
            assert_eq!(r.events, 100 + i as u64);
        }
        // Windows older than 5 minutes at receipt are late; the last five are not.
        let late: u64 = rows.iter().map(|r| r.late_windows).sum();
        assert_eq!(late, 30 - 5);
    }

    #[tokio::test]
    async fn a_resend_after_a_lost_ack_is_a_duplicate_and_counts_once() {
        let backend = Arc::new(InMemory::new());
        let first = Store::new(backend.clone(), "tenants/acme");
        let windows: Vec<_> = (0..5)
            .map(|i| win(EPOCH, T0 + i * MIN, "source:web", 10))
            .collect();
        let r = report("acme", T0 + 6 * MIN, windows);
        let ack = ingest(&first, "edge-1", "edge", r.clone(), T0 + 6 * MIN)
            .await
            .unwrap();
        assert_eq!((ack.stored, ack.duplicate), (5, 0));
        // The leader restarts (a new handle over the same objects) and the agent resends.
        let second = Store::new(backend, "tenants/acme");
        let ack = ingest(&second, "edge-1", "edge", r, T0 + 7 * MIN)
            .await
            .unwrap();
        assert_eq!((ack.stored, ack.duplicate), (0, 5));
        assert_eq!(total(&second).await, (50, 5));
    }

    #[tokio::test]
    async fn a_resend_batched_differently_does_not_count_a_window_twice() {
        let store = store();
        let all: Vec<_> = (0..5)
            .map(|i| win(EPOCH, T0 + i * MIN, "source:web", 10))
            .collect();
        let now = T0 + 6 * MIN;
        ingest(
            &store,
            "edge-1",
            "edge",
            report("acme", now, all[..3].to_vec()),
            now,
        )
        .await
        .unwrap();
        // The ack was lost; by the resend two more windows had closed.
        let ack = ingest(&store, "edge-1", "edge", report("acme", now, all), now)
            .await
            .unwrap();
        assert_eq!(ack.stored, 5, "a different batch is a different object");
        assert_eq!(total(&store).await, (50, 5), "the overlap is read once");
    }

    #[tokio::test]
    async fn a_node_cannot_bill_another_tenant() {
        let store = store();
        let w = vec![win(EPOCH, T0, "source:web", 10)];
        let ack = ingest(
            &store,
            "edge-1",
            "edge",
            report("rival", T0 + MIN, w),
            T0 + MIN,
        )
        .await
        .unwrap();
        assert_eq!((ack.stored, ack.duplicate), (0, 0));
        assert_eq!(
            ack.rejections[0].reason,
            p::UsageRejectReason::UsageRejectReasonTenantMismatch as i32
        );
        assert_eq!(ack.rejections[0].windows, 1);
        assert_eq!(total(&store).await, (0, 0));
    }

    #[tokio::test]
    async fn a_misaligned_window_is_refused_and_the_rest_are_kept() {
        let store = store();
        let mut bad = win(EPOCH, T0 + 1000, "source:web", 10);
        bad.window_seconds = 60;
        let ack = ingest(
            &store,
            "edge-1",
            "edge",
            report(
                "acme",
                T0 + 2 * MIN,
                vec![bad, win(EPOCH, T0 + MIN, "source:web", 7)],
            ),
            T0 + 2 * MIN,
        )
        .await
        .unwrap();
        assert_eq!(ack.stored, 1);
        assert_eq!(
            ack.rejections[0].reason,
            p::UsageRejectReason::UsageRejectReasonMisaligned as i32
        );
        assert_eq!(total(&store).await, (7, 1));
    }

    #[tokio::test]
    async fn a_window_starting_more_than_a_day_after_receipt_is_refused_and_counted() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let store = store();
        let now = T0;
        let edge = now + 86_400_000;
        // A day ahead exactly is a node clock that runs fast and is kept; a minute past it is not.
        let windows = vec![
            win(EPOCH, edge, "source:web", 1),
            win(EPOCH, edge + MIN, "source:web", 2),
            win(
                EPOCH,
                u64::MAX / 60_000 * 60_000 / 1000 * 1000,
                "source:web",
                4,
            ),
        ];
        let ack = ingest(&store, "edge-1", "edge", report("acme", now, windows), now)
            .await
            .unwrap();
        assert_eq!(ack.stored, 1);
        assert_eq!(ack.rejections.len(), 1);
        assert_eq!(
            ack.rejections[0].reason,
            p::UsageRejectReason::UsageRejectReasonOutOfRange as i32
        );
        assert_eq!(ack.rejections[0].windows, 2);
        let text = handle.render();
        assert!(
            text.contains(
                r#"tributary_usage_windows_rejected_total{reason="UsageRejectReasonOutOfRange"} 2"#
            ),
            "{text}"
        );
    }

    #[tokio::test]
    async fn counters_that_would_overflow_saturate_in_the_summary_and_the_rows() {
        let store = store();
        let now = T0 + 10 * MIN;
        let ack = ingest(
            &store,
            "edge-1",
            "edge",
            report(
                "acme",
                now,
                vec![
                    win(EPOCH, T0, "source:web", u64::MAX / 10),
                    {
                        let mut w = win(EPOCH, T0, "source:api", u64::MAX);
                        w.bytes = u64::MAX;
                        w
                    },
                    win(EPOCH, T0 + MIN, "source:web", u64::MAX),
                ],
            ),
            now,
        )
        .await
        .unwrap();
        assert_eq!(ack.stored, 3);
        let s = summary(
            &store,
            &v::GetUsageSummaryRequest {
                parent: "tenants/acme".into(),
                start_time: Some(timestamp(T0 - 3_600_000)),
                end_time: Some(timestamp(T0 + 3_600_000 * 4)),
                filter: String::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!((s.received_events, s.received_bytes), (u64::MAX, u64::MAX));
        assert_eq!(total(&store).await, (u64::MAX, 3));
    }

    #[test]
    fn a_time_past_what_a_u64_of_milliseconds_holds_saturates() {
        let at = |seconds, nanos| millis(Some(&prost_types::Timestamp { seconds, nanos }));
        assert_eq!(at(i64::MAX, 999_999_999), u64::MAX);
        assert_eq!(at(i64::MIN, -1), 0);
        assert_eq!(at(0, i32::MIN), 0);
        assert_eq!(at(1, 500_000_000), 1500);
    }

    proptest::proptest! {
        /// Whatever a node sends (any time, any alignment, any counter), ingest does not panic and
        /// accounts for every window exactly once: stored, duplicate or refused.
        #[test]
        fn ingest_accounts_for_every_window_whatever_the_times_and_counters(
            windows in proptest::collection::vec(
                (
                    proptest::prop_oneof![
                        proptest::prelude::any::<i64>(),
                        (0i64..i64::MAX / 60).prop_map(|k| k * 60),
                        (0i64..4_000_000_000).prop_map(|k| k / 60 * 60),
                    ],
                    proptest::prelude::any::<i32>(),
                    proptest::sample::select(vec![1u32, 2, 5, 12, 60]),
                    proptest::prelude::any::<u64>(),
                    proptest::prelude::any::<u64>(),
                ),
                1..40,
            ),
            sent in proptest::prelude::any::<i64>(),
            now in 0u64..u64::MAX / 2,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
            rt.block_on(async {
                let store = store();
                let n = windows.len() as u32;
                let windows: Vec<p::UsageWindow> = windows
                    .into_iter()
                    .map(|(seconds, nanos, window_seconds, events, bytes)| {
                        let mut w = win(EPOCH, 0, "source:web", 0);
                        w.window_start = Some(prost_types::Timestamp { seconds, nanos });
                        w.window_seconds = window_seconds;
                        w.events = events;
                        w.bytes = bytes;
                        w
                    })
                    .collect();
                let mut r = report("acme", 0, windows);
                r.node_sent_at = Some(prost_types::Timestamp { seconds: sent, nanos: 0 });
                let ack = ingest(&store, "edge-1", "edge", r, now).await.unwrap();
                let refused: u32 = ack.rejections.iter().map(|x| x.windows).sum();
                proptest::prop_assert_eq!(ack.stored + ack.duplicate + refused, n);
                Ok(())
            })?;
        }

        /// A sum of counters is the exact sum, or `u64::MAX` when that does not fit.
        #[test]
        fn aggregates_are_the_exact_sum_or_saturate(
            counters in proptest::collection::vec(
                (proptest::prelude::any::<u64>(), proptest::prelude::any::<u64>()),
                1..30,
            ),
        ) {
            let seen: Vec<Seen> = counters
                .iter()
                .map(|(events, bytes)| Seen {
                    node: "n".into(),
                    group: "g".into(),
                    received_ms: u64::MAX,
                    epoch: EPOCH.into(),
                    start_ms: u64::MAX,
                    seconds: 60,
                    kind: p::UsageKind::UsageKindSourceReceived,
                    stage: "s".into(),
                    reason: String::new(),
                    events: *events,
                    bytes: *bytes,
                })
                .collect();
            let rows = aggregate(&seen, &Filter::default(), &[]);
            let sum = |f: fn(&(u64, u64)) -> u64| {
                u64::try_from(counters.iter().map(|c| u128::from(f(c))).sum::<u128>())
                    .unwrap_or(u64::MAX)
            };
            let total = rows.values().next().unwrap();
            proptest::prop_assert_eq!(total.events, sum(|c| c.0));
            proptest::prop_assert_eq!(total.bytes, sum(|c| c.1));
        }
    }

    #[tokio::test]
    async fn windows_either_side_of_a_month_boundary_belong_to_their_own_day_and_object() {
        let store = store();
        // 2024-01-31 23:59 and 2024-02-01 00:00 UTC.
        let (jan, feb) = (1_706_745_540_000, 1_706_745_600_000);
        let now = feb + 10 * MIN;
        ingest(
            &store,
            "edge-1",
            "edge",
            report(
                "acme",
                now,
                vec![
                    win(EPOCH, jan, "source:web", 3),
                    win(EPOCH, feb, "source:web", 4),
                ],
            ),
            now,
        )
        .await
        .unwrap();
        let mut req = request(&[v::UsageGroupBy::UsageGroupByDay]);
        req.start_time = Some(timestamp(jan - 3_600_000));
        req.end_time = Some(timestamp(feb + 3_600_000));
        let rows = list(&store, &req).await.unwrap().rows;
        let days: Vec<(i64, u64)> = rows
            .iter()
            .map(|r| (r.window_start.as_ref().unwrap().seconds, r.events))
            .collect();
        assert_eq!(days, vec![(1_706_659_200, 3), (1_706_745_600, 4)]);
        assert_eq!(
            store
                .object_names("usage/tenant=acme/dt=2024-01-31/hour=23")
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store
                .object_names("usage/tenant=acme/dt=2024-02-01/hour=00")
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn clock_skew_is_counted_and_no_time_is_rewritten() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let store = store();
        // The node believes it is an hour later than the control plane does.
        let now = T0 + 5 * MIN;
        let sent = now + 3_600_000;
        ingest(
            &store,
            "edge-1",
            "edge",
            report("acme", sent, vec![win(EPOCH, T0, "source:web", 9)]),
            now,
        )
        .await
        .unwrap();
        assert!(
            handle
                .render()
                .contains("tributary_usage_clock_skew_total 1"),
            "{}",
            handle.render()
        );
        let rows = list(&store, &request(&[v::UsageGroupBy::UsageGroupByWindow]))
            .await
            .unwrap()
            .rows;
        assert_eq!(
            rows[0].window_start.as_ref().unwrap().seconds as u64 * 1000,
            T0
        );
        let name = store
            .object_names(&format!(
                "usage/tenant=acme/{}",
                tributary_kernel::partition(T0)
            ))
            .await
            .unwrap();
        let object = store
            .read_object::<p::UsageObject>(&format!(
                "usage/tenant=acme/{}/{}",
                tributary_kernel::partition(T0),
                name[0]
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(millis(object.received_at.as_ref()), now);
        assert_eq!(millis(object.node_sent_at.as_ref()), sent);
    }

    #[tokio::test]
    async fn lateness_is_counted_by_bucket() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let store = store();
        let now = T0 + 3 * 3_600_000;
        let w = vec![
            win(EPOCH, T0, "source:web", 1),
            win(EPOCH, now - 2 * MIN, "source:web", 1),
        ];
        ingest(&store, "edge-1", "edge", report("acme", now, w), now)
            .await
            .unwrap();
        let text = handle.render();
        assert!(
            text.contains(r#"tributary_usage_windows_late_total{bucket="under_1d"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"tributary_usage_windows_late_total{bucket="on_time"} 1"#),
            "{text}"
        );
    }

    #[tokio::test]
    async fn pages_are_stable_complete_and_follow_the_filter() {
        let store = store();
        let windows: Vec<_> = (0..25)
            .map(|i| win(EPOCH, T0, &format!("source:s{i:02}"), i + 1))
            .collect();
        ingest(
            &store,
            "edge-1",
            "edge",
            report("acme", T0 + MIN, windows),
            T0 + MIN,
        )
        .await
        .unwrap();
        let mut req = request(&[v::UsageGroupBy::UsageGroupByStage]);
        req.page_size = 10;
        let mut seen = Vec::new();
        let mut pages = 0;
        loop {
            let page = list(&store, &req).await.unwrap();
            pages += 1;
            seen.extend(page.rows.iter().map(|r| r.stage.clone()));
            if page.next_page_token.is_empty() {
                break;
            }
            req.page_token = page.next_page_token;
        }
        assert_eq!(pages, 3);
        let want: Vec<String> = (0..25).map(|i| format!("source:s{i:02}")).collect();
        assert_eq!(seen, want);
        // Newest-last is the default; desc is the exact reverse.
        let mut desc = request(&[v::UsageGroupBy::UsageGroupByStage]);
        desc.order_by = "desc".into();
        let rows = list(&store, &desc).await.unwrap().rows;
        assert_eq!(rows.first().unwrap().stage, "source:s24");
        // A filter keeps only matching windows.
        let mut f = request(&[]);
        f.filter = r#"stage = "source:s03" AND group = edge AND kind = SOURCE_RECEIVED"#.into();
        assert_eq!(list(&store, &f).await.unwrap().rows[0].events, 4);
        f.filter = r#"group = "other""#.into();
        assert!(list(&store, &f).await.unwrap().rows.is_empty());
    }

    #[tokio::test]
    async fn a_page_token_only_works_for_the_request_that_made_it() {
        let store = store();
        let windows: Vec<_> = (0..3)
            .map(|i| win(EPOCH, T0, &format!("source:s{i}"), 1))
            .collect();
        ingest(
            &store,
            "edge-1",
            "edge",
            report("acme", T0 + MIN, windows),
            T0 + MIN,
        )
        .await
        .unwrap();
        let mut req = request(&[v::UsageGroupBy::UsageGroupByStage]);
        req.page_size = 1;
        let token = list(&store, &req).await.unwrap().next_page_token;
        assert!(!token.is_empty());
        req.filter = "stage = source:s2".into();
        req.page_token = token.clone();
        assert!(matches!(
            list(&store, &req).await,
            Err(UsageError::Invalid { .. })
        ));
        req.filter.clear();
        req.page_token = "zz".into();
        assert!(matches!(
            list(&store, &req).await,
            Err(UsageError::Invalid { .. })
        ));
    }

    #[test]
    fn filters_parse_the_documented_terms_and_refuse_the_rest() {
        let f = Filter::parse(
            r#"group = "a b" and node=n1 AND kind = USAGE_KIND_DROPPED AND reason = x"#,
        )
        .unwrap();
        assert_eq!(f.group.as_deref(), Some("a b"));
        assert_eq!(f.node.as_deref(), Some("n1"));
        assert_eq!(f.kind, Some(p::UsageKind::UsageKindDropped));
        assert_eq!(f.reason.as_deref(), Some("x"));
        assert_eq!(Filter::parse("  ").unwrap(), Filter::default());
        for bad in [
            "color = red",
            "group",
            "group = ",
            r#"group = "open"#,
            "group = a OR node = b",
            "group = a AND group = b",
            "kind = NOPE",
            "group = a AND",
        ] {
            assert!(Filter::parse(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn ranges_are_checked() {
        let store = store();
        let mut req = request(&[]);
        req.end_time = req.start_time;
        assert!(matches!(
            list(&store, &req).await,
            Err(UsageError::Invalid { .. })
        ));
        req.end_time = Some(timestamp(T0 + 33 * 86_400_000));
        assert!(matches!(
            list(&store, &req).await,
            Err(UsageError::Invalid { .. })
        ));
    }

    #[tokio::test]
    async fn the_summary_totals_each_kind_and_names_the_first_and_last_window() {
        let store = store();
        let mut sink = win(EPOCH, T0 + MIN, "sink:out", 8);
        sink.dimension.as_mut().unwrap().kind = p::UsageKind::UsageKindSinkSent as i32;
        let mut dropped = win(EPOCH, T0 + 2 * MIN, "source:web", 2);
        dropped.dimension.as_mut().unwrap().kind = p::UsageKind::UsageKindDropped as i32;
        dropped.dimension.as_mut().unwrap().reason = "filtered".into();
        let now = T0 + 3 * MIN;
        ingest(
            &store,
            "edge-1",
            "edge",
            report(
                "acme",
                now,
                vec![win(EPOCH, T0, "source:web", 10), sink, dropped],
            ),
            now,
        )
        .await
        .unwrap();
        let s = summary(
            &store,
            &v::GetUsageSummaryRequest {
                parent: "tenants/acme".into(),
                start_time: Some(timestamp(T0 - MIN)),
                end_time: Some(timestamp(T0 + 10 * MIN)),
                filter: String::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!((s.received_events, s.received_bytes), (10, 100));
        assert_eq!(
            (s.sent_events, s.dropped_events, s.dead_lettered_events),
            (8, 2, 0)
        );
        assert_eq!(s.windows, 3);
        assert_eq!(millis(s.first_window.as_ref()), T0);
        assert_eq!(millis(s.last_window.as_ref()), T0 + 2 * MIN);
    }

    /// Nodes report concurrently, and each resends every report (a lost acknowledgement), while a
    /// reader totals the range. The total a reader sees never goes down, and the final total counts
    /// each window once however often it was sent.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reports_and_resends_never_lower_what_a_reader_sees() {
        const NODES: u64 = 4;
        const WINDOWS: u64 = 12;
        let store = store();
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = {
            let (store, done) = (store.clone(), done.clone());
            tokio::spawn(async move {
                let mut last = (0, 0);
                while !done.load(std::sync::atomic::Ordering::SeqCst) {
                    let now = total(&store).await;
                    assert!(now.0 >= last.0 && now.1 >= last.1, "{last:?} then {now:?}");
                    last = now;
                    tokio::task::yield_now().await;
                }
            })
        };
        let senders: Vec<_> = (0..NODES)
            .map(|n| {
                let store = store.clone();
                tokio::spawn(async move {
                    let epoch = format!("01ARZ3NDEKTSV4RRFFQ69G5F{n:02}");
                    for round in 0..2 {
                        for i in 0..WINDOWS {
                            let w = win(&epoch, T0 + i * MIN, "source:web", 10);
                            let now = T0 + (WINDOWS + 1) * MIN;
                            let ack = ingest(
                                &store,
                                &format!("n{n}"),
                                "edge",
                                report("acme", now, vec![w]),
                                now,
                            )
                            .await
                            .unwrap();
                            // The second round is the resend: every window is already stored.
                            assert_eq!((ack.stored, ack.duplicate), (1 - round, round));
                        }
                    }
                })
            })
            .collect();
        for s in senders {
            s.await.unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        reader.await.unwrap();
        assert_eq!(total(&store).await, (NODES * WINDOWS * 10, NODES * WINDOWS));
    }
}
