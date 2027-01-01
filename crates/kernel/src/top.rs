// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Turns two scrapes of a node's standard series into the per-stage picture `tributary top`
//! prints: rates, drops by reason, queue depth and age, latency quantiles, saturation and the
//! bottleneck; and for a leader the heartbeat rate, latency and shed counts.
//!
//! # Theory of operation
//! Everything is a function of `(previous scrape, current scrape, interval)`; the caller measures
//! the interval, so tests inject it and no clock is read. Series names are the ones in
//! `docs/operations.md`; nothing here is a second metrics format. Saturation is the busy fraction:
//! seconds of work done per second of wall time, from the `_sum` of the stage's duration
//! histogram, divided by the number of copies of a sharded pipeline. The bottleneck is the stage
//! with the highest saturation (a stage that is never idle limits the flow); sources have no
//! saturation, so they are never named, and an idle node has no bottleneck.

use crate::scrape::{quantile, Scrape};
use std::time::Duration;

const RECEIVED: &str = "tributary_events_received_total";
const SENT: &str = "tributary_events_sent_total";
const DROPPED: &str = "tributary_events_dropped_total";
const BYTES_SENT: &str = "tributary_bytes_sent_total";
const BYTES_RECEIVED: &str = "tributary_bytes_received_total";
const PIPELINE_BATCHES: &str = "tributary_pipeline_batches_total";
const PROCESS_SECONDS: &str = "tributary_stage_process_duration_seconds";
const PROCESS_SECONDS_COUNT: &str = "tributary_stage_process_duration_seconds_count";
const SINK_WRITE_SECONDS: &str = "tributary_sink_write_duration_seconds";
const SINK_QUEUED: &str = "tributary_sink_queued_events";
const SINK_QUEUE_AGE: &str = "tributary_sink_queue_age_seconds";
const SCRAPES: &str = "tributary_source_scrapes_total";
const HEARTBEATS: &str = "tributary_fleet_heartbeats_received_total";
const HEARTBEAT_SHED: &str = "tributary_fleet_heartbeats_throttled_total";
const HEARTBEAT_SECONDS: &str = "tributary_leader_heartbeat_duration_seconds";
const ADMIN_THROTTLED: &str = "tributary_admin_throttled_total";

/// Where a stage sits in the data path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum StageKind {
    /// Accepts events (`source:<id>`).
    Source,
    /// Runs transforms (`pipeline:<id>`).
    Pipeline,
    /// Delivers events (`sink:<id>`).
    Sink,
    /// Any other accounting label (for example `node`).
    Other,
}

impl StageKind {
    fn of(stage: &str) -> Self {
        match stage.split_once(':').map(|(k, _)| k) {
            Some("source") => Self::Source,
            Some("pipeline") => Self::Pipeline,
            Some("sink") => Self::Sink,
            _ => Self::Other,
        }
    }
}

/// One stage over the interval.
#[derive(Debug, Clone, PartialEq)]
pub struct StageReport {
    /// The `stage` label.
    pub stage: String,
    /// Where it sits in the path.
    pub kind: StageKind,
    /// Events completed per second.
    pub events_per_s: f64,
    /// Bytes per second, for stages that count bytes (sources and sinks).
    pub bytes_per_s: Option<f64>,
    /// Failed writes (sinks) or failed scrapes (pull sources) per second.
    pub errors_per_s: Option<f64>,
    /// Drops per second by reason, nonzero only, ordered by reason.
    pub drops: Vec<(String, f64)>,
    /// Events accepted into the sink queue and not yet delivered (sinks).
    pub queue_depth: Option<f64>,
    /// Age in seconds of the oldest undelivered batch the sink last tried (sinks).
    pub queue_age_s: Option<f64>,
    /// Median latency of the stage's work in seconds.
    pub p50_s: Option<f64>,
    /// 99th percentile latency of the stage's work in seconds.
    pub p99_s: Option<f64>,
    /// Busy fraction: 1.0 means one worker never idle.
    pub saturation: Option<f64>,
}

/// The control plane's heartbeat handling over the interval.
#[derive(Debug, Clone, PartialEq)]
pub struct LeaderReport {
    /// Heartbeats answered per second.
    pub heartbeats_per_s: f64,
    /// 99th percentile time to answer one, in seconds.
    pub p99_s: Option<f64>,
    /// Busy fraction of the heartbeat handler.
    pub saturation: f64,
    /// Heartbeats refused for load in the interval, per second.
    pub shed_per_s: f64,
    /// Heartbeats refused for load since the process started.
    pub shed_total: f64,
    /// Admin requests refused by the tenant quota since the process started.
    pub throttled_total: f64,
}

/// What `tributary top` shows.
#[derive(Debug, Clone, PartialEq)]
pub struct Report {
    /// Stages in flow order (sources, pipelines, sinks).
    pub stages: Vec<StageReport>,
    /// The stage that limits the flow, if any.
    pub bottleneck: Option<String>,
    /// Present on a control-plane node.
    pub leader: Option<LeaderReport>,
}

/// The report for the interval between two scrapes of one node.
pub fn report(prev: &Scrape, cur: &Scrape, interval: Duration) -> Report {
    let secs = interval.as_secs_f64().max(f64::EPSILON);
    let mut names: Vec<String> = [RECEIVED, SENT, DROPPED, SINK_QUEUED, PROCESS_SECONDS_COUNT]
        .iter()
        .flat_map(|n| cur.label_values(n, "stage"))
        .collect();
    names.sort_by(|a, b| (StageKind::of(a), a).cmp(&(StageKind::of(b), b)));
    names.dedup();
    let stages: Vec<StageReport> = names
        .iter()
        .map(|s| stage_report(prev, cur, s, secs))
        .collect();
    let bottleneck = bottleneck(&stages);
    let leader = cur.has(HEARTBEATS).then(|| {
        let beats = cur.increase(prev, HEARTBEATS, &[]);
        let busy = cur.increase(prev, &format!("{HEARTBEAT_SECONDS}_sum"), &[]) / secs;
        LeaderReport {
            heartbeats_per_s: beats / secs,
            p99_s: quantile(&cur.bucket_increase(prev, HEARTBEAT_SECONDS, &[]), 0.99),
            saturation: busy,
            shed_per_s: cur.increase(prev, HEARTBEAT_SHED, &[]) / secs,
            shed_total: cur.sum(HEARTBEAT_SHED, &[]),
            throttled_total: cur.sum(ADMIN_THROTTLED, &[]),
        }
    });
    Report {
        stages,
        bottleneck,
        leader,
    }
}

fn stage_report(prev: &Scrape, cur: &Scrape, stage: &str, secs: f64) -> StageReport {
    let kind = StageKind::of(stage);
    let by_stage = [("stage", stage)];
    let rate = |name: &str| cur.increase(prev, name, &by_stage) / secs;
    let counted = |name: &str| cur.series(name, &by_stage).next().is_some();
    let histogram = match kind {
        StageKind::Pipeline => Some(PROCESS_SECONDS),
        StageKind::Sink => Some(SINK_WRITE_SECONDS),
        StageKind::Source | StageKind::Other => None,
    };
    let buckets = histogram.map(|h| cur.bucket_increase(prev, h, &by_stage));
    // One batch counter series per copy of a sharded pipeline.
    let shards = match kind {
        StageKind::Pipeline => cur.series(PIPELINE_BATCHES, &by_stage).count().max(1),
        StageKind::Source | StageKind::Sink | StageKind::Other => 1,
    };
    let source_id = stage.strip_prefix("source:").unwrap_or(stage);
    let errors = match kind {
        StageKind::Sink => Some(
            cur.increase(
                prev,
                &format!("{SINK_WRITE_SECONDS}_count"),
                &[("stage", stage), ("result", "error")],
            ) / secs,
        ),
        StageKind::Source
            if cur
                .series(SCRAPES, &[("source", source_id)])
                .next()
                .is_some() =>
        {
            Some(cur.increase(prev, SCRAPES, &[("source", source_id), ("result", "error")]) / secs)
        }
        StageKind::Source | StageKind::Pipeline | StageKind::Other => None,
    };
    let mut drops: Vec<(String, f64)> = cur
        .label_values(DROPPED, "reason")
        .into_iter()
        .map(|r| {
            let n = cur.increase(prev, DROPPED, &[("stage", stage), ("reason", &r)]) / secs;
            (r, n)
        })
        .filter(|(_, n)| *n > 0.0)
        .collect();
    drops.sort_by(|a, b| a.0.cmp(&b.0));
    let busy = histogram.map(|h| cur.increase(prev, &format!("{h}_sum"), &by_stage) / secs);
    let gauge = |name: &str| cur.series(name, &by_stage).next().map(|s| s.value);
    StageReport {
        stage: stage.to_owned(),
        kind,
        events_per_s: rate(SENT),
        bytes_per_s: match kind {
            StageKind::Source if counted(BYTES_RECEIVED) => Some(rate(BYTES_RECEIVED)),
            StageKind::Sink if counted(BYTES_SENT) => Some(rate(BYTES_SENT)),
            StageKind::Source | StageKind::Pipeline | StageKind::Sink | StageKind::Other => None,
        },
        errors_per_s: errors,
        drops,
        queue_depth: gauge(SINK_QUEUED),
        queue_age_s: gauge(SINK_QUEUE_AGE),
        p50_s: buckets.as_ref().and_then(|b| quantile(b, 0.5)),
        p99_s: buckets.as_ref().and_then(|b| quantile(b, 0.99)),
        saturation: busy.map(|b| b / shards as f64),
    }
}

/// The busiest stage; ties go to the later stage in flow order (closer to the sink), because a
/// saturated stage backs up the ones before it.
fn bottleneck(stages: &[StageReport]) -> Option<String> {
    stages
        .iter()
        .filter_map(|s| s.saturation.filter(|b| *b > 0.0).map(|b| (b, s)))
        .fold(
            None,
            |best: Option<(f64, &StageReport)>, (b, s)| match best {
                Some((top, _)) if top > b => best,
                _ => Some((b, s)),
            },
        )
        .map(|(_, s)| s.stage.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prometheus_text::Sample;
    use proptest::prelude::*;

    fn text(events: f64, busy_pipeline: f64, busy_sink: f64) -> Scrape {
        Scrape::parse(&format!(
            r#"tributary_events_received_total{{stage="source:in"}} {events}
tributary_events_sent_total{{stage="source:in"}} {events}
tributary_bytes_received_total{{stage="source:in"}} {b}
tributary_events_received_total{{stage="pipeline:main"}} {events}
tributary_events_sent_total{{stage="pipeline:main"}} {events}
tributary_events_dropped_total{{stage="pipeline:main",reason="filtered"}} {d}
tributary_pipeline_batches_total{{stage="pipeline:main",shard="0"}} 1
tributary_pipeline_batches_total{{stage="pipeline:main",shard="1"}} 1
tributary_stage_process_duration_seconds_bucket{{stage="pipeline:main",le="0.01"}} {events}
tributary_stage_process_duration_seconds_bucket{{stage="pipeline:main",le="+Inf"}} {events}
tributary_stage_process_duration_seconds_sum{{stage="pipeline:main"}} {busy_pipeline}
tributary_events_received_total{{stage="sink:file"}} {events}
tributary_events_sent_total{{stage="sink:file"}} {events}
tributary_bytes_sent_total{{stage="sink:file"}} {b}
tributary_sink_queued_events{{stage="sink:file"}} 7
tributary_sink_queue_age_seconds{{stage="sink:file"}} 1.5
tributary_sink_write_duration_seconds_bucket{{stage="sink:file",result="ok",le="0.05"}} {events}
tributary_sink_write_duration_seconds_bucket{{stage="sink:file",result="ok",le="+Inf"}} {events}
tributary_sink_write_duration_seconds_count{{stage="sink:file",result="error"}} {e}
tributary_sink_write_duration_seconds_sum{{stage="sink:file",result="ok"}} {busy_sink}
"#,
            b = events * 100.0,
            d = events / 10.0,
            e = events / 100.0,
        ))
        .unwrap()
    }

    #[test]
    fn two_scrapes_give_rates_latency_saturation_and_the_bottleneck() {
        let a = text(1000.0, 1.0, 2.0);
        // 10 s later: 5000 more events; the pipeline worked 8 s (4 s per copy of two), the sink 9 s.
        let b = text(6000.0, 9.0, 11.0);
        let r = report(&a, &b, Duration::from_secs(10));
        let names: Vec<_> = r.stages.iter().map(|s| s.stage.as_str()).collect();
        assert_eq!(names, ["source:in", "pipeline:main", "sink:file"]);
        let src = &r.stages[0];
        assert_eq!(src.events_per_s, 500.0);
        assert_eq!(src.bytes_per_s, Some(50_000.0));
        assert_eq!(src.saturation, None);
        let pipe = &r.stages[1];
        assert_eq!(pipe.drops, vec![("filtered".to_owned(), 50.0)]);
        assert!((pipe.saturation.unwrap() - 0.4).abs() < 1e-9);
        // All 5000 observations are in (0, 0.01]: median is half-way through the bucket.
        assert!((pipe.p50_s.unwrap() - 0.005).abs() < 1e-9);
        let sink = &r.stages[2];
        assert!((sink.saturation.unwrap() - 0.9).abs() < 1e-9);
        assert_eq!(sink.errors_per_s, Some(5000.0 / 100.0 / 10.0));
        assert_eq!(sink.queue_depth, Some(7.0));
        assert_eq!(sink.queue_age_s, Some(1.5));
        assert_eq!(r.bottleneck.as_deref(), Some("sink:file"));
        assert_eq!(r.leader, None);
    }

    #[test]
    fn an_idle_node_has_no_bottleneck() {
        let a = text(1000.0, 1.0, 2.0);
        let r = report(&a, &a, Duration::from_secs(5));
        assert_eq!(r.bottleneck, None);
        assert!(r.stages.iter().all(|s| s.events_per_s == 0.0));
    }

    #[test]
    fn a_leader_reports_heartbeats_latency_and_shedding() {
        let leader = |beats: f64, shed: f64, busy: f64, fast: f64| {
            Scrape::from_samples(vec![
                Sample::new("tributary_fleet_heartbeats_received_total", &[], beats),
                Sample::new("tributary_fleet_heartbeats_throttled_total", &[], shed),
                Sample::new("tributary_admin_throttled_total", &[("method", "a")], 3.0),
                Sample::new("tributary_admin_throttled_total", &[("method", "b")], 4.0),
                Sample::new(
                    "tributary_leader_heartbeat_duration_seconds_bucket",
                    &[("le", "0.001")],
                    fast,
                ),
                Sample::new(
                    "tributary_leader_heartbeat_duration_seconds_bucket",
                    &[("le", "+Inf")],
                    beats,
                ),
                Sample::new("tributary_leader_heartbeat_duration_seconds_sum", &[], busy),
            ])
        };
        let r = report(
            &leader(100.0, 0.0, 0.1, 100.0),
            &leader(1100.0, 50.0, 2.1, 1090.0),
            Duration::from_secs(10),
        );
        let l = r.leader.unwrap();
        assert_eq!(l.heartbeats_per_s, 100.0);
        assert!((l.saturation - 0.2).abs() < 1e-9);
        assert_eq!(l.shed_per_s, 5.0);
        assert_eq!(l.shed_total, 50.0);
        assert_eq!(l.throttled_total, 7.0);
        // 990 of 1000 in the first bucket, so the 99th percentile is its upper bound.
        assert_eq!(l.p99_s, Some(0.001));
    }

    #[test]
    fn a_failing_pull_source_shows_its_scrape_errors() {
        let s = |ok: f64, err: f64| {
            Scrape::from_samples(vec![
                Sample::new(
                    "tributary_events_received_total",
                    &[("stage", "source:prom")],
                    ok,
                ),
                Sample::new(
                    "tributary_source_scrapes_total",
                    &[("source", "prom"), ("result", "ok")],
                    ok,
                ),
                Sample::new(
                    "tributary_source_scrapes_total",
                    &[("source", "prom"), ("result", "error")],
                    err,
                ),
            ])
        };
        let r = report(&s(1.0, 0.0), &s(2.0, 5.0), Duration::from_secs(5));
        assert_eq!(r.stages[0].errors_per_s, Some(1.0));
    }

    proptest! {
        /// Oracle: the bottleneck is an argmax over the stages' own saturation values, computed
        /// here from the generated busy seconds, not by the code under test.
        #[test]
        fn the_bottleneck_is_the_busiest_stage(
            p in 0.0f64..100.0, k in 0.0f64..100.0, secs in 1u64..60,
        ) {
            let a = text(0.0, 0.0, 0.0);
            let b = text(10.0, p, k);
            let r = report(&a, &b, Duration::from_secs(secs));
            // The pipeline has two copies, so its busy fraction is p / (2 * secs).
            let pipe = p / secs as f64 / 2.0;
            let sink = k / secs as f64;
            let want = if pipe <= 0.0 && sink <= 0.0 {
                None
            } else if pipe > sink {
                Some("pipeline:main")
            } else {
                Some("sink:file")
            };
            prop_assert_eq!(r.bottleneck.as_deref(), want);
        }

        #[test]
        fn rates_scale_inversely_with_the_interval(events in 0.0f64..1e6, secs in 1u64..600) {
            let a = text(0.0, 0.0, 0.0);
            let b = text(events, 0.0, 0.0);
            let r = report(&a, &b, Duration::from_secs(secs));
            prop_assert!((r.stages[0].events_per_s - events / secs as f64).abs() < 1e-6);
        }
    }
}
