// SPDX-License-Identifier: AGPL-3.0-or-later

//! The Prometheus scrape source: a pull loop, one fetch per target per interval.
//!
//! Theory of operation. Targets are fetched one after another, starting right away and then every
//! interval (a round that overruns delays the next one instead of piling up). A response is read
//! in chunks up to the size limit, parsed by `prometheus_text` and handed to the node in batches;
//! while the pipeline is full the loop waits, so a slow node scrapes less often rather than
//! buffering. A failed fetch is logged, counted (`tributary_source_scrapes_total{result="error"}`)
//! and retried at the next interval. There is no checkpoint: a scrape is a snapshot, and the
//! counters in it are cumulative, so a missed round loses resolution, not totals.

use super::out::{now_nanos, Out};
use crate::adapters::source::BatchSink;
use crate::telemetry::{events_dropped, events_in, source_scrape};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tributary_kernel::prometheus_text::{parse, Kind as SampleKind, Sample};
use tributary_kernel::DropReason;
use tributary_proto::event::v1::{metric::Kind, value::Kind as ValueKind, Event, Metric, Value};

/// Events in one batch.
const MAX_BATCH: usize = 1000;

/// What a scrape source needs to run.
#[derive(Clone)]
pub(crate) struct Settings {
    pub(crate) targets: Vec<reqwest::Url>,
    pub(crate) interval: Duration,
    pub(crate) timeout: Duration,
    pub(crate) max_body: usize,
    pub(crate) labels: HashMap<String, String>,
}

fn text(s: &str) -> Value {
    Value {
        kind: Some(ValueKind::StringValue(s.to_owned())),
    }
}

/// One sample as a metric event.
fn event(s: Sample, target: &str, extra: &HashMap<String, String>, scraped: u64) -> Event {
    let mut attributes: HashMap<String, Value> =
        extra.iter().map(|(k, v)| (k.clone(), text(v))).collect();
    for (k, v) in &s.labels {
        attributes.insert(k.clone(), text(v));
    }
    attributes.insert("server.address".to_owned(), text(target));
    Event {
        time_unix_nano: s
            .timestamp_ms
            .and_then(|ms| u64::try_from(ms).ok())
            .map_or(scraped, |ms| ms.saturating_mul(1_000_000)),
        observed_time_unix_nano: scraped,
        attributes,
        metric: Some(Metric {
            name: s.name,
            unit: String::new(),
            kind: match s.kind {
                SampleKind::Gauge => Kind::KindGauge,
                SampleKind::Counter => Kind::KindCounter,
            } as i32,
            value: s.value,
        }),
        ..Default::default()
    }
}

/// Why a fetch failed.
#[derive(Debug, thiserror::Error)]
enum FetchError {
    #[error("{0}")]
    Http(#[from] reqwest::Error),
    #[error("response is larger than {0} bytes")]
    TooLarge(usize),
    #[error("response is not UTF-8 text")]
    NotText,
}

async fn fetch(
    client: &reqwest::Client,
    url: &reqwest::Url,
    max: usize,
) -> Result<String, FetchError> {
    let mut response = client.get(url.clone()).send().await?.error_for_status()?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len() + chunk.len() > max {
            return Err(FetchError::TooLarge(max));
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|_| FetchError::NotText)
}

/// Scrapes until the task is dropped.
pub(crate) async fn run(source: String, settings: Settings, sink: Arc<dyn BatchSink>) {
    let out = Out::new(source, sink);
    let client = match reqwest::Client::builder().timeout(settings.timeout).build() {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(source = %out.source, error = %e, "scrape client cannot be built");
            return;
        }
    };
    let mut tick = tokio::time::interval(settings.interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        for url in &settings.targets {
            let target = match url.port() {
                Some(p) => format!("{}:{p}", url.host_str().unwrap_or_default()),
                None => url.host_str().unwrap_or_default().to_owned(),
            };
            let body = match fetch(&client, url, settings.max_body).await {
                Ok(b) => {
                    source_scrape(&out.source, true);
                    b
                }
                Err(e) => {
                    tracing::warn!(source = %out.source, target = %url, error = %e, "scrape failed");
                    source_scrape(&out.source, false);
                    continue;
                }
            };
            let parsed = parse(&body);
            if parsed.invalid > 0 {
                tracing::warn!(source = %out.source, target = %url, lines = parsed.invalid, "unparseable lines in a scrape");
                events_in(&out.stage, parsed.invalid);
                events_dropped(&out.stage, DropReason::DropReasonInvalid, parsed.invalid);
            }
            let scraped = now_nanos();
            let mut events: Vec<Event> = parsed
                .samples
                .into_iter()
                .map(|s| event(s, &target, &settings.labels, scraped))
                .collect();
            while !events.is_empty() {
                let rest = events.split_off(events.len().min(MAX_BATCH));
                if !out.deliver(std::mem::replace(&mut events, rest)).await {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tributary_kernel::prometheus_text::parse;

    #[test]
    fn a_sample_becomes_a_metric_event_with_labels_and_the_target() {
        let p = parse("# TYPE jobs_total counter\njobs_total{queue=\"a\"} 7 1700000000000\n");
        let extra = HashMap::from([("env".to_owned(), "prod".to_owned())]);
        let e = event(p.samples.into_iter().next().unwrap(), "app:9100", &extra, 5);
        let m = e.metric.unwrap();
        assert_eq!(
            (m.name.as_str(), m.kind, m.value),
            ("jobs_total", Kind::KindCounter as i32, 7.0)
        );
        assert_eq!(e.time_unix_nano, 1_700_000_000_000_000_000);
        assert_eq!(e.observed_time_unix_nano, 5);
        for (k, v) in [
            ("queue", "a"),
            ("env", "prod"),
            ("server.address", "app:9100"),
        ] {
            assert_eq!(e.attributes[k], text(v), "{k}");
        }
    }

    #[test]
    fn a_sample_without_a_timestamp_takes_the_scrape_time() {
        let p = parse("up 1\n");
        let e = event(
            p.samples.into_iter().next().unwrap(),
            "t",
            &HashMap::new(),
            99,
        );
        assert_eq!(e.time_unix_nano, 99);
    }
}
