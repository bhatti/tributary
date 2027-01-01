// SPDX-License-Identifier: AGPL-3.0-or-later

//! `tributary top`: where does a node spend its time? Reads the node's standard series twice (from
//! its `/metrics`, or from the Prometheus query API) and prints one row per stage. The numbers come
//! from `tributary_kernel::top_report`; this module fetches, measures the interval and formats.

use std::process::ExitCode;
use std::time::Duration;
use tributary_kernel::prometheus_text::Sample;
use tributary_kernel::{top_report, LeaderReport, Report, Scrape, StageReport};

const FAILED: u8 = 1;
/// A scrape that does not answer within this is an error, never a hang.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Where the series come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Source {
    /// A node's own `/metrics`: scraped twice, `interval` apart.
    Node(String),
    /// A Prometheus server: the same series read at two instants `interval` apart.
    Prometheus(String),
}

/// Why `top` could not produce a report.
#[derive(Debug, thiserror::Error)]
pub(crate) enum TopError {
    #[error("cannot reach {url}: {reason}")]
    Fetch { url: String, reason: String },
    #[error("{url} did not return metrics: {reason}")]
    Parse { url: String, reason: String },
}

/// The URL of a node's metrics: `host:port` or a full URL.
pub(crate) fn metrics_url(endpoint: &str) -> String {
    let base = if endpoint.contains("://") {
        endpoint.to_owned()
    } else {
        format!("http://{endpoint}")
    };
    if base.ends_with("/metrics") {
        base
    } else {
        format!("{}/metrics", base.trim_end_matches('/'))
    }
}

/// The instant-query URL for every `tributary_` series at `at_s` (Unix seconds).
pub(crate) fn query_url(base: &str, at_s: u64) -> String {
    format!(
        "{}/api/v1/query?query=%7B__name__%3D~%22tributary_.%2B%22%7D&time={at_s}",
        base.trim_end_matches('/')
    )
}

/// The samples of a Prometheus instant-query response (`data.result[]` of `metric` and `value`).
pub(crate) fn parse_query(body: &str) -> Result<Scrape, String> {
    let doc: serde_json::Value = serde_json::from_str(body).map_err(|e| e.to_string())?;
    if doc["status"] != "success" {
        return Err(format!(
            "query failed: {}",
            doc["error"].as_str().unwrap_or("no reason given")
        ));
    }
    let result = doc["data"]["result"]
        .as_array()
        .ok_or("no data.result in the response")?;
    let mut samples = Vec::with_capacity(result.len());
    for series in result {
        let metric = series["metric"]
            .as_object()
            .ok_or("a series has no metric")?;
        let name = metric
            .get("__name__")
            .and_then(|n| n.as_str())
            .ok_or("a series has no __name__")?;
        let labels: Vec<(&str, &str)> = metric
            .iter()
            .filter(|(k, _)| k.as_str() != "__name__")
            .filter_map(|(k, v)| v.as_str().map(|v| (k.as_str(), v)))
            .collect();
        let value = series["value"][1]
            .as_str()
            .and_then(|v| v.parse::<f64>().ok())
            .ok_or("a series has no numeric value")?;
        samples.push(Sample::new(name, &labels, value));
    }
    Ok(Scrape::from_samples(samples))
}

/// Where a body comes from: HTTP in production, a fake in tests that must not use the network.
pub(crate) trait Fetch {
    /// The body of `url`.
    async fn get(&self, url: &str) -> Result<String, TopError>;
}

impl Fetch for reqwest::Client {
    async fn get(&self, url: &str) -> Result<String, TopError> {
        let fetch = |reason: String| TopError::Fetch {
            url: url.to_owned(),
            reason,
        };
        let response = self
            .get(url)
            .send()
            .await
            .map_err(|e| fetch(e.to_string()))?;
        if !response.status().is_success() {
            return Err(fetch(format!("HTTP {}", response.status())));
        }
        response.text().await.map_err(|e| fetch(e.to_string()))
    }
}

/// Two scrapes `interval` apart, measured with the monotonic clock.
async fn sample(
    http: &impl Fetch,
    source: &Source,
    interval: Duration,
) -> Result<(Scrape, Scrape, Duration), TopError> {
    match source {
        Source::Node(endpoint) => {
            let url = metrics_url(endpoint);
            let parse = |body: String| {
                Scrape::parse(&body).map_err(|e| TopError::Parse {
                    url: url.clone(),
                    reason: e.to_string(),
                })
            };
            let first = parse(http.get(&url).await?)?;
            let started = tokio::time::Instant::now();
            tokio::time::sleep(interval).await;
            let second = parse(http.get(&url).await?)?;
            Ok((first, second, started.elapsed()))
        }
        Source::Prometheus(base) => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs());
            let at = |t: u64| async move {
                let url = query_url(base, t);
                parse_query(&http.get(&url).await?).map_err(|reason| TopError::Parse {
                    url: base.clone(),
                    reason,
                })
            };
            let before = at(now.saturating_sub(interval.as_secs())).await?;
            Ok((
                before,
                at(now).await?,
                Duration::from_secs(interval.as_secs()),
            ))
        }
    }
}

/// Prints one report (or, with `watch`, one every `watch` seconds until interrupted).
pub(crate) async fn run(source: Source, interval: Duration, watch: Option<Duration>) -> ExitCode {
    let http = match reqwest::Client::builder().timeout(REQUEST_TIMEOUT).build() {
        Ok(h) => h,
        Err(e) => {
            eprintln!("cannot build the HTTP client: {e}");
            return ExitCode::from(FAILED);
        }
    };
    watch_loop(&http, &source, interval, watch, |text| print!("{text}")).await
}

/// The loop of [`run`] over any [`Fetch`], printing through `out`. A node is scraped twice per
/// report, so its own wait paces the loop; a Prometheus query returns at once, so the loop waits
/// out the interval itself, or `--watch` would query the server in a tight loop.
async fn watch_loop(
    http: &impl Fetch,
    source: &Source,
    interval: Duration,
    watch: Option<Duration>,
    mut out: impl FnMut(&str),
) -> ExitCode {
    let every = watch.unwrap_or(interval);
    loop {
        match sample(http, source, every).await {
            Ok((before, after, took)) => out(&render(&top_report(&before, &after, took), took)),
            Err(e) => {
                eprintln!("{e}");
                return ExitCode::from(FAILED);
            }
        }
        if watch.is_none() {
            return ExitCode::SUCCESS;
        }
        if matches!(source, Source::Prometheus(_)) {
            tokio::time::sleep(every).await;
        }
    }
}

fn dash(v: Option<f64>, f: impl Fn(f64) -> String) -> String {
    v.map_or_else(|| "-".to_owned(), f)
}

fn millis(seconds: f64) -> String {
    format!("{:.2}", seconds * 1000.0)
}

fn rate(v: f64) -> String {
    if v >= 100.0 {
        format!("{v:.0}")
    } else {
        format!("{v:.1}")
    }
}

fn percent(v: f64) -> String {
    format!("{:.0}%", v * 100.0)
}

fn stage_row(s: &StageReport, bottleneck: Option<&str>) -> Vec<String> {
    let drops = if s.drops.is_empty() {
        "-".to_owned()
    } else {
        s.drops
            .iter()
            .map(|(r, n)| format!("{r}={}/s", rate(*n)))
            .collect::<Vec<_>>()
            .join(" ")
    };
    vec![
        s.stage.clone(),
        rate(s.events_per_s),
        dash(s.bytes_per_s, |b| format!("{:.2}", b / 1_048_576.0)),
        dash(s.errors_per_s, rate),
        drops,
        dash(s.queue_depth, |q| format!("{q:.0}")),
        dash(s.queue_age_s, |a| format!("{a:.1}")),
        dash(s.p50_s, millis),
        dash(s.p99_s, millis),
        dash(s.saturation, percent),
        if bottleneck == Some(s.stage.as_str()) {
            "<-- bottleneck".to_owned()
        } else {
            String::new()
        },
    ]
}

const HEADER: [&str; 11] = [
    "STAGE", "EVENTS/S", "MiB/S", "ERR/S", "DROPS", "QUEUE", "AGE(S)", "P50(MS)", "P99(MS)",
    "BUSY", "",
];

fn leader_line(l: &LeaderReport) -> String {
    format!(
        "leader: heartbeats {}/s, p99 {} ms, busy {}, shed {}/s (total {:.0}), admin throttled total {:.0}\n",
        rate(l.heartbeats_per_s),
        dash(l.p99_s, millis),
        percent(l.saturation),
        rate(l.shed_per_s),
        l.shed_total,
        l.throttled_total
    )
}

/// The table for a report measured over `interval`.
pub(crate) fn render(report: &Report, interval: Duration) -> String {
    let mut rows: Vec<Vec<String>> = vec![HEADER.iter().map(|h| (*h).to_owned()).collect()];
    rows.extend(
        report
            .stages
            .iter()
            .map(|s| stage_row(s, report.bottleneck.as_deref())),
    );
    let widths: Vec<usize> = (0..HEADER.len())
        .map(|c| rows.iter().map(|r| r[c].chars().count()).max().unwrap_or(0))
        .collect();
    let mut out = format!(
        "tributary top: rates over {:.1}s; BUSY is seconds of work per second (100% = one worker never idle)\n",
        interval.as_secs_f64()
    );
    for row in &rows {
        let line: Vec<String> = row
            .iter()
            .enumerate()
            .map(|(c, cell)| {
                if c == 0 || c == 4 {
                    format!("{cell:<w$}", w = widths[c])
                } else {
                    format!("{cell:>w$}", w = widths[c])
                }
            })
            .collect();
        out.push_str(line.join("  ").trim_end());
        out.push('\n');
    }
    if report.stages.is_empty() {
        out.push_str("no stages: the node has not started a pipeline\n");
    }
    match &report.bottleneck {
        Some(_) => {}
        None => out.push_str("no bottleneck: no stage did measurable work in the interval\n"),
    }
    if let Some(l) = &report.leader {
        out.push_str(&leader_line(l));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIRST: &str = r#"tributary_events_received_total{stage="source:in"} 0
tributary_events_sent_total{stage="source:in"} 0
tributary_events_sent_total{stage="pipeline:main"} 0
tributary_stage_process_duration_seconds_count{stage="pipeline:main"} 0
tributary_stage_process_duration_seconds_sum{stage="pipeline:main"} 0
tributary_events_sent_total{stage="sink:file"} 0
tributary_sink_queued_events{stage="sink:file"} 0
tributary_sink_write_duration_seconds_sum{stage="sink:file",result="ok"} 0
"#;
    const SECOND: &str = r#"tributary_events_received_total{stage="source:in"} 2000
tributary_events_sent_total{stage="source:in"} 2000
tributary_events_sent_total{stage="pipeline:main"} 2000
tributary_stage_process_duration_seconds_count{stage="pipeline:main"} 20
tributary_stage_process_duration_seconds_sum{stage="pipeline:main"} 0.5
tributary_stage_process_duration_seconds_bucket{stage="pipeline:main",le="0.05"} 20
tributary_stage_process_duration_seconds_bucket{stage="pipeline:main",le="+Inf"} 20
tributary_events_sent_total{stage="sink:file"} 2000
tributary_sink_queued_events{stage="sink:file"} 40
tributary_sink_write_duration_seconds_sum{stage="sink:file",result="ok"} 3.5
tributary_sink_write_duration_seconds_bucket{stage="sink:file",result="ok",le="0.5"} 20
tributary_sink_write_duration_seconds_bucket{stage="sink:file",result="ok",le="+Inf"} 20
"#;

    #[test]
    fn the_table_names_the_busiest_stage_and_is_stable() {
        let report = top_report(
            &Scrape::parse(FIRST).unwrap(),
            &Scrape::parse(SECOND).unwrap(),
            Duration::from_secs(5),
        );
        let text = render(&report, Duration::from_secs(5));
        let want = "\
tributary top: rates over 5.0s; BUSY is seconds of work per second (100% = one worker never idle)
STAGE          EVENTS/S  MiB/S  ERR/S  DROPS  QUEUE  AGE(S)  P50(MS)  P99(MS)  BUSY
source:in           400      -      -  -          -       -        -        -     -
pipeline:main       400      -      -  -          -       -    25.00    49.50   10%
sink:file           400      -    0.0  -         40       -   250.00   495.00   70%  <-- bottleneck
";
        assert_eq!(text, want);
    }

    #[test]
    fn a_node_that_did_nothing_says_so() {
        let a = Scrape::parse(FIRST).unwrap();
        let text = render(
            &top_report(&a, &a, Duration::from_secs(5)),
            Duration::from_secs(5),
        );
        assert!(text.contains("no bottleneck"), "{text}");
        assert!(!text.contains("<-- bottleneck"));
    }

    /// Serves fixed bodies, counts requests and fails from request `fail_at` on, which ends a
    /// watch loop deterministically.
    struct Fake {
        body: &'static str,
        requests: std::sync::atomic::AtomicUsize,
        fail_at: usize,
    }

    impl Fetch for Fake {
        async fn get(&self, url: &str) -> Result<String, TopError> {
            let n = self
                .requests
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            if n >= self.fail_at {
                return Err(TopError::Fetch {
                    url: url.to_owned(),
                    reason: "stop".into(),
                });
            }
            Ok(self.body.to_owned())
        }
    }

    const QUERY_BODY: &str = r#"{"status":"success","data":{"resultType":"vector","result":[
      {"metric":{"__name__":"tributary_events_sent_total","stage":"sink:file"},"value":[1,"1"]}]}}"#;

    /// Virtual time a watch loop of `source` spends before the fake fails on request `fail_at`,
    /// and how many reports it printed.
    async fn watched(source: Source, fail_at: usize, every: Duration) -> (Duration, usize) {
        let fake = Fake {
            body: if matches!(source, Source::Node(_)) {
                FIRST
            } else {
                QUERY_BODY
            },
            requests: std::sync::atomic::AtomicUsize::new(0),
            fail_at,
        };
        let started = tokio::time::Instant::now();
        let mut printed = 0;
        let code = watch_loop(&fake, &source, every, Some(every), |_| printed += 1).await;
        assert_eq!(code, ExitCode::from(FAILED));
        (started.elapsed(), printed)
    }

    #[tokio::test(start_paused = true)]
    async fn watching_prometheus_waits_the_interval_between_reports() {
        // Two queries per report; the fake fails on the 7th, so three reports are printed and the
        // loop waited between them. Time is virtual: nothing in the loop but its own sleeps moves it.
        let every = Duration::from_secs(30);
        let (elapsed, printed) = watched(Source::Prometheus("http://prom".into()), 7, every).await;
        assert_eq!(printed, 3);
        assert_eq!(elapsed, every * 3);
    }

    #[tokio::test(start_paused = true)]
    async fn watching_a_node_waits_the_interval_between_its_two_scrapes_only() {
        // Two scrapes per report, `every` apart and nothing else; three reports, then the first
        // scrape of the fourth (the 7th request) fails.
        let every = Duration::from_secs(30);
        let (elapsed, printed) = watched(Source::Node("n:1".into()), 7, every).await;
        assert_eq!(printed, 3);
        assert_eq!(elapsed, every * 3);
    }

    #[test]
    fn endpoints_and_query_urls() {
        assert_eq!(
            metrics_url("127.0.0.1:9464"),
            "http://127.0.0.1:9464/metrics"
        );
        assert_eq!(metrics_url("https://n:1/"), "https://n:1/metrics");
        assert_eq!(metrics_url("http://n:1/metrics"), "http://n:1/metrics");
        assert_eq!(
            query_url("http://prom:9090/", 100),
            "http://prom:9090/api/v1/query?query=%7B__name__%3D~%22tributary_.%2B%22%7D&time=100"
        );
    }

    #[test]
    fn a_prometheus_response_becomes_the_same_samples_as_a_scrape() {
        let body = r#"{"status":"success","data":{"resultType":"vector","result":[
          {"metric":{"__name__":"tributary_events_sent_total","stage":"sink:file","instance":"a:1"},"value":[1700000000,"42"]},
          {"metric":{"__name__":"tributary_sink_queued_events","stage":"sink:file"},"value":[1700000000,"7"]}]}}"#;
        let s = parse_query(body).unwrap();
        assert_eq!(
            s.sum("tributary_events_sent_total", &[("stage", "sink:file")]),
            42.0
        );
        assert_eq!(s.sum("tributary_sink_queued_events", &[]), 7.0);
        assert!(parse_query(r#"{"status":"error","error":"bad query"}"#)
            .unwrap_err()
            .contains("bad query"));
        assert!(parse_query("not json").is_err());
        assert!(parse_query(
            r#"{"status":"success","data":{"result":[{"metric":{},"value":[1,"1"]}]}}"#
        )
        .is_err());
    }
}
