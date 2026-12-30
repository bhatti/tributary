// SPDX-License-Identifier: AGPL-3.0-or-later

//! `tributary usage report`: usage over a period, read from any Prometheus-compatible query API
//! (Prometheus, Mimir, VictoriaMetrics). Nothing is stored by tributary: the numbers are the
//! `tributary_bytes_*` and `tributary_events_*` counters, summed with `increase()` over the
//! period, so a restart of a node does not lose or double count anything.

use std::collections::BTreeMap;

/// Usage of one source or sink over the period.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Usage {
    pub(crate) events: f64,
    pub(crate) bytes: f64,
}

/// What can go wrong reading usage.
#[derive(Debug, thiserror::Error)]
pub(crate) enum UsageError {
    #[error("period {0:?} is not a Prometheus duration such as 24h, 7d or 30m")]
    Period(String),
    #[error("query {query}: {reason}")]
    Query { query: String, reason: String },
}

/// A period is digits and one unit (`s`, `m`, `h`, `d`, `w`), so it cannot change the query.
pub(crate) fn check_period(period: &str) -> Result<(), UsageError> {
    let (digits, unit) = period.split_at(period.len().saturating_sub(1));
    if !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && matches!(unit, "s" | "m" | "h" | "d" | "w")
    {
        Ok(())
    } else {
        Err(UsageError::Period(period.to_owned()))
    }
}

/// The instant query for one counter family, summed per stage of one kind (`source` or `sink`).
pub(crate) fn query(metric: &str, kind: &str, period: &str) -> String {
    format!("sum by (stage) (increase({metric}{{stage=~\"{kind}:.*\"}}[{period}]))")
}

/// The `(stage, value)` pairs of an instant-query response (Prometheus HTTP API, `vector`).
pub(crate) fn parse_vector(query: &str, body: &str) -> Result<Vec<(String, f64)>, UsageError> {
    let fail = |reason: &str| UsageError::Query {
        query: query.to_owned(),
        reason: reason.to_owned(),
    };
    let json: serde_json::Value = serde_json::from_str(body).map_err(|e| fail(&e.to_string()))?;
    if json["status"] != "success" {
        return Err(fail(json["error"].as_str().unwrap_or("query failed")));
    }
    json["data"]["result"]
        .as_array()
        .ok_or_else(|| fail("no result vector"))?
        .iter()
        .map(|r| {
            let stage = r["metric"]["stage"]
                .as_str()
                .ok_or_else(|| fail("no stage label"))?;
            let value = r["value"][1]
                .as_str()
                .and_then(|v| v.parse::<f64>().ok())
                .ok_or_else(|| fail("no numeric value"))?;
            Ok((stage.to_owned(), value))
        })
        .collect()
}

/// Joins the event and byte vectors by stage.
pub(crate) fn merge(
    events: Vec<(String, f64)>,
    bytes: Vec<(String, f64)>,
) -> BTreeMap<String, Usage> {
    let mut rows: BTreeMap<String, Usage> = BTreeMap::new();
    for (stage, v) in events {
        rows.entry(stage).or_default().events = v;
    }
    for (stage, v) in bytes {
        rows.entry(stage).or_default().bytes = v;
    }
    rows
}

fn human(bytes: f64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let (mut v, mut u) = (bytes, 0);
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    format!("{v:.1} {}", UNITS[u])
}

/// The report text: one table per kind.
pub(crate) fn render(
    period: &str,
    sources: &BTreeMap<String, Usage>,
    sinks: &BTreeMap<String, Usage>,
) -> String {
    let mut out = format!("usage over the last {period}\n");
    for (title, rows) in [("sources (data in)", sources), ("sinks (data out)", sinks)] {
        out.push_str(&format!(
            "\n{title}\n{:<28} {:>14} {:>14}\n",
            "stage", "events", "bytes"
        ));
        for (stage, u) in rows {
            out.push_str(&format!(
                "{stage:<28} {:>14.0} {:>14}\n",
                u.events,
                human(u.bytes)
            ));
        }
        let total = rows.values().fold(Usage::default(), |a, u| Usage {
            events: a.events + u.events,
            bytes: a.bytes + u.bytes,
        });
        out.push_str(&format!(
            "{:<28} {:>14.0} {:>14}\n",
            "total",
            total.events,
            human(total.bytes)
        ));
    }
    out
}

/// Asks `prometheus` (base URL) for the usage of the last `period` and prints the report.
pub(crate) async fn report(prometheus: &str, period: &str) -> Result<String, UsageError> {
    check_period(period)?;
    let client = reqwest::Client::new();
    let base = prometheus.trim_end_matches('/');
    let ask = |metric: &'static str, kind: &'static str| {
        let q = query(metric, kind, period);
        let client = client.clone();
        let url = format!("{base}/api/v1/query");
        async move {
            let failed = |reason: String| UsageError::Query {
                query: q.clone(),
                reason,
            };
            let body = client
                .get(&url)
                .query(&[("query", q.as_str())])
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|e| failed(e.to_string()))?
                .text()
                .await
                .map_err(|e| failed(e.to_string()))?;
            parse_vector(&q, &body)
        }
    };
    let (src_events, src_bytes, sink_events, sink_bytes) = (
        ask("tributary_events_received_total", "source").await?,
        ask("tributary_bytes_received_total", "source").await?,
        ask("tributary_events_sent_total", "sink").await?,
        ask("tributary_bytes_sent_total", "sink").await?,
    );
    Ok(render(
        period,
        &merge(src_events, src_bytes),
        &merge(sink_events, sink_bytes),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shape from the Prometheus HTTP API documentation (instant query, vector result).
    const RESPONSE: &str = r#"{"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"stage":"source:web"},"value":[1735300000.5,"1536000"]},
        {"metric":{"stage":"source:syslog"},"value":[1735300000.5,"512"]}]}}"#;

    #[test]
    fn a_vector_response_gives_a_value_per_stage() {
        let v = parse_vector("q", RESPONSE).unwrap();
        assert_eq!(
            v,
            [
                ("source:web".to_owned(), 1_536_000.0),
                ("source:syslog".to_owned(), 512.0)
            ]
        );
    }

    #[test]
    fn an_error_response_is_an_error_with_prometheus_words() {
        let e = parse_vector(
            "q",
            r#"{"status":"error","errorType":"bad_data","error":"parse error"}"#,
        )
        .unwrap_err();
        assert!(e.to_string().contains("parse error"));
        assert!(parse_vector("q", "not json").is_err());
    }

    #[test]
    fn only_plain_durations_are_accepted_as_periods() {
        for ok in ["30m", "24h", "7d", "1w", "90s"] {
            assert!(check_period(ok).is_ok(), "{ok}");
        }
        for bad in ["", "h", "24", "1y", "1h]) or vector(1", "-5h", "1.5h"] {
            assert!(check_period(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_query_sums_the_increase_per_stage_of_one_kind() {
        assert_eq!(
            query("tributary_bytes_received_total", "source", "24h"),
            r#"sum by (stage) (increase(tributary_bytes_received_total{stage=~"source:.*"}[24h]))"#
        );
    }

    #[test]
    fn the_report_joins_events_and_bytes_and_totals_each_table() {
        let src = merge(
            vec![("source:web".into(), 1000.0)],
            vec![("source:web".into(), 3.0 * 1024.0 * 1024.0)],
        );
        let sinks = merge(
            vec![("sink:lake".into(), 990.0)],
            vec![("sink:lake".into(), 2048.0)],
        );
        let text = render("24h", &src, &sinks);
        assert!(text.contains("usage over the last 24h"));
        assert!(text.contains("source:web") && text.contains("3.0 MiB"));
        assert!(text.contains("sink:lake") && text.contains("2.0 KiB"));
        assert_eq!(text.matches("total").count(), 2);
    }

    /// The real HTTP path against a local server that answers the way the Prometheus query API
    /// does: the four queries are sent, URL-encoded, and the answers are joined into the report.
    #[tokio::test]
    async fn report_asks_the_query_api_four_times_and_prints_the_tables() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut asked = Vec::new();
            for _ in 0..4 {
                let (mut c, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = c.read(&mut buf).await.unwrap();
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                let line = head.lines().next().unwrap_or_default().to_owned();
                let bytes = line.contains("bytes");
                let sink = line.contains("sink");
                let value = match (bytes, sink) {
                    (false, false) => "1000",
                    (true, false) => "2097152",
                    (false, true) => "990",
                    (true, true) => "1048576",
                };
                let stage = if sink { "sink:lake" } else { "source:web" };
                let body = format!(
                    r#"{{"status":"success","data":{{"resultType":"vector","result":[{{"metric":{{"stage":"{stage}"}},"value":[1,"{value}"]}}]}}}}"#
                );
                c.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
                asked.push(line);
            }
            asked
        });
        let text = report(&format!("http://{addr}/"), "7d").await.unwrap();
        let asked = server.await.unwrap();
        assert!(
            asked
                .iter()
                .all(|l| l.starts_with("GET /api/v1/query?query=sum")),
            "{asked:?}"
        );
        assert!(asked.iter().any(|l| l.contains("7d")));
        assert!(text.contains("source:web") && text.contains("2.0 MiB"));
        assert!(text.contains("sink:lake") && text.contains("1.0 MiB"));
    }
}
