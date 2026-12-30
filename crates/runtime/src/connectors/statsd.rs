// SPDX-License-Identifier: AGPL-3.0-or-later

//! The StatsD source: UDP datagrams of `name:value|type[|@rate][|#tag:value,...]` lines (StatsD
//! and DogStatsD), one metric event per line. Parsing is pure; the loop mirrors the syslog UDP
//! source (UDP cannot push back, so a datagram a full pipeline refuses is counted as `overflow`).
//!
//! Types: `c` counter (value divided by the sample rate, so a sampled count estimates the real
//! one), `g` gauge, `ms` and `h` one gauge sample per observation. Rolling observations up into
//! counts and percentiles is the job of a later aggregation stage, not of the receiver. Sets,
//! distributions, relative gauges (`+5`) and malformed lines are counted as `invalid`.

use super::out::{now_nanos, Out, RETRY_DELAY};
use crate::adapters::source::{BatchSink, Rejected};
use crate::telemetry::{events_dropped, events_in};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tributary_kernel::DropReason;
use tributary_proto::event::v1::{metric::Kind, value::Kind as ValueKind, Event, Metric, Value};

/// Events in one batch.
const MAX_BATCH: usize = 256;

fn text(s: &str) -> Value {
    Value {
        kind: Some(ValueKind::StringValue(s.to_owned())),
    }
}

/// One line as a metric event, or `None` when it is not a supported, well-formed sample.
pub(crate) fn parse_line(line: &str, observed: u64) -> Option<Event> {
    let (name, rest) = line.split_once(':')?;
    if name.is_empty() {
        return None;
    }
    let mut parts = rest.split('|');
    let value = parts.next()?;
    let kind = parts.next()?;
    // A signed gauge is a relative change, which needs the previous value.
    if kind == "g" && value.starts_with(['+', '-']) {
        return None;
    }
    let value: f64 = value.parse().ok().filter(|v: &f64| v.is_finite())?;
    let mut rate = 1.0_f64;
    let mut attributes: HashMap<String, Value> = HashMap::new();
    for extra in parts {
        if let Some(r) = extra.strip_prefix('@') {
            rate = r.parse().ok().filter(|r: &f64| *r > 0.0 && *r <= 1.0)?;
        } else if let Some(tags) = extra.strip_prefix('#') {
            for tag in tags.split(',').filter(|t| !t.is_empty()) {
                match tag.split_once(':') {
                    Some((k, v)) if !k.is_empty() => attributes.insert(k.to_owned(), text(v)),
                    Some(_) => return None,
                    None => attributes.insert(
                        tag.to_owned(),
                        Value {
                            kind: Some(ValueKind::BoolValue(true)),
                        },
                    ),
                };
            }
        } else {
            return None;
        }
    }
    let (kind, unit, value) = match kind {
        "c" => (Kind::KindCounter, "", value / rate),
        "g" => (Kind::KindGauge, "", value),
        "ms" => (Kind::KindGauge, "ms", value),
        "h" => (Kind::KindGauge, "", value),
        _ => return None,
    };
    Some(Event {
        time_unix_nano: observed,
        observed_time_unix_nano: observed,
        attributes,
        metric: Some(Metric {
            name: name.to_owned(),
            unit: unit.to_owned(),
            kind: kind as i32,
            value,
        }),
        ..Default::default()
    })
}

/// Events of one datagram, and how many lines were refused.
fn datagram(bytes: &[u8], observed: u64, events: &mut Vec<Event>) -> u64 {
    let mut invalid = 0;
    for line in String::from_utf8_lossy(bytes).lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match parse_line(line, observed) {
            Some(e) => events.push(e),
            None => invalid += 1,
        }
    }
    invalid
}

/// Serves datagrams from `socket` until the task is dropped.
pub(crate) async fn serve_udp(
    source: String,
    socket: UdpSocket,
    sink: Arc<dyn BatchSink>,
    max: usize,
) {
    let out = Out::new(source, sink);
    let mut buf = vec![0u8; max];
    loop {
        let n = match socket.recv_from(&mut buf).await {
            Ok((n, _)) => n,
            Err(e) => {
                tracing::warn!(source = %out.source, error = %e, "statsd receive failed");
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        };
        let observed = now_nanos();
        let mut events = Vec::new();
        let mut invalid = datagram(&buf[..n], observed, &mut events);
        // Take what is already waiting, so one batch carries a burst.
        while events.len() < MAX_BATCH {
            match socket.try_recv_from(&mut buf) {
                Ok((n, _)) => invalid += datagram(&buf[..n], observed, &mut events),
                Err(_) => break,
            }
        }
        if invalid > 0 {
            events_in(&out.stage, invalid);
            events_dropped(&out.stage, DropReason::DropReasonInvalid, invalid);
        }
        if events.is_empty() {
            continue;
        }
        let count = events.len() as u64;
        match out.sink.accept(&out.source, out.batch(events)).await {
            Ok(()) => {}
            Err(Rejected::Busy | Rejected::ShuttingDown) => {
                events_in(&out.stage, count);
                events_dropped(&out.stage, DropReason::DropReasonOverflow, count);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metric(line: &str) -> Option<(String, String, i32, f64)> {
        parse_line(line, 7).and_then(|e| e.metric.map(|m| (m.name, m.unit, m.kind, m.value)))
    }

    #[test]
    fn the_four_supported_types_map_to_kind_and_unit() {
        let c = Kind::KindCounter as i32;
        let g = Kind::KindGauge as i32;
        assert_eq!(
            metric("page.views:1|c"),
            Some(("page.views".into(), "".into(), c, 1.0))
        );
        assert_eq!(
            metric("fuel:0.5|g"),
            Some(("fuel".into(), "".into(), g, 0.5))
        );
        assert_eq!(
            metric("req:320|ms"),
            Some(("req".into(), "ms".into(), g, 320.0))
        );
        assert_eq!(
            metric("size:12|h"),
            Some(("size".into(), "".into(), g, 12.0))
        );
    }

    #[test]
    fn a_sampled_counter_is_scaled_back_up() {
        // `|@0.1` means one in ten was sent: 3 seen stands for 30.
        assert_eq!(metric("hits:3|c|@0.1").map(|m| m.3), Some(30.0));
    }

    #[test]
    fn tags_become_attributes_and_a_bare_tag_is_true() {
        let e = parse_line("a:1|c|#env:prod,canary", 9).unwrap();
        assert_eq!(e.attributes.len(), 2);
        assert_eq!(e.attributes["env"], text("prod"));
        assert_eq!(
            e.attributes["canary"].kind,
            Some(ValueKind::BoolValue(true))
        );
        assert_eq!(e.time_unix_nano, 9);
    }

    #[test]
    fn unsupported_or_malformed_lines_are_refused() {
        for bad in [
            "",
            "x",
            "x:1",
            ":1|c",
            "x:abc|c",
            "x:1|s",
            "x:1|d",
            "x:+5|g",
            "x:-5|g",
            "x:1|c|@0",
            "x:1|c|@2",
            "x:1|c|bogus",
            "x:NaN|g",
            "x:1|c|#:v",
        ] {
            assert_eq!(metric(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_datagram_with_several_lines_counts_the_refused_ones() {
        let mut events = Vec::new();
        let invalid = datagram(b"a:1|c\n\nb:2|g\nnonsense\nc:1|s\n", 1, &mut events);
        assert_eq!((events.len(), invalid), (2, 2));
    }
}
