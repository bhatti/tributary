// SPDX-License-Identifier: AGPL-3.0-or-later

//! RFC 5424 messages for the syslog sink. Pure: the current time comes in as an argument. The
//! expected strings in the tests are written from the RFC's grammar, not from this code.

use super::sinks::value_json;
use std::collections::BTreeMap;
use tributary_proto::event::v1::{value::Kind, Event};

/// SD-ID of the attributes element: a private-enterprise id from the range RFC 5612 reserves for
/// documentation, so it cannot collide with a registered element.
const SD_ID: &str = "attributes@32473";

/// Syslog severity (RFC 5424 table 2) of an OTLP severity number; unspecified reads as informational.
fn severity(number: i32) -> u32 {
    match number {
        1..=8 => 7,
        13..=16 => 4,
        17..=20 => 3,
        21..=24 => 2,
        _ => 6,
    }
}

/// `YYYY-MM-DDThh:mm:ss.nnnnnnnnnZ` of nanoseconds since the epoch (civil-from-days algorithm).
fn timestamp(nanos: u64) -> String {
    let secs = nanos / 1_000_000_000;
    let (days, rem) = (i64::try_from(secs / 86_400).unwrap_or(0), secs % 86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:09}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        nanos % 1_000_000_000
    )
}

/// An SD-NAME or HOSTNAME-like token: printable ASCII only, none of `= ] " space`, at most `max`.
fn token(s: &str, max: usize) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_graphic() && !matches!(c, '=' | ']' | '"') {
                c
            } else {
                '_'
            }
        })
        .take(max)
        .collect()
}

/// The text of a value as a SD-PARAM value: `"`, `\` and `]` escaped.
fn param(v: &tributary_proto::event::v1::Value) -> String {
    let text = match v.kind.as_ref() {
        Some(Kind::StringValue(s)) => s.clone(),
        Some(Kind::IntValue(i)) => i.to_string(),
        Some(Kind::DoubleValue(d)) => d.to_string(),
        Some(Kind::BoolValue(b)) => b.to_string(),
        Some(Kind::BytesValue(_) | Kind::ArrayValue(_) | Kind::MapValue(_)) => {
            value_json(v).to_string()
        }
        None => String::new(),
    };
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if matches!(c, '"' | '\\' | ']') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// One RFC 5424 message (no framing).
pub(crate) fn message(e: &Event, facility: u32, app_name: &str, now_nanos: u64) -> String {
    let time = [e.time_unix_nano, e.observed_time_unix_nano]
        .into_iter()
        .find(|t| *t != 0)
        .unwrap_or(now_nanos);
    let host = e
        .attributes
        .get("host.name")
        .map(|v| token(&param(v), 255))
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "-".to_owned());
    let sorted: BTreeMap<_, _> = e.attributes.iter().collect();
    let mut sd = String::new();
    for (k, v) in sorted {
        let name = token(k, 32);
        if !name.is_empty() {
            sd.push_str(&format!(" {name}=\"{}\"", param(v)));
        }
    }
    let sd = if sd.is_empty() {
        "-".to_owned()
    } else {
        format!("[{SD_ID}{sd}]")
    };
    let body = e.body.as_ref().map(|b| match b.kind.as_ref() {
        Some(Kind::StringValue(s)) => s.clone(),
        _ => value_json(b).to_string(),
    });
    format!(
        "<{}>1 {} {host} {} - - {sd} {}",
        facility * 8 + severity(e.severity_number),
        timestamp(time),
        token(app_name, 48),
        body.unwrap_or_default()
    )
}

/// RFC 6587 octet-counting frame: `<length> <message>`.
pub(crate) fn octet_counted(message: &str) -> Vec<u8> {
    format!("{} {message}", message.len()).into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tributary_proto::event::v1::Value;

    fn text(s: &str) -> Value {
        Value {
            kind: Some(Kind::StringValue(s.to_owned())),
        }
    }

    #[test]
    fn timestamps_match_the_calendar() {
        // Oracles from `date -u -r`.
        assert_eq!(
            timestamp(1_704_164_645 * 1_000_000_000 + 6),
            "2024-01-02T03:04:05.000000006Z"
        );
        assert_eq!(
            timestamp(951_782_400 * 1_000_000_000),
            "2000-02-29T00:00:00.000000000Z"
        );
        assert_eq!(
            timestamp(4_102_444_799 * 1_000_000_000),
            "2099-12-31T23:59:59.000000000Z"
        );
        assert_eq!(timestamp(0), "1970-01-01T00:00:00.000000000Z");
    }

    #[test]
    fn a_message_follows_the_rfc_5424_grammar() {
        let e = Event {
            time_unix_nano: 1_704_164_645 * 1_000_000_000 + 6,
            severity_number: 17,
            body: Some(text("disk full")),
            attributes: [
                ("host.name".to_owned(), text("web1")),
                ("note".to_owned(), text(r#"a"b]c\d"#)),
            ]
            .into(),
            ..Default::default()
        };
        // facility 1 (user) * 8 + severity 3 (error) = 11
        assert_eq!(
            message(&e, 1, "myapp", 0),
            r#"<11>1 2024-01-02T03:04:05.000000006Z web1 myapp - - [attributes@32473 host.name="web1" note="a\"b\]c\\d"] disk full"#
        );
    }

    #[test]
    fn missing_parts_use_the_nil_value_and_the_clock() {
        let e = Event::default();
        assert_eq!(
            message(&e, 16, "t", 1_000_000_000),
            "<134>1 1970-01-01T00:00:01.000000000Z - t - - - "
        );
    }

    #[test]
    fn severities_map_to_syslog_levels() {
        let level = |n| severity(n);
        assert_eq!(
            [
                level(0),
                level(1),
                level(9),
                level(13),
                level(17),
                level(21)
            ],
            [6, 7, 6, 4, 3, 2]
        );
    }

    #[test]
    fn octet_counting_counts_bytes_not_chars() {
        assert_eq!(octet_counted("é"), b"2 \xc3\xa9");
    }
}
