// SPDX-License-Identifier: AGPL-3.0-or-later

//! Syslog messages to events, and TCP framing. Pure: the caller supplies the observed time.
//!
//! Mapping: the message text is the body; the syslog severity becomes the OTLP severity
//! (emergency, alert and critical are fatal 21, error 17, warning 13, notice 10, informational 9,
//! debug 5) and its name the severity text; `facility`, `hostname`, `appname`, `procid`, `msgid`
//! and each structured-data parameter (`sd.<id>.<name>`) are attributes; the message timestamp is
//! the event time when present.

use std::collections::HashMap;
use syslog_loose::{parse_message, ProcId, SyslogSeverity, Variant};
use tributary_proto::event::v1::{value::Kind, Event, Value};

fn text(s: impl Into<String>) -> Value {
    Value {
        kind: Some(Kind::StringValue(s.into())),
    }
}

fn otlp_severity(s: SyslogSeverity) -> i32 {
    match s {
        SyslogSeverity::SEV_EMERG | SyslogSeverity::SEV_ALERT | SyslogSeverity::SEV_CRIT => 21,
        SyslogSeverity::SEV_ERR => 17,
        SyslogSeverity::SEV_WARNING => 13,
        SyslogSeverity::SEV_NOTICE => 10,
        SyslogSeverity::SEV_INFO => 9,
        SyslogSeverity::SEV_DEBUG => 5,
    }
}

/// One syslog message as an event.
pub(crate) fn event(line: &str, observed: u64) -> Event {
    let m = parse_message(line, Variant::Either);
    let mut attributes: HashMap<String, Value> = HashMap::new();
    if let Some(f) = m.facility {
        attributes.insert("facility".to_owned(), text(f.as_str()));
    }
    if let Some(h) = m.hostname {
        attributes.insert("hostname".to_owned(), text(h));
    }
    if let Some(a) = m.appname {
        attributes.insert("appname".to_owned(), text(a));
    }
    match m.procid {
        Some(ProcId::PID(p)) => {
            attributes.insert(
                "procid".to_owned(),
                Value {
                    kind: Some(Kind::IntValue(i64::from(p))),
                },
            );
        }
        Some(ProcId::Name(n)) => {
            attributes.insert("procid".to_owned(), text(n));
        }
        None => {}
    }
    if let Some(id) = m.msgid {
        attributes.insert("msgid".to_owned(), text(id));
    }
    for element in m.structured_data {
        for (name, value) in element.params {
            attributes.insert(format!("sd.{}.{name}", element.id), text(value));
        }
    }
    Event {
        time_unix_nano: m
            .timestamp
            .and_then(|t| t.timestamp_nanos_opt())
            .and_then(|n| u64::try_from(n).ok())
            .unwrap_or(0),
        observed_time_unix_nano: observed,
        severity_number: m.severity.map_or(0, otlp_severity),
        severity_text: m
            .severity
            .map(|s| s.as_str().to_owned())
            .unwrap_or_default(),
        body: Some(text(m.msg)),
        attributes,
        ..Default::default()
    }
}

/// Why a TCP stream cannot be framed any further.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FrameError {
    /// A message is longer than the limit.
    TooLong,
}

/// Takes every complete message off the front of `buf`: octet-counted (`<len> <message>`, RFC
/// 6587) when the data starts with digits and a space, else newline-terminated. A partial message
/// stays in `buf`.
pub(crate) fn frames(buf: &mut Vec<u8>, max: usize) -> Result<Vec<String>, FrameError> {
    let mut out = Vec::new();
    loop {
        let counted = buf
            .iter()
            .position(|b| !b.is_ascii_digit())
            .filter(|&n| n > 0 && n <= 7 && buf.get(n) == Some(&b' '));
        let (start, end) = match counted {
            Some(n) => {
                let len: usize = std::str::from_utf8(&buf[..n])
                    .ok()
                    .and_then(|d| d.parse().ok())
                    .unwrap_or(usize::MAX);
                if len > max {
                    return Err(FrameError::TooLong);
                }
                if buf.len() < n + 1 + len {
                    return Ok(out);
                }
                (n + 1, n + 1 + len)
            }
            None => match buf.iter().position(|b| *b == b'\n') {
                Some(i) => (0, i),
                None if buf.len() > max => return Err(FrameError::TooLong),
                None => return Ok(out),
            },
        };
        if end - start > max {
            return Err(FrameError::TooLong);
        }
        let message = String::from_utf8_lossy(&buf[start..end])
            .trim_end_matches('\r')
            .to_owned();
        let consumed = if counted.is_some() { end } else { end + 1 };
        buf.drain(..consumed);
        if !message.trim().is_empty() {
            out.push(message);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn string(v: &Value) -> &str {
        match v.kind.as_ref() {
            Some(Kind::StringValue(s)) => s,
            other => panic!("not a string: {other:?}"),
        }
    }

    #[test]
    fn an_rfc5424_message_maps_to_severity_attributes_and_time() {
        let e = event(
            r#"<165>1 2003-10-11T22:14:15.003Z mymachine.example.com evntslog 4711 ID47 [exampleSDID@32473 iut="3" eventSource="Application"] An application event"#,
            9,
        );
        assert_eq!(string(e.body.as_ref().unwrap()), "An application event");
        // 165 = facility 20 (local4), severity 5 (notice)
        assert_eq!(
            (e.severity_number, e.severity_text.as_str()),
            (10, "notice")
        );
        assert_eq!(string(&e.attributes["hostname"]), "mymachine.example.com");
        assert_eq!(string(&e.attributes["appname"]), "evntslog");
        assert_eq!(e.attributes["procid"].kind, Some(Kind::IntValue(4711)));
        assert_eq!(string(&e.attributes["msgid"]), "ID47");
        assert_eq!(string(&e.attributes["sd.exampleSDID@32473.iut"]), "3");
        assert_eq!(string(&e.attributes["facility"]), "local4");
        // 2003-10-11T22:14:15.003Z in nanoseconds since the epoch.
        assert_eq!(e.time_unix_nano, 1_065_910_455_003_000_000);
        assert_eq!(e.observed_time_unix_nano, 9);
    }

    #[test]
    fn an_rfc3164_message_keeps_its_text_and_severity() {
        let e = event(
            "<34>Oct 11 22:14:15 mymachine su: 'su root' failed on /dev/pts/8",
            1,
        );
        assert_eq!((e.severity_number, e.severity_text.as_str()), (21, "crit"));
        assert_eq!(string(&e.attributes["hostname"]), "mymachine");
        assert!(string(e.body.as_ref().unwrap()).contains("'su root' failed"));
    }

    #[test]
    fn a_message_without_priority_is_still_an_event_with_its_text() {
        let e = event("just some text", 1);
        assert_eq!(string(e.body.as_ref().unwrap()), "just some text");
        assert_eq!(e.severity_number, 0);
    }

    #[test]
    fn every_syslog_severity_maps_to_an_otlp_number() {
        use SyslogSeverity::*;
        let got: Vec<i32> = [
            SEV_EMERG,
            SEV_ALERT,
            SEV_CRIT,
            SEV_ERR,
            SEV_WARNING,
            SEV_NOTICE,
            SEV_INFO,
            SEV_DEBUG,
        ]
        .into_iter()
        .map(otlp_severity)
        .collect();
        assert_eq!(got, vec![21, 21, 21, 17, 13, 10, 9, 5]);
    }

    #[test]
    fn newline_framing_splits_messages_and_keeps_a_partial_one() {
        let mut buf = b"<13>a\n<13>b\r\n\n<13>par".to_vec();
        assert_eq!(frames(&mut buf, 100).unwrap(), vec!["<13>a", "<13>b"]);
        assert_eq!(buf, b"<13>par");
        buf.extend_from_slice(b"tial\n");
        assert_eq!(frames(&mut buf, 100).unwrap(), vec!["<13>partial"]);
        assert!(buf.is_empty());
    }

    #[test]
    fn octet_counting_frames_messages_that_contain_newlines() {
        let mut buf = b"10 <13>a\nb c!9 <13>x".to_vec();
        assert_eq!(frames(&mut buf, 100).unwrap(), vec!["<13>a\nb c!"]);
        assert_eq!(buf, b"9 <13>x");
        let mut partial = b"20 <13>short".to_vec();
        assert!(frames(&mut partial, 100).unwrap().is_empty());
        assert_eq!(partial, b"20 <13>short");
    }

    #[test]
    fn a_message_over_the_limit_is_an_error_not_unbounded_memory() {
        assert_eq!(
            frames(&mut b"<13>aaaaaaaaaaaa".to_vec(), 8),
            Err(FrameError::TooLong)
        );
        assert_eq!(
            frames(&mut b"999 <13>a".to_vec(), 8),
            Err(FrameError::TooLong)
        );
    }
}
