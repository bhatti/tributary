// SPDX-License-Identifier: AGPL-3.0-or-later

//! Event breakers: raw bytes to event bodies.
//!
//! Theory of operation. A [`Breaker`] is a pure function of the bytes it is given: [`Breaker::take`]
//! returns the records that are complete and how many bytes they used. The caller keeps the rest
//! and offers it again with more data, so the checkpoint of a file or the buffer of a connection
//! is just `consumed`. Two independent steps: framing finds record boundaries (lines, multiline
//! by start pattern, JSON array elements) and the format turns a record into a body (raw text,
//! JSON, CSV row). Memory is bounded: a record longer than `max` is delivered in pieces, and a
//! JSON array longer than [`MAX_ARRAY_BYTES`] is delivered as one flagged text piece. Input that
//! does not parse is delivered as text with `parse_error` set, never dropped. Regular
//! expressions use the `regex` crate (finite automata, no backtracking), so a hostile pattern or
//! input cannot stall a node.

use std::collections::HashMap;
use tributary_proto::config::v1::{event_breaker, EventBreaker};
use tributary_proto::event::v1::{value::Kind, Value, ValueArray, ValueMap};

/// Default bound of one record.
pub const DEFAULT_MAX_EVENT_BYTES: usize = 64 << 10;
/// Largest JSON array held while waiting for its end.
pub const MAX_ARRAY_BYTES: usize = 16 << 20;
/// Default idle time after which a source delivers the record it holds open.
pub const DEFAULT_FLUSH_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

/// Why a breaker config is unusable.
#[derive(Debug, thiserror::Error)]
pub enum BreakerError {
    /// The multiline start pattern is not a valid regular expression.
    #[error("multiline start_pattern: {0}")]
    Pattern(String),
    /// The CSV delimiter is not one ASCII character.
    #[error("csv delimiter must be one ASCII character, got {0:?}")]
    Delimiter(String),
}

/// A record cut from the input, as an event body.
#[derive(Debug, Default, PartialEq)]
pub struct Broken {
    /// The body.
    pub body: Value,
    /// The record did not fit its format and is delivered as text.
    pub parse_error: bool,
    /// The record's own time (nanoseconds since the epoch), 0 when the framing has none.
    pub time_unix_nano: u64,
    /// Attributes the framing found (for example `log.iostream`).
    pub attributes: HashMap<String, Value>,
}

/// What [`Breaker::take`] took from the front of a buffer.
#[derive(Debug, PartialEq)]
pub struct Taken {
    /// The records, in input order.
    pub records: Vec<Broken>,
    /// Bytes used; the rest waits for more data.
    pub consumed: usize,
}

#[derive(Clone, Debug)]
enum Framing {
    Lines,
    Multiline(regex::Regex),
    JsonArray,
    Cri,
}

#[derive(Clone, Debug)]
enum Format {
    Raw,
    Json,
    Csv { columns: Vec<String>, delimiter: u8 },
}

/// A compiled event breaker.
#[derive(Clone, Debug)]
pub struct Breaker {
    framing: Framing,
    format: Format,
    max: usize,
    flush_after: std::time::Duration,
}

impl Breaker {
    /// Lines, raw text, default bound: what an unset breaker means.
    pub fn lines() -> Self {
        Self {
            framing: Framing::Lines,
            format: Format::Raw,
            max: DEFAULT_MAX_EVENT_BYTES,
            flush_after: DEFAULT_FLUSH_AFTER,
        }
    }

    /// Compiles the configured breaker (`None` is the default).
    pub fn compile(cfg: Option<&EventBreaker>) -> Result<Self, BreakerError> {
        let Some(cfg) = cfg else {
            return Ok(Self::lines());
        };
        let framing = match &cfg.framing {
            None | Some(event_breaker::Framing::Lines(_)) => Framing::Lines,
            Some(event_breaker::Framing::Multiline(m)) => Framing::Multiline(
                regex::Regex::new(&m.start_pattern)
                    .map_err(|e| BreakerError::Pattern(e.to_string()))?,
            ),
            Some(event_breaker::Framing::JsonArray(_)) => Framing::JsonArray,
            Some(event_breaker::Framing::Cri(_)) => Framing::Cri,
        };
        let format = match &cfg.format {
            None | Some(event_breaker::Format::Raw(_)) => Format::Raw,
            Some(event_breaker::Format::Json(_)) => Format::Json,
            Some(event_breaker::Format::Csv(c)) => Format::Csv {
                columns: c.columns.clone(),
                delimiter: match c.delimiter.as_bytes() {
                    [] => b',',
                    [d] if d.is_ascii() => *d,
                    _ => return Err(BreakerError::Delimiter(c.delimiter.clone())),
                },
            },
        };
        let max = if cfg.max_event_bytes == 0 {
            DEFAULT_MAX_EVENT_BYTES
        } else {
            cfg.max_event_bytes as usize
        };
        let flush_after = match &cfg.framing {
            Some(event_breaker::Framing::Multiline(m)) => {
                m.flush_after.as_ref().map_or(DEFAULT_FLUSH_AFTER, |d| {
                    std::time::Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
                })
            }
            _ => DEFAULT_FLUSH_AFTER,
        };
        Ok(Self {
            framing,
            format,
            max,
            flush_after,
        })
    }

    /// Whether a record can stay open past a newline, so a source with an idle moment should
    /// flush (multiline, JSON array).
    pub fn holds_records_open(&self) -> bool {
        matches!(
            self.framing,
            Framing::Multiline(_) | Framing::JsonArray | Framing::Cri
        )
    }

    /// How long a source waits without new data before it delivers an open record (see
    /// [`Breaker::holds_records_open`]).
    pub fn flush_after(&self) -> std::time::Duration {
        self.flush_after
    }

    /// Bytes a reader must be able to hold so that `take` always makes progress on a full buffer.
    pub fn window(&self) -> usize {
        match self.framing {
            Framing::Lines => self.max + 2,
            Framing::Multiline(_) => 2 * self.max + 4,
            Framing::JsonArray => MAX_ARRAY_BYTES.max(self.max) + 2,
            Framing::Cri => 2 * self.max + 128,
        }
    }

    /// Takes the complete records off the front of `data`. With `flush` the end of the data ends
    /// the last record too (end of a stream, a datagram, an idle flush, a rotated file).
    pub fn take(&self, data: &[u8], flush: bool) -> Taken {
        let (cuts, consumed) = match &self.framing {
            Framing::Lines => plain(lines(data, self.max, flush)),
            Framing::Multiline(start) => plain(multiline(data, start, self.max, flush)),
            Framing::JsonArray => plain(json_array(data, self.max, flush)),
            Framing::Cri => cri(data, self.max, flush),
        };
        Taken {
            records: cuts
                .into_iter()
                .map(|cut| {
                    let mut b = self.format.apply(cut.text);
                    b.parse_error |= cut.error;
                    b.time_unix_nano = cut.time_unix_nano;
                    b.attributes = cut.attributes;
                    b
                })
                .collect(),
            consumed,
        }
    }
}

impl Format {
    fn apply(&self, text: String) -> Broken {
        let ok = |body| Broken {
            body,
            ..Default::default()
        };
        let raw = |text: String| Broken {
            body: string(text),
            parse_error: true,
            ..Default::default()
        };
        match self {
            Format::Raw => ok(string(text)),
            Format::Json => match serde_json::from_str::<serde_json::Value>(&text) {
                Ok(v) => ok(from_json(v)),
                Err(_) => raw(text),
            },
            Format::Csv { columns, delimiter } => {
                let mut reader = csv::ReaderBuilder::new()
                    .has_headers(false)
                    .delimiter(*delimiter)
                    .flexible(true)
                    .from_reader(text.as_bytes());
                match reader.records().next() {
                    Some(Ok(row)) => {
                        let fields: HashMap<String, Value> = row
                            .iter()
                            .enumerate()
                            .map(|(i, f)| {
                                let key = columns.get(i).cloned().unwrap_or(format!("_{i}"));
                                (key, string(f.to_owned()))
                            })
                            .collect();
                        ok(Value {
                            kind: Some(Kind::MapValue(ValueMap { fields })),
                        })
                    }
                    Some(Err(_)) | None => raw(text),
                }
            }
        }
    }
}

fn string(s: String) -> Value {
    Value {
        kind: Some(Kind::StringValue(s)),
    }
}

fn from_json(v: serde_json::Value) -> Value {
    let kind = match v {
        serde_json::Value::Null => return Value { kind: None },
        serde_json::Value::Bool(b) => Kind::BoolValue(b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => Kind::IntValue(i),
            None => Kind::DoubleValue(n.as_f64().unwrap_or(0.0)),
        },
        serde_json::Value::String(s) => Kind::StringValue(s),
        serde_json::Value::Array(a) => Kind::ArrayValue(ValueArray {
            values: a.into_iter().map(from_json).collect(),
        }),
        serde_json::Value::Object(o) => Kind::MapValue(ValueMap {
            fields: o.into_iter().map(|(k, v)| (k, from_json(v))).collect(),
        }),
    };
    Value { kind: Some(kind) }
}

/// A record text and whether framing itself had to give up on it.
type Texts = Vec<(String, bool)>;

/// A record as framing cut it, before the format reads it.
struct Cut {
    text: String,
    error: bool,
    time_unix_nano: u64,
    attributes: HashMap<String, Value>,
}

fn plain((texts, consumed): (Texts, usize)) -> (Vec<Cut>, usize) {
    let cuts = texts
        .into_iter()
        .map(|(text, error)| Cut {
            text,
            error,
            time_unix_nano: 0,
            attributes: HashMap::new(),
        })
        .collect();
    (cuts, consumed)
}

/// Nanoseconds since the epoch of an RFC 3339 time (`2026-12-27T10:00:00.123456789Z`, or with a
/// `+hh:mm` offset); `None` when it is not one.
pub fn rfc3339_nanos(s: &str) -> Option<u64> {
    let (date, rest) = s.split_once('T')?;
    let mut d = date.split('-');
    let (y, m, day): (i64, i64, i64) = (
        d.next()?.parse().ok()?,
        d.next()?.parse().ok()?,
        d.next()?.parse().ok()?,
    );
    let (time, offset) = if let Some(t) = rest.strip_suffix('Z') {
        (t, 0)
    } else {
        let at = rest.rfind(['+', '-'])?;
        let (t, o) = rest.split_at(at);
        let (h, mi) = o[1..].split_once(':')?;
        let secs = h.parse::<i64>().ok()? * 3600 + mi.parse::<i64>().ok()? * 60;
        (t, if o.starts_with('-') { -secs } else { secs })
    };
    let (hms, frac) = time.split_once('.').unwrap_or((time, ""));
    let mut t = hms.split(':');
    let (hh, mm, ss): (i64, i64, i64) = (
        t.next()?.parse().ok()?,
        t.next()?.parse().ok()?,
        t.next()?.parse().ok()?,
    );
    if !(1..=12).contains(&m) || !(1..=31).contains(&day) || hh > 23 || mm > 59 || ss > 60 {
        return None;
    }
    if frac.len() > 9 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let nanos: i64 = format!("{frac:0<9}").parse().ok()?;
    // Days since 1970-01-01 (Howard Hinnant's civil-from-days, inverted).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days * 86_400 + hh * 3600 + mm * 60 + ss - offset;
    u64::try_from(secs)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(nanos as u64)
}

/// One CRI line: time, stream, whether it is partial, and the text.
fn cri_line(line: &str) -> Option<(u64, &str, bool, &str)> {
    let (time, rest) = line.split_once(' ')?;
    let (stream, rest) = rest.split_once(' ')?;
    if stream != "stdout" && stream != "stderr" {
        return None;
    }
    let (tag, message) = rest.split_once(' ').unwrap_or((rest, ""));
    let partial = match tag.as_bytes().first()? {
        b'P' => true,
        b'F' => false,
        _ => return None,
    };
    Some((rfc3339_nanos(time)?, stream, partial, message))
}

/// Container runtime log lines to records: partial lines (P) are joined with the next ones until
/// a full line (F). A joined record longer than `max` is closed early, so memory stays bounded.
/// Like multiline, an open record stays unconsumed until it ends (or `flush`).
fn cri(data: &[u8], max: usize, flush: bool) -> (Vec<Cut>, usize) {
    let mut out = Vec::new();
    let mut open: Option<Cut> = None;
    let mut open_at = 0;
    let mut at = 0;
    while at < data.len() {
        let rest = &data[at..];
        let (len, step) = match rest.iter().position(|&b| b == b'\n') {
            Some(n) => (n, n + 1),
            None if flush => (rest.len(), rest.len()),
            None => break,
        };
        let line = text(trim_eol(&rest[..len]));
        match cri_line(&line) {
            None if line.is_empty() => {}
            None => {
                if let Some(c) = open.take() {
                    out.push(c);
                }
                out.push(Cut {
                    text: line,
                    error: true,
                    time_unix_nano: 0,
                    attributes: HashMap::new(),
                });
                open_at = at + step;
            }
            Some((time, stream, partial, message)) => {
                let cut = open.get_or_insert_with(|| {
                    open_at = at;
                    Cut {
                        text: String::new(),
                        error: false,
                        time_unix_nano: time,
                        attributes: HashMap::from([(
                            "log.iostream".to_owned(),
                            string(stream.to_owned()),
                        )]),
                    }
                });
                cut.text.push_str(message);
                if !partial || cut.text.len() >= max {
                    out.extend(open.take());
                    open_at = at + step;
                }
            }
        }
        at += step;
    }
    if flush {
        out.extend(open.take());
        (out, at)
    } else {
        (out, if open.is_some() { open_at } else { at })
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// One line: its bytes without the newline and a carriage return before it.
fn trim_eol(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

fn lines(data: &[u8], max: usize, flush: bool) -> (Texts, usize) {
    let mut out = Vec::new();
    let mut start = 0;
    while start < data.len() {
        let rest = &data[start..];
        let (take, step) = match rest.iter().position(|&b| b == b'\n') {
            Some(n) if n <= max => (n, n + 1),
            Some(_) => (max, max),
            None if rest.len() >= max => (max, max),
            None if flush => (rest.len(), rest.len()),
            None => break,
        };
        let line = trim_eol(&rest[..take]);
        if !line.is_empty() {
            out.push((text(line), false));
        }
        start += step;
    }
    (out, start)
}

fn multiline(data: &[u8], starts: &regex::Regex, max: usize, flush: bool) -> (Texts, usize) {
    let mut out: Texts = Vec::new();
    // The open record: where it began in `data` and its lines.
    let mut open_at = 0;
    let mut open: Vec<String> = Vec::new();
    let mut open_len = 0;
    let mut at = 0;
    let close = |out: &mut Texts, open: &mut Vec<String>, open_len: &mut usize| {
        if !open.is_empty() {
            out.push((open.join("\n"), false));
            open.clear();
            *open_len = 0;
        }
    };
    while at < data.len() {
        let rest = &data[at..];
        let (len, step) = match rest.iter().position(|&b| b == b'\n') {
            Some(n) if n <= max => (n, n + 1),
            Some(_) => (max, max),
            None if rest.len() >= max => (max, max),
            None if flush => (rest.len(), rest.len()),
            None => break,
        };
        let line = text(trim_eol(&rest[..len]));
        let begins = starts.is_match(&line);
        if !open.is_empty() && (begins || open_len + line.len() + 1 > max) {
            close(&mut out, &mut open, &mut open_len);
            open_at = at;
        }
        if open.is_empty() {
            open_at = at;
        }
        open_len += line.len() + 1;
        open.push(line);
        at += step;
    }
    if flush {
        close(&mut out, &mut open, &mut open_len);
        (out, at)
    } else {
        // The open record may still grow: leave it for the next read.
        (out, open_at.min(at))
    }
}

fn json_array(data: &[u8], max: usize, flush: bool) -> (Texts, usize) {
    let lead = data
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(data.len());
    let body = &data[lead..];
    if body.is_empty() {
        return (Vec::new(), data.len());
    }
    if body[0] != b'[' {
        // Not an array: hand the rest of the line over as a flagged text record.
        let n = body
            .iter()
            .position(|&b| b == b'\n')
            .map_or(if flush { body.len() } else { 0 }, |n| n + 1);
        if n == 0 {
            return (Vec::new(), lead);
        }
        return (
            vec![(text(trim_eol(&body[..n]).trim_ascii()), true)],
            lead + n,
        );
    }
    match array_end(body) {
        Some(end) => {
            match serde_json::from_slice::<Vec<Box<serde_json::value::RawValue>>>(&body[..end]) {
                Ok(items) => (
                    items
                        .into_iter()
                        .map(|i| (i.get().to_owned(), false))
                        .collect(),
                    lead + end,
                ),
                Err(_) => (vec![(text(&body[..end]), true)], lead + end),
            }
        }
        None if body.len() > MAX_ARRAY_BYTES.max(max) || flush => {
            let n = body.len().min(MAX_ARRAY_BYTES.max(max));
            (vec![(text(&body[..n]), true)], lead + n)
        }
        None => (Vec::new(), lead),
    }
}

/// The length of the array that opens `body` (which starts with `[`), or `None` while it is open.
fn array_end(body: &[u8]) -> Option<usize> {
    let (mut depth, mut in_string, mut escaped) = (0usize, false, false);
    for (i, &b) in body.iter().enumerate() {
        if in_string {
            match (escaped, b) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => in_string = false,
                (false, _) => {}
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'[' | b'{' => depth += 1,
            b']' | b'}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(i + 1);
                }
            }
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tributary_proto::config::v1::{CsvFormat, JsonArrayFraming, JsonFormat, MultilineFraming};

    fn texts(t: &Taken) -> Vec<String> {
        t.records
            .iter()
            .map(|r| match &r.body.kind {
                Some(Kind::StringValue(s)) => s.clone(),
                other => format!("{other:?}"),
            })
            .collect()
    }

    fn breaker(
        framing: event_breaker::Framing,
        format: Option<event_breaker::Format>,
        max: u32,
    ) -> Breaker {
        Breaker::compile(Some(&EventBreaker {
            framing: Some(framing),
            format,
            max_event_bytes: max,
        }))
        .unwrap()
    }

    fn multi(pattern: &str, max: u32) -> Breaker {
        breaker(
            event_breaker::Framing::Multiline(MultilineFraming {
                start_pattern: pattern.into(),
                flush_after: None,
            }),
            None,
            max,
        )
    }

    #[test]
    fn complete_lines_are_taken_and_a_partial_one_waits() {
        let t = Breaker::lines().take(b"one\ntwo\r\nthr", false);
        assert_eq!(texts(&t), ["one", "two"]);
        assert_eq!(t.consumed, 9);
    }

    #[test]
    fn flush_takes_the_unterminated_last_line() {
        let t = Breaker::lines().take(b"one\nthr", true);
        assert_eq!(texts(&t), ["one", "thr"]);
        assert_eq!(t.consumed, 7);
    }

    #[test]
    fn empty_lines_are_consumed_but_deliver_nothing() {
        let t = Breaker::lines().take(b"\n\na\n\r\n", false);
        assert_eq!(texts(&t), ["a"]);
        assert_eq!(t.consumed, 6);
    }

    #[test]
    fn a_line_over_the_limit_comes_in_pieces() {
        let b = breaker(event_breaker::Framing::Lines(Default::default()), None, 4);
        let t = b.take(b"abcdefghij\n", false);
        assert_eq!(texts(&t), ["abcd", "efgh", "ij"]);
        assert_eq!(t.consumed, 11);
    }

    #[test]
    fn multiline_keeps_a_stack_trace_in_one_record_and_leaves_the_open_one() {
        let b = multi(r"^\d{4}-\d{2}-\d{2}", 4096);
        let data = b"2026-01-01 boom\n  at a\n  at b\n2026-01-02 ok\n2026-01-03 last\n  more\n";
        let t = b.take(data, false);
        assert_eq!(
            texts(&t),
            ["2026-01-01 boom\n  at a\n  at b", "2026-01-02 ok"]
        );
        assert_eq!(&data[t.consumed..], b"2026-01-03 last\n  more\n");
        let t = b.take(&data[t.consumed..], true);
        assert_eq!(texts(&t), ["2026-01-03 last\n  more"]);
    }

    #[test]
    fn multiline_cuts_a_record_that_would_pass_the_limit() {
        let b = multi("^S", 16);
        let t = b.take(b"S one\nxxxxxxxx\nyyyyyyyy\n", true);
        assert_eq!(texts(&t), ["S one\nxxxxxxxx", "yyyyyyyy"]);
    }

    #[test]
    fn a_bad_pattern_is_refused_at_compile_time() {
        let e = Breaker::compile(Some(&EventBreaker {
            framing: Some(event_breaker::Framing::Multiline(MultilineFraming {
                start_pattern: "(".into(),
                flush_after: None,
            })),
            ..Default::default()
        }));
        assert!(matches!(e, Err(BreakerError::Pattern(_))));
    }

    #[test]
    fn json_format_structures_the_body_and_flags_bad_json() {
        let b = breaker(
            event_breaker::Framing::Lines(Default::default()),
            Some(event_breaker::Format::Json(JsonFormat {})),
            0,
        );
        let t = b.take(b"{\"a\":1,\"b\":[true,\"x\"]}\nnot json\n", false);
        assert!(!t.records[0].parse_error);
        let Some(Kind::MapValue(m)) = &t.records[0].body.kind else {
            panic!("a map body");
        };
        assert_eq!(m.fields["a"].kind, Some(Kind::IntValue(1)));
        assert!(t.records[1].parse_error);
        assert_eq!(texts(&t)[1], "not json");
    }

    #[test]
    fn csv_format_names_fields_and_keeps_extras() {
        let b = breaker(
            event_breaker::Framing::Lines(Default::default()),
            Some(event_breaker::Format::Csv(CsvFormat {
                columns: vec!["ip".into(), "msg".into()],
                delimiter: String::new(),
            })),
            0,
        );
        let t = b.take(b"1.2.3.4,\"hello, world\",extra\n", false);
        let Some(Kind::MapValue(m)) = &t.records[0].body.kind else {
            panic!("a map body");
        };
        assert_eq!(
            m.fields["msg"].kind,
            Some(Kind::StringValue("hello, world".into()))
        );
        assert_eq!(m.fields["_2"].kind, Some(Kind::StringValue("extra".into())));
    }

    #[test]
    fn json_array_framing_yields_each_element_and_waits_for_the_end() {
        let b = breaker(
            event_breaker::Framing::JsonArray(JsonArrayFraming {}),
            Some(event_breaker::Format::Json(JsonFormat {})),
            0,
        );
        let t = b.take(b" [{\"a\":\"]\"}, 2 ,\"s\"] [1", false);
        assert_eq!(t.records.len(), 3);
        assert_eq!(t.consumed, 20);
        let t = b.take(b"[1", false);
        assert_eq!((t.records.len(), t.consumed), (0, 0));
        let t = b.take(b"[1", true);
        assert!(
            t.records[0].parse_error,
            "an array cut short is delivered flagged"
        );
    }

    proptest! {
        /// Oracle: splitting on '\n' is the answer for short lines, and reading in two parts at
        /// any point gives the same lines as reading whole.
        #[test]
        fn lines_in_two_parts_equal_lines_whole(
            ls in proptest::collection::vec("[a-z]{1,10}", 0..20),
            cut in 0usize..400,
        ) {
            let text: String = ls.iter().map(|l| format!("{l}\n")).collect();
            let bytes = text.as_bytes();
            let cut = cut.min(bytes.len());
            let b = Breaker::lines();
            let first = b.take(&bytes[..cut], false);
            let mut joined = texts(&first);
            let second = b.take(&bytes[first.consumed..], false);
            joined.extend(texts(&second));
            prop_assert_eq!(joined, ls);
        }

        /// Oracle: records built from a start line plus continuation lines come back as exactly
        /// those records, however the input is cut in two.
        #[test]
        fn multiline_in_two_parts_equals_the_records(
            recs in proptest::collection::vec(
                (("S[a-z]{0,5}"), proptest::collection::vec("c[a-z]{0,5}", 0..4)), 1..8),
            cut in 0usize..600,
        ) {
            let b = multi("^S", 4096);
            let expected: Vec<String> = recs.iter().map(|(s, cs)| {
                let mut v = vec![s.clone()];
                v.extend(cs.iter().cloned());
                v.join("\n")
            }).collect();
            let data: String = expected.iter().map(|r| format!("{r}\n")).collect();
            let bytes = data.as_bytes();
            let cut = cut.min(bytes.len());
            let first = b.take(&bytes[..cut], false);
            let mut joined = texts(&first);
            let rest = &bytes[first.consumed..];
            let second = b.take(rest, true);
            joined.extend(texts(&second));
            prop_assert_eq!(joined, expected);
        }
    }

    fn cri_breaker() -> Breaker {
        Breaker::compile(Some(&EventBreaker {
            framing: Some(event_breaker::Framing::Cri(Default::default())),
            ..Default::default()
        }))
        .unwrap()
    }

    #[test]
    fn rfc3339_times_match_known_epochs() {
        // Oracles from `date -u -d ... +%s`.
        assert_eq!(rfc3339_nanos("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            rfc3339_nanos("2000-02-29T12:34:56Z"),
            Some(951_827_696_000_000_000)
        );
        assert_eq!(
            rfc3339_nanos("2026-12-27T10:00:00.5Z"),
            Some(1_798_365_600_500_000_000)
        );
        assert_eq!(
            rfc3339_nanos("2026-12-27T12:00:00.000000001+02:00"),
            Some(1_798_365_600_000_000_001)
        );
        for bad in [
            "",
            "2026-12-27",
            "2026-13-01T00:00:00Z",
            "x",
            "2026-12-27T10:00:00.1234567890Z",
        ] {
            assert_eq!(rfc3339_nanos(bad), None, "{bad}");
        }
    }

    #[test]
    fn cri_lines_become_records_with_time_and_stream() {
        let t = cri_breaker().take(
            b"2026-12-27T10:00:00.5Z stdout F hello\n2026-12-27T10:00:01Z stderr F oops\n",
            false,
        );
        assert_eq!(texts(&t), ["hello", "oops"]);
        assert_eq!(t.records[0].time_unix_nano, 1_798_365_600_500_000_000);
        assert_eq!(
            t.records[1].attributes["log.iostream"].kind,
            Some(Kind::StringValue("stderr".into()))
        );
    }

    #[test]
    fn cri_partial_lines_are_joined_and_an_open_one_stays_unconsumed() {
        let data = b"2026-12-27T10:00:00Z stdout P hel\n2026-12-27T10:00:00Z stdout P lo \n2026-12-27T10:00:00Z stdout F world\n2026-12-27T10:00:01Z stdout P open\n";
        let t = cri_breaker().take(data, false);
        assert_eq!(texts(&t), ["hello world"]);
        let first_open = data.len() - b"2026-12-27T10:00:01Z stdout P open\n".len();
        assert_eq!(
            t.consumed, first_open,
            "the checkpoint stays before the open record"
        );
        let t = cri_breaker().take(&data[t.consumed..], true);
        assert_eq!(texts(&t), ["open"]);
    }

    #[test]
    fn a_line_that_is_not_cri_is_delivered_flagged() {
        let t = cri_breaker().take(b"plain text\n2026-12-27T10:00:00Z stdout F ok\n", false);
        assert_eq!(texts(&t), ["plain text", "ok"]);
        assert!(t.records[0].parse_error && !t.records[1].parse_error);
    }

    #[test]
    fn a_cri_record_longer_than_the_bound_is_closed_early() {
        let b = Breaker::compile(Some(&EventBreaker {
            framing: Some(event_breaker::Framing::Cri(Default::default())),
            max_event_bytes: 64,
            ..Default::default()
        }))
        .unwrap();
        let line = format!("2026-12-27T10:00:00Z stdout P {}\n", "x".repeat(40));
        let t = b.take(format!("{line}{line}{line}").as_bytes(), false);
        assert_eq!(t.records.len(), 1, "two parts reached the bound");
        assert_eq!(
            t.records[0].body,
            Value {
                kind: Some(Kind::StringValue("x".repeat(80)))
            }
        );
    }

    proptest! {
        // Cutting the input anywhere and offering the rest again gives the same records.
        #[test]
        fn cri_in_two_parts_equals_whole(cut in 0usize..300, partials in proptest::collection::vec(proptest::bool::ANY, 1..6)) {
            let mut bytes = Vec::new();
            for (i, p) in partials.iter().enumerate() {
                bytes.extend(format!("2026-12-27T10:00:0{}Z stdout {} m{i}\n", i % 10, if *p { "P" } else { "F" }).bytes());
            }
            let cut = cut.min(bytes.len());
            let b = cri_breaker();
            let whole = texts(&b.take(&bytes, true));
            let first = b.take(&bytes[..cut], false);
            let mut joined = texts(&first);
            joined.extend(texts(&b.take(&bytes[first.consumed..], true)));
            prop_assert_eq!(joined, whole);
        }
    }
}
