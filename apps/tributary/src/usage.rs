// SPDX-License-Identifier: AGPL-3.0-or-later

//! `tributary usage report`: usage of a tenant over a time range, read from the control plane's
//! Usage API (`ListUsage`). The control plane stores what nodes reported in closed windows under
//! the time the node measured them, so a node that was offline shows its data in the right
//! minute. This module is the pure part: time arguments, grouping names and the table; the calls
//! are in `commands`.

use std::str::FromStr;

use prost_types::Timestamp;
use tributary_proto::fleet::v1::{UsageGroupBy, UsageKind, UsageRow};

/// A bad command-line argument.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub(crate) enum UsageArgError {
    #[error("'{0}' is not a time: use RFC 3339 (2024-02-29T13:00:00Z), now, or now-30m / now-2h / now-7d")]
    Time(String),
    #[error("'{0}' is not a column: use group, node, stage, kind, reason, window, hour or day")]
    Column(String),
}

/// A `--from` / `--to` value at `now_ms`: RFC 3339, `now`, or `now-<n><s|m|h|d>`.
pub(crate) fn parse_time(text: &str, now_ms: u64) -> Result<Timestamp, UsageArgError> {
    let bad = || UsageArgError::Time(text.to_owned());
    let at = |ms: u64| Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    };
    let Some(offset) = text.strip_prefix("now") else {
        return Timestamp::from_str(text).map_err(|_| bad());
    };
    if offset.is_empty() {
        return Ok(at(now_ms));
    }
    let amount = offset.strip_prefix('-').ok_or_else(bad)?;
    // The unit is the last character, whatever its width, so no byte index can split a character.
    let (unit_at, unit) = amount.char_indices().next_back().ok_or_else(bad)?;
    let n: u64 = amount[..unit_at].parse().map_err(|_| bad())?;
    let unit_ms = match unit {
        's' => 1000,
        'm' => 60_000,
        'h' => 3_600_000,
        'd' => 86_400_000,
        _ => return Err(bad()),
    };
    Ok(at(now_ms.saturating_sub(n.saturating_mul(unit_ms))))
}

/// The group-by column named on the command line.
pub(crate) fn parse_column(name: &str) -> Result<UsageGroupBy, UsageArgError> {
    match name {
        "group" => Ok(UsageGroupBy::UsageGroupByGroup),
        "node" => Ok(UsageGroupBy::UsageGroupByNode),
        "stage" => Ok(UsageGroupBy::UsageGroupByStage),
        "kind" => Ok(UsageGroupBy::UsageGroupByKind),
        "reason" => Ok(UsageGroupBy::UsageGroupByReason),
        "window" => Ok(UsageGroupBy::UsageGroupByWindow),
        "hour" => Ok(UsageGroupBy::UsageGroupByHour),
        "day" => Ok(UsageGroupBy::UsageGroupByDay),
        _ => Err(UsageArgError::Column(name.to_owned())),
    }
}

fn human(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let (mut v, mut u) = (bytes as f64, 0);
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{bytes} B")
    } else {
        format!("{v:.1} {}", UNITS[u])
    }
}

fn kind_name(kind: i32) -> &'static str {
    match UsageKind::try_from(kind).unwrap_or_default() {
        UsageKind::UsageKindUnspecified => "",
        UsageKind::UsageKindSourceReceived => "received",
        UsageKind::UsageKindSinkSent => "sent",
        UsageKind::UsageKindDropped => "dropped",
        UsageKind::UsageKindDeadLettered => "dead-lettered",
    }
}

/// The table of rows: one column per requested grouping, then events, bytes, windows and how many
/// windows were late. A last line totals the rows.
pub(crate) fn render(rows: &[UsageRow], by: &[UsageGroupBy]) -> String {
    let has = |c: UsageGroupBy| by.contains(&c);
    let time_column = [
        UsageGroupBy::UsageGroupByWindow,
        UsageGroupBy::UsageGroupByHour,
        UsageGroupBy::UsageGroupByDay,
    ]
    .into_iter()
    .find(|c| has(*c));
    let mut header: Vec<&str> = Vec::new();
    for (column, title) in [
        (UsageGroupBy::UsageGroupByGroup, "GROUP"),
        (UsageGroupBy::UsageGroupByNode, "NODE"),
        (UsageGroupBy::UsageGroupByStage, "STAGE"),
        (UsageGroupBy::UsageGroupByKind, "KIND"),
        (UsageGroupBy::UsageGroupByReason, "REASON"),
    ] {
        if has(column) {
            header.push(title);
        }
    }
    if time_column.is_some() {
        header.insert(0, "TIME");
    }
    let label_count = header.len();
    header.extend(["EVENTS", "BYTES", "WINDOWS", "LATE"]);
    let mut table: Vec<Vec<String>> = vec![header.iter().map(|h| (*h).to_owned()).collect()];
    let (mut events, mut bytes, mut windows, mut late) = (0u64, 0u64, 0u64, 0u64);
    for r in rows {
        let mut cells = Vec::new();
        if time_column.is_some() {
            cells.push(
                r.window_start
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
            );
        }
        if has(UsageGroupBy::UsageGroupByGroup) {
            cells.push(r.group.clone());
        }
        if has(UsageGroupBy::UsageGroupByNode) {
            cells.push(r.node.clone());
        }
        if has(UsageGroupBy::UsageGroupByStage) {
            cells.push(r.stage.clone());
        }
        if has(UsageGroupBy::UsageGroupByKind) {
            cells.push(kind_name(r.kind).to_owned());
        }
        if has(UsageGroupBy::UsageGroupByReason) {
            cells.push(r.reason.clone());
        }
        cells.extend([
            r.events.to_string(),
            human(r.bytes),
            r.windows.to_string(),
            r.late_windows.to_string(),
        ]);
        table.push(cells);
        events = events.saturating_add(r.events);
        bytes = bytes.saturating_add(r.bytes);
        windows = windows.saturating_add(r.windows);
        late = late.saturating_add(r.late_windows);
    }
    let mut total = vec![String::new(); label_count];
    if let Some(first) = total.first_mut() {
        "total".clone_into(first);
    }
    total.extend([
        events.to_string(),
        human(bytes),
        windows.to_string(),
        late.to_string(),
    ]);
    table.push(total);
    let widths: Vec<usize> = (0..header.len())
        .map(|i| {
            table
                .iter()
                .map(|row| row[i].chars().count())
                .max()
                .unwrap_or(0)
        })
        .collect();
    let mut out = String::new();
    for row in &table {
        let line: Vec<String> = row
            .iter()
            .enumerate()
            .map(|(i, c)| {
                if i < label_count {
                    format!("{c:<w$}", w = widths[i])
                } else {
                    format!("{c:>w$}", w = widths[i])
                }
            })
            .collect();
        out.push_str(line.join("  ").trim_end());
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_709_214_327_000;

    #[test]
    fn times_are_rfc3339_now_or_now_minus_an_amount() {
        let secs = |t: Timestamp| t.seconds;
        assert_eq!(secs(parse_time("now", NOW).unwrap()), 1_709_214_327);
        assert_eq!(
            secs(parse_time("now-30m", NOW).unwrap()),
            1_709_214_327 - 1800
        );
        assert_eq!(
            secs(parse_time("now-2h", NOW).unwrap()),
            1_709_214_327 - 7200
        );
        assert_eq!(
            secs(parse_time("now-7d", NOW).unwrap()),
            1_709_214_327 - 604_800
        );
        assert_eq!(
            secs(parse_time("2024-02-29T13:00:00Z", NOW).unwrap()),
            1_709_211_600
        );
        for bad in [
            "",
            "yesterday",
            "now+5m",
            "now-",
            "now-5",
            "now-5w",
            "now-xm",
            // A multi-byte last character is a bad unit, not a panic.
            "now-5é",
            "now-é",
            "now-5分",
        ] {
            assert!(parse_time(bad, NOW).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_table_aligns_by_characters_not_bytes_and_totals_do_not_overflow() {
        let row = |stage: &str, events: u64| UsageRow {
            stage: stage.into(),
            events,
            bytes: u64::MAX,
            windows: u64::MAX,
            late_windows: u64::MAX,
            ..Default::default()
        };
        let text = render(
            &[row("source:éé", u64::MAX), row("source:a", u64::MAX)],
            &[UsageGroupBy::UsageGroupByStage],
        );
        let lines: Vec<&str> = text.lines().collect();
        // The stage column is as wide as its longest value in characters (9: a two-byte letter is
        // one column), then two spaces, then the first digit of the events.
        assert_eq!(lines[1].chars().nth(11), Some('1'), "{text}");
        assert_eq!(lines[2].chars().nth(11), Some('1'), "{text}");
        assert!(lines[3].contains(&u64::MAX.to_string()), "{}", lines[3]);
    }

    #[test]
    fn columns_have_the_names_the_help_lists() {
        for (name, want) in [
            ("group", UsageGroupBy::UsageGroupByGroup),
            ("node", UsageGroupBy::UsageGroupByNode),
            ("stage", UsageGroupBy::UsageGroupByStage),
            ("kind", UsageGroupBy::UsageGroupByKind),
            ("reason", UsageGroupBy::UsageGroupByReason),
            ("window", UsageGroupBy::UsageGroupByWindow),
            ("hour", UsageGroupBy::UsageGroupByHour),
            ("day", UsageGroupBy::UsageGroupByDay),
        ] {
            assert_eq!(parse_column(name), Ok(want));
        }
        assert!(parse_column("colour").is_err());
    }

    #[test]
    fn the_table_shows_one_column_per_grouping_and_totals_the_rows() {
        let rows = vec![
            UsageRow {
                window_start: Some(Timestamp {
                    seconds: 1_709_211_600,
                    nanos: 0,
                }),
                stage: "source:web".into(),
                events: 1000,
                bytes: 3 * 1024 * 1024,
                windows: 1,
                ..Default::default()
            },
            UsageRow {
                window_start: Some(Timestamp {
                    seconds: 1_709_211_660,
                    nanos: 0,
                }),
                stage: "source:web".into(),
                events: 24,
                bytes: 512,
                windows: 1,
                late_windows: 1,
                ..Default::default()
            },
        ];
        let text = render(
            &rows,
            &[
                UsageGroupBy::UsageGroupByStage,
                UsageGroupBy::UsageGroupByWindow,
            ],
        );
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 4);
        assert!(
            lines[0].starts_with("TIME")
                && lines[0].contains("STAGE")
                && lines[0].ends_with("LATE")
        );
        assert!(lines[1].starts_with("2024-02-29T13:00:00Z") && lines[1].contains("3.0 MiB"));
        assert!(lines[2].starts_with("2024-02-29T13:01:00Z") && lines[2].contains("512 B"));
        assert!(lines[3].starts_with("total") && lines[3].contains("1024"));
        assert!(lines[3].ends_with("1"), "late total: {}", lines[3]);
    }
}
