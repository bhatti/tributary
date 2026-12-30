// SPDX-License-Identifier: AGPL-3.0-or-later

//! The host metrics source: every interval it reads the host's counters (via `sysinfo`) into a
//! plain [`Snapshot`], and a pure function turns the snapshot into metric events named after the
//! OpenTelemetry system semantic conventions. Reading and mapping are separate so the mapping is
//! tested against known numbers and the reading against the real host.

use super::out::{now_nanos, Out};
use crate::adapters::source::BatchSink;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use sysinfo::{Disks, Networks, System, MINIMUM_CPU_UPDATE_INTERVAL};
use tributary_proto::config::v1::host_metrics_source::Collector;
use tributary_proto::event::v1::{metric::Kind, value::Kind as ValueKind, Event, Metric, Value};

/// What a host source reads.
#[derive(Clone, Debug)]
pub(crate) struct Settings {
    pub(crate) interval: Duration,
    pub(crate) collectors: Vec<Collector>,
    pub(crate) labels: HashMap<String, String>,
}

/// One disk.
#[derive(Debug, PartialEq)]
pub(crate) struct DiskUse {
    pub(crate) mountpoint: String,
    pub(crate) device: String,
    pub(crate) total: u64,
    pub(crate) available: u64,
}

/// One network interface's cumulative byte counts.
#[derive(Debug, PartialEq)]
pub(crate) struct NetUse {
    pub(crate) device: String,
    pub(crate) received: u64,
    pub(crate) transmitted: u64,
}

/// The host's counters at one moment.
#[derive(Debug, PartialEq)]
pub(crate) struct Snapshot {
    /// Busy share of all CPUs, 0 to 1.
    pub(crate) cpu: f64,
    /// One, five and fifteen minutes; `None` where the system has no load average.
    pub(crate) load: Option<[f64; 3]>,
    pub(crate) memory_total: u64,
    pub(crate) memory_used: u64,
    pub(crate) disks: Vec<DiskUse>,
    pub(crate) networks: Vec<NetUse>,
}

fn text(s: &str) -> Value {
    Value {
        kind: Some(ValueKind::StringValue(s.to_owned())),
    }
}

fn ratio(part: u64, whole: u64) -> f64 {
    if whole == 0 {
        0.0
    } else {
        part as f64 / whole as f64
    }
}

/// The metric events of `snapshot` for the chosen collectors (all when the list is empty).
pub(crate) fn events(
    snapshot: &Snapshot,
    collectors: &[Collector],
    host: &str,
    labels: &HashMap<String, String>,
    now: u64,
) -> Vec<Event> {
    let wants = |c: Collector| collectors.is_empty() || collectors.contains(&c);
    let mut out = Vec::new();
    let mut push = |name: &str, unit: &str, kind: Kind, value: f64, extra: &[(&str, &str)]| {
        let mut attributes: HashMap<String, Value> =
            labels.iter().map(|(k, v)| (k.clone(), text(v))).collect();
        attributes.insert("host.name".to_owned(), text(host));
        for (k, v) in extra {
            attributes.insert((*k).to_owned(), text(v));
        }
        out.push(Event {
            time_unix_nano: now,
            observed_time_unix_nano: now,
            attributes,
            metric: Some(Metric {
                name: name.to_owned(),
                unit: unit.to_owned(),
                kind: kind as i32,
                value,
            }),
            ..Default::default()
        });
    };
    if wants(Collector::CollectorCpu) {
        push(
            "system.cpu.utilization",
            "1",
            Kind::KindGauge,
            snapshot.cpu,
            &[],
        );
        if let Some(load) = snapshot.load {
            for (name, v) in ["1m", "5m", "15m"].into_iter().zip(load) {
                push(
                    &format!("system.cpu.load_average.{name}"),
                    "{thread}",
                    Kind::KindGauge,
                    v,
                    &[],
                );
            }
        }
    }
    if wants(Collector::CollectorMemory) {
        let free = snapshot.memory_total.saturating_sub(snapshot.memory_used);
        for (state, v) in [("used", snapshot.memory_used), ("free", free)] {
            push(
                "system.memory.usage",
                "By",
                Kind::KindGauge,
                v as f64,
                &[("system.memory.state", state)],
            );
        }
        push(
            "system.memory.utilization",
            "1",
            Kind::KindGauge,
            ratio(snapshot.memory_used, snapshot.memory_total),
            &[],
        );
    }
    if wants(Collector::CollectorFilesystem) {
        for d in &snapshot.disks {
            let used = d.total.saturating_sub(d.available);
            for (state, v) in [("used", used), ("free", d.available)] {
                push(
                    "system.filesystem.usage",
                    "By",
                    Kind::KindGauge,
                    v as f64,
                    &[
                        ("system.filesystem.state", state),
                        ("system.filesystem.mountpoint", &d.mountpoint),
                        ("system.device", &d.device),
                    ],
                );
            }
            push(
                "system.filesystem.utilization",
                "1",
                Kind::KindGauge,
                ratio(used, d.total),
                &[
                    ("system.filesystem.mountpoint", &d.mountpoint),
                    ("system.device", &d.device),
                ],
            );
        }
    }
    if wants(Collector::CollectorNetwork) {
        for n in &snapshot.networks {
            for (direction, v) in [("receive", n.received), ("transmit", n.transmitted)] {
                push(
                    "system.network.io",
                    "By",
                    Kind::KindCounter,
                    v as f64,
                    &[
                        ("network.io.direction", direction),
                        ("system.device", &n.device),
                    ],
                );
            }
        }
    }
    out
}

/// Reads the host. CPU utilization is the change since the previous read of `system`.
fn read(system: &mut System, disks: &mut Disks, networks: &mut Networks) -> Snapshot {
    system.refresh_cpu_usage();
    system.refresh_memory();
    disks.refresh(true);
    networks.refresh(true);
    let load = System::load_average();
    Snapshot {
        cpu: f64::from(system.global_cpu_usage()) / 100.0,
        load: load.ok().map(|l| [l.one, l.five, l.fifteen]),
        memory_total: system.total_memory(),
        memory_used: system.used_memory(),
        disks: disks
            .iter()
            .map(|d| DiskUse {
                mountpoint: d.mount_point().to_string_lossy().into_owned(),
                device: d.name().to_string_lossy().into_owned(),
                total: d.total_space(),
                available: d.available_space(),
            })
            .collect(),
        networks: networks
            .iter()
            .map(|(name, n)| NetUse {
                device: name.to_string_lossy().into_owned(),
                received: n.total_received(),
                transmitted: n.total_transmitted(),
            })
            .collect(),
    }
}

/// Reports until the task is dropped.
pub(crate) async fn run(source: String, settings: Settings, sink: Arc<dyn BatchSink>) {
    let out = Out::new(source, sink);
    let host = System::host_name().unwrap_or_default();
    let unavailable = |what: &str, e: &sysinfo::Error| {
        tracing::error!(source = %out.source, error = %e, "host {what} are unavailable on this system");
    };
    let mut system = match System::new() {
        Ok(s) => s,
        Err(e) => return unavailable("metrics", &e),
    };
    let (Ok(mut disks), Ok(mut networks)) = (
        Disks::new_with_refreshed_list().inspect_err(|e| unavailable("disks", e)),
        Networks::new_with_refreshed_list().inspect_err(|e| unavailable("networks", e)),
    ) else {
        return;
    };
    // Utilization needs two reads a moment apart; the first read only sets the baseline.
    system.refresh_cpu_usage();
    tokio::time::sleep(MINIMUM_CPU_UPDATE_INTERVAL).await;
    let mut tick = tokio::time::interval(settings.interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let snapshot = read(&mut system, &mut disks, &mut networks);
        let batch = events(
            &snapshot,
            &settings.collectors,
            &host,
            &settings.labels,
            now_nanos(),
        );
        if !batch.is_empty() && !out.deliver(batch).await {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot() -> Snapshot {
        Snapshot {
            cpu: 0.25,
            load: Some([1.0, 2.0, 3.0]),
            memory_total: 1000,
            memory_used: 400,
            disks: vec![DiskUse {
                mountpoint: "/".into(),
                device: "disk1".into(),
                total: 200,
                available: 50,
            }],
            networks: vec![NetUse {
                device: "en0".into(),
                received: 10,
                transmitted: 20,
            }],
        }
    }

    fn find<'a>(events: &'a [Event], name: &str, attr: Option<(&str, &str)>) -> &'a Metric {
        events
            .iter()
            .find(|e| {
                e.metric.as_ref().is_some_and(|m| m.name == name)
                    && attr.is_none_or(|(k, v)| e.attributes.get(k) == Some(&text(v)))
            })
            .unwrap_or_else(|| panic!("no {name} {attr:?}"))
            .metric
            .as_ref()
            .unwrap()
    }

    #[test]
    fn a_snapshot_maps_to_semantic_convention_metrics() {
        let labels = HashMap::from([("env".to_owned(), "prod".to_owned())]);
        let e = events(&snapshot(), &[], "h1", &labels, 7);
        assert_eq!(find(&e, "system.cpu.utilization", None).value, 0.25);
        assert_eq!(find(&e, "system.cpu.load_average.5m", None).value, 2.0);
        let used = find(
            &e,
            "system.memory.usage",
            Some(("system.memory.state", "used")),
        );
        let free = find(
            &e,
            "system.memory.usage",
            Some(("system.memory.state", "free")),
        );
        assert_eq!((used.value, free.value), (400.0, 600.0));
        assert_eq!(find(&e, "system.memory.utilization", None).value, 0.4);
        let fs_used = find(
            &e,
            "system.filesystem.usage",
            Some(("system.filesystem.state", "used")),
        );
        assert_eq!(fs_used.value, 150.0);
        assert_eq!(find(&e, "system.filesystem.utilization", None).value, 0.75);
        let rx = find(
            &e,
            "system.network.io",
            Some(("network.io.direction", "receive")),
        );
        assert_eq!((rx.value, rx.kind), (10.0, Kind::KindCounter as i32));
        assert!(e.iter().all(|x| x.attributes["host.name"] == text("h1")
            && x.attributes["env"] == text("prod")
            && x.time_unix_nano == 7));
    }

    #[test]
    fn only_the_chosen_collectors_report_and_an_empty_disk_is_not_a_division_by_zero() {
        let mut s = snapshot();
        s.disks[0].total = 0;
        s.disks[0].available = 0;
        let e = events(
            &s,
            &[Collector::CollectorFilesystem],
            "h",
            &HashMap::new(),
            1,
        );
        assert!(e.iter().all(|x| x
            .metric
            .as_ref()
            .unwrap()
            .name
            .starts_with("system.filesystem")));
        assert_eq!(find(&e, "system.filesystem.utilization", None).value, 0.0);
    }
}
