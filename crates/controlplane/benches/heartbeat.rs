// SPDX-License-Identifier: AGPL-3.0-or-later

//! Heartbeat cost of one leader replica against a plain-Rust floor.
//!
//! `cargo bench -p tributary-controlplane --bench heartbeat` prints, for each fleet size and
//! state of the fleet, heartbeats per second and latency percentiles across `WORKERS` concurrent
//! callers on an in-memory store (so the numbers are the leader's own cost, not a network's).
//! Cases: `steady` (every node runs the desired config), `behind` (no node does, one slot at a
//! time, so every heartbeat consults the rollout), and `floor`, a hash lookup under a mutex that
//! answers the same reply, which is the least any design pays.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use object_store::memory::InMemory;
use prost::Message;
use tributary_controlplane::catalog::{put_fragment_version, put_group};
use tributary_controlplane::{Leader, LeaderOptions, Store};
use tributary_proto::config::v1::{
    sink, source, Capability, ConfigComponents, FileSink, OtlpGrpcSource, Pipeline, Route, Sink,
    Source,
};
use tributary_proto::fleet::prv::task::Action;
use tributary_proto::fleet::prv::{
    ConfigState, HealthState, Heartbeat, Hello, NodeHealth, TaskRequest,
};
use tributary_proto::fleet::v1::rollout_policy::Strategy;
use tributary_proto::fleet::v1::{
    ConfigFragmentVersion, FragmentRef, Group, NodeSelector, Rolling, RolloutPolicy,
};

const FRAGMENT: &str = "tenants/acme/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV";
const GROUP: &str = "tenants/acme/groups/edge";
const WORKERS: usize = 8;

async fn catalog() -> Store {
    let store = Store::new(Arc::new(InMemory::new()), "tenants/acme");
    let comps = ConfigComponents {
        sources: vec![Source {
            id: "in".into(),
            kind: Some(source::Kind::OtlpGrpc(OtlpGrpcSource {
                listen: "127.0.0.1:0".into(),
            })),
        }],
        sinks: vec![Sink {
            id: "file".into(),
            kind: Some(sink::Kind::File(FileSink {
                path: "/tmp/out.ndjson".into(),
            })),
            ..Default::default()
        }],
        pipelines: vec![Pipeline {
            id: "pass".into(),
            outputs: vec![tributary_proto::config::v1::Output {
                sink: "file".into(),
                filter: String::new(),
            }],
            ..Default::default()
        }],
        routes: vec![Route {
            source: "in".into(),
            pipeline: "pass".into(),
            ..Default::default()
        }],
    };
    put_fragment_version(
        &store,
        &ConfigFragmentVersion {
            name: FRAGMENT.into(),
            fragment: Some(comps),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    put_group(
        &store,
        &Group {
            name: GROUP.into(),
            selector: Some(NodeSelector {
                match_labels: [("role".to_string(), "edge".to_string())].into(),
                requirements: vec![],
            }),
            fragments: vec![FragmentRef {
                fragment_version: FRAGMENT.into(),
                params: Default::default(),
            }],
            rollout: Some(RolloutPolicy {
                strategy: Some(Strategy::Rolling(Rolling {
                    max_unavailable_percent: 100,
                    max_concurrent: 1,
                    pause_between_batches: None,
                })),
                ..Default::default()
            }),
            etag: "e1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    store
}

fn beat(id: &str, hash: &str, running: &str) -> Heartbeat {
    Heartbeat {
        node_id: id.into(),
        hello_hash: hash.into(),
        config: Some(ConfigState {
            running_sha256: running.into(),
            ..Default::default()
        }),
        health: Some(NodeHealth {
            state: HealthState::HealthStateHealthy as i32,
            ..Default::default()
        }),
        ..Default::default()
    }
}

struct Fleet {
    leader: Arc<Leader>,
    /// (node id, hello hash)
    nodes: Vec<(String, String)>,
    desired: String,
}

async fn fleet(n: usize) -> Fleet {
    let store = catalog().await;
    let leader = Arc::new(Leader::new(
        store,
        LeaderOptions {
            grant_ttl: Duration::from_secs(30),
            heartbeat: Duration::from_secs(10),
            max_heartbeat: Duration::from_secs(120),
            shed_utilization: 0.0,
        },
    ));
    let mut nodes = Vec::with_capacity(n);
    for i in 0..n {
        let id = format!("node-{i:07}");
        let hello = Hello {
            node_id: id.clone(),
            boot_id: ulid::Ulid::new().to_string(),
            software_version: "1.0.0".into(),
            capabilities: vec![Capability::CapabilityData as i32],
            ..Default::default()
        }
        .encode_to_vec();
        let labels: BTreeMap<String, String> = [("role".to_string(), "edge".to_string())].into();
        let hash = leader.hello(&hello, labels).unwrap();
        nodes.push((id, hash));
    }
    // One node takes the slot, redeems it and learns the digest the others will report.
    let (id, hash) = nodes[0].clone();
    let hint = leader.heartbeat(&beat(&id, &hash, ""), 1).await.unwrap();
    let task = leader
        .task(
            &TaskRequest {
                node_id: id,
                task_id: hint.tasks[0].id.clone(),
            },
            2,
        )
        .await
        .unwrap();
    let Some(Action::ConfigUpdate(offer)) = task.action else {
        panic!("expected a config update")
    };
    Fleet {
        leader,
        nodes,
        desired: offer.sha256,
    }
}

struct Result {
    /// Heartbeats the leader refused or shed (throttled), out of those sent.
    failed: usize,
    sent: usize,
    per_second: f64,
    p50_us: f64,
    p99_us: f64,
}

/// The wall clock the leader is told, one for the whole run so its load window moves forward as
/// it does in production (restarting it per pass would stack every pass into the same seconds).
fn clock() -> Instant {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *START.get_or_init(Instant::now)
}

/// Simulated time skipped by agents that wait out a `retry_after` (no real sleeping).
static WAITED_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn now_ms() -> u64 {
    10_000
        + clock().elapsed().as_millis() as u64
        + WAITED_MS.load(std::sync::atomic::Ordering::Relaxed)
}

fn summarize(mut lat: Vec<Duration>, failed: usize, wall: Duration) -> Result {
    let sent = lat.len();
    lat.sort();
    let at = |q: f64| lat[((lat.len() as f64 * q) as usize).min(lat.len() - 1)].as_secs_f64() * 1e6;
    Result {
        failed,
        sent,
        per_second: lat.len() as f64 / wall.as_secs_f64(),
        p50_us: at(0.5),
        p99_us: at(0.99),
    }
}

/// Every node sends `rounds` heartbeats through the leader; `running` is what they report.
async fn drive_leader(f: &Fleet, running: &str, rounds: usize) -> Result {
    let nodes = Arc::new(f.nodes.clone());
    let running = Arc::new(running.to_owned());
    let started = Instant::now();
    let mut tasks = Vec::new();
    for w in 0..WORKERS {
        let (leader, nodes, running) = (f.leader.clone(), nodes.clone(), running.clone());
        tasks.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            let mut failed = 0usize;
            for _ in 0..rounds {
                for (i, (id, hash)) in nodes.iter().enumerate() {
                    if i % WORKERS != w {
                        continue;
                    }
                    let hb = beat(id, hash, &running);
                    let t = Instant::now();
                    if leader.heartbeat(&hb, now_ms()).await.is_err() {
                        failed += 1;
                    }
                    lat.push(t.elapsed());
                }
            }
            (lat, failed)
        }));
    }
    let (mut all, mut failed) = (Vec::new(), 0);
    for t in tasks {
        let (l, f) = t.await.unwrap();
        all.extend(l);
        failed += f;
    }
    summarize(all, failed, started.elapsed())
}

/// The floor: a mutex-guarded map lookup that builds the same reply.
async fn drive_floor(f: &Fleet, rounds: usize) -> Result {
    let map: Arc<Mutex<HashMap<String, String>>> =
        Arc::new(Mutex::new(f.nodes.iter().cloned().collect()));
    let nodes = Arc::new(f.nodes.clone());
    let started = Instant::now();
    let mut tasks = Vec::new();
    for w in 0..WORKERS {
        let (map, nodes) = (map.clone(), nodes.clone());
        tasks.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            for _ in 0..rounds {
                for (i, (id, hash)) in nodes.iter().enumerate() {
                    if i % WORKERS != w {
                        continue;
                    }
                    let hb = beat(id, hash, "");
                    let t = Instant::now();
                    let known = map.lock().unwrap().get(&hb.node_id).cloned();
                    let reply = known.is_some_and(|h| h == hb.hello_hash);
                    std::hint::black_box(reply);
                    lat.push(t.elapsed());
                }
            }
            lat
        }));
    }
    let mut all = Vec::new();
    for t in tasks {
        all.extend(t.await.unwrap());
    }
    summarize(all, 0, started.elapsed())
}

/// Resident memory of this process in MB (the leader and its in-memory store live here).
fn rss_mb() -> u64 {
    use sysinfo::{get_current_pid, ProcessRefreshKind, ProcessesToUpdate, System};
    let Ok(pid) = get_current_pid() else { return 0 };
    let Ok(mut sys) = System::new() else { return 0 };
    sys.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_memory(),
    );
    sys.process(pid).map_or(0, |p| p.memory() / (1024 * 1024))
}

fn row(case: &str, n: usize, r: &Result) {
    println!(
        "{case:7} nodes={n:7} {:>10.0} heartbeats/s  p50={:>8.1}us  p99={:>9.1}us  refused={}/{}  rss={} MB",
        r.per_second, r.p50_us, r.p99_us, r.failed, r.sent, rss_mb()
    );
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() {
    let sizes: Vec<usize> = std::env::var("SIZES")
        .unwrap_or_else(|_| "1000,10000,50000".into())
        .split(',')
        .map(|s| s.parse().unwrap())
        .collect();
    for n in sizes {
        let before = rss_mb();
        let f = fleet(n).await;
        println!(
            "fleet   nodes={n:7} enrolled: +{} MB resident ({} bytes per node, store included)",
            rss_mb().saturating_sub(before),
            rss_mb().saturating_sub(before) * 1_048_576 / n as u64
        );
        let rounds = (200_000 / n).max(1);
        row("floor", n, &drive_floor(&f, rounds).await);
        // Cold start: every node sends its first heartbeat and retries what the leader sheds,
        // as an agent does after `retry_after`. Counted separately from the warm fleet below.
        let started = Instant::now();
        let mut passes = 0;
        loop {
            passes += 1;
            let r = drive_leader(&f, &f.desired.clone(), 1).await;
            if r.failed == 0 || passes == 50 {
                break;
            }
            // The shed nodes wait out the interval the leader tells them (10 s here).
            WAITED_MS.fetch_add(10_000, std::sync::atomic::Ordering::Relaxed);
        }
        println!(
            "cold    nodes={n:7} every node served after {passes} pass(es): {:.1}s of leader work, {:.0}s simulated waiting, rss={} MB",
            started.elapsed().as_secs_f64(),
            WAITED_MS.load(std::sync::atomic::Ordering::Relaxed) as f64 / 1000.0,
            rss_mb()
        );
        row(
            "steady",
            n,
            &drive_leader(&f, &f.desired.clone(), rounds).await,
        );
        row("behind", n, &drive_leader(&f, "", rounds).await);
    }
}
