// SPDX-License-Identifier: AGPL-3.0-or-later

//! Heartbeat cost of one leader replica against a plain-Rust floor.
//!
//! `cargo bench -p tributary-controlplane --bench heartbeat` prints, for each fleet size and
//! state of the fleet, heartbeats per second and latency percentiles across `WORKERS` concurrent
//! callers on an in-memory store (so the numbers are the leader's own cost, not a network's).
//! Cases: `steady` (every node runs the desired config), `behind` (no node does, one slot at a
//! time, so every heartbeat consults the rollout), and `floor`, a hash lookup under a mutex that
//! answers the same reply, which is the least any design pays. Rows also show p99.9, the slowest
//! heartbeat, and (`maint` cases) the longest time in which no heartbeat completed.
//!
//! `behind1` (the first sweep, which records every node in the rollout) and `behind2` (the nodes
//! are recorded already) run on a replica whose load shedding is off (`UNSHED`): the callers are a
//! closed loop that keeps the replica at utilization `WORKERS`, which the pacer would shed, so with
//! shedding on the cases would measure the pacer, not the rollout. `cold` keeps the default pacer on
//! purpose (it measures the shed-and-retry path). The `maint` cases run half the fleet as steady callers for
//! `MEASURE_SECS` of wall time while (`+rollout`) the other half is driven through the group's
//! rollout one slot at a time and (`+maintenance`) the leader job loop runs a retention prune
//! over `MAINT_JOBS` stored jobs, each pass creating and deleting jobs as production does (which
//! invalidates the catalog snapshot the heartbeats read). Admin list/get timing is in the `admin`
//! bench.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use object_store::memory::InMemory;
use prost::Message;
use tributary_controlplane::catalog::{put_fragment_version, put_group};
use tributary_controlplane::{jobs, leader_jobs, Leader, LeaderOptions, Store};
use tributary_proto::config::v1::{
    sink, source, Capability, ConfigComponents, FileSink, OtlpGrpcSource, Pipeline, Route, Sink,
    Source,
};
use tributary_proto::fleet::prv::task::Action;
use tributary_proto::fleet::prv::{
    ConfigState, HealthState, Heartbeat, Hello, NodeHealth, TaskRequest,
};
use tributary_proto::fleet::v1::job::Spec;
use tributary_proto::fleet::v1::rollout_policy::Strategy;
use tributary_proto::fleet::v1::{
    ConfigFragmentVersion, FragmentRef, Group, HealthGate, Job, JobState, NodeSelector,
    PruneJobsSpec, RestartSpec, Rolling, RolloutPolicy,
};

const FRAGMENT: &str = "tenants/acme/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV";
const GROUP: &str = "tenants/acme/groups/edge";
const WORKERS: usize = 8;
/// Callers of the `behind1x` case.
const MANY_CALLERS: usize = 256;
/// The pacer measures load over a window this long.
const PACER_WINDOW_MS: u64 = 10_000;
/// Shedding utilization that no closed loop of `WORKERS` callers reaches.
const UNSHED: f64 = 1_000.0;
/// Heartbeats a caller sends before it lets other tasks run. Production tasks yield at every network
/// read; a closed loop on an in-memory store never would, and a task woken (by the catalog refresh
/// lock, say) would starve behind the spinning callers for a second, which the latency tail would
/// then record as the leader's.
const YIELD_EVERY: usize = 64;
/// Wall time each `maint` case measures.
const MEASURE_SECS: u64 = 5;
/// Jobs kept in the store during the `maint` cases (finished, not yet past retention).
const MAINT_JOBS: usize = 100_000;
/// Finished jobs past retention that each maintenance pass deletes.
const MAINT_PRUNED: usize = 1_000;
const MAINT_RETENTION_SECS: i64 = 1;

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
                // One nanosecond: the rollout advances as nodes report, so a case measures its cost
                // and not the policy's wait (zero would mean the default).
                health_gate: Some(HealthGate {
                    max_failed_percent: 100,
                    min_healthy_time: Some(prost_types::Duration {
                        seconds: 0,
                        nanos: 1,
                    }),
                }),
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
    store: Store,
    /// (node id, hello hash)
    nodes: Vec<(String, String)>,
    desired: String,
}

async fn fleet(n: usize, shed_utilization: f64) -> Fleet {
    let store = catalog().await;
    let leader = Arc::new(Leader::new(
        store.clone(),
        LeaderOptions {
            grant_ttl: Duration::from_secs(30),
            heartbeat: Duration::from_secs(10),
            max_heartbeat: Duration::from_secs(120),
            shed_utilization,
            usage_reports_per_minute: 0,
            usage_burst: 0,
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
        store,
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
    p999_us: f64,
    max_us: f64,
    /// Longest time in which no caller completed a heartbeat (0 when completions are not recorded).
    longest_gap_ms: f64,
}

/// Moves the simulated clock past the leader's load window, so a case does not start in the
/// window the previous one saturated.
fn quiet_window() {
    WAITED_MS.fetch_add(PACER_WINDOW_MS, std::sync::atomic::Ordering::Relaxed);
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

/// `done` are the times (since the start of the case) at which heartbeats completed; empty when
/// not recorded.
fn summarize(
    mut lat: Vec<Duration>,
    mut done: Vec<Duration>,
    failed: usize,
    wall: Duration,
) -> Result {
    let sent = lat.len();
    lat.sort();
    done.sort();
    let longest_gap_ms = done
        .windows(2)
        .map(|w| (w[1] - w[0]).as_secs_f64() * 1e3)
        .fold(0.0, f64::max);
    let at = |q: f64| lat[((lat.len() as f64 * q) as usize).min(lat.len() - 1)].as_secs_f64() * 1e6;
    Result {
        failed,
        sent,
        per_second: lat.len() as f64 / wall.as_secs_f64(),
        p50_us: at(0.5),
        p99_us: at(0.99),
        p999_us: at(0.999),
        max_us: at(1.0),
        longest_gap_ms,
    }
}

/// How long a closed loop of callers runs.
#[derive(Clone, Copy)]
enum Until {
    /// Every node sends this many heartbeats.
    Rounds(usize),
    /// Callers loop over their nodes until this much wall time has passed.
    Wall(Duration),
}

/// `nodes` send heartbeats through the leader, `callers` at a time, until `until`; `running` is
/// what they report.
async fn drive_leader(
    leader: &Arc<Leader>,
    nodes: &Arc<Vec<(String, String)>>,
    running: &str,
    until: Until,
    callers: usize,
) -> Result {
    let running = Arc::new(running.to_owned());
    let started = Instant::now();
    let mut tasks = Vec::new();
    for w in 0..callers {
        let (leader, nodes, running) = (leader.clone(), nodes.clone(), running.clone());
        tasks.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            let mut done = Vec::new();
            let mut failed = 0usize;
            let mut round = 0usize;
            loop {
                match until {
                    Until::Rounds(r) if round == r => break,
                    Until::Wall(d) if started.elapsed() >= d => break,
                    Until::Rounds(_) | Until::Wall(_) => {}
                }
                round += 1;
                for (id, hash) in nodes.iter().skip(w).step_by(callers) {
                    let hb = beat(id, hash, &running);
                    let t = started.elapsed();
                    if leader.heartbeat(&hb, now_ms()).await.is_err() {
                        failed += 1;
                    }
                    let end = started.elapsed();
                    lat.push(end - t);
                    done.push(end);
                    if done.len() % YIELD_EVERY == 0 {
                        tokio::task::yield_now().await;
                    }
                }
            }
            (lat, done, failed)
        }));
    }
    let (mut all, mut done, mut failed) = (Vec::new(), Vec::new(), 0);
    for t in tasks {
        let (l, d, f) = t.await.unwrap();
        all.extend(l);
        done.extend(d);
        failed += f;
    }
    summarize(all, done, failed, started.elapsed())
}

fn job_record(id: &str, seconds: i64, tenant_root: &str) -> Job {
    Job {
        name: format!("{tenant_root}/jobs/{id}"),
        state: JobState::JobStateCancelled as i32,
        spec: Some(Spec::Restart(RestartSpec::default())),
        create_time: Some(prost_types::Timestamp { seconds, nanos: 0 }),
        ..Default::default()
    }
}

/// Stores `count` cancelled jobs created at `seconds` (so `ulid` parts keep them distinct).
async fn seed_jobs(store: &Store, first: u64, count: usize, seconds: i64) {
    use futures::stream::{self, StreamExt};
    stream::iter(first..first + count as u64)
        .for_each_concurrent(64, |i| async move {
            let id = ulid::Ulid::from_parts(i, 0).to_string();
            store
                .create(
                    &format!("jobs/{id}"),
                    1,
                    &job_record(&id, seconds, store.root()),
                )
                .await
                .unwrap();
        })
        .await;
}

/// The leader job loop the control plane runs: each pass creates a retention prune job, runs it
/// (a scan of every stored job), and a fresh batch of finished jobs past retention is stored for
/// the next pass to delete. Returns (passes, jobs deleted by prune jobs).
async fn maintain(store: Store, young: usize, stop: Arc<AtomicBool>) -> (usize, usize) {
    let (mut passes, mut next) = (0usize, MAINT_JOBS as u64 + 1);
    while !stop.load(Ordering::Relaxed) {
        // Born before retention (epoch + 1 s), finished: the prune job deletes them.
        seed_jobs(&store, next, MAINT_PRUNED, 1).await;
        next += MAINT_PRUNED as u64;
        let prune = Job {
            spec: Some(Spec::PruneJobs(PruneJobsSpec {
                retention: Some(prost_types::Duration {
                    seconds: MAINT_RETENTION_SECS,
                    nanos: 0,
                }),
            })),
            ..Default::default()
        };
        jobs::create(&store, prune, now_ms()).await.unwrap();
        let ran = leader_jobs::run_pending(&store, now_ms(), Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(ran, 1, "the prune job runs once per pass");
        passes += 1;
    }
    let left = store.children("jobs").await.unwrap().len();
    (passes, young + passes * (MAINT_PRUNED + 1) - left)
}

/// The rollout step for the group: nodes that run an older config check in, take the one slot,
/// redeem the task and report the new digest, which frees the slot for the next node. Returns
/// (nodes brought to the desired config, calls that failed).
async fn drive_rollout(
    leader: Arc<Leader>,
    behind: Vec<(String, String)>,
    desired: String,
    stop: Arc<AtomicBool>,
) -> (usize, usize) {
    let (mut done, mut failed) = (0usize, 0usize);
    while !stop.load(Ordering::Relaxed) {
        for (id, hash) in &behind {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let Ok(hint) = leader.heartbeat(&beat(id, hash, ""), now_ms()).await else {
                failed += 1;
                continue;
            };
            let Some(task) = hint.tasks.first() else {
                continue;
            };
            let request = TaskRequest {
                node_id: id.clone(),
                task_id: task.id.clone(),
            };
            if leader.task(&request, now_ms()).await.is_err()
                || leader
                    .heartbeat(&beat(id, hash, &desired), now_ms())
                    .await
                    .is_err()
            {
                failed += 1;
                continue;
            }
            done += 1;
        }
    }
    (done, failed)
}

/// Half the fleet are steady callers (warmed up first) measured for `MEASURE_SECS`; with `rollout` the other half is
/// rolled out meanwhile, with `maintenance` the leader job loop runs too.
async fn maint_case(n: usize, rollout: bool, maintenance: bool) {
    let f = fleet(n, UNSHED).await;
    let young = MAINT_JOBS.min(n);
    seed_jobs(&f.store, 0, young, 4_000_000_000).await;
    let (steady, behind) = f.nodes.split_at(n / 2);
    let steady = Arc::new(steady.to_vec());
    // Warm-up, not measured: the first heartbeat of a node records it in the rollout (a write), which
    // would otherwise be most of what a short window measures.
    drive_leader(&f.leader, &steady, &f.desired, Until::Rounds(1), WORKERS).await;
    let stop = Arc::new(AtomicBool::new(false));
    // The side work runs on its own threads: on the callers' workers a closed loop that never idles
    // would starve it, and the case would measure that instead of the work.
    let side = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    let rolling = rollout.then(|| {
        side.spawn(drive_rollout(
            f.leader.clone(),
            behind.to_vec(),
            f.desired.clone(),
            stop.clone(),
        ))
    });
    let maintaining =
        maintenance.then(|| side.spawn(maintain(f.store.clone(), young, stop.clone())));
    let r = drive_leader(
        &f.leader,
        &steady,
        &f.desired,
        Until::Wall(Duration::from_secs(MEASURE_SECS)),
        WORKERS,
    )
    .await;
    stop.store(true, Ordering::Relaxed);
    let label = match (rollout, maintenance) {
        (false, false) => "idle",
        (true, false) => "+rollout",
        (true, true) => "+maintenance",
        (false, true) => "maintenance only",
    };
    let mut note = String::new();
    if let Some(t) = rolling {
        let (done, failed) = t.await.unwrap();
        note += &format!("  rollout: {done} nodes advanced, {failed} failed calls");
    }
    if let Some(t) = maintaining {
        let (passes, pruned) = t.await.unwrap();
        note += &format!("  maintenance: {passes} passes, {pruned} jobs pruned");
    }
    side.shutdown_background();
    println!(
        "maint   nodes={n:7} {label:16} {:>10.0} heartbeats/s  p50={:>8.1}us  p99={:>9.1}us  p99.9={:>9.1}us  max={:>10.1}us  longest gap={:>8.3}ms  refused={}/{}{note}",
        r.per_second, r.p50_us, r.p99_us, r.p999_us, r.max_us, r.longest_gap_ms, r.failed, r.sent
    );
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
    summarize(all, Vec::new(), 0, started.elapsed())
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
        "{case:7} nodes={n:7} {:>10.0} heartbeats/s  p50={:>8.1}us  p99={:>9.1}us  p99.9={:>9.1}us  max={:>10.1}us  refused={}/{}  rss={} MB",
        r.per_second, r.p50_us, r.p99_us, r.p999_us, r.max_us, r.failed, r.sent, rss_mb()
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
        let f = fleet(n, 0.0).await;
        println!(
            "fleet   nodes={n:7} enrolled: +{} MB resident ({} bytes per node, store included)",
            rss_mb().saturating_sub(before),
            rss_mb().saturating_sub(before) * 1_048_576 / n as u64
        );
        let all = Arc::new(f.nodes.clone());
        let rounds = (200_000 / n).max(1);
        quiet_window();
        row("floor", n, &drive_floor(&f, rounds).await);
        // Cold start: every node sends its first heartbeat and retries what the leader sheds,
        // as an agent does after `retry_after`. Counted separately from the warm fleet below.
        let started = Instant::now();
        let mut passes = 0;
        let served = loop {
            passes += 1;
            let r = drive_leader(&f.leader, &all, &f.desired, Until::Rounds(1), WORKERS).await;
            if r.failed == 0 {
                break true;
            }
            if passes == 2000 {
                break false;
            }
            // The shed nodes wait out the interval the leader tells them (10 s here).
            quiet_window();
        };
        println!(
            "cold    nodes={n:7} {} after {passes} pass(es) (cap 2000): {:.1}s of leader work ({:.1} us per node), {:.0}s simulated waiting, rss={} MB",
            if served { "every node served" } else { "NOT every node served" },
            started.elapsed().as_secs_f64(),
            started.elapsed().as_secs_f64() * 1e6 / n as f64,
            WAITED_MS.load(std::sync::atomic::Ordering::Relaxed) as f64 / 1000.0,
            rss_mb()
        );
        quiet_window();
        row(
            "steady",
            n,
            &drive_leader(&f.leader, &all, &f.desired, Until::Rounds(rounds), WORKERS).await,
        );
        drop(f);
        // A replica that does not shed: the case measures the rollout, not the pacer.
        let g = fleet(n, UNSHED).await;
        let all = Arc::new(g.nodes.clone());
        quiet_window();
        // The first sweep records every node in the rollout (a write per node under the group's
        // writer); the second finds them recorded and only reads.
        row(
            "behind1",
            n,
            &drive_leader(&g.leader, &all, "", Until::Rounds(1), WORKERS).await,
        );
        row(
            "behind2",
            n,
            &drive_leader(&g.leader, &all, "", Until::Rounds(rounds), WORKERS).await,
        );
        drop(g);
        // The same first sweep with many more callers than cores: the writer's queue is deeper, so
        // a batch is larger and touches the same shards more than once.
        let h = fleet(n, UNSHED).await;
        let all = Arc::new(h.nodes.clone());
        quiet_window();
        row(
            "behind1x",
            n,
            &drive_leader(&h.leader, &all, "", Until::Rounds(1), MANY_CALLERS).await,
        );
        drop(h);
        maint_case(n, false, false).await;
        maint_case(n, true, false).await;
        maint_case(n, true, true).await;
    }
}
