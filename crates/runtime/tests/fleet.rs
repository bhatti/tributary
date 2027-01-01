// SPDX-License-Identifier: AGPL-3.0-or-later

//! End-to-end fleet sync tests: a real leader, real agents, enrollment, rollout and recovery.

mod common;

use std::sync::Arc;

use object_store::memory::InMemory;
use tributary_controlplane::catalog::{put_fragment_version, put_group};
use tributary_controlplane::Store;
use tributary_proto::config::v1::{
    sink, source, Capability, ConfigComponents, FileSink, OtlpGrpcSource, Pipeline, Route, Sink,
    Source,
};
use tributary_proto::fleet::v1::{
    rollout_policy::Strategy, AllAtOnce, ConfigFragmentVersion, FragmentRef, Group, NodeSelector,
    RolloutPolicy,
};
use tributary_runtime::{AgentError, AgentOptions, ControlOptions, FleetAgent};

use std::time::Duration;
use tributary_runtime::{install_metrics, Platform, Runtime, StartOptions};

use common::*;

const FRAGMENT: &str = "tenants/tributary/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV";
const GROUP: &str = "tenants/tributary/groups/edge";

/// Leader state: one group selecting `role=edge`, applying one fragment that serves OTLP on
/// source `in` and writes to `out`.
async fn leader_store(out: &str) -> Store {
    leader_store_named(out, "in", "file").await
}

/// As [`leader_store`], with the ids of the source and the sink (counters are process-wide,
/// so a test that reads them exactly needs ids of its own).
async fn leader_store_named(out: &str, source_id: &str, sink_id: &str) -> Store {
    let store = Store::new(Arc::new(InMemory::new()), "tenants/tributary");
    let comps = ConfigComponents {
        sources: vec![Source {
            id: source_id.into(),
            kind: Some(source::Kind::OtlpGrpc(OtlpGrpcSource {
                listen: "127.0.0.1:0".into(),
            })),
        }],
        sinks: vec![Sink {
            id: sink_id.into(),
            kind: Some(sink::Kind::File(FileSink { path: out.into() })),
            ..Default::default()
        }],
        pipelines: vec![Pipeline {
            id: "pass".into(),
            outputs: vec![tributary_proto::config::v1::Output {
                sink: sink_id.into(),
                filter: String::new(),
            }],
            ..Default::default()
        }],
        routes: vec![Route {
            source: source_id.into(),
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
                strategy: Some(Strategy::AllAtOnce(AllAtOnce {})),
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

fn control_options(store: Store) -> ControlOptions {
    ControlOptions {
        store,
        grant_ttl: Duration::from_secs(30),
        heartbeat: Duration::from_secs(10),
        max_heartbeat: Duration::from_secs(120),
        shed_utilization: 0.0,
        usage_reports_per_minute: 0,
        usage_burst: 0,
    }
}

fn leader_config() -> tributary_config::NodeConfig {
    tributary_config::load_yaml("capabilities: [CAPABILITY_CONTROL]").unwrap()
}

/// What an agent starts with before its first sync: it can reach the leader and nothing else.
fn bootstrap(id: &str, leader_port: u16) -> tributary_config::NodeConfig {
    tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
cluster: {{peers: [{{nodeId: leader_{id}, address: "http://127.0.0.1:{leader_port}"}}]}}
"#
    ))
    .unwrap()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// An enrollment token whose node gets `role`.
async fn token(store: &Store, role: &str) -> String {
    tributary_controlplane::identity::create_token(
        store,
        [("role".to_string(), role.to_string())].into(),
        now_ms(),
        3_600_000,
        0,
    )
    .await
    .unwrap()
}

fn agent_options(id: &str, state: &std::path::Path, token: Option<String>) -> AgentOptions {
    AgentOptions {
        leader: format!("leader_{id}"),
        state_dir: state.to_owned(),
        ask_timeout: Duration::from_secs(5),
        drain_budget: Duration::from_secs(5),
        enroll_token: token,
        capabilities: vec![Capability::CapabilityData],
        software_key: None,
        usage_window_seconds: 0,
    }
}

#[tokio::test]
async fn an_agent_applies_the_config_its_leader_grants_and_caches_it() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let port = free_port();
    let store = leader_store(out.to_str().unwrap()).await;
    let leader = Runtime::start(
        leader_config(),
        StartOptions::new("leader_f1", m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
            .with_control(control_options(store.clone())),
    )
    .await
    .unwrap();
    // The metrics endpoint is host bootstrap (probes need it), not fleet config.
    let mut boot = bootstrap("f1", port);
    boot.telemetry = Some(tributary_proto::config::v1::Telemetry {
        metrics_listen: "127.0.0.1:0".into(),
        ..Default::default()
    });
    let edge = Runtime::start(boot, StartOptions::new("edge_f1", m.clone()))
        .await
        .unwrap();
    assert!(
        edge.source_addr("in").is_none(),
        "bootstrap config serves nothing yet"
    );
    assert!(edge.metrics_addr().is_some());

    let mut agent = FleetAgent::new(
        &edge,
        agent_options(
            "f1",
            &dir.path().join("state"),
            Some(token(&store, "edge").await),
        ),
        String::new(),
    )
    .await
    .unwrap();
    let first = agent.step(&edge).await.unwrap();
    assert_eq!(first.tasks, 1, "the leader granted one config update");
    let addr = edge
        .source_addr("in")
        .expect("the synced config is running");
    let (sha, cached) = agent.cached().expect("the applied config is cached");
    assert_eq!(cached.sources.len(), 1);
    assert_eq!(sha.len(), 64);
    assert!(
        edge.metrics_addr().is_some(),
        "a synced config must not take the metrics endpoint away"
    );

    // Up to date now: the next round is only a heartbeat.
    assert_eq!(agent.step(&edge).await.unwrap().tasks, 0);

    // The synced config carries data end to end.
    client(addr)
        .await
        .export(request(5, "checkout"))
        .await
        .unwrap();
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(lines(&out).len(), 5);
    // The recorder is process-wide and other tests apply configs too, so only a floor holds.
    assert!(
        metric(
            &m,
            "tributary_fleet_config_apply_total",
            &["ApplyStatusApplied"]
        ) >= 1
    );
}

/// The whole path with real actors: counters on the agent, a closed window in its spool, a
/// report over the fleet actor, objects in the leader's store, and the Usage API's answer
/// equal to what the node counted.
#[tokio::test]
async fn an_agent_reports_the_usage_it_counted_to_its_leader_over_the_fleet_actor() {
    use tributary_proto::fleet::v1::{ListUsageRequest, UsageGroupBy};
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let port = free_port();
    let store = leader_store_named(out.to_str().unwrap(), "usage_in", "usage_out").await;
    let leader = Runtime::start(
        leader_config(),
        StartOptions::new("leader_u1", m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
            .with_control(control_options(store.clone())),
    )
    .await
    .unwrap();
    let edge = Runtime::start(
        bootstrap("u1", port),
        StartOptions::new("edge_u1", m.clone()),
    )
    .await
    .unwrap();
    let mut options = agent_options(
        "u1",
        &dir.path().join("state"),
        Some(token(&store, "edge").await),
    );
    options.usage_window_seconds = 1;
    let mut agent = FleetAgent::new(&edge, options, String::new())
        .await
        .unwrap();
    agent.step(&edge).await.unwrap();
    let addr = edge
        .source_addr("usage_in")
        .expect("the synced config is running");
    client(addr)
        .await
        .export(request(7, "billing"))
        .await
        .unwrap();
    // The sink counts after it wrote; wait for the node's own view of its work.
    for _ in 0..2000 {
        if metric(&m, "tributary_events_sent_total", &["sink:usage_out"]) == 7 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        metric(&m, "tributary_events_sent_total", &["sink:usage_out"]),
        7
    );
    let received_bytes = metric(&m, "tributary_bytes_received_total", &["source:usage_in"]);
    let sent_bytes = metric(&m, "tributary_bytes_sent_total", &["sink:usage_out"]);
    assert!(received_bytes > 0 && sent_bytes > 0);

    // A graceful stop closes the open window into the spool; the next round delivers it.
    agent.usage_final(&m).await;
    agent.usage_tick(&edge).await;

    let admin = tributary_controlplane::admin::Admin::new(store.clone(), Arc::new(now_ms));
    use tributary_proto::fleet::v1::usage_service_server::UsageService;
    let hour = |offset: i64| {
        Some(prost_types::Timestamp {
            seconds: (now_ms() / 1000) as i64 + offset,
            nanos: 0,
        })
    };
    let rows = admin
        .list_usage(tonic::Request::new(ListUsageRequest {
            parent: "tenants/tributary".into(),
            start_time: hour(-3600),
            end_time: hour(3600),
            group_by: vec![UsageGroupBy::UsageGroupByStage as i32],
            page_size: 100,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .rows;
    let row = |stage: &str| {
        rows.iter()
            .find(|r| r.stage == stage)
            .unwrap_or_else(|| panic!("no row for {stage}: {rows:?}"))
    };
    assert_eq!(
        (row("source:usage_in").events, row("source:usage_in").bytes),
        (7, received_bytes)
    );
    assert_eq!(
        (row("sink:usage_out").events, row("sink:usage_out").bytes),
        (7, sent_bytes)
    );
    assert!(rows.iter().all(|r| r.late_windows == 0));
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
}

use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};

/// Registers `version` (an artifact file signed with `pair`) and makes the group want it.
async fn want_software(store: &Store, dir: &std::path::Path, version: &str, pair: &Ed25519KeyPair) {
    let bytes = format!("binary {version}");
    let artifact = dir.join("artifact");
    std::fs::write(&artifact, &bytes).unwrap();
    let sha = {
        let mut c = ring::digest::Context::new(&ring::digest::SHA256);
        c.update(bytes.as_bytes());
        c.finish()
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    tributary_controlplane::catalog::put_software(
        store,
        &tributary_proto::fleet::prv::SoftwareOffer {
            version: version.into(),
            artifact_uri: format!("file://{}", artifact.display()),
            signature: pair.sign(sha.as_bytes()).as_ref().to_vec().into(),
            sha256: sha,
            health_deadline: Some(prost_types::Duration {
                seconds: 60,
                nanos: 0,
            }),
        },
    )
    .await
    .unwrap();
    let mut g = store
        .latest::<Group>("groups/edge")
        .await
        .unwrap()
        .unwrap()
        .1;
    g.desired_software_version = version.into();
    put_group(store, &g).await.unwrap();
}

fn signing_pair() -> Ed25519KeyPair {
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap()
}

#[tokio::test]
async fn an_agent_stages_a_signed_release_and_asks_the_process_to_restart() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let store = leader_store(dir.path().join("out.ndjson").to_str().unwrap()).await;
    let pair = signing_pair();
    want_software(&store, dir.path(), "9.9.9", &pair).await;
    let leader = Runtime::start(
        leader_config(),
        StartOptions::new("leader_f7", m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
            .with_control(control_options(store.clone())),
    )
    .await
    .unwrap();
    let edge = Runtime::start(
        bootstrap("f7", port),
        StartOptions::new("edge_f7", m.clone()),
    )
    .await
    .unwrap();
    let state = dir.path().join("state");
    let mut opts = agent_options("f7", &state, Some(token(&store, "edge").await));
    opts.software_key = Some(pair.public_key().as_ref().to_vec());
    let mut agent = FleetAgent::new(&edge, opts, String::new()).await.unwrap();

    let report = agent.step(&edge).await.unwrap();
    assert_eq!(report.exit, Some(tributary_runtime::ExitRequest::Restart));
    let software = tributary_runtime::SoftwareStore::new(&state);
    assert_eq!(software.current().as_deref(), Some("9.9.9"));
    assert_eq!(
        std::fs::read(software.current_binary()).unwrap(),
        b"binary 9.9.9"
    );
    assert!(
        software.pending(),
        "the new version must still confirm itself"
    );
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
}

#[tokio::test]
async fn an_agent_without_the_signing_key_refuses_the_release_and_keeps_running() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let store = leader_store(dir.path().join("out.ndjson").to_str().unwrap()).await;
    want_software(&store, dir.path(), "9.9.9", &signing_pair()).await;
    let leader = Runtime::start(
        leader_config(),
        StartOptions::new("leader_f8", m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
            .with_control(control_options(store.clone())),
    )
    .await
    .unwrap();
    let edge = Runtime::start(
        bootstrap("f8", port),
        StartOptions::new("edge_f8", m.clone()),
    )
    .await
    .unwrap();
    let state = dir.path().join("state");
    let mut agent = FleetAgent::new(
        &edge,
        agent_options("f8", &state, Some(token(&store, "edge").await)),
        String::new(),
    )
    .await
    .unwrap();
    let report = agent.step(&edge).await.unwrap();
    assert_eq!(report.exit, None);
    assert_eq!(report.tasks, 1);
    let software = tributary_runtime::SoftwareStore::new(&state);
    assert!(software.current().is_none() && !software.pending());
    // The refusal is reported on the next heartbeat and halts the rollout.
    agent.step(&edge).await.unwrap();
    let (_, rollout) = store
        .latest::<tributary_proto::fleet::prv::RolloutHeader>("rollouts/edge")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rollout.phase,
        tributary_proto::fleet::prv::RolloutPhase::RolloutPhaseHalted as i32
    );
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
}

/// A leader that sheds answers THROTTLED over the wire; a real agent gets the retry hint and
/// nothing changes on it. The shed point is the documented `control.shedUtilization` setting,
/// set so low that the leader's own first decisions put it past it.
#[tokio::test]
async fn a_shedding_leader_throttles_a_real_agent_with_a_retry_hint() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let store = leader_store(dir.path().join("out.ndjson").to_str().unwrap()).await;
    let leader = Runtime::start(
        leader_config(),
        StartOptions::new("leader_f9", m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
            .with_control(ControlOptions {
                shed_utilization: 0.0001,
                usage_reports_per_minute: 0,
                usage_burst: 0,
                ..control_options(store.clone())
            }),
    )
    .await
    .unwrap();
    let edge = Runtime::start(
        bootstrap("f9", port),
        StartOptions::new("edge_f9", m.clone()),
    )
    .await
    .unwrap();
    let state = dir.path().join("state");
    let mut agent = FleetAgent::new(
        &edge,
        agent_options("f9", &state, Some(token(&store, "edge").await)),
        String::new(),
    )
    .await
    .unwrap();
    // Bounded polling of a condition: the leader's own work makes it busy, then it sheds.
    let mut told = None;
    for _ in 0..500 {
        if let Err(AgentError::Throttled { retry_after }) = agent.step(&edge).await {
            told = Some(retry_after);
            break;
        }
    }
    let retry_after = told.expect("the leader sheds once it has done some work");
    assert!(retry_after >= Duration::from_secs(1), "{retry_after:?}");
    assert!(m
        .render()
        .contains("tributary_fleet_refused_total{code=\"Throttled\"}"));
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
}

/// A fleet of real agents (one node each) against one leader: every one enrolls and applies
/// the granted config, the leader counts each exactly once, and after the leader restarts on
/// the same address with the same store every agent is served again (a reconnect storm).
/// Rounds are bounded polls of a condition; a throttled or unreachable round is retried.
async fn swarm(agents: usize) -> std::time::Duration {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let store = leader_store(dir.path().join("out.ndjson").to_str().unwrap()).await;
    let start_leader = |id: &str| {
        let (m, store) = (m.clone(), store.clone());
        let id = id.to_owned();
        async move {
            Runtime::start(
                leader_config(),
                StartOptions::new(id, m)
                    .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
                    .with_control(control_options(store)),
            )
            .await
            .unwrap()
        }
    };
    let started = std::time::Instant::now();
    let mut leader = start_leader("leader_sw").await;
    let mut fleet = Vec::with_capacity(agents);
    for i in 0..agents {
        let edge = Runtime::start(
            bootstrap("sw", port),
            StartOptions::new(format!("edge_sw_{i}"), m.clone()),
        )
        .await
        .unwrap();
        let mut opts = agent_options(
            "sw",
            &dir.path().join(format!("state{i}")),
            Some(token(&store, "edge").await),
        );
        opts.ask_timeout = Duration::from_secs(2);
        let agent = FleetAgent::new(&edge, opts, String::new()).await.unwrap();
        fleet.push((edge, agent));
    }

    // Round after round until every agent has applied the config and the leader counts it.
    let mut converged = false;
    for _ in 0..200 {
        for (edge, agent) in fleet.iter_mut() {
            // Throttled and unreachable rounds are the retry path under test.
            agent.step(edge).await.ok();
        }
        let (_, header) = store
            .latest::<tributary_proto::fleet::prv::RolloutHeader>("rollouts/edge")
            .await
            .unwrap()
            .unwrap();
        let c = tributary_controlplane::release::convergence(&header);
        if usize::try_from(c.on_desired).unwrap() == agents {
            assert_eq!(usize::try_from(c.members).unwrap(), agents);
            assert_eq!(c.failed, 0);
            converged = true;
            break;
        }
    }
    assert!(converged, "{agents} agents converge within the bound");
    assert!(fleet.iter().all(|(e, _)| e.source_addr("in").is_some()));

    // The leader goes away and comes back: every agent is served again.
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
    leader = start_leader("leader_sw").await;
    let mut served = vec![false; agents];
    for _ in 0..200 {
        for (i, (edge, agent)) in fleet.iter_mut().enumerate() {
            if !served[i] {
                served[i] = agent.step(edge).await.is_ok();
            }
        }
        if served.iter().all(|s| *s) {
            break;
        }
    }
    assert!(served.iter().all(|s| *s), "every agent is served again");
    let (_, header) = store
        .latest::<tributary_proto::fleet::prv::RolloutHeader>("rollouts/edge")
        .await
        .unwrap()
        .unwrap();
    let c = tributary_controlplane::release::convergence(&header);
    assert_eq!(
        usize::try_from(c.members).unwrap(),
        agents,
        "none counted twice"
    );
    let elapsed = started.elapsed();
    for (edge, _) in fleet {
        edge.shutdown(Duration::from_secs(10)).await.unwrap();
    }
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
    elapsed
}

#[tokio::test]
async fn a_small_fleet_converges_and_survives_a_leader_restart() {
    swarm(12).await;
}

/// Footprint run for the benchmark notes: `SWARM_AGENTS=500 cargo test -p tributary-runtime
/// --test e2e -- --ignored --nocapture a_large_fleet`.
#[tokio::test]
#[ignore = "sized by SWARM_AGENTS; numbers are recorded, not asserted"]
async fn a_large_fleet_converges_and_survives_a_leader_restart() {
    let agents = std::env::var("SWARM_AGENTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    let took = swarm(agents).await;
    println!("swarm: {agents} agents converged and re-synced in {took:?}");
}

#[tokio::test]
async fn a_dead_leader_leaves_the_agent_running_and_its_cache_restarts_it() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let state = dir.path().join("state");
    let port = free_port();
    let store = leader_store(out.to_str().unwrap()).await;
    let leader = Runtime::start(
        leader_config(),
        StartOptions::new("leader_f2", m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
            .with_control(control_options(store.clone())),
    )
    .await
    .unwrap();
    let edge = Runtime::start(
        bootstrap("f2", port),
        StartOptions::new("edge_f2", m.clone()),
    )
    .await
    .unwrap();
    let mut opts = agent_options("f2", &state, Some(token(&store, "edge").await));
    opts.ask_timeout = Duration::from_millis(500);
    let mut agent = FleetAgent::new(&edge, opts, String::new()).await.unwrap();
    agent.step(&edge).await.unwrap();
    let addr = edge.source_addr("in").unwrap();

    // The leader goes away. The round fails, and the data path does not notice.
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
    assert!(matches!(
        agent.step(&edge).await,
        Err(AgentError::Unreachable(_))
    ));
    client(addr)
        .await
        .export(request(7, "checkout"))
        .await
        .unwrap();

    // The agent process restarts while the leader is still down: it starts from its cache.
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    let (_, cached) = tributary_runtime::ConfigCache::new(&state)
        .unwrap()
        .load()
        .unwrap();
    let again = Runtime::start(cached, StartOptions::new("edge_f2", m.clone()))
        .await
        .unwrap();
    client(again.source_addr("in").unwrap())
        .await
        .export(request(3, "checkout"))
        .await
        .unwrap();
    again.shutdown(Duration::from_secs(10)).await.unwrap();
    assert_eq!(lines(&out).len(), 10);
}

/// A leader with the standard catalog and an agent bootstrap pointing at it.
async fn leader_and_edge(
    id: &str,
    dir: &std::path::Path,
) -> (
    tributary_runtime::RunningNode,
    tributary_runtime::RunningNode,
    Store,
) {
    let m = install_metrics();
    let port = free_port();
    let store = leader_store(dir.join("out.ndjson").to_str().unwrap()).await;
    let leader = Runtime::start(
        leader_config(),
        StartOptions::new(format!("leader_{id}"), m.clone())
            .with_platform(Platform::embedded_listening(format!("127.0.0.1:{port}")))
            .with_control(control_options(store.clone())),
    )
    .await
    .unwrap();
    let edge = Runtime::start(
        bootstrap(id, port),
        StartOptions::new(format!("edge_{id}"), m),
    )
    .await
    .unwrap();
    (leader, edge, store)
}

#[tokio::test]
async fn labels_come_from_the_enrollment_token_not_from_the_agent() {
    let dir = tempfile::tempdir().unwrap();
    let (leader, edge, store) = leader_and_edge("f3", dir.path()).await;
    // The group selects role=edge; this node enrolled with role=other.
    let opts = agent_options(
        "f3",
        &dir.path().join("state"),
        Some(token(&store, "other").await),
    );
    let mut agent = FleetAgent::new(&edge, opts, String::new()).await.unwrap();
    assert_eq!(agent.step(&edge).await.unwrap().tasks, 0);
    assert!(edge.source_addr("in").is_none());
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
}

#[tokio::test]
async fn a_node_without_valid_credentials_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (leader, edge, store) = leader_and_edge("f4", dir.path()).await;
    // No secret and no token.
    let mut none = FleetAgent::new(
        &edge,
        agent_options("f4", &dir.path().join("a"), None),
        String::new(),
    )
    .await
    .unwrap();
    assert!(matches!(
        none.step(&edge).await,
        Err(AgentError::NotEnrolled)
    ));
    // A token that was never issued.
    let bogus = Some(format!("{}.{}", ulid::Ulid::new(), "0".repeat(64)));
    let mut forged = FleetAgent::new(
        &edge,
        agent_options("f4", &dir.path().join("b"), bogus),
        String::new(),
    )
    .await
    .unwrap();
    assert!(
        matches!(forged.step(&edge).await, Err(AgentError::BadReply(m)) if m.contains("Unauthenticated"))
    );
    // A token works once: the second node using it is refused.
    let t = token(&store, "edge").await;
    let mut first = FleetAgent::new(
        &edge,
        agent_options("f4", &dir.path().join("c"), Some(t.clone())),
        String::new(),
    )
    .await
    .unwrap();
    first.step(&edge).await.unwrap();
    let mut reuse = FleetAgent::new(
        &edge,
        agent_options("f4", &dir.path().join("d"), Some(t)),
        String::new(),
    )
    .await
    .unwrap();
    assert!(reuse.step(&edge).await.is_err());
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
}

#[tokio::test]
async fn a_restarted_agent_reuses_its_secret_and_needs_no_token() {
    let dir = tempfile::tempdir().unwrap();
    let (leader, edge, store) = leader_and_edge("f5", dir.path()).await;
    let state = dir.path().join("state");
    let mut first = FleetAgent::new(
        &edge,
        agent_options("f5", &state, Some(token(&store, "edge").await)),
        String::new(),
    )
    .await
    .unwrap();
    first.step(&edge).await.unwrap();
    let secret = std::fs::metadata(state.join("node-secret")).unwrap();
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(secret.permissions().mode() & 0o777, 0o600);
    // A new process: no token, only the saved secret.
    let mut again = FleetAgent::new(&edge, agent_options("f5", &state, None), String::new())
        .await
        .unwrap();
    assert!(again.step(&edge).await.is_ok());
    edge.shutdown(Duration::from_secs(10)).await.unwrap();
    leader.shutdown(Duration::from_secs(10)).await.unwrap();
}

#[tokio::test]
async fn a_damaged_cache_is_ignored_and_counted() {
    let m = install_metrics();
    let dir = tempfile::tempdir().unwrap();
    let cache = tributary_runtime::ConfigCache::new(dir.path()).unwrap();
    let yaml = "capabilities: [CAPABILITY_DATA]\n";
    cache.store(&"0".repeat(64), yaml).unwrap(); // digest does not match the content
    assert!(cache.load().is_none());
    assert!(metric(&m, "tributary_fleet_cache_rejected_total", &[]) >= 1);
    let good = tributary_controlplane::sha256_hex(yaml.as_bytes());
    cache.store(&good, yaml).unwrap();
    assert!(cache.load().is_some());
}
