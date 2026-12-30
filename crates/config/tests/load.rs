// SPDX-License-Identifier: AGPL-3.0-or-later

use tributary_config::{load_yaml, ConfigError, Entity, SemanticError};

const GOOD: &str = r#"
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
sinks: [{id: out, batching: {maxEvents: 256, maxBytes: 1048576}, file: {path: /tmp/out.ndjson}}]
pipelines:
  - id: main
    outputs: [{sink: out}]
    transforms:
      - vrl: {source: '.service = del(.attributes.svc)'}
routes: [{source: in, pipeline: main, filter: '.severity_number >= 9'}]
"#;

fn with(from: &str, to: &str) -> String {
    assert!(GOOD.contains(from), "fixture missing {from}");
    GOOD.replace(from, to)
}

#[test]
fn good_config_loads() {
    let cfg = load_yaml(GOOD).unwrap();
    assert_eq!(
        (
            cfg.sources.len(),
            cfg.sinks.len(),
            cfg.pipelines.len(),
            cfg.routes.len()
        ),
        (1, 1, 1, 1)
    );
}

#[test]
fn syntax_error_is_named() {
    assert!(matches!(load_yaml("a: [1,"), Err(ConfigError::Syntax(_))));
}

#[test]
fn unknown_field_is_rejected_with_its_name() {
    match load_yaml(&with("sinks:", "sinkz:")) {
        Err(ConfigError::Schema(m)) => assert!(m.contains("sinkz"), "{m}"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn unknown_enum_is_a_schema_error() {
    assert!(matches!(
        load_yaml(&with("CAPABILITY_DATA", "CAPABILITY_NOPE")),
        Err(ConfigError::Schema(_))
    ));
}

#[test]
fn validation_rules_apply() {
    // id pattern: must start with a lowercase letter
    assert!(matches!(
        load_yaml(&with("id: in,", "id: 9in,")),
        Err(ConfigError::Validation(_))
    ));
    // max_events is capped (0 means "use the default")
    assert!(matches!(
        load_yaml(&with("maxEvents: 256", "maxEvents: 100001")),
        Err(ConfigError::Validation(_))
    ));
    // at least one capability
    assert!(matches!(
        load_yaml(&with("capabilities: [CAPABILITY_DATA]", "capabilities: []")),
        Err(ConfigError::Validation(_))
    ));
}

#[test]
fn dangling_references_are_rejected_with_typed_errors() {
    assert_eq!(
        load_yaml(&with("{sink: out}", "{sink: nope}")),
        Err(ConfigError::Semantic(SemanticError::UnknownSink {
            pipeline: "main".into(),
            sink: "nope".into()
        }))
    );
    assert_eq!(
        load_yaml(&with("source: in, pipeline", "source: zzz, pipeline")),
        Err(ConfigError::Semantic(SemanticError::UnknownSource {
            route: 0,
            source_id: "zzz".into()
        }))
    );
    assert_eq!(
        load_yaml(&with("pipeline: main,", "pipeline: zzz,")),
        Err(ConfigError::Semantic(SemanticError::UnknownPipeline {
            route: 0,
            pipeline: "zzz".into()
        }))
    );
}

#[test]
fn duplicate_ids_are_rejected() {
    let dup = with(
        "sinks: [{id: out, batching: {maxEvents: 256, maxBytes: 1048576}, file: {path: /tmp/out.ndjson}}]",
        "sinks: [{id: out, file: {path: /a}}, {id: out, file: {path: /b}}]",
    );
    assert_eq!(
        load_yaml(&dup),
        Err(ConfigError::Semantic(SemanticError::DuplicateId {
            entity: Entity::Sink,
            id: "out".into()
        }))
    );
}

#[test]
fn vrl_that_does_not_compile_names_its_location() {
    match load_yaml(&with(
        "'.service = del(.attributes.svc)'",
        "'.x = nope_fn()'",
    )) {
        Err(ConfigError::Vrl { location, .. }) => {
            assert_eq!(location, "pipelines[main].transforms[0]")
        }
        other => panic!("{other:?}"),
    }
    assert!(
        matches!(load_yaml(&with(".severity_number >= 9", "!!!")), Err(ConfigError::Vrl { location, .. }) if location == "routes[0].filter")
    );
}

#[test]
fn data_sections_need_the_data_capability() {
    assert_eq!(
        load_yaml(&with("CAPABILITY_DATA", "CAPABILITY_CONTROL")),
        Err(ConfigError::Semantic(
            SemanticError::DataSectionsNeedDataCapability
        ))
    );
}

/// Every defaulted knob may be left out: setting one field of a policy must not force the others.
#[test]
fn partially_specified_policies_use_defaults_for_the_rest() {
    let yaml = r#"
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks:
  - id: out
    retry: {maxBackoff: "5s"}
    circuitBreaker: {openFor: "2s"}
    batching: {maxDelay: "1s"}
    file: {path: /tmp/x}
pipelines: [{id: p, outputs: [{sink: out}]}]
routes: [{source: in, pipeline: p}]
"#;
    assert!(load_yaml(yaml).is_ok());
}

#[test]
fn an_explicit_zero_duration_is_still_rejected() {
    let yaml = r#"
capabilities: [CAPABILITY_DATA]
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks: [{id: out, batching: {maxDelay: "0s"}, file: {path: /tmp/x}}]
pipelines: [{id: p, outputs: [{sink: out}]}]
routes: [{source: in, pipeline: p}]
"#;
    assert!(load_yaml(yaml).is_err());
}

const ACTOR_SINK: &str = r#"
capabilities: [CAPABILITY_DATA]
cluster: {peers: [{nodeId: center, address: "http://127.0.0.1:9000"}]}
sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:0"}}]
sinks: [{id: out, actor: {peer: center, source: from_edge}}]
pipelines: [{id: p, outputs: [{sink: out}]}]
routes: [{source: in, pipeline: p}]
"#;

#[test]
fn an_actor_sink_to_a_declared_peer_loads() {
    assert!(load_yaml(ACTOR_SINK).is_ok());
}

#[test]
fn an_actor_sink_to_an_undeclared_peer_is_rejected() {
    let yaml = ACTOR_SINK.replace("peer: center,", "peer: elsewhere,");
    assert_eq!(
        load_yaml(&yaml),
        Err(ConfigError::Semantic(SemanticError::UnknownPeer {
            sink: "out".into(),
            peer: "elsewhere".into()
        }))
    );
}

#[test]
fn an_actor_sink_without_any_peers_is_rejected() {
    let yaml = ACTOR_SINK.replace(
        "cluster: {peers: [{nodeId: center, address: \"http://127.0.0.1:9000\"}]}\n",
        "",
    );
    assert_eq!(
        load_yaml(&yaml),
        Err(ConfigError::Semantic(SemanticError::UnknownPeer {
            sink: "out".into(),
            peer: "center".into()
        }))
    );
}

#[test]
fn an_actor_source_needs_no_cluster_section() {
    let yaml = r#"
capabilities: [CAPABILITY_DATA]
sources: [{id: in, actor: {}}]
sinks: [{id: out, file: {path: /tmp/x}}]
pipelines: [{id: p, outputs: [{sink: out}]}]
routes: [{source: in, pipeline: p}]
"#;
    assert!(load_yaml(yaml).is_ok());
}

#[test]
fn duplicate_peers_are_rejected() {
    let yaml = ACTOR_SINK.replace(
        "peers: [{nodeId: center, address: \"http://127.0.0.1:9000\"}]",
        "peers: [{nodeId: center, address: \"http://a:1\"}, {nodeId: center, address: \"http://b:2\"}]",
    );
    assert_eq!(
        load_yaml(&yaml),
        Err(ConfigError::Semantic(SemanticError::DuplicatePeer(
            "center".into()
        )))
    );
}

#[test]
fn control_heartbeat_settings_load_and_out_of_range_ones_are_rejected() {
    let with = |control: &str| format!("capabilities: [CAPABILITY_CONTROL]\ncontrol: {control}\n");
    let cfg = load_yaml(&with(
        r#"{heartbeatInterval: "5s", maxHeartbeatInterval: "90s"}"#,
    ))
    .unwrap();
    let control = cfg.control.unwrap();
    assert_eq!(control.heartbeat_interval.unwrap().seconds, 5);
    assert_eq!(control.max_heartbeat_interval.unwrap().seconds, 90);
    assert!(load_yaml(&with(r#"{heartbeatInterval: "0.5s"}"#)).is_err());
    assert!(load_yaml(&with(r#"{heartbeatInterval: "301s"}"#)).is_err());
    assert!(load_yaml(&with(r#"{maxHeartbeatInterval: "2h"}"#)).is_err());
}

#[test]
fn shards_need_a_pipeline_that_remembers_nothing() {
    // A stateless chain may be sharded; the same shards on a stage that remembers events are
    // refused with the pipeline and the stage named, so no result is silently wrong.
    let sharded = with("- id: main\n", "- id: main\n    shards: 4\n");
    assert_eq!(load_yaml(&sharded).unwrap().pipelines[0].shards, 4);
    for stage in [
        "- sample: {rate: 10}",
        "- suppress: {keyField: body, window: 60s}",
        "- aggregate: {name: n, window: 10s, functions: [FUNCTION_COUNT]}",
    ] {
        let cfg = sharded.replace("transforms:\n", &format!("transforms:\n      {stage}\n"));
        match load_yaml(&cfg) {
            Err(ConfigError::Transform { location, message }) => {
                assert!(
                    location.contains("main") && message.contains("shards"),
                    "{location}: {message}"
                )
            }
            other => panic!("{stage}: {other:?}"),
        }
    }
    // One shard (the default) is fine with any stage.
    let single = with("- id: main\n", "- id: main\n")
        .replace("transforms:\n", "transforms:\n      - sample: {rate: 10}\n");
    load_yaml(&single).unwrap();
    // The range is enforced.
    assert!(matches!(
        load_yaml(&with("- id: main\n", "- id: main\n    shards: 65\n")),
        Err(ConfigError::Validation(_))
    ));
}
