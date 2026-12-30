// SPDX-License-Identifier: AGPL-3.0-or-later

//! Compiled VRL stages and the chain that runs them.

use crate::convert::{event_to_vrl, vrl_to_event};
use crate::native::{Aggregator, Func, Lookup, Sampler, Suppressor};
use tributary_kernel::{DropReason, TransformResult};
use tributary_proto::config::v1::{transform, Transform};
use tributary_proto::event::v1::Event;
use vrl::compiler::state::{ExternalEnv, LocalEnv, RuntimeState, TypeState};
use vrl::compiler::{
    compile_with_state, CompileConfig, Context, ExpressionError, Program, TargetValue, TimeZone,
};
use vrl::value::Kind;
use vrl::value::{Secrets, Value};

/// A VRL program that did not compile.
#[derive(Debug, thiserror::Error)]
#[error("stage {index}: {message}")]
pub struct CompileError {
    /// Zero-based position in the chain.
    pub index: usize,
    /// Compiler diagnostics.
    pub message: String,
}

/// The VRL type of an event, so programs can use `.severity_number < 9` without defensive
/// conversion. The config loader and the executor use this same definition.
fn event_state() -> TypeState {
    let fields: std::collections::BTreeMap<vrl::value::kind::Field, Kind> = [
        ("time_unix_nano", Kind::integer()),
        ("observed_time_unix_nano", Kind::integer()),
        ("severity_number", Kind::integer()),
        ("severity_text", Kind::bytes()),
        ("body", Kind::any()),
        ("attributes", Kind::any_object()),
        ("trace_id", Kind::bytes()),
        ("span_id", Kind::bytes()),
        (
            "metric",
            Kind::object(std::collections::BTreeMap::from([
                ("name".into(), Kind::bytes()),
                ("unit".into(), Kind::bytes()),
                ("kind".into(), Kind::bytes()),
                ("value".into(), Kind::float()),
            ]))
            .or_null(),
        ),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v))
    .collect();
    TypeState {
        local: LocalEnv::default(),
        external: ExternalEnv::new_with_kind(Kind::object(fields), Kind::any_object()),
    }
}

/// Functions that reach outside the event (environment, host, network). A pipeline is data
/// transformation only, so these are not available to configs.
const DENIED_FUNCTIONS: &[&str] = &[
    "get_env_var",
    "get_hostname",
    "http_request",
    "get_secret",
    "set_secret",
    "remove_secret",
];

fn allowed_functions() -> Vec<Box<dyn vrl::compiler::Function>> {
    vrl::stdlib::all()
        .into_iter()
        .filter(|f| !DENIED_FUNCTIONS.contains(&f.identifier()))
        .collect()
}

/// Compiles one VRL program against the event type. Returns the formatted diagnostics on error.
pub fn compile_program(source: &str) -> Result<Program, String> {
    compile_with_state(
        source,
        &allowed_functions(),
        &event_state(),
        CompileConfig::default(),
    )
    .map(|r| r.program)
    .map_err(|d| vrl::diagnostic::Formatter::new(source, d).to_string())
}

enum Stage {
    Vrl(Program),
    Sample(Sampler),
    Suppress(Suppressor),
    Lookup(Lookup),
    Aggregate(Aggregator),
}

/// Checks an aggregate transform on its own, for the config loader: its statistics and where it
/// sits (`last` says whether it ends the pipeline).
pub fn check_aggregate(
    a: &tributary_proto::config::v1::AggregateTransform,
    last: bool,
) -> Result<(), String> {
    if !last {
        return Err("aggregate must be the last transform of its pipeline".to_owned());
    }
    aggregator(a).map(drop)
}

fn aggregator(a: &tributary_proto::config::v1::AggregateTransform) -> Result<Aggregator, String> {
    use tributary_proto::config::v1::aggregate_transform::Function;
    let functions = a
        .functions()
        .map(|f| match f {
            Function::FunctionCount => Ok(Func::Count),
            Function::FunctionSum => Ok(Func::Sum),
            Function::FunctionMin => Ok(Func::Min),
            Function::FunctionMax => Ok(Func::Max),
            Function::FunctionAvg => Ok(Func::Avg),
            Function::FunctionP50 => Ok(Func::P50),
            Function::FunctionP95 => Ok(Func::P95),
            Function::FunctionP99 => Ok(Func::P99),
            Function::FunctionUnspecified => Err("aggregate function is unspecified".to_owned()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if functions.iter().any(|f| *f != Func::Count) && a.value_field.is_empty() {
        return Err("every aggregate function but count needs value_field".to_owned());
    }
    let window = a.window.as_ref().map_or(std::time::Duration::ZERO, |d| {
        std::time::Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
    });
    Ok(Aggregator::new(
        &a.name,
        window,
        &a.group_by,
        &a.value_field,
        functions,
        a.max_groups,
    ))
}

/// The event as the running stage wants it: native stages read an `Event`, VRL stages a VRL
/// value. Converting only when the kind of stage changes keeps a run of VRL stages at one
/// conversion in and one out.
enum Current {
    Event(Event),
    Target(TargetValue),
}

impl Current {
    fn into_target(self) -> TargetValue {
        match self {
            Current::Target(t) => t,
            Current::Event(e) => TargetValue {
                value: event_to_vrl(&e),
                metadata: Value::Object(Default::default()),
                secrets: Secrets::default(),
            },
        }
    }

    fn into_event(self) -> Result<Event, ()> {
        match self {
            Current::Event(e) => Ok(e),
            Current::Target(t) => vrl_to_event(&t.value).map_err(|_| ()),
        }
    }
}

/// An ordered chain of stages.
pub struct Pipeline {
    stages: Vec<Stage>,
    state: RuntimeState,
    tz: TimeZone,
}

impl Pipeline {
    /// Builds the chain: VRL programs are compiled against the standard library, the other
    /// stages get their state.
    pub fn build(
        transforms: &[Transform],
        read: &dyn Fn(&str) -> Result<String, String>,
    ) -> Result<Self, CompileError> {
        let stages = transforms
            .iter()
            .enumerate()
            .map(|(index, t)| match t.kind.as_ref() {
                Some(transform::Kind::Vrl(v)) => compile_program(&v.source)
                    .map(Stage::Vrl)
                    .map_err(|message| CompileError { index, message }),
                Some(transform::Kind::Sample(s)) => {
                    Ok(Stage::Sample(Sampler::new(s.rate, &s.key_field)))
                }
                Some(transform::Kind::Suppress(s)) => {
                    let window = s.window.as_ref().map_or(std::time::Duration::ZERO, |d| {
                        std::time::Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
                    });
                    Ok(Stage::Suppress(Suppressor::new(
                        &s.key_field,
                        window,
                        s.max_keys,
                    )))
                }
                Some(transform::Kind::Lookup(l)) => read(&l.path)
                    .and_then(|text| {
                        Lookup::parse(&text, &l.key_field, &l.match_column, &l.output_prefix)
                    })
                    .map(Stage::Lookup)
                    .map_err(|message| CompileError {
                        index,
                        message: format!("lookup {}: {message}", l.path),
                    }),
                Some(transform::Kind::Aggregate(a)) => aggregator(a)
                    .map(Stage::Aggregate)
                    .map_err(|message| CompileError { index, message }),
                None => Err(CompileError {
                    index,
                    message: "no transform kind".to_owned(),
                }),
            })
            .collect::<Result<Vec<Stage>, _>>()?;
        // Windows close on a tick and emit straight to the outputs, so nothing may follow.
        if let Some(index) = stages
            .iter()
            .position(|s| matches!(s, Stage::Aggregate(_)))
            .filter(|i| i + 1 != stages.len())
        {
            return Err(CompileError {
                index,
                message: "aggregate must be the last transform of its pipeline".to_owned(),
            });
        }
        Ok(Self {
            stages,
            state: RuntimeState::default(),
            tz: TimeZone::default(),
        })
    }

    /// Runs the chain on one event. `abort` and a sample that does not keep it drop with
    /// `Filtered`; a runtime error or an event the program left invalid drops with `Invalid`.
    pub fn run(&mut self, event: Event) -> TransformResult {
        if self.stages.is_empty() {
            return TransformResult::Pass(event);
        }
        // Consecutive VRL stages share one conversion: the event shape is checked when the
        // value is converted back, so a stage may pass through a temporary shape a later one
        // repairs.
        let mut current = Current::Event(event);
        for stage in &mut self.stages {
            match stage {
                Stage::Vrl(program) => {
                    let mut target = current.into_target();
                    let mut ctx = Context::new(&mut target, &mut self.state, &self.tz);
                    match program.resolve(&mut ctx) {
                        Ok(_) => {}
                        Err(ExpressionError::Abort { .. }) => {
                            return TransformResult::Drop(DropReason::DropReasonFiltered)
                        }
                        Err(_) => return TransformResult::Drop(DropReason::DropReasonInvalid),
                    }
                    current = Current::Target(target);
                }
                Stage::Suppress(suppressor) => {
                    let Ok(event) = current.into_event() else {
                        return TransformResult::Drop(DropReason::DropReasonInvalid);
                    };
                    if !suppressor.pass(&event) {
                        return TransformResult::Drop(DropReason::DropReasonFiltered);
                    }
                    current = Current::Event(event);
                }
                Stage::Lookup(table) => {
                    let Ok(mut event) = current.into_event() else {
                        return TransformResult::Drop(DropReason::DropReasonInvalid);
                    };
                    table.enrich(&mut event);
                    current = Current::Event(event);
                }
                Stage::Aggregate(aggregator) => {
                    let Ok(event) = current.into_event() else {
                        return TransformResult::Drop(DropReason::DropReasonInvalid);
                    };
                    return TransformResult::Drop(if aggregator.absorb(&event) {
                        DropReason::DropReasonAggregated
                    } else {
                        DropReason::DropReasonOverflow
                    });
                }
                Stage::Sample(sampler) => {
                    let Ok(event) = current.into_event() else {
                        return TransformResult::Drop(DropReason::DropReasonInvalid);
                    };
                    if !sampler.keep(&event) {
                        return TransformResult::Drop(DropReason::DropReasonFiltered);
                    }
                    current = Current::Event(event);
                }
            }
        }
        match current.into_event() {
            Ok(e) => TransformResult::Pass(e),
            Err(()) => TransformResult::Drop(DropReason::DropReasonInvalid),
        }
    }

    /// Whether the chain ends in an aggregate stage, which needs [`Pipeline::flush`] ticks.
    pub fn aggregates(&self) -> bool {
        matches!(self.stages.last(), Some(Stage::Aggregate(_)))
    }

    /// Closes the aggregate window that ended by `now` (nanoseconds since the epoch) and returns
    /// its metrics; empty for a chain without an aggregate.
    pub fn flush(&mut self, now: u64) -> Vec<Event> {
        match self.stages.last_mut() {
            Some(Stage::Aggregate(a)) => a.flush(now),
            _ => Vec::new(),
        }
    }

    /// Emits every open window, for shutdown and reload.
    pub fn flush_all(&mut self, now: u64) -> Vec<Event> {
        match self.stages.last_mut() {
            Some(Stage::Aggregate(a)) => a.flush_all(now),
            _ => Vec::new(),
        }
    }

    /// Number of stages.
    pub fn len(&self) -> usize {
        self.stages.len()
    }

    /// True when the chain has no stages (every event passes unchanged).
    pub fn is_empty(&self) -> bool {
        self.stages.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tributary_proto::event::v1::{value::Kind, Value as PValue};

    fn vrl_pipeline(sources: &[&str]) -> Result<Pipeline, CompileError> {
        let transforms: Vec<Transform> = sources
            .iter()
            .map(|s| Transform {
                kind: Some(transform::Kind::Vrl(
                    tributary_proto::config::v1::VrlTransform {
                        source: (*s).to_owned(),
                    },
                )),
            })
            .collect();
        Pipeline::build(&transforms, &|_| Err("no files".to_owned()))
    }

    fn ev(sev: i32, body: &str) -> Event {
        Event {
            severity_number: sev,
            body: Some(PValue {
                kind: Some(Kind::StringValue(body.into())),
            }),
            ..Default::default()
        }
    }

    fn pass(r: TransformResult) -> Event {
        match r {
            TransformResult::Pass(e) => e,
            other @ (TransformResult::Split(_) | TransformResult::Drop(_)) => {
                panic!("expected pass, got {other:?}")
            }
        }
    }

    fn attr<'a>(e: &'a Event, k: &str) -> &'a Kind {
        e.attributes[k].kind.as_ref().unwrap()
    }

    #[test]
    fn empty_chain_passes_unchanged() {
        let mut p = vrl_pipeline(&[]).unwrap();
        assert!(p.is_empty());
        assert_eq!(pass(p.run(ev(9, "x"))), ev(9, "x"));
    }

    #[test]
    fn adds_and_renames_attributes() {
        let mut p = vrl_pipeline(&[
            r#".attributes.env = "prod""#,
            r#".attributes.svc = del(.attributes.service)"#,
        ])
        .unwrap();
        let mut e = ev(9, "x");
        e.attributes.insert(
            "service".into(),
            PValue {
                kind: Some(Kind::StringValue("api".into())),
            },
        );
        let out = pass(p.run(e));
        assert_eq!(attr(&out, "env"), &Kind::StringValue("prod".into()));
        assert_eq!(attr(&out, "svc"), &Kind::StringValue("api".into()));
        assert!(!out.attributes.contains_key("service"));
        assert_eq!(p.len(), 2);
    }

    fn aggregate(functions: &[i32], value_field: &str) -> Transform {
        use tributary_proto::config::v1::AggregateTransform;
        Transform {
            kind: Some(transform::Kind::Aggregate(AggregateTransform {
                name: "m".into(),
                window: Some(std::time::Duration::from_secs(10).try_into().unwrap()),
                functions: functions.to_vec(),
                value_field: value_field.into(),
                ..Default::default()
            })),
        }
    }

    #[test]
    fn an_aggregate_absorbs_events_as_aggregated_and_emits_on_flush() {
        use tributary_proto::config::v1::aggregate_transform::Function;
        let mut p = Pipeline::build(&[aggregate(&[Function::FunctionCount as i32], "")], &|_| {
            Err(String::new())
        })
        .unwrap();
        assert!(p.aggregates());
        assert_eq!(p.flush(1_000_000_000), vec![]);
        assert_eq!(
            p.run(ev(9, "a")).dropped(),
            Some(DropReason::DropReasonAggregated)
        );
        let out = p.flush(10_000_000_000);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].metric.as_ref().unwrap().value, 1.0);
    }

    #[test]
    fn an_aggregate_must_be_last_and_a_statistic_needs_a_value_field() {
        use tributary_proto::config::v1::aggregate_transform::Function;
        let vrl = Transform {
            kind: Some(transform::Kind::Vrl(
                tributary_proto::config::v1::VrlTransform {
                    source: ".a = 1".into(),
                },
            )),
        };
        let count = aggregate(&[Function::FunctionCount as i32], "");
        let e = Pipeline::build(&[count.clone(), vrl], &|_| Err(String::new())).err();
        assert!(e.unwrap().message.contains("last transform"));
        let e = Pipeline::build(&[aggregate(&[Function::FunctionSum as i32], "")], &|_| {
            Err(String::new())
        })
        .err();
        assert!(e.unwrap().message.contains("value_field"));
    }

    #[test]
    fn abort_drops_as_filtered() {
        let mut p = vrl_pipeline(&["if .severity_number < 9 { abort }"]).unwrap();
        assert_eq!(
            p.run(ev(5, "debug")).dropped(),
            Some(DropReason::DropReasonFiltered)
        );
        assert!(matches!(p.run(ev(13, "warn")), TransformResult::Pass(_)));
    }

    #[test]
    fn breaking_the_event_shape_drops_as_invalid() {
        for src in [
            ". = 5",
            ".severity_number = 99",
            r#".time_unix_nano = "soon""#,
            r#".trace_id = "abc""#,
        ] {
            let mut p = vrl_pipeline(&[src]).unwrap();
            assert_eq!(
                p.run(ev(9, "x")).dropped(),
                Some(DropReason::DropReasonInvalid),
                "{src}"
            );
        }
    }

    #[test]
    fn runtime_error_drops_as_invalid() {
        let mut p = vrl_pipeline(&["parse_json!(.body)"]).unwrap();
        assert_eq!(
            p.run(ev(9, "not json")).dropped(),
            Some(DropReason::DropReasonInvalid)
        );
    }

    #[test]
    fn nested_values_and_ids_round_trip() {
        let mut p = vrl_pipeline(&[".attributes.n = 1"]).unwrap();
        let mut e = ev(9, "x");
        e.trace_id = vec![0xab; 16].into();
        e.span_id = vec![0x01; 8].into();
        e.attributes.insert(
            "list".into(),
            PValue {
                kind: Some(Kind::ArrayValue(ValueArray {
                    values: vec![PValue {
                        kind: Some(Kind::IntValue(7)),
                    }],
                })),
            },
        );
        let out = pass(p.run(e.clone()));
        assert_eq!(out.trace_id, e.trace_id);
        assert_eq!(out.span_id, e.span_id);
        assert_eq!(out.attributes["list"], e.attributes["list"]);
    }

    #[test]
    fn functions_that_reach_outside_the_event_do_not_compile() {
        for src in [
            r#".a = get_env_var!("HOME")"#,
            ".a = get_hostname!()",
            r#".a = http_request!("http://x")"#,
        ] {
            assert!(vrl_pipeline(&[src]).is_err(), "{src}");
        }
    }

    #[test]
    fn a_sample_between_vrl_stages_drops_counted_events_and_the_rest_keep_their_edits() {
        use tributary_proto::config::v1::{SampleTransform, VrlTransform};
        let vrl = |src: &str| Transform {
            kind: Some(transform::Kind::Vrl(VrlTransform {
                source: src.to_owned(),
            })),
        };
        let mut p = Pipeline::build(
            &[
                vrl(".attributes.a = 1"),
                Transform {
                    kind: Some(transform::Kind::Sample(SampleTransform {
                        rate: 3,
                        key_field: String::new(),
                    })),
                },
                vrl(".attributes.b = 2"),
            ],
            &|_| Err("no files".to_owned()),
        )
        .unwrap();
        let out: Vec<_> = (0..6).map(|_| p.run(ev(9, "x"))).collect();
        let kept = out
            .iter()
            .filter(|r| matches!(r, TransformResult::Pass(_)))
            .count();
        assert_eq!(kept, 2);
        assert!(out.iter().all(|r| match r {
            TransformResult::Drop(d) => *d == DropReason::DropReasonFiltered,
            TransformResult::Pass(e) =>
                e.attributes.contains_key("a") && e.attributes.contains_key("b"),
            TransformResult::Split(_) => false,
        }));
    }

    #[test]
    fn a_metric_survives_vrl_and_can_be_edited() {
        use tributary_proto::event::v1::{metric::Kind as MKind, Metric};
        let mut p = vrl_pipeline(&[
            "if .metric != null { .metric.value = float!(.metric.value) * 2.0 }",
            ".attributes.seen = true",
        ])
        .unwrap();
        let e = Event {
            time_unix_nano: 5,
            metric: Some(Metric {
                name: "jobs_total".into(),
                unit: "1".into(),
                kind: MKind::KindCounter as i32,
                value: 21.0,
            }),
            ..Default::default()
        };
        let out = pass(p.run(e));
        let m = out.metric.expect("still a metric");
        assert_eq!(
            (m.name.as_str(), m.unit.as_str(), m.kind, m.value),
            ("jobs_total", "1", MKind::KindCounter as i32, 42.0)
        );
        assert!(out.attributes.contains_key("seen"));
        // A log stays a log, and `.metric == null` tells them apart.
        let mut q = vrl_pipeline(&["if .metric == null { .attributes.log = true }"]).unwrap();
        assert!(pass(q.run(ev(9, "x"))).attributes.contains_key("log"));
    }

    #[test]
    fn a_metric_edited_into_nonsense_is_dropped_as_invalid() {
        use tributary_proto::event::v1::{metric::Kind as MKind, Metric};
        let mut p = vrl_pipeline(&[r#".metric.kind = "histogram""#]).unwrap();
        let e = Event {
            metric: Some(Metric {
                name: "m".into(),
                unit: String::new(),
                kind: MKind::KindGauge as i32,
                value: 1.0,
            }),
            ..Default::default()
        };
        assert!(matches!(
            p.run(e),
            TransformResult::Drop(DropReason::DropReasonInvalid)
        ));
    }

    #[test]
    fn compile_error_names_the_stage() {
        let err = vrl_pipeline(&[".a = 1", ".b = nope()"]).err().unwrap();
        assert_eq!(err.index, 1);
    }

    use tributary_proto::event::v1::ValueArray;
}

/// A route filter: a VRL boolean expression over the event. Empty source matches everything.
pub struct RouteFilter {
    program: Option<Program>,
    state: RuntimeState,
    tz: TimeZone,
}

/// Why a route filter could not decide.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FilterError {
    /// The expression failed at runtime.
    #[error("filter failed at runtime")]
    Runtime,
    /// The expression produced something other than a boolean.
    #[error("filter must produce a boolean, got {0}")]
    NotBoolean(String),
}

impl RouteFilter {
    /// Compiles the filter; an empty string matches every event.
    pub fn compile(source: &str) -> Result<Self, String> {
        let program = if source.trim().is_empty() {
            None
        } else {
            Some(compile_program(source)?)
        };
        Ok(Self {
            program,
            state: RuntimeState::default(),
            tz: TimeZone::default(),
        })
    }

    /// Decides whether the event matches.
    pub fn matches(&mut self, event: &Event) -> Result<bool, FilterError> {
        let Some(program) = &self.program else {
            return Ok(true);
        };
        let mut target = TargetValue {
            value: event_to_vrl(event),
            metadata: Value::Object(Default::default()),
            secrets: Secrets::default(),
        };
        let mut ctx = Context::new(&mut target, &mut self.state, &self.tz);
        match program.resolve(&mut ctx) {
            Ok(Value::Boolean(b)) => Ok(b),
            Ok(other) => Err(FilterError::NotBoolean(other.kind_str().to_owned())),
            Err(_) => Err(FilterError::Runtime),
        }
    }
}

#[cfg(test)]
mod filter_tests {
    use super::*;

    #[test]
    fn empty_filter_matches_everything() {
        assert_eq!(
            RouteFilter::compile("").unwrap().matches(&Event::default()),
            Ok(true)
        );
    }

    #[test]
    fn filter_uses_typed_event_fields() {
        let mut f = RouteFilter::compile(".severity_number >= 9").unwrap();
        assert_eq!(
            f.matches(&Event {
                severity_number: 9,
                ..Default::default()
            }),
            Ok(true)
        );
        assert_eq!(
            f.matches(&Event {
                severity_number: 5,
                ..Default::default()
            }),
            Ok(false)
        );
    }

    #[test]
    fn non_boolean_filter_is_an_error_not_a_match() {
        let mut f = RouteFilter::compile(".severity_number").unwrap();
        assert_eq!(
            f.matches(&Event::default()),
            Err(FilterError::NotBoolean("integer".to_owned()))
        );
    }
}
