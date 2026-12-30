// SPDX-License-Identifier: AGPL-3.0-or-later

//! Rules a schema cannot express: valid ids, unique ids, references that resolve, VRL that
//! compiles. Every failure is a [`SemanticError`] variant, never a string.

use crate::ConfigError;
use std::collections::HashSet;
use tributary_kernel::{
    Capabilities, Capability, CapabilityError, IdError, PipelineId, SinkId, SourceId,
};
use tributary_proto::config::v1::{sink, source, transform, NodeConfig};

/// What kind of configured thing an error is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entity {
    /// A source.
    Source,
    /// A sink.
    Sink,
    /// A pipeline.
    Pipeline,
}

impl std::fmt::Display for Entity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Entity::Source => "source",
            Entity::Sink => "sink",
            Entity::Pipeline => "pipeline",
        })
    }
}

/// A rule between fields that was broken.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SemanticError {
    /// The capability list is not valid.
    #[error("capabilities: {0}")]
    Capabilities(#[from] CapabilityError),
    /// An id is not a valid identifier.
    #[error("{entity} id {id:?}: {reason}")]
    BadId {
        /// What the id names.
        entity: Entity,
        /// The offending text.
        id: String,
        /// Why it is invalid.
        reason: IdError,
    },
    /// Two things of one kind share an id.
    #[error("duplicate {entity} id '{id}'")]
    DuplicateId {
        /// What the id names.
        entity: Entity,
        /// The repeated id.
        id: String,
    },
    /// A source or sink has no connector chosen.
    #[error("{entity} '{id}' has no connector")]
    NoConnector {
        /// Source or sink.
        entity: Entity,
        /// Its id.
        id: String,
    },
    /// A pipeline transform has no kind chosen.
    #[error("pipeline '{pipeline}' transform {index} has no kind")]
    NoTransform {
        /// The pipeline id.
        pipeline: String,
        /// Position of the transform.
        index: usize,
    },
    /// A pipeline sends to a sink that is not configured.
    #[error("pipeline '{pipeline}' sends to unknown sink '{sink}'")]
    UnknownSink {
        /// The pipeline id.
        pipeline: String,
        /// The missing sink id.
        sink: String,
    },
    /// A pipeline lists the same sink as an output twice.
    #[error("pipeline '{pipeline}' lists output sink '{sink}' more than once")]
    DuplicateOutput {
        /// The pipeline id.
        pipeline: String,
        /// The repeated sink id.
        sink: String,
    },
    /// A route reads from a source that is not configured.
    #[error("routes[{route}] reads from unknown source '{source_id}'")]
    UnknownSource {
        /// Route position.
        route: usize,
        /// The missing source id.
        source_id: String,
    },
    /// A route uses a pipeline that is not configured.
    #[error("routes[{route}] uses unknown pipeline '{pipeline}'")]
    UnknownPipeline {
        /// Route position.
        route: usize,
        /// The missing pipeline id.
        pipeline: String,
    },
    /// Two peers share a node id.
    #[error("duplicate peer node id '{0}'")]
    DuplicatePeer(String),
    /// An actor sink sends to a node that is not in `cluster.peers`.
    #[error("sink '{sink}' sends to unknown peer '{peer}'")]
    UnknownPeer {
        /// The sink id.
        sink: String,
        /// The missing peer id.
        peer: String,
    },
    /// Data sections are present but the node does not have the data capability.
    #[error("sources, sinks, pipelines and routes need capability CAPABILITY_DATA")]
    DataSectionsNeedDataCapability,
}

fn ids<'a, T>(
    entity: Entity,
    raw: impl Iterator<Item = &'a str>,
    parse: impl Fn(&str) -> Result<T, IdError>,
) -> Result<HashSet<&'a str>, SemanticError> {
    let mut seen = HashSet::new();
    for id in raw {
        parse(id).map_err(|reason| SemanticError::BadId {
            entity,
            id: id.to_owned(),
            reason,
        })?;
        if !seen.insert(id) {
            return Err(SemanticError::DuplicateId {
                entity,
                id: id.to_owned(),
            });
        }
    }
    Ok(seen)
}

fn vrl(location: String, source: &str) -> Result<(), ConfigError> {
    tributary_pipeline::compile_program(source)
        .map(|_| ())
        .map_err(|message| ConfigError::Vrl { location, message })
}

/// Checks capabilities, ids, references, connectors and VRL.
pub fn check_semantics(cfg: &NodeConfig) -> Result<(), ConfigError> {
    semantic(cfg)?;
    for s in &cfg.sources {
        let breaker = match s.kind.as_ref() {
            Some(source::Kind::FileTail(f)) => f.breaker.as_ref(),
            Some(source::Kind::Tcp(t)) => t.breaker.as_ref(),
            Some(source::Kind::Udp(u)) => u.breaker.as_ref(),
            Some(
                source::Kind::OtlpGrpc(_)
                | source::Kind::Actor(_)
                | source::Kind::Http(_)
                | source::Kind::Syslog(_)
                | source::Kind::PrometheusScrape(_)
                | source::Kind::Statsd(_)
                | source::Kind::PrometheusRemoteWrite(_)
                | source::Kind::HostMetrics(_)
                | source::Kind::KubernetesLogs(_)
                | source::Kind::KubernetesEvents(_)
                | source::Kind::KubernetesMetrics(_)
                | source::Kind::ObjectStore(_),
            )
            | None => continue,
        };
        tributary_pipeline::Breaker::compile(breaker).map_err(|e| ConfigError::Breaker {
            location: format!("sources[{}]", s.id),
            message: e.to_string(),
        })?;
    }
    for p in &cfg.pipelines {
        if p.shards > 1 {
            // Round-robin batches would split what these stages must see together.
            if let Some((i, name)) =
                p.transforms
                    .iter()
                    .enumerate()
                    .find_map(|(i, t)| match t.kind.as_ref() {
                        Some(transform::Kind::Aggregate(_)) => Some((i, "aggregate")),
                        Some(transform::Kind::Suppress(_)) => Some((i, "suppress")),
                        Some(transform::Kind::Sample(_)) => Some((i, "sample")),
                        Some(transform::Kind::Vrl(_) | transform::Kind::Lookup(_)) | None => None,
                    })
            {
                return Err(ConfigError::Transform {
                    location: format!("pipelines[{}].transforms[{i}]", p.id),
                    message: format!(
                        "shards > 1 is refused for a pipeline with an {name} stage: it must see every event"
                    ),
                });
            }
        }
        for (i, f) in p.transforms.iter().enumerate() {
            match f.kind.as_ref() {
                Some(transform::Kind::Vrl(v)) => {
                    vrl(format!("pipelines[{}].transforms[{i}]", p.id), &v.source)?
                }
                Some(transform::Kind::Aggregate(a)) => {
                    let last = i + 1 == p.transforms.len();
                    tributary_pipeline::check_aggregate(a, last).map_err(|message| {
                        ConfigError::Transform {
                            location: format!("pipelines[{}].transforms[{i}]", p.id),
                            message,
                        }
                    })?
                }
                Some(
                    transform::Kind::Sample(_)
                    | transform::Kind::Suppress(_)
                    | transform::Kind::Lookup(_),
                ) => {}
                None => {
                    return Err(SemanticError::NoTransform {
                        pipeline: p.id.clone(),
                        index: i,
                    }
                    .into())
                }
            }
        }
    }
    for p in &cfg.pipelines {
        for (i, o) in p.outputs.iter().enumerate() {
            if !o.filter.is_empty() {
                vrl(
                    format!("pipelines[{}].outputs[{i}].filter", p.id),
                    &o.filter,
                )?;
            }
        }
    }
    for (i, r) in cfg.routes.iter().enumerate() {
        if !r.filter.is_empty() {
            vrl(format!("routes[{i}].filter"), &r.filter)?;
        }
    }
    Ok(())
}

fn semantic(cfg: &NodeConfig) -> Result<(), SemanticError> {
    let caps = Capabilities::parse(&cfg.capabilities)?;
    let sources = ids(
        Entity::Source,
        cfg.sources.iter().map(|s| s.id.as_str()),
        SourceId::parse,
    )?;
    let sinks = ids(
        Entity::Sink,
        cfg.sinks.iter().map(|s| s.id.as_str()),
        SinkId::parse,
    )?;
    let pipelines = ids(
        Entity::Pipeline,
        cfg.pipelines.iter().map(|p| p.id.as_str()),
        PipelineId::parse,
    )?;
    let any_data = !(cfg.sources.is_empty()
        && cfg.sinks.is_empty()
        && cfg.pipelines.is_empty()
        && cfg.routes.is_empty());
    if any_data && !caps.has(Capability::CapabilityData) {
        return Err(SemanticError::DataSectionsNeedDataCapability);
    }
    let mut peers = HashSet::new();
    for p in cfg.cluster.iter().flat_map(|c| &c.peers) {
        if !peers.insert(p.node_id.as_str()) {
            return Err(SemanticError::DuplicatePeer(p.node_id.clone()));
        }
    }
    for s in &cfg.sources {
        let _: &source::Kind = s.kind.as_ref().ok_or_else(|| SemanticError::NoConnector {
            entity: Entity::Source,
            id: s.id.clone(),
        })?;
    }
    for s in &cfg.sinks {
        let kind: &sink::Kind = s.kind.as_ref().ok_or_else(|| SemanticError::NoConnector {
            entity: Entity::Sink,
            id: s.id.clone(),
        })?;
        if let sink::Kind::Actor(a) = kind {
            if !peers.contains(a.peer.as_str()) {
                return Err(SemanticError::UnknownPeer {
                    sink: s.id.clone(),
                    peer: a.peer.clone(),
                });
            }
        }
    }
    for p in &cfg.pipelines {
        let mut outputs = HashSet::new();
        for o in &p.outputs {
            if !sinks.contains(o.sink.as_str()) {
                return Err(SemanticError::UnknownSink {
                    pipeline: p.id.clone(),
                    sink: o.sink.clone(),
                });
            }
            if !outputs.insert(o.sink.as_str()) {
                return Err(SemanticError::DuplicateOutput {
                    pipeline: p.id.clone(),
                    sink: o.sink.clone(),
                });
            }
        }
    }
    for (route, r) in cfg.routes.iter().enumerate() {
        if !sources.contains(r.source.as_str()) {
            return Err(SemanticError::UnknownSource {
                route,
                source_id: r.source.clone(),
            });
        }
        if !pipelines.contains(r.pipeline.as_str()) {
            return Err(SemanticError::UnknownPipeline {
                route,
                pipeline: r.pipeline.clone(),
            });
        }
    }
    Ok(())
}
