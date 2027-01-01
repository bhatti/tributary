// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! One config schema: YAML (or JSON) is parsed straight into the `NodeConfig` proto using the
//! proto3 JSON mapping, validated with `buf.validate` rules, then checked for cross references
//! and VRL that does not compile. A config that fails any step is rejected whole; there is no
//! partial load.
//!
//! # Architecture Context
//! Used by the composition root at start and on hot reload, and by the control plane to
//! validate a config version before it can be offered to nodes.
//!
//! # Examples
//! ```
//! let cfg = tributary_config::load_yaml(r#"
//! capabilities: [CAPABILITY_DATA]
//! sources: [{id: in, otlpGrpc: {listen: "127.0.0.1:4317"}}]
//! sinks: [{id: out, file: {path: /tmp/out.ndjson}}]
//! pipelines: [{id: main, outputs: [{sink: out}], transforms: [{vrl: {source: ".env = \"prod\""}}]}]
//! routes: [{source: in, pipeline: main}]
//! "#).unwrap();
//! assert_eq!(cfg.sinks.len(), 1);
//! ```

mod check;
mod resolve;

use prost::Message;
use prost_reflect::{DescriptorPool, DeserializeOptions, DynamicMessage};
use std::sync::OnceLock;

pub use check::{check_semantics, Entity, SemanticError};
pub use resolve::{
    check_placeholders, first_violated_field, load_fragment_version, load_group, preview,
    resolve_node_config, validate_message, validate_software_offer,
};
pub use tributary_proto::config::v1::NodeConfig;
pub use tributary_proto::fleet::prv::{AppliedFragment, Preview};

/// Why a config was rejected. Each variant names where to look.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConfigError {
    /// The text is not valid YAML or JSON.
    #[error("syntax: {0}")]
    Syntax(String),
    /// The document does not match the schema (unknown field, wrong type, bad enum).
    #[error("schema: {0}")]
    Schema(String),
    /// A `buf.validate` rule failed.
    #[error("validation: {0}")]
    Validation(String),
    /// A cross reference or a rule between fields failed.
    #[error("semantic: {0}")]
    Semantic(#[from] SemanticError),
    /// Applying config fragments failed (parameter or placeholder).
    #[error("compose: {0}")]
    Compose(String),
    /// Two or more config fragment versions define the same component id.
    #[error("compose: {}", .0.iter().map(|c| format!("{} '{}' is defined by more than one config fragment ({})", c.component, c.id, c.fragment_versions.join(", "))).collect::<Vec<_>>().join("; "))]
    Conflicts(Vec<tributary_proto::fleet::v1::Conflict>),
    /// An event breaker is unusable (for example a multiline pattern that is not a regex).
    #[error("event breaker at {location}: {message}")]
    Breaker {
        /// For example `sources[logs]`.
        location: String,
        /// What is wrong.
        message: String,
    },
    /// A transform is unusable (for example an aggregate that is not the last one).
    #[error("transform at {location}: {message}")]
    Transform {
        /// For example `pipelines[p].transforms[1]`.
        location: String,
        /// What is wrong.
        message: String,
    },
    /// A VRL program did not compile; names where it is.
    #[error("vrl at {location}: {message}")]
    Vrl {
        /// For example `pipelines[main].transforms[1]`.
        location: String,
        /// Compiler diagnostics.
        message: String,
    },
}

/// The one rule validator; building it compiles every rule, which costs more than a validation.
fn validator() -> &'static prost_protovalidate::Validator {
    static VALIDATOR: OnceLock<prost_protovalidate::Validator> = OnceLock::new();
    VALIDATOR.get_or_init(prost_protovalidate::Validator::new)
}

fn pool() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| {
        DescriptorPool::decode(tributary_proto::DESCRIPTOR_SET)
            .expect("embedded descriptor set is valid")
    })
}

/// Parses, validates and checks a YAML or JSON config document.
pub fn load_yaml(text: &str) -> Result<NodeConfig, ConfigError> {
    let value: serde_json::Value =
        serde_yaml_ng::from_str(text).map_err(|e| ConfigError::Syntax(e.to_string()))?;
    let desc = pool()
        .get_message_by_name("tributary.config.v1.NodeConfig")
        .expect("NodeConfig is in the descriptor set");
    let opts = DeserializeOptions::new().deny_unknown_fields(true);
    let dynamic = DynamicMessage::deserialize_with_options(desc, value, &opts)
        .map_err(|e| ConfigError::Schema(e.to_string()))?;
    validator()
        .validate(&dynamic)
        .map_err(|e| ConfigError::Validation(e.to_string()))?;
    let cfg = NodeConfig::decode(dynamic.encode_to_vec().as_slice())
        .expect("a valid dynamic message decodes");
    check_semantics(&cfg)?;
    Ok(cfg)
}

/// Renders a config as YAML in the same proto3 JSON mapping that [`load_yaml`] reads, so the
/// output of a preview can be saved and loaded back unchanged.
pub fn to_yaml(cfg: &NodeConfig) -> String {
    let desc = pool()
        .get_message_by_name("tributary.config.v1.NodeConfig")
        .expect("NodeConfig is in the descriptor set");
    let dynamic =
        DynamicMessage::decode(desc, cfg.encode_to_vec().as_slice()).expect("own encoding decodes");
    let value = serde_json::to_value(&dynamic).expect("proto3 JSON serializes");
    serde_yaml_ng::to_string(&value).expect("JSON value is valid YAML")
}

impl tributary_kernel::Classify for ConfigError {
    fn class(&self) -> tributary_kernel::ErrorClass {
        use tributary_kernel::ErrorClass as C;
        match self {
            ConfigError::Conflicts(_) => C::ErrorClassConflict,
            ConfigError::Syntax(_)
            | ConfigError::Schema(_)
            | ConfigError::Validation(_)
            | ConfigError::Semantic(_)
            | ConfigError::Compose(_)
            | ConfigError::Breaker { .. }
            | ConfigError::Transform { .. }
            | ConfigError::Vrl { .. } => C::ErrorClassValidation,
        }
    }
}
