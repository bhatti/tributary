// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Turns the config fragments applied to a node into one validated `NodeConfig`: resolve each
//! fragment's parameters, substitute `${param}` placeholders in its string values, compose by
//! union (clashing ids are errors), then run the same validation as a hand-written config.
//!
//! # Architecture Context
//! The control plane calls this for `PreviewNodeConfig` and when it builds a `ResolvedConfig`;
//! a node never composes, it receives the result. The selection and union rules are pure and
//! live in `tributary_kernel`.
//!
//! # Examples
//! ```
//! use std::collections::BTreeMap;
//! use tributary_config::{resolve_node_config, AppliedFragment};
//! use tributary_proto::config::v1::{Capability, ConfigComponents, Sink};
//! use tributary_proto::fleet::v1::{ConfigFragmentVersion, FragmentParam};
//!
//! let frag = ConfigFragmentVersion {
//!     fragment: Some(ConfigComponents {
//!         sinks: vec![Sink { id: "out".into(), ..Default::default() }],
//!         ..Default::default()
//!     }),
//!     params: vec![FragmentParam { name: "p".into(), default_value: "/tmp/a".into(), ..Default::default() }],
//!     ..Default::default()
//! };
//! // A sink with no kind is rejected by validation: the preview reports it.
//! let r = resolve_node_config(&[Capability::CapabilityData], &[AppliedFragment { version: Some(frag), params: BTreeMap::new() }]);
//! assert!(r.is_err());
//! ```

use std::collections::BTreeMap;

use prost::Message;
use prost_reflect::DynamicMessage;
use serde_json::Value;
use tributary_kernel::{compose, matches, resolve_params, NodeAttributes};
use tributary_proto::config::v1::{Capability, ConfigComponents};
use tributary_proto::fleet::prv::{AppliedFragment, Preview};
use tributary_proto::fleet::v1::{ConfigFragmentVersion, Conflict, Group};

use crate::{load_yaml, pool, ConfigError, NodeConfig};

/// The applied version; an absent one reads as empty.
fn version_of(a: &AppliedFragment) -> std::borrow::Cow<'_, ConfigFragmentVersion> {
    a.version.as_ref().map_or_else(
        || std::borrow::Cow::Owned(ConfigFragmentVersion::default()),
        std::borrow::Cow::Borrowed,
    )
}

/// Every component id defined by more than one of `applied`, in order of first appearance.
fn find_conflicts(applied: &[AppliedFragment]) -> Vec<Conflict> {
    let mut seen: Vec<Conflict> = Vec::new();
    for a in applied {
        let c = version_of(a).fragment.clone().unwrap_or_default();
        let ids = c
            .sources
            .iter()
            .map(|x| ("source", &x.id))
            .chain(c.sinks.iter().map(|x| ("sink", &x.id)))
            .chain(c.pipelines.iter().map(|x| ("pipeline", &x.id)));
        for (component, id) in ids {
            match seen
                .iter_mut()
                .find(|s| s.component == component && s.id == *id)
            {
                Some(s) => s.fragment_versions.push(version_of(a).name.clone()),
                None => seen.push(Conflict {
                    component: component.to_owned(),
                    id: id.clone(),
                    fragment_versions: vec![version_of(a).name.clone()],
                }),
            }
        }
    }
    seen.retain(|s| s.fragment_versions.len() > 1);
    seen
}

/// Replaces `${name}` in every string value (not keys). `$${` is a literal `${`.
fn substitute(v: &mut Value, params: &BTreeMap<String, String>) -> Result<(), ConfigError> {
    match v {
        Value::String(s) => {
            let mut out = String::with_capacity(s.len());
            let mut rest = s.as_str();
            while let Some(i) = rest.find('$') {
                out.push_str(&rest[..i]);
                let tail = &rest[i..];
                if let Some(t) = tail.strip_prefix("$${") {
                    out.push_str("${");
                    rest = t;
                } else if let Some(t) = tail.strip_prefix("${") {
                    let end = t
                        .find('}')
                        .ok_or_else(|| ConfigError::Compose("unterminated '${'".into()))?;
                    let name = &t[..end];
                    let val = params.get(name).ok_or_else(|| {
                        ConfigError::Compose(format!(
                            "placeholder '${{{name}}}' has no declared parameter"
                        ))
                    })?;
                    out.push_str(val);
                    rest = &t[end + 1..];
                } else {
                    out.push('$');
                    rest = &tail[1..];
                }
            }
            out.push_str(rest);
            *s = out;
        }
        Value::Array(a) => a.iter_mut().try_for_each(|x| substitute(x, params))?,
        Value::Object(o) => o.values_mut().try_for_each(|x| substitute(x, params))?,
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
    Ok(())
}

fn components_to_json(c: &ConfigComponents) -> Value {
    let desc = pool()
        .get_message_by_name("tributary.config.v1.ConfigComponents")
        .expect("in descriptor set");
    let dynamic =
        DynamicMessage::decode(desc, c.encode_to_vec().as_slice()).expect("own encoding decodes");
    serde_json::to_value(&dynamic).expect("proto3 JSON serializes")
}

/// Rejects a fragment version whose strings use a `${name}` it does not declare, so the mistake
/// is found when the version is created rather than when a node composes it.
pub fn check_placeholders(version: &ConfigFragmentVersion) -> Result<(), ConfigError> {
    let declared: BTreeMap<String, String> = version
        .params
        .iter()
        .map(|p| (p.name.clone(), p.default_value.clone()))
        .collect();
    let mut json = components_to_json(&version.fragment.clone().unwrap_or_default());
    substitute(&mut json, &declared)
}

/// Builds the validated `NodeConfig` for a node from its applied fragments.
pub fn resolve_node_config(
    capabilities: &[Capability],
    applied: &[AppliedFragment],
) -> Result<NodeConfig, ConfigError> {
    let mut parts = Vec::with_capacity(applied.len());
    for a in applied {
        let params = resolve_params(&version_of(a).params, &a.params)
            .map_err(|e| ConfigError::Compose(e.to_string()))?;
        let comps = version_of(a).fragment.clone().unwrap_or_default();
        let mut json = components_to_json(&comps);
        substitute(&mut json, &params)?;
        let desc = pool()
            .get_message_by_name("tributary.config.v1.ConfigComponents")
            .expect("in descriptor set");
        let dynamic = DynamicMessage::deserialize(desc, json)
            .map_err(|e| ConfigError::Schema(e.to_string()))?;
        parts.push(
            ConfigComponents::decode(dynamic.encode_to_vec().as_slice())
                .expect("valid dynamic message decodes"),
        );
    }
    let merged = compose(&parts).map_err(|e| ConfigError::Compose(e.to_string()))?;
    let mut doc = components_to_json(&merged);
    if let Value::Object(o) = &mut doc {
        o.insert(
            "capabilities".into(),
            Value::Array(
                capabilities
                    .iter()
                    .map(|c| Value::String(c.as_str_name().to_string()))
                    .collect(),
            ),
        );
    }
    load_yaml(&doc.to_string())
}

fn load_message<T: Message + Default>(text: &str, full_name: &str) -> Result<T, ConfigError> {
    let value: Value =
        serde_yaml_ng::from_str(text).map_err(|e| ConfigError::Syntax(e.to_string()))?;
    let desc = pool()
        .get_message_by_name(full_name)
        .expect("message is in the descriptor set");
    let opts = prost_reflect::DeserializeOptions::new().deny_unknown_fields(true);
    let dynamic = DynamicMessage::deserialize_with_options(desc, value, &opts)
        .map_err(|e| ConfigError::Schema(e.to_string()))?;
    crate::validator()
        .validate(&dynamic)
        .map_err(|e| ConfigError::Validation(e.to_string()))?;
    Ok(T::decode(dynamic.encode_to_vec().as_slice()).expect("a valid dynamic message decodes"))
}

/// Validates a software release against its proto rules (digest shape, signature size, deadline).
pub fn validate_software_offer(
    offer: &tributary_proto::fleet::prv::SoftwareOffer,
) -> Result<(), ConfigError> {
    validate_message("tributary.fleet.prv.SoftwareOffer", offer)
}

/// Validates any message of the descriptor set (for example an API request) against its
/// `buf.validate` rules; `full_name` is the proto name such as `tributary.fleet.v1.ListNodesRequest`.
pub fn validate_message<M: Message>(full_name: &str, message: &M) -> Result<(), ConfigError> {
    let desc = pool()
        .get_message_by_name(full_name)
        .ok_or_else(|| ConfigError::Schema(format!("unknown message {full_name}")))?;
    let dynamic = DynamicMessage::decode(desc, message.encode_to_vec().as_slice())
        .map_err(|e| ConfigError::Schema(e.to_string()))?;
    crate::validator()
        .validate(&dynamic)
        .map_err(|e| ConfigError::Validation(e.to_string()))
}

/// Like [`validate_message`] for input that must not be echoed back (an API request): on failure
/// returns only the path of the first field whose rule is broken, never a rule message or a value.
/// A schema problem is reported as the empty path.
pub fn first_violated_field<M: Message>(full_name: &str, message: &M) -> Result<(), String> {
    let desc = pool()
        .get_message_by_name(full_name)
        .ok_or_else(String::new)?;
    let dynamic = DynamicMessage::decode(desc, message.encode_to_vec().as_slice())
        .map_err(|_| String::new())?;
    match crate::validator().validate(&dynamic) {
        Ok(()) => Ok(()),
        Err(prost_protovalidate::Error::Validation(v)) => Err(v
            .violations()
            .first()
            .map(prost_protovalidate::Violation::field_path)
            .unwrap_or_default()),
        Err(_) => Err(String::new()),
    }
}

/// Parses and validates a `Group` (YAML or JSON, proto3 JSON mapping).
pub fn load_group(text: &str) -> Result<Group, ConfigError> {
    load_message(text, "tributary.fleet.v1.Group")
}

/// Parses and validates a `ConfigFragmentVersion` (YAML or JSON, proto3 JSON mapping).
pub fn load_fragment_version(text: &str) -> Result<ConfigFragmentVersion, ConfigError> {
    load_message(text, "tributary.fleet.v1.ConfigFragmentVersion")
}

/// Dry-run composition for one node: select the groups that match it, apply their fragments in
/// order, and return the validated config (the offline form of `PreviewNodeConfig`).
///
/// A group's `FragmentRef.fragment_version` is looked up by the `name` of the supplied versions.
pub fn preview(
    node: &NodeAttributes,
    capabilities: &[Capability],
    groups: &[Group],
    versions: &[ConfigFragmentVersion],
) -> Result<Preview, ConfigError> {
    let mut matched_groups = Vec::new();
    let mut applied = Vec::new();
    for g in groups {
        let selector = g.selector.clone().unwrap_or_default();
        if !matches(&selector, node).map_err(|e| ConfigError::Compose(e.to_string()))? {
            continue;
        }
        matched_groups.push(g.name.clone());
        for r in &g.fragments {
            let version = versions
                .iter()
                .find(|v| v.name == r.fragment_version)
                .ok_or_else(|| {
                    ConfigError::Compose(format!(
                        "group '{}' pins unknown fragment version '{}'",
                        g.name, r.fragment_version
                    ))
                })?;
            applied.push(AppliedFragment {
                version: Some(version.clone()),
                params: r
                    .params
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            });
        }
    }
    let conflicts = find_conflicts(&applied);
    if !conflicts.is_empty() {
        return Err(ConfigError::Conflicts(conflicts));
    }
    let config = resolve_node_config(capabilities, &applied)?;
    Ok(Preview {
        matched_groups,
        config: Some(config),
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn an_undeclared_placeholder_is_found_when_the_version_is_checked() {
        use tributary_proto::config::v1::{sink, FileSink, Sink};
        let version = |declared: bool| ConfigFragmentVersion {
            fragment: Some(ConfigComponents {
                sinks: vec![Sink {
                    id: "out".into(),
                    kind: Some(sink::Kind::File(FileSink {
                        path: "${dir}/out.ndjson".into(),
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            params: if declared {
                vec![tributary_proto::fleet::v1::FragmentParam {
                    name: "dir".into(),
                    ..Default::default()
                }]
            } else {
                vec![]
            },
            ..Default::default()
        };
        assert!(super::check_placeholders(&version(true)).is_ok());
        assert!(super::check_placeholders(&version(false)).is_err());
    }

    use super::*;
    use tributary_proto::config::v1::{sink, source, FileSink, OtlpGrpcSource, Sink, Source};
    use tributary_proto::fleet::v1::FragmentParam;

    fn param(name: &str, default: &str, required: bool) -> FragmentParam {
        FragmentParam {
            name: name.into(),
            default_value: default.into(),
            required,
            description: String::new(),
        }
    }

    fn version(c: ConfigComponents, params: Vec<FragmentParam>) -> ConfigFragmentVersion {
        ConfigFragmentVersion {
            fragment: Some(c),
            params,
            ..Default::default()
        }
    }

    fn ingest() -> ConfigComponents {
        ConfigComponents {
            sources: vec![Source {
                id: "in".into(),
                kind: Some(source::Kind::OtlpGrpc(OtlpGrpcSource {
                    listen: "${listen}".into(),
                })),
            }],
            ..Default::default()
        }
    }

    fn out() -> ConfigComponents {
        ConfigComponents {
            sinks: vec![Sink {
                id: "out".into(),
                kind: Some(sink::Kind::File(FileSink {
                    path: "${dir}/out.ndjson".into(),
                })),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn applied(
        c: ConfigComponents,
        params: Vec<FragmentParam>,
        given: &[(&str, &str)],
    ) -> AppliedFragment {
        AppliedFragment {
            version: Some(version(c, params)),
            params: given
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    #[test]
    fn fragments_compose_with_substituted_params() {
        let cfg = resolve_node_config(
            &[Capability::CapabilityData],
            &[
                applied(
                    ingest(),
                    vec![param("listen", "127.0.0.1:4317", false)],
                    &[],
                ),
                applied(out(), vec![param("dir", "", true)], &[("dir", "/var/data")]),
            ],
        )
        .unwrap();
        assert_eq!(cfg.sources.len(), 1);
        let Some(sink::Kind::File(f)) = cfg.sinks[0].kind.as_ref() else {
            panic!("expected a file sink")
        };
        assert_eq!(f.path, "/var/data/out.ndjson");
    }

    #[test]
    fn missing_required_param_is_named() {
        let r = resolve_node_config(
            &[Capability::CapabilityData],
            &[applied(out(), vec![param("dir", "", true)], &[])],
        );
        assert_eq!(
            r,
            Err(ConfigError::Compose("parameter 'dir' is required".into()))
        );
    }

    #[test]
    fn undeclared_placeholder_is_an_error() {
        let r = resolve_node_config(
            &[Capability::CapabilityData],
            &[applied(out(), vec![], &[])],
        );
        assert!(matches!(r, Err(ConfigError::Compose(m)) if m.contains("${dir}")));
    }

    #[test]
    fn clashing_ids_are_a_conflict() {
        let r = resolve_node_config(
            &[Capability::CapabilityData],
            &[
                applied(out(), vec![param("dir", "/a", false)], &[]),
                applied(out(), vec![param("dir", "/b", false)], &[]),
            ],
        );
        assert!(matches!(r, Err(ConfigError::Compose(m)) if m.contains("'out'")));
    }

    #[test]
    fn composed_result_is_validated_like_any_config() {
        // A route to a pipeline that no fragment defines is a semantic error, not a silent pass.
        let mut c = ingest();
        c.routes.push(tributary_proto::config::v1::Route {
            source: "in".into(),
            pipeline: "missing".into(),
            ..Default::default()
        });
        let r = resolve_node_config(
            &[Capability::CapabilityData],
            &[applied(c, vec![param("listen", "127.0.0.1:1", false)], &[])],
        );
        assert!(matches!(r, Err(ConfigError::Semantic(_))));
    }

    #[test]
    fn preview_selects_groups_and_pins_versions() {
        use tributary_proto::fleet::v1::{FragmentRef, Group, NodeSelector};
        let mut v = version(out(), vec![param("dir", "/d", false)]);
        v.name = "v1".into();
        let group = |name: &str, env: &str| Group {
            name: name.into(),
            selector: Some(NodeSelector {
                match_labels: [("env".to_string(), env.to_string())].into(),
                requirements: vec![],
            }),
            fragments: vec![FragmentRef {
                fragment_version: "v1".into(),
                params: [("dir".to_string(), format!("/{env}"))].into(),
            }],
            ..Default::default()
        };
        let node = tributary_kernel::NodeAttributes {
            labels: [("env".to_string(), "prod".to_string())].into(),
            facts: Default::default(),
        };
        let p = preview(
            &node,
            &[Capability::CapabilityData],
            &[group("g-prod", "prod"), group("g-stage", "stage")],
            std::slice::from_ref(&v),
        )
        .unwrap();
        assert_eq!(p.matched_groups, vec!["g-prod".to_string()]);
        let config = p.config.unwrap_or_default();
        let Some(sink::Kind::File(f)) = config.sinks[0].kind.as_ref() else {
            panic!("expected a file sink")
        };
        assert_eq!(f.path, "/prod/out.ndjson");

        let unknown = Group {
            fragments: vec![FragmentRef {
                fragment_version: "nope".into(),
                params: Default::default(),
            }],
            ..group("g", "prod")
        };
        let r = preview(&node, &[Capability::CapabilityData], &[unknown], &[v]);
        assert!(
            matches!(r, Err(ConfigError::Compose(m)) if m.contains("unknown fragment version 'nope'"))
        );
    }

    #[test]
    fn dollar_escape_is_literal() {
        let mut v = Value::String("a $${x} $5 ${p}".into());
        substitute(&mut v, &[("p".to_string(), "1".to_string())].into()).unwrap();
        assert_eq!(v, Value::String("a ${x} $5 1".into()));
    }
}
