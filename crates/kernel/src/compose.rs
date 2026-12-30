// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Pure rules for composable fleet config (plan rule 20): does a group's selector match a node,
//! how do config fragments combine, and which parameter values apply. No inheritance: fragments
//! combine by union, and two components with the same id are a [`ComposeError::Conflict`].
//!
//! # Architecture Context
//! The control plane uses these rules to build a `ResolvedConfig` and to answer
//! `PreviewNodeConfig`; they are pure so preview and rollout can never disagree.
//!
//! # Examples
//! ```
//! use std::collections::BTreeMap;
//! use tributary_kernel::{matches, NodeAttributes};
//! use tributary_proto::fleet::v1::NodeSelector;
//!
//! let node = NodeAttributes {
//!     labels: BTreeMap::from([("env".into(), "prod".into())]),
//!     facts: BTreeMap::new(),
//! };
//! let sel = NodeSelector { match_labels: [("env".to_string(), "prod".to_string())].into(), requirements: vec![] };
//! assert_eq!(matches(&sel, &node), Ok(true));
//! ```

use std::collections::{BTreeMap, BTreeSet};

use tributary_proto::config::v1::ConfigComponents;
use tributary_proto::fleet::v1::{FragmentParam, NodeSelector, Operator};

pub use tributary_proto::fleet::prv::NodeAttributes;

/// Kinds of component whose ids must be unique after composition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComponentKind {
    /// A source.
    Source,
    /// A sink.
    Sink,
    /// A pipeline.
    Pipeline,
}

/// Why a selector, composition or parameter set is invalid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ComposeError {
    /// Two fragments define the same component id.
    #[error("{kind:?} '{id}' is defined by more than one config fragment")]
    Conflict {
        /// Kind of the clashing component.
        kind: ComponentKind,
        /// The clashing id.
        id: String,
    },
    /// A requirement key is not `labels.<k>` or `facts.<k>`.
    #[error("selector key '{0}' must start with 'labels.' or 'facts.'")]
    BadSelectorKey(String),
    /// A requirement has no valid operator.
    #[error("selector requirement '{0}' has no valid operator")]
    BadOperator(String),
    /// A required parameter has no value.
    #[error("parameter '{0}' is required")]
    MissingParam(String),
    /// A value was given for a parameter the fragment does not declare.
    #[error("parameter '{0}' is not declared by the config fragment")]
    UnknownParam(String),
}

fn lookup<'a>(key: &str, node: &'a NodeAttributes) -> Result<Option<&'a String>, ComposeError> {
    if let Some(k) = key.strip_prefix("labels.") {
        Ok(node.labels.get(k))
    } else if let Some(k) = key.strip_prefix("facts.") {
        Ok(node.facts.get(k))
    } else {
        Err(ComposeError::BadSelectorKey(key.to_string()))
    }
}

/// Whether `selector` selects `node`. All `match_labels` and all requirements must hold; an empty
/// selector matches every node.
pub fn matches(selector: &NodeSelector, node: &NodeAttributes) -> Result<bool, ComposeError> {
    for (k, v) in &selector.match_labels {
        if node.labels.get(k) != Some(v) {
            return Ok(false);
        }
    }
    for r in &selector.requirements {
        let have = lookup(&r.key, node)?;
        let ok = match Operator::try_from(r.operator) {
            Ok(Operator::OperatorIn) => have.is_some_and(|v| r.values.contains(v)),
            Ok(Operator::OperatorNotIn) => have.is_none_or(|v| !r.values.contains(v)),
            Ok(Operator::OperatorExists) => have.is_some(),
            Ok(Operator::OperatorNotExists) => have.is_none(),
            Ok(Operator::OperatorUnspecified) | Err(_) => {
                return Err(ComposeError::BadOperator(r.key.clone()))
            }
        };
        if !ok {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Compose fragments by union, in order. Routes are appended; source, sink and pipeline ids must be
/// unique across all parts.
pub fn compose(parts: &[ConfigComponents]) -> Result<ConfigComponents, ComposeError> {
    let mut out = ConfigComponents::default();
    let mut seen: BTreeSet<(u8, String)> = BTreeSet::new();
    let mut claim = |tag: u8, kind: ComponentKind, id: &str| {
        if seen.insert((tag, id.to_string())) {
            Ok(())
        } else {
            Err(ComposeError::Conflict {
                kind,
                id: id.to_string(),
            })
        }
    };
    for p in parts {
        for s in &p.sources {
            claim(0, ComponentKind::Source, &s.id)?;
            out.sources.push(s.clone());
        }
        for s in &p.sinks {
            claim(1, ComponentKind::Sink, &s.id)?;
            out.sinks.push(s.clone());
        }
        for s in &p.pipelines {
            claim(2, ComponentKind::Pipeline, &s.id)?;
            out.pipelines.push(s.clone());
        }
        out.routes.extend(p.routes.iter().cloned());
    }
    Ok(out)
}

/// Effective parameter values: provided values over declared defaults. Undeclared values and
/// required parameters without a value are errors.
pub fn resolve_params(
    declared: &[FragmentParam],
    provided: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, ComposeError> {
    if let Some(unknown) = provided
        .keys()
        .find(|k| !declared.iter().any(|d| &d.name == *k))
    {
        return Err(ComposeError::UnknownParam(unknown.clone()));
    }
    let mut out = BTreeMap::new();
    for d in declared {
        match provided.get(&d.name) {
            Some(v) => {
                out.insert(d.name.clone(), v.clone());
            }
            None if d.required && d.default_value.is_empty() => {
                return Err(ComposeError::MissingParam(d.name.clone()))
            }
            None => {
                out.insert(d.name.clone(), d.default_value.clone());
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tributary_proto::config::v1::{Sink, Source};
    use tributary_proto::fleet::v1::Requirement;

    fn node(labels: &[(&str, &str)], facts: &[(&str, &str)]) -> NodeAttributes {
        let m = |v: &[(&str, &str)]| {
            v.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        NodeAttributes {
            labels: m(labels),
            facts: m(facts),
        }
    }

    fn req(key: &str, op: Operator, values: &[&str]) -> Requirement {
        Requirement {
            key: key.into(),
            operator: op as i32,
            values: values.iter().map(|s| s.to_string()).collect(),
        }
    }

    fn sel(reqs: Vec<Requirement>) -> NodeSelector {
        NodeSelector {
            match_labels: Default::default(),
            requirements: reqs,
        }
    }

    #[test]
    fn empty_selector_matches_everything() {
        assert_eq!(matches(&sel(vec![]), &node(&[], &[])), Ok(true));
    }

    #[test]
    fn match_labels_read_labels_only() {
        let s = NodeSelector {
            match_labels: [("env".to_string(), "prod".to_string())].into(),
            requirements: vec![],
        };
        assert_eq!(matches(&s, &node(&[("env", "prod")], &[])), Ok(true));
        assert_eq!(matches(&s, &node(&[], &[("env", "prod")])), Ok(false));
    }

    #[test]
    fn operators() {
        let n = node(&[("env", "prod")], &[("os", "linux")]);
        let t = |r| matches(&sel(vec![r]), &n);
        assert_eq!(
            t(req("labels.env", Operator::OperatorIn, &["prod", "stage"])),
            Ok(true)
        );
        assert_eq!(
            t(req("labels.env", Operator::OperatorNotIn, &["prod"])),
            Ok(false)
        );
        assert_eq!(
            t(req("labels.tier", Operator::OperatorNotIn, &["x"])),
            Ok(true)
        );
        assert_eq!(t(req("facts.os", Operator::OperatorExists, &[])), Ok(true));
        assert_eq!(
            t(req("facts.arch", Operator::OperatorNotExists, &[])),
            Ok(true)
        );
        assert_eq!(
            t(req("facts.os", Operator::OperatorNotExists, &[])),
            Ok(false)
        );
    }

    #[test]
    fn bad_keys_and_operators_are_errors() {
        let n = node(&[], &[]);
        assert_eq!(
            matches(&sel(vec![req("env", Operator::OperatorExists, &[])]), &n),
            Err(ComposeError::BadSelectorKey("env".into()))
        );
        assert_eq!(
            matches(
                &sel(vec![req("labels.a", Operator::OperatorUnspecified, &[])]),
                &n
            ),
            Err(ComposeError::BadOperator("labels.a".into()))
        );
    }

    fn part(sources: &[&str], sinks: &[&str]) -> ConfigComponents {
        ConfigComponents {
            sources: sources
                .iter()
                .map(|id| Source {
                    id: id.to_string(),
                    ..Default::default()
                })
                .collect(),
            sinks: sinks
                .iter()
                .map(|id| Sink {
                    id: id.to_string(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn disjoint_fragments_union() {
        let c = compose(&[part(&["a"], &["x"]), part(&["b"], &["y"])]).unwrap();
        assert_eq!((c.sources.len(), c.sinks.len()), (2, 2));
    }

    #[test]
    fn duplicate_ids_conflict() {
        assert_eq!(
            compose(&[part(&["a"], &[]), part(&["a"], &[])]),
            Err(ComposeError::Conflict {
                kind: ComponentKind::Source,
                id: "a".into()
            })
        );
        // The same id in different kinds is not a clash.
        assert!(compose(&[part(&["a"], &[]), part(&[], &["a"])]).is_ok());
    }

    fn param(name: &str, default: &str, required: bool) -> FragmentParam {
        FragmentParam {
            name: name.into(),
            default_value: default.into(),
            required,
            description: String::new(),
        }
    }

    #[test]
    fn params_use_defaults_and_overrides() {
        let d = [
            param("bucket", "", true),
            param("region", "us-east-1", false),
        ];
        let got = resolve_params(&d, &[("bucket".to_string(), "b".to_string())].into()).unwrap();
        assert_eq!(got["bucket"], "b");
        assert_eq!(got["region"], "us-east-1");
        assert_eq!(
            resolve_params(&d, &BTreeMap::new()),
            Err(ComposeError::MissingParam("bucket".into()))
        );
        assert_eq!(
            resolve_params(&d, &[("nope".to_string(), "1".to_string())].into()),
            Err(ComposeError::UnknownParam("nope".into()))
        );
    }

    proptest! {
        // Composition is order-independent for the set of ids, and conflicts do not depend on order.
        #[test]
        fn compose_ids_are_order_independent(a in proptest::collection::btree_set("[a-d]", 0..4), b in proptest::collection::btree_set("[a-d]", 0..4)) {
            let pa = part(&a.iter().map(String::as_str).collect::<Vec<_>>(), &[]);
            let pb = part(&b.iter().map(String::as_str).collect::<Vec<_>>(), &[]);
            let ab = compose(&[pa.clone(), pb.clone()]);
            let ba = compose(&[pb, pa]);
            prop_assert_eq!(ab.is_ok(), ba.is_ok());
            prop_assert_eq!(ab.is_ok(), a.is_disjoint(&b));
            if let (Ok(x), Ok(y)) = (ab, ba) {
                let ids = |c: &ConfigComponents| c.sources.iter().map(|s| s.id.clone()).collect::<BTreeSet<_>>();
                prop_assert_eq!(ids(&x), ids(&y));
            }
        }

        // A node always matches a selector built from its own labels.
        #[test]
        fn a_node_matches_its_own_labels(labels in proptest::collection::btree_map("[a-z]{1,4}", "[a-z]{1,4}", 0..5)) {
            let n = NodeAttributes { labels: labels.clone(), facts: BTreeMap::new() };
            let s = NodeSelector { match_labels: labels.into_iter().collect(), requirements: vec![] };
            prop_assert_eq!(matches(&s, &n), Ok(true));
        }
    }
}
