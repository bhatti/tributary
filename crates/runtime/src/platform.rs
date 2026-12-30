// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! The one place that decides how the PlexSpaces node under a tributary node is built and
//! started. Everything else in the product sees a [`Platform`].
//!
//! # Architecture Context
//! Two config layers, on purpose. The *platform* file is the PlexSpaces release spec, per host and
//! static: node id, listen address, database, authentication and keys, shutdown budget. We pass it
//! through unchanged, so we do not redefine any of those settings and new PlexSpaces settings work
//! without changes here. The *node config* (`NodeConfig`) is the product's, composed from config
//! fragments by the control plane and hot-reloaded; it must never carry identity, keys or paths of
//! the host. Embedders and tests that have no release file use [`Platform::embedded`]: in-memory
//! backends, authentication off, a loopback address.
//!
//! # Invariants
//! The process owns the `metrics` recorder (see `telemetry`), so the node is always built with an
//! external recorder. A release file that cannot start the node is an error, never a silent
//! fallback to the embedded defaults.

use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;

use plexspaces_node::{ConfigLoader, Node, NodeBuilder};
use plexspaces_proto::node::v1::ReleaseSpec;

use crate::RuntimeError;

/// Environment variable that names the node, as PlexSpaces documents: it wins over the file, so
/// pods created from one manifest (a StatefulSet) each get their own id from the pod name.
const NODE_ID_ENV: &str = "PLEXSPACES_NODE_ID";

/// Applies a non-empty node id from the environment over the release file's. The product reads
/// the id before the PlexSpaces node is built (it is the identity a leader enrolls), so the
/// override has to be applied here too or the two would disagree.
fn with_node_id_override(spec: &mut ReleaseSpec, from_env: Option<&str>) {
    let Some(id) = from_env.filter(|id| !id.is_empty()) else {
        return;
    };
    spec.node.get_or_insert_with(Default::default).id = id.to_owned();
}

/// How the underlying PlexSpaces node is configured.
#[derive(Clone)]
pub struct Platform {
    kind: Kind,
    /// Mounts an embedder's services on the node (see [`Platform::with_extension`]).
    extension: Option<Extension>,
}

type Extension = Arc<dyn Fn(NodeBuilder) -> NodeBuilder + Send + Sync>;

#[derive(Clone)]
enum Kind {
    /// In-memory backends, authentication off; `listen` is a fixed address or an ephemeral loopback port.
    Embedded { listen: Option<String> },
    /// A PlexSpaces release spec, used as written.
    Release(Box<ReleaseSpec>),
}

impl Platform {
    /// In-memory node on an ephemeral loopback port (embedding and tests).
    pub fn embedded() -> Self {
        Self {
            kind: Kind::Embedded { listen: None },
            extension: None,
        }
    }

    /// In-memory node listening on `address` for peers.
    pub fn embedded_listening(address: impl Into<String>) -> Self {
        Self {
            kind: Kind::Embedded {
                listen: Some(address.into()),
            },
            extension: None,
        }
    }

    /// Loads a PlexSpaces release file (environment substitution and secret checks apply).
    pub async fn from_release_file(path: &Path) -> Result<Self, RuntimeError> {
        let mut spec = ConfigLoader::new()
            .load_release_spec(&path.to_string_lossy())
            .await
            .map_err(|e| RuntimeError::Platform(e.to_string()))?;
        with_node_id_override(&mut spec, std::env::var(NODE_ID_ENV).ok().as_deref());
        Ok(Self {
            kind: Kind::Release(Box::new(spec)),
            extension: None,
        })
    }

    /// Lets the embedder mount its gRPC services and HTTP routes on the node before it starts
    /// (PlexSpaces accepts them only then). The runtime does not know what is mounted.
    #[must_use]
    pub fn with_extension(
        mut self,
        extension: impl Fn(NodeBuilder) -> NodeBuilder + Send + Sync + 'static,
    ) -> Self {
        self.extension = Some(Arc::new(extension));
        self
    }

    fn extended(&self, builder: NodeBuilder) -> NodeBuilder {
        match &self.extension {
            Some(extend) => extend(builder),
            None => builder,
        }
    }

    /// The node id this platform runs as, if the release file names one.
    pub fn node_id(&self) -> Option<&str> {
        match &self.kind {
            Kind::Embedded { .. } => None,
            Kind::Release(spec) => spec
                .node
                .as_ref()
                .map(|n| n.id.as_str())
                .filter(|id| !id.is_empty()),
        }
    }

    /// Builds the node and starts its services in the background; the caller waits for readiness.
    pub(crate) async fn start(&self, fallback_node_id: &str) -> Result<Arc<Node>, RuntimeError> {
        let id = self.node_id().unwrap_or(fallback_node_id).to_owned();
        match &self.kind {
            Kind::Embedded { listen } => {
                let listen = match listen {
                    Some(a) => a.clone(),
                    None => free_loopback_addr()?,
                };
                Ok(self
                    .extended(NodeBuilder::new(id))
                    .with_listen_addr(listen)
                    .with_clustering_enabled(false)
                    .with_in_memory_backends()
                    .with_auth_disabled()
                    .with_external_metrics_recorder()
                    .build_started()
                    .await)
            }
            Kind::Release(spec) => {
                let listen = spec
                    .node
                    .as_ref()
                    .map(|n| n.listen_addr.clone())
                    .unwrap_or_default();
                self.extended(NodeBuilder::new(id))
                    .with_listen_addr(listen)
                    .with_release_spec((**spec).clone())
                    .with_external_metrics_recorder()
                    .try_build_started()
                    .await
                    .map_err(|e| RuntimeError::Platform(e.to_string()))
            }
        }
    }
}

fn free_loopback_addr() -> Result<String, RuntimeError> {
    let l = TcpListener::bind("127.0.0.1:0").map_err(|source| RuntimeError::Bind {
        addr: "127.0.0.1:0".into(),
        source,
    })?;
    let a = l.local_addr().map_err(|source| RuntimeError::Bind {
        addr: "127.0.0.1:0".into(),
        source,
    })?;
    Ok(a.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(id: &str) -> ReleaseSpec {
        ReleaseSpec {
            node: Some(plexspaces_proto::node::v1::NodeConfig {
                id: id.into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn a_node_id_from_the_environment_wins_over_the_file() {
        let mut s = spec("agent");
        with_node_id_override(&mut s, Some("tributary-agent-1"));
        assert_eq!(s.node.unwrap().id, "tributary-agent-1");
    }

    #[test]
    fn an_empty_or_missing_value_keeps_the_file_id() {
        for env in [None, Some("")] {
            let mut s = spec("agent");
            with_node_id_override(&mut s, env);
            assert_eq!(s.node.unwrap().id, "agent");
        }
    }
}
