// SPDX-License-Identifier: AGPL-3.0-or-later

//! Source connectors beyond OTLP. Each runs as a supervised child of the node's supervision tree
//! (`supervision.rs`): a panic restarts it on the same socket, a repeated one is counted and
//! escalated like any other component.
//!
//! Theory of operation: [`plan`] reads the config and binds what is new or moved, before a reload
//! swaps anything, so a bad address changes nothing; [`Running::start`] then starts the planned
//! connector as a task child. The bound socket outlives restarts (the task re-clones it), so a
//! restarted connector keeps its address. A connector whose config is unchanged is left alone by
//! a reload; a changed one is stopped and started again.

mod host_metrics;
mod http;
mod http_events;
mod kube_api;
mod kube_events;
mod kube_metrics;
mod object;
mod object_state;
mod out;
mod prometheus_text;
mod remote_write;
mod scrape;
mod statsd;
mod stream;
mod syslog;
mod syslog_events;
mod tail;
mod tail_events;
mod tail_state;

pub(crate) use http_events::value as json_value;

use crate::actors::RuntimeError;
use crate::adapters::source::BatchSink;
use crate::supervision::{Tree, Watch};
use prost::Message as _;
use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener, UdpSocket};
use std::sync::Arc;
use std::time::Duration;
use tributary_pipeline::Breaker;
use tributary_proto::config::v1::{
    file_tail_source::StartPosition, source, syslog_source::Transport, EventBreaker,
    FileTailSource, NodeConfig, Source,
};
use tributary_proto::runtime::prv::ChildKind;

const DEFAULT_MAX_BODY_BYTES: usize = 1 << 20;
const DEFAULT_MAX_SYSLOG_BYTES: usize = 64 << 10;
const DEFAULT_KUBE_EVENTS_INTERVAL: Duration = Duration::from_secs(10);
const DEFAULT_KUBE_METRICS_INTERVAL: Duration = Duration::from_secs(30);
const DEFAULT_MAX_STATSD_BYTES: usize = 8 << 10;
const DEFAULT_MAX_REMOTE_WRITE_BYTES: usize = 16 << 20;
const DEFAULT_SCRAPE_INTERVAL: Duration = Duration::from_secs(15);
const DEFAULT_SCRAPE_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_SCRAPE_BODY_BYTES: usize = 16 << 20;
const DEFAULT_OBJECT_INTERVAL: Duration = Duration::from_secs(30);
const DEFAULT_OBJECT_BYTES: u64 = 256 << 20;
const DEFAULT_OBJECTS_PER_POLL: usize = 100;
const DEFAULT_POLL: Duration = Duration::from_millis(250);

/// A bound socket that outlives restarts of the connector using it.
#[derive(Clone)]
enum Socket {
    Tcp(Arc<TcpListener>),
    Udp(Arc<UdpSocket>),
    /// A connector that reads files and binds nothing.
    Files,
}

impl Socket {
    fn addr(&self) -> std::io::Result<Option<SocketAddr>> {
        match self {
            Socket::Tcp(s) => s.local_addr().map(Some),
            Socket::Udp(s) => s.local_addr().map(Some),
            Socket::Files => Ok(None),
        }
    }

    fn is_udp(&self) -> bool {
        matches!(self, Socket::Udp(_))
    }
}

/// What a connector does with its socket.
#[derive(Clone)]
enum Spec {
    Http { max_body_bytes: usize },
    Syslog { max_message_bytes: usize },
    Stream { breaker: Breaker },
    Statsd { max_packet_bytes: usize },
    RemoteWrite { max_body_bytes: usize },
    Host(host_metrics::Settings),
    KubeEvents(kube_events::Settings),
    KubeMetrics(kube_metrics::Settings),
    Scrape(scrape::Settings),
    Tail(tail::Settings),
    Object(object::Settings),
}

/// A connector the config asks for, with its socket bound.
pub(crate) struct Planned {
    id: String,
    /// The source's encoded config: equal bytes mean nothing changed.
    key: Vec<u8>,
    listen: String,
    socket: Socket,
    addr: Option<SocketAddr>,
    spec: Spec,
}

/// A started connector.
pub(crate) struct Running {
    key: Vec<u8>,
    listen: String,
    socket: Socket,
    addr: Option<SocketAddr>,
    watch: Watch,
}

impl Running {
    pub(crate) fn addr(&self) -> Option<SocketAddr> {
        self.addr
    }

    /// Stops the connector (its socket closes when the last reference goes).
    pub(crate) async fn stop(self, tree: &Tree) {
        self.watch.stop(tree).await;
    }
}

fn child_name(id: &str) -> String {
    format!("source-{id}")
}

/// What a reload does with the connectors: which to start (bound already), which to stop.
pub(crate) struct Plan {
    pub(crate) start: Vec<Planned>,
    pub(crate) stop: Vec<String>,
}

/// Compares the config's connectors with `running`; binds the new and the moved.
pub(crate) fn plan(
    cfg: &NodeConfig,
    running: &HashMap<String, Running>,
) -> Result<Plan, RuntimeError> {
    let mut start = Vec::new();
    let mut wanted = Vec::new();
    for s in &cfg.sources {
        let (listen, spec, udp) = match s.kind.as_ref() {
            Some(source::Kind::Http(h)) => (
                h.listen.clone(),
                Spec::Http {
                    max_body_bytes: nonzero(h.max_body_bytes, DEFAULT_MAX_BODY_BYTES),
                },
                false,
            ),
            Some(source::Kind::Syslog(y)) => (
                y.listen.clone(),
                Spec::Syslog {
                    max_message_bytes: nonzero(y.max_message_bytes, DEFAULT_MAX_SYSLOG_BYTES),
                },
                y.transport == Transport::TransportUdp as i32,
            ),
            Some(source::Kind::Tcp(t)) => (
                t.listen.clone(),
                Spec::Stream {
                    breaker: breaker(&s.id, t.breaker.as_ref())?,
                },
                false,
            ),
            Some(source::Kind::Udp(u)) => (
                u.listen.clone(),
                Spec::Stream {
                    breaker: breaker(&s.id, u.breaker.as_ref())?,
                },
                true,
            ),
            Some(source::Kind::Statsd(d)) => (
                d.listen.clone(),
                Spec::Statsd {
                    max_packet_bytes: nonzero(d.max_packet_bytes, DEFAULT_MAX_STATSD_BYTES),
                },
                true,
            ),
            Some(source::Kind::HostMetrics(h)) => {
                let collectors = h
                    .collectors()
                    .filter(|c| *c != tributary_proto::config::v1::host_metrics_source::Collector::CollectorUnspecified)
                    .collect();
                let interval = h.interval.as_ref().map_or(DEFAULT_SCRAPE_INTERVAL, |d| {
                    Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
                });
                (
                    String::new(),
                    Spec::Host(host_metrics::Settings {
                        interval,
                        collectors,
                        labels: h.labels.clone(),
                    }),
                    false,
                )
            }
            Some(source::Kind::PrometheusRemoteWrite(w)) => (
                w.listen.clone(),
                Spec::RemoteWrite {
                    max_body_bytes: nonzero(w.max_body_bytes, DEFAULT_MAX_REMOTE_WRITE_BYTES),
                },
                false,
            ),
            Some(source::Kind::PrometheusScrape(p)) => (
                String::new(),
                Spec::Scrape(scrape_settings(&s.id, p)?),
                false,
            ),
            Some(source::Kind::KubernetesEvents(k)) => {
                let api = kube_api::Api::new(k.api.as_ref()).map_err(|e| {
                    RuntimeError::Node(format!("kubernetes events source {}: {e}", s.id))
                })?;
                let interval = k
                    .interval
                    .as_ref()
                    .map_or(DEFAULT_KUBE_EVENTS_INTERVAL, |d| {
                        Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
                    });
                (
                    String::new(),
                    Spec::KubeEvents(kube_events::Settings {
                        api,
                        namespaces: k.namespaces.clone(),
                        interval,
                    }),
                    false,
                )
            }
            Some(source::Kind::KubernetesMetrics(k)) => {
                let bad = |e: String| {
                    RuntimeError::Node(format!("kubernetes metrics source {}: {e}", s.id))
                };
                let api = kube_api::Api::new(k.api.as_ref()).map_err(bad)?;
                let var = if k.node_name_env.is_empty() {
                    "NODE_NAME"
                } else {
                    &k.node_name_env
                };
                let node = std::env::var(var)
                    .ok()
                    .filter(|n| !n.is_empty())
                    .ok_or_else(|| {
                        bad(format!(
                            "environment variable {var} (this node's name) is not set"
                        ))
                    })?;
                let interval = k
                    .interval
                    .as_ref()
                    .map_or(DEFAULT_KUBE_METRICS_INTERVAL, |d| {
                        Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
                    });
                (
                    String::new(),
                    Spec::KubeMetrics(kube_metrics::Settings {
                        api,
                        node,
                        interval,
                    }),
                    false,
                )
            }
            Some(source::Kind::KubernetesLogs(k)) => (
                String::new(),
                Spec::Tail(kubernetes_settings(&s.id, k)?),
                false,
            ),
            Some(source::Kind::ObjectStore(o)) => (
                String::new(),
                Spec::Object(object_settings(&s.id, o)?),
                false,
            ),
            Some(source::Kind::FileTail(f)) => {
                (String::new(), Spec::Tail(tail_settings(&s.id, f)?), false)
            }
            Some(source::Kind::OtlpGrpc(_) | source::Kind::Actor(_)) | None => continue,
        };
        tributary_kernel::SourceId::parse(&s.id).map_err(|e| RuntimeError::Node(e.to_string()))?;
        wanted.push(s.id.clone());
        let key = key_of(s);
        let existing = running.get(&s.id);
        if existing.is_some_and(|r| r.key == key) {
            continue;
        }
        // Same address and transport: keep the socket, so a changed limit does not need the port twice.
        let socket = match existing.filter(|r| r.listen == listen && r.socket.is_udp() == udp) {
            Some(r) => r.socket.clone(),
            None if matches!(
                spec,
                Spec::Tail(_)
                    | Spec::Scrape(_)
                    | Spec::Host(_)
                    | Spec::KubeEvents(_)
                    | Spec::KubeMetrics(_)
                    | Spec::Object(_)
            ) =>
            {
                Socket::Files
            }
            None if udp => Socket::Udp(Arc::new(bind_udp(&listen)?)),
            None => Socket::Tcp(Arc::new(bind(&listen)?)),
        };
        let addr = socket.addr().map_err(|source| RuntimeError::Bind {
            addr: listen.clone(),
            source,
        })?;
        start.push(Planned {
            id: s.id.clone(),
            key,
            listen,
            socket,
            addr,
            spec,
        });
    }
    let stop = running
        .keys()
        .filter(|id| !wanted.contains(id) || start.iter().any(|p| &p.id == *id))
        .cloned()
        .collect();
    Ok(Plan { start, stop })
}

/// Settings of a tail source. The state directory is created and the checkpoint read here, so a
/// bad path or a damaged checkpoint refuses the config instead of failing later in a task.
fn tail_settings(id: &str, f: &FileTailSource) -> Result<tail::Settings, RuntimeError> {
    let dir = std::path::Path::new(&f.state_dir);
    let unusable = |reason: String| RuntimeError::Node(format!("file tail source {id}: {reason}"));
    std::fs::create_dir_all(dir).map_err(|e| unusable(e.to_string()))?;
    for pattern in &f.include {
        glob::Pattern::new(pattern).map_err(|e| unusable(format!("include {pattern}: {e}")))?;
    }
    let state = tail_state::path_of(dir, id);
    tail_state::load(&state).map_err(|e| RuntimeError::Node(e.to_string()))?;
    Ok(tail::Settings {
        include: f.include.clone(),
        state,
        start: if f.start == StartPosition::StartPositionEnd as i32 {
            tail::Start::End
        } else {
            tail::Start::Beginning
        },
        breaker: breaker(id, f.breaker.as_ref())?,
        poll: f.poll_interval.as_ref().map_or(DEFAULT_POLL, |d| {
            Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
                .max(Duration::from_millis(10))
        }),
        kubernetes: false,
    })
}

/// A Kubernetes logs source is a file tail over the kubelet's pod log directory with the CRI
/// breaker, so it shares the tail's checkpoint, rotation and acknowledgement handling.
fn kubernetes_settings(
    id: &str,
    k: &tributary_proto::config::v1::KubernetesLogsSource,
) -> Result<tail::Settings, RuntimeError> {
    let root = if k.path.is_empty() {
        "/var/log/pods"
    } else {
        k.path.trim_end_matches('/')
    };
    let include = if k.namespaces.is_empty() {
        vec![format!("{root}/*/*/*.log")]
    } else {
        k.namespaces
            .iter()
            .map(|ns| format!("{root}/{ns}_*/*/*.log"))
            .collect()
    };
    let tail = FileTailSource {
        include,
        state_dir: k.state_dir.clone(),
        start: k.start,
        breaker: Some(EventBreaker {
            framing: Some(tributary_proto::config::v1::event_breaker::Framing::Cri(
                Default::default(),
            )),
            ..Default::default()
        }),
        poll_interval: k.poll_interval,
    };
    Ok(tail::Settings {
        kubernetes: true,
        ..tail_settings(id, &tail)?
    })
}

/// Settings of an object store source. The store, the prefix and the checkpoint are checked here,
/// so a bad url or a damaged checkpoint refuses the config instead of failing later in a task.
fn object_settings(
    id: &str,
    o: &tributary_proto::config::v1::ObjectStoreSource,
) -> Result<object::Settings, RuntimeError> {
    let bad = |reason: String| RuntimeError::Node(format!("object store source {id}: {reason}"));
    let url = url::Url::parse(&o.url).map_err(|e| bad(format!("invalid url: {e}")))?;
    let (store, prefix) =
        object_store::parse_url_opts(&url, o.options.iter()).map_err(|e| bad(e.to_string()))?;
    let dir = std::path::Path::new(&o.state_dir);
    std::fs::create_dir_all(dir).map_err(|e| bad(e.to_string()))?;
    let state = object_state::path_of(dir, id);
    object_state::load(&state).map_err(|e| RuntimeError::Node(e.to_string()))?;
    Ok(object::Settings {
        store: Arc::from(store),
        prefix,
        interval: o.interval.as_ref().map_or(DEFAULT_OBJECT_INTERVAL, |d| {
            Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
        }),
        state,
        max_object_bytes: if o.max_object_bytes == 0 {
            DEFAULT_OBJECT_BYTES
        } else {
            o.max_object_bytes
        },
        per_poll: nonzero(o.max_objects_per_poll, DEFAULT_OBJECTS_PER_POLL),
    })
}

fn breaker(id: &str, cfg: Option<&EventBreaker>) -> Result<Breaker, RuntimeError> {
    Breaker::compile(cfg).map_err(|e| RuntimeError::Node(format!("source {id}: {e}")))
}

fn scrape_settings(
    id: &str,
    p: &tributary_proto::config::v1::PrometheusScrapeSource,
) -> Result<scrape::Settings, RuntimeError> {
    let bad =
        |reason: String| RuntimeError::Node(format!("prometheus scrape source {id}: {reason}"));
    let targets = p
        .targets
        .iter()
        .map(|t| {
            let url = reqwest::Url::parse(t).map_err(|e| bad(format!("target {t}: {e}")))?;
            if url.scheme() != "http" && url.scheme() != "https" {
                return Err(bad(format!(
                    "target {t}: only http and https are supported"
                )));
            }
            Ok(url)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let duration = |d: &Option<prost_types::Duration>, default: Duration| {
        d.as_ref().map_or(default, |d| {
            Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
        })
    };
    let interval = duration(&p.interval, DEFAULT_SCRAPE_INTERVAL);
    Ok(scrape::Settings {
        targets,
        interval,
        timeout: duration(&p.timeout, DEFAULT_SCRAPE_TIMEOUT).min(interval),
        max_body: nonzero(p.max_body_bytes, DEFAULT_SCRAPE_BODY_BYTES),
        labels: p.labels.clone(),
    })
}

fn nonzero(configured: u32, default: usize) -> usize {
    if configured == 0 {
        default
    } else {
        configured as usize
    }
}

fn bind_udp(listen: &str) -> Result<UdpSocket, RuntimeError> {
    let bind_error = |source| RuntimeError::Bind {
        addr: listen.to_owned(),
        source,
    };
    let socket = UdpSocket::bind(listen).map_err(bind_error)?;
    socket.set_nonblocking(true).map_err(bind_error)?;
    Ok(socket)
}

fn key_of(s: &Source) -> Vec<u8> {
    s.encode_to_vec()
}

fn bind(listen: &str) -> Result<TcpListener, RuntimeError> {
    let bind_error = |source| RuntimeError::Bind {
        addr: listen.to_owned(),
        source,
    };
    let socket = TcpListener::bind(listen).map_err(bind_error)?;
    socket.set_nonblocking(true).map_err(bind_error)?;
    Ok(socket)
}

impl Planned {
    /// Starts the connector as a supervised child.
    pub(crate) async fn start(
        self,
        tree: &Tree,
        sink: Arc<dyn BatchSink>,
    ) -> Result<(String, Running), RuntimeError> {
        let (id, socket, spec) = (self.id.clone(), self.socket.clone(), self.spec);
        let run = move || {
            let (id, socket, spec, sink) = (id.clone(), socket.clone(), spec.clone(), sink.clone());
            async move { serve(id, socket, spec, sink).await }
        };
        let watch = tree
            .add_task(ChildKind::ChildKindSource, &child_name(&self.id), run)
            .await?;
        Ok((
            self.id,
            Running {
                key: self.key,
                listen: self.listen,
                socket: self.socket,
                addr: self.addr,
                watch,
            },
        ))
    }
}

/// One run of a connector over its (cloned) socket.
async fn serve(id: String, socket: Socket, spec: Spec, sink: Arc<dyn BatchSink>) {
    let unusable = |e: std::io::Error| {
        tracing::error!(source = %id, error = %e, "connector cannot use its socket");
    };
    match (socket, spec) {
        (Socket::Tcp(s), Spec::Http { max_body_bytes }) => {
            match s.try_clone().and_then(tokio::net::TcpListener::from_std) {
                Ok(listener) => {
                    let app = http::router(&id, sink, max_body_bytes);
                    if let Err(e) = axum::serve(listener, app).await {
                        tracing::error!(source = %id, error = %e, "http source stopped with an error");
                    }
                }
                Err(e) => unusable(e),
            }
        }
        (Socket::Tcp(s), Spec::RemoteWrite { max_body_bytes }) => {
            match s.try_clone().and_then(tokio::net::TcpListener::from_std) {
                Ok(listener) => {
                    let app = remote_write::router(&id, sink, max_body_bytes);
                    if let Err(e) = axum::serve(listener, app).await {
                        tracing::error!(source = %id, error = %e, "remote-write source stopped with an error");
                    }
                }
                Err(e) => unusable(e),
            }
        }
        (Socket::Tcp(s), Spec::Syslog { max_message_bytes }) => {
            match s.try_clone().and_then(tokio::net::TcpListener::from_std) {
                Ok(listener) => syslog::serve_tcp(id, listener, sink, max_message_bytes).await,
                Err(e) => unusable(e),
            }
        }
        (Socket::Udp(s), Spec::Syslog { max_message_bytes }) => {
            match s.try_clone().and_then(tokio::net::UdpSocket::from_std) {
                Ok(socket) => syslog::serve_udp(id, socket, sink, max_message_bytes).await,
                Err(e) => unusable(e),
            }
        }
        (Socket::Tcp(s), Spec::Stream { breaker }) => {
            match s.try_clone().and_then(tokio::net::TcpListener::from_std) {
                Ok(listener) => stream::serve_tcp(id, listener, sink, breaker).await,
                Err(e) => unusable(e),
            }
        }
        (Socket::Udp(s), Spec::Stream { breaker }) => {
            match s.try_clone().and_then(tokio::net::UdpSocket::from_std) {
                Ok(socket) => stream::serve_udp(id, socket, sink, breaker).await,
                Err(e) => unusable(e),
            }
        }
        (Socket::Udp(s), Spec::Statsd { max_packet_bytes }) => {
            match s.try_clone().and_then(tokio::net::UdpSocket::from_std) {
                Ok(socket) => statsd::serve_udp(id, socket, sink, max_packet_bytes).await,
                Err(e) => unusable(e),
            }
        }
        (Socket::Files, Spec::Tail(settings)) => tail::run(id, settings, sink).await,
        (Socket::Files, Spec::Scrape(settings)) => scrape::run(id, settings, sink).await,
        (Socket::Files, Spec::KubeEvents(settings)) => kube_events::run(id, settings, sink).await,
        (Socket::Files, Spec::KubeMetrics(settings)) => kube_metrics::run(id, settings, sink).await,
        (Socket::Files, Spec::Host(settings)) => host_metrics::run(id, settings, sink).await,
        (Socket::Files, Spec::Object(settings)) => object::run(id, settings, sink).await,
        (
            Socket::Tcp(_) | Socket::Udp(_),
            Spec::Tail(_)
            | Spec::Scrape(_)
            | Spec::Host(_)
            | Spec::KubeEvents(_)
            | Spec::KubeMetrics(_)
            | Spec::Object(_),
        )
        | (
            Socket::Files,
            Spec::Http { .. }
            | Spec::Syslog { .. }
            | Spec::Stream { .. }
            | Spec::Statsd { .. }
            | Spec::RemoteWrite { .. },
        )
        | (Socket::Tcp(_), Spec::Statsd { .. })
        | (Socket::Udp(_), Spec::Http { .. } | Spec::RemoteWrite { .. }) => {
            tracing::error!(source = %id, "connector and socket do not match");
        }
    }
}
