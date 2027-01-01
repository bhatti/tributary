// SPDX-License-Identifier: AGPL-3.0-or-later

//! Sink adapters. A sink is an enum (design rules 1 and 10), dispatched once per batch, never
//! per event.

use super::otlp::batch_to_request;
use object_store::ObjectStoreExt as _;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use serde_json::{json, Map, Value as Json};
use std::path::Path;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tributary_kernel::Failure;
use tributary_proto::config::v1::{otlp_grpc_sink, sink, Sink as SinkConfig};
use tributary_proto::event::v1::{value::Kind, Event, EventBatch, Value};

/// Why a batch could not be delivered.
#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    /// Writing the file failed.
    #[error("file sink: {0}")]
    File(#[from] std::io::Error),
    /// The OTLP receiver could not be reached or refused the batch.
    #[error("otlp sink: {code:?}: {message}")]
    Otlp {
        /// gRPC status code.
        code: tonic::Code,
        /// Receiver's message.
        message: String,
    },
    /// The object store refused or could not be reached.
    #[error("object store sink: {0}")]
    ObjectStore(#[from] object_store::Error),
    /// The batch could not be encoded (a bug, never fixed by retrying).
    #[error("object store sink: {0}")]
    Encode(#[from] super::parquet::EncodeError),
    /// The HTTP destination refused the request or could not be reached.
    #[error("http sink: {message}")]
    Http {
        /// The response status, `None` when no response arrived.
        status: Option<u16>,
        /// What happened.
        message: String,
    },
    /// Anything else, with an explicit retry class (embedders and tests).
    #[error("{message}")]
    Other {
        /// What happened.
        message: String,
        /// Whether retrying can help.
        failure: Failure,
    },
}

impl SinkError {
    /// Whether retrying this failure can help.
    pub fn failure(&self) -> Failure {
        match self {
            SinkError::File(_) => Failure::Transient,
            SinkError::Other { failure, .. } => *failure,
            SinkError::Encode(_) => Failure::Permanent,
            // No response, a timeout, throttling and server errors can pass; other 4xx cannot.
            SinkError::Http { status, .. } => match status {
                None | Some(408 | 429 | 500..=599) => Failure::Transient,
                Some(_) => Failure::Permanent,
            },
            // `object_store::Error` is non_exhaustive: an error kind added later is treated as
            // transient (retried, then dead-lettered) until it is classified here.
            #[allow(clippy::wildcard_enum_match_arm)]
            SinkError::ObjectStore(e) => match e {
                object_store::Error::NotFound { .. }
                | object_store::Error::InvalidPath { .. }
                | object_store::Error::NotSupported { .. }
                | object_store::Error::NotImplemented { .. }
                | object_store::Error::PermissionDenied { .. }
                | object_store::Error::Unauthenticated { .. }
                | object_store::Error::UnknownConfigurationKey { .. } => Failure::Permanent,
                _ => Failure::Transient,
            },
            SinkError::Otlp { code, .. } => match code {
                tonic::Code::Cancelled
                | tonic::Code::Unknown
                | tonic::Code::DeadlineExceeded
                | tonic::Code::ResourceExhausted
                | tonic::Code::Aborted
                | tonic::Code::Internal
                | tonic::Code::Unavailable => Failure::Transient,
                tonic::Code::Ok
                | tonic::Code::InvalidArgument
                | tonic::Code::NotFound
                | tonic::Code::AlreadyExists
                | tonic::Code::PermissionDenied
                | tonic::Code::FailedPrecondition
                | tonic::Code::OutOfRange
                | tonic::Code::Unimplemented
                | tonic::Code::DataLoss
                | tonic::Code::Unauthenticated => Failure::Permanent,
            },
        }
    }
}

/// Why a sink could not be built from config.
#[derive(Debug, thiserror::Error)]
pub enum SinkBuildError {
    /// The sink has no connector (config validation normally rules this out).
    #[error("sink '{0}' has no connector")]
    NoConnector(String),
    /// The output file could not be opened.
    #[error("sink '{id}': {source}")]
    Open {
        /// The sink id.
        id: String,
        /// The I/O error.
        source: std::io::Error,
    },
    /// The object store URL or options are not usable.
    #[error("sink '{id}': {reason}")]
    ObjectStore {
        /// The sink id.
        id: String,
        /// Why.
        reason: String,
    },
    /// The sink needs the running node (an actor sink); the runtime builds it, not [`Sink::build`].
    #[error("sink '{0}' is an actor sink and can only be built by a running node")]
    NeedsNode(String),
    /// The HTTP sink's url, headers or labels are not usable.
    #[error("sink '{id}': {reason}")]
    Http {
        /// The sink id.
        id: String,
        /// Why.
        reason: String,
    },
    /// The OTLP endpoint is not a valid URI.
    #[error("sink '{id}': invalid endpoint: {reason}")]
    Endpoint {
        /// The sink id.
        id: String,
        /// Why.
        reason: String,
    },
}

/// How long a connection attempt to a syslog receiver may take.
const SYSLOG_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The syslog destination: one lazily opened socket, dropped on any failure so the next attempt
/// reconnects (the queue's retry resends the whole batch).
pub struct SyslogDestination {
    endpoint: String,
    udp: bool,
    facility: u32,
    app_name: String,
    conn: Option<SyslogConn>,
}

enum SyslogConn {
    Tcp(tokio::net::TcpStream),
    Udp(tokio::net::UdpSocket),
}

impl SyslogDestination {
    fn new(c: &tributary_proto::config::v1::SyslogSink) -> Self {
        use tributary_proto::config::v1::syslog_sink::Transport;
        Self {
            endpoint: c.endpoint.clone(),
            udp: c.transport == Transport::TransportUdp as i32,
            facility: if c.facility == 0 { 1 } else { c.facility },
            app_name: if c.app_name.is_empty() {
                "tributary".to_owned()
            } else {
                c.app_name.clone()
            },
            conn: None,
        }
    }

    async fn connect(&self) -> std::io::Result<SyslogConn> {
        let attempt = async {
            if self.udp {
                let addr = tokio::net::lookup_host(&self.endpoint)
                    .await?
                    .next()
                    .ok_or_else(|| std::io::Error::other("endpoint resolves to no address"))?;
                let bind = if addr.is_ipv4() {
                    "0.0.0.0:0"
                } else {
                    "[::]:0"
                };
                let socket = tokio::net::UdpSocket::bind(bind).await?;
                socket.connect(addr).await?;
                Ok(SyslogConn::Udp(socket))
            } else {
                tokio::net::TcpStream::connect(&self.endpoint)
                    .await
                    .map(SyslogConn::Tcp)
            }
        };
        tokio::time::timeout(SYSLOG_CONNECT_TIMEOUT, attempt)
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timed out"))?
    }

    async fn send(&mut self, batch: &EventBatch) -> Result<(), SinkError> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(0));
        let messages: Vec<String> = batch
            .events
            .iter()
            .map(|e| super::syslog_encode::message(e, self.facility, &self.app_name, now))
            .collect();
        let conn = match self.conn.take() {
            Some(c) => c,
            None => self.connect().await?,
        };
        let conn = match conn {
            SyslogConn::Tcp(mut stream) => {
                let mut buf = Vec::new();
                for m in &messages {
                    buf.extend(super::syslog_encode::octet_counted(m));
                }
                stream.write_all(&buf).await?;
                SyslogConn::Tcp(stream)
            }
            SyslogConn::Udp(socket) => {
                for m in &messages {
                    socket.send(m.as_bytes()).await?;
                }
                SyslogConn::Udp(socket)
            }
        };
        // Kept only after the whole batch went out; an error above drops the socket.
        self.conn = Some(conn);
        Ok(())
    }
}

/// A destination supplied by the embedding application (or a test) instead of built from config.
#[async_trait::async_trait]
pub trait BatchWriter: Send + Sync + 'static {
    /// Delivers one batch.
    async fn write(&mut self, batch: &EventBatch) -> Result<(), SinkError>;
}

/// A configured destination.
pub enum Sink {
    /// Supplied by the embedder; replaces the configured connector of the same sink id.
    External(Box<dyn BatchWriter>),
    /// Newline-delimited JSON file.
    File(tokio::io::BufWriter<tokio::fs::File>),
    /// Parquet objects in an object store (S3, GCS, Azure, local).
    ObjectStore {
        /// The store.
        store: Arc<dyn object_store::ObjectStore>,
        /// Prefix every object name starts with.
        prefix: object_store::path::Path,
    },
    /// An HTTP endpoint with one body format.
    Http(Box<HttpDestination>),
    /// A syslog receiver over TCP or UDP.
    Syslog(Box<SyslogDestination>),
    /// OTLP/gRPC receiver; connects on first use so a receiver that starts later is fine.
    Otlp(LogsServiceClient<tonic::transport::Channel>),
}

impl Sink {
    /// Builds a sink from its config.
    pub async fn build(cfg: &SinkConfig) -> Result<Self, SinkBuildError> {
        match cfg.kind.as_ref() {
            None => Err(SinkBuildError::NoConnector(cfg.id.clone())),
            Some(sink::Kind::File(f)) => {
                let file = tokio::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(Path::new(&f.path))
                    .await
                    .map_err(|source| SinkBuildError::Open {
                        id: cfg.id.clone(),
                        source,
                    })?;
                Ok(Sink::File(tokio::io::BufWriter::new(file)))
            }
            Some(sink::Kind::ObjectStore(o)) => {
                let bad = |reason: String| SinkBuildError::ObjectStore {
                    id: cfg.id.clone(),
                    reason,
                };
                let url = url::Url::parse(&o.url).map_err(|e| bad(format!("invalid url: {e}")))?;
                let (store, prefix) = object_store::parse_url_opts(&url, o.options.iter())
                    .map_err(|e| bad(e.to_string()))?;
                Ok(Sink::ObjectStore {
                    store: Arc::from(store),
                    prefix,
                })
            }
            Some(sink::Kind::Http(h)) => HttpDestination::build(h)
                .map(|d| Sink::Http(Box::new(d)))
                .map_err(|reason| SinkBuildError::Http {
                    id: cfg.id.clone(),
                    reason,
                }),
            Some(sink::Kind::Syslog(c)) => Ok(Sink::Syslog(Box::new(SyslogDestination::new(c)))),
            Some(sink::Kind::Actor(_)) => Err(SinkBuildError::NeedsNode(cfg.id.clone())),
            Some(sink::Kind::OtlpGrpc(o)) => {
                let endpoint = tonic::transport::Endpoint::from_shared(o.endpoint.clone())
                    .map_err(|e| SinkBuildError::Endpoint {
                        id: cfg.id.clone(),
                        reason: e.to_string(),
                    })?
                    .connect_timeout(std::time::Duration::from_secs(10))
                    .timeout(std::time::Duration::from_secs(30));
                let mut client = LogsServiceClient::new(endpoint.connect_lazy());
                match otlp_grpc_sink::Compression::try_from(o.compression).unwrap_or_default() {
                    otlp_grpc_sink::Compression::CompressionGzip => {
                        client = client.send_compressed(tonic::codec::CompressionEncoding::Gzip);
                    }
                    otlp_grpc_sink::Compression::CompressionZstd => {
                        client = client.send_compressed(tonic::codec::CompressionEncoding::Zstd);
                    }
                    otlp_grpc_sink::Compression::CompressionUnspecified
                    | otlp_grpc_sink::Compression::CompressionNone => {}
                }
                Ok(Sink::Otlp(client))
            }
        }
    }

    /// Delivers one batch.
    pub async fn write(&mut self, batch: &EventBatch) -> Result<(), SinkError> {
        // A log-only destination refuses a batch with metric events loudly (permanent failure,
        // so it is dead-lettered with this reason) instead of writing them as empty logs. Route
        // metrics away with an output filter: `.metric == null` for logs.
        if matches!(
            self,
            Sink::Otlp(_) | Sink::ObjectStore { .. } | Sink::Syslog(_)
        ) && batch.events.iter().any(|e| e.metric.is_some())
        {
            return Err(SinkError::Other {
                message: "this sink carries log events only; the batch has metric events (route them elsewhere with an output filter)".to_owned(),
                failure: Failure::Permanent,
            });
        }
        match self {
            Sink::External(w) => w.write(batch).await,
            Sink::File(w) => {
                let mut buf = Vec::with_capacity(batch.events.len() * 256);
                for e in &batch.events {
                    serde_json::to_writer(&mut buf, &event_json(batch, e))
                        .map_err(std::io::Error::from)?;
                    buf.push(b'\n');
                }
                w.write_all(&buf).await?;
                w.flush().await?;
                Ok(())
            }
            Sink::ObjectStore { store, prefix } => {
                let bytes = super::parquet::encode(batch)?;
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0));
                // The name comes from the batch id: a redelivered batch overwrites itself.
                let name = object_store::path::Path::from(format!(
                    "{}/{}.parquet",
                    super::parquet::partition(now),
                    batch.id
                ));
                let path = prefix
                    .parts()
                    .chain(name.parts())
                    .collect::<object_store::path::Path>();
                store
                    .put(&path, object_store::PutPayload::from(bytes))
                    .await?;
                Ok(())
            }
            Sink::Http(d) => d.post(batch).await,
            Sink::Syslog(d) => d.send(batch).await,
            Sink::Otlp(c) => c
                .export(batch_to_request(batch))
                .await
                .map(|_| ())
                .map_err(|s| SinkError::Otlp {
                    code: s.code(),
                    message: s.message().to_owned(),
                }),
        }
    }
}

/// An HTTP sink: the client, the fixed request headers and the format.
pub struct HttpDestination {
    client: reqwest::Client,
    url: reqwest::Url,
    format: tributary_proto::config::v1::http_sink::Format,
    headers: reqwest::header::HeaderMap,
    gzip: bool,
    index: String,
    labels: std::collections::HashMap<String, String>,
}

impl HttpDestination {
    fn build(h: &tributary_proto::config::v1::HttpSink) -> Result<Self, String> {
        use tributary_proto::config::v1::http_sink::{Compression, Format};
        let url = reqwest::Url::parse(&h.url).map_err(|e| format!("url {}: {e}", h.url))?;
        if url.scheme() != "http" && url.scheme() != "https" {
            return Err(format!("url {}: only http and https are supported", h.url));
        }
        let format = Format::try_from(h.format).unwrap_or(Format::FormatUnspecified);
        if format == Format::FormatUnspecified {
            return Err("no format".to_owned());
        }
        if format == Format::FormatElasticBulk && h.index.is_empty() {
            return Err("the elastic_bulk format needs `index`".to_owned());
        }
        for name in h.labels.keys() {
            if super::http_encode::prometheus_name(name, false) != *name {
                return Err(format!(
                    "label name {name:?} is not a valid Loki label name"
                ));
            }
        }
        let mut headers = reqwest::header::HeaderMap::new();
        for (k, v) in &h.headers {
            let name = reqwest::header::HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| format!("header {k:?}: {e}"))?;
            let mut value = reqwest::header::HeaderValue::from_str(v)
                .map_err(|_| format!("header {k:?}: value is not valid"))?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        let timeout = h
            .timeout
            .as_ref()
            .map_or(std::time::Duration::from_secs(10), |d| {
                std::time::Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)
            });
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(timeout)
                .build()
                .map_err(|e| e.to_string())?,
            url,
            format,
            headers,
            gzip: h.compression == Compression::CompressionGzip as i32,
            index: h.index.clone(),
            labels: h.labels.clone(),
        })
    }

    async fn post(&self, batch: &EventBatch) -> Result<(), SinkError> {
        use tributary_proto::config::v1::http_sink::Format;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
        let encoded = super::http_encode::encode(
            self.format,
            batch,
            &super::http_encode::Options {
                index: &self.index,
                labels: &self.labels,
                now_nanos: now,
            },
        )
        .map_err(|message| SinkError::Other {
            message,
            failure: Failure::Permanent,
        })?;
        let (body, encoding) = match (encoded.encoding, self.gzip) {
            (Some(e), _) => (encoded.body, Some(e)),
            (None, true) => {
                use std::io::Write as _;
                let mut z = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                z.write_all(&encoded.body)?;
                (z.finish()?, Some("gzip"))
            }
            (None, false) => (encoded.body, None),
        };
        let mut request = self
            .client
            .post(self.url.clone())
            .headers(self.headers.clone())
            .header(reqwest::header::CONTENT_TYPE, encoded.content_type)
            .body(body);
        for (k, v) in encoded.headers {
            request = request.header(*k, *v);
        }
        if let Some(e) = encoding {
            request = request.header(reqwest::header::CONTENT_ENCODING, e);
        }
        let response = request.send().await.map_err(|e| SinkError::Http {
            status: None,
            message: e.without_url().to_string(),
        })?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(SinkError::Http {
                status: Some(status.as_u16()),
                message: format!("{status}: {}", text.chars().take(200).collect::<String>()),
            });
        }
        if self.format == Format::FormatElasticBulk {
            // `_bulk` answers 200 even when single documents failed.
            let text = response.text().await.unwrap_or_default();
            if serde_json::from_str::<Json>(&text).is_ok_and(|v| v["errors"] == json!(true)) {
                return Err(SinkError::Other {
                    message: "the bulk response reports item errors".to_owned(),
                    failure: Failure::Transient,
                });
            }
        }
        Ok(())
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub(crate) fn value_json(v: &Value) -> Json {
    match v.kind.as_ref() {
        None => Json::Null,
        Some(Kind::StringValue(s)) => json!(s),
        Some(Kind::IntValue(i)) => json!(i),
        Some(Kind::DoubleValue(d)) => json!(d),
        Some(Kind::BoolValue(b)) => json!(b),
        Some(Kind::BytesValue(b)) => json!(hex(b)),
        Some(Kind::ArrayValue(a)) => Json::Array(a.values.iter().map(value_json).collect()),
        Some(Kind::MapValue(m)) => map_json(&m.fields),
    }
}

pub(crate) fn map_json(m: &std::collections::HashMap<String, Value>) -> Json {
    let mut keys: Vec<_> = m.keys().collect();
    keys.sort();
    Json::Object(
        keys.into_iter()
            .map(|k| (k.clone(), value_json(&m[k])))
            .collect::<Map<_, _>>(),
    )
}

/// The NDJSON form of one event (also the golden-test format).
pub fn event_json(batch: &EventBatch, e: &Event) -> Json {
    let mut line = json!({
        "time_unix_nano": e.time_unix_nano,
        "severity_number": e.severity_number,
        "severity_text": e.severity_text,
        "body": e.body.as_ref().map(value_json).unwrap_or(Json::Null),
        "attributes": map_json(&e.attributes),
        "resource": map_json(&batch.resource),
        "trace_id": hex(&e.trace_id),
        "span_id": hex(&e.span_id),
        "source": batch.source,
    });
    if let (Some(m), Json::Object(o)) = (e.metric.as_ref(), &mut line) {
        o.insert(
            "metric".to_owned(),
            json!({
                "name": m.name,
                "unit": m.unit,
                "kind": match tributary_proto::event::v1::metric::Kind::try_from(m.kind) {
                    Ok(tributary_proto::event::v1::metric::Kind::KindCounter) => "counter",
                    Ok(tributary_proto::event::v1::metric::Kind::KindGauge
                        | tributary_proto::event::v1::metric::Kind::KindUnspecified) | Err(_) => "gauge",
                },
                "value": m.value,
            }),
        );
    }
    line
}

#[cfg(test)]
mod metric_tests {
    use super::*;
    use tributary_proto::event::v1::{metric::Kind as MKind, Metric};

    #[tokio::test]
    async fn a_log_only_sink_refuses_metric_events_permanently() {
        let endpoint = tonic::transport::Endpoint::from_static("http://127.0.0.1:1");
        let mut sink = Sink::Otlp(LogsServiceClient::new(endpoint.connect_lazy()));
        let batch = EventBatch {
            events: vec![Event {
                metric: Some(Metric {
                    name: "m".into(),
                    unit: String::new(),
                    kind: MKind::KindGauge as i32,
                    value: 1.0,
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let e = sink.write(&batch).await.unwrap_err();
        assert_eq!(e.failure(), Failure::Permanent);
        assert!(e.to_string().contains("metric events"));
    }

    #[test]
    fn the_ndjson_form_of_a_metric_event_carries_the_metric() {
        let batch = EventBatch {
            source: "s".into(),
            ..Default::default()
        };
        let e = Event {
            metric: Some(Metric {
                name: "up".into(),
                unit: "1".into(),
                kind: MKind::KindCounter as i32,
                value: 3.5,
            }),
            ..Default::default()
        };
        let j = event_json(&batch, &e);
        assert_eq!(
            j["metric"],
            json!({"name": "up", "unit": "1", "kind": "counter", "value": 3.5})
        );
        assert!(event_json(&batch, &Event::default())
            .get("metric")
            .is_none());
    }
}
