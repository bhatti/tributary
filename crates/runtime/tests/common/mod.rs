// SPDX-License-Identifier: AGPL-3.0-or-later

//! Shared helpers of the end-to-end tests: an OTLP request builder and client, a one-node config,
//! file readers and a metrics lookup.

#![allow(dead_code)]

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use std::time::Duration;
use tributary_runtime::MetricsHandle;

pub fn kv(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: k.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(v.into())),
        }),
        key_strindex: 0,
    }
}

pub fn request(count: usize, svc: &str) -> ExportLogsServiceRequest {
    let log_records = (0..count)
        .map(|i| LogRecord {
            time_unix_nano: 1_000 + i as u64,
            // 5 = DEBUG, 9 = INFO, 17 = ERROR, cycling
            severity_number: [5, 9, 17][i % 3],
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue(format!("message {i}"))),
            }),
            attributes: vec![kv("svc", "api")],
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![kv("service.name", svc)],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

pub async fn client(addr: std::net::SocketAddr) -> LogsServiceClient<tonic::transport::Channel> {
    LogsServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("connect")
}

pub fn config(id: &str, out_path: &str) -> String {
    format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_{id}, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_{id}, file: {{path: "{out_path}"}}}}]
pipelines:
  - id: main_{id}
    outputs: [{{sink: out_{id}}}]
    transforms:
      - vrl: {{source: '.attributes.env = "prod"'}}
      - vrl: {{source: '.attributes.service = del(.attributes.svc)'}}
routes: [{{source: in_{id}, pipeline: main_{id}, filter: '.severity_number >= 9'}}]
telemetry: {{metricsListen: "127.0.0.1:0"}}
"#
    )
}

pub fn lines(path: &std::path::Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json line"))
        .collect()
}

pub fn metric(metrics: &MetricsHandle, name: &str, wants: &[&str]) -> u64 {
    metrics
        .render()
        .lines()
        .find(|l| l.starts_with(name) && wants.iter().all(|w| l.contains(w)))
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse::<f64>().ok())
        .map(|v| v as u64)
        .unwrap_or(0)
}

/// A TCP port that was free a moment ago.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Fails the first `fail_first` calls with the given class, then succeeds.
pub struct Flaky {
    pub fail_first: u64,
    pub failure: tributary_kernel::Failure,
    pub calls: std::sync::Arc<std::sync::atomic::AtomicU64>,
    pub delivered: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

#[async_trait::async_trait]
impl tributary_runtime::BatchWriter for Flaky {
    async fn write(
        &mut self,
        batch: &tributary_proto::event::v1::EventBatch,
    ) -> Result<(), tributary_runtime::SinkError> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.calls.fetch_add(1, SeqCst) < self.fail_first {
            return Err(tributary_runtime::SinkError::Other {
                message: "receiver unavailable".into(),
                failure: self.failure,
            });
        }
        self.delivered.fetch_add(batch.events.len() as u64, SeqCst);
        Ok(())
    }
}

/// Waits (bounded, no sleeping) until `path` holds at least `n` lines.
pub async fn wait_for_lines(path: &std::path::Path, n: usize) -> Vec<String> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let lines: Vec<String> = std::fs::read_to_string(path)
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect();
            if lines.len() >= n {
                return lines;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("fewer than {n} lines arrived in {}", path.display()))
}
