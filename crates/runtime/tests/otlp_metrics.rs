// SPDX-License-Identifier: AGPL-3.0-or-later

//! Self-metrics pushed over OTLP agree with the Prometheus scrape. Own test binary: the metrics
//! recorder is process-wide and this test installs it with OTLP export enabled.

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::{
    MetricsService, MetricsServiceServer,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use std::time::Duration;
use tokio::sync::mpsc;
use tributary_runtime::{install_metrics_with, OtlpExport, Runtime, StartOptions};

struct Collector(mpsc::UnboundedSender<ExportMetricsServiceRequest>);

#[tonic::async_trait]
impl MetricsService for Collector {
    async fn export(
        &self,
        request: tonic::Request<ExportMetricsServiceRequest>,
    ) -> Result<tonic::Response<ExportMetricsServiceResponse>, tonic::Status> {
        self.0
            .send(request.into_inner())
            .map_err(|_| tonic::Status::unavailable("collector stopped"))?;
        Ok(tonic::Response::new(ExportMetricsServiceResponse::default()))
    }
}

fn logs(count: usize) -> ExportLogsServiceRequest {
    let log_records = (0..count)
        .map(|i| LogRecord {
            time_unix_nano: 1_000 + i as u64,
            severity_number: 9,
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue(format!("m{i}"))),
            }),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: None,
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

/// Sum of the data points of `name` whose `stage` attribute is `stage`, across one export.
fn sum_for(req: &ExportMetricsServiceRequest, name: &str, stage: &str) -> Option<i64> {
    let mut found = None;
    for m in req
        .resource_metrics
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
        .filter(|m| m.name == name)
    {
        let Some(Data::Sum(sum)) = &m.data else {
            continue;
        };
        for p in &sum.data_points {
            let on_stage = p.attributes.iter().any(|a| {
                a.key == "stage"
                    && matches!(
                        a.value.as_ref().and_then(|v| v.value.as_ref()),
                        Some(any_value::Value::StringValue(s)) if s == stage
                    )
            });
            if on_stage {
                use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value;
                let v = match p.value {
                    Some(Value::AsInt(i)) => i,
                    Some(Value::AsDouble(d)) => d as i64,
                    None => continue,
                };
                found = Some(found.unwrap_or(0) + v);
            }
        }
    }
    found
}

#[tokio::test]
async fn otlp_push_matches_the_prometheus_scrape() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(Collector(tx)))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );

    let metrics = install_metrics_with(Some(&OtlpExport {
        endpoint,
        interval: Duration::from_millis(100),
    }))
    .expect("exporter builds");

    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.ndjson");
    let cfg = tributary_config::load_yaml(&format!(
        r#"
capabilities: [CAPABILITY_DATA]
sources: [{{id: in_o, otlpGrpc: {{listen: "127.0.0.1:0"}}}}]
sinks: [{{id: out_o, file: {{path: "{}"}}}}]
pipelines: [{{id: main_o, outputs: [{{sink: out_o}}]}}]
routes: [{{source: in_o, pipeline: main_o}}]
"#,
        out.display()
    ))
    .unwrap();
    let node = Runtime::start(cfg, StartOptions::new("otlp-metrics", metrics.clone()))
        .await
        .unwrap();
    let mut c = LogsServiceClient::connect(format!("http://{}", node.source_addr("in_o").unwrap()))
        .await
        .unwrap();
    c.export(logs(50)).await.unwrap();
    node.shutdown(Duration::from_secs(10)).await.unwrap();

    // Cumulative sums: wait for an export that has caught up with the 50 events.
    let pushed = tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(req) = rx.recv().await {
            if sum_for(&req, "tributary_events_sent_total", "sink:out_o") == Some(50) {
                return req;
            }
        }
        panic!("collector closed before a matching export");
    })
    .await
    .expect("an export with the final count arrives");

    assert_eq!(
        sum_for(&pushed, "tributary_events_received_total", "source:in_o"),
        Some(50)
    );
    let scrape = metrics.render();
    assert!(
        scrape.lines().any(
            |l| l.starts_with("tributary_events_sent_total{stage=\"sink:out_o\"}")
                && l.ends_with(" 50")
        ),
        "{scrape}"
    );
    server.abort();
}
