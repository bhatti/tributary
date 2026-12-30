// SPDX-License-Identifier: AGPL-3.0-or-later

//! OTLP/gRPC logs source. Converts each export request to batches and hands them to the
//! router. If the pipeline is full for too long the client gets `RESOURCE_EXHAUSTED`, which is
//! the feedback standard OTLP clients retry on; nothing is dropped silently.

use super::otlp::request_to_batches;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsService;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tonic::{Request, Response, Status};
use tributary_proto::event::v1::EventBatch;

/// Where a source sends batches. Implemented by the router.
#[async_trait::async_trait]
pub trait BatchSink: Send + Sync + 'static {
    /// Accepts a batch or says why not.
    async fn accept(&self, source: &str, batch: EventBatch) -> Result<(), Rejected>;

    /// Resolves when every event `source` has had accepted is final: written, durable in a sink
    /// queue, or dropped (and counted). A source that can replay its input gates its checkpoint
    /// on this, so a crash re-reads at most what was not final.
    async fn settled(&self, source: &str);
}

/// Why a batch was not accepted; mapped to a gRPC status for the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejected {
    /// Queues are full; the client should retry later.
    Busy,
    /// The node is shutting down.
    ShuttingDown,
}

/// The gRPC service for one configured source.
pub struct OtlpLogs<R> {
    source: String,
    router: Arc<R>,
    sequence: AtomicU64,
}

impl<R: BatchSink> OtlpLogs<R> {
    /// Creates the service for source id `source`.
    pub fn new(source: String, router: Arc<R>) -> Self {
        Self {
            source,
            router,
            sequence: AtomicU64::new(0),
        }
    }
}

#[tonic::async_trait]
impl<R: BatchSink> LogsService for OtlpLogs<R> {
    /// A request with several resources is accepted batch by batch. If one is refused the whole
    /// request fails and the client retries it, so delivery is at-least-once (never lost).
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        let mut first_error = None;
        for mut batch in request_to_batches(request.into_inner(), &self.source) {
            batch.sequence = self.sequence.fetch_add(1, Ordering::SeqCst);
            if let Err(why) = self.router.accept(&self.source, batch).await {
                first_error.get_or_insert(why);
            }
        }
        match first_error {
            None => Ok(Response::new(ExportLogsServiceResponse {
                partial_success: None,
            })),
            Some(Rejected::Busy) => {
                Err(Status::resource_exhausted("pipeline is full, retry later"))
            }
            Some(Rejected::ShuttingDown) => Err(Status::unavailable("node is shutting down")),
        }
    }
}
