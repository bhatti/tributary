// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Node-to-node data transfer as actor messages: an [`IngestActor`] accepts `EventBatch`es from
//! peers and an [`ActorWriter`] (a sink writer) sends them.
//!
//! # Architecture Context
//! Actors are the only IPC, locally and between nodes. The writer uses `ask`, not `tell`: the peer
//! acknowledges only after its router accepted the batch, so the sender's queue keeps the batch
//! (retry, circuit breaker, dead letters) until then. That is at-least-once delivery without a
//! second ack protocol. The ingest actor has a stable, node-level name (`ingest-<source id>`) so
//! senders keep working across the receiver's blue/green reloads: it forwards to the router, which
//! always holds the current generation.
//!
//! # Invariants
//! A reply payload of `busy` or `shutting_down` is transient (retry); `invalid` is permanent (a batch
//! the receiver cannot decode will never succeed). A peer that is down, unknown or slow is
//! transient.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use plexspaces_actor::{
    Actor, ActorContext, ActorId, ActorRef as RawActorRef, ActorRefError, BehaviorError,
    BehaviorType,
};
use plexspaces_proto::actor::v1::ActorVisibility;
use plexspaces_proto::common::v1::Message;
use plexspaces_sdk::RequestContext;
use prost::Message as _;
use tributary_kernel::Failure;
use tributary_proto::event::v1::EventBatch;

use super::sinks::{BatchWriter, SinkError};
use super::source::{BatchSink, Rejected};

/// Actor type name used in ids, so a sender can address an ingest actor from config alone.
const ACTOR_TYPE: &str = "Ingest";
/// Namespace the data-path actors live in.
const NAMESPACE: &str = "data";

const REQUEST: &str = "batch";
const ACK: &str = "ack";
const BUSY: &str = "busy";
const SHUTTING_DOWN: &str = "shutting_down";
const INVALID: &str = "invalid";

/// Name of the ingest actor for the actor source `source`.
pub(crate) fn ingest_name(source: &str) -> String {
    format!("ingest-{source}")
}

/// Accepts batches from peers and hands them to the router like any other source.
pub(crate) struct IngestActor {
    pub(crate) source: String,
    pub(crate) sink: Arc<dyn BatchSink>,
}

impl plexspaces_sdk::DeclaredFacets for IngestActor {
    fn declared_facets() -> &'static [&'static str] {
        &[]
    }
}

#[async_trait]
impl Actor for IngestActor {
    async fn handle_message(
        &mut self,
        ctx: &ActorContext,
        msg: Message,
    ) -> Result<(), BehaviorError> {
        let outcome = match EventBatch::decode(msg.payload.as_slice()) {
            Err(_) => INVALID,
            Ok(batch) => match self.sink.accept(&self.source, batch).await {
                Ok(()) => ACK,
                Err(Rejected::Busy) => BUSY,
                Err(Rejected::ShuttingDown) => SHUTTING_DOWN,
            },
        };
        // A message without a sender is a fire-and-forget `tell`: nothing to answer.
        if msg.sender_id.is_empty() {
            return Ok(());
        }
        let reply = Message {
            id: ulid::Ulid::new().to_string(),
            // The framework rewrites a reply's type, so the outcome travels in the payload.
            payload: outcome.as_bytes().to_vec(),
            ..Default::default()
        };
        let correlation = (!msg.correlation_id.is_empty()).then_some(msg.correlation_id.as_str());
        ctx.send_reply(correlation, &msg.sender_id, ctx.actor_id().clone(), reply)
            .await
            .map_err(|e| BehaviorError::ProcessingError(format!("reply failed: {e}")))
    }

    fn behavior_type(&self) -> BehaviorType {
        BehaviorType::Custom(ACTOR_TYPE.to_owned())
    }
}

/// Sends batches to an [`IngestActor`] on a peer and waits for its acknowledgement.
pub(crate) struct ActorWriter {
    target: RawActorRef,
    ctx: RequestContext,
    ack_timeout: Duration,
}

impl ActorWriter {
    /// `registry` is the local node's actor registry; it routes over the peer's gRPC connection.
    pub(crate) fn new(
        registry: Arc<plexspaces_actor::ActorRegistry>,
        ctx: RequestContext,
        peer: &str,
        source: &str,
        ack_timeout: Duration,
    ) -> Result<Self, SinkError> {
        let canonical = format!("{}//{ACTOR_TYPE}::{NAMESPACE}@{peer}", ingest_name(source));
        let id = ActorId::from_canonical(&canonical).map_err(|e| SinkError::Other {
            message: format!("peer actor id '{canonical}': {e}"),
            failure: Failure::Permanent,
        })?;
        let target = RawActorRef::remote(
            id,
            plexspaces_actor::RequestContextExt::tenant_id(&ctx).to_owned(),
            NAMESPACE,
            peer,
            registry,
            ActorVisibility::ActorVisibilityPublic,
        );
        Ok(Self {
            target,
            ctx,
            ack_timeout,
        })
    }
}

fn transient(message: impl Into<String>) -> SinkError {
    SinkError::Other {
        message: message.into(),
        failure: Failure::Transient,
    }
}

#[async_trait]
impl BatchWriter for ActorWriter {
    async fn write(&mut self, batch: &EventBatch) -> Result<(), SinkError> {
        let request = Message {
            id: ulid::Ulid::new().to_string(),
            message_type: REQUEST.to_owned(),
            payload: batch.encode_to_vec(),
            ..Default::default()
        };
        match self.target.ask(&self.ctx, request, self.ack_timeout).await {
            Ok(reply) => match String::from_utf8_lossy(&reply.payload).as_ref() {
                ACK => Ok(()),
                BUSY => Err(transient("peer is busy")),
                SHUTTING_DOWN => Err(transient("peer is shutting down")),
                INVALID => Err(SinkError::Other {
                    message: "peer could not decode the batch".to_owned(),
                    failure: Failure::Permanent,
                }),
                other => Err(transient(format!("unexpected reply '{other}'"))),
            },
            // A peer that is down, unknown yet or slow may come back; so may a late actor start.
            Err(
                e @ (ActorRefError::Timeout
                | ActorRefError::SendFailed(_)
                | ActorRefError::ActorNotFound(_)
                | ActorRefError::ActorTerminated),
            ) => Err(transient(format!("peer actor unreachable: {e}"))),
            Err(e) => Err(transient(format!("peer actor error: {e}"))),
        }
    }
}
