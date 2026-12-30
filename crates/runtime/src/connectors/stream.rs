// SPDX-License-Identifier: AGPL-3.0-or-later

//! The TCP and UDP sources: raw bytes cut into events by an event breaker.
//!
//! TCP connections are read with backpressure: when the pipeline is full the connection is not
//! read, so the sender's TCP window fills. Open connections are bounded. A connection keeps the
//! bytes of its open record (bounded by the breaker's window); the record is delivered when it
//! ends, when the connection has been idle for the breaker's flush time, or when the connection
//! closes. UDP has no way to push back, so a datagram refused by a full pipeline is counted as
//! dropped (`overflow`); each datagram is cut on its own.

use super::out::{event_of, now_nanos, Out, RETRY_DELAY};
use crate::adapters::source::{BatchSink, Rejected};
use crate::telemetry::{events_dropped, events_in, source_connection};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tributary_kernel::DropReason;
use tributary_pipeline::Breaker;
use tributary_proto::event::v1::{value::Kind, Event, Value};

/// Open TCP connections per source.
const MAX_CONNECTIONS: usize = 1024;
/// Events in one batch.
const MAX_BATCH: usize = 256;
/// Largest UDP datagram.
const MAX_DATAGRAM: usize = 64 << 10;

fn peer(addr: SocketAddr) -> HashMap<String, Value> {
    HashMap::from([(
        "network.peer.address".to_owned(),
        Value {
            kind: Some(Kind::StringValue(addr.ip().to_string())),
        },
    )])
}

/// Serves `listener` until the task is dropped.
pub(crate) async fn serve_tcp(
    source: String,
    listener: TcpListener,
    sink: Arc<dyn BatchSink>,
    breaker: Breaker,
) {
    let out = Arc::new(Out::new(source, sink));
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    // Dropping the set (when this task ends) aborts every connection task.
    let mut connections = JoinSet::new();
    loop {
        let (stream, from) = match listener.accept().await {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!(source = %out.source, error = %e, "tcp accept failed");
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            source_connection(&out.source, false);
            continue;
        };
        source_connection(&out.source, true);
        let (out, breaker) = (out.clone(), breaker.clone());
        connections.spawn(async move {
            connection(stream, from, &out, &breaker).await;
            drop(permit);
        });
        while connections.try_join_next().is_some() {}
    }
}

async fn connection(
    mut stream: tokio::net::TcpStream,
    from: SocketAddr,
    out: &Out,
    breaker: &Breaker,
) {
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = vec![0u8; 16 * 1024];
    let attributes = peer(from);
    loop {
        // An open record waits for the rest only for the flush time.
        let read = if breaker.holds_records_open() && !pending.is_empty() {
            tokio::time::timeout(breaker.flush_after(), stream.read(&mut chunk)).await
        } else {
            Ok(stream.read(&mut chunk).await)
        };
        let (n, flush, closed) = match read {
            Ok(Ok(0) | Err(_)) => (0, true, true),
            Ok(Ok(n)) => (n, false, false),
            Err(_elapsed) => (0, true, false),
        };
        pending.extend_from_slice(&chunk[..n]);
        let taken = breaker.take(&pending, flush);
        pending.drain(..taken.consumed);
        let observed = now_nanos();
        let mut events: Vec<Event> = taken
            .records
            .into_iter()
            .map(|r| event_of(r, observed, attributes.clone()))
            .collect();
        while !events.is_empty() {
            let rest = events.split_off(events.len().min(MAX_BATCH));
            // Backpressure: do not read more until the pipeline takes this.
            if !out.deliver(std::mem::replace(&mut events, rest)).await {
                return;
            }
        }
        if closed {
            break;
        }
    }
}

/// Serves datagrams from `socket` until the task is dropped.
pub(crate) async fn serve_udp(
    source: String,
    socket: UdpSocket,
    sink: Arc<dyn BatchSink>,
    breaker: Breaker,
) {
    let out = Out::new(source, sink);
    let mut buf = vec![0u8; MAX_DATAGRAM];
    loop {
        let mut events = Vec::new();
        match socket.recv_from(&mut buf).await {
            Ok((n, from)) => push(&mut events, &breaker, &buf[..n], from),
            Err(e) => {
                tracing::warn!(source = %out.source, error = %e, "udp receive failed");
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        }
        // Take what is already waiting, so one batch carries a burst.
        while events.len() < MAX_BATCH {
            match socket.try_recv_from(&mut buf) {
                Ok((n, from)) => push(&mut events, &breaker, &buf[..n], from),
                Err(_) => break,
            }
        }
        if events.is_empty() {
            continue;
        }
        let count = events.len() as u64;
        match out.sink.accept(&out.source, out.batch(events)).await {
            Ok(()) => {}
            Err(Rejected::Busy | Rejected::ShuttingDown) => {
                // UDP cannot push back: count what was lost.
                events_in(&out.stage, count);
                events_dropped(&out.stage, DropReason::DropReasonOverflow, count);
            }
        }
    }
}

fn push(events: &mut Vec<Event>, breaker: &Breaker, datagram: &[u8], from: SocketAddr) {
    let observed = now_nanos();
    let attributes = peer(from);
    for r in breaker.take(datagram, true).records {
        events.push(event_of(r, observed, attributes.clone()));
    }
}
