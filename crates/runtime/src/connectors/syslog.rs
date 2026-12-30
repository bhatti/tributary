// SPDX-License-Identifier: AGPL-3.0-or-later

//! The syslog source: one TCP listener or UDP socket. TCP connections are read with backpressure
//! (when the pipeline is full the connection is not read, so the sender's TCP window fills);
//! UDP has no way to push back, so a datagram refused by a full pipeline is counted as dropped
//! (`overflow`). Open connections are bounded.

use super::out::{now_nanos, Out, RETRY_DELAY};
use super::syslog_events::{event, frames};
use crate::adapters::source::{BatchSink, Rejected};
use crate::telemetry::{events_dropped, events_in, source_connection};
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tributary_kernel::DropReason;
use tributary_proto::event::v1::Event;

/// Open TCP connections per source.
const MAX_CONNECTIONS: usize = 1024;
/// Events in one batch (one UDP drain or one TCP read).
const MAX_BATCH: usize = 256;

/// Serves `socket` until the task is dropped.
pub(crate) async fn serve_tcp(
    source: String,
    listener: TcpListener,
    sink: Arc<dyn BatchSink>,
    max: usize,
) {
    let out = Arc::new(Out::new(source, sink));
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    // Dropping the set (when this task ends) aborts every connection task.
    let mut connections = JoinSet::new();
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!(source = %out.source, error = %e, "syslog accept failed");
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            source_connection(&out.source, false);
            continue;
        };
        source_connection(&out.source, true);
        let out = out.clone();
        connections.spawn(async move {
            connection(stream, &out, max).await;
            drop(permit);
        });
        while connections.try_join_next().is_some() {}
    }
}

async fn connection(mut stream: tokio::net::TcpStream, out: &Out, max: usize) {
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = vec![0u8; 16 * 1024];
    loop {
        let n = match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        pending.extend_from_slice(&chunk[..n]);
        let lines = match frames(&mut pending, max) {
            Ok(l) => l,
            Err(_) => {
                tracing::warn!(source = %out.source, "syslog message over the limit; closing the connection");
                events_in(&out.stage, 1);
                events_dropped(&out.stage, DropReason::DropReasonInvalid, 1);
                break;
            }
        };
        let observed = now_nanos();
        for group in lines.chunks(MAX_BATCH) {
            let events: Vec<Event> = group.iter().map(|l| event(l, observed)).collect();
            // Backpressure: do not read more until the pipeline takes this.
            loop {
                match out
                    .sink
                    .accept(&out.source, out.batch(events.clone()))
                    .await
                {
                    Ok(()) => break,
                    Err(Rejected::Busy) => tokio::time::sleep(RETRY_DELAY).await,
                    Err(Rejected::ShuttingDown) => return,
                }
            }
        }
    }
}

/// Serves datagrams from `socket` until the task is dropped.
pub(crate) async fn serve_udp(
    source: String,
    socket: UdpSocket,
    sink: Arc<dyn BatchSink>,
    max: usize,
) {
    let out = Out::new(source, sink);
    let mut buf = vec![0u8; max];
    loop {
        let mut events = Vec::new();
        let n = match socket.recv_from(&mut buf).await {
            Ok((n, _)) => n,
            Err(e) => {
                tracing::warn!(source = %out.source, error = %e, "syslog receive failed");
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        };
        let observed = now_nanos();
        push(&mut events, &buf[..n], observed);
        // Take what is already waiting, so one batch carries a burst.
        while events.len() < MAX_BATCH {
            match socket.try_recv_from(&mut buf) {
                Ok((n, _)) => push(&mut events, &buf[..n], observed),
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

fn push(events: &mut Vec<Event>, datagram: &[u8], observed: u64) {
    let text = String::from_utf8_lossy(datagram);
    let text = text.trim_end_matches(['\n', '\r']);
    if !text.trim().is_empty() {
        events.push(event(text, observed));
    }
}
