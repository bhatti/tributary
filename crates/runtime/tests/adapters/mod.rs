// SPDX-License-Identifier: AGPL-3.0-or-later

//! Raw-socket clients for the connector tests: the test side of a source's wire protocol.

use std::net::SocketAddr;

/// Opens a TCP connection to a source, like a log shipper would.
pub async fn tcp_client(addr: SocketAddr) -> std::io::Result<tokio::net::TcpStream> {
    tokio::net::TcpStream::connect(addr).await
}
