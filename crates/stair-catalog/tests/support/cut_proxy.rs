// SPDX-License-Identifier: Apache-2.0
//! S5 commit cut: a TCP proxy for PostgreSQL that forwards traffic and, once
//! armed, closes both sockets right after forwarding a `COMMIT` query message.
//! The server still receives the `COMMIT`; the client never sees the reply.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const COMMIT_QUERY: &[u8] = b"COMMIT\0";

pub struct CutProxy {
    pub addr: SocketAddr,
    armed: Arc<AtomicBool>,
}

impl CutProxy {
    pub async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let addr = listener.local_addr().expect("proxy addr");
        let armed = Arc::new(AtomicBool::new(false));
        let gate = Arc::clone(&armed);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(pipe(client, upstream, Arc::clone(&gate)));
            }
        });
        Self { addr, armed }
    }

    /// Cut after the next forwarded `COMMIT`. Unarmed, the proxy only forwards,
    /// so connect and migrate commit normally.
    pub fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    /// Forward only again, so a rerun can commit.
    #[allow(dead_code, reason = "used by only some test binaries")]
    pub fn disarm(&self) {
        self.armed.store(false, Ordering::SeqCst);
    }
}

async fn pipe(mut client: TcpStream, upstream: SocketAddr, armed: Arc<AtomicBool>) {
    let Ok(mut server) = TcpStream::connect(upstream).await else {
        return;
    };
    let (mut client_read, mut client_write) = client.split();
    let (mut server_read, mut server_write) = server.split();
    let to_server = async {
        let mut buf = [0u8; 16 * 1024];
        loop {
            let n = client_read.read(&mut buf).await.unwrap_or(0);
            if n == 0 || server_write.write_all(&buf[..n]).await.is_err() {
                return;
            }
            let committing = buf[..n]
                .windows(COMMIT_QUERY.len())
                .any(|w| w == COMMIT_QUERY);
            if committing && armed.load(Ordering::SeqCst) {
                return;
            }
        }
    };
    let to_client = async {
        let mut buf = [0u8; 16 * 1024];
        loop {
            let n = server_read.read(&mut buf).await.unwrap_or(0);
            if n == 0 || client_write.write_all(&buf[..n]).await.is_err() {
                return;
            }
        }
    };
    // Either direction ending drops both halves, closing both sockets.
    tokio::select! { () = to_server => {}, () = to_client => {} }
}
