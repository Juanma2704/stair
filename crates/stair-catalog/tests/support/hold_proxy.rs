// SPDX-License-Identifier: Apache-2.0
//! A TCP proxy for PostgreSQL that can hold traffic in both directions: once
//! held, it forwards nothing and closes nothing (no reset, no FIN), as a peer
//! behind a dropped NAT entry or a paused VM looks to the other side.
//! Released, it forwards what it held and closes each side once the other
//! closes. It can also hold only the connections already open, so a client
//! that reconnects gets through. It binds loopback only.

use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use sqlx::postgres::PgConnectOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// What is held: every connection, and those numbered below `before`.
#[derive(Debug, Clone, Copy, Default)]
struct Held {
    all: bool,
    before: u64,
}

impl Held {
    fn holds(self, connection: u64) -> bool {
        self.all || connection < self.before
    }
}

pub struct HoldProxy {
    pub addr: SocketAddr,
    held: Arc<watch::Sender<Held>>,
    accepted: Arc<AtomicU64>,
}

impl HoldProxy {
    pub async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        Self::serve(listener, upstream)
    }

    /// Like [`HoldProxy::start`], on a given loopback address.
    #[allow(dead_code, reason = "used by only some test binaries")]
    pub async fn start_at(addr: SocketAddr, upstream: SocketAddr) -> Self {
        assert!(addr.ip().is_loopback(), "the proxy binds loopback only");
        let listener = TcpListener::bind(addr).await.expect("bind proxy");
        Self::serve(listener, upstream)
    }

    fn serve(listener: TcpListener, upstream: SocketAddr) -> Self {
        let addr = listener.local_addr().expect("proxy addr");
        let held = Arc::new(watch::channel(Held::default()).0);
        let accepted = Arc::new(AtomicU64::new(0));
        let gate = Arc::clone(&held);
        let count = Arc::clone(&accepted);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let connection = count.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(pipe(client, upstream, gate.subscribe(), connection));
            }
        });
        Self {
            addr,
            held,
            accepted,
        }
    }

    /// Stop forwarding in both directions; keep every socket open.
    #[allow(dead_code, reason = "used by only some test binaries")]
    pub fn hold(&self) {
        self.held.send_modify(|held| held.all = true);
    }

    /// Hold only the connections open now; later ones pass.
    #[allow(dead_code, reason = "used by only some test binaries")]
    pub fn hold_existing(&self) {
        let before = self.accepted.load(Ordering::SeqCst);
        self.held.send_modify(|held| held.before = before);
    }

    /// Forward again.
    #[allow(dead_code, reason = "used by only some test binaries")]
    pub fn release(&self) {
        self.held.send_replace(Held::default());
    }

    /// `url` with its host and port replaced by this proxy's address.
    pub fn route(&self, url: &str) -> String {
        let (host, port) = host_port(url);
        let from = if url.contains(&format!("{host}:{port}")) {
            format!("{host}:{port}")
        } else {
            host
        };
        url.replacen(&from, &self.addr.to_string(), 1)
    }
}

/// The address a Postgres URL points at.
pub async fn upstream_of(url: &str) -> SocketAddr {
    let (host, port) = host_port(url);
    tokio::net::lookup_host((host.as_str(), port))
        .await
        .expect("resolve")
        .next()
        .expect("an address")
}

fn host_port(url: &str) -> (String, u16) {
    let options = PgConnectOptions::from_str(url).expect("postgres url");
    (options.get_host().to_owned(), options.get_port())
}

async fn pipe(
    mut client: TcpStream,
    upstream: SocketAddr,
    held: watch::Receiver<Held>,
    connection: u64,
) {
    let Ok(mut server) = TcpStream::connect(upstream).await else {
        return;
    };
    let (mut client_read, mut client_write) = client.split();
    let (mut server_read, mut server_write) = server.split();
    let to_server = forward(
        &mut client_read,
        &mut server_write,
        held.clone(),
        connection,
    );
    let to_client = forward(&mut server_read, &mut client_write, held, connection);
    // Either direction ending drops both halves, closing both sockets.
    tokio::select! { () = to_server => {}, () = to_client => {} }
}

async fn forward<R, W>(from: &mut R, to: &mut W, mut held: watch::Receiver<Held>, connection: u64)
where
    R: AsyncReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = from.read(&mut buf).await.unwrap_or(0);
        // Held: keep what was read, forward nothing, close nothing.
        let _ = held.wait_for(|held| !held.holds(connection)).await;
        if n == 0 || to.write_all(&buf[..n]).await.is_err() {
            return;
        }
    }
}
