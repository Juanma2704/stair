// SPDX-License-Identifier: Apache-2.0
//! A channel that follows the leading controller (P13.11 D3, D4, PD1).
//!
//! The search sits in tonic's connector, so every client keeps a plain [`Channel`]. A call that
//! needs a connection waits for the search, and a ping finds a leader that stopped answering.

use std::future::{Future, ready};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use hyper_util::rt::TokioIo;
use tokio::net::{TcpStream, lookup_host};
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout};
use tonic::transport::{Channel, Endpoint, Uri};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tower::service_fn;

use crate::pb::control::stair_control_server::SERVICE_NAME;

/// For one address to accept a connection and answer whether it leads.
const ASK_LIMIT: Duration = Duration::from_secs(1);
const FIND_EVERY: Duration = Duration::from_millis(500);
/// Counted from the first search since the last connection, not for each call: tonic answers
/// one queued call for each failed search, so a limit for each search would add up.
const FIND_LIMIT: Duration = Duration::from_secs(30);
const PING_EVERY: Duration = Duration::from_secs(5);
const PING_LIMIT: Duration = Duration::from_secs(5);

/// Controller addresses, `host:port` each. A name may resolve to several hosts.
#[derive(Clone, Debug)]
pub struct Controllers {
    addresses: Arc<[String]>,
    /// The first address, so a single controller sees its own name as the call authority.
    origin: Endpoint,
    connections: watch::Sender<u64>,
}

/// Why a controller address list was refused. No variant echoes the value.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum AddressError {
    /// The list holds no address.
    #[error("no controller address")]
    Empty,
    /// A scheme other than `http://`.
    #[error("a controller address takes `http://` or no scheme")]
    Scheme,
    /// An address without a host or a port.
    #[error("each controller address is `host:port`")]
    NotHostPort,
}

impl Controllers {
    /// Splits on commas. Accepts `http://`.
    ///
    /// # Errors
    ///
    /// [`AddressError`] for another scheme, an empty list or an address that is not `host:port`.
    pub fn parse(raw: &str) -> Result<Self, AddressError> {
        let addresses = raw
            .split(',')
            .map(str::trim)
            .filter(|address| !address.is_empty())
            .map(host_port)
            .collect::<Result<Arc<[_]>, _>>()?;
        let first = addresses.first().ok_or(AddressError::Empty)?;
        let origin = Endpoint::from_shared(format!("http://{first}"))
            .map_err(|_| AddressError::NotHostPort)?;
        Ok(Self {
            addresses,
            origin,
            connections: watch::Sender::new(0),
        })
    }

    /// Connects on first use and again after a loss, always to the address that leads.
    ///
    /// Needs a Tokio runtime.
    #[must_use]
    pub fn channel(&self) -> Channel {
        let addresses = Arc::clone(&self.addresses);
        follow(
            self.origin.clone(),
            move || leader_of(Arc::clone(&addresses)),
            self.connections.clone(),
        )
    }

    /// Ticks at each new connection of a channel made here.
    #[must_use]
    pub fn connections(&self) -> watch::Receiver<u64> {
        self.connections.subscribe()
    }

    /// The local address of the route to the first controller.
    ///
    /// # Errors
    ///
    /// The name does not resolve, or no route reaches it.
    pub fn local_ip(&self) -> io::Result<IpAddr> {
        let remote = self.addresses[0]
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::from(io::ErrorKind::AddrNotAvailable))?;
        let any: IpAddr = if remote.is_ipv4() {
            Ipv4Addr::UNSPECIFIED.into()
        } else {
            Ipv6Addr::UNSPECIFIED.into()
        };
        // Connecting a UDP socket only picks the route; nothing is sent.
        let socket = UdpSocket::bind((any, 0))?;
        socket.connect(remote)?;
        Ok(socket.local_addr()?.ip())
    }
}

fn host_port(address: &str) -> Result<String, AddressError> {
    let rest = address.strip_prefix("http://").unwrap_or(address);
    if rest.contains("://") {
        return Err(AddressError::Scheme);
    }
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    match rest.rsplit_once(':') {
        Some((host, port))
            if !host.is_empty() && !host.contains('/') && port.parse::<u16>().is_ok() =>
        {
            Ok(rest.to_owned())
        }
        _ => Err(AddressError::NotHostPort),
    }
}

/// Every host of every address is asked at once; the first that leads wins.
async fn leader_of(addresses: Arc<[String]>) -> Option<SocketAddr> {
    let asked: FuturesUnordered<_> = addresses
        .iter()
        .map(|address| async move {
            let hosts = lookup_host(address.as_str()).await.ok()?;
            let asked: FuturesUnordered<_> = hosts.map(leads).collect();
            asked.filter_map(ready).boxed().next().await
        })
        .collect();
    asked.filter_map(ready).boxed().next().await
}

/// `host`, when it answers that it serves `StairControl`.
async fn leads(host: SocketAddr) -> Option<SocketAddr> {
    let ask = async {
        let endpoint = Endpoint::from_shared(format!("http://{host}")).ok()?;
        let request = HealthCheckRequest {
            service: SERVICE_NAME.to_owned(),
        };
        let answer = HealthClient::new(endpoint.connect().await.ok()?)
            .check(request)
            .await
            .ok()?;
        (answer.into_inner().status() == ServingStatus::Serving).then_some(host)
    };
    timeout(ASK_LIMIT, ask).await.ok()?
}

/// A channel that calls `find` for each new connection and pings it. A call fails with
/// `Unavailable` when `find` answered nothing for 30 s; later calls then ask once each, until a
/// leader is found.
///
/// Needs a Tokio runtime.
pub fn followed<F, Fut>(find: F) -> Channel
where
    F: Fn() -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Option<SocketAddr>> + Send,
{
    follow(
        Endpoint::from_static("http://leader"),
        find,
        watch::Sender::new(0),
    )
}

fn follow<F, Fut>(origin: Endpoint, find: F, connections: watch::Sender<u64>) -> Channel
where
    F: Fn() -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Option<SocketAddr>> + Send,
{
    let searching_since = Arc::new(Mutex::new(None));
    let connector = service_fn(move |_: Uri| {
        let search = search(find.clone(), Arc::clone(&searching_since));
        let connections = connections.clone();
        async move {
            let stream = search.await?;
            connections.send_modify(|count| *count += 1);
            Ok::<_, io::Error>(TokioIo::new(stream))
        }
    });
    // No connect limit on the endpoint: it would cut the search.
    origin
        .http2_keep_alive_interval(PING_EVERY)
        .keep_alive_timeout(PING_LIMIT)
        .keep_alive_while_idle(true)
        .connect_with_connector_lazy(connector)
}

async fn search<F, Fut>(
    find: F,
    searching_since: Arc<Mutex<Option<Instant>>>,
) -> io::Result<TcpStream>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Option<SocketAddr>>,
{
    let lock = || {
        searching_since
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    };
    let since = *lock().get_or_insert_with(Instant::now);
    loop {
        if let Some(leader) = find().await
            && let Ok(Ok(stream)) = timeout(ASK_LIMIT, TcpStream::connect(leader)).await
        {
            *lock() = None;
            stream.set_nodelay(true)?;
            return Ok(stream);
        }
        if since.elapsed() >= FIND_LIMIT {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "no leader found",
            ));
        }
        sleep(FIND_EVERY).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;
    use tonic::{Code, Status};
    use tonic_health::server::{HealthReporter, health_reporter};

    use super::*;

    /// A health server that leads or waits, and is told apart from another by its `name`.
    struct Node {
        addr: SocketAddr,
        health: HealthReporter,
    }

    impl Node {
        async fn start(name: &str, leads: bool, connection_age: Option<Duration>) -> Self {
            let (health, service) = health_reporter();
            health
                .set_service_status(name, tonic_health::ServingStatus::Serving)
                .await;
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let addr = listener.local_addr().expect("addr");
            let mut server = Server::builder();
            if let Some(age) = connection_age {
                server = server
                    .max_connection_age(age)
                    .max_connection_age_grace(Duration::ZERO);
            }
            tokio::spawn(
                server
                    .add_service(service)
                    .serve_with_incoming(TcpListenerStream::new(listener)),
            );
            let node = Self { addr, health };
            node.set_leads(leads).await;
            node
        }

        async fn set_leads(&self, leads: bool) {
            let status = if leads {
                tonic_health::ServingStatus::Serving
            } else {
                tonic_health::ServingStatus::NotServing
            };
            self.health.set_service_status(SERVICE_NAME, status).await;
        }
    }

    /// Whether the node the channel reaches is the one called `name`.
    async fn reaches(channel: &Channel, name: &str) -> Result<bool, Status> {
        let request = HealthCheckRequest {
            service: name.to_owned(),
        };
        match HealthClient::new(channel.clone()).check(request).await {
            Ok(_) => Ok(true),
            Err(status) if status.code() == Code::NotFound => Ok(false),
            Err(status) => Err(status),
        }
    }

    /// Passes bytes to `upstream` until `frozen`; after that it holds both sockets open and
    /// passes nothing, as a server that died without closing.
    async fn freezable(upstream: SocketAddr, frozen: Arc<AtomicBool>) -> SocketAddr {
        async fn pipe(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, frozen: Arc<AtomicBool>) {
            let mut buffer = [0; 4096];
            while let Ok(read @ 1..) = from.read(&mut buffer).await {
                if frozen.load(Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
                if to.write_all(&buffer[..read]).await.is_err() {
                    break;
                }
            }
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(upstream).await.expect("upstream");
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                tokio::spawn(pipe(client_read, server_write, Arc::clone(&frozen)));
                tokio::spawn(pipe(server_read, client_write, Arc::clone(&frozen)));
            }
        });
        addr
    }

    #[test]
    fn p1311_an_address_list_takes_host_and_port_with_or_without_http() {
        let parsed = Controllers::parse(" a:6600, http://b:6600/ ,[::1]:6600,").expect("list");
        assert_eq!(*parsed.addresses, ["a:6600", "b:6600", "[::1]:6600"]);
        for (raw, refused) in [
            ("", AddressError::Empty),
            (" , ", AddressError::Empty),
            ("https://a:6600", AddressError::Scheme),
            ("a:6600,grpc://b:6600", AddressError::Scheme),
            ("a", AddressError::NotHostPort),
            ("http://a", AddressError::NotHostPort),
            ("[::1]", AddressError::NotHostPort),
            (":6600", AddressError::NotHostPort),
            ("a:66000", AddressError::NotHostPort),
            ("a/b:6600", AddressError::NotHostPort),
            ("a b:6600", AddressError::NotHostPort),
        ] {
            assert_eq!(Controllers::parse(raw).expect_err(raw), refused, "{raw}");
        }
    }

    #[test]
    fn p1311_the_local_ip_is_the_one_on_the_route_to_the_first_controller() {
        let local = Controllers::parse("127.0.0.1:6600")
            .expect("list")
            .local_ip()
            .expect("route");
        assert_eq!(local, IpAddr::from(Ipv4Addr::LOCALHOST));
    }

    /// V26: with a list, and with a name, a call reaches the one that leads, also after a swap.
    #[tokio::test]
    async fn p1311_a_call_reaches_the_controller_that_leads_after_a_swap() {
        let age = Some(Duration::from_millis(200));
        let a = Node::start("a", true, age).await;
        let b = Node::start("b", false, age).await;
        let list = format!("{},localhost:{}", a.addr, b.addr.port());
        let controllers = Controllers::parse(&list).expect("list");
        let connections = controllers.connections();
        let channel = controllers.channel();

        assert!(reaches(&channel, "a").await.expect("a call"));
        assert_eq!(*connections.borrow(), 1);

        a.set_leads(false).await;
        b.set_leads(true).await;
        sleep(Duration::from_millis(600)).await;

        assert!(reaches(&channel, "b").await.expect("a call"));
        assert!(*connections.borrow() > 1);
    }

    /// V27: a leader that stops answering without closing. The running call fails and is not
    /// sent again; the next one reaches the new leader.
    #[tokio::test]
    async fn p1311_a_ping_finds_a_leader_that_stopped_answering() {
        let a = Node::start("a", true, None).await;
        let b = Node::start("b", false, None).await;
        let frozen = Arc::new(AtomicBool::new(false));
        let through = freezable(a.addr, Arc::clone(&frozen)).await;
        let channel = Controllers::parse(&format!("{through},{}", b.addr))
            .expect("list")
            .channel();
        assert!(reaches(&channel, "a").await.expect("a call"));

        frozen.store(true, Ordering::SeqCst);
        b.set_leads(true).await;
        let sent = Instant::now();
        let running = reaches(&channel, "a").await;

        assert!(sent.elapsed() < Duration::from_secs(11));
        assert_eq!(running.expect_err("cut").code(), Code::Unavailable);
        assert!(reaches(&channel, "b").await.expect("the next call"));
    }

    /// V28: a call waits through 25 s without a leader, and another call that gives up does not
    /// end the search.
    #[tokio::test]
    async fn p1311_a_call_waits_for_a_leader_that_comes_after_25_seconds() {
        let a = Node::start("a", true, None).await;
        tokio::time::pause();
        let started = Instant::now();
        let addr = a.addr;
        let channel = followed(move || async move {
            if started.elapsed() < Duration::from_secs(25) {
                return None;
            }
            // Real time from here: the connection is real.
            tokio::time::resume();
            Some(addr)
        });

        let (dropped, waited) = tokio::join!(
            timeout(Duration::from_secs(5), reaches(&channel, "a")),
            reaches(&channel, "a"),
        );

        assert!(dropped.is_err(), "the first call gave up");
        assert!(waited.expect("the second waits"));
    }

    /// V28: nobody leads for more than 30 s. Calls sent together end by then, and a later one
    /// does not wait.
    #[tokio::test(start_paused = true)]
    async fn p1311_calls_end_after_30_seconds_without_a_leader_and_later_ones_at_once() {
        let channel = followed(|| ready(None));
        let sent = Instant::now();

        let together = tokio::join!(
            reaches(&channel, "a"),
            reaches(&channel, "a"),
            reaches(&channel, "a"),
        );

        let waited = sent.elapsed();
        assert!(
            (FIND_LIMIT..FIND_LIMIT + Duration::from_secs(1)).contains(&waited),
            "{waited:?}"
        );
        for call in [together.0, together.1, together.2] {
            assert_eq!(call.expect_err("nobody leads").code(), Code::Unavailable);
        }
        let late = Instant::now();
        let call = reaches(&channel, "a").await;
        assert!(late.elapsed() < FIND_EVERY);
        assert_eq!(call.expect_err("nobody leads").code(), Code::Unavailable);
    }
}
