// SPDX-License-Identifier: Apache-2.0
//! `stair-server healthcheck` (P13.7 A1-D10): the container's `HEALTHCHECK`, with no `curl` in the
//! image. Healthy means the Table API's `/healthz` answers 200 and the controller port accepts a
//! connection. Lake degraded or waiting for terms prints a line and stays healthy, because
//! Operational tables still work.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::process::exit;
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::lake_bootstrap::{TERMS_RECORD, waiting_for_terms};
use crate::lake_config::LakePlan;
use crate::sidecar::{LISTEN_PORT, answers_200};

const TABLE_API_LISTEN: &str = "STAIR_TABLE_API_LISTEN";
const CONTROL_LISTEN: &str = "STAIR_CONTROL_LISTEN";
const DEFAULT_TABLE_API: &str = "127.0.0.1:8080";
const DEFAULT_CONTROL: &str = "127.0.0.1:6600";
const CONNECT_LIMIT: Duration = Duration::from_secs(2);
const EXIT_UNHEALTHY: i32 = 1;

/// What the check dials. `lake` is `Some` only when Lakekeeper runs in this process.
struct Targets {
    table_api: SocketAddr,
    controller: SocketAddr,
    lake: Option<Lake>,
}

struct Lake {
    listen: SocketAddr,
    waiting_for_terms: bool,
}

/// `healthy` decides the exit code; `notes` are printed either way.
#[derive(Debug, PartialEq, Eq)]
struct Verdict {
    healthy: bool,
    notes: Vec<&'static str>,
}

async fn check(targets: &Targets) -> Verdict {
    let mut notes = Vec::new();
    let table_api = answers_200(targets.table_api, "/healthz").await;
    if !table_api {
        notes.push("table api: not answering");
    }
    let controller = accepts(targets.controller).await;
    if !controller {
        notes.push("controller: not accepting connections");
    }
    if let Some(lake) = &targets.lake {
        if lake.waiting_for_terms {
            notes.push("lake: waiting for terms acceptance");
        } else if !answers_200(lake.listen, "/health").await {
            notes.push("lake: degraded");
        }
    }
    Verdict {
        healthy: table_api && controller,
        notes,
    }
}

async fn accepts(addr: SocketAddr) -> bool {
    matches!(
        timeout(CONNECT_LIMIT, TcpStream::connect(addr)).await,
        Ok(Ok(_))
    )
}

/// A listener bound to `0.0.0.0` is dialed on loopback.
fn dial(mut addr: SocketAddr) -> SocketAddr {
    if addr.ip().is_unspecified() {
        addr.set_ip(IpAddr::V4(Ipv4Addr::LOCALHOST));
    }
    addr
}

fn address(get: &impl Fn(&str) -> Option<String>, key: &str, default: &str) -> Option<SocketAddr> {
    let value = get(key).filter(|value| !value.trim().is_empty());
    value.as_deref().unwrap_or(default).parse().ok().map(dial)
}

/// Exits 0 when healthy, 1 otherwise.
pub(crate) fn run() -> ! {
    let get = |key: &str| std::env::var(key).ok();
    let (Some(table_api), Some(controller)) = (
        address(&get, TABLE_API_LISTEN, DEFAULT_TABLE_API),
        address(&get, CONTROL_LISTEN, DEFAULT_CONTROL),
    ) else {
        println!("unhealthy: a listen address is not a socket address");
        exit(EXIT_UNHEALTHY);
    };
    let lake = match LakePlan::from_env() {
        Ok(LakePlan::Internal(internal)) => Some(Lake {
            listen: SocketAddr::from((Ipv4Addr::LOCALHOST, LISTEN_PORT)),
            waiting_for_terms: waiting_for_terms(&internal, Path::new(TERMS_RECORD)),
        }),
        _ => None,
    };
    let targets = Targets {
        table_api,
        controller,
        lake,
    };
    let verdict = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map(|runtime| runtime.block_on(check(&targets)));
    match verdict {
        Ok(verdict) => {
            for note in &verdict.notes {
                println!("{note}");
            }
            exit(if verdict.healthy { 0 } else { EXIT_UNHEALTHY });
        }
        Err(err) => {
            println!("unhealthy: {err}");
            exit(EXIT_UNHEALTHY);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// A listener that answers every request with `status`; its address.
    async fn http(status: u16) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buffer = [0; 512];
                let _ = stream.read(&mut buffer).await;
                let reply = format!("HTTP/1.0 {status} X\r\n\r\n");
                let _ = stream.write_all(reply.as_bytes()).await;
            }
        });
        addr
    }

    /// An address nothing listens on.
    async fn closed() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    }

    fn targets(table_api: SocketAddr, controller: SocketAddr, lake: Option<Lake>) -> Targets {
        Targets {
            table_api,
            controller,
            lake,
        }
    }

    #[tokio::test]
    async fn healthcheck_all_up_is_healthy_and_silent() {
        let lake = Lake {
            listen: http(200).await,
            waiting_for_terms: false,
        };
        let verdict = check(&targets(http(200).await, http(200).await, Some(lake))).await;
        assert_eq!(
            verdict,
            Verdict {
                healthy: true,
                notes: vec![]
            }
        );
    }

    #[tokio::test]
    async fn healthcheck_table_api_down_is_unhealthy() {
        let verdict = check(&targets(closed().await, http(200).await, None)).await;
        assert!(!verdict.healthy);
        assert_eq!(verdict.notes, ["table api: not answering"]);
    }

    #[tokio::test]
    async fn healthcheck_table_api_not_200_is_unhealthy() {
        let verdict = check(&targets(http(503).await, http(200).await, None)).await;
        assert!(!verdict.healthy);
    }

    #[tokio::test]
    async fn healthcheck_controller_down_is_unhealthy() {
        let verdict = check(&targets(http(200).await, closed().await, None)).await;
        assert!(!verdict.healthy);
        assert_eq!(verdict.notes, ["controller: not accepting connections"]);
    }

    #[tokio::test]
    async fn healthcheck_lake_degraded_stays_healthy() {
        let lake = Lake {
            listen: closed().await,
            waiting_for_terms: false,
        };
        let verdict = check(&targets(http(200).await, http(200).await, Some(lake))).await;
        assert!(verdict.healthy);
        assert_eq!(verdict.notes, ["lake: degraded"]);
    }

    #[tokio::test]
    async fn healthcheck_lake_waiting_for_terms_stays_healthy() {
        let lake = Lake {
            listen: closed().await,
            waiting_for_terms: true,
        };
        let verdict = check(&targets(http(200).await, http(200).await, Some(lake))).await;
        assert!(verdict.healthy);
        assert_eq!(verdict.notes, ["lake: waiting for terms acceptance"]);
    }

    #[test]
    fn healthcheck_dials_loopback_for_an_unspecified_listener() {
        let get = |_: &str| Some("0.0.0.0:8080".to_owned());
        assert_eq!(
            address(&get, TABLE_API_LISTEN, DEFAULT_TABLE_API),
            Some("127.0.0.1:8080".parse().unwrap())
        );
        let none = |_: &str| None;
        assert_eq!(
            address(&none, CONTROL_LISTEN, DEFAULT_CONTROL),
            Some("127.0.0.1:6600".parse().unwrap())
        );
        let bad = |_: &str| Some("nope".to_owned());
        assert_eq!(address(&bad, CONTROL_LISTEN, DEFAULT_CONTROL), None);
    }
}
