// SPDX-License-Identifier: Apache-2.0
//! Lakekeeper's terms of use, bootstrap and warehouse (P13.7 A1-D6, A1-D8). Stair sends
//! `accept-terms-of-use: true` only when the operator asks for it, by the `lake bootstrap
//! --accept-lakekeeper-terms` command or by `STAIR_LAKEKEEPER_ACCEPT_TERMS=true`. Lakekeeper is
//! reached on loopback over plain HTTP; the management API is small enough for one request
//! function over a socket.

use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use stair_control::pb::org::stair_org_client::StairOrgClient;
use stair_control::pb::org::{ApplyOrgDocumentRequest, GetOrgDocumentRequest, ListOrgsRequest};
use stair_rt::CancellationToken;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::Status;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;

use crate::bootstrap::{self, ControlAuth};
use crate::lake_config::{Internal, Warehouse};

/// The Lakekeeper release the image pins (`benches/lake/stack.sh`, P13.7 ticket 18).
const PINNED_VERSION: &str = "0.13.1";
/// The source tree of the pinned release, where its terms of use are published.
pub(crate) const TERMS_LINK: &str = "https://github.com/lakekeeper/lakekeeper/tree/v0.13.1";
pub(crate) const TERMS_RECORD: &str = "/var/lib/stair/lakekeeper-terms.json";
const REQUEST_LIMIT: Duration = Duration::from_secs(10);
const ALREADY_EXISTS: u16 = 409;
/// The condition the controller puts on a Lake table that waits for Lakekeeper.
const LAKEKEEPER_GRANTS: &str = "lakekeeper grants";
const REAPPLY_ATTEMPTS: u32 = 60;
const REAPPLY_RETRY: Duration = Duration::from_secs(1);
const REAPPLY_BY: &str = "stair-server lake bootstrap";
/// The words of the open controller's refusal of a stored `sinks` entry.
const SINKS_REFUSED: &str = "sinks are a Stair enterprise feature";

/// How the operator accepted the terms; the record keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Method {
    Command,
    Variable,
}

impl Method {
    fn as_str(self) -> &'static str {
        match self {
            Self::Command => "command",
            Self::Variable => "variable",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// Not bootstrapped and nobody accepted the terms: Lake tables stay deferred.
    WaitingForTerms,
    /// The warehouse exists. `bootstrapped_now` is true when this call sent the bootstrap.
    Ready { bootstrapped_now: bool },
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("cannot reach Lakekeeper at {listen}: {source}")]
    Unreachable {
        listen: SocketAddr,
        source: std::io::Error,
    },
    #[error("Lakekeeper answered {status} to {request}")]
    Refused { request: String, status: u16 },
    #[error("Lakekeeper sent an unreadable answer to {0}")]
    Unreadable(String),
    #[error("Lakekeeper did not answer within the limit")]
    Timeout,
    #[error("the warehouse needs STAIR_S3_ACCESS_KEY_ID and STAIR_S3_SECRET_ACCESS_KEY")]
    NoStorageKeys,
    #[error("warehouse `{0}` does not exist; bootstrap first")]
    NoWarehouse(&'static str),
    #[error("terms record {path}: {source}")]
    Record {
        path: String,
        source: std::io::Error,
    },
}

/// Lakekeeper's management API on loopback.
pub(crate) struct Management {
    listen: SocketAddr,
}

impl Management {
    pub(crate) fn new(listen: SocketAddr) -> Self {
        Self { listen }
    }

    /// One HTTP/1.0 exchange; the status and the body.
    async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, String), Error> {
        let exchange = async {
            let mut stream =
                TcpStream::connect(self.listen)
                    .await
                    .map_err(|source| Error::Unreachable {
                        listen: self.listen,
                        source,
                    })?;
            let payload = body.map(Value::to_string).unwrap_or_default();
            let head = format!(
                "{method} {path} HTTP/1.0\r\nHost: {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
                self.listen,
                payload.len()
            );
            let io = |source| Error::Unreachable {
                listen: self.listen,
                source,
            };
            stream.write_all(head.as_bytes()).await.map_err(io)?;
            stream.write_all(payload.as_bytes()).await.map_err(io)?;
            let mut reply = String::new();
            stream.read_to_string(&mut reply).await.map_err(io)?;
            Ok::<_, Error>(reply)
        };
        let request = format!("{method} {path}");
        let reply = tokio::time::timeout(REQUEST_LIMIT, exchange)
            .await
            .map_err(|_| Error::Timeout)??;
        let (head, body) = reply
            .split_once("\r\n\r\n")
            .ok_or_else(|| Error::Unreadable(request.clone()))?;
        let status = head
            .lines()
            .next()
            .and_then(|line| line.split(' ').nth(1))
            .and_then(|code| code.parse().ok())
            .ok_or(Error::Unreadable(request))?;
        Ok((status, body.to_owned()))
    }

    /// Like [`Self::call`], but any status that is not 2xx is an error.
    async fn call_ok(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<String, Error> {
        let (status, reply) = self.call(method, path, body).await?;
        if (200..300).contains(&status) {
            return Ok(reply);
        }
        Err(Error::Refused {
            request: format!("{method} {path}"),
            status,
        })
    }

    /// `(bootstrapped, version)` from `GET /management/v1/info`.
    async fn info(&self) -> Result<(bool, String), Error> {
        const PATH: &str = "/management/v1/info";
        let reply = self.call_ok("GET", PATH, None).await?;
        let info: Value =
            serde_json::from_str(&reply).map_err(|_| Error::Unreadable(PATH.to_owned()))?;
        let bootstrapped = info["bootstrapped"]
            .as_bool()
            .ok_or_else(|| Error::Unreadable(PATH.to_owned()))?;
        let version = info["version"].as_str().unwrap_or(PINNED_VERSION);
        Ok((bootstrapped, version.trim_start_matches('v').to_owned()))
    }

    /// The only place stair sends `accept-terms-of-use: true`.
    async fn bootstrap(&self) -> Result<(), Error> {
        let body = json!({ "accept-terms-of-use": true });
        self.call_ok("POST", "/management/v1/bootstrap", Some(&body))
            .await
            .map(drop)
    }

    /// Creates the warehouse; one that exists already counts as created.
    async fn create_warehouse(&self, warehouse: &Warehouse) -> Result<(), Error> {
        let body = json!({
            "warehouse-name": warehouse.name,
            "storage-profile": {
                "type": "s3",
                "flavor": warehouse.flavor,
                "bucket": warehouse.bucket,
                "key-prefix": warehouse.key_prefix,
                "region": warehouse.region,
                "endpoint": warehouse.endpoint,
                "path-style-access": warehouse.path_style_access,
                "sts-enabled": warehouse.sts_enabled,
                "sts-role-arn": warehouse.sts_role_arn,
            },
            "storage-credential": credential(warehouse),
        });
        let path = "/management/v1/warehouse";
        let (status, _) = self.call("POST", path, Some(&body)).await?;
        if (200..300).contains(&status) || status == ALREADY_EXISTS {
            return Ok(());
        }
        Err(Error::Refused {
            request: format!("POST {path}"),
            status,
        })
    }

    /// Replaces the warehouse's storage credential with the current `STAIR_S3_*` keys.
    pub(crate) async fn reset_credential(&self, warehouse: &Warehouse) -> Result<(), Error> {
        const LIST: &str = "/management/v1/warehouse";
        let listing = self.call_ok("GET", LIST, None).await?;
        let listing: Value =
            serde_json::from_str(&listing).map_err(|_| Error::Unreadable(LIST.to_owned()))?;
        let id = listing["warehouses"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|found| found["name"] == warehouse.name)
            .and_then(|found| found["id"].as_str())
            .ok_or(Error::NoWarehouse(warehouse.name))?;
        let body = json!({ "new-storage-credential": credential(warehouse) });
        let path = format!("{LIST}/{id}/storage-credential");
        self.call_ok("POST", &path, Some(&body)).await.map(drop)
    }
}

fn credential(warehouse: &Warehouse) -> Value {
    json!({
        "type": "s3",
        "credential-type": "access-key",
        "aws-access-key-id": warehouse.credentials.access_key_id.expose(),
        "aws-secret-access-key": warehouse.credentials.secret_access_key.expose(),
    })
}

/// Reads Lakekeeper's state; bootstraps only when `accepted` names how the operator accepted the
/// terms; then creates the warehouse. Without acceptance it logs one `WARN` and stops there.
pub(crate) async fn ensure(
    api: &Management,
    warehouse: &Warehouse,
    accepted: Option<Method>,
    record: &Path,
) -> Result<Outcome, Error> {
    let (bootstrapped, version) = api.info().await?;
    let mut bootstrapped_now = false;
    if !bootstrapped {
        let Some(method) = accepted else {
            tracing::warn!(
                terms = TERMS_LINK,
                "Lakekeeper's terms of use are not accepted; Lake tables stay deferred. Read the \
                 terms, then run `stair-server lake bootstrap --accept-lakekeeper-terms` or set \
                 STAIR_LAKEKEEPER_ACCEPT_TERMS=true and restart"
            );
            return Ok(Outcome::WaitingForTerms);
        };
        api.bootstrap().await?;
        write_record(record, &version, method)?;
        bootstrapped_now = true;
    }
    api.create_warehouse(warehouse).await?;
    Ok(Outcome::Ready { bootstrapped_now })
}

fn write_record(path: &Path, version: &str, method: Method) -> Result<(), Error> {
    let accepted_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    let record = json!({
        "accepted-at-unix-seconds": accepted_at,
        "lakekeeper-version": version,
        "method": method.as_str(),
    });
    std::fs::write(path, record.to_string()).map_err(|source| Error::Record {
        path: path.display().to_string(),
        source,
    })
}

/// True while Lake waits for the operator: Lakekeeper is ours, the variable is unset and no
/// record shows an acceptance. `check-config` and `healthcheck` report it.
pub(crate) fn waiting_for_terms(internal: &Internal, record: &Path) -> bool {
    !internal.accept_terms && !record.exists()
}

/// The org service, as far as the re-apply needs it.
pub(crate) trait Orgs {
    async fn ids(&self) -> Result<Vec<String>, Status>;
    /// Applies the org's stored document again; how many tables still wait for Lakekeeper.
    async fn reapply(&self, org_id: &str) -> Result<usize, Status>;
}

/// Re-applies every org after a bootstrap: the controller retries a deferred Lake table only on an
/// apply (SC-OQ4). Waits for the controller, then logs and skips an org that fails.
pub(crate) async fn reapply_all(orgs: &impl Orgs, stop: &CancellationToken) {
    let mut attempt = 1;
    let ids = loop {
        match orgs.ids().await {
            Ok(ids) => break ids,
            Err(status) if attempt == REAPPLY_ATTEMPTS => {
                tracing::error!(%status, "cannot list orgs to re-apply their Lake tables");
                return;
            }
            Err(_) => attempt += 1,
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(REAPPLY_RETRY) => {}
        }
    };
    for id in ids {
        match orgs.reapply(&id).await {
            Ok(0) => {}
            Ok(waiting) => {
                tracing::warn!(org = id, waiting, "Lake tables still wait for Lakekeeper")
            }
            Err(status) if status.message().contains(SINKS_REFUSED) => tracing::warn!(
                org = id,
                %status,
                "the org's stored document holds `sinks`, a Stair enterprise feature: an org \
                 admin must apply it without `sinks`, or run stair-enterprise-server; its Lake \
                 tables stay deferred until then"
            ),
            Err(status) => tracing::warn!(org = id, %status, "cannot re-apply the org"),
        }
    }
}

/// The org service over gRPC on the controller's org listener.
pub(crate) struct GrpcOrgs(StairOrgClient<InterceptedService<Channel, ControlAuth>>);

impl GrpcOrgs {
    pub(crate) fn connect(org_url: &str) -> Result<Self, bootstrap::Error> {
        let (channel, auth) = bootstrap::control_channel(org_url)?;
        Ok(Self(StairOrgClient::with_interceptor(channel, auth)))
    }
}

impl Orgs for GrpcOrgs {
    async fn ids(&self) -> Result<Vec<String>, Status> {
        let reply = self
            .0
            .clone()
            .list_orgs(ListOrgsRequest {
                organization: String::new(),
                creator: String::new(),
            })
            .await?
            .into_inner();
        Ok(reply.orgs.into_iter().map(|org| org.org_id).collect())
    }

    async fn reapply(&self, org_id: &str) -> Result<usize, Status> {
        let stored = self
            .0
            .clone()
            .get_org_document(GetOrgDocumentRequest {
                org_id: org_id.to_owned(),
            })
            .await?
            .into_inner();
        let applied = self
            .0
            .clone()
            .apply_org_document(ApplyOrgDocumentRequest {
                org_id: org_id.to_owned(),
                document: stored.document,
                by: REAPPLY_BY.to_owned(),
                base_revision: Some(stored.revision),
                deploy: false,
                source_destination: false,
                deploy_id: String::new(),
            })
            .await?
            .into_inner();
        Ok(applied
            .tables
            .iter()
            .filter(|table| table.state == "deferred" && table.condition == LAKEKEEPER_GRANTS)
            .count())
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use stair_bridge::Secret;

    use super::*;
    use crate::lake_config::StaticKeys;

    const SECRET_MARKER: &str = "secretmarker7391";

    /// A management API on loopback: records every request, and refuses a warehouse body whose
    /// STS is not on (SC4).
    struct FakeLakekeeper {
        listen: SocketAddr,
        seen: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl FakeLakekeeper {
        async fn start(bootstrapped: bool, warehouse_status: u16) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let listen = listener.local_addr().expect("addr");
            let seen = Arc::new(Mutex::new(Vec::new()));
            let state = Arc::new(AtomicBool::new(bootstrapped));
            let log = Arc::clone(&seen);
            tokio::spawn(async move {
                loop {
                    let (mut stream, _) = listener.accept().await.expect("accept");
                    let (request, body) = read_request(&mut stream).await;
                    log.lock()
                        .expect("log")
                        .push((request.clone(), body.clone()));
                    let (status, reply) = match request.as_str() {
                        "GET /management/v1/info" => (
                            200,
                            format!(
                                r#"{{"bootstrapped":{},"version":"v0.13.1"}}"#,
                                state.load(Ordering::SeqCst)
                            ),
                        ),
                        "POST /management/v1/bootstrap" => {
                            state.store(true, Ordering::SeqCst);
                            (204, String::new())
                        }
                        "POST /management/v1/warehouse"
                            if !body.contains(r#""sts-enabled":true"#) =>
                        {
                            (400, "sts must be on".to_owned())
                        }
                        "POST /management/v1/warehouse" => (warehouse_status, String::new()),
                        "GET /management/v1/warehouse" => (
                            200,
                            r#"{"warehouses":[{"id":"w1","name":"stair"}]}"#.to_owned(),
                        ),
                        "POST /management/v1/warehouse/w1/storage-credential" => {
                            (204, String::new())
                        }
                        _ => (404, String::new()),
                    };
                    let answer = format!(
                        "HTTP/1.0 {status} X\r\ncontent-length: {}\r\n\r\n{reply}",
                        reply.len()
                    );
                    stream.write_all(answer.as_bytes()).await.expect("answer");
                }
            });
            Self { listen, seen }
        }

        fn api(&self) -> Management {
            Management::new(self.listen)
        }

        fn requests(&self) -> Vec<String> {
            self.seen
                .lock()
                .expect("log")
                .iter()
                .map(|(request, _)| request.clone())
                .collect()
        }

        fn body_of(&self, request: &str) -> Value {
            let seen = self.seen.lock().expect("log");
            let (_, body) = seen
                .iter()
                .find(|(seen, _)| seen == request)
                .expect("request was sent");
            serde_json::from_str(body).expect("json body")
        }
    }

    async fn read_request(stream: &mut TcpStream) -> (String, String) {
        let mut raw = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let read = stream.read(&mut chunk).await.expect("read");
            raw.extend_from_slice(&chunk[..read]);
            let text = String::from_utf8_lossy(&raw).into_owned();
            let Some((head, body)) = text.split_once("\r\n\r\n") else {
                continue;
            };
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            if body.len() >= length || read == 0 {
                let mut first = head.lines().next().unwrap_or_default().split(' ');
                let request = format!(
                    "{} {}",
                    first.next().unwrap_or_default(),
                    first.next().unwrap_or_default()
                );
                return (request, body.to_owned());
            }
        }
    }

    fn warehouse() -> Warehouse {
        Warehouse {
            name: "stair",
            flavor: "s3-compat",
            bucket: "lake".to_owned(),
            key_prefix: "stair/lake".to_owned(),
            region: Some("us-east-1".to_owned()),
            endpoint: Some("http://s3:8333".to_owned()),
            path_style_access: true,
            sts_enabled: true,
            sts_role_arn: Some("arn:aws:iam::role/LakekeeperRole".to_owned()),
            credentials: StaticKeys {
                access_key_id: Secret::new("key-id".to_owned()),
                secret_access_key: Secret::new(SECRET_MARKER.to_owned()),
            },
        }
    }

    fn record_path(name: &str) -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("stair-terms-{name}-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    #[derive(Clone, Default)]
    struct LogBuf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuf {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// SC-V12: nothing accepts the terms, so no bootstrap request goes out and one WARN names both ways.
    #[tokio::test]
    async fn lake_bootstrap_never_accepts_on_its_own() {
        let buf = LogBuf::default();
        let writer = buf.clone();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish(),
        );
        let fake = FakeLakekeeper::start(false, 201).await;
        let record = record_path("none");

        let outcome = ensure(&fake.api(), &warehouse(), None, &record)
            .await
            .expect("ensure");

        assert_eq!(outcome, Outcome::WaitingForTerms);
        assert_eq!(fake.requests(), ["GET /management/v1/info"]);
        assert!(!record.exists());
        let log = String::from_utf8(buf.0.lock().expect("log buffer").clone()).expect("utf8");
        assert_eq!(log.matches("WARN").count(), 1, "{log}");
        assert!(
            log.contains("--accept-lakekeeper-terms")
                && log.contains("STAIR_LAKEKEEPER_ACCEPT_TERMS")
        );
        assert!(log.contains(TERMS_LINK));
    }

    /// SC-V13: both operator paths send the acceptance and leave a record with version and method.
    #[tokio::test]
    async fn lake_bootstrap_operator_acceptance_is_recorded() {
        for method in [Method::Command, Method::Variable] {
            let fake = FakeLakekeeper::start(false, 201).await;
            let record = record_path(method.as_str());

            let outcome = ensure(&fake.api(), &warehouse(), Some(method), &record)
                .await
                .expect("ensure");

            assert_eq!(
                outcome,
                Outcome::Ready {
                    bootstrapped_now: true
                }
            );
            assert_eq!(
                fake.body_of("POST /management/v1/bootstrap"),
                json!({ "accept-terms-of-use": true })
            );
            let written: Value =
                serde_json::from_str(&std::fs::read_to_string(&record).expect("record"))
                    .expect("json");
            assert_eq!(written["method"], method.as_str());
            assert_eq!(written["lakekeeper-version"], "0.13.1");
            assert!(
                written["accepted-at-unix-seconds"]
                    .as_u64()
                    .is_some_and(|at| at > 0)
            );
        }
    }

    /// SC-V14 and the STS assertion: the body goes out as resolved, an existing warehouse is
    /// success, a server error is failure, and an already bootstrapped Lakekeeper is not
    /// bootstrapped again.
    #[tokio::test]
    async fn lake_bootstrap_warehouse_is_idempotent_and_sent_with_sts_on() {
        let fake = FakeLakekeeper::start(true, 409).await;
        let record = record_path("exists");

        let outcome = ensure(&fake.api(), &warehouse(), Some(Method::Command), &record)
            .await
            .expect("409 is success");

        assert_eq!(
            outcome,
            Outcome::Ready {
                bootstrapped_now: false
            }
        );
        assert!(
            !fake
                .requests()
                .iter()
                .any(|request| request.ends_with("/bootstrap"))
        );
        assert!(!record.exists());
        let body = fake.body_of("POST /management/v1/warehouse");
        assert_eq!(body["storage-profile"]["sts-enabled"], true);
        assert_eq!(
            body["storage-profile"]["sts-role-arn"],
            "arn:aws:iam::role/LakekeeperRole"
        );
        assert_eq!(body["storage-profile"]["flavor"], "s3-compat");
        assert_eq!(
            body["storage-credential"]["aws-secret-access-key"],
            SECRET_MARKER
        );

        let broken = FakeLakekeeper::start(true, 500).await;
        let failed = ensure(&broken.api(), &warehouse(), Some(Method::Command), &record).await;
        assert!(
            matches!(failed, Err(Error::Refused { status: 500, .. })),
            "{failed:?}"
        );
        assert!(!format!("{failed:?}").contains(SECRET_MARKER));
    }

    #[tokio::test]
    async fn lake_bootstrap_reset_credential_updates_the_named_warehouse() {
        let fake = FakeLakekeeper::start(true, 201).await;

        fake.api()
            .reset_credential(&warehouse())
            .await
            .expect("reset");

        let body = fake.body_of("POST /management/v1/warehouse/w1/storage-credential");
        assert_eq!(
            body["new-storage-credential"]["aws-access-key-id"],
            "key-id"
        );
    }

    struct FakeOrgs {
        applied: Mutex<Vec<String>>,
    }

    impl Orgs for FakeOrgs {
        async fn ids(&self) -> Result<Vec<String>, Status> {
            Ok(vec!["bad".to_owned(), "good".to_owned()])
        }

        async fn reapply(&self, org_id: &str) -> Result<usize, Status> {
            self.applied
                .lock()
                .expect("applied")
                .push(org_id.to_owned());
            if org_id == "bad" {
                return Err(Status::unavailable("down"));
            }
            Ok(0)
        }
    }

    #[tokio::test]
    async fn lake_bootstrap_reapply_goes_on_after_one_org_fails() {
        let orgs = FakeOrgs {
            applied: Mutex::new(Vec::new()),
        };

        reapply_all(&orgs, &CancellationToken::new()).await;

        assert_eq!(*orgs.applied.lock().expect("applied"), ["bad", "good"]);
    }
}
