// SPDX-License-Identifier: Apache-2.0
//! The gate on each org session of one generation (P13.11 D14).

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use stair_bridge::provision::render_end_older_sessions;
use stair_bridge::{LeadCheck, PgSession, SessionLead, WriteError};
use stair_catalog::SqlJobSpecStore;
use tokio::sync::OnceCell;

/// Lets an org session through only while `store` leads.
pub(crate) struct Lead {
    store: Arc<SqlJobSpecStore>,
    /// Set once the sessions of older leaders are all gone.
    ended: OnceCell<()>,
}

impl Lead {
    /// The name and the check that every org session of this generation gets.
    pub(crate) fn session_lead(store: Arc<SqlJobSpecStore>) -> SessionLead {
        SessionLead {
            name: format!(
                "stair-controller/{}/{}",
                store.instance(),
                store.fence_epoch()
            ),
            check: Arc::new(Self {
                store,
                ended: OnceCell::new(),
            }),
        }
    }
}

impl fmt::Debug for Lead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lead")
            .field("epoch", &self.store.fence_epoch())
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl LeadCheck for Lead {
    async fn admit(&self, session: &mut PgSession) -> Result<(), WriteError> {
        self.leads().await?;
        let older = render_end_older_sessions(self.store.instance(), self.store.fence_epoch());
        self.ended
            .get_or_try_init(|| async {
                let rows = session.query_statement_rows(&older).await?;
                let gone = |row: &Vec<Option<String>>| {
                    row.first().and_then(Option::as_deref) == Some("true")
                };
                if rows.iter().all(gone) {
                    // Logged here: the count is not visible outside the check.
                    tracing::info!(ended = rows.len(), "ended the sessions of older leaders");
                    Ok(())
                } else {
                    Err(WriteError::transient("older controller session still runs"))
                }
            })
            .await?;
        Ok(())
    }

    async fn leads(&self) -> Result<(), WriteError> {
        self.store
            .leads()
            .await
            .map_err(|_| WriteError::transient("controller lead not confirmed"))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use stair_bridge::{SecretName, SecretSource, SslMode};
    use stair_catalog::{CatalogStoreBackend, CatalogUrl, OrgId, StoreOptions};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::config::{OrgDbAdmin, PasswordMode};
    use crate::org::org_pg_config;
    use crate::provision::steps::open;

    /// A lead the test takes away. A session still opens.
    #[derive(Debug)]
    pub(crate) struct Switched(pub AtomicBool);

    #[async_trait]
    impl LeadCheck for Switched {
        async fn admit(&self, _: &mut PgSession) -> Result<(), WriteError> {
            Ok(())
        }

        async fn leads(&self) -> Result<(), WriteError> {
            if self.0.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(WriteError::transient("controller lead not confirmed"))
            }
        }
    }

    pub(crate) fn live_var(name: &str) -> String {
        std::env::var(name).unwrap_or_else(|_| panic!("blocked: {name} is not set"))
    }

    /// The operator Postgres, with no lead set.
    pub(crate) async fn live_admin() -> OrgDbAdmin {
        let dir = std::env::temp_dir().join(format!("stair-lead-key-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("key dir");
        std::fs::write(
            dir.join("credential-key"),
            "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=",
        )
        .expect("key file");
        let sealer =
            crate::credentials::Sealer::from_secrets(&SecretSource::with_root(&dir)).expect("key");
        let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .expect("catalog");
        OrgDbAdmin {
            host: live_var("STAIR_ORG_PG_HOST"),
            port: live_var("STAIR_ORG_PG_PORT").parse().expect("port"),
            user: live_var("STAIR_ORG_PG_USER"),
            password: SecretName::parse(&live_var("STAIR_ORG_PG_PASSWORD_SECRET"))
                .expect("secret name"),
            ssl_mode: SslMode::Disabled,
            maintenance_database: "postgres".into(),
            password_mode: PasswordMode::Verifier,
            deployment: crate::Deployment::Cloud,
            credentials: Some(crate::credentials::Credentials::new(
                Arc::new(store),
                Arc::new(sealer),
            )),
            install: Arc::new(crate::NoInstallHook),
            lead: None,
        }
    }

    /// A REST catalog where every table exists. Returns the request lines it got, and points the
    /// controller's admin catalog at itself. For a process of its own (nextest).
    pub(crate) async fn stub_catalog() -> Arc<Mutex<Vec<String>>> {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let uri = format!("http://{}", listener.local_addr().expect("addr"));
        // SAFETY: nextest runs each test in its own process, and nothing reads the environment
        // while this line runs.
        unsafe { std::env::set_var("STAIR_ICEBERG_URI", uri) };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let seen = Arc::clone(&seen);
                tokio::spawn(async move {
                    let mut read = [0_u8; 4096];
                    // None of these requests has a body, so one read is one request.
                    while let Ok(n @ 1..) = socket.read(&mut read).await {
                        let request = String::from_utf8_lossy(&read[..n]);
                        let line = request.lines().next().unwrap_or_default().to_owned();
                        let body = if line.starts_with("GET /v1/config") {
                            concat!(
                                r#"{"defaults":{},"overrides":{},"endpoints":"#,
                                r#"["HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}"#
                            )
                        } else {
                            ""
                        };
                        let status = if body.is_empty() {
                            "204 No Content"
                        } else {
                            "200 OK"
                        };
                        seen.lock().expect("lock").push(line);
                        let reply = format!(
                            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n\
                             content-length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if socket.write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        requests
    }

    async fn connect(url: &CatalogUrl) -> Arc<SqlJobSpecStore> {
        let backend = CatalogStoreBackend::Sql { url: url.clone() };
        let store = SqlJobSpecStore::connect_with(backend, StoreOptions::default()).await;
        Arc::new(store.expect("catalog"))
    }

    fn catalog_file(tag: &str) -> (std::path::PathBuf, CatalogUrl) {
        let path = std::env::temp_dir().join(format!("stair-{tag}-{}.db", std::process::id()));
        let url = CatalogUrl::parse(&format!("sqlite://{}", path.display())).expect("sqlite url");
        (path, url)
    }

    #[tokio::test]
    async fn p1311_a_session_name_holds_instance_and_epoch_and_a_newer_leader_ends_the_lead() {
        let (path, url) = catalog_file("lead-name");
        let first = connect(&url).await;
        let lead = Lead::session_lead(Arc::clone(&first));
        let name = format!(
            "stair-controller/{}/{}",
            first.instance(),
            first.fence_epoch()
        );
        assert_eq!(lead.name, name);
        assert!(lead.name.len() <= 63, "{}", lead.name);
        lead.check.leads().await.expect("leads");

        let mut pg = OrgDbAdmin {
            host: "localhost".into(),
            port: 5432,
            user: "owner".into(),
            password: SecretName::parse("p1311-password").expect("secret name"),
            ssl_mode: SslMode::Disabled,
            maintenance_database: "postgres".into(),
            password_mode: PasswordMode::Verifier,
            deployment: crate::Deployment::Cloud,
            credentials: None,
            install: Arc::new(crate::NoInstallHook),
            lead: Some(lead),
        };
        // SAFETY: nextest runs each test in its own process.
        unsafe { std::env::set_var("p1311-password", "unused") };
        let config = org_pg_config(&pg, &OrgId::new("acme")).expect("config");
        assert_eq!(config.lead.expect("copied").name, name);

        let _newer = connect(&url).await;
        let lead = pg.lead.take().expect("lead");
        let err = lead.check.leads().await.expect_err("an old leader");
        assert_eq!(err.redacted_message(), "controller lead not confirmed");
        let _ = std::fs::remove_file(path);
    }

    /// V10, V11: a second epoch of one installation ends the first one's running statement, and a
    /// session the old epoch opens afterwards reaches no caller. Another installation's survives.
    #[tokio::test]
    #[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
    async fn p1311_a_second_epoch_ends_the_first_ones_statement() {
        let mine = catalog_file("lead-mine");
        let other = catalog_file("lead-other");
        let base = live_admin().await;
        let password = SecretSource::from_env()
            .resolve(&base.password)
            .expect("password");
        let led = |store: &Arc<SqlJobSpecStore>| {
            let mut pg = base.clone();
            pg.lead = Some(Lead::session_lead(Arc::clone(store)));
            pg
        };

        let first = led(&connect(&mine.1).await);
        let mut running = open(&first, &password, "postgres").await.expect("epoch 1");
        let stranger = led(&connect(&other.1).await);
        let mut untouched = open(&stranger, &password, "postgres")
            .await
            .expect("other installation");

        let second = led(&connect(&mine.1).await);
        let (ran, takeover) = tokio::join!(running.execute("SELECT pg_sleep(60)"), async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            open(&second, &password, "postgres").await
        });

        assert!(ran.is_err(), "the older statement ran to its end");
        takeover.expect("epoch 2").close().await;
        untouched
            .execute("SELECT 1")
            .await
            .expect("another installation is not ended");
        assert!(open(&first, &password, "postgres").await.is_err());
        untouched.close().await;
        for path in [mine.0, other.0] {
            let _ = std::fs::remove_file(path);
        }
    }
}
