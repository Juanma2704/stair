// SPDX-License-Identifier: Apache-2.0
//! The two `ChangeLogs` this process can run (D-PG1, PD4): one deployment-wide log, or one `PgLog` per org.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use reqwest::Url;
use stair_bridge::{
    PgConfig, PgLog, PgLogConfig, PgLogError, Secret, SecretError, SecretName, SecretSource,
    WriteError,
};
use stair_control::CredentialClient;
use stair_log::LogAppend;
use stair_table::{
    ChangeLogs, LogFormat, OrgDbSecrets, OrgId, ResolvedTable, SecretRef, TableError,
};
use tokio::sync::OnceCell;

/// One log for every table: the `KafkaLog` of a `kafka` deployment.
pub struct SharedLog {
    log: Arc<dyn LogAppend>,
    format: LogFormat,
}

impl SharedLog {
    pub fn new(log: Arc<dyn LogAppend>, format: LogFormat) -> Self {
        Self { log, format }
    }
}

#[async_trait]
impl ChangeLogs for SharedLog {
    async fn log_for(&self, _: &ResolvedTable) -> Result<Arc<dyn LogAppend>, TableError> {
        Ok(Arc::clone(&self.log))
    }

    fn format(&self) -> LogFormat {
        self.format
    }
}

/// Boot check for a `pg` deployment: the `STAIR_PGLOG_*` settings are deployment-wide, so a
/// missing or malformed one is permanent and stops the process instead of failing every write.
/// Without a Lake engine (`lake_on` false) nothing writes the log, so nothing is checked (A3-D4).
/// The org database is a placeholder; `PgLogConfig::from_env` never reads it.
pub fn check_pglog_env(secrets: &SecretSource, lake_on: bool) -> Result<(), PgLogError> {
    if !lake_on {
        return Ok(());
    }
    let database = PgConfig::from_url("postgres://boot@localhost/boot")
        .expect("the placeholder url is well formed");
    PgLogConfig::from_env(database, secrets).map(drop)
}

/// The org Postgres every `_table_api` role connects to: the process environment names it
/// (`STAIR_ORG_PG_HOST`, `_PORT`, `_SSLMODE`; the controller's spelling of the mode).
#[derive(Clone)]
struct OrgEndpoint {
    host: String,
    port: String,
    sslmode: &'static str,
}

impl OrgEndpoint {
    /// `None` for an empty host or one that would break the URL, a port that is not a `u16`,
    /// and a mode other than `disabled` or `required`.
    fn new(host: &str, port: &str, sslmode: &str) -> Option<Self> {
        let sslmode = match sslmode {
            "disabled" => "disable",
            "required" => "require",
            _ => return None,
        };
        if host.is_empty() || host.contains(['@', ':', '/', '?']) || port.parse::<u16>().is_err() {
            return None;
        }
        Some(Self {
            host: host.to_owned(),
            port: port.to_owned(),
            sslmode,
        })
    }

    fn from_env() -> Option<Self> {
        let env = |key: &str| std::env::var(key).ok();
        let port = env("STAIR_ORG_PG_PORT").unwrap_or_else(|| "5432".to_owned());
        Self::new(
            &env("STAIR_ORG_PG_HOST")?,
            &port,
            &env("STAIR_ORG_PG_SSLMODE")?,
        )
    }

    /// The URL of `role` (`<database>_table_api`, database named by the role), or `None` for
    /// another kind of role. The password is percent-encoded: a character that is not a letter
    /// or a digit never changes which host the URL names.
    fn url(&self, role: &str, password: &str) -> Option<String> {
        let database = role.strip_suffix("_table_api")?;
        let mut url = Url::parse("postgres://placeholder/").ok()?;
        url.set_host(Some(&self.host)).ok()?;
        url.set_port(Some(self.port.parse().ok()?)).ok()?;
        url.set_username(role).ok()?;
        url.set_password(Some(password)).ok()?;
        url.set_path(database);
        url.set_query(Some(&format!("sslmode={}", self.sslmode)));
        Some(url.into())
    }
}

/// Org database URLs for this process (P12.44 D9): the password of a `pg-stair_*` role comes
/// from the controller, behind the org endpoint above. Any other name is a customer's URL and
/// goes to `SecretSource`.
#[derive(Clone)]
pub struct OrgSecrets {
    credentials: CredentialClient,
    endpoint: Option<OrgEndpoint>,
    customer: SecretSource,
}

impl OrgSecrets {
    pub fn from_env(credentials: CredentialClient, customer: SecretSource) -> Self {
        Self {
            credentials,
            endpoint: OrgEndpoint::from_env(),
            customer,
        }
    }
}

#[async_trait]
impl OrgDbSecrets for OrgSecrets {
    async fn url(&self, secret: &SecretRef) -> Result<Secret<String>, SecretError> {
        let name = SecretName::parse(secret.as_str())?;
        let Some(fetched) = self.credentials.role_password(name.as_str()).await else {
            return self.customer.url(secret).await;
        };
        let not_found = || SecretError::NotFound { name: name.clone() };
        let password = fetched.map_err(|error| {
            tracing::warn!(secret = name.as_str(), %error, "the controller did not serve a role password");
            not_found()
        })?;
        let url = name
            .as_str()
            .strip_prefix("pg-")
            .zip(self.endpoint.as_ref())
            .and_then(|(role, endpoint)| endpoint.url(role, password.expose()));
        url.map(Secret::new).ok_or_else(not_found)
    }

    fn refused(&self, secret: &SecretRef) {
        self.credentials.refused(secret.as_str());
    }
}

/// One `PgLog` per org, connected on the org's first Lake write (PD4). The org database comes
/// from the table's `org_db_secret_ref`, as `OrgDatabases` resolves it.
pub struct OrgPgLogs {
    secrets: SecretSource,
    urls: Arc<dyn OrgDbSecrets>,
    retry_after: Duration,
    orgs: Mutex<HashMap<OrgId, Arc<OnceCell<Arc<PgLog>>>>>,
}

impl OrgPgLogs {
    /// Org database URLs from `secrets`, as `SecretSource` names them.
    pub fn new(secrets: SecretSource, retry_after: Duration) -> Self {
        Self {
            urls: Arc::new(secrets.clone()),
            secrets,
            retry_after,
            orgs: Mutex::new(HashMap::new()),
        }
    }

    /// Org database URLs from `urls` instead.
    #[must_use]
    pub fn with_urls(mut self, urls: impl OrgDbSecrets) -> Self {
        self.urls = Arc::new(urls);
        self
    }

    async fn connect(&self, table: &ResolvedTable) -> Result<Arc<PgLog>, BuildError> {
        let started = std::time::Instant::now();
        let secret = &table.org_db_secret_ref;
        let url = self.urls.url(secret).await?;
        let database = PgConfig::from_url(url.expose())?;
        let config = PgLogConfig::from_env(database, &self.secrets)?;
        let log = PgLog::connect(config).await.inspect_err(|error| {
            if matches!(error, PgLogError::LoginRefused) {
                self.urls.refused(secret);
            }
        })?;
        tracing::info!(
            org = table.org.as_str(),
            elapsed_ms = started.elapsed().as_millis(),
            "org pglog connected"
        );
        Ok(Arc::new(log))
    }
}

#[async_trait]
impl ChangeLogs for OrgPgLogs {
    async fn log_for(&self, table: &ResolvedTable) -> Result<Arc<dyn LogAppend>, TableError> {
        let unavailable = || TableError::Unavailable {
            retry_after: self.retry_after,
        };
        let slot = {
            let mut orgs = self.orgs.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(orgs.entry(table.org.clone()).or_default())
        };
        let log = slot
            .get_or_try_init(|| self.connect(table))
            .await
            .map_err(|error| {
                tracing::error!(org = table.org.as_str(), %error, "org pglog");
                unavailable()
            })?;
        if log.login_refused() {
            // A re-key changed the password: forget the log and the served URL, and the next
            // write connects with the new one (PD7).
            let mut orgs = self.orgs.lock().unwrap_or_else(PoisonError::into_inner);
            if orgs
                .get(&table.org)
                .is_some_and(|held| Arc::ptr_eq(held, &slot))
            {
                orgs.remove(&table.org);
            }
            drop(orgs);
            self.urls.refused(&table.org_db_secret_ref);
            return Err(unavailable());
        }
        Ok(Arc::clone(log) as Arc<dyn LogAppend>)
    }

    fn format(&self) -> LogFormat {
        LogFormat::PG_1
    }
}

#[derive(Debug, thiserror::Error)]
enum BuildError {
    #[error("secret: {0}")]
    Secret(#[from] SecretError),
    #[error("database url: {0}")]
    Url(#[from] WriteError),
    #[error("pglog: {0}")]
    PgLog(#[from] PgLogError),
}

#[cfg(test)]
mod tests {
    use stair_codec::WriteMode;
    use stair_log::MemLog;
    use stair_table::{ColumnName, PgRelation, PhysicalTableId, SecretRef, TableName, TableShape};

    use super::*;

    fn table(secret: &str) -> ResolvedTable {
        ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new("orders"),
            physical: PhysicalTableId::new("p"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 1,
            columns: Vec::new(),
            key: vec![ColumnName::new("id")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: "public".into(),
                    table: "orders".into(),
                },
                mirrored: false,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new(secret),
            kafka_secret_ref: None,
        }
    }

    use crate::tokens::fake::FakeControl;

    const TABLE_API: &str = "pg-stair_acme_table_api";

    async fn org_secrets(control: &FakeControl, customer: SecretSource) -> OrgSecrets {
        OrgSecrets {
            credentials: control.client().await,
            endpoint: OrgEndpoint::new("db.internal", "6432", "required"),
            customer,
        }
    }

    #[tokio::test]
    async fn org_db_secrets_a_stair_role_url_holds_the_controllers_password_and_the_org_endpoint() {
        let control = FakeControl::default();
        let secrets = org_secrets(&control, SecretSource::with_root("/nonexistent")).await;

        let url = secrets.url(&SecretRef::new(TABLE_API)).await.expect("url");

        assert_eq!(
            url.expose(),
            "postgres://stair_acme_table_api:pw-stair_acme_table_api@db.internal:6432/stair_acme?sslmode=require"
        );
        secrets
            .url(&SecretRef::new(TABLE_API))
            .await
            .expect("cached");
        assert_eq!(control.role_calls(), 1, "the second call is the cache's");
    }

    #[tokio::test]
    async fn org_db_secrets_refused_drops_the_password_so_the_next_url_asks_again() {
        let control = FakeControl::default();
        let secrets = org_secrets(&control, SecretSource::with_root("/nonexistent")).await;
        let secret = SecretRef::new(TABLE_API);

        secrets.url(&secret).await.expect("url");
        secrets.refused(&secret);
        secrets.url(&secret).await.expect("url again");

        assert_eq!(control.role_calls(), 2);
    }

    #[tokio::test]
    async fn org_db_secrets_a_customer_name_goes_to_the_secret_source_and_never_to_the_controller()
    {
        let dir = std::env::temp_dir().join(format!("org-secrets-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("pg-customer-url"), "postgres://c:p@h/d\n").expect("secret");
        let control = FakeControl::default();
        let secrets = org_secrets(&control, SecretSource::with_root(&dir)).await;

        let url = secrets
            .url(&SecretRef::new("pg-customer-url"))
            .await
            .expect("url");

        assert_eq!(url.expose(), "postgres://c:p@h/d");
        assert_eq!(control.role_calls(), 0);
    }

    #[tokio::test]
    async fn org_db_secrets_no_usable_endpoint_or_a_non_table_api_role_is_not_found() {
        let control = FakeControl::default();
        let mut secrets = org_secrets(&control, SecretSource::with_root("/nonexistent")).await;
        let writer = secrets.url(&SecretRef::new("pg-stair_acme_writer")).await;
        assert!(matches!(writer, Err(SecretError::NotFound { .. })));
        secrets.endpoint = None;
        let bare = secrets.url(&SecretRef::new(TABLE_API)).await;
        assert!(matches!(bare, Err(SecretError::NotFound { .. })));
    }

    #[test]
    fn org_db_secrets_a_password_cannot_change_the_host_of_the_url() {
        let endpoint = OrgEndpoint::new("db.internal", "6432", "required").expect("endpoint");

        let url = endpoint
            .url("stair_acme_table_api", "p@evil.example/x:y?z")
            .expect("url");

        let parsed = PgConfig::from_url(&url).expect("parses");
        assert_eq!(parsed.host, "db.internal");
        assert_eq!(parsed.password.expose(), "p@evil.example/x:y?z");
    }

    #[test]
    fn org_db_secrets_the_endpoint_refuses_a_host_that_would_break_the_url() {
        assert!(OrgEndpoint::new("db", "5432", "disabled").is_some());
        for (host, port, mode) in [
            ("", "5432", "disabled"),
            ("db:1", "5432", "disabled"),
            ("a@db", "5432", "disabled"),
            ("db", "70000", "disabled"),
            ("db", "5432", "prefer"),
        ] {
            assert!(
                OrgEndpoint::new(host, port, mode).is_none(),
                "{host} {port} {mode}"
            );
        }
    }

    #[test]
    fn wire_logs_shared_log_reports_the_format_it_was_built_with() {
        let kafka = SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::KAFKA_1);
        let mem = SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1);

        assert_eq!(kafka.format(), LogFormat::KAFKA_1);
        assert_eq!(mem.format(), LogFormat::MEM_1);
    }

    #[test]
    fn wire_logs_org_pg_logs_report_the_pg_format() {
        let logs = OrgPgLogs::new(SecretSource::from_env(), Duration::from_secs(1));

        assert_eq!(logs.format(), LogFormat::PG_1);
    }

    #[test]
    fn wire_logs_boot_check_names_the_missing_setting() {
        // The test environment sets no STAIR_PGLOG_BUCKET (live tests run in their own process).
        if std::env::var_os("STAIR_PGLOG_BUCKET").is_some() {
            return;
        }
        let error = check_pglog_env(&SecretSource::from_env(), true).expect_err("no bucket");

        assert!(error.to_string().contains("STAIR_PGLOG_BUCKET"), "{error}");
    }

    #[tokio::test]
    async fn wire_logs_a_missing_org_secret_is_unavailable_with_the_hint_and_does_not_panic() {
        let logs = OrgPgLogs::new(SecretSource::from_env(), Duration::from_secs(7));
        let table = table("STAIR_TABLE_API_TEST_NO_SUCH_SECRET");

        for _ in 0..2 {
            let error = logs.log_for(&table).await.err().expect("no secret");

            assert_eq!(
                error,
                TableError::Unavailable {
                    retry_after: Duration::from_secs(7)
                }
            );
        }
    }
}
