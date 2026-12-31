// SPDX-License-Identifier: Apache-2.0
//! Sessions to the org databases (PD5).
//!
//! Each org has a bounded set of sessions, so the Table API never holds more
//! connections to a customer database than the set allows, and a pooler in
//! transaction mode sees one transaction at a time per session.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use stair_bridge::provision::org_db_secret;
use stair_bridge::table_sql::Isolation;
use stair_bridge::{
    PgConfig, PgSession, Secret, SecretError, SecretName, SecretSource, WriteError,
};
use stair_metrics::Timer;
use stair_rt::catch_unwind_async;
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};

use crate::AuthMode;
use crate::authz::{Authz, Gate};
use crate::error::TableError;
use crate::gate::Privilege;
use crate::metrics::{self, Source};
use crate::model::{OrgId, PgRelation, Principal, ResolvedTable, SecretRef};
use crate::operational::{TxnFault, classify, lost, roll_back, run_with_deadlock_rerun};
use crate::query::Bounds;

/// How [`OrgDatabases::in_transaction`] begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnMode {
    /// `BEGIN ISOLATION LEVEL READ COMMITTED`.
    ReadCommitted,
    /// `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`.
    ReadOnly,
}

/// Lets `in_transaction` see a deadlock inside `work`'s error.
pub trait TxnRetry {
    fn is_deadlock(&self) -> bool;
}

/// A gate or kernel call that fails with a plain `TableError` has no deadlock to rerun.
impl TxnRetry for TableError {
    fn is_deadlock(&self) -> bool {
        false
    }
}

/// Where an org database's connection URL comes from (P12.44 § 1.8). The Table API serves it from
/// the controller's credentials; `SecretSource` serves a name from the environment or a file.
#[async_trait]
pub trait OrgDbSecrets: Send + Sync + 'static {
    /// The `postgres://` URL for `secret`.
    async fn url(&self, secret: &SecretRef) -> Result<Secret<String>, SecretError>;

    /// A login with `secret`'s URL was refused for its password: forget what was served so the
    /// next `url` asks again (D9).
    fn refused(&self, secret: &SecretRef);
}

/// A name in the environment or a file never changes behind the process's back, so a refusal
/// has nothing to drop.
#[async_trait]
impl OrgDbSecrets for SecretSource {
    async fn url(&self, secret: &SecretRef) -> Result<Secret<String>, SecretError> {
        self.resolve(&SecretName::parse(secret.as_str())?)
    }

    fn refused(&self, _secret: &SecretRef) {}
}

pub struct OrgDatabases {
    secrets: Arc<dyn OrgDbSecrets>,
    /// Binds each lease, checks each new connection and gates a transaction's table (AM-8).
    pub(crate) gate: Arc<dyn Gate>,
    mode: AuthMode,
    sessions_per_org: usize,
    /// Whether a session keeps its prepared statements. `STAIR_TABLE_API_STATEMENT_CACHE=off`
    /// turns it off, for a pooler that does not carry prepared statements.
    keep_statements: bool,
    orgs: Mutex<HashMap<OrgId, Arc<OrgSessions>>>,
}

struct OrgSessions {
    permits: Arc<Semaphore>,
    /// Sessions that may wait for a synced table's lock at once (P12.48 ST6, PD8).
    waiting_places: Arc<Semaphore>,
    idle: Mutex<Vec<PgSession>>,
    role_ok: OnceCell<()>,
}

/// A session held for one transaction. Dropping it without [`OrgSession::release`]
/// closes the session; the permit is returned either way.
pub struct OrgSession {
    enforced: bool,
    gate: Arc<dyn Gate>,
    sessions: Arc<OrgSessions>,
    session: Option<PgSession>,
    _permit: OwnedSemaphorePermit,
}

impl OrgDatabases {
    pub fn new(secrets: impl OrgDbSecrets, mode: AuthMode) -> Self {
        // shortcut: unmeasured (S13), replace when S13 sizes it against the org database limit
        let cores = std::thread::available_parallelism().map_or(2, NonZeroUsize::get);
        Self {
            secrets: Arc::new(secrets),
            gate: Authz::open().gate,
            mode,
            sessions_per_org: cores * 2,
            keep_statements: std::env::var("STAIR_TABLE_API_STATEMENT_CACHE").as_deref()
                != Ok("off"),
            orgs: Mutex::new(HashMap::new()),
        }
    }

    /// Replaces the number of sessions of each org, two for each core. A quarter of them, at
    /// least one, may wait for a synced table. Tests use it to have the same numbers on every
    /// machine.
    pub fn with_sessions_per_org(mut self, sessions: NonZeroUsize) -> Self {
        self.sessions_per_org = sessions.get();
        self
    }

    /// Replaces the open gate, the default, with `gate`.
    pub fn with_gate(mut self, gate: Arc<dyn Gate>) -> Self {
        self.gate = gate;
        self
    }

    pub fn enforced(&self) -> bool {
        self.mode == AuthMode::Enforce
    }

    /// Waits for a free session of the table's org, reusing an idle one or
    /// connecting with the org's secret. The session carries `caller`'s binding under `enforce`.
    pub async fn session(
        &self,
        table: &ResolvedTable,
        caller: &Principal,
        bounds: &Bounds,
    ) -> Result<OrgSession, TableError> {
        let Some(relation) = table.pg_relation() else {
            tracing::error!("an org database session was asked for a Lake table");
            return Err(TableError::NotFound);
        };
        let probe = (relation.schema.as_str(), relation.table.as_str());
        self.lease(&table.org, &table.org_db_secret_ref, caller, probe, bounds)
            .await
    }

    /// A session for a call that names no table, such as a function call (P12.32). The
    /// role probe reads `stair_meta.table_api_request`, which every org database holds.
    pub async fn session_for_org(
        &self,
        org: &OrgId,
        secret: &SecretRef,
        caller: &Principal,
        bounds: &Bounds,
    ) -> Result<OrgSession, TableError> {
        self.lease(org, secret, caller, ORG_PROBE, bounds).await
    }

    /// Leases a session of the table's org (the access check), begins in `mode`, gates `asked`
    /// on the table for `caller` (nothing under `off`), runs `work`, commits on `Ok` and rolls
    /// back on `Err`. A deadlock before COMMIT is sent rolls back and
    /// runs `work` again, up to `bounds.retry_count` times, then answers `TxnConflict`. A COMMIT
    /// whose outcome is lost answers `OutcomeUnknown`. The session returns to the set only after
    /// COMMIT or ROLLBACK succeeded. The whole call, reruns included, is bounded by
    /// `bounds.request_timeout`.
    ///
    /// `work` runs plain statements; it must not issue `BEGIN`, `COMMIT` or `ROLLBACK`, and it
    /// may run more than once, so it holds no effect outside the transaction.
    pub async fn in_transaction<T, E>(
        &self,
        table: &ResolvedTable,
        caller: &Principal,
        asked: Privilege,
        bounds: &Bounds,
        mode: TxnMode,
        work: impl AsyncFnMut(&mut PgSession) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<TableError> + TxnRetry,
    {
        let Some(relation) = table.pg_relation() else {
            tracing::error!("an org database transaction was asked for a Lake table");
            return Err(E::from(TableError::NotFound));
        };
        let target = Target {
            org: &table.org,
            secret: &table.org_db_secret_ref,
            probe: (relation.schema.as_str(), relation.table.as_str()),
            gate: Some((table, asked)),
        };
        self.run(&target, caller, bounds, mode, work).await
    }

    /// The same on the org session (`org_db_secret(org)`): no table, no gate.
    pub async fn in_org<T, E>(
        &self,
        org: &OrgId,
        caller: &Principal,
        bounds: &Bounds,
        mode: TxnMode,
        work: impl AsyncFnMut(&mut PgSession) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<TableError> + TxnRetry,
    {
        let secret = SecretRef::new(org_db_secret(org.as_str()).as_str());
        let target = Target {
            org,
            secret: &secret,
            probe: ORG_PROBE,
            gate: None,
        };
        self.run(&target, caller, bounds, mode, work).await
    }

    async fn run<T, E>(
        &self,
        target: &Target<'_>,
        caller: &Principal,
        bounds: &Bounds,
        mode: TxnMode,
        work: impl AsyncFnMut(&mut PgSession) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<TableError> + TxnRetry,
    {
        let commit_sent = AtomicBool::new(false);
        let work = tokio::sync::Mutex::new(work);
        let reruns = run_with_deadlock_rerun(bounds, || {
            transaction_attempt(self, bounds, target, caller, mode, &work, &commit_sent)
        });
        match catch_unwind_async(tokio::time::timeout(bounds.request_timeout, reruns)).await {
            Ok(Ok(outcome)) => outcome.map_err(E::from).and_then(|result| result),
            Ok(Err(_)) | Err(_) => Err(E::from(lost(commit_sent.load(Ordering::SeqCst), bounds))),
        }
    }

    /// Under `enforce` the session is bound as the gate says; a caller the gate gives no binding
    /// (under the kernel, an `org:` caller and a delegated caller that skipped the agent check) is
    /// refused, never defaulted (D9, AZ-7). Under `off` the session carries no binding, so one
    /// bound by an earlier lease never reaches this one.
    async fn lease(
        &self,
        org: &OrgId,
        secret: &SecretRef,
        caller: &Principal,
        probe: (&str, &str),
        bounds: &Bounds,
    ) -> Result<OrgSession, TableError> {
        let binding = if self.enforced() {
            match self.gate.binding(caller) {
                Ok(binding) => binding,
                Err(_) => {
                    tracing::error!(org = org.as_str(), "the gate gave no binding");
                    return Err(bounds.unavailable());
                }
            }
        } else {
            None
        };
        let sessions = self.sessions_of(org);
        let waited = Timer::start();
        let permit = Arc::clone(&sessions.permits)
            .acquire_owned()
            .await
            .map_err(|_| bounds.unavailable())?;
        let idle = lock(&sessions.idle).pop();
        let source = if idle.is_some() {
            Source::Idle
        } else {
            Source::New
        };
        metrics::leased(waited, source);
        let mut session = match idle {
            Some(session) => session,
            None => self
                .connect(&sessions, org, secret, probe)
                .await
                .map_err(|error| {
                    tracing::error!(org = org.as_str(), %error, "org database session");
                    bounds.unavailable()
                })?,
        };
        session.bind(binding);
        Ok(OrgSession {
            enforced: self.enforced(),
            gate: Arc::clone(&self.gate),
            sessions,
            session: Some(session),
            _permit: permit,
        })
    }

    fn sessions_of(&self, org: &OrgId) -> Arc<OrgSessions> {
        let mut orgs = lock(&self.orgs);
        if orgs.len() >= MAX_ORGS && !orgs.contains_key(org) {
            // An entry no lease holds is rebuilt on the next use.
            orgs.retain(|_, sessions| Arc::strong_count(sessions) > 1);
        }
        let sessions = orgs.entry(org.clone()).or_insert_with(|| {
            Arc::new(OrgSessions {
                permits: Arc::new(Semaphore::new(self.sessions_per_org)),
                waiting_places: Arc::new(Semaphore::new((self.sessions_per_org / 4).max(1))),
                idle: Mutex::new(Vec::new()),
                role_ok: OnceCell::new(),
            })
        });
        Arc::clone(sessions)
    }

    async fn connect(
        &self,
        sessions: &OrgSessions,
        org: &OrgId,
        secret: &SecretRef,
        (schema, table): (&str, &str),
    ) -> Result<PgSession, ConnectError> {
        let url = self.secrets.url(secret).await?;
        let mut session = PgConfig::from_url(url.expose())?
            .connect()
            .await
            .inspect_err(|error| {
                if error.is_login_refusal() {
                    self.secrets.refused(secret);
                }
            })?;
        if self.keep_statements {
            session.cache_statements();
        }
        let org = org.as_str();
        sessions
            .role_ok
            .get_or_try_init(|| async {
                match session.probe_table_api_role(schema, table).await {
                    Ok(None) => Ok(()),
                    Ok(Some(rule)) if self.mode == AuthMode::Enforce => {
                        tracing::error!(org, rule, "table api role");
                        Err(ConnectError::Role)
                    }
                    Ok(Some(rule)) => {
                        tracing::warn!(org, rule, "table api role (auth mode off)");
                        Ok(())
                    }
                    Err(error) => Err(ConnectError::from(error)),
                }
            })
            .await?;
        if self.enforced() {
            self.gate
                .on_connect(&mut session)
                .await
                .map_err(|_| ConnectError::Gate)?;
        }
        Ok(session)
    }
}

impl OrgSession {
    pub(crate) fn db(&mut self) -> &mut PgSession {
        self.session
            .as_mut()
            .expect("the session is present until release consumes it")
    }

    /// The gate's table question under `enforce`; nothing under `off`. Call it right after
    /// `BEGIN`.
    pub(crate) async fn gate(
        &mut self,
        table: &ResolvedTable,
        caller: &Principal,
        asked: Privilege,
    ) -> Result<(), TableError> {
        if !self.enforced {
            return Ok(());
        }
        let gate = Arc::clone(&self.gate);
        gate.table(self.db(), table, caller, asked).await
    }

    /// Takes the write lock of each of `relations`, in their order, in the open transaction.
    /// Call it after the gate, and before a statement touches one of them (P12.48 ST6, PD8).
    ///
    /// With no place in `place` it does not wait. When a table is not free it rolls back,
    /// puts a waiting place in `place` and returns `false`: the caller begins, gates and calls
    /// again. With a place it waits, and gives the place back when the last lock is there.
    ///
    /// # Errors
    ///
    /// The `55P03` of a table that is not free, when no waiting place is left. The caller's
    /// mapping of a failed statement answers it as `unavailable`, and nothing is changed.
    pub(crate) async fn lock_for_write(
        &mut self,
        relations: &[PgRelation],
        place: &mut Option<OwnedSemaphorePermit>,
    ) -> Result<bool, WriteError> {
        if relations.is_empty() {
            return Ok(true);
        }
        let waits = place.is_some();
        let locked = self.db().execute(&lock_statement(relations, waits)).await;
        // A place is held only while the transaction waits.
        *place = None;
        match locked {
            Ok(_) => Ok(true),
            Err(busy) if !waits && busy.is_lock_not_available() => {
                self.db().rollback().await?;
                *place = Arc::clone(&self.sessions.waiting_places)
                    .try_acquire_owned()
                    .ok();
                if place.is_some() {
                    Ok(false)
                } else {
                    Err(busy)
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Returns the session to the set. Call it only after COMMIT or ROLLBACK
    /// succeeded.
    pub(crate) fn release(mut self) {
        if let Some(session) = self.session.take() {
            lock(&self.sessions.idle).push(session);
        }
    }
}

/// Where a transaction runs and what it asks first.
struct Target<'a> {
    org: &'a OrgId,
    secret: &'a SecretRef,
    probe: (&'a str, &'a str),
    gate: Option<(&'a ResolvedTable, Privilege)>,
}

/// Orgs whose session sets are kept; past it, sets nothing holds are dropped.
const MAX_ORGS: usize = 1024;

const ORG_PROBE: (&str, &str) = ("stair_meta", "table_api_request");

/// `LOCK TABLE` of `relations` in `ROW EXCLUSIVE` mode, the lock of a write, which a merge's
/// `EXCLUSIVE` refuses. Without `wait` it fails with `55P03` at once.
fn lock_statement(relations: &[PgRelation], wait: bool) -> String {
    let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    let tables: Vec<String> = relations
        .iter()
        .map(|r| format!("{}.{}", quoted(&r.schema), quoted(&r.table)))
        .collect();
    let nowait = if wait { "" } else { " NOWAIT" };
    format!(
        "LOCK TABLE {} IN ROW EXCLUSIVE MODE{nowait}",
        tables.join(", ")
    )
}

/// One run of `work`. The caller's own error travels inside `Ok`, so only a deadlock reruns.
async fn transaction_attempt<T, E: TxnRetry>(
    orgs: &OrgDatabases,
    bounds: &Bounds,
    target: &Target<'_>,
    caller: &Principal,
    mode: TxnMode,
    work: &tokio::sync::Mutex<impl AsyncFnMut(&mut PgSession) -> Result<T, E>>,
    commit_sent: &AtomicBool,
) -> Result<Result<T, E>, TxnFault> {
    let mut lease = orgs
        .lease(target.org, target.secret, caller, target.probe, bounds)
        .await
        .map_err(TxnFault::Refused)?;
    let db = lease.db();
    let begun = match mode {
        TxnMode::ReadCommitted => {
            db.begin_with(Isolation::ReadCommitted, bounds.statement_timeout_ms)
                .await
        }
        TxnMode::ReadOnly => {
            db.begin_repeatable_read_only(bounds.statement_timeout_ms)
                .await
        }
    };
    begun.map_err(|error| classify(error.sqlstate(), false, bounds))?;
    if let Some((table, asked)) = target.gate
        && let Err(refused) = lease.gate(table, caller, asked).await
    {
        roll_back(lease).await;
        return Err(TxnFault::Refused(refused));
    }
    let outcome = {
        let mut work = work.lock().await;
        work(lease.db()).await
    };
    match outcome {
        Ok(value) => {
            commit_sent.store(true, Ordering::SeqCst);
            match lease.db().commit().await {
                Ok(_) => {
                    lease.release();
                    Ok(Ok(value))
                }
                Err(error) => Err(classify(error.sqlstate(), true, bounds)),
            }
        }
        Err(error) => {
            roll_back(lease).await;
            if error.is_deadlock() {
                Err(TxnFault::Deadlock)
            } else {
                Ok(Err(error))
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum ConnectError {
    #[error("secret: {0}")]
    Secret(#[from] stair_bridge::SecretError),
    #[error("postgres: {0} (sqlstate {sqlstate})", sqlstate = .0.sqlstate())]
    Postgres(#[from] stair_bridge::WriteError),
    #[error("table api role")]
    Role,
    #[error("the gate refused the connection")]
    Gate,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use stair_bridge::RetryHint;
    use stair_codec::WriteMode;

    use super::*;
    use crate::model::{ColumnName, PgRelation, PhysicalTableId, SecretRef, TableName, TableShape};

    fn table(org: &str, secret: &str) -> ResolvedTable {
        ResolvedTable {
            engine_owned: false,
            org: OrgId::new(org),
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

    fn caller() -> Principal {
        Principal::user("ada", false).expect("a valid id")
    }

    #[tokio::test]
    async fn missing_secret_is_unavailable_with_the_bounds_hint() {
        let dbs = OrgDatabases::new(SecretSource::from_env(), AuthMode::Enforce);
        let bounds = Bounds {
            unavailable_retry_after: Duration::from_secs(7),
            ..Bounds::default()
        };
        let table = table("acme", "STAIR_TABLE_TEST_NO_SUCH_SECRET");
        let error = dbs
            .session(&table, &caller(), &bounds)
            .await
            .err()
            .expect("no secret");
        assert_eq!(
            error,
            TableError::Unavailable {
                retry_after: Duration::from_secs(7)
            }
        );
    }

    #[tokio::test]
    async fn a_failed_connect_returns_its_permit() {
        let dbs = OrgDatabases::new(SecretSource::from_env(), AuthMode::Enforce);
        let table = table("acme", "STAIR_TABLE_TEST_NO_SUCH_SECRET");
        for _ in 0..dbs.sessions_per_org * 2 {
            assert!(
                dbs.session(&table, &caller(), &Bounds::default())
                    .await
                    .is_err()
            );
        }
    }

    #[derive(Clone, Default)]
    struct LogBuf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuf {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            lock(&self.0).extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn gate_enforced_follows_the_mode() {
        let enforcing = OrgDatabases::new(SecretSource::from_env(), AuthMode::Enforce);
        let off = OrgDatabases::new(SecretSource::from_env(), AuthMode::Off);
        assert!(enforcing.enforced());
        assert!(!off.enforced());
    }

    /// V28: the open gate gives every caller a lease with no binding, so an `org:` caller and a
    /// delegated caller go on to connect under `enforce`.
    #[tokio::test]
    async fn gate_open_lease_connects_a_caller_with_no_binding() {
        let table = table("acme", "STAIR_TABLE_TEST_NO_SUCH_SECRET");
        let unchecked = Principal::delegated("ana", false).expect("a person");
        for caller in [Principal::org(&table.org), unchecked] {
            let buf = LogBuf::default();
            let writer = buf.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::ERROR)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            let guard = tracing::subscriber::set_default(subscriber);
            let dbs = OrgDatabases::new(SecretSource::from_env(), AuthMode::Enforce);
            let error = dbs
                .session(&table, &caller, &Bounds::default())
                .await
                .err()
                .expect("no secret");
            drop(guard);
            assert!(matches!(error, TableError::Unavailable { .. }));
            let log = String::from_utf8(lock(&buf.0).clone()).expect("utf8");
            assert!(log.contains("org database session"), "{log}");
            assert!(!log.contains("no binding"), "{log}");
        }
    }

    /// Serves one fixed URL and records each `refused` call.
    struct FixedUrl {
        url: String,
        refused: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl OrgDbSecrets for FixedUrl {
        async fn url(&self, _: &SecretRef) -> Result<Secret<String>, SecretError> {
            Ok(Secret::new(self.url.clone()))
        }

        fn refused(&self, secret: &SecretRef) {
            lock(&self.refused).push(secret.as_str().to_owned());
        }
    }

    /// A server that answers every startup with a fatal error carrying `sqlstate`.
    async fn refusing_server(sqlstate: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let mut startup = [0u8; 512];
                let _ = socket.read(&mut startup).await;
                let mut fields = Vec::new();
                for (tag, text) in [(b'S', "FATAL"), (b'C', sqlstate), (b'M', "refused")] {
                    fields.push(tag);
                    fields.extend_from_slice(text.as_bytes());
                    fields.push(0);
                }
                fields.push(0);
                let mut reply = vec![b'E'];
                reply.extend_from_slice(
                    &u32::try_from(fields.len() + 4).expect("len").to_be_bytes(),
                );
                reply.extend_from_slice(&fields);
                let _ = socket.write_all(&reply).await;
            }
        });
        format!("postgres://role:pw@127.0.0.1:{port}/db?sslmode=disable")
    }

    async fn refused_after_connect(sqlstate: &'static str) -> Vec<String> {
        let refused = Arc::new(Mutex::new(Vec::new()));
        let secrets = FixedUrl {
            url: refusing_server(sqlstate).await,
            refused: Arc::clone(&refused),
        };
        let dbs = OrgDatabases::new(secrets, AuthMode::Off);
        let table = table("acme", "pg-stair_acme_table_api");
        let error = dbs.session(&table, &caller(), &Bounds::default()).await;
        assert!(error.is_err(), "the server refuses every connection");
        lock(&refused).clone()
    }

    #[tokio::test]
    async fn org_db_secrets_a_password_refusal_calls_refused_once_with_the_secret() {
        for sqlstate in ["28P01", "28000"] {
            assert_eq!(
                refused_after_connect(sqlstate).await,
                ["pg-stair_acme_table_api"],
                "{sqlstate}"
            );
        }
    }

    #[tokio::test]
    async fn org_db_secrets_another_connect_failure_never_calls_refused() {
        for sqlstate in ["3D000", "53300"] {
            assert!(
                refused_after_connect(sqlstate).await.is_empty(),
                "{sqlstate}"
            );
        }
    }

    #[test]
    fn waiting_place_the_lock_statement_quotes_each_relation() {
        let relation = |table: &str| PgRelation {
            schema: "public".into(),
            table: table.into(),
        };
        let relations = [relation("a"), relation("b\"; DROP TABLE c; --")];
        assert_eq!(
            lock_statement(&relations, false),
            "LOCK TABLE \"public\".\"a\", \"public\".\"b\"\"; DROP TABLE c; --\" \
             IN ROW EXCLUSIVE MODE NOWAIT"
        );
        assert!(lock_statement(&relations, true).ends_with("IN ROW EXCLUSIVE MODE"));
    }

    #[test]
    fn a_failed_kernel_probe_logs_its_sqlstate() {
        let write =
            stair_bridge::WriteError::test_driver("3F000", RetryHint::Permanent, "internal");
        let text = ConnectError::from(write).to_string();
        assert_eq!(text, "postgres: internal (sqlstate 3F000)");
    }
}
