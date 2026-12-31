// SPDX-License-Identifier: Apache-2.0
//! Postgres backend — session advisory lock for single-writer. Shared trait
//! bodies live in [`super::backend`].

use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::Connection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions};

use super::backend::{
    SqlBackend, applied_plan_forget, applied_plan_load, applied_plan_put, check_fence,
    fetch_all_rows, transactional_apply,
};
use super::mapping::CatalogRows;
use crate::db::tx::{FENCE_TAKEOVER, Lost, LostReason};
use crate::db::{PG_BEGIN_WRITE, PG_FENCE_SHARE, Pool};
use crate::plan::Applied;
use crate::{
    AppliedPlanError, ApplyError, BackendError, CatalogUrl, DesiredState, JobSpecMutation,
    Namespace, Revision, StoreOptions,
};

/// Stable key for accidental double-start guard — not leader election.
const ADVISORY_LOCK_KEY: i64 = 0x434f_534d_4f53; // ASCII "STAIR"

/// D1: Postgres ends a catalog transaction that waits this long for its next
/// statement, and with it the row locks of a silent controller.
pub(crate) const IDLE_IN_TRANSACTION_LIMIT: (&str, &str) =
    ("idle_in_transaction_session_timeout", "10s");

/// D1: the same for the whole lock session, which the probe queries every
/// `lock_probe_interval`; that interval must stay under this. No pool gets this
/// limit: a pool keeps idle sessions on purpose.
const SET_LOCK_IDLE_LIMIT: &str = "SET idle_session_timeout = '10s'";

/// Whether `_sqlx_migrations`, `org_document` and `org_record` exist, in that order.
pub(crate) const RELEASE_TABLES: &str = "SELECT to_regclass('_sqlx_migrations') IS NOT NULL, \
     to_regclass('org_document') IS NOT NULL, to_regclass('org_record') IS NOT NULL";

pub(super) struct PostgresDb {
    pool: PgPool,
    /// The probe task owns the advisory-lock connection for the store
    /// lifetime; a pooled connection would drop the lock on recycle.
    lock_probe: tokio::task::JoinHandle<()>,
}

impl Drop for PostgresDb {
    fn drop(&mut self) {
        self.lock_probe.abort();
    }
}

impl PostgresDb {
    pub(super) async fn connect(
        url: &CatalogUrl,
        authority: &StoreOptions,
        lost: Lost,
    ) -> Result<Self, BackendError> {
        if let Err(bound) = authority.check_bounds() {
            return Err(BackendError::new(format!(
                "catalog store option {bound} must be greater than zero"
            )));
        }
        let base = connect_options(url)?;
        let (lock_conn, options) =
            open_lock_connection(&base, authority.dead_session_after, |options| async move {
                PgConnection::connect_with(&options).await
            })
            .await?;
        // Before the lock: the lock session is silent from the lock until the
        // probe starts, so nothing slow may sit between the two.
        let pool = PgPoolOptions::new()
            .connect_with(options)
            .await
            .map_err(|e| {
                BackendError::from_source("failed to connect to postgres catalog store", e)
            })?;
        let lock_conn = take_advisory_lock(lock_conn, authority.lock_probe_deadline).await?;
        let lock_probe = tokio::spawn(probe_lock_session(
            lock_conn,
            authority.lock_probe_interval,
            authority.lock_probe_deadline,
            lost,
        ));

        Ok(Self { pool, lock_probe })
    }
}

/// D19: a dead lock session (error, closed connection, or no reply within
/// `deadline`) means another owner may take over, so raise `lost` and stop.
async fn probe_lock_session(
    mut lock_conn: PgConnection,
    interval: Duration,
    deadline: Duration,
    lost: Lost,
) {
    loop {
        tokio::time::sleep(interval).await;
        let probe = sqlx::query("SELECT 1").execute(&mut lock_conn);
        match tokio::time::timeout(deadline, probe).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                tracing::error!(%error, "catalog lock session probe failed");
                lost.raise(LostReason::LockSession);
                return;
            }
            Err(_) => {
                tracing::error!(
                    deadline_ms = millis(deadline),
                    "catalog lock session probe got no reply within its deadline"
                );
                lost.raise(LostReason::LockSession);
                return;
            }
        }
    }
}

pub(crate) fn connect_options(url: &CatalogUrl) -> Result<PgConnectOptions, BackendError> {
    let parsed = PgConnectOptions::from_str(url.dsn())
        .map_err(|e| BackendError::from_source("invalid postgres catalog url", e))?;
    Ok(match url.password() {
        Some(secret) => parsed.password(secret.expose()),
        None => parsed,
    })
}

/// C1: server-side settings that make Postgres drop the session of a client
/// that went silent without closing its connection (a NAT or load-balancer
/// drop, a paused VM, a partition) after about `dead_session_after`, which
/// releases the advisory lock and any row lock the session held. With Linux
/// defaults that takes about two hours. The settings travel as startup
/// options, appended to any `options` the URL already carries, so the lock
/// connection and every pooled connection get them.
///
/// Keepalives: first probe after half the bound, then one a second until the
/// bound; `tcp_user_timeout` also bounds a session whose sent data stays
/// unacknowledged. Over a Unix socket the server ignores all four, which is
/// harmless: a local peer cannot go half-open.
fn bounded_options(
    base: &PgConnectOptions,
    dead_session_after: Duration,
    with_user_timeout: bool,
) -> PgConnectOptions {
    let secs = dead_session_after
        .as_secs()
        .saturating_add(u64::from(dead_session_after.subsec_nanos() > 0))
        .max(2);
    let idle = secs / 2;
    let count = secs - idle;
    let mut settings = vec![
        ("tcp_keepalives_idle", idle),
        ("tcp_keepalives_interval", 1),
        ("tcp_keepalives_count", count),
    ];
    if with_user_timeout {
        settings.push(("tcp_user_timeout", secs.saturating_mul(1000)));
    }
    base.clone()
        .options(settings)
        .options([IDLE_IN_TRANSACTION_LIMIT])
}

/// Opens the lock connection with [`bounded_options`]. A server on a platform
/// without `TCP_USER_TIMEOUT` refuses that setting; then connect again without
/// it and warn once: the keepalives alone still bound the session. Returns
/// the connection and the options the pool must use.
async fn open_lock_connection<C, F, Fut>(
    base: &PgConnectOptions,
    dead_session_after: Duration,
    connect: F,
) -> Result<(C, PgConnectOptions), BackendError>
where
    F: Fn(PgConnectOptions) -> Fut,
    Fut: Future<Output = Result<C, sqlx::Error>>,
{
    let options = bounded_options(base, dead_session_after, true);
    match connect(options.clone()).await {
        Ok(conn) => Ok((conn, options)),
        Err(error) if refuses_user_timeout(&error) => {
            tracing::warn!(
                setting = "tcp_user_timeout",
                "catalog server refused tcp_user_timeout; connecting without it, the TCP \
                 keepalives alone still bound a dead catalog session"
            );
            let options = bounded_options(base, dead_session_after, false);
            let conn = connect(options.clone()).await.map_err(lock_connect_error)?;
            Ok((conn, options))
        }
        Err(error) => Err(lock_connect_error(error)),
    }
}

fn lock_connect_error(error: sqlx::Error) -> BackendError {
    BackendError::from_source("failed to open catalog advisory-lock connection", error)
}

/// The server rejected the `tcp_user_timeout` startup option.
fn refuses_user_timeout(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .is_some_and(|db| db.message().contains("tcp_user_timeout"))
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The source of the error a connect returns when another session holds the
/// catalog advisory lock, so a caller can tell it apart and wait (RG-1, see
/// [`crate::SqlJobSpecStore::is_lock_held`]).
#[derive(Debug)]
pub(crate) struct LockHeld;

impl std::fmt::Display for LockHeld {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the catalog advisory lock is held by another session")
    }
}

impl std::error::Error for LockHeld {}

/// Take the advisory lock and bound the session's silence, or refuse: another session holding it is another
/// controller, or a dead session Postgres has not dropped yet (see
/// [`bounded_options`]). The refusal carries [`LockHeld`], so a controller
/// can wait as a standby (RG-1) while other callers, such as `rekey`, still
/// fail fast. The try has the probe deadline; no reply within it is an
/// unreachable server, as a failed probe is.
async fn take_advisory_lock(
    mut conn: PgConnection,
    deadline: Duration,
) -> Result<PgConnection, BackendError> {
    let attempt = async {
        sqlx::query(SET_LOCK_IDLE_LIMIT).execute(&mut conn).await?;
        sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(ADVISORY_LOCK_KEY)
            .fetch_one(&mut conn)
            .await
    };
    let acquired: bool = match tokio::time::timeout(deadline, attempt).await {
        Ok(Ok(acquired)) => acquired,
        Ok(Err(e)) => {
            return Err(BackendError::from_source(
                "failed to take catalog advisory lock",
                e,
            ));
        }
        Err(_) => {
            return Err(BackendError::from_source(
                "catalog advisory lock try got no reply within the probe deadline",
                std::io::Error::from(std::io::ErrorKind::TimedOut),
            ));
        }
    };

    if !acquired {
        return Err(BackendError::from_source(
            "catalog advisory lock already held — another stair-controller is writing this \
             database",
            LockHeld,
        ));
    }

    Ok(conn)
}

#[async_trait]
impl SqlBackend for PostgresDb {
    fn pool(&self) -> Pool {
        Pool::Pg(self.pool.clone())
    }

    async fn migrate(&self) -> Result<(), BackendError> {
        crate::backend::MIGRATOR
            .run(&self.pool)
            .await
            .map_err(|e| BackendError::from_source("failed to run catalog migrations", e))
    }

    async fn fetch_all_rows(&self) -> Result<CatalogRows, BackendError> {
        fetch_all_rows!(&self.pool)
    }

    async fn transactional_apply(
        &self,
        epoch: i64,
        ns: &Namespace,
        expected: Option<Revision>,
        mutation: JobSpecMutation,
        state: &DesiredState,
    ) -> Result<Applied, ApplyError> {
        let mut tx = self
            .pool
            .begin_with(PG_BEGIN_WRITE)
            .await
            .map_err(crate::backend::err::begin)?;
        check_fence!(
            tx,
            PG_FENCE_SHARE,
            epoch,
            crate::backend::err::fence,
            ApplyError::Fenced
        );
        if matches!(
            mutation,
            JobSpecMutation::ReservePipelineIds(_) | JobSpecMutation::CreatePipeline { .. }
        ) {
            sqlx::query("LOCK TABLE pipeline_reservation IN EXCLUSIVE MODE")
                .execute(&mut *tx)
                .await
                .map_err(crate::backend::err::begin)?;
        }
        transactional_apply!(tx, ns, expected, mutation, state)
    }

    async fn applied_plan_load(&self) -> Result<Vec<(i64, String)>, BackendError> {
        applied_plan_load!(&self.pool)
    }

    async fn applied_plan_put(
        &self,
        epoch: i64,
        pipeline_id: i64,
        config: &str,
    ) -> Result<(), AppliedPlanError> {
        let mut tx = self
            .pool
            .begin_with(PG_BEGIN_WRITE)
            .await
            .map_err(crate::backend::err::applied_plan)?;
        check_fence!(
            tx,
            PG_FENCE_SHARE,
            epoch,
            crate::backend::err::applied_plan,
            AppliedPlanError::Fenced
        );
        applied_plan_put!(tx, pipeline_id, config)
    }

    async fn applied_plan_forget(
        &self,
        epoch: i64,
        pipeline_id: i64,
    ) -> Result<(), AppliedPlanError> {
        let mut tx = self
            .pool
            .begin_with(PG_BEGIN_WRITE)
            .await
            .map_err(crate::backend::err::applied_plan)?;
        check_fence!(
            tx,
            PG_FENCE_SHARE,
            epoch,
            crate::backend::err::applied_plan,
            AppliedPlanError::Fenced
        );
        applied_plan_forget!(tx, pipeline_id)
    }

    async fn fence_takeover(&self, new_instance: &str) -> Result<(i64, String), BackendError> {
        sqlx::query_as(FENCE_TAKEOVER)
            .bind(new_instance)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| BackendError::from_source("failed to take over the owner fence", e))
    }
}

#[cfg(test)]
mod tests {
    //! RV1 and RV4 (resilience R1). The live rows RV2 and RV3 are in
    //! `tests/dead_session.rs`.

    use std::borrow::Cow;
    use std::sync::{Arc, Mutex};

    use sqlx::error::{DatabaseError, ErrorKind};

    use super::*;

    fn base(url: &str) -> PgConnectOptions {
        PgConnectOptions::from_str(url).expect("valid url")
    }

    fn settings(options: &PgConnectOptions) -> String {
        options.get_options().unwrap_or_default().to_owned()
    }

    #[test]
    fn lock_held_is_told_apart_from_unreachable() {
        let held = BackendError::from_source("catalog advisory lock already held", LockHeld);
        assert!(crate::SqlJobSpecStore::is_lock_held(&held));
        assert!(!crate::SqlJobSpecStore::is_unreachable(&held));
        let refused = BackendError::from_source(
            "x",
            std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
        );
        assert!(!crate::SqlJobSpecStore::is_lock_held(&refused));
        assert!(crate::SqlJobSpecStore::is_unreachable(&refused));
    }

    #[test]
    fn dead_session_default_bound_sets_all_four() {
        let options = bounded_options(
            &base("postgres://u@db.example/catalog"),
            StoreOptions::default().dead_session_after,
            true,
        );
        assert_eq!(
            settings(&options),
            "-c tcp_keepalives_idle=5 -c tcp_keepalives_interval=1 -c tcp_keepalives_count=5 \
             -c tcp_user_timeout=10000 -c idle_in_transaction_session_timeout=10s"
        );
    }

    #[test]
    fn dead_session_custom_bound_is_applied() {
        let url = base("postgres://u@db.example/catalog");
        let thirty = settings(&bounded_options(&url, Duration::from_secs(30), true));
        assert_eq!(
            thirty,
            "-c tcp_keepalives_idle=15 -c tcp_keepalives_interval=1 -c tcp_keepalives_count=15 \
             -c tcp_user_timeout=30000 -c idle_in_transaction_session_timeout=10s"
        );
        // Sub-second and one-second bounds round up to the 2 s floor.
        for small in [Duration::from_millis(300), Duration::from_secs(1)] {
            assert_eq!(
                settings(&bounded_options(&url, small, true)),
                "-c tcp_keepalives_idle=1 -c tcp_keepalives_interval=1 \
                 -c tcp_keepalives_count=1 -c tcp_user_timeout=2000 \
                 -c idle_in_transaction_session_timeout=10s"
            );
        }
        // 7.5 s rounds up to 8 s.
        assert_eq!(
            settings(&bounded_options(&url, Duration::from_millis(7500), true)),
            "-c tcp_keepalives_idle=4 -c tcp_keepalives_interval=1 -c tcp_keepalives_count=4 \
             -c tcp_user_timeout=8000 -c idle_in_transaction_session_timeout=10s"
        );
    }

    #[test]
    fn dead_session_url_options_are_kept() {
        let options = bounded_options(
            &base("postgres://u@db.example/catalog?options=-c%20statement_timeout%3D5000"),
            Duration::from_secs(10),
            true,
        );
        let got = settings(&options);
        assert!(got.starts_with("-c statement_timeout=5000 "), "{got}");
        for expected in [
            "-c tcp_keepalives_idle=5",
            "-c tcp_keepalives_interval=1",
            "-c tcp_keepalives_count=5",
            "-c tcp_user_timeout=10000",
        ] {
            assert!(got.contains(expected), "{expected} missing from {got}");
        }
    }

    #[tokio::test]
    async fn dead_session_lock_and_pool_get_the_same_options() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let (_conn, pool_options) = open_lock_connection(
            &base("postgres://u@db.example/catalog"),
            Duration::from_secs(10),
            |options| {
                let record = Arc::clone(&record);
                async move {
                    record.lock().expect("lock").push(settings(&options));
                    Ok::<_, sqlx::Error>(())
                }
            },
        )
        .await
        .expect("connects");
        let seen = seen.lock().expect("lock");
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0], settings(&pool_options));
        assert!(seen[0].contains("-c tcp_user_timeout=10000"));
    }

    /// RV4: the server refuses `tcp_user_timeout`; connect again without it,
    /// keep the keepalives, give the pool the same options and warn once.
    #[tokio::test]
    async fn dead_session_refused_user_timeout_falls_back_with_one_warn() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let _guard =
            tracing::dispatcher::set_default(&tracing::Dispatch::new(Capture(Arc::clone(&events))));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);

        let (_conn, pool_options) = open_lock_connection(
            &base("postgres://u:secret@db.example/catalog"),
            Duration::from_secs(10),
            |options| {
                let record = Arc::clone(&record);
                async move {
                    let got = settings(&options);
                    record.lock().expect("lock").push(got.clone());
                    if got.contains("tcp_user_timeout") {
                        Err(sqlx::Error::Database(Box::new(Refused)))
                    } else {
                        Ok(())
                    }
                }
            },
        )
        .await
        .expect("connects without tcp_user_timeout");

        let seen = seen.lock().expect("lock");
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert!(!seen[1].contains("tcp_user_timeout"), "{}", seen[1]);
        assert!(seen[1].contains("-c tcp_keepalives_count=5"), "{}", seen[1]);
        assert_eq!(seen[1], settings(&pool_options));

        let events = events.lock().expect("lock");
        let warns: Vec<_> = events
            .iter()
            .filter(|(level, _)| *level == tracing::Level::WARN)
            .collect();
        assert_eq!(warns.len(), 1, "{events:?}");
        let line = &warns[0].1;
        assert!(line.contains("tcp_user_timeout"), "{line}");
        assert!(line.contains("keepalives"), "{line}");
        assert!(
            !line.contains("secret") && !line.contains("db.example"),
            "{line}"
        );
    }

    #[tokio::test]
    async fn dead_session_other_connect_errors_are_not_retried() {
        let calls = Arc::new(Mutex::new(0));
        let count = Arc::clone(&calls);
        let result = open_lock_connection(
            &base("postgres://u@db.example/catalog"),
            Duration::from_secs(10),
            |_options| {
                let count = Arc::clone(&count);
                async move {
                    *count.lock().expect("lock") += 1;
                    Err::<(), _>(sqlx::Error::PoolTimedOut)
                }
            },
        )
        .await;
        assert!(result.is_err());
        assert_eq!(*calls.lock().expect("lock"), 1);
    }

    /// What Postgres raises for a setting the platform cannot apply.
    #[derive(Debug)]
    struct Refused;

    impl std::fmt::Display for Refused {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.message())
        }
    }

    impl std::error::Error for Refused {}

    impl DatabaseError for Refused {
        fn message(&self) -> &str {
            "invalid value for parameter \"tcp_user_timeout\": \"10000\""
        }

        fn code(&self) -> Option<Cow<'_, str>> {
            Some(Cow::Borrowed("22023"))
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> ErrorKind {
            ErrorKind::Other
        }
    }

    /// Records each event's level and its fields as one line.
    struct Capture(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    struct Line(String);

    impl tracing::field::Visit for Line {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            let _ = write!(self.0, " {}={value:?}", field.name());
        }
    }

    impl tracing::Subscriber for Capture {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut line = Line(String::new());
            event.record(&mut line);
            self.0
                .lock()
                .expect("lock")
                .push((*event.metadata().level(), line.0));
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }
}

#[cfg(test)]
mod live {
    //! RV1 against a real server: the lock session and a pooled session both
    //! run with the four settings. `#[ignore]`; needs
    //! `STAIR_CATALOG_TEST_POSTGRES_URL`.

    use super::*;

    async fn shown(conn: &mut PgConnection) -> Vec<String> {
        let mut out = Vec::new();
        for name in [
            "tcp_keepalives_idle",
            "tcp_keepalives_interval",
            "tcp_keepalives_count",
            "tcp_user_timeout",
        ] {
            let value: String = sqlx::query_scalar("SELECT current_setting($1)")
                .bind(name)
                .fetch_one(&mut *conn)
                .await
                .expect("read setting");
            out.push(format!("{name}={value}"));
        }
        out
    }

    async fn setting(conn: &mut PgConnection, name: &str) -> String {
        sqlx::query_scalar("SELECT current_setting($1)")
            .bind(name)
            .fetch_one(conn)
            .await
            .expect("read setting")
    }

    /// V3 (D1): the pool ends a silent transaction and keeps an idle session;
    /// only the lock session has a limit on idleness itself.
    #[tokio::test]
    #[ignore = "requires a real Postgres: STAIR_CATALOG_TEST_POSTGRES_URL"]
    async fn p1311_only_the_lock_session_is_ended_for_idling_outside_a_transaction() {
        const VAR: &str = "STAIR_CATALOG_TEST_POSTGRES_URL";
        let url = std::env::var(VAR).unwrap_or_else(|_| panic!("blocked: {VAR} is not set"));
        let base = PgConnectOptions::from_str(&url).expect("postgres url");
        let (lock_conn, options) =
            open_lock_connection(&base, Duration::from_secs(10), |options| async move {
                PgConnection::connect_with(&options).await
            })
            .await
            .expect("lock connection");
        let pool = PgPoolOptions::new()
            .test_before_acquire(false)
            .connect_with(options)
            .await
            .expect("pool");
        let mut lock_conn = take_advisory_lock(lock_conn, Duration::from_secs(5))
            .await
            .expect("free lock");
        let mut idle = pool.acquire().await.expect("idle connection");
        let mut in_transaction = pool.begin().await.expect("open transaction");
        for conn in [&mut *idle, &mut *in_transaction] {
            assert_eq!(setting(conn, "idle_session_timeout").await, "0");
            assert_eq!(
                setting(conn, "idle_in_transaction_session_timeout").await,
                "10s"
            );
        }
        assert_eq!(setting(&mut lock_conn, "idle_session_timeout").await, "10s");

        tokio::time::sleep(Duration::from_secs(15)).await;

        sqlx::query("SELECT 1")
            .execute(&mut *idle)
            .await
            .expect("an idle pool session stays open");
        sqlx::query("SELECT 1")
            .execute(&mut *in_transaction)
            .await
            .expect_err("a silent transaction is ended");
        sqlx::query("SELECT 1")
            .execute(&mut lock_conn)
            .await
            .expect_err("a silent lock session is ended");
    }

    #[tokio::test]
    #[ignore = "requires a real Postgres: STAIR_CATALOG_TEST_POSTGRES_URL"]
    async fn dead_session_server_applies_the_settings_to_lock_and_pool() {
        const VAR: &str = "STAIR_CATALOG_TEST_POSTGRES_URL";
        let url = std::env::var(VAR).unwrap_or_else(|_| panic!("blocked: {VAR} is not set"));
        let base = PgConnectOptions::from_str(&url).expect("postgres url");
        let (mut lock_conn, options) =
            open_lock_connection(&base, Duration::from_secs(10), |options| async move {
                PgConnection::connect_with(&options).await
            })
            .await
            .expect("lock connection");
        let pool = PgPoolOptions::new()
            .connect_with(options)
            .await
            .expect("pool");
        let mut pooled = pool.acquire().await.expect("pooled connection");
        let expected = [
            "tcp_keepalives_idle=5",
            "tcp_keepalives_interval=1",
            "tcp_keepalives_count=5",
            "tcp_user_timeout=10000",
        ];
        assert_eq!(shown(&mut lock_conn).await, expected);
        assert_eq!(shown(&mut pooled).await, expected);
    }
}
