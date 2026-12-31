// SPDX-License-Identifier: Apache-2.0
//! Fence rows AV1-AV6 and AV24 (P7.16a ticket 4). SQLite rows run by default;
//! P13.11 V1 (D1) is here too: every write of an old leader is refused.
//! PostgreSQL rows are `#[ignore]`, start with `require_pg_url()` and need
//! `--test-threads=1` (session advisory lock):
//!
//! ```text
//! STAIR_CATALOG_TEST_POSTGRES_URL=postgres://postgres:stair@localhost/postgres \
//!     cargo test -p stair-catalog --test db_fence -- --ignored --test-threads=1
//! ```
//!
//! No test-only connect skips the lock: a stale owner is made by terminating
//! its lock session, then connecting a new owner (program S7).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection, PgConnection, SqliteConnection};
use stair_catalog::{
    AppliedPlanStore, ApplyError, CatalogStoreBackend, CatalogUrl, Hold, JobSpecMutation,
    JobSpecStore, LostReason, Namespace, OrgId, PipelineId, SqlJobSpecStore, StoreError,
    StoreOptions,
};
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use writes::{Answer, every_write};

#[path = "support/cut_proxy.rs"]
mod cut_proxy;
#[path = "support/pg.rs"]
mod pg;
#[path = "support/writes.rs"]
mod writes;

/// Long enough for a spawned transaction to pass its fence compare.
const SETTLE: Duration = Duration::from_millis(300);
const LIMIT: Duration = Duration::from_secs(10);
/// `STAIR` as the advisory-lock key (`postgres.rs`).
const ADVISORY_LOCK_KEY: i64 = 0x434f_534d_4f53;

fn backend(url: &str) -> CatalogStoreBackend {
    CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(url).unwrap_or_else(|e| panic!("valid catalog url {url}: {e}")),
    }
}

/// A body that waits for the returned sender, then commits.
fn gated() -> (oneshot::Sender<()>, Hold) {
    let (release, wait) = oneshot::channel();
    let hold = Box::pin(async move {
        let _ = wait.await;
        true
    });
    (release, hold)
}

/// A body that finishes at once: `true` commits, `false` injects a SQL error.
fn at_once(commit: bool) -> Hold {
    Box::pin(async move { commit })
}

fn spawn_probe(
    store: &Arc<SqlJobSpecStore>,
    hold: Hold,
) -> tokio::task::JoinHandle<Result<(), StoreError>> {
    let store = Arc::clone(store);
    tokio::spawn(async move { store.probe(hold).await })
}

struct TempDb(PathBuf);

impl TempDb {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "stair_authority_{tag}_{}_{nanos}.db",
            std::process::id()
        ));
        Self(path)
    }

    fn url(&self) -> String {
        format!("sqlite://{}", self.0.display())
    }

    async fn connect(&self, busy: Duration) -> Arc<SqlJobSpecStore> {
        let options = StoreOptions {
            sqlite_busy_timeout: busy,
            ..StoreOptions::default()
        };
        Arc::new(
            SqlJobSpecStore::connect_with(backend(&self.url()), options)
                .await
                .expect("connect sqlite store"),
        )
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}

// ---------------------------------------------------------------- SQLite

/// AV6 (and AV1 on SQLite): the takeover blocks until the old owner's window
/// commits; the old owner's next transition is `Fenced`.
#[tokio::test]
async fn sqlite_takeover_waits_for_the_old_owners_window() {
    let db = TempDb::new("takeover");
    let old = db.connect(Duration::from_secs(30)).await;
    let (release, hold) = gated();
    let inflight = spawn_probe(&old, hold);
    sleep(SETTLE).await;

    let takeover = tokio::spawn({
        let url = db.url();
        async move { SqlJobSpecStore::connect(backend(&url)).await }
    });
    sleep(SETTLE).await;
    assert!(
        !takeover.is_finished(),
        "takeover finished inside the old owner's window"
    );

    release.send(()).expect("old transaction is waiting");
    inflight
        .await
        .expect("join")
        .expect("the old owner's window commits");
    let new = timeout(LIMIT, takeover)
        .await
        .expect("takeover finishes once the window closes")
        .expect("join")
        .expect("takeover");

    let fenced = old.probe(at_once(true)).await;
    assert!(matches!(fenced, Err(StoreError::Fenced)), "{fenced:?}");
    let reason = timeout(LIMIT, old.ownership_lost())
        .await
        .expect("Fenced resolves ownership_lost");
    assert_eq!(reason, LostReason::Fenced);
    new.probe(at_once(true)).await.expect("new owner");
}

/// AV3 on SQLite: a failed transaction rolls back explicitly, so the single
/// pooled connection starts the next `BEGIN IMMEDIATE` cleanly.
#[tokio::test]
async fn sqlite_failed_transaction_rolls_back() {
    let db = TempDb::new("rollback");
    let store = db.connect(Duration::from_secs(30)).await;

    let failed = store.probe(at_once(false)).await;
    assert!(matches!(failed, Err(StoreError::Unknown(_))), "{failed:?}");

    store
        .probe(at_once(true))
        .await
        .expect("connection is usable after the rollback");
}

/// A dropped caller never leaves the transaction open: it runs to completion
/// on its own task.
#[tokio::test]
async fn sqlite_dropped_caller_still_finishes_its_transaction() {
    let db = TempDb::new("dropped");
    let store = db.connect(Duration::from_secs(30)).await;
    let (release, hold) = gated();
    let caller = spawn_probe(&store, hold);
    sleep(SETTLE).await;
    caller.abort();
    release.send(()).expect("transaction task is waiting");

    timeout(LIMIT, store.probe(at_once(true)))
        .await
        .expect("no leaked transaction")
        .expect("next transition");
}

/// V2: a stale store is `Fenced` after a takeover, and its ownership signal
/// resolves. Before the takeover the signal stays quiet.
#[tokio::test]
async fn sqlite_stale_store_is_fenced_and_raises_ownership_lost() {
    let db = TempDb::new("stale");
    let stale = db.connect(Duration::from_secs(30)).await;
    stale
        .probe(at_once(true))
        .await
        .expect("owner commits before the takeover");
    assert!(
        timeout(Duration::from_millis(100), stale.ownership_lost())
            .await
            .is_err(),
        "no ownership signal before the takeover"
    );

    let _new = db.connect(Duration::from_secs(30)).await;

    let fenced = stale.probe(at_once(true)).await;
    assert!(matches!(fenced, Err(StoreError::Fenced)), "{fenced:?}");
    let reason = timeout(Duration::from_secs(2), stale.ownership_lost())
        .await
        .expect("Fenced resolves ownership_lost");
    assert_eq!(reason, LostReason::Fenced);
}

/// Holds `BEGIN IMMEDIATE` on a raw second connection, as another process would.
async fn hold_write_lock(db: &TempDb) -> SqliteConnection {
    let mut raw = SqliteConnection::connect(&db.url())
        .await
        .expect("raw connection");
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut raw)
        .await
        .expect("take the write lock");
    raw
}

/// AV4: a waiter behind a short `IMMEDIATE` transaction succeeds.
#[tokio::test]
async fn sqlite_waiter_behind_a_short_hold_succeeds() {
    let db = TempDb::new("busy_ok");
    let store = db.connect(Duration::from_secs(5)).await;
    let mut raw = hold_write_lock(&db).await;

    let waiter = spawn_probe(&store, at_once(true));
    sleep(SETTLE).await;
    assert!(
        !waiter.is_finished(),
        "waiter ran under the held write lock"
    );
    sqlx::query("COMMIT")
        .execute(&mut raw)
        .await
        .expect("release");

    timeout(LIMIT, waiter)
        .await
        .expect("waiter finishes")
        .expect("join")
        .expect("waiter commits after the hold");
}

/// AV4: a hold longer than `sqlite_busy_timeout` gives a typed busy error and
/// no partial write.
#[tokio::test]
async fn sqlite_hold_longer_than_busy_timeout_is_typed_busy() {
    let db = TempDb::new("busy_timeout");
    let store = db.connect(Duration::from_millis(200)).await;
    let mut raw = hold_write_lock(&db).await;

    let started = Instant::now();
    let busy = store.probe(at_once(true)).await;
    assert!(matches!(busy, Err(StoreError::Unknown(_))), "{busy:?}");
    assert!(
        started.elapsed() >= Duration::from_millis(150),
        "gave up before the timeout"
    );

    let epoch: i64 = sqlx::query_scalar("SELECT epoch FROM owner_fence WHERE id = 1")
        .fetch_one(&mut raw)
        .await
        .expect("read epoch");
    assert_eq!(epoch, 1, "a refused transaction wrote nothing");
    sqlx::query("ROLLBACK")
        .execute(&mut raw)
        .await
        .expect("release");
    store
        .probe(at_once(true))
        .await
        .expect("store recovers after the busy refusal");
}

/// AV24: no authority table has a governance column; the fence starts at the
/// connect's takeover epoch.
#[tokio::test]
async fn sqlite_authority_tables_have_no_governance_column() {
    let db = TempDb::new("columns");
    let _store = db.connect(Duration::from_secs(30)).await;
    let mut raw = SqliteConnection::connect(&db.url())
        .await
        .expect("raw connection");

    let columns: Vec<(String, String)> = sqlx::query_as(
        "SELECT m.name, p.name FROM sqlite_master m, pragma_table_info(m.name) p \
         WHERE m.type = 'table'",
    )
    .fetch_all(&mut raw)
    .await
    .expect("introspect");

    let tables: Vec<&str> = columns.iter().map(|(t, _)| t.as_str()).collect();
    for expected in [
        "owner_fence",
        "attempt",
        "attempt_closure",
        "authority_hold",
        "table_label",
    ] {
        assert!(tables.contains(&expected), "missing table {expected}");
    }
    for (table, column) in &columns {
        assert!(
            !column.contains("governance") && !column.contains("verdict"),
            "{table}.{column} carries governance state"
        );
    }
    let epoch: i64 = sqlx::query_scalar("SELECT epoch FROM owner_fence WHERE id = 1")
        .fetch_one(&mut raw)
        .await
        .expect("read epoch");
    assert_eq!(epoch, 1, "seeded 0, raised once by connect");
}

/// The writes that did not answer `want`.
fn not_answering(
    answers: Vec<(&'static str, Answer)>,
    want: &Answer,
) -> Vec<(&'static str, Answer)> {
    assert_eq!(answers.len(), 29, "every write ran");
    answers
        .into_iter()
        .filter(|(_, answer)| answer != want)
        .collect()
}

/// V1 (D1): after a newer leader raised the epoch, every write of the old store
/// answers `Fenced` and nothing is committed.
#[tokio::test]
async fn p1311_sqlite_every_write_of_an_old_leader_is_fenced() {
    let db = TempDb::new("p1311_writes");
    let old = db.connect(Duration::from_secs(30)).await;
    let before = every_write(&old, Uuid::new_v4()).await;
    assert_eq!(not_answering(before, &Answer::Written), []);

    let _new = db.connect(Duration::from_secs(30)).await;
    let mut raw = SqliteConnection::connect(&db.url())
        .await
        .expect("raw connection");
    // Changes when another connection commits a write.
    let data_version = "PRAGMA data_version";
    let committed: i64 = sqlx::query_scalar(data_version)
        .fetch_one(&mut raw)
        .await
        .expect("data version");

    let after = every_write(&old, Uuid::new_v4()).await;
    assert_eq!(not_answering(after, &Answer::Fenced), []);
    let now: i64 = sqlx::query_scalar(data_version)
        .fetch_one(&mut raw)
        .await
        .expect("data version");
    assert_eq!(now, committed, "a refused write changed the catalog");
}

/// The first statement of `apply` alone raises the ownership signal.
#[tokio::test]
async fn p1311_a_fenced_apply_raises_ownership_lost() {
    let db = TempDb::new("p1311_apply");
    let old = db.connect(Duration::from_secs(30)).await;
    let _new = db.connect(Duration::from_secs(30)).await;

    let refused = old
        .apply(
            Namespace::Org(OrgId::new("acme")),
            None,
            JobSpecMutation::DeletePipeline {
                pipeline_id: PipelineId::new(1),
            },
        )
        .await;

    assert!(matches!(refused, Err(ApplyError::Fenced)), "{refused:?}");
    let reason = timeout(Duration::from_secs(2), old.ownership_lost())
        .await
        .expect("Fenced resolves ownership_lost");
    assert_eq!(reason, LostReason::Fenced);
}

/// D14: one instance id for each catalog, and `leads` follows the epoch.
#[tokio::test]
async fn p1311_instance_id_stays_and_leads_follows_the_epoch() {
    let db = TempDb::new("p1311_instance");
    let old = db.connect(Duration::from_secs(30)).await;
    assert_eq!(old.instance().len(), 32);
    old.leads().await.expect("the only owner leads");

    let new = db.connect(Duration::from_secs(30)).await;
    assert_eq!(new.instance(), old.instance());
    new.leads().await.expect("the new owner leads");
    let refused = old.leads().await;
    assert!(matches!(refused, Err(StoreError::Fenced)), "{refused:?}");
    assert_eq!(old.ownership_lost().await, LostReason::Fenced);

    let other = TempDb::new("p1311_other_instance")
        .connect(Duration::from_secs(30))
        .await;
    assert_ne!(other.instance(), old.instance());
}

// ------------------------------------------------------------ PostgreSQL

fn fast_probe() -> StoreOptions {
    StoreOptions {
        lock_probe_interval: Duration::from_millis(100),
        ..StoreOptions::default()
    }
}

async fn pg_connect(url: &str) -> Arc<SqlJobSpecStore> {
    Arc::new(
        SqlJobSpecStore::connect_with(backend(url), fast_probe())
            .await
            .expect("connect postgres store"),
    )
}

/// A dropped store releases its lock session asynchronously; retry until the
/// next owner can take the advisory lock.
async fn pg_connect_after_release(url: &str) -> Arc<SqlJobSpecStore> {
    for _ in 0..50 {
        if let Ok(store) = SqlJobSpecStore::connect_with(backend(url), fast_probe()).await {
            return Arc::new(store);
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("advisory lock never released");
}

async fn terminate_lock_session(admin: &mut PgConnection) {
    let pid: i32 = sqlx::query_scalar(
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted AND objsubid = 1 \
         AND ((classid::bigint << 32) | objid::bigint) = $1",
    )
    .bind(ADVISORY_LOCK_KEY)
    .fetch_one(&mut *admin)
    .await
    .expect("find the owner's lock session");
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .execute(&mut *admin)
        .await
        .expect("terminate the lock session");
}

async fn takeover_update(conn: &mut PgConnection, lock_timeout: &str) -> Result<(), sqlx::Error> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SET lock_timeout = '{lock_timeout}'"
    )))
    .execute(&mut *conn)
    .await?;
    sqlx::query("UPDATE owner_fence SET epoch = epoch + 1 WHERE id = 1")
        .execute(&mut *conn)
        .await
        .map(|_| ())
}

/// AV1 and AV5: the old owner's lock session is terminated while it holds a
/// transaction. It notices within a probe interval; the takeover blocks until
/// that transaction ends; its next transition is `Fenced`.
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn postgres_takeover_blocks_until_the_stale_owner_finishes() {
    let url = pg::require_pg_url();
    let old = pg_connect(&url).await;
    let (release, hold) = gated();
    let inflight = spawn_probe(&old, hold);
    sleep(SETTLE).await;

    let mut admin = PgConnection::connect(&url).await.expect("admin connection");
    terminate_lock_session(&mut admin).await;
    let reason = timeout(Duration::from_secs(2), old.ownership_lost())
        .await
        .expect("the probe notices the dead lock session");
    assert_eq!(reason, LostReason::LockSession);

    let takeover = tokio::spawn({
        let url = url.clone();
        async move { pg_connect_after_release(&url).await }
    });
    sleep(SETTLE).await;
    assert!(
        !takeover.is_finished(),
        "takeover completed inside the old owner's window"
    );

    release.send(()).expect("old transaction is waiting");
    inflight
        .await
        .expect("join")
        .expect("the old owner's window commits");
    timeout(LIMIT, takeover)
        .await
        .expect("takeover finishes once the window closes")
        .expect("join");

    let fenced = old.probe(at_once(true)).await;
    assert!(matches!(fenced, Err(StoreError::Fenced)), "{fenced:?}");
}

/// AV2: the fence read is `FOR SHARE`, so the takeover `UPDATE` cannot commit
/// during the hold. (`FOR KEY SHARE` would let it through.)
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn postgres_fence_read_blocks_the_takeover_update() {
    let url = pg::require_pg_url();
    let store = pg_connect(&url).await;
    let (release, hold) = gated();
    let inflight = spawn_probe(&store, hold);
    sleep(SETTLE).await;

    let mut other = PgConnection::connect(&url).await.expect("other connection");
    let blocked = takeover_update(&mut other, "300ms")
        .await
        .expect_err("UPDATE must not commit during the hold");
    let code = blocked.as_database_error().and_then(|e| e.code());
    assert_eq!(
        code.as_deref(),
        Some("55P03"),
        "lock timeout, got {blocked:?}"
    );

    release.send(()).expect("transaction is waiting");
    inflight.await.expect("join").expect("commit");
}

/// AV3: `Fenced`, an injected SQL error and a dropped caller each leave no
/// share lock behind: the takeover `UPDATE` right after is not blocked.
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn postgres_failed_transactions_leave_no_share_lock() {
    let url = pg::require_pg_url();
    let mut other = PgConnection::connect(&url).await.expect("other connection");

    let first = pg_connect(&url).await;
    takeover_update(&mut other, "2s")
        .await
        .expect("takeover behind the first owner");
    let fenced = first.probe(at_once(true)).await;
    assert!(matches!(fenced, Err(StoreError::Fenced)), "{fenced:?}");
    takeover_update(&mut other, "2s")
        .await
        .expect("no lock left by Fenced");
    drop(first);

    let second = pg_connect_after_release(&url).await;
    let failed = second.probe(at_once(false)).await;
    assert!(matches!(failed, Err(StoreError::Unknown(_))), "{failed:?}");
    takeover_update(&mut other, "2s")
        .await
        .expect("no lock left by a SQL error");

    drop(second);
    let third = pg_connect_after_release(&url).await;
    let (release, hold) = gated();
    let caller = spawn_probe(&third, hold);
    sleep(SETTLE).await;
    caller.abort();
    release.send(()).expect("transaction task is waiting");
    sleep(SETTLE).await;
    takeover_update(&mut other, "2s")
        .await
        .expect("no lock left by a dropped caller");
}

/// S5: a commit cut surfaces as `Unknown`, never a decode or typed error.
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn postgres_commit_cut_is_unknown() {
    let url = pg::require_pg_url();
    let options = PgConnectOptions::from_str(&url).expect("postgres url");
    let (host, port) = (options.get_host().to_owned(), options.get_port());
    let upstream: SocketAddr = tokio::net::lookup_host((host.as_str(), port))
        .await
        .expect("resolve")
        .next()
        .expect("an address");
    let proxy = cut_proxy::CutProxy::start(upstream).await;
    let from = if url.contains(&format!("{host}:{port}")) {
        format!("{host}:{port}")
    } else {
        host
    };
    let store = pg_connect(&url.replacen(&from, &proxy.addr.to_string(), 1)).await;

    proxy.arm();
    let cut = store.probe(at_once(true)).await;
    assert!(matches!(cut, Err(StoreError::Unknown(_))), "{cut:?}");
}

#[tokio::test]
async fn connect_with_stores_custom_options() {
    let custom = StoreOptions {
        backlog_bound: std::num::NonZeroU32::new(2).expect("non-zero"),
        lock_probe_interval: Duration::from_millis(10),
        lock_probe_deadline: Duration::from_millis(20),
        dead_session_after: Duration::from_secs(3),
        sqlite_busy_timeout: Duration::from_millis(50),
    };

    let store = SqlJobSpecStore::connect_with(CatalogStoreBackend::Mem, custom.clone())
        .await
        .expect("connect");

    assert_eq!(store.options(), &custom);
}

#[tokio::test]
async fn connect_stores_default_options() {
    let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
        .await
        .expect("connect");

    assert_eq!(store.options(), &StoreOptions::default());
}

/// The rows of every table, to see that nothing changed.
async fn pg_rows(conn: &mut PgConnection) -> Vec<String> {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT format('%I.%I', schemaname, tablename) FROM pg_tables \
         WHERE schemaname = 'public' ORDER BY 1",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("list tables");
    let mut rows = Vec::new();
    for table in tables {
        let content: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COALESCE(string_agg(t::text, ';' ORDER BY t::text), '') FROM {table} t"
        )))
        .fetch_one(&mut *conn)
        .await
        .expect("read table");
        rows.push(format!("{table}: {content}"));
    }
    rows
}

/// V1 on Postgres. The old store's lock session is ended, as a takeover needs.
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn p1311_postgres_every_write_of_an_old_leader_is_fenced() {
    let url = pg::require_pg_url();
    let old = pg_connect(&url).await;
    let before = every_write(&old, Uuid::new_v4()).await;
    assert_eq!(not_answering(before, &Answer::Written), []);

    let mut admin = PgConnection::connect(&url).await.expect("admin connection");
    terminate_lock_session(&mut admin).await;
    let _new = pg_connect_after_release(&url).await;
    let rows = pg_rows(&mut admin).await;

    let after = every_write(&old, Uuid::new_v4()).await;
    assert_eq!(not_answering(after, &Answer::Fenced), []);
    assert_eq!(pg_rows(&mut admin).await, rows);
}

/// V1 on Postgres: the three writes outside the authority seam also hold the
/// fence row until they commit, so a takeover waits for them.
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn p1311_postgres_takeover_waits_for_an_open_catalog_write() {
    let url = pg::require_pg_url();
    let store = pg_connect(&url).await;
    let org = OrgId::new(format!("o{}", Uuid::new_v4().simple()));
    let mut admin = PgConnection::connect(&url).await.expect("admin connection");
    let mut other = PgConnection::connect(&url).await.expect("other connection");

    for write in ["apply", "put", "forget"] {
        let table = if write == "apply" {
            "namespace"
        } else {
            "applied_plan"
        };
        // Stops the write after its fence check, at its first change.
        for sql in ["BEGIN", &format!("LOCK TABLE {table} IN EXCLUSIVE MODE")] {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&mut admin)
                .await
                .expect("lock table");
        }
        let open = tokio::spawn({
            let (store, org) = (Arc::clone(&store), org.clone());
            async move {
                let id = PipelineId::new(1);
                match write {
                    "apply" => store
                        .apply(
                            Namespace::Org(org),
                            None,
                            JobSpecMutation::ReservePipelineIds(stair_catalog::Reserve::Run(
                                std::num::NonZeroU32::MIN,
                            )),
                        )
                        .await
                        .map(drop)
                        .map_err(|e| e.to_string()),
                    "put" => {
                        let plan = stair_catalog::ProvisionConfig::new(
                            stair_catalog::ProvisionPlan::new(org, Vec::new()),
                            None,
                            3,
                        );
                        store.put(id, &plan).await.map_err(|e| e.to_string())
                    }
                    _ => store.forget(id).await.map_err(|e| e.to_string()),
                }
            }
        });
        sleep(SETTLE).await;
        assert!(
            !open.is_finished(),
            "{write} did not reach the locked table"
        );

        let blocked = takeover_update(&mut other, "300ms")
            .await
            .expect_err("the raise must wait for the open write");
        let code = blocked.as_database_error().and_then(|e| e.code());
        assert_eq!(code.as_deref(), Some("55P03"), "{write}: {blocked:?}");

        sqlx::query("COMMIT")
            .execute(&mut admin)
            .await
            .expect("unlock table");
        open.await
            .expect("join")
            .unwrap_or_else(|e| panic!("{write} commits: {e}"));
    }
}
