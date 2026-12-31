// SPDX-License-Identifier: Apache-2.0
//! The authority transaction seam (TY1, CG1, PD1). Every authority statement
//! reaches SQL through [`Db::run`] and [`Tx`]. A transition body never sees a
//! pool, a dialect or a fence.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::postgres::{PgArguments, PgConnection, PgPool, PgRow};
use sqlx::query::Query;
use sqlx::sqlite::{SqliteArguments, SqliteConnection, SqlitePool, SqliteRow};
use sqlx::{FromRow, Postgres, Sqlite};
use tokio::sync::watch;

pub(crate) mod keyed;
mod options;
pub(crate) mod tx;

use self::tx::Lost;
pub use self::tx::{Hold, LostReason, StoreError};

use crate::BackendError;
pub use options::StoreOptions;

type PgQuery<'q> = Query<'q, Postgres, PgArguments>;
type LiteQuery<'q> = Query<'q, Sqlite, SqliteArguments>;

/// Any tuple or `#[derive(FromRow)]` struct that decodes on both backends.
pub(crate) trait Row:
    for<'r> FromRow<'r, PgRow> + for<'r> FromRow<'r, SqliteRow> + Send + Unpin
{
}

impl<T> Row for T where T: for<'r> FromRow<'r, PgRow> + for<'r> FromRow<'r, SqliteRow> + Send + Unpin
{}

/// One pool per dialect. The pools and connect options live in `sqlite.rs` and `postgres.rs`.
#[derive(Clone)]
pub(crate) enum Pool {
    Pg(PgPool),
    Lite(SqlitePool),
}

/// `Write` fences with a share lock and may commit rows. `Read` is one snapshot and writes nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Write,
    Read,
}

/// A keyed authority transaction. Its `run` is the only code that touches `Tx`.
#[async_trait]
pub(crate) trait Transition: Send + 'static {
    type Out: Send + 'static;
    /// `Write`: dialect BEGIN, fence `FOR SHARE`. `Read`: one snapshot, unlocked fence read.
    const MODE: Mode;
    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError>;
}

/// One per store. Clones share the pool, the bell and the loss signal (D2, D19, PD10).
#[derive(Clone)]
pub(crate) struct Db {
    pool: Pool,
    epoch: i64,
    lost: Lost,
    bell: Arc<watch::Sender<u64>>,
}

/// Landing constraints 1 and 3: writes READ COMMITTED explicitly, reads one
/// REPEATABLE READ snapshot, SQLite begins IMMEDIATE for both.
pub(crate) const PG_BEGIN_WRITE: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
const PG_BEGIN_READ: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
pub(crate) const LITE_BEGIN: &str = "BEGIN IMMEDIATE";
pub(crate) const PG_FENCE_SHARE: &str = "SELECT epoch FROM owner_fence WHERE id = 1 FOR SHARE";
pub(crate) const FENCE_PLAIN: &str = "SELECT epoch FROM owner_fence WHERE id = 1";
const PG_LOCK_KEY: &str =
    "SELECT pg_advisory_xact_lock(hashtext('stair_service_token'), hashtext($1))";
const PG_CLOCK: &str =
    "SELECT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')";
const LITE_CLOCK: &str = "SELECT strftime('%Y-%m-%d %H:%M:%f', 'now')";
const CLOCK_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.f";
const COMMIT: &str = "COMMIT";
const ROLLBACK: &str = "ROLLBACK";

/// A bound statement argument. Each backend binds it in its own `bind_*`.
#[derive(Clone, Copy)]
pub(crate) enum Arg<'a> {
    Text(&'a str),
    Bytes(&'a [u8]),
    Int(i64),
    Null,
}

impl<'a> From<&'a str> for Arg<'a> {
    fn from(text: &'a str) -> Self {
        Self::Text(text)
    }
}

impl<'a> From<&'a [u8]> for Arg<'a> {
    fn from(bytes: &'a [u8]) -> Self {
        Self::Bytes(bytes)
    }
}

impl From<i64> for Arg<'_> {
    fn from(int: i64) -> Self {
        Self::Int(int)
    }
}

impl<'a, T: Into<Arg<'a>>> From<Option<T>> for Arg<'a> {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

/// The live connection, one variant per backend. Borrowed from the pool for one transaction.
enum Conn<'c> {
    Pg(&'c mut PgConnection),
    Lite(&'c mut SqliteConnection),
}

/// The statement context a body runs in. A body calls only these methods (TY1).
pub(crate) struct Tx<'c> {
    conn: Conn<'c>,
    mode: Mode,
    /// Set by an `exec` that affected a row; the bell ticks only after commit.
    wrote: bool,
    now: DateTime<Utc>,
}

impl Db {
    pub(crate) fn new(pool: Pool, epoch: i64, lost: Lost) -> Self {
        Self {
            pool,
            epoch,
            lost,
            bell: Arc::new(watch::channel(0).0),
        }
    }

    /// Ticks after each committed write that changed a row (PD10).
    pub(crate) fn changed(&self) -> watch::Receiver<u64> {
        self.bell.subscribe()
    }

    /// One tick of the bell, after a commit returned (H5).
    pub(crate) fn ring(&self) {
        self.bell.send_modify(|tick| *tick = tick.wrapping_add(1));
    }

    /// Runs the whole transaction on its own task, so a dropped caller never
    /// leaves the fence share lock held (constraint 2). CG1.
    pub(crate) async fn run<T: Transition>(&self, transition: T) -> Result<T::Out, StoreError> {
        let db = self.clone();
        tokio::spawn(async move { db.run_pooled(transition).await })
            .await
            .map_err(|error| {
                StoreError::Unknown(BackendError::from_source(
                    "authority task did not finish",
                    error,
                ))
            })?
    }

    async fn run_pooled<T: Transition>(self, transition: T) -> Result<T::Out, StoreError> {
        match &self.pool {
            Pool::Pg(pool) => {
                let mut pooled = pool.acquire().await?;
                let outcome = self.transact(Conn::Pg(&mut pooled), transition).await;
                outcome.map_err(|(error, poisoned)| {
                    if poisoned {
                        pooled.close_on_drop();
                    }
                    error
                })
            }
            Pool::Lite(pool) => {
                let mut pooled = pool.acquire().await?;
                let outcome = self.transact(Conn::Lite(&mut pooled), transition).await;
                outcome.map_err(|(error, poisoned)| {
                    if poisoned {
                        pooled.close_on_drop();
                    }
                    error
                })
            }
        }
    }

    /// BEGIN, fence, body, COMMIT; ROLLBACK on any error. The `bool` in the
    /// error says the rollback failed, so the connection must be closed.
    async fn transact<T: Transition>(
        &self,
        mut conn: Conn<'_>,
        transition: T,
    ) -> Result<T::Out, (StoreError, bool)> {
        let begin = conn.begin_sql(T::MODE);
        conn.execute(begin, &[])
            .await
            .map_err(|error| (StoreError::from(error), false))?;
        match self.run_body(&mut conn, transition).await {
            Ok((out, wrote)) => match conn.execute(COMMIT, &[]).await {
                Ok(_) => {
                    if wrote {
                        self.ring();
                    }
                    Ok(out)
                }
                Err(error) => Err(rollback(&mut conn, StoreError::from(error)).await),
            },
            Err(error) => Err(rollback(&mut conn, error).await),
        }
    }

    async fn run_body<T: Transition>(
        &self,
        conn: &mut Conn<'_>,
        transition: T,
    ) -> Result<(T::Out, bool), StoreError> {
        let fence = conn.fence_sql(T::MODE);
        let held = conn
            .fetch_optional::<(i64,)>(fence, &[])
            .await?
            .ok_or(StoreError::Defect("fence row missing"))?;
        if held.0 != self.epoch {
            self.lost.raise(LostReason::Fenced);
            return Err(StoreError::Fenced);
        }
        let clock = conn.clock_sql();
        let (stamp,) = conn
            .fetch_optional::<(String,)>(clock, &[])
            .await?
            .ok_or(StoreError::Defect("clock row missing"))?;
        let now = NaiveDateTime::parse_from_str(&stamp, CLOCK_FORMAT)
            .map_err(|_| StoreError::Defect("clock format"))?
            .and_utc();
        let mut tx = Tx {
            conn: conn.reborrow(),
            mode: T::MODE,
            wrote: false,
            now,
        };
        let out = transition.run(&mut tx).await?;
        Ok((out, tx.wrote))
    }
}

/// Explicit `ROLLBACK` on every failure (constraint 2). A failed rollback
/// poisons the connection, which the caller closes instead of reusing.
async fn rollback(conn: &mut Conn<'_>, error: StoreError) -> (StoreError, bool) {
    let poisoned = conn.execute(ROLLBACK, &[]).await.is_err();
    (error, poisoned)
}

impl Conn<'_> {
    fn reborrow(&mut self) -> Conn<'_> {
        match self {
            Conn::Pg(conn) => Conn::Pg(conn),
            Conn::Lite(conn) => Conn::Lite(conn),
        }
    }

    fn begin_sql(&self, mode: Mode) -> &'static str {
        match (self, mode) {
            (Conn::Pg(_), Mode::Write) => PG_BEGIN_WRITE,
            (Conn::Pg(_), Mode::Read) => PG_BEGIN_READ,
            (Conn::Lite(_), _) => LITE_BEGIN,
        }
    }

    fn fence_sql(&self, mode: Mode) -> &'static str {
        match (self, mode) {
            (Conn::Pg(_), Mode::Write) => PG_FENCE_SHARE,
            (Conn::Pg(_), Mode::Read) | (Conn::Lite(_), _) => FENCE_PLAIN,
        }
    }

    fn clock_sql(&self) -> &'static str {
        match self {
            Conn::Pg(_) => PG_CLOCK,
            Conn::Lite(_) => LITE_CLOCK,
        }
    }

    async fn execute(&mut self, sql: &'static str, args: &[Arg<'_>]) -> Result<u64, sqlx::Error> {
        match self {
            Conn::Pg(conn) => Ok(pg_query(sql, args)
                .execute(&mut **conn)
                .await?
                .rows_affected()),
            Conn::Lite(conn) => {
                let mut query = sqlx::query::<Sqlite>(sql);
                for arg in args {
                    query = bind_lite(query, *arg);
                }
                Ok(query.execute(&mut **conn).await?.rows_affected())
            }
        }
    }

    async fn fetch_all<R: Row>(
        &mut self,
        sql: &'static str,
        args: &[Arg<'_>],
    ) -> Result<Vec<R>, sqlx::Error> {
        match self {
            Conn::Pg(conn) => {
                let rows = pg_query(sql, args).fetch_all(&mut **conn).await?;
                rows.iter()
                    .map(|row| <R as FromRow<'_, PgRow>>::from_row(row))
                    .collect()
            }
            Conn::Lite(conn) => {
                let mut query = sqlx::query::<Sqlite>(sql);
                for arg in args {
                    query = bind_lite(query, *arg);
                }
                let rows = query.fetch_all(&mut **conn).await?;
                rows.iter()
                    .map(|row| <R as FromRow<'_, SqliteRow>>::from_row(row))
                    .collect()
            }
        }
    }

    async fn fetch_optional<R: Row>(
        &mut self,
        sql: &'static str,
        args: &[Arg<'_>],
    ) -> Result<Option<R>, sqlx::Error> {
        match self {
            Conn::Pg(conn) => {
                let row = pg_query(sql, args).fetch_optional(&mut **conn).await?;
                row.map(|row| <R as FromRow<'_, PgRow>>::from_row(&row))
                    .transpose()
            }
            Conn::Lite(conn) => {
                let mut query = sqlx::query::<Sqlite>(sql);
                for arg in args {
                    query = bind_lite(query, *arg);
                }
                let row = query.fetch_optional(&mut **conn).await?;
                row.map(|row| <R as FromRow<'_, SqliteRow>>::from_row(&row))
                    .transpose()
            }
        }
    }
}

/// Postgres fixes a prepared statement's parameter types at its first use, and [`Arg::Null`] names
/// a type that the column may not have. A kept statement would then refuse the next value of the
/// column's own type, so a statement with a missing value is not kept on the connection.
fn pg_query<'q>(sql: &'static str, args: &[Arg<'q>]) -> PgQuery<'q> {
    let missing = args.iter().any(|arg| matches!(arg, Arg::Null));
    args.iter().fold(
        sqlx::query::<Postgres>(sql).persistent(!missing),
        |query, arg| bind_pg(query, *arg),
    )
}

fn bind_pg<'q>(query: PgQuery<'q>, arg: Arg<'q>) -> PgQuery<'q> {
    match arg {
        Arg::Text(text) => query.bind(text),
        Arg::Bytes(bytes) => query.bind(bytes),
        Arg::Int(int) => query.bind(int),
        Arg::Null => query.bind(Option::<i64>::None),
    }
}

fn bind_lite<'q>(query: LiteQuery<'q>, arg: Arg<'q>) -> LiteQuery<'q> {
    match arg {
        Arg::Text(text) => query.bind(text),
        Arg::Bytes(bytes) => query.bind(bytes),
        Arg::Int(int) => query.bind(int),
        Arg::Null => query.bind(Option::<i64>::None),
    }
}

impl Tx<'_> {
    /// Refused in `Mode::Read` (AUTH-L27).
    pub(crate) async fn exec(
        &mut self,
        sql: &'static str,
        args: &[Arg<'_>],
    ) -> Result<u64, StoreError> {
        if self.mode == Mode::Read {
            return Err(StoreError::Defect("write in read"));
        }
        let rows = self.conn.execute(sql, args).await?;
        self.wrote |= rows > 0;
        Ok(rows)
    }

    pub(crate) async fn all<R: Row>(
        &mut self,
        sql: &'static str,
        args: &[Arg<'_>],
    ) -> Result<Vec<R>, StoreError> {
        Ok(self.conn.fetch_all(sql, args).await?)
    }

    pub(crate) async fn one<R: Row>(
        &mut self,
        sql: &'static str,
        args: &[Arg<'_>],
    ) -> Result<Option<R>, StoreError> {
        Ok(self.conn.fetch_optional(sql, args).await?)
    }

    /// Holds `key` until the transaction ends. Postgres writes run at once, so a count and
    /// the insert it bounds need it; SQLite begins IMMEDIATE and already serializes writes.
    pub(crate) async fn lock_key(&mut self, key: &str) -> Result<(), StoreError> {
        if matches!(self.conn, Conn::Pg(_)) {
            self.conn.execute(PG_LOCK_KEY, &[Arg::Text(key)]).await?;
        }
        Ok(())
    }

    /// Catalog-assigned time, read once after the fence compare (TY1).
    pub(crate) fn now(&self) -> DateTime<Utc> {
        self.now
    }
}

/// The fence test body (S4): an empty transaction. `hold` runs after the fence
/// compare. `true` commits; `false` injects a SQL error.
pub(crate) struct FenceProbe {
    pub(crate) hold: Hold,
}

#[async_trait]
impl Transition for FenceProbe {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<(), StoreError> {
        if self.hold.await {
            return Ok(());
        }
        tx.exec("SELECT 1 FROM authority_probe_no_such_table", &[])
            .await
            .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;
    use sqlx::SqlitePool;
    use sqlx::sqlite::SqlitePoolOptions;

    #[derive(sqlx::FromRow, Debug, PartialEq)]
    struct Named {
        name: String,
        count: i64,
    }

    async fn one<R: Row>(pool: &SqlitePool, sql: &'static str) -> Result<R, sqlx::Error> {
        sqlx::query_as::<_, R>(sql).fetch_one(pool).await
    }

    async fn one_pg<R: Row>(pool: &PgPool, sql: &'static str) -> Result<R, sqlx::Error> {
        sqlx::query_as::<_, R>(sql).fetch_one(pool).await
    }

    #[tokio::test]
    async fn row_bound_accepts_tuples_options_and_derived_structs() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();

        let pair: (String, i64) = one(&pool, "SELECT 'a', 7").await.unwrap();
        assert_eq!(pair, ("a".to_string(), 7));

        let optional: (Vec<u8>, Option<i64>) = one(&pool, "SELECT X'0102', NULL").await.unwrap();
        assert_eq!(optional, (vec![1, 2], None));

        let named: Named = one(&pool, "SELECT 'x' AS name, 3 AS count").await.unwrap();
        assert_eq!(
            named,
            Named {
                name: "x".to_string(),
                count: 3
            }
        );

        // Pg half: instantiated for the bound check only; never run.
        let _ = one_pg::<(String, i64)>;
        let _ = one_pg::<(Vec<u8>, Option<i64>)>;
        let _ = one_pg::<Named>;
    }

    /// A single-connection in-memory pool with the tables the test bodies touch.
    async fn fixture() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        for statement in [
            "CREATE TABLE owner_fence (id INTEGER PRIMARY KEY, epoch INTEGER NOT NULL)",
            "INSERT INTO owner_fence (id, epoch) VALUES (1, 1)",
            "CREATE TABLE probe_rows (id INTEGER NOT NULL)",
        ] {
            sqlx::query(statement).execute(&pool).await.unwrap();
        }
        pool
    }

    fn db_over(pool: SqlitePool) -> Db {
        Db::new(Pool::Lite(pool), 1, Lost::new())
    }

    fn bell(db: &Db) -> u64 {
        *db.changed().borrow()
    }

    struct WriteInRead;

    #[async_trait]
    impl Transition for WriteInRead {
        type Out = ();
        const MODE: Mode = Mode::Read;

        async fn run(self, tx: &mut Tx<'_>) -> Result<(), StoreError> {
            tx.exec("INSERT INTO probe_rows (id) VALUES (1)", &[])
                .await
                .map(|_| ())
        }
    }

    struct InsertOne;

    #[async_trait]
    impl Transition for InsertOne {
        type Out = u64;
        const MODE: Mode = Mode::Write;

        async fn run(self, tx: &mut Tx<'_>) -> Result<u64, StoreError> {
            tx.exec("INSERT INTO probe_rows (id) VALUES (1)", &[]).await
        }
    }

    struct UpdateNothing;

    #[async_trait]
    impl Transition for UpdateNothing {
        type Out = u64;
        const MODE: Mode = Mode::Write;

        async fn run(self, tx: &mut Tx<'_>) -> Result<u64, StoreError> {
            tx.exec("UPDATE probe_rows SET id = 2 WHERE id = 999", &[])
                .await
        }
    }

    struct InsertThenFail;

    #[async_trait]
    impl Transition for InsertThenFail {
        type Out = ();
        const MODE: Mode = Mode::Write;

        async fn run(self, tx: &mut Tx<'_>) -> Result<(), StoreError> {
            tx.exec("INSERT INTO probe_rows (id) VALUES (2)", &[])
                .await?;
            Err(StoreError::Defect("body failed"))
        }
    }

    struct CountRows;

    #[async_trait]
    impl Transition for CountRows {
        type Out = i64;
        const MODE: Mode = Mode::Read;

        async fn run(self, tx: &mut Tx<'_>) -> Result<i64, StoreError> {
            let row = tx
                .one::<(i64,)>("SELECT COUNT(*) FROM probe_rows", &[])
                .await?;
            Ok(row.map_or(0, |(count,)| count))
        }
    }

    #[tokio::test]
    async fn exec_in_a_read_is_refused() {
        let db = db_over(fixture().await);

        let refused = db.run(WriteInRead).await;

        assert!(
            matches!(refused, Err(StoreError::Defect("write in read"))),
            "{refused:?}"
        );
    }

    #[tokio::test]
    async fn exec_in_a_write_is_accepted() {
        let db = db_over(fixture().await);

        let affected = db.run(InsertOne).await;

        assert_eq!(affected.unwrap(), 1);
    }

    #[tokio::test]
    async fn read_commits_nothing() {
        let db = db_over(fixture().await);
        db.run(InsertOne).await.unwrap();
        let (before_rows, before_bell) = (db.run(CountRows).await.unwrap(), bell(&db));

        let after_rows = db.run(CountRows).await.unwrap();

        assert_eq!(after_rows, before_rows);
        assert_eq!(bell(&db), before_bell);
    }

    #[tokio::test]
    async fn bell_ticks_only_on_a_committed_row_write() {
        let db = db_over(fixture().await);
        let start = bell(&db);

        db.run(InsertOne).await.unwrap();
        assert_eq!(bell(&db), start + 1, "a committed row write ticks once");

        db.run(UpdateNothing).await.unwrap();
        assert_eq!(bell(&db), start + 1, "zero affected rows does not tick");

        db.run(CountRows).await.unwrap();
        assert_eq!(bell(&db), start + 1, "a read does not tick");

        let failed = db.run(InsertThenFail).await;
        assert!(failed.is_err(), "{failed:?}");
        assert_eq!(bell(&db), start + 1, "a failed body does not tick");
    }

    /// The admin token has no org and every project token has one. Both go through one statement,
    /// here on one connection.
    #[tokio::test]
    #[ignore = "requires a real Postgres: STAIR_CATALOG_TEST_POSTGRES_URL"]
    async fn null_bind_does_not_fix_the_type_of_a_later_text() {
        const VAR: &str = "STAIR_CATALOG_TEST_POSTGRES_URL";
        const INSERT: &str = "INSERT INTO null_bind (id, org, key_id) VALUES ($1, $2, $3)";
        let url = std::env::var(VAR).unwrap_or_else(|_| panic!("blocked: {VAR} is not set"));
        let mut pg = PgConnection::connect(&url).await.expect("connect");
        let mut conn = Conn::Pg(&mut pg);
        conn.execute(
            "CREATE TEMP TABLE null_bind (id TEXT PRIMARY KEY, org TEXT, key_id TEXT)",
            &[],
        )
        .await
        .expect("table");

        let global = [Arg::Text("global"), Arg::Null, Arg::Null];
        conn.execute(INSERT, &global).await.expect("global row");
        let ids: Vec<String> = (0..10).map(|n| n.to_string()).collect();
        for (n, id) in ids.iter().enumerate() {
            let key_id = (n % 2 == 0).then_some("key");
            let row = [Arg::Text(id), Arg::Text("org"), Arg::from(key_id)];
            conn.execute(INSERT, &row).await.expect("org row");
        }

        const COUNT: &str = "SELECT COUNT(*) FROM null_bind WHERE org = $1";
        for _ in 0..2 {
            let row = conn
                .fetch_optional::<(i64,)>(COUNT, &[Arg::Text("org")])
                .await;
            assert_eq!(row.expect("count"), Some((10,)));
        }
        let kept: Vec<(String,)> = conn
            .fetch_all("SELECT statement FROM pg_prepared_statements", &[])
            .await
            .expect("prepared statements");
        assert!(
            kept.contains(&(COUNT.to_owned(),)),
            "a statement without a missing value stays prepared: {kept:?}"
        );
    }
}
