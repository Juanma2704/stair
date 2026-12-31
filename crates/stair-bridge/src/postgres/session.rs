// SPDX-License-Identifier: Apache-2.0
//! Serving-Postgres session. One session per task; no pool, no reconnect.
//!
//! [`Conn`] owns `(Client, JoinHandle)`. [`Drop`] aborts the driver task.
//! DML uses the extended query protocol (prepared statements), not `simple_query`.

//! Note: `Cell`, `execute_prepared`, and `query_cell` were added for Phase-8
//! ontology (DEPRECATED / STOPPED 2026-09-08). Keep Sink session behaviour;
//! do not extend the ontology verbs — redesign that path from scratch.

use std::collections::HashMap;
use std::pin::Pin;

use tokio::task::JoinHandle;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::config::SslMode as DriverSslMode;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use crate::ssl::SslMode;

use super::config::{PgConfig, PgSchema};
use super::dml::Prepared;
use super::error::{closed, config, from_driver};
use super::render::render_create_schema;
use super::stmt::{Param, Statement};
use super::types::logical_from_display;
use crate::ids::ColumnName;
use crate::is_plain_identifier;
use crate::retry::RetryHint;
use crate::write::{LogicalType, State, WriteError};

const DEFAULT_APPLICATION: &str = "stair-worker";
/// Statements one session keeps; past it, all are dropped and prepared again on use.
const MAX_KEPT_STATEMENTS: usize = 256;

/// Postgres cuts a longer `application_name`, and the match on it would then miss.
const MAX_APPLICATION_BYTES: usize = 63;

/// Sent in the same simple query as each `BEGIN`: Postgres ends a silent transaction (D5).
pub(crate) const OPEN_LIMIT: &str = "SET LOCAL idle_in_transaction_session_timeout = 10000";

/// Transaction isolation of [`PgSession::begin_with`]. Only the two levels
/// the Table API uses exist (D-CT36).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isolation {
    /// Table API writes.
    ReadCommitted,
    /// Table API reads: one snapshot for the progress check and the page.
    RepeatableRead,
}

fn bind_values(stmt: &Statement) -> Vec<&(dyn ToSql + Sync)> {
    stmt.params()
        .iter()
        .map(|param| match param {
            Param::Text(value) => value as &(dyn ToSql + Sync),
            Param::TextArray(values) => values,
            Param::BigInt(value) => value,
        })
        .collect()
}

const RELATION_COLUMNS_SQL: &str = "SELECT column_name, data_type, is_nullable \
     FROM information_schema.columns \
     WHERE table_schema = $1 AND table_name = $2 \
     ORDER BY ordinal_position";

/// One column of a relation read through `information_schema` (P12.40 PD2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationColumn {
    /// Column name.
    pub name: ColumnName,
    /// Logical type, or `None` when Postgres holds a type with no logical form.
    pub ty: Option<LogicalType>,
    /// `is_nullable = 'YES'`.
    pub nullable: bool,
}

/// Both names bind as parameters; this refuses what is not a plain identifier first.
fn check_relation_names(schema: &str, table: &str) -> Result<(), WriteError> {
    if is_plain_identifier(schema) && is_plain_identifier(table) {
        return Ok(());
    }
    Err(WriteError::classified(
        String::new(),
        RetryHint::Permanent,
        "identifier",
        None,
    ))
}

/// Rows of `(column_name, data_type, is_nullable)` in the order given.
fn map_relation_columns(rows: &[(String, String, String)]) -> Vec<RelationColumn> {
    rows.iter()
        .map(|(name, data_type, nullable)| RelationColumn {
            name: ColumnName::new(name.clone()),
            ty: logical_from_display(data_type),
            nullable: nullable == "YES",
        })
        .collect()
}

/// One cell of one row, taken by index. Three outcomes, no nesting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cell {
    /// No matching row.
    NoRow,
    /// A matching row whose column is SQL NULL.
    Null,
    /// A matching row whose column rendered as text.
    Text(String),
}

struct Conn {
    client: Option<Client>,
    handle: Option<JoinHandle<()>>,
}

impl Conn {
    fn client(&self) -> Result<&Client, WriteError> {
        self.client.as_ref().ok_or_else(closed)
    }

    fn client_mut(&mut self) -> Result<&mut Client, WriteError> {
        self.client.as_mut().ok_or_else(closed)
    }

    async fn shutdown(&mut self) {
        self.client.take();
        if let Some(handle) = self.handle.take() {
            handle.abort();
            let _ = handle.await;
        }
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.client.take();
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

/// Session on a serving-Postgres database.
pub struct PgSession {
    conn: Conn,
    schema: PgSchema,
    binding: Option<SessionBinding>,
    /// Prepared statements by SQL text, when [`PgSession::cache_statements`] asked for them.
    kept: Option<HashMap<String, tokio_postgres::Statement>>,
}

/// The longest principal id (D2). `SessionBinding` and an authorization kernel both use it.
pub const MAX_PRINCIPAL_ID_BYTES: usize = 128;

/// The version a binding's `stair.bind_version` carries. A kernel answers a binding only when
/// its own version equals this one (PD4), so a kernel pins its version to it.
pub const BIND_VERSION: i32 = 9;

/// The id of an API key (P13.10 D2): a UUID in its lowercase hyphenated form, as the kernel
/// writes it. Parse, never construct from unchecked text.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KeyId(String);

impl KeyId {
    /// `None` unless `text` is 36 bytes: lowercase hex digits with `-` at 8, 13, 18 and 23.
    pub fn parse(text: &str) -> Option<KeyId> {
        let fits = text.len() == 36
            && text.bytes().enumerate().all(|(at, byte)| match at {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
            });
        fits.then(|| KeyId(text.to_owned()))
    }

    /// The id as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The caller a `BEGIN` binds to its transaction (P13.5 D4, P13.10 D5): four transaction-local
/// settings an authorization kernel reads. The only constructor admits ids that need no
/// escaping, so no setting can carry a quote or a backslash into the batch (PD4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionBinding {
    principal: String,
    superadmin: bool,
    key: Option<KeyId>,
}

impl SessionBinding {
    /// `None` unless `principal` is `user:<id>` or `service:<id>`, where the id is 1 to
    /// `MAX_PRINCIPAL_ID_BYTES` ASCII letters, digits, `_` or `-`. A key id is admitted only for
    /// a `service:` principal that is not superadmin. `group:` is never a bound principal.
    pub fn new(principal: &str, superadmin: bool, key: Option<KeyId>) -> Option<SessionBinding> {
        let (id, takes_key) = match principal.strip_prefix("user:") {
            Some(id) => (id, false),
            None => (principal.strip_prefix("service:")?, !superadmin),
        };
        (plain_id(id) && (takes_key || key.is_none())).then(|| SessionBinding {
            principal: principal.to_owned(),
            superadmin,
            key,
        })
    }
}

/// The D1 id rule: 1 to `MAX_PRINCIPAL_ID_BYTES` ASCII letters, digits, `_` or `-`.
fn plain_id(id: &str) -> bool {
    (1..=MAX_PRINCIPAL_ID_BYTES).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// `BEGIN ISOLATION LEVEL <level>`, [`OPEN_LIMIT`], `SET LOCAL statement_timeout`, and the
/// binding's four `set_config(…, true)` calls when there is one, as one simple-query batch: the key id is `''`
/// when absent, and `stair.bind_version` is [`BIND_VERSION`] (PD4).
fn begin_batch(level: &str, statement_timeout_ms: u32, binding: Option<&SessionBinding>) -> String {
    let mut sql = format!(
        "BEGIN ISOLATION LEVEL {level}; {OPEN_LIMIT}; SET LOCAL statement_timeout = {statement_timeout_ms}"
    );
    if let Some(SessionBinding {
        principal,
        superadmin,
        key,
    }) = binding
    {
        let key = key.as_ref().map(KeyId::as_str).unwrap_or_default();
        sql.push_str(&format!(
            "; SELECT set_config('stair.principal', E'{principal}', true), \
             set_config('stair.superadmin', '{superadmin}', true), \
             set_config('stair.key_id', '{key}', true), \
             set_config('stair.bind_version', '{BIND_VERSION}', true)"
        ));
    }
    sql
}

/// Drives the connection with `poll_message`; every server message is dropped.
fn spawn_driver<S, T>(mut connection: tokio_postgres::Connection<S, T>) -> JoinHandle<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            match std::future::poll_fn(|cx| connection.poll_message(cx)).await {
                None => return,
                Some(Ok(_)) => {}
                Some(Err(err)) => {
                    tracing::error!(error = %err, "postgres connection closed");
                    return;
                }
            }
        }
    })
}

impl PgSession {
    pub(super) async fn connect(cfg: &PgConfig) -> Result<Self, WriteError> {
        Self::connect_with(cfg, true).await
    }

    /// `create_schema: false` selects `cfg.schema` as it is. The controller owns it.
    pub(super) async fn connect_with(
        cfg: &PgConfig,
        create_schema: bool,
    ) -> Result<Self, WriteError> {
        Self::connect_driven(cfg, create_schema, DEFAULT_APPLICATION, None).await
    }

    /// As [`Self::connect_with`], to `addr` when one is given: the socket goes to that checked
    /// address and `cfg.host` stays the name TLS verifies (P13.7 ticket 12c).
    pub(super) async fn connect_at(
        cfg: &PgConfig,
        create_schema: bool,
        addr: Option<std::net::IpAddr>,
    ) -> Result<Self, WriteError> {
        Self::connect_driven(cfg, create_schema, DEFAULT_APPLICATION, addr).await
    }

    /// One connection that has no schema step, named so an operator can tell
    /// `PgLog`'s connections apart in `pg_stat_activity`.
    #[cfg(feature = "pglog")]
    pub(crate) async fn connect_named(
        cfg: &PgConfig,
        application_name: &str,
    ) -> Result<Self, WriteError> {
        Self::connect_driven(cfg, false, application_name, None).await
    }

    async fn connect_driven(
        cfg: &PgConfig,
        create_schema: bool,
        application_name: &str,
        addr: Option<std::net::IpAddr>,
    ) -> Result<Self, WriteError> {
        let timer = stair_metrics::Timer::start();
        let session = Self::connect_untimed(cfg, create_schema, application_name, addr).await;
        crate::metrics::pg_connected(timer, &session);
        session
    }

    async fn connect_untimed(
        cfg: &PgConfig,
        create_schema: bool,
        application_name: &str,
        addr: Option<std::net::IpAddr>,
    ) -> Result<Self, WriteError> {
        if cfg.host.trim().is_empty() {
            return Err(config());
        }
        if cfg.user.trim().is_empty() {
            return Err(config());
        }
        if cfg.database.trim().is_empty() {
            return Err(config());
        }
        let application_name = cfg
            .lead
            .as_ref()
            .map_or(application_name, |lead| &lead.name);
        if application_name.len() > MAX_APPLICATION_BYTES {
            return Err(config());
        }
        let mut pg = tokio_postgres::Config::new();
        pg.host(&cfg.host)
            .port(cfg.port)
            .user(&cfg.user)
            .password(cfg.password.expose())
            .dbname(&cfg.database)
            .application_name(application_name);
        if let Some(addr) = addr {
            pg.hostaddr(addr);
        }

        let (client, handle) = match cfg.ssl_mode {
            SslMode::Disabled => {
                pg.ssl_mode(DriverSslMode::Disable);
                let (client, connection) = pg.connect(NoTls).await.map_err(from_driver)?;
                (client, spawn_driver(connection))
            }
            SslMode::Required => {
                pg.ssl_mode(DriverSslMode::Require);
                let connector = crate::tls::connector().map_err(|_| config())?;
                let connector = postgres_native_tls::MakeTlsConnector::new(connector);
                let (client, connection) = pg.connect(connector).await.map_err(from_driver)?;
                (client, spawn_driver(connection))
            }
            SslMode::Preferred | SslMode::VerifyCa | SslMode::VerifyFull => {
                return Err(config());
            }
        };
        let mut session = Self {
            conn: Conn {
                client: Some(client),
                handle: Some(handle),
            },
            schema: cfg.schema.clone(),
            binding: None,
            kept: None,
        };
        // Named first, checked second: a newer leader then finds this session (D14).
        if let Some(lead) = &cfg.lead {
            lead.check.admit(&mut session).await?;
        }
        if create_schema && session.schema.needs_create() {
            let sql = render_create_schema(&session.schema);
            session.execute(&sql).await?;
        }
        Ok(session)
    }

    /// Schema this session writes into.
    pub fn schema(&self) -> &PgSchema {
        &self.schema
    }

    pub(crate) fn client(&self) -> Result<&Client, WriteError> {
        self.conn.client()
    }

    pub(super) fn client_mut(&mut self) -> Result<&mut Client, WriteError> {
        self.conn.client_mut()
    }

    /// Parameterless statement (DDL and probes). Row values go through [`super::PgStore`].
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn execute(&mut self, sql: &str) -> Result<u64, WriteError> {
        tracing::debug!(statement = %sql, "postgres execute");
        self.conn
            .client()?
            .execute(sql, &[])
            .await
            .map_err(from_driver)
    }

    /// First column of the first row as `i64`. Live probes (`COUNT(*)`).
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails or the result
    /// is empty.
    pub async fn query_i64(&mut self, sql: &str) -> Result<i64, WriteError> {
        tracing::debug!(statement = %sql, "postgres query");
        let rows = self
            .conn
            .client()?
            .query(sql, &[])
            .await
            .map_err(from_driver)?;
        let row = rows.first().ok_or_else(config)?;
        row.try_get(0).map_err(|_| config())
    }

    /// Extended-protocol execute. Parameters are bound positionally from
    /// [`Prepared::params`]. Logs statement text and the parameter count, never
    /// a value.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn execute_prepared(&mut self, stmt: &Prepared) -> Result<u64, WriteError> {
        tracing::debug!(
            statement = %stmt.sql(),
            params = stmt.params().len(),
            "postgres execute"
        );
        let params: Vec<&(dyn ToSql + Sync)> = stmt
            .params()
            .iter()
            .map(|v| v as &(dyn ToSql + Sync))
            .collect();
        self.conn
            .client()?
            .execute(stmt.sql(), &params)
            .await
            .map_err(from_driver)
    }

    /// Starts `sql`, a `COPY … FROM STDIN (FORMAT binary)` of columns of `types`. Dropped
    /// without `finish`, the copy is given up. Until then no other statement can run here.
    pub(super) async fn copy_in(
        &mut self,
        sql: &str,
        types: &[Type],
    ) -> Result<Pin<Box<BinaryCopyInWriter>>, WriteError> {
        tracing::debug!(statement = %sql, "postgres copy");
        let sink = self
            .conn
            .client()?
            .copy_in(sql)
            .await
            .map_err(from_driver)?;
        Ok(Box::pin(BinaryCopyInWriter::new(sink, types)))
    }

    /// Row 0, column 0, by index. [`Cell::NoRow`] when the result is empty.
    /// Logs statement text and the parameter count, never a [`Cell::Text`]
    /// payload.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails or column 0
    /// cannot be read as text.
    pub async fn query_cell(&mut self, stmt: &Prepared) -> Result<Cell, WriteError> {
        tracing::debug!(
            statement = %stmt.sql(),
            params = stmt.params().len(),
            "postgres query"
        );
        let params: Vec<&(dyn ToSql + Sync)> = stmt
            .params()
            .iter()
            .map(|v| v as &(dyn ToSql + Sync))
            .collect();
        let rows = self
            .conn
            .client()?
            .query(stmt.sql(), &params)
            .await
            .map_err(from_driver)?;
        let Some(row) = rows.first() else {
            return Ok(Cell::NoRow);
        };
        let value: Option<String> = row.try_get(0).map_err(|_| config())?;
        match value {
            None => Ok(Cell::Null),
            Some(text) => Ok(Cell::Text(text)),
        }
    }

    /// `BEGIN`. Server-side transaction; not a driver `Transaction<'_>`. Sent as
    /// a simple query, so a pooler in transaction mode pins the server
    /// connection before the first prepared statement of the transaction.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn begin(&mut self) -> Result<u64, WriteError> {
        self.conn
            .client()?
            .batch_execute(&format!("BEGIN; {OPEN_LIMIT}"))
            .await
            .map_err(from_driver)?;
        Ok(0)
    }

    /// `COMMIT`, as a simple query: a prepared `COMMIT` would outlive its
    /// transaction on the server connection of a pooler in transaction mode.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn commit(&mut self) -> Result<u64, WriteError> {
        self.end_transaction("COMMIT").await
    }

    /// `ROLLBACK`, as a simple query, for the reason given at [`Self::commit`].
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn rollback(&mut self) -> Result<u64, WriteError> {
        self.end_transaction("ROLLBACK").await
    }

    async fn end_transaction(&mut self, sql: &str) -> Result<u64, WriteError> {
        self.conn
            .client()?
            .batch_execute(sql)
            .await
            .map_err(from_driver)?;
        Ok(0)
    }

    /// Runs `stmt` and returns the affected row count. The driver prepares it for
    /// this call and closes it on return, so call it inside a transaction and
    /// nothing survives the transaction.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn execute_statement(&mut self, stmt: &Statement) -> Result<u64, WriteError> {
        let params = bind_values(stmt);
        let prepared = self.prepare_kept(stmt.sql()).await?;
        let done = self.conn.client()?.execute(&prepared, &params).await;
        done.map_err(|error| self.forget(stmt.sql(), error))
    }

    /// From here on, a statement of [`Self::execute_statement`], [`Self::query_row_text`] and
    /// [`Self::query_statement_rows`] is prepared once and kept, so Postgres neither parses nor
    /// describes it again. Behind a pooler in transaction mode this needs protocol-level
    /// prepared statements (PgBouncer `max_prepared_statements` above 0, as P12.44 sets).
    pub fn cache_statements(&mut self) {
        self.kept.get_or_insert_default();
    }

    /// `sql` prepared, from the kept statements when there are any.
    async fn prepare_kept(&mut self, sql: &str) -> Result<tokio_postgres::Statement, WriteError> {
        if let Some(found) = self.kept.as_ref().and_then(|kept| kept.get(sql)) {
            return Ok(found.clone());
        }
        let prepared = self
            .conn
            .client()?
            .prepare(sql)
            .await
            .map_err(from_driver)?;
        if let Some(kept) = self.kept.as_mut() {
            if kept.len() >= MAX_KEPT_STATEMENTS {
                kept.clear();
            }
            kept.insert(sql.to_owned(), prepared.clone());
        }
        Ok(prepared)
    }

    /// A statement that failed is not kept: a schema change can leave it unusable for good.
    fn forget(&mut self, sql: &str, error: tokio_postgres::Error) -> WriteError {
        if let Some(kept) = self.kept.as_mut() {
            kept.remove(sql);
        }
        from_driver(error)
    }

    /// `SET TRANSACTION READ ONLY` for the rest of the open transaction.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn set_read_only(&mut self) -> Result<(), WriteError> {
        self.conn
            .client()?
            .batch_execute("SET TRANSACTION READ ONLY")
            .await
            .map_err(from_driver)
    }

    /// Runs `stmt` and returns the text cells of its first row. Same statement
    /// lifetime as [`Self::execute_statement`].
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails, the result is
    /// empty, or a column is not text.
    pub async fn query_row_text(
        &mut self,
        stmt: &Statement,
    ) -> Result<Vec<Option<String>>, WriteError> {
        let params = bind_values(stmt);
        let prepared = self.prepare_kept(stmt.sql()).await?;
        let found = self.conn.client()?.query(&prepared, &params).await;
        let rows = found.map_err(|error| self.forget(stmt.sql(), error))?;
        let row = rows.first().ok_or_else(config)?;
        (0..row.len())
            .map(|i| row.try_get(i).map_err(|_| config()))
            .collect()
    }

    /// Runs `sql` through the simple-query protocol and returns every row as text
    /// cells, `None` for SQL NULL. `sql` is rendered by the caller from quoted
    /// identifiers and quoted literals; there are no binds.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn query_rows_text(
        &mut self,
        sql: &str,
    ) -> Result<Vec<Vec<Option<String>>>, WriteError> {
        let messages = self
            .conn
            .client()?
            .simple_query(sql)
            .await
            .map_err(from_driver)?;
        Ok(messages
            .iter()
            .filter_map(|message| match message {
                SimpleQueryMessage::Row(row) => Some(
                    (0..row.len())
                        .map(|i| row.get(i).map(str::to_owned))
                        .collect(),
                ),
                _ => None,
            })
            .collect())
    }

    /// Replaces the binding every later [`Self::begin_with`], [`Self::begin_read_only`] and
    /// [`Self::begin_repeatable_read_only`] sends; `None` clears it. [`Self::begin`] never binds.
    pub fn bind(&mut self, binding: Option<SessionBinding>) {
        self.binding = binding;
    }

    /// `BEGIN` at `isolation` with `SET LOCAL statement_timeout`, as one simple
    /// query, plus the session's binding when set. Both values come from the enum and the
    /// caller's integer, never a client.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn begin_with(
        &mut self,
        isolation: Isolation,
        statement_timeout_ms: u32,
    ) -> Result<(), WriteError> {
        let level = match isolation {
            Isolation::ReadCommitted => "READ COMMITTED",
            Isolation::RepeatableRead => "REPEATABLE READ",
        };
        self.begin_batch_with(level, statement_timeout_ms).await
    }

    /// `BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY` with `SET LOCAL statement_timeout`:
    /// the transaction of a function call that cannot write (P12.32). Postgres refuses a
    /// write inside it with `25006`. Binds like [`Self::begin_with`].
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn begin_read_only(&mut self, statement_timeout_ms: u32) -> Result<(), WriteError> {
        self.begin_batch_with("READ COMMITTED READ ONLY", statement_timeout_ms)
            .await
    }

    /// `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` with `SET LOCAL statement_timeout`:
    /// one snapshot for a multi-statement read (Phase 15 listing). Postgres refuses a write
    /// inside it with `25006`. Binds like [`Self::begin_with`].
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn begin_repeatable_read_only(
        &mut self,
        statement_timeout_ms: u32,
    ) -> Result<(), WriteError> {
        self.begin_batch_with("REPEATABLE READ READ ONLY", statement_timeout_ms)
            .await
    }

    async fn begin_batch_with(
        &mut self,
        level: &str,
        statement_timeout_ms: u32,
    ) -> Result<(), WriteError> {
        let sql = begin_batch(level, statement_timeout_ms, self.binding.as_ref());
        self.conn
            .client()?
            .batch_execute(&sql)
            .await
            .map_err(from_driver)
    }

    /// Runs `stmt` and returns every row as text cells, `None` for SQL NULL.
    /// The statement's cells must all be text.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails or a column is not text.
    pub async fn query_statement_rows(
        &mut self,
        stmt: &Statement,
    ) -> Result<Vec<Vec<Option<String>>>, WriteError> {
        let params = bind_values(stmt);
        let prepared = self.prepare_kept(stmt.sql()).await?;
        let found = self.conn.client()?.query(&prepared, &params).await;
        let rows = found.map_err(|error| self.forget(stmt.sql(), error))?;
        rows.iter()
            .map(|row| {
                (0..row.len())
                    .map(|i| row.try_get(i).map_err(|_| config()))
                    .collect()
            })
            .collect()
    }

    /// Prepares `stmt` and returns each result column's name and type name, in order. The
    /// statement does not run.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails to prepare it.
    pub async fn describe_columns(
        &mut self,
        stmt: &Statement,
    ) -> Result<Vec<(String, String)>, WriteError> {
        let prepared = self
            .conn
            .client()?
            .prepare(stmt.sql())
            .await
            .map_err(from_driver)?;
        Ok(prepared
            .columns()
            .iter()
            .map(|column| (column.name().to_owned(), column.type_().name().to_owned()))
            .collect())
    }

    /// Columns of `schema.table` in ordinal order. `None` when the relation has no
    /// visible columns, that is, does not exist (P12.40 D-BO5).
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when a name is not a plain identifier or the
    /// driver fails.
    pub async fn relation_columns(
        &mut self,
        schema: &str,
        table: &str,
    ) -> Result<Option<Vec<RelationColumn>>, WriteError> {
        check_relation_names(schema, table)?;
        let rows = self
            .conn
            .client()?
            .query(RELATION_COLUMNS_SQL, &[&schema, &table])
            .await
            .map_err(from_driver)?;
        if rows.is_empty() {
            return Ok(None);
        }
        let cells = rows
            .iter()
            .map(|row| {
                Ok((
                    row.try_get(0).map_err(|_| config())?,
                    row.try_get(1).map_err(|_| config())?,
                    row.try_get(2).map_err(|_| config())?,
                ))
            })
            .collect::<Result<Vec<_>, WriteError>>()?;
        Ok(Some(map_relation_columns(&cells)))
    }

    /// Rows of `stair_meta.writer_progress` for one writer and stream.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn read_progress(&mut self, writer: &str, stream: &str) -> Result<State, WriteError> {
        super::progress::read_progress(self, writer, stream).await
    }

    /// Creates `stair_meta.table_api_request` when absent. Safe to repeat and
    /// to run from several processes at once. The controller path calls it;
    /// the Table API and the sink never create this table.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn ensure_table_api_request(&mut self) -> Result<(), WriteError> {
        super::progress::ensure_table_api_request(self).await
    }

    /// Read-only probe of `current_user`: superuser, `BYPASSRLS`, and ownership
    /// (direct or by membership) of `schema.table` or any `stair_meta` relation.
    ///
    /// Returns the name of the first rule that fails, or `None` when the role
    /// is allowed.
    ///
    /// # Errors
    ///
    /// Returns a classified [`WriteError`] when the driver fails.
    pub async fn probe_table_api_role(
        &mut self,
        schema: &str,
        table: &str,
    ) -> Result<Option<&'static str>, WriteError> {
        const SQL: &str = "SELECT CASE
              WHEN r.rolsuper THEN 1
              WHEN r.rolbypassrls THEN 2
              WHEN EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND c.relname = $2
                  AND pg_catalog.pg_has_role(c.relowner, 'MEMBER')
              ) THEN 3
              WHEN EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'stair_meta'
                  AND pg_catalog.pg_has_role(c.relowner, 'MEMBER')
              ) THEN 4
              ELSE 0
            END
            FROM pg_catalog.pg_roles r
            WHERE r.rolname = CURRENT_USER";
        tracing::debug!(statement = SQL, "postgres query");
        let rows = self
            .conn
            .client()?
            .query(SQL, &[&schema, &table])
            .await
            .map_err(from_driver)?;
        let row = rows.first().ok_or_else(config)?;
        let code: i32 = row.try_get(0).map_err(|_| config())?;
        Ok(match code {
            0 => None,
            1 => Some("superuser"),
            2 => Some("bypassrls"),
            3 => Some("owns_relation"),
            4 => Some("owns_stair_meta"),
            _ => return Err(config()),
        })
    }

    /// Drop the client and abort the driver task.
    pub async fn close(mut self) {
        self.conn.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use async_trait::async_trait;

    use super::super::lead::{LeadCheck, SessionLead};
    use super::{
        BIND_VERSION, KeyId, OPEN_LIMIT, PgSession, SessionBinding, begin_batch,
        check_relation_names, map_relation_columns,
    };
    use crate::PgConfig;
    use crate::secret::Secret;
    use crate::ssl::SslMode;
    use crate::write::{LogicalType, WriteError};

    const KEY: &str = "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f";

    fn key() -> Option<KeyId> {
        KeyId::parse(KEY)
    }

    #[test]
    fn p1310_key_id_takes_only_a_lowercase_hyphenated_uuid() {
        assert_eq!(key().as_ref().map(KeyId::as_str), Some(KEY));
        for bad in [
            "",
            "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6",
            "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f0",
            "0B6F2B1E-9D0A-4C7E-8F00-1A2B3C4D5E6F",
            "0b6f2b1e09d0a-4c7e-8f00-1a2b3c4d5e6f",
            "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e'f",
            "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e\\f",
            "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5egf",
            "0b6f2b1e9d0a4c7e8f001a2b3c4d5e6f",
            "{0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f}",
        ] {
            assert_eq!(KeyId::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn p1310_binding_new_accepts_a_person_a_service_and_a_service_with_its_key() {
        let longest = format!("user:{}", "a".repeat(128));
        for (principal, superadmin, key) in [
            ("user:u_1", false, None),
            ("user:u_1", true, None),
            ("service:relay", false, None),
            ("service:relay-1", true, None),
            (longest.as_str(), false, None),
            ("service:relay", false, key()),
        ] {
            assert!(
                SessionBinding::new(principal, superadmin, key.clone()).is_some(),
                "{principal} {superadmin} {key:?}"
            );
        }
    }

    /// Near-misses: each breaks one rule of the shapes, or the P13.5 id rule.
    #[test]
    fn p1310_binding_new_refuses_every_other_shape_and_every_id_that_needs_escaping() {
        let too_long = format!("user:{}", "a".repeat(129));
        for (principal, superadmin, key) in [
            // A person with a key, and a superadmin service with one.
            ("user:u_1", false, key()),
            ("service:relay", true, key()),
            // Agents are gone; `group:` and the other types are never bound.
            ("agent:a", false, None),
            ("agent:a", false, key()),
            ("group:g", false, None),
            ("org:acme", false, None),
            // The P13.5 refused ids.
            (too_long.as_str(), false, None),
            ("user:", false, None),
            ("service:", false, key()),
            ("user:a'b", false, None),
            ("service:a'b", false, key()),
            ("user:a\\b", false, None),
            ("user:a b", false, None),
            ("user:é", false, None),
            ("user:a:b", false, None),
            ("", false, None),
        ] {
            assert!(
                SessionBinding::new(principal, superadmin, key.clone()).is_none(),
                "{principal} {superadmin} {key:?}"
            );
        }
    }

    /// The three helpers' levels each carry the four settings when bound, none when not, and
    /// never `stair.actor`.
    #[test]
    fn p1310_binding_batch_sets_the_four_settings_only_when_bound() {
        let version = format!("set_config('stair.bind_version', '{BIND_VERSION}', true)");
        assert_eq!(BIND_VERSION, 9);
        let person = SessionBinding::new("user:ana", true, None).expect("person");
        let service = SessionBinding::new("service:support-bot", false, key()).expect("service");
        for level in [
            "READ COMMITTED",
            "REPEATABLE READ",
            "READ COMMITTED READ ONLY",
            "REPEATABLE READ READ ONLY",
        ] {
            let with = begin_batch(level, 500, Some(&person));
            assert!(with.starts_with(&format!("BEGIN ISOLATION LEVEL {level}; SET LOCAL")));
            assert_eq!(with.matches("set_config(").count(), 4, "{with}");
            assert!(with.contains("set_config('stair.principal', E'user:ana', true)"));
            assert!(with.contains("set_config('stair.superadmin', 'true', true)"));
            assert!(with.contains("set_config('stair.key_id', '', true)"));
            assert!(!with.contains("stair.actor"), "{with}");
            assert!(with.ends_with(&version), "{with}");

            let with = begin_batch(level, 500, Some(&service));
            assert_eq!(with.matches("set_config(").count(), 4, "{with}");
            assert!(with.contains("set_config('stair.principal', E'service:support-bot', true)"));
            assert!(with.contains("set_config('stair.superadmin', 'false', true)"));
            assert!(with.contains(&format!("set_config('stair.key_id', '{KEY}', true)")));
            assert!(!with.contains("stair.actor"), "{with}");
            assert!(with.contains(&version));

            let without = begin_batch(level, 500, None);
            assert!(!without.contains("set_config"));
            assert!(without.ends_with("statement_timeout = 500"));
        }
    }

    /// No admitted binding puts a raw quote or a backslash into the batch. Each of the four
    /// calls holds exactly its two quoted strings.
    #[test]
    fn p1310_binding_batch_never_carries_a_quote_or_a_backslash_from_a_value() {
        let longest = format!("user:{}", "a".repeat(128));
        for binding in [
            SessionBinding::new(&longest, true, None),
            SessionBinding::new("service:relay", false, None),
            SessionBinding::new("service:relay", false, key()),
        ] {
            let sql = begin_batch("READ COMMITTED", 1, binding.as_ref());
            assert!(!sql.contains('\\'), "{sql}");
            assert_eq!(sql.matches('\'').count(), 4 * 4, "{sql}");
        }
    }

    #[tokio::test]
    async fn connect_rejects_empty_host() {
        let cfg = PgConfig::new("", 5432, "postgres", Secret::new(String::new()), "postgres");
        let err = match cfg.connect().await {
            Err(err) => err,
            Ok(_) => panic!("empty host"),
        };
        assert_eq!(err.retry_hint(), crate::RetryHint::Permanent);
        assert!(err.sqlstate().is_empty());
        assert_eq!(err.redacted_message(), "config");
    }

    #[tokio::test]
    async fn connect_rejects_unimplemented_tls() {
        let mut cfg = PgConfig::new(
            "localhost",
            5432,
            "postgres",
            Secret::new(String::new()),
            "postgres",
        );
        cfg.ssl_mode = SslMode::Preferred;
        let err = match cfg.connect().await {
            Err(err) => err,
            Ok(_) => panic!("tls"),
        };
        assert_eq!(err.redacted_message(), "config");
        assert_eq!(err.retry_hint(), crate::RetryHint::Permanent);
    }

    #[test]
    fn relation_columns_maps_rows() {
        let row = |a: &str, b: &str, c: &str| (a.to_owned(), b.to_owned(), c.to_owned());
        let mapped = map_relation_columns(&[
            row("id", "bigint", "NO"),
            row("note", "text", "YES"),
            row("meta", "jsonb", "YES"),
        ]);

        let names: Vec<_> = mapped.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "note", "meta"]);
        assert!(!mapped[0].nullable);
        assert!(mapped[1].nullable);
        assert_eq!(mapped[2].ty, Some(LogicalType::Jsonb));
        assert_eq!(
            map_relation_columns(&[row("g", "point", "YES")])[0].ty,
            None
        );
    }

    #[test]
    fn relation_columns_refuses_names() {
        for (schema, table) in [("a b", "t"), ("stair_lake", "x\"y"), ("stair_lake", "")] {
            let err = check_relation_names(schema, table).expect_err("bad name");
            assert_eq!(err.redacted_message(), "identifier");
        }
        check_relation_names("stair_lake", "b_orders").expect("plain pair");
    }

    /// For each `BEGIN` that starts a statement in `source`, whether `{OPEN_LIMIT}` follows it in
    /// the same literal. Test modules, comments, dollar-quoted function bodies and
    /// `REJECTED_BEGIN` are left out.
    fn sent_begins(source: &str) -> Vec<bool> {
        let code = source
            .split("#[cfg(test)]\nmod ")
            .next()
            .unwrap_or_default();
        let mut code = code
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .filter(|line| !line.contains("const REJECTED_BEGIN"))
            .collect::<Vec<_>>()
            .join("\n");
        for quote in ["$$", "$fail$", "$run_later$"] {
            code = code.split(quote).step_by(2).collect();
        }
        code.match_indices("BEGIN")
            .filter(|(at, _)| {
                let before = code[..*at].trim_end_matches(|c: char| c.is_whitespace() || c == '\\');
                before.ends_with(['"', ';'])
            })
            .map(|(at, _)| {
                let literal = code[at..].split('"').next().unwrap_or_default();
                literal.contains("{OPEN_LIMIT}")
            })
            .collect()
    }

    fn sources(dir: &Path, found: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).expect("src") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                sources(&path, found);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                found.push(std::fs::read_to_string(path).expect("source"));
            }
        }
    }

    #[test]
    fn p1311_every_sent_begin_carries_the_open_limit() {
        assert!(OPEN_LIMIT.starts_with("SET LOCAL "), "{OPEN_LIMIT}");
        assert_eq!(sent_begins(r#"batch_execute("BEGIN")"#), [false]);
        assert_eq!(sent_begins(r#"format!("SET x = 1; BEGIN")"#), [false]);
        assert_eq!(
            sent_begins(r#"format!("BEGIN; {OPEN_LIMIT}; SELECT 1")"#),
            [true]
        );
        assert!(sent_begins(r#""DO $$ BEGIN PERFORM 1; END $$""#).is_empty());

        let mut files = Vec::new();
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        sources(&src, &mut files);
        let sent: Vec<bool> = files.iter().flat_map(|file| sent_begins(file)).collect();
        assert!(sent.len() >= 7, "the search found {}", sent.len());
        assert!(sent.iter().all(|limited| *limited), "{sent:?}");
    }

    #[derive(Debug)]
    struct Unreached;

    #[async_trait]
    impl LeadCheck for Unreached {
        async fn admit(&self, _session: &mut PgSession) -> Result<(), WriteError> {
            unreachable!("no socket was opened")
        }

        async fn leads(&self) -> Result<(), WriteError> {
            unreachable!("no socket was opened")
        }
    }

    #[tokio::test]
    async fn p1311_a_session_name_postgres_would_cut_is_refused() {
        let mut cfg = PgConfig::new(
            "localhost",
            1,
            "postgres",
            Secret::new(String::new()),
            "postgres",
        );
        cfg.lead = Some(SessionLead {
            name: "n".repeat(64),
            check: Arc::new(Unreached),
        });
        assert!(!format!("{cfg:?}").contains("nnnn"));
        let err = cfg.connect().await.err().expect("too long");
        assert_eq!(err.redacted_message(), "config");
    }
}
