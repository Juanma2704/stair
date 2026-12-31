// SPDX-License-Identifier: Apache-2.0
//! [`PgStore`]: serving [`Store`] — one transaction per commit, prepared DML.

use std::future::Future;
use std::sync::Arc;

use tokio_postgres::types::ToSql;

use crate::egress_policy::EgressPolicy;
use crate::ids::{ColumnName, ObjectName};
use crate::is_plain_identifier;
use crate::retry::RetryHint;
use crate::write::{
    ApplyMode, ClaimError, ClaimRequest, Commit, CommitError, Committed, Ddl, DiscoveredColumn,
    EgressClaim, EgressCommit, EgressStore, KeyEntry, KeyIndexStore, KeyIndexWrite, LogicalColumn,
    Op, Progress, ProgressStore, SeedError, SeedStart, State, Store, TableOps, WriteError,
    rows_expected,
};

use super::config::PgConfig;
use super::error::{closed, config, from_driver, refused_by_policy};
use super::key_index;
use super::meta::{self, LETTER_INSERT};
use super::progress::{self, UpdateError, claim_err};
use super::render::{
    render_add_column, render_alter_column_type, render_create_table, render_delete, render_insert,
    render_writer_relation_grants,
};
use super::session::PgSession;
use super::types::logical_from_display;

const DISCOVER_SQL: &str = "SELECT column_name, data_type \
     FROM information_schema.columns \
     WHERE table_schema = $1 AND table_name = $2 \
     ORDER BY ordinal_position";

const UNIQUE_KEY_SQL: &str = "SELECT (SELECT EXISTS (\
    SELECT 1 FROM pg_catalog.pg_index i \
    WHERE i.indrelid = c.oid AND i.indisunique AND i.indisvalid \
      AND i.indisready AND i.indimmediate AND i.indpred IS NULL \
      AND i.indexprs IS NULL AND i.indnkeyatts = cardinality($3::text[]) \
      AND ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ord) \
        JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum \
        WHERE k.ord <= i.indnkeyatts ORDER BY a.attname::text) = \
          ARRAY(SELECT col FROM unnest($3::text[]) col ORDER BY col)\
    ) FROM pg_catalog.pg_class c \
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
    WHERE n.nspname = $1 AND c.relname = $2)";

/// Any non-owner write grant. The writer's own grant passes only on a relation the schema's owner
/// owns, as provisioning makes them, so a table another role planted stays refused.
const FOREIGN_WRITE_SQL: &str = "\
SELECT 1 \
FROM pg_catalog.pg_class AS c \
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
WHERE n.nspname = $1 AND c.relname = $2 \
  AND EXISTS ( \
    SELECT 1 FROM pg_catalog.aclexplode(c.relacl) AS acl \
    WHERE acl.privilege_type IN ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE') \
      AND acl.grantee <> c.relowner \
      AND NOT (c.relowner = n.nspowner AND acl.grantee IN ( \
        SELECT r.oid FROM pg_catalog.pg_roles AS r WHERE r.rolname = current_user \
      )) \
  )";

/// How long a [`PgStore`] keeps its session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionMode {
    /// Keep the session between verbs. It drops on a retryable error.
    Held,
    /// Open at the start of `claim`, `commit` or a `Ddl` verb and drop after
    /// it, on success and on error (D-RW4). No socket survives between flushes.
    PerTransaction,
}

/// Who owns the target database's `stair_meta`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaMode {
    /// Stair creates `stair_meta` on the first claim (customer export target).
    Bootstrap,
    /// The controller created it. Connect and claim run no DDL, and a missing
    /// table is a permanent claim error.
    Provisioned,
}

/// Serving-Postgres store. Schema is fixed at connect.
///
/// [`Self::lazy`] opens its session on first use and drops it on a retryable
/// or uncertain commit, so the next verb reconnects.
/// [`Self::provisioned`] reconnects for every transaction.
pub struct PgStore {
    config: Option<PgConfig>,
    session: Option<PgSession>,
    session_mode: SessionMode,
    meta_mode: MetaMode,
    verify_export_keys: bool,
    /// Set for a destination an org document names: every connect resolves the host, checks
    /// it and connects to the checked address (P13.7 ticket 12c).
    policy: Option<Arc<EgressPolicy>>,
}

/// [`PgStore`] under the name existing callers use.
pub type PgWriter = PgStore;

impl PgStore {
    /// Wrap an open session. It is not reopened after a retryable error.
    pub fn new(session: PgSession) -> Self {
        Self {
            config: None,
            session: Some(session),
            session_mode: SessionMode::Held,
            meta_mode: MetaMode::Bootstrap,
            verify_export_keys: false,
            policy: None,
        }
    }

    /// Idle store. Opens no socket until the first verb.
    pub fn lazy(config: PgConfig) -> Self {
        Self {
            config: Some(config),
            session: None,
            session_mode: SessionMode::Held,
            meta_mode: MetaMode::Bootstrap,
            verify_export_keys: false,
            policy: None,
        }
    }

    /// Store for a controller-provisioned org database: one session per
    /// transaction, no DDL at connect or claim.
    pub fn provisioned(config: PgConfig) -> Self {
        Self {
            config: Some(config),
            session: None,
            session_mode: SessionMode::PerTransaction,
            meta_mode: MetaMode::Provisioned,
            verify_export_keys: false,
            policy: None,
        }
    }

    /// Egress to a customer database: one session per transaction, `stair_meta` created on the
    /// first claim (P12.36 D-EG3, D-EG13).
    pub fn egress(config: PgConfig) -> Self {
        Self {
            config: Some(config),
            session: None,
            session_mode: SessionMode::PerTransaction,
            meta_mode: MetaMode::Bootstrap,
            verify_export_keys: false,
            policy: None,
        }
    }

    /// Egress progress held in a controller-provisioned org database (P12.36 The integration layer class).
    pub fn egress_progress(config: PgConfig) -> Self {
        Self::provisioned(config)
    }

    /// Check every connect against `policy`: the host is resolved, every address checked, and
    /// the session opened to a checked address with the host name kept for TLS. A refusal is a
    /// Permanent `egress_policy` error (a failed lookup is Retryable) whose source names the
    /// host and the rule.
    #[must_use]
    pub fn with_egress_policy(mut self, policy: Arc<EgressPolicy>) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Borrow the open session (probes / live tests). `None` before the first verb.
    pub fn session(&mut self) -> Option<&mut PgSession> {
        self.session.as_mut()
    }

    /// Verify an existing export table, allowing an absent table to be created later.
    ///
    /// # Errors
    /// Returns a classified error if the key is empty, missing, or cannot be checked.
    pub async fn verify_export_key(
        &mut self,
        table: &ObjectName,
        key: &[ColumnName],
    ) -> Result<(), WriteError> {
        self.verify_export_keys = true;
        let result = self.verify_key_in(table, key, true).await;
        self.settle(result)
    }

    async fn verify_key_in(
        &mut self,
        table: &ObjectName,
        key: &[ColumnName],
        allow_absent: bool,
    ) -> Result<(), WriteError> {
        if key.is_empty() {
            return Err(WriteError::refused("empty_export_key"));
        }
        let session = self.open().await?;
        let schema = session.schema().as_str().to_owned();
        let columns: Vec<&str> = key.iter().map(ColumnName::as_str).collect();
        let row = session
            .client()?
            .query_one(UNIQUE_KEY_SQL, &[&schema, &table.as_str(), &columns])
            .await
            .map_err(from_driver)?;
        let matched: Option<bool> = row.try_get(0).map_err(|_| config())?;
        export_index_result(matched, allow_absent)
    }

    async fn open(&mut self) -> Result<&mut PgSession, WriteError> {
        if self.session.is_none() {
            let config = self.config.as_ref().ok_or_else(closed)?;
            let create_schema = self.meta_mode == MetaMode::Bootstrap;
            let addr = match &self.policy {
                None => None,
                Some(policy) => Some(
                    policy
                        .admit(&config.host, config.port)
                        .await
                        .map_err(refused_by_policy)?,
                ),
            };
            self.session = Some(PgSession::connect_at(config, create_schema, addr).await?);
        }
        self.session.as_mut().ok_or_else(closed)
    }

    /// Ends the verb's session when the mode or a retryable error requires it.
    fn release(&mut self, retryable: bool) {
        if retryable || self.session_mode == SessionMode::PerTransaction {
            self.session = None;
        }
    }

    fn settle<T>(&mut self, result: Result<T, WriteError>) -> Result<T, WriteError> {
        let retryable = matches!(&result, Err(err) if err.retry_hint() == RetryHint::Retryable);
        self.release(retryable);
        result
    }

    async fn discover_in(
        &mut self,
        table: &ObjectName,
    ) -> Result<Option<Vec<DiscoveredColumn>>, WriteError> {
        plain_name(table.as_str())?;
        let session = self.open().await?;
        let schema = session.schema().as_str().to_owned();
        let name = table.as_str().to_owned();
        let rows = session
            .client()?
            .query(DISCOVER_SQL, &[&schema, &name])
            .await
            .map_err(from_driver)?;
        if rows.is_empty() {
            return Ok(None);
        }
        let foreign = session
            .client()?
            .query(FOREIGN_WRITE_SQL, &[&schema, &name])
            .await
            .map_err(from_driver)?;
        if !foreign.is_empty() {
            return Err(foreign_write_grant(&name));
        }
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let col_name: String = row.try_get(0).map_err(|_| config())?;
            let data_type: String = row.try_get(1).map_err(|_| config())?;
            out.push(DiscoveredColumn::new(
                ColumnName::new(col_name),
                logical_from_display(&data_type),
            ));
        }
        Ok(Some(out))
    }

    async fn create_in(
        &mut self,
        table: &ObjectName,
        columns: &[LogicalColumn],
        key: &[ColumnName],
    ) -> Result<(), WriteError> {
        plain_name(table.as_str())?;
        for column in columns {
            plain_name(column.name.as_str())?;
        }
        for column in key {
            plain_name(column.as_str())?;
        }
        let session = self.open().await?;
        let schema = session.schema().clone();
        let create_sql = render_create_table(&schema, table, columns, key);
        let (revoke_public, grant_reader) = render_writer_relation_grants(&schema, table);
        session.begin().await?;
        for sql in [&create_sql, &revoke_public, &grant_reader] {
            if let Err(err) = session.execute(sql).await {
                let _ = session.rollback().await;
                return Err(err);
            }
        }
        session.commit().await?;
        Ok(())
    }

    async fn alter_in(
        &mut self,
        table: &ObjectName,
        added: &[LogicalColumn],
        widened: &[LogicalColumn],
    ) -> Result<(), WriteError> {
        plain_name(table.as_str())?;
        for column in added.iter().chain(widened) {
            plain_name(column.name.as_str())?;
        }
        let session = self.open().await?;
        for col in added {
            let sql = render_add_column(session.schema(), table, col);
            session.execute(&sql).await?;
        }
        for col in widened {
            let sql = render_alter_column_type(session.schema(), table, col);
            session.execute(&sql).await?;
        }
        Ok(())
    }

    async fn commit_key_index_in(
        &mut self,
        progress: &Progress,
        write: &KeyIndexWrite<'_>,
    ) -> Result<(), CommitError> {
        self.open().await?;
        let session = self.session.as_mut().ok_or_else(closed)?;
        session.begin().await?;
        match key_index::write(session, progress, write).await {
            Ok(()) => session.commit().await.map(drop).map_err(|_| {
                CommitError::Transient(WriteError::classified(
                    String::new(),
                    RetryHint::Retryable,
                    "commit",
                    None,
                ))
            }),
            Err(err) => {
                let _ = session.rollback().await;
                Err(err)
            }
        }
    }

    async fn claim_detector_in(
        &mut self,
        writer: &str,
        requests: &[ClaimRequest],
    ) -> Result<Vec<State>, ClaimError> {
        self.open().await.map_err(claim_err)?;
        {
            let session = self
                .session
                .as_mut()
                .ok_or_else(closed)
                .map_err(claim_err)?;
            progress::ensure_meta(session, self.meta_mode).await?;
        }
        let session = self
            .session
            .as_mut()
            .ok_or_else(closed)
            .map_err(claim_err)?;
        progress::claim_detector(session, writer, requests, self.meta_mode).await
    }

    async fn claim_in(&mut self, req: &ClaimRequest) -> Result<State, ClaimError> {
        self.open().await.map_err(claim_err)?;
        {
            let session = self
                .session
                .as_mut()
                .ok_or_else(closed)
                .map_err(claim_err)?;
            progress::ensure_meta(session, self.meta_mode).await?;
        }
        let session = self
            .session
            .as_mut()
            .ok_or_else(closed)
            .map_err(claim_err)?;
        progress::claim_partitions(session, req, self.meta_mode).await
    }

    async fn claim_egress_in(&mut self, req: &ClaimRequest) -> Result<EgressClaim, ClaimError> {
        self.open().await.map_err(claim_err)?;
        let mode = self.meta_mode;
        let session = self
            .session
            .as_mut()
            .ok_or_else(closed)
            .map_err(claim_err)?;
        progress::ensure_meta(session, mode).await?;
        progress::claim_egress(session, req, mode).await
    }

    async fn start_seed_in(&mut self, seed: &SeedStart<'_>) -> Result<i64, SeedError> {
        match seed {
            SeedStart::First { table, .. } => {
                plain_commit(table.table.as_str(), Some(table.table))?;
                for column in table.columns {
                    plain_commit(column.name.as_str(), Some(table.table))?;
                }
                for column in table.key {
                    plain_commit(column.as_str(), Some(table.table))?;
                }
            }
            SeedStart::Again { table, .. } => plain_commit(table.as_str(), Some(table))?,
        }
        self.open().await.map_err(CommitError::from)?;
        let session = self
            .session
            .as_mut()
            .ok_or_else(closed)
            .map_err(CommitError::from)?;
        progress::start_seed(session, seed).await
    }

    async fn start_at_in(&mut self, at: &Progress) -> Result<i64, CommitError> {
        self.open().await?;
        let session = self.session.as_mut().ok_or_else(closed)?;
        progress::start_at(session, at).await
    }

    async fn restart_at_in(&mut self, at: &Progress) -> Result<i64, CommitError> {
        self.open().await?;
        let session = self.session.as_mut().ok_or_else(closed)?;
        progress::restart_at(session, at).await
    }

    async fn commit_egress_in(
        &mut self,
        commit: &EgressCommit<'_>,
    ) -> Result<Committed, CommitError> {
        let rows_expected = match commit.ops {
            Some(ops) => {
                check_ops(ops)?;
                for column in commit.added {
                    plain_commit(column.name.as_str(), Some(&ops.table))?;
                }
                rows_expected(std::slice::from_ref(ops))
            }
            // Columns to add need the table's ops to name it.
            None if !commit.added.is_empty() => return Err(internal(None)),
            None => 0,
        };
        self.open().await?;
        let session = self.session.as_mut().ok_or_else(closed)?;
        session.begin().await?;
        let written = write_egress_txn(session, commit).await;
        finish_txn(session, written, rows_expected).await
    }

    async fn commit_in(&mut self, commit: &Commit<'_>) -> Result<Committed, CommitError> {
        reject_shape(commit)?;
        if commit.progress.is_none() && commit.tables.iter().all(|ops| ops.ops.is_empty()) {
            return Ok(Committed {
                rows_expected: 0,
                rows_affected: 0,
            });
        }
        let rows_expected = rows_expected(commit.tables);
        if self.verify_export_keys {
            for ops in commit.tables {
                self.verify_key_in(&ops.table, &ops.key, false).await?;
            }
        }
        self.open().await?;
        let session = self.session.as_mut().ok_or_else(closed)?;
        session.begin().await?;
        let written = async {
            let affected = write_txn(session, commit).await?;
            if let Some(hook) = commit.before_commit {
                hook.before_commit()
                    .await
                    .map_err(CommitError::before_commit)?;
            }
            Ok(affected)
        }
        .await;
        finish_txn(session, written, rows_expected).await
    }
}

/// Ends the transaction `begin` opened: commit what `written` wrote, or roll it back.
async fn finish_txn(
    session: &mut PgSession,
    written: Result<u64, CommitError>,
    rows_expected: u64,
) -> Result<Committed, CommitError> {
    match written {
        Ok(rows_affected) => match session.commit().await {
            Ok(_) => Ok(Committed {
                rows_expected,
                rows_affected,
            }),
            Err(_) => Err(CommitError::Transient(WriteError::classified(
                String::new(),
                RetryHint::Retryable,
                "commit",
                None,
            ))),
        },
        Err(err) => {
            let _ = session.rollback().await;
            Err(err)
        }
    }
}

fn export_index_result(matched: Option<bool>, allow_absent: bool) -> Result<(), WriteError> {
    match matched {
        Some(true) => Ok(()),
        None if allow_absent => Ok(()),
        _ => Err(WriteError::refused("missing_export_unique_index")),
    }
}

impl From<PgSession> for PgStore {
    fn from(session: PgSession) -> Self {
        Self::new(session)
    }
}

#[allow(clippy::manual_async_fn)]
impl Ddl for PgStore {
    fn discover(
        &mut self,
        table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send {
        async move {
            let result = self.discover_in(table).await;
            self.settle(result)
        }
    }

    fn create_table(
        &mut self,
        table: &ObjectName,
        columns: &[LogicalColumn],
        key: &[ColumnName],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        async move {
            let result = self.create_in(table, columns, key).await;
            self.settle(result)
        }
    }

    fn apply_columns(
        &mut self,
        table: &ObjectName,
        added: &[LogicalColumn],
        widened: &[LogicalColumn],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        async move {
            let result = self.alter_in(table, added, widened).await;
            self.settle(result)
        }
    }
}

#[allow(clippy::manual_async_fn)]
impl Store for PgStore {
    fn commit(
        &mut self,
        commit: &Commit<'_>,
    ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
        async move {
            let result = self.commit_in(commit).await;
            self.release(matches!(result, Err(CommitError::Transient(_))));
            result
        }
    }
}

#[allow(clippy::manual_async_fn)]
impl ProgressStore for PgStore {
    fn claim(
        &mut self,
        req: &ClaimRequest,
    ) -> impl Future<Output = Result<State, ClaimError>> + Send {
        async move {
            let result = self.claim_in(req).await;
            self.release(matches!(result, Err(ClaimError::Transient(_))));
            result
        }
    }

    fn claim_detector(
        &mut self,
        writer: &str,
        requests: Vec<ClaimRequest>,
    ) -> impl Future<Output = Result<Vec<State>, ClaimError>> + Send {
        async move {
            let result = self.claim_detector_in(writer, &requests).await;
            self.release(matches!(result, Err(ClaimError::Transient(_))));
            result
        }
    }
}

#[allow(clippy::manual_async_fn)]
impl EgressStore for PgStore {
    fn claim_egress(
        &mut self,
        req: &ClaimRequest,
    ) -> impl Future<Output = Result<EgressClaim, ClaimError>> + Send {
        async move {
            let result = self.claim_egress_in(req).await;
            self.release(matches!(result, Err(ClaimError::Transient(_))));
            result
        }
    }

    fn start_seed(
        &mut self,
        seed: &SeedStart<'_>,
    ) -> impl Future<Output = Result<i64, SeedError>> + Send {
        async move {
            let result = self.start_seed_in(seed).await;
            self.release(matches!(
                result,
                Err(SeedError::Commit(CommitError::Transient(_)))
            ));
            result
        }
    }

    fn start_at(&mut self, at: &Progress) -> impl Future<Output = Result<i64, CommitError>> + Send {
        async move {
            let result = self.start_at_in(at).await;
            self.release(matches!(result, Err(CommitError::Transient(_))));
            result
        }
    }

    fn restart_at(
        &mut self,
        at: &Progress,
    ) -> impl Future<Output = Result<i64, CommitError>> + Send {
        async move {
            let result = self.restart_at_in(at).await;
            self.release(matches!(result, Err(CommitError::Transient(_))));
            result
        }
    }

    fn commit_egress(
        &mut self,
        commit: &EgressCommit<'_>,
    ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
        async move {
            let result = self.commit_egress_in(commit).await;
            self.release(matches!(result, Err(CommitError::Transient(_))));
            result
        }
    }

    fn describe(
        &mut self,
        table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send {
        async move {
            let result = self.discover_in(table).await;
            self.settle(result)
        }
    }
}

#[allow(clippy::manual_async_fn)]
impl KeyIndexStore for PgStore {
    fn key_head(
        &mut self,
        table: [u8; 16],
    ) -> impl Future<Output = Result<Option<i64>, WriteError>> + Send {
        async move {
            let result = async { key_index::head(self.open().await?, table).await }.await;
            self.settle(result)
        }
    }

    fn key_lookup(
        &mut self,
        table: [u8; 16],
        keys: &[&[u8]],
    ) -> impl Future<Output = Result<Vec<KeyEntry>, WriteError>> + Send {
        async move {
            let result = async { key_index::lookup(self.open().await?, table, keys).await }.await;
            self.settle(result)
        }
    }

    fn commit_key_index(
        &mut self,
        progress: &Progress,
        write: &KeyIndexWrite<'_>,
    ) -> impl Future<Output = Result<(), CommitError>> + Send {
        async move {
            let result = self.commit_key_index_in(progress, write).await;
            self.release(matches!(result, Err(CommitError::Transient(_))));
            result
        }
    }
}

async fn write_txn(session: &mut PgSession, commit: &Commit<'_>) -> Result<u64, CommitError> {
    let rows_affected = write_tables(session, commit.tables).await?;
    if let Some(progress) = commit.progress {
        write_parked(session, progress, commit.parked).await?;
        match progress::update_progress(session, progress).await {
            Ok(()) => {}
            Err(UpdateError::Fenced) => return Err(CommitError::Fenced),
            Err(UpdateError::Driver(err)) => return Err(err.into()),
        }
    }
    Ok(rows_affected)
}

async fn write_tables(session: &mut PgSession, tables: &[TableOps]) -> Result<u64, CommitError> {
    let schema = session.schema().clone();
    let mut rows_affected = 0u64;
    {
        let client = session.client_mut()?;
        for ops in tables.iter().filter(|ops| !ops.ops.is_empty()) {
            let insert_sql = render_insert(&schema, &ops.table, &ops.columns, &ops.key, ops.mode);
            let delete_sql = render_delete(&schema, &ops.table, &ops.columns, &ops.key);
            let needs_insert = ops
                .ops
                .iter()
                .any(|planned| matches!(planned.op, Op::Upsert(_)));
            let needs_delete = ops
                .ops
                .iter()
                .any(|planned| matches!(planned.op, Op::Delete(_)));
            let insert_stmt = if needs_insert {
                Some(
                    client
                        .prepare(&insert_sql)
                        .await
                        .map_err(from_driver)
                        .map_err(|err| table_err(&ops.table, err))?,
                )
            } else {
                None
            };
            let delete_stmt = if needs_delete {
                Some(
                    client
                        .prepare(&delete_sql)
                        .await
                        .map_err(from_driver)
                        .map_err(|err| table_err(&ops.table, err))?,
                )
            } else {
                None
            };
            for planned in &ops.ops {
                let (stmt, cells) = match &planned.op {
                    Op::Upsert(row) => (insert_stmt.as_ref(), row.as_slice()),
                    Op::Delete(key) => (delete_stmt.as_ref(), key.as_slice()),
                };
                let Some(stmt) = stmt else {
                    return Err(internal(Some(ops.table.clone())));
                };
                let params: Vec<&(dyn ToSql + Sync)> = cells
                    .iter()
                    .map(|value| value as &(dyn ToSql + Sync))
                    .collect();
                let written = client
                    .execute(stmt, &params)
                    .await
                    .map_err(from_driver)
                    .map_err(|err| table_err(&ops.table, err))?;
                rows_affected = rows_affected.saturating_add(written);
            }
        }
    }
    Ok(rows_affected)
}

/// Columns, rows, then the fenced position as the last statement, in the caller's transaction.
async fn write_egress_txn(
    session: &mut PgSession,
    commit: &EgressCommit<'_>,
) -> Result<u64, CommitError> {
    if let Some(ops) = commit.ops {
        for column in commit.added {
            let sql = render_add_column(session.schema(), &ops.table, column);
            session
                .execute(&sql)
                .await
                .map_err(|err| table_err(&ops.table, err))?;
        }
    }
    let rows_affected = write_tables(session, commit.ops.map_or(&[], std::slice::from_ref)).await?;
    match progress::update_egress_progress(session, commit.progress, commit.seed_done).await {
        Ok(()) => Ok(rows_affected),
        Err(UpdateError::Fenced) => Err(CommitError::Fenced),
        Err(UpdateError::Driver(err)) => Err(err.into()),
    }
}

async fn write_parked(
    session: &mut PgSession,
    progress: &Progress,
    parked: &[crate::write::Parked],
) -> Result<(), CommitError> {
    if parked.is_empty() {
        return Ok(());
    }
    let client = session.client_mut()?;
    let stmt = client.prepare(LETTER_INSERT).await.map_err(from_driver)?;
    for row in parked {
        let key = meta::encode_payload(row.key.as_ref());
        let value = meta::encode_payload(row.value.as_ref());
        let tbl = row
            .table
            .as_ref()
            .map(|name| name.as_str().to_owned())
            .unwrap_or_default();
        let reason = meta::reason_label(row.reason);
        let bytes = meta::letter_bytes(row.key.as_ref(), row.value.as_ref());
        let timestamp_ms = row.timestamp_ms.ok_or_else(|| internal(None))?;
        let params: [&(dyn ToSql + Sync); 15] = [
            &progress.writer,
            &progress.stream,
            &row.at.partition,
            &row.at.at.frame,
            &tbl,
            &reason,
            &timestamp_ms,
            &key.kind,
            &key.json,
            &key.raw,
            &value.kind,
            &value.json,
            &value.raw,
            &bytes,
            &row.field,
        ];
        client.execute(&stmt, &params).await.map_err(from_driver)?;
    }
    Ok(())
}

fn reject_shape(commit: &Commit<'_>) -> Result<(), CommitError> {
    if commit.progress.is_none() && (!commit.parked.is_empty() || commit.before_commit.is_some()) {
        return Err(internal(None));
    }
    for ops in commit.tables {
        check_ops(ops)?;
    }
    if commit.progress.is_some() {
        for row in commit.parked {
            if let Some(table) = &row.table {
                plain_commit(table.as_str(), Some(table))?;
            }
        }
    }
    Ok(())
}

fn check_ops(ops: &TableOps) -> Result<(), CommitError> {
    plain_commit(ops.table.as_str(), Some(&ops.table))?;
    for column in &ops.columns {
        plain_commit(column.name.as_str(), Some(&ops.table))?;
    }
    for key in &ops.key {
        plain_commit(key.as_str(), Some(&ops.table))?;
    }
    let mut has_upsert = false;
    let mut has_delete = false;
    for planned in &ops.ops {
        match &planned.op {
            Op::Upsert(row) => {
                has_upsert = true;
                if row.len() != ops.columns.len() {
                    return Err(internal(Some(ops.table.clone())));
                }
            }
            Op::Delete(key) => {
                has_delete = true;
                if ops.mode != ApplyMode::Upsert || key.len() != ops.key.len() {
                    return Err(internal(Some(ops.table.clone())));
                }
            }
        }
    }
    let keyed = matches!(ops.mode, ApplyMode::Upsert | ApplyMode::DoNothing);
    if keyed && has_upsert && ops.key.is_empty() {
        return Err(internal(Some(ops.table.clone())));
    }
    if has_delete && ops.key.is_empty() {
        return Err(internal(Some(ops.table.clone())));
    }
    if keyed {
        for key in &ops.key {
            if !ops.columns.iter().any(|column| &column.name == key) {
                return Err(internal(Some(ops.table.clone())));
            }
        }
    }
    Ok(())
}

#[derive(Debug)]
struct ForeignWriteGrant {
    relation: String,
}

impl std::fmt::Display for ForeignWriteGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "relation \"{}\" has a foreign write grant",
            self.relation
        )
    }
}

impl std::error::Error for ForeignWriteGrant {}

fn foreign_write_grant(relation: &str) -> WriteError {
    WriteError::classified(
        String::new(),
        RetryHint::Permanent,
        "writer_relation_write_grant",
        Some(Box::new(ForeignWriteGrant {
            relation: relation.to_owned(),
        })),
    )
}

fn plain_name(name: &str) -> Result<(), WriteError> {
    if is_plain_identifier(name) {
        Ok(())
    } else {
        Err(WriteError::classified(
            String::new(),
            RetryHint::Permanent,
            "identifier",
            None,
        ))
    }
}

fn plain_commit(name: &str, table: Option<&ObjectName>) -> Result<(), CommitError> {
    plain_name(name).map_err(|err| CommitError::Permanent {
        table: table.cloned(),
        sqlstate: err.sqlstate().to_owned(),
        redacted_message: err.redacted_message(),
    })
}

fn internal(table: Option<ObjectName>) -> CommitError {
    CommitError::Permanent {
        table,
        sqlstate: String::new(),
        redacted_message: "internal",
    }
}

fn table_err(table: &ObjectName, err: WriteError) -> CommitError {
    match err.retry_hint() {
        RetryHint::Retryable => CommitError::Transient(err),
        RetryHint::Permanent => CommitError::Permanent {
            table: Some(table.clone()),
            sqlstate: err.sqlstate().to_owned(),
            redacted_message: err.redacted_message(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unfenced_hook_is_rejected() {
        let hook = std::sync::atomic::AtomicUsize::new(0);
        let commit = Commit {
            tables: &[],
            parked: &[],
            progress: None,
            before_commit: Some(&hook),
        };
        let mut store = PgStore {
            config: None,
            session: None,
            session_mode: SessionMode::Held,
            meta_mode: MetaMode::Bootstrap,
            verify_export_keys: false,
            policy: None,
        };
        assert!(matches!(
            store.commit(&commit).await,
            Err(CommitError::Permanent {
                redacted_message: "internal",
                ..
            })
        ));
        assert!(store.session().is_none());
        assert_eq!(hook.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// P13.7 ticket 12c (SV12): a refused host never sees a connection attempt.
    #[tokio::test]
    async fn egress_policy_store_refuses_before_any_socket_opens() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback listener");
        let port = listener.local_addr().expect("addr").port();
        let config = PgConfig::new(
            "127.0.0.1",
            port,
            "u",
            crate::Secret::new("marker-password".to_owned()),
            "db",
        );
        let mut store =
            PgStore::egress(config).with_egress_policy(Arc::new(EgressPolicy::strict()));

        let error = store
            .verify_export_key(&ObjectName::new("orders"), &[ColumnName::new("id")])
            .await
            .unwrap_err();
        let accepted =
            tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept()).await;

        assert_eq!(error.redacted_message(), "egress_policy");
        assert_eq!(error.retry_hint(), RetryHint::Permanent);
        let source = std::error::Error::source(&error)
            .expect("refusal")
            .to_string();
        assert!(
            source.contains("127.0.0.1") && source.contains("loopback"),
            "{source}"
        );
        assert!(!source.contains("marker-password"));
        assert!(accepted.is_err(), "a connection reached the refused host");
    }

    #[tokio::test]
    async fn export_key_probe_refuses_empty_key_before_connecting() {
        let mut store = PgStore {
            config: None,
            session: None,
            session_mode: SessionMode::Held,
            meta_mode: MetaMode::Bootstrap,
            verify_export_keys: false,
            policy: None,
        };
        let error = store
            .verify_export_key(&ObjectName::new("orders"), &[])
            .await
            .unwrap_err();
        assert_eq!(error.retry_hint(), RetryHint::Permanent);
        assert_eq!(error.redacted_message(), "empty_export_key");
        assert!(store.session().is_none());
    }

    #[test]
    fn export_key_probe_refuses_missing_index() {
        for (matched, allow_absent) in [(Some(false), true), (Some(false), false), (None, false)] {
            let error = export_index_result(matched, allow_absent).unwrap_err();
            assert_eq!(error.retry_hint(), RetryHint::Permanent);
            assert_eq!(error.redacted_message(), "missing_export_unique_index");
        }
        assert!(export_index_result(None, true).is_ok());
        assert!(export_index_result(Some(true), false).is_ok());
    }
}
