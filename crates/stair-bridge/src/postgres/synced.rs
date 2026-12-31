// SPDX-License-Identifier: Apache-2.0
//! All SQL of synced tables (P12.48 PD3), and the waits for the locks of Operational tables
//! (PD7).
//!
//! A synced table has a *store*, `stair_sync.t_<table id>`: one row for each key that an app
//! touched, with the key in `k<column id>` and each other column in `c<column id>`. Triggers
//! write it. `stair_sync.synced_table` holds one row for each such table, which says how far
//! an apply has come with it (PD2). The statements depend on the [`SyncShape`] and, for a
//! merge, on the columns that the row holds. The caller opens and commits the transaction,
//! except for [`mark_batch`].
//!
//! A sync runs as the writer role: a [`Stage`] takes the view's rows, then [`merge`] writes
//! them. Everything else that changes something needs the org's owning role.
//!
//! Nobody writes a store without a lock on its table (ST6). An app's write has one, and the
//! others here take it or say that the caller must.
//!
//! A merge holds a table for as long as it takes, so an apply asks for a lock briefly and
//! comes back later.

use std::collections::BTreeMap;
use std::pin::Pin;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;

use super::error::from_driver;
use super::function::hex;
use super::provision::{OrgRoles, PgRelation, ident, literal, qualified};
use super::render::quote_ident;
use super::session::PgSession;
use super::stmt::{Param, Statement};
use super::types::{logical_to_ddl, logical_to_type};
use crate::ids::ColumnName;
use crate::write::{LogicalType, WriteError};

/// Rows that one marking batch marks, so that it holds the table for a fraction of a second.
const MARK_BATCH_ROWS: usize = 10_000;

const CREATE_SCHEMA: &str = "CREATE SCHEMA IF NOT EXISTS stair_sync";

const CREATE_ROW_TABLE: &str = "\
CREATE TABLE IF NOT EXISTS stair_sync.synced_table (
  table_id bytea PRIMARY KEY,
  phase text NOT NULL CHECK (phase IN ('marking', 'ready', 'live', 'leaving')),
  columns jsonb NOT NULL,
  marked_to text[],
  snapshot_id bigint)";

/// The triggers of a table in the store's name space, and the functions of one store.
const OUR_TRIGGERS: &str = "\
SELECT tgname::text FROM pg_catalog.pg_trigger \
WHERE tgrelid = pg_catalog.to_regclass($1::text) \
AND pg_catalog.starts_with(tgname::text, 'stair_sync_')";

const OUR_FUNCTIONS: &str = "\
SELECT p.proname::text FROM pg_catalog.pg_proc p \
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
WHERE n.nspname = 'stair_sync' AND pg_catalog.starts_with(p.proname::text, $1::text)";

/// `true` when the store carries the digest of these statements and every trigger is on.
/// Binds: store, digest, relation, number of triggers.
const OBSERVE_INSTALLED: &str = "\
SELECT (coalesce(pg_catalog.obj_description(pg_catalog.to_regclass($1::text), 'pg_class'), '') \
    = $2::text \
  AND (SELECT count(*) FROM pg_catalog.pg_trigger \
    WHERE tgrelid = pg_catalog.to_regclass($3::text) AND tgenabled = 'O' \
    AND pg_catalog.starts_with(tgname::text, 'stair_sync_')) = $4::text::bigint)::text";

/// The primary key's columns, in key order. Binds: relation.
const PRIMARY_KEY_ORDER: &str = "\
SELECT a.attname::text FROM pg_catalog.pg_index i \
CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
WHERE i.indrelid = pg_catalog.to_regclass($1::text) AND i.indisprimary ORDER BY k.ord";

/// Who fills a column of a synced table. A column keeps its owner while the table has a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Owner {
    /// Part of the primary key.
    Key,
    /// The pipeline fills it, or filled it once; an app's write to it is an edit.
    Pipeline,
    /// Only apps write it.
    Own,
}

/// One column of a synced table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncColumn {
    /// The catalog's column id, which names the column in the store.
    pub id: u32,
    /// The column's name in the table.
    pub name: ColumnName,
    /// Its type.
    pub ty: LogicalType,
    /// Who fills it.
    pub owner: Owner,
    /// Whether the view returns the column now.
    pub returned: bool,
}

/// What the statements of one synced table need.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncShape {
    /// The table's id, which names its store.
    pub table_id: [u8; 16],
    /// The table's relation.
    pub relation: PgRelation,
    /// Every column of the table, the key's included.
    pub columns: Vec<SyncColumn>,
}

/// How far an apply has come with a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// The triggers record, and existing rows are not all marked yet.
    Marking,
    /// Every row that existed is marked; the document does not name the view yet.
    Ready,
    /// The document names the view.
    Live,
    /// The document no longer names it.
    Leaving,
}

impl Phase {
    fn read(text: &str) -> Option<Phase> {
        match text {
            "marking" => Some(Phase::Marking),
            "ready" => Some(Phase::Ready),
            "live" => Some(Phase::Live),
            "leaving" => Some(Phase::Leaving),
            _ => None,
        }
    }
}

/// The row of one table; a plain table has none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncedRow {
    /// How far an apply has come.
    pub phase: Phase,
    /// The columns of the table, in the order of their ids.
    pub columns: Vec<RowColumn>,
    /// The view's snapshot that the last sync applied.
    pub snapshot_id: Option<i64>,
}

/// One column as the row holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowColumn {
    /// The catalog's column id.
    pub id: u32,
    /// The column's name in the table.
    pub name: String,
    /// Who fills it.
    pub owner: Owner,
}

/// The row of every table that has one, by table id. Empty for an org that never had a synced
/// table.
///
/// # Errors
///
/// A [`WriteError`] of the driver, or a Permanent one for a row that does not read.
pub async fn synced_rows(db: &mut PgSession) -> Result<BTreeMap<[u8; 16], SyncedRow>, WriteError> {
    let exists = "SELECT (pg_catalog.to_regclass('stair_sync.synced_table') IS NOT NULL)::text";
    if !is_true(db, bound(exists, &[])).await? {
        return Ok(BTreeMap::new());
    }
    let sql = "SELECT pg_catalog.encode(table_id, 'hex'), phase, columns::text, \
        snapshot_id::text FROM stair_sync.synced_table";
    let rows = db.query_statement_rows(&bound(sql, &[])).await?;
    rows.into_iter()
        .map(|cells| read_row(cells).ok_or_else(unreadable))
        .collect()
}

/// Makes the store, its columns, the triggers, the grants and the row equal `shape`, in the
/// caller's transaction, which is the one that creates the relation or adds its columns. With
/// no row, or a `leaving` one, it starts anew as `marking` with an empty store. Otherwise the
/// phase and the marks stay. Changes nothing, and locks nothing, when all is there.
///
/// # Errors
///
/// `55P03` when the table's lock does not come in time; a Permanent [`WriteError`] for a shape
/// with no key or with a name that is not a plain identifier.
pub async fn prepare(
    db: &mut PgSession,
    shape: &SyncShape,
    roles: &OrgRoles,
) -> Result<(), WriteError> {
    let install = render_install(shape, roles)?;
    let columns = row_columns(shape);
    let row = synced_rows(db).await?.remove(&shape.table_id);
    let starts_anew = row.as_ref().is_none_or(|row| row.phase == Phase::Leaving);
    let relation = qualified(&shape.relation)?;
    let store = store_relation(shape.table_id);
    let table = table_hex(shape.table_id);
    if !starts_anew && row.is_some_and(|row| row.columns == columns) {
        let triggers = install.triggers.to_string();
        let installed = bound(
            OBSERVE_INSTALLED,
            &[&store, &install.digest, &relation, &triggers],
        );
        if is_true(db, installed).await? {
            return Ok(());
        }
    }

    lock(db, &shape.relation, LockFor::Ddl).await?;
    // The functions name every column of the store, so all of them are written again.
    drop_triggers(db, shape.table_id, &relation).await?;
    if starts_anew {
        db.execute(&format!("DROP TABLE IF EXISTS {store}")).await?;
    }
    for sql in &install.statements {
        db.execute(sql).await?;
    }
    grant_temporary(db, roles).await?;
    let comment = literal(&install.digest, "digest")?;
    db.execute(&format!("COMMENT ON TABLE {store} IS {comment}"))
        .await?;

    // With a `leaving` row, everything about the sync starts over.
    let sql = "INSERT INTO stair_sync.synced_table AS r (table_id, phase, columns) \
        VALUES (pg_catalog.decode($1::text, 'hex'), 'marking', $2::text::jsonb) \
        ON CONFLICT (table_id) DO UPDATE SET columns = excluded.columns, \
        phase = CASE r.phase WHEN 'leaving' THEN 'marking' ELSE r.phase END, \
        marked_to = CASE r.phase WHEN 'leaving' THEN NULL ELSE r.marked_to END, \
        snapshot_id = CASE r.phase WHEN 'leaving' THEN NULL ELSE r.snapshot_id END";
    let columns = to_json(&columns)?;
    db.execute_statement(&bound(sql, &[&table, &columns]))
        .await
        .map(drop)
}

/// Marks the next batch of existing rows as the app's, in its own transaction, and keeps the
/// last key in the row. `false`: the row is `ready`, or was past marking.
///
/// # Errors
///
/// `55P03` when the table's lock does not come in time; a Permanent [`WriteError`] when the
/// table has no row.
pub async fn mark_batch(db: &mut PgSession, shape: &SyncShape) -> Result<bool, WriteError> {
    db.begin().await?;
    match mark_next(db, shape).await {
        Ok(more) => {
            db.commit().await?;
            Ok(more)
        }
        Err(err) => {
            // The batch's error says more than a failed rollback of a session that is lost.
            let _ = db.rollback().await;
            Err(err)
        }
    }
}

/// Sets the row `live` with no applied snapshot, in the transaction that changes the document.
///
/// # Errors
///
/// A Permanent [`WriteError`] unless the row is `ready` or `live` and holds exactly the columns
/// and owners of `shape`.
pub async fn go_live(db: &mut PgSession, shape: &SyncShape) -> Result<(), WriteError> {
    let sql = "UPDATE stair_sync.synced_table SET phase = 'live', snapshot_id = NULL \
        WHERE table_id = pg_catalog.decode($1::text, 'hex') AND phase IN ('ready', 'live') \
        AND columns = $2::text::jsonb";
    let table = table_hex(shape.table_id);
    let columns = to_json(&row_columns(shape))?;
    let updated = db
        .execute_statement(&bound(sql, &[&table, &columns]))
        .await?;
    if updated == 0 {
        return Err(WriteError::refused("synced table not ready"));
    }
    Ok(())
}

/// Turns a `live` row `leaving`, in the transaction that changes the document.
///
/// # Errors
///
/// A [`WriteError`] of the driver.
pub async fn stop(db: &mut PgSession, table: [u8; 16]) -> Result<(), WriteError> {
    let sql = "UPDATE stair_sync.synced_table SET phase = 'leaving' \
        WHERE table_id = pg_catalog.decode($1::text, 'hex') AND phase = 'live'";
    db.execute_statement(&bound(sql, &[&table_hex(table)]))
        .await
        .map(drop)
}

/// Takes the table's lock for DDL, then drops the triggers, their functions, the store, the
/// writer's row rights and the row. In the caller's transaction.
///
/// # Errors
///
/// `55P03` when the table's lock does not come in time.
pub async fn take_down(
    db: &mut PgSession,
    table: [u8; 16],
    relation: &PgRelation,
    roles: &OrgRoles,
) -> Result<(), WriteError> {
    let writer = ident(&roles.writer, "identifier: writer role")?;
    let target = qualified(relation)?;
    lock(db, relation, LockFor::Ddl).await?;
    drop_triggers(db, table, &target).await?;
    let store = store_relation(table);
    db.execute(&format!("DROP TABLE IF EXISTS {store}")).await?;
    db.execute(&format!(
        "REVOKE SELECT, INSERT, UPDATE, DELETE ON {target} FROM {writer}"
    ))
    .await?;
    let sql = "DELETE FROM stair_sync.synced_table \
        WHERE table_id = pg_catalog.decode($1::text, 'hex')";
    db.execute_statement(&bound(sql, &[&table_hex(table)]))
        .await
        .map(drop)
}

/// One value of the ten column types, in the form that a [`Stage`] sends. A double keeps its
/// bits.
#[derive(Debug, Clone, PartialEq)]
pub enum SyncValue {
    /// SQL NULL, of any type.
    Null,
    /// `boolean`.
    Bool(bool),
    /// `integer`.
    Integer(i32),
    /// `bigint`.
    BigInt(i64),
    /// `double precision`.
    Double(f64),
    /// `text` and `varchar`.
    Text(String),
    /// `bytea`.
    Bytes(Vec<u8>),
    /// `jsonb`, as text.
    Json(String),
    /// `timestamp`: microseconds since 1970. `i64::MIN` and `MAX` are the infinities.
    Timestamp(i64),
    /// `timestamptz`, counted as [`SyncValue::Timestamp`].
    Timestamptz(i64),
}

/// The temporary table of a merge that rows are copied into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Rows,
    Gone,
}

/// The `COPY` into one temporary table.
struct Target {
    copy: String,
    types: Vec<Type>,
}

/// How many rows a [`Stage`] holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Staged {
    /// Rows of the view.
    pub rows: u64,
    /// Keys that the view no longer returns.
    pub gone: u64,
}

/// The rows of the view on their way into the temporary tables of [`merge`], in the caller's
/// transaction. A value that the table cannot hold, a null key and a key that comes twice are
/// refused by Postgres with their SQLSTATE, at the latest by [`Stage::close`].
pub struct Stage<'a> {
    db: &'a mut PgSession,
    rows: Target,
    gone: Target,
    /// Takes a key that is in both tables out of the gone ones: it is a changed key.
    changed_keys: String,
    copying: Option<(Side, Pin<Box<BinaryCopyInWriter>>)>,
    staged: Staged,
}

impl Stage<'_> {
    /// Creates the two temporary tables, which take their types from the table of `shape`.
    ///
    /// # Errors
    ///
    /// A [`WriteError`] of the driver; a Permanent one for a shape with no key or with a name
    /// that is not a plain identifier.
    pub async fn open<'a>(
        db: &'a mut PgSession,
        shape: &SyncShape,
    ) -> Result<Stage<'a>, WriteError> {
        let relation = qualified(&shape.relation)?;
        let (keys, _) = quoted_columns(shape)?;
        let key_names = list(&keys, |key| key.store.clone());
        let mut targets = Vec::new();
        for (name, returned_too) in [("sync_rows", true), ("sync_gone", false)] {
            // In the shape's order, which is the order of the values of a row.
            let mut columns = Vec::new();
            let mut aliases = Vec::new();
            let mut types = Vec::new();
            for column in &shape.columns {
                let prefix = match column.owner {
                    Owner::Key => 'k',
                    _ if returned_too && column.returned => 'c',
                    _ => continue,
                };
                let staged = format!("\"{prefix}{}\"", column.id);
                let source = ident(column.name.as_str(), "identifier: column")?;
                aliases.push(format!("{source} AS {staged}"));
                columns.push(staged);
                types.push(logical_to_type(column.ty));
            }
            db.execute(&format!(
                "CREATE TEMPORARY TABLE {name} ON COMMIT DROP AS SELECT {} FROM {relation} \
                 WITH NO DATA",
                aliases.join(", ")
            ))
            .await?;
            db.execute(&format!(
                "ALTER TABLE pg_temp.{name} ADD PRIMARY KEY ({key_names})"
            ))
            .await?;
            let copy = format!(
                "COPY pg_temp.{name} ({}) FROM STDIN (FORMAT binary)",
                columns.join(", ")
            );
            targets.push(Target { copy, types });
        }
        let [rows, gone] = <[Target; 2]>::try_from(targets).map_err(|_| unreadable())?;
        let same = key_match(&keys, "g", "r");
        Ok(Stage {
            db,
            rows,
            gone,
            changed_keys: format!(
                "DELETE FROM pg_temp.sync_gone g USING pg_temp.sync_rows r WHERE {same}"
            ),
            copying: None,
            staged: Staged::default(),
        })
    }

    /// Adds rows of the view: one value for each column of the shape that is part of the key or
    /// that the view returns, in the shape's order.
    ///
    /// # Errors
    ///
    /// A [`WriteError`] of the driver; a Permanent one for a row of another shape.
    pub async fn rows(&mut self, batch: &[Vec<SyncValue>]) -> Result<(), WriteError> {
        self.send(Side::Rows, batch).await
    }

    /// Adds keys that the view no longer returns: the values of the key columns, in the shape's
    /// order.
    ///
    /// # Errors
    ///
    /// As [`Stage::rows`].
    pub async fn gone(&mut self, keys: &[Vec<SyncValue>]) -> Result<(), WriteError> {
        self.send(Side::Gone, keys).await
    }

    /// Says that the worker still reads. Postgres ends a transaction that is silent for 10 s
    /// (P13.11 D5); an open `COPY` is a running statement, so it needs nothing.
    ///
    /// # Errors
    ///
    /// A [`WriteError`] of the driver.
    pub async fn alive(&mut self) -> Result<(), WriteError> {
        if self.copying.is_none() {
            self.db.execute("SELECT 1").await?;
        }
        Ok(())
    }

    /// Ends the copy and readies the two tables for [`merge`].
    ///
    /// # Errors
    ///
    /// A [`WriteError`] with the SQLSTATE of a row that Postgres refuses.
    pub async fn close(mut self) -> Result<Staged, WriteError> {
        self.finish().await?;
        self.staged.gone -= self.db.execute(&self.changed_keys).await?;
        for table in ["sync_rows", "sync_gone"] {
            self.db.execute(&format!("ANALYZE pg_temp.{table}")).await?;
        }
        Ok(self.staged)
    }

    async fn send(&mut self, side: Side, batch: &[Vec<SyncValue>]) -> Result<(), WriteError> {
        if self.copying.as_ref().is_none_or(|(open, _)| *open != side) {
            self.finish().await?;
            let target = match side {
                Side::Rows => &self.rows,
                Side::Gone => &self.gone,
            };
            let writer = self.db.copy_in(&target.copy, &target.types).await?;
            self.copying = Some((side, writer));
        }
        let types = match side {
            Side::Rows => &self.rows.types,
            Side::Gone => &self.gone.types,
        };
        let Some((_, writer)) = &mut self.copying else {
            return Err(unreadable());
        };
        for row in batch {
            // The driver panics on another length, and blames the connection for another type.
            if row.len() != types.len() || !row.iter().zip(types).all(|(value, ty)| value.fits(ty))
            {
                return Err(WriteError::refused("synced row of another shape"));
            }
            writer
                .as_mut()
                .write_raw(row.iter())
                .await
                .map_err(from_driver)?;
        }
        Ok(())
    }

    /// Ends the open `COPY`, if any, and counts its rows.
    async fn finish(&mut self) -> Result<(), WriteError> {
        let Some((side, mut writer)) = self.copying.take() else {
            return Ok(());
        };
        let copied = writer.as_mut().finish().await.map_err(from_driver)?;
        match side {
            Side::Rows => self.staged.rows += copied,
            Side::Gone => self.staged.gone += copied,
        }
        Ok(())
    }
}

/// How the worker compared the view's snapshot with the applied one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compare {
    /// The worker sent the changed rows and the gone keys.
    Sent,
    /// The worker sent every row of the view; a key with no row in it is gone.
    Full,
}

/// Writes the staged rows into the table of `shape` as ST4 says, and stores `snapshot` as the
/// applied one, in the transaction of the [`Stage`]. Returns the number of rows that changed,
/// deletes included. The table is locked only when a row would change.
///
/// The columns that the view returns are those of `shape`. Every other column that the table
/// has now is kept, also one that `shape` does not know yet. The caller has checked that the
/// sync may still write: the claim, the document and the run.
///
/// # Errors
///
/// `55P03` when the table's lock does not come in time; a Permanent [`WriteError`] when the
/// table has no row.
pub async fn merge(
    db: &mut PgSession,
    shape: &SyncShape,
    how: Compare,
    snapshot: i64,
) -> Result<u64, WriteError> {
    merge_steps(db, shape, how, snapshot, true).await
}

/// [`merge`] with the table's lock left out, for the test that shows what the lock is for
/// (ST-L4).
#[cfg(feature = "test-util")]
#[doc(hidden)]
pub async fn merge_without_lock(
    db: &mut PgSession,
    shape: &SyncShape,
    how: Compare,
    snapshot: i64,
) -> Result<u64, WriteError> {
    merge_steps(db, shape, how, snapshot, false).await
}

async fn merge_steps(
    db: &mut PgSession,
    shape: &SyncShape,
    how: Compare,
    snapshot: i64,
    locked: bool,
) -> Result<u64, WriteError> {
    let (keys, others) = quoted_columns(shape)?;
    let returned = others
        .into_iter()
        .filter(|column| column.returned)
        .map(|column| MergeColumn {
            id: column.id,
            name: column.name,
            store: column.store,
            owner: column.owner,
        })
        .collect();
    let mut sql = Merge {
        relation: qualified(&shape.relation)?,
        store: store_relation(shape.table_id),
        keys,
        returned,
        kept: Vec::new(),
    };
    // Only the transaction that changes the document moves edits, so the kept columns as they
    // are now find every key that a merge has to write for them.
    sql.kept = kept_columns(db, shape.table_id, &sql.returned).await?;
    let found = db.execute(&sql.compare(how)).await?;
    let mut changed = 0;
    if found > 0 {
        db.execute("ANALYZE pg_temp.sync_kept").await?;
        if locked {
            lock(db, &shape.relation, LockFor::Rows).await?;
        }
        // Under the lock no apply adds a column: every one that is there is saved and put back.
        sql.kept = kept_columns(db, shape.table_id, &sql.returned).await?;
        changed += sql.drop_rows(db).await?;
        if let Some(update) = sql.update_rows() {
            changed += db.execute(&update).await?;
        }
        changed += db.execute(&sql.insert_rows()).await?;
        for statement in sql.leave_store() {
            db.execute(&statement).await?;
        }
    }
    let sql = "UPDATE stair_sync.synced_table SET snapshot_id = $1::text::bigint \
        WHERE table_id = pg_catalog.decode($2::text, 'hex')";
    let (snapshot, table) = (snapshot.to_string(), table_hex(shape.table_id));
    if db
        .execute_statement(&bound(sql, &[&snapshot, &table]))
        .await?
        == 0
    {
        return Err(unreadable());
    }
    Ok(changed)
}

/// The snapshot of the view that the last sync applied; `None` asks for a full comparison.
///
/// # Errors
///
/// A [`WriteError`] of the driver.
pub async fn applied_snapshot(
    db: &mut PgSession,
    table: [u8; 16],
) -> Result<Option<i64>, WriteError> {
    let sql = "SELECT snapshot_id::text FROM stair_sync.synced_table \
        WHERE table_id = pg_catalog.decode($1::text, 'hex')";
    let found = texts(db, bound(sql, &[&table_hex(table)])).await?;
    found
        .first()
        .map(|text| text.parse().map_err(|_| unreadable()))
        .transpose()
}

/// The rows of a store whose edit of `from` can move to `to`, which has none of its own.
fn movable(from: u32, to: u32) -> String {
    format!("edited @> ARRAY[{from}] AND NOT edited @> ARRAY[{to}]")
}

/// Whether [`move_edits`] would move anything.
///
/// # Errors
///
/// A [`WriteError`] of the driver.
pub async fn edits_to_move(
    db: &mut PgSession,
    shape: &SyncShape,
    from: u32,
    to: u32,
) -> Result<bool, WriteError> {
    let store = store_relation(shape.table_id);
    let movable = movable(from, to);
    let sql = format!("SELECT (EXISTS (SELECT 1 FROM {store} WHERE {movable}))::text");
    is_true(db, bound(&sql, &[])).await
}

/// How many rows [`move_edits`] would move.
///
/// # Errors
///
/// A [`WriteError`] of the driver.
pub async fn movable_edits(
    db: &mut PgSession,
    table: [u8; 16],
    from: u32,
    to: u32,
) -> Result<u64, WriteError> {
    let store = store_relation(table);
    let movable = movable(from, to);
    let sql = format!("SELECT count(*)::text FROM {store} WHERE {movable}");
    let found = texts(db, bound(&sql, &[])).await?;
    let count = found.first().and_then(|text| text.parse().ok());
    count.ok_or_else(unreadable)
}

/// Whether `relation` holds a row.
///
/// # Errors
///
/// A [`WriteError`] of the driver.
pub async fn has_rows(db: &mut PgSession, relation: &PgRelation) -> Result<bool, WriteError> {
    let target = qualified(relation)?;
    let sql = format!("SELECT (EXISTS (SELECT 1 FROM {target}))::text");
    is_true(db, bound(&sql, &[])).await
}

/// Moves the edits of the stopped column `from` to the column `to` of the same type, where
/// `to` has none (ST11). A row that the view dropped keeps the old value as a saved one. The
/// caller holds the table's lock, and clears the applied snapshot id with [`go_live`].
///
/// # Errors
///
/// A [`WriteError`] of the driver.
pub async fn move_edits(
    db: &mut PgSession,
    shape: &SyncShape,
    from: u32,
    to: u32,
) -> Result<(), WriteError> {
    let store = store_relation(shape.table_id);
    let movable = movable(from, to);
    db.execute(&format!(
        "UPDATE {store} SET \"c{to}\" = \"c{from}\", \
         \"c{from}\" = CASE WHEN mark = 'dropped' THEN \"c{from}\" END, \
         edited = array_remove(edited, {from}) || {to} WHERE {movable}"
    ))
    .await
    .map(drop)
}

/// What an org admin gives back to the pipeline (ST10).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GiveBack {
    /// The edits of one column.
    Column(u32),
    /// Every edit.
    Edits,
    /// Every edit and every mark of an app.
    Rows,
}

/// Removes what `scope` names from the store and clears the applied snapshot id, so that the
/// next sync compares everything. The columns that the view does not return keep their values.
/// `shape` holds every column of the table. The caller holds the table's lock.
///
/// # Errors
///
/// A [`WriteError`] of the driver.
pub async fn give_back(
    db: &mut PgSession,
    shape: &SyncShape,
    scope: &GiveBack,
) -> Result<(), WriteError> {
    let store = store_relation(shape.table_id);
    let (_, others) = quoted_columns(shape)?;
    let given: Vec<&Quoted> = others
        .iter()
        .filter(|column| column.owner == Owner::Pipeline)
        .filter(|column| match scope {
            GiveBack::Column(id) => column.id == *id,
            GiveBack::Edits | GiveBack::Rows => true,
        })
        .collect();
    if !given.is_empty() {
        let flags = match scope {
            GiveBack::Column(id) => format!("array_remove(edited, {id})"),
            GiveBack::Edits | GiveBack::Rows => "'{}'".to_owned(),
        };
        // A dropped row keeps what the view did not return when the row went.
        let cells: String = given
            .iter()
            .map(|column| {
                let (id, cell) = (column.id, &column.store);
                let unflagged = if column.returned {
                    format!(" AND NOT edited @> ARRAY[{id}]")
                } else {
                    String::new()
                };
                format!(", {cell} = CASE WHEN mark = 'dropped'{unflagged} THEN {cell} END")
            })
            .collect();
        let ids = given
            .iter()
            .map(|column| column.id.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        db.execute(&format!(
            "UPDATE {store} SET edited = {flags}{cells} WHERE edited && ARRAY[{ids}]"
        ))
        .await?;
    }
    if *scope == GiveBack::Rows {
        db.execute(&format!(
            "DELETE FROM {store} WHERE mark IN ('created', 'deleted')"
        ))
        .await?;
    }
    // What holds no edit, no mark and no saved value says nothing about its key.
    let empty: String = others
        .iter()
        .map(|column| format!(" AND {} IS NULL", column.store))
        .collect();
    db.execute(&format!(
        "DELETE FROM {store} WHERE edited = '{{}}' AND (mark IS NULL OR (mark = 'dropped'{empty}))"
    ))
    .await?;
    let sql = "UPDATE stair_sync.synced_table SET snapshot_id = NULL \
        WHERE table_id = pg_catalog.decode($1::text, 'hex')";
    db.execute_statement(&bound(sql, &[&table_hex(shape.table_id)]))
        .await
        .map(drop)
}

/// How much a store holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoreCounts {
    /// Rows with an edit, by column id. A column with none is not listed.
    pub edits: BTreeMap<u32, u64>,
    /// Keys that apps created.
    pub created: u64,
    /// Keys that apps deleted.
    pub deleted: u64,
    /// Rows that the view dropped and that keep edits or values.
    pub saved: u64,
}

/// What the store of `table` holds.
///
/// # Errors
///
/// A [`WriteError`] of the driver, also when the table has no store.
pub async fn counts(db: &mut PgSession, table: [u8; 16]) -> Result<StoreCounts, WriteError> {
    let store = store_relation(table);
    let sql = format!(
        "SELECT mark, count(*)::text FROM {store} WHERE mark IS NOT NULL GROUP BY mark \
         UNION ALL SELECT flag::text, count(*)::text FROM {store}, unnest(edited) AS flag \
         GROUP BY flag"
    );
    let mut counts = StoreCounts::default();
    for cells in db.query_statement_rows(&bound(&sql, &[])).await? {
        let Ok([Some(what), Some(count)]) = <[Option<String>; 2]>::try_from(cells) else {
            return Err(unreadable());
        };
        let count = count.parse().map_err(|_| unreadable())?;
        match what.as_str() {
            "created" => counts.created = count,
            "deleted" => counts.deleted = count,
            "dropped" => counts.saved = count,
            column => {
                let column = column.parse().map_err(|_| unreadable())?;
                counts.edits.insert(column, count);
            }
        }
    }
    Ok(counts)
}

/// A column outside the key, as a merge names it: quoted in the table, and in the store and the
/// staged rows.
struct MergeColumn {
    id: u32,
    name: String,
    store: String,
    owner: Owner,
}

impl MergeColumn {
    fn flag(&self) -> String {
        format!("coalesce(s.edited @> ARRAY[{}], false)", self.id)
    }

    /// The value of a column that the view returns: the edit, or else the view's.
    fn refreshed(&self) -> String {
        let (flag, cell) = (self.flag(), &self.store);
        format!("CASE WHEN {flag} THEN s.{cell} ELSE r.{cell} END")
    }

    /// The value of a kept column of a row that exists: the edit, or else what the row holds.
    fn kept(&self) -> String {
        let (flag, cell, name) = (self.flag(), &self.store, &self.name);
        format!("CASE WHEN {flag} THEN s.{cell} ELSE t.{name} END")
    }
}

/// Every column outside the key that the row of `table` lists and `returned` does not.
async fn kept_columns(
    db: &mut PgSession,
    table: [u8; 16],
    returned: &[MergeColumn],
) -> Result<Vec<MergeColumn>, WriteError> {
    let sql = "SELECT columns::text FROM stair_sync.synced_table \
        WHERE table_id = pg_catalog.decode($1::text, 'hex')";
    let found = texts(db, bound(sql, &[&table_hex(table)])).await?;
    let columns: Vec<RowColumn> = found
        .first()
        .and_then(|json| serde_json::from_str(json).ok())
        .ok_or_else(unreadable)?;
    columns
        .into_iter()
        .filter(|column| {
            column.owner != Owner::Key && returned.iter().all(|other| other.id != column.id)
        })
        .map(|column| {
            Ok(MergeColumn {
                id: column.id,
                name: ident(&column.name, "identifier: column")?,
                store: format!("\"c{}\"", column.id),
                owner: column.owner,
            })
        })
        .collect()
}

/// `left.k1 = right.k1 AND …`, for two relations that name the key as the store does.
fn key_match(keys: &[Quoted], left: &str, right: &str) -> String {
    keys.iter()
        .map(|key| format!("{left}.{0} = {right}.{0}", key.store))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// The statements of one merge. In them `t` is the table, `s` the store, `r` the staged rows,
/// `g` the gone keys and `k` the keys whose row changes.
struct Merge {
    relation: String,
    store: String,
    keys: Vec<Quoted>,
    /// The columns outside the key that the view returns.
    returned: Vec<MergeColumn>,
    /// All other columns outside the key.
    kept: Vec<MergeColumn>,
}

impl Merge {
    /// The table `t` has the key of `other`, which names it as the store does.
    fn of_table(&self, other: &str) -> String {
        self.keys
            .iter()
            .map(|key| format!("t.{} = {other}.{}", key.name, key.store))
            .collect::<Vec<_>>()
            .join(" AND ")
    }

    /// Kept columns that can hold an edit: the pipeline columns that the view stopped returning.
    fn stopped(&self) -> impl Iterator<Item = &MergeColumn> {
        self.kept
            .iter()
            .filter(|column| column.owner == Owner::Pipeline)
    }

    /// Keeps, in `sync_kept`, the keys whose row would change.
    fn compare(&self, how: Compare) -> String {
        let Merge {
            relation,
            store,
            keys,
            returned,
            ..
        } = self;
        let first = keys.first().map_or("", |key| key.name.as_str());
        let differs: String = returned
            .iter()
            .map(|column| (column, column.refreshed()))
            .chain(self.stopped().map(|column| (column, column.kept())))
            .map(|(column, value)| format!(" OR t.{} IS DISTINCT FROM {value}", column.name))
            .collect();
        let staged_keys = list(keys, |key| format!("r.{}", key.store));
        let table_keys = list(keys, |key| format!("t.{}", key.name));
        let gone = match how {
            Compare::Sent => format!(
                "pg_temp.sync_gone g JOIN {relation} t ON {} LEFT JOIN {store} s ON {} \
                 WHERE s.mark IS NULL",
                self.of_table("g"),
                key_match(keys, "s", "g")
            ),
            Compare::Full => format!(
                "{relation} t LEFT JOIN {store} s ON {} WHERE s.mark IS NULL \
                 AND NOT EXISTS (SELECT FROM pg_temp.sync_rows r WHERE {})",
                self.of_table("s"),
                self.of_table("r")
            ),
        };
        format!(
            "CREATE TEMPORARY TABLE sync_kept ON COMMIT DROP AS \
             SELECT {staged_keys}, false AS gone FROM pg_temp.sync_rows r \
             LEFT JOIN {relation} t ON {} LEFT JOIN {store} s ON {} \
             WHERE coalesce(s.mark, 'dropped') = 'dropped' AND (t.{first} IS NULL{differs}) \
             UNION ALL SELECT {table_keys}, true FROM {gone}",
            self.of_table("r"),
            key_match(keys, "s", "r")
        )
    }

    /// Saves what the view cannot give back of each gone row, then deletes the rows.
    async fn drop_rows(&self, db: &mut PgSession) -> Result<u64, WriteError> {
        let Merge {
            relation,
            store,
            keys,
            kept,
            ..
        } = self;
        let store_keys = list(keys, |key| key.store.clone());
        let table_keys = list(keys, |key| format!("t.{}", key.name));
        let cells: String = kept
            .iter()
            .map(|column| format!(", {}", column.store))
            .collect();
        let values: String = kept
            .iter()
            .map(|column| format!(", {}", column.kept()))
            .collect();
        let held: String = kept
            .iter()
            .map(|column| format!(" OR t.{} IS NOT NULL", column.name))
            .collect();
        let taken: String = kept
            .iter()
            .map(|column| format!(", {0} = excluded.{0}", column.store))
            .collect();
        let stored = key_match(keys, "s", "k");
        db.execute(&format!(
            "INSERT INTO {store} ({store_keys}, mark{cells}) \
             SELECT {table_keys}, 'dropped'{values} FROM pg_temp.sync_kept k \
             JOIN {relation} t ON {} LEFT JOIN {store} s ON {stored} \
             WHERE k.gone AND s.mark IS NULL AND (cardinality(s.edited) > 0{held}) \
             ON CONFLICT ({store_keys}) DO UPDATE SET mark = 'dropped'{taken}",
            self.of_table("k")
        ))
        .await?;
        db.execute(&format!(
            "DELETE FROM {relation} t USING pg_temp.sync_kept k \
             LEFT JOIN {store} s ON {stored} \
             WHERE k.gone AND {} AND coalesce(s.mark, 'dropped') = 'dropped'",
            self.of_table("k")
        ))
        .await
    }

    /// Writes the rows that exist. `None` when no column of them can change.
    fn update_rows(&self) -> Option<String> {
        let sets = self
            .returned
            .iter()
            .map(|column| format!("{} = {}", column.name, column.refreshed()))
            .chain(
                self.stopped()
                    .map(|column| format!("{} = {}", column.name, column.kept())),
            )
            .collect::<Vec<_>>()
            .join(", ");
        let Merge {
            relation,
            store,
            keys,
            ..
        } = self;
        (!sets.is_empty()).then(|| {
            format!(
                "UPDATE {relation} t SET {sets} FROM pg_temp.sync_kept k \
                 JOIN pg_temp.sync_rows r ON {} LEFT JOIN {store} s ON {} \
                 WHERE NOT k.gone AND {} AND s.mark IS NULL",
                key_match(keys, "r", "k"),
                key_match(keys, "s", "k"),
                self.of_table("k")
            )
        })
    }

    /// Inserts new and returning rows. Each kept column takes what the store holds.
    fn insert_rows(&self) -> String {
        let Merge {
            relation,
            store,
            keys,
            returned,
            kept,
        } = self;
        let names = keys
            .iter()
            .map(|key| &key.name)
            .chain(returned.iter().chain(kept).map(|column| &column.name))
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let values = keys
            .iter()
            .map(|key| format!("r.{}", key.store))
            .chain(returned.iter().map(MergeColumn::refreshed))
            .chain(kept.iter().map(|column| format!("s.{}", column.store)))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "INSERT INTO {relation} ({names}) SELECT {values} FROM pg_temp.sync_kept k \
             JOIN pg_temp.sync_rows r ON {} LEFT JOIN {store} s ON {} \
             WHERE NOT k.gone AND coalesce(s.mark, 'dropped') = 'dropped' \
             AND NOT EXISTS (SELECT FROM {relation} t WHERE {})",
            key_match(keys, "r", "k"),
            key_match(keys, "s", "k"),
            self.of_table("k")
        )
    }

    /// Takes the saved values of the returned rows out of the store. Their edits stay.
    fn leave_store(&self) -> [String; 2] {
        let Merge {
            store,
            keys,
            returned,
            kept,
            ..
        } = self;
        let cells: String = returned
            .iter()
            .chain(kept)
            .map(|column| {
                let (flag, cell) = (column.flag(), &column.store);
                format!(", {cell} = CASE WHEN {flag} THEN s.{cell} END")
            })
            .collect();
        let back = format!(
            "NOT k.gone AND {} AND s.mark = 'dropped'",
            key_match(keys, "s", "k")
        );
        [
            format!(
                "DELETE FROM {store} s USING pg_temp.sync_kept k WHERE {back} AND s.edited = '{{}}'"
            ),
            format!(
                "UPDATE {store} s SET mark = NULL{cells} FROM pg_temp.sync_kept k WHERE {back}"
            ),
        ]
    }
}

/// Added to the server's `deadlock_timeout`: an autovacuum gives way only after that long.
const ABOVE_DEADLOCK_TIMEOUT_MS: u32 = 500;
/// Reads queue behind a wait for `ACCESS EXCLUSIVE`, so it ends. A wait shorter than the
/// reads of a busy table never finds a moment without one: this one is for reads of about a
/// second, where 9 of 10 applies need at most two tries (P12.48 U-3).
const ACCESS_EXCLUSIVE_WAIT_MS: u32 = 1000;

/// What a lock is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockFor {
    /// A change of the relation: reads stop too.
    Ddl,
    /// A change of its rows or indexes: reads go on, writes wait.
    Rows,
}

/// Every later wait for a lock in this transaction ends with `55P03` after the server's
/// `deadlock_timeout` plus 0.5 s.
///
/// # Errors
///
/// Returns a classified [`WriteError`] when the driver fails.
pub async fn wait_briefly(db: &mut PgSession) -> Result<(), WriteError> {
    let sql = format!(
        "SELECT pg_catalog.set_config('lock_timeout', \
         (setting::bigint + {ABOVE_DEADLOCK_TIMEOUT_MS})::text, true) \
         FROM pg_catalog.pg_settings WHERE name = 'deadlock_timeout'"
    );
    db.execute(&sql).await.map(drop)
}

/// Locks `relation` until the transaction ends: `EXCLUSIVE`, and for [`LockFor::Ddl`] then
/// `ACCESS EXCLUSIVE`. The first lock lets reads pass, so `ACCESS EXCLUSIVE` is never asked
/// for while a merge holds the table. The later waits of the transaction stay short.
///
/// # Errors
///
/// `55P03` when a lock does not come in time.
pub async fn lock(
    db: &mut PgSession,
    relation: &PgRelation,
    why: LockFor,
) -> Result<(), WriteError> {
    wait_briefly(db).await?;
    lock_table(db, relation, "EXCLUSIVE").await?;
    if why == LockFor::Ddl {
        db.execute(&format!(
            "SET LOCAL lock_timeout = {ACCESS_EXCLUSIVE_WAIT_MS}"
        ))
        .await?;
        lock_table(db, relation, "ACCESS EXCLUSIVE").await?;
    }
    Ok(())
}

/// Keeps merges off `relation` until the transaction ends, and changes nothing else: `ROW
/// SHARE`, which conflicts with a merge's lock and with DDL only. A statement that would take
/// the table's lock by itself, such as the body check of a function, asks for it here first,
/// so a `55P03` says which table is held.
///
/// # Errors
///
/// `55P03` when the wait that [`wait_briefly`] set passes.
pub async fn keep_off_merges(db: &mut PgSession, relation: &PgRelation) -> Result<(), WriteError> {
    lock_table(db, relation, "ROW SHARE").await
}

async fn lock_table(
    db: &mut PgSession,
    relation: &PgRelation,
    mode: &'static str,
) -> Result<(), WriteError> {
    let sql = format!(
        "LOCK TABLE {}.{} IN {mode} MODE",
        quote_ident(relation.schema.as_str()),
        quote_ident(relation.table.as_str())
    );
    db.execute(&sql).await.map(drop)
}

/// The 32 hex digits of a table id, as its relation's and store's names carry it.
fn table_hex(table: [u8; 16]) -> String {
    format!("{:032x}", u128::from_be_bytes(table))
}

fn store_relation(table: [u8; 16]) -> String {
    format!("stair_sync.\"t_{}\"", table_hex(table))
}

/// `sql` with every value bound as text.
fn bound(sql: &str, params: &[&str]) -> Statement {
    let params = params
        .iter()
        .map(|value| Param::Text(Some((*value).to_owned())))
        .collect();
    Statement::new(sql.to_owned(), params)
}

/// Whether the one `boolean` cell that `statement` returns, cast to text, is true.
async fn is_true(db: &mut PgSession, statement: Statement) -> Result<bool, WriteError> {
    let cells = db.query_row_text(&statement).await?;
    Ok(cells
        .first()
        .is_some_and(|cell| cell.as_deref() == Some("true")))
}

/// The first cell of every row of `statement`.
async fn texts(db: &mut PgSession, statement: Statement) -> Result<Vec<String>, WriteError> {
    let rows = db.query_statement_rows(&statement).await?;
    Ok(rows.into_iter().filter_map(|mut row| row.pop()?).collect())
}

fn unreadable() -> WriteError {
    WriteError::refused("synced table row")
}

fn to_json(columns: &[RowColumn]) -> Result<String, WriteError> {
    serde_json::to_string(columns).map_err(|_| unreadable())
}

/// The cells of one row, in the select order of [`synced_rows`].
fn read_row(cells: Vec<Option<String>>) -> Option<([u8; 16], SyncedRow)> {
    let [table, phase, columns, snapshot_id] = <[Option<String>; 4]>::try_from(cells).ok()?;
    let row = SyncedRow {
        phase: Phase::read(&phase?)?,
        columns: serde_json::from_str(&columns?).ok()?,
        snapshot_id: snapshot_id.map(|text| text.parse()).transpose().ok()?,
    };
    let table = u128::from_str_radix(&table?, 16).ok()?;
    Some((table.to_be_bytes(), row))
}

/// The columns of `shape` as the row holds them: by id, so that two shapes of one table compare.
fn row_columns(shape: &SyncShape) -> Vec<RowColumn> {
    let mut columns: Vec<RowColumn> = shape
        .columns
        .iter()
        .map(|column| RowColumn {
            id: column.id,
            name: column.name.as_str().to_owned(),
            owner: column.owner,
        })
        .collect();
    columns.sort_by_key(|column| column.id);
    columns
}

/// A column of a shape with its quoted names, in the table and in the store.
struct Quoted {
    name: String,
    store: String,
    ty: &'static str,
    owner: Owner,
    id: u32,
    returned: bool,
}

/// The key columns and the other columns of `shape`, names checked and quoted. By id, so that
/// the statements, and their digest, do not depend on the order of the shape.
fn quoted_columns(shape: &SyncShape) -> Result<(Vec<Quoted>, Vec<Quoted>), WriteError> {
    let mut columns: Vec<&SyncColumn> = shape.columns.iter().collect();
    columns.sort_by_key(|column| column.id);
    let mut keys = Vec::new();
    let mut others = Vec::new();
    for column in columns {
        let prefix = if column.owner == Owner::Key { 'k' } else { 'c' };
        let quoted = Quoted {
            name: ident(column.name.as_str(), "identifier: column")?,
            store: format!("\"{prefix}{}\"", column.id),
            ty: logical_to_ddl(column.ty),
            owner: column.owner,
            id: column.id,
            returned: column.returned,
        };
        if column.owner == Owner::Key {
            keys.push(quoted);
        } else {
            others.push(quoted);
        }
    }
    if keys.is_empty() {
        return Err(WriteError::refused("synced table without a key"));
    }
    Ok((keys, others))
}

fn list<'a>(columns: &'a [Quoted], each: impl Fn(&'a Quoted) -> String) -> String {
    columns.iter().map(each).collect::<Vec<_>>().join(", ")
}

/// Every statement that sets a store up or brings it up to date, once its triggers are gone.
struct Install {
    statements: Vec<String>,
    /// How many triggers the statements create.
    triggers: usize,
    /// Of the statements: a store that carries it was set up by these.
    digest: String,
}

/// One trigger on the table and the body of its function.
struct Trigger {
    /// `ins`, `del`, `key` or `c<column id>`.
    suffix: String,
    event: String,
    /// A further condition, beside "the writer is not the sync".
    also: String,
    body: String,
}

fn render_triggers(keys: &[Quoted], others: &[Quoted], store: &str) -> Vec<Trigger> {
    let store_keys = list(keys, |key| key.store.clone());
    let emptied: String = others
        .iter()
        .map(|column| format!(", {} = NULL", column.store))
        .collect();
    // The row of `record` gets `mark`, and nothing kept for its key survives.
    let marked = |record: &str, mark: &str| {
        let values = list(keys, |key| format!("{record}.{}", key.name));
        format!(
            "INSERT INTO {store} ({store_keys}, mark) VALUES ({values}, '{mark}') \
             ON CONFLICT ({store_keys}) DO UPDATE SET mark = '{mark}', edited = '{{}}'{emptied};"
        )
    };
    let key_names = list(keys, |key| key.name.clone());
    let changed = keys
        .iter()
        .map(|key| format!("OLD.{0} IS DISTINCT FROM NEW.{0}", key.name))
        .collect::<Vec<_>>()
        .join(" OR ");
    let trigger = |suffix: &str, event: &str, also: &str, body: String| Trigger {
        suffix: suffix.to_owned(),
        event: event.to_owned(),
        also: also.to_owned(),
        body,
    };
    let mut triggers = vec![
        trigger("ins", "INSERT", "", marked("NEW", "created")),
        trigger("del", "DELETE", "", marked("OLD", "deleted")),
        trigger(
            "key",
            &format!("UPDATE OF {key_names}"),
            &format!(" AND ({changed})"),
            format!("{} {}", marked("OLD", "deleted"), marked("NEW", "created")),
        ),
    ];
    let new_keys = list(keys, |key| format!("NEW.{}", key.name));
    for column in others
        .iter()
        .filter(|column| column.owner == Owner::Pipeline)
    {
        let (id, cell) = (column.id, &column.store);
        let body = format!(
            "INSERT INTO {store} AS s ({store_keys}, edited, {cell}) \
             VALUES ({new_keys}, ARRAY[{id}], NEW.{}) \
             ON CONFLICT ({store_keys}) DO UPDATE SET {cell} = excluded.{cell}, \
             edited = CASE WHEN s.edited @> ARRAY[{id}] THEN s.edited ELSE s.edited || {id} END \
             WHERE s.mark IS NULL;",
            column.name
        );
        let event = format!("UPDATE OF {}", column.name);
        triggers.push(trigger(&format!("c{id}"), &event, "", body));
    }
    triggers
}

fn render_install(shape: &SyncShape, roles: &OrgRoles) -> Result<Install, WriteError> {
    let (keys, others) = quoted_columns(shape)?;
    let relation = qualified(&shape.relation)?;
    let schema = ident(shape.relation.schema.as_str(), "identifier: table schema")?;
    let writer = ident(&roles.writer, "identifier: writer role")?;
    let writer_name = literal(&roles.writer, "identifier: writer role")?;
    let store = store_relation(shape.table_id);
    let table = table_hex(shape.table_id);

    let key_defs = list(&keys, |key| format!("{} {} NOT NULL", key.store, key.ty));
    let cell_defs: String = others
        .iter()
        .map(|column| format!("{} {}, ", column.store, column.ty))
        .collect();
    let store_keys = list(&keys, |key| key.store.clone());
    let mut statements = vec![
        CREATE_SCHEMA.to_owned(),
        CREATE_ROW_TABLE.to_owned(),
        "REVOKE ALL ON stair_sync.synced_table FROM PUBLIC".to_owned(),
        format!("GRANT USAGE ON SCHEMA stair_sync TO {writer}"),
        format!("GRANT SELECT, UPDATE (snapshot_id) ON stair_sync.synced_table TO {writer}"),
        format!(
            "CREATE TABLE IF NOT EXISTS {store} ({key_defs}, \
             mark text CHECK (mark IN ('created', 'deleted', 'dropped')), \
             edited int[] NOT NULL DEFAULT '{{}}', {cell_defs}PRIMARY KEY ({store_keys}))"
        ),
    ];
    if !others.is_empty() {
        let added = list(&others, |column| {
            format!("ADD COLUMN IF NOT EXISTS {} {}", column.store, column.ty)
        });
        statements.push(format!("ALTER TABLE {store} {added}"));
    }
    statements.extend([
        format!("REVOKE ALL ON {store} FROM PUBLIC"),
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {store} TO {writer}"),
        format!("GRANT USAGE ON SCHEMA {schema} TO {writer}"),
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {relation} TO {writer}"),
    ]);

    let triggers = render_triggers(&keys, &others, &store);
    let count = triggers.len();
    for Trigger {
        suffix,
        event,
        also,
        body,
    } in triggers
    {
        let function = format!("stair_sync.\"t_{table}_{suffix}\"");
        // `current_user` in `WHEN` is the writing role; inside the function it is the owner.
        statements.extend([
            format!(
                "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER \
                 SET search_path = pg_catalog AS $stair_sync$ BEGIN {body} RETURN NULL; END \
                 $stair_sync$"
            ),
            format!("REVOKE ALL ON FUNCTION {function}() FROM PUBLIC"),
            format!(
                "CREATE TRIGGER stair_sync_{suffix} AFTER {event} ON {relation} FOR EACH ROW \
                 WHEN (current_user <> {writer_name}{also}) EXECUTE FUNCTION {function}()"
            ),
        ]);
    }

    let digest = hex(&Sha256::digest(statements.join(";\n")));
    Ok(Install {
        statements,
        triggers: count,
        digest,
    })
}

/// Drops the table's sync triggers and every function of its store. The caller holds the
/// table's DDL lock.
async fn drop_triggers(
    db: &mut PgSession,
    table: [u8; 16],
    relation: &str,
) -> Result<(), WriteError> {
    for trigger in texts(db, bound(OUR_TRIGGERS, &[relation])).await? {
        let trigger = quote_ident(&trigger);
        db.execute(&format!("DROP TRIGGER {trigger} ON {relation}"))
            .await?;
    }
    let prefix = format!("t_{}_", table_hex(table));
    for function in texts(db, bound(OUR_FUNCTIONS, &[&prefix])).await? {
        let function = quote_ident(&function);
        db.execute(&format!("DROP FUNCTION stair_sync.{function}()"))
            .await?;
    }
    Ok(())
}

/// The writer's right to stage a merge in temporary tables. An org without a synced table
/// never gets it, so its audits pass under an older release too.
async fn grant_temporary(db: &mut PgSession, roles: &OrgRoles) -> Result<(), WriteError> {
    let writer = ident(&roles.writer, "identifier: writer role")?;
    let sql = bound("SELECT pg_catalog.current_database()::text", &[]);
    let name = texts(db, sql).await?.pop().ok_or_else(unreadable)?;
    let database = quote_ident(&name);
    db.execute(&format!(
        "GRANT TEMPORARY ON DATABASE {database} TO {writer}"
    ))
    .await
    .map(drop)
}

/// One marking batch, inside [`mark_batch`]'s transaction.
async fn mark_next(db: &mut PgSession, shape: &SyncShape) -> Result<bool, WriteError> {
    lock(db, &shape.relation, LockFor::Rows).await?;
    // The last key is kept as text. These two make that text read back as the same value,
    // whatever the server or the role has set.
    db.execute(
        "SELECT pg_catalog.set_config('datestyle', 'ISO', true), \
         pg_catalog.set_config('extra_float_digits', '1', true)",
    )
    .await?;
    let table = table_hex(shape.table_id);
    let sql = "SELECT phase, pg_catalog.array_to_json(marked_to)::text \
        FROM stair_sync.synced_table WHERE table_id = pg_catalog.decode($1::text, 'hex')";
    let found = db.query_statement_rows(&bound(sql, &[&table])).await?;
    let (phase, marked_to) = match found.into_iter().next().as_deref() {
        Some([Some(phase), marked_to]) => (Phase::read(phase), marked_to.clone()),
        _ => return Err(unreadable()),
    };
    if phase != Some(Phase::Marking) {
        return Ok(false);
    }
    let marked_to: Vec<String> = match marked_to {
        Some(json) => serde_json::from_str(&json).map_err(|_| unreadable())?,
        None => Vec::new(),
    };

    // By the primary key's own order, so that each batch is a range of its index.
    let (mut keys, others) = quoted_columns(shape)?;
    let relation = qualified(&shape.relation)?;
    let order = primary_key(db, &relation).await?;
    keys.sort_by_key(|key| order.iter().position(|name| *name == key.name));
    if order.len() != keys.len() || (!marked_to.is_empty() && marked_to.len() != keys.len()) {
        return Err(unreadable());
    }
    let store = store_relation(shape.table_id);
    let sql = render_mark_batch(&keys, &others, &relation, &store, !marked_to.is_empty());
    let params: Vec<&str> = std::iter::once(table.as_str())
        .chain(marked_to.iter().map(String::as_str))
        .collect();
    let phase = texts(db, bound(&sql, &params)).await?;
    Ok(phase.iter().any(|phase| phase == "marking"))
}

/// The quoted names of the primary key of `relation`, in key order.
async fn primary_key(db: &mut PgSession, relation: &str) -> Result<Vec<String>, WriteError> {
    let names = texts(db, bound(PRIMARY_KEY_ORDER, &[relation])).await?;
    Ok(names.iter().map(|name| quote_ident(name)).collect())
}

/// The statement of one batch. Binds: table id, then the last marked key when `after`.
fn render_mark_batch(
    keys: &[Quoted],
    others: &[Quoted],
    relation: &str,
    store: &str,
    after: bool,
) -> String {
    let names = list(keys, |key| key.name.clone());
    let store_keys = list(keys, |key| key.store.clone());
    let from = if after {
        let values = keys
            .iter()
            .enumerate()
            .map(|(at, key)| format!("${}::text::{}", at + 2, key.ty))
            .collect::<Vec<_>>()
            .join(", ");
        format!("WHERE ({names}) > ({values})")
    } else {
        String::new()
    };
    let emptied: String = others
        .iter()
        .map(|column| format!(", {} = NULL", column.store))
        .collect();
    let as_text = list(keys, |key| format!("{}::text", key.name));
    // Qualified: a bare name in `ORDER BY` would take an output column first.
    let backwards = list(keys, |key| format!("k.{} DESC", key.name));
    // A row with no mark was there before the triggers, so its edits are not edits.
    format!(
        "WITH k AS MATERIALIZED (\
           SELECT {names} FROM {relation} {from} ORDER BY {names} LIMIT {MARK_BATCH_ROWS}), \
         i AS (INSERT INTO {store} AS s ({store_keys}, mark) SELECT {names}, 'created' FROM k \
           ON CONFLICT ({store_keys}) DO UPDATE SET mark = 'created', edited = '{{}}'{emptied} \
           WHERE s.mark IS NULL) \
         UPDATE stair_sync.synced_table SET \
           marked_to = coalesce((SELECT ARRAY[{as_text}] FROM k ORDER BY {backwards} LIMIT 1), \
             marked_to), \
           phase = CASE WHEN (SELECT count(*) FROM k) < {MARK_BATCH_ROWS} THEN 'ready' \
             ELSE phase END \
         WHERE table_id = pg_catalog.decode($1::text, 'hex') RETURNING phase"
    )
}
