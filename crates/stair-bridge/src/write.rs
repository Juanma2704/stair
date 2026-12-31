// SPDX-License-Identifier: Apache-2.0
//! Row-write vocabulary shared by RisingWave staging and serving Postgres.
//!
//! [`Ddl`] and [`Store`] are generic and never `dyn`. Inference (payload → type) is
//! illegal in this crate; [`LogicalType`] is a token the caller already chose.

use std::error::Error as StdError;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

use crate::ids::{ColumnName, ObjectName};
use crate::retry::RetryHint;
use crate::types::Value;

/// Planner-facing SQL type. Token-to-token maps live in each system module.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogicalType {
    /// `INTEGER`
    Integer,
    /// `BIGINT`
    BigInt,
    /// `DOUBLE PRECISION`
    DoublePrecision,
    /// `BOOLEAN`
    Boolean,
    /// `TIMESTAMP` (naive). Discovery can find it; inference never produces it.
    Timestamp,
    /// `TIMESTAMPTZ`
    Timestamptz,
    /// `VARCHAR`
    Varchar,
    /// `TEXT`
    Text,
    /// `BYTEA`
    Bytea,
    /// `JSONB`
    Jsonb,
}

/// Named column with a planner-chosen [`LogicalType`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LogicalColumn {
    /// Column name.
    pub name: ColumnName,
    /// Declared logical type.
    pub ty: LogicalType,
}

impl LogicalColumn {
    /// Named column of `ty`.
    pub fn new(name: ColumnName, ty: LogicalType) -> Self {
        Self { name, ty }
    }
}

/// A column returned by [`Ddl::discover`].
///
/// `ty` is [`None`] when the display type is outside [`LogicalType`] — that
/// column is untouchable (no ADD / ALTER).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DiscoveredColumn {
    /// Column name.
    pub name: ColumnName,
    /// Parsed logical type, or `None` if the warehouse type is not ours.
    pub ty: Option<LogicalType>,
}

impl DiscoveredColumn {
    /// Discovered column. `ty` is `None` for types outside [`LogicalType`].
    pub fn new(name: ColumnName, ty: Option<LogicalType>) -> Self {
        Self { name, ty }
    }
}

/// Classified write failure. Carries no statement and no row.
#[derive(Debug, thiserror::Error)]
#[error("{redacted_message}")]
#[non_exhaustive]
pub struct WriteError {
    sqlstate: String,
    retry_hint: RetryHint,
    redacted_message: &'static str,
    #[source]
    source: Option<Box<dyn StdError + Send + Sync + 'static>>,
}

impl WriteError {
    /// SQLSTATE, or empty when the driver gave none.
    pub fn sqlstate(&self) -> &str {
        &self.sqlstate
    }

    /// The login was refused: invalid password (`28P01`) or invalid authorization (`28000`).
    pub fn is_login_refusal(&self) -> bool {
        matches!(self.sqlstate(), "28P01" | "28000")
    }

    /// Controller retry hint. Always set.
    pub fn retry_hint(&self) -> RetryHint {
        self.retry_hint
    }

    /// Fixed key from the sqlstate table; never the statement, never a row.
    pub fn redacted_message(&self) -> &'static str {
        self.redacted_message
    }

    /// A caller-side refusal: Permanent, no SQLSTATE, a fixed key. Nothing reached the driver.
    pub fn refused(redacted_message: &'static str) -> Self {
        Self::classified(String::new(), RetryHint::Permanent, redacted_message, None)
    }

    /// A retryable failure with no SQLSTATE and a fixed key. Nothing reached the driver.
    pub fn transient(redacted_message: &'static str) -> Self {
        Self::classified(String::new(), RetryHint::Retryable, redacted_message, None)
    }

    /// A failure the caller classified itself: `sqlstate` carries the cause's code (an HTTP
    /// status for a delivery) and `redacted_message` is a fixed key.
    pub fn classified(
        sqlstate: impl Into<String>,
        retry_hint: RetryHint,
        redacted_message: &'static str,
        source: Option<Box<dyn StdError + Send + Sync + 'static>>,
    ) -> Self {
        Self {
            sqlstate: sqlstate.into(),
            retry_hint,
            redacted_message,
            source,
        }
    }
}

impl From<crate::rw::RwError> for WriteError {
    fn from(err: crate::rw::RwError) -> Self {
        Self::classified(
            err.sqlstate().to_owned(),
            err.retry_hint(),
            err.redacted_message(),
            Some(Box::new(err)),
        )
    }
}

#[cfg(any(test, feature = "test-util"))]
impl WriteError {
    /// Scripted driver failure for tests.
    pub fn test_driver(
        sqlstate: impl Into<String>,
        retry_hint: RetryHint,
        redacted_message: &'static str,
    ) -> Self {
        Self::classified(sqlstate, retry_hint, redacted_message, None)
    }
}

/// Recorded [`Ddl`] or [`Store`] call. Identifiers and counts only — never cell values.
#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedWrite {
    /// [`Ddl::discover`].
    Discover(ObjectName),
    /// [`Ddl::create_table`].
    CreateTable {
        /// Table being created.
        table: ObjectName,
        /// Declared columns.
        columns: Vec<LogicalColumn>,
        /// PRIMARY KEY columns; empty means append-only.
        key: Vec<ColumnName>,
    },
    /// [`Ddl::apply_columns`].
    ApplyColumns {
        /// Table being altered.
        table: ObjectName,
        /// Columns to add.
        added: Vec<LogicalColumn>,
        /// Columns to widen.
        widened: Vec<LogicalColumn>,
    },
    /// [`Store::commit`] entry for one [`TableOps`].
    WriteBatch {
        /// Destination table.
        table: ObjectName,
        /// Column names in write order.
        columns: Vec<ColumnName>,
        /// Upsert key columns.
        key: Vec<ColumnName>,
        /// Number of rows in this batch. Values are not stored.
        row_count: u64,
    },
}

/// In-memory [`Store`]. Records calls; never opens a socket.
#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Default)]
pub struct RecordingWriter {
    calls: Vec<RecordedWrite>,
    discover: std::collections::VecDeque<Result<Option<Vec<DiscoveredColumn>>, WriteError>>,
    fail_next: Option<WriteError>,
}

#[cfg(any(test, feature = "test-util"))]
impl RecordingWriter {
    /// Empty recorder. [`Ddl::discover`] yields `Ok(None)` until scripted.
    pub fn new() -> Self {
        Self::default()
    }

    /// Queue a [`Ddl::discover`] result.
    pub fn push_discover(&mut self, result: Result<Option<Vec<DiscoveredColumn>>, WriteError>) {
        self.discover.push_back(result);
    }

    /// Next verb returns `err`. The call is still recorded.
    pub fn fail_next(&mut self, err: WriteError) {
        self.fail_next = Some(err);
    }

    /// Calls in order.
    pub fn calls(&self) -> &[RecordedWrite] {
        &self.calls
    }
}

#[cfg(any(test, feature = "test-util"))]
impl Ddl for RecordingWriter {
    fn discover(
        &mut self,
        table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send {
        self.calls.push(RecordedWrite::Discover(table.clone()));
        if let Some(err) = self.fail_next.take() {
            return std::future::ready(Err(err));
        }
        let result = self.discover.pop_front().unwrap_or(Ok(None));
        std::future::ready(result)
    }

    fn create_table(
        &mut self,
        table: &ObjectName,
        columns: &[LogicalColumn],
        key: &[ColumnName],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        self.calls.push(RecordedWrite::CreateTable {
            table: table.clone(),
            columns: columns.to_vec(),
            key: key.to_vec(),
        });
        if let Some(err) = self.fail_next.take() {
            return std::future::ready(Err(err));
        }
        std::future::ready(Ok(()))
    }

    fn apply_columns(
        &mut self,
        table: &ObjectName,
        added: &[LogicalColumn],
        widened: &[LogicalColumn],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        self.calls.push(RecordedWrite::ApplyColumns {
            table: table.clone(),
            added: added.to_vec(),
            widened: widened.to_vec(),
        });
        if let Some(err) = self.fail_next.take() {
            return std::future::ready(Err(err));
        }
        std::future::ready(Ok(()))
    }
}

#[cfg(any(test, feature = "test-util"))]
impl Store for RecordingWriter {
    fn commit(
        &mut self,
        commit: &Commit<'_>,
    ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
        if commit.before_commit.is_some() {
            return std::future::ready(Err(CommitError::Permanent {
                table: None,
                sqlstate: String::new(),
                redacted_message: "before_commit",
            }));
        }
        for ops in commit.tables {
            self.calls.push(RecordedWrite::WriteBatch {
                table: ops.table.clone(),
                columns: ops.columns.iter().map(|c| c.name.clone()).collect(),
                key: ops.key.clone(),
                row_count: u64::try_from(ops.ops.len()).unwrap_or(u64::MAX),
            });
        }
        if let Some(err) = self.fail_next.take() {
            return std::future::ready(Err(err.into()));
        }
        let rows = rows_expected(commit.tables);
        std::future::ready(Ok(Committed {
            rows_expected: rows,
            rows_affected: rows,
        }))
    }
}

/// Non-empty, de-duplicated, order-preserving key list.
///
/// Construct with [`Self::new`]. Empty and duplicate inputs are `None` — a
/// caller error, never a silent default.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KeyColumns(Vec<ColumnName>);

impl KeyColumns {
    /// Parse a key list.
    ///
    /// `None` when `keys` is empty or any name repeats. Order of first
    /// occurrence is kept on success.
    pub fn new(keys: impl IntoIterator<Item = ColumnName>) -> Option<Self> {
        let mut out = Vec::new();
        for key in keys {
            if out.contains(&key) {
                return None;
            }
            out.push(key);
        }
        if out.is_empty() {
            return None;
        }
        Some(Self(out))
    }

    /// The keys in declaration order.
    pub fn as_slice(&self) -> &[ColumnName] {
        &self.0
    }
}

/// How a table takes writes. Closed on purpose: no catch-all variant.
///
/// Derive with [`Self::derive`]: empty keys → [`Self::AppendOnly`], otherwise
/// [`Self::Upsert`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WriteMode {
    /// No keys. Rows are only inserted.
    AppendOnly,
    /// Keyed. Rows upsert on `key`.
    Upsert {
        /// Identifier columns. Non-empty.
        key: KeyColumns,
    },
}

impl WriteMode {
    /// Classify `keys`. Duplicate names are dropped after the first occurrence
    /// so this function can stay infallible (`-> Self`).
    pub fn derive(keys: &[ColumnName]) -> Self {
        match KeyColumns::new(unique_first(keys)) {
            Some(key) => Self::Upsert { key },
            None => Self::AppendOnly,
        }
    }

    /// Identifier columns. Empty for [`Self::AppendOnly`].
    pub fn keys(&self) -> &[ColumnName] {
        match self {
            Self::AppendOnly => &[],
            Self::Upsert { key } => key.as_slice(),
        }
    }
}

fn unique_first(keys: &[ColumnName]) -> Vec<ColumnName> {
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        if !out.contains(key) {
            out.push(key.clone());
        }
    }
    out
}

/// Lossless payload. JSON is text, including a JSON `null`.
#[derive(Debug, Clone, PartialEq)]
pub enum StoredPayload {
    /// Raw bytes.
    Bytes(Vec<u8>),
    /// UTF-8 text.
    Str(String),
    /// Signed 32-bit integer.
    Int(i32),
    /// IEEE-754 binary64.
    Double(f64),
    /// JSON text.
    Json(String),
}

/// How one [`TableOps`] applies its rows. Key columns live on `TableOps`.
///
/// The lakehouse table class is [`WriteMode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ApplyMode {
    /// Plain `INSERT`. Batch only.
    Insert,
    /// `INSERT … ON CONFLICT DO UPDATE`.
    Upsert,
    /// `INSERT … ON CONFLICT DO NOTHING`.
    DoNothing,
}

/// One write or delete. `Delete` carries typed key values in key-column order.
#[derive(Clone, PartialEq)]
pub enum Op {
    /// Full row, column order of [`TableOps::columns`].
    Upsert(Vec<Value>),
    /// Key cells only, order of [`TableOps::key`].
    Delete(Vec<Value>),
}

impl fmt::Debug for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Upsert(row) => f.debug_tuple("Upsert").field(&row.len()).finish(),
            Self::Delete(key) => f.debug_tuple("Delete").field(&key.len()).finish(),
        }
    }
}

/// One planned change plus the record it came from.
///
/// [`Debug`] prints the position and whether a payload is present, never the bytes.
#[derive(Clone, PartialEq)]
pub struct PlannedOp {
    /// Record position. Batch has none: partition 0 and an empty position.
    pub at: Position,
    /// Broker timestamp, milliseconds. Batch uses 0.
    pub timestamp_ms: i64,
    /// What the store applies.
    pub op: Op,
    /// Key payload. Kept so a later park can re-parse. Batch is `None`.
    pub key: Option<StoredPayload>,
    /// Value payload. Kept so a later park can re-parse. Batch is `None`.
    pub value: Option<StoredPayload>,
}

impl fmt::Debug for PlannedOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlannedOp")
            .field("at", &self.at)
            .field("timestamp_ms", &self.timestamp_ms)
            .field("op", &self.op)
            .field("key", &self.key.is_some())
            .field("value", &self.value.is_some())
            .finish()
    }
}

/// Upserts with no Kafka provenance. Batch has no record position.
#[must_use]
pub fn batch_upserts(rows: impl IntoIterator<Item = Vec<Value>>) -> Vec<PlannedOp> {
    rows.into_iter()
        .map(|row| PlannedOp {
            at: Position {
                partition: 0,
                at: StoredPosition::default(),
            },
            timestamp_ms: 0,
            op: Op::Upsert(row),
            key: None,
            value: None,
        })
        .collect()
}

/// One table's ops for [`Store::commit`], applied in order.
///
/// [`Debug`] prints identifiers, the mode, and the op count, never cell values.
pub struct TableOps {
    /// Destination table.
    pub table: ObjectName,
    /// Column order matching each [`Op::Upsert`] row.
    pub columns: Vec<LogicalColumn>,
    /// Conflict key. Empty for [`ApplyMode::Insert`]. `Delete` binds these, in order.
    pub key: Vec<ColumnName>,
    /// Statement shape for upserts. A `Delete` is legal only when this is [`ApplyMode::Upsert`].
    pub mode: ApplyMode,
    /// Ops in offset order.
    pub ops: Vec<PlannedOp>,
}

impl fmt::Debug for TableOps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableOps")
            .field("table", &self.table)
            .field("columns", &self.columns)
            .field("key", &self.key)
            .field("mode", &self.mode)
            .field("ops", &self.ops.len())
            .finish()
    }
}

/// A log boundary with its stream instance, as stored (A-69).
///
/// The bytes are opaque here. The `kafka` module converts to and from
/// `stair_log::Position`, so the store types need no `stair-log` edge.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct StoredPosition {
    /// `stair_log::Position::to_bytes`.
    pub frame: Vec<u8>,
    /// `stair_log::Position::instance`.
    pub instance: Vec<u8>,
    /// `stair_log::Position::ordinal`.
    pub ordinal: Vec<u8>,
}

impl StoredPosition {
    /// Same rule as `stair_log::Position::compare`: another instance is `None`,
    /// and byte order never resolves it.
    #[must_use]
    pub fn cmp_within(&self, other: &StoredPosition) -> Option<std::cmp::Ordering> {
        (self.instance == other.instance).then(|| self.ordinal.cmp(&other.ordinal))
    }
}

/// Partition id and the record's position in its stream.
///
/// Dead-letter provenance and ordering inside a flush only. Progress comes
/// from the reader's boundaries, never from this.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Position {
    /// Partition id.
    pub partition: i32,
    /// The record's frame with its stream instance.
    pub at: StoredPosition,
}

/// Why a record was parked. Closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reason {
    /// A required Parse field was absent or null.
    MissingRequired,
    /// A Parse field had the wrong JSON type.
    WrongType,
    /// Source value was not a JSON object.
    InvalidJson,
    /// Source key was not UTF-8.
    InvalidKeyUtf8,
    /// A Parse value could not be represented exactly.
    CastError,
    /// Payload bytes could not be parsed.
    ParseFailure,
    /// A required column was absent.
    MissingRequiredField,
    /// Record belongs to another org.
    ForeignOrg,
    /// Codec or framing failed.
    BadEncoding,
    /// Tombstone arrived where deletes are not declared.
    TombstoneNotDelete,
    /// No binding for the table.
    UnboundTable,
    /// Table or column name failed the identifier gate.
    InvalidIdentifier,
    /// Row width differs from the column list.
    RowShape,
    /// A key column was null.
    NullKey,
    /// A delete key did not decode.
    BadKey,
}

/// One dead-letter record.
///
/// [`Debug`] prints the reason and whether a payload is present, never the bytes.
#[derive(Clone)]
pub struct Parked {
    /// Record position.
    pub at: Position,
    /// Broker timestamp, milliseconds. `None`: the sink clock at flush (A-76).
    pub timestamp_ms: Option<i64>,
    /// Table the record was aimed at, when known.
    pub table: Option<ObjectName>,
    /// Why it was parked.
    pub reason: Reason,
    /// First failing Parse field, when known.
    pub field: Option<String>,
    /// Key payload.
    pub key: Option<StoredPayload>,
    /// Value payload.
    pub value: Option<StoredPayload>,
}

impl fmt::Debug for Parked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Parked")
            .field("at", &self.at)
            .field("timestamp_ms", &self.timestamp_ms)
            .field("table", &self.table)
            .field("reason", &self.reason)
            .field("field", &self.field)
            .field("key", &self.key.is_some())
            .field("value", &self.value.is_some())
            .finish()
    }
}

/// One partition's next boundary and fence.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PartitionProgress {
    /// Partition id.
    pub partition: i32,
    /// Boundary to read next.
    pub next: StoredPosition,
    /// Claimed incarnation.
    pub incarnation: i64,
}

/// Progress rows checked on a fenced commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    /// Destination `{system}.{id}`.
    pub writer: String,
    /// Topic name.
    pub stream: String,
    /// One entry per claimed partition.
    pub parts: Vec<PartitionProgress>,
}

/// Work inside the fenced transaction, after rows, letters and progress, before `COMMIT`.
pub trait BeforeCommit: Send + Sync {
    /// An error rolls back the transaction.
    fn before_commit(&self) -> Pin<Box<dyn Future<Output = Result<(), WriteError>> + Send + '_>>;
}

/// Rows, dead letters, and optional progress for one commit.
pub struct Commit<'a> {
    /// Tables in write order.
    pub tables: &'a [TableOps],
    /// Dead-letter rows.
    pub parked: &'a [Parked],
    /// `None` for an unfenced writer such as Batch.
    pub progress: Option<&'a Progress>,
    /// Optional work before committing a fenced transaction.
    pub before_commit: Option<&'a dyn BeforeCommit>,
}

impl fmt::Debug for Commit<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Commit")
            .field("tables", &self.tables)
            .field("parked", &self.parked)
            .field("progress", &self.progress)
            .field("before_commit", &self.before_commit.is_some())
            .finish()
    }
}

/// Counts from a successful commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Committed {
    /// Rows the caller asked to write.
    pub rows_expected: u64,
    /// Rows the driver reported.
    pub rows_affected: u64,
}

/// Commit failed. Carries no statement and no row.
#[derive(Debug, thiserror::Error)]
pub enum CommitError {
    /// Driver error before `COMMIT` was sent, and the hint is retryable.
    #[error(transparent)]
    Transient(WriteError),
    /// Driver error before `COMMIT` was sent, and the hint is permanent.
    #[error("{redacted_message}")]
    Permanent {
        /// Table whose statement failed, when known.
        table: Option<ObjectName>,
        /// SQLSTATE, or empty when the driver gave none.
        sqlstate: String,
        /// Fixed key. Never the statement, never a row.
        redacted_message: &'static str,
    },
    /// A progress update matched zero rows.
    #[error("fenced")]
    Fenced,
}

impl From<WriteError> for CommitError {
    fn from(err: WriteError) -> Self {
        match err.retry_hint() {
            RetryHint::Retryable => Self::Transient(err),
            RetryHint::Permanent => Self::Permanent {
                table: None,
                sqlstate: err.sqlstate().to_owned(),
                redacted_message: err.redacted_message(),
            },
        }
    }
}

#[cfg(any(test, feature = "postgres", feature = "test-util"))]
impl CommitError {
    pub(crate) fn before_commit(err: WriteError) -> Self {
        WriteError::classified(err.sqlstate(), err.retry_hint(), "before_commit", None).into()
    }
}

/// Schema verbs: discover, create, and alter.
pub trait Ddl: Send {
    /// `None` means the table does not exist.
    fn discover(
        &mut self,
        table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send;

    /// Create `table` with `columns` and optional `key` (empty = no primary key).
    fn create_table(
        &mut self,
        table: &ObjectName,
        columns: &[LogicalColumn],
        key: &[ColumnName],
    ) -> impl Future<Output = Result<(), WriteError>> + Send;

    /// Add and/or widen columns the caller already classified.
    fn apply_columns(
        &mut self,
        table: &ObjectName,
        added: &[LogicalColumn],
        widened: &[LogicalColumn],
    ) -> impl Future<Output = Result<(), WriteError>> + Send;
}

/// Commits table rows. A fenced commit carries [`Commit::progress`].
pub trait Store: Ddl {
    /// Durable when this returns `Ok`, except a writer that autocommits per chunk.
    fn commit(
        &mut self,
        commit: &Commit<'_>,
    ) -> impl Future<Output = Result<Committed, CommitError>> + Send;
}

/// Fenced claim. [`Store::commit`] still carries the progress row.
pub trait ProgressStore: Store {
    /// Increments each partition's incarnation and returns the stored position.
    fn claim(
        &mut self,
        req: &ClaimRequest,
    ) -> impl Future<Output = Result<State, ClaimError>> + Send;

    /// One transaction under the `stair_meta` advisory lock: claims every request as
    /// [`ProgressStore::claim`] does, then deletes `writer`'s rows for every stream no request
    /// names. Runs with no requests too, so a removed last trigger leaves no position. Returns one
    /// [`State`] per request. `writer` must end with `.detector` and every request must name it;
    /// otherwise the claim is refused as `Permanent` before any I/O.
    fn claim_detector(
        &mut self,
        writer: &str,
        requests: Vec<ClaimRequest>,
    ) -> impl Future<Output = Result<Vec<State>, ClaimError>> + Send;
}

/// What `claim_egress` found for one writer (P12.36 D-EG5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressClaim {
    /// No row of this writer existed. The claim inserted none: the first row is written by
    /// `start_seed`, so nothing persists before the relation check.
    Fresh,
    /// A row with `seeding = true`: the caller truncates and seeds again.
    Seeding(State),
    /// A finished seed: read from `State`.
    Done(State),
    /// Rows of this writer exist only under another stream: the caller reseeds.
    OtherStream(State),
}

/// Where a seed starts. The caller has already claimed.
#[derive(Debug, Clone, Copy)]
pub enum SeedStart<'a> {
    /// No row of this writer exists. One transaction, in this order: insert the progress row
    /// with `seeding = true` (a row another claim inserted first is `Fenced`), refuse a relation
    /// that already exists as `SeedError::Foreign`, create the table. It never truncates.
    First {
        /// The destination table to create.
        table: EgressTable<'a>,
        /// The seed watermark `W`, as incarnation 1.
        at: &'a Progress,
    },
    /// Fenced by the claimed incarnation: upsert the current stream's row with `seeding = true`
    /// and boundary `W`, delete the writer's rows of every other stream, truncate `table`.
    /// `at.parts[*].incarnation` is the incarnation `claim_egress` returned (`Seeding`) or the
    /// highest incarnation among the other-stream rows (`OtherStream`).
    Again {
        /// The destination table to truncate.
        table: &'a ObjectName,
        /// The seed watermark `W`, with the claimed incarnation.
        at: &'a Progress,
    },
}

/// `start_seed` failed.
#[derive(Debug, thiserror::Error)]
pub enum SeedError {
    /// A relation of that name exists and this writer has no row: someone else's. Nothing was
    /// written.
    #[error("foreign relation")]
    Foreign,
    /// The transaction failed or was fenced.
    #[error(transparent)]
    Commit(#[from] CommitError),
}

/// A destination table to create at the first seed.
#[derive(Debug, Clone, Copy)]
pub struct EgressTable<'a> {
    /// Table name in the destination schema.
    pub table: &'a ObjectName,
    /// Columns in layout order.
    pub columns: &'a [LogicalColumn],
    /// Primary key; empty for an append-only table.
    pub key: &'a [ColumnName],
}

/// One fenced egress commit.
#[derive(Debug, Clone, Copy)]
pub struct EgressCommit<'a> {
    /// Rows to write, if any.
    pub ops: Option<&'a TableOps>,
    /// Columns to add before the rows, in the same transaction.
    pub added: &'a [LogicalColumn],
    /// The position to store, with the claimed incarnation.
    pub progress: &'a Progress,
    /// Clear `seeding` in this commit.
    pub seed_done: bool,
}

/// [`ProgressStore`] for an egress writer: the destination database holds its rows and position
/// together (P12.36 D-EG2, A-EG9).
pub trait EgressStore: ProgressStore {
    /// Claims (writer, stream) and reports which case it found. `Bootstrap` creates `stair_meta`
    /// and adds the `seeding` column. Increments the incarnation only of rows that exist;
    /// inserts no row and deletes no row.
    fn claim_egress(
        &mut self,
        req: &ClaimRequest,
    ) -> impl Future<Output = Result<EgressClaim, ClaimError>> + Send;

    /// Starts a seed and returns the incarnation the caller fences with.
    /// `CommitError::Fenced` means the incarnation moved: the call wrote nothing.
    fn start_seed(
        &mut self,
        seed: &SeedStart<'_>,
    ) -> impl Future<Output = Result<i64, SeedError>> + Send;

    /// The integration layer class only. One transaction: inserts the first row at `at` with incarnation 1 and no
    /// seed, or is `Fenced` when a row exists.
    fn start_at(&mut self, at: &Progress) -> impl Future<Output = Result<i64, CommitError>> + Send;

    /// The integration layer class only (P14.5 D-OW2). One transaction, fenced by the claimed incarnation:
    /// upserts the row of `at.stream` at `at`'s positions with `seeding = false`. The writer's
    /// rows of other streams stay (P12.36 D-EG1). Writes no destination table.
    /// `at.parts[*].incarnation` is the incarnation `claim_egress` returned in `OtherStream`.
    /// `CommitError::Fenced` when another claim moved it: nothing was written.
    fn restart_at(
        &mut self,
        at: &Progress,
    ) -> impl Future<Output = Result<i64, CommitError>> + Send;

    /// Fenced: adds `added` columns, writes `ops`, sets the position, and clears `seeding` when
    /// `seed_done`. One transaction; the fence check is the last statement.
    fn commit_egress(
        &mut self,
        commit: &EgressCommit<'_>,
    ) -> impl Future<Output = Result<Committed, CommitError>> + Send;

    /// The relation as it stands, for the D-EG3 checks. `None` when absent.
    fn describe(
        &mut self,
        table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send;
}

/// One stored entry: a key and the data file and row position of its live row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyEntry {
    /// Canonical key bytes. Bound as a parameter, never parsed here.
    pub key: Vec<u8>,
    /// Data file path of the live row.
    pub file: String,
    /// Row position inside `file`.
    pub pos: i64,
}

/// One fenced index write, applied in this order: reset, clear rows, clear keys, set, drop
/// files, stamp.
#[derive(Debug, Clone, Copy)]
pub struct KeyIndexWrite<'a> {
    /// The layout's `TableId` bytes.
    pub table: [u8; 16],
    /// Delete the table's `lake_key_index`, `lake_key_head`, then `lake_key_file` rows.
    pub reset: bool,
    /// Entries to remove, by `(file, pos)`.
    pub clear_rows: &'a [(&'a str, i64)],
    /// Entries to remove, by key.
    pub clear_keys: &'a [&'a [u8]],
    /// Entries to insert, or to move by key.
    pub set: &'a [KeyEntry],
    /// Data files the commit removed.
    pub drop_files: &'a [&'a str],
    /// `None` leaves `lake_key_head` as the earlier steps left it.
    pub snapshot_id: Option<i64>,
}

/// The Lake key index (D-IC15, PD13). Every key, path and position is a bound parameter.
pub trait KeyIndexStore: ProgressStore {
    /// The snapshot the index of `table` reflects.
    fn key_head(
        &mut self,
        table: [u8; 16],
    ) -> impl Future<Output = Result<Option<i64>, WriteError>> + Send;

    /// The live row of each of `keys` that has one; a key with none is absent from the answer.
    fn key_lookup(
        &mut self,
        table: [u8; 16],
        keys: &[&[u8]],
    ) -> impl Future<Output = Result<Vec<KeyEntry>, WriteError>> + Send;

    /// Progress fence, then `write`, in one transaction. A fence miss is
    /// [`CommitError::Fenced`] and writes nothing. A unique or foreign-key violation is
    /// [`CommitError::Permanent`] with the redacted message [`KEY_INDEX_CONFLICT`].
    fn commit_key_index(
        &mut self,
        progress: &Progress,
        write: &KeyIndexWrite<'_>,
    ) -> impl Future<Output = Result<(), CommitError>> + Send;
}

/// The redacted message of a key index write that two keys or a live file blocked.
pub const KEY_INDEX_CONFLICT: &str = "key_index_conflict";

/// `claim` failed. Carries no row. A claim is never fenced.
#[derive(Debug, thiserror::Error)]
pub enum ClaimError {
    /// Retryable driver error. The claim wrote nothing.
    #[error(transparent)]
    Transient(WriteError),
    /// Permanent driver error. The claim wrote nothing.
    #[error(transparent)]
    Permanent(WriteError),
}

/// One partition after claim.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PartitionState {
    /// Partition id.
    pub partition: i32,
    /// Stored next boundary. `None` means no commit yet.
    pub position: Option<StoredPosition>,
    /// Stored incarnation.
    pub incarnation: i64,
}

/// Durable partition state for one writer and stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct State {
    /// One entry per claimed partition.
    pub parts: Vec<PartitionState>,
}

/// Claim inputs. `partitions` is `(partition, seed)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimRequest {
    /// Destination `{system}.{id}`.
    pub writer: String,
    /// Topic name.
    pub stream: String,
    /// Partition id and seed boundary (`None` leaves the stored position).
    pub partitions: Vec<(i32, Option<StoredPosition>)>,
}

/// `Ok` when `commit` has no progress row, parked rows or pre-commit hook.
pub(crate) fn rows_only(commit: &Commit<'_>) -> Result<(), CommitError> {
    if commit.progress.is_none() && commit.parked.is_empty() && commit.before_commit.is_none() {
        Ok(())
    } else {
        Err(CommitError::Permanent {
            table: None,
            sqlstate: String::new(),
            redacted_message: "internal",
        })
    }
}

/// Rows the caller asked to write across `tables`.
pub(crate) fn rows_expected(tables: &[TableOps]) -> u64 {
    tables.iter().fold(0u64, |total, ops| {
        total.saturating_add(u64::try_from(ops.ops.len()).unwrap_or(u64::MAX))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn bo_transient_is_retryable_with_no_sqlstate() {
        let err = WriteError::transient("fenced");

        assert_eq!(err.retry_hint(), RetryHint::Retryable);
        assert_eq!(err.sqlstate(), "");
        assert_eq!(err.redacted_message(), "fenced");
    }

    #[test]
    fn a_refusal_is_permanent_with_no_sqlstate() {
        let err = WriteError::refused("unmapped_table");

        assert_eq!(err.retry_hint(), RetryHint::Permanent);
        assert_eq!(err.sqlstate(), "");
        assert_eq!(err.redacted_message(), "unmapped_table");
        assert!(matches!(
            CommitError::from(err),
            CommitError::Permanent { table: None, .. }
        ));
    }

    impl BeforeCommit for std::sync::atomic::AtomicUsize {
        fn before_commit(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<(), WriteError>> + Send + '_>> {
            self.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(std::future::ready(Ok(())))
        }
    }

    #[tokio::test]
    async fn recorder_refuses_hook_and_debug_hides_it() {
        let hook = std::sync::atomic::AtomicUsize::new(0);
        let commit = Commit {
            tables: &[],
            parked: &[],
            progress: None,
            before_commit: Some(&hook),
        };
        assert!(format!("{commit:?}").contains("before_commit: true"));
        let mut store = RecordingWriter::default();
        assert!(matches!(
            store.commit(&commit).await,
            Err(CommitError::Permanent { .. })
        ));
        assert_eq!(hook.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(store.calls.is_empty());
    }

    fn table(name: &str) -> ObjectName {
        ObjectName::new(name)
    }

    fn col(name: &str) -> ColumnName {
        ColumnName::new(name)
    }

    fn name_strategy() -> impl Strategy<Value = ColumnName> {
        "[a-d]{1,2}".prop_map(ColumnName::new)
    }

    proptest! {
        #[test]
        fn derive_is_append_only_exactly_when_keys_empty(
            keys in proptest::collection::vec(name_strategy(), 0..8),
        ) {
            let mode = WriteMode::derive(&keys);
            prop_assert_eq!(matches!(mode, WriteMode::AppendOnly), keys.is_empty());
        }

        #[test]
        fn derive_keeps_first_occurrence_order_and_drops_duplicates(
            keys in proptest::collection::vec(name_strategy(), 1..8),
        ) {
            let mut expected: Vec<ColumnName> = Vec::new();
            for key in &keys {
                if !expected.contains(key) {
                    expected.push(key.clone());
                }
            }
            let mode = WriteMode::derive(&keys);
            prop_assert_eq!(mode.keys(), expected.as_slice());
        }
    }

    #[test]
    fn key_columns_rejects_empty() {
        assert_eq!(KeyColumns::new(Vec::<ColumnName>::new()), None);
    }

    #[test]
    fn key_columns_rejects_duplicates() {
        assert_eq!(KeyColumns::new([col("id"), col("id")]), None);
        assert_eq!(KeyColumns::new([col("a"), col("b"), col("a")]), None);
    }

    #[test]
    fn key_columns_preserves_order() {
        let keys = KeyColumns::new([col("b"), col("a"), col("c")]).expect("unique");
        assert_eq!(keys.as_slice(), &[col("b"), col("a"), col("c")]);
    }

    #[test]
    fn derive_empty_keys_is_append_only() {
        let mode = WriteMode::derive(&[]);
        assert_eq!(mode, WriteMode::AppendOnly);
        assert!(mode.keys().is_empty());
    }

    #[test]
    fn derive_keys_is_upsert_in_first_occurrence_order() {
        let id = col("id");
        let other = col("other");
        let mode = WriteMode::derive(&[other.clone(), id.clone(), other.clone()]);
        assert_eq!(
            mode,
            WriteMode::Upsert {
                key: KeyColumns::new([other.clone(), id.clone()]).expect("unique"),
            }
        );
        assert_eq!(mode.keys(), &[other, id]);
    }

    #[test]
    fn write_error_from_rw_error_preserves_retry_hint_without_statement() {
        let err = WriteError::from(crate::rw::RwError::test_driver(
            "57P01",
            RetryHint::Retryable,
            "timeout",
        ));
        assert_eq!(err.sqlstate(), "57P01");
        assert_eq!(err.retry_hint(), RetryHint::Retryable);
        assert_eq!(err.redacted_message(), "timeout");
        let display = err.to_string();
        assert!(!display.contains("INSERT"));
        assert!(!display.contains("FLUSH"));
    }

    #[test]
    fn write_error_carries_no_statement_and_no_row() {
        let err = WriteError::test_driver("42P01", RetryHint::Permanent, "syntax");
        assert_eq!(err.sqlstate(), "42P01");
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
        assert_eq!(err.redacted_message(), "syntax");
        assert_eq!(err.to_string(), "syntax");
        let display = err.to_string();
        assert!(!display.contains("INSERT"));
        assert!(!display.contains("VALUES"));
    }

    #[tokio::test]
    async fn recording_writer_records_verbs_without_row_values() {
        let mut w = RecordingWriter::new();
        let t = table("orders");
        let cols = [LogicalColumn::new(col("id"), LogicalType::BigInt)];

        let miss = w.discover(&t).await.expect("discover");
        assert!(miss.is_none());

        w.create_table(&t, &cols, &[]).await.expect("create");
        w.apply_columns(&t, &cols, &[]).await.expect("apply");

        let ops = TableOps {
            table: t.clone(),
            columns: cols.to_vec(),
            key: vec![],
            mode: ApplyMode::Insert,
            ops: batch_upserts([vec![Value::BigInt(1)], vec![Value::BigInt(2)]]),
        };
        let committed = w
            .commit(&Commit {
                before_commit: None,
                tables: std::slice::from_ref(&ops),
                parked: &[],
                progress: None,
            })
            .await
            .expect("write");
        assert_eq!(committed.rows_affected, 2);

        assert_eq!(
            w.calls(),
            &[
                RecordedWrite::Discover(table("orders")),
                RecordedWrite::CreateTable {
                    table: table("orders"),
                    columns: cols.to_vec(),
                    key: vec![],
                },
                RecordedWrite::ApplyColumns {
                    table: table("orders"),
                    added: cols.to_vec(),
                    widened: vec![],
                },
                RecordedWrite::WriteBatch {
                    table: table("orders"),
                    columns: vec![col("id")],
                    key: vec![],
                    row_count: 2,
                },
            ]
        );
        let debug = format!("{:?}", w.calls()[3]);
        assert!(!debug.contains("Value"));
    }

    #[tokio::test]
    async fn recording_writer_fail_next_keeps_the_call() {
        let mut w = RecordingWriter::new();
        w.fail_next(WriteError::test_driver("", RetryHint::Retryable, "connect"));
        let err = w
            .discover(&table("orders"))
            .await
            .expect_err("scripted fail");
        assert_eq!(err.retry_hint(), RetryHint::Retryable);
        assert_eq!(w.calls().len(), 1);
    }

    #[test]
    fn write_error_before_commit_maps_by_retry_hint() {
        let retryable =
            WriteError::test_driver("40001", RetryHint::Retryable, "serialization_failure");
        assert!(matches!(
            CommitError::from(retryable),
            CommitError::Transient(_)
        ));
        let permanent = WriteError::test_driver("23505", RetryHint::Permanent, "internal");
        match CommitError::from(permanent) {
            CommitError::Permanent {
                table: None,
                sqlstate,
                redacted_message,
            } => {
                assert_eq!(sqlstate, "23505");
                assert_eq!(redacted_message, "internal");
            }
            other => panic!("permanent mapped to {other:?}"),
        }
    }

    #[test]
    fn commit_debug_omits_payloads() {
        let ops = TableOps {
            table: table("orders"),
            columns: vec![LogicalColumn::new(col("secret"), LogicalType::Varchar)],
            key: vec![],
            mode: ApplyMode::Insert,
            ops: batch_upserts([vec![Value::Text("classified".into())]]),
        };
        let debug = format!("{ops:?}");
        assert!(debug.contains("orders"));
        assert!(debug.contains("ops: 1"));
        assert!(!debug.contains("classified"), "{debug}");

        let parked = Parked {
            field: None,
            at: Position {
                partition: 0,
                at: StoredPosition::default(),
            },
            timestamp_ms: Some(0),
            table: None,
            reason: Reason::BadEncoding,
            key: Some(StoredPayload::Bytes(b"secret-key".to_vec())),
            value: Some(StoredPayload::Str("secret-value".into())),
        };
        let debug = format!("{parked:?}");
        assert!(debug.contains("BadEncoding"));
        assert!(!debug.contains("secret-key"), "{debug}");
        assert!(!debug.contains("secret-value"), "{debug}");
    }

    #[tokio::test]
    async fn recording_writer_scripted_discover_hit() {
        let mut w = RecordingWriter::new();
        w.push_discover(Ok(Some(vec![DiscoveredColumn::new(
            col("id"),
            Some(LogicalType::BigInt),
        )])));
        let hit = w.discover(&table("orders")).await.expect("discover");
        let cols = hit.expect("exists");
        assert_eq!(cols[0].name.as_str(), "id");
        assert_eq!(cols[0].ty, Some(LogicalType::BigInt));
    }
}
