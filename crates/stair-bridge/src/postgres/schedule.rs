// SPDX-License-Identifier: Apache-2.0
//! All SQL of `stair_meta.run` and `stair_meta.schedule_slot` (P12.46 PD1).
//!
//! Every function takes a session with a transaction open; the caller commits. Each status
//! change checks the old status in the same statement (SA-L7). Instants are Unix microseconds.
//! The file knows rows and statuses only: no grid, no view order, no rights.
//!
//! Every function fails with the [`WriteError`] of the driver, or with a Permanent one when a
//! stored row does not fit these types.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::session::PgSession;
use super::stmt::{Param, Statement};
use super::synced;
use crate::write::WriteError;

/// Attempts a function run gets, for temporary errors (SA11).
pub const MAX_FUNCTION_ATTEMPTS: u32 = 10;
/// Attempts a pipeline run gets, for crashes (SA11).
pub const MAX_PIPELINE_ATTEMPTS: u32 = 3;

/// An enum with one stored text per variant, shared by the column, the JSON and the reader.
macro_rules! stored_text {
    ($(#[$doc:meta])* $name:ident { $($variant:ident = $text:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $name {
            $(
                #[doc = concat!("Stored as `", $text, "`.")]
                #[serde(rename = $text)]
                $variant
            ),+
        }

        impl $name {
            /// The stored text.
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text),+
                }
            }
        }

        impl FromStr for $name {
            type Err = ();

            fn from_str(text: &str) -> Result<Self, ()> {
                match text {
                    $($text => Ok(Self::$variant),)+
                    _ => Err(()),
                }
            }
        }
    };
}

stored_text!(
    /// What a run runs.
    RunKind { Function = "function", Pipeline = "pipeline" }
);
stored_text!(
    /// Where a run is.
    RunStatus {
        Pending = "pending",
        Running = "running",
        Success = "success",
        Failed = "failed",
        Refused = "refused",
        Canceled = "canceled",
    }
);
stored_text!(
    /// Where one view of a pipeline run is.
    ViewStatus {
        Pending = "pending",
        Running = "running",
        Success = "success",
        Failed = "failed",
        Skipped = "skipped",
    }
);
stored_text!(
    /// Why a run or a view failed.
    RunErrorCode {
        FunctionFailed = "function_failed",
        FunctionMissing = "function_missing",
        BadArguments = "bad_arguments",
        AttemptsExhausted = "attempts_exhausted",
        ViewFailed = "view_failed",
        SourceEmpty = "source_empty",
        SnapshotExpired = "snapshot_expired",
        OutOfMemory = "out_of_memory",
        Database = "database",
        SyncRowRefused = "sync_row_refused",
        SyncLockBusy = "sync_lock_busy",
    }
);

/// What made a run. The name is the schedule, the calling function or the changed table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunCause {
    /// A slot of this schedule, or of this pipeline's `every`, was due.
    Schedule(String),
    /// This function called `run_later`.
    Function(String),
    /// This watched table changed.
    Change(String),
    /// An apply added or changed the pipeline.
    Deploy,
    /// An org admin gave cells or rows of a synced table back (P12.48 ST10).
    Admin,
}

impl RunCause {
    fn columns(&self) -> (&'static str, Option<&str>) {
        match self {
            Self::Schedule(by) => ("schedule", Some(by)),
            Self::Function(by) => ("function", Some(by)),
            Self::Change(by) => ("change", Some(by)),
            Self::Deploy => ("deploy", None),
            Self::Admin => ("admin", None),
        }
    }

    fn read(cause: &str, by: Option<String>) -> Result<Self, WriteError> {
        match (cause, by) {
            ("schedule", Some(by)) => Ok(Self::Schedule(by)),
            ("function", Some(by)) => Ok(Self::Function(by)),
            ("change", Some(by)) => Ok(Self::Change(by)),
            ("deploy", None) => Ok(Self::Deploy),
            ("admin", None) => Ok(Self::Admin),
            _ => Err(unreadable()),
        }
    }
}

/// Names a slot row, and the runs that belong to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotKey {
    /// The one row that holds the document fingerprint.
    Document,
    /// One schedule, by name.
    Schedule(String),
    /// One pipeline, by name.
    Pipeline(String),
}

impl SlotKey {
    fn columns(&self) -> (&'static str, &str) {
        match self {
            Self::Document => ("document", ""),
            Self::Schedule(name) => ("schedule", name),
            Self::Pipeline(name) => ("pipeline", name),
        }
    }

    fn params(&self) -> Vec<Param> {
        let (kind, name) = self.columns();
        vec![text(kind), text(name)]
    }

    fn read(kind: &str, name: String) -> Result<Self, WriteError> {
        match kind {
            "document" => Ok(Self::Document),
            "schedule" => Ok(Self::Schedule(name)),
            "pipeline" => Ok(Self::Pipeline(name)),
            _ => Err(unreadable()),
        }
    }
}

/// One `schedule_slot` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slot {
    /// The schedule, pipeline or document it remembers.
    pub key: SlotKey,
    /// The declaration as stored, or the document's fingerprint.
    pub declaration: String,
    /// The last slot of the grid that was looked at.
    pub last_slot: Option<i64>,
    /// Slots that started no run.
    pub skipped: u64,
    /// The position of each watched table that the last started run saw.
    pub positions: BTreeMap<String, String>,
    /// The table a pipeline run cannot load yet.
    pub waiting_for: Option<String>,
}

/// A run to insert as `pending`.
#[derive(Debug, Clone, PartialEq)]
pub struct NewRun {
    /// Function or pipeline.
    pub kind: RunKind,
    /// The function or pipeline to run.
    pub name: String,
    /// A function's arguments.
    pub args: Option<Value>,
    /// What made it.
    pub cause: RunCause,
    /// When it may first be claimed.
    pub due_at: i64,
}

impl NewRun {
    /// The slot this run belongs to; `Document`, which no run belongs to, when it has none.
    fn slot(&self) -> SlotKey {
        match (self.kind, &self.cause) {
            (RunKind::Pipeline, _) => SlotKey::Pipeline(self.name.clone()),
            (RunKind::Function, RunCause::Schedule(by)) => SlotKey::Schedule(by.clone()),
            (RunKind::Function, _) => SlotKey::Document,
        }
    }
}

/// Why a run or a view failed. `detail` never holds a server message, which could quote a row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunError {
    /// The class of the failure.
    pub code: RunErrorCode,
    /// The text of `fail()`, or the SQLSTATE.
    pub detail: Option<String>,
}

/// The result of one view in a pipeline run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewRun {
    /// View name.
    pub view: String,
    /// Where it is.
    pub status: ViewStatus,
    /// Counted tries.
    pub tries: u32,
    /// Rows the refresh committed.
    pub rows: Option<u64>,
    /// Why the last try failed.
    pub error: Option<RunError>,
    /// The sync of each synced table that the view fills (P12.48 ST7).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub syncs: Vec<SyncRun>,
}

/// The sync of one synced table after its view, in a pipeline run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncRun {
    /// The table's label.
    pub table: String,
    /// Where it is. `skipped` when its view failed or was skipped.
    pub status: ViewStatus,
    /// Counted tries. A try that did not get the table's lock is not one.
    pub tries: u32,
    /// Rows the sync changed, deletes included.
    pub rows: Option<u64>,
    /// Why the last try failed.
    pub error: Option<RunError>,
}

/// One `run` row.
#[derive(Debug, Clone, PartialEq)]
pub struct Run {
    /// Id.
    pub run_id: Uuid,
    /// Function or pipeline.
    pub kind: RunKind,
    /// The function or pipeline.
    pub name: String,
    /// A function's arguments.
    pub args: Option<Value>,
    /// What made it.
    pub cause: RunCause,
    /// The principal whose call scheduled it.
    pub asked_by: Option<String>,
    /// Where it is.
    pub status: RunStatus,
    /// Counted attempts.
    pub attempts: u32,
    /// When it was due.
    pub due_at: i64,
    /// When it may be claimed again.
    pub next_attempt_at: i64,
    /// The views of a pipeline run, in order.
    pub views: Vec<ViewRun>,
    /// Why it failed, or why the last attempt did.
    pub error: Option<RunError>,
    /// The last claim.
    pub started_at: Option<i64>,
    /// When it reached a finished status.
    pub finished_at: Option<i64>,
}

/// A slot with its newest run.
#[derive(Debug, Clone, PartialEq)]
pub struct SlotState {
    /// The slot.
    pub slot: Slot,
    /// Its run with the latest due time.
    pub last_run: Option<Run>,
}

/// The proof of a claim: a run's id and attempt number. No attempt can end twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Attempt {
    /// The claimed run.
    pub run_id: Uuid,
    /// Its attempt count after the claim.
    pub number: u32,
}

impl Attempt {
    /// The binds of [`OWNED`].
    fn params(&self) -> Vec<Param> {
        vec![
            text(self.run_id.to_string()),
            Param::BigInt(i64::from(self.number)),
        ]
    }
}

/// The five ways an attempt can end (PD3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptEnd {
    /// The work committed.
    Success,
    /// A final error.
    Failed(RunError),
    /// The key is gone or lost the right.
    Refused,
    /// A temporary error: still `pending`, claimable again after `after`.
    Retry {
        /// The pause.
        after: Duration,
        /// What happened.
        error: RunError,
    },
    /// The task stops: the attempt is not counted and the slot's positions are cleared.
    GivenBack,
}

/// A claimed function run.
#[derive(Debug, Clone, PartialEq)]
pub struct ClaimedFunction {
    /// The claim.
    pub attempt: Attempt,
    /// Function name.
    pub name: String,
    /// `None` when the stored arguments are not a readable object.
    pub args: Option<BTreeMap<String, Value>>,
}

/// The oldest due run of one pipeline, not claimed yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuePipeline {
    /// The run to claim.
    pub run_id: Uuid,
    /// Pipeline name.
    pub name: String,
    /// When it was due.
    pub due_at: i64,
}

/// A claimed pipeline run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedPipeline {
    /// The claim.
    pub attempt: Attempt,
    /// Pipeline name.
    pub name: String,
    /// `$run.time`: the due time when a schedule caused the run, the claim time otherwise.
    pub time: i64,
}

/// The answer of [`claim_pipeline`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineClaim {
    /// The run is `running` under this attempt.
    Claimed(ClaimedPipeline),
    /// No attempt was left, so the run is now `failed`.
    Exhausted,
    /// The run is not claimable: not pending or not due, or an older one is open.
    Gone,
}

/// The answer of [`cancel_run`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cancel {
    /// It is `canceled` now.
    Canceled,
    /// It is not `pending`, so nothing changed.
    NotPending(RunStatus),
    /// No such run.
    Missing,
}

/// The filters of the run list (SA10) and its page. `None` filters nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunFilter {
    /// Function or pipeline runs.
    pub kind: Option<RunKind>,
    /// Runs in this status.
    pub status: Option<RunStatus>,
    /// Runs of this function.
    pub function: Option<String>,
    /// Runs of this pipeline.
    pub pipeline: Option<String>,
    /// Pipeline runs that recorded this view.
    pub view: Option<String>,
    /// Runs this schedule started.
    pub schedule: Option<String>,
    /// Due at or after.
    pub since: Option<i64>,
    /// Due before.
    pub until: Option<i64>,
    /// Page size.
    pub limit: u32,
    /// Rows skipped.
    pub offset: u64,
}

/// Run `r` belongs to slot `s`.
const RUN_OF_SLOT: &str = "((s.kind = 'pipeline' AND r.kind = 'pipeline' AND r.name = s.name) \
OR (s.kind = 'schedule' AND r.kind = 'function' AND r.cause = 'schedule' AND r.caused_by = s.name))";

/// The run `$1` is still open under attempt `$2`. A function run stays `pending` while it is
/// worked on; a pipeline run is `running`.
const OWNED: &str = "run_id = $1::text::uuid AND attempts = $2::bigint AND finished_at IS NULL \
AND status = CASE kind WHEN 'function' THEN 'pending' ELSE 'running' END";

/// `column` as microseconds in text.
fn micros(column: &str) -> String {
    format!("(extract(epoch FROM {column}) * 1000000)::bigint::text")
}

/// The timestamp of the microseconds in `bind`; NULL for NULL.
fn instant(bind: &str) -> String {
    format!("(timestamptz 'epoch' + {bind} * interval '1 microsecond')")
}

/// The columns [`read_run`] reads, from alias `r`.
fn run_columns() -> String {
    format!(
        "r.run_id::text, r.kind, r.name, r.args::text, r.cause, r.caused_by, r.asked_by, \
         r.status, r.attempts::text, {}, {}, r.views::text, r.error_code, r.error_detail, {}, {}",
        micros("r.due_at"),
        micros("r.next_attempt_at"),
        micros("r.started_at"),
        micros("r.finished_at"),
    )
}

/// The columns [`read_slot`] reads, from alias `s`.
fn slot_columns() -> String {
    format!(
        "s.kind, s.name, s.declaration, {}, s.skipped::text, s.positions::text, s.waiting_for",
        micros("s.last_slot")
    )
}

fn text(value: impl Into<String>) -> Param {
    Param::Text(Some(value.into()))
}

fn number(value: Option<i64>) -> Param {
    Param::Text(value.map(|value| value.to_string()))
}

fn stmt(sql: impl Into<String>, params: Vec<Param>) -> Statement {
    Statement::new(sql.into(), params)
}

fn unreadable() -> WriteError {
    WriteError::refused("schedule row")
}

fn json<T: Serialize>(value: &T) -> Result<String, WriteError> {
    serde_json::to_string(value).map_err(|_| unreadable())
}

/// The text cells of one row, read in select order.
struct Cells(std::vec::IntoIter<Option<String>>);

impl Cells {
    fn new(row: Vec<Option<String>>) -> Self {
        Self(row.into_iter())
    }

    fn nullable(&mut self) -> Option<String> {
        self.0.next().flatten()
    }

    fn text(&mut self) -> Result<String, WriteError> {
        self.nullable().ok_or_else(unreadable)
    }

    fn parsed<T: FromStr>(&mut self) -> Result<T, WriteError> {
        self.text()?.parse().map_err(|_| unreadable())
    }

    fn nullable_parsed<T: FromStr>(&mut self) -> Result<Option<T>, WriteError> {
        self.nullable()
            .map(|value| value.parse().map_err(|_| unreadable()))
            .transpose()
    }

    fn json<T: DeserializeOwned>(&mut self) -> Result<T, WriteError> {
        serde_json::from_str(&self.text()?).map_err(|_| unreadable())
    }
}

fn read_slot(cells: &mut Cells) -> Result<Slot, WriteError> {
    let kind = cells.text()?;
    Ok(Slot {
        key: SlotKey::read(&kind, cells.text()?)?,
        declaration: cells.text()?,
        last_slot: cells.nullable_parsed()?,
        skipped: cells.parsed()?,
        positions: cells.json()?,
        waiting_for: cells.nullable(),
    })
}

fn read_run(cells: &mut Cells) -> Result<Run, WriteError> {
    let run_id = cells.parsed()?;
    let kind = cells.parsed()?;
    let name = cells.text()?;
    // Arguments nested past the reader's depth limit read as absent, so one row cannot break
    // a whole list.
    let args = cells
        .nullable()
        .and_then(|args| serde_json::from_str(&args).ok());
    let cause = cells.text()?;
    let cause = RunCause::read(&cause, cells.nullable())?;
    let asked_by = cells.nullable();
    let status = cells.parsed()?;
    let attempts = cells.parsed()?;
    let due_at = cells.parsed()?;
    let next_attempt_at = cells.parsed()?;
    let views = match cells.nullable() {
        Some(views) => serde_json::from_str(&views).map_err(|_| unreadable())?,
        None => Vec::new(),
    };
    let code = cells.nullable_parsed()?;
    let detail = cells.nullable();
    Ok(Run {
        run_id,
        kind,
        name,
        args,
        cause,
        asked_by,
        status,
        attempts,
        due_at,
        next_attempt_at,
        views,
        error: code.map(|code| RunError { code, detail }),
        started_at: cells.nullable_parsed()?,
        finished_at: cells.nullable_parsed()?,
    })
}

async fn rows(db: &mut PgSession, statement: Statement) -> Result<Vec<Cells>, WriteError> {
    let rows = db.query_statement_rows(&statement).await?;
    Ok(rows.into_iter().map(Cells::new).collect())
}

/// Whether `statement` changed or locked at least one row.
async fn any(db: &mut PgSession, statement: Statement) -> Result<bool, WriteError> {
    Ok(!rows(db, statement).await?.is_empty())
}

const DOCUMENT_FINGERPRINT: &str = "SELECT declaration FROM stair_meta.schedule_slot \
     WHERE kind = 'document' AND name = ''";

/// The document's fingerprint, read without a lock. Only an apply writes it, and one org's
/// apply runs at a time. `None` when there is none.
pub async fn document_fingerprint(db: &mut PgSession) -> Result<Option<String>, WriteError> {
    fingerprint(db, stmt(DOCUMENT_FINGERPRINT, Vec::new())).await
}

/// Locks the document row for writing and returns its fingerprint. `None` when there is none.
/// The wait is short (`55P03`), and so is every later wait of the transaction (P12.48 PD10).
pub async fn lock_document(db: &mut PgSession) -> Result<Option<String>, WriteError> {
    synced::wait_briefly(db).await?;
    let sql = format!("{DOCUMENT_FINGERPRINT} FOR UPDATE");
    fingerprint(db, stmt(sql, Vec::new())).await
}

async fn fingerprint(
    db: &mut PgSession,
    statement: Statement,
) -> Result<Option<String>, WriteError> {
    let found = rows(db, statement).await?;
    found.into_iter().next().map(|mut c| c.text()).transpose()
}

/// Every slot, the document's included.
pub async fn slots(db: &mut PgSession) -> Result<Vec<Slot>, WriteError> {
    let sql = format!(
        "SELECT {} FROM stair_meta.schedule_slot AS s ORDER BY s.kind, s.name",
        slot_columns()
    );
    let found = rows(db, stmt(sql, Vec::new())).await?;
    found.into_iter().map(|mut c| read_slot(&mut c)).collect()
}

/// Inserts or replaces one slot.
pub async fn put_slot(db: &mut PgSession, slot: &Slot) -> Result<(), WriteError> {
    let sql = format!(
        "INSERT INTO stair_meta.schedule_slot \
         (kind, name, declaration, last_slot, skipped, positions, waiting_for) \
         VALUES ($1::text, $2::text, $3::text, {}, $5::bigint, $6::text::jsonb, $7::text) \
         ON CONFLICT (kind, name) DO UPDATE SET declaration = excluded.declaration, \
         last_slot = excluded.last_slot, skipped = excluded.skipped, \
         positions = excluded.positions, waiting_for = excluded.waiting_for",
        instant("$4::text::bigint")
    );
    let mut params = slot.key.params();
    params.extend([
        text(&slot.declaration),
        number(slot.last_slot),
        Param::BigInt(i64::try_from(slot.skipped).unwrap_or(i64::MAX)),
        text(json(&slot.positions)?),
        Param::Text(slot.waiting_for.clone()),
    ]);
    db.execute_statement(&stmt(sql, params)).await?;
    Ok(())
}

/// Removes one slot.
pub async fn delete_slot(db: &mut PgSession, key: &SlotKey) -> Result<(), WriteError> {
    let sql = "DELETE FROM stair_meta.schedule_slot WHERE kind = $1::text AND name = $2::text";
    db.execute_statement(&stmt(sql, key.params())).await?;
    Ok(())
}

/// Every slot with its newest run, by due time.
pub async fn slot_states(db: &mut PgSession) -> Result<Vec<SlotState>, WriteError> {
    let sql = format!(
        "SELECT {}, {} FROM stair_meta.schedule_slot AS s \
         LEFT JOIN LATERAL (SELECT r.* FROM stair_meta.run AS r WHERE {RUN_OF_SLOT} \
           ORDER BY r.due_at DESC, r.run_id DESC LIMIT 1) AS r ON true \
         ORDER BY s.kind, s.name",
        slot_columns(),
        run_columns()
    );
    let found = rows(db, stmt(sql, Vec::new())).await?;
    found
        .into_iter()
        .map(|mut cells| {
            let slot = read_slot(&mut cells)?;
            let has_run = cells.0.as_slice().first().is_some_and(Option::is_some);
            let last_run = has_run.then(|| read_run(&mut cells)).transpose()?;
            Ok(SlotState { slot, last_run })
        })
        .collect()
}

/// The pending runs of one function, for the plan.
pub async fn pending_function_runs(db: &mut PgSession, function: &str) -> Result<u64, WriteError> {
    let sql = "SELECT count(*)::text FROM stair_meta.run WHERE kind = 'function' \
               AND name = $1::text AND status = 'pending' AND finished_at IS NULL";
    let mut found = rows(db, stmt(sql, vec![text(function)])).await?;
    found.first_mut().ok_or_else(unreadable)?.parsed()
}

/// Cancels the open runs of a slot. A run that a function scheduled belongs to no slot.
pub async fn cancel_open_runs(db: &mut PgSession, key: &SlotKey) -> Result<u64, WriteError> {
    let sql = format!(
        "UPDATE stair_meta.run AS r SET status = 'canceled', finished_at = clock_timestamp() \
         FROM (SELECT $1::text AS kind, $2::text AS name) AS s \
         WHERE r.status IN ('pending', 'running') AND r.finished_at IS NULL AND {RUN_OF_SLOT}"
    );
    db.execute_statement(&stmt(sql, key.params())).await
}

/// Inserts one pending run. `false` when its slot already has one.
///
/// The check holds only while no other transaction inserts for the slot: the caller holds the
/// slot's row lock, or the document's.
pub async fn start_run(db: &mut PgSession, new: &NewRun) -> Result<bool, WriteError> {
    let sql = format!(
        "INSERT INTO stair_meta.run \
         (kind, name, args, cause, caused_by, status, due_at, next_attempt_at) \
         SELECT $1::text, $2::text, $3::text::jsonb, $4::text, $5::text, 'pending', {due}, {due} \
         WHERE NOT EXISTS (SELECT 1 FROM stair_meta.run AS r, \
           (SELECT $7::text AS kind, $8::text AS name) AS s \
           WHERE r.status = 'pending' AND r.finished_at IS NULL AND {RUN_OF_SLOT})",
        due = instant("$6::bigint")
    );
    let (cause, caused_by) = new.cause.columns();
    let mut params = vec![
        text(new.kind.as_str()),
        text(&new.name),
        Param::Text(new.args.as_ref().map(Value::to_string)),
        text(cause),
        Param::Text(caused_by.map(str::to_owned)),
        Param::BigInt(new.due_at),
    ];
    params.extend(new.slot().params());
    Ok(db.execute_statement(&stmt(sql, params)).await? == 1)
}

/// Locks the task's claim row for reading. `false` when a newer task took it.
pub async fn hold_task(
    db: &mut PgSession,
    writer: &str,
    incarnation: i64,
) -> Result<bool, WriteError> {
    let sql = "SELECT '1' FROM stair_meta.writer_progress \
               WHERE writer = $1::text AND incarnation = $2::bigint FOR SHARE";
    let params = vec![text(writer), Param::BigInt(incarnation)];
    any(db, stmt(sql, params)).await
}

/// Locks the document row for reading. `false` when it is another document, or none.
pub async fn hold_document(db: &mut PgSession, fingerprint: &str) -> Result<bool, WriteError> {
    let sql = "SELECT '1' FROM stair_meta.schedule_slot \
               WHERE kind = 'document' AND name = '' AND declaration = $1::text FOR SHARE";
    any(db, stmt(sql, vec![text(fingerprint)])).await
}

/// Locks one slot for writing.
pub async fn lock_slot(db: &mut PgSession, key: &SlotKey) -> Result<Option<Slot>, WriteError> {
    let sql = format!(
        "SELECT {} FROM stair_meta.schedule_slot AS s \
         WHERE s.kind = $1::text AND s.name = $2::text FOR UPDATE",
        slot_columns()
    );
    let found = rows(db, stmt(sql, key.params())).await?;
    found
        .into_iter()
        .next()
        .map(|mut c| read_slot(&mut c))
        .transpose()
}

/// Ends the due function runs that have no attempt left, then claims up to `limit` of the
/// oldest due ones. A claim counts the attempt and sets the next one a minute ahead. A run that
/// another transaction holds is skipped.
pub async fn claim_functions(
    db: &mut PgSession,
    limit: u32,
) -> Result<Vec<ClaimedFunction>, WriteError> {
    const DUE: &str = "SELECT run_id FROM stair_meta.run WHERE kind = 'function' \
         AND status = 'pending' AND finished_at IS NULL AND next_attempt_at <= now()";
    let max = Param::BigInt(i64::from(MAX_FUNCTION_ATTEMPTS));
    let exhaust = format!(
        "WITH picked AS MATERIALIZED ({DUE} AND attempts >= $1::bigint FOR UPDATE SKIP LOCKED) \
         UPDATE stair_meta.run AS r SET status = 'failed', error_code = $2::text, \
         error_detail = NULL, finished_at = clock_timestamp() \
         FROM picked WHERE r.run_id = picked.run_id AND r.status = 'pending'"
    );
    let code = text(RunErrorCode::AttemptsExhausted.as_str());
    db.execute_statement(&stmt(exhaust, vec![max.clone(), code]))
        .await?;

    let claim = format!(
        "WITH picked AS MATERIALIZED ({DUE} AND attempts < $1::bigint \
         ORDER BY next_attempt_at, run_id LIMIT $2::bigint FOR UPDATE SKIP LOCKED) \
         UPDATE stair_meta.run AS r SET attempts = r.attempts + 1, started_at = now(), \
         next_attempt_at = now() + interval '1 minute' \
         FROM picked WHERE r.run_id = picked.run_id AND r.status = 'pending' \
         RETURNING r.run_id::text, r.attempts::text, r.name, r.args::text"
    );
    let params = vec![max, Param::BigInt(i64::from(limit))];
    let claimed = rows(db, stmt(claim, params)).await?;
    claimed
        .into_iter()
        .map(|mut cells| {
            Ok(ClaimedFunction {
                attempt: Attempt {
                    run_id: cells.parsed()?,
                    number: cells.parsed()?,
                },
                name: cells.text()?,
                args: match cells.nullable() {
                    Some(args) => serde_json::from_str(&args).ok(),
                    None => Some(BTreeMap::new()),
                },
            })
        })
        .collect()
}

/// Returns the pipeline runs that no one works on to `pending`, keeping the attempt and
/// clearing the positions, then lists the oldest due run of each pipeline, oldest first. Only
/// the refresh lane calls this, before each claim, so a `running` run is an abandoned one.
pub async fn due_pipelines(db: &mut PgSession) -> Result<Vec<DuePipeline>, WriteError> {
    let give_up = "WITH back AS (UPDATE stair_meta.run SET status = 'pending' \
         WHERE kind = 'pipeline' AND status = 'running' AND finished_at IS NULL RETURNING name) \
         UPDATE stair_meta.schedule_slot SET positions = '{}' \
         WHERE kind = 'pipeline' AND name IN (SELECT name FROM back)";
    db.execute_statement(&stmt(give_up, Vec::new())).await?;

    let list = format!(
        "SELECT run_id::text, name, {} FROM (SELECT DISTINCT ON (name) run_id, name, due_at \
         FROM stair_meta.run WHERE kind = 'pipeline' AND status = 'pending' \
         AND finished_at IS NULL AND next_attempt_at <= now() \
         ORDER BY name, due_at, run_id) AS oldest ORDER BY due_at, name",
        micros("due_at")
    );
    let found = rows(db, stmt(list, Vec::new())).await?;
    found
        .into_iter()
        .map(|mut cells| {
            Ok(DuePipeline {
                run_id: cells.parsed()?,
                name: cells.text()?,
                due_at: cells.parsed()?,
            })
        })
        .collect()
}

/// Claims a pipeline run, or ends it when no attempt is left; both store `positions` in its
/// slot. A claim clears the view results of an earlier attempt. A run is never claimed while an
/// older one of its pipeline is open (SA-L12).
pub async fn claim_pipeline(
    db: &mut PgSession,
    run_id: Uuid,
    positions: &BTreeMap<String, String>,
) -> Result<PipelineClaim, WriteError> {
    let sql = format!(
        "WITH taken AS (UPDATE stair_meta.run AS r SET \
           status = CASE WHEN r.attempts < $2::bigint THEN 'running' ELSE 'failed' END, \
           attempts = CASE WHEN r.attempts < $2::bigint THEN r.attempts + 1 ELSE r.attempts END, \
           started_at = CASE WHEN r.attempts < $2::bigint THEN now() ELSE r.started_at END, \
           finished_at = CASE WHEN r.attempts < $2::bigint THEN NULL ELSE clock_timestamp() END, \
           views = CASE WHEN r.attempts < $2::bigint THEN NULL ELSE r.views END, \
           error_code = CASE WHEN r.attempts < $2::bigint THEN NULL ELSE $4::text END, \
           error_detail = NULL \
         WHERE r.run_id = $1::text::uuid AND r.kind = 'pipeline' AND r.status = 'pending' \
           AND r.finished_at IS NULL AND r.next_attempt_at <= now() \
           AND NOT EXISTS (SELECT 1 FROM stair_meta.run AS o WHERE o.kind = 'pipeline' \
             AND o.name = r.name AND o.finished_at IS NULL \
             AND (o.status = 'running' OR (o.due_at, o.run_id) < (r.due_at, r.run_id))) \
         RETURNING r.status, r.name, r.attempts, r.cause, r.due_at, r.started_at), \
         stored AS (UPDATE stair_meta.schedule_slot SET positions = $3::text::jsonb, \
           waiting_for = NULL WHERE kind = 'pipeline' AND name IN (SELECT name FROM taken)) \
         SELECT status, name, attempts::text, {} FROM taken",
        micros("CASE WHEN cause = 'schedule' THEN due_at ELSE started_at END")
    );
    let params = vec![
        text(run_id.to_string()),
        Param::BigInt(i64::from(MAX_PIPELINE_ATTEMPTS)),
        text(json(positions)?),
        text(RunErrorCode::AttemptsExhausted.as_str()),
    ];
    let Some(mut cells) = rows(db, stmt(sql, params)).await?.into_iter().next() else {
        return Ok(PipelineClaim::Gone);
    };
    if cells.parsed::<RunStatus>()? != RunStatus::Running {
        return Ok(PipelineClaim::Exhausted);
    }
    let name = cells.text()?;
    let number = cells.parsed()?;
    Ok(PipelineClaim::Claimed(ClaimedPipeline {
        attempt: Attempt { run_id, number },
        name,
        time: cells.parsed()?,
    }))
}

/// Locks the run. `false` when this attempt no longer owns it.
pub async fn lock_attempt(db: &mut PgSession, attempt: &Attempt) -> Result<bool, WriteError> {
    let sql = format!("SELECT '1' FROM stair_meta.run WHERE {OWNED} FOR UPDATE");
    any(db, stmt(sql, attempt.params())).await
}

/// Stores the view results. `false` when the attempt no longer owns the run: it was canceled.
pub async fn record_views(
    db: &mut PgSession,
    attempt: &Attempt,
    views: &[ViewRun],
) -> Result<bool, WriteError> {
    let sql = format!("UPDATE stair_meta.run SET views = $3::text::jsonb WHERE {OWNED}");
    let mut params = attempt.params();
    params.push(text(json(&views)?));
    Ok(db.execute_statement(&stmt(sql, params)).await? == 1)
}

/// Ends the attempt. `false` when it already ended, and then nothing changes.
pub async fn end_attempt(
    db: &mut PgSession,
    attempt: &Attempt,
    end: &AttemptEnd,
) -> Result<bool, WriteError> {
    let (status, error, after, given_back) = match end {
        AttemptEnd::Success => (RunStatus::Success, None, None, false),
        AttemptEnd::Failed(error) => (RunStatus::Failed, Some(error), None, false),
        AttemptEnd::Refused => (RunStatus::Refused, None, None, false),
        AttemptEnd::Retry { after, error } => {
            (RunStatus::Pending, Some(error), Some(*after), false)
        }
        AttemptEnd::GivenBack => (RunStatus::Pending, None, None, true),
    };
    let sql = format!(
        "UPDATE stair_meta.run SET status = $3::text, attempts = attempts - $4::bigint, \
         finished_at = CASE WHEN $3::text = 'pending' THEN NULL ELSE clock_timestamp() END, \
         error_code = $5::text, error_detail = $6::text, next_attempt_at = coalesce( \
         clock_timestamp() + $7::text::bigint * interval '1 microsecond', next_attempt_at) \
         WHERE {OWNED} RETURNING kind, name"
    );
    let mut params = attempt.params();
    params.extend([
        text(status.as_str()),
        Param::BigInt(i64::from(given_back)),
        Param::Text(error.map(|error| error.code.as_str().to_owned())),
        Param::Text(error.and_then(|error| error.detail.clone())),
        number(after.map(|after| i64::try_from(after.as_micros()).unwrap_or(i64::MAX))),
    ]);
    let Some(mut cells) = rows(db, stmt(sql, params)).await?.into_iter().next() else {
        return Ok(false);
    };
    // A statement of its own: the Table API role ends function runs and may not write a slot.
    if given_back && cells.parsed::<RunKind>()? == RunKind::Pipeline {
        let clear = "UPDATE stair_meta.schedule_slot SET positions = '{}' \
                     WHERE kind = 'pipeline' AND name = $1::text";
        db.execute_statement(&stmt(clear, vec![text(cells.text()?)]))
            .await?;
    }
    Ok(true)
}

/// One page of runs, the latest due first.
pub async fn runs(db: &mut PgSession, filter: &RunFilter) -> Result<Vec<Run>, WriteError> {
    let sql = format!(
        "SELECT {} FROM stair_meta.run AS r \
         WHERE ($1::text IS NULL OR r.kind = $1::text) \
         AND ($2::text IS NULL OR r.status = $2::text) \
         AND ($3::text IS NULL OR (r.kind = 'function' AND r.name = $3::text)) \
         AND ($4::text IS NULL OR (r.kind = 'pipeline' AND r.name = $4::text)) \
         AND ($5::text IS NULL \
           OR r.views @> jsonb_build_array(jsonb_build_object('view', $5::text))) \
         AND ($6::text IS NULL OR (r.kind = 'function' AND r.cause = 'schedule' \
           AND r.caused_by = $6::text)) \
         AND ($7::text IS NULL OR r.due_at >= {}) \
         AND ($8::text IS NULL OR r.due_at < {}) \
         ORDER BY r.due_at DESC, r.run_id DESC LIMIT $9::bigint OFFSET $10::bigint",
        run_columns(),
        instant("$7::text::bigint"),
        instant("$8::text::bigint"),
    );
    let params = vec![
        Param::Text(filter.kind.map(|kind| kind.as_str().to_owned())),
        Param::Text(filter.status.map(|status| status.as_str().to_owned())),
        Param::Text(filter.function.clone()),
        Param::Text(filter.pipeline.clone()),
        Param::Text(filter.view.clone()),
        Param::Text(filter.schedule.clone()),
        number(filter.since),
        number(filter.until),
        Param::BigInt(i64::from(filter.limit)),
        Param::BigInt(i64::try_from(filter.offset).unwrap_or(i64::MAX)),
    ];
    let found = rows(db, stmt(sql, params)).await?;
    found.into_iter().map(|mut c| read_run(&mut c)).collect()
}

/// One run.
pub async fn run(db: &mut PgSession, id: Uuid) -> Result<Option<Run>, WriteError> {
    let sql = format!(
        "SELECT {} FROM stair_meta.run AS r WHERE r.run_id = $1::text::uuid",
        run_columns()
    );
    let found = rows(db, stmt(sql, vec![text(id.to_string())])).await?;
    found
        .into_iter()
        .next()
        .map(|mut c| read_run(&mut c))
        .transpose()
}

/// Cancels a `pending` run. Waits for an attempt that holds the row, then decides.
pub async fn cancel_run(db: &mut PgSession, id: Uuid) -> Result<Cancel, WriteError> {
    let lock = "SELECT status FROM stair_meta.run WHERE run_id = $1::text::uuid FOR UPDATE";
    let found = rows(db, stmt(lock, vec![text(id.to_string())])).await?;
    let Some(mut cells) = found.into_iter().next() else {
        return Ok(Cancel::Missing);
    };
    let status = cells.parsed()?;
    if status != RunStatus::Pending {
        return Ok(Cancel::NotPending(status));
    }
    let cancel = "UPDATE stair_meta.run SET status = 'canceled', \
                  finished_at = clock_timestamp() \
                  WHERE run_id = $1::text::uuid AND status = 'pending'";
    db.execute_statement(&stmt(cancel, vec![text(id.to_string())]))
        .await?;
    Ok(Cancel::Canceled)
}

/// Deletes the runs that finished 7 days ago, except the newest finished one of each slot.
pub async fn delete_finished(db: &mut PgSession) -> Result<(), WriteError> {
    let sql = format!(
        "DELETE FROM stair_meta.run WHERE finished_at < now() - interval '7 days' \
         AND run_id NOT IN (SELECT newest.run_id FROM stair_meta.schedule_slot AS s \
         CROSS JOIN LATERAL (SELECT r.run_id FROM stair_meta.run AS r \
           WHERE r.finished_at IS NOT NULL AND {RUN_OF_SLOT} \
           ORDER BY r.finished_at DESC, r.due_at DESC, r.run_id DESC LIMIT 1) AS newest)"
    );
    db.execute_statement(&stmt(sql, Vec::new())).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PgConfig;
    use crate::postgres::provision::{OrgRoles, render_meta};

    /// A view's result as the releases before P12.48 stored it, and one with a sync.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_run_a_stored_run_without_syncs_still_reads() {
        let url = std::env::var("SERVING_POSTGRES_URL").expect("SERVING_POSTGRES_URL");
        let mut server = PgConfig::from_url(&url)
            .expect("url")
            .connect()
            .await
            .expect("server");
        let database = format!("sync_run_{}", std::process::id());
        server
            .execute(&format!("CREATE DATABASE {database}"))
            .await
            .expect("database");
        let mut config = PgConfig::from_url(&url).expect("url");
        config.database.clone_from(&database);
        let owner = config.user.clone();
        let roles = OrgRoles {
            owner: owner.clone(),
            writer: owner.clone(),
            table_api: owner,
        };
        let mut db = config.connect().await.expect("org");
        for statement in render_meta(&roles).expect("meta") {
            db.execute_statement(&statement).await.expect("meta DDL");
        }

        db.begin().await.expect("begin");
        let new = NewRun {
            kind: RunKind::Pipeline,
            name: "stats".to_owned(),
            args: None,
            cause: RunCause::Admin,
            due_at: 0,
        };
        assert!(start_run(&mut db, &new).await.expect("start"));
        db.execute(
            "UPDATE stair_meta.run SET views = \
             '[{\"view\":\"v\",\"status\":\"success\",\"tries\":1,\"rows\":2,\"error\":null}]'",
        )
        .await
        .expect("stored");
        let filter = RunFilter {
            limit: 1,
            ..Default::default()
        };
        let stored = runs(&mut db, &filter).await.expect("runs").remove(0);
        assert_eq!(stored.cause, RunCause::Admin);
        let old = ViewRun {
            view: "v".to_owned(),
            status: ViewStatus::Success,
            tries: 1,
            rows: Some(2),
            error: None,
            syncs: Vec::new(),
        };
        assert_eq!(stored.views, std::slice::from_ref(&old));
        // A view with no synced table is stored as before.
        assert!(!json(&old).expect("json").contains("syncs"));

        let claim = claim_pipeline(&mut db, stored.run_id, &BTreeMap::new())
            .await
            .expect("claim");
        let PipelineClaim::Claimed(claimed) = claim else {
            panic!("{claim:?}");
        };
        let synced = ViewRun {
            syncs: vec![SyncRun {
                table: "t".to_owned(),
                status: ViewStatus::Failed,
                tries: 3,
                rows: None,
                error: Some(RunError {
                    code: RunErrorCode::SyncRowRefused,
                    detail: Some("23505".to_owned()),
                }),
            }],
            ..old
        };
        let views = [synced];
        assert!(
            record_views(&mut db, &claimed.attempt, &views)
                .await
                .expect("record")
        );
        let read = run(&mut db, stored.run_id).await.expect("run");
        assert_eq!(read.expect("the run").views, views);
        db.commit().await.expect("commit");

        db.close().await;
        server
            .execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
            .await
            .expect("drop");
        server.close().await;
    }
}
