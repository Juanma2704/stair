// SPDX-License-Identifier: Apache-2.0
//! Claim and commit against `stair_meta.writer_progress`.

use std::time::Duration;

use tokio_postgres::types::ToSql;

use crate::ids::ObjectName;
use crate::retry::RetryHint;
use crate::write::{
    ClaimError, ClaimRequest, CommitError, EgressClaim, EgressTable, PartitionState, Progress,
    SeedError, SeedStart, State, StoredPosition, WriteError,
};

use super::config::PgSchema;
use super::error::{config, from_driver};
use super::meta::{
    ADD_SEEDING, CREATE_KEY_FILE, CREATE_KEY_HEAD, CREATE_KEY_INDEX, CREATE_LETTER,
    CREATE_PROGRESS, CREATE_SCHEMA, CREATE_TABLE_API_REQUEST, PROVISIONED_META_COUNT,
    PROVISIONED_META_TABLES,
};
use super::render::{quote_ident, render_create_table};
use super::session::PgSession;
use super::write::MetaMode;

/// Row-lock wait for a claim.
/// shortcut: unmeasured (U-11), replace when S35/S36 time a healthy commit.
pub(super) const CLAIM_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) const ADVISORY: &str = "SELECT pg_advisory_xact_lock(hashtext('stair_meta')::bigint)";

// `epoch` is inserted as 0 and never updated (PD6). The bigint `position`
// column stays and is never read or written; the boundary columns replace it.
const CLAIM_INSERT: &str = "\
INSERT INTO stair_meta.writer_progress AS p
    (writer, stream, partition, boundary, boundary_instance, boundary_ordinal, epoch, incarnation)
VALUES ($1, $2, $3, $4, $5, $6, 0, 1)
ON CONFLICT (writer, stream, partition)
DO UPDATE SET incarnation = p.incarnation + 1, updated_at = now()
RETURNING boundary, boundary_instance, boundary_ordinal, incarnation";

const PROGRESS_UPDATE: &str = "\
UPDATE stair_meta.writer_progress
SET boundary = $4, boundary_instance = $5, boundary_ordinal = $6, updated_at = now()
WHERE writer = $1 AND stream = $2 AND partition = $3 AND incarnation = $7";

const PROGRESS_READ: &str = "\
SELECT partition, boundary, boundary_instance, boundary_ordinal, incarnation
FROM stair_meta.writer_progress
WHERE writer = $1 AND stream = $2 ORDER BY partition";

const FORGET: &str = "\
DELETE FROM stair_meta.writer_progress WHERE writer = $1 AND NOT (stream = ANY($2))";

/// Only a detector's rows may be deleted. A caller that names another writer cannot
/// reset the materializer or the sink.
const DETECTOR_SUFFIX: &str = ".detector";

const RETIRED_READ: &str = "\
SELECT coalesce(bool_or(retired_at IS NOT NULL), false) \
FROM stair_meta.table_binding WHERE stream = $1";

fn meta_incomplete() -> WriteError {
    WriteError::classified(
        String::new(),
        RetryHint::Permanent,
        "stair_meta incomplete",
        None,
    )
}

/// First transaction of a claim. `Bootstrap` creates `stair_meta`;
/// `Provisioned` runs no DDL and only checks that the controller created it.
pub(super) async fn ensure_meta(session: &mut PgSession, mode: MetaMode) -> Result<(), ClaimError> {
    match mode {
        MetaMode::Bootstrap => bootstrap_meta(session).await,
        MetaMode::Provisioned => {
            let found = session
                .query_i64(PROVISIONED_META_COUNT)
                .await
                .map_err(claim_err)?;
            if found == PROVISIONED_META_TABLES {
                Ok(())
            } else {
                Err(claim_err(meta_incomplete()))
            }
        }
    }
}

/// What [`write_ddl`] leaves behind: its five tables and the `seeding` column.
const BOOTSTRAP_META_COUNT: &str = "\
SELECT count(*) FROM pg_catalog.pg_class AS c \
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
LEFT JOIN pg_catalog.pg_attribute AS a \
  ON a.attrelid = c.oid AND a.attname = 'seeding' AND NOT a.attisdropped \
WHERE n.nspname = 'stair_meta' AND c.relkind = 'r' \
  AND c.relname IN ('writer_progress', 'dead_letter', 'lake_key_file', 'lake_key_index', \
                    'lake_key_head') \
  AND (c.relname <> 'writer_progress' OR a.attname IS NOT NULL)";
const BOOTSTRAP_META_TABLES: i64 = 5;

/// Runs the DDL only when something is missing: `ALTER TABLE` locks the whole table, so a claim
/// would wait on any open write of any partition.
async fn bootstrap_meta(session: &mut PgSession) -> Result<(), ClaimError> {
    let found = session
        .query_i64(BOOTSTRAP_META_COUNT)
        .await
        .map_err(claim_err)?;
    if found == BOOTSTRAP_META_TABLES {
        return Ok(());
    }
    session.begin().await.map_err(claim_err)?;
    if let Err(err) = write_ddl(session).await {
        let _ = session.rollback().await;
        return Err(claim_err(err));
    }
    session.commit().await.map_err(claim_err)?;
    Ok(())
}

/// Table API only: the sink never creates `table_api_request`.
pub(super) async fn ensure_table_api_request(session: &mut PgSession) -> Result<(), WriteError> {
    session.begin().await?;
    match create_table_api_request(session).await {
        Ok(()) => session.commit().await.map(drop),
        Err(err) => {
            let _ = session.rollback().await;
            Err(err)
        }
    }
}

async fn create_table_api_request(session: &mut PgSession) -> Result<(), WriteError> {
    session.execute(ADVISORY).await?;
    session.execute(CREATE_SCHEMA).await?;
    session.execute(CREATE_TABLE_API_REQUEST).await?;
    Ok(())
}

pub(super) async fn read_progress(
    session: &mut PgSession,
    writer: &str,
    stream: &str,
) -> Result<State, WriteError> {
    let rows = session
        .client()?
        .query(PROGRESS_READ, &[&writer, &stream])
        .await
        .map_err(from_driver)?;
    let parts = rows
        .iter()
        .map(|row| {
            Ok(PartitionState {
                partition: row.try_get(0).map_err(|_| config())?,
                position: stored_position(row, 1)?,
                incarnation: row.try_get(4).map_err(|_| config())?,
            })
        })
        .collect::<Result<_, WriteError>>()?;
    Ok(State { parts })
}

fn require_detector(writer: &str) -> Result<(), WriteError> {
    if writer.ends_with(DETECTOR_SUFFIX) {
        return Ok(());
    }
    Err(refused_writer())
}

fn refused_writer() -> WriteError {
    WriteError::classified(
        String::new(),
        RetryHint::Permanent,
        "claim_detector_writer",
        None,
    )
}

/// A detector's claim: every named stream, then the delete of the writer's rows for the streams no
/// request names, in one transaction under the `stair_meta` lock (PD10).
pub(super) async fn claim_detector(
    session: &mut PgSession,
    writer: &str,
    requests: &[ClaimRequest],
    mode: MetaMode,
) -> Result<Vec<State>, ClaimError> {
    require_detector(writer).map_err(ClaimError::Permanent)?;
    if requests.iter().any(|request| request.writer != writer) {
        return Err(ClaimError::Permanent(refused_writer()));
    }
    session.begin().await.map_err(claim_err)?;
    match detector_locked(session, writer, requests, mode).await {
        Ok(states) => session.commit().await.map(|_| states).map_err(claim_err),
        Err(err) => {
            let _ = session.rollback().await;
            Err(err)
        }
    }
}

async fn detector_locked(
    session: &mut PgSession,
    writer: &str,
    requests: &[ClaimRequest],
    mode: MetaMode,
) -> Result<Vec<State>, ClaimError> {
    session.execute(ADVISORY).await.map_err(claim_err)?;
    let mut states = Vec::with_capacity(requests.len());
    for request in requests {
        states.push(claim_locked(session, request, mode).await?);
    }
    let named: Vec<&str> = requests
        .iter()
        .map(|request| request.stream.as_str())
        .collect();
    session
        .client()
        .map_err(claim_err)?
        .execute(FORGET, &[&writer, &named])
        .await
        .map_err(from_driver)
        .map_err(claim_err)?;
    Ok(states)
}

pub(super) async fn claim_partitions(
    session: &mut PgSession,
    req: &ClaimRequest,
    mode: MetaMode,
) -> Result<State, ClaimError> {
    if req.partitions.is_empty() {
        return Ok(State { parts: Vec::new() });
    }
    session.begin().await.map_err(claim_err)?;
    match claim_locked(session, req, mode).await {
        Ok(state) => session.commit().await.map(|_| state).map_err(claim_err),
        Err(err) => {
            let _ = session.rollback().await;
            Err(err)
        }
    }
}

pub(super) enum UpdateError {
    Fenced,
    Driver(WriteError),
}

pub(super) async fn update_progress(
    session: &mut PgSession,
    progress: &Progress,
) -> Result<(), UpdateError> {
    let client = session.client_mut().map_err(UpdateError::Driver)?;
    let stmt = client
        .prepare(PROGRESS_UPDATE)
        .await
        .map_err(from_driver)
        .map_err(UpdateError::Driver)?;
    for part in &progress.parts {
        let params: [&(dyn ToSql + Sync); 7] = [
            &progress.writer,
            &progress.stream,
            &part.partition,
            &part.next.frame,
            &part.next.instance,
            &part.next.ordinal,
            &part.incarnation,
        ];
        let updated = client
            .execute(&stmt, &params)
            .await
            .map_err(from_driver)
            .map_err(UpdateError::Driver)?;
        if updated != 1 {
            return Err(UpdateError::Fenced);
        }
    }
    Ok(())
}

async fn write_ddl(session: &mut PgSession) -> Result<(), WriteError> {
    session.execute(ADVISORY).await?;
    session.execute(CREATE_SCHEMA).await?;
    session.execute(CREATE_PROGRESS).await?;
    session.execute(ADD_SEEDING).await?;
    session.execute(CREATE_LETTER).await?;
    session.execute(CREATE_KEY_FILE).await?;
    session.execute(CREATE_KEY_INDEX).await?;
    session.execute(CREATE_KEY_HEAD).await?;
    Ok(())
}

async fn claim_locked(
    session: &mut PgSession,
    req: &ClaimRequest,
    mode: MetaMode,
) -> Result<State, ClaimError> {
    session
        .execute(&lock_timeout_sql())
        .await
        .map_err(claim_err)?;
    if mode == MetaMode::Provisioned {
        refuse_retired(session, &req.stream).await?;
    }
    let client = session.client_mut().map_err(claim_err)?;
    let insert = client
        .prepare(CLAIM_INSERT)
        .await
        .map_err(from_driver)
        .map_err(claim_err)?;
    let mut parts = Vec::with_capacity(req.partitions.len());
    for (partition, seed) in &req.partitions {
        let frame = seed.as_ref().map(|at| at.frame.as_slice());
        let instance = seed.as_ref().map(|at| at.instance.as_slice());
        let ordinal = seed.as_ref().map(|at| at.ordinal.as_slice());
        let params: [&(dyn ToSql + Sync); 6] = [
            &req.writer,
            &req.stream,
            partition,
            &frame,
            &instance,
            &ordinal,
        ];
        let rows = client
            .query(&insert, &params)
            .await
            .map_err(from_driver)
            .map_err(claim_err)?;
        let Some(row) = rows.first() else {
            return Err(claim_err(config()));
        };
        let position = stored_position(row, 0).map_err(claim_err)?;
        let incarnation: i64 = row.try_get(3).map_err(|_| config()).map_err(claim_err)?;
        parts.push(PartitionState {
            partition: *partition,
            position,
            incarnation,
        });
    }
    Ok(State { parts })
}

/// PA-RC9: take the `stair_meta` lock the retirement cut takes, then read
/// `retired_at` in its own statement so the read sees a snapshot taken after
/// the wait. A stream with no binding is not refused. The lock holds to commit.
async fn refuse_retired(session: &mut PgSession, stream: &str) -> Result<(), ClaimError> {
    session.execute(ADVISORY).await.map_err(claim_err)?;
    let retired = session
        .client()
        .map_err(claim_err)?
        .query_one(RETIRED_READ, &[&stream])
        .await
        .map_err(from_driver)
        .map_err(claim_err)?
        .try_get::<_, bool>(0)
        .map_err(|_| claim_err(config()))?;
    if retired {
        return Err(ClaimError::Permanent(WriteError::classified(
            String::new(),
            RetryHint::Permanent,
            "table retired",
            None,
        )));
    }
    Ok(())
}

/// Boundary columns `first..first + 3`. All three NULL is no commit yet; a
/// partial row is not a state this store writes.
fn stored_position(
    row: &tokio_postgres::Row,
    first: usize,
) -> Result<Option<StoredPosition>, WriteError> {
    let frame: Option<Vec<u8>> = row.try_get(first).map_err(|_| config())?;
    let instance: Option<Vec<u8>> = row.try_get(first + 1).map_err(|_| config())?;
    let ordinal: Option<Vec<u8>> = row.try_get(first + 2).map_err(|_| config())?;
    match (frame, instance, ordinal) {
        (None, None, None) => Ok(None),
        (Some(frame), Some(instance), Some(ordinal)) => Ok(Some(StoredPosition {
            frame,
            instance,
            ordinal,
        })),
        _ => Err(config()),
    }
}

fn lock_timeout_sql() -> String {
    format!(
        "SET LOCAL lock_timeout = {}",
        CLAIM_LOCK_TIMEOUT.as_millis()
    )
}

// P12.36 egress. A claim bumps every row of the writer, whatever its stream, so a process
// that holds an older incarnation is fenced out of the next `start_seed` or commit.
const EGRESS_CLAIM: &str = "\
UPDATE stair_meta.writer_progress SET incarnation = incarnation + 1, updated_at = now()
WHERE writer = $1
RETURNING stream, partition, boundary, boundary_instance, boundary_ordinal, incarnation, seeding";

const SEED_FIRST_INSERT: &str = "\
INSERT INTO stair_meta.writer_progress
    (writer, stream, partition, boundary, boundary_instance, boundary_ordinal, epoch, incarnation, seeding)
VALUES ($1, $2, $3, $4, $5, $6, 0, $7, true)
ON CONFLICT (writer, stream, partition) DO NOTHING";

const START_AT_INSERT: &str = "\
INSERT INTO stair_meta.writer_progress
    (writer, stream, partition, boundary, boundary_instance, boundary_ordinal, epoch, incarnation, seeding)
VALUES ($1, $2, $3, $4, $5, $6, 0, $7, false)
ON CONFLICT (writer, stream, partition) DO NOTHING";

const SEED_AGAIN_UPSERT: &str = "\
INSERT INTO stair_meta.writer_progress
    (writer, stream, partition, boundary, boundary_instance, boundary_ordinal, epoch, incarnation, seeding)
VALUES ($1, $2, $3, $4, $5, $6, 0, $7, true)
ON CONFLICT (writer, stream, partition) DO UPDATE SET
    boundary = excluded.boundary, boundary_instance = excluded.boundary_instance,
    boundary_ordinal = excluded.boundary_ordinal, incarnation = excluded.incarnation,
    seeding = true, updated_at = now()";

// The integration layer class (P14.5 D-OW2): like `SEED_AGAIN_UPSERT`, but never seeding.
const RESTART_AT_UPSERT: &str = "\
INSERT INTO stair_meta.writer_progress
    (writer, stream, partition, boundary, boundary_instance, boundary_ordinal, epoch, incarnation, seeding)
VALUES ($1, $2, $3, $4, $5, $6, 0, $7, false)
ON CONFLICT (writer, stream, partition) DO UPDATE SET
    boundary = excluded.boundary, boundary_instance = excluded.boundary_instance,
    boundary_ordinal = excluded.boundary_ordinal, incarnation = excluded.incarnation,
    seeding = false, updated_at = now()";

const SEED_FENCE: &str =
    "SELECT coalesce(max(incarnation), 0) FROM stair_meta.writer_progress WHERE writer = $1";

const SEED_FORGET_OTHER_STREAMS: &str =
    "DELETE FROM stair_meta.writer_progress WHERE writer = $1 AND stream <> $2";

const RELATION_EXISTS: &str = "\
SELECT 1 FROM pg_catalog.pg_class AS c \
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
WHERE n.nspname = $1 AND c.relname = $2";

// `seeding AND NOT $8` clears the flag in the commit that ends the seed and keeps it before.
const EGRESS_PROGRESS_UPDATE: &str = "\
UPDATE stair_meta.writer_progress
SET boundary = $4, boundary_instance = $5, boundary_ordinal = $6, updated_at = now(),
    seeding = seeding AND NOT $8
WHERE writer = $1 AND stream = $2 AND partition = $3 AND incarnation = $7";

/// One `writer_progress` row of an egress writer, after the claim bumped it.
struct EgressRow {
    stream: String,
    partition: PartitionState,
    seeding: bool,
}

/// Which D-EG5 case the writer's rows are in. Pure: the SQL only fetches the rows.
fn classify_egress(stream: &str, rows: Vec<EgressRow>) -> EgressClaim {
    if rows.is_empty() {
        return EgressClaim::Fresh;
    }
    let (own, other): (Vec<_>, Vec<_>) = rows.into_iter().partition(|row| row.stream == stream);
    if own.is_empty() {
        // Per partition, the row with the highest incarnation: the fence the reseed starts from.
        let mut highest: std::collections::BTreeMap<i32, PartitionState> = Default::default();
        for row in other {
            let kept = highest
                .entry(row.partition.partition)
                .or_insert_with(|| row.partition.clone());
            if row.partition.incarnation > kept.incarnation {
                *kept = row.partition;
            }
        }
        return EgressClaim::OtherStream(State {
            parts: highest.into_values().collect(),
        });
    }
    let seeding = own.iter().any(|row| row.seeding);
    let mut parts: Vec<PartitionState> = own.into_iter().map(|row| row.partition).collect();
    parts.sort_by_key(|part| part.partition);
    let state = State { parts };
    if seeding {
        EgressClaim::Seeding(state)
    } else {
        EgressClaim::Done(state)
    }
}

/// Claims every row of `req.writer` and reports the case. Inserts and deletes nothing.
pub(super) async fn claim_egress(
    session: &mut PgSession,
    req: &ClaimRequest,
    mode: MetaMode,
) -> Result<EgressClaim, ClaimError> {
    session.begin().await.map_err(claim_err)?;
    let claim = egress_locked(session, req, mode).await;
    end_txn(session, claim, claim_err).await
}

/// Ends the transaction `begin` opened: commit what `result` holds, or roll it back. A failed
/// commit is `commit_failed` of the driver's error.
async fn end_txn<T, E>(
    session: &mut PgSession,
    result: Result<T, E>,
    commit_failed: impl FnOnce(WriteError) -> E,
) -> Result<T, E> {
    match result {
        Ok(value) => session.commit().await.map(|_| value).map_err(commit_failed),
        Err(err) => {
            let _ = session.rollback().await;
            Err(err)
        }
    }
}

/// The `stair_meta` lock a claim or a seed start holds until its transaction ends.
async fn lock_meta(session: &mut PgSession) -> Result<(), WriteError> {
    session.execute(ADVISORY).await?;
    session.execute(&lock_timeout_sql()).await?;
    Ok(())
}

async fn egress_locked(
    session: &mut PgSession,
    req: &ClaimRequest,
    mode: MetaMode,
) -> Result<EgressClaim, ClaimError> {
    lock_meta(session).await.map_err(claim_err)?;
    if mode == MetaMode::Provisioned {
        refuse_retired(session, &req.stream).await?;
    }
    let rows = session
        .client()
        .map_err(claim_err)?
        .query(EGRESS_CLAIM, &[&req.writer])
        .await
        .map_err(from_driver)
        .map_err(claim_err)?;
    let stored = rows
        .iter()
        .map(|row| {
            Ok(EgressRow {
                stream: row.try_get(0).map_err(|_| config())?,
                partition: PartitionState {
                    partition: row.try_get(1).map_err(|_| config())?,
                    position: stored_position(row, 2)?,
                    incarnation: row.try_get(5).map_err(|_| config())?,
                },
                seeding: row.try_get(6).map_err(|_| config())?,
            })
        })
        .collect::<Result<Vec<_>, WriteError>>()
        .map_err(claim_err)?;
    Ok(classify_egress(&req.stream, stored))
}

fn render_truncate(schema: &PgSchema, table: &ObjectName) -> String {
    format!(
        "TRUNCATE TABLE {}.{}",
        quote_ident(schema.as_str()),
        quote_ident(table.as_str())
    )
}

fn seed_err(err: WriteError) -> SeedError {
    SeedError::Commit(err.into())
}

/// Starts a seed in one transaction under the `stair_meta` lock and returns the incarnation the
/// caller fences with. `table` is quoted by the renderer; the caller has checked the names.
pub(super) async fn start_seed(
    session: &mut PgSession,
    seed: &SeedStart<'_>,
) -> Result<i64, SeedError> {
    let at = match seed {
        SeedStart::First { at, .. } | SeedStart::Again { at, .. } => at,
    };
    if at.parts.is_empty() {
        return Err(seed_err(WriteError::refused("empty_seed_progress")));
    }
    session.begin().await.map_err(seed_err)?;
    let started = seed_locked(session, seed, at).await;
    end_txn(session, started, |_| {
        seed_err(WriteError::transient("commit"))
    })
    .await
}

async fn seed_locked(
    session: &mut PgSession,
    seed: &SeedStart<'_>,
    at: &Progress,
) -> Result<i64, SeedError> {
    lock_meta(session).await.map_err(seed_err)?;
    match seed {
        SeedStart::First { table, .. } => {
            // Row first: a racing claim's row makes this `Fenced`, never `Foreign`.
            let inserted = write_seed_rows(session, at, SEED_FIRST_INSERT, true)
                .await
                .map_err(seed_err)?;
            if inserted != at.parts.len() as u64 {
                return Err(SeedError::Commit(CommitError::Fenced));
            }
            if relation_exists(session, table.table).await? {
                return Err(SeedError::Foreign);
            }
            create_seed_table(session, table).await?;
            Ok(1)
        }
        SeedStart::Again { table, .. } => {
            let stored = session
                .client()
                .map_err(seed_err)?
                .query_one(SEED_FENCE, &[&at.writer])
                .await
                .map_err(from_driver)
                .map_err(seed_err)?
                .try_get::<_, i64>(0)
                .map_err(|_| seed_err(config()))?;
            let claimed = at
                .parts
                .iter()
                .map(|part| part.incarnation)
                .max()
                .unwrap_or(0);
            if stored != claimed {
                return Err(SeedError::Commit(CommitError::Fenced));
            }
            write_seed_rows(session, at, SEED_AGAIN_UPSERT, false)
                .await
                .map_err(seed_err)?;
            session
                .client()
                .map_err(seed_err)?
                .execute(SEED_FORGET_OTHER_STREAMS, &[&at.writer, &at.stream])
                .await
                .map_err(from_driver)
                .map_err(seed_err)?;
            let truncate = render_truncate(session.schema(), table);
            session.execute(&truncate).await.map_err(seed_err)?;
            Ok(claimed)
        }
    }
}

/// Writes `W` for every partition. `first` binds incarnation 1; otherwise the claimed one.
async fn write_seed_rows(
    session: &mut PgSession,
    at: &Progress,
    sql: &str,
    first: bool,
) -> Result<u64, WriteError> {
    let client = session.client_mut()?;
    let stmt = client.prepare(sql).await.map_err(from_driver)?;
    let mut written = 0;
    for part in &at.parts {
        let incarnation = if first { 1 } else { part.incarnation };
        let params: [&(dyn ToSql + Sync); 7] = [
            &at.writer,
            &at.stream,
            &part.partition,
            &part.next.frame,
            &part.next.instance,
            &part.next.ordinal,
            &incarnation,
        ];
        written += client.execute(&stmt, &params).await.map_err(from_driver)?;
    }
    Ok(written)
}

/// The integration layer class: inserts the first row of a writer at `at` (incarnation 1, not seeding) in one
/// transaction under the `stair_meta` lock. A row that exists makes it `Fenced`: the caller
/// claims again instead (P12.36 D-EG11).
pub(super) async fn start_at(session: &mut PgSession, at: &Progress) -> Result<i64, CommitError> {
    if at.parts.is_empty() {
        return Err(WriteError::refused("empty_seed_progress").into());
    }
    session.begin().await?;
    let started = start_at_locked(session, at).await;
    end_txn(session, started, |_| WriteError::transient("commit").into()).await
}

async fn start_at_locked(session: &mut PgSession, at: &Progress) -> Result<i64, CommitError> {
    lock_meta(session).await?;
    let inserted = write_seed_rows(session, at, START_AT_INSERT, true).await?;
    if inserted != at.parts.len() as u64 {
        return Err(CommitError::Fenced);
    }
    Ok(1)
}

/// The integration layer class: moves a writer to `at.stream` in one transaction under the `stair_meta` lock,
/// fenced by the claimed incarnation. Upserts `at` (not seeding) and touches no destination
/// table. The old streams' rows stay, as P12.36 D-EG1 keeps them: the egress role holds no
/// `DELETE` on `writer_progress`, and a claim reads the current stream's rows only (P14.5 PD1).
pub(super) async fn restart_at(session: &mut PgSession, at: &Progress) -> Result<i64, CommitError> {
    if at.parts.is_empty() {
        return Err(WriteError::refused("empty_seed_progress").into());
    }
    session.begin().await?;
    let restarted = restart_at_locked(session, at).await;
    end_txn(session, restarted, |_| {
        WriteError::transient("commit").into()
    })
    .await
}

async fn restart_at_locked(session: &mut PgSession, at: &Progress) -> Result<i64, CommitError> {
    lock_meta(session).await?;
    let stored = session
        .client()?
        .query_one(SEED_FENCE, &[&at.writer])
        .await
        .map_err(from_driver)?
        .try_get::<_, i64>(0)
        .map_err(|_| config())?;
    let claimed = at
        .parts
        .iter()
        .map(|part| part.incarnation)
        .max()
        .unwrap_or(0);
    if stored != claimed {
        return Err(CommitError::Fenced);
    }
    write_seed_rows(session, at, RESTART_AT_UPSERT, false).await?;
    Ok(claimed)
}

async fn relation_exists(session: &mut PgSession, table: &ObjectName) -> Result<bool, SeedError> {
    let schema = session.schema().as_str().to_owned();
    let rows = session
        .client()
        .map_err(seed_err)?
        .query(RELATION_EXISTS, &[&schema, &table.as_str()])
        .await
        .map_err(from_driver)
        .map_err(seed_err)?;
    Ok(!rows.is_empty())
}

async fn create_seed_table(
    session: &mut PgSession,
    table: &EgressTable<'_>,
) -> Result<(), SeedError> {
    let create = render_create_table(session.schema(), table.table, table.columns, table.key);
    session.execute(&create).await.map(drop).map_err(seed_err)
}

/// The fenced progress update of an egress commit. `seed_done` clears `seeding`.
pub(super) async fn update_egress_progress(
    session: &mut PgSession,
    progress: &Progress,
    seed_done: bool,
) -> Result<(), UpdateError> {
    let client = session.client_mut().map_err(UpdateError::Driver)?;
    let stmt = client
        .prepare(EGRESS_PROGRESS_UPDATE)
        .await
        .map_err(from_driver)
        .map_err(UpdateError::Driver)?;
    for part in &progress.parts {
        let params: [&(dyn ToSql + Sync); 8] = [
            &progress.writer,
            &progress.stream,
            &part.partition,
            &part.next.frame,
            &part.next.instance,
            &part.next.ordinal,
            &part.incarnation,
            &seed_done,
        ];
        let updated = client
            .execute(&stmt, &params)
            .await
            .map_err(from_driver)
            .map_err(UpdateError::Driver)?;
        if updated != 1 {
            return Err(UpdateError::Fenced);
        }
    }
    Ok(())
}

pub(super) fn claim_err(err: WriteError) -> ClaimError {
    match err.retry_hint() {
        RetryHint::Retryable => ClaimError::Transient(err),
        RetryHint::Permanent => ClaimError::Permanent(err),
    }
}

#[cfg(test)]
mod detector_tests {
    use super::*;

    #[test]
    fn only_a_detector_writer_may_claim_detector() {
        assert!(require_detector("stair_acme_writer.detector").is_ok());
        for other in ["stair_acme_writer", "detector", "x.detector.y", ""] {
            let err = require_detector(other).expect_err(other);
            assert_eq!(err.retry_hint(), RetryHint::Permanent, "{other}");
        }
    }

    #[test]
    fn the_delete_filters_on_the_writer_id_and_keeps_named_streams() {
        assert!(FORGET.contains("writer = $1"));
        assert!(FORGET.contains("NOT (stream = ANY($2))"));
    }
}

#[cfg(test)]
mod egress_tests {
    use super::*;

    fn row(stream: &str, partition: i32, incarnation: i64, seeding: bool) -> EgressRow {
        EgressRow {
            stream: stream.to_owned(),
            partition: PartitionState {
                partition,
                position: None,
                incarnation,
            },
            seeding,
        }
    }

    #[test]
    fn no_rows_is_a_fresh_claim() {
        assert_eq!(classify_egress("a", Vec::new()), EgressClaim::Fresh);
    }

    #[test]
    fn rows_of_the_claimed_stream_are_seeding_or_done() {
        let rows = |seeding| vec![row("a", 1, 2, false), row("a", 0, 2, seeding)];
        let EgressClaim::Seeding(state) = classify_egress("a", rows(true)) else {
            panic!("a seeding row is a Seeding claim");
        };
        assert_eq!(
            state.parts.iter().map(|p| p.partition).collect::<Vec<_>>(),
            [0, 1]
        );
        assert!(matches!(
            classify_egress("a", rows(false)),
            EgressClaim::Done(_)
        ));
    }

    #[test]
    fn rows_only_under_another_stream_keep_the_highest_incarnation_per_partition() {
        let rows = vec![
            row("a", 0, 3, false),
            row("b", 0, 5, true),
            row("a", 1, 2, false),
        ];
        let EgressClaim::OtherStream(state) = classify_egress("c", rows) else {
            panic!("no row under the claimed stream is OtherStream");
        };
        let held: Vec<_> = state
            .parts
            .iter()
            .map(|p| (p.partition, p.incarnation))
            .collect();
        assert_eq!(held, [(0, 5), (1, 2)]);
    }

    #[test]
    fn truncate_names_schema_and_table() {
        let sql = render_truncate(&PgSchema::new("s").unwrap(), &ObjectName::new("t"));
        assert_eq!(sql, "TRUNCATE TABLE \"s\".\"t\"");
    }
}
