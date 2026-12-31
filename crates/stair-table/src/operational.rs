// SPDX-License-Identifier: Apache-2.0
//! One Postgres transaction per Operational write (D-CT18, D-CT36).
//!
//! The transaction runs at READ COMMITTED. A deadlock is the only error that
//! reruns the request; the SQLSTATE map below is the whole error contract.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};

use stair_bridge::table_sql::{
    Isolation, OnConflict, Returning, Statement, Target, TypedColumn, Where, render_claim_request,
    render_delete_where, render_insert_rows, render_read_request, render_store_result,
    render_update,
};
use stair_bridge::{ColumnName as SqlName, ObjectName, PgSchema, PgSession, WriteError};
use stair_rt::catch_unwind_async;

use crate::error::{RecordFault, TableError, excluded};
use crate::gate::Privilege;
use crate::idem::{
    CanonicalRequest, IdempotencyKey, REQUEST_HASH_VERSION, RequestHash, ResultShape, WriteKind,
    request_hash,
};
use crate::instant::canonical;
use crate::model::{
    OnDuplicate, PgRelation, Principal, ResolvedTable, Row, Scalar, TableShape, WriteOp,
    WriteRequest,
};
use crate::orgdb::{OrgDatabases, OrgSession};
use crate::query::{Bounds, Query, bind, conjunction};
use crate::schema::check_rows;

/// What the statement returned: affected rows, the rows inserted by a merge,
/// and the JSON body when the request asked for a representation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationalReply {
    pub rows: u64,
    pub inserted: Option<u64>,
    pub body: Option<String>,
    /// The reply was stored by an earlier request with this `Idempotency-Key`: no work was done.
    pub replayed: bool,
}

#[cfg(feature = "panic-hook")]
pub mod panic_hook {
    use std::sync::atomic::{AtomicU8, Ordering};

    #[derive(Clone, Copy)]
    pub enum Point {
        BeforeCommit = 1,
        AfterCommit = 2,
    }

    static ARMED: AtomicU8 = AtomicU8::new(0);

    /// The next request panics once at `point`.
    pub fn arm(point: Point) {
        ARMED.store(point as u8, Ordering::SeqCst);
    }

    pub(crate) fn fire(point: Point) {
        let armed = ARMED.compare_exchange(point as u8, 0, Ordering::SeqCst, Ordering::SeqCst);
        assert!(armed.is_err(), "injected panic");
    }
}

pub(crate) enum TxnFault {
    Deadlock,
    Refused(TableError),
}

/// Runs `attempt` again after a deadlock, up to `Bounds.retry_count` times,
/// then answers `TxnConflict`. Any other fault ends the request at once.
pub(crate) async fn run_with_deadlock_rerun<T, F, Fut>(
    bounds: &Bounds,
    mut attempt: F,
) -> Result<T, TableError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, TxnFault>>,
{
    for _ in 0..=bounds.retry_count {
        match attempt().await {
            Ok(value) => return Ok(value),
            Err(TxnFault::Refused(error)) => return Err(error),
            Err(TxnFault::Deadlock) => {}
        }
    }
    Err(TableError::TxnConflict)
}

pub async fn write_operational(
    orgs: &OrgDatabases,
    bounds: &Bounds,
    table: &ResolvedTable,
    request: &WriteRequest,
) -> Result<OperationalReply, TableError> {
    let TableShape::Operational { relation, .. } = &table.shape else {
        return Err(excluded());
    };
    if table.read_only {
        return Err(TableError::Retired);
    }
    let plan = plan(table, relation, request, bounds)?;
    let key = request.idempotency_key.as_ref();
    let commit_sent = AtomicBool::new(false);
    let work = run_with_deadlock_rerun(bounds, || {
        attempt(orgs, bounds, table, &plan, key, &commit_sent)
    });
    match catch_unwind_async(tokio::time::timeout(bounds.request_timeout, work)).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) | Err(_) => Err(lost(commit_sent.load(Ordering::SeqCst), bounds)),
    }
}

struct Plan {
    statement: Statement,
    insert_rows: Option<u64>,
    has_body: bool,
    is_merge: bool,
    hash: RequestHash,
    principal: Principal,
}

enum Applied {
    Fresh(OperationalReply),
    Replayed(OperationalReply),
}

async fn attempt(
    orgs: &OrgDatabases,
    bounds: &Bounds,
    table: &ResolvedTable,
    plan: &Plan,
    key: Option<&IdempotencyKey>,
    commit_sent: &AtomicBool,
) -> Result<OperationalReply, TxnFault> {
    let mut lease = orgs
        .session(table, &plan.principal, bounds)
        .await
        .map_err(TxnFault::Refused)?;
    if let Err(fault) = begin_write(&mut lease, table, &plan.principal, bounds).await {
        roll_back(lease).await;
        return Err(fault);
    }
    match apply(lease.db(), plan, key, bounds).await {
        Ok(Applied::Fresh(reply)) => {
            #[cfg(feature = "panic-hook")]
            panic_hook::fire(panic_hook::Point::BeforeCommit);
            commit_sent.store(true, Ordering::SeqCst);
            match lease.db().commit().await {
                Ok(_) => {
                    #[cfg(feature = "panic-hook")]
                    panic_hook::fire(panic_hook::Point::AfterCommit);
                    lease.release();
                    Ok(reply)
                }
                Err(error) => Err(classify(error.sqlstate(), true, bounds)),
            }
        }
        Ok(Applied::Replayed(reply)) => {
            roll_back(lease).await;
            Ok(reply)
        }
        Err(fault) => {
            roll_back(lease).await;
            Err(fault)
        }
    }
}

/// `BEGIN`, the gate, and the write lock of a synced table (P12.48 E4). The gate comes first,
/// so a caller with no right takes no waiting place.
async fn begin_write(
    lease: &mut OrgSession,
    table: &ResolvedTable,
    principal: &Principal,
    bounds: &Bounds,
) -> Result<(), TxnFault> {
    let locked = match &table.shape {
        TableShape::Operational {
            relation,
            synced: true,
            ..
        } => std::slice::from_ref(relation),
        _ => &[],
    };
    let failed = |error: WriteError| classify(error.sqlstate(), false, bounds);
    let mut place = None;
    loop {
        lease
            .db()
            .begin_with(Isolation::ReadCommitted, bounds.statement_timeout_ms)
            .await
            .map_err(failed)?;
        lease
            .gate(table, principal, Privilege::Write)
            .await
            .map_err(TxnFault::Refused)?;
        if lease
            .lock_for_write(locked, &mut place)
            .await
            .map_err(failed)?
        {
            return Ok(());
        }
    }
}

/// A session whose ROLLBACK fails is dropped, which closes it.
pub(crate) async fn roll_back(mut lease: OrgSession) {
    if lease.db().rollback().await.is_ok() {
        lease.release();
    }
}

async fn apply(
    db: &mut PgSession,
    plan: &Plan,
    key: Option<&IdempotencyKey>,
    bounds: &Bounds,
) -> Result<Applied, TxnFault> {
    if let Some(key) = key {
        let claim = render_claim_request(
            &plan.principal.principal,
            "",
            key.as_str(),
            &plan.hash.to_hex(),
        );
        let claimed = db
            .execute_statement(&claim)
            .await
            .map_err(|error| classify(error.sqlstate(), false, bounds))?;
        if claimed == 0 {
            return replay(db, key, &plan.principal, &plan.hash, bounds)
                .await
                .map(Applied::Replayed);
        }
    }
    let cells = db
        .query_row_text(&plan.statement)
        .await
        .map_err(|error| classify(error.sqlstate(), false, bounds))?;
    let reply = read_reply(&cells, plan.has_body, plan.is_merge)
        .ok_or_else(|| TxnFault::Refused(lost(false, bounds)))?;
    if plan.insert_rows.is_some_and(|sent| reply.rows < sent) {
        return Err(TxnFault::Refused(TableError::KeyExists));
    }
    if let Some(key) = key {
        let store = render_store_result(
            &plan.principal.principal,
            "",
            key.as_str(),
            reply.rows,
            reply.inserted,
            reply.body.as_deref(),
        );
        db.execute_statement(&store)
            .await
            .map_err(|error| classify(error.sqlstate(), false, bounds))?;
    }
    Ok(Applied::Fresh(reply))
}

/// The key is already stored: same request answers with the stored result,
/// a different request is a client error.
pub(crate) async fn replay(
    db: &mut PgSession,
    key: &IdempotencyKey,
    principal: &Principal,
    hash: &RequestHash,
    bounds: &Bounds,
) -> Result<OperationalReply, TxnFault> {
    let cells = db
        .query_row_text(&render_read_request(&principal.principal, "", key.as_str()))
        .await
        .map_err(|error| classify(error.sqlstate(), false, bounds))?;
    if cells.first().and_then(Option::as_deref) != Some(hash.to_hex().as_str()) {
        return Err(TxnFault::Refused(TableError::IdempotencyKeyReused));
    }
    let rows = number(cells.get(1));
    let inserted = number(cells.get(2));
    match rows {
        Some(rows) => Ok(OperationalReply {
            rows,
            inserted,
            body: cells.get(3).cloned().flatten(),
            replayed: true,
        }),
        None => Err(TxnFault::Refused(lost(false, bounds))),
    }
}

fn read_reply(
    cells: &[Option<String>],
    has_body: bool,
    is_merge: bool,
) -> Option<OperationalReply> {
    let rows = number(cells.get(1))?;
    let mut next = 2;
    let mut body = None;
    if has_body {
        body = Some(cells.get(next)?.clone()?);
        next += 1;
    }
    let inserted = if is_merge {
        Some(number(cells.get(next))?)
    } else {
        None
    };
    Some(OperationalReply {
        rows,
        inserted,
        body,
        replayed: false,
    })
}

pub(crate) fn number(cell: Option<&Option<String>>) -> Option<u64> {
    cell?.as_deref()?.parse().ok()
}

pub(crate) fn classify(sqlstate: &str, commit_sent: bool, bounds: &Bounds) -> TxnFault {
    if sqlstate == "40P01" && !commit_sent {
        return TxnFault::Deadlock;
    }
    TxnFault::Refused(refusal(sqlstate, commit_sent, bounds))
}

/// REST § 6.3. Declared tables the database no longer matches are an
/// operator problem, so those arms also raise an error event.
fn refusal(sqlstate: &str, commit_sent: bool, bounds: &Bounds) -> TableError {
    let record = |reason| TableError::InvalidRecord { row: None, reason };
    match sqlstate {
        "23505" | "23503" => TableError::Conflict,
        "21000" => record(RecordFault::BodyShape),
        "23502" | "23514" | "22001" | "22P02" | "22003" | "22007" | "22008" => {
            record(RecordFault::BadType)
        }
        "42501" => TableError::Unauthorized,
        "25006" => TableError::ReadOnlyViolation,
        "42883" => TableError::FunctionNotFound,
        "42P10" => {
            tracing::error!(sqlstate, "declared key has no unique index");
            excluded()
        }
        "42P01" | "42703" => {
            tracing::error!(sqlstate, "declared relation does not match the database");
            TableError::NotFound
        }
        _ => lost(commit_sent, bounds),
    }
}

/// The request may or may not have taken effect: before COMMIT was sent it
/// did not, after it was sent nobody knows.
pub(crate) fn lost(commit_sent: bool, bounds: &Bounds) -> TableError {
    if commit_sent {
        TableError::OutcomeUnknown
    } else {
        bounds.unavailable()
    }
}

fn plan(
    table: &ResolvedTable,
    relation: &PgRelation,
    request: &WriteRequest,
    bounds: &Bounds,
) -> Result<Plan, TableError> {
    let schema = PgSchema::new(&relation.schema).map_err(|_| {
        tracing::error!("declared schema is not a plain identifier");
        TableError::NotFound
    })?;
    let object = ObjectName::new(relation.table.clone());
    let target = Target {
        schema: &schema,
        table: &object,
    };
    let mut query = Query {
        select: request.returning.clone(),
        ..Query::empty()
    };
    match &request.op {
        WriteOp::Insert { on_conflict, .. } => query.on_conflict.clone_from(on_conflict),
        WriteOp::Update { filter, .. } | WriteOp::Delete { filter } => {
            query.filter = filter.exprs().to_vec();
        }
    }
    let bound = bind(&query, table, bounds)?;
    let returning = match request.returning {
        Some(_) => Returning::Rows {
            projection: &bound.projection,
        },
        None => Returning::Nothing,
    };
    let shape = ResultShape {
        returning: request.returning.as_ref().map(|_| {
            bound
                .projection
                .columns()
                .iter()
                .map(|(column, key)| (key.as_str().to_owned(), column.as_str().to_owned()))
                .collect()
        }),
        on_duplicate: OnDuplicate::Fail,
        conflict_target: Vec::new(),
        count: request.count,
        single_object: request.expect_one,
    };
    let has_body = request.returning.is_some();
    match &request.op {
        WriteOp::Insert {
            rows,
            on_duplicate,
            on_conflict,
        } => {
            let merge = matches!(on_duplicate, OnDuplicate::Merge);
            check_rows(rows, table, merge)?;
            let (columns, cells) = insert_cells(table, rows)?;
            let key: Vec<SqlName> = table
                .key
                .iter()
                .map(|name| SqlName::new(name.as_str()))
                .collect();
            // A keyless table takes a plain INSERT; a conflict rule has no key to name (D-RW29).
            if key.is_empty() && (merge || on_conflict.is_some()) {
                return Err(excluded());
            }
            let on_conflict = match (key.is_empty(), merge) {
                (true, _) => OnConflict::Plain,
                (false, true) => OnConflict::Update { key: &key },
                (false, false) => OnConflict::Fail { key: &key },
            };
            let shape = ResultShape {
                on_duplicate: *on_duplicate,
                conflict_target: if merge { sorted_key(table) } else { Vec::new() },
                ..shape
            };
            Ok(Plan {
                statement: render_insert_rows(target, &columns, &cells, on_conflict, returning),
                // Only `Fail` compares the inserted count with the rows sent; `Ignore` keeps the
                // first row and reports how many went in (A-OR5).
                insert_rows: matches!(on_duplicate, OnDuplicate::Fail).then_some(rows.len() as u64),
                has_body,
                is_merge: merge,
                hash: request_hash(&CanonicalRequest {
                    version: REQUEST_HASH_VERSION,
                    operation: WriteKind::Insert,
                    physical: relation,
                    shape: &shape,
                    filter: &[],
                    rows,
                }),
                principal: request.principal.clone(),
            })
        }
        WriteOp::Update { filter, set } => {
            check_rows(std::slice::from_ref(set), table, false)?;
            // PostgREST answers `{}` as an update of nothing; `WHERE FALSE` matches no row.
            let (cells, predicate) = if set.cells().is_empty() {
                let first = table.columns.first().ok_or_else(body_shape)?;
                (
                    vec![(typed(table, first.name.as_str())?, None)],
                    Where::Any(Vec::new()),
                )
            } else {
                let cells = set
                    .cells()
                    .iter()
                    .map(|(name, value)| {
                        let column = typed(table, name)?;
                        let text = cell_text(&column, value, None)?;
                        Ok((column, text))
                    })
                    .collect::<Result<Vec<_>, TableError>>()?;
                (cells, conjunction(bound.filter))
            };
            Ok(Plan {
                statement: render_update(target, &cells, &predicate, returning),
                insert_rows: None,
                has_body,
                is_merge: false,
                hash: request_hash(&CanonicalRequest {
                    version: REQUEST_HASH_VERSION,
                    operation: WriteKind::Update,
                    physical: relation,
                    shape: &shape,
                    filter: filter.exprs(),
                    rows: std::slice::from_ref(set),
                }),
                principal: request.principal.clone(),
            })
        }
        WriteOp::Delete { filter } => Ok(Plan {
            statement: render_delete_where(target, &conjunction(bound.filter), returning),
            insert_rows: None,
            has_body,
            is_merge: false,
            hash: request_hash(&CanonicalRequest {
                version: REQUEST_HASH_VERSION,
                operation: WriteKind::Delete,
                physical: relation,
                shape: &shape,
                filter: filter.exprs(),
                rows: &[],
            }),
            principal: request.principal.clone(),
        }),
    }
}

type InsertCells = (Vec<TypedColumn>, Vec<Vec<Option<String>>>);

/// Column order of the first row; every other row must carry the same columns.
fn insert_cells(table: &ResolvedTable, rows: &[Row]) -> Result<InsertCells, TableError> {
    let first = rows.first().ok_or_else(body_shape)?;
    let columns = first
        .cells()
        .iter()
        .map(|(name, _)| typed(table, name))
        .collect::<Result<Vec<_>, _>>()?;
    let mut values = Vec::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        let line = first
            .cells()
            .iter()
            .map(|(name, _)| {
                row.cells()
                    .iter()
                    .find(|(cell, _)| cell == name)
                    .map(|(_, value)| value)
            })
            .collect::<Option<Vec<_>>>();
        match line {
            Some(line) if row.cells().len() == columns.len() => values.push(
                columns
                    .iter()
                    .zip(line)
                    .map(|(column, value)| cell_text(column, value, Some(index)))
                    .collect::<Result<_, _>>()?,
            ),
            _ => {
                return Err(TableError::InvalidRecord {
                    row: Some(index),
                    reason: RecordFault::BodyShape,
                });
            }
        }
    }
    Ok((columns, values))
}

fn typed(table: &ResolvedTable, name: &str) -> Result<TypedColumn, TableError> {
    table
        .columns
        .iter()
        .find(|decl| decl.name.as_str() == name)
        .and_then(|decl| {
            crate::query::logical_of(&decl.data_type).map(|ty| TypedColumn {
                name: SqlName::new(name),
                ty,
            })
        })
        .ok_or_else(body_shape)
}

/// A cell's text for the Postgres cast; a timestamp goes in its canonical UTC text, so the
/// server `TimeZone` changes nothing (timestamp input D-TS1, D-TS3).
fn cell_text(
    column: &TypedColumn,
    value: &Scalar,
    row: Option<usize>,
) -> Result<Option<String>, TableError> {
    let Some(raw) = text(value) else {
        return Ok(None);
    };
    match canonical(column.ty, &raw) {
        None => Ok(Some(raw)),
        Some(Ok(text)) => Ok(Some(text)),
        Some(Err(_)) => Err(TableError::InvalidRecord {
            row,
            reason: RecordFault::BadTimestamp {
                column: column.name.as_str().to_owned(),
            },
        }),
    }
}

fn text(value: &Scalar) -> Option<String> {
    match value {
        Scalar::Null => None,
        Scalar::Bool(flag) => Some(flag.to_string()),
        Scalar::Number(text) | Scalar::Text(text) => Some(text.clone()),
    }
}

fn sorted_key(table: &ResolvedTable) -> Vec<String> {
    let mut key: Vec<String> = table
        .key
        .iter()
        .map(|name| name.as_str().to_owned())
        .collect();
    key.sort();
    key
}

fn body_shape() -> TableError {
    TableError::InvalidRecord {
        row: None,
        reason: RecordFault::BodyShape,
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use stair_codec::WriteMode;

    use super::*;
    use crate::model::{ColumnDecl, ColumnName, OrgId, PhysicalTableId, SecretRef, TableName};
    use crate::query::{CmpKind, Expr, NonEmptyFilter, Op};

    fn column(name: &str, data_type: &str) -> ColumnDecl {
        ColumnDecl {
            name: ColumnName::new(name),
            data_type: data_type.into(),
            nullable: true,
            column_id: 0,
        }
    }

    fn table() -> ResolvedTable {
        ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new("orders"),
            physical: PhysicalTableId::new("p"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 1,
            columns: vec![
                column("id", "bigint"),
                column("qty", "bigint"),
                column("note", "varchar"),
            ],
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
            org_db_secret_ref: SecretRef::new("ORG_DB"),
            kafka_secret_ref: None,
        }
    }

    fn request(op: WriteOp) -> WriteRequest {
        let org = OrgId::new("acme");
        WriteRequest {
            org: org.clone(),
            principal: Principal::org(&org),
            table: TableName::new("orders"),
            op,
            returning: None,
            count: false,
            expect_one: false,
            idempotency_key: None,
            token: None,
            schema_revision: None,
        }
    }

    fn row(id: &str, qty: &str) -> Row {
        Row::new(vec![
            ("id".into(), Scalar::Number(id.into())),
            ("qty".into(), Scalar::Number(qty.into())),
        ])
    }

    fn eq(column: &str, value: &str) -> Expr {
        Expr::Leaf {
            column: column.into(),
            negated: false,
            op: Op::Cmp(CmpKind::Eq, value.into()),
        }
    }

    fn filter(exprs: Vec<Expr>) -> NonEmptyFilter {
        NonEmptyFilter::new(exprs).expect("non-empty")
    }

    fn insert(rows: Vec<Row>, on_duplicate: OnDuplicate) -> WriteOp {
        WriteOp::Insert {
            rows,
            on_duplicate,
            on_conflict: None,
        }
    }

    fn plan_of(request: &WriteRequest) -> Result<Plan, TableError> {
        let table = table();
        let TableShape::Operational { relation, .. } = &table.shape else {
            unreachable!("operational table");
        };
        plan(&table, relation, request, &Bounds::default())
    }

    #[tokio::test]
    async fn an_open_barrier_takes_a_write() {
        let mut behind = table();
        behind.barrier_open = true;
        let orgs = OrgDatabases::new(stair_bridge::SecretSource::from_env(), crate::AuthMode::Off);

        let err = write_operational(
            &orgs,
            &Bounds::default(),
            &behind,
            &request(insert(vec![row("1", "2")], OnDuplicate::Fail)),
        )
        .await
        .err();

        // No org database here: the write passed every check and stopped at the session.
        assert!(
            matches!(err, Some(TableError::Unavailable { .. })),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn a_retired_table_refuses_a_write_before_any_session() {
        let mut retired = table();
        retired.read_only = true;
        let orgs = OrgDatabases::new(stair_bridge::SecretSource::from_env(), crate::AuthMode::Off);

        let err = write_operational(
            &orgs,
            &Bounds::default(),
            &retired,
            &request(insert(vec![row("1", "2")], OnDuplicate::Fail)),
        )
        .await
        .err();

        assert_eq!(err, Some(TableError::Retired));
    }

    #[test]
    fn executor_keeps_the_given_principal() {
        let mut request = request(insert(vec![row("1", "2")], OnDuplicate::Fail));
        assert_eq!(request.principal.principal.as_str(), "org:acme");
        assert_eq!(
            plan_of(&request).expect("plan").principal,
            Principal::org(&request.org)
        );

        request.principal = Principal {
            principal: "org:other".into(),
            via: None,
            key: None,
            superadmin: false,
            token_role: None,
        };
        let plan = plan_of(&request).expect("plan");
        assert_eq!(plan.principal, request.principal);
        assert_ne!(plan.principal, Principal::org(&request.org));
    }

    fn sql_of(request: &WriteRequest) -> String {
        plan_of(request).expect("plan").statement.sql().to_owned()
    }

    #[test]
    fn plain_insert_is_do_nothing_and_counts_rows_sent() {
        let request = request(insert(
            vec![row("1", "2"), row("3", "4")],
            OnDuplicate::Fail,
        ));
        let plan = plan_of(&request).expect("plan");
        assert!(plan.statement.sql().contains("DO NOTHING"));
        assert_eq!(plan.insert_rows, Some(2));
        assert!(!plan.is_merge);
    }

    fn keyless_plan(op: WriteOp) -> Result<Plan, TableError> {
        let mut table = table();
        table.key.clear();
        let TableShape::Operational { relation, .. } = &table.shape else {
            unreachable!("operational table");
        };
        plan(&table, relation, &request(op), &Bounds::default())
    }

    #[test]
    fn keyless_plain_insert_has_no_conflict_clause_and_counts_rows_sent() {
        let rows = vec![row("1", "2"), row("1", "2")];
        let plan = keyless_plan(insert(rows, OnDuplicate::Fail)).expect("plan");
        assert!(!plan.statement.sql().contains("ON CONFLICT"));
        assert_eq!(plan.insert_rows, Some(2));
    }

    #[test]
    fn keyless_merge_and_on_conflict_stay_refused() {
        let merge = keyless_plan(insert(vec![row("1", "2")], OnDuplicate::Merge));
        let on_conflict = keyless_plan(WriteOp::Insert {
            rows: vec![row("1", "2")],
            on_duplicate: OnDuplicate::Fail,
            on_conflict: Some(vec!["id".into()]),
        });
        assert_eq!(merge.err(), Some(excluded()));
        assert_eq!(on_conflict.err(), Some(excluded()));
    }

    #[test]
    fn keyless_update_and_delete_with_a_filter_plan() {
        let delete = WriteOp::Delete {
            filter: filter(vec![eq("id", "1")]),
        };
        assert!(keyless_plan(delete).is_ok());
    }

    #[test]
    fn merge_insert_updates_on_the_declared_key() {
        let request = request(insert(vec![row("1", "2")], OnDuplicate::Merge));
        let plan = plan_of(&request).expect("plan");
        assert!(plan.statement.sql().contains("DO UPDATE"));
        assert_eq!(plan.insert_rows, None);
        assert!(plan.is_merge);
    }

    #[test]
    fn merge_needs_the_key_in_every_row() {
        let missing_key = Row::new(vec![("qty".into(), Scalar::Number("2".into()))]);
        let request = request(insert(vec![missing_key], OnDuplicate::Merge));
        assert!(matches!(
            plan_of(&request),
            Err(TableError::InvalidRecord {
                reason: RecordFault::BodyShape,
                ..
            })
        ));
    }

    #[test]
    fn rows_with_different_columns_are_refused_with_their_index() {
        let short = Row::new(vec![("id".into(), Scalar::Number("2".into()))]);
        let request = request(insert(vec![row("1", "2"), short], OnDuplicate::Fail));
        assert!(matches!(
            plan_of(&request),
            Err(TableError::InvalidRecord {
                row: Some(1),
                reason: RecordFault::BodyShape
            })
        ));
    }

    #[test]
    fn ignore_duplicates_skips_existing_keys_without_a_key_exists_check() {
        let rows = vec![row("1", "2"), row("3", "4")];
        let ignored = plan_of(&request(insert(rows.clone(), OnDuplicate::Ignore))).expect("plan");
        let failing = plan_of(&request(insert(rows, OnDuplicate::Fail))).expect("plan");

        assert!(ignored.statement.sql().contains("DO NOTHING"));
        assert_eq!(ignored.statement.sql(), failing.statement.sql());
        assert_eq!(ignored.insert_rows, None);
        assert!(!ignored.is_merge);
        assert_eq!(failing.insert_rows, Some(2));
        assert_ne!(ignored.hash, failing.hash);
    }

    fn timed_table() -> ResolvedTable {
        let mut timed = table();
        timed.columns.push(column("at", "timestamptz"));
        timed.columns.push(column("local", "timestamp"));
        timed
    }

    fn text_params(plan: &Plan) -> Vec<Option<String>> {
        plan.statement
            .params()
            .iter()
            .filter_map(|param| match param {
                stair_bridge::table_sql::Param::Text(text) => Some(text.clone()),
                _ => None,
            })
            .collect()
    }

    /// Timestamp input D-TS1, D-TS3: ISO and integer microseconds reach Postgres as one UTC
    /// text, and a value in neither form names its row and column.
    #[test]
    fn timestamp_cells_reach_postgres_in_canonical_utc_text() {
        let table = timed_table();
        let TableShape::Operational { relation, .. } = &table.shape else {
            unreachable!("operational table");
        };
        let timed_row = |at: &str, local: &str| {
            Row::new(vec![
                ("id".into(), Scalar::Number("1".into())),
                ("at".into(), Scalar::Text(at.into())),
                ("local".into(), Scalar::Number(local.into())),
            ])
        };
        let sent = request(insert(
            vec![timed_row(
                "2026-12-21T18:29:50.123-03:00",
                "1797888590123000",
            )],
            OnDuplicate::Fail,
        ));
        let planned = plan(&table, relation, &sent, &Bounds::default()).expect("plan");
        let params = text_params(&planned);
        assert!(
            params.contains(&Some("2026-12-21T21:29:50.123000+00:00".to_owned())),
            "{params:?}"
        );
        assert!(
            params.contains(&Some("2026-12-21T21:29:50.123000".to_owned())),
            "{params:?}"
        );

        let bad = request(insert(
            vec![
                timed_row("2026-12-21T21:29:50Z", "1"),
                timed_row("now", "1"),
            ],
            OnDuplicate::Fail,
        ));
        assert_eq!(
            plan(&table, relation, &bad, &Bounds::default()).err(),
            Some(TableError::InvalidRecord {
                row: Some(1),
                reason: RecordFault::BadTimestamp {
                    column: "at".into()
                },
            })
        );

        let update = request(WriteOp::Update {
            filter: filter(vec![eq("at", "1797888590123000")]),
            set: Row::new(vec![("local".into(), Scalar::Text("today".into()))]),
        });
        assert_eq!(
            plan(&table, relation, &update, &Bounds::default()).err(),
            Some(TableError::InvalidRecord {
                row: None,
                reason: RecordFault::BadTimestamp {
                    column: "local".into()
                },
            })
        );
    }

    #[test]
    fn update_and_delete_bind_the_filter() {
        let op = WriteOp::Update {
            filter: filter(vec![eq("id", "1"), eq("qty", "2")]),
            set: Row::new(vec![("note".into(), Scalar::Text("x".into()))]),
        };
        let sql = sql_of(&request(op));
        assert!(sql.contains("UPDATE") && sql.contains(" AND "), "{sql}");

        let op = WriteOp::Delete {
            filter: filter(vec![eq("id", "1")]),
        };
        let sql = sql_of(&request(op));
        assert!(
            sql.contains("DELETE FROM") && !sql.contains(" AND "),
            "{sql}"
        );
    }

    #[test]
    fn an_unknown_filter_column_is_an_invalid_query() {
        let op = WriteOp::Delete {
            filter: filter(vec![eq("nope", "1")]),
        };
        assert!(matches!(
            plan_of(&request(op)),
            Err(TableError::InvalidQuery { .. })
        ));
    }

    #[test]
    fn the_filter_is_part_of_the_request_hash() {
        let hash = |value: &str| {
            let op = WriteOp::Delete {
                filter: filter(vec![eq("id", value)]),
            };
            plan_of(&request(op)).expect("plan").hash
        };
        assert_eq!(hash("1"), hash("1"));
        assert_ne!(hash("1"), hash("2"));
    }

    #[test]
    fn reply_cells_follow_the_statement_layout() {
        let cells = vec![
            None,
            Some("3".to_owned()),
            Some("[{\"id\":1}]".to_owned()),
            Some("2".to_owned()),
        ];
        assert_eq!(
            read_reply(&cells, true, true),
            Some(OperationalReply {
                rows: 3,
                inserted: Some(2),
                body: Some("[{\"id\":1}]".to_owned()),
                replayed: false,
            })
        );
        assert_eq!(read_reply(&cells[..2], true, true), None);
    }

    #[test]
    fn sqlstate_map_follows_the_rest_table() {
        let bounds = Bounds::default();
        let unavailable = TableError::Unavailable {
            retry_after: bounds.unavailable_retry_after,
        };
        let cases = [
            ("23505", false, TableError::Conflict),
            ("23503", false, TableError::Conflict),
            ("42501", false, TableError::Unauthorized),
            ("42P01", false, TableError::NotFound),
            ("42P10", false, excluded()),
            (
                "21000",
                false,
                TableError::InvalidRecord {
                    row: None,
                    reason: RecordFault::BodyShape,
                },
            ),
            (
                "22P02",
                false,
                TableError::InvalidRecord {
                    row: None,
                    reason: RecordFault::BadType,
                },
            ),
            ("40001", false, unavailable.clone()),
            ("57014", false, unavailable.clone()),
            ("08006", false, unavailable.clone()),
            ("", false, unavailable),
            ("40001", true, TableError::OutcomeUnknown),
            ("57014", true, TableError::OutcomeUnknown),
            ("", true, TableError::OutcomeUnknown),
            ("40P01", true, TableError::OutcomeUnknown),
        ];
        for (sqlstate, commit_sent, expected) in cases {
            match classify(sqlstate, commit_sent, &bounds) {
                TxnFault::Refused(error) => assert_eq!(error, expected, "{sqlstate}"),
                TxnFault::Deadlock => panic!("{sqlstate} must not rerun"),
            }
        }
    }

    #[test]
    fn only_a_deadlock_before_commit_reruns() {
        let bounds = Bounds::default();
        assert!(matches!(
            classify("40P01", false, &bounds),
            TxnFault::Deadlock
        ));
        for sqlstate in ["40001", "23505", "57014", ""] {
            assert!(matches!(
                classify(sqlstate, false, &bounds),
                TxnFault::Refused(_)
            ));
        }
    }

    async fn run_deadlocks(deadlocks: u32, bounds: &Bounds) -> (Result<u32, TableError>, u32) {
        let calls = Cell::new(0);
        let outcome = run_with_deadlock_rerun(bounds, || {
            calls.set(calls.get() + 1);
            let seen = calls.get();
            async move {
                if seen <= deadlocks {
                    Err(TxnFault::Deadlock)
                } else {
                    Ok(seen)
                }
            }
        })
        .await;
        (outcome, calls.get())
    }

    #[tokio::test]
    async fn a_deadlock_reruns_up_to_the_retry_count() {
        let bounds = Bounds::default();
        let retries = u32::from(bounds.retry_count);
        assert_eq!(run_deadlocks(0, &bounds).await, (Ok(1), 1));
        assert_eq!(
            run_deadlocks(retries, &bounds).await,
            (Ok(retries + 1), retries + 1)
        );
    }

    #[tokio::test]
    async fn exhausted_reruns_are_a_txn_conflict() {
        let bounds = Bounds::default();
        let attempts = u32::from(bounds.retry_count) + 1;
        let (outcome, calls) = run_deadlocks(attempts, &bounds).await;
        assert_eq!(outcome, Err(TableError::TxnConflict));
        assert_eq!(calls, attempts);
    }

    #[tokio::test]
    async fn another_fault_is_not_rerun() {
        let calls = Cell::new(0);
        let outcome: Result<(), _> = run_with_deadlock_rerun(&Bounds::default(), || {
            calls.set(calls.get() + 1);
            async { Err(TxnFault::Refused(TableError::Conflict)) }
        })
        .await;
        assert_eq!(outcome, Err(TableError::Conflict));
        assert_eq!(calls.get(), 1);
    }
}
