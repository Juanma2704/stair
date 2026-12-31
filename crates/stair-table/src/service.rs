// SPDX-License-Identifier: Apache-2.0
//! `TableService`: the one domain surface the binary calls (program § 2.8).
//!
//! Order: resolve, schema revision, capability, then the executor, which binds.
//! Lake writes take the codec route in `lake.rs`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::record_batch::RecordBatch;

use crate::directory::TableDirectory;
use crate::view_columns::{ColumnCache, EngineViewColumns, ViewColumns};
use stair_bridge::PgSession;
use stair_metrics::Timer;

use crate::authz::{Authz, HeldGate};
use crate::error::{Refusal, TableError};
use crate::front::{FrontQuery, FrontRefusal, FrontType, front_labels, front_query};
use crate::function::{Called, FunctionRequest};
use crate::gate::Privilege;
use crate::lake::{LakeRowOutcome, write_lake};
use crate::lake_read::{AnswerRoom, LakeEngine};
use crate::logs::ChangeLogs;
use crate::metrics::{self, Op};
use crate::model::{
    ColumnDecl, OnDuplicate, OrgId, OrgRole, Principal, ReadReply, ReadRequest, ResolvedTable,
    TableKind, TableName, TableShape, WriteOp, WriteRequest,
};
use crate::operational::{OperationalReply, write_operational};
use crate::orgdb::{OrgDatabases, TxnMode};
use crate::query::{Bounds, NonEmptyFilter, Query};
use crate::read::{read_lake, read_table};
use crate::route::{Method, RouteRequest, check};
use crate::statement::FlightPermits;
use crate::token::PositionToken;

/// A write reply with the headers every success carries (REST § 5.5): the
/// request token or an empty one, and the table revision. `lake` holds the
/// per-row outcomes of a Lake write; `reply` is empty then.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteReply {
    pub reply: OperationalReply,
    pub lake: Option<Vec<LakeRowOutcome>>,
    pub token: String,
    pub schema_revision: u64,
    /// What the front end needs to compute the `no_key` warning (PD-RW34).
    pub kind: TableKind,
    pub key_columns: usize,
}

/// The rows that a sorted answer is asked for first (P13.13 D4).
const FIRST_ROWS: usize = 1_000;

/// What [`TableService::front`] answers.
#[derive(Debug)]
pub struct FrontAnswer {
    /// The type of each column, which an answer without a batch also has.
    pub types: Vec<FrontType>,
    pub batches: Vec<RecordBatch>,
    /// The whole query, where `batches` holds its first rows only and there may be more.
    pub rest: Option<FrontQuery>,
}

/// Why the Lake front got no answer.
#[derive(Debug, thiserror::Error)]
pub enum FrontError {
    #[error(transparent)]
    Refused(#[from] FrontRefusal),
    /// The limit that the answer passed.
    #[error("the answer passed {0}")]
    TooLarge(&'static str),
    /// The project runs as many Lake queries as it may, and none ended in time.
    #[error("no Lake query permit")]
    Busy,
    #[error(transparent)]
    Table(#[from] TableError),
}

pub struct TableService {
    pub(crate) directory: Arc<dyn TableDirectory>,
    change_logs: Arc<dyn ChangeLogs>,
    pub(crate) orgs: Arc<OrgDatabases>,
    pub(crate) lake: Option<Arc<dyn LakeEngine>>,
    pub(crate) bounds: Bounds,
    pub(crate) permits: FlightPermits,
    view_columns: ColumnCache,
    pub(crate) authz: Authz,
}

impl TableService {
    pub fn new(
        directory: Arc<dyn TableDirectory>,
        change_logs: Arc<dyn ChangeLogs>,
        orgs: Arc<OrgDatabases>,
        lake: Option<Arc<dyn LakeEngine>>,
        bounds: Bounds,
        column_ttl: Duration,
    ) -> Self {
        let source = Arc::new(EngineViewColumns::new(lake.clone(), bounds.clone()));
        Self {
            directory,
            change_logs,
            orgs,
            lake,
            permits: FlightPermits::new(
                bounds.flight_statements_per_org,
                bounds.flight_permit_wait,
                bounds.unavailable_retry_after,
            ),
            bounds,
            view_columns: ColumnCache::new(source, column_ttl),
            authz: Authz::open(),
        }
    }

    /// Replaces the open implementation, the default, with `authz`.
    pub fn with_authz(mut self, authz: Authz) -> Self {
        self.authz = authz;
        self
    }

    pub fn orgs(&self) -> &Arc<OrgDatabases> {
        &self.orgs
    }

    pub fn directory(&self) -> &Arc<dyn TableDirectory> {
        &self.directory
    }

    pub fn bounds(&self) -> &Bounds {
        &self.bounds
    }

    /// Replaces the view column source; tests observe the cache through a fake.
    pub fn with_view_columns(mut self, source: Arc<dyn ViewColumns>) -> Self {
        self.view_columns = self.view_columns.with_source(source);
        self
    }

    pub async fn write(&self, request: WriteRequest) -> Result<WriteReply, Refusal> {
        let timer = Timer::start();
        let table = match self
            .resolve(&request.org, &request.principal, &request.table)
            .await
        {
            Ok(table) => table,
            Err(refusal) => {
                metrics::finished(Op::Write, None, timer, Err(&refusal.error));
                return Err(refusal);
            }
        };
        let outcome = self.write_resolved(&table, &request).await;
        let screened = self
            .screened(outcome, &table, &request.principal, Privilege::Write)
            .await;
        // A traced `write` entry in the Table API counts rows the same way.
        let rows = screened.as_ref().map(|written| {
            written.reply.rows + written.lake.as_ref().map_or(0, |lake| lake.len() as u64)
        });
        metrics::finished(
            Op::Write,
            Some(table.kind()),
            timer,
            rows.map_err(|refusal| &refusal.error),
        );
        screened
    }

    async fn write_resolved(
        &self,
        table: &ResolvedTable,
        request: &WriteRequest,
    ) -> Result<WriteReply, Refusal> {
        let refuse = |error| refusal(error, table, false);
        stale_schema(table, request.schema_revision).map_err(refuse)?;
        let token = match request.token.as_deref() {
            None => PositionToken::for_table(table.physical.clone(), self.change_logs.format()),
            Some(text) => PositionToken::decode(text, &table.physical, &self.change_logs.format())
                .map_err(refuse)?,
        };
        let refuse = |error| refusal(error, table, request.token.is_some());
        let (method, query) = write_shape(&request.op);
        let route = RouteRequest {
            method,
            query: &query,
            count_exact: request.count,
            expect_one: request.expect_one,
            merge_duplicates: matches!(
                request.op,
                WriteOp::Insert {
                    on_duplicate: OnDuplicate::Merge,
                    ..
                }
            ),
            representation: request.returning.is_some(),
            idempotency_key: request.idempotency_key.is_some(),
        };
        check(table, &route).map_err(refuse)?;
        let (reply, lake, schema_revision) = match table.shape {
            TableShape::Lake { .. } => {
                self.gate_alone(table, &request.principal, Privilege::Write)
                    .await?;
                let written = write_lake(
                    self.directory.as_ref(),
                    self.change_logs.as_ref(),
                    &self.bounds,
                    table,
                    request,
                )
                .await
                .map_err(refuse)?;
                let reply = OperationalReply {
                    rows: 0,
                    inserted: None,
                    body: None,
                    replayed: false,
                };
                (reply, Some(written.outcomes), written.schema_revision)
            }
            TableShape::Operational { .. } => {
                let reply = write_operational(&self.orgs, &self.bounds, table, request)
                    .await
                    .map_err(refuse)?;
                (reply, None, table.schema_revision)
            }
            // `check` already refuses a view write.
            TableShape::View { .. } => return Err(refuse(TableError::ReadOnlyTable)),
        };
        Ok(WriteReply {
            reply,
            lake,
            token: token.encode(),
            schema_revision,
            kind: table.kind(),
            key_columns: table.key.len(),
        })
    }

    pub async fn read(&self, request: ReadRequest) -> Result<ReadReply, Refusal> {
        let timer = Timer::start();
        let table = match self
            .resolve(&request.org, &request.principal, &request.table)
            .await
        {
            Ok(table) => table,
            Err(refusal) => {
                metrics::finished(Op::Read, None, timer, Err(&refusal.error));
                return Err(refusal);
            }
        };
        let outcome = self.read_resolved(&table, &request).await;
        let screened = self
            .screened(outcome, &table, &request.principal, Privilege::Read)
            .await;
        metrics::finished(
            Op::Read,
            Some(table.kind()),
            timer,
            screened
                .as_ref()
                .map(|read| read.rows)
                .map_err(|refusal| &refusal.error),
        );
        screened
    }

    async fn read_resolved(
        &self,
        table: &ResolvedTable,
        request: &ReadRequest,
    ) -> Result<ReadReply, Refusal> {
        let refuse = |error: TableError| {
            let decoded = request.token.is_some() && error != TableError::StaleToken;
            refusal(error, table, decoded)
        };
        stale_schema(table, request.schema_revision).map_err(refuse)?;
        let route = RouteRequest {
            method: Method::Get,
            query: &request.query,
            count_exact: request.count,
            expect_one: request.expect_one,
            merge_duplicates: false,
            representation: false,
            idempotency_key: false,
        };
        check(table, &route).map_err(refuse)?;
        let read = match table.shape {
            TableShape::Lake { .. } | TableShape::View { .. } => {
                self.gate_alone(table, &request.principal, Privilege::Read)
                    .await?;
                read_lake(
                    self.lake.as_deref(),
                    &self.bounds,
                    table,
                    request,
                    self.change_logs.format(),
                )
                .await
            }
            TableShape::Operational { .. } => {
                read_table(
                    &self.orgs,
                    &self.bounds,
                    table,
                    request,
                    self.change_logs.format(),
                )
                .await
            }
        };
        read.map_err(refuse)
    }

    /// One query of the Lake front over `org`'s Lake tables and materialized views (P13.13
    /// D4, E5). It asks no gate, because the link is the project: no HTTP route may call it.
    pub async fn front(
        &self,
        org: &OrgId,
        text: &str,
        params: &[Option<String>],
        room: &AnswerRoom,
    ) -> Result<FrontAnswer, FrontError> {
        let mut tables = HashMap::new();
        for label in front_labels(text)? {
            if let Some(columns) = self.front_columns(org, &label).await? {
                tables.insert(label, columns);
            }
        }
        let query = front_query(text, params, &|label| tables.get(label).cloned())?;
        let types = query.types().to_vec();
        // A query that only sorts may be a `max` that reads one row: ask for a first part.
        if !query.sorted_only() {
            let batches = self.front_run(org, &query, room).await?;
            return Ok(FrontAnswer {
                types,
                batches,
                rest: None,
            });
        }
        let batches = self.front_run(org, &query.first(FIRST_ROWS), room).await?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        Ok(FrontAnswer {
            types,
            batches,
            rest: (rows >= FIRST_ROWS).then_some(query),
        })
    }

    /// Runs a query that [`Self::front`] checked, under one of the project's permits. The
    /// permit is given back when the answer is complete, not when its cursor closes, so one
    /// statement with several cursors never waits for itself.
    pub async fn front_run(
        &self,
        org: &OrgId,
        query: &FrontQuery,
        room: &AnswerRoom,
    ) -> Result<Vec<RecordBatch>, FrontError> {
        let engine = self
            .lake
            .as_deref()
            .ok_or_else(|| self.bounds.unavailable())?;
        let _permit = self
            .permits
            .acquire(org)
            .await
            .map_err(|_| FrontError::Busy)?;
        let run = engine.batches(org, query, room);
        tokio::time::timeout(self.bounds.request_timeout, run)
            .await
            .map_err(|_| self.bounds.unavailable())?
            .map_err(|error| {
                room.full()
                    .map_or(FrontError::Table(error), FrontError::TooLarge)
            })
    }

    /// The columns of a label that the front reads. `None` for every other label.
    async fn front_columns(
        &self,
        org: &OrgId,
        label: &str,
    ) -> Result<Option<Vec<ColumnDecl>>, TableError> {
        let table = match self.directory.resolve(org, &TableName::new(label)).await {
            Ok(table) => table,
            Err(TableError::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        // `files` and the execution log are stair's own, which the string never reads (DL-1).
        if table.engine_owned || matches!(table.shape, TableShape::Operational { .. }) {
            return Ok(None);
        }
        let table = self.view_columns.fill(table).await?;
        // A materialized view that never ran has no columns, and no Iceberg table.
        Ok((!table.columns.is_empty()).then_some(table.columns))
    }

    /// Reads a platform table the caller resolved itself (P21.1 PD3): the gate still checks
    /// `read`. A Lake table first takes the org's Lake permit (P12.43 D-ST7), and one the engine
    /// cannot find is `Unavailable`.
    pub async fn read_platform(
        &self,
        table: &ResolvedTable,
        request: &ReadRequest,
    ) -> Result<ReadReply, Refusal> {
        let lake = matches!(table.shape, TableShape::Lake { .. });
        let _permit = if lake {
            Some(self.permits.acquire(&table.org).await.map_err(bare)?)
        } else {
            None
        };
        match self.read_resolved(table, request).await {
            // Only the engine's refusal carries the revision; a gate's `NotFound` stays.
            Err(refused)
                if lake
                    && refused.schema_revision.is_some()
                    && refused.error == TableError::NotFound =>
            {
                Err(bare(self.bounds.unavailable()))
            }
            read => read,
        }
    }

    /// Whether `principal` may write `table`: `resolve`, then the gate with `write`.
    pub async fn may_write(
        &self,
        org: &OrgId,
        principal: &Principal,
        table: &TableName,
    ) -> Result<(), Refusal> {
        let table = self.resolve(org, principal, table).await?;
        self.gate_alone(&table, principal, Privilege::Write).await
    }

    /// Whether `caller` passes the check for `asked` on `table`: resolve, then the gate alone.
    /// `false` on any error. For a request that ended `Unavailable` (PD11).
    pub async fn admitted(
        &self,
        org: &OrgId,
        caller: &Principal,
        table: &TableName,
        asked: Privilege,
    ) -> bool {
        match self.directory.resolve(org, table).await {
            Ok(table) => self.gate_alone(&table, caller, asked).await.is_ok(),
            Err(_) => false,
        }
    }

    /// The instant a timestamp filter value names, in microseconds since 1970, by the rule the
    /// filters use. `None` for a value a filter refuses.
    pub fn instant_micros(text: &str) -> Option<i64> {
        crate::instant::parse_instant(text).ok()
    }

    /// The gate alone in one short read-only transaction (D6): the Lake check before the engine
    /// and the PD6 screen. A refusal carries no `schema_revision`. Nothing runs under `off`.
    pub(crate) async fn gate_alone(
        &self,
        table: &ResolvedTable,
        caller: &Principal,
        asked: Privilege,
    ) -> Result<(), Refusal> {
        if !self.orgs.enforced() {
            return Ok(());
        }
        // The closure owns its captures: a borrowed one makes the future fail `Send` inference.
        let (held, owned) = (table.clone(), caller.clone());
        let gate = HeldGate(Arc::clone(&self.authz.gate));
        self.orgs
            .in_org(
                &table.org,
                caller,
                &self.bounds,
                TxnMode::ReadOnly,
                async move |db: &mut PgSession| {
                    gate.clone()
                        .table(db, held.clone(), owned.clone(), asked)
                        .await
                },
            )
            .await
            .map_err(bare)
    }

    /// PD6: under `enforce`, a refusal for a resolved table first runs the gate alone, and a
    /// gate refusal replaces it, so no answer shows a table to a caller who may not read it.
    /// `Unavailable` passes. A refusal with no `schema_revision` is the gate's own answer.
    async fn screened<T>(
        &self,
        outcome: Result<T, Refusal>,
        table: &ResolvedTable,
        caller: &Principal,
        asked: Privilege,
    ) -> Result<T, Refusal> {
        match outcome {
            Err(refused)
                if refused.schema_revision.is_some()
                    && !matches!(refused.error, TableError::Unavailable { .. }) =>
            {
                self.gate_alone(table, caller, asked).await?;
                Err(refused)
            }
            outcome => outcome,
        }
    }

    /// The caller's role in `org` (D7), asked of the authority. Under `off` none is asked and the
    /// answer is `None`.
    pub async fn org_role(
        &self,
        org: &OrgId,
        caller: &Principal,
    ) -> Result<Option<OrgRole>, Refusal> {
        if !self.orgs.enforced() {
            return Ok(None);
        }
        self.authz.authority.role(org, caller).await
    }

    /// Whether the caller holds `writer` on the org (D4): the `OrgWriter` rule's question.
    pub async fn org_writer(&self, org: &OrgId, caller: &Principal) -> Result<bool, Refusal> {
        self.authz.authority.org_writer(org, caller).await
    }

    /// Calls a declared SQL function (P12.32). The route has split arguments from result
    /// filters and checked the method. No table is resolved: the org database holds the
    /// function, and the call reads its shape inside its own transaction.
    pub async fn call_function(&self, request: FunctionRequest) -> Called {
        crate::function::call(&self.orgs, &self.bounds, &request).await
    }

    /// The directory's table, gated for read before any engine call: a view's columns
    /// come from the engine's `describe`, which a caller with no read right must not trigger.
    pub async fn resolve(
        &self,
        org: &OrgId,
        caller: &Principal,
        name: &TableName,
    ) -> Result<ResolvedTable, Refusal> {
        let table = self.directory.resolve(org, name).await.map_err(bare)?;
        if matches!(table.shape, TableShape::View { .. }) {
            self.gate_alone(&table, caller, Privilege::Read).await?;
        }
        self.view_columns.fill(table).await.map_err(bare)
    }
}

/// A refusal that names no table and no revision.
pub(crate) fn bare(error: TableError) -> Refusal {
    Refusal {
        error,
        schema_revision: None,
        token_decoded: false,
    }
}

fn refusal(error: TableError, table: &ResolvedTable, token_decoded: bool) -> Refusal {
    Refusal {
        error,
        schema_revision: Some(table.schema_revision),
        token_decoded,
    }
}

fn stale_schema(table: &ResolvedTable, requested: Option<u64>) -> Result<(), TableError> {
    match requested {
        Some(revision) if revision != table.schema_revision => Err(TableError::StaleSchema {
            current_revision: table.schema_revision,
        }),
        _ => Ok(()),
    }
}

/// The method and the query terms the capability check reads.
fn write_shape(op: &WriteOp) -> (Method, Query) {
    match op {
        WriteOp::Insert { on_conflict, .. } => (
            Method::Post,
            Query {
                on_conflict: on_conflict.clone(),
                ..Query::empty()
            },
        ),
        WriteOp::Update { filter, .. } => (Method::Patch, filtered(filter)),
        WriteOp::Delete { filter } => (Method::Delete, filtered(filter)),
    }
}

fn filtered(filter: &NonEmptyFilter) -> Query {
    Query {
        filter: filter.exprs().to_vec(),
        ..Query::empty()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use stair_bridge::SecretSource;
    use stair_log::MemLog;

    use super::*;
    use crate::AuthMode;
    use crate::describe::TableSummary;
    use crate::lake::tests::lake_table;
    use crate::lake_read::{LakeColumnInfo, LakePage, LakeSelect};
    use crate::logs::FixedLog;
    use crate::model::{Row, Scalar, test_view_table};
    use crate::query::Page;
    use crate::token::LogFormat;

    /// Resolves every name to `table`, or to `NotFound` when there is none.
    struct Held(Option<ResolvedTable>);

    #[async_trait]
    impl TableDirectory for Held {
        async fn resolve(&self, _: &OrgId, _: &TableName) -> Result<ResolvedTable, TableError> {
            self.0.clone().ok_or(TableError::NotFound)
        }

        async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
            Ok(Vec::new())
        }
    }

    /// Counts reads; the engine of a Lake or view request.
    #[derive(Default)]
    struct CountingEngine(AtomicUsize);

    #[async_trait]
    impl LakeEngine for CountingEngine {
        async fn read(&self, _: &OrgId, _: &LakeSelect) -> Result<LakePage, TableError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(TableError::NotFound)
        }

        async fn describe(
            &self,
            _: &OrgId,
            _: &TableName,
        ) -> Result<Option<Vec<LakeColumnInfo>>, TableError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Some(Vec::new()))
        }
    }

    /// No secret for the org database exists, so every lease ends `Unavailable`.
    fn service(
        mode: AuthMode,
        table: Option<ResolvedTable>,
        engine: &Arc<CountingEngine>,
    ) -> TableService {
        TableService::new(
            Arc::new(Held(table)),
            Arc::new(FixedLog(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
            Arc::new(OrgDatabases::new(SecretSource::from_env(), mode)),
            Some(Arc::clone(engine) as Arc<dyn LakeEngine>),
            Bounds::default(),
            Duration::from_secs(60),
        )
    }

    /// Answers each front query with `rows` rows, and notes its SQL.
    #[derive(Default)]
    struct FrontRows {
        rows: usize,
        bytes: usize,
        sent: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait]
    impl LakeEngine for FrontRows {
        async fn read(&self, _: &OrgId, _: &LakeSelect) -> Result<LakePage, TableError> {
            Err(TableError::NotFound)
        }

        async fn batches(
            &self,
            _: &OrgId,
            sql: &FrontQuery,
            room: &AnswerRoom,
        ) -> Result<Vec<RecordBatch>, TableError> {
            self.sent.lock().expect("lock").push(sql.sql().to_owned());
            if !room.take(self.bytes) {
                return Err(TableError::ReadTooLong);
            }
            let ids = arrow::array::Int64Array::from_iter_values(0..self.rows as i64);
            let batch = RecordBatch::try_from_iter([("_1", Arc::new(ids) as _)]).expect("batch");
            Ok(vec![batch])
        }

        async fn describe(
            &self,
            _: &OrgId,
            _: &TableName,
        ) -> Result<Option<Vec<LakeColumnInfo>>, TableError> {
            Ok(Some(vec![LakeColumnInfo {
                name: "id".to_owned(),
                data_type: "bigint".to_owned(),
            }]))
        }
    }

    fn front_service(table: ResolvedTable, engine: &Arc<FrontRows>) -> TableService {
        TableService::new(
            Arc::new(Held(Some(table))),
            Arc::new(FixedLog(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
            // Under `enforce` a gate would end `Unavailable`: the front asks none.
            Arc::new(OrgDatabases::new(
                SecretSource::from_env(),
                AuthMode::Enforce,
            )),
            Some(Arc::clone(engine) as Arc<dyn LakeEngine>),
            Bounds {
                flight_statements_per_org: 1,
                flight_permit_wait: Duration::from_millis(10),
                ..Bounds::default()
            },
            Duration::from_secs(60),
        )
    }

    /// V13, E5: a sorted answer asks for its first rows, and only a full first part has a rest.
    #[tokio::test]
    async fn p1313_front_asks_a_sorted_query_for_its_first_rows() {
        let view = test_view_table();
        let memory = crate::lake_read::AnswerMemory::default();
        let text = format!(
            "SELECT id FROM org.{} ORDER BY id DESC NULLS FIRST",
            view.name.as_str()
        );
        let org = view.org.clone();
        for (rows, more) in [(999, false), (1_000, true)] {
            let engine = Arc::new(FrontRows {
                rows,
                ..FrontRows::default()
            });
            let service = front_service(view.clone(), &engine);
            let answer = service
                .front(&org, &text, &[], &memory.room())
                .await
                .expect("answered");
            assert_eq!(answer.rest.is_some(), more, "{rows}");
            // One permit is enough: the first run gave it back.
            if let Some(rest) = answer.rest {
                service
                    .front_run(&org, &rest, &memory.room())
                    .await
                    .expect("whole");
            }
            let sent = engine.sent.lock().expect("lock").clone();
            assert!(sent[0].ends_with(" LIMIT 1000"), "{sent:?}");
            assert!(
                sent[1..].iter().all(|sql| !sql.contains("LIMIT")),
                "{sent:?}"
            );
        }
    }

    /// DL-1, D8: the front reads no Operational table and none of stair's own, and names the
    /// limit that an answer passed.
    #[tokio::test]
    async fn p1313_front_reads_only_the_projects_lake_tables_within_its_limits() {
        let engine = Arc::new(FrontRows {
            bytes: 65 << 20,
            ..FrontRows::default()
        });
        let memory = crate::lake_read::AnswerMemory::default();
        let view = test_view_table();
        let text = format!("SELECT count(*) FROM org.{}", view.name.as_str());
        let mut own = view.clone();
        own.engine_owned = true;
        let mut operational = view.clone();
        operational.shape = TableShape::Operational {
            relation: crate::model::PgRelation {
                schema: "public".to_owned(),
                table: "t".to_owned(),
            },
            mirrored: false,
            synced: false,
        };
        for hidden in [own, operational] {
            let refused = front_service(hidden, &engine)
                .front(&view.org, &text, &[], &memory.room())
                .await
                .expect_err("hidden");
            assert!(
                matches!(refused, FrontError::Refused(FrontRefusal::UnknownTable(_))),
                "{refused:?}"
            );
        }
        assert!(engine.sent.lock().expect("lock").is_empty());

        let refused = front_service(view.clone(), &engine)
            .front(&view.org, &text, &[], &memory.room())
            .await
            .expect_err("too large");
        assert!(
            matches!(
                refused,
                FrontError::TooLarge("64 MiB for the answer to one query")
            ),
            "{refused:?}"
        );
    }

    fn ana() -> Principal {
        Principal::user("ana", false).expect("an id")
    }

    fn read_of(table: &ResolvedTable, principal: Principal) -> ReadRequest {
        ReadRequest {
            org: table.org.clone(),
            principal,
            table: table.name.clone(),
            query: Query::empty(),
            count: false,
            expect_one: false,
            token: None,
            schema_revision: None,
        }
    }

    fn write_of(table: &ResolvedTable, principal: Principal) -> WriteRequest {
        WriteRequest {
            org: table.org.clone(),
            principal,
            table: table.name.clone(),
            op: WriteOp::Insert {
                rows: vec![Row::new(vec![(
                    "note".to_owned(),
                    Scalar::Text("x".to_owned()),
                )])],
                on_duplicate: OnDuplicate::Fail,
                on_conflict: None,
            },
            returning: None,
            count: false,
            expect_one: false,
            idempotency_key: None,
            token: None,
            schema_revision: None,
        }
    }

    fn unavailable(refused: &Refusal) -> bool {
        matches!(refused.error, TableError::Unavailable { .. }) && refused.schema_revision.is_none()
    }

    /// V27, the half that needs no database: under `enforce` the Lake gate runs before the
    /// engine, so an unreachable org database ends `Unavailable` with no read and no append.
    #[tokio::test]
    async fn gate_lake_requests_end_unavailable_before_the_engine() {
        let engine = Arc::new(CountingEngine::default());
        let lake = lake_table(false);
        let view = test_view_table();
        let on_lake = service(AuthMode::Enforce, Some(lake.clone()), &engine);
        let on_view = service(AuthMode::Enforce, Some(view.clone()), &engine);

        let read = on_lake.read(read_of(&lake, ana())).await.expect_err("read");
        let view_read = on_view.read(read_of(&view, ana())).await.expect_err("view");
        let write = on_lake
            .write(write_of(&lake, ana()))
            .await
            .expect_err("write");

        for refused in [&read, &view_read, &write] {
            assert!(unavailable(refused), "{refused:?}");
        }
        assert_eq!(engine.0.load(Ordering::SeqCst), 0);
    }

    /// No read right, no `describe`: the gate runs before the engine asks for view columns.
    #[tokio::test]
    async fn gate_view_columns_are_not_described_before_the_gate() {
        let engine = Arc::new(CountingEngine::default());
        let view = test_view_table();
        let service = service(AuthMode::Enforce, Some(view.clone()), &engine);

        let refused = service
            .resolve(&view.org, &ana(), &view.name)
            .await
            .expect_err("gated");

        assert!(unavailable(&refused), "{refused:?}");
        assert_eq!(engine.0.load(Ordering::SeqCst), 0);
    }

    /// V26, PD6: a stale revision would answer `StaleSchema` and its revision to anyone; under
    /// `enforce` the gate runs first and its answer replaces it. Under `off` nothing screens.
    #[tokio::test]
    async fn gate_screens_a_refusal_before_it_shows_the_table() {
        let engine = Arc::new(CountingEngine::default());
        let lake = lake_table(false);
        let mut stale = read_of(&lake, ana());
        stale.schema_revision = Some(lake.schema_revision + 1);

        let screened = service(AuthMode::Enforce, Some(lake.clone()), &engine)
            .read(stale.clone())
            .await
            .expect_err("screened");
        assert!(unavailable(&screened), "{screened:?}");

        stale.principal = Principal::org(&lake.org);
        let open = service(AuthMode::Off, Some(lake.clone()), &engine)
            .read(stale)
            .await
            .expect_err("stale");
        assert_eq!(
            open.error,
            TableError::StaleSchema {
                current_revision: lake.schema_revision
            }
        );
        assert_eq!(open.schema_revision, Some(lake.schema_revision));
    }

    /// PD6: `Unavailable` is not screened, so a transient fault never turns into a gate answer.
    #[tokio::test]
    async fn gate_screening_leaves_unavailable_alone() {
        let engine = Arc::new(CountingEngine::default());
        let lake = lake_table(false);
        let service = service(AuthMode::Enforce, Some(lake.clone()), &engine);
        let transient = Refusal {
            error: TableError::Unavailable {
                retry_after: Duration::from_secs(77),
            },
            schema_revision: Some(lake.schema_revision),
            token_decoded: false,
        };

        let outcome = service
            .screened::<()>(Err(transient.clone()), &lake, &ana(), Privilege::Read)
            .await;

        assert_eq!(outcome, Err(transient));
    }

    #[tokio::test]
    async fn gate_org_role_asks_no_kernel_under_off() {
        let service = service(AuthMode::Off, None, &Arc::new(CountingEngine::default()));

        let role = service.org_role(&OrgId::new("acme"), &ana()).await;

        assert_eq!(role, Ok(None));
    }

    #[tokio::test]
    async fn traced_service_admitted_is_true_only_when_the_table_resolves_and_the_gate_passes() {
        let engine = Arc::new(CountingEngine::default());
        let lake = lake_table(false);
        let asks = async |mode, table: Option<ResolvedTable>| {
            service(mode, table, &engine)
                .admitted(&lake.org, &ana(), &lake.name, Privilege::Write)
                .await
        };

        assert!(asks(AuthMode::Off, Some(lake.clone())).await);
        assert!(!asks(AuthMode::Off, None).await);
        assert!(!asks(AuthMode::Enforce, Some(lake.clone())).await);
    }
}
