// SPDX-License-Identifier: Apache-2.0
//! `TableService::statement`: read-only SQL with joins over an org's tables (P12.43).
//!
//! Order: scan, resolve, choose, validate, permit, render, execute, finish. Nothing before the
//! permit opens a store session, and nothing before validation passes takes a permit.

mod functions;
mod permits;
mod pg_exec;
mod plan;
mod render;
mod result;
mod validate;

pub(crate) use permits::FlightPermits;

use std::sync::Arc;
use std::time::Duration;

use stair_bridge::PgSession;

use crate::authz::HeldGate;
use crate::error::{QueryFault, Refusal, TableError};
use crate::lake_read::StatementRows;
use crate::model::{OrgId, Principal, ResolvedTable, TableName, TableShape};
use crate::orgdb::TxnMode;
use crate::service::TableService;
use render::Rendered;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatementRequest {
    pub org: OrgId,
    pub principal: Principal,
    /// At most `max_sql_bytes`, checked by the handler.
    pub statement: String,
    pub parameters: Vec<StatementParam>,
    /// At most `Bounds.max_rows`; `None` is `max_rows`.
    pub row_limit: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatementParam {
    pub name: String,
    pub value: String,
    pub ty: ParamType,
}

/// Each type maps to one `Scalar`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParamType {
    String,
    Boolean,
    Int,
    Double,
    Date,
    Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatementColumn {
    pub name: String,
    pub type_name: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Engine {
    Postgres,
    Iceberg,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatementSource {
    pub table: TableName,
    pub engine: Engine,
    pub schema_revision: u64,
    /// The source position the mirror had applied when the statement started (P12.38 D-CDC11),
    /// read before the query, so the answer is at least that fresh. `None` when the table is not
    /// read through its mirror or the mirror reports none.
    pub mirror_position: Option<String>,
}

#[derive(Debug, PartialEq)]
pub struct StatementReply {
    pub columns: Vec<StatementColumn>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub truncated: bool,
    pub sources: Vec<StatementSource>,
}

fn refused(error: TableError) -> Refusal {
    Refusal {
        error,
        schema_revision: None,
        token_decoded: false,
    }
}

fn sources(
    tables: &[ResolvedTable],
    engine: Engine,
    positions: Vec<Option<String>>,
) -> Vec<StatementSource> {
    tables
        .iter()
        .zip(positions)
        .map(|(table, mirror_position)| StatementSource {
            table: table.name.clone(),
            engine: match table.shape {
                TableShape::Operational { .. } => engine,
                TableShape::Lake { .. } | TableShape::View { .. } => Engine::Iceberg,
            },
            schema_revision: table.schema_revision,
            mirror_position,
        })
        .collect()
}

/// What [`TableService::statement`] answers, and what the execution log needs to record it.
#[derive(Debug)]
pub struct Stated {
    pub result: Result<StatementReply, Refusal>,
    /// The first table name that the lookup or the gate refused.
    pub refused: Option<TableName>,
    /// The statement's tables, once the caller passed the check on every one. Kept when the
    /// statement fails or times out later (PD11).
    pub tables: Vec<TableName>,
}

impl TableService {
    /// The one entrypoint. Every refusal of D-ST4, D-ST5 and D-ST7 is a `Refusal` with an
    /// existing code and no SQL text, literal or store message.
    /// Past `timeout` the statement is `Unavailable`.
    pub async fn statement(&self, request: StatementRequest, timeout: Duration) -> Stated {
        let mut refused_name = None;
        let mut tables = Vec::new();
        let run = self.run_statement(request, &mut refused_name, &mut tables);
        let result = tokio::time::timeout(timeout, run)
            .await
            .unwrap_or_else(|_| Err(refused(self.bounds.unavailable())));
        Stated {
            result,
            refused: refused_name,
            tables,
        }
    }

    /// Sets `refused_name` when a table of the statement is refused, and `admitted` when none is.
    async fn run_statement(
        &self,
        request: StatementRequest,
        refused_name: &mut Option<TableName>,
        admitted: &mut Vec<TableName>,
    ) -> Result<StatementReply, Refusal> {
        let StatementRequest {
            org,
            principal,
            statement,
            parameters,
            row_limit,
        } = request;
        let max_rows = self.bounds.max_rows;
        let row_limit = row_limit.unwrap_or(max_rows);
        if row_limit > max_rows {
            return Err(refused(TableError::InvalidQuery {
                fault: QueryFault::LimitExceeded {
                    limit: "max_rows".to_owned(),
                    n: max_rows,
                },
            }));
        }
        let scan = validate::relations(&statement).map_err(refused)?;
        let tables = plan::resolve(self, &org, &principal, &scan, refused_name).await?;
        self.require_readable(&org, &principal, &tables, refused_name)
            .await?;
        *admitted = tables.iter().map(|table| table.name.clone()).collect();
        plan::check_aliases(self, &org, &principal, &scan).await?;
        let engine = plan::choose(&tables, scan.explain).map_err(refused)?;
        let validated =
            validate::validate(&statement, engine, &scan, &parameters).map_err(refused)?;
        let _permit = match engine {
            Engine::Iceberg => Some(self.permits.acquire(&org).await.map_err(refused)?),
            Engine::Postgres => None,
        };
        let rendered = render::render(validated, &tables, row_limit).map_err(refused)?;
        let positions = self.mirror_positions(&org, &tables, engine).await;
        let rows = self
            .execute(&org, &principal, &tables, rendered)
            .await
            .map_err(refused)?;
        Ok(result::finish(
            rows,
            row_limit,
            self.bounds.max_result_bytes,
            sources(&tables, engine, positions),
        ))
    }

    /// Per table, the position its mirror has applied. Only an Operational table read on Iceberg
    /// has one. A lookup that fails leaves it unknown and does not fail the statement.
    async fn mirror_positions(
        &self,
        org: &OrgId,
        tables: &[ResolvedTable],
        engine: Engine,
    ) -> Vec<Option<String>> {
        let mut positions = Vec::with_capacity(tables.len());
        for table in tables {
            let mirrored =
                engine == Engine::Iceberg && matches!(table.shape, TableShape::Operational { .. });
            let position = match self.lake.as_deref() {
                Some(lake) if mirrored => {
                    lake.mirror_position(org, &table.name).await.ok().flatten()
                }
                _ => None,
            };
            positions.push(position);
        }
        positions
    }

    /// D6: under `enforce`, every resolved table must be readable before `choose` runs, so a
    /// mirror read never reaches a table the caller cannot read. A table the caller cannot
    /// read is `NotFound`, as for an unknown table.
    async fn require_readable(
        &self,
        org: &OrgId,
        caller: &Principal,
        tables: &[ResolvedTable],
        refused_name: &mut Option<TableName>,
    ) -> Result<(), Refusal> {
        if !self.orgs.enforced() {
            return Ok(());
        }
        let ids: Vec<_> = tables.iter().map(|table| table.table_id).collect();
        let (asked, owned) = (ids.clone(), caller.clone());
        let gate = HeldGate(Arc::clone(&self.authz.gate));
        let readable = self
            .orgs
            .in_org(
                org,
                caller,
                &self.bounds,
                TxnMode::ReadOnly,
                async move |db: &mut PgSession| {
                    gate.clone()
                        .readable(db, owned.clone(), asked.clone())
                        .await
                },
            )
            .await
            .map_err(|error| {
                // The gate refused the whole set: the first name stands for it.
                if plan::refuses_name(&error) {
                    *refused_name = tables.first().map(|table| table.name.clone());
                }
                refused(error)
            })?;
        match tables
            .iter()
            .find(|table| !readable.contains(&table.table_id))
        {
            None => Ok(()),
            Some(table) => {
                *refused_name = Some(table.name.clone());
                Err(refused(TableError::NotFound))
            }
        }
    }

    async fn execute(
        &self,
        org: &OrgId,
        caller: &Principal,
        tables: &[ResolvedTable],
        rendered: Rendered,
    ) -> Result<StatementRows, TableError> {
        match rendered {
            Rendered::Postgres(statement) => {
                let secret = &tables[0].org_db_secret_ref;
                pg_exec::run(&self.orgs, org, secret, caller, &self.bounds, &statement).await
            }
            Rendered::Flight(statement) => {
                let engine = self
                    .lake
                    .as_deref()
                    .ok_or_else(|| self.bounds.unavailable())?;
                engine.query(org, &statement).await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use serde_json::json;
    use stair_bridge::SecretSource;
    use stair_codec::WriteMode;
    use tokio::sync::{Notify, Semaphore};

    use super::*;
    use crate::AuthMode;
    use crate::describe::TableSummary;
    use crate::directory::TableDirectory;
    use crate::error::Unsupported;
    use crate::lake_read::{LakeEngine, LakePage, LakeSelect, LakeStatement};
    use crate::logs::ChangeLogs;
    use crate::model::{ColumnName, PgRelation, PhysicalTableId, SecretRef, test_view_table};
    use crate::orgdb::OrgDatabases;
    use crate::query::{Bounds, Page};
    use crate::token::LogFormat;

    const WAIT: Duration = Duration::from_secs(60);

    struct Directory(HashMap<(String, String), ResolvedTable>);

    #[async_trait]
    impl TableDirectory for Directory {
        async fn resolve(
            &self,
            org: &OrgId,
            name: &TableName,
        ) -> Result<ResolvedTable, TableError> {
            self.0
                .get(&(org.as_str().to_owned(), name.as_str().to_owned()))
                .cloned()
                .ok_or(TableError::NotFound)
        }

        async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
            Ok(Vec::new())
        }
    }

    struct NoLogs;

    #[async_trait]
    impl ChangeLogs for NoLogs {
        async fn log_for(
            &self,
            _: &ResolvedTable,
        ) -> Result<Arc<dyn stair_log::LogAppend>, TableError> {
            Err(TableError::NotFound)
        }

        fn format(&self) -> LogFormat {
            LogFormat::MEM_1
        }
    }

    /// Counts calls; blocks each one until released.
    struct Engine_ {
        calls: Semaphore,
        started: Notify,
        gate: Semaphore,
        seen: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait]
    impl LakeEngine for Engine_ {
        async fn read(&self, _: &OrgId, _: &LakeSelect) -> Result<LakePage, TableError> {
            Err(TableError::NotFound)
        }

        async fn query(&self, _: &OrgId, sql: &LakeStatement) -> Result<StatementRows, TableError> {
            self.seen.lock().unwrap().push(sql.schema_sql().to_owned());
            self.calls.add_permits(1);
            self.started.notify_one();
            let _go = self.gate.acquire().await.unwrap();
            Ok(StatementRows {
                columns: vec![StatementColumn {
                    name: "a".into(),
                    type_name: "int8".into(),
                }],
                rows: vec![vec![json!(1)], vec![json!(2)], vec![json!(3)]],
            })
        }

        async fn describe(
            &self,
            _: &OrgId,
            _: &TableName,
        ) -> Result<Option<Vec<crate::lake_read::LakeColumnInfo>>, TableError> {
            Ok(Some(Vec::new()))
        }

        async fn mirror_position(
            &self,
            _: &OrgId,
            label: &TableName,
        ) -> Result<Option<String>, TableError> {
            Ok((label.as_str() == "c").then(|| "42.1.0".to_owned()))
        }
    }

    fn operational(org: &str, name: &str, mirrored: bool) -> ResolvedTable {
        ResolvedTable {
            engine_owned: false,
            org: OrgId::new(org),
            name: TableName::new(name),
            physical: PhysicalTableId::new("p"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 7,
            columns: Vec::new(),
            key: vec![ColumnName::new("id")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: "s".into(),
                    table: format!("t_{name}"),
                },
                mirrored,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new("STAIR_STATEMENT_TEST_NO_SUCH_SECRET"),
            kafka_secret_ref: None,
        }
    }

    fn lake(name: &str) -> ResolvedTable {
        ResolvedTable {
            name: TableName::new(name),
            ..test_view_table()
        }
    }

    fn service(tables: Vec<ResolvedTable>, engine: Arc<Engine_>) -> TableService {
        service_in(AuthMode::Off, tables, engine)
    }

    fn service_in(
        mode: AuthMode,
        tables: Vec<ResolvedTable>,
        engine: Arc<Engine_>,
    ) -> TableService {
        let bounds = Bounds {
            unavailable_retry_after: Duration::from_secs(9),
            ..Bounds::default()
        };
        service_bounded(mode, tables, engine, bounds)
    }

    fn service_bounded(
        mode: AuthMode,
        tables: Vec<ResolvedTable>,
        engine: Arc<Engine_>,
        bounds: Bounds,
    ) -> TableService {
        let map = tables
            .into_iter()
            .map(|t| ((t.org.as_str().to_owned(), t.name.as_str().to_owned()), t))
            .collect();
        TableService::new(
            Arc::new(Directory(map)),
            Arc::new(NoLogs),
            Arc::new(OrgDatabases::new(SecretSource::from_env(), mode)),
            Some(engine),
            bounds,
            Duration::from_secs(60),
        )
    }

    fn engine(open: bool) -> Arc<Engine_> {
        Arc::new(Engine_ {
            calls: Semaphore::new(0),
            started: Notify::new(),
            gate: Semaphore::new(if open { 1000 } else { 0 }),
            seen: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn request(sql: &str) -> StatementRequest {
        StatementRequest {
            org: OrgId::new("acme"),
            principal: Principal::org(&OrgId::new("acme")),
            statement: sql.to_owned(),
            parameters: Vec::new(),
            row_limit: Some(2),
        }
    }

    fn error(result: Result<StatementReply, Refusal>) -> TableError {
        result.expect_err("refused").error
    }

    #[tokio::test]
    async fn a_lake_only_statement_runs_on_iceberg_with_its_sources_and_truncates() {
        let fake = engine(true);
        let service = service(vec![lake("orders"), lake("events")], Arc::clone(&fake));
        let reply = service
            .statement(request("SELECT a FROM orders JOIN events ON TRUE"), WAIT)
            .await
            .result
            .expect("runs");
        assert_eq!((reply.rows.len(), reply.truncated), (2, true));
        assert_eq!(reply.columns[0].name, "a");
        let sources: Vec<(&str, Engine)> = reply
            .sources
            .iter()
            .map(|s| (s.table.as_str(), s.engine))
            .collect();
        assert_eq!(
            sources,
            [("orders", Engine::Iceberg), ("events", Engine::Iceberg)]
        );
        let sent = fake.seen.lock().unwrap().clone();
        assert!(
            sent[0].contains("FROM orders JOIN events") && sent[0].ends_with("LIMIT 3"),
            "{sent:?}"
        );
    }

    #[test]
    fn engine_choice_by_table_kind() {
        let op = |mirrored| operational("acme", "c", mirrored);
        assert_eq!(
            plan::choose(&[op(false), operational("acme", "o", false)], false),
            Ok(Engine::Postgres)
        );
        assert_eq!(plan::choose(&[lake("l")], false), Ok(Engine::Iceberg));
        assert_eq!(
            plan::choose(&[op(true), lake("l")], false),
            Ok(Engine::Iceberg)
        );
        assert_eq!(
            plan::choose(&[lake("l"), op(false)], false),
            Err(TableError::NotSupported {
                what: Unsupported::Unmirrored { table: "c".into() }
            })
        );
        assert_eq!(
            plan::choose(&[lake("l")], true),
            Err(TableError::NotSupported {
                what: Unsupported::Excluded
            })
        );
        assert_eq!(
            plan::choose(&[], false),
            Err(TableError::InvalidQuery {
                fault: QueryFault::NoTable
            })
        );
    }

    #[tokio::test]
    async fn a_mirror_read_reports_its_source_position_and_a_lake_table_none() {
        let fake = engine(true);
        let service = service(
            vec![lake("l"), operational("acme", "c", true)],
            Arc::clone(&fake),
        );
        let reply = service
            .statement(request("SELECT * FROM l JOIN c ON TRUE"), WAIT)
            .await
            .result
            .expect("runs");
        let positions: Vec<(&str, Option<&str>)> = reply
            .sources
            .iter()
            .map(|s| (s.table.as_str(), s.mirror_position.as_deref()))
            .collect();
        assert_eq!(positions, [("l", None), ("c", Some("42.1.0"))]);
    }

    #[tokio::test]
    async fn an_operational_only_statement_runs_on_postgres_and_reports_no_position() {
        let tables = [operational("acme", "c", true)];
        assert_eq!(
            sources(&tables, Engine::Postgres, vec![None])[0].mirror_position,
            None
        );
    }

    #[tokio::test]
    async fn a_mixed_statement_with_an_unmirrored_table_names_it_and_runs_nothing() {
        let fake = engine(true);
        let service = service(
            vec![lake("l"), operational("acme", "c", false)],
            Arc::clone(&fake),
        );
        assert_eq!(
            error(
                service
                    .statement(request("SELECT * FROM l JOIN c ON TRUE"), WAIT)
                    .await
                    .result
            ),
            TableError::NotSupported {
                what: Unsupported::Unmirrored { table: "c".into() }
            }
        );
        assert!(fake.seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn refusals_before_the_engine_run_nothing_and_open_no_session() {
        let fake = engine(true);
        let service = service(
            vec![lake("l"), operational("acme", "c", true)],
            Arc::clone(&fake),
        );
        for (text, want) in [
            (
                "SELECT 1",
                TableError::InvalidQuery {
                    fault: QueryFault::NoTable,
                },
            ),
            (
                "EXPLAIN SELECT * FROM l",
                TableError::NotSupported {
                    what: Unsupported::Excluded,
                },
            ),
            (
                "DELETE FROM l",
                TableError::NotSupported {
                    what: Unsupported::ReadOnlySql,
                },
            ),
            (
                "SELECT pg_sleep(1) FROM l",
                TableError::NotSupported {
                    what: Unsupported::Excluded,
                },
            ),
        ] {
            assert_eq!(
                error(service.statement(request(text), WAIT).await.result),
                want,
                "{text}"
            );
        }
        assert!(fake.seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn runlog_refusal_stated_names_the_first_refused_table() {
        let fake = engine(true);
        let service = service(vec![operational("acme", "c", false)], Arc::clone(&fake));
        for (text, want) in [
            ("SELECT * FROM c JOIN payroll ON TRUE", Some("payroll")),
            (
                "SELECT * FROM payroll JOIN salaries ON TRUE",
                Some("payroll"),
            ),
            ("DELETE FROM c", None),
        ] {
            let stated = service.statement(request(text), WAIT).await;
            assert!(stated.result.is_err(), "{text}");
            assert_eq!(
                stated.refused.as_ref().map(TableName::as_str),
                want,
                "{text}"
            );
        }
    }

    /// An unknown table, a table of another org and a CTE named like a table all fail before
    /// any session: a session would answer `Unavailable` (the secret does not exist).
    #[tokio::test]
    async fn unknown_and_foreign_tables_answer_the_same_not_found_with_no_session() {
        let fake = engine(true);
        let service = service(
            vec![
                operational("acme", "c", false),
                operational("other", "secret_table", false),
            ],
            Arc::clone(&fake),
        );
        let missing = error(
            service
                .statement(request("SELECT * FROM nowhere"), WAIT)
                .await
                .result,
        );
        let foreign = error(
            service
                .statement(request("SELECT * FROM secret_table"), WAIT)
                .await
                .result,
        );
        let joined = error(
            service
                .statement(request("SELECT * FROM c JOIN secret_table ON TRUE"), WAIT)
                .await
                .result,
        );
        assert_eq!(
            (&missing, &foreign, &joined),
            (
                &TableError::NotFound,
                &TableError::NotFound,
                &TableError::NotFound
            )
        );
        assert_eq!(
            error(
                service
                    .statement(request("WITH c AS (SELECT 1) SELECT * FROM c"), WAIT)
                    .await
                    .result
            ),
            TableError::InvalidQuery {
                fault: QueryFault::SqlSyntax
            }
        );
        assert_eq!(
            error(
                service
                    .statement(request("SELECT * FROM pg_roles"), WAIT)
                    .await
                    .result
            ),
            TableError::NotFound
        );
    }

    /// V27 and V29, the half that needs no database: under `enforce` the readable check runs
    /// before `choose`, so an unreachable org database ends `Unavailable` where `choose` alone
    /// would answer `NotSupported`, and no engine is called.
    #[tokio::test]
    async fn gate_statement_asks_readable_before_choose_and_the_engine() {
        let fake = engine(true);
        let service = service_in(
            AuthMode::Enforce,
            vec![lake("a"), lake("b")],
            Arc::clone(&fake),
        );
        let mut asked = request("EXPLAIN SELECT * FROM a JOIN b ON TRUE");
        asked.principal = Principal::user("ana", false).expect("an id");
        assert_eq!(
            error(service.statement(asked.clone(), WAIT).await.result),
            TableError::Unavailable {
                retry_after: Duration::from_secs(9)
            }
        );
        asked.statement = "SELECT * FROM a JOIN b ON TRUE".to_owned();
        assert!(matches!(
            error(service.statement(asked, WAIT).await.result),
            TableError::Unavailable { .. }
        ));
        assert!(fake.seen.lock().unwrap().is_empty());
    }

    /// A CTE alias named like a table the caller may not read answers as an unknown alias does:
    /// under `enforce` the readable check runs first, so no `SqlSyntax` shows the table.
    #[tokio::test]
    async fn gate_cte_alias_named_like_a_table_does_not_show_it_before_the_readable_check() {
        let fake = engine(true);
        let service = service_in(
            AuthMode::Enforce,
            vec![operational("acme", "c", false)],
            Arc::clone(&fake),
        );
        let mut named = request("WITH c AS (SELECT 1) SELECT * FROM c");
        named.principal = Principal::user("ana", false).expect("an id");
        let mut unknown = named.clone();
        unknown.statement = "WITH zz AS (SELECT 1) SELECT * FROM zz".to_owned();

        let (named, unknown) = (
            error(service.statement(named, WAIT).await.result),
            error(service.statement(unknown, WAIT).await.result),
        );

        assert_eq!(named, unknown);
        assert!(matches!(named, TableError::Unavailable { .. }), "{named:?}");
    }

    #[tokio::test]
    async fn the_row_limit_may_not_exceed_max_rows() {
        let service = service(vec![lake("l")], engine(true));
        let mut over = request("SELECT * FROM l");
        over.row_limit = Some(Bounds::default().max_rows + 1);
        assert!(matches!(
            error(service.statement(over, WAIT).await.result),
            TableError::InvalidQuery {
                fault: QueryFault::LimitExceeded { .. }
            }
        ));
    }

    #[tokio::test]
    async fn a_second_flight_statement_of_one_org_is_unavailable_and_a_postgres_one_spends_no_permit()
     {
        let fake = engine(false);
        // One permit and no wait: the shape before LR6, so the refusal is immediate.
        let service = Arc::new(service_bounded(
            AuthMode::Off,
            vec![lake("l"), operational("acme", "c", false)],
            Arc::clone(&fake),
            Bounds {
                unavailable_retry_after: Duration::from_secs(9),
                flight_statements_per_org: 1,
                flight_permit_wait: Duration::ZERO,
                ..Bounds::default()
            },
        ));
        let first = {
            let service = Arc::clone(&service);
            tokio::spawn(async move {
                service
                    .statement(request("SELECT * FROM l"), WAIT)
                    .await
                    .result
            })
        };
        fake.started.notified().await;
        assert_eq!(
            error(
                service
                    .statement(request("SELECT * FROM l"), WAIT)
                    .await
                    .result
            ),
            TableError::Unavailable {
                retry_after: Duration::from_secs(9)
            }
        );
        assert_eq!(
            fake.calls.available_permits(),
            1,
            "the refused one never reached the engine"
        );
        fake.gate.add_permits(1);
        assert!(first.await.unwrap().is_ok());
        // Postgres-only: fails on its missing secret, and must leave the permit free.
        let _ = service
            .statement(request("SELECT * FROM c"), WAIT)
            .await
            .result;
        fake.gate.add_permits(10);
        assert!(
            service
                .statement(request("SELECT * FROM l"), WAIT)
                .await
                .result
                .is_ok()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn traced_service_statement_that_times_out_after_the_check_keeps_its_tables() {
        let service = service(vec![lake("orders"), lake("events")], engine(false));

        let stated = service
            .statement(request("SELECT a FROM orders JOIN events ON TRUE"), WAIT)
            .await;

        assert_eq!(
            error(stated.result),
            TableError::Unavailable {
                retry_after: Duration::from_secs(9)
            }
        );
        assert_eq!(
            stated.tables,
            [TableName::new("orders"), TableName::new("events")]
        );
    }

    #[tokio::test]
    async fn traced_service_statement_names_tables_only_once_the_check_passed() {
        let tables = vec![lake("l"), operational("acme", "c", false)];
        let open = service(tables.clone(), engine(true));
        let later = open
            .statement(request("SELECT * FROM l JOIN c ON TRUE"), WAIT)
            .await;
        assert!(later.result.is_err(), "unmirrored");
        assert_eq!(later.tables, [TableName::new("l"), TableName::new("c")]);

        let unknown = open
            .statement(request("SELECT * FROM l JOIN payroll ON TRUE"), WAIT)
            .await;
        assert!(unknown.tables.is_empty(), "{:?}", unknown.tables);

        let gated = service_in(AuthMode::Enforce, tables, engine(true));
        let mut asked = request("SELECT * FROM l");
        asked.principal = Principal::user("ana", false).expect("an id");
        let unchecked = gated.statement(asked, WAIT).await;
        assert!(unchecked.result.is_err(), "no org database");
        assert!(unchecked.tables.is_empty(), "{:?}", unchecked.tables);
    }
}
