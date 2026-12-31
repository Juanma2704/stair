// SPDX-License-Identifier: Apache-2.0
//! Where the Table API stores its execution log entries (P21.1 PD2): the org database for an
//! Operational log, the org's change log for a Lake one.

use std::sync::Arc;

use async_trait::async_trait;
use stair_runlog::{EntryKind, LogSink, Stamped, StoreError};
use stair_table::{
    Bounds, ChangeLogs, OrgDatabases, OrgId, Principal, ResolvedTable, TableError, TableShape,
    TxnMode,
};

use crate::directory::{GrpcDirectory, LogTable, Upstream};

pub(crate) struct TableApiLogSink<U> {
    directory: Arc<GrpcDirectory<U>>,
    orgs: Arc<OrgDatabases>,
    change_logs: Arc<dyn ChangeLogs>,
    bounds: Bounds,
}

impl<U: Upstream> TableApiLogSink<U> {
    pub(crate) fn new(
        directory: Arc<GrpcDirectory<U>>,
        orgs: Arc<OrgDatabases>,
        change_logs: Arc<dyn ChangeLogs>,
        bounds: Bounds,
    ) -> Self {
        Self {
            directory,
            orgs,
            change_logs,
            bounds,
        }
    }

    async fn insert(&self, org: &OrgId, batch: Vec<Stamped>) -> Result<(), StoreError> {
        let caller = Principal::service("runlog", false).expect("`runlog` fits the id rule");
        let batch: Arc<[Stamped]> = batch.into();
        // `runlog::insert` keeps its own BEGIN and COMMIT: the worker calls it on a bare session,
        // where `execute_statement` needs them. Inside `in_org`, Postgres warns twice per batch.
        self.orgs
            .in_org(
                org,
                &caller,
                &self.bounds,
                TxnMode::ReadCommitted,
                async move |db| {
                    let batch = Arc::clone(&batch);
                    Ok::<_, TableError>(stair_runlog::insert(db, &batch).await)
                },
            )
            .await
            .map_err(failed)?
            .map_err(failed)
    }

    async fn append(&self, table: &ResolvedTable, batch: &[Stamped]) -> Result<(), StoreError> {
        let TableShape::Lake { stream, .. } = &table.shape else {
            return Err(StoreError::Failed("the log is not a Lake table".into()));
        };
        let records = stair_runlog::records(table.org.as_str(), batch).map_err(failed)?;
        let log = self.change_logs.log_for(table).await.map_err(failed)?;
        let appended: Result<Vec<_>, _> = log.append(stream, &records).await.into_iter().collect();
        appended.map(drop).map_err(failed)
    }
}

fn failed(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::Failed(Box::new(error))
}

#[async_trait]
impl<U: Upstream> LogSink for TableApiLogSink<U> {
    async fn store(&self, org: &str, mut batch: Vec<Stamped>) -> Result<(), StoreError> {
        let org = OrgId::new(org);
        let (table, traces) = match self.directory.log_table(&org).await.map_err(failed)? {
            LogTable::Ready { table, traces } => (table, traces),
            LogTable::Missing => return Err(StoreError::NoTable),
            LogTable::LakeOff => return Err(StoreError::LakeOff),
        };
        // PD2: the switch is applied here, so a push does no I/O. Not a counted drop.
        if !traces {
            batch.retain(|stamped| {
                !matches!(stamped.entry.kind, EntryKind::Read | EntryKind::Write)
            });
            if batch.is_empty() {
                return Ok(());
            }
        }
        match table.shape {
            TableShape::Operational { .. } => self.insert(&org, batch).await,
            TableShape::Lake { .. } | TableShape::View { .. } => self.append(&table, &batch).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::Extension;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use futures::StreamExt;
    use stair_bridge::provision::{OrgRoles, org_db_secret};
    use stair_bridge::{PgConfig, Secret, SecretError, SecretSource};
    use stair_control::pb::control as pb;
    use stair_log::{LogRead, MemLog, Partition, ReadFrom};
    use stair_runlog::{Entry, EntryKind, ErrorCode, Name, Origin, Outcome, RunLog, TraceContext};
    use stair_table::{AuthMode, LogFormat, OrgDbSecrets, SecretRef, TableService};
    use tokio::sync::oneshot;
    use tonic::Status;
    use tower::ServiceExt;

    use super::*;
    use crate::config::Limits;
    use crate::logs::SharedLog;
    use crate::rest::stage::Stage;
    use crate::rest::{AppState, router};

    const STREAM: &str = "stair.acme.lake.log";

    /// A controller that answers every `GetStairTable` the same way.
    struct Answers(Result<pb::StairTable, tonic::Code>);

    #[async_trait]
    impl Upstream for Answers {
        async fn get(
            &self,
            _: pb::GetStairTableRequest,
        ) -> Result<pb::GetStairTableResponse, Status> {
            match &self.0 {
                Ok(table) => Ok(pb::GetStairTableResponse {
                    answer: Some(pb::get_stair_table_response::Answer::Table(table.clone())),
                }),
                Err(code) => Err(Status::new(*code, "scripted")),
            }
        }

        async fn list(
            &self,
            _: pb::ListStairTablesRequest,
        ) -> Result<pb::ListStairTablesResponse, Status> {
            Err(Status::unimplemented("not listed"))
        }
    }

    fn log_answer(shape: pb::stair_table::Shape) -> pb::StairTable {
        pb::StairTable {
            engine_owned: true,
            traces: false,
            table_id: stair_runlog::table_id("acme").to_vec(),
            physical: "log".to_owned(),
            definition_version: 1,
            schema_revision: 1,
            columns: Vec::new(),
            key: Vec::new(),
            write_mode: "append_only".to_owned(),
            barrier_open: false,
            read_only: false,
            catalog_revision: 1,
            org_db_secret_ref: org_db_secret("acme").as_str().to_owned(),
            reader_secret: None,
            shape: Some(shape),
        }
    }

    fn lake_shape() -> pb::stair_table::Shape {
        let layout = stair_runlog::layout(stair_runlog::table_id("acme"));
        let columns = stair_runlog::COLUMNS
            .iter()
            .zip(1_u32..)
            .map(|((_, ty, nullable), id)| pb::LakeColumnWire {
                id,
                ty: format!("{ty:?}").to_lowercase(),
                nullable: *nullable,
                added_in: layout.revision().get(),
                dropped_in: None,
            })
            .collect();
        pb::stair_table::Shape::Lake(pb::LakeShape {
            producer: "unspecified".to_owned(),
            table: None,
            stream: STREAM.to_owned(),
            sink_writer: "w".to_owned(),
            layout: Some(pb::LakeLayoutWire {
                revision: 1,
                columns,
                key: Vec::new(),
                record_id_inputs: Vec::new(),
            }),
        })
    }

    fn operational_shape() -> pb::stair_table::Shape {
        pb::stair_table::Shape::Operational(pb::OperationalShape {
            relation: Some(pb::PgRelationRef {
                schema: "stair_meta".to_owned(),
                table: stair_runlog::RELATION.to_owned(),
            }),
            mirror: None,
            synced: false,
        })
    }

    fn sink(
        answer: Result<pb::StairTable, tonic::Code>,
        orgs: Arc<OrgDatabases>,
        log: &Arc<MemLog>,
    ) -> TableApiLogSink<Answers> {
        TableApiLogSink::new(
            Arc::new(GrpcDirectory::new(
                Answers(answer),
                Duration::from_secs(60),
                Duration::from_secs(60),
            )),
            orgs,
            Arc::new(SharedLog::new(Arc::clone(log) as _, LogFormat::MEM_1)),
            Bounds::default(),
        )
    }

    fn no_database() -> Arc<OrgDatabases> {
        Arc::new(OrgDatabases::new(SecretSource::from_env(), AuthMode::Off))
    }

    fn batch(log: &RunLog) {
        log.record(
            "acme",
            Entry {
                kind: EntryKind::Function,
                name: Name::new("place_order").expect("name"),
                step: None,
                outcome: Outcome::Failed(ErrorCode::Constraint),
                duration: Duration::from_millis(40),
                rows: None,
                run_id: None,
                caller: None,
                origin: Origin::default(),
            },
        );
    }

    /// The batch `record` would hand the sink.
    async fn stamped() -> Vec<Stamped> {
        #[derive(Default)]
        struct Keep(std::sync::Mutex<Vec<Stamped>>);
        #[async_trait]
        impl LogSink for Keep {
            async fn store(&self, _: &str, batch: Vec<Stamped>) -> Result<(), StoreError> {
                self.0.lock().expect("kept").extend(batch);
                Ok(())
            }
        }
        let keep = Arc::new(Keep::default());
        let (log, flusher) = RunLog::new(Arc::clone(&keep) as Arc<dyn LogSink>);
        batch(&log);
        flusher.run(std::future::ready(())).await;
        let kept = keep.0.lock().expect("kept").clone();
        assert_eq!(kept.len(), 1);
        kept
    }

    #[tokio::test]
    async fn runlog_no_table_and_lake_off_are_their_own_drop_reasons() {
        let log = Arc::new(MemLog::new(1));
        let missing = sink(Err(tonic::Code::NotFound), no_database(), &log);
        let off = sink(Err(tonic::Code::FailedPrecondition), no_database(), &log);
        let down = sink(Err(tonic::Code::Unavailable), no_database(), &log);

        let batch = stamped().await;

        assert!(matches!(
            missing.store("acme", batch.clone()).await,
            Err(StoreError::NoTable)
        ));
        assert!(matches!(
            off.store("acme", batch.clone()).await,
            Err(StoreError::LakeOff)
        ));
        assert!(matches!(
            down.store("acme", batch).await,
            Err(StoreError::Failed(_))
        ));
    }

    #[tokio::test]
    async fn runlog_a_lake_log_appends_one_record_per_entry_to_its_stream() {
        let log = Arc::new(MemLog::new(1));
        let stream = log.create_stream(STREAM);
        let lake = sink(Ok(log_answer(lake_shape())), no_database(), &log);

        lake.store("acme", stamped().await).await.expect("stored");

        let record = log
            .read(&stream, Partition::new(0), ReadFrom::Start)
            .await
            .expect("read")
            .next()
            .await
            .expect("one record")
            .expect("record");
        assert!(record.value.is_some(), "a put");
    }

    #[tokio::test]
    async fn runlog_a_refused_append_fails_the_batch() {
        // No stream: the log refuses the append.
        let lake = sink(
            Ok(log_answer(lake_shape())),
            no_database(),
            &Arc::new(MemLog::new(1)),
        );

        let stored = lake.store("acme", stamped().await).await;

        assert!(matches!(stored, Err(StoreError::Failed(_))), "{stored:?}");
    }

    #[tokio::test]
    async fn traced_entry_reads_and_writes_are_stored_only_with_traces_on() {
        let mut batch = Vec::new();
        for kind in [EntryKind::Read, EntryKind::Write, EntryKind::Function] {
            let mut one = stamped().await;
            one[0].entry.kind = kind;
            batch.append(&mut one);
        }
        for (traces, kinds, kept) in [(true, 3, 3), (false, 3, 1), (false, 2, 0)] {
            let log = Arc::new(MemLog::new(1));
            let stream = log.create_stream(STREAM);
            let answer = pb::StairTable {
                traces,
                ..log_answer(lake_shape())
            };
            let lake = sink(Ok(answer), no_database(), &log);

            lake.store("acme", batch[..kinds].to_vec())
                .await
                .expect("stored");

            let mut records = log
                .read(&stream, Partition::new(0), ReadFrom::Start)
                .await
                .expect("read");
            let mut stored = 0;
            while let Ok(Some(_)) =
                tokio::time::timeout(Duration::from_millis(100), records.next()).await
            {
                stored += 1;
            }
            assert_eq!(stored, kept, "traces {traces}, {kinds} entries");
        }
    }

    /// Every org database is the one test database.
    struct OneDatabase(String);

    #[async_trait]
    impl OrgDbSecrets for OneDatabase {
        async fn url(&self, _: &SecretRef) -> Result<Secret<String>, SecretError> {
            Ok(Secret::new(self.0.clone()))
        }

        fn refused(&self, _: &SecretRef) {}
    }

    /// V3: a log created with eleven columns gains the three, and takes both writers.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn live_runlog_trace_an_eleven_column_log_gains_the_three_columns() {
        let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
            return;
        };
        let database = format!("runlog_trace_{}", std::process::id());
        let server = PgConfig::from_url(&url).expect("url");
        let mut admin = server.connect().await.expect("server");
        admin
            .execute(&format!("CREATE DATABASE {database}"))
            .await
            .expect("database");
        let mut config = PgConfig::from_url(&url).expect("url");
        config.database.clone_from(&database);
        let user = config.user.clone();
        let database_url = url
            .rsplit_once('/')
            .map(|(base, _)| format!("{base}/{database}"))
            .expect("a database URL");
        let mut org_db = config.connect().await.expect("org database");
        org_db
            .ensure_table_api_request()
            .await
            .expect("request table");
        org_db
            .execute(
                "CREATE TABLE stair_meta.run_log (id text NOT NULL, time timestamptz NOT NULL, \
                 kind text NOT NULL, name text NOT NULL, status text NOT NULL, \
                 duration_ms bigint NOT NULL, code text, message text, row_count bigint, \
                 run_id text, caller text)",
            )
            .await
            .expect("the old relation");
        let old_insert = "INSERT INTO stair_meta.run_log (id, time, kind, name, status, \
                          duration_ms, code, message, row_count, run_id, caller) VALUES \
                          ('old', now(), 'function', 'f', 'ok', 1, NULL, NULL, NULL, NULL, NULL)";
        let orgs = Arc::new(OrgDatabases::new(OneDatabase(database_url), AuthMode::Off));
        let memory = Arc::new(MemLog::new(1));
        let operational = sink(Ok(log_answer(operational_shape())), orgs, &memory);
        let mut traced = stamped().await;
        traced[0].entry.origin = Origin {
            trace: TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
            key_owner: Some("user:bo".to_owned()),
        };

        // Before the statements, an insert that names the new columns loses its batch.
        let early = operational.store("acme", traced.clone()).await;
        assert!(matches!(early, Err(StoreError::Failed(_))), "{early:?}");

        let roles = OrgRoles {
            owner: user.clone(),
            writer: user.clone(),
            table_api: user,
        };
        let statements = stair_runlog::org_statements(&roles).expect("statements");
        for statement in statements.iter().chain(&statements) {
            org_db.execute(statement.sql()).await.expect("run_log");
        }
        operational.store("acme", traced).await.expect("stored");
        org_db.execute(old_insert).await.expect("an old writer");

        let traced_rows = org_db
            .query_i64(
                "SELECT count(*) FROM stair_meta.run_log \
                 WHERE trace_id = '4bf92f3577b34da6a3ce929d0e0e4736' \
                 AND caller_span_id = '00f067aa0ba902b7' AND key_owner = 'user:bo'",
            )
            .await
            .expect("count");
        assert_eq!(traced_rows, 1);
        let untraced_rows = org_db
            .query_i64(
                "SELECT count(*) FROM stair_meta.run_log WHERE id = 'old' \
                 AND trace_id IS NULL AND caller_span_id IS NULL AND key_owner IS NULL",
            )
            .await
            .expect("count");
        assert_eq!(untraced_rows, 1);

        org_db.close().await;
        admin
            .execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
            .await
            .expect("drop database");
    }

    /// V3 and V8 end to end: the real function route, this sink and a real Postgres.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn live_runlog_admitted_calls_are_stored_once_without_their_text() {
        const MARKER: &str = "s3cret-marker";
        let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
            return;
        };
        let database = format!("runlog_api_{}", std::process::id());
        let server = PgConfig::from_url(&url).expect("url");
        let mut admin = server.connect().await.expect("server");
        admin
            .execute(&format!("CREATE DATABASE {database}"))
            .await
            .expect("database");
        let mut config = PgConfig::from_url(&url).expect("url");
        config.database.clone_from(&database);
        let user = config.user.clone();
        let database_url = url
            .rsplit_once('/')
            .map(|(base, _)| format!("{base}/{database}"))
            .expect("a database URL");
        let mut org_db = config.connect().await.expect("org database");
        org_db
            .ensure_table_api_request()
            .await
            .expect("request table");
        let roles = OrgRoles {
            owner: user.clone(),
            writer: user.clone(),
            table_api: user,
        };
        for statement in stair_runlog::org_statements(&roles).expect("statements") {
            org_db.execute(statement.sql()).await.expect("run_log");
        }
        for sql in [
            "CREATE SCHEMA stair_fn",
            "CREATE FUNCTION stair_fn.place_order(item text) RETURNS bigint LANGUAGE sql \
             VOLATILE AS 'SELECT pg_sleep(0.3); SELECT item::bigint'",
        ] {
            org_db.execute(sql).await.expect(sql);
        }

        let orgs = Arc::new(OrgDatabases::new(OneDatabase(database_url), AuthMode::Off));
        let memory = Arc::new(MemLog::new(1));
        let (run_log, flusher) = RunLog::new(Arc::new(sink(
            Ok(log_answer(operational_shape())),
            Arc::clone(&orgs),
            &memory,
        )));
        let (stop, stopped) = oneshot::channel::<()>();
        let flushing = tokio::spawn(flusher.run(async move {
            let _ = stopped.await;
        }));
        let service = TableService::new(
            Arc::new(GrpcDirectory::new(
                Answers(Err(tonic::Code::NotFound)),
                Duration::from_secs(1),
                Duration::from_secs(1),
            )),
            Arc::new(SharedLog::new(memory, LogFormat::MEM_1)),
            orgs,
            None,
            Bounds::default(),
            Duration::from_secs(1),
        );
        let app = router(AppState {
            service: Arc::new(service),
            limits: Arc::new(Limits::default()),
            stage: Stage::V1,
            auth_mode: AuthMode::Off,
        })
        .layer(Extension(run_log));
        let call = |name: &str, body: String| {
            let request = Request::post(format!("/v1/orgs/acme/functions/{name}"))
                .header("content-type", "application/json")
                .body(Body::from(body))
                .expect("request");
            app.clone().oneshot(request)
        };

        let ok = call("place_order", r#"{"item":"7"}"#.to_owned()).await;
        assert_eq!(ok.expect("reply").status(), StatusCode::OK);
        // Postgres quotes the argument in its error message.
        let failed = call("place_order", format!(r#"{{"item":"{MARKER}"}}"#)).await;
        assert_eq!(failed.expect("reply").status(), StatusCode::BAD_REQUEST);
        let unknown = call("absent", String::new()).await;
        assert_eq!(unknown.expect("reply").status(), StatusCode::NOT_FOUND);
        // The client hangs up while the function sleeps.
        let hung_up = tokio::time::timeout(
            Duration::from_millis(100),
            call("place_order", r#"{"item":"8"}"#.to_owned()),
        )
        .await;
        assert!(hung_up.is_err(), "the call outlives the client");
        tokio::time::sleep(Duration::from_secs(1)).await;
        stop.send(()).expect("running");
        flushing.await.expect("flusher");

        let rows = org_db
            .query_i64("SELECT count(*) FROM stair_meta.run_log")
            .await
            .expect("count");
        assert_eq!(rows, 3, "two succeeded, one failed, none for `absent`");
        let failed_rows = org_db
            .query_i64(
                "SELECT count(*) FROM stair_meta.run_log \
                 WHERE status = 'failed' AND code = 'invalid_input' AND caller = 'org:acme'",
            )
            .await
            .expect("count");
        assert_eq!(failed_rows, 1);
        let marked = org_db
            .query_i64(&format!(
                "SELECT count(*) FROM stair_meta.run_log r WHERE r::text LIKE '%{MARKER}%'"
            ))
            .await
            .expect("count");
        assert_eq!(marked, 0);

        org_db.close().await;
        admin
            .execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
            .await
            .expect("drop database");
    }
}
