// SPDX-License-Identifier: Apache-2.0
//! The only producer of `read` and `write` entries (P21.3 D7).

use std::time::Duration;

use axum::http::Extensions;
use stair_runlog::{Entry, EntryKind, Name, Outcome, RunLog};
use stair_table::{OrgId, Principal, Privilege, Refusal, TableError, TableName, TableService};

use crate::auth::class::by_of;
use crate::origin::RequestOrigin;
use crate::rest::function::error_code;

/// One finished request and the tables it named.
pub(crate) struct Finished<'a> {
    pub org: &'a str,
    pub caller: &'a Principal,
    pub outcome: Outcome,
    pub duration: Duration,
    pub write: bool,
    pub tables: &'a [TableName],
    pub rows: Option<u64>,
    pub named_in: Option<&'a str>,
}

fn sampled(at: &RequestOrigin) -> bool {
    at.origin.trace.is_some_and(|trace| trace.sampled)
}

/// Where a request's entries go. `None` without a log or a sampled trace.
pub(crate) fn request_log(extensions: &Extensions) -> Option<(RunLog, RequestOrigin)> {
    let at = extensions.get::<RequestOrigin>().filter(|at| sampled(at))?;
    Some((extensions.get::<RunLog>()?.clone(), at.clone()))
}

/// Leaves one entry per table. Nothing without a sampled trace. The caller has checked that
/// the request passed the permission check. No I/O.
pub(crate) fn traced(log: &RunLog, at: &RequestOrigin, call: &Finished<'_>) {
    if !sampled(at) {
        return;
    }
    let kind = if call.write {
        EntryKind::Write
    } else {
        EntryKind::Read
    };
    for table in call.tables {
        let Some(name) = Name::new(table.as_str()) else {
            continue;
        };
        let entry = Entry {
            kind,
            name,
            step: call.named_in.and_then(Name::new),
            outcome: call.outcome,
            duration: call.duration,
            rows: call.rows,
            run_id: Some(at.run_id.clone()),
            caller: Some(by_of(call.caller)),
            origin: at.origin.clone(),
        };
        log.record(call.org, entry);
    }
}

/// A table read or write that may leave an entry.
pub(crate) struct TableTrace {
    log: RunLog,
    at: RequestOrigin,
    org: OrgId,
    caller: Principal,
    table: TableName,
}

impl TableTrace {
    pub(crate) fn of(
        extensions: &Extensions,
        org: &OrgId,
        caller: &Principal,
        table: &TableName,
    ) -> Option<Self> {
        let (log, at) = request_log(extensions)?;
        Some(Self {
            log,
            at,
            org: org.clone(),
            caller: caller.clone(),
            table: table.clone(),
        })
    }

    /// Records the request if it passed the permission check (PD11): it succeeded, or its
    /// refusal is about the resolved table. An `Unavailable` one asks the gate again.
    /// `result` holds the row count.
    pub(crate) async fn finished(
        self,
        service: &TableService,
        write: bool,
        duration: Duration,
        result: Result<u64, &Refusal>,
    ) {
        let (outcome, rows) = match result {
            Ok(rows) => (Outcome::Ok, Some(rows)),
            Err(refusal) => {
                let passed = if matches!(refusal.error, TableError::Unavailable { .. }) {
                    let asked = if write {
                        Privilege::Write
                    } else {
                        Privilege::Read
                    };
                    service
                        .admitted(&self.org, &self.caller, &self.table, asked)
                        .await
                } else {
                    refusal.schema_revision.is_some()
                };
                if !passed {
                    return;
                }
                (Outcome::Failed(error_code(&refusal.error, None)), None)
            }
        };
        let finished = Finished {
            org: self.org.as_str(),
            caller: &self.caller,
            outcome,
            duration,
            write,
            tables: std::slice::from_ref(&self.table),
            rows,
            named_in: None,
        };
        traced(&self.log, &self.at, &finished);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::{Extension, Router};
    use stair_bridge::SecretSource;
    use stair_control::pb::control as pb;
    use stair_log::{LogAppend, MemLog};
    use stair_runlog::{ErrorCode, LogSink, Origin, RunId, Stamped, StoreError, TraceContext};
    use stair_table::{
        AuthMode, Bounds, ChangeLogs, LakeColumnInfo, LakeEngine, LakePage, LakeSelect, LogFormat,
        OrgDatabases, ResolvedTable,
    };
    use tonic::Status;
    use tower::ServiceExt;

    use super::*;
    use crate::config::Limits;
    use crate::directory::{GrpcDirectory, Upstream};
    use crate::logs::SharedLog;
    use crate::rest::stage::Stage;
    use crate::rest::{AppState, router};

    const TRACE: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const STREAM: &str = "stair.acme.lake.events";

    /// `orders` and `lines` are Operational tables, `totals` a view and `events` a
    /// Lake table.
    struct Tables;

    fn operational(table: &str) -> pb::stair_table::Shape {
        pb::stair_table::Shape::Operational(pb::OperationalShape {
            relation: Some(pb::PgRelationRef {
                schema: "public".to_owned(),
                table: table.to_owned(),
            }),
            mirror: None,
            synced: false,
        })
    }

    #[async_trait]
    impl Upstream for Tables {
        async fn get(
            &self,
            request: pb::GetStairTableRequest,
        ) -> Result<pb::GetStairTableResponse, Status> {
            let shape = match request.table.as_str() {
                name @ ("orders" | "lines") => operational(name),
                "totals" => pb::stair_table::Shape::View(pb::ViewShape {
                    table: Some(pb::LakeTableRef {
                        namespace: "acme".to_owned(),
                        table: "totals".to_owned(),
                    }),
                }),
                "events" => pb::stair_table::Shape::Lake(pb::LakeShape {
                    producer: "unspecified".to_owned(),
                    table: None,
                    stream: STREAM.to_owned(),
                    sink_writer: "w".to_owned(),
                    layout: Some(pb::LakeLayoutWire {
                        revision: 1,
                        columns: vec![pb::LakeColumnWire {
                            id: 1,
                            ty: "bigint".to_owned(),
                            nullable: false,
                            added_in: 1,
                            dropped_in: None,
                        }],
                        key: Vec::new(),
                        record_id_inputs: Vec::new(),
                    }),
                }),
                _ => return Err(Status::not_found("no table")),
            };
            let table = pb::StairTable {
                engine_owned: false,
                traces: false,
                table_id: vec![1; 16],
                physical: request.table,
                definition_version: 1,
                schema_revision: 1,
                columns: vec![pb::StairTableColumn {
                    id: 1,
                    name: "id".to_owned(),
                    data_type: "bigint".to_owned(),
                    nullable: false,
                }],
                key: Vec::new(),
                write_mode: "append_only".to_owned(),
                barrier_open: false,
                read_only: false,
                catalog_revision: 1,
                org_db_secret_ref: "STAIR_TRACED_TEST_NO_SECRET".to_owned(),
                reader_secret: None,
                shape: Some(shape),
            };
            Ok(pb::GetStairTableResponse {
                answer: Some(pb::get_stair_table_response::Answer::Table(table)),
            })
        }

        async fn list(
            &self,
            _: pb::ListStairTablesRequest,
        ) -> Result<pb::ListStairTablesResponse, Status> {
            Err(Status::unimplemented("not listed"))
        }
    }

    /// Every read returns three rows.
    struct ThreeRows;

    #[async_trait]
    impl LakeEngine for ThreeRows {
        async fn read(&self, _: &OrgId, _: &LakeSelect) -> Result<LakePage, TableError> {
            Ok(LakePage {
                rows: 3,
                body: "[]".to_owned(),
            })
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

    /// A change log that takes `.0` to open.
    struct Slow(Duration, SharedLog);

    #[async_trait]
    impl ChangeLogs for Slow {
        async fn log_for(&self, table: &ResolvedTable) -> Result<Arc<dyn LogAppend>, TableError> {
            tokio::time::sleep(self.0).await;
            self.1.log_for(table).await
        }

        fn format(&self) -> LogFormat {
            self.1.format()
        }
    }

    #[derive(Default)]
    struct Kept(Mutex<Vec<Entry>>);

    #[async_trait]
    impl LogSink for Kept {
        async fn store(&self, _: &str, batch: Vec<Stamped>) -> Result<(), StoreError> {
            let mut kept = self.0.lock().expect("kept");
            kept.extend(batch.into_iter().map(|stamped| stamped.entry));
            Ok(())
        }
    }

    /// The data routes under `AUTH_MODE=off` with a sampled or other origin, and what they
    /// logged. No org database is reachable.
    async fn entries_of(
        traceparent: &str,
        append_takes: Duration,
        requests: impl AsyncFnOnce(Router),
    ) -> Vec<Entry> {
        let memory = Arc::new(MemLog::new(1));
        memory.create_stream(STREAM);
        let service = TableService::new(
            Arc::new(GrpcDirectory::new(
                Tables,
                Duration::from_secs(60),
                Duration::from_secs(60),
            )),
            Arc::new(Slow(append_takes, SharedLog::new(memory, LogFormat::MEM_1))),
            Arc::new(OrgDatabases::new(SecretSource::from_env(), AuthMode::Off)),
            Some(Arc::new(ThreeRows)),
            Bounds::default(),
            Duration::from_secs(60),
        );
        let kept = Arc::new(Kept::default());
        let (log, flusher) = RunLog::new(Arc::clone(&kept) as _);
        let at = RequestOrigin {
            origin: Origin {
                trace: TraceContext::parse(traceparent),
                key_owner: Some("user:ana".to_owned()),
            },
            run_id: RunId::new("run-1").expect("id"),
        };
        let app = router(AppState {
            service: Arc::new(service),
            limits: Arc::new(Limits::default()),
            stage: Stage::V1,
            auth_mode: AuthMode::Off,
        })
        .layer(Extension(log))
        .layer(Extension(at));
        requests(app).await;
        flusher.run(std::future::ready(())).await;
        std::mem::take(&mut *kept.0.lock().expect("kept"))
    }

    fn get(uri: &str) -> Request<Body> {
        Request::get(uri).body(Body::empty()).expect("request")
    }

    fn post(uri: &str, body: &str) -> Request<Body> {
        Request::post(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_owned()))
            .expect("request")
    }

    async fn status(app: &Router, request: Request<Body>) -> StatusCode {
        app.clone().oneshot(request).await.expect("served").status()
    }

    const EVENTS: &str = "/v1/orgs/acme/tables/events";
    const TOTALS: &str = "/v1/orgs/acme/tables/totals";
    const ORDERS: &str = "/v1/orgs/acme/tables/orders";

    type Seen<'a> = (EntryKind, &'a str, Outcome, Option<u64>);

    fn seen(entries: &[Entry]) -> Vec<Seen<'_>> {
        entries
            .iter()
            .map(|entry| (entry.kind, entry.name.as_str(), entry.outcome, entry.rows))
            .collect()
    }

    #[tokio::test]
    async fn traced_entry_a_table_request_leaves_one_with_its_rows() {
        let entries = entries_of(TRACE, Duration::ZERO, async |app| {
            assert_eq!(status(&app, get(TOTALS)).await, StatusCode::OK);
            let rows = r#"[{"id":1},{"id":2}]"#;
            assert!(status(&app, post(EVENTS, rows)).await.is_success());
        })
        .await;
        // The two kinds share one buffer, so they arrive in order.
        assert_eq!(
            seen(&entries),
            [
                (EntryKind::Read, "totals", Outcome::Ok, Some(3)),
                (EntryKind::Write, "events", Outcome::Ok, Some(2)),
            ]
        );
        for entry in &entries {
            assert_eq!(entry.caller.as_deref(), Some("org:acme"));
            assert_eq!(entry.run_id, RunId::new("run-1"));
            assert_eq!(entry.origin.key_owner.as_deref(), Some("user:ana"));
            assert_eq!(entry.step, None);
        }
    }

    /// PD11: a failure after the check is recorded, one before it is not.
    #[tokio::test]
    async fn traced_entry_only_a_request_that_passed_the_check_is_recorded() {
        let entries = entries_of(TRACE, Duration::ZERO, async |app| {
            let missing = get("/v1/orgs/acme/tables/payroll");
            assert_eq!(status(&app, missing).await, StatusCode::NOT_FOUND);
            let mut stale = get(TOTALS);
            stale
                .headers_mut()
                .insert("stair-schema-revision", "9".parse().expect("value"));
            assert!(!status(&app, stale).await.is_success());
            // No org database: `Unavailable`, and `admitted` says the caller passed.
            let down = status(&app, get(ORDERS)).await;
            assert_eq!(down, StatusCode::SERVICE_UNAVAILABLE);
        })
        .await;
        assert_eq!(
            seen(&entries),
            [
                (
                    EntryKind::Read,
                    "totals",
                    Outcome::Failed(ErrorCode::Internal),
                    None
                ),
                (
                    EntryKind::Read,
                    "orders",
                    Outcome::Failed(ErrorCode::Unavailable),
                    None
                ),
            ]
        );
    }

    #[tokio::test]
    async fn traced_entry_a_statement_leaves_one_read_per_table() {
        let entries = entries_of(TRACE, Duration::ZERO, async |app| {
            let sql = r#"{"statement":"SELECT * FROM orders JOIN lines ON TRUE"}"#;
            let answer = status(&app, post("/v1/orgs/acme/statements", sql)).await;
            assert_eq!(answer, StatusCode::SERVICE_UNAVAILABLE);
        })
        .await;
        let mut names: Vec<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
        names.sort_unstable();
        assert_eq!(names, ["lines", "orders"]);
        for entry in &entries {
            assert_eq!(entry.kind, EntryKind::Read);
            assert_eq!(entry.rows, None);
            assert_eq!(entry.outcome, Outcome::Failed(ErrorCode::Unavailable));
            assert_eq!(entry.step, Name::new("a statement"));
            assert_eq!(entry.run_id, RunId::new("run-1"));
        }
    }

    /// PD-RD6: the client hangs up while the append is still opening its log.
    #[tokio::test(start_paused = true)]
    async fn traced_entry_a_write_is_recorded_after_its_client_leaves() {
        let entries = entries_of(TRACE, Duration::from_secs(1), async |app| {
            let write = app.clone().oneshot(post(EVENTS, r#"[{"id":1}]"#));
            let left = tokio::time::timeout(Duration::from_millis(100), write).await;
            assert!(left.is_err(), "the write outlives the client");
            tokio::time::sleep(Duration::from_secs(2)).await;
        })
        .await;
        assert_eq!(
            seen(&entries),
            [(EntryKind::Write, "events", Outcome::Ok, Some(1))]
        );
    }

    #[tokio::test]
    async fn traced_entry_needs_a_sampled_trace() {
        let unsampled = TRACE.replace("-01", "-00");
        for traceparent in ["", unsampled.as_str()] {
            let entries = entries_of(traceparent, Duration::ZERO, async |app| {
                assert_eq!(status(&app, get(TOTALS)).await, StatusCode::OK);
                let sql = r#"{"statement":"SELECT * FROM orders"}"#;
                status(&app, post("/v1/orgs/acme/statements", sql)).await;
                assert!(
                    status(&app, post(EVENTS, r#"[{"id":1}]"#))
                        .await
                        .is_success()
                );
            })
            .await;
            assert_eq!(entries, [], "{traceparent:?}");
        }
    }
}
