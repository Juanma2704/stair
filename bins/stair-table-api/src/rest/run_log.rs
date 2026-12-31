// SPDX-License-Identifier: Apache-2.0
//! `GET` and `POST /v1/orgs/{org}/logs` (P21.1 D6, D7): the execution log's one read route, and
//! where the integration layer posts its entries.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body as HttpBody, to_bytes};
use axum::extract::{Path, Request, State};
use axum::http::Method as HttpMethod;
use axum::http::request::Parts;
use axum::response::Response;
use axum::routing::any;
use serde::Deserialize;
use stair_metrics::Edition;
use stair_org::names::TableLabel;
use stair_runlog::{Entry, EntryKind, ErrorCode, Name, Origin, Outcome, RunId, RunLog};
use stair_table::{
    AuthMode, CmpKind, Expr, Method, Op, OrderItem, OrgId, OrgRole, Principal, Query, QueryFault,
    ReadRequest, Refusal, RetryClass, TableError, TableName, TableService,
};

use super::body::too_large;
use super::error::{
    ErrorContext, access_needs_enforce, invalid_body, log_edition, log_method_not_allowed, plain,
    to_response,
};
use super::query::{QueryLimits, parse_query};
use super::reply::{JSON_CONTENT_TYPE, page_headers, respond};
use super::{AppState, caller, path_segment, url_within_limit};
use crate::auth::class::{LOGS_PATH, classed};
use crate::directory::{GrpcDirectory, LogTable, Upstream};

const DEFAULT_LIMIT: u64 = 100;
/// How far back a read with no lower bound on `time` looks.
const WINDOW_US: i64 = 24 * 60 * 60 * 1_000_000;
/// The kinds a non-admin reads. `refused`, `read` and `write` show who touches what (A1-D2).
const OPEN_KINDS: [EntryKind; 5] = [
    EntryKind::Function,
    EntryKind::View,
    EntryKind::Source,
    EntryKind::Webhook,
    EntryKind::Sink,
];
/// Most entries in one `POST`.
const MAX_ENTRIES: usize = 100;
const EXPECTED_ENTRIES: &str = "Send a JSON array of 1 to 100 entries: kind, name, status (ok or \
    failed), duration_ms, code when failed, and optionally row_count and run_id. A webhook entry \
    names a table you may write.";

pub(crate) struct LogState<U> {
    pub(crate) app: AppState,
    pub(crate) directory: Arc<GrpcDirectory<U>>,
    pub(crate) log: RunLog,
    pub(crate) edition: Edition,
    /// `STAIR_INTEGRATIONS_EGRESS_SERVICE`. `None`: nobody posts `webhook` entries.
    pub(crate) egress_service: Option<String>,
}

pub(crate) fn routes<U: Upstream>(state: LogState<U>) -> Router {
    classed(Router::new(), LOGS_PATH, any(logs::<U>)).with_state(Arc::new(state))
}

/// `any` and a match, not `get`: axum's `get` also serves `HEAD`, which the class layer does
/// not hold to the `GET` rule.
async fn logs<U: Upstream>(
    State(state): State<Arc<LogState<U>>>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let served = match parts.method {
        HttpMethod::GET => read(&state, &parts, org).await,
        HttpMethod::POST => post(&state, &parts, body, org).await,
        _ => {
            let response = log_method_not_allowed();
            Ok(respond(response.status, response.headers, response.body))
        }
    };
    served.unwrap_or_else(|response| response)
}

fn refused(refusal: Refusal) -> Response {
    let cx = ErrorContext {
        had_idempotency_key: false,
    };
    let response = to_response(&refusal, &cx);
    respond(response.status, response.headers, response.body)
}

fn refuse(error: TableError) -> Response {
    refused(plain(error))
}

/// The org of the path and the caller the route layer verified.
fn org_and_caller(
    app: &AppState,
    parts: &Parts,
    org: String,
) -> Result<(OrgId, Principal), Refusal> {
    url_within_limit(app, parts).map_err(plain)?;
    let org = OrgId::new(path_segment(org).map_err(plain)?);
    let principal = caller(app, parts, &org).map_err(plain)?;
    Ok((org, principal))
}

/// PD3: a table read with a fixed order, a default page and a default time window.
// Both arms are the HTTP response; the `Err` one is only an early return.
#[allow(clippy::result_large_err)]
async fn read<U: Upstream>(
    state: &LogState<U>,
    parts: &Parts,
    org: String,
) -> Result<Response, Response> {
    let (org, principal) = org_and_caller(&state.app, parts, org).map_err(refused)?;
    // Under `off` there is no caller check, as for table reads.
    if state.app.auth_mode == AuthMode::Enforce && !may_read(&principal) {
        return Err(refuse(TableError::Unauthorized));
    }
    let raw = parts.uri.query().unwrap_or("");
    let mut query = log_query(raw, chrono::Utc::now().timestamp_micros()).map_err(refused)?;
    // Added beside the caller's own filters, so no `kind` filter of theirs widens it.
    if state.app.auth_mode == AuthMode::Enforce
        && !sees_admin_kinds(&state.app.service, &org, &principal)
            .await
            .map_err(refused)?
    {
        query.filter.push(Expr::Leaf {
            column: "kind".to_owned(),
            negated: false,
            op: Op::In(OPEN_KINDS.map(|kind| kind.as_str().to_owned()).into()),
        });
    }
    let mut headers = vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())];
    let table = match state.directory.log_table(&org).await.map_err(refuse)? {
        LogTable::Ready { table, .. } => table,
        LogTable::Missing => return Ok(respond(200, headers, "[]".to_owned())),
        LogTable::LakeOff => {
            let retry_after = state.app.limits.bounds.unavailable_retry_after;
            return Err(refuse(TableError::Unavailable { retry_after }));
        }
    };
    let request = ReadRequest {
        org,
        principal,
        table: table.name.clone(),
        query,
        count: false,
        expect_one: false,
        token: None,
        schema_revision: None,
    };
    let reply = state
        .app
        .service
        .read_platform(&table, &request)
        .await
        .map_err(refused)?;
    if reply.more {
        headers.extend(page_headers(
            parts.uri.path(),
            raw,
            reply.offset,
            reply.rows,
        ));
    }
    Ok(respond(200, headers, reply.body))
}

/// The callers the `OrgWriter` class admits and D7 still refuses.
fn may_read(caller: &Principal) -> bool {
    *caller != Principal::admin() && caller.via.is_none() && !is_source(caller)
}

/// A1-D2: an org admin or a superadmin.
async fn sees_admin_kinds(
    service: &TableService,
    org: &OrgId,
    caller: &Principal,
) -> Result<bool, Refusal> {
    Ok(caller.superadmin || service.org_role(org, caller).await? == Some(OrgRole::Admin))
}

/// Only a source's token carries an `src-` service name: no other token may be minted with it.
pub(crate) fn is_source(caller: &Principal) -> bool {
    caller.principal.starts_with("service:src-")
}

fn log_query(raw: &str, now_us: i64) -> Result<Query, Refusal> {
    let allowed = form_urlencoded::parse(raw.as_bytes()).all(|(key, _)| {
        matches!(
            &*key,
            "time" | "kind" | "status" | "name" | "trace_id" | "caller" | "limit" | "offset"
        )
    });
    if !allowed {
        return Err(plain(TableError::InvalidQuery {
            fault: QueryFault::UnknownOperator,
        }));
    }
    let mut query = parse_query(raw, Method::Get, &QueryLimits::default())?;
    let times = query.filter.iter().filter_map(|expr| match expr {
        Expr::Leaf {
            column,
            negated: false,
            op,
        } if column == "time" => Some(op),
        _ => None,
    });
    let bounded_below = times.clone().any(|op| {
        matches!(
            op,
            Op::Cmp(CmpKind::Gt | CmpKind::Gte | CmpKind::Eq, _) | Op::In(_)
        )
    });
    if !bounded_below {
        // A value that does not parse is left to the read, which refuses it.
        let upper = times
            .filter_map(|op| match op {
                Op::Cmp(CmpKind::Lt | CmpKind::Lte, value) => TableService::instant_micros(value),
                _ => None,
            })
            .min()
            .unwrap_or(now_us);
        query.filter.push(Expr::Leaf {
            column: "time".to_owned(),
            negated: false,
            op: Op::Cmp(CmpKind::Gte, (upper - WINDOW_US).to_string()),
        });
    }
    query.order = ["time", "id"]
        .map(|column| OrderItem {
            column: column.to_owned(),
            descending: true,
            nulls: None,
        })
        .into();
    query.page.limit.get_or_insert(DEFAULT_LIMIT);
    Ok(query)
}

/// D6: the one kind `caller` may post. Only a deployment-wide token of the egress service posts
/// `webhook` (PD6: a per-org token is never a superadmin), and only a source's token `source`.
fn posting_kind(caller: &Principal, egress_service: Option<&str>) -> Option<EntryKind> {
    if is_source(caller) {
        return Some(EntryKind::Source);
    }
    let egress_service = egress_service?;
    (caller.superadmin && caller.principal.strip_prefix("service:") == Some(egress_service))
        .then_some(EntryKind::Webhook)
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    Ok,
    Failed,
}

/// One posted entry. It has no free text, time or caller (EL-L1).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Posted {
    kind: String,
    name: String,
    status: Status,
    code: Option<String>,
    duration_ms: u64,
    row_count: Option<u64>,
    run_id: Option<String>,
}

impl Posted {
    /// `None` refuses the body: `code` goes with `failed` alone and is in the set, `name` is a
    /// table label and `run_id` a run id.
    fn entry(self, kind: EntryKind, caller: &Principal) -> Option<Entry> {
        let outcome = match (self.status, self.code) {
            (Status::Ok, None) => Outcome::Ok,
            (Status::Failed, Some(code)) => Outcome::Failed(ErrorCode::parse(&code)?),
            (Status::Ok, Some(_)) | (Status::Failed, None) => return None,
        };
        TableLabel::parse(&self.name).ok()?;
        let run_id = match self.run_id {
            Some(id) => Some(RunId::new(&id)?),
            None => None,
        };
        Some(Entry {
            kind,
            name: Name::new(&self.name)?,
            step: None,
            outcome,
            duration: Duration::from_millis(self.duration_ms),
            rows: self.row_count,
            run_id,
            caller: Some(caller.principal.clone()),
            origin: Origin::default(),
        })
    }
}

/// The five checks of the program, in order. A refused body records nothing.
#[allow(clippy::result_large_err)]
async fn post<U: Upstream>(
    state: &LogState<U>,
    parts: &Parts,
    body: HttpBody,
    org: String,
) -> Result<Response, Response> {
    if state.app.auth_mode == AuthMode::Off {
        return Err(access_needs_enforce());
    }
    if state.edition != Edition::Enterprise {
        return Err(log_edition());
    }
    let (org, principal) = org_and_caller(&state.app, parts, org).map_err(refused)?;
    let kind = posting_kind(&principal, state.egress_service.as_deref())
        .ok_or_else(|| refuse(TableError::Unauthorized))?;
    let max_body_bytes = state.app.limits.max_body_bytes;
    let bytes = to_bytes(body, max_body_bytes)
        .await
        .map_err(|_| refuse(too_large(max_body_bytes)))?;
    let posted: Vec<Posted> =
        serde_json::from_slice(&bytes).map_err(|_| invalid_body(EXPECTED_ENTRIES))?;
    if posted.iter().any(|entry| entry.kind != kind.as_str()) {
        return Err(refuse(TableError::Unauthorized));
    }
    if !(1..=MAX_ENTRIES).contains(&posted.len()) {
        return Err(invalid_body(EXPECTED_ENTRIES));
    }
    let entries: Vec<Entry> = posted
        .into_iter()
        .map(|entry| entry.entry(kind, &principal))
        .collect::<Option<_>>()
        .ok_or_else(|| invalid_body(EXPECTED_ENTRIES))?;
    // A source may report that it lost its table, so only a webhook's table is looked up.
    if kind == EntryKind::Webhook {
        let names: BTreeSet<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
        for name in names {
            let table = TableName::new(name);
            match state.app.service.may_write(&org, &principal, &table).await {
                Ok(()) => {}
                Err(refusal) if refusal.error.retry() == RetryClass::No => {
                    return Err(invalid_body(EXPECTED_ENTRIES));
                }
                // Not an answer about the table: the caller may send the post again.
                Err(refusal) => return Err(refused(refusal)),
            }
        }
    }
    for entry in entries {
        state.log.record(org.as_str(), entry);
    }
    Ok(respond(204, Vec::new(), String::new()))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::HeaderMap;
    use axum::middleware::from_fn_with_state;
    use serde_json::{Value, json};
    use stair_bridge::provision::{OrgRoles, org_db_secret};
    use stair_bridge::{PgConfig, Secret, SecretError, SecretSource};
    use stair_control::pb::control as pb;
    use stair_log::MemLog;
    use stair_runlog::{Flusher, LogSink, Stamped, StoreError};
    use stair_table::{
        Authz, Bounds, LakeColumnInfo, LakeEngine, LakePage, LakeSelect, LogFormat, OrgAuthority,
        OrgDatabases, OrgDbSecrets, SecretRef,
    };
    use tonic::Status as GrpcStatus;
    use tower::ServiceExt;

    use super::*;
    use crate::auth::authenticate;
    use crate::auth::fixture::{
        ADMIN, deploy_token, enforcing_with, global_token, issuer_token, mint_access_token, off,
        roster, service_token, with_deploy_key,
    };
    use crate::config::Limits;
    use crate::logs::SharedLog;
    use crate::rest::router;
    use crate::rest::stage::Stage;
    use crate::run_log::TableApiLogSink;

    const ACME_LOGS: &str = "/v1/orgs/acme/logs";

    /// The controller: the log as `log` says, the table `orders`, the view `totals`.
    #[derive(Clone)]
    struct Tables {
        log: Result<pb::stair_table::Shape, tonic::Code>,
    }

    fn wire(name: &str, shape: pb::stair_table::Shape) -> pb::StairTable {
        pb::StairTable {
            engine_owned: name == stair_runlog::LABEL,
            traces: false,
            table_id: stair_runlog::table_id(name).to_vec(),
            physical: name.to_owned(),
            definition_version: 1,
            schema_revision: 1,
            columns: stair_runlog::COLUMNS
                .iter()
                .zip(1_u32..)
                .map(|((column, ty, nullable), id)| pb::StairTableColumn {
                    id,
                    name: (*column).to_owned(),
                    data_type: format!("{ty:?}").to_lowercase(),
                    nullable: *nullable,
                })
                .collect(),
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
            stream: "stair.acme.lake.log".to_owned(),
            sink_writer: "w".to_owned(),
            layout: Some(pb::LakeLayoutWire {
                revision: 1,
                columns,
                key: Vec::new(),
                record_id_inputs: Vec::new(),
            }),
        })
    }

    fn operational_shape(schema: &str, table: &str) -> pb::stair_table::Shape {
        pb::stair_table::Shape::Operational(pb::OperationalShape {
            relation: Some(pb::PgRelationRef {
                schema: schema.to_owned(),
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
        ) -> Result<pb::GetStairTableResponse, GrpcStatus> {
            let table = match request.table.as_str() {
                stair_runlog::LABEL => self
                    .log
                    .clone()
                    .map_err(|code| GrpcStatus::new(code, "scripted"))?,
                "orders" => operational_shape("public", "orders"),
                "totals" => pb::stair_table::Shape::View(pb::ViewShape {
                    table: Some(pb::LakeTableRef {
                        namespace: "acme".to_owned(),
                        table: "totals".to_owned(),
                    }),
                }),
                _ => return Err(GrpcStatus::not_found("no table")),
            };
            Ok(pb::GetStairTableResponse {
                answer: Some(pb::get_stair_table_response::Answer::Table(wire(
                    &request.table,
                    table,
                ))),
            })
        }

        async fn list(
            &self,
            _: pb::ListStairTablesRequest,
        ) -> Result<pb::ListStairTablesResponse, GrpcStatus> {
            Err(GrpcStatus::unimplemented("not listed"))
        }
    }

    /// Answers every read the same way and keeps what it was asked.
    struct Engine {
        answer: Result<(), TableError>,
        asked: Mutex<Vec<String>>,
    }

    impl Engine {
        fn asked(&self) -> Vec<String> {
            self.asked.lock().expect("asked").clone()
        }
    }

    #[async_trait]
    impl LakeEngine for Engine {
        async fn read(&self, org: &OrgId, sql: &LakeSelect) -> Result<LakePage, TableError> {
            assert_eq!(org.as_str(), "acme", "only the route's org is read");
            self.asked
                .lock()
                .expect("asked")
                .push(sql.as_str().to_owned());
            self.answer.clone().map(|()| LakePage {
                rows: 0,
                body: "[]".to_owned(),
            })
        }

        async fn describe(
            &self,
            _: &OrgId,
            _: &TableName,
        ) -> Result<Option<Vec<LakeColumnInfo>>, TableError> {
            Ok(None)
        }
    }

    /// The roles of `acme`; nobody has one anywhere else.
    struct Acme;

    fn refusal_not_found() -> Refusal {
        plain(TableError::NotFound)
    }

    #[async_trait]
    impl OrgAuthority for Acme {
        async fn role(&self, org: &OrgId, caller: &Principal) -> Result<Option<OrgRole>, Refusal> {
            match (org.as_str(), caller.principal.as_str()) {
                ("acme", "user:ada") => Ok(Some(OrgRole::Admin)),
                ("acme", "user:ana" | "user:rae" | "service:integrations" | "service:src-abc") => {
                    Ok(Some(OrgRole::Member))
                }
                _ => Err(refusal_not_found()),
            }
        }

        async fn org_writer(&self, _: &OrgId, caller: &Principal) -> Result<bool, Refusal> {
            Ok(caller.principal != "user:rae")
        }

        async fn can_create(&self, _: &OrgId, _: &Principal, _: &str) -> Result<bool, Refusal> {
            Ok(false)
        }

        /// The route layer asks this to name a service caller's key (P13.10 D5); no caller
        /// here has one.
        async fn whoami(&self, org: &OrgId, caller: &Principal) -> Result<Value, Refusal> {
            self.role(org, caller).await?;
            Ok(json!({"principal": caller.principal, "key": null}))
        }
    }

    /// Every entry the flusher was handed.
    #[derive(Default)]
    struct Kept(Mutex<Vec<(String, Stamped)>>);

    #[async_trait]
    impl LogSink for Kept {
        async fn store(&self, org: &str, batch: Vec<Stamped>) -> Result<(), StoreError> {
            let mut kept = self.0.lock().expect("kept");
            kept.extend(batch.into_iter().map(|entry| (org.to_owned(), entry)));
            Ok(())
        }
    }

    struct Setup {
        mode: AuthMode,
        edition: Edition,
        egress: Option<&'static str>,
        log: Result<pb::stair_table::Shape, tonic::Code>,
        engine: Result<(), TableError>,
        bounds: Bounds,
    }

    impl Default for Setup {
        fn default() -> Self {
            Self {
                mode: AuthMode::Enforce,
                edition: Edition::Enterprise,
                egress: Some("integrations"),
                log: Ok(lake_shape()),
                engine: Ok(()),
                bounds: Bounds::default(),
            }
        }
    }

    struct Harness {
        app: Router,
        engine: Arc<Engine>,
        kept: Arc<Kept>,
        flusher: Flusher,
        /// An access token of `user:ana`.
        api_key: String,
    }

    impl Harness {
        async fn recorded(self) -> Vec<(String, Entry)> {
            self.flusher.run(std::future::ready(())).await;
            let kept = self.kept.0.lock().expect("kept");
            kept.iter()
                .map(|(org, stamped)| (org.clone(), stamped.entry.clone()))
                .collect()
        }
    }

    fn secret_of(token: &str) -> &str {
        token.rsplit('.').next().expect("a secret")
    }

    /// The table routes and the log routes behind one route layer, merged as `serve` does.
    fn app(authn: crate::auth::Authn, state: AppState, logs: Router) -> Router {
        let authn = Arc::new(authn);
        let guard = || from_fn_with_state(Arc::clone(&authn), authenticate);
        router(state)
            .route_layer(guard())
            .merge(logs.route_layer(guard()))
    }

    async fn start(setup: Setup) -> Harness {
        let egress = global_token("integrations");
        let source = service_token("src-abc", "acme");
        let control = with_deploy_key(
            roster()
                .with_service("integrations", None, secret_of(&egress), None)
                .with_service("src-abc", Some("acme"), secret_of(&source), Some("writer")),
        );
        let api_key = mint_access_token(&control, 1, "user:ana", None);
        let authn = match setup.mode {
            AuthMode::Enforce => {
                let listed = "service:integrations,service:boss,user:root";
                enforcing_with(control.ready_client().await, listed, Arc::new(Acme)).await
            }
            AuthMode::Off => off(),
        };
        let directory = Arc::new(GrpcDirectory::new(
            Tables { log: setup.log },
            Duration::from_secs(60),
            Duration::from_secs(60),
        ));
        let engine = Arc::new(Engine {
            answer: setup.engine,
            asked: Mutex::default(),
        });
        // The gate needs an org database, so these tests leave it off; the live test runs it.
        let service = TableService::new(
            Arc::clone(&directory) as _,
            Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
            Arc::new(OrgDatabases::new(SecretSource::from_env(), AuthMode::Off)),
            Some(Arc::clone(&engine) as _),
            setup.bounds.clone(),
            Duration::from_secs(60),
        );
        let state = AppState {
            service: Arc::new(service),
            limits: Arc::new(Limits {
                bounds: setup.bounds,
                ..Limits::default()
            }),
            stage: Stage::V1,
            auth_mode: setup.mode,
        };
        let kept = Arc::new(Kept::default());
        let (log, flusher) = RunLog::new(Arc::clone(&kept) as _);
        let logs = routes(LogState {
            app: state.clone(),
            directory,
            log,
            edition: setup.edition,
            egress_service: setup.egress.map(str::to_owned),
        });
        Harness {
            app: app(authn, state, logs),
            engine,
            kept,
            flusher,
            api_key,
        }
    }

    async fn send(
        app: &Router,
        method: &str,
        uri: &str,
        token: &str,
        body: &str,
    ) -> (u16, HeaderMap, String) {
        let mut request = Request::builder().method(method).uri(uri);
        if !token.is_empty() {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let request = request.body(Body::from(body.to_owned())).expect("request");
        let response = app.clone().oneshot(request).await.expect("served");
        let (parts, body) = response.into_parts();
        let body = to_bytes(body, usize::MAX).await.expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8");
        (parts.status.as_u16(), parts.headers, body)
    }

    fn entry_of(kind: &str, name: &str) -> Value {
        json!({"kind": kind, "name": name, "status": "ok", "duration_ms": 5})
    }

    fn body_of(entries: &[Value]) -> String {
        Value::from(entries.to_vec()).to_string()
    }

    async fn post_status(app: &Router, token: &str, entries: &[Value]) -> u16 {
        send(app, "POST", ACME_LOGS, token, &body_of(entries))
            .await
            .0
    }

    /// V9: every kind of caller against `GET`.
    #[tokio::test]
    async fn runlog_get_admits_org_writers_and_admins_only() {
        let harness = start(Setup::default()).await;
        let callers = [
            ("writer", issuer_token("ana"), 200),
            ("writer's API key", harness.api_key.clone(), 200),
            ("org admin", issuer_token("ada"), 200),
            ("superadmin", issuer_token("root"), 200),
            ("writer service", service_token("integrations", "acme"), 200),
            ("member who only reads", issuer_token("rae"), 403),
            ("non-member", issuer_token("noa"), 404),
            ("admin token", ADMIN.to_owned(), 403),
            ("source", service_token("src-abc", "acme"), 403),
            ("deploy key", deploy_token("web", "acme"), 403),
            ("no token", String::new(), 401),
        ];
        let mut served = 0;
        for (label, token, want) in callers {
            let (status, _, body) = send(&harness.app, "GET", ACME_LOGS, &token, "").await;
            assert_eq!(status, want, "{label}: {body}");
            served += usize::from(want == 200);
            assert_eq!(harness.engine.asked().len(), served, "{label}");
        }
    }

    /// No kernel makes a delegated caller here, so the handler's rule is asked directly.
    #[test]
    fn runlog_a_delegated_caller_may_not_read() {
        let delegated = Principal::delegated("ana", true).expect("an id");
        assert!(!may_read(&delegated));
        assert!(!may_read(&delegated.clone().hosted()));
        assert!(may_read(&delegated.as_person()));
    }

    /// V10, EL-L3.
    #[tokio::test]
    async fn runlog_a_writer_of_one_org_reads_nothing_of_another() {
        let harness = start(Setup::default()).await;
        let beta = "/v1/orgs/beta/logs";
        for (token, want) in [
            (issuer_token("ana"), 404),
            (service_token("integrations", "acme"), 401),
            (service_token("src-abc", "acme"), 401),
        ] {
            assert_eq!(send(&harness.app, "GET", beta, &token, "").await.0, want);
        }
        let body = body_of(&[entry_of("source", "orders")]);
        let source = service_token("src-abc", "acme");
        assert_eq!(
            send(&harness.app, "POST", beta, &source, &body).await.0,
            401
        );
        assert!(harness.engine.asked().is_empty());
        assert!(harness.recorded().await.is_empty());
    }

    #[tokio::test]
    async fn runlog_get_takes_only_its_own_query_keys() {
        let harness = start(Setup::default()).await;
        let token = issuer_token("ana");
        for query in [
            "select=*",
            "order=time.asc",
            "on_conflict=id",
            "columns=id",
            "key_owner=eq.user:ana",
            "id=eq.1",
            "or=(kind.eq.sink,kind.eq.source)",
            "and=(kind.eq.sink)",
            "time=gte.yesterday",
        ] {
            let uri = format!("{ACME_LOGS}?{query}");
            let (status, _, body) = send(&harness.app, "GET", &uri, &token, "").await;
            assert_eq!(status, 400, "{query}: {body}");
        }
        assert!(harness.engine.asked().is_empty());
        let uri = format!(
            "{ACME_LOGS}?kind=eq.function&status=eq.failed&name=eq.place_order&limit=1&offset=2"
        );
        assert_eq!(send(&harness.app, "GET", &uri, &token, "").await.0, 200);
        let sql = harness.engine.asked().pop().expect("read");
        for fragment in [
            "'function'",
            "'failed'",
            "'place_order'",
            "LIMIT 1 OFFSET 2",
        ] {
            assert!(sql.contains(fragment), "{fragment}: {sql}");
        }
    }

    /// V5: the route's harness runs no org database, so no org role is asked and only a
    /// superadmin passes; the org admin is asked of the rule below.
    #[tokio::test]
    async fn runlog_reader_admin_kinds_are_hidden_from_a_writer_whatever_it_filters() {
        let harness = start(Setup::default()).await;
        let read = async |token: String| {
            let uri = format!("{ACME_LOGS}?kind=eq.refused");
            assert_eq!(send(&harness.app, "GET", &uri, &token, "").await.0, 200);
            harness.engine.asked().pop().expect("read")
        };
        let open = "'function', 'view', 'source', 'webhook', 'sink'";

        let sql = read(issuer_token("root")).await;
        assert!(sql.contains("'refused'"), "{sql}");
        assert!(!sql.contains(open), "{sql}");

        let sql = read(issuer_token("ana")).await;
        assert!(sql.contains("'refused'") && sql.contains(open), "{sql}");
    }

    /// V5: who is an admin, with org roles asked.
    #[tokio::test]
    async fn runlog_reader_an_org_admin_and_a_superadmin_alone_see_admin_kinds() {
        let service = TableService::new(
            Arc::new(GrpcDirectory::new(
                Tables {
                    log: Ok(lake_shape()),
                },
                Duration::from_secs(60),
                Duration::from_secs(60),
            )),
            Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
            Arc::new(OrgDatabases::new(
                SecretSource::from_env(),
                AuthMode::Enforce,
            )),
            None,
            Bounds::default(),
            Duration::from_secs(60),
        )
        .with_authz(Authz {
            authority: Arc::new(Acme),
            ..Authz::open()
        });
        let org = OrgId::new("acme");
        let person = |name: &str| Principal {
            principal: format!("user:{name}"),
            ..Principal::admin()
        };
        let root = Principal {
            superadmin: true,
            ..person("root")
        };
        for (caller, want) in [(person("ada"), true), (root, true), (person("ana"), false)] {
            let sees = sees_admin_kinds(&service, &org, &caller).await;
            assert_eq!(sees, Ok(want), "{}", caller.principal);
        }
    }

    /// V6.
    #[tokio::test]
    async fn runlog_reader_filters_by_trace_id_and_by_no_unknown_key() {
        let harness = start(Setup::default()).await;
        let token = issuer_token("ana");
        let trace = "4bf92f3577b34da6a3ce929d0e0e4736";
        let uri = format!("{ACME_LOGS}?trace_id=eq.{trace}");
        let (status, _, body) = send(&harness.app, "GET", &uri, &token, "").await;
        assert_eq!(status, 200, "{body}");
        let sql = harness.engine.asked().pop().expect("read");
        assert!(sql.contains(trace), "{sql}");

        for key in ["traceid", "caller_span_id", "key_owner"] {
            let uri = format!("{ACME_LOGS}?{key}=eq.{trace}");
            let (status, _, body) = send(&harness.app, "GET", &uri, &token, "").await;
            assert_eq!(status, 400, "{key}: {body}");
        }
        assert_eq!(harness.engine.asked().len(), 1);
    }

    /// V52: the engine gets the caller's text as an equality, so no other caller's row matches.
    #[tokio::test]
    async fn runlog_caller_filters_by_one_caller_and_by_no_unknown_key() {
        let harness = start(Setup::default()).await;
        let token = issuer_token("root");
        let uri = format!("{ACME_LOGS}?caller=eq.user%3Aana%20via%20hosted_mcp");
        let (status, _, body) = send(&harness.app, "GET", &uri, &token, "").await;
        assert_eq!(status, 200, "{body}");
        let sql = harness.engine.asked().pop().expect("read");
        assert!(sql.contains("= 'user:ana via hosted_mcp'"), "{sql}");

        for key in ["callers", "caller_id"] {
            let uri = format!("{ACME_LOGS}?{key}=eq.user%3Aana");
            let (status, _, body) = send(&harness.app, "GET", &uri, &token, "").await;
            assert_eq!(status, 400, "{key}: {body}");
        }
        assert_eq!(harness.engine.asked().len(), 1);
    }

    /// V52, TR-3: the filter widens nothing for a writer, so no `read` comes back.
    #[tokio::test]
    async fn runlog_caller_filter_keeps_admin_kinds_hidden_from_a_writer() {
        let harness = start(Setup::default()).await;
        let uri = format!("{ACME_LOGS}?caller=eq.user%3Abo&kind=eq.read");
        let token = issuer_token("ana");
        let (status, _, body) = send(&harness.app, "GET", &uri, &token, "").await;
        assert_eq!(status, 200, "{body}");
        let sql = harness.engine.asked().pop().expect("read");
        assert!(sql.contains("'user:bo'"), "{sql}");
        assert!(
            sql.contains("'function', 'view', 'source', 'webhook', 'sink'"),
            "{sql}"
        );
    }

    /// V11: order, page size and window reach the engine.
    #[tokio::test]
    async fn runlog_get_sets_the_order_the_page_and_the_window() {
        let harness = start(Setup::default()).await;
        let token = issuer_token("ana");
        let read = async |query: &str| {
            let uri = format!("{ACME_LOGS}{query}");
            assert_eq!(send(&harness.app, "GET", &uri, &token, "").await.0, 200);
            harness.engine.asked().pop().expect("read")
        };

        let sql = read("").await;
        assert!(
            sql.contains(r#"ORDER BY "time" DESC, "id" DESC LIMIT 100"#),
            "{sql}"
        );
        assert!(sql.contains(r#""time" >= "#), "{sql}");

        let sql = read("?time=lt.2026-12-22T00:00:00Z&limit=5000").await;
        assert!(sql.contains("2026-12-21T00:00:00.000000+00:00"), "{sql}");
        assert!(sql.ends_with("LIMIT 1000"), "`max_rows` caps: {sql}");

        let sql = read("?time=gte.2026-01-01T00:00:00Z").await;
        assert_eq!(sql.matches(r#""time" >"#).count(), 1, "{sql}");
    }

    #[test]
    fn runlog_the_window_starts_a_day_before_the_tightest_upper_bound() {
        const NOW: i64 = 1_797_888_000_000_000;
        let added = |raw: &str| {
            let query = log_query(raw, NOW).expect("a query");
            match query.filter.last() {
                Some(Expr::Leaf {
                    column,
                    op: Op::Cmp(CmpKind::Gte, value),
                    ..
                }) if column == "time" => value.parse::<i64>().ok(),
                _ => None,
            }
        };
        assert_eq!(added(""), Some(NOW - WINDOW_US));
        assert_eq!(
            added("time=lte.200000000000&time=lt.100000000000"),
            Some(100_000_000_000 - WINDOW_US)
        );
        for bounded in ["time=gt.1", "time=gte.1", "time=eq.1", "time=in.(1,2)"] {
            let query = log_query(bounded, NOW).expect("a query");
            assert_eq!(query.filter.len(), 1, "{bounded}");
        }
    }

    #[tokio::test]
    async fn runlog_get_with_no_table_is_empty_and_an_unreadable_lake_log_is_503() {
        let token = issuer_token("ana");
        let unready = Setup {
            log: Err(tonic::Code::NotFound),
            ..Setup::default()
        };
        let harness = start(unready).await;
        let (status, _, body) = send(&harness.app, "GET", ACME_LOGS, &token, "").await;
        assert_eq!((status, body.as_str()), (200, "[]"));
        for (label, setup) in [
            (
                "Lake engine off",
                Setup {
                    log: Err(tonic::Code::FailedPrecondition),
                    ..Setup::default()
                },
            ),
            (
                "no table in the engine yet",
                Setup {
                    engine: Err(TableError::NotFound),
                    ..Setup::default()
                },
            ),
        ] {
            let harness = start(setup).await;
            let (status, _, body) = send(&harness.app, "GET", ACME_LOGS, &token, "").await;
            assert_eq!(status, 503, "{label}: {body}");
        }
    }

    /// D7: with no permit to take, the read is refused before the engine.
    #[tokio::test]
    async fn runlog_get_of_a_lake_log_takes_the_org_permit() {
        let harness = start(Setup {
            bounds: Bounds {
                flight_statements_per_org: 0,
                flight_permit_wait: Duration::from_millis(10),
                ..Bounds::default()
            },
            ..Setup::default()
        })
        .await;
        let token = issuer_token("ana");
        assert_eq!(
            send(&harness.app, "GET", ACME_LOGS, &token, "").await.0,
            503
        );
        assert!(harness.engine.asked().is_empty());
    }

    /// `HEAD` would answer with the headers of a read under the data class.
    #[tokio::test]
    async fn runlog_methods_other_than_get_and_post_are_405() {
        let harness = start(Setup::default()).await;
        let token = issuer_token("rae");
        for method in ["HEAD", "PUT", "PATCH", "DELETE"] {
            let (status, headers, _) = send(&harness.app, method, ACME_LOGS, &token, "").await;
            assert_eq!(status, 405, "{method}");
            assert_eq!(headers["allow"], "GET, POST", "{method}");
        }
        assert!(harness.engine.asked().is_empty());
    }

    #[tokio::test]
    async fn runlog_under_off_a_read_needs_no_caller_and_a_post_is_refused() {
        let harness = start(Setup {
            mode: AuthMode::Off,
            ..Setup::default()
        })
        .await;
        assert_eq!(send(&harness.app, "GET", ACME_LOGS, "", "").await.0, 200);
        let (status, _, body) = send(&harness.app, "POST", ACME_LOGS, "", "[]").await;
        assert_eq!(status, 403);
        assert!(body.contains("STAIR_AUTH_MODE=enforce"), "{body}");
    }

    #[tokio::test]
    async fn runlog_post_in_the_open_build_answers_the_edition_error() {
        let harness = start(Setup {
            edition: Edition::Open,
            ..Setup::default()
        })
        .await;
        for (token, kind) in [
            (service_token("src-abc", "acme"), "source"),
            (global_token("integrations"), "webhook"),
            (service_token("integrations", "acme"), "function"),
        ] {
            let body = body_of(&[entry_of(kind, "orders")]);
            let (status, _, body) = send(&harness.app, "POST", ACME_LOGS, &token, &body).await;
            assert_eq!(status, 404, "{body}");
            assert!(body.contains("source_not_in_this_edition"), "{body}");
            assert!(
                body.contains("This server's edition does not serve source or webhook logs."),
                "{body}"
            );
        }
        assert!(harness.recorded().await.is_empty());
    }

    /// V12: only the egress service's deployment-wide token posts `webhook`, only a source
    /// token `source`.
    #[tokio::test]
    async fn runlog_post_takes_each_kind_from_its_one_caller() {
        let harness = start(Setup::default()).await;
        let egress = global_token("integrations");
        let source = service_token("src-abc", "acme");
        let callers = [
            ("egress", egress.clone(), "webhook", 204),
            ("source", source.clone(), "source", 204),
            (
                "per-org token named like the egress service",
                service_token("integrations", "acme"),
                "webhook",
                403,
            ),
            (
                "another superadmin service",
                global_token("boss"),
                "webhook",
                403,
            ),
            ("superadmin", issuer_token("root"), "webhook", 403),
            ("org admin", issuer_token("ada"), "source", 403),
            ("writer", issuer_token("ana"), "source", 403),
            ("admin token", ADMIN.to_owned(), "webhook", 401),
            ("deploy key", deploy_token("web", "acme"), "source", 403),
            ("source posting webhook", source.clone(), "webhook", 403),
            ("source posting function", source.clone(), "function", 403),
            ("egress posting source", egress.clone(), "source", 403),
        ];
        for (label, token, kind, want) in callers {
            let status = post_status(&harness.app, &token, &[entry_of(kind, "orders")]).await;
            assert_eq!(status, want, "{label}");
        }
        let mixed = [entry_of("source", "orders"), entry_of("webhook", "orders")];
        assert_eq!(post_status(&harness.app, &source, &mixed).await, 403);
        let recorded: Vec<_> = harness
            .recorded()
            .await
            .into_iter()
            .map(|(_, entry)| (entry.kind, entry.caller.expect("set by the route")))
            .collect();
        assert_eq!(
            recorded,
            [
                (EntryKind::Webhook, "service:integrations".to_owned()),
                (EntryKind::Source, "service:src-abc".to_owned()),
            ]
        );

        let unset = start(Setup {
            egress: None,
            ..Setup::default()
        })
        .await;
        let webhook = [entry_of("webhook", "orders")];
        assert_eq!(post_status(&unset.app, &egress, &webhook).await, 403);
        assert!(unset.recorded().await.is_empty());
    }

    /// V13: sizes, fields, codes and names.
    #[tokio::test]
    async fn runlog_post_refuses_a_bad_body_whole() {
        let harness = start(Setup::default()).await;
        let source = service_token("src-abc", "acme");
        let good = entry_of("source", "orders");
        let with = |field: &str, value: Value| {
            let mut entry = good.clone();
            entry[field] = value;
            entry
        };
        let failed = with("status", json!("failed"));
        let bad = [
            with("message", json!("remote text")),
            with("caller", json!("user:ana")),
            with("time", json!("2026-12-22T00:00:00Z")),
            with("status", json!("done")),
            with("duration_ms", json!(-1)),
            with("code", json!("auth")),
            failed.clone(),
            {
                let mut entry = failed.clone();
                entry["code"] = json!("boom");
                entry
            },
            with("name", json!("two words")),
            with("run_id", json!("a b")),
        ];
        for entry in bad {
            let entries = [good.clone(), entry.clone()];
            let status = post_status(&harness.app, &source, &entries).await;
            assert_eq!(status, 400, "{entry}");
        }
        for body in ["", "{}", "[1]", r#"[{"kind":"source"}]"#] {
            let (status, _, _) = send(&harness.app, "POST", ACME_LOGS, &source, body).await;
            assert_eq!(status, 400, "{body}");
        }
        for (count, want) in [(0, 400), (101, 400), (1, 204), (100, 204)] {
            let entries = vec![good.clone(); count];
            let status = post_status(&harness.app, &source, &entries).await;
            assert_eq!(status, want, "{count} entries");
        }
        assert_eq!(harness.recorded().await.len(), 101);
    }

    /// V13, D6: a source may name a table it lost; a webhook's table must resolve.
    #[tokio::test]
    async fn runlog_post_records_the_entry_and_looks_up_a_webhook_table_only() {
        let harness = start(Setup::default()).await;
        let source = service_token("src-abc", "acme");
        let egress = global_token("integrations");
        let lost = json!([{"kind": "source", "name": "gone", "status": "failed", "code": "auth",
            "duration_ms": 812, "row_count": 7, "run_id": "3f0c"}]);
        let (status, _, body) =
            send(&harness.app, "POST", ACME_LOGS, &source, &lost.to_string()).await;
        assert_eq!((status, body.as_str()), (204, ""));
        let gone = [entry_of("webhook", "orders"), entry_of("webhook", "gone")];
        assert_eq!(post_status(&harness.app, &egress, &gone).await, 400);
        // The directory never resolves the log as a table.
        let log_itself = [entry_of("webhook", stair_runlog::LABEL)];
        assert_eq!(post_status(&harness.app, &egress, &log_itself).await, 400);

        let recorded = harness.recorded().await;
        assert_eq!(
            recorded,
            [(
                "acme".to_owned(),
                Entry {
                    kind: EntryKind::Source,
                    name: Name::new("gone").expect("name"),
                    step: None,
                    outcome: Outcome::Failed(ErrorCode::Auth),
                    duration: Duration::from_millis(812),
                    rows: Some(7),
                    run_id: RunId::new("3f0c"),
                    caller: Some("service:src-abc".to_owned()),
                    origin: Origin::default(),
                }
            )]
        );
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

    /// The gate and the Operational read on a real Postgres: a webhook may not name a view,
    /// and what was posted reads back newest first.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn live_runlog_posted_entries_read_back_and_a_view_takes_no_webhook() {
        let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
            return;
        };
        let database = format!("runlog_routes_{}", std::process::id());
        let server = PgConfig::from_url(&url).expect("url");
        let mut admin = server.connect().await.expect("server");
        admin
            .execute(&format!("CREATE DATABASE {database}"))
            .await
            .expect("database");
        let mut config = PgConfig::from_url(&url).expect("url");
        config.database.clone_from(&database);
        let owner = config.user.clone();
        // Under `enforce` the Table API refuses a superuser or an owner of `stair_meta`.
        let role = format!("runlog_table_api_{}", std::process::id());
        admin
            .execute(&format!("CREATE ROLE {role} LOGIN PASSWORD '{role}'"))
            .await
            .expect("role");
        let database_url = url
            .rsplit_once('@')
            .and_then(|(_, rest)| rest.split_once('/'))
            .map(|(host, _)| format!("postgres://{role}:{role}@{host}/{database}"))
            .expect("a database URL");
        let mut org_db = config.connect().await.expect("org database");
        org_db
            .ensure_table_api_request()
            .await
            .expect("request table");
        let roles = OrgRoles {
            owner,
            writer: role.clone(),
            table_api: role.clone(),
        };
        for statement in stair_runlog::org_statements(&roles).expect("statements") {
            org_db.execute(statement.sql()).await.expect("run_log");
        }
        for sql in [
            format!("GRANT USAGE ON SCHEMA stair_meta TO {role}"),
            format!("GRANT SELECT, INSERT, UPDATE ON stair_meta.table_api_request TO {role}"),
            "CREATE TABLE public.orders (id text)".to_owned(),
        ] {
            org_db.execute(&sql).await.expect("set up");
        }

        let egress = global_token("integrations");
        let control = roster().with_service("integrations", None, secret_of(&egress), None);
        let authority = Authz::open().authority;
        let authn = enforcing_with(
            control.ready_client().await,
            "service:integrations",
            authority,
        )
        .await;
        let directory = Arc::new(GrpcDirectory::new(
            Tables {
                log: Ok(operational_shape("stair_meta", stair_runlog::RELATION)),
            },
            Duration::from_secs(60),
            Duration::from_secs(60),
        ));
        let orgs = Arc::new(OrgDatabases::new(
            OneDatabase(database_url),
            AuthMode::Enforce,
        ));
        let change_logs = Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1));
        let (log, flusher) = RunLog::new(Arc::new(TableApiLogSink::new(
            Arc::clone(&directory),
            Arc::clone(&orgs),
            Arc::clone(&change_logs) as _,
            Bounds::default(),
        )));
        let state = AppState {
            service: Arc::new(TableService::new(
                Arc::clone(&directory) as _,
                change_logs,
                orgs,
                // Describes the view; an Operational read never asks it.
                Some(Arc::new(Engine {
                    answer: Ok(()),
                    asked: Mutex::default(),
                })),
                Bounds::default(),
                Duration::from_secs(60),
            )),
            limits: Arc::new(Limits::default()),
            stage: Stage::V1,
            auth_mode: AuthMode::Enforce,
        };
        let logs = routes(LogState {
            app: state.clone(),
            directory,
            log,
            edition: Edition::Enterprise,
            egress_service: Some("integrations".to_owned()),
        });
        let app = app(authn, state, logs);

        let output = [entry_of("webhook", "totals")];
        assert_eq!(post_status(&app, &egress, &output).await, 400);
        for name in ["orders", "orders"] {
            let entry = [entry_of("webhook", name)];
            assert_eq!(post_status(&app, &egress, &entry).await, 204);
        }
        flusher.run(std::future::ready(())).await;

        let writer = service_token("integrations", "acme");
        let uri = format!("{ACME_LOGS}?limit=1");
        let (status, headers, body) = send(&app, "GET", &uri, &writer, "").await;
        assert_eq!(status, 200, "{body}");
        assert!(headers.contains_key("link"), "a second entry is waiting");
        let (_, _, all) = send(&app, "GET", ACME_LOGS, &writer, "").await;
        let rows: Vec<Value> = serde_json::from_str(&all).expect("rows");
        assert_eq!(rows.len(), 2, "{all}");
        assert_eq!(rows[0].as_object().map(serde_json::Map::len), Some(14));
        assert_eq!(rows[0]["caller"], "service:integrations");
        assert!(
            rows[0]["time"].as_str() >= rows[1]["time"].as_str(),
            "{all}"
        );

        org_db.close().await;
        admin
            .execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
            .await
            .expect("drop database");
        admin
            .execute(&format!("DROP ROLE {role}"))
            .await
            .expect("drop role");
    }
}
