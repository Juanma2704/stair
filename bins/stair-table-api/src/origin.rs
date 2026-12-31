// SPDX-License-Identifier: Apache-2.0
//! Where one data request came from (P21.3 PD3), and the name a refused one asked for (PD4).

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::http::HeaderMap;
use axum::response::Response;
use stair_org::names::TableLabel;
use stair_runlog::{Entry, EntryKind, ErrorCode, Name, Origin, Outcome, RunId, TraceContext};
use stair_table::{OrgAuthority, OrgId, Principal, TableError};
use uuid::Uuid;

use crate::auth::class::by_of;

pub(crate) const TRACEPARENT: &str = "traceparent";
/// What a refused name that is no valid label is stored as (EL-L1).
const INVALID_NAME: &str = "(invalid name)";

/// Built once per data request by the route layer. Its entries share `run_id`.
#[derive(Clone)]
pub(crate) struct RequestOrigin {
    pub origin: Origin,
    pub run_id: RunId,
}

impl RequestOrigin {
    /// A missing or malformed `traceparent` is no trace, never an error (TR-1).
    pub(crate) fn new(headers: &HeaderMap, key_owner: Option<String>) -> Self {
        let trace = headers
            .get(TRACEPARENT)
            .and_then(|value| value.to_str().ok())
            .and_then(TraceContext::parse);
        Self {
            origin: Origin { trace, key_owner },
            run_id: RunId::new(&Uuid::new_v4().to_string()).expect("a uuid is a run id"),
        }
    }

    /// The `refused` entry of this request (A1-D2).
    pub(crate) fn refused(
        self,
        RefusedName(name): RefusedName,
        caller: &Principal,
        duration: Duration,
    ) -> Entry {
        Entry {
            kind: EntryKind::Refused,
            name,
            step: None,
            outcome: Outcome::Failed(ErrorCode::Permission),
            duration,
            rows: None,
            run_id: Some(self.run_id),
            caller: Some(by_of(caller)),
            origin: self.origin,
        }
    }
}

/// The response extension of a handler whose refusal was permission or lookup.
#[derive(Clone)]
pub(crate) struct RefusedName(pub Name);

impl RefusedName {
    /// Marks `response` when `error` is a permission or a lookup refusal of `asked`. The
    /// reply's bytes do not change (EL-L4). A statement's name arrives only for the errors in
    /// `refuses_name` (`stair-table`, `statement/plan.rs`): a new refusal goes in both lists.
    pub(crate) fn mark(response: &mut Response, asked: &str, error: &TableError) {
        if !matches!(
            error,
            TableError::NotFound
                | TableError::FunctionNotFound
                | TableError::Unauthorized
                | TableError::McpOff
        ) {
            return;
        }
        let label = TableLabel::parse(asked).ok().and(Name::new(asked));
        let name = label.or_else(|| Name::new(INVALID_NAME));
        if let Some(name) = name {
            response.extensions_mut().insert(Self(name));
        }
    }
}

/// The owner of each API key this process has seen; an owner never changes (A1-D1).
#[derive(Default)]
pub(crate) struct KeyOwners(Mutex<HashMap<String, Option<String>>>);

impl KeyOwners {
    /// `None` for a caller with no key, for a key with no owner, and after a failed call, which
    /// is asked again by the next request.
    pub(crate) async fn owner(
        &self,
        authority: &dyn OrgAuthority,
        org: &OrgId,
        caller: &Principal,
    ) -> Option<String> {
        let key = caller.key.as_ref()?.as_str();
        let seen = self.lock().get(key).cloned();
        if let Some(owner) = seen {
            return owner;
        }
        let whoami = authority.whoami(org, caller).await.ok()?;
        let owner = whoami["key"]["owner"].as_str().map(str::to_owned);
        self.lock().insert(key.to_owned(), owner.clone());
        owner
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Option<String>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use axum::body::{Body, to_bytes};
    use axum::extract::Request;
    use axum::http::StatusCode;
    use axum::middleware::from_fn_with_state;
    use axum::routing::any;
    use axum::{Extension, Router};
    use serde_json::{Value, json};
    use stair_bridge::SecretSource;
    use stair_log::MemLog;
    use stair_runlog::{Flusher, LogSink, RunLog, Stamped, StoreError};
    use stair_table::{
        AuthMode, Bounds, KeyId, LogFormat, OrgDatabases, OrgRole, Page, Refusal, ResolvedTable,
        TableDirectory, TableName, TableService, TableSummary,
    };
    use tower::ServiceExt;

    use super::*;
    use crate::auth::fixture::{enforcing_with, issuer_token, off, roster};
    use crate::auth::{Authn, authenticate};
    use crate::config::Limits;
    use crate::logs::SharedLog;
    use crate::rest::stage::Stage;
    use crate::rest::{AppState, router};

    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const SPAN: &str = "00f067aa0ba902b7";

    /// `bob` is a member of every org; nobody else has a role. `whoami` fails once when
    /// `down` is set, and names `user:ana` as the owner of every key but a project key.
    #[derive(Default)]
    struct Members {
        down: AtomicUsize,
        whoamis: AtomicUsize,
        project_key: bool,
    }

    #[async_trait]
    impl OrgAuthority for Members {
        async fn role(&self, _: &OrgId, caller: &Principal) -> Result<Option<OrgRole>, Refusal> {
            match caller.principal.as_str() {
                "user:bob" => Ok(Some(OrgRole::Member)),
                _ => Err(crate::auth::class::testkit::refusal(TableError::NotFound)),
            }
        }

        async fn org_writer(&self, _: &OrgId, _: &Principal) -> Result<bool, Refusal> {
            Ok(false)
        }

        async fn can_create(&self, _: &OrgId, _: &Principal, _: &str) -> Result<bool, Refusal> {
            Ok(false)
        }

        async fn whoami(&self, _: &OrgId, _: &Principal) -> Result<Value, Refusal> {
            self.whoamis.fetch_add(1, Ordering::SeqCst);
            if self.down.swap(0, Ordering::SeqCst) == 1 {
                return Err(crate::auth::class::testkit::refusal(TableError::NotFound));
            }
            let owner = (!self.project_key).then_some("user:ana");
            Ok(json!({"key": {"owner": owner}}))
        }
    }

    /// Holds the table `orders` alone.
    struct Orders;

    #[async_trait]
    impl TableDirectory for Orders {
        async fn resolve(&self, _: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError> {
            if name.as_str() != "orders" {
                return Err(TableError::NotFound);
            }
            Ok(ResolvedTable {
                engine_owned: false,
                org: OrgId::new("acme"),
                name: name.clone(),
                physical: stair_table::PhysicalTableId::new("p"),
                table_id: [1; 16],
                definition_version: 1,
                schema_revision: 1,
                columns: Vec::new(),
                key: Vec::new(),
                write_mode: stair_table::WriteMode::Upsert,
                barrier_open: false,
                read_only: false,
                shape: stair_table::TableShape::Operational {
                    relation: stair_table::PgRelation {
                        schema: "public".to_owned(),
                        table: "orders".to_owned(),
                    },
                    mirrored: false,
                    synced: false,
                },
                catalog_revision: 1,
                org_db_secret_ref: stair_table::SecretRef::new("STAIR_ORIGIN_TEST_NO_SECRET"),
                kafka_secret_ref: None,
            })
        }

        async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
            Ok(Vec::new())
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

    struct Recorder {
        log: RunLog,
        flusher: Flusher,
        kept: Arc<Kept>,
    }

    impl Recorder {
        fn new() -> Self {
            let kept = Arc::new(Kept::default());
            let (log, flusher) = RunLog::new(Arc::clone(&kept) as _);
            Self { log, flusher, kept }
        }

        async fn entries(self) -> Vec<Entry> {
            self.flusher.run(std::future::ready(())).await;
            std::mem::take(&mut *self.kept.0.lock().expect("kept"))
        }
    }

    async fn enforcing(log: Option<&RunLog>) -> Authn {
        let client = roster().ready_client().await;
        let authn = enforcing_with(client, "", Arc::new(Members::default())).await;
        match log {
            Some(log) => authn.with_run_log(log.clone()),
            None => authn,
        }
    }

    /// The table routes behind the route layer, as `serve` mounts them.
    fn app(authn: Authn, auth_mode: AuthMode) -> Router {
        let service = TableService::new(
            Arc::new(Orders),
            Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
            Arc::new(OrgDatabases::new(SecretSource::from_env(), AuthMode::Off)),
            None,
            Bounds::default(),
            Duration::from_secs(60),
        );
        let state = AppState {
            service: Arc::new(service),
            limits: Arc::new(Limits::default()),
            stage: Stage::V1,
            auth_mode,
        };
        router(state).route_layer(from_fn_with_state(Arc::new(authn), authenticate))
    }

    /// `(status, headers, body)` of one request by `who`; an empty `who` sends no credential.
    async fn send(
        app: &Router,
        who: &str,
        uri: &str,
        body: &str,
        traceparent: Option<&str>,
    ) -> (StatusCode, HeaderMap, String) {
        let method = if body.is_empty() { "GET" } else { "POST" };
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json");
        if !who.is_empty() {
            request = request.header("authorization", format!("Bearer {}", issuer_token(who)));
        }
        if let Some(value) = traceparent {
            request = request.header("traceparent", value);
        }
        let request = request.body(Body::from(body.to_owned())).expect("request");
        let response = app.clone().oneshot(request).await.expect("served");
        let (parts, body) = response.into_parts();
        let body = to_bytes(body, usize::MAX).await.expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8");
        (parts.status, parts.headers, body)
    }

    fn names(entries: &[Entry]) -> Vec<&str> {
        entries.iter().map(|entry| entry.name.as_str()).collect()
    }

    const PAYROLL: &str = "/v1/orgs/acme/tables/payroll";

    /// V7: a member leaves one entry; a non-member, a 401 and `off` leave none.
    #[tokio::test]
    async fn runlog_refusal_only_a_caller_with_standing_leaves_one_entry() {
        let recorder = Recorder::new();
        let server = app(enforcing(Some(&recorder.log)).await, AuthMode::Enforce);
        for (who, status) in [("bob", 404), ("zed", 404), ("", 401)] {
            let answer = send(&server, who, PAYROLL, "", None).await;
            assert_eq!(answer.0, status, "{who}");
        }
        let open = app(off().with_run_log(recorder.log.clone()), AuthMode::Off);
        assert_eq!(send(&open, "", PAYROLL, "", None).await.0, 404);

        let entries = recorder.entries().await;
        assert_eq!(names(&entries), ["payroll"]);
        let entry = &entries[0];
        assert_eq!(entry.kind, EntryKind::Refused);
        assert_eq!(entry.outcome, Outcome::Failed(ErrorCode::Permission));
        assert_eq!(entry.caller.as_deref(), Some("user:bob"));
        assert!(entry.run_id.is_some());
    }

    /// V8, EL-L4.
    #[tokio::test]
    async fn runlog_refusal_the_reply_is_the_same_with_and_without_a_log() {
        let recorder = Recorder::new();
        let logged = app(enforcing(Some(&recorder.log)).await, AuthMode::Enforce);
        let silent = app(enforcing(None).await, AuthMode::Enforce);
        for who in ["bob", "zed"] {
            assert_eq!(
                send(&logged, who, PAYROLL, "", None).await,
                send(&silent, who, PAYROLL, "", None).await,
                "{who}"
            );
        }
        assert_eq!(recorder.entries().await.len(), 1);
    }

    /// V9, TR-2, EL-L1: every route that takes a name.
    #[tokio::test]
    async fn runlog_refusal_stores_a_valid_label_or_invalid_name() {
        let recorder = Recorder::new();
        let server = app(enforcing(Some(&recorder.log)).await, AuthMode::Enforce);
        for uri in [
            PAYROLL,
            "/v1/orgs/acme/tables/pay.roll",
            "/v1/orgs/acme/tables/salaries/describe",
            "/v1/orgs/acme/tables/a%2Fb/describe",
            "/v1/orgs/acme/functions/a%2Fb",
        ] {
            assert_eq!(send(&server, "bob", uri, "", None).await.0, 404, "{uri}");
        }
        // A 404 that names nothing is no refusal.
        send(&server, "bob", "/v1/orgs/acme/nothing", "", None).await;

        let mut stored: Vec<String> = recorder
            .entries()
            .await
            .iter()
            .map(|entry| entry.name.as_str().to_owned())
            .collect();
        stored.sort();
        assert_eq!(
            stored,
            [
                INVALID_NAME,
                INVALID_NAME,
                INVALID_NAME,
                "payroll",
                "salaries"
            ]
        );
    }

    /// V10, PD4.
    #[tokio::test]
    async fn runlog_refusal_a_statement_names_the_refused_table_once() {
        let recorder = Recorder::new();
        let server = app(enforcing(Some(&recorder.log)).await, AuthMode::Enforce);
        let uri = "/v1/orgs/acme/statements";
        let joined = r#"{"statement":"SELECT * FROM orders JOIN payroll ON TRUE"}"#;
        assert_eq!(send(&server, "bob", uri, joined, None).await.0, 404);
        let writes = r#"{"statement":"DELETE FROM orders"}"#;
        assert_ne!(send(&server, "bob", uri, writes, None).await.0, 404);

        assert_eq!(names(&recorder.entries().await), ["payroll"]);
    }

    /// V2, TR-1.
    #[tokio::test]
    async fn runlog_refusal_carries_a_well_formed_trace_and_no_other() {
        let recorder = Recorder::new();
        let server = app(enforcing(Some(&recorder.log)).await, AuthMode::Enforce);
        let good = format!("00-{TRACE}-{SPAN}-01");
        let bad = format!("ff-{TRACE}-{SPAN}-01");
        let traced = send(&server, "bob", PAYROLL, "", Some(&good)).await;
        let refused = send(&server, "bob", PAYROLL, "", Some(&bad)).await;
        assert_eq!(traced, refused);

        let entries = recorder.entries().await;
        let traces: Vec<Option<String>> = entries
            .iter()
            .map(|entry| entry.origin.trace.map(|trace| trace.trace_id.to_string()))
            .collect();
        assert_eq!(traces, [Some(TRACE.to_owned()), None]);
        assert_ne!(entries[0].run_id, entries[1].run_id);
    }

    /// A 403 is recorded only when the handler named what was asked.
    #[tokio::test]
    async fn runlog_refusal_a_403_needs_a_name_and_standing() {
        let recorder = Recorder::new();
        let authn = Arc::new(enforcing(Some(&recorder.log)).await);
        let forbidden = |error: TableError| {
            any(move || async move {
                let mut response = Response::new(Body::empty());
                *response.status_mut() = StatusCode::FORBIDDEN;
                RefusedName::mark(&mut response, "payroll", &error);
                response
            })
        };
        let server = Router::new()
            .route(
                "/v1/orgs/{org}/tables",
                forbidden(TableError::ReadOnlyTable),
            )
            .route(
                "/v1/orgs/{org}/tables/{table}",
                forbidden(TableError::Unauthorized),
            )
            .route_layer(from_fn_with_state(authn, authenticate))
            .layer(Extension(recorder.log.clone()));
        for (who, uri) in [
            ("bob", PAYROLL),
            ("zed", PAYROLL),
            ("bob", "/v1/orgs/acme/tables"),
        ] {
            assert_eq!(send(&server, who, uri, "", None).await.0, 403);
        }
        assert_eq!(names(&recorder.entries().await), ["payroll"]);
    }

    /// A1-D1: once per key id; a failed call is asked again.
    #[tokio::test]
    async fn runlog_refusal_key_owner_is_asked_once_per_key() {
        let org = OrgId::new("acme");
        let person = Principal::user("ana", false).expect("id");
        let mut bot = Principal::service("bea-bot", false).expect("id");
        bot.key = KeyId::parse("0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f");

        let authority = Members {
            down: AtomicUsize::new(1),
            ..Members::default()
        };
        let owners = KeyOwners::default();
        assert_eq!(owners.owner(&authority, &org, &person).await, None);
        assert_eq!(authority.whoamis.load(Ordering::SeqCst), 0);
        assert_eq!(owners.owner(&authority, &org, &bot).await, None);
        for _ in 0..2 {
            let owner = owners.owner(&authority, &org, &bot).await;
            assert_eq!(owner.as_deref(), Some("user:ana"));
        }
        assert_eq!(authority.whoamis.load(Ordering::SeqCst), 2);

        let authority = Members {
            project_key: true,
            ..Members::default()
        };
        let owners = KeyOwners::default();
        for _ in 0..2 {
            assert_eq!(owners.owner(&authority, &org, &bot).await, None);
        }
        assert_eq!(authority.whoamis.load(Ordering::SeqCst), 1);
    }
}
