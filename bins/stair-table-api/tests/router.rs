// SPDX-License-Identifier: Apache-2.0
//! In-process router tests (V32, V50, V67). The directory fake holds no row
//! state and counts calls. No store fake exists: a request that passes every
//! check reaches `OrgDatabases`, whose secret is unset, and answers 503.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::http::{Request, Response};
use stair_bridge::SecretSource;
use stair_codec::{
    ColumnId, LakeColumn, LakeLayout, LakeType, LayoutSpec, Revision, TableId, WriteMode,
};
use stair_log::{MemLog, StreamId};
use stair_table::{
    AuthMode, Authz, Bounds, ColumnDecl, ColumnName, LakeEngine, LakePage, LakeProducer,
    LakeSelect, LakeStatement, LogFormat, OrgAuthority, OrgDatabases, OrgId, OrgRole, Page,
    PgRelation, PhysicalTableId, Principal, Refusal, ResolvedTable, SecretRef, StatementColumn,
    StatementRows, TableDirectory, TableError, TableKind, TableName, TableService, TableShape,
    TableSummary, TokenRole, WriterId,
};
use stair_table_api::logs::SharedLog;
use stair_table_api::rest::runs::{RunsState, routes};
use stair_table_api::rest::{AppState, stage::Stage};
use stair_table_api::{Limits, router};
use tower::ServiceExt;

const MAX_URL: usize = 200;
const REVISION: u64 = 7;

#[derive(Default)]
struct Directory {
    calls: AtomicUsize,
    list_calls: AtomicUsize,
    fail_list: AtomicBool,
    page: Mutex<Option<Page>>,
    orgs: Mutex<Vec<String>>,
}

#[async_trait]
impl TableDirectory for Directory {
    async fn resolve(&self, org: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.orgs
            .lock()
            .expect("orgs")
            .push(org.as_str().to_owned());
        table(org, name).ok_or(TableError::NotFound)
    }

    async fn list(&self, _: &OrgId, page: Page) -> Result<Vec<TableSummary>, TableError> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        *self.page.lock().expect("page") = Some(page);
        if self.fail_list.load(Ordering::SeqCst) {
            return Err(TableError::Unavailable {
                retry_after: Duration::from_secs(1),
            });
        }
        Ok(vec![
            TableSummary {
                name: TableName::new("zeta"),
                kind: TableKind::Lake,
                schema_revision: 2,
                table_id: [2; 16],
                key_columns: 0,
            },
            TableSummary {
                name: TableName::new("alpha"),
                kind: TableKind::Operational,
                schema_revision: 7,
                table_id: [7; 16],
                key_columns: 0,
            },
        ])
    }
}

fn table(org: &OrgId, name: &TableName) -> Option<ResolvedTable> {
    let (revision, columns, key, mode, shape) = match name.as_str() {
        "orders" => (
            REVISION,
            cols(&[("id", "bigint", false), ("name", "varchar", true)]),
            vec!["id"],
            WriteMode::Upsert,
            operational("orders"),
        ),
        "secrets" if org.as_str() == "beta" => (
            REVISION,
            cols(&[("id", "bigint", false)]),
            vec!["id"],
            WriteMode::Upsert,
            operational("secrets"),
        ),
        "keyed" => (
            3,
            cols(&[("order_id", "bigint", false), ("status", "varchar", true)]),
            vec!["order_id"],
            WriteMode::Upsert,
            lake("keyed", WriteMode::Upsert),
        ),
        "put" => (
            3,
            vec![ColumnDecl {
                name: ColumnName::new("order_id"),
                data_type: "bigint".to_owned(),
                nullable: false,
                column_id: 1,
            }],
            vec!["order_id"],
            WriteMode::Upsert,
            lake("put", WriteMode::Upsert),
        ),
        "pair" => (
            4,
            cols(&[
                ("a", "bigint", false),
                ("b", "bigint", false),
                ("note", "varchar", true),
            ]),
            vec!["a", "b"],
            WriteMode::Upsert,
            lake("pair", WriteMode::Upsert),
        ),
        "events" => (
            5,
            cols(&[("event", "varchar", true)]),
            vec![],
            WriteMode::AppendOnly,
            lake("events", WriteMode::AppendOnly),
        ),
        _ => return None,
    };
    Some(ResolvedTable {
        engine_owned: false,
        org: org.clone(),
        name: name.clone(),
        physical: PhysicalTableId::new("phys"),
        table_id: [0; 16],
        definition_version: 1,
        schema_revision: revision,
        columns,
        key: key.into_iter().map(ColumnName::new).collect(),
        write_mode: mode,
        barrier_open: false,
        read_only: false,
        shape,
        catalog_revision: 1,
        org_db_secret_ref: SecretRef::new("STAIR_TABLE_API_TEST_NO_SUCH_SECRET"),
        kafka_secret_ref: None,
    })
}

fn cols(spec: &[(&str, &str, bool)]) -> Vec<ColumnDecl> {
    spec.iter()
        .map(|(name, data_type, nullable)| ColumnDecl {
            name: ColumnName::new(*name),
            data_type: (*data_type).to_owned(),
            nullable: *nullable,
            column_id: 0,
        })
        .collect()
}

fn operational(name: &str) -> TableShape {
    TableShape::Operational {
        relation: PgRelation {
            schema: "acme".into(),
            table: name.into(),
        },
        mirrored: false,
        synced: false,
    }
}

fn lake(name: &str, mode: WriteMode) -> TableShape {
    TableShape::Lake {
        producer: LakeProducer::KafkaTopic,
        stream: StreamId::new(name),
        sink_writer: WriterId::new("sink"),
        layout: layout(mode),
    }
}

fn layout(mode: WriteMode) -> LakeLayout {
    let revision = Revision::new(1).expect("revision");
    let id = ColumnId::new(1).expect("column");
    let (columns, key) = match mode {
        WriteMode::AppendOnly => (Vec::new(), Vec::new()),
        WriteMode::Upsert => (
            vec![LakeColumn {
                id,
                ty: LakeType::Bigint,
                nullable: false,
                added_in: revision,
                dropped_in: None,
            }],
            vec![id],
        ),
    };
    LakeLayout::new(LayoutSpec {
        table: TableId([0; 16]),
        revision,
        stream: stair_codec::StreamKind::TableApi,
        columns,
        key,
        record_id_inputs: Vec::new(),
    })
    .expect("layout")
}

fn app(mode: AuthMode) -> (axum::Router, Arc<Directory>) {
    app_with(
        mode,
        Limits {
            max_url_bytes: MAX_URL,
            ..Limits::default()
        },
    )
}

fn app_with(mode: AuthMode, limits: Limits) -> (axum::Router, Arc<Directory>) {
    app_engine(mode, limits, None)
}

fn app_engine(
    mode: AuthMode,
    limits: Limits,
    engine: Option<Arc<dyn LakeEngine>>,
) -> (axum::Router, Arc<Directory>) {
    let directory = Arc::new(Directory::default());
    let log = MemLog::new(1);
    log.create_stream("put");
    let service = TableService::new(
        directory.clone(),
        Arc::new(SharedLog::new(Arc::new(log), LogFormat::MEM_1)),
        Arc::new(OrgDatabases::new(SecretSource::from_env(), mode)),
        engine,
        Bounds::default(),
        std::time::Duration::from_secs(1),
    );
    let state = AppState {
        service: Arc::new(service),
        limits: Arc::new(limits),
        stage: Stage::V1,
        auth_mode: mode,
    };
    (router(state), directory)
}

async fn call(
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (Response<Body>, Arc<Directory>) {
    let (router, directory) = app(AuthMode::Off);
    let mut request = Request::builder().method(method).uri(uri);
    for (key, value) in headers {
        request = request.header(*key, *value);
    }
    let response = router
        .oneshot(request.body(Body::from(body.to_owned())).expect("request"))
        .await
        .expect("response");
    (response, directory)
}

async fn send(
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (Response<Body>, usize) {
    let (response, directory) = call(method, uri, headers, body).await;
    let calls = directory.calls.load(Ordering::SeqCst);
    (response, calls)
}

async fn text(response: Response<Body>) -> String {
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    String::from_utf8(bytes.to_vec()).expect("utf8")
}

const ORDERS: &str = "/v1/orgs/acme/tables/orders";
const JSON: (&str, &str) = ("content-type", "application/json");

/// A router built without the route layer serves no caller under `enforce` (AZ-2): every data
/// route answers 401 and the directory is never asked.
#[tokio::test]
async fn an_enforcing_router_without_the_route_layer_refuses_every_data_route() {
    let requests = [
        ("GET", ORDERS, ""),
        ("POST", "/v1/orgs/acme/statements", "{}"),
        ("GET", "/v1/orgs/acme/functions/f", ""),
        ("GET", "/v1/orgs/acme/tables", ""),
        ("GET", "/v1/orgs/acme/tables/orders/describe", ""),
    ];
    for (method, uri, body) in requests {
        let (router, directory) = app(AuthMode::Enforce);
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_owned()))
            .expect("request");
        let response = router.oneshot(request).await.expect("response");
        assert_eq!(response.status(), 401, "{uri}");
        assert_eq!(response.headers()["www-authenticate"], "Bearer", "{uri}");
        assert_eq!(directory.calls.load(Ordering::SeqCst), 0, "{uri}");
    }
}

#[tokio::test]
async fn healthz_reports_the_auth_mode() {
    for mode in [AuthMode::Off, AuthMode::Enforce] {
        let (router, _) = app(mode);
        let response = router
            .oneshot(
                Request::get("/healthz")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), 200);
        let body = text(response).await;
        assert_eq!(
            body,
            format!(r#"{{"status":"ok","auth_mode":"{}"}}"#, mode.as_str())
        );
    }
}

#[tokio::test]
async fn a_plain_post_reaches_the_service_once() {
    let (response, calls) = send("POST", ORDERS, &[JSON], r#"{"id":1,"name":"a"}"#).await;
    assert_eq!(response.status(), 503, "no org database in process");
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn an_isolation_prefer_item_is_refused_and_an_isolation_header_is_ignored() {
    let (response, calls) = send(
        "POST",
        ORDERS,
        &[JSON, ("prefer", "isolation=serializable")],
        r#"{"id":1}"#,
    )
    .await;
    assert_eq!(response.status(), 400);
    assert!(text(response).await.contains("invalid_filter"));
    assert_eq!(calls, 0);

    let (response, calls) = send(
        "POST",
        ORDERS,
        &[JSON, ("isolation", "serializable")],
        r#"{"id":1}"#,
    )
    .await;
    assert_eq!(response.status(), 503);
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn non_r17_methods_and_head_are_501_with_no_call() {
    for method in ["PUT", "OPTIONS", "HEAD"] {
        let (response, calls) = send(method, ORDERS, &[], "").await;
        assert_eq!(response.status(), 501, "{method}");
        assert_eq!(calls, 0, "{method}");
    }
}

#[tokio::test]
async fn the_url_limit_answers_before_routing() {
    let long = format!("/nowhere/{}", "a".repeat(MAX_URL));
    let (response, calls) = send("GET", &long, &[], "").await;
    assert_eq!(response.status(), 400);
    assert_eq!(calls, 0);

    let (response, _) = send("GET", "/nowhere", &[], "").await;
    assert_eq!(response.status(), 404);
    let body = text(response).await;
    assert!(body.contains("No route serves this path."), "{body}");

    let at_limit = format!("{ORDERS}?id=eq.{}", "1".repeat(MAX_URL - ORDERS.len() - 7));
    assert_eq!(at_limit.len(), MAX_URL);
    let (response, calls) = send("GET", &at_limit, &[], "").await;
    assert_ne!(response.status(), 400, "a URL at the limit is accepted");
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn a_filterless_patch_is_400_before_the_stage_gate() {
    for headers in [&[JSON][..], &[JSON, ("prefer", "count=exact")][..]] {
        let (response, calls) = send("PATCH", ORDERS, headers, r#"{"name":"b"}"#).await;
        assert_eq!(response.status(), 400);
        assert!(text(response).await.contains("invalid_filter"));
        assert_eq!(calls, 0);
    }
}

#[tokio::test]
async fn a_deferred_feature_is_501_before_the_table_is_resolved() {
    let (response, calls) = send(
        "GET",
        "/v1/orgs/acme/tables/nope",
        &[("prefer", "count=exact")],
        "",
    )
    .await;
    assert_eq!(response.status(), 501);
    assert_eq!(calls, 0);
}

#[tokio::test]
async fn an_unknown_table_is_404_after_one_lookup() {
    let (response, calls) = send("GET", "/v1/orgs/acme/tables/nope", &[], "").await;
    assert_eq!(response.status(), 404);
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn an_invalid_body_is_400_with_no_call() {
    let (response, calls) = send("POST", ORDERS, &[JSON], "[1,2").await;
    assert_eq!(response.status(), 400);
    assert!(text(response).await.contains("invalid_record"));
    assert_eq!(calls, 0);
}

#[tokio::test]
async fn a_stale_schema_revision_is_409_and_wins_over_a_bad_token() {
    let (response, calls) = send(
        "GET",
        ORDERS,
        &[("stair-schema-revision", "1"), ("stair-token", "!!bad")],
        "",
    )
    .await;
    assert_eq!(response.status(), 409);
    assert_eq!(
        response
            .headers()
            .get("stair-schema-revision")
            .map(|v| v.to_str().expect("ascii")),
        Some("7")
    );
    assert!(text(response).await.contains("stale_schema"));
    assert_eq!(calls, 1);
}

const TABLES: &str = "/v1/orgs/acme/tables";
const LIMITS_JSON: &str = r#"{"max_rows":1000,"max_body_rows":1000,"max_in_list":500}"#;
const OPS_ROW: &str = r#"{"read":{"allowed":true,"select":true,"order":true,"limit":true,"offset":true,"or":true},"insert":true,"upsert":{"allowed":true,"on_conflict_required":false},"update":true,"delete":true,"representation":true,"idempotency_key":true}"#;
const OPS_UPSERT: &str = r#"{"read":{"allowed":true,"select":true,"order":true,"limit":true,"offset":true,"or":true},"insert":false,"upsert":{"allowed":true,"on_conflict_required":true},"update":false,"delete":true,"representation":false,"idempotency_key":false}"#;
const OPS_APPEND: &str = r#"{"read":{"allowed":true,"select":true,"order":true,"limit":true,"offset":true,"or":true},"insert":true,"upsert":{"allowed":false,"on_conflict_required":false},"update":false,"delete":false,"representation":false,"idempotency_key":false}"#;
const CMP: &str = r#"["eq","neq","gt","gte","lt","lte","in","is"]"#;
const TEXT: &str = r#"["eq","neq","gt","gte","lt","lte","in","is","ilike"]"#;

fn orders_body() -> String {
    format!(
        r#"{{"name":"orders","kind":"operational","schema_revision":7,"key":["id"],"warnings":[],"columns":[{{"name":"id","type":"bigint","nullable":false,"key":true,"operators":{CMP}}},{{"name":"name","type":"varchar","nullable":true,"key":false,"operators":{TEXT}}}],"operations":{OPS_ROW},"limits":{LIMITS_JSON}}}"#
    )
}

fn keyed_body() -> String {
    format!(
        r#"{{"name":"keyed","kind":"lake","write_mode":"upsert","schema_revision":3,"key":["order_id"],"warnings":[],"columns":[{{"name":"order_id","type":"bigint","nullable":false,"key":true,"operators":{CMP}}},{{"name":"status","type":"varchar","nullable":true,"key":false,"operators":{TEXT}}}],"operations":{OPS_UPSERT},"limits":{LIMITS_JSON}}}"#
    )
}

fn pair_body() -> String {
    format!(
        r#"{{"name":"pair","kind":"lake","write_mode":"upsert","schema_revision":4,"key":["a","b"],"lookup":{{"key":["a","b"],"operators":["eq","in"]}},"warnings":[],"columns":[{{"name":"a","type":"bigint","nullable":false,"key":true,"operators":{CMP}}},{{"name":"b","type":"bigint","nullable":false,"key":true,"operators":{CMP}}},{{"name":"note","type":"varchar","nullable":true,"key":false,"operators":{TEXT}}}],"operations":{OPS_UPSERT},"limits":{LIMITS_JSON}}}"#
    )
}

fn events_body() -> String {
    format!(
        r#"{{"name":"events","kind":"lake","write_mode":"append_only","schema_revision":5,"key":[],"warnings":[],"columns":[{{"name":"event","type":"varchar","nullable":true,"key":false,"operators":{TEXT}}}],"operations":{OPS_APPEND},"limits":{LIMITS_JSON}}}"#
    )
}

fn no_v1_1(body: &str) {
    for banned in [
        "\"like\"",
        "\"count\"",
        "\"range\"",
        "\"head\"",
        "ignore-duplicates",
        "content-range",
    ] {
        assert!(!body.contains(banned), "{banned} listed in {body}");
    }
}

async fn status(method: &str, uri: &str, headers: &[(&str, &str)], body: &str) -> u16 {
    let (response, _) = call(method, uri, headers, body).await;
    response.status().as_u16()
}

#[tokio::test]
async fn list_and_describe_match_the_discover_contract() {
    let (response, directory) = call(
        "GET",
        TABLES,
        &[("stair-schema-revision", "1"), ("prefer", "count=exact")],
        "",
    )
    .await;
    assert_eq!(response.status(), 200);
    // Compared as JSON: member order follows `serde_json`'s `preserve_order`, which another
    // workspace crate turns on, so the byte order of a workspace build differs from `-p`.
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&text(response).await).expect("list is JSON"),
        serde_json::json!([
            {"name": "alpha", "kind": "operational", "schema_revision": 7, "warnings": [
                {"code": "no_key", "hint": "declare a key to mirror updates and deletes",
                 "message": "no key: lake copy is insert-only"}]},
            {"name": "zeta", "kind": "lake", "schema_revision": 2, "warnings": []}
        ])
    );
    let page = directory.page.lock().expect("page").expect("recorded");
    assert_eq!(
        page,
        Page {
            offset: 0,
            limit: None
        }
    );
    assert_eq!(directory.calls.load(Ordering::SeqCst), 0);
    assert_eq!(directory.list_calls.load(Ordering::SeqCst), 1);

    let (response, directory) =
        call("GET", &format!("{TABLES}?limit=5000&offset=4"), &[], "").await;
    assert_eq!(response.status(), 200);
    let page = directory.page.lock().expect("page").expect("recorded");
    assert_eq!(
        page,
        Page {
            offset: 0,
            limit: None
        }
    );

    let (response, directory) = call("GET", &format!("{TABLES}?limit=5&offset=2"), &[], "").await;
    let page = directory.page.lock().expect("page").expect("recorded");
    assert_eq!(response.status(), 200);
    assert_eq!(
        page,
        Page {
            offset: 0,
            limit: None
        }
    );

    let (response, directory) = call("GET", &format!("{TABLES}?foo=bar"), &[], "").await;
    assert_eq!(response.status(), 400);
    assert!(text(response).await.contains("invalid_filter"));
    assert_eq!(directory.list_calls.load(Ordering::SeqCst), 0);
    assert_eq!(directory.calls.load(Ordering::SeqCst), 0);

    let (response, directory) = call("GET", &format!("{TABLES}?select=id"), &[], "").await;
    assert_eq!(response.status(), 400);
    assert_eq!(directory.list_calls.load(Ordering::SeqCst), 0);

    for (path, expected, revision) in [
        (format!("{TABLES}/orders/describe"), orders_body(), "7"),
        (format!("{TABLES}/keyed/describe"), keyed_body(), "3"),
        (format!("{TABLES}/pair/describe"), pair_body(), "4"),
        (format!("{TABLES}/events/describe"), events_body(), "5"),
    ] {
        let (response, _) = call(
            "GET",
            &path,
            &[("stair-schema-revision", "1"), ("prefer", "count=exact")],
            "",
        )
        .await;
        assert_eq!(response.status(), 200, "{path}");
        assert_eq!(
            response
                .headers()
                .get("stair-schema-revision")
                .and_then(|value| value.to_str().ok()),
            Some(revision),
            "{path}"
        );
        assert!(response.headers().get("stair-token").is_none(), "{path}");
        let body = text(response).await;
        no_v1_1(&body);
        assert_eq!(body, expected, "{path}");
    }

    let (response, directory) = call("GET", &format!("{TABLES}/missing/describe"), &[], "").await;
    assert_eq!(response.status(), 404);
    let body = text(response).await;
    assert!(body.contains("not_found"), "{body}");
    assert!(body.contains("No such table"), "{body}");
    assert_eq!(directory.calls.load(Ordering::SeqCst), 1);
    assert_eq!(directory.list_calls.load(Ordering::SeqCst), 0);

    let (router, directory) = app(AuthMode::Off);
    directory.fail_list.store(true, Ordering::SeqCst);
    let response = router
        .oneshot(Request::get(TABLES).body(Body::empty()).expect("request"))
        .await
        .expect("response");
    assert_eq!(response.status(), 503);
    assert!(text(response).await.contains("unavailable"));
    assert_eq!(directory.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn schema_change_shapes_are_501_and_reach_no_fake() {
    for method in ["POST", "PATCH", "DELETE", "PUT"] {
        let (response, directory) = call(method, TABLES, &[JSON], r#"{"name":"items"}"#).await;
        assert_eq!(response.status(), 501, "{method}");
        assert!(text(response).await.contains(
            "Schema changes are not available over REST in Stage 1. Change the schema with ApplyOrgDocument."
        ));
        assert_eq!(directory.calls.load(Ordering::SeqCst), 0, "{method}");
        assert_eq!(directory.list_calls.load(Ordering::SeqCst), 0, "{method}");
    }
    let (response, directory) = call("HEAD", TABLES, &[], "").await;
    assert_eq!(response.status(), 501);
    assert_eq!(directory.calls.load(Ordering::SeqCst), 0);
    assert_eq!(directory.list_calls.load(Ordering::SeqCst), 0);

    let (response, directory) = call("PUT", ORDERS, &[], "").await;
    assert_eq!(response.status(), 501);
    assert!(
        text(response)
            .await
            .contains("Not supported for this request. describe lists what this table accepts.")
    );
    assert_eq!(directory.calls.load(Ordering::SeqCst), 0);

    let (response, directory) = call("DELETE", ORDERS, &[], "").await;
    assert_eq!(response.status(), 400);
    assert!(text(response).await.contains("invalid_filter"));
    assert_eq!(directory.calls.load(Ordering::SeqCst), 0);

    let (response, directory) = call("GET", &format!("{ORDERS}/schema"), &[], "").await;
    assert_eq!(response.status(), 404);
    assert_eq!(directory.calls.load(Ordering::SeqCst), 0);
    assert_eq!(directory.list_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn described_operators_agree_with_the_route() {
    let reach = [
        ("GET", format!("{ORDERS}?id=eq.1"), 503),
        ("GET", format!("{ORDERS}?id=neq.1"), 503),
        ("GET", format!("{ORDERS}?id=gt.1"), 503),
        ("GET", format!("{ORDERS}?id=gte.1"), 503),
        ("GET", format!("{ORDERS}?id=lt.1"), 503),
        ("GET", format!("{ORDERS}?id=lte.1"), 503),
        ("GET", format!("{ORDERS}?id=in.(1)"), 503),
        ("GET", format!("{ORDERS}?id=is.null"), 503),
        ("GET", format!("{ORDERS}?name=ilike.*a*"), 503),
        ("GET", format!("{ORDERS}?order=id"), 503),
        ("GET", format!("{ORDERS}?limit=1"), 503),
        ("GET", format!("{ORDERS}?offset=1"), 503),
        ("GET", format!("{ORDERS}?select=name"), 503),
        ("GET", format!("{ORDERS}?or=(id.eq.1,name.eq.a)"), 503),
        ("GET", format!("{TABLES}/keyed?order_id=eq.1"), 503),
        ("GET", format!("{TABLES}/keyed?order_id=in.(1)"), 503),
        (
            "GET",
            format!("{TABLES}/keyed?select=status&order_id=eq.1"),
            503,
        ),
        ("GET", format!("{TABLES}/pair?a=eq.1&b=eq.2"), 503),
        ("GET", format!("{TABLES}/pair?a=in.(1)&b=eq.2"), 503),
    ];
    for (method, uri, expect) in reach {
        assert_eq!(status(method, &uri, &[], "").await, expect, "{uri}");
    }
    assert_eq!(
        status("POST", ORDERS, &[JSON], r#"{"id":1,"name":"a"}"#).await,
        503
    );
    assert_eq!(
        status(
            "POST",
            ORDERS,
            &[JSON, ("prefer", "resolution=merge-duplicates")],
            r#"{"id":1,"name":"a"}"#
        )
        .await,
        503
    );
    assert_eq!(
        status(
            "POST",
            ORDERS,
            &[JSON, ("prefer", "return=representation")],
            r#"{"id":1,"name":"a"}"#
        )
        .await,
        503
    );
    assert_eq!(
        status(
            "POST",
            ORDERS,
            &[JSON, ("idempotency-key", "abc")],
            r#"{"id":1,"name":"a"}"#
        )
        .await,
        503
    );
    assert_eq!(
        status(
            "PATCH",
            &format!("{ORDERS}?id=eq.1"),
            &[JSON],
            r#"{"name":"b"}"#
        )
        .await,
        503
    );
    assert_eq!(
        status("DELETE", &format!("{ORDERS}?id=eq.1"), &[], "").await,
        503
    );

    let refused = [
        ("GET", format!("{ORDERS}?id=ilike.*a*")),
        ("GET", format!("{ORDERS}?id=like.*a*")),
    ];
    for (method, uri) in refused {
        let got = status(method, &uri, &[], "").await;
        assert!(got == 400 || got == 501, "{uri} -> {got}");
    }
    // A Lake read takes the Operational features; with no read engine it is the 503 (D-IC14).
    for uri in [
        format!("{TABLES}/keyed?status=eq.x"),
        format!("{TABLES}/keyed?order_id=neq.1"),
        format!("{TABLES}/keyed?order=order_id&limit=1&offset=1"),
        format!("{TABLES}/keyed?or=(order_id.eq.1,order_id.eq.2)"),
        format!("{TABLES}/pair?a=eq.1"),
        format!("{TABLES}/events"),
        format!("{TABLES}/events?event=eq.a"),
    ] {
        assert_eq!(status("GET", &uri, &[], "").await, 503, "{uri}");
    }
    for (method, uri, headers, body) in [
        (
            "POST",
            format!("{TABLES}/keyed"),
            &[JSON][..],
            r#"{"order_id":1}"#,
        ),
        (
            "POST",
            format!("{TABLES}/keyed?on_conflict=order_id"),
            &[JSON, ("prefer", "return=representation")][..],
            r#"{"order_id":1}"#,
        ),
        (
            "POST",
            format!("{TABLES}/keyed"),
            &[JSON, ("idempotency-key", "abc")][..],
            r#"{"order_id":1}"#,
        ),
        (
            "POST",
            format!("{TABLES}/keyed"),
            &[JSON, ("prefer", "resolution=merge-duplicates")][..],
            r#"{"order_id":1}"#,
        ),
        (
            "PATCH",
            format!("{TABLES}/keyed?order_id=eq.1"),
            &[JSON][..],
            r#"{"status":"open"}"#,
        ),
        (
            "DELETE",
            format!("{TABLES}/keyed?order_id=eq.1"),
            &[][..],
            "",
        ),
        (
            "POST",
            format!("{TABLES}/events"),
            &[JSON, ("prefer", "resolution=merge-duplicates")][..],
            r#"{"event":"a"}"#,
        ),
    ] {
        let got = status(method, &uri, headers, body).await;
        assert!(got == 400 || got == 501, "{method} {uri} -> {got}");
    }
}

#[tokio::test]
async fn a_lake_post_answers_200_with_one_object_per_row() {
    let (response, _) = call(
        "POST",
        &format!("{TABLES}/put?on_conflict=order_id"),
        &[JSON, ("prefer", "resolution=merge-duplicates")],
        r#"[{"order_id":42},{"order_id":43}]"#,
    )
    .await;
    assert_eq!(response.status(), 200);
    assert!(response.headers().contains_key("stair-token"));
    let body = text(response).await;
    assert_eq!(
        body,
        r#"[{"index":0,"status":"appended","retryable":null},{"index":1,"status":"appended","retryable":null}]"#
    );
}

const STATEMENTS_URI: &str = "/v1/orgs/acme/statements";

struct Reply {
    status: u16,
    body: String,
    calls: usize,
    orgs: Vec<String>,
}

/// Four rows of `(a)` for every statement, so a `row_limit` of 2 truncates.
struct RowsEngine;

#[async_trait]
impl LakeEngine for RowsEngine {
    async fn read(&self, _: &OrgId, _: &LakeSelect) -> Result<LakePage, TableError> {
        Err(TableError::NotFound)
    }

    async fn query(&self, _: &OrgId, sql: &LakeStatement) -> Result<StatementRows, TableError> {
        assert!(sql.schema_sql().contains("LIMIT"), "{}", sql.schema_sql());
        Ok(StatementRows {
            columns: vec![StatementColumn {
                name: "a".to_owned(),
                type_name: "Int64".to_owned(),
            }],
            rows: (1..=4).map(|n| vec![serde_json::json!(n)]).collect(),
        })
    }
}

async fn statement_raw(
    limits: Limits,
    engine: Option<Arc<dyn LakeEngine>>,
    method: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Reply {
    let (router, directory) = app_engine(AuthMode::Off, limits, engine);
    let mut request = Request::builder().method(method).uri(STATEMENTS_URI);
    for (key, value) in headers {
        request = request.header(*key, *value);
    }
    let response = router
        .oneshot(request.body(Body::from(body.to_owned())).expect("request"))
        .await
        .expect("response");
    let status = response.status().as_u16();
    Reply {
        status,
        body: text(response).await,
        calls: directory.calls.load(Ordering::SeqCst),
        orgs: directory.orgs.lock().expect("orgs").clone(),
    }
}

async fn statement_json(limits: Limits, engine: Option<Arc<dyn LakeEngine>>, body: &str) -> Reply {
    statement_raw(limits, engine, "POST", &[JSON], body).await
}

async fn run(statement: &str) -> Reply {
    let body = serde_json::json!({ "statement": statement }).to_string();
    statement_json(Limits::default(), None, &body).await
}

/// (statement, status, code or "", directory calls)
async fn statement_expect(rows: &[(&str, u16, &str, usize)]) {
    for (statement, status, code, calls) in rows {
        let got = run(statement).await;
        assert_eq!(got.status, *status, "{statement}: {}", got.body);
        assert_eq!(got.calls, *calls, "{statement}");
        if !code.is_empty() {
            assert!(
                got.body.contains(&format!("\"code\":\"{code}\"")),
                "{statement}: {}",
                got.body
            );
        }
        if got.status != 503 {
            assert!(!got.body.contains(statement), "{statement}");
        }
    }
}

#[tokio::test]
async fn statements_pick_the_engine_by_table_kind_and_refuse_what_cannot_run() {
    statement_expect(&[
        // Operational only: the store, which has no secret here; one resolve per name.
        (
            "SELECT o.id FROM orders o JOIN orders p ON p.id = o.id WHERE o.id > 2",
            503,
            "unavailable",
            1,
        ),
        (
            "SELECT count(*) FROM orders GROUP BY name",
            503,
            "unavailable",
            1,
        ),
        // Lake only: the engine, which this app has none of.
        ("SELECT * FROM keyed", 503, "unavailable", 1),
        // Mixed with an Operational table that has no mirror.
        (
            "SELECT * FROM keyed JOIN orders ON TRUE",
            501,
            "not_supported",
            2,
        ),
        ("EXPLAIN SELECT * FROM keyed", 501, "not_supported", 1),
        ("SELECT 1", 400, "invalid_filter", 0),
        ("SELECT pg_sleep(1) FROM orders", 501, "not_supported", 0),
        ("SELECT * FROM orders FOR UPDATE", 501, "not_supported", 0),
    ])
    .await;
    let mixed = run("SELECT * FROM keyed JOIN orders ON TRUE").await;
    assert!(
        mixed.body.contains("orders") && mixed.body.contains("mirror"),
        "{}",
        mixed.body
    );
}

#[tokio::test]
async fn statements_reply_with_the_manifest_the_rows_truncated_and_sources() {
    let engine: Arc<dyn LakeEngine> = Arc::new(RowsEngine);
    let body = r#"{"statement":"SELECT a FROM keyed WHERE a > :n","parameters":[{"name":"n","value":"0","type":"INT"}],"row_limit":2}"#;
    let got = statement_json(Limits::default(), Some(engine), body).await;
    assert_eq!(got.status, 200, "{}", got.body);
    let json: serde_json::Value = serde_json::from_str(&got.body).expect("json");
    assert_eq!(json["status"]["state"], "SUCCEEDED");
    assert_eq!(json["manifest"]["format"], "JSON_ARRAY");
    assert_eq!(json["manifest"]["truncated"], true);
    assert_eq!(json["manifest"]["total_row_count"], 2);
    assert_eq!(json["manifest"]["schema"]["columns"][0]["name"], "a");
    assert_eq!(json["manifest"]["sources"][0]["table"], "keyed");
    assert_eq!(json["manifest"]["sources"][0]["engine"], "iceberg");
    assert_eq!(json["result"]["data_array"], serde_json::json!([[1], [2]]));
}

#[tokio::test]
async fn statements_writes_and_extra_statements_are_refused_before_the_directory() {
    for write in [
        "INSERT INTO orders (id) VALUES (9)",
        "UPDATE orders SET name = 'zz9'",
        "DELETE FROM orders",
        "DROP TABLE orders",
        "SET x = 1",
        "COPY orders TO STDOUT",
    ] {
        let got = run(write).await;
        assert_eq!((got.status, got.calls), (501, 0), "{write}");
        assert!(got.body.contains("read-only"), "{write}");
        assert!(!got.body.contains(write), "{write}");
    }
    statement_expect(&[
        ("SELECT 1; DELETE FROM orders", 400, "invalid_filter", 0),
        (
            "SELECT id FROM orders; SELECT id FROM orders",
            400,
            "invalid_filter",
            0,
        ),
        (";", 400, "invalid_filter", 0),
        ("SELEC id", 400, "invalid_filter", 0),
    ])
    .await;
}

#[tokio::test]
async fn statements_qualified_names_never_reach_another_org() {
    for statement in [
        "SELECT id FROM beta.orders",
        "SELECT id FROM public.orders",
        "SELECT * FROM orders JOIN beta.secrets ON TRUE",
    ] {
        let got = run(statement).await;
        assert_eq!((got.status, got.calls), (400, 0), "{statement}");
        assert!(got.body.contains("invalid_filter"), "{statement}");
        assert!(!got.orgs.iter().any(|org| org == "beta"));
    }
    let secret = run("SELECT id FROM secrets").await;
    let missing = run("SELECT id FROM nosuch").await;
    assert_eq!((secret.status, missing.status), (404, 404));
    assert!(secret.body.contains("not_found"));
    assert_eq!(secret.body, missing.body);
    assert_eq!(secret.orgs, vec!["acme".to_owned()]);
    assert_eq!(run("SELECT * FROM pg_roles").await.status, 404);
}

#[tokio::test]
async fn statements_size_limit_boundary_and_body_shapes() {
    const N: usize = 40;
    let limits = || Limits {
        max_sql_bytes: N,
        ..Limits::default()
    };
    let base = "SELECT id FROM orders LIMIT 1";
    let body = |statement: &str| serde_json::json!({ "statement": statement }).to_string();
    let at = format!("{base:<N$}");
    let over = format!("{base:<width$}", width = N + 1);
    let got = statement_json(limits(), None, &body(&at)).await;
    assert_eq!(got.status, 503, "{}", got.body);
    let got = statement_json(limits(), None, &body(&over)).await;
    assert_eq!((got.status, got.calls), (400, 0));
    assert!(got.body.contains("invalid_filter") && got.body.contains("max_sql_bytes=40"));

    for body in [
        "not-json",
        "{}",
        r#"{"statement": 5}"#,
        r#"{"statement": "SELECT 1", "wait_timeout": "5s"}"#,
        r#"{"statement": "SELECT 1", "parameters": [{"name": "a", "value": "1", "type": "INT", "x": 1}]}"#,
        r#"[{"statement": "SELECT 1"}]"#,
    ] {
        let got = statement_json(Limits::default(), None, body).await;
        assert_eq!((got.status, got.calls), (400, 0), "{body}");
        assert!(got.body.contains("invalid_record"), "{body}");
    }
    let ok = r#"{"statement": "SELECT id FROM orders"}"#;
    let got = statement_raw(
        Limits::default(),
        None,
        "POST",
        &[("content-type", "text/plain")],
        ok,
    )
    .await;
    assert_eq!((got.status, got.calls), (415, 0));
    let got = statement_raw(Limits::default(), None, "POST", &[], ok).await;
    assert_eq!(got.status, 415);
    let got = statement_raw(Limits::default(), None, "GET", &[], "").await;
    assert_eq!((got.status, got.calls), (501, 0));
}

/// V6: a duplicate key keeps its last value; an unknown field is still a body-shape refusal.
#[tokio::test]
async fn statement_duplicate_key_runs_the_last_value() {
    let engine: Arc<dyn LakeEngine> = Arc::new(RowsEngine);
    let body = r#"{"statement":"DELETE FROM orders","statement":"SELECT a FROM keyed"}"#;
    let got = statement_json(Limits::default(), Some(engine.clone()), body).await;
    assert_eq!(got.status, 200, "{}", got.body);
    let json: serde_json::Value = serde_json::from_str(&got.body).expect("json");
    assert_eq!(json["manifest"]["sources"][0]["table"], "keyed");

    let body = r#"{"statement":"SELECT a FROM keyed","statement":"DELETE FROM orders"}"#;
    let got = statement_json(Limits::default(), Some(engine.clone()), body).await;
    assert_eq!((got.status, got.calls), (501, 0), "{}", got.body);
    assert!(got.body.contains("read-only"), "{}", got.body);

    let body = r#"{"statement":"SELECT a FROM keyed","row_limit":2,"extra":1}"#;
    let got = statement_json(Limits::default(), Some(engine), body).await;
    assert_eq!((got.status, got.calls), (400, 0), "{}", got.body);
    assert!(
        got.body.contains("\"code\":\"invalid_record\""),
        "{}",
        got.body
    );
    assert!(got.body.contains("Send one JSON object"), "{}", got.body);
}

#[tokio::test]
async fn the_old_sql_route_is_gone_and_a_bad_parameter_is_400() {
    let (response, calls) = send(
        "POST",
        "/v1/orgs/acme/sql",
        &[JSON],
        r#"{"sql":"SELECT 1"}"#,
    )
    .await;
    assert_eq!((response.status().as_u16(), calls), (404, 0));
    let body = r#"{"statement":"SELECT * FROM keyed WHERE a = :n","parameters":[{"name":"n","value":"five","type":"INT"}]}"#;
    let got = statement_json(Limits::default(), None, body).await;
    assert_eq!(got.status, 400, "{}", got.body);
    assert!(!got.body.contains("five"));
}

const FUNCTION: &str = "/v1/orgs/acme/functions/open_orders";

#[tokio::test]
async fn a_function_route_takes_get_and_post_only() {
    for method in ["PUT", "PATCH", "DELETE"] {
        let (response, calls) = send(method, FUNCTION, &[], "").await;
        assert_eq!((response.status().as_u16(), calls), (405, 0), "{method}");
        assert_eq!(
            response.headers().get("allow").map(|v| v.to_str().unwrap()),
            Some("GET, POST")
        );
        assert!(text(response).await.contains("PGRST101"));
    }
}

#[tokio::test]
async fn a_function_call_reaches_the_service_and_never_the_table_directory() {
    // No secret is set for this org, so the org database is unavailable: the same 503 a
    // table call answers, for an unknown org and for a connect failure alike. On a POST
    // every query pair is a result filter, so the arguments come from the body.
    for (method, query, headers, body) in [
        ("GET", "customer=acme&order=id.desc", vec![], ""),
        (
            "POST",
            "order=id.desc",
            vec![JSON],
            r#"{"customer":"acme"}"#,
        ),
        ("POST", "", vec![], ""),
    ] {
        let uri = format!("{FUNCTION}?{query}");
        let (response, calls) = send(method, &uri, &headers, body).await;
        assert_eq!((response.status().as_u16(), calls), (503, 0), "{method}");
        assert!(text(response).await.contains("unavailable"));
    }
}

#[tokio::test]
async fn a_function_call_refuses_a_bad_request_before_any_session() {
    for (method, uri, headers, body, status) in [
        ("GET", format!("{FUNCTION}?limit=x"), vec![], "", 400),
        (
            "GET",
            format!("{FUNCTION}?name=eq.a&columns=a"),
            vec![],
            "",
            501,
        ),
        ("POST", FUNCTION.to_owned(), vec![JSON], "[1]", 400),
        ("POST", FUNCTION.to_owned(), vec![JSON], r#"[{"a":1}]"#, 400),
        ("POST", FUNCTION.to_owned(), vec![JSON], r#"{"a":[1]}"#, 400),
        (
            "POST",
            FUNCTION.to_owned(),
            vec![("content-type", "text/plain")],
            "{}",
            415,
        ),
        ("POST", format!("{FUNCTION}?limit=x"), vec![JSON], "{}", 400),
        (
            "GET",
            format!("{FUNCTION}?a=1"),
            vec![("idempotency-key", "k")],
            "",
            503,
        ),
    ] {
        let (response, calls) = send(method, &uri, &headers, body).await;
        assert_eq!(
            (response.status().as_u16(), calls),
            (status, 0),
            "{method} {uri} {body}"
        );
    }
}

/// One request through `router` with the `off` principal of `acme` in the extensions.
async fn call_as_org(router: axum::Router, method: &str, uri: &str, body: &str) -> (u16, String) {
    call_as(
        router,
        Principal::org(&OrgId::new("acme")),
        method,
        uri,
        body,
    )
    .await
}

/// One request through `router` with `caller` in the extensions.
async fn call_as(
    router: axum::Router,
    caller: Principal,
    method: &str,
    uri: &str,
    body: &str,
) -> (u16, String) {
    let router = router.layer(axum::middleware::map_request(
        move |mut request: Request<Body>| {
            let caller = caller.clone();
            async move {
                request.extensions_mut().insert(caller);
                request
            }
        },
    ));
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::from(body.to_owned()))
        .expect("request");
    let response = router.oneshot(request).await.expect("response");
    (response.status().as_u16(), text(response).await)
}

/// The facts `serve` would report with default `Limits`, files and Lake off.
fn default_server() -> stair_wire::ServerFacts {
    stair_table_api::whoami::server_facts(&Limits::default(), false, false)
}

/// The `server` object V7 expects: this package's version, `features` and `limits` from `limits`.
fn expected_server(limits: &Limits, features: &[&str]) -> serde_json::Value {
    serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "features": features,
        "limits": {
            "max_rows": limits.bounds.max_rows,
            "max_body_rows": limits.max_body_rows,
            "max_body_bytes": limits.max_body_bytes,
            "max_in_list": limits.bounds.max_in_list,
        },
    })
}

/// V49 (`off` shape): no implementation is asked, so `role` is null and the principal is the
/// `off` one. `whoami` is in the core, in both builds.
#[tokio::test]
async fn access_whoami_names_the_caller_and_a_null_role_when_no_kernel_runs() {
    let router =
        stair_table_api::whoami::routes(Authz::open().authority, AuthMode::Off, default_server());
    let (status, body) = call_as_org(router, "GET", "/v1/orgs/acme/whoami", "").await;
    assert_eq!(status, 200);
    let reply: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(
        reply,
        serde_json::json!({
            "principal": "org:acme",
            "superadmin": false,
            "role": null,
            "server": expected_server(&Limits::default(), &[]),
        })
    );
}

/// V61: the open implementation's `whoami` is exactly `principal`, `superadmin`, `role` and
/// `right` for a reader, writer and admin token and a superadmin; a person with no role is 404.
#[tokio::test]
async fn whoami_open_body_is_exactly_the_four_fields() {
    let router = || {
        stair_table_api::whoami::routes(
            Authz::open().authority,
            AuthMode::Enforce,
            default_server(),
        )
    };
    let token = |role| Principal {
        token_role: Some(role),
        ..Principal::user("svc", false).expect("an id")
    };
    let cases = [
        (
            token(TokenRole::Reader),
            "user:svc",
            false,
            "member",
            "reader",
        ),
        (
            token(TokenRole::Writer),
            "user:svc",
            false,
            "member",
            "writer",
        ),
        (
            token(TokenRole::Admin),
            "user:svc",
            false,
            "admin",
            "writer",
        ),
        (
            Principal::user("root", true).expect("an id"),
            "user:root",
            true,
            "admin",
            "writer",
        ),
    ];
    for (caller, principal, superadmin, role, right) in cases {
        let (status, body) = call_as(router(), caller, "GET", "/v1/orgs/acme/whoami", "").await;
        assert_eq!(status, 200, "{body}");
        let reply: serde_json::Value = serde_json::from_str(&body).expect("json");
        assert_eq!(
            reply,
            serde_json::json!({
                "principal": principal,
                "superadmin": superadmin,
                "role": role,
                "right": right,
                "server": expected_server(&Limits::default(), &[]),
            })
        );
    }
    let person = Principal::user("ana", false).expect("an id");
    let (status, _) = call_as(router(), person, "GET", "/v1/orgs/acme/whoami", "").await;
    assert_eq!(status, 404);
}

/// An authority answering the kernel's `whoami` body for a paused agent.
struct KernelShaped;

#[async_trait]
impl OrgAuthority for KernelShaped {
    async fn role(&self, _: &OrgId, _: &Principal) -> Result<Option<OrgRole>, Refusal> {
        Ok(None)
    }

    async fn org_writer(&self, _: &OrgId, _: &Principal) -> Result<bool, Refusal> {
        Ok(false)
    }

    async fn whoami(&self, _: &OrgId, caller: &Principal) -> Result<serde_json::Value, Refusal> {
        Ok(serde_json::json!({
            "principal": caller.principal,
            "superadmin": false,
            "role": null,
            "groups": [],
            "via": null,
            "agent": {"manager": "user:ana", "paused": true, "reason": "manager"},
            "mcp": "on",
        }))
    }
}

/// V44 (route half): `whoami` answers the selected authority's body as it is, the kernel's seven
/// fields with no `right`; the kernel's own answers are the `live_authz_access_` tests.
#[tokio::test]
async fn whoami_returns_the_kernel_body_as_answered() {
    let router = stair_table_api::whoami::routes(
        Arc::new(KernelShaped),
        AuthMode::Enforce,
        default_server(),
    );
    let ana = Principal::user("ana", false).expect("a person");
    let (status, body) = call_as(router, ana, "GET", "/v1/orgs/acme/whoami", "").await;
    assert_eq!(status, 200);
    let reply: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(
        reply,
        serde_json::json!({
            "principal": "user:ana",
            "superadmin": false,
            "role": null,
            "groups": [],
            "via": null,
            "agent": {"manager": "user:ana", "paused": true, "reason": "manager"},
            "mcp": "on",
            "server": expected_server(&Limits::default(), &[]),
        })
    );
}

/// An authority that refuses every `whoami` as unauthenticated.
struct Refusing;

#[async_trait]
impl OrgAuthority for Refusing {
    async fn role(&self, _: &OrgId, _: &Principal) -> Result<Option<OrgRole>, Refusal> {
        Ok(None)
    }

    async fn org_writer(&self, _: &OrgId, _: &Principal) -> Result<bool, Refusal> {
        Ok(false)
    }

    async fn whoami(&self, _: &OrgId, _: &Principal) -> Result<serde_json::Value, Refusal> {
        Err(Refusal {
            error: TableError::Unauthenticated,
            schema_revision: None,
            token_decoded: false,
        })
    }
}

/// V7: a refusal body is the error body alone, with no `server`.
#[tokio::test]
async fn whoami_refusal_body_carries_no_server() {
    let router =
        stair_table_api::whoami::routes(Arc::new(Refusing), AuthMode::Enforce, default_server());
    let (status, body) = call_as_org(router, "GET", "/v1/orgs/acme/whoami", "").await;
    assert_eq!(status, 401, "{body}");
    let reply: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(reply["code"], "unauthenticated");
    assert!(reply.get("server").is_none(), "{body}");
}

/// V8: `features` lists `files` and `lake` exactly when each is on.
#[tokio::test]
async fn whoami_server_facts_features_follow_files_and_lake() {
    let cases: [(bool, bool, &[&str]); 4] = [
        (true, false, &["files"]),
        (false, true, &["lake"]),
        (false, false, &[]),
        (true, true, &["files", "lake"]),
    ];
    for (files, lake, features) in cases {
        let server = stair_table_api::whoami::server_facts(&Limits::default(), files, lake);
        let router =
            stair_table_api::whoami::routes(Authz::open().authority, AuthMode::Off, server);
        let (status, body) = call_as_org(router, "GET", "/v1/orgs/acme/whoami", "").await;
        assert_eq!(status, 200, "{body}");
        let reply: serde_json::Value = serde_json::from_str(&body).expect("json");
        assert_eq!(
            reply["server"],
            expected_server(&Limits::default(), features),
            "files {files}, lake {lake}"
        );
    }
}

/// V8: `limits` echo the instance's `Limits`, not the defaults.
#[tokio::test]
async fn whoami_server_facts_limits_echo_the_instance_limits() {
    let limits = Limits {
        bounds: Bounds {
            max_rows: 7,
            max_in_list: 9,
            ..Bounds::default()
        },
        max_body_rows: 11,
        max_body_bytes: 13,
        ..Limits::default()
    };
    let server = stair_table_api::whoami::server_facts(&limits, false, false);
    let router = stair_table_api::whoami::routes(Authz::open().authority, AuthMode::Off, server);
    let (status, body) = call_as_org(router, "GET", "/v1/orgs/acme/whoami", "").await;
    assert_eq!(status, 200, "{body}");
    let reply: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(
        reply["server"]["limits"],
        serde_json::json!({"max_rows": 7, "max_body_rows": 11, "max_body_bytes": 13, "max_in_list": 9})
    );
}

// --- run routes (P12.46 SA10) ------------------------------------------------

const RUN: &str = "/v1/orgs/acme/runs/00000000-0000-4000-8000-000000000001";

/// One request to the run routes over org databases whose secret is unset.
async fn runs_call(mode: AuthMode, method: &str, uri: &str) -> (u16, String) {
    let log = MemLog::new(1);
    log.create_stream("put");
    let orgs = Arc::new(OrgDatabases::new(SecretSource::from_env(), mode));
    let service = TableService::new(
        Arc::new(Directory::default()),
        Arc::new(SharedLog::new(Arc::new(log), LogFormat::MEM_1)),
        Arc::clone(&orgs),
        None,
        Bounds::default(),
        Duration::from_secs(1),
    );
    let app = AppState {
        service: Arc::new(service),
        limits: Arc::new(Limits::default()),
        stage: Stage::V1,
        auth_mode: mode,
    };
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::empty())
        .expect("request");
    let response = routes(RunsState { app, orgs })
        .oneshot(request)
        .await
        .expect("response");
    (response.status().as_u16(), text(response).await)
}

/// Every route: a request that passes each check reaches the org database.
fn run_requests() -> [(&'static str, String); 4] {
    [
        ("GET", "/v1/orgs/acme/schedules".to_owned()),
        ("GET", "/v1/orgs/acme/runs".to_owned()),
        ("GET", RUN.to_owned()),
        ("POST", format!("{RUN}/cancel")),
    ]
}

#[tokio::test]
async fn runs_route_passes_a_typed_request_to_the_org_database() {
    let filters = "/v1/orgs/acme/runs?kind=function&status=pending&function=f&pipeline=p\
        &view=v&schedule=s&since=2026-01-01T00:00:00Z&until=1767225600000000&limit=5&offset=2";
    let requests = run_requests()
        .into_iter()
        .chain([("GET", filters.to_owned())]);

    for (method, uri) in requests {
        let (status, body) = runs_call(AuthMode::Off, method, &uri).await;

        assert_eq!(status, 503, "{method} {uri}: {body}");
    }
}

#[tokio::test]
async fn runs_route_refuses_a_query_it_cannot_type() {
    for query in [
        "runs?kind=workflow",
        "runs?status=done",
        "runs?since=yesterday",
        "runs?limit=-1",
        "runs?offset=x",
        "runs?kind=function&kind=pipeline",
        "runs?order=id",
        "runs?function=a%2Fb",
        "schedules?name=nightly",
    ] {
        let uri = format!("/v1/orgs/acme/{query}");

        let (status, body) = runs_call(AuthMode::Off, "GET", &uri).await;

        assert_eq!(status, 400, "{query}: {body}");
        assert!(body.contains("invalid_filter"), "{query}: {body}");
    }
}

#[tokio::test]
async fn runs_route_takes_one_method_and_a_uuid() {
    let cancel = format!("{RUN}/cancel");
    let cases = [
        ("POST", "/v1/orgs/acme/schedules", 501),
        ("POST", "/v1/orgs/acme/runs", 501),
        ("DELETE", RUN, 501),
        ("GET", cancel.as_str(), 501),
        ("GET", "/v1/orgs/acme/runs/first", 404),
        ("POST", "/v1/orgs/acme/runs/first/cancel", 404),
    ];
    for (method, uri, expected) in cases {
        let (status, body) = runs_call(AuthMode::Off, method, uri).await;

        assert_eq!(status, expected, "{method} {uri}: {body}");
    }
}

#[tokio::test]
async fn runs_route_without_the_route_layer_refuses_under_enforce() {
    for (method, uri) in run_requests() {
        let (status, body) = runs_call(AuthMode::Enforce, method, &uri).await;

        assert_eq!(status, 401, "{method} {uri}: {body}");
    }
}
