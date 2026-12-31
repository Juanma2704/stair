// SPDX-License-Identifier: Apache-2.0
//! Org config routes in process: token, headers, body limit and status mapping
//! are real; the controller is a fake `OrgApi` that records the request.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::http::{Request, Response};
use axum::middleware::from_fn_with_state;
use axum::routing::any;
use stair_control::pb::control::GetInstanceConfigResponse;
use stair_control::pb::org::{
    ApplyOrgDocumentRequest, ApplyOrgDocumentResponse, Change, CreateOrgRequest, CreateOrgResponse,
    DatabaseLoginRequest, DatabaseLoginResponse, DestroyOrgRequest, DestroyOrgResponse,
    DropOrgRequest, DropOrgResponse, GetOrgDocumentRequest, GetOrgDocumentResponse,
    GetOrgStateRequest, GetOrgStateResponse, GiveBackRequest, GiveBackResponse, GiveBackScope,
    ListOrgsRequest, ListOrgsResponse, OrgSummary, PipelineOutcome, PlanOrgDocumentRequest,
    PlanOrgDocumentResponse, PurgeOutputRequest, PurgeOutputResponse, PurgeTableRequest,
    PurgeTableResponse, RetireTableRequest, RetireTableResponse, SetOrgAppRequest,
    SetOrgAppResponse, StateRow, TableState,
};
use stair_table::{
    ApiKey, CreateKeyError, KeyAuthority, KeyId, ManagedKey, OrgId, OrgRole, Principal, Refusal,
    TableError,
};
use stair_table_api::auth::class::ROUTE_CLASSES;
use stair_table_api::auth::class::testkit::{
    Authority, BareKernel, app_with, bearer, send, uri_of,
};
use stair_table_api::auth::fixture::{
    ADMIN, delegated_token, deploy_token, enforcing_with, global_token, issuer_token,
    mint_access_token, off, roster, service_token, with_deploy_key,
};
use stair_table_api::auth::{Authn, authenticate};
use stair_table_api::database_login::{self, DatabaseLoginApi, DatabaseLoginState};
use stair_table_api::instance::{self, InstanceView};
use stair_table_api::org_config::{
    AdminToken, MemberRoles, OrgApi, OrgConfigState, ProjectRoles, routes,
};
use tonic::{Request as GrpcRequest, Status};
use tower::ServiceExt;

const TOKEN: &str = "0123456789abcdef0123456789abcdef";
const MAX_BODY: usize = 64;

/// org, document, by, base_revision, deadline set.
type Applied = (String, String, String, Option<String>, bool);

#[derive(Default)]
struct Fake {
    /// org, document, base_revision of each plan call.
    plan_seen: Mutex<Vec<(String, String, Option<String>)>>,
    apply_seen: Mutex<Vec<Applied>>,
    drop_by: Mutex<Vec<String>>,
    table: Mutex<Vec<SeenTable>>,
    failure: Mutex<Option<Status>>,
    /// The `organization` of each `ListOrgs` call.
    list_seen: Mutex<Vec<String>>,
    /// Rows and total `ListOrgs` answers with a filter; none means the one `acme` row.
    listed: Mutex<Option<(Vec<OrgSummary>, u64)>>,
    created: Mutex<Vec<CreateOrgRequest>>,
    /// The verb (`plan`, `apply`) and `deploy` flag of each call (P19.3 PD14).
    deploy_seen: Mutex<Vec<(&'static str, bool)>>,
    /// Each `SetOrgApp` call.
    app_seen: Mutex<Vec<SetOrgAppRequest>>,
    /// Each `PurgeOutput` call.
    purge_output_seen: Mutex<Vec<PurgeOutputRequest>>,
    /// Each `GiveBack` call, and whether it carried a deadline.
    give_back_seen: Mutex<Vec<(GiveBackRequest, bool)>>,
    /// The document `get` answers; none means `{"org": <org>}`.
    stored: Mutex<Option<String>>,
    /// The rows `plan` answers; none means the one `source` change row, or, for a source
    /// route's plan, one row per table against the stored document.
    changes: Mutex<Option<Vec<Change>>>,
    /// The verb and `source_destination` flag of each plan and apply call (P14.6 D4).
    source_seen: Mutex<Vec<(&'static str, bool)>>,
    /// The `deploy_id` of each apply call (P13.11 D15).
    apply_ids: Mutex<Vec<String>>,
    /// The status `plan` alone refuses with, as the controller's `prepare` would.
    plan_failure: Mutex<Option<Status>>,
}

struct SeenTable {
    action: &'static str,
    org: String,
    label: String,
    table_id: String,
    by: String,
    timed: bool,
}

impl Fake {
    fn fail(&self) -> Result<(), Status> {
        match self.failure.lock().unwrap().clone() {
            Some(status) => Err(status),
            None => Ok(()),
        }
    }
}

#[async_trait]
impl OrgApi for Fake {
    async fn get(
        &self,
        r: GrpcRequest<GetOrgDocumentRequest>,
    ) -> Result<GetOrgDocumentResponse, Status> {
        self.fail()?;
        if let Some(document) = self.stored.lock().unwrap().clone() {
            return Ok(GetOrgDocumentResponse {
                document,
                revision: "sha256:abc".to_owned(),
            });
        }
        Ok(GetOrgDocumentResponse {
            document: format!("{{\"org\":\"{}\"}}", r.get_ref().org_id),
            revision: "sha256:abc".to_owned(),
        })
    }

    async fn apply(
        &self,
        r: GrpcRequest<ApplyOrgDocumentRequest>,
    ) -> Result<ApplyOrgDocumentResponse, Status> {
        let timed = r.metadata().get("grpc-timeout").is_some();
        let m = r.get_ref();
        self.apply_ids.lock().unwrap().push(m.deploy_id.clone());
        self.deploy_seen.lock().unwrap().push(("apply", m.deploy));
        self.source_seen
            .lock()
            .unwrap()
            .push(("apply", m.source_destination));
        self.apply_seen.lock().unwrap().push((
            m.org_id.clone(),
            m.document.clone(),
            m.by.clone(),
            m.base_revision.clone(),
            timed,
        ));
        self.fail()?;
        let mut tables = Vec::new();
        if m.source_destination {
            *self.stored.lock().unwrap() = Some(m.document.clone());
            tables = marked_tables(&m.document)
                .into_iter()
                .map(|name| TableState {
                    table_id: fake_table_id(&name),
                    name,
                    ..Default::default()
                })
                .collect();
        }
        Ok(ApplyOrgDocumentResponse {
            tables,
            provision: Some(PipelineOutcome {
                pipeline_id: 3,
                revision: 4,
                phase: "ready".to_owned(),
                label: "acme provision".to_owned(),
            }),
            declared_tables: vec!["t".to_owned()],
            revision: "sha256:new".to_owned(),
            ..Default::default()
        })
    }

    async fn drop_org(&self, r: GrpcRequest<DropOrgRequest>) -> Result<DropOrgResponse, Status> {
        self.fail()?;
        self.drop_by.lock().unwrap().push(r.get_ref().by.clone());
        Ok(DropOrgResponse {
            dropped_pipeline_ids: vec![1, 2],
        })
    }

    async fn retire_table(
        &self,
        r: GrpcRequest<RetireTableRequest>,
    ) -> Result<RetireTableResponse, Status> {
        self.record("retire", &r)?;
        Ok(RetireTableResponse {})
    }

    async fn purge_table(
        &self,
        r: GrpcRequest<PurgeTableRequest>,
    ) -> Result<PurgeTableResponse, Status> {
        self.record("purge", &r)?;
        Ok(PurgeTableResponse {})
    }

    async fn plan(
        &self,
        r: GrpcRequest<PlanOrgDocumentRequest>,
    ) -> Result<PlanOrgDocumentResponse, Status> {
        let m = r.get_ref();
        self.deploy_seen.lock().unwrap().push(("plan", m.deploy));
        self.source_seen
            .lock()
            .unwrap()
            .push(("plan", m.source_destination));
        self.plan_seen.lock().unwrap().push((
            m.org_id.clone(),
            m.document.clone(),
            m.base_revision.clone(),
        ));
        self.fail()?;
        if let Some(status) = self.plan_failure.lock().unwrap().clone() {
            return Err(status);
        }
        if let Some(changes) = self.changes.lock().unwrap().clone() {
            return Ok(PlanOrgDocumentResponse {
                revision: "sha256:now".to_owned(),
                changes,
            });
        }
        if m.source_destination {
            let stored = self.stored.lock().unwrap().clone().unwrap_or_default();
            return Ok(PlanOrgDocumentResponse {
                revision: "sha256:now".to_owned(),
                changes: table_changes(&stored, &m.document),
            });
        }
        Ok(PlanOrgDocumentResponse {
            revision: "sha256:now".to_owned(),
            changes: vec![Change {
                kind: "source".to_owned(),
                name: "cnc".to_owned(),
                action: "change".to_owned(),
                detail: "streams".to_owned(),
            }],
        })
    }

    async fn state(
        &self,
        _r: GrpcRequest<GetOrgStateRequest>,
    ) -> Result<GetOrgStateResponse, Status> {
        self.fail()?;
        let stored = self.stored.lock().unwrap().clone().unwrap_or_default();
        let marked = marked_tables(&stored).into_iter().map(|name| StateRow {
            kind: "table".to_owned(),
            table_id: fake_table_id(&name),
            name,
            state: "live".to_owned(),
            detail: String::new(),
        });
        Ok(GetOrgStateResponse {
            rows: marked
                .chain([
                    StateRow {
                        kind: "table".to_owned(),
                        name: "orders".to_owned(),
                        state: "live".to_owned(),
                        detail: "t1 schema 1".to_owned(),
                        table_id: "6f0c1a52-0000-4000-8000-000000000001".to_owned(),
                    },
                    StateRow {
                        kind: "source".to_owned(),
                        name: "events".to_owned(),
                        state: "live".to_owned(),
                        detail: String::new(),
                        table_id: String::new(),
                    },
                ])
                .collect(),
        })
    }

    async fn list_orgs(&self, r: GrpcRequest<ListOrgsRequest>) -> Result<ListOrgsResponse, Status> {
        self.fail()?;
        self.list_seen
            .lock()
            .unwrap()
            .push(r.get_ref().organization.clone());
        if let Some((orgs, total)) = self.listed.lock().unwrap().clone() {
            return Ok(ListOrgsResponse { orgs, total });
        }
        Ok(ListOrgsResponse {
            orgs: vec![OrgSummary {
                org_id: "acme".to_owned(),
                revision: "sha256:now".to_owned(),
                ..Default::default()
            }],
            total: 0,
        })
    }

    async fn create_org(
        &self,
        r: GrpcRequest<CreateOrgRequest>,
    ) -> Result<CreateOrgResponse, Status> {
        self.fail()?;
        let request = r.into_inner();
        let name = request.name.clone();
        self.created.lock().unwrap().push(request);
        Ok(CreateOrgResponse {
            org_id: "abcdefghijklmnopqrst".to_owned(),
            name,
        })
    }

    async fn destroy_org(
        &self,
        r: GrpcRequest<DestroyOrgRequest>,
    ) -> Result<DestroyOrgResponse, Status> {
        self.fail()?;
        let timed = r.metadata().get("grpc-timeout").is_some();
        self.table.lock().unwrap().push(SeenTable {
            action: "destroy",
            org: r.get_ref().org_id.clone(),
            label: String::new(),
            table_id: String::new(),
            by: r.get_ref().by.clone(),
            timed,
        });
        Ok(DestroyOrgResponse {})
    }

    async fn set_app(&self, r: GrpcRequest<SetOrgAppRequest>) -> Result<SetOrgAppResponse, Status> {
        self.fail()?;
        self.app_seen.lock().unwrap().push(r.into_inner());
        Ok(SetOrgAppResponse {})
    }

    async fn purge_output(
        &self,
        r: GrpcRequest<PurgeOutputRequest>,
    ) -> Result<PurgeOutputResponse, Status> {
        self.fail()?;
        self.purge_output_seen.lock().unwrap().push(r.into_inner());
        Ok(PurgeOutputResponse {})
    }

    async fn give_back(&self, r: GrpcRequest<GiveBackRequest>) -> Result<GiveBackResponse, Status> {
        self.fail()?;
        let timed = r.metadata().get("grpc-timeout").is_some();
        self.give_back_seen
            .lock()
            .unwrap()
            .push((r.into_inner(), timed));
        Ok(GiveBackResponse {
            edits: 3,
            created: 2,
            deleted: 1,
        })
    }
}

impl Fake {
    fn record<T: TableFields>(
        &self,
        action: &'static str,
        r: &GrpcRequest<T>,
    ) -> Result<(), Status> {
        let timed = r.metadata().get("grpc-timeout").is_some();
        let m = r.get_ref();
        self.table.lock().unwrap().push(SeenTable {
            action,
            org: m.org(),
            label: m.label(),
            table_id: m.table_id(),
            by: m.by(),
            timed,
        });
        self.fail()
    }
}

trait TableFields {
    fn org(&self) -> String;
    fn label(&self) -> String;
    fn table_id(&self) -> String;
    fn by(&self) -> String;
}

impl TableFields for RetireTableRequest {
    fn org(&self) -> String {
        self.org_id.clone()
    }
    fn label(&self) -> String {
        self.label.clone()
    }
    fn table_id(&self) -> String {
        self.table_id.clone()
    }
    fn by(&self) -> String {
        self.by.clone()
    }
}

impl TableFields for PurgeTableRequest {
    fn org(&self) -> String {
        self.org_id.clone()
    }
    fn label(&self) -> String {
        self.label.clone()
    }
    fn table_id(&self) -> String {
        self.table_id.clone()
    }
    fn by(&self) -> String {
        self.by.clone()
    }
}

fn app() -> (axum::Router, Arc<Fake>) {
    let fake = Arc::new(Fake::default());
    let router = routes(OrgConfigState {
        api: fake.clone(),
        token: Some(AdminToken::new(TOKEN).unwrap()),
        max_body_bytes: MAX_BODY,
        apply_timeout: std::time::Duration::from_secs(60),
        require_organization: false,
        keys: None,
    });
    (router, fake)
}

async fn call(
    router: &axum::Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (Response<Body>, String) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    let text = String::from_utf8(to_bytes(body, usize::MAX).await.unwrap().to_vec()).unwrap();
    (Response::from_parts(parts, Body::empty()), text)
}

const AUTH: (&str, &str) = ("authorization", "Bearer 0123456789abcdef0123456789abcdef");
const BY: (&str, &str) = ("stair-by", "tester");

fn header<'a>(r: &'a Response<Body>, name: &str) -> &'a str {
    r.headers().get(name).map_or("", |v| v.to_str().unwrap())
}

/// Under `enforce` the route layer admits the caller and leaves it in the extensions: the admin
/// token is not asked for, and the caller is what `Stair-By` carries (D9).
#[tokio::test]
async fn a_caller_in_the_extensions_replaces_the_admin_token_check() {
    let (router, fake) = app();
    let router = router.layer(axum::middleware::map_request(
        |mut request: Request<Body>| async move {
            request
                .extensions_mut()
                .insert(stair_table::Principal::user("ana", false).unwrap());
            request
        },
    ));
    let (r, _) = call(
        &router,
        "DELETE",
        "/v1/orgs/acme",
        &[("stair-by", "user:ana")],
        "",
    )
    .await;
    assert_eq!(r.status(), 200);
    assert_eq!(*fake.drop_by.lock().unwrap(), ["user:ana"]);
}

#[tokio::test]
async fn a_bad_or_missing_token_is_401_before_anything_else() {
    let (app, fake) = app();
    for headers in [
        vec![],
        vec![("authorization", "Bearer nope")],
        vec![("authorization", TOKEN)],
    ] {
        let (r, body) = call(&app, "PUT", "/v1/orgs/acme/config", &headers, "{}").await;
        assert_eq!(r.status(), 401);
        assert_eq!(header(&r, "www-authenticate"), "Bearer");
        assert!(body.contains("\"code\":\"unauthorized\""));
    }
    assert!(fake.apply_seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn methods_are_checked_after_the_token() {
    let (app, _) = app();
    let (r, _) = call(&app, "DELETE", "/v1/orgs/acme/config", &[AUTH], "").await;
    assert_eq!(
        (r.status().as_u16(), header(&r, "allow")),
        (405, "GET, PUT")
    );
    let (r, _) = call(&app, "GET", "/v1/orgs/acme", &[AUTH], "").await;
    assert_eq!((r.status().as_u16(), header(&r, "allow")), (405, "DELETE"));
}

#[tokio::test]
async fn the_org_document_schema_needs_the_token_and_get() {
    let (app, fake) = app();
    let uri = "/v1/org-document/schema";
    let (r, _) = call(&app, "GET", uri, &[], "").await;
    assert_eq!(r.status(), 401);
    let (r, _) = call(&app, "POST", uri, &[AUTH], "").await;
    assert_eq!((r.status().as_u16(), header(&r, "allow")), (405, "GET"));
    let (r, body) = call(&app, "GET", uri, &[AUTH], "").await;
    assert_eq!(r.status(), 200);
    assert_eq!(header(&r, "cache-control"), "no-store");
    assert_eq!(body, stair_org::document_schema());
    assert!(fake.apply_seen.lock().unwrap().is_empty());
    assert!(fake.plan_seen.lock().unwrap().is_empty());
    assert!(fake.table.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_bad_org_segment_is_404() {
    let (app, _) = app();
    let (r, _) = call(&app, "GET", "/v1/orgs/a%2Fb/config", &[AUTH], "").await;
    assert_eq!(r.status(), 404);
}

#[tokio::test]
async fn get_returns_the_stored_text_and_etag() {
    let (app, _) = app();
    let (r, body) = call(&app, "GET", "/v1/orgs/acme/config", &[AUTH], "").await;
    assert_eq!(r.status(), 200);
    assert_eq!(body, "{\"org\":\"acme\"}");
    assert_eq!(header(&r, "etag"), "\"sha256:abc\"");
    assert_eq!(header(&r, "cache-control"), "no-store");
}

#[tokio::test]
async fn put_preconditions_are_enforced() {
    let (app, fake) = app();
    let (r, _) = call(&app, "PUT", "/v1/orgs/acme/config", &[AUTH, BY], "{}").await;
    assert_eq!(r.status(), 428);
    let cases: [&[(&str, &str)]; 5] = [
        &[("if-match", "\"r\""), ("if-none-match", "*")],
        &[("if-match", "*")],
        &[("if-match", "\"\"")],
        &[("if-match", "r")],
        &[("if-none-match", "\"r\"")],
    ];
    for extra in cases {
        let mut headers = vec![AUTH, BY];
        headers.extend_from_slice(extra);
        let (r, body) = call(&app, "PUT", "/v1/orgs/acme/config", &headers, "{}").await;
        assert_eq!(r.status(), 400, "{extra:?}");
        assert!(body.contains("\"code\":\"invalid_config\""));
    }
    let none: &[(&str, &str)] = &[AUTH, ("if-none-match", "*")];
    let (r, _) = call(&app, "PUT", "/v1/orgs/acme/config", none, "{}").await;
    assert_eq!(r.status(), 400, "missing Stair-By");
    let blank: &[(&str, &str)] = &[AUTH, ("if-none-match", "*"), ("stair-by", "  ")];
    let (r, _) = call(&app, "PUT", "/v1/orgs/acme/config", blank, "{}").await;
    assert_eq!(r.status(), 400, "blank Stair-By");
    assert!(fake.apply_seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn put_forwards_document_by_revision_and_deadline() {
    let (app, fake) = app();
    let headers = [AUTH, BY, ("if-match", "\"sha256:old\"")];
    let (r, body) = call(
        &app,
        "PUT",
        "/v1/orgs/acme/config",
        &headers,
        " {\"a\": 1}\n",
    )
    .await;
    assert_eq!(r.status(), 200);
    assert_eq!(header(&r, "etag"), "\"sha256:new\"");
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(json["provision"]["pipeline_id"], 3);
    assert!(json.get("batch").is_none());
    assert_eq!(json["revision"], "sha256:new");
    assert_eq!(
        fake.apply_seen.lock().unwrap()[0],
        (
            "acme".to_owned(),
            " {\"a\": 1}\n".to_owned(),
            "tester".to_owned(),
            Some("sha256:old".to_owned()),
            true
        )
    );
    let first: &[(&str, &str)] = &[AUTH, BY, ("if-none-match", "*")];
    call(&app, "PUT", "/v1/orgs/acme/config", first, "{}").await;
    assert_eq!(fake.apply_seen.lock().unwrap()[1].3, None);
}

#[tokio::test]
async fn p1311_an_idempotency_key_is_the_deploy_id_and_no_uuid_is_refused() {
    let (app, fake) = app();
    let key = "6F0C1A52-0000-4000-8000-000000000009";
    let id = key.to_lowercase();
    let put: [(&str, &str); 3] = [AUTH, BY, ("if-none-match", "*")];
    let post: [(&str, &str); 3] = [AUTH, BY, ("content-type", "application/json")];
    let routes = [
        ("PUT", "/v1/orgs/acme/config", put, "{}", 200),
        ("POST", "/v1/orgs", post, r#"{"name":"a"}"#, 201),
    ];

    for (method, uri, headers, body, ok) in routes {
        let keyed = [&headers[..], &[("idempotency-key", key)]].concat();
        let (r, text) = call(&app, method, uri, &keyed, body).await;
        assert_eq!(r.status(), ok, "{text}");
        // Without a key the id stays empty, for the client of `OrgApi` to fill.
        let (r, text) = call(&app, method, uri, &headers, body).await;
        assert_eq!(r.status(), ok, "{text}");
        for bad in ["", "1", "not-a-uuid"] {
            let keyed = [&headers[..], &[("idempotency-key", bad)]].concat();
            let (r, text) = call(&app, method, uri, &keyed, body).await;
            assert_eq!(r.status(), 400, "{method} {bad:?}: {text}");
            assert!(text.contains("Idempotency-Key must be a UUID"), "{text}");
        }
    }

    assert_eq!(*fake.apply_ids.lock().unwrap(), [id.clone(), String::new()]);
    let created: Vec<String> = fake
        .created
        .lock()
        .unwrap()
        .iter()
        .map(|request| request.deploy_id.clone())
        .collect();
    assert_eq!(created, [id, String::new()]);
}

#[tokio::test]
async fn an_oversized_or_non_utf8_body_never_reaches_the_controller() {
    let (app, fake) = app();
    let headers: &[(&str, &str)] = &[AUTH, BY, ("if-none-match", "*")];
    let (r, _) = call(
        &app,
        "PUT",
        "/v1/orgs/acme/config",
        headers,
        &"x".repeat(MAX_BODY + 1),
    )
    .await;
    assert_eq!(r.status(), 413);
    let request = Request::builder()
        .method("PUT")
        .uri("/v1/orgs/acme/config")
        .header("authorization", AUTH.1)
        .header("stair-by", "t")
        .header("if-none-match", "*")
        .body(Body::from(vec![0xff, 0xfe]))
        .unwrap();
    let r = app.clone().oneshot(request).await.unwrap();
    assert_eq!(r.status(), 400);
    assert!(fake.apply_seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn delete_needs_by_and_returns_ids() {
    let (app, fake) = app();
    let (r, _) = call(&app, "DELETE", "/v1/orgs/acme", &[AUTH], "").await;
    assert_eq!(r.status(), 400);
    let (r, body) = call(&app, "DELETE", "/v1/orgs/acme", &[AUTH, BY], "").await;
    assert_eq!(r.status(), 200);
    assert_eq!(body, "{\"dropped_pipeline_ids\":[1,2]}");
    assert_eq!(fake.drop_by.lock().unwrap().as_slice(), ["tester"]);
}

#[tokio::test]
async fn grpc_status_maps_to_the_envelope() {
    let (app, fake) = app();
    let rows = [
        (
            Status::invalid_argument("bad key"),
            400,
            "invalid_config",
            "no",
        ),
        (Status::not_found("x"), 404, "not_found", "no"),
        (
            Status::aborted("hop 2 failed"),
            409,
            "apply_partial",
            "with_care",
        ),
        (
            Status::failed_precondition("blocked"),
            409,
            "apply_blocked",
            "no",
        ),
        (
            Status::deadline_exceeded("slow"),
            504,
            "timeout",
            "with_care",
        ),
        (Status::unavailable("down"), 503, "unavailable", "yes"),
        (Status::data_loss("secret internals"), 500, "internal", "no"),
    ];
    for (status, http, code, retryable) in rows {
        *fake.failure.lock().unwrap() = Some(status);
        let (r, body) = call(&app, "GET", "/v1/orgs/acme/config", &[AUTH], "").await;
        assert_eq!(r.status(), http, "{code}");
        assert!(body.contains(&format!("\"code\":\"{code}\"")), "{body}");
        assert!(
            body.contains(&format!("\"retryable\":\"{retryable}\"")),
            "{body}"
        );
        assert!(!body.contains("secret internals"));
        assert_eq!(header(&r, "cache-control"), "no-store");
    }
    *fake.failure.lock().unwrap() = Some(Status::unavailable("down"));
    let (r, _) = call(&app, "GET", "/v1/orgs/acme/config", &[AUTH], "").await;
    assert_eq!(header(&r, "retry-after"), "1");
}

#[tokio::test]
async fn a_stale_revision_is_412_with_the_current_token() {
    let (app, fake) = app();
    *fake.failure.lock().unwrap() = Some(Status::aborted(
        "base_revision is stale; current=sha256:cur",
    ));
    let headers = [AUTH, BY, ("if-match", "\"sha256:old\"")];
    let (r, body) = call(&app, "PUT", "/v1/orgs/acme/config", &headers, "{}").await;
    assert_eq!(r.status(), 412);
    assert_eq!(header(&r, "etag"), "\"sha256:cur\"");
    assert!(body.contains("\"code\":\"revision_stale\""));
    assert!(body.contains("\"details\":\"sha256:cur\""));
}

#[tokio::test]
async fn post_retire_and_purge_forward_the_table_and_a_deadline() {
    let (app, fake) = app();
    let id = "01234567-89ab-cdef-0123-456789abcdef";
    let body = format!("{{\"table_id\":\"{id}\"}}");
    let (r, text) = call(
        &app,
        "POST",
        "/v1/orgs/acme/tables/orders/retire",
        &[AUTH, BY],
        &body,
    )
    .await;
    assert_eq!(r.status(), 200);
    assert_eq!(text, "{}");
    let (r, _) = call(
        &app,
        "POST",
        "/v1/orgs/acme/tables/orders/purge",
        &[AUTH],
        &body,
    )
    .await;
    assert_eq!(r.status(), 400);
    let (r, text) = call(
        &app,
        "POST",
        "/v1/orgs/acme/tables/orders/purge",
        &[AUTH, BY],
        &body,
    )
    .await;
    assert_eq!((r.status().as_u16(), text.as_str()), (200, "{}"));
    let (r, _) = call(
        &app,
        "POST",
        "/v1/orgs/acme/tables/orders/purge",
        &[AUTH, BY],
        "{",
    )
    .await;
    assert_eq!(r.status(), 400);
    let (r, _) = call(
        &app,
        "GET",
        "/v1/orgs/acme/tables/orders/retire",
        &[AUTH, BY],
        "",
    )
    .await;
    assert_eq!((r.status().as_u16(), header(&r, "allow")), (405, "POST"));
    let seen = fake.table.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].action, "retire");
    assert_eq!(seen[0].org, "acme");
    assert_eq!(seen[0].label, "orders");
    assert_eq!(seen[0].table_id, id);
    assert_eq!(seen[0].by, "tester");
    assert!(seen[0].timed);
    assert_eq!(seen[1].action, "purge");
    assert!(seen[1].timed);
}

#[tokio::test]
async fn post_destroy_forwards_by_and_a_deadline() {
    let (app, fake) = app();
    let (r, _) = call(&app, "POST", "/v1/orgs/acme/destroy", &[AUTH], "").await;
    assert_eq!(r.status(), 400);
    let (r, body) = call(&app, "POST", "/v1/orgs/acme/destroy", &[AUTH, BY], "").await;
    assert_eq!((r.status().as_u16(), body.as_str()), (200, "{}"));
    let seen = fake.table.lock().unwrap();
    assert_eq!(seen[0].action, "destroy");
    assert_eq!(seen[0].org, "acme");
    assert_eq!(seen[0].by, "tester");
    assert!(seen[0].timed);
}

#[tokio::test]
async fn plan_forwards_the_document_and_needs_no_stair_by() {
    let (app, fake) = app();
    let (r, body) = call(
        &app,
        "POST",
        "/v1/orgs/acme/plan",
        &[AUTH, ("if-match", "\"sha256:old\"")],
        "{}",
    )
    .await;

    assert_eq!(r.status(), 200);
    assert_eq!(header(&r, "etag"), "\"sha256:now\"");
    assert_eq!(header(&r, "cache-control"), "no-store");
    assert_eq!(
        fake.plan_seen.lock().unwrap().clone(),
        [(
            "acme".to_owned(),
            "{}".to_owned(),
            Some("sha256:old".to_owned())
        )]
    );
    let value: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(value["revision"], "sha256:now");
    assert_eq!(value["changes"][0]["action"], "change");
    assert_eq!(value["changes"][0]["detail"], "streams");
}

#[tokio::test]
async fn plan_takes_if_none_match_for_a_first_plan_and_no_etag_without_a_revision() {
    let (app, fake) = app();
    let (r, _) = call(
        &app,
        "POST",
        "/v1/orgs/acme/plan",
        &[AUTH, ("if-none-match", "*")],
        "{}",
    )
    .await;

    assert_eq!(r.status(), 200);
    assert_eq!(fake.plan_seen.lock().unwrap()[0].2, None);
}

#[tokio::test]
async fn plan_without_a_precondition_is_428_and_reaches_no_controller() {
    let (app, fake) = app();
    let (r, _) = call(&app, "POST", "/v1/orgs/acme/plan", &[AUTH], "{}").await;

    assert_eq!(r.status(), 428);
    assert!(fake.plan_seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn plan_without_a_token_is_401_and_other_methods_are_405() {
    let (app, fake) = app();
    let (r, _) = call(
        &app,
        "POST",
        "/v1/orgs/acme/plan",
        &[("if-none-match", "*")],
        "{}",
    )
    .await;
    assert_eq!(r.status(), 401);
    let (r, _) = call(&app, "GET", "/v1/orgs/acme/plan", &[AUTH], "").await;
    assert_eq!((r.status().as_u16(), header(&r, "allow")), (405, "POST"));
    assert!(fake.plan_seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn state_is_read_only_and_answers_rows_with_no_store() {
    let (app, _) = app();
    let (r, body) = call(&app, "GET", "/v1/orgs/acme/state", &[AUTH], "").await;

    assert_eq!(r.status(), 200);
    assert_eq!(header(&r, "cache-control"), "no-store");
    assert!(header(&r, "etag").is_empty());
    let value: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        value["rows"][0],
        serde_json::json!({
            "kind": "table",
            "name": "orders",
            "state": "live",
            "detail": "t1 schema 1",
            "table_id": "6f0c1a52-0000-4000-8000-000000000001"
        })
    );
    // V7: the key is present and `null` on a row with no table id.
    assert_eq!(value["rows"][1]["table_id"], serde_json::Value::Null);
    assert!(
        value["rows"][1]
            .as_object()
            .unwrap()
            .contains_key("table_id")
    );
    let (r, _) = call(&app, "POST", "/v1/orgs/acme/state", &[AUTH], "").await;
    assert_eq!((r.status().as_u16(), header(&r, "allow")), (405, "GET"));
}

#[tokio::test]
async fn list_orgs_answers_each_stored_org_with_its_revision() {
    let (app, _) = app();
    let (r, body) = call(&app, "GET", "/v1/orgs", &[AUTH], "").await;

    assert_eq!(r.status(), 200);
    let value: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        value,
        serde_json::json!({"orgs": [{
            "org_id": "acme", "revision": "sha256:now",
            "creator": null, "name": null, "organization": null,
        }]})
    );
    let (r, _) = call(&app, "GET", "/v1/orgs", &[], "").await;
    assert_eq!(r.status(), 401);
}

/// Headers, body, expected status, and a text the reply holds.
type BadCreate<'a> = (&'a [(&'a str, &'a str)], &'a str, u16, &'a str);

const JSON_TYPE: (&str, &str) = ("content-type", "application/json");

fn json_of(text: &str) -> serde_json::Value {
    serde_json::from_str(text).unwrap()
}

fn summary(org_id: &str, name: &str) -> OrgSummary {
    OrgSummary {
        org_id: org_id.to_owned(),
        name: name.to_owned(),
        organization: "wos_1".to_owned(),
        ..Default::default()
    }
}

#[tokio::test]
async fn the_superadmin_list_carries_creator_name_and_organization() {
    let (app, fake) = app();
    *fake.listed.lock().unwrap() = Some((
        vec![OrgSummary {
            creator: "user:ana".to_owned(),
            ..summary("a1", "Alpha")
        }],
        1,
    ));
    let (r, body) = call(&app, "GET", "/v1/orgs", &[AUTH], "").await;
    assert_eq!(r.status(), 200);
    assert_eq!(
        json_of(&body)["orgs"][0],
        serde_json::json!({
            "org_id": "a1", "revision": "", "creator": "user:ana",
            "name": "Alpha", "organization": "wos_1",
        })
    );
}

#[tokio::test]
async fn create_forwards_the_caller_and_answers_201_shape() {
    let (app, fake) = app();
    let body = r#"{"name":"Alpha","organization":"wos_1"}"#;
    let (r, text) = call(&app, "POST", "/v1/orgs", &[AUTH, BY, JSON_TYPE], body).await;

    assert_eq!(r.status(), 201);
    assert_eq!(
        json_of(&text),
        serde_json::json!({"org_id": "abcdefghijklmnopqrst", "name": "Alpha"})
    );
    let created = fake.created.lock().unwrap();
    assert_eq!(created.len(), 1);
    let sent = &created[0];
    assert_eq!(
        (
            sent.creator.as_str(),
            sent.superadmin,
            sent.name.as_str(),
            sent.organization.as_str(),
            sent.by.as_str()
        ),
        ("service:admin", true, "Alpha", "wos_1", "tester")
    );
}

#[tokio::test]
async fn create_takes_a_null_or_missing_organization_as_empty() {
    let (app, fake) = app();
    for body in [r#"{"name":"A","organization":null}"#, r#"{"name":"A"}"#] {
        let (r, _) = call(&app, "POST", "/v1/orgs", &[AUTH, BY, JSON_TYPE], body).await;
        assert_eq!(r.status(), 201, "{body}");
    }
    let created = fake.created.lock().unwrap();
    assert!(created.iter().all(|sent| sent.organization.is_empty()));
}

// P17.2 D8
#[tokio::test]
async fn where_organizations_exist_only_a_person_must_name_one() {
    let fake = Arc::new(Fake::default());
    let router = routes(OrgConfigState {
        api: fake.clone(),
        token: Some(AdminToken::new(TOKEN).unwrap()),
        max_body_bytes: MAX_BODY,
        apply_timeout: std::time::Duration::from_secs(60),
        require_organization: true,
        keys: None,
    });
    let person = Principal {
        principal: "user:ana".to_owned(),
        superadmin: true,
        ..Principal::admin()
    };
    let signed_in = router.clone().layer(axum::Extension(person));
    for body in [
        r#"{"name":"A"}"#,
        r#"{"name":"A","organization":null}"#,
        r#"{"name":"A","organization":" "}"#,
    ] {
        let (r, text) = call(&signed_in, "POST", "/v1/orgs", &[AUTH, BY, JSON_TYPE], body).await;
        assert_eq!(r.status(), 400, "{body}");
        assert!(text.contains("organization is required"), "{text}");
    }
    assert!(fake.created.lock().unwrap().is_empty());
    let named = r#"{"name":"A","organization":"wos_1"}"#;
    let (r, _) = call(
        &signed_in,
        "POST",
        "/v1/orgs",
        &[AUTH, BY, JSON_TYPE],
        named,
    )
    .await;
    assert_eq!(r.status(), 201);
    // The admin token has no organization of its own.
    let none = r#"{"name":"A"}"#;
    let (r, _) = call(&router, "POST", "/v1/orgs", &[AUTH, BY, JSON_TYPE], none).await;
    assert_eq!(r.status(), 201);
}

#[tokio::test]
async fn a_bad_create_request_never_reaches_the_controller() {
    let (app, fake) = app();
    let big = format!(r#"{{"name":"{}"}}"#, "x".repeat(1100));
    let cases: [BadCreate; 7] = [
        (&[AUTH, BY], r#"{"name":"A"}"#, 400, "invalid_request"),
        (
            &[AUTH, BY, ("content-type", "text/plain")],
            r#"{"name":"A"}"#,
            400,
            "invalid_request",
        ),
        (&[AUTH, BY, JSON_TYPE], "not json", 400, "invalid_request"),
        (
            &[AUTH, BY, JSON_TYPE],
            r#"{"name":3}"#,
            400,
            "invalid_request",
        ),
        (
            &[AUTH, BY, JSON_TYPE],
            r#"{"name":"A","extra":1}"#,
            400,
            "invalid_request",
        ),
        (&[AUTH, JSON_TYPE], r#"{"name":"A"}"#, 400, "invalid_config"),
        (&[AUTH, BY, JSON_TYPE], &big, 413, ""),
    ];
    for (headers, body, status, code) in cases {
        let (r, text) = call(&app, "POST", "/v1/orgs", headers, body).await;
        assert_eq!(r.status().as_u16(), status, "{body:.30}");
        assert!(text.contains(code), "{text}");
    }
    let (r, _) = call(&app, "POST", "/v1/orgs", &[JSON_TYPE, BY], "{}").await;
    assert_eq!(r.status(), 401);
    assert!(fake.created.lock().unwrap().is_empty());
}

#[tokio::test]
async fn create_maps_the_controller_refusals() {
    let (app, fake) = app();
    let cases = [
        (Status::resource_exhausted("org cap"), 409, "org_cap"),
        (
            Status::resource_exhausted("org ceiling"),
            409,
            "org_ceiling",
        ),
        (
            Status::invalid_argument("name is empty"),
            400,
            "invalid_request",
        ),
        (Status::unavailable("down"), 503, "unavailable"),
    ];
    for (failure, status, code) in cases {
        *fake.failure.lock().unwrap() = Some(failure);
        let body = r#"{"name":"A"}"#;
        let (r, text) = call(&app, "POST", "/v1/orgs", &[AUTH, BY, JSON_TYPE], body).await;
        assert_eq!(r.status().as_u16(), status, "{code}");
        assert!(text.contains(&format!("\"code\":\"{code}\"")), "{text}");
    }
}

#[tokio::test]
async fn orgs_takes_get_and_post_only() {
    let (app, _) = app();
    let (r, _) = call(&app, "PUT", "/v1/orgs", &[AUTH], "").await;
    assert_eq!(
        (r.status().as_u16(), header(&r, "allow")),
        (405, "GET, POST")
    );
}

/// The kernel's `mcp` answer for one org: `Some("on" | "off")` for a member or superadmin row.
type ListedAnswer = Result<Option<&'static str>, TableError>;

struct Roles {
    answers: Vec<(&'static str, Result<Option<OrgRole>, TableError>)>,
    /// The org list's `mcp` answers (PD27); empty means the default, the role read.
    listed: Vec<(&'static str, ListedAnswer)>,
    asked: Mutex<Vec<String>>,
    inflight: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
}

impl Roles {
    fn new(answers: Vec<(&'static str, Result<Option<OrgRole>, TableError>)>) -> Arc<Self> {
        Arc::new(Self {
            answers,
            listed: Vec::new(),
            asked: Mutex::default(),
            inflight: std::sync::atomic::AtomicUsize::new(0),
            peak: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn listing(listed: Vec<(&'static str, ListedAnswer)>) -> Arc<Self> {
        Arc::new(Self {
            answers: Vec::new(),
            listed,
            asked: Mutex::default(),
            inflight: std::sync::atomic::AtomicUsize::new(0),
            peak: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl MemberRoles for Roles {
    async fn role(&self, org: &str, _: &Principal) -> Result<Option<OrgRole>, TableError> {
        use std::sync::atomic::Ordering::SeqCst;
        let now = self.inflight.fetch_add(1, SeqCst) + 1;
        self.peak.fetch_max(now, SeqCst);
        tokio::task::yield_now().await;
        self.asked.lock().unwrap().push(org.to_owned());
        self.inflight.fetch_sub(1, SeqCst);
        self.answers
            .iter()
            .find(|(id, _)| *id == org)
            .map_or(Err(TableError::NotFound), |(_, answer)| answer.clone())
    }

    async fn listed(
        &self,
        org: &str,
        caller: &Principal,
    ) -> Result<Option<serde_json::Map<String, serde_json::Value>>, TableError> {
        if self.listed.is_empty() {
            return Ok(self
                .role(org, caller)
                .await?
                .map(|_| serde_json::Map::new()));
        }
        self.asked.lock().unwrap().push(org.to_owned());
        let answer = self
            .listed
            .iter()
            .find(|(id, _)| *id == org)
            .map_or(Err(TableError::NotFound), |(_, answer)| answer.clone())?;
        Ok(answer.map(|mcp| {
            let mut fields = serde_json::Map::new();
            fields.insert("mcp".to_owned(), serde_json::json!(mcp));
            fields
        }))
    }
}

/// The route layer's work under `enforce`: the caller and the role source in the extensions.
fn as_caller(router: axum::Router, caller: Principal, roles: Arc<Roles>) -> axum::Router {
    router.layer(axum::middleware::map_request(
        move |mut request: Request<Body>| {
            let (caller, roles) = (caller.clone(), roles.clone());
            async move {
                request.extensions_mut().insert(caller);
                request.extensions_mut().insert(ProjectRoles(roles));
                request
            }
        },
    ))
}

#[tokio::test]
async fn the_project_list_keeps_member_rows_and_names_unreadable_ones() {
    let (router, fake) = app();
    *fake.listed.lock().unwrap() = Some((
        vec![
            summary("mine", "Mine"),
            summary("theirs", "Theirs"),
            summary("broken", "Broken"),
            summary("none", "None"),
        ],
        9,
    ));
    let roles = Roles::new(vec![
        ("mine", Ok(Some(OrgRole::Member))),
        ("theirs", Err(TableError::NotFound)),
        ("broken", Err(TableError::Unauthenticated)),
        ("none", Ok(None)),
    ]);
    let ana = Principal::user("ana", false).unwrap();
    let app = as_caller(router, ana, roles);
    let (r, text) = call(&app, "GET", "/v1/orgs?organization=wos_1", &[], "").await;

    assert_eq!(r.status(), 200);
    assert_eq!(
        json_of(&text),
        serde_json::json!({
            "orgs": [{"org_id": "mine", "name": "Mine"}],
            "unavailable": ["broken"],
            "total": 9,
        })
    );
    assert_eq!(*fake.list_seen.lock().unwrap(), ["wos_1"]);
}

/// A superadmin goes through the loop and keeps every row; the admin token reads nothing (PD15).
#[tokio::test]
async fn a_superadmin_gets_every_row_and_the_admin_token_no_lookup() {
    let (router, fake) = app();
    *fake.listed.lock().unwrap() = Some((vec![summary("a", "A"), summary("b", "B")], 2));
    let roles = Roles::new(vec![]);
    let root = Principal::user("root", true).unwrap();
    let app = as_caller(router, root, roles.clone());
    let (_, text) = call(&app, "GET", "/v1/orgs?organization=wos_1", &[], "").await;
    assert_eq!(json_of(&text)["orgs"].as_array().unwrap().len(), 2);
    assert_eq!(roles.asked.lock().unwrap().len(), 2);

    let (router, fake) = self::app();
    *fake.listed.lock().unwrap() = Some((vec![summary("a", "A")], 1));
    let roles = Roles::new(vec![]);
    let app = as_caller(router, Principal::admin(), roles.clone());
    let (_, text) = call(&app, "GET", "/v1/orgs?organization=wos_1", &[], "").await;
    assert_eq!(
        json_of(&text),
        serde_json::json!({"orgs": [{"org_id": "a", "name": "A"}], "unavailable": [], "total": 1})
    );
    assert!(roles.asked.lock().unwrap().is_empty());
    // the admin token alone, under `off`, takes the same path
    let (app, fake) = self::app();
    *fake.listed.lock().unwrap() = Some((vec![summary("a", "A")], 1));
    let (r, text) = call(&app, "GET", "/v1/orgs?organization=wos_1", &[AUTH], "").await;
    assert_eq!(r.status(), 200);
    assert_eq!(json_of(&text)["total"], 1);
}

/// V83 (PD15, PD27): every caller but the admin token gets `mcp` on its member rows, on its own
/// token or delegated; an org the person is not a member of is left out, unless the person is a
/// superadmin, whose rows are all listed, with `mcp` where the kernel answers it.
#[tokio::test]
async fn the_project_list_carries_mcp_for_every_caller_but_the_admin_token() {
    let rows = || {
        vec![
            summary("on", "On"),
            summary("off", "Off"),
            summary("theirs", "Theirs"),
            summary("broken", "Broken"),
        ]
    };
    let answers = || {
        vec![
            ("on", Ok(Some("on"))),
            ("off", Ok(Some("off"))),
            ("theirs", Ok(None)),
            (
                "broken",
                Err(TableError::Unavailable {
                    retry_after: std::time::Duration::from_secs(1),
                }),
            ),
        ]
    };
    let field = |org: &str, name: &str, mcp: &str| serde_json::json!({"org_id": org, "name": name, "mcp": mcp});
    let bare = |org: &str, name: &str| serde_json::json!({"org_id": org, "name": name});
    let callers = [
        ("own-token member", Principal::user("ana", false).unwrap()),
        (
            "delegated member",
            Principal::delegated("ana", false).unwrap(),
        ),
        (
            "delegated superadmin",
            Principal::delegated("root", true).unwrap(),
        ),
        (
            "own-token superadmin",
            Principal::user("root", true).unwrap(),
        ),
    ];
    for (who, caller) in callers {
        let (router, fake) = app();
        *fake.listed.lock().unwrap() = Some((rows(), 4));
        let roles = Roles::listing(answers());
        let superadmin = caller.superadmin;
        let app = as_caller(router, caller, roles.clone());
        let (r, text) = call(&app, "GET", "/v1/orgs?organization=wos_1", &[], "").await;
        assert_eq!(r.status(), 200, "{who}: {text}");
        let mut orgs = vec![field("on", "On", "on"), field("off", "Off", "off")];
        let unavailable: Vec<&str> = if superadmin {
            orgs.push(bare("theirs", "Theirs"));
            orgs.push(bare("broken", "Broken"));
            Vec::new()
        } else {
            vec!["broken"]
        };
        assert_eq!(
            json_of(&text),
            serde_json::json!({"orgs": orgs, "unavailable": unavailable, "total": 4}),
            "{who}"
        );
        assert_eq!(roles.asked.lock().unwrap().len(), 4, "{who}");
    }
}

#[tokio::test]
async fn a_hostile_record_flood_costs_at_most_256_reads_8_at_a_time() {
    let (router, fake) = app();
    let rows: Vec<OrgSummary> = (0..256).map(|n| summary(&format!("o{n}"), "x")).collect();
    *fake.listed.lock().unwrap() = Some((rows, 5000));
    let roles = Roles::new(vec![("o7", Ok(Some(OrgRole::Admin)))]);
    let ana = Principal::user("ana", false).unwrap();
    let app = as_caller(router, ana, roles.clone());
    let (r, text) = call(&app, "GET", "/v1/orgs?organization=wos_1", &[], "").await;

    assert_eq!(r.status(), 200);
    let value = json_of(&text);
    assert_eq!(value["orgs"].as_array().unwrap().len(), 1);
    assert_eq!(value["total"], 5000);
    assert_eq!(roles.asked.lock().unwrap().len(), 256);
    assert!(roles.peak.load(std::sync::atomic::Ordering::SeqCst) <= 8);
}

#[tokio::test]
async fn the_project_list_takes_exactly_one_organization_key() {
    let (router, fake) = app();
    let roles = Roles::new(vec![]);
    let app = as_caller(router, Principal::user("ana", false).unwrap(), roles);
    for uri in [
        "/v1/orgs?organization=a&x=1",
        "/v1/orgs?organization=a&organization=b",
        "/v1/orgs?organization=a&organization=a",
    ] {
        let (r, text) = call(&app, "GET", uri, &[], "").await;
        assert_eq!(r.status(), 400, "{uri}");
        assert!(text.contains("invalid_request"), "{text}");
    }
    assert!(fake.list_seen.lock().unwrap().is_empty());
}

// V27
#[tokio::test]
async fn the_creator_list_takes_creator_me_once_and_alone() {
    let (router, fake) = app();
    let roles = Roles::new(vec![]);
    let app = as_caller(router, Principal::user("ana", false).unwrap(), roles);
    for uri in [
        "/v1/orgs?creator=you",
        "/v1/orgs?creator=",
        "/v1/orgs?creator=me&creator=me",
        "/v1/orgs?creator=me&organization=o",
        "/v1/orgs?organization=o&creator=me",
        "/v1/orgs?creator=me&x=1",
    ] {
        let (r, text) = call(&app, "GET", uri, &[], "").await;
        assert_eq!(r.status(), 400, "{uri}");
        assert!(text.contains("invalid_request"), "{text}");
    }
    assert!(fake.list_seen.lock().unwrap().is_empty());

    let (r, text) = call(&app, "GET", "/v1/orgs?creator=me", &[], "").await;
    assert_eq!(r.status(), 200);
    assert_eq!(
        json_of(&text),
        serde_json::json!({"orgs": [], "unavailable": []})
    );
}

/// The route layer's caller in the extensions, as `enforce` leaves it.
fn with_caller(router: axum::Router, caller: Principal) -> axum::Router {
    router.layer(axum::middleware::map_request(
        move |mut request: Request<Body>| {
            let caller = caller.clone();
            async move {
                request.extensions_mut().insert(caller);
                request
            }
        },
    ))
}

/// V11 (PD14): plan and apply from a deploy key send `deploy: true`; the same body from an admin
/// service token sends `deploy: false`.
#[tokio::test]
async fn deploy_flag_follows_the_caller_kind() {
    let callers = [
        (Principal::deploy("web").unwrap(), true),
        (Principal::service("ci", false).unwrap(), false),
    ];
    for (caller, deploy) in callers {
        let (router, fake) = app();
        let app = with_caller(router, caller);
        let (r, _) = call(
            &app,
            "POST",
            "/v1/orgs/acme/plan",
            &[("if-match", "\"sha256:now\"")],
            "{}",
        )
        .await;
        assert_eq!(r.status(), 200);
        let (r, _) = call(
            &app,
            "PUT",
            "/v1/orgs/acme/config",
            &[BY, ("if-match", "\"sha256:now\"")],
            "{}",
        )
        .await;
        assert_eq!(r.status(), 200);
        assert_eq!(
            *fake.deploy_seen.lock().unwrap(),
            vec![("plan", deploy), ("apply", deploy)]
        );
    }
}

/// V14 (AM-6): `PUT /v1/orgs/{org}/app` from an org admin calls `SetOrgApp` with the body's
/// fields and its `Stair-By`.
#[tokio::test]
async fn app_route_calls_set_org_app() {
    let (router, fake) = app();
    let app = with_caller(router, Principal::user("ana", false).unwrap());
    let (r, body) = call(
        &app,
        "PUT",
        "/v1/orgs/acme/app",
        &[BY],
        r#"{"app":"web","production":true,"runtime":"service:web-runtime"}"#,
    )
    .await;
    assert_eq!(r.status(), 200, "{body}");
    let seen = fake.app_seen.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![SetOrgAppRequest {
            org_id: "acme".to_owned(),
            app: "web".to_owned(),
            production: true,
            runtime: "service:web-runtime".to_owned(),
            by: "tester".to_owned(),
            runtime_key_id: String::new(),
        }]
    );
    for bad in [
        r#"{"production":true}"#,
        r#"{"app":"web","extra":1}"#,
        "nope",
    ] {
        let (r, _) = call(&app, "PUT", "/v1/orgs/acme/app", &[BY], bad).await;
        assert_eq!(r.status(), 400, "{bad}");
    }
    let (r, _) = call(&app, "GET", "/v1/orgs/acme/app", &[BY], "").await;
    assert_eq!(r.status(), 405);
    assert_eq!(fake.app_seen.lock().unwrap().len(), 1);
}

const PROJECT_KEY_ID: &str = "0b0f6c1e-2f4a-4c58-9d3e-5a1b2c3d4e5f";

/// A kernel whose one project key is `web-runtime`; it records what it is asked.
#[derive(Default)]
struct ProjectKeys {
    asked: Mutex<Vec<(String, String)>>,
}

#[async_trait]
impl KeyAuthority for ProjectKeys {
    async fn create_key(
        &self,
        _: &OrgId,
        _: &Principal,
        _: &str,
    ) -> Result<ApiKey, CreateKeyError> {
        unreachable!("the app route makes no key")
    }

    async fn managed_key(&self, _: &OrgId, _: &Principal, _: &str) -> Result<ManagedKey, Refusal> {
        unreachable!("the app route manages no key")
    }

    async fn remove_key(&self, _: &OrgId, _: &Principal, _: &KeyId) -> Result<(), Refusal> {
        unreachable!("the app route removes no key")
    }

    async fn keys(&self, _: &OrgId, _: &Principal) -> Result<Vec<ApiKey>, Refusal> {
        unreachable!("the app route lists no key")
    }

    async fn project_key(
        &self,
        org: &OrgId,
        _: &Principal,
        principal: &str,
    ) -> Result<Option<KeyId>, Refusal> {
        self.asked
            .lock()
            .unwrap()
            .push((org.as_str().to_owned(), principal.to_owned()));
        Ok(KeyId::parse(PROJECT_KEY_ID).filter(|_| principal == "service:web-runtime"))
    }
}

/// P13.10 V18, D3: with API keys, an app's runtime principal must be a project key. The record
/// of any other name is never written, and an app with no runtime asks nothing.
#[tokio::test]
async fn p1310_the_app_runtime_must_be_a_project_key() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(ProjectKeys::default());
    let router = routes(OrgConfigState {
        api: fake.clone(),
        token: Some(AdminToken::new(TOKEN).unwrap()),
        max_body_bytes: 1024,
        apply_timeout: std::time::Duration::from_secs(60),
        require_organization: false,
        keys: Some(keys.clone()),
    });
    let app = with_caller(router, Principal::user("ana", false).unwrap());
    let put = async |runtime: &str| {
        let body = format!(r#"{{"app":"web","runtime":{runtime}}}"#);
        call(&app, "PUT", "/v1/orgs/acme/app", &[BY], &body).await
    };

    // A member's own key and a name with no key read alike to the kernel.
    for runtime in [r#""service:ana-bot""#, r#""service:nobody""#] {
        let (r, body) = put(runtime).await;
        assert_eq!(r.status(), 400, "{runtime}: {body}");
        assert_eq!(json_of(&body)["code"], "runtime_not_project_key", "{body}");
    }
    assert!(fake.app_seen.lock().unwrap().is_empty());
    let (r, body) = put(r#""service:web-runtime""#).await;
    assert_eq!(r.status(), 200, "{body}");
    let (r, body) = put("null").await;
    assert_eq!(r.status(), 200, "{body}");
    assert_eq!(fake.app_seen.lock().unwrap().len(), 2);
    let asked: Vec<String> = keys
        .asked
        .lock()
        .unwrap()
        .iter()
        .map(|a| a.1.clone())
        .collect();
    assert_eq!(
        asked,
        ["service:ana-bot", "service:nobody", "service:web-runtime"]
    );
}

/// P12.46 SA8: the id of the project key travels with the runtime principal.
#[tokio::test]
async fn runtime_key_app_route_sends_the_project_key_id() {
    let fake = Arc::new(Fake::default());
    let router = routes(OrgConfigState {
        api: fake.clone(),
        token: Some(AdminToken::new(TOKEN).unwrap()),
        max_body_bytes: 1024,
        apply_timeout: std::time::Duration::from_secs(60),
        require_organization: false,
        keys: Some(Arc::new(ProjectKeys::default())),
    });
    let app = with_caller(router, Principal::user("ana", false).unwrap());
    let body = r#"{"app":"web","runtime":"service:web-runtime"}"#;
    let (r, body) = call(&app, "PUT", "/v1/orgs/acme/app", &[BY], body).await;
    assert_eq!(r.status(), 200, "{body}");
    assert_eq!(
        fake.app_seen.lock().unwrap()[0].runtime_key_id,
        PROJECT_KEY_ID
    );
}

/// V14 (AM-6): a row whose record names an app carries `app` and `production`.
#[tokio::test]
async fn app_and_production_are_on_the_org_list() {
    let (app, fake) = app();
    *fake.listed.lock().unwrap() = Some((
        vec![OrgSummary {
            app: "web".to_owned(),
            production: true,
            ..summary("a1", "Alpha")
        }],
        1,
    ));
    let (r, body) = call(&app, "GET", "/v1/orgs", &[AUTH], "").await;
    assert_eq!(r.status(), 200);
    let row = &json_of(&body)["orgs"][0];
    assert_eq!(
        (&row["app"], &row["production"]),
        (&serde_json::json!("web"), &serde_json::json!(true))
    );
    let (_, body) = call(&app, "GET", "/v1/orgs?organization=wos_1", &[AUTH], "").await;
    let row = &json_of(&body)["orgs"][0];
    assert_eq!(
        (&row["app"], &row["production"]),
        (&serde_json::json!("web"), &serde_json::json!(true))
    );
}

/// V27 (PD19): the output purge route sends `PurgeOutput` with the name as authored.
#[tokio::test]
async fn purge_output_route_sends_purge_output() {
    let (router, fake) = app();
    let app = with_caller(router, Principal::user("ana", false).unwrap());

    let (r, body) = call(
        &app,
        "POST",
        "/v1/orgs/acme/materialized-views/Totals/purge",
        &[BY],
        "",
    )
    .await;

    assert_eq!(r.status(), 200, "{body}");
    assert_eq!(
        fake.purge_output_seen.lock().unwrap().clone(),
        vec![PurgeOutputRequest {
            org_id: "acme".to_owned(),
            name: "Totals".to_owned(),
            by: "tester".to_owned(),
        }]
    );
    let (r, _) = call(
        &app,
        "GET",
        "/v1/orgs/acme/materialized-views/Totals/purge",
        &[BY],
        "",
    )
    .await;
    assert_eq!(r.status(), 405);
    *fake.failure.lock().unwrap() = Some(Status::not_found("no retired output named `x`"));
    let (r, _) = call(
        &app,
        "POST",
        "/v1/orgs/acme/materialized-views/x/purge",
        &[BY],
        "",
    )
    .await;
    assert_eq!(r.status(), 404);
}

/// P12.48 ST10: the route asks `GiveBack` what the body says, and answers its counts.
#[tokio::test]
async fn give_back_route_sends_give_back() {
    let (router, fake) = app();
    let app = with_caller(router, Principal::user("ana", false).unwrap());
    let uri = "/v1/orgs/acme/synced-tables/Orders/give-back";
    let request = |scope: GiveBackScope, column: Option<&str>, preview| GiveBackRequest {
        org_id: "acme".to_owned(),
        table: "Orders".to_owned(),
        scope: scope.into(),
        column: column.map(str::to_owned),
        preview,
        by: "tester".to_owned(),
    };
    let rows = [
        (
            r#"{"scope":"column","column":"Total","preview":true}"#,
            request(GiveBackScope::Column, Some("Total"), true),
        ),
        (
            r#"{"scope":"edits"}"#,
            request(GiveBackScope::Edits, None, false),
        ),
        (
            r#"{"scope":"rows","preview":false}"#,
            request(GiveBackScope::Rows, None, false),
        ),
    ];

    for (sent, expected) in rows {
        let (r, body) = call(&app, "POST", uri, &[BY], sent).await;

        assert_eq!(r.status(), 200, "{sent}: {body}");
        assert_eq!(
            json_of(&body),
            serde_json::json!({"edits": 3, "created": 2, "deleted": 1}),
            "{sent}"
        );
        let seen = fake.give_back_seen.lock().unwrap().pop().expect("one call");
        assert_eq!(seen, (expected, true), "{sent}");
    }
}

/// A body the route cannot read as exactly one action never reaches the controller: above all
/// a misspelt `preview`, which would otherwise be the action itself.
#[tokio::test]
async fn give_back_route_refuses_an_unclear_body() {
    let (router, fake) = app();
    let app = with_caller(router, Principal::user("ana", false).unwrap());
    let uri = "/v1/orgs/acme/synced-tables/orders/give-back";
    let bodies = [
        "",
        "[]",
        "{}",
        r#"{"scope":"all"}"#,
        r#"{"scope":"column"}"#,
        r#"{"scope":"column","column":""}"#,
        r#"{"scope":"column","column":["a"]}"#,
        r#"{"scope":"edits","column":"a"}"#,
        r#"{"scope":"rows","column":null}"#,
        r#"{"scope":"rows","preview":"true"}"#,
        r#"{"scope":"rows","Preview":true}"#,
        r#"{"scope":"rows","key":1}"#,
    ];

    for sent in bodies {
        let (r, body) = call(&app, "POST", uri, &[BY], sent).await;
        assert_eq!(r.status(), 400, "{sent}: {body}");
    }
    let (r, _) = call(&app, "POST", uri, &[], r#"{"scope":"rows"}"#).await;
    assert_eq!(r.status(), 400, "no Stair-By");
    let (r, _) = call(&app, "GET", uri, &[BY], "").await;
    assert_eq!(r.status(), 405);
    assert!(fake.give_back_seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn give_back_route_maps_the_controller_refusals() {
    let (router, fake) = app();
    let app = with_caller(router, Principal::user("ana", false).unwrap());
    let uri = "/v1/orgs/acme/synced-tables/orders/give-back";
    let rows = [
        (Status::invalid_argument("no such column"), 400),
        (Status::not_found("no table"), 404),
        (Status::failed_precondition("not a synced table"), 409),
        (Status::deadline_exceeded("held"), 504),
    ];

    for (status, expected) in rows {
        *fake.failure.lock().unwrap() = Some(status);
        let (r, body) = call(&app, "POST", uri, &[BY], r#"{"scope":"rows"}"#).await;
        assert_eq!(r.status(), expected, "{body}");
    }
}

// ---- P16.3 A5: declare one table through the apply door ----------------------------------

fn change(kind: &str, name: &str, action: &str) -> Change {
    Change {
        kind: kind.to_owned(),
        name: name.to_owned(),
        action: action.to_owned(),
        detail: String::new(),
    }
}

fn declare_app(changes: Vec<Change>) -> (axum::Router, Arc<Fake>) {
    let fake = Arc::new(Fake::default());
    *fake.stored.lock().unwrap() = Some(
        r#"{"tables":{"orders":{"kind":"operational","columns":[{"name":"id","type":"text"}]}}}"#
            .to_owned(),
    );
    *fake.changes.lock().unwrap() = Some(changes);
    let router = routes(OrgConfigState {
        api: fake.clone(),
        token: Some(AdminToken::new(TOKEN).unwrap()),
        max_body_bytes: 4096,
        apply_timeout: std::time::Duration::from_secs(60),
        require_organization: false,
        keys: None,
    });
    (router, fake)
}

fn declare_body(dry_run: Option<bool>) -> String {
    let mut body = serde_json::json!({
        "label": "notes",
        "table": {"kind": "operational", "key": ["id"],
                  "columns": [{"name": "id", "type": "text", "nullable": false}]},
    });
    if let Some(flag) = dry_run {
        body["dry_run"] = serde_json::json!(flag);
    }
    body.to_string()
}

#[tokio::test]
async fn va9_declare_table_is_a_dry_run_unless_told() {
    let (router, fake) = declare_app(vec![
        change("table", "notes", "create"),
        change("table", "orders", "unchanged"),
    ]);
    let (r, body) = call(
        &router,
        "POST",
        "/v1/orgs/acme/datasets/agent_scratch/tables",
        &[AUTH],
        &declare_body(None),
    )
    .await;
    assert_eq!(r.status(), 200, "{body}");
    assert!(body.contains("\"create\""), "{body}");
    assert!(fake.apply_seen.lock().unwrap().is_empty());
    let plans = fake.plan_seen.lock().unwrap();
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].2.as_deref(), Some("sha256:abc"));
    let planned: serde_json::Value = serde_json::from_str(&plans[0].1).unwrap();
    assert_eq!(planned["tables"]["notes"]["dataset"], "agent_scratch");
    assert!(planned["tables"]["orders"].is_object());
    assert_eq!(*fake.deploy_seen.lock().unwrap(), [("plan", false)]);
}

#[tokio::test]
async fn va8_declare_table_applies_on_the_revision_it_read() {
    let (router, fake) = declare_app(vec![change("table", "notes", "create")]);
    let (r, body) = call(
        &router,
        "POST",
        "/v1/orgs/acme/datasets/agent_scratch/tables",
        &[AUTH, BY],
        &declare_body(Some(false)),
    )
    .await;
    assert_eq!(r.status(), 200, "{body}");
    let applied = fake.apply_seen.lock().unwrap();
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].2, "tester");
    assert_eq!(applied[0].3.as_deref(), Some("sha256:abc"));
    assert_eq!(fake.plan_seen.lock().unwrap()[0].1, applied[0].1);
}

#[tokio::test]
async fn va7_declare_table_refuses_a_plan_that_changes_more() {
    for rows in [
        vec![
            change("table", "notes", "create"),
            change("sink", "out", "change"),
        ],
        vec![
            change("table", "notes", "create"),
            change("table", "orders", "retire"),
        ],
        vec![change("document", "acme", "refused")],
    ] {
        let (router, fake) = declare_app(rows.clone());
        let (r, body) = call(
            &router,
            "POST",
            "/v1/orgs/acme/datasets/agent_scratch/tables",
            &[AUTH, BY],
            &declare_body(Some(false)),
        )
        .await;
        assert!(r.status() == 409 || r.status() == 400, "{rows:?}: {body}");
        assert!(fake.apply_seen.lock().unwrap().is_empty(), "{rows:?}");
    }
}

#[tokio::test]
async fn synced_refusal_declare_table_refuses_from() {
    let (router, fake) = declare_app(vec![change("table", "notes", "create")]);
    let with_from = declare_body(Some(false)).replace(
        r#""kind":"operational""#,
        r#""kind":"operational","from":"per_day""#,
    );
    assert!(with_from.contains("per_day"), "{with_from}");

    let (refused, body) = call(
        &router,
        "POST",
        "/v1/orgs/acme/datasets/agent_scratch/tables",
        &[AUTH, BY],
        &with_from,
    )
    .await;

    assert_eq!(refused.status(), 400, "{body}");
    assert!(body.contains("an org admin adds it"), "{body}");
    assert!(fake.plan_seen.lock().unwrap().is_empty());
    assert!(fake.apply_seen.lock().unwrap().is_empty());
    let (accepted, body) = call(
        &router,
        "POST",
        "/v1/orgs/acme/datasets/agent_scratch/tables",
        &[AUTH, BY],
        &declare_body(Some(false)),
    )
    .await;
    assert_eq!(accepted.status(), 200, "{body}");
}

#[tokio::test]
async fn declare_table_checks_token_method_label_and_by() {
    let (router, fake) = declare_app(vec![change("table", "notes", "create")]);
    let (r, _) = call(
        &router,
        "POST",
        "/v1/orgs/acme/datasets/agent_scratch/tables",
        &[],
        &declare_body(None),
    )
    .await;
    assert_eq!(r.status(), 401);
    let (r, _) = call(
        &router,
        "GET",
        "/v1/orgs/acme/datasets/agent_scratch/tables",
        &[AUTH],
        "",
    )
    .await;
    assert_eq!(r.status(), 405);
    let taken = declare_body(None).replace("\"notes\"", "\"orders\"");
    let (r, _) = call(
        &router,
        "POST",
        "/v1/orgs/acme/datasets/agent_scratch/tables",
        &[AUTH],
        &taken,
    )
    .await;
    assert_eq!(r.status(), 409);
    let (r, _) = call(
        &router,
        "POST",
        "/v1/orgs/acme/datasets/agent_scratch/tables",
        &[AUTH],
        &declare_body(Some(false)),
    )
    .await;
    assert_eq!(r.status(), 400, "an apply needs Stair-By");
    assert!(fake.plan_seen.lock().unwrap().is_empty());
}

// ---- Source destinations (P14.6 ticket 4: V15, V16, V18, V19) ----

use stair_codec::TableId;
use stair_control::pb::control::stair_control_client::StairControlClient;
use stair_table::{
    NewSourceWriter, OrgAuthority, Page, SourceId, SourceStanding, SourceWriterRow, Via,
};
use stair_table_api::config::IntegrationSources;
use stair_table_api::org_config::{MAX_SOURCE_DESTINATIONS, SourceState, source_routes};
use stair_table_api::seal::{SealKey, open, public_key_of};
use stair_table_api::{ControlAuth, FakeControl};

/// The integration layer's private key in these tests; the routes seal to its public key.
const INTEGRATIONS_PRIVATE: [u8; 32] = [42; 32];

/// The labels of the document's tables that carry `origin`.
fn marked_tables(document: &str) -> Vec<String> {
    let Ok(serde_json::Value::Object(document)) = serde_json::from_str(document) else {
        return Vec::new();
    };
    document
        .get("tables")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(_, entry)| entry.get("origin").is_some())
        .map(|(label, _)| label.clone())
        .collect()
}

/// A stable id per label, as the controller would assign one.
fn fake_table_id(label: &str) -> String {
    let n = label
        .bytes()
        .fold(7u64, |n, b| n.wrapping_mul(31).wrapping_add(u64::from(b)));
    format!("6f0c1a52-0000-4000-8000-{:012x}", n & 0xffff_ffff_ffff)
}

/// One row per planned table: `create` when new, `change` when it differs, else `unchanged`.
fn table_changes(stored: &str, planned: &str) -> Vec<Change> {
    let tables = |text: &str| {
        serde_json::from_str::<serde_json::Value>(text)
            .ok()
            .and_then(|document| document.get("tables").cloned())
            .and_then(|tables| tables.as_object().cloned())
            .unwrap_or_default()
    };
    let before = tables(stored);
    tables(planned)
        .into_iter()
        .map(|(name, entry)| {
            let action = match before.get(&name) {
                None => "create",
                Some(old) if *old != entry => "change",
                Some(_) => "unchanged",
            };
            change("table", &name, action)
        })
        .collect()
}

/// One `make_source_writer` the fake recorded: id, creator, tables, import creator.
type Made = (String, String, Vec<TableId>, Option<String>);

/// The kernel's source calls as the routes see them: `ana` is an org admin, `zed` no member,
/// `ghost` a superadmin with no role, everyone else a member; nobody holds `creator` (the
/// default `can_create`). `make_source_writer` is a no-op for the recorded creator and `source_id_taken` for
/// anyone else, as the kernel answers (V4).
#[derive(Default)]
struct Sources {
    made: Mutex<Vec<Made>>,
    make_calls: Mutex<usize>,
    /// The next `make_source_writer` fails as if the process stopped before the kernel call.
    fail_next_make: Mutex<bool>,
    removed: Mutex<Vec<String>>,
    /// What the next sweep returns.
    sweep: Mutex<Vec<SourceId>>,
}

#[async_trait]
impl OrgAuthority for Sources {
    async fn role(&self, _: &OrgId, caller: &Principal) -> Result<Option<OrgRole>, Refusal> {
        match caller.principal.as_str() {
            "user:ana" => Ok(Some(OrgRole::Admin)),
            "user:zed" => Err(refusal(TableError::NotFound)),
            "user:ghost" => Ok(None),
            _ => Ok(Some(OrgRole::Member)),
        }
    }

    async fn org_writer(&self, _: &OrgId, _: &Principal) -> Result<bool, Refusal> {
        Ok(false)
    }

    async fn whoami(&self, _: &OrgId, _: &Principal) -> Result<serde_json::Value, Refusal> {
        Ok(serde_json::json!({}))
    }

    async fn make_source_writer(
        &self,
        _: &OrgId,
        caller: &Principal,
        w: &NewSourceWriter<'_>,
    ) -> Result<(), Refusal> {
        *self.make_calls.lock().unwrap() += 1;
        if std::mem::take(&mut *self.fail_next_make.lock().unwrap()) {
            return Err(refusal(TableError::Unavailable {
                retry_after: std::time::Duration::from_secs(1),
            }));
        }
        let mut made = self.made.lock().unwrap();
        match made.iter().find(|row| row.0 == w.id.as_str()) {
            Some(row) if row.1 == caller.principal => Ok(()),
            Some(_) => Err(refusal(TableError::SourceIdTaken)),
            None => {
                made.push((
                    w.id.as_str().to_owned(),
                    caller.principal.clone(),
                    w.tables.to_vec(),
                    w.creator.map(|c| c.principal.clone()),
                ));
                Ok(())
            }
        }
    }

    async fn remove_source_writer(
        &self,
        _: &OrgId,
        _: &Principal,
        id: &SourceId,
    ) -> Result<(), Refusal> {
        self.removed.lock().unwrap().push(id.as_str().to_owned());
        self.made.lock().unwrap().retain(|row| row.0 != id.as_str());
        Ok(())
    }

    async fn source_standing(
        &self,
        _: &OrgId,
        caller: &Principal,
        id: &SourceId,
    ) -> Result<SourceStanding, Refusal> {
        if caller.principal != format!("service:src-{}", id.as_str()) {
            return Err(refusal(TableError::Unauthorized));
        }
        Ok(SourceStanding {
            tables: Vec::new(),
            dataset: "sales".to_owned(),
            creator: "user:cy".to_owned(),
            creator_state: stair_table::CreatorState::Active,
            writer: true,
        })
    }

    async fn sweep_source_writers(
        &self,
        _: &OrgId,
        _: &Principal,
    ) -> Result<Vec<SourceId>, Refusal> {
        Ok(std::mem::take(&mut *self.sweep.lock().unwrap()))
    }

    async fn list_source_writers(
        &self,
        _: &OrgId,
        caller: &Principal,
        _: Page,
    ) -> Result<Vec<SourceWriterRow>, Refusal> {
        if caller.principal != "user:ana" {
            return Err(refusal(TableError::Unauthorized));
        }
        Ok(self
            .made
            .lock()
            .unwrap()
            .iter()
            .map(|(id, creator, tables, _)| SourceWriterRow {
                id: SourceId::parse(id).unwrap(),
                principal: format!("service:src-{id}"),
                creator: creator.clone(),
                creator_key: None,
                dataset: "sales".to_owned(),
                tables: tables.clone(),
                created_at: 1_766_400_000_000,
                claimed_at: None,
                expired: false,
            })
            .collect())
    }
}

fn refusal(error: TableError) -> Refusal {
    Refusal {
        error,
        schema_revision: None,
        token_decoded: false,
    }
}

struct SourceApp {
    router: axum::Router,
    fake: Arc<Fake>,
    sources: Arc<Sources>,
    control: FakeControl,
}

impl SourceApp {
    /// `POST`/`GET`/`DELETE` as `caller`, whom the route layer would have admitted; `None` sends
    /// the admin token with no caller, as `off` does.
    async fn send(
        &self,
        caller: Option<Principal>,
        method: &str,
        uri: &str,
        body: &str,
    ) -> (u16, String) {
        let router = match caller {
            Some(caller) => self.router.clone().layer(axum::middleware::from_fn(
                move |mut request: axum::extract::Request, next: axum::middleware::Next| {
                    let caller = caller.clone();
                    async move {
                        request
                            .headers_mut()
                            .insert("stair-by", caller.principal.parse().unwrap());
                        request.extensions_mut().insert(caller);
                        next.run(request).await
                    }
                },
            )),
            None => self.router.clone(),
        };
        let (r, body) = call(&router, method, uri, &[AUTH], body).await;
        (r.status().as_u16(), body)
    }

    /// The tokens named `src-<id>` the fake controller holds.
    fn tokens_of(&self, id: &str) -> usize {
        let name = format!("src-{id}");
        self.control
            .rows()
            .iter()
            .filter(|(org, row, _)| org.as_deref() == Some("acme") && *row == name)
            .count()
    }

    fn applies(&self) -> usize {
        self.fake.apply_seen.lock().unwrap().len()
    }
}

async fn source_app(with_integrations: bool) -> SourceApp {
    let fake = Arc::new(Fake::default());
    *fake.stored.lock().unwrap() = Some(
        r#"{"tables":{"orders":{"kind":"operational","dataset":"sales","columns":[{"name":"id","type":"text"}]}}}"#
            .to_owned(),
    );
    let sources = Arc::new(Sources::default());
    let control = FakeControl::default();
    let controller = StairControlClient::with_interceptor(
        control.channel().await,
        ControlAuth(control.client().await),
    );
    let integrations = IntegrationSources {
        url: "https://integrations.internal".parse().unwrap(),
        seal_key: SealKey::parse(&public_key_of(&INTEGRATIONS_PRIVATE).unwrap()).unwrap(),
    };
    let router = source_routes(SourceState {
        config: OrgConfigState {
            api: fake.clone(),
            token: Some(AdminToken::new(TOKEN).unwrap()),
            max_body_bytes: 4096,
            apply_timeout: std::time::Duration::from_secs(60),
            require_organization: false,
            keys: None,
        },
        authority: sources.clone(),
        control: controller,
        sources: with_integrations.then_some(integrations),
    });
    SourceApp {
        router,
        fake,
        sources,
        control,
    }
}

fn person(name: &str) -> Principal {
    Principal::user(name, false).unwrap()
}

fn create_body(id: &str, label: &str, dry_run: bool) -> String {
    serde_json::json!({
        "id": id,
        "label": label,
        "kind": "operational",
        "columns": [{"name": "id", "type": "text", "nullable": false}],
        "key": ["id"],
        "dry_run": dry_run,
    })
    .to_string()
}

const CREATE: &str = "/v1/orgs/acme/datasets/sales/source-destinations";

/// The 201 body: both labels and ids, the principal, and a token The integration layer opens, never in plain
/// text (E4, V17 end to end). `expires_at` only on a first create: a resend cannot see the
/// kernel row's deadline.
fn assert_created(body: &str, id: &str, label: &str, first: bool) {
    let reply: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(reply["id"], id);
    assert_eq!(
        reply["tables"],
        serde_json::json!([label, format!("{label}_source_errors")])
    );
    assert_eq!(reply["table_ids"][0], fake_table_id(label));
    assert_eq!(reply["principal"], format!("service:src-{id}"));
    if first {
        assert!(reply["expires_at"].as_str().unwrap().ends_with('Z'));
    } else {
        assert!(reply.get("expires_at").is_none(), "{body}");
    }
    assert!(
        !body.contains("stair-svc"),
        "the token is never in plain text"
    );
    let opened = open(
        &INTEGRATIONS_PRIVATE,
        &OrgId::new("acme"),
        &SourceId::parse(id).unwrap(),
        &reply["sealed_token"],
    )
    .unwrap_or_default();
    assert!(
        opened.starts_with(&format!("stair-svc.src-{id}.")),
        "the sealed token opens to the source principal's token"
    );
}

/// V15 (review finding 1): the admin token and a global token are refused; a delegated session
/// and a person create, and so does a key (P13.10 D8).
#[tokio::test]
async fn v15_create_admits_people_and_keys() {
    let app = source_app(true).await;
    let (status, body) = app
        .send(
            None,
            "POST",
            CREATE,
            &create_body("abcdefgh01", "a1", false),
        )
        .await;
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("\"code\":\"admin_token_refused\""), "{body}");
    let (status, body) = app
        .send(
            Some(Principal::service("boss", true).unwrap()),
            "POST",
            CREATE,
            &create_body("abcdefgh02", "a2", false),
        )
        .await;
    assert_eq!(status, 403, "{body}");
    assert!(
        body.contains("\"code\":\"source_creator_refused\""),
        "{body}"
    );
    let (status, body) = app
        .send(
            Some(Principal::user("root", true).unwrap()),
            "POST",
            CREATE,
            &create_body("abcdefgh03", "a3", false),
        )
        .await;
    assert_eq!(
        status, 403,
        "a superadmin without creator on the dataset: {body}"
    );
    assert_eq!(app.applies(), 0, "no refused caller reached an apply");
    let delegated = Principal {
        via: Some(Via::HostedMcp),
        ..person("dee")
    };
    let key = Principal {
        key: stair_table::KeyId::parse("0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f"),
        ..Principal::service("bot", false).unwrap()
    };
    for (n, caller) in [delegated, person("cy"), key].into_iter().enumerate() {
        let (id, label) = (format!("abcdefgh1{n}"), format!("b{n}"));
        let who = caller.principal.clone();
        let (status, body) = app
            .send(
                Some(caller),
                "POST",
                CREATE,
                &create_body(&id, &label, false),
            )
            .await;
        assert_eq!(status, 201, "{who}: {body}");
        assert_created(&body, &id, &label, true);
        let made = app.sources.made.lock().unwrap();
        assert_eq!(made.last().unwrap().1, who, "the kernel records the caller");
        assert_eq!(made.last().unwrap().2.len(), 2);
    }
    assert_eq!(
        *app.fake.source_seen.lock().unwrap(),
        [("plan", true), ("apply", true)].repeat(3)
    );
}

/// The dry run answers the plan of two marked creates and applies nothing.
#[tokio::test]
async fn create_is_a_dry_run_unless_told_and_marks_both_tables() {
    let app = source_app(true).await;
    let (status, body) = app
        .send(
            Some(person("cy")),
            "POST",
            CREATE,
            &create_body("abcdefgh01", "Leads", true),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(app.applies(), 0);
    let plans = app.fake.plan_seen.lock().unwrap();
    let planned: serde_json::Value = serde_json::from_str(&plans[0].1).unwrap();
    for label in ["leads", "leads_source_errors"] {
        assert_eq!(
            planned["tables"][label]["origin"],
            serde_json::json!({"source": "abcdefgh01", "creator": "user:cy"}),
            "{label}"
        );
        assert_eq!(planned["tables"][label]["dataset"], "sales");
    }
    assert_eq!(
        planned["tables"]["leads_source_errors"]["key"],
        serde_json::json!(["run_id", "seq"])
    );
    assert!(planned["tables"]["orders"].is_object());
}

/// V16 (E3, findings 7, 9): a resend with the same spec makes no second pair and leaves one
/// token; another spec or another caller is refused before any apply; after a stop between the
/// apply and the kernel call, the creator's resend finishes it from the org state.
#[tokio::test]
async fn v16_a_resend_finishes_and_never_makes_a_second_pair() {
    let app = source_app(true).await;
    let id = "abcdefgh01";
    let send = |caller: &str, body: String| {
        let caller = person(caller);
        let app = &app;
        async move { app.send(Some(caller), "POST", CREATE, &body).await }
    };
    let (status, body) = send("cy", create_body(id, "leads", false)).await;
    assert_eq!(status, 201, "{body}");
    let (status, body) = send("cy", create_body(id, "leads", false)).await;
    assert_eq!(status, 201, "{body}");
    assert_created(&body, id, "leads", false);
    assert_eq!(app.applies(), 1, "the resend made no second pair");
    assert_eq!(app.tokens_of(id), 1, "the earlier token was revoked");
    let mut other =
        serde_json::from_str::<serde_json::Value>(&create_body(id, "leads", false)).unwrap();
    other["columns"][0]["type"] = serde_json::json!("bigint");
    for (caller, body) in [
        ("cy", other.to_string()),
        ("bob", create_body(id, "leads", false)),
    ] {
        let (status, reply) = send(caller, body).await;
        assert_eq!(status, 409, "{caller}: {reply}");
        assert!(reply.contains("\"code\":\"source_id_taken\""), "{reply}");
    }
    assert_eq!(app.applies(), 1);
    assert_eq!(*app.sources.make_calls.lock().unwrap(), 2);

    let id = "abcdefgh02";
    *app.sources.fail_next_make.lock().unwrap() = true;
    let (status, body) = send("cy", create_body(id, "deals", false)).await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(
        (app.applies(), app.tokens_of(id)),
        (2, 0),
        "tables, no writer, no token"
    );
    let (status, body) = send("bob", create_body(id, "deals", false)).await;
    assert_eq!(status, 409, "only the creator finishes it: {body}");
    let (status, body) = send("cy", create_body(id, "deals", false)).await;
    assert_eq!(status, 201, "{body}");
    assert_created(&body, id, "deals", false);
    assert_eq!((app.applies(), app.tokens_of(id)), (2, 1));
}

/// A label taken by a table, or exported by a webhook sink, is refused before any apply.
#[tokio::test]
async fn create_refuses_a_taken_or_exported_label() {
    let app = source_app(true).await;
    *app.fake.stored.lock().unwrap() = Some(
        r#"{"tables":{"orders":{"kind":"operational","columns":[{"name":"id","type":"text"}]}},
            "sinks":{"out":{"type":"webhook","exports":["leads"]}}}"#
            .to_owned(),
    );
    for (label, code) in [("orders", "table_exists"), ("leads", "conflict")] {
        let (status, body) = app
            .send(
                Some(person("cy")),
                "POST",
                CREATE,
                &create_body("abcdefgh01", label, false),
            )
            .await;
        assert_eq!(status, 409, "{label}: {body}");
        assert!(
            body.contains(&format!("\"code\":\"{code}\"")),
            "{label}: {body}"
        );
    }
    *app.fake.stored.lock().unwrap() = Some(
        r#"{"tables":{"orders":{"kind":"operational","dataset":"sales","columns":[{"name":"id","type":"text"}]}},
            "sinks":{"out":{"type":"webhook","exports":["orders"]}}}"#
            .to_owned(),
    );
    let (status, body) = app
        .send(
            Some(person("ana")),
            "POST",
            "/v1/orgs/acme/datasets/sales/source-destinations/import",
            r#"{"id":"abcdefgh01","label":"orders","creator":"user:cy","dry_run":false}"#,
        )
        .await;
    assert_eq!(status, 409, "an exported table is not imported: {body}");
    assert!(body.contains("\"code\":\"conflict\""), "{body}");
    assert_eq!(app.applies(), 0);
}

/// V18: with neither setting every source route answers `sources_need_integrations`.
#[tokio::test]
async fn v18_without_integrations_every_route_answers_sources_need_integrations() {
    let app = source_app(false).await;
    for (method, uri, body) in [
        ("POST", CREATE, create_body("abcdefgh01", "leads", false)),
        (
            "POST",
            "/v1/orgs/acme/datasets/sales/source-destinations/import",
            r#"{"id":"abcdefgh01","label":"orders","creator":"user:cy"}"#.to_owned(),
        ),
        ("GET", "/v1/orgs/acme/source-destinations", String::new()),
        (
            "GET",
            "/v1/orgs/acme/source-destinations/abcdefgh01",
            String::new(),
        ),
        (
            "DELETE",
            "/v1/orgs/acme/source-destinations/abcdefgh01",
            String::new(),
        ),
    ] {
        let (status, reply) = app.send(Some(person("ana")), method, uri, &body).await;
        assert_eq!(status, 503, "{method} {uri}: {reply}");
        assert!(
            reply.contains("\"code\":\"sources_need_integrations\""),
            "{reply}"
        );
    }
    assert_eq!(
        (app.applies(), *app.sources.make_calls.lock().unwrap()),
        (0, 0)
    );
}

/// V19 (findings 13, 25): the list answers an admin and refuses a member and the admin token;
/// the cap counts distinct source ids, not tables; a second delete is 204 too.
#[tokio::test]
async fn v19_list_cap_and_delete() {
    let app = source_app(true).await;
    let id = "abcdefgh01";
    let (status, body) = app
        .send(
            Some(person("cy")),
            "POST",
            CREATE,
            &create_body(id, "leads", false),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let list = "/v1/orgs/acme/source-destinations?limit=10";
    let (status, body) = app.send(Some(person("ana")), "GET", list, "").await;
    assert_eq!(status, 200, "{body}");
    let rows: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(rows["source_destinations"][0]["id"], id);
    assert_eq!(
        rows["source_destinations"][0]["table_ids"][0],
        fake_table_id("leads")
    );
    let (status, _) = app.send(Some(person("bob")), "GET", list, "").await;
    assert_eq!(status, 403, "a member is not listed");
    let (status, body) = app.send(None, "GET", list, "").await;
    assert_eq!(status, 403);
    assert!(body.contains("admin_token_refused"), "{body}");

    let one = format!("/v1/orgs/acme/source-destinations/{id}");
    let (status, _) = app.send(Some(person("cy")), "GET", &one, "").await;
    assert_eq!(status, 403, "standing answers only the source principal");
    let principal = Principal::service(&format!("src-{id}"), false).unwrap();
    let (status, body) = app.send(Some(principal), "GET", &one, "").await;
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"creator_state\":\"active\""), "{body}");
    for _ in 0..2 {
        let (status, body) = app.send(Some(person("cy")), "DELETE", &one, "").await;
        assert_eq!(status, 204, "{body}");
    }
    assert_eq!(app.tokens_of(id), 0, "the delete revoked the token");
    assert_eq!(*app.sources.removed.lock().unwrap(), [id, id]);

    let cap = |ids: usize| {
        let tables: serde_json::Map<String, serde_json::Value> = (0..ids)
            .flat_map(|n| {
                let origin =
                    serde_json::json!({"source": format!("capped{n:04}"), "creator": "user:cy"});
                [format!("t{n}"), format!("t{n}_source_errors")].map(|label| {
                    let entry = serde_json::json!({"kind": "operational", "origin": origin,
                        "columns": [{"name": "id", "type": "text"}]});
                    (label, entry)
                })
            })
            .collect();
        serde_json::json!({ "tables": tables }).to_string()
    };
    *app.fake.stored.lock().unwrap() = Some(cap(MAX_SOURCE_DESTINATIONS - 1));
    let (status, body) = app
        .send(
            Some(person("cy")),
            "POST",
            CREATE,
            &create_body("abcdefgh09", "more", true),
        )
        .await;
    assert_eq!(
        status, 200,
        "199 ids in 398 tables are under the cap: {body}"
    );
    *app.fake.stored.lock().unwrap() = Some(cap(MAX_SOURCE_DESTINATIONS));
    let (status, body) = app
        .send(
            Some(person("cy")),
            "POST",
            CREATE,
            &create_body("abcdefgh09", "more", true),
        )
        .await;
    assert_eq!(status, 409, "{body}");
    assert!(body.contains("\"code\":\"source_limit\""), "{body}");
}

/// The sweep's ids lose their tokens before the create goes on (step 4).
#[tokio::test]
async fn create_revokes_the_tokens_of_swept_destinations() {
    let app = source_app(true).await;
    let (status, _) = app
        .send(
            Some(person("cy")),
            "POST",
            CREATE,
            &create_body("abcdefgh01", "leads", false),
        )
        .await;
    assert_eq!(status, 201);
    assert_eq!(app.tokens_of("abcdefgh01"), 1);
    *app.sources.sweep.lock().unwrap() = vec![SourceId::parse("abcdefgh01").unwrap()];
    let (status, _) = app
        .send(
            Some(person("cy")),
            "POST",
            CREATE,
            &create_body("abcdefgh02", "deals", true),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(app.tokens_of("abcdefgh01"), 0);
}

/// PD10: an org admin's user token imports an existing table for the named person; a member and
/// a service token are refused, so are an agent, a non-member and a role-less creator, and a
/// plan the controller refuses (a function writes the table) applies nothing.
#[tokio::test]
async fn import_marks_an_existing_table_for_the_named_person() {
    let app = source_app(true).await;
    let import = "/v1/orgs/acme/datasets/sales/source-destinations/import";
    let body = r#"{"id":"abcdefgh01","label":"orders","creator":"user:cy","dry_run":false}"#;
    for caller in [
        person("bob"),
        Principal::service("integrations", false).unwrap(),
    ] {
        let (status, reply) = app.send(Some(caller), "POST", import, body).await;
        assert_eq!(status, 403, "{reply}");
    }
    for creator in ["agent:bot", "user:zed", "user:ghost"] {
        let ask = body.replace("user:cy", creator);
        let (status, reply) = app.send(Some(person("ana")), "POST", import, &ask).await;
        assert_eq!(status, 400, "{creator} is no member principal: {reply}");
    }
    *app.fake.plan_failure.lock().unwrap() = Some(Status::invalid_argument(
        "origin_on_written_table: table `orders`: a function writes it; a source cannot own it",
    ));
    let (status, reply) = app.send(Some(person("ana")), "POST", import, body).await;
    assert_eq!(status, 400, "{reply}");
    assert!(reply.contains("origin_on_written_table"), "{reply}");
    assert_eq!(
        (app.applies(), *app.sources.make_calls.lock().unwrap()),
        (0, 0),
        "no refused import reached an apply"
    );
    *app.fake.plan_failure.lock().unwrap() = None;
    let (status, reply) = app.send(Some(person("ana")), "POST", import, body).await;
    assert_eq!(status, 201, "{reply}");
    assert_created(&reply, "abcdefgh01", "orders", true);
    let made = app.sources.made.lock().unwrap();
    assert_eq!(made[0].1, "user:ana");
    assert_eq!(
        made[0].3.as_deref(),
        Some("user:cy"),
        "the kernel records the person"
    );
}

/// The controller's side of the database-login routes: it answers `reply` and records each
/// call as `(verb, org, by)`.
#[derive(Default)]
struct Logins {
    asked: Mutex<Vec<(&'static str, String, String)>>,
    reply: Mutex<Option<Result<DatabaseLoginResponse, Status>>>,
    /// Whether `find` knows no project.
    unknown: std::sync::atomic::AtomicBool,
}

const STRING: &str = "postgresql://app:secret@localhost:5432/db?sslmode=disable";

impl Logins {
    fn answer(
        &self,
        verb: &'static str,
        request: &DatabaseLoginRequest,
    ) -> Result<DatabaseLoginResponse, Status> {
        self.asked
            .lock()
            .unwrap()
            .push((verb, request.org_id.clone(), request.by.clone()));
        self.reply.lock().unwrap().clone().unwrap_or_else(|| {
            Ok(DatabaseLoginResponse {
                state: "ready".to_owned(),
                url: STRING.to_owned(),
                lake: "ready".to_owned(),
                waiting_rows: Some(2),
                refused_rows: Some(0),
                ..Default::default()
            })
        })
    }
}

#[async_trait]
impl DatabaseLoginApi for Logins {
    async fn read(
        &self,
        r: GrpcRequest<DatabaseLoginRequest>,
    ) -> Result<DatabaseLoginResponse, Status> {
        self.answer("read", r.get_ref())
    }

    async fn change(
        &self,
        r: GrpcRequest<DatabaseLoginRequest>,
    ) -> Result<DatabaseLoginResponse, Status> {
        self.answer("change", r.get_ref())
    }

    async fn find(&self, _: GrpcRequest<GetOrgDocumentRequest>) -> Result<(), Status> {
        if self.unknown.load(std::sync::atomic::Ordering::SeqCst) {
            Err(Status::not_found("no stored document"))
        } else {
            Ok(())
        }
    }
}

const LOGIN_ROUTES: [(&str, &str); 2] = [
    ("GET", "/v1/orgs/acme/database-login"),
    ("POST", "/v1/orgs/acme/database-login/password"),
];

/// The database-login routes behind the route layer of `authn`.
fn login_app(authn: Authn) -> (axum::Router, Arc<Logins>) {
    let logins = Arc::new(Logins::default());
    let router = database_login::routes(DatabaseLoginState {
        api: logins.clone(),
        token: Some(AdminToken::new(ADMIN).unwrap()),
        deadline: std::time::Duration::from_secs(60),
    })
    .route_layer(from_fn_with_state(Arc::new(authn), authenticate));
    (router, logins)
}

async fn login_call(
    router: &axum::Router,
    method: &str,
    uri: &str,
    token: &str,
) -> (Response<Body>, String) {
    let bearer = format!("Bearer {token}");
    let headers = [("authorization", bearer.as_str()), ("stair-by", "forged")];
    call(router, method, uri, &headers, "").await
}

/// `enforce`, open edition: ana an admin and bob a member of each project, the key `boss` of
/// `acme` with the admin role, the deploy key `web`, `user:root` and the service `console`
/// superadmins. Also ana's access token.
async fn enforced_login_app() -> (axum::Router, Arc<Logins>, String) {
    let control = with_deploy_key(roster());
    let access = mint_access_token(&control, 1, "user:ana", None);
    let authority = Authority {
        roles: std::collections::HashMap::from([
            ("user:ana", OrgRole::Admin),
            ("user:bob", OrgRole::Member),
            ("service:boss", OrgRole::Admin),
        ]),
        ..Authority::default()
    };
    let authn = enforcing_with(
        control.ready_client().await,
        "user:root,service:console",
        Arc::new(authority),
    )
    .await;
    let (router, logins) = login_app(authn);
    (router, logins, access)
}

/// V31: a person with the admin role and a superadmin get the string; every API key, a member,
/// a deploy key, the admin token and hosted MCP do not, and the controller is not asked.
#[tokio::test]
async fn p1313_only_an_admin_person_or_a_superadmin_reaches_the_database_login() {
    let (router, logins, access) = enforced_login_app().await;
    for (method, uri) in LOGIN_ROUTES {
        for (caller, token, by) in [
            ("admin", issuer_token("ana"), "user:ana"),
            ("admin's access token", access.clone(), "user:ana"),
            ("superadmin", issuer_token("root"), "user:root"),
            (
                "superadmin service",
                global_token("console"),
                "service:console deployment-wide",
            ),
        ] {
            let (response, body) = login_call(&router, method, uri, &token).await;
            assert_eq!(response.status(), 200, "{caller} {method}: {body}");
            assert_eq!(header(&response, "cache-control"), "no-store");
            assert_eq!(json_of(&body)["url"], STRING);
            let asked = logins.asked.lock().unwrap().pop().unwrap();
            let verb = if method == "GET" { "read" } else { "change" };
            assert_eq!(asked, (verb, "acme".to_owned(), by.to_owned()), "{caller}");
        }
        for (caller, token, status) in [
            ("member", issuer_token("bob"), 403),
            ("admin API key", service_token("boss", "acme"), 403),
            ("deploy key", deploy_token("web", "acme"), 403),
            ("admin token", ADMIN.to_owned(), 403),
            // Without the kernel a delegated token is no credential (P13.6 D7).
            ("hosted MCP", delegated_token("ana"), 401),
            ("stranger", issuer_token("eve"), 404),
        ] {
            let (response, body) = login_call(&router, method, uri, &token).await;
            assert_eq!(response.status(), status, "{caller} {method}: {body}");
            assert_eq!(header(&response, "cache-control"), "no-store");
            assert!(!body.contains("postgresql"), "{body}");
        }
    }
    assert!(logins.asked.lock().unwrap().is_empty());
}

#[tokio::test]
async fn p1313_the_database_login_reply_holds_what_the_controller_read() {
    let (router, logins, _) = enforced_login_app().await;
    let [(get, login), (post, password)] = LOGIN_ROUTES;
    let ana = issuer_token("ana");
    let root = issuer_token("root");

    let (_, body) = login_call(&router, get, login, &ana).await;
    assert_eq!(
        json_of(&body),
        serde_json::json!({
            "state": "ready", "url": STRING, "lake": "ready",
            "waiting_rows": 2, "refused_rows": 0,
        })
    );

    // A change reads nothing from the project's database.
    *logins.reply.lock().unwrap() = Some(Ok(DatabaseLoginResponse {
        state: "ready".to_owned(),
        url: STRING.to_owned(),
        ..Default::default()
    }));
    let (_, body) = login_call(&router, post, password, &ana).await;
    assert_eq!(
        json_of(&body),
        serde_json::json!({"state": "ready", "url": STRING})
    );

    *logins.reply.lock().unwrap() = Some(Ok(DatabaseLoginResponse {
        state: "none".to_owned(),
        reason: "next_deploy".to_owned(),
        ..Default::default()
    }));
    let (response, body) = login_call(&router, get, login, &root).await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        json_of(&body),
        serde_json::json!({"state": "none", "reason": "next_deploy"})
    );
    logins
        .unknown
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (response, body) = login_call(&router, get, login, &root).await;
    assert_eq!(response.status(), 404, "{body}");

    for (status, http, code) in [
        (
            Status::failed_precondition("database_login_unavailable: open_database:postgres"),
            409,
            "database_login_unavailable",
        ),
        (Status::unavailable("x"), 503, "unavailable"),
    ] {
        *logins.reply.lock().unwrap() = Some(Err(status));
        let (response, body) = login_call(&router, post, password, &ana).await;
        assert_eq!(response.status(), http, "{body}");
        assert_eq!(header(&response, "cache-control"), "no-store");
        assert_eq!(json_of(&body)["code"], code);
        if http == 409 {
            assert!(body.contains("open_database:postgres"), "{body}");
        }
    }
}

/// Without enforced authorization no project has a string: the controller is not asked.
#[tokio::test]
async fn p1313_under_off_the_database_login_is_none() {
    let (router, logins) = login_app(off());
    let [(get, login), (post, password)] = LOGIN_ROUTES;

    let (response, body) = login_call(&router, get, login, ADMIN).await;
    assert_eq!(response.status(), 200);
    assert_eq!(header(&response, "cache-control"), "no-store");
    assert_eq!(
        json_of(&body),
        serde_json::json!({"state": "none", "reason": "not_enforced"})
    );
    let (response, body) = login_call(&router, post, password, ADMIN).await;
    assert_eq!(response.status(), 409);
    assert_eq!(json_of(&body)["code"], "database_login_unavailable");
    for (method, uri) in LOGIN_ROUTES {
        let (response, _) = login_call(&router, method, uri, "wrong").await;
        assert_eq!(response.status(), 401);
    }
    assert!(logins.asked.lock().unwrap().is_empty());
}

// P13.7 A4: the Table API of a single-org installation (VS7, SO-V3, SO-V6).

/// What the fake controller answers to `GetInstanceConfig`; `None`: it never answers.
type Tenancy = Arc<Mutex<Option<GetInstanceConfigResponse>>>;

fn bound_to(org: &str) -> GetInstanceConfigResponse {
    GetInstanceConfigResponse {
        single_org: true,
        bound_org: org.to_owned(),
        ..Default::default()
    }
}

fn answer(tenancy: &Tenancy, reply: Option<GetInstanceConfigResponse>) {
    *tenancy.lock().unwrap() = reply;
}

/// A controller answering `boot`, and the view `serve` builds over it.
fn view_of(boot: GetInstanceConfigResponse) -> (Tenancy, Option<Arc<InstanceView>>) {
    let tenancy: Tenancy = Arc::new(Mutex::new(Some(boot.clone())));
    let controller = Arc::clone(&tenancy);
    let view = InstanceView::of_boot(boot, move || {
        let reply = controller.lock().unwrap().clone();
        async move {
            match reply {
                Some(reply) => Ok(reply),
                None => std::future::pending().await,
            }
        }
    });
    (tenancy, view)
}

/// An `enforce` `Authn` where `user:mia` is a member of every org.
async fn member_authn(control: FakeControl, view: Option<Arc<InstanceView>>) -> Arc<Authn> {
    let authority = Authority {
        roles: [("user:mia", OrgRole::Member)].into(),
        ..Authority::default()
    };
    let authn = enforcing_with(control.ready_client().await, "", Arc::new(authority)).await;
    Arc::new(authn.with_instance(view))
}

/// The org-config routes, `/v1/instance` and one stub data route behind the route layer.
async fn served(
    control: FakeControl,
    view: Option<Arc<InstanceView>>,
) -> (axum::Router, Arc<Fake>) {
    let authn = member_authn(control, view.clone()).await;
    let (org_config, fake) = app();
    let data = axum::Router::new().route("/v1/orgs/{org}/tables", any(|| async { "rows" }));
    let router = org_config
        .merge(instance::routes(view))
        .merge(data)
        .route_layer(from_fn_with_state(authn, authenticate));
    (router, fake)
}

#[tokio::test]
async fn single_org_serves_the_bound_org_only() {
    let (_, view) = view_of(bound_to("acme"));
    let (router, fake) = served(roster(), view).await;
    let member = bearer(&issuer_token("mia"));
    let admin = bearer(ADMIN);

    let (status, _, body) = send(&router, "GET", "/v1/orgs/acme/tables", &member).await;
    assert_eq!((status, body.as_str()), (200, "rows"));
    let (status, _, body) = send(&router, "GET", "/v1/orgs/beta/tables", &member).await;
    assert_eq!(status, 404);
    assert!(body.contains("\"code\":\"not_found\""), "{body}");
    // An unverified caller learns nothing of the binding.
    let (status, ..) = send(&router, "GET", "/v1/orgs/beta/tables", &[]).await;
    assert_eq!(status, 401);

    let refused = Status::failed_precondition("instance_bound: acme");
    *fake.failure.lock().unwrap() = Some(refused);
    let first_apply = [("if-none-match", "*".to_owned()), admin[0].clone()];
    for (method, uri) in [
        ("POST", "/v1/orgs/beta/plan"),
        ("PUT", "/v1/orgs/beta/config"),
    ] {
        let (status, _, body) = send(&router, method, uri, &first_apply).await;
        assert_eq!(status, 409, "{method} {uri}: {body}");
        assert!(body.contains("\"code\":\"instance_bound\""), "{body}");
        assert!(body.contains("serves org `acme`."), "{body}");
        assert!(body.contains("stair Enterprise"), "{body}");
    }
    *fake.failure.lock().unwrap() = None;

    for (method, uri) in [("POST", "/v1/orgs"), ("GET", "/v1/orgs?organization=x")] {
        let (status, _, body) = send(&router, method, uri, &member).await;
        assert_eq!(status, 404, "{method} {uri}: {body}");
    }
    assert!(fake.created.lock().unwrap().is_empty());
    assert!(fake.list_seen.lock().unwrap().is_empty());

    let (status, _, body) = send(&router, "GET", "/v1/instance", &member).await;
    assert_eq!(status, 200, "{body}");
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body, serde_json::json!({"single_org": true, "org": "acme"}));
    assert_eq!(send(&router, "GET", "/v1/instance", &[]).await.0, 401);
}

#[tokio::test]
async fn single_org_off_installs_nothing() {
    let (_, view) = view_of(GetInstanceConfigResponse::default());
    assert!(view.is_none());
    let (router, fake) = served(roster(), view).await;
    let member = bearer(&issuer_token("mia"));

    let (status, ..) = send(&router, "GET", "/v1/orgs/beta/tables", &member).await;
    assert_eq!(status, 200);
    let (status, ..) = send(&router, "GET", "/v1/orgs?organization=x", &member).await;
    assert_eq!(status, 200);
    assert_eq!(fake.list_seen.lock().unwrap().len(), 1);
    let (_, _, body) = send(&router, "GET", "/v1/instance", &member).await;
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body, serde_json::json!({"single_org": false, "org": null}));
}

/// The first apply binds: the caller's next request is served with no wait for the 30 s refresh.
#[tokio::test]
async fn single_org_an_org_config_reply_refreshes_the_view() {
    let (tenancy, view) = view_of(bound_to(""));
    let (router, _) = served(roster(), view).await;
    let member = bearer(&issuer_token("mia"));
    let (_, _, body) = send(&router, "GET", "/v1/instance", &member).await;
    assert!(body.contains("\"org\":null"), "{body}");
    let (status, ..) = send(&router, "GET", "/v1/orgs/acme/tables", &member).await;
    assert_eq!(status, 404);

    answer(&tenancy, Some(bound_to("acme")));
    let apply = [("if-none-match", "*".to_owned()), bearer(ADMIN)[0].clone()];
    let (status, _, body) = send(&router, "PUT", "/v1/orgs/acme/config", &apply).await;
    assert_eq!(status, 200, "{body}");

    let (status, ..) = send(&router, "GET", "/v1/orgs/acme/tables", &member).await;
    assert_eq!(status, 200);
}

/// SO-V3: the controller stops answering after the boot reply.
#[tokio::test(start_paused = true)]
async fn single_org_a_view_unread_for_60s_fails_the_data_routes_closed() {
    let (tenancy, view) = view_of(bound_to("acme"));
    let view = view.expect("single org");
    let authn = Arc::new(off().with_instance(Some(Arc::clone(&view))));
    let (router, _) = app_with(authn, &[]);
    let shutdown = tokio_util::sync::CancellationToken::new();
    answer(&tenancy, None);
    let refreshing = tokio::spawn(Arc::clone(&view).keep_fresh(shutdown.clone()));

    tokio::time::sleep(std::time::Duration::from_secs(59)).await;
    assert_eq!(
        send(&router, "GET", "/v1/orgs/acme/tables", &[]).await.0,
        200
    );
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    for path in ["tables", "files", "functions/x1", "whoami"] {
        let uri = format!("/v1/orgs/acme/{path}");
        let (status, _, body) = send(&router, "GET", &uri, &[]).await;
        assert_eq!(status, 503, "{uri}: {body}");
        assert!(body.contains("\"code\":\"unavailable\""), "{body}");
    }

    // The next answer opens them again.
    answer(&tenancy, Some(bound_to("acme")));
    tokio::time::sleep(std::time::Duration::from_secs(40)).await;
    assert_eq!(
        send(&router, "GET", "/v1/orgs/acme/tables", &[]).await.0,
        200
    );
    shutdown.cancel();
    refreshing.await.expect("stops on shutdown");
}

/// The routes that reach the controller for any org, written out again on purpose (SO-V6).
const ANY_ORG: [&str; 7] = [
    "/v1/orgs/{org}/config",
    "/v1/orgs/{org}/plan",
    "/v1/orgs/{org}/state",
    "/v1/orgs/{org}/tables/{label}/{action}",
    "/v1/orgs/{org}/destroy",
    "/v1/orgs/{org}/app",
    "/v1/orgs/{org}/materialized-views/{name}/purge",
];
const METHODS: [&str; 5] = ["GET", "PUT", "POST", "PATCH", "DELETE"];

/// SO-V6: walks `ROUTE_CLASSES`, so a route added later is refused for another org or listed
/// here. The kernel is bare so that the source routes reach the tenancy check.
#[tokio::test]
async fn single_org_every_org_route_is_the_bound_orgs_or_passes_through() {
    let (_, view) = view_of(bound_to("acme"));
    let authn = enforcing_with(
        roster().ready_client().await,
        "",
        Arc::new(Authority::default()),
    )
    .await
    .with_authority(Arc::new(Authority::default()), Some(Arc::new(BareKernel)))
    .with_instance(view);
    let (router, hits) = app_with(Arc::new(authn), &[]);
    let admin = bearer(ADMIN);
    let org_routes = ROUTE_CLASSES
        .iter()
        .filter(|(path, _)| path.contains("{org}"));

    for (path, _) in org_routes {
        for method in METHODS {
            let passes =
                ANY_ORG.contains(path) || (*path == "/v1/orgs/{org}" && method == "DELETE");
            let before = hits.load(std::sync::atomic::Ordering::SeqCst);
            let status = send(&router, method, &uri_of(path, "beta"), &admin).await.0;
            let reached = hits.load(std::sync::atomic::Ordering::SeqCst) > before;
            if passes {
                assert_ne!(status, 404, "{method} {path}");
            } else {
                assert_eq!((status, reached), (404, false), "{method} {path}");
            }
        }
    }
}

#[tokio::test]
async fn single_org_over_limit_answers_no_data_route_for_any_org() {
    let over_limit = GetInstanceConfigResponse {
        over_limit: true,
        ..bound_to("acme")
    };
    let (_, view) = view_of(over_limit);
    let (router, _) = served(roster(), view).await;
    let member = bearer(&issuer_token("mia"));

    for org in ["acme", "beta"] {
        let uri = format!("/v1/orgs/{org}/tables");
        let (status, _, body) = send(&router, "GET", &uri, &member).await;
        assert_eq!(status, 503, "{body}");
        assert!(body.contains("\"code\":\"instance_over_limit\""), "{body}");
        assert!(body.contains("Drop or destroy all but one"), "{body}");
        assert!(body.contains("\"retryable\":\"no\""), "{body}");
    }
    // Dropping is how the operator leaves over-limit, so it still reaches the controller.
    let (status, _, body) = send(&router, "DELETE", "/v1/orgs/beta", &bearer(ADMIN)).await;
    assert_eq!(status, 200, "{body}");
}
