// SPDX-License-Identifier: Apache-2.0
//! Access-token routes (P17.4 D6, PD3): a person creates, lists and revokes their tokens through
//! the Table API, which asks the controller. The secret shows once, in the create reply. The route
//! layer admits a sign-in and nothing else; whose token a request names is checked here.

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Extension, Path, RawQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, post};
use chrono::{DateTime, SecondsFormat};
use serde_json::{Value, json};
use stair_control::pb::control::{
    AccessTokenInfo, CreateAccessTokenRequest, ListAccessTokensRequest, RevokeAccessTokenRequest,
};
use stair_table::{Principal, TableError};
use tonic::{Code, Status};

use crate::Controller;
use crate::auth::class::{ACCESS_TOKEN_PATH, ACCESS_TOKENS_PATH};
use crate::auth::{classed, parse_token_id};
use crate::org_config::{self, ProjectRoles};
use crate::rest::path_segment;
use crate::tokens::{controller_unavailable, failure, json_response};

/// A create body is a short name, a number of days and a project id.
const CREATE_BODY_BYTES: usize = 1024;

pub(crate) fn routes(control: Controller) -> Router {
    let router = classed(Router::new(), ACCESS_TOKENS_PATH, post(create).get(list));
    classed(router, ACCESS_TOKEN_PATH, delete(revoke)).with_state(control)
}

async fn create(
    State(mut control): State<Controller>,
    Extension(caller): Extension<Principal>,
    Extension(ProjectRoles(roles)): Extension<ProjectRoles>,
    body: Bytes,
) -> Response {
    let Some(wanted) = create_request(&body, caller.principal.clone()) else {
        return invalid_request(
            "The body must be {\"name\": \"<token name>\"}, with expires_in_days and project as options.",
        );
    };
    if let Some(project) = &wanted.project {
        // A token never holds superadmin reach (D1), so neither does this member check.
        let person = Principal {
            superadmin: false,
            ..caller
        };
        let role = match path_segment(project.clone()) {
            Ok(project) => roles.role(&project, &person).await,
            Err(error) => Err(error),
        };
        match role {
            Ok(Some(_)) => {}
            Ok(None) | Err(TableError::NotFound) => {
                return not_found("The project was not found.");
            }
            Err(error) => return org_config::refusal(error),
        }
    }
    match control.create_access_token(wanted).await {
        Ok(reply) => {
            let reply = reply.into_inner();
            let Some(mut row) = reply.info.and_then(token_row) else {
                return internal(None);
            };
            row["token"] = json!(reply.token);
            json_response(StatusCode::CREATED, row)
        }
        Err(status) => controller_refused(&status),
    }
}

/// The caller's tokens. A superadmin may name another person with `person=<user id>`.
async fn list(
    State(mut control): State<Controller>,
    Extension(caller): Extension<Principal>,
    RawQuery(query): RawQuery,
) -> Response {
    let mut pairs = form_urlencoded::parse(query.as_deref().unwrap_or_default().as_bytes());
    let person = match (pairs.next(), pairs.next()) {
        (None, _) => Some(caller.principal.clone()),
        (Some((key, id)), None) if key == "person" => {
            Principal::user(&id, false).map(|named| named.principal)
        }
        _ => None,
    };
    let Some(person) = person else {
        return invalid_request("The only query key is person, once, with a user id.");
    };
    if !caller.superadmin && person != caller.principal {
        return org_config::refusal(TableError::Unauthorized);
    }
    match control
        .list_access_tokens(ListAccessTokensRequest { person })
        .await
    {
        Ok(reply) => {
            let rows = reply.into_inner().tokens.into_iter().map(token_row);
            match rows.collect::<Option<Vec<Value>>>() {
                Some(tokens) => json_response(StatusCode::OK, json!({"tokens": tokens})),
                None => internal(None),
            }
        }
        Err(status) => controller_refused(&status),
    }
}

async fn revoke(
    State(mut control): State<Controller>,
    Extension(caller): Extension<Principal>,
    Path(id): Path<String>,
) -> Response {
    if parse_token_id(&id).is_none() {
        return no_such_token();
    }
    // No `person` revokes anyone's token, so only a superadmin sends none.
    let person = (!caller.superadmin).then(|| caller.principal.clone());
    let wanted = RevokeAccessTokenRequest {
        id,
        person,
        by: caller.principal,
    };
    match control.revoke_access_token(wanted).await {
        Ok(reply) if reply.get_ref().revoked => {
            (StatusCode::NO_CONTENT, [("Cache-Control", "no-store")]).into_response()
        }
        Ok(_) => no_such_token(),
        Err(status) => controller_refused(&status),
    }
}

/// `{"name": text, "expires_in_days"?: whole number, "project"?: text}` and no other key. The
/// controller owns the ranges (D5, D6).
fn create_request(body: &[u8], person: String) -> Option<CreateAccessTokenRequest> {
    if body.len() > CREATE_BODY_BYTES {
        return None;
    }
    let Value::Object(mut fields) = serde_json::from_slice(body).ok()? else {
        return None;
    };
    let Some(Value::String(name)) = fields.remove("name") else {
        return None;
    };
    let expires_in_days = match fields.remove("expires_in_days") {
        None => None,
        Some(days) => Some(u32::try_from(days.as_u64()?).ok()?),
    };
    let project = match fields.remove("project") {
        None => None,
        Some(Value::String(project)) => Some(project),
        Some(_) => return None,
    };
    fields.is_empty().then_some(CreateAccessTokenRequest {
        person,
        name,
        expires_in_days,
        project,
    })
}

/// One token as the replies show it, with times in RFC 3339 UTC and whole seconds. `None` when a
/// time is out of range.
fn token_row(info: AccessTokenInfo) -> Option<Value> {
    let time = |seconds| {
        DateTime::from_timestamp(seconds, 0).map(|at| at.to_rfc3339_opts(SecondsFormat::Secs, true))
    };
    Some(json!({
        "id": info.id,
        "name": info.name,
        "project": info.project,
        "created_at": time(info.created_at)?,
        "expires_at": time(info.expires_at)?,
    }))
}

fn invalid_request(message: &str) -> Response {
    failure(StatusCode::BAD_REQUEST, "invalid_request", message)
}

fn not_found(message: &str) -> Response {
    failure(StatusCode::NOT_FOUND, "not_found", message)
}

fn no_such_token() -> Response {
    not_found("The access token was not found.")
}

/// A controller refusal in the error envelope. The controller's message reaches neither the
/// client nor the log.
fn controller_refused(status: &Status) -> Response {
    match status.code() {
        Code::InvalidArgument => invalid_request("The controller refused the request."),
        Code::ResourceExhausted => failure(
            StatusCode::CONFLICT,
            "token_limit",
            "This account already has as many access tokens as it may.",
        ),
        Code::NotFound => no_such_token(),
        // `Unimplemented` and `FailedPrecondition`: a controller that cannot serve tokens yet.
        Code::Unavailable
        | Code::DeadlineExceeded
        | Code::Unimplemented
        | Code::FailedPrecondition => controller_unavailable(),
        code => internal(Some(code)),
    }
}

/// `code` is `None` when the controller answered, but with a reply that cannot be read.
fn internal(code: Option<Code>) -> Response {
    tracing::error!(?code, "the controller failed an access-token call");
    failure(
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal",
        "Internal error.",
    )
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use axum::body::{Body, to_bytes};
    use axum::extract::Request;
    use axum::http::{HeaderMap, HeaderValue};
    use axum::middleware::from_fn_with_state;
    use stair_control::pb::control::stair_control_client::StairControlClient;
    use stair_control::pb::org::{
        ApplyOrgDocumentRequest, ApplyOrgDocumentResponse, CreateOrgRequest, CreateOrgResponse,
        DestroyOrgRequest, DestroyOrgResponse, DropOrgRequest, DropOrgResponse,
        GetOrgDocumentRequest, GetOrgDocumentResponse, GetOrgStateRequest, GetOrgStateResponse,
        GiveBackRequest, GiveBackResponse, ListOrgsRequest, ListOrgsResponse, OrgSummary,
        PlanOrgDocumentRequest, PlanOrgDocumentResponse, PurgeOutputRequest, PurgeOutputResponse,
        PurgeTableRequest, PurgeTableResponse, RetireTableRequest, RetireTableResponse,
        SetOrgAppRequest, SetOrgAppResponse,
    };
    use stair_table::{OrgAuthority, OrgId, OrgRole, Refusal};
    use tonic::Request as GrpcRequest;
    use tower::ServiceExt;

    use super::*;
    use crate::ControlAuth;
    use crate::auth::authenticate;
    use crate::auth::class::testkit::{bearer, refusal};
    use crate::auth::fixture::{enforcing_with, issuer_token};
    use crate::org_config::{OrgApi, OrgConfigState};
    use crate::tokens::fake::FakeControl;

    const SERVICE_SECRET: &str = "ops-secret";
    const ACCESS_ID: &str = "00000000-0000-4000-8000-00000000abcd";

    /// Membership by `(principal, org)`. A superadmin is an admin everywhere, as in the open
    /// authority, so a test sees whether a route asked with superadmin off. `down` cannot be read.
    struct Members {
        rows: Vec<(&'static str, &'static str)>,
        asked: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl OrgAuthority for Members {
        async fn role(&self, org: &OrgId, caller: &Principal) -> Result<Option<OrgRole>, Refusal> {
            self.asked.lock().unwrap().push(org.as_str().to_owned());
            if org.as_str() == "down" {
                return Err(refusal(TableError::Unavailable {
                    retry_after: Duration::from_secs(1),
                }));
            }
            if caller.superadmin {
                return Ok(Some(OrgRole::Admin));
            }
            self.rows
                .contains(&(caller.principal.as_str(), org.as_str()))
                .then_some(Some(OrgRole::Member))
                .ok_or_else(|| refusal(TableError::NotFound))
        }

        async fn org_writer(&self, _: &OrgId, _: &Principal) -> Result<bool, Refusal> {
            unimplemented!()
        }

        async fn whoami(&self, _: &OrgId, _: &Principal) -> Result<Value, Refusal> {
            unimplemented!()
        }
    }

    /// An org client that ignores `creator`, as an older controller does.
    #[derive(Default)]
    struct OldOrgs {
        creators_asked: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl OrgApi for OldOrgs {
        async fn list_orgs(
            &self,
            r: GrpcRequest<ListOrgsRequest>,
        ) -> Result<ListOrgsResponse, Status> {
            self.creators_asked
                .lock()
                .unwrap()
                .push(r.into_inner().creator);
            let orgs = [
                ("shop", "user:ana"),
                ("blog", "user:ana"),
                ("other", "user:bo"),
                ("etl", "service:ops"),
            ]
            .map(|(id, creator)| OrgSummary {
                org_id: id.to_owned(),
                name: id.to_owned(),
                creator: creator.to_owned(),
                ..Default::default()
            })
            .to_vec();
            Ok(ListOrgsResponse { orgs, total: 4 })
        }

        async fn get(
            &self,
            _: GrpcRequest<GetOrgDocumentRequest>,
        ) -> Result<GetOrgDocumentResponse, Status> {
            unimplemented!()
        }
        async fn apply(
            &self,
            _: GrpcRequest<ApplyOrgDocumentRequest>,
        ) -> Result<ApplyOrgDocumentResponse, Status> {
            unimplemented!()
        }
        async fn drop_org(
            &self,
            _: GrpcRequest<DropOrgRequest>,
        ) -> Result<DropOrgResponse, Status> {
            unimplemented!()
        }
        async fn retire_table(
            &self,
            _: GrpcRequest<RetireTableRequest>,
        ) -> Result<RetireTableResponse, Status> {
            unimplemented!()
        }
        async fn purge_table(
            &self,
            _: GrpcRequest<PurgeTableRequest>,
        ) -> Result<PurgeTableResponse, Status> {
            unimplemented!()
        }
        async fn destroy_org(
            &self,
            _: GrpcRequest<DestroyOrgRequest>,
        ) -> Result<DestroyOrgResponse, Status> {
            unimplemented!()
        }
        async fn plan(
            &self,
            _: GrpcRequest<PlanOrgDocumentRequest>,
        ) -> Result<PlanOrgDocumentResponse, Status> {
            unimplemented!()
        }
        async fn state(
            &self,
            _: GrpcRequest<GetOrgStateRequest>,
        ) -> Result<GetOrgStateResponse, Status> {
            unimplemented!()
        }
        async fn create_org(
            &self,
            _: GrpcRequest<CreateOrgRequest>,
        ) -> Result<CreateOrgResponse, Status> {
            unimplemented!()
        }
        async fn set_app(
            &self,
            _: GrpcRequest<SetOrgAppRequest>,
        ) -> Result<SetOrgAppResponse, Status> {
            unimplemented!()
        }
        async fn purge_output(
            &self,
            _: GrpcRequest<PurgeOutputRequest>,
        ) -> Result<PurgeOutputResponse, Status> {
            unimplemented!()
        }
        async fn give_back(
            &self,
            _: GrpcRequest<GiveBackRequest>,
        ) -> Result<GiveBackResponse, Status> {
            unimplemented!()
        }
    }

    /// The token routes and the org list behind the route layer, under `enforce`.
    struct Harness {
        router: Router,
        control: FakeControl,
        members: Arc<Members>,
        orgs: Arc<OldOrgs>,
    }

    struct Reply {
        status: u16,
        headers: HeaderMap,
        text: String,
    }

    impl Reply {
        fn json(&self) -> Value {
            serde_json::from_str(&self.text).expect("json")
        }
    }

    async fn harness(superadmins: &str, members: &[(&'static str, &'static str)]) -> Harness {
        let control = FakeControl::default().with_service("ops", None, SERVICE_SECRET, None);
        let client = control.ready_client().await;
        let members = Arc::new(Members {
            rows: members.to_vec(),
            asked: Mutex::default(),
        });
        let authority = Arc::clone(&members) as Arc<dyn OrgAuthority>;
        let authn = Arc::new(enforcing_with(client.clone(), superadmins, authority).await);
        let controller =
            StairControlClient::with_interceptor(control.channel().await, ControlAuth(client));
        let orgs = Arc::new(OldOrgs::default());
        let org_routes = org_config::routes(OrgConfigState {
            api: Arc::clone(&orgs) as Arc<dyn OrgApi>,
            token: None,
            max_body_bytes: 1024,
            apply_timeout: Duration::from_secs(5),
            require_organization: false,
            keys: None,
        });
        let router = routes(controller)
            .merge(org_routes)
            .route_layer(from_fn_with_state(authn, authenticate));
        Harness {
            router,
            control,
            members,
            orgs,
        }
    }

    /// `ana` and `bo` are people; `root` is a listed superadmin who is a member of nothing.
    async fn people() -> Harness {
        harness("user:root", &[("user:ana", "shop")]).await
    }

    impl Harness {
        /// Sends with `token` as the bearer. Every reply is checked for `no-store`.
        async fn send(&self, method: &str, uri: &str, token: &str, body: &str) -> Reply {
            let request = bearer(token)
                .into_iter()
                .fold(
                    Request::builder().method(method).uri(uri),
                    |builder, (name, value)| builder.header(name, value),
                )
                .body(Body::from(body.to_owned()))
                .expect("request");
            let response = self
                .router
                .clone()
                .oneshot(request)
                .await
                .expect("response");
            let status = response.status().as_u16();
            let headers = response.headers().clone();
            assert_eq!(headers["cache-control"], "no-store", "{method} {uri}");
            let bytes = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            Reply {
                status,
                headers,
                text: String::from_utf8(bytes.to_vec()).expect("utf8"),
            }
        }

        async fn as_person(&self, sub: &str, method: &str, uri: &str, body: &str) -> Reply {
            self.send(method, uri, &issuer_token(sub), body).await
        }

        async fn create(&self, sub: &str, body: &str) -> Reply {
            self.as_person(sub, "POST", ACCESS_TOKENS_PATH, body).await
        }

        /// The orgs `?creator=me` lists for `token`.
        async fn own_projects(&self, token: &str) -> Vec<String> {
            let reply = self.send("GET", "/v1/orgs?creator=me", token, "").await;
            assert_eq!(reply.status, 200, "{}", reply.text);
            let body = reply.json();
            assert_eq!(body["unavailable"], json!([]), "{body}");
            assert!(body.get("total").is_none(), "{body}");
            body["orgs"]
                .as_array()
                .expect("orgs")
                .iter()
                .map(|org| org["org_id"].as_str().expect("org id").to_owned())
                .collect()
        }
    }

    fn keys(value: &Value) -> Vec<&str> {
        let mut keys: Vec<&str> = value
            .as_object()
            .expect("object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        keys
    }

    fn seconds_of(time: &Value) -> i64 {
        let text = time.as_str().expect("time");
        assert_eq!(text.len(), "2026-01-01T00:00:00Z".len(), "{text}");
        assert!(text.ends_with('Z'), "{text}");
        DateTime::parse_from_rfc3339(text)
            .expect("RFC 3339")
            .timestamp()
    }

    // V23
    #[tokio::test]
    async fn access_token_routes_answer_the_program_shapes() {
        let h = people().await;
        let row_keys = ["created_at", "expires_at", "id", "name", "project"];

        let reply = h
            .create("ana", r#"{"name":"agent","expires_in_days":90}"#)
            .await;
        assert_eq!(reply.status, 201, "{}", reply.text);
        let open = reply.json();
        assert_eq!(
            keys(&open),
            ["created_at", "expires_at", "id", "name", "project", "token"]
        );
        assert_eq!(open["project"], Value::Null);
        assert_eq!(open["name"], "agent");
        assert!(
            open["token"]
                .as_str()
                .is_some_and(|token| token.starts_with("stair-access."))
        );
        assert_eq!(
            seconds_of(&open["expires_at"]) - seconds_of(&open["created_at"]),
            90 * 86_400
        );

        let reply = h.create("ana", r#"{"name":"ci","project":"shop"}"#).await;
        assert_eq!(reply.status, 201, "{}", reply.text);
        assert_eq!(reply.json()["project"], "shop");

        h.control
            .add_access_token(ACCESS_ID, "user:bo", "s", None, 4_000_000_000);
        let reply = h.as_person("bo", "GET", ACCESS_TOKENS_PATH, "").await;
        assert_eq!(reply.status, 200, "{}", reply.text);
        assert_eq!(
            reply.json(),
            json!({"tokens": [{
                "id": ACCESS_ID,
                "name": "seeded",
                "project": null,
                "created_at": "1970-01-01T00:00:00Z",
                "expires_at": "2096-10-02T07:06:40Z",
            }]})
        );

        let listed = h
            .as_person("ana", "GET", ACCESS_TOKENS_PATH, "")
            .await
            .json();
        assert_eq!(keys(&listed), ["tokens"]);
        let tokens = listed["tokens"].as_array().expect("tokens");
        assert_eq!(tokens.len(), 2);
        assert!(tokens.iter().all(|token| keys(token) == row_keys));

        let uri = format!("/v1/access-tokens/{}", open["id"].as_str().expect("id"));
        let reply = h.as_person("ana", "DELETE", &uri, "").await;
        assert_eq!((reply.status, reply.text.as_str()), (204, ""));
    }

    // V24
    #[tokio::test]
    async fn access_token_routes_keep_to_the_callers_projects_and_tokens() {
        let h = people().await;

        for (who, body) in [
            ("ana", r#"{"name":"a","project":"theirs"}"#),
            ("root", r#"{"name":"a","project":"shop"}"#),
            ("ana", r#"{"name":"a","project":""}"#),
            ("ana", r#"{"name":"a","project":"a/b"}"#),
        ] {
            let reply = h.create(who, body).await;
            assert_eq!(reply.status, 404, "{who} {body}: {}", reply.text);
        }
        let reply = h.create("ana", r#"{"name":"a","project":"down"}"#).await;
        assert_eq!(reply.status, 503, "{}", reply.text);
        assert_eq!(
            h.control.access_calls(),
            0,
            "nothing reached the controller"
        );

        for number in 0..20 {
            let reply = h.create("bo", r#"{"name":"a"}"#).await;
            assert_eq!(reply.status, 201, "{number}: {}", reply.text);
        }
        let reply = h.create("bo", r#"{"name":"a"}"#).await;
        assert_eq!(reply.status, 409, "{}", reply.text);
        assert_eq!(reply.json()["code"], "token_limit");

        let of_bo = "/v1/access-tokens?person=bo";
        let reply = h.as_person("ana", "GET", of_bo, "").await;
        assert_eq!(reply.status, 403, "{}", reply.text);
        for who in ["root", "bo"] {
            let reply = h.as_person(who, "GET", of_bo, "").await;
            assert_eq!(reply.status, 200, "{who}: {}", reply.text);
            assert_eq!(reply.json()["tokens"].as_array().map(Vec::len), Some(20));
        }

        let listed = h.as_person("bo", "GET", ACCESS_TOKENS_PATH, "").await;
        let id = listed.json()["tokens"][0]["id"]
            .as_str()
            .expect("id")
            .to_owned();
        let uri = format!("/v1/access-tokens/{id}");
        for (who, want) in [("ana", 404), ("root", 204), ("root", 404)] {
            let reply = h.as_person(who, "DELETE", &uri, "").await;
            assert_eq!(reply.status, want, "{who}: {}", reply.text);
        }

        let calls = h.control.access_calls();
        for id in [
            "7",
            "00000000-0000-4000-8000-00000000ABCD",
            "%7B00000000-0000-4000-8000-00000000abcd%7D",
            "0000000000004000800000000000abcd",
        ] {
            let uri = format!("/v1/access-tokens/{id}");
            let reply = h.as_person("root", "DELETE", &uri, "").await;
            assert_eq!(reply.status, 404, "{id}: {}", reply.text);
        }
        assert_eq!(h.control.access_calls(), calls);
    }

    // V25
    #[tokio::test]
    async fn access_token_routes_map_controller_codes_and_refuse_bad_requests() {
        let h = people().await;
        let uri = format!("/v1/access-tokens/{ACCESS_ID}");
        for (code, status, name) in [
            (Code::InvalidArgument, 400, "invalid_request"),
            (Code::ResourceExhausted, 409, "token_limit"),
            (Code::NotFound, 404, "not_found"),
            (Code::Unavailable, 503, "unavailable"),
            (Code::DeadlineExceeded, 503, "unavailable"),
            (Code::Unimplemented, 503, "unavailable"),
            (Code::FailedPrecondition, 503, "unavailable"),
            (Code::Internal, 500, "internal"),
            (Code::PermissionDenied, 500, "internal"),
        ] {
            h.control.fail_access_calls(Some(code));
            for (method, uri, body) in [
                ("POST", ACCESS_TOKENS_PATH, r#"{"name":"a"}"#),
                ("GET", ACCESS_TOKENS_PATH, ""),
                ("DELETE", uri.as_str(), ""),
            ] {
                let reply = h.as_person("ana", method, uri, body).await;
                assert_eq!(reply.status, status, "{code:?} {method}: {}", reply.text);
                assert_eq!(reply.json()["code"], name, "{code:?} {method}");
                assert!(!reply.text.contains("fake detail"), "{}", reply.text);
                assert_eq!(
                    reply.headers.get("retry-after").map(HeaderValue::as_bytes),
                    (status == 503).then_some(&b"1"[..]),
                    "{code:?} {method}"
                );
            }
        }
        h.control.fail_access_calls(None);

        let calls = h.control.access_calls();
        let oversized = format!(r#"{{"name":"{}"}}"#, "x".repeat(CREATE_BODY_BYTES));
        for body in [
            "",
            "[]",
            "{}",
            r#"{"name":7}"#,
            r#"{"name":"a","role":"admin"}"#,
            r#"{"name":"a","person":"user:bo"}"#,
            r#"{"name":"a","expires_in_days":"7"}"#,
            r#"{"name":"a","expires_in_days":-1}"#,
            r#"{"name":"a","expires_in_days":1.5}"#,
            r#"{"name":"a","expires_in_days":4294967296}"#,
            r#"{"name":"a","project":7}"#,
            r#"{"name":"a","project":null}"#,
            oversized.as_str(),
        ] {
            let reply = h.create("ana", body).await;
            assert_eq!(reply.status, 400, "{body}: {}", reply.text);
            assert_eq!(reply.json()["code"], "invalid_request", "{body}");
        }
        for query in ["person=ana&person=ana", "x=1", "person=", "person=ana&x=1"] {
            let uri = format!("{ACCESS_TOKENS_PATH}?{query}");
            let reply = h.as_person("ana", "GET", &uri, "").await;
            assert_eq!(reply.status, 400, "{query}: {}", reply.text);
        }
        assert_eq!(h.control.access_calls(), calls);
    }

    // V26
    #[tokio::test]
    async fn the_creator_list_holds_the_projects_the_caller_created_and_belongs_to() {
        let all = [
            ("user:ana", "shop"),
            ("user:ana", "blog"),
            ("user:ana", "other"),
        ];
        let h = harness("service:ops", &all).await;
        assert_eq!(h.own_projects(&issuer_token("ana")).await, ["shop", "blog"]);
        assert_eq!(*h.orgs.creators_asked.lock().unwrap(), ["user:ana"]);

        let secret = "a".repeat(64);
        h.control
            .add_access_token(ACCESS_ID, "user:ana", &secret, Some("shop"), 4_000_000_000);
        h.members.asked.lock().unwrap().clear();
        let token = format!("stair-access.{ACCESS_ID}.{secret}");
        assert_eq!(h.own_projects(&token).await, ["shop"]);
        assert_eq!(*h.members.asked.lock().unwrap(), ["shop"]);

        let service = format!("stair-svc-global.ops.{SERVICE_SECRET}");
        assert_eq!(h.own_projects(&service).await, ["etl"]);

        let left_blog = [("user:ana", "shop"), ("user:ana", "other")];
        let h = harness("user:ana", &left_blog).await;
        assert_eq!(h.own_projects(&issuer_token("ana")).await, ["shop"]);
    }
}
