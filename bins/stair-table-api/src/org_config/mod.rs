// SPDX-License-Identifier: Apache-2.0
//! Org config over REST (P12.34): the org verbs forwarded to the controller's org API.
//! The data router is untouched; `serve` merges these routes under `off` only when an admin
//! token is configured (OC-L2), and under `enforce` whenever the org service is (PD11).

mod declare;
mod reply;
mod source;
mod status;
mod token;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, Method, StatusCode, header::AUTHORIZATION, header::CONTENT_TYPE};
use axum::response::Response;
use axum::routing::any;
use futures::{StreamExt, stream};
use serde_json::{Map, Value, json};
use stair_control::pb::org::stair_org_client::StairOrgClient;
use stair_control::pb::org::{
    ApplyOrgDocumentRequest, ApplyOrgDocumentResponse, CreateOrgRequest, CreateOrgResponse,
    DestroyOrgRequest, DestroyOrgResponse, DropOrgRequest, DropOrgResponse, GetOrgDocumentRequest,
    GetOrgDocumentResponse, GetOrgStateRequest, GetOrgStateResponse, GiveBackRequest,
    GiveBackResponse, GiveBackScope, ListOrgsRequest, ListOrgsResponse, OrgSummary,
    PipelineOutcome, PlanOrgDocumentRequest, PlanOrgDocumentResponse, PurgeOutputRequest,
    PurgeOutputResponse, PurgeTableRequest, PurgeTableResponse, RetireTableRequest,
    RetireTableResponse, SetOrgAppRequest, SetOrgAppResponse,
};
use stair_table::{KeyAuthority, OrgId, OrgRole, Principal, Refusal, TableError};
use tokio::time::{Instant, sleep, timeout_at};
use tonic::{Code, Extensions, Request as GrpcRequest, Status};
use uuid::Uuid;

use crate::OrgClient;
use crate::auth::classed;
use crate::rest::body::too_large;
use crate::rest::error::{ErrorContext, ErrorResponse, error_json, to_response};
use crate::rest::path_segment;
use crate::rest::reply::JSON_CONTENT_TYPE;
pub(crate) use reply::{Done, failure, success};
pub use source::{MAX_SOURCE_DESTINATIONS, SourceState, UNCLAIMED, source_routes};
use status::{invalid_config, method_not_allowed, precondition_required, unauthorized};
pub(crate) use status::{not_found, status_response};
pub use token::{AdminToken, TokenTooShort};

const BY_HEADER: &str = "stair-by";
const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";
/// The pause between two sends of one deploy (P13.11 E5).
const RESEND_PAUSE: Duration = Duration::from_secs(1);
/// A create body is a name and an organization id (D8).
const CREATE_BODY_BYTES: usize = 1024;
/// Role reads in flight at once for one project list (PD18).
const ROLE_READS_AT_ONCE: usize = 8;

/// A caller's role in one org, as the per-organization list asks it (PD18). A caller who is
/// neither a member nor a superadmin is `Err(NotFound)` or `Ok(None)`.
#[async_trait]
pub trait MemberRoles: Send + Sync {
    async fn role(&self, org: &str, caller: &Principal) -> Result<Option<OrgRole>, TableError>;

    /// The row's extra fields, or `None` to leave the org out (PD27). Default: an empty map when
    /// `role` answers a role. Replaces `delegated_agent`.
    async fn listed(
        &self,
        org: &str,
        caller: &Principal,
    ) -> Result<Option<Map<String, Value>>, TableError> {
        Ok(self.role(org, caller).await?.map(|_| Map::new()))
    }
}

/// The route layer leaves one in the extensions of a `Verified` request under `enforce`.
#[derive(Clone)]
pub struct ProjectRoles(pub Arc<dyn MemberRoles>);

/// The deadline of one org call, kept on the request so a resend knows how long to go on.
#[derive(Clone, Copy)]
struct CallLimit(Duration);

/// Whether a deploy's failure is its result: the leader marked it, or refused it on purpose.
/// Any other says nothing about the deploy, so it is sent again (P13.11 E5).
fn is_settled(status: &Status) -> bool {
    status.metadata().contains_key("stair-deploy")
        || matches!(
            status.code(),
            Code::InvalidArgument
                | Code::NotFound
                | Code::AlreadyExists
                | Code::FailedPrecondition
                | Code::Aborted
                | Code::PermissionDenied
                | Code::Unauthenticated
                | Code::ResourceExhausted
                | Code::OutOfRange
        )
}

/// Sends a deploy or a creation until its answer is settled, for at most
/// [`stair_org::deploy_wait`] of its [`CallLimit`]; then answers the last failure. The message
/// must carry its deploy id, so the controller runs it once.
async fn until_settled<M, T, F>(
    request: GrpcRequest<M>,
    mut send: impl FnMut(GrpcRequest<M>) -> F,
) -> Result<T, Status>
where
    M: Clone,
    F: Future<Output = Result<T, Status>>,
{
    let (metadata, extensions, message) = request.into_parts();
    let limit = extensions
        .get::<CallLimit>()
        .map_or(Duration::ZERO, |limit| limit.0);
    let give_up = Instant::now() + stair_org::deploy_wait(limit);
    let mut last_failure = Status::deadline_exceeded("the deploy got no answer");
    loop {
        let attempt =
            GrpcRequest::from_parts(metadata.clone(), Extensions::default(), message.clone());
        match timeout_at(give_up, send(attempt)).await {
            Ok(Err(status)) if !is_settled(&status) => last_failure = status,
            Ok(answer) => return answer,
            Err(_) => return Err(last_failure),
        }
        sleep(RESEND_PAUSE).await;
        if Instant::now() >= give_up {
            return Err(last_failure);
        }
    }
}

/// Gives a deploy without an id one, once, so that all its sends share it.
fn ensure_deploy_id(deploy_id: &mut String) {
    if deploy_id.is_empty() {
        *deploy_id = Uuid::new_v4().to_string();
    }
}

/// The org apply wire. The one production impl is [`OrgClient`], which carries the bootstrap
/// token. It sends `apply` and `create_org` again until they are settled, and every other call
/// once.
#[async_trait]
pub trait OrgApi: Send + Sync + 'static {
    async fn get(
        &self,
        r: GrpcRequest<GetOrgDocumentRequest>,
    ) -> Result<GetOrgDocumentResponse, Status>;
    async fn apply(
        &self,
        r: GrpcRequest<ApplyOrgDocumentRequest>,
    ) -> Result<ApplyOrgDocumentResponse, Status>;
    async fn drop_org(&self, r: GrpcRequest<DropOrgRequest>) -> Result<DropOrgResponse, Status>;
    async fn retire_table(
        &self,
        r: GrpcRequest<RetireTableRequest>,
    ) -> Result<RetireTableResponse, Status>;
    async fn purge_table(
        &self,
        r: GrpcRequest<PurgeTableRequest>,
    ) -> Result<PurgeTableResponse, Status>;
    async fn destroy_org(
        &self,
        r: GrpcRequest<DestroyOrgRequest>,
    ) -> Result<DestroyOrgResponse, Status>;
    async fn plan(
        &self,
        r: GrpcRequest<PlanOrgDocumentRequest>,
    ) -> Result<PlanOrgDocumentResponse, Status>;
    async fn state(
        &self,
        r: GrpcRequest<GetOrgStateRequest>,
    ) -> Result<GetOrgStateResponse, Status>;
    async fn list_orgs(&self, r: GrpcRequest<ListOrgsRequest>) -> Result<ListOrgsResponse, Status>;
    async fn create_org(
        &self,
        r: GrpcRequest<CreateOrgRequest>,
    ) -> Result<CreateOrgResponse, Status>;
    async fn set_app(&self, r: GrpcRequest<SetOrgAppRequest>) -> Result<SetOrgAppResponse, Status>;
    async fn purge_output(
        &self,
        r: GrpcRequest<PurgeOutputRequest>,
    ) -> Result<PurgeOutputResponse, Status>;
    async fn give_back(&self, r: GrpcRequest<GiveBackRequest>) -> Result<GiveBackResponse, Status>;
}

#[async_trait]
impl OrgApi for OrgClient {
    async fn get(
        &self,
        r: GrpcRequest<GetOrgDocumentRequest>,
    ) -> Result<GetOrgDocumentResponse, Status> {
        Ok(self.clone().get_org_document(r).await?.into_inner())
    }

    async fn apply(
        &self,
        mut r: GrpcRequest<ApplyOrgDocumentRequest>,
    ) -> Result<ApplyOrgDocumentResponse, Status> {
        ensure_deploy_id(&mut r.get_mut().deploy_id);
        until_settled(r, |attempt| {
            let mut client = self.clone();
            async move { Ok(client.apply_org_document(attempt).await?.into_inner()) }
        })
        .await
    }

    async fn drop_org(&self, r: GrpcRequest<DropOrgRequest>) -> Result<DropOrgResponse, Status> {
        Ok(StairOrgClient::drop_org(&mut self.clone(), r)
            .await?
            .into_inner())
    }

    async fn retire_table(
        &self,
        r: GrpcRequest<RetireTableRequest>,
    ) -> Result<RetireTableResponse, Status> {
        Ok(StairOrgClient::retire_table(&mut self.clone(), r)
            .await?
            .into_inner())
    }

    async fn purge_table(
        &self,
        r: GrpcRequest<PurgeTableRequest>,
    ) -> Result<PurgeTableResponse, Status> {
        Ok(StairOrgClient::purge_table(&mut self.clone(), r)
            .await?
            .into_inner())
    }

    async fn destroy_org(
        &self,
        r: GrpcRequest<DestroyOrgRequest>,
    ) -> Result<DestroyOrgResponse, Status> {
        Ok(StairOrgClient::destroy_org(&mut self.clone(), r)
            .await?
            .into_inner())
    }

    async fn plan(
        &self,
        r: GrpcRequest<PlanOrgDocumentRequest>,
    ) -> Result<PlanOrgDocumentResponse, Status> {
        Ok(self.clone().plan_org_document(r).await?.into_inner())
    }

    async fn state(
        &self,
        r: GrpcRequest<GetOrgStateRequest>,
    ) -> Result<GetOrgStateResponse, Status> {
        Ok(self.clone().get_org_state(r).await?.into_inner())
    }

    async fn list_orgs(&self, r: GrpcRequest<ListOrgsRequest>) -> Result<ListOrgsResponse, Status> {
        Ok(StairOrgClient::list_orgs(&mut self.clone(), r)
            .await?
            .into_inner())
    }

    async fn create_org(
        &self,
        mut r: GrpcRequest<CreateOrgRequest>,
    ) -> Result<CreateOrgResponse, Status> {
        ensure_deploy_id(&mut r.get_mut().deploy_id);
        until_settled(r, |attempt| {
            let mut client = self.clone();
            async move {
                Ok(StairOrgClient::create_org(&mut client, attempt)
                    .await?
                    .into_inner())
            }
        })
        .await
    }

    async fn set_app(&self, r: GrpcRequest<SetOrgAppRequest>) -> Result<SetOrgAppResponse, Status> {
        Ok(StairOrgClient::set_org_app(&mut self.clone(), r)
            .await?
            .into_inner())
    }

    async fn purge_output(
        &self,
        r: GrpcRequest<PurgeOutputRequest>,
    ) -> Result<PurgeOutputResponse, Status> {
        Ok(StairOrgClient::purge_output(&mut self.clone(), r)
            .await?
            .into_inner())
    }

    async fn give_back(&self, r: GrpcRequest<GiveBackRequest>) -> Result<GiveBackResponse, Status> {
        Ok(StairOrgClient::give_back(&mut self.clone(), r)
            .await?
            .into_inner())
    }
}

#[derive(Clone)]
pub struct OrgConfigState {
    pub api: Arc<dyn OrgApi>,
    /// Only the `off` check reads it; `enforce` needs none (PD11).
    pub token: Option<AdminToken>,
    pub max_body_bytes: usize,
    /// The deadline set on every org call.
    pub apply_timeout: Duration,
    /// A person's create must name an organization (P17.2 D8): the enterprise edition.
    pub require_organization: bool,
    /// The org's API keys, asked about an app's runtime principal (P13.10 D3). `None` without the
    /// kernel.
    pub keys: Option<Arc<dyn KeyAuthority>>,
}

/// `/v1/orgs/{org}/config` (GET, PUT), `/v1/orgs/{org}` (DELETE), and
/// `/v1/orgs/{org}/tables/{label}/retire|purge` (POST) and
/// `/v1/orgs/{org}/synced-tables/{name}/give-back` (POST). Plus `/v1/orgs` (GET, POST),
/// `/v1/orgs/{org}/plan` (POST) and `/v1/orgs/{org}/state` (GET), which read only.
/// `/v1/org-document/schema` (GET) serves the org document JSON Schema.
pub fn routes(state: OrgConfigState) -> Router {
    let router = Router::new();
    let router = classed(router, "/v1/orgs", any(list_orgs));
    let router = classed(router, "/v1/org-document/schema", any(schema));
    let router = classed(router, "/v1/orgs/{org}/config", any(config));
    let router = classed(router, "/v1/orgs/{org}/plan", any(plan_org));
    let router = classed(router, "/v1/orgs/{org}/state", any(state_of));
    let router = classed(router, crate::auth::class::APP_PATH, any(app));
    let router = classed(router, "/v1/orgs/{org}", any(org));
    let router = classed(
        router,
        "/v1/orgs/{org}/tables/{label}/{action}",
        any(table_action),
    );
    let router = classed(
        router,
        crate::auth::class::OUTPUT_PURGE_PATH,
        any(output_purge),
    );
    let router = classed(router, crate::auth::class::GIVE_BACK_PATH, any(give_back));
    let router = classed(
        router,
        crate::auth::class::DECLARE_TABLE_PATH,
        any(declare::declare_table),
    );
    classed(router, "/v1/orgs/{org}/destroy", any(destroy)).with_state(state)
}

type Outcome = Result<Done, ErrorResponse>;

async fn config(
    State(state): State<OrgConfigState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        let deploy = caller_of(&parts).is_deploy();
        match parts.method {
            Method::GET => get(&state, segment(&org)?).await,
            Method::PUT => put(&state, &parts.headers, body, segment(&org)?, deploy).await,
            _ => Err(method_not_allowed("GET, PUT")),
        }
    }
    .await;
    finish(&verb, &org, outcome)
}

async fn plan_org(
    State(state): State<OrgConfigState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        if parts.method != Method::POST {
            return Err(method_not_allowed("POST"));
        }
        let deploy = caller_of(&parts).is_deploy();
        plan(&state, &parts.headers, body, segment(&org)?, deploy).await
    }
    .await;
    finish(&verb, &org, outcome)
}

async fn state_of(
    State(state): State<OrgConfigState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        if parts.method != Method::GET {
            return Err(method_not_allowed("GET"));
        }
        live_state(&state, segment(&org)?).await
    }
    .await;
    finish(&verb, &org, outcome)
}

/// `PUT /v1/orgs/{org}/app` (P19.3 AM-6, PD15): `{"app", "production", "runtime"}` to
/// `SetOrgApp`. Class `OrgAdmin`; a deploy key never reaches it.
async fn app(
    State(state): State<OrgConfigState>,
    Path(org): Path<String>,
    incoming: Request,
) -> Response {
    let (parts, body) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        if parts.method != Method::PUT {
            return Err(method_not_allowed("PUT"));
        }
        let org = segment(&org)?;
        let by = by(&parts.headers)?;
        let bytes = axum::body::to_bytes(body, CREATE_BODY_BYTES)
            .await
            .map_err(|_| too_large_response(CREATE_BODY_BYTES))?;
        let (app, production, runtime) = app_fields(&bytes)?;
        let runtime_key_id = check_runtime(&state, &parts, &org, &runtime).await?;
        state
            .api
            .set_app(request(
                &state,
                SetOrgAppRequest {
                    org_id: org,
                    app,
                    production,
                    runtime,
                    by,
                    runtime_key_id,
                },
            ))
            .await
            .map_err(|status| status_response(&status))?;
        Ok(Done {
            etag: None,
            body: "{}".to_owned(),
        })
    }
    .await;
    finish(&verb, &org, outcome)
}

/// An app's runtime principal gets the new outputs of an apply, so with API keys it must be a
/// project key (P13.10 D3); its id is returned (P12.46 SA8). No runtime, or a build with no
/// keys, asks nothing and has no id: the answer is empty.
async fn check_runtime(
    state: &OrgConfigState,
    parts: &Parts,
    org: &str,
    runtime: &str,
) -> Result<String, ErrorResponse> {
    let Some(keys) = state.keys.as_ref().filter(|_| !runtime.is_empty()) else {
        return Ok(String::new());
    };
    let key_id = keys
        .project_key(&OrgId::new(org), &caller_of(parts), runtime)
        .await
        .map_err(|refusal| match refusal.error {
            TableError::NotFound => not_found(),
            _ => to_response(
                &refusal,
                &ErrorContext {
                    had_idempotency_key: false,
                },
            ),
        })?;
    key_id.map(|id| id.as_str().to_owned()).ok_or_else(|| {
        refused(
            400,
            "runtime_not_project_key",
            "The runtime principal is not a project key of this organization.",
            "An org admin creates a key of that name: a project key has no owner.",
        )
    })
}

/// `{"app": string, "production": bool, "runtime": string | null}`; `production` and `runtime`
/// may be left out (false, none), and no other key is taken.
fn app_fields(bytes: &[u8]) -> Result<(String, bool, String), ErrorResponse> {
    let Ok(Value::Object(mut fields)) = serde_json::from_slice(bytes) else {
        return Err(invalid_request("The body is not a JSON object."));
    };
    let app = match fields.remove("app") {
        Some(Value::String(app)) if !app.is_empty() => app,
        _ => return Err(invalid_request("app is required and is text.")),
    };
    let production = match fields.remove("production") {
        None => false,
        Some(Value::Bool(flag)) => flag,
        Some(_) => return Err(invalid_request("production is true or false.")),
    };
    let runtime = match fields.remove("runtime") {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(runtime)) => runtime,
        Some(_) => return Err(invalid_request("runtime is text or null.")),
    };
    if !fields.is_empty() {
        return Err(invalid_request(
            "The body holds only app, production and runtime.",
        ));
    }
    Ok((app, production, runtime))
}

async fn list_orgs(State(state): State<OrgConfigState>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        match parts.method {
            Method::GET => match list_query(parts.uri.query())? {
                Some(list) => org_projects(&state, &parts, list).await,
                None => orgs(&state).await,
            },
            Method::POST => create_org(&state, &parts, body).await,
            _ => Err(method_not_allowed("GET, POST")),
        }
    }
    .await;
    let mut response = finish(&verb, "", outcome);
    if parts.method == Method::POST && response.status() == StatusCode::OK {
        *response.status_mut() = StatusCode::CREATED;
    }
    response
}

async fn schema(State(state): State<OrgConfigState>, request: Request) -> Response {
    let (parts, _) = request.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = authorize(&state, &parts).and_then(|()| {
        if parts.method != Method::GET {
            return Err(method_not_allowed("GET"));
        }
        Ok(Done {
            etag: None,
            body: stair_org::document_schema(),
        })
    });
    finish(&verb, "", outcome)
}

async fn org(
    State(state): State<OrgConfigState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        match parts.method {
            Method::DELETE => drop_org(&state, &parts.headers, segment(&org)?).await,
            _ => Err(method_not_allowed("DELETE")),
        }
    }
    .await;
    finish(&verb, &org, outcome)
}

async fn table_action(
    State(state): State<OrgConfigState>,
    Path((org, label, action)): Path<(String, String, String)>,
    incoming: Request,
) -> Response {
    let (parts, body) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        if parts.method != Method::POST {
            return Err(method_not_allowed("POST"));
        }
        if action != "retire" && action != "purge" {
            return Err(not_found());
        }
        let org = segment(&org)?;
        let label = segment(&label)?;
        let by = by(&parts.headers)?;
        let bytes = axum::body::to_bytes(body, state.max_body_bytes)
            .await
            .map_err(|_| too_large_response(state.max_body_bytes))?;
        let text = String::from_utf8(bytes.to_vec())
            .map_err(|_| invalid_config("The body is not UTF-8 text."))?;
        let table_id = required_table_id(&text)?;
        let sent = if action == "retire" {
            state
                .api
                .retire_table(request(
                    &state,
                    RetireTableRequest {
                        org_id: org,
                        label,
                        table_id,
                        by,
                    },
                ))
                .await
                .map(|_| ())
        } else {
            state
                .api
                .purge_table(request(
                    &state,
                    PurgeTableRequest {
                        org_id: org,
                        label,
                        table_id,
                        by,
                    },
                ))
                .await
                .map(|_| ())
        };
        sent.map_err(|status| status_response(&status))?;
        Ok(Done {
            etag: None,
            body: "{}".to_owned(),
        })
    }
    .await;
    finish(&verb, &org, outcome)
}

/// `POST /v1/orgs/{org}/materialized-views/{name}/purge` (PD19): the name as authored; the controller
/// folds it. No body.
async fn output_purge(
    State(state): State<OrgConfigState>,
    Path((org, name)): Path<(String, String)>,
    incoming: Request,
) -> Response {
    let (parts, _) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        if parts.method != Method::POST {
            return Err(method_not_allowed("POST"));
        }
        let org = segment(&org)?;
        let name = segment(&name)?;
        let by = by(&parts.headers)?;
        state
            .api
            .purge_output(request(
                &state,
                PurgeOutputRequest {
                    org_id: org,
                    name,
                    by,
                },
            ))
            .await
            .map_err(|status| status_response(&status))?;
        Ok(Done {
            etag: None,
            body: "{}".to_owned(),
        })
    }
    .await;
    finish(&verb, &org, outcome)
}

/// `POST /v1/orgs/{org}/synced-tables/{name}/give-back` (P12.48 ST10): `{"scope", "column"?,
/// "preview"?}` to `GiveBack`. It answers what goes, or with `preview` what would go. Class
/// `OrgAdmin`; no deploy key and no API key reaches it.
async fn give_back(
    State(state): State<OrgConfigState>,
    Path((org, name)): Path<(String, String)>,
    incoming: Request,
) -> Response {
    let (parts, body) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        if parts.method != Method::POST {
            return Err(method_not_allowed("POST"));
        }
        let org = segment(&org)?;
        let table = segment(&name)?;
        let by = by(&parts.headers)?;
        let bytes = axum::body::to_bytes(body, CREATE_BODY_BYTES)
            .await
            .map_err(|_| too_large_response(CREATE_BODY_BYTES))?;
        let (scope, column, preview) = give_back_fields(&bytes)?;
        let gone = state
            .api
            .give_back(request(
                &state,
                GiveBackRequest {
                    org_id: org,
                    table,
                    scope: scope.into(),
                    column,
                    preview,
                    by,
                },
            ))
            .await
            .map_err(|status| status_response(&status))?;
        Ok(Done {
            etag: None,
            body: json!({
                "edits": gone.edits,
                "created": gone.created,
                "deleted": gone.deleted,
            })
            .to_string(),
        })
    }
    .await;
    finish(&verb, &org, outcome)
}

/// `{"scope": "column" | "edits" | "rows", "column": string, "preview": bool}`; `column` with
/// the column scope only, `preview` may be left out (false), and no other key is taken, so a
/// misspelt `preview` never turns into the action.
fn give_back_fields(bytes: &[u8]) -> Result<(GiveBackScope, Option<String>, bool), ErrorResponse> {
    let Ok(Value::Object(mut fields)) = serde_json::from_slice(bytes) else {
        return Err(invalid_request("The body is not a JSON object."));
    };
    let scope = match fields.remove("scope").as_ref().and_then(Value::as_str) {
        Some("column") => GiveBackScope::Column,
        Some("edits") => GiveBackScope::Edits,
        Some("rows") => GiveBackScope::Rows,
        _ => return Err(invalid_request("scope is column, edits or rows.")),
    };
    let column = match fields.remove("column") {
        Some(Value::String(column)) if scope == GiveBackScope::Column && !column.is_empty() => {
            Some(column)
        }
        None if scope != GiveBackScope::Column => None,
        _ => {
            return Err(invalid_request(
                "column is text, required by the column scope and taken by no other.",
            ));
        }
    };
    let preview = match fields.remove("preview") {
        None => false,
        Some(Value::Bool(flag)) => flag,
        Some(_) => return Err(invalid_request("preview is true or false.")),
    };
    if !fields.is_empty() {
        return Err(invalid_request(
            "The body holds only scope, column and preview.",
        ));
    }
    Ok((scope, column, preview))
}

async fn destroy(
    State(state): State<OrgConfigState>,
    Path(org): Path<String>,
    incoming: Request,
) -> Response {
    let (parts, _) = incoming.into_parts();
    let verb = parts.method.as_str().to_owned();
    let outcome = async {
        authorize(&state, &parts)?;
        if parts.method != Method::POST {
            return Err(method_not_allowed("POST"));
        }
        let org = segment(&org)?;
        let by = by(&parts.headers)?;
        state
            .api
            .destroy_org(request(&state, DestroyOrgRequest { org_id: org, by }))
            .await
            .map_err(|status| status_response(&status))?;
        Ok(Done {
            etag: None,
            body: "{}".to_owned(),
        })
    }
    .await;
    finish(&verb, &org, outcome)
}

fn required_table_id(body: &str) -> Result<String, ErrorResponse> {
    let value: Value =
        serde_json::from_str(body).map_err(|_| invalid_config("The body is not JSON."))?;
    value
        .get("table_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| invalid_config("table_id is required."))
}

fn finish(verb: &str, org: &str, outcome: Outcome) -> Response {
    match outcome {
        Ok(done) => {
            tracing::info!(verb, org = ?org, status = 200, revision = ?done.etag, "org config");
            success(done)
        }
        Err(error) => {
            tracing::info!(verb, org = ?org, status = error.status, "org config");
            failure(error)
        }
    }
}

/// Under `enforce` the route layer already admitted the caller and left it in the extensions
/// (D14); under `off` the admin token is the whole check, as before.
fn authorize(state: &OrgConfigState, parts: &Parts) -> Result<(), ErrorResponse> {
    if parts.extensions.get::<Principal>().is_some() {
        return Ok(());
    }
    admin_token_check(state.token.as_ref(), parts)
}

pub(crate) fn admin_token_check(
    admin: Option<&AdminToken>,
    parts: &Parts,
) -> Result<(), ErrorResponse> {
    let presented = parts
        .headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    match presented {
        Some(token) if admin.is_some_and(|admin| admin.matches(token)) => Ok(()),
        _ => Err(unauthorized()),
    }
}

/// The route layer's refusal, in this module's reply shape.
pub(crate) fn refusal(error: TableError) -> Response {
    failure(match error {
        TableError::NotFound => not_found(),
        error => to_response(
            &Refusal {
                error,
                schema_revision: None,
                token_decoded: false,
            },
            &ErrorContext {
                had_idempotency_key: false,
            },
        ),
    })
}

fn segment(org: &str) -> Result<String, ErrorResponse> {
    path_segment(org.to_owned()).map_err(|_| not_found())
}

fn request<T>(state: &OrgConfigState, message: T) -> GrpcRequest<T> {
    let mut request = GrpcRequest::new(message);
    request.set_timeout(state.apply_timeout);
    request
        .extensions_mut()
        .insert(CallLimit(state.apply_timeout));
    request
}

async fn get(state: &OrgConfigState, org: String) -> Outcome {
    let reply = state
        .api
        .get(request(state, GetOrgDocumentRequest { org_id: org }))
        .await
        .map_err(|status| status_response(&status))?;
    Ok(Done {
        etag: Some(reply.revision),
        body: reply.document,
    })
}

async fn put(
    state: &OrgConfigState,
    headers: &HeaderMap,
    body: Body,
    org: String,
    deploy: bool,
) -> Outcome {
    let base_revision = precondition(headers)?;
    let by = by(headers)?;
    let deploy_id = deploy_id(headers)?;
    let bytes = axum::body::to_bytes(body, state.max_body_bytes)
        .await
        .map_err(|_| too_large_response(state.max_body_bytes))?;
    let document = String::from_utf8(bytes.to_vec())
        .map_err(|_| invalid_config("The body is not UTF-8 text."))?;
    let reply = state
        .api
        .apply(request(
            state,
            ApplyOrgDocumentRequest {
                org_id: org,
                document,
                by,
                base_revision,
                deploy,
                source_destination: false,
                deploy_id,
            },
        ))
        .await
        .map_err(|status| status_response(&status))?;
    Ok(Done {
        body: apply_json(&reply),
        etag: Some(reply.revision),
    })
}

/// `plan` takes the same precondition and body as `put`, and no `Stair-By`: it writes nothing.
async fn plan(
    state: &OrgConfigState,
    headers: &HeaderMap,
    body: Body,
    org: String,
    deploy: bool,
) -> Outcome {
    let base_revision = precondition(headers)?;
    let bytes = axum::body::to_bytes(body, state.max_body_bytes)
        .await
        .map_err(|_| too_large_response(state.max_body_bytes))?;
    let document = String::from_utf8(bytes.to_vec())
        .map_err(|_| invalid_config("The body is not UTF-8 text."))?;
    let reply = state
        .api
        .plan(request(
            state,
            PlanOrgDocumentRequest {
                org_id: org,
                document,
                base_revision,
                deploy,
                source_destination: false,
            },
        ))
        .await
        .map_err(|status| status_response(&status))?;
    Ok(Done {
        body: plan_json(&reply),
        etag: Some(reply.revision.clone()).filter(|revision| !revision.is_empty()),
    })
}

async fn live_state(state: &OrgConfigState, org: String) -> Outcome {
    let reply = state
        .api
        .state(request(state, GetOrgStateRequest { org_id: org }))
        .await
        .map_err(|status| status_response(&status))?;
    Ok(Done {
        etag: None,
        body: state_json(&reply),
    })
}

/// Which orgs a project list reads.
enum ListOf {
    /// `?organization=<id>`: the orgs of that organization the caller may see (PD18).
    Organization(String),
    /// `?creator=me`: the orgs the caller created and still belongs to (P17.4 D9).
    Creator,
}

/// `Some` for one `organization` key or `creator=me`, once and with no other key; `None` for no
/// query; else 400.
fn list_query(query: Option<&str>) -> Result<Option<ListOf>, ErrorResponse> {
    let Some(query) = query.filter(|query| !query.is_empty()) else {
        return Ok(None);
    };
    let mut pairs = form_urlencoded::parse(query.as_bytes());
    match (pairs.next(), pairs.next()) {
        (Some((key, value)), None) if key == "organization" => {
            Ok(Some(ListOf::Organization(value.into_owned())))
        }
        (Some((key, value)), None) if key == "creator" && value == "me" => {
            Ok(Some(ListOf::Creator))
        }
        _ => Err(invalid_request(
            "The only query is organization=<id> or creator=me, once.",
        )),
    }
}

async fn orgs(state: &OrgConfigState) -> Outcome {
    let reply = state
        .api
        .list_orgs(request(
            state,
            ListOrgsRequest {
                organization: String::new(),
                creator: String::new(),
            },
        ))
        .await
        .map_err(|status| status_response(&status))?;
    let listed: Vec<Value> = reply
        .orgs
        .iter()
        .map(|org| {
            let mut row = json!({
                "org_id": org.org_id,
                "revision": org.revision,
                "creator": recorded(&org.creator),
                "name": recorded(&org.name),
                "organization": recorded(&org.organization),
            });
            with_app(&mut row, org);
            row
        })
        .collect();
    Ok(Done {
        etag: None,
        body: json!({ "orgs": listed }).to_string(),
    })
}

/// `app` and `production` on a row whose record names an app (P19.3 AM-6). A row without
/// them is an org with no app, not in production.
fn with_app(row: &mut Value, org: &OrgSummary) {
    if let (Value::Object(row), Some(app)) = (row, recorded(&org.app)) {
        row.insert("app".to_owned(), json!(app));
        row.insert("production".to_owned(), json!(org.production));
    }
}

/// A record field, `null` when the org has no record.
fn recorded(text: &str) -> Option<&str> {
    Some(text).filter(|text| !text.is_empty())
}

/// The caller of a `Verified` request: the one the route layer admitted, or `service:admin`
/// when `authorize` passed on the admin token alone (`off`).
fn caller_of(parts: &Parts) -> Principal {
    parts
        .extensions
        .get::<Principal>()
        .cloned()
        .unwrap_or_else(Principal::admin)
}

/// Whether the caller sees every org and creates one past the caps: a superadmin, or the
/// operator's admin token, which keeps this reach though it is no superadmin principal (F4).
fn has_operator_reach(caller: &Principal) -> bool {
    caller.superadmin || *caller == Principal::admin()
}

/// The project list (PD15, PD27). The admin token sees every org with no lookup and no field.
/// Every other caller goes through one loop over `listed`, eight at a time: `Some(fields)` lists
/// the row with its fields, `None` or `NotFound` leaves it out, and any other error puts the org
/// in `unavailable`. A superadmin's row is always listed, with the fields when `listed` answers
/// `Some` and with none otherwise. `ListOf::Creator` keeps only the caller's records, asks for a
/// person with superadmin off, and counts no total (P17.4 D9, PD7).
async fn org_projects(state: &OrgConfigState, parts: &Parts, list: ListOf) -> Outcome {
    let mut caller = caller_of(parts);
    let by_creator = matches!(list, ListOf::Creator);
    let (organization, creator) = match list {
        ListOf::Organization(organization) => (organization, String::new()),
        ListOf::Creator => (String::new(), caller.principal.clone()),
    };
    let mut reply = state
        .api
        .list_orgs(request(
            state,
            ListOrgsRequest {
                organization,
                creator,
            },
        ))
        .await
        .map_err(|status| status_response(&status))?;
    if by_creator {
        // An older controller ignores `creator` and answers every org.
        reply.orgs.retain(|org| org.creator == caller.principal);
        // A person sees only projects they belong to. A service is never a member.
        if caller.principal.starts_with("user:") {
            caller.superadmin = false;
        }
    }
    let mut listed = Vec::new();
    let mut unavailable = Vec::new();
    if caller == Principal::admin() {
        listed.extend(reply.orgs.iter().map(|org| {
            let mut row = json!({ "org_id": org.org_id, "name": org.name });
            with_app(&mut row, org);
            row
        }));
    } else {
        let roles = parts.extensions.get::<ProjectRoles>().ok_or_else(|| {
            tracing::error!("no role source behind a verified project list");
            status_response(&Status::internal("no role source"))
        })?;
        let ids: Vec<String> = reply.orgs.iter().map(|org| org.org_id.clone()).collect();
        let answers: Vec<_> = stream::iter(ids)
            .map(|id| {
                let (roles, caller) = (Arc::clone(&roles.0), caller.clone());
                async move { roles.listed(&id, &caller).await }
            })
            .buffered(ROLE_READS_AT_ONCE)
            .collect()
            .await;
        for (org, answer) in reply.orgs.iter().zip(answers) {
            let mut row = Map::new();
            row.insert("org_id".to_owned(), json!(org.org_id));
            row.insert("name".to_owned(), json!(org.name));
            if let Some(app) = recorded(&org.app) {
                row.insert("app".to_owned(), json!(app));
                row.insert("production".to_owned(), json!(org.production));
            }
            match answer {
                Ok(Some(fields)) => {
                    row.extend(fields);
                    listed.push(Value::Object(row));
                }
                _ if caller.superadmin => listed.push(Value::Object(row)),
                Ok(None) | Err(TableError::NotFound) => {}
                Err(_) => unavailable.push(org.org_id.as_str()),
            }
        }
    }
    let mut body = json!({ "orgs": listed, "unavailable": unavailable });
    if !by_creator {
        body["total"] = json!(reply.total);
    }
    Ok(Done {
        etag: None,
        body: body.to_string(),
    })
}

async fn create_org(state: &OrgConfigState, parts: &Parts, body: Body) -> Outcome {
    let by = by(&parts.headers)?;
    let deploy_id = deploy_id(&parts.headers)?;
    let is_json = header_text(&parts.headers, CONTENT_TYPE.as_str())?
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"));
    if !is_json {
        return Err(invalid_request("Content-Type must be application/json."));
    }
    let bytes = axum::body::to_bytes(body, CREATE_BODY_BYTES)
        .await
        .map_err(|_| too_large_response(CREATE_BODY_BYTES))?;
    let (name, organization) = create_fields(&bytes)?;
    let caller = caller_of(parts);
    if state.require_organization
        && caller.principal.starts_with("user:")
        && organization.trim().is_empty()
    {
        return Err(invalid_request(
            "organization is required: pass the id in the console URL /org/<id> \
             (stair init or stair dev: --organization <id>).",
        ));
    }
    let reply = state
        .api
        .create_org(request(
            state,
            CreateOrgRequest {
                superadmin: has_operator_reach(&caller),
                creator: caller.principal,
                name,
                organization,
                by,
                deploy_id,
            },
        ))
        .await
        .map_err(|status| create_status(&status))?;
    Ok(Done {
        etag: None,
        body: json!({ "org_id": reply.org_id, "name": reply.name }).to_string(),
    })
}

/// `{"name": string, "organization": string | null}` and no other key.
fn create_fields(bytes: &[u8]) -> Result<(String, String), ErrorResponse> {
    let Ok(Value::Object(mut fields)) = serde_json::from_slice(bytes) else {
        return Err(invalid_request("The body is not a JSON object."));
    };
    let name = match fields.remove("name") {
        Some(Value::String(name)) => name,
        _ => return Err(invalid_request("name is required and is text.")),
    };
    let organization = match fields.remove("organization") {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(organization)) => organization,
        Some(_) => return Err(invalid_request("organization is text or null.")),
    };
    if !fields.is_empty() {
        return Err(invalid_request(
            "The body holds only name and organization.",
        ));
    }
    Ok((name, organization))
}

async fn drop_org(state: &OrgConfigState, headers: &HeaderMap, org: String) -> Outcome {
    let by = by(headers)?;
    let reply = state
        .api
        .drop_org(request(state, DropOrgRequest { org_id: org, by }))
        .await
        .map_err(|status| status_response(&status))?;
    Ok(Done {
        etag: None,
        body: json!({ "dropped_pipeline_ids": reply.dropped_pipeline_ids }).to_string(),
    })
}

fn too_large_response(limit: usize) -> ErrorResponse {
    to_response(
        &Refusal {
            error: too_large(limit),
            schema_revision: None,
            token_decoded: false,
        },
        &ErrorContext {
            had_idempotency_key: false,
        },
    )
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, ErrorResponse> {
    headers
        .get(name)
        .map(|value| {
            value
                .to_str()
                .map_err(|_| invalid_config(&format!("The {name} header is not text.")))
        })
        .transpose()
}

/// `Some(revision)` for `If-Match: "<revision>"`, `None` for `If-None-Match: *`.
fn precondition(headers: &HeaderMap) -> Result<Option<String>, ErrorResponse> {
    let bad = |text: &str| invalid_config(text);
    match (
        header_text(headers, "if-match")?,
        header_text(headers, "if-none-match")?,
    ) {
        (None, None) => Err(precondition_required()),
        (Some(_), Some(_)) => Err(bad("Send If-Match or If-None-Match, not both.")),
        (None, Some("*")) => Ok(None),
        (None, Some(_)) => Err(bad("If-None-Match must be *.")),
        (Some(value), None) => value
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
            .filter(|revision| !revision.is_empty())
            .map(|revision| Some(revision.to_owned()))
            .ok_or_else(|| bad("If-Match must be one quoted revision.")),
    }
}

fn by(headers: &HeaderMap) -> Result<String, ErrorResponse> {
    header_text(headers, BY_HEADER)?
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| invalid_config("Stair-By is required and must not be empty."))
}

/// The deploy id the caller chose in `Idempotency-Key`, or empty: [`OrgApi`] then makes one.
fn deploy_id(headers: &HeaderMap) -> Result<String, ErrorResponse> {
    let Some(key) = header_text(headers, IDEMPOTENCY_KEY_HEADER)? else {
        return Ok(String::new());
    };
    Uuid::parse_str(key)
        .map(|id| id.to_string())
        .map_err(|_| invalid_request("Idempotency-Key must be a UUID."))
}

fn apply_json(reply: &ApplyOrgDocumentResponse) -> String {
    let mut object = Map::new();
    for (key, outcome) in [
        ("provision", &reply.provision),
        ("batch", &reply.batch),
        ("sink", &reply.sink),
    ] {
        if let Some(outcome) = outcome {
            object.insert(key.to_owned(), outcome_json(outcome));
        }
    }
    object.insert("declared_tables".to_owned(), json!(reply.declared_tables));
    object.insert(
        "tables".to_owned(),
        reply
            .tables
            .iter()
            .map(|t| {
                json!({
                    "name": t.name,
                    "state": t.state,
                    "condition": t.condition,
                    "table_id": t.table_id,
                    "warnings": t.warnings.iter().map(|w| json!({
                        "code": w.code,
                        "message": w.message,
                        "hint": w.hint,
                    })).collect::<Vec<_>>(),
                })
            })
            .collect(),
    );
    object.insert("revision".to_owned(), json!(reply.revision));
    Value::Object(object).to_string()
}

fn plan_json(reply: &PlanOrgDocumentResponse) -> String {
    let changes: Vec<Value> = reply
        .changes
        .iter()
        .map(|change| {
            json!({
                "kind": change.kind,
                "name": change.name,
                "action": change.action,
                "detail": change.detail,
            })
        })
        .collect();
    json!({ "revision": reply.revision, "changes": changes }).to_string()
}

fn state_json(reply: &GetOrgStateResponse) -> String {
    let rows: Vec<Value> = reply
        .rows
        .iter()
        .map(|row| {
            json!({
                "kind": row.kind,
                "name": row.name,
                "state": row.state,
                "detail": row.detail,
                "table_id": (!row.table_id.is_empty()).then_some(&row.table_id),
            })
        })
        .collect();
    json!({ "rows": rows }).to_string()
}

fn outcome_json(outcome: &PipelineOutcome) -> Value {
    json!({
        "pipeline_id": outcome.pipeline_id,
        "revision": outcome.revision,
        "phase": outcome.phase,
        "label": outcome.label,
    })
}

pub(crate) fn refused(status: u16, code: &str, message: &str, hint: &str) -> ErrorResponse {
    ErrorResponse {
        status,
        headers: vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())],
        body: error_json(code, message, None, hint, "no", None),
    }
}

fn invalid_request(message: &str) -> ErrorResponse {
    refused(
        400,
        "invalid_request",
        message,
        "Fix the request and send it again.",
    )
}

/// `CreateOrg`'s refusals: the cap and the ceiling are 409, a bad field 400 `invalid_request`;
/// anything else is the shared mapping.
fn create_status(status: &Status) -> ErrorResponse {
    match (status.code(), status.message()) {
        (Code::InvalidArgument, message) => invalid_request(message),
        (Code::ResourceExhausted, "org cap") => refused(
            409,
            "org_cap",
            "This account already has as many projects as it may.",
            "Drop a project, then create again.",
        ),
        (Code::ResourceExhausted, "org ceiling") => refused(
            409,
            "org_ceiling",
            "This deployment has reached its project limit.",
            "Ask the operator to raise the limit or drop a project.",
        ),
        _ => status_response(status),
    }
}

#[cfg(test)]
mod keyless_tests {
    use super::*;
    use stair_control::pb::org::{TableState, TableWarning};

    #[test]
    fn keyless_apply_reply_lists_warnings_per_table_and_an_empty_array_when_none() {
        let reply = ApplyOrgDocumentResponse {
            tables: vec![
                TableState {
                    name: "logs".to_owned(),
                    warnings: vec![TableWarning {
                        code: "no_key".to_owned(),
                        message: "m".to_owned(),
                        hint: "h".to_owned(),
                    }],
                    ..Default::default()
                },
                TableState {
                    name: "ledger".to_owned(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let body: Value = serde_json::from_str(&apply_json(&reply)).unwrap();

        assert_eq!(
            body["tables"][0]["warnings"],
            json!([{"code": "no_key", "message": "m", "hint": "h"}])
        );
        assert_eq!(body["tables"][1]["warnings"], json!([]));
    }
}

#[cfg(test)]
mod resend_tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use prost::Message;
    use stair_control::{Credential, CredentialClient};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::service::Routes;
    use tonic::transport::{Endpoint, Server};

    use super::*;
    use crate::ControlAuth;

    const LIMIT: Duration = Duration::from_secs(60);

    fn limited(limit: Duration) -> GrpcRequest<()> {
        let mut request = GrpcRequest::new(());
        request.set_timeout(limit);
        request.extensions_mut().insert(CallLimit(limit));
        request
    }

    fn marked(code: Code) -> Status {
        let mut status = Status::new(code, "x");
        status
            .metadata_mut()
            .insert("stair-deploy", "done".parse().unwrap());
        status
    }

    #[test]
    fn p1311_a_marked_answer_and_nine_codes_are_settled() {
        let refusals = [3, 5, 6, 9, 10, 7, 16, 8, 11].map(Code::from_i32);
        for number in 1..=16 {
            let code = Code::from_i32(number);
            assert_eq!(
                is_settled(&Status::new(code, "x")),
                refusals.contains(&code),
                "{code:?}"
            );
            assert!(is_settled(&marked(code)), "{code:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn p1311_an_unsettled_deploy_is_sent_again_with_its_deadline() {
        let mut sends = 0;
        let started = Instant::now();
        let answer = until_settled(limited(LIMIT), |attempt| {
            sends += 1;
            assert!(attempt.metadata().contains_key("grpc-timeout"));
            let answer = match sends {
                1 => Err(Status::unavailable("the leader is gone")),
                2 => Err(Status::internal("x")),
                _ => Ok(sends),
            };
            async move { answer }
        })
        .await;
        assert_eq!(answer.unwrap(), 3);
        assert_eq!(started.elapsed(), RESEND_PAUSE * 2);
    }

    #[tokio::test(start_paused = true)]
    async fn p1311_a_sender_gives_up_after_the_deploy_wait_with_the_last_failure() {
        let started = Instant::now();
        let failed: Result<(), _> = until_settled(limited(LIMIT), |_| async {
            Err(Status::unavailable("nobody leads"))
        })
        .await;
        assert_eq!(failed.unwrap_err().message(), "nobody leads");
        assert_eq!(started.elapsed(), stair_org::deploy_wait(LIMIT));

        // A send that is never answered is cut at the same moment.
        let started = Instant::now();
        let mut sends = 0;
        let failed: Result<(), _> = until_settled(limited(LIMIT), |_| {
            sends += 1;
            let first = sends == 1;
            async move {
                if !first {
                    std::future::pending::<()>().await;
                }
                Err(Status::unavailable("the leader is gone"))
            }
        })
        .await;
        assert_eq!(failed.unwrap_err().message(), "the leader is gone");
        assert_eq!(started.elapsed(), stair_org::deploy_wait(LIMIT));
    }

    /// The path and the message bytes of each call a fake controller got.
    type Calls = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

    /// A real [`OrgClient`] against a controller that answers each call with the next of
    /// `codes`, in order, as a gRPC status.
    async fn controller(codes: &[Code]) -> (OrgClient, Calls) {
        let calls = Calls::default();
        let seen = Arc::clone(&calls);
        let codes = Arc::new(Mutex::new(VecDeque::from(codes.to_vec())));
        let router = Router::new().fallback(move |request: Request| {
            let (seen, codes) = (Arc::clone(&seen), Arc::clone(&codes));
            async move {
                let path = request.uri().path().to_owned();
                let framed = axum::body::to_bytes(request.into_body(), usize::MAX)
                    .await
                    .unwrap();
                // A gRPC frame is a flag byte and four length bytes, then the message.
                seen.lock().unwrap().push((path, framed[5..].to_vec()));
                let code = codes.lock().unwrap().pop_front().unwrap();
                let headers = [
                    (CONTENT_TYPE.as_str(), "application/grpc".to_owned()),
                    ("grpc-status", i32::from(code).to_string()),
                ];
                (headers, "")
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(
            Server::builder()
                .add_routes(Routes::from(router))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let channel = Endpoint::from_shared(url).unwrap().connect_lazy();
        let token = Credential::new("boot".to_owned());
        let auth = ControlAuth(CredentialClient::new(channel.clone(), token));
        (StairOrgClient::with_interceptor(channel, auth), calls)
    }

    #[tokio::test]
    async fn p1311_a_cut_apply_and_creation_are_sent_again_with_one_id() {
        let (client, calls) = controller(&[
            Code::Unavailable,
            Code::Aborted,
            Code::Unavailable,
            Code::AlreadyExists,
        ])
        .await;

        let apply = OrgApi::apply(
            &client,
            GrpcRequest::new(ApplyOrgDocumentRequest::default()),
        );
        assert_eq!(apply.await.unwrap_err().code(), Code::Aborted);
        let create = OrgApi::create_org(&client, GrpcRequest::new(CreateOrgRequest::default()));
        assert_eq!(create.await.unwrap_err().code(), Code::AlreadyExists);

        let calls = calls.lock().unwrap();
        let id_of_apply = |at: usize| {
            ApplyOrgDocumentRequest::decode(calls[at].1.as_slice())
                .unwrap()
                .deploy_id
        };
        let id_of_create = |at: usize| {
            CreateOrgRequest::decode(calls[at].1.as_slice())
                .unwrap()
                .deploy_id
        };
        assert_eq!(calls.len(), 4);
        assert!(Uuid::parse_str(&id_of_apply(0)).is_ok());
        assert_eq!(id_of_apply(0), id_of_apply(1));
        assert!(Uuid::parse_str(&id_of_create(2)).is_ok());
        assert_eq!(id_of_create(2), id_of_create(3));
        assert_ne!(id_of_apply(0), id_of_create(2));
    }

    #[tokio::test]
    async fn p1311_a_callers_id_is_kept_and_a_cut_purge_is_sent_once() {
        let (client, calls) = controller(&[Code::NotFound, Code::Unavailable]).await;
        let deploy_id = Uuid::new_v4().to_string();

        let apply = ApplyOrgDocumentRequest {
            deploy_id: deploy_id.clone(),
            ..Default::default()
        };
        let _ = OrgApi::apply(&client, GrpcRequest::new(apply)).await;
        let purge = OrgApi::purge_table(&client, GrpcRequest::new(PurgeTableRequest::default()));
        assert_eq!(purge.await.unwrap_err().code(), Code::Unavailable);

        let calls = calls.lock().unwrap();
        let sent = ApplyOrgDocumentRequest::decode(calls[0].1.as_slice()).unwrap();
        assert_eq!(sent.deploy_id, deploy_id);
        assert_eq!(calls.len(), 2);
        assert!(calls[1].0.ends_with("/PurgeTable"), "{}", calls[1].0);
    }
}
