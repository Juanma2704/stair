// SPDX-License-Identifier: Apache-2.0
//! One D14 class per registered path (AZ-4, PD9), and the route layer that applies it.

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use axum::Router;
use axum::extract::rejection::RawPathParamsRejection;
use axum::extract::{MatchedPath, RawPathParams, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use axum::routing::MethodRouter;
use serde_json::{Map, Value};
use stair_table::{AuthMode, OrgId, OrgRole, Principal, TableError, Via};
use uuid::Uuid;

use super::{AccessToken, Authn, Credential, key_of};
use crate::api_keys;
use crate::instance::InstanceView;
use crate::integrations_forward;
use crate::org_config::{self, MemberRoles, ProjectRoles};
use crate::origin::{RefusedName, RequestOrigin};
use crate::rest::error::{access_needs_enforce, early_response, no_access};
use crate::tokens;
use crate::whoami::TokenProject;

const CONFIG_PATH: &str = "/v1/orgs/{org}/config";
const PLAN_PATH: &str = "/v1/orgs/{org}/plan";
const STATE_PATH: &str = "/v1/orgs/{org}/state";
const SCHEMA_PATH: &str = "/v1/org-document/schema";
pub const APP_PATH: &str = "/v1/orgs/{org}/app";
/// `GET`: which org the installation serves (P13.7 A4-D4). Any verified caller.
pub const INSTANCE_PATH: &str = "/v1/instance";
const TABLE_ACTION_PATH: &str = "/v1/orgs/{org}/tables/{label}/{action}";
const DESTROY_PATH: &str = "/v1/orgs/{org}/destroy";
/// `GET`: one org's usage (P20.1 D12, PD13). `OrgAdmin`.
pub const USAGE_PATH: &str = "/v1/orgs/{org}/usage";
/// `POST`: purges a retired materialized view (P19.3 PD19). `OrgAdmin`; no deploy key.
pub const OUTPUT_PURGE_PATH: &str = "/v1/orgs/{org}/materialized-views/{name}/purge";
/// `POST`: gives edits and rows of a synced table back to its pipeline (P12.48 ST10).
/// `OrgAdmin`; no deploy key, and no API key: see `admit`.
pub const GIVE_BACK_PATH: &str = "/v1/orgs/{org}/synced-tables/{name}/give-back";
/// `GET`: the project's connection string (P13.13 D5). `OrgAdmin`; the handler refuses an API
/// key, hosted MCP and the admin token.
pub const DATABASE_LOGIN_PATH: &str = "/v1/orgs/{org}/database-login";
/// `POST`: a new password for that string (P13.13 D6), with the same rule.
pub const DATABASE_PASSWORD_PATH: &str = "/v1/orgs/{org}/database-login/password";
/// The run routes (P12.46 SA10). `OrgWriter`: arguments can hold personal data.
pub const SCHEDULES_PATH: &str = "/v1/orgs/{org}/schedules";
pub const RUNS_PATH: &str = "/v1/orgs/{org}/runs";
pub const RUN_PATH: &str = "/v1/orgs/{org}/runs/{id}";
pub const RUN_CANCEL_PATH: &str = "/v1/orgs/{org}/runs/{id}/cancel";
/// The execution log (P21.1 D7). `GET` is `OrgWriter`; `POST` is a data route (D6).
pub const LOGS_PATH: &str = "/v1/orgs/{org}/logs";
/// One new table through the apply door, in the path's dataset (P16.3 A5, A6).
pub const DECLARE_TABLE_PATH: &str = "/v1/orgs/{org}/datasets/{dataset}/tables";
/// The source-destination routes (P14.6 program § Table API): create, import, the admin list,
/// and one destination's standing and delete.
pub const SOURCE_CREATE_PATH: &str = "/v1/orgs/{org}/datasets/{dataset}/source-destinations";
pub const SOURCE_IMPORT_PATH: &str = "/v1/orgs/{org}/datasets/{dataset}/source-destinations/import";
pub const SOURCE_LIST_PATH: &str = "/v1/orgs/{org}/source-destinations";
pub const SOURCE_ONE_PATH: &str = "/v1/orgs/{org}/source-destinations/{id}";
const SOURCE_PATHS: [&str; 6] = [
    SOURCE_CREATE_PATH,
    SOURCE_IMPORT_PATH,
    SOURCE_LIST_PATH,
    SOURCE_ONE_PATH,
    integrations_forward::SOURCES_PATH,
    integrations_forward::SOURCES_REST_PATH,
];
pub const ORGS_PATH: &str = "/v1/orgs";
/// A person's access tokens (P17.4 D6).
pub const ACCESS_TOKENS_PATH: &str = "/v1/access-tokens";
pub const ACCESS_TOKEN_PATH: &str = "/v1/access-tokens/{id}";
pub const WHOAMI_PATH: &str = "/v1/orgs/{org}/whoami";
/// `GET`: who the caller is, before any project is named. `OwnProjects`.
pub const IDENTITY_PATH: &str = "/v1/whoami";
const ORG_PATH: &str = "/v1/orgs/{org}";
/// The `{org}` routes that reach the controller whatever org they name, so that it can refuse or
/// serve them (P13.7 A4-D9). `DELETE /v1/orgs/{org}` passes too: see `passes_to_controller`.
const ANY_ORG_PATHS: [&str; 7] = [
    CONFIG_PATH,
    PLAN_PATH,
    STATE_PATH,
    TABLE_ACTION_PATH,
    DESTROY_PATH,
    APP_PATH,
    OUTPUT_PURGE_PATH,
];
const BY_HEADER: &str = "stair-by";
/// A service token names its org in the path; a route with none (`/v1/orgs`) takes it here.
const ORG_HEADER: &str = "stair-org";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteClass {
    Open,
    Data,
    /// Only the kernel's routes (`KERNEL_ROUTE_CLASSES`) take this class; the open build mounts
    /// none of them.
    #[allow(
        dead_code,
        reason = "constructed only by the kernel's class rows, absent from the open build"
    )]
    Access,
    Superadmin,
    Schema,
    OrgAdmin,
    /// `OrgAdmin`, but a member for whom `org_writer` holds passes too: `GET` of the org document
    /// (P17.3 AM-1, P13.6 D4).
    OrgWriter,
    /// Any verified caller; the handler decides what it may see (PD18).
    Verified,
    /// `OrgAdmin`, but the admin token is refused: it mints no service token (F4).
    OrgTokens,
    /// `Superadmin`, but the admin token is refused: it mints no service token (F4).
    GlobalTokens,
    /// A member or delegated caller who holds `creator` on the path's dataset; an org
    /// admin, a superadmin and the admin token pass (P16.3 A6).
    Creator,
    /// `GET /v1/orgs?creator=me` (P17.4 D9): a sign-in, an access token or a superadmin service.
    OwnProjects,
    /// The access-token routes: a person's own sign-in and nothing else (P17.4 AT-4).
    AccessTokens,
    /// The routes that make, list and revoke an API key's secrets (P13.10 AK-3): a person with
    /// any role, or a superadmin; never a key, a deploy key, hosted MCP or the admin token.
    /// Without the kernel there are no keys and the rule is `OrgTokens`.
    OrgKeys,
}

impl RouteClass {
    /// The class as a metric label (P13.9 ticket 3).
    pub fn name(self) -> &'static str {
        match self {
            RouteClass::Open => "open",
            RouteClass::Data => "data",
            RouteClass::Access => "access",
            RouteClass::Superadmin => "superadmin",
            RouteClass::Schema => "schema",
            RouteClass::OrgAdmin => "org_admin",
            RouteClass::OrgWriter => "org_writer",
            RouteClass::Verified => "verified",
            RouteClass::OrgTokens => "org_tokens",
            RouteClass::GlobalTokens => "global_tokens",
            RouteClass::Creator => "creator",
            RouteClass::OwnProjects => "own_projects",
            RouteClass::AccessTokens => "access_tokens",
            RouteClass::OrgKeys => "org_keys",
        }
    }
}

/// One class per registered axum path of the core. The class holds for every method on the path,
/// except `/v1/orgs` and `/v1/orgs/{org}`, whose rows are the fallback for the methods `class_of`
/// splits. The kernel's routes have their rows in `KERNEL_ROUTE_CLASSES`.
pub const ROUTE_CLASSES: &[(&str, RouteClass)] = &[
    ("/healthz", RouteClass::Open),
    ("/v1/login-config", RouteClass::Open),
    ("/v1/orgs/{org}/tables/{table}", RouteClass::Data),
    ("/v1/orgs/{org}/tables/{table}/describe", RouteClass::Data),
    ("/v1/orgs/{org}/tables", RouteClass::Data),
    ("/v1/orgs/{org}/statements", RouteClass::Data),
    ("/v1/orgs/{org}/functions", RouteClass::Data),
    ("/v1/orgs/{org}/functions/{name}", RouteClass::Data),
    ("/v1/orgs/{org}/files", RouteClass::Data),
    ("/v1/orgs/{org}/files/uploads", RouteClass::Data),
    (
        "/v1/orgs/{org}/files/uploads/{upload_id}/register",
        RouteClass::Data,
    ),
    ("/v1/orgs/{org}/files/download", RouteClass::Data),
    (WHOAMI_PATH, RouteClass::Data),
    (IDENTITY_PATH, RouteClass::OwnProjects),
    (LOGS_PATH, RouteClass::Data),
    (ORGS_PATH, RouteClass::Superadmin),
    (ORG_PATH, RouteClass::Superadmin),
    (DESTROY_PATH, RouteClass::Superadmin),
    (SCHEMA_PATH, RouteClass::Schema),
    (CONFIG_PATH, RouteClass::OrgAdmin),
    (tokens::ORG_TOKENS, RouteClass::OrgTokens),
    (tokens::ORG_TOKEN, RouteClass::OrgTokens),
    (api_keys::KEY_SECRETS, RouteClass::OrgKeys),
    (tokens::GLOBAL_TOKENS, RouteClass::GlobalTokens),
    (tokens::GLOBAL_TOKEN, RouteClass::GlobalTokens),
    (tokens::DEPLOY_KEYS, RouteClass::OrgTokens),
    (tokens::DEPLOY_KEY, RouteClass::OrgTokens),
    (PLAN_PATH, RouteClass::OrgAdmin),
    (STATE_PATH, RouteClass::OrgAdmin),
    (APP_PATH, RouteClass::OrgAdmin),
    (TABLE_ACTION_PATH, RouteClass::OrgAdmin),
    (OUTPUT_PURGE_PATH, RouteClass::OrgAdmin),
    (GIVE_BACK_PATH, RouteClass::OrgAdmin),
    (DATABASE_LOGIN_PATH, RouteClass::OrgAdmin),
    (DATABASE_PASSWORD_PATH, RouteClass::OrgAdmin),
    (SCHEDULES_PATH, RouteClass::OrgWriter),
    (RUNS_PATH, RouteClass::OrgWriter),
    (RUN_PATH, RouteClass::OrgWriter),
    (RUN_CANCEL_PATH, RouteClass::OrgWriter),
    (USAGE_PATH, RouteClass::OrgAdmin),
    (DECLARE_TABLE_PATH, RouteClass::Creator),
    (ACCESS_TOKENS_PATH, RouteClass::AccessTokens),
    (ACCESS_TOKEN_PATH, RouteClass::AccessTokens),
    (SOURCE_CREATE_PATH, RouteClass::Creator),
    (SOURCE_IMPORT_PATH, RouteClass::OrgAdmin),
    (SOURCE_LIST_PATH, RouteClass::OrgAdmin),
    (SOURCE_ONE_PATH, RouteClass::Data),
    (integrations_forward::SOURCES_PATH, RouteClass::Data),
    (integrations_forward::SOURCES_REST_PATH, RouteClass::Data),
    (INSTANCE_PATH, RouteClass::Verified),
];

/// The only requests a deploy key reaches (P19.3 PD13), each with the class `class_of` gives
/// it. `PUT …/config` that creates an org is `Superadmin`, so it is not here.
pub const DEPLOY_ROUTES: [(&str, Method, RouteClass); 5] = [
    (CONFIG_PATH, Method::GET, RouteClass::OrgWriter),
    (CONFIG_PATH, Method::PUT, RouteClass::OrgAdmin),
    (PLAN_PATH, Method::POST, RouteClass::OrgAdmin),
    (STATE_PATH, Method::GET, RouteClass::OrgAdmin),
    (SCHEMA_PATH, Method::GET, RouteClass::Schema),
];

/// The class of one request: the path's row, except `PUT /v1/orgs/{org}/config` with an
/// `If-None-Match` header, which creates an org and is `Superadmin` (D14), even beside `If-Match`;
/// `GET /v1/orgs/{org}/config` and `GET /v1/orgs/{org}/logs`, which are `OrgWriter`;
/// `/v1/orgs`, whose `GET` with a `creator` query key is `OwnProjects`, and whose `POST` and `GET`
/// with an `organization` query key are `Verified`; and
/// `DELETE /v1/orgs/{org}`, which is `OrgAdmin`; `POST` of the org's service tokens and `DELETE`
/// of one, which are `OrgKeys` (their `GET` stays `OrgTokens`, P13.10 PD3). `kernel` holds the
/// kernel's rows, empty when the open implementation serves. `None` for a path with no row.
pub fn class_of(
    path: &str,
    method: &Method,
    query: Option<&str>,
    headers: &HeaderMap,
    kernel: &[(&str, RouteClass)],
) -> Option<RouteClass> {
    let (_, class) = ROUTE_CLASSES
        .iter()
        .chain(kernel)
        .find(|(row, _)| *row == path)?;
    match path {
        CONFIG_PATH if method == Method::PUT && headers.contains_key("if-none-match") => {
            Some(RouteClass::Superadmin)
        }
        CONFIG_PATH | LOGS_PATH if method == Method::GET => Some(RouteClass::OrgWriter),
        ORGS_PATH if method == Method::GET && has_query_key(query, "creator") => {
            Some(RouteClass::OwnProjects)
        }
        ORGS_PATH
            if method == Method::POST
                || (method == Method::GET && has_query_key(query, "organization")) =>
        {
            Some(RouteClass::Verified)
        }
        ORG_PATH if method == Method::DELETE => Some(RouteClass::OrgAdmin),
        tokens::ORG_TOKENS if method == Method::POST => Some(RouteClass::OrgKeys),
        tokens::ORG_TOKEN if method == Method::DELETE => Some(RouteClass::OrgKeys),
        _ => Some(*class),
    }
}

fn passes_to_controller(path: &str, method: &Method) -> bool {
    ANY_ORG_PATHS.contains(&path) || (path == ORG_PATH && method == Method::DELETE)
}

/// What a single-org installation refuses before any class rule (P13.7 A4-D9): the data routes
/// while the view is stale or the installation is over its limit, every other org's routes but
/// those that pass to the controller, and project creation with its per-organization list.
fn instance_rule(
    view: &InstanceView,
    path: &str,
    request: &Request,
    class: RouteClass,
    path_org: Option<&OrgId>,
) -> Result<(), TableError> {
    if class == RouteClass::Data
        && let Some(fault) = view.data_fault()
    {
        return Err(fault);
    }
    let method = request.method();
    let project_route = path == ORGS_PATH
        && (method == Method::POST
            || (method == Method::GET && has_query_key(request.uri().query(), "organization")));
    let other_org =
        !passes_to_controller(path, method) && path_org.is_some_and(|org| !view.serves(org));
    if other_org || (project_route && view.is_single_org()) {
        return Err(TableError::NotFound);
    }
    Ok(())
}

fn has_query_key(query: Option<&str>, wanted: &str) -> bool {
    query
        .is_some_and(|query| form_urlencoded::parse(query.as_bytes()).any(|(key, _)| key == wanted))
}

/// `router.route(path, method_router)` after checking `path` is in `ROUTE_CLASSES`; panics
/// otherwise, so a forgotten route stops construction and never serves (AZ-4).
pub fn classed<S: Clone + Send + Sync + 'static>(
    router: Router<S>,
    path: &str,
    method_router: MethodRouter<S>,
) -> Router<S> {
    classed_in(ROUTE_CLASSES, "ROUTE_CLASSES", router, path, method_router)
}

/// [`classed`] against `rows`, named `table` in the panic.
pub fn classed_in<S: Clone + Send + Sync + 'static>(
    rows: &[(&str, RouteClass)],
    table: &str,
    router: Router<S>,
    path: &str,
    method_router: MethodRouter<S>,
) -> Router<S> {
    assert!(
        rows.iter().any(|(row, _)| *row == path),
        "route {path} has no class in {table}"
    );
    router.route(path, method_router)
}

/// The one log line of a request made with an access token (P17.4 D8, PD5). It is written when
/// dropped, so a request whose caller disconnects leaves it too, with the status `aborted`.
struct RequestLine {
    id: Uuid,
    person: String,
    method: Method,
    route: String,
    /// The path's org. It is the caller's text, so the line writes it escaped.
    project: Option<String>,
    status: Option<StatusCode>,
}

impl RequestLine {
    fn new(token: &AccessToken, method: &Method, route: &str, path_org: Option<&OrgId>) -> Self {
        Self {
            id: token.id(),
            person: token.person().principal.clone(),
            method: method.clone(),
            route: route.to_owned(),
            project: path_org.map(|org| org.as_str().to_owned()),
            status: None,
        }
    }
}

impl Drop for RequestLine {
    fn drop(&mut self) {
        let status = self.status.as_ref().map_or("aborted", StatusCode::as_str);
        tracing::info!(
            id = %self.id,
            person = %self.person,
            method = %self.method,
            route = %self.route,
            project = ?self.project,
            status,
            "access token request"
        );
    }
}

/// The route layer: `MatchedPath` to `class_of`, then the credential rules of the class. The
/// caller goes into the request extensions; a handler never reads a credential itself.
pub async fn authenticate(
    State(authn): State<Arc<Authn>>,
    params: Result<RawPathParams, RawPathParamsRejection>,
    request: Request,
    next: Next,
) -> Response {
    let mut line = None;
    let response = check_and_serve(&authn, params, request, next, &mut line).await;
    if let Some(line) = &mut line {
        line.status = Some(response.status());
    }
    response
}

/// [`authenticate`] up to its response. Fills `line` once the caller is an access token.
async fn check_and_serve(
    authn: &Arc<Authn>,
    params: Result<RawPathParams, RawPathParamsRejection>,
    mut request: Request,
    next: Next,
    line: &mut Option<RequestLine>,
) -> Response {
    let started = Instant::now();
    let path = request
        .extensions()
        .get::<MatchedPath>()
        .map(|matched| matched.as_str().to_owned());
    let kernel_rows = authn
        .kernel
        .as_ref()
        .map_or(&[][..], |kernel| kernel.classes());
    let class = path.as_deref().and_then(|path| {
        class_of(
            path,
            request.method(),
            request.uri().query(),
            request.headers(),
            kernel_rows,
        )
    });
    let Some(class) = class else {
        tracing::error!(path = ?path, "route has no class");
        return refuse(RouteClass::Data, TableError::Unauthenticated);
    };
    let params = params.ok();
    let param = |wanted: &str| {
        params.as_ref().and_then(|params| {
            params
                .iter()
                .find(|(name, _)| *name == wanted)
                .map(|(_, value)| value.to_owned())
        })
    };
    // Sources need `enforce`, and only the kernel serves them (P14.6 E4, PD7).
    if path
        .as_deref()
        .is_some_and(|path| SOURCE_PATHS.contains(&path))
    {
        if authn.mode == AuthMode::Off {
            return access_needs_enforce();
        }
        if authn.kernel.is_none() {
            return refuse(class, TableError::NotInThisEdition { feature: "sources" });
        }
    }
    let path_org = param("org").map(OrgId::new);
    let dataset = param("dataset");
    let org = path_org
        .clone()
        .or_else(|| text_of(request.headers(), ORG_HEADER).map(OrgId::new));
    let route = path.as_deref().unwrap_or_default();
    let in_instance = |request: &Request| {
        authn.instance.as_deref().map_or(Ok(()), |view| {
            instance_rule(view, route, request, class, path_org.as_ref())
        })
    };
    // Under `off` there is no caller to check first.
    if authn.mode == AuthMode::Off
        && let Err(error) = in_instance(&request)
    {
        return refuse(class, error);
    }
    // The caller of a data route, kept to name it if the answer is 404.
    let mut data_caller = None;

    match (authn.mode, class) {
        (_, RouteClass::Open)
        | (
            AuthMode::Off,
            RouteClass::Schema
            | RouteClass::Superadmin
            | RouteClass::OrgAdmin
            | RouteClass::OrgWriter
            | RouteClass::Verified
            | RouteClass::OrgTokens
            | RouteClass::GlobalTokens
            | RouteClass::Creator
            | RouteClass::OrgKeys,
        ) => {}
        (AuthMode::Off, RouteClass::Data) => {
            if let Some(org) = &org {
                request.extensions_mut().insert(Principal::org(org));
            }
        }
        (
            AuthMode::Off,
            RouteClass::Access | RouteClass::OwnProjects | RouteClass::AccessTokens,
        ) => return access_needs_enforce(),
        (AuthMode::Enforce, class) => {
            let method = request.method().clone();
            let credential = match authn.credential(request.headers(), org.as_ref()).await {
                Ok(credential) => credential,
                Err(error) => return refuse(class, error),
            };
            // After the credential, so an unverified caller learns nothing of the binding;
            // before the class rules, so no role is asked about another org.
            if let Err(error) = in_instance(&request) {
                return refuse(class, error);
            }
            let mut project = None;
            if let Credential::Access(token) = &credential {
                project = token.project().cloned();
                *line = Some(RequestLine::new(token, &method, route, path_org.as_ref()));
            }
            let person = credential.principal();
            match admit(
                authn,
                credential,
                class,
                route,
                &method,
                org.as_ref(),
                path_org.as_ref(),
            )
            .await
            {
                Ok(caller) => {
                    if class == RouteClass::Creator
                        && let Err(error) =
                            creator_rule(authn, org.as_ref(), dataset.as_deref(), &caller).await
                    {
                        return refuse(class, error);
                    }
                    let caller = match name_key(authn, class, org.as_ref(), caller).await {
                        Ok(caller) => caller,
                        Err(error) => return refuse(class, error),
                    };
                    if class == RouteClass::Data {
                        data_caller = Some(caller.clone());
                    }
                    if let Err(error) = record_caller(&mut request, class, caller) {
                        return refuse(class, error);
                    }
                    if class == RouteClass::OwnProjects
                        && let Some(project) = &project
                    {
                        request
                            .extensions_mut()
                            .insert(TokenProject(project.clone()));
                    }
                    if matches!(
                        class,
                        RouteClass::Verified | RouteClass::OwnProjects | RouteClass::AccessTokens
                    ) {
                        let roles = AuthnRoles {
                            authn: Arc::clone(authn),
                            project,
                        };
                        request
                            .extensions_mut()
                            .insert(ProjectRoles(Arc::new(roles)));
                    }
                }
                // A token limited to another project, or a delegated caller with no role:
                // the same answer a non-member gets, not "table not found".
                Err(TableError::NotFound) if class == RouteClass::Data && path_org.is_some() => {
                    return no_access(&person.principal, authn.kernel.is_some());
                }
                Err(error) => return refuse(class, error),
            }
        }
    }
    let origin = match class {
        RouteClass::Data => {
            let owner = match (&authn.authority, &org, &data_caller) {
                (Some(authority), Some(org), Some(caller)) => {
                    authn
                        .key_owners
                        .owner(authority.as_ref(), org, caller)
                        .await
                }
                _ => None,
            };
            let origin = RequestOrigin::new(request.headers(), owner);
            request.extensions_mut().insert(origin.clone());
            Some(origin)
        }
        _ => None,
    };
    // An org-config call can change the binding, and the caller's next request must see it.
    let rebinding = authn
        .instance
        .as_ref()
        .filter(|_| passes_to_controller(route, request.method()));
    let mut response = next.run(request).await;
    if let Some(view) = rebinding {
        view.refresh().await;
    }
    let refused = response.extensions_mut().remove::<RefusedName>();
    let status = response.status();
    // Only a 404, and a 403 that names what was asked, need the caller's standing.
    let asks =
        status == StatusCode::NOT_FOUND || (status == StatusCode::FORBIDDEN && refused.is_some());
    if asks && let (Some(caller), Some(org)) = (data_caller, org) {
        match authn.org_role(&org, &caller).await {
            // A data route answers a non-member as it does a missing table; say which it was.
            Err(TableError::NotFound) if status == StatusCode::NOT_FOUND => {
                return no_access(&caller.principal, authn.kernel.is_some());
            }
            Ok(_) => {
                if let (Some(log), Some(origin), Some(name)) = (&authn.run_log, origin, refused) {
                    let entry = origin.refused(name, &caller, started.elapsed());
                    log.record(org.as_str(), entry);
                }
            }
            Err(_) => {}
        }
    }
    response
}

/// What the per-organization list asks for a caller's role: this process's `Authn`.
struct AuthnRoles {
    authn: Arc<Authn>,
    /// A project token's limit (P17.4 D11): no role and no row in any other org.
    project: Option<OrgId>,
}

impl AuthnRoles {
    fn out_of_reach(&self, org: &str) -> bool {
        self.project
            .as_ref()
            .is_some_and(|project| project.as_str() != org)
    }
}

#[async_trait]
impl MemberRoles for AuthnRoles {
    async fn role(&self, org: &str, caller: &Principal) -> Result<Option<OrgRole>, TableError> {
        if self.out_of_reach(org) {
            return Ok(None);
        }
        self.authn.org_role(&OrgId::new(org), caller).await
    }

    /// The extension's fields when one is installed (PD27); the role read otherwise.
    async fn listed(
        &self,
        org: &str,
        caller: &Principal,
    ) -> Result<Option<Map<String, Value>>, TableError> {
        if self.out_of_reach(org) {
            return Ok(None);
        }
        match &self.authn.kernel {
            Some(kernel) => kernel.org_list_fields(&OrgId::new(org), caller).await,
            None => Ok(self.role(org, caller).await?.map(|_| Map::new())),
        }
    }
}

/// The caller of a verified request under `enforce`, if the class lets it through. A
/// delegated credential goes to the kernel's rules (only the kernel makes one). `org` may come
/// from `Stair-Org`; `path_org` only from the path.
async fn admit(
    authn: &Authn,
    credential: Credential,
    class: RouteClass,
    path: &str,
    method: &Method,
    org: Option<&OrgId>,
    path_org: Option<&OrgId>,
) -> Result<Principal, TableError> {
    // The rules of the project limit and the credential's kind come before any authority or
    // kernel call (P17.4 PD4).
    if let Credential::Access(token) = &credential {
        token.may_reach(class, path_org)?;
    }
    let kind_fits = match class {
        RouteClass::AccessTokens => matches!(credential, Credential::Issuer(_)),
        RouteClass::OwnProjects => match &credential {
            Credential::Issuer(_) | Credential::Access(_) => true,
            Credential::Service(caller) => caller.superadmin,
            _ => false,
        },
        // P12.48 ST10: the action drops what apps wrote, and the runtime key is an API key, so
        // none of them passes, whatever role it holds.
        RouteClass::OrgAdmin if path == GIVE_BACK_PATH => {
            !matches!(&credential, Credential::Service(caller) if !caller.superadmin)
        }
        _ => true,
    };
    if !kind_fits {
        return Err(TableError::Unauthorized);
    }
    // A deploy key never reaches the kernel or an authority call: the five rows decide (PD13).
    if let Credential::Deploy(caller) = credential {
        let listed = DEPLOY_ROUTES.iter().any(|(row, row_method, row_class)| {
            *row == path && row_method == method && *row_class == class
        });
        return if listed {
            Ok(caller)
        } else {
            Err(TableError::Unauthorized)
        };
    }
    if matches!(credential, Credential::Delegated(_)) {
        let kernel = authn.kernel.as_ref().ok_or(TableError::Unauthenticated)?;
        return kernel.admit(class, method, org, credential).await;
    }
    // Without the kernel there are no keys, and the token routes keep their old rule.
    let class = match class {
        RouteClass::OrgKeys if authn.kernel.is_none() => RouteClass::OrgTokens,
        other => other,
    };
    let caller = credential.principal();
    let is_admin_token = matches!(credential, Credential::Admin);
    // The admin token is no superadmin principal; it reaches the org-config routes by this flag.
    let reaches_all_orgs = caller.superadmin || is_admin_token;
    match class {
        RouteClass::Open
        | RouteClass::Schema
        | RouteClass::Verified
        | RouteClass::OwnProjects
        | RouteClass::AccessTokens => {}
        // The admin token opens org-config routes only (D14).
        RouteClass::Data | RouteClass::Access => {
            if is_admin_token {
                return Err(TableError::Unauthenticated);
            }
        }
        RouteClass::OrgTokens | RouteClass::GlobalTokens if is_admin_token => {
            return Err(TableError::Unauthorized);
        }
        RouteClass::Superadmin | RouteClass::GlobalTokens => {
            if !reaches_all_orgs {
                return Err(TableError::Unauthorized);
            }
        }
        RouteClass::OrgAdmin | RouteClass::OrgTokens => {
            if !reaches_all_orgs {
                let org = org.ok_or(TableError::NotFound)?;
                match authn.org_role(org, &caller).await? {
                    Some(OrgRole::Admin) => {}
                    Some(OrgRole::Member) => return Err(TableError::Unauthorized),
                    None => return Err(TableError::NotFound),
                }
            }
        }
        RouteClass::OrgWriter => {
            if !reaches_all_orgs {
                let org = org.ok_or(TableError::NotFound)?;
                org_writer_rule(authn, org, &caller).await?;
            }
        }
        // The dataset rule runs after `admit`, where the path's dataset is known (`creator_rule`).
        RouteClass::Creator => {}
        // A key never reaches a key route (AK-3), and the admin token mints nothing (F4); both
        // are refused before any authority call. Any role passes; the kernel decides the rest.
        RouteClass::OrgKeys => {
            let is_key = matches!(credential, Credential::Service(_)) && !caller.superadmin;
            if is_admin_token || is_key {
                return Err(TableError::Unauthorized);
            }
            if !caller.superadmin {
                let org = org.ok_or(TableError::NotFound)?;
                if authn.org_role(org, &caller).await?.is_none() {
                    return Err(TableError::NotFound);
                }
            }
        }
    }
    Ok(caller)
}

/// The `Creator` rule (P16.3 A6): a superadmin, the admin token and an org admin pass; anyone
/// else needs `creator` on the dataset or the org. A non-member is 404, a member without the
/// right 403.
async fn creator_rule(
    authn: &Authn,
    org: Option<&OrgId>,
    dataset: Option<&str>,
    caller: &Principal,
) -> Result<(), TableError> {
    if caller.superadmin || *caller == Principal::admin() {
        return Ok(());
    }
    let org = org.ok_or(TableError::NotFound)?;
    let dataset = dataset.ok_or(TableError::NotFound)?;
    if authn.org_role(org, caller).await? == Some(OrgRole::Admin) {
        return Ok(());
    }
    if authn.can_create(org, caller, dataset).await? {
        Ok(())
    } else {
        Err(TableError::Unauthorized)
    }
}

/// The D4 rule of `OrgWriter`: an admin, or a member for whom `org_writer` holds; a member
/// without it is 403, no role is 404.
async fn org_writer_rule(authn: &Authn, org: &OrgId, caller: &Principal) -> Result<(), TableError> {
    match authn.org_role(org, caller).await? {
        Some(OrgRole::Admin) => Ok(()),
        Some(OrgRole::Member) if authn.org_writer(org, caller).await? => Ok(()),
        Some(OrgRole::Member) => Err(TableError::Unauthorized),
        None => Err(TableError::NotFound),
    }
}

/// Whether `class` is an org-config one: its call carries `Stair-By` and its refusals take the
/// org-config reply shape.
fn carries_by(class: RouteClass) -> bool {
    !matches!(
        class,
        RouteClass::Open | RouteClass::Data | RouteClass::Access
    )
}

/// A `service:` secret with no id (P13.10 D5): the authority says which key it belongs to, so
/// `Stair-By` and the handler's kernel binding name it. Asked only on a class that carries
/// `Stair-By`, so a data request pays nothing. A failed call refuses the request.
async fn name_key(
    authn: &Authn,
    class: RouteClass,
    org: Option<&OrgId>,
    mut caller: Principal,
) -> Result<Principal, TableError> {
    // The admin token is no key; no service token can take its name.
    let asks = caller.principal.starts_with("service:")
        && !caller.superadmin
        && caller.key.is_none()
        && caller != Principal::admin()
        && carries_by(class);
    if let Some(org) = org.filter(|_| asks) {
        let whoami = authn
            .authority()?
            .whoami(org, &caller)
            .await
            .map_err(|refusal| refusal.error)?;
        caller.key = key_of(whoami["key"]["id"].as_str())?;
    }
    Ok(caller)
}

/// Puts the caller in the extensions; an org-config call also carries it as `Stair-By`,
/// replacing whatever the client sent (D9).
fn record_caller(
    request: &mut Request,
    class: RouteClass,
    caller: Principal,
) -> Result<(), TableError> {
    if carries_by(class) {
        let by = HeaderValue::from_str(&by_of(&caller)).map_err(|_| TableError::Unauthenticated)?;
        request.headers_mut().insert(BY_HEADER, by);
    }
    request.extensions_mut().insert(caller);
    Ok(())
}

/// `Stair-By` and the execution log's caller: the principal; `key <id>` for an API key and
/// `deployment-wide` for a superadmin service (P13.10 D5); `via hosted_mcp` for a checked
/// delegated caller (V82).
pub(crate) fn by_of(caller: &Principal) -> String {
    let principal = &caller.principal;
    if let Some(key) = &caller.key {
        return format!("{principal} key {}", key.as_str());
    }
    if caller.superadmin && principal.starts_with("service:") {
        return format!("{principal} deployment-wide");
    }
    match caller.via {
        Some(Via::HostedMcp) => format!("{principal} via hosted_mcp"),
        Some(Via::Unchecked) | None => principal.clone(),
    }
}

fn text_of(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get(name)?.to_str().ok().map(str::to_owned)
}

/// The org-config routes answer in their own reply shape; every other route in the data one.
/// Status and `code` are the same for both.
fn refuse(class: RouteClass, error: TableError) -> Response {
    crate::metrics::refused(class.name(), &error);
    if carries_by(class) {
        org_config::refusal(error)
    } else {
        early_response(error)
    }
}

#[cfg(any(test, feature = "test-util"))]
pub mod testkit {
    //! A router of stubs behind the route layer, and a fake `OrgAuthority`, for the class tests
    //! of the core and of the kernel.

    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use axum::body::{Body, to_bytes};
    use axum::middleware::from_fn_with_state;
    use axum::routing::any;
    use serde_json::{Value, json};
    use stair_table::{OrgAuthority, Refusal};
    use tower::ServiceExt;

    use super::*;
    use crate::auth::CredentialExtension;

    pub fn refusal(error: TableError) -> Refusal {
        Refusal {
            error,
            schema_revision: None,
            token_decoded: false,
        }
    }

    /// Roles by principal (no entry: `NotFound`) and the members for whom `org_writer` holds.
    /// Counts every org question, so a test can see that a refusal opened no org session.
    #[derive(Default)]
    pub struct Authority {
        pub roles: HashMap<&'static str, OrgRole>,
        pub writers: Vec<&'static str>,
        /// The members who hold `creator`, by dataset.
        pub creators: Vec<(&'static str, &'static str)>,
        pub asked: AtomicUsize,
        /// The key id `whoami` answers, by principal.
        pub keys: HashMap<&'static str, &'static str>,
        /// The principals `whoami` answers `NotFound` for.
        pub unknown: Vec<&'static str>,
        pub whoamis: AtomicUsize,
    }

    impl Authority {
        pub fn asked(&self) -> usize {
            self.asked.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl OrgAuthority for Authority {
        async fn role(&self, _: &OrgId, caller: &Principal) -> Result<Option<OrgRole>, Refusal> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            self.roles
                .get(caller.principal.as_str())
                .map(|role| Some(*role))
                .ok_or(refusal(TableError::NotFound))
        }

        async fn org_writer(&self, _: &OrgId, caller: &Principal) -> Result<bool, Refusal> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            Ok(self.writers.contains(&caller.principal.as_str()))
        }

        async fn can_create(
            &self,
            _: &OrgId,
            caller: &Principal,
            dataset: &str,
        ) -> Result<bool, Refusal> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            Ok(self
                .creators
                .contains(&(caller.principal.as_str(), dataset)))
        }

        async fn whoami(&self, _: &OrgId, caller: &Principal) -> Result<Value, Refusal> {
            self.whoamis.fetch_add(1, Ordering::SeqCst);
            if self.unknown.contains(&caller.principal.as_str()) {
                return Err(refusal(TableError::NotFound));
            }
            let key = self.keys.get(caller.principal.as_str());
            Ok(json!({"principal": caller.principal, "key": key.map(|id| json!({"id": id}))}))
        }
    }

    /// A kernel layer with no class rows of its own that admits no delegated caller: it makes
    /// an `Authn` apply the rules that need a kernel, as the enterprise build's does.
    pub struct BareKernel;

    #[async_trait]
    impl CredentialExtension for BareKernel {
        fn classes(&self) -> &'static [(&'static str, RouteClass)] {
            &[]
        }

        async fn admit(
            &self,
            _: RouteClass,
            _: &Method,
            _: Option<&OrgId>,
            _: Credential,
        ) -> Result<Principal, TableError> {
            Err(TableError::Unauthorized)
        }

        async fn org_list_fields(
            &self,
            _: &OrgId,
            _: &Principal,
        ) -> Result<Option<Map<String, Value>>, TableError> {
            Ok(None)
        }
    }

    /// One stub behind every path: it counts a request that got through and says who asked.
    async fn stub(State(hits): State<Arc<AtomicUsize>>, request: Request) -> String {
        hits.fetch_add(1, Ordering::SeqCst);
        let by = request
            .headers()
            .get(BY_HEADER)
            .map_or("", |v| v.to_str().unwrap());
        let caller = request
            .extensions()
            .get::<Principal>()
            .map_or(String::new(), |caller| caller.principal.clone());
        format!("{caller}|{by}")
    }

    /// A stub on every core path and on each of `kernel`'s rows, behind the route layer.
    pub fn app_with(
        authn: Arc<Authn>,
        kernel: &[(&str, RouteClass)],
    ) -> (Router, Arc<AtomicUsize>) {
        let hits = Arc::new(AtomicUsize::new(0));
        let router = ROUTE_CLASSES
            .iter()
            .chain(kernel)
            .fold(Router::new(), |router, (path, _)| {
                router.route(path, any(stub))
            })
            .with_state(Arc::clone(&hits))
            .route_layer(from_fn_with_state(authn, authenticate));
        (router, hits)
    }

    pub async fn send(
        router: &Router,
        method: &str,
        uri: &str,
        headers: &[(&str, String)],
    ) -> (u16, HeaderMap, String) {
        let mut request = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            request = request.header(*name, value);
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let (parts, body) = response.into_parts();
        let text = String::from_utf8(to_bytes(body, usize::MAX).await.unwrap().to_vec()).unwrap();
        (parts.status.as_u16(), parts.headers, text)
    }

    pub fn bearer(token: &str) -> Vec<(&'static str, String)> {
        vec![("authorization", format!("Bearer {token}"))]
    }

    /// A request path for the route `path`: `{org}` is `org`, every other parameter `x1`.
    pub fn uri_of(path: &str, org: &str) -> String {
        path.split('/')
            .map(|segment| match segment {
                "{org}" => org,
                named if named.starts_with('{') => "x1",
                plain => plain,
            })
            .collect::<Vec<_>>()
            .join("/")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::routing::any;
    use stair_table::Authz;

    use super::testkit::{Authority, BareKernel, app_with, bearer, send, uri_of};
    use super::*;
    use crate::FakeControl;
    use crate::auth::fixture::{
        ADMIN, NoAuthority, delegated_token, deploy_token, enforcing, enforcing_with, global_token,
        issuer_token, mint_access_token, off, roster, service_token, with_deploy_key,
    };
    use axum::Extension;
    use axum::middleware::from_fn_with_state;
    use tokio::sync::Notify;

    /// The program's class table of the core plus the file paths, written out again on purpose
    /// (V51). The kernel's member and access paths are in `kernel::classes`.
    const DOCUMENTED: [&str; 50] = [
        "/healthz",
        "/v1/login-config",
        "/v1/orgs/{org}/tables/{table}",
        "/v1/orgs/{org}/tables/{table}/describe",
        "/v1/orgs/{org}/tables",
        "/v1/orgs/{org}/statements",
        "/v1/orgs/{org}/functions",
        "/v1/orgs/{org}/functions/{name}",
        "/v1/orgs/{org}/files",
        "/v1/orgs/{org}/files/uploads",
        "/v1/orgs/{org}/files/uploads/{upload_id}/register",
        "/v1/orgs/{org}/files/download",
        "/v1/orgs/{org}/whoami",
        "/v1/whoami",
        "/v1/orgs/{org}/logs",
        "/v1/orgs",
        "/v1/orgs/{org}",
        "/v1/orgs/{org}/destroy",
        "/v1/org-document/schema",
        "/v1/orgs/{org}/config",
        "/v1/orgs/{org}/service-tokens",
        "/v1/orgs/{org}/service-tokens/{id}",
        "/v1/orgs/{org}/api-keys/{name}/secrets",
        "/v1/service-tokens",
        "/v1/service-tokens/{id}",
        "/v1/orgs/{org}/deploy-keys",
        "/v1/orgs/{org}/deploy-keys/{id}",
        "/v1/orgs/{org}/plan",
        "/v1/orgs/{org}/state",
        "/v1/orgs/{org}/app",
        "/v1/orgs/{org}/tables/{label}/{action}",
        "/v1/orgs/{org}/materialized-views/{name}/purge",
        "/v1/orgs/{org}/synced-tables/{name}/give-back",
        "/v1/orgs/{org}/database-login",
        "/v1/orgs/{org}/database-login/password",
        "/v1/orgs/{org}/schedules",
        "/v1/orgs/{org}/runs",
        "/v1/orgs/{org}/runs/{id}",
        "/v1/orgs/{org}/runs/{id}/cancel",
        "/v1/orgs/{org}/usage",
        "/v1/orgs/{org}/datasets/{dataset}/tables",
        "/v1/access-tokens",
        "/v1/access-tokens/{id}",
        "/v1/orgs/{org}/datasets/{dataset}/source-destinations",
        "/v1/orgs/{org}/datasets/{dataset}/source-destinations/import",
        "/v1/orgs/{org}/source-destinations",
        "/v1/orgs/{org}/source-destinations/{id}",
        "/v1/orgs/{org}/sources",
        "/v1/orgs/{org}/sources/{*rest}",
        "/v1/instance",
    ];

    #[test]
    fn class_paths_are_the_documented_set() {
        let mut registered: Vec<&str> = ROUTE_CLASSES.iter().map(|(path, _)| *path).collect();
        let mut documented = DOCUMENTED.to_vec();
        registered.sort_unstable();
        documented.sort_unstable();
        assert_eq!(registered, documented);
    }

    /// The program's `Access` paths, written out again on purpose (V45, V46): the open
    /// implementation mounts none of them.
    const ACCESS: [&str; 16] = [
        "/v1/orgs/{org}/members",
        "/v1/orgs/{org}/members/{principal}",
        "/v1/orgs/{org}/access",
        "/v1/orgs/{org}/access/org/{principal}",
        "/v1/orgs/{org}/access/datasets/{dataset}/{principal}",
        "/v1/orgs/{org}/access/tables/{label}/{principal}",
        "/v1/orgs/{org}/access/functions/{name}/{principal}",
        "/v1/orgs/{org}/groups",
        "/v1/orgs/{org}/groups/{group}",
        "/v1/orgs/{org}/groups/{group}/members",
        "/v1/orgs/{org}/groups/{group}/members/{principal}",
        "/v1/orgs/{org}/settings",
        "/v1/orgs/{org}/settings/key-limit",
        "/v1/orgs/{org}/settings/mcp",
        "/v1/orgs/{org}/api-keys",
        "/v1/orgs/{org}/api-keys/{name}/access",
    ];

    /// V46: with the open implementation every `Access` path answers 404, under `off` and under
    /// `enforce`, whatever the method, and reaches no handler.
    #[tokio::test]
    async fn class_open_mounts_no_access_path() {
        let enforce = enforcing("", Authz::open().authority).await;
        for authn in [off(), enforce] {
            let (router, hits) = app(Arc::new(authn));
            for path in ACCESS {
                let uri = uri_of(path, "acme");
                for method in ["GET", "PUT", "POST", "DELETE"] {
                    let status = send(&router, method, &uri, &bearer(ADMIN)).await.0;
                    assert_eq!(status, 404, "{method} {uri}");
                }
            }
            assert_eq!(hits.load(Ordering::SeqCst), 0);
        }
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.insert(
                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        headers
    }

    #[test]
    fn class_of_gives_each_path_its_row_and_an_unknown_path_none() {
        for (path, class) in ROUTE_CLASSES {
            // `GET` of these two splits to `OrgWriter`.
            if [CONFIG_PATH, LOGS_PATH].contains(path) {
                continue;
            }
            assert_eq!(
                class_of(path, &Method::GET, None, &HeaderMap::new(), &[]),
                Some(*class),
                "{path}"
            );
        }
        for (method, class) in [
            (Method::GET, RouteClass::OrgWriter),
            (Method::POST, RouteClass::Data),
            (Method::HEAD, RouteClass::Data),
        ] {
            assert_eq!(
                class_of(LOGS_PATH, &method, None, &HeaderMap::new(), &[]),
                Some(class),
                "{method}"
            );
        }
        assert_eq!(
            class_of("/v1/nothing", &Method::GET, None, &HeaderMap::new(), &[]),
            None
        );
        // Without the kernel's rows its paths have no class.
        assert_eq!(
            class_of(
                "/v1/orgs/{org}/members",
                &Method::GET,
                None,
                &HeaderMap::new(),
                &[]
            ),
            None
        );
    }

    /// The two paths with a method rule: `/v1/orgs` and `/v1/orgs/{org}` (V26).
    #[test]
    fn class_of_splits_orgs_by_method_and_query() {
        let none = HeaderMap::new();
        let cases = [
            (ORGS_PATH, Method::POST, None, RouteClass::Verified),
            (ORGS_PATH, Method::GET, None, RouteClass::Superadmin),
            (
                ORGS_PATH,
                Method::GET,
                Some("organization=org_1"),
                RouteClass::Verified,
            ),
            (
                ORGS_PATH,
                Method::GET,
                Some("x=1&organization=org_1"),
                RouteClass::Verified,
            ),
            (ORGS_PATH, Method::GET, Some("x=1"), RouteClass::Superadmin),
            (
                ORGS_PATH,
                Method::GET,
                Some("creator=me"),
                RouteClass::OwnProjects,
            ),
            (
                ORGS_PATH,
                Method::GET,
                Some("organization=org_1&creator=you"),
                RouteClass::OwnProjects,
            ),
            (
                ORGS_PATH,
                Method::POST,
                Some("creator=me"),
                RouteClass::Verified,
            ),
            (
                ORGS_PATH,
                Method::DELETE,
                Some("organization=org_1"),
                RouteClass::Superadmin,
            ),
            (ORG_PATH, Method::DELETE, None, RouteClass::OrgAdmin),
            (ORG_PATH, Method::GET, None, RouteClass::Superadmin),
            (ORG_PATH, Method::POST, None, RouteClass::Superadmin),
        ];
        for (path, method, query, class) in cases {
            assert_eq!(
                class_of(path, &method, query, &none, &[]),
                Some(class),
                "{method} {path} {query:?}"
            );
        }
    }

    #[test]
    fn class_of_splits_put_config_on_if_none_match() {
        let none = HeaderMap::new();
        let create = headers(&[("if-none-match", "*")]);
        let apply = headers(&[("if-match", "\"r\"")]);
        let both = headers(&[("if-match", "\"r\""), ("if-none-match", "*")]);
        let cases = [
            (Method::PUT, &create, RouteClass::Superadmin),
            (Method::PUT, &apply, RouteClass::OrgAdmin),
            (Method::PUT, &both, RouteClass::Superadmin),
            (Method::PUT, &none, RouteClass::OrgAdmin),
            (Method::GET, &none, RouteClass::OrgWriter),
            (Method::GET, &create, RouteClass::OrgWriter),
        ];
        for (method, headers, class) in cases {
            assert_eq!(
                class_of(CONFIG_PATH, &method, None, headers, &[]),
                Some(class),
                "{method}"
            );
        }
    }

    #[test]
    #[should_panic(expected = "has no class")]
    fn class_registering_a_path_with_no_row_panics() {
        let _ = classed(Router::<()>::new(), "/v1/forgotten", any(|| async {}));
    }

    fn app(authn: Arc<Authn>) -> (Router, Arc<AtomicUsize>) {
        app_with(authn, &[])
    }

    /// ana is an admin, bob a member, cy a member for whom `org_writer` holds.
    fn authority() -> Authority {
        Authority {
            roles: HashMap::from([
                ("user:ana", OrgRole::Admin),
                ("user:bob", OrgRole::Member),
                ("user:cy", OrgRole::Member),
            ]),
            writers: vec!["user:cy"],
            creators: vec![("user:cy", "agent_scratch")],
            ..Authority::default()
        }
    }

    async fn enforcing_app() -> (Router, Arc<AtomicUsize>) {
        app(Arc::new(
            enforcing("user:root,service:boss", Arc::new(authority())).await,
        ))
    }

    /// A data route's 404 names a caller with no role in the org; a member's 404 stays as it is.
    #[tokio::test]
    async fn class_a_data_404_names_a_non_member() {
        let authn = Arc::new(enforcing("", Arc::new(authority())).await);
        let router = Router::new()
            .route(
                "/v1/orgs/{org}/tables",
                any(|| async { StatusCode::NOT_FOUND }),
            )
            .route_layer(from_fn_with_state(authn, authenticate));
        let ask = |who: &str| bearer(&issuer_token(who));
        let (status, _, body) = send(&router, "GET", "/v1/orgs/acme/tables", &ask("zed")).await;
        assert_eq!(status, 404);
        assert!(body.contains("user:zed has no access"), "{body}");
        let (status, _, body) = send(&router, "GET", "/v1/orgs/acme/tables", &ask("bob")).await;
        assert_eq!((status, body.as_str()), (404, ""));
    }

    /// A service token of org `acme`; `Stair-Org` serves the routes with no org in the path.
    fn service_bearer(name: &str) -> Vec<(&'static str, String)> {
        let mut headers = bearer(&service_token(name, "acme"));
        headers.push((ORG_HEADER, "acme".to_owned()));
        headers
    }

    /// Who presents what: `(label, headers)`.
    fn credentials() -> Vec<(&'static str, Vec<(&'static str, String)>)> {
        vec![
            ("none", vec![]),
            ("garbage", bearer("nope")),
            ("admin member", bearer(&issuer_token("ana"))),
            ("reader member", bearer(&issuer_token("bob"))),
            ("no role", bearer(&issuer_token("eve"))),
            ("superadmin user", bearer(&issuer_token("root"))),
            ("service", service_bearer("integrations")),
            ("superadmin service", bearer(&global_token("boss"))),
            ("admin token", bearer(ADMIN)),
        ]
    }

    /// The class table of the program, one request per class and credential kind (V40). The
    /// `Access` paths are not mounted without the kernel (V35).
    #[tokio::test]
    async fn class_matrix_matches_the_class_table() {
        let (router, hits) = enforcing_app().await;
        let by_credential = |expected: [u16; 9]| expected;
        let rows: [(&str, &str, &str, [u16; 9]); 11] = [
            // none, garbage, admin, reader, no role, super user, service, super service, admin token
            ("Open", "GET", "/healthz", by_credential([200; 9])),
            (
                "Data",
                "GET",
                "/v1/orgs/acme/tables",
                by_credential([401, 401, 200, 200, 200, 200, 200, 200, 401]),
            ),
            (
                "Access, not mounted",
                "PUT",
                "/v1/orgs/acme/members/x1",
                by_credential([404; 9]),
            ),
            (
                "OrgWriter",
                "GET",
                "/v1/orgs/acme/config",
                by_credential([401, 401, 200, 403, 404, 200, 404, 200, 200]),
            ),
            (
                "Superadmin",
                "GET",
                "/v1/orgs",
                by_credential([401, 401, 403, 403, 403, 200, 403, 200, 200]),
            ),
            (
                "Schema",
                "GET",
                "/v1/org-document/schema",
                by_credential([401, 401, 200, 200, 200, 200, 200, 200, 200]),
            ),
            (
                "OrgAdmin",
                "GET",
                "/v1/orgs/acme/state",
                by_credential([401, 401, 200, 403, 404, 200, 404, 200, 200]),
            ),
            (
                "Verified create",
                "POST",
                "/v1/orgs",
                by_credential([401, 401, 200, 200, 200, 200, 200, 200, 200]),
            ),
            (
                "Verified list",
                "GET",
                "/v1/orgs?organization=wos_1",
                by_credential([401, 401, 200, 200, 200, 200, 200, 200, 200]),
            ),
            (
                "OrgAdmin drop",
                "DELETE",
                "/v1/orgs/acme",
                by_credential([401, 401, 200, 403, 404, 200, 404, 200, 200]),
            ),
            (
                "Creator",
                "POST",
                "/v1/orgs/acme/datasets/agent_scratch/tables",
                by_credential([401, 401, 200, 403, 404, 200, 404, 200, 200]),
            ),
        ];
        for (class, method, uri, expected) in rows {
            for ((label, headers), want) in credentials().into_iter().zip(expected) {
                let before = hits.load(Ordering::SeqCst);
                let (status, _, _) = send(&router, method, uri, &headers).await;
                assert_eq!(status, want, "{class} with {label}");
                let reached = hits.load(Ordering::SeqCst) - before;
                assert_eq!(
                    reached,
                    usize::from(want == 200),
                    "{class} with {label}: handler reached"
                );
            }
        }
    }

    /// P13.10 D1: an agent token is no credential on any class, under either prefix; an API key
    /// on the same request still is one. The `Access` rows are the kernel's (`edition::check`).
    #[tokio::test]
    async fn p1310_agent_token_is_401() {
        let authn = enforcing_with(
            roster().ready_client().await,
            "user:root",
            Arc::new(authority()),
        )
        .await;
        let (router, hits) = app(Arc::new(authn));
        let rows = [
            ("GET", "/v1/orgs/acme/tables"),
            ("GET", "/v1/orgs/acme/config"),
            ("GET", "/v1/orgs"),
            ("POST", "/v1/orgs"),
            ("GET", "/v1/orgs?creator=me"),
            ("GET", "/v1/org-document/schema"),
            ("GET", "/v1/orgs/acme/state"),
            ("GET", "/v1/orgs/acme/service-tokens"),
            ("GET", "/v1/service-tokens"),
            ("POST", "/v1/orgs/acme/datasets/agent_scratch/tables"),
            ("GET", ACCESS_TOKENS_PATH),
        ];
        let secret = "a".repeat(64);
        for (method, uri) in rows {
            for prefix in ["stair-agent", "cosmos-agent"] {
                let mut headers = bearer(&format!("{prefix}.bot.1.{secret}"));
                headers.push((ORG_HEADER, "acme".to_owned()));
                let before = hits.load(Ordering::SeqCst);
                let status = send(&router, method, uri, &headers).await.0;
                assert_eq!(status, 401, "{prefix} {method} {uri}");
                assert_eq!(hits.load(Ordering::SeqCst), before, "{method} {uri}");
            }
            let status = send(&router, method, uri, &service_bearer("integrations"))
                .await
                .0;
            assert_ne!(status, 401, "API key {method} {uri}");
        }
    }

    /// P16.3 A6: the declare route admits a member who holds `creator` on the path's dataset
    /// and nobody else below an admin; `creator` on another dataset is 403. It carries
    /// `Stair-By` and refuses in the org-config shape.
    #[tokio::test]
    async fn class_creator_admits_creator_on_the_paths_dataset_only() {
        let (router, hits) = enforcing_app().await;
        let cy = bearer(&issuer_token("cy"));
        let here = "/v1/orgs/acme/datasets/agent_scratch/tables";
        let (status, _, by) = send(&router, "POST", here, &cy).await;
        assert_eq!((status, by.as_str()), (200, "user:cy|user:cy"));
        let before = hits.load(Ordering::SeqCst);
        let (status, _, body) = send(
            &router,
            "POST",
            "/v1/orgs/acme/datasets/agent_other/tables",
            &cy,
        )
        .await;
        assert_eq!(status, 403);
        assert!(body.contains("\"code\":\"unauthorized\""), "{body}");
        assert_eq!(hits.load(Ordering::SeqCst), before);
    }

    /// F4: the admin token is refused with 403 on all four service-token paths, every method;
    /// a superadmin and an org admin keep the routes they had.
    #[tokio::test]
    async fn admin_token_is_refused_on_every_service_token_route() {
        let (router, hits) = enforcing_app().await;
        let routes = [
            ("POST", "/v1/orgs/acme/service-tokens"),
            ("GET", "/v1/orgs/acme/service-tokens"),
            ("DELETE", "/v1/orgs/acme/service-tokens/x1"),
            ("POST", "/v1/service-tokens"),
            ("GET", "/v1/service-tokens"),
            ("DELETE", "/v1/service-tokens/x1"),
        ];
        for (method, uri) in routes {
            let (status, _, body) = send(&router, method, uri, &bearer(ADMIN)).await;
            assert_eq!(status, 403, "{method} {uri} with the admin token");
            assert!(body.contains("\"code\":\"unauthorized\""), "{body}");
            let (status, _, _) = send(&router, method, uri, &bearer(&issuer_token("root"))).await;
            assert_eq!(status, 200, "{method} {uri} with a superadmin");
        }
        assert_eq!(hits.load(Ordering::SeqCst), routes.len());
        let org_admin = bearer(&issuer_token("ana"));
        let (status, _, _) =
            send(&router, "POST", "/v1/orgs/acme/service-tokens", &org_admin).await;
        assert_eq!(status, 200, "an org admin still mints for its org");
        let (status, _, _) = send(&router, "POST", "/v1/service-tokens", &org_admin).await;
        assert_eq!(status, 403, "an org admin still cannot mint a global token");
    }

    /// F4: every org-config route the admin token served before still admits it.
    #[tokio::test]
    async fn admin_token_still_passes_every_org_config_route() {
        let (router, hits) = enforcing_app().await;
        let routes = [
            ("GET", "/v1/orgs/acme/config"),
            ("PUT", "/v1/orgs/acme/config"),
            ("GET", "/v1/orgs/acme/plan"),
            ("GET", "/v1/orgs/acme/state"),
            ("GET", "/v1/orgs"),
            ("POST", "/v1/orgs"),
            ("GET", "/v1/orgs?organization=wos_1"),
            ("GET", "/v1/orgs/acme"),
            ("DELETE", "/v1/orgs/acme"),
            ("POST", "/v1/orgs/acme/destroy"),
            ("POST", "/v1/orgs/acme/tables/t1/retire"),
        ];
        for (method, uri) in routes {
            let (status, _, _) = send(&router, method, uri, &bearer(ADMIN)).await;
            assert_eq!(status, 200, "{method} {uri} with the admin token");
        }
        let create = [
            (BY_HEADER, "x".to_owned()),
            ("if-none-match", "*".to_owned()),
        ];
        let headers = [bearer(ADMIN), create.to_vec()].concat();
        let (status, _, _) = send(&router, "PUT", "/v1/orgs/acme/config", &headers).await;
        assert_eq!(status, 200, "org create by PUT with the admin token");
        assert_eq!(hits.load(Ordering::SeqCst), routes.len() + 1);
    }

    /// F4: the admin token stays 401 on Data routes, and carries no superadmin flag.
    #[tokio::test]
    async fn admin_token_stays_401_on_data_and_access_and_is_no_superadmin() {
        let (router, hits) = enforcing_app().await;
        for (method, uri) in [
            ("GET", "/v1/orgs/acme/tables"),
            ("GET", "/v1/orgs/acme/whoami"),
        ] {
            let (status, _, _) = send(&router, method, uri, &bearer(ADMIN)).await;
            assert_eq!(status, 401, "{method} {uri} with the admin token");
        }
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        assert!(!Principal::admin().superadmin);
    }

    /// V3, V38: `GET /config` admits a member for whom `org_writer` holds, an admin, a superadmin
    /// and the admin token, refuses another member with 403 and a non-member with 404; every
    /// other org-config route still refuses a writer member with 403. `OrgWriter` carries
    /// `Stair-By` and refuses in the org-config shape.
    #[tokio::test]
    async fn class_get_config_admits_a_writer_and_every_other_org_route_refuses_one() {
        let (router, hits) = enforcing_app().await;
        let uri = "/v1/orgs/acme/config";
        let cases = [
            ("ana", 200),
            ("cy", 200),
            ("root", 200),
            ("bob", 403),
            ("eve", 404),
        ];
        for (who, want) in cases {
            let (status, _, _) = send(&router, "GET", uri, &bearer(&issuer_token(who))).await;
            assert_eq!(status, want, "GET config as {who}");
        }
        assert_eq!(send(&router, "GET", uri, &bearer(ADMIN)).await.0, 200);
        let (_, _, by) = send(&router, "GET", uri, &bearer(&issuer_token("cy"))).await;
        assert_eq!(by, "user:cy|user:cy");
        let (_, _, body) = send(&router, "GET", uri, &bearer(&issuer_token("bob"))).await;
        assert!(body.contains("\"code\":\"unauthorized\""), "{body}");
        let before = hits.load(Ordering::SeqCst);
        let editor = bearer(&issuer_token("cy"));
        for (method, path) in [
            ("PUT", "/v1/orgs/acme/config"),
            ("POST", "/v1/orgs/acme/plan"),
            ("GET", "/v1/orgs/acme/state"),
            ("POST", "/v1/orgs/acme/tables/orders/retire"),
            ("POST", "/v1/orgs/acme/tables/orders/purge"),
        ] {
            assert_eq!(send(&router, method, path, &editor).await.0, 403, "{path}");
        }
        assert_eq!(hits.load(Ordering::SeqCst), before);
    }

    #[tokio::test]
    async fn class_put_config_picks_its_row_by_precondition() {
        let (router, hits) = enforcing_app().await;
        let uri = "/v1/orgs/acme/config";
        let with = |token: String, header: (&'static str, &'static str)| {
            let mut headers = bearer(&token);
            headers.push((header.0, header.1.to_owned()));
            headers
        };
        let (create, apply, both) = (
            ("if-none-match", "*"),
            ("if-match", "\"r\""),
            ("if-match", "\"r\""),
        );
        // org admin: create refused, apply reaches the handler
        assert_eq!(
            send(&router, "PUT", uri, &with(issuer_token("ana"), create))
                .await
                .0,
            403
        );
        assert_eq!(
            send(&router, "PUT", uri, &with(issuer_token("ana"), apply))
                .await
                .0,
            200
        );
        // a member with no role: apply is refused with 404
        assert_eq!(
            send(&router, "PUT", uri, &with(issuer_token("eve"), apply))
                .await
                .0,
            404
        );
        // a superadmin reaches both; both headers still mean create
        assert_eq!(
            send(&router, "PUT", uri, &with(issuer_token("root"), create))
                .await
                .0,
            200
        );
        assert_eq!(
            send(&router, "PUT", uri, &with(issuer_token("root"), apply))
                .await
                .0,
            200
        );
        let mut headers = with(issuer_token("ana"), both);
        headers.push(("if-none-match", "*".to_owned()));
        assert_eq!(send(&router, "PUT", uri, &headers).await.0, 403);
        // neither header: the org admin passes the check and meets the handler's own error
        assert_eq!(
            send(&router, "PUT", uri, &bearer(&issuer_token("ana")))
                .await
                .0,
            200
        );
        assert_eq!(hits.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn class_a_token_in_the_url_or_a_cookie_or_basic_is_refused() {
        let authority = Arc::new(authority());
        let (router, hits) = app(Arc::new(enforcing("", authority.clone()).await));
        let token = issuer_token("ana");
        let query = format!("/v1/orgs/acme/tables?access_token={token}");
        assert_eq!(send(&router, "GET", &query, &[]).await.0, 401);
        assert_eq!(
            send(
                &router,
                "GET",
                "/v1/orgs/acme/tables",
                &[("cookie", format!("token={token}"))]
            )
            .await
            .0,
            401
        );
        assert_eq!(
            send(
                &router,
                "GET",
                "/v1/orgs/acme/tables",
                &[("authorization", format!("Basic {token}"))]
            )
            .await
            .0,
            401
        );
        let two = [
            ("authorization", format!("Bearer {token}")),
            ("authorization", format!("Bearer {token}")),
        ];
        assert_eq!(
            send(&router, "GET", "/v1/orgs/acme/tables", &two).await.0,
            401
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        assert_eq!(
            authority.asked(),
            0,
            "a refused credential asks the org nothing"
        );
    }

    #[tokio::test]
    async fn class_every_401_has_one_body_and_the_bearer_challenge() {
        let (router, _) = enforcing_app().await;
        let uri = "/v1/orgs/acme/tables";
        let causes = [
            vec![],
            bearer("nope"),
            bearer("a.b.c"),
            bearer(&service_token("integrations", "beta")),
            bearer("stair-svc.integrations.deadbeef"),
            bearer(ADMIN),
        ];
        let mut bodies = Vec::new();
        for headers in &causes {
            let (status, response_headers, body) = send(&router, "GET", uri, headers).await;
            assert_eq!(status, 401);
            assert_eq!(response_headers["www-authenticate"], "Bearer");
            bodies.push(body);
        }
        assert!(
            bodies.windows(2).all(|pair| pair[0] == pair[1]),
            "{bodies:?}"
        );
        assert!(bodies[0].contains("\"code\":\"unauthenticated\""));
        // an org-config route says the same status and code
        let (status, _, body) = send(&router, "GET", "/v1/orgs", &[]).await;
        assert_eq!(status, 401);
        assert!(body.contains("\"code\":\"unauthenticated\""), "{body}");
    }

    #[tokio::test]
    async fn class_a_key_set_outage_is_503_with_retry_after() {
        let authn = enforcing("", Arc::new(NoAuthority)).await;
        // A verifier whose key server is gone.
        let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/jwks.json", dead.local_addr().unwrap());
        drop(dead);
        let mut authn = authn;
        authn.families[0].verifier = stair_jwks::Verifier::new(
            crate::auth::fixture::ISSUER_URL.to_owned(),
            crate::auth::fixture::AUDIENCE_NAME.to_owned(),
            url.parse().unwrap(),
        );
        let (router, hits) = app(Arc::new(authn));
        for uri in ["/v1/orgs/acme/tables", "/v1/orgs"] {
            let (status, headers, body) =
                send(&router, "GET", uri, &bearer(&issuer_token("ana"))).await;
            assert_eq!(status, 503, "{uri}");
            assert!(headers.contains_key("retry-after"), "{uri}");
            assert!(body.contains("\"code\":\"unavailable\""), "{body}");
        }
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn class_org_config_calls_carry_the_principal_as_stair_by() {
        let (router, _) = enforcing_app().await;
        let mut headers = bearer(&issuer_token("root"));
        headers.push((BY_HEADER, "mallory".to_owned()));
        let (status, _, body) = send(&router, "POST", "/v1/orgs/acme/destroy", &headers).await;
        assert_eq!((status, body.as_str()), (200, "user:root|user:root"));
        let (_, _, body) = send(&router, "GET", "/v1/orgs", &bearer(ADMIN)).await;
        assert_eq!(body, "service:admin|service:admin");
    }

    #[tokio::test]
    async fn class_a_service_token_on_a_route_with_no_path_org_needs_stair_org() {
        let (router, hits) = enforcing_app().await;
        let token = service_token("boss", "acme");
        assert_eq!(
            send(&router, "GET", "/v1/orgs", &bearer(&token)).await.0,
            401
        );
        let mut other = bearer(&token);
        other.push((ORG_HEADER, "beta".to_owned()));
        assert_eq!(send(&router, "GET", "/v1/orgs", &other).await.0, 401);
        // A per-org token of a listed superadmin service is still no superadmin.
        let mut named = bearer(&token);
        named.push((ORG_HEADER, "acme".to_owned()));
        assert_eq!(send(&router, "GET", "/v1/orgs", &named).await.0, 403);
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    fn off_app() -> (Router, Arc<AtomicUsize>) {
        app(Arc::new(off()))
    }

    #[tokio::test]
    async fn class_off_data_is_the_org_principal_and_access_is_not_mounted() {
        let (router, hits) = off_app();
        let (status, _, body) = send(&router, "GET", "/v1/orgs/acme/tables", &[]).await;
        assert_eq!((status, body.as_str()), (200, "org:acme|"));
        let (status, _, _) = send(&router, "PUT", "/v1/orgs/acme/members/x1", &bearer(ADMIN)).await;
        assert_eq!(
            status, 404,
            "the Access paths are not mounted without the kernel"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        // the other classes pass to today's checks, which the handler makes
        for uri in [
            "/v1/orgs",
            "/v1/org-document/schema",
            "/v1/orgs/acme/state",
            "/v1/orgs/acme/config",
        ] {
            assert_eq!(send(&router, "GET", uri, &[]).await.0, 200, "{uri}");
        }
    }

    /// V18, PD7: under `off` every source route and the forward answer the enforce refusal; without the kernel
    /// (the open build) each answers `source_not_in_this_edition`, before any credential is read.
    /// Neither reaches the handler.
    #[tokio::test]
    async fn class_source_routes_need_enforce_and_the_kernel() {
        let routes = [
            ("POST", "/v1/orgs/acme/datasets/sales/source-destinations"),
            (
                "POST",
                "/v1/orgs/acme/datasets/sales/source-destinations/import",
            ),
            ("GET", "/v1/orgs/acme/source-destinations"),
            ("GET", "/v1/orgs/acme/source-destinations/abcdefgh12"),
            ("DELETE", "/v1/orgs/acme/source-destinations/abcdefgh12"),
            ("GET", "/v1/orgs/acme/sources"),
            ("PUT", "/v1/orgs/acme/sources/allowances"),
        ];
        let (router, hits) = off_app();
        for (method, uri) in routes {
            let (status, _, body) = send(&router, method, uri, &bearer(ADMIN)).await;
            assert_eq!(status, 403, "{method} {uri} under off");
            assert!(body.contains("STAIR_AUTH_MODE=enforce"), "{body}");
        }
        let (router, enforced_hits) = enforcing_app().await;
        for (method, uri) in routes {
            let (status, _, body) = send(&router, method, uri, &[]).await;
            assert_eq!(status, 404, "{method} {uri} without the kernel");
            assert!(
                body.contains("\"code\":\"source_not_in_this_edition\""),
                "{body}"
            );
        }
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        assert_eq!(enforced_hits.load(Ordering::SeqCst), 0);
    }

    /// V60: with the open authority a token's role decides the org rules, and a signed-in person
    /// who is no superadmin has no role.
    #[tokio::test]
    async fn class_open_authority_follows_the_token_role() {
        let authn = enforcing("", Authz::open().authority).await;
        let (router, hits) = app(Arc::new(authn));
        let service = |name: &str| {
            let mut headers = bearer(&service_token(name, "acme"));
            headers.push((ORG_HEADER, "acme".to_owned()));
            headers
        };
        let cases = [
            // (who, GET config, GET state, data)
            ("boss", service("boss"), 200, 200, 200),
            ("writer", service("integrations"), 200, 403, 200),
            ("reader", service("console"), 403, 403, 200),
            ("person", bearer(&issuer_token("ana")), 404, 404, 200),
        ];
        for (who, headers, config, state, data) in cases {
            let got = [
                send(&router, "GET", "/v1/orgs/acme/config", &headers)
                    .await
                    .0,
                send(&router, "GET", "/v1/orgs/acme/state", &headers)
                    .await
                    .0,
                send(&router, "GET", "/v1/orgs/acme/tables", &headers)
                    .await
                    .0,
            ];
            assert_eq!(got, [config, state, data], "{who}");
        }
        // The data routes pass to the gate, which refuses a reader's write in the org session.
        assert_eq!(hits.load(Ordering::SeqCst), 7);
    }

    const KEY_ID: &str = "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f";

    /// The stubs behind an `enforce` `Authn` with a kernel layer, over `control`'s secrets.
    async fn kernel_app(
        control: FakeControl,
        authority: Arc<Authority>,
    ) -> (Router, Arc<AtomicUsize>) {
        let authn = enforcing_with(
            control.ready_client().await,
            "user:root,service:boss",
            Arc::clone(&authority) as Arc<dyn stair_table::OrgAuthority>,
        )
        .await
        .with_authority(authority, Some(Arc::new(BareKernel)));
        app(Arc::new(authn))
    }

    /// P13.10 V16, AK-3, PD3: the routes that make, list and revoke key secrets admit a person
    /// with a role and a superadmin, never a key, a deploy key, a hosted session or the admin
    /// token. The list of the org's secrets stays the admin's.
    #[tokio::test]
    async fn p1310_only_a_person_or_a_superadmin_reaches_a_key_route() {
        let authority = Arc::new(authority());
        let (router, hits) = kernel_app(with_deploy_key(roster()), Arc::clone(&authority)).await;
        let mut refused = vec![
            ("key", service_bearer("integrations")),
            ("deploy key", bearer(&deploy_token("web", "acme"))),
            ("admin token", bearer(ADMIN)),
        ];
        // The kernel's own rule for a delegated caller is `edition::check`'s test.
        refused.push(("hosted session", bearer(&delegated_token("ana"))));
        let routes = [
            ("POST", "/v1/orgs/acme/service-tokens"),
            ("DELETE", "/v1/orgs/acme/service-tokens/x1"),
            ("GET", "/v1/orgs/acme/api-keys/x1/secrets"),
            ("POST", "/v1/orgs/acme/api-keys/x1/secrets"),
        ];
        for (method, uri) in routes {
            for (who, headers) in &refused {
                let (status, _, body) = send(&router, method, uri, headers).await;
                assert_eq!(status, 403, "{method} {uri} with a {who}: {body}");
            }
        }
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        assert_eq!(authority.asked(), 0, "refused before any authority call");
        for (method, uri) in routes {
            for (who, status) in [("ana", 200), ("bob", 200), ("eve", 404), ("root", 200)] {
                let headers = bearer(&issuer_token(who));
                let got = send(&router, method, uri, &headers).await.0;
                assert_eq!(got, status, "{method} {uri} with {who}");
            }
            let got = send(&router, method, uri, &bearer(&global_token("boss")))
                .await
                .0;
            assert_eq!(got, 200, "{method} {uri} with a superadmin service");
        }
        let list = "/v1/orgs/acme/service-tokens";
        for (who, status) in [("ana", 200), ("bob", 403), ("eve", 404), ("root", 200)] {
            let got = send(&router, "GET", list, &bearer(&issuer_token(who)))
                .await
                .0;
            assert_eq!(got, status, "GET {list} with {who}");
        }
    }

    /// P13.10 V20, D5: a key's secret with no id is named by `whoami` on a route that carries
    /// `Stair-By`; a data request asks nothing, and nor does a secret that has an id.
    #[tokio::test]
    async fn p1310_a_secret_with_no_id_is_named_in_stair_by() {
        let secret = "c".repeat(64);
        let control = roster().with_key_secret("keyed", "acme", &secret, KEY_ID);
        let authority = Arc::new(Authority {
            roles: HashMap::from([
                ("service:integrations", OrgRole::Member),
                ("service:keyed", OrgRole::Member),
            ]),
            creators: vec![
                ("service:integrations", "agent_scratch"),
                ("service:keyed", "agent_scratch"),
            ],
            keys: HashMap::from([("service:integrations", KEY_ID)]),
            ..Authority::default()
        });
        let (router, hits) = kernel_app(control, Arc::clone(&authority)).await;
        let declare = "/v1/orgs/acme/datasets/agent_scratch/tables";
        let whoamis = || authority.whoamis.load(Ordering::SeqCst);

        let (status, _, by) = send(&router, "POST", declare, &service_bearer("integrations")).await;
        assert_eq!(status, 200, "{by}");
        assert_eq!(
            by,
            format!("service:integrations|service:integrations key {KEY_ID}")
        );
        assert_eq!(whoamis(), 1);

        let data = "/v1/orgs/acme/tables";
        let (status, _, by) = send(&router, "GET", data, &service_bearer("integrations")).await;
        assert_eq!((status, by.as_str()), (200, "service:integrations|"));
        let keyed = bearer(&format!("stair-svc.keyed.{secret}"));
        let (status, _, by) = send(&router, "POST", declare, &keyed).await;
        assert_eq!(status, 200, "{by}");
        assert_eq!(by, format!("service:keyed|service:keyed key {KEY_ID}"));
        let schema = "/v1/org-document/schema";
        let (_, _, by) = send(&router, "GET", schema, &bearer(&global_token("boss"))).await;
        assert_eq!(by, "service:boss|service:boss deployment-wide");
        let (_, _, by) = send(&router, "GET", "/v1/orgs/acme/state", &bearer(ADMIN)).await;
        assert_eq!(by, "service:admin|service:admin");
        assert_eq!(whoamis(), 1, "only the secret with no id asks");
        assert_eq!(hits.load(Ordering::SeqCst), 5);
    }

    /// P13.10 D5: a failed `whoami` refuses the request, and a data 404 tells a service to mint a
    /// secret or create the key, not to add a member.
    #[tokio::test]
    async fn p1310_a_failed_whoami_refuses_and_a_service_404_names_the_key() {
        let authority = Arc::new(Authority {
            unknown: vec!["service:integrations"],
            ..Authority::default()
        });
        let (router, hits) = kernel_app(roster(), Arc::clone(&authority)).await;
        let schema = "/v1/org-document/schema";
        let (status, _, body) = send(&router, "GET", schema, &service_bearer("integrations")).await;
        assert_eq!(status, 404, "{body}");
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        let authn = enforcing("", Arc::clone(&authority) as _)
            .await
            .with_authority(authority, Some(Arc::new(BareKernel)));
        let router = Router::new()
            .route(
                "/v1/orgs/{org}/tables",
                any(|| async { StatusCode::NOT_FOUND }),
            )
            .route_layer(from_fn_with_state(Arc::new(authn), authenticate));
        let (status, _, body) = send(
            &router,
            "GET",
            "/v1/orgs/acme/tables",
            &service_bearer("integrations"),
        )
        .await;
        assert_eq!(status, 404);
        assert!(body.contains("Mint a new secret"), "{body}");
        assert!(!body.contains("member set"), "{body}");
    }

    #[test]
    fn class_stair_by_names_the_hosted_mcp_server_of_a_checked_delegated_caller() {
        let person = Principal::user("ana", false).unwrap();
        assert_eq!(by_of(&person), "user:ana");
        let delegated = Principal::delegated("ana", false).unwrap();
        assert_eq!(by_of(&delegated), "user:ana");
        assert_eq!(by_of(&delegated.hosted()), "user:ana via hosted_mcp");
    }

    /// V9 (PD13): a deploy key of `acme` reaches the five rows with `Stair-By` = its principal,
    /// and gets 403 everywhere else, asking no authority.
    #[tokio::test]
    async fn deploy_class_admits_the_five_routes_only() {
        let client = crate::auth::fixture::with_deploy_key(crate::auth::fixture::roster())
            .ready_client()
            .await;
        let authority = Arc::new(Authority::default());
        let authn = crate::auth::fixture::enforcing_with(
            client,
            "",
            Arc::clone(&authority) as Arc<dyn stair_table::OrgAuthority>,
        )
        .await;
        let (router, hits) = app(Arc::new(authn));
        let token = crate::auth::fixture::deploy_token("web", "acme");
        let admitted = [
            ("GET", "/v1/orgs/acme/config"),
            ("PUT", "/v1/orgs/acme/config"),
            ("POST", "/v1/orgs/acme/plan"),
            ("GET", "/v1/orgs/acme/state"),
            ("GET", "/v1/org-document/schema"),
        ];
        for (method, uri) in admitted {
            let (status, _, body) = send(&router, method, uri, &bearer(&token)).await;
            assert_eq!(status, 200, "{method} {uri}: {body}");
            assert_eq!(body, "deploy:web|deploy:web", "{method} {uri}");
        }
        let refused = [
            ("DELETE", "/v1/orgs/acme/config"),
            ("GET", "/v1/orgs/acme/tables"),
            ("POST", "/v1/orgs/acme/tables/orders/retire"),
            ("GET", "/v1/orgs/acme/service-tokens"),
            ("POST", "/v1/orgs/acme/deploy-keys"),
            ("PUT", "/v1/orgs/acme/app"),
            ("GET", "/v1/orgs/beta/config"),
        ];
        for (method, uri) in refused {
            let (status, _, body) = send(&router, method, uri, &bearer(&token)).await;
            assert_eq!(status, 403, "{method} {uri}: {body}");
        }
        let mut create = bearer(&token);
        create.push(("if-none-match", "*".to_owned()));
        let (status, _, _) = send(&router, "PUT", "/v1/orgs/acme/config", &create).await;
        assert_eq!(status, 403, "creating an org is not a deploy route");
        assert_eq!(hits.load(Ordering::SeqCst), admitted.len());
        assert_eq!(authority.asked(), 0, "a deploy key asks no authority");
    }

    // V27
    #[tokio::test]
    async fn purge_output_route_is_org_admin_and_a_deploy_key_gets_403() {
        assert_eq!(
            class_of(
                "/v1/orgs/{org}/materialized-views/{name}/purge",
                &Method::POST,
                None,
                &HeaderMap::new(),
                &[]
            ),
            Some(RouteClass::OrgAdmin)
        );
        let client = crate::auth::fixture::with_deploy_key(crate::auth::fixture::roster())
            .ready_client()
            .await;
        let authority = Arc::new(Authority::default());
        let authn = crate::auth::fixture::enforcing_with(
            client,
            "",
            Arc::clone(&authority) as Arc<dyn stair_table::OrgAuthority>,
        )
        .await;
        let (router, _) = app(Arc::new(authn));
        let token = crate::auth::fixture::deploy_token("web", "acme");

        let (status, _, body) = send(
            &router,
            "POST",
            "/v1/orgs/acme/materialized-views/totals/purge",
            &bearer(&token),
        )
        .await;

        assert_eq!(status, 403, "{body}");
    }

    /// P12.48 ST10, V15: an org admin, a superadmin and the admin token pass. A member, a deploy
    /// key, a hosted session and an API key are refused, the key also when it holds the org
    /// admin role: the runtime key is one.
    #[tokio::test]
    async fn give_back_is_for_an_org_admin_and_never_a_key() {
        let control = with_deploy_key(roster());
        let access_admin = bearer(&mint_access_token(&control, 1, "user:ana", None));
        let mut roles = authority();
        roles.roles.insert("service:integrations", OrgRole::Admin);
        let authn = Arc::new(
            enforcing_with(
                control.ready_client().await,
                "user:root,service:boss",
                Arc::new(roles),
            )
            .await,
        );
        let (router, hits) = app(authn);
        let uri = "/v1/orgs/acme/synced-tables/orders/give-back";
        assert_eq!(
            class_of(GIVE_BACK_PATH, &Method::POST, None, &HeaderMap::new(), &[]),
            Some(RouteClass::OrgAdmin)
        );

        let refused = [
            ("member", bearer(&issuer_token("bob")), 403),
            ("writer member", bearer(&issuer_token("cy")), 403),
            ("non-member", bearer(&issuer_token("eve")), 404),
            (
                "API key with the admin role",
                service_bearer("integrations"),
                403,
            ),
            ("deploy key", bearer(&deploy_token("web", "acme")), 403),
            // No kernel here, so no delegated credential authenticates. With the kernel,
            // `edition::check` refuses every `OrgAdmin` route for one.
            ("hosted session", bearer(&delegated_token("ana")), 401),
            ("no credential", vec![], 401),
        ];
        for (who, headers, expected) in refused {
            let (status, _, body) = send(&router, "POST", uri, &headers).await;
            assert_eq!(status, expected, "{who}: {body}");
        }
        assert_eq!(hits.load(Ordering::SeqCst), 0, "none reached the handler");

        let admitted = [
            ("org admin", bearer(&issuer_token("ana"))),
            ("org admin's access token", access_admin),
            ("superadmin", bearer(&issuer_token("root"))),
            ("superadmin service", bearer(&global_token("boss"))),
            ("admin token", bearer(ADMIN)),
        ];
        for (who, headers) in &admitted {
            let (status, _, body) = send(&router, "POST", uri, headers).await;
            assert_eq!(status, 200, "{who}: {body}");
        }
        assert_eq!(hits.load(Ordering::SeqCst), admitted.len());
    }

    const METHODS: [&str; 4] = ["GET", "PUT", "POST", "DELETE"];

    // V12
    #[tokio::test]
    async fn access_class_a_token_is_its_person_and_never_a_superadmin() {
        let control = roster();
        let people = ["ana", "bob", "eve", "root"];
        let tokens: Vec<_> = (1..)
            .zip(people)
            .map(|(number, sub)| {
                let user = format!("user:{sub}");
                bearer(&mint_access_token(&control, number, &user, None))
            })
            .collect();
        let authn = Arc::new(
            enforcing_with(
                control.ready_client().await,
                "user:root",
                Arc::new(authority()),
            )
            .await,
        );
        let (router, _) = app(Arc::clone(&authn));
        let same = [
            ("GET", "/v1/orgs/acme/tables"),
            ("GET", "/v1/orgs/acme/whoami"),
            ("GET", "/v1/orgs/acme/config"),
            ("GET", "/v1/orgs/acme/state"),
            ("GET", "/v1/org-document/schema"),
            ("POST", "/v1/orgs"),
            ("GET", "/v1/orgs?organization=wos_1"),
            ("GET", "/v1/orgs?creator=me"),
            ("GET", "/v1/orgs"),
            ("POST", "/v1/orgs/acme/service-tokens"),
            ("POST", "/v1/service-tokens"),
            ("POST", "/v1/orgs/acme/datasets/agent_scratch/tables"),
            ("DELETE", "/v1/orgs/acme"),
        ];
        // admin, member, stranger
        for (sub, token) in people.iter().zip(&tokens).take(3) {
            let sign_in = bearer(&issuer_token(sub));
            for (method, uri) in same {
                let signed = send(&router, method, uri, &sign_in).await.0;
                let tokened = send(&router, method, uri, token).await.0;
                assert_eq!(tokened, signed, "{sub} {method} {uri}");
            }
            let uri = ACCESS_TOKENS_PATH;
            assert_eq!(send(&router, "GET", uri, &sign_in).await.0, 200, "{sub}");
            assert_eq!(send(&router, "GET", uri, token).await.0, 403, "{sub}");
        }
        let (sign_in, token) = (bearer(&issuer_token("root")), &tokens[3]);
        for (uri, tokened) in [
            ("/v1/orgs", 403),
            ("/v1/service-tokens", 403),
            ("/v1/orgs/acme/state", 404),
        ] {
            assert_eq!(send(&router, "GET", uri, &sign_in).await.0, 200, "{uri}");
            assert_eq!(send(&router, "GET", uri, token).await.0, tokened, "{uri}");
        }
        let whoami = Router::new()
            .route(
                WHOAMI_PATH,
                any(|Extension(caller): Extension<Principal>| async move {
                    format!("{} {}", caller.principal, caller.superadmin)
                }),
            )
            .route_layer(from_fn_with_state(authn, authenticate));
        let (_, _, body) = send(&whoami, "GET", "/v1/orgs/acme/whoami", token).await;
        assert_eq!(body, "user:root false");
    }

    // V13
    #[tokio::test]
    async fn access_class_a_project_token_reaches_its_project_only() {
        let control = roster();
        let token = bearer(&mint_access_token(&control, 1, "user:ana", Some("acme")));
        let authority = Arc::new(authority());
        let authn = enforcing_with(
            control.ready_client().await,
            "",
            Arc::clone(&authority) as Arc<dyn stair_table::OrgAuthority>,
        )
        .await;
        let (router, hits) = app(Arc::new(authn));
        let sign_in = bearer(&issuer_token("ana"));
        let mut named = token.clone();
        named.push((ORG_HEADER, "acme".to_owned()));
        for (path, class) in ROUTE_CLASSES {
            if *class == RouteClass::Open {
                continue;
            }
            for method in METHODS {
                if path.contains("{org}") {
                    let before = (hits.load(Ordering::SeqCst), authority.asked());
                    let other = uri_of(path, "beta");
                    let status = send(&router, method, &other, &named).await.0;
                    assert_eq!(status, 404, "{method} {other}");
                    let after = (hits.load(Ordering::SeqCst), authority.asked());
                    assert_eq!(after, before, "{method} {other}");

                    let own = uri_of(path, "acme");
                    let signed = send(&router, method, &own, &sign_in).await.0;
                    let tokened = send(&router, method, &own, &token).await.0;
                    assert_eq!(tokened, signed, "{method} {own}");
                } else {
                    // A limited token may still ask who it is.
                    let want = if *class == RouteClass::Schema || *path == IDENTITY_PATH {
                        200
                    } else {
                        403
                    };
                    let uri = uri_of(path, "acme");
                    for headers in [&token, &named] {
                        let status = send(&router, method, &uri, headers).await.0;
                        assert_eq!(status, want, "{method} {uri}");
                    }
                }
            }
        }
        for (uri, want) in [
            ("/v1/orgs?creator=me", 200),
            ("/v1/orgs?organization=wos_1", 403),
        ] {
            assert_eq!(send(&router, "GET", uri, &named).await.0, want, "{uri}");
        }
    }

    /// D11: the project list asks no org but a project token's own.
    #[tokio::test]
    async fn access_class_a_project_tokens_roles_end_at_its_project() {
        let control = roster();
        let limited = bearer(&mint_access_token(&control, 1, "user:ana", Some("acme")));
        let unlimited = bearer(&mint_access_token(&control, 2, "user:ana", None));
        let authority = Arc::new(authority());
        let authn = enforcing_with(
            control.ready_client().await,
            "",
            Arc::clone(&authority) as Arc<dyn stair_table::OrgAuthority>,
        )
        .await;
        let probe = any(
            |Extension(ProjectRoles(roles)): Extension<ProjectRoles>,
             Extension(caller): Extension<Principal>| async move {
                let mut answers = Vec::new();
                for org in ["acme", "beta"] {
                    let role = roles.role(org, &caller).await.unwrap().is_some();
                    let listed = roles.listed(org, &caller).await.unwrap().is_some();
                    answers.push(format!("{org} {role} {listed}"));
                }
                answers.join(", ")
            },
        );
        let router = Router::new()
            .route(ORGS_PATH, probe)
            .route_layer(from_fn_with_state(Arc::new(authn), authenticate));
        let uri = "/v1/orgs?creator=me";
        let (_, _, body) = send(&router, "GET", uri, &limited).await;
        assert_eq!(body, "acme true true, beta false false");
        assert_eq!(authority.asked(), 2);
        let (_, _, body) = send(&router, "GET", uri, &unlimited).await;
        assert_eq!(body, "acme true true, beta true true");
    }

    // V14
    #[tokio::test]
    async fn access_class_each_credential_on_the_token_paths_and_the_own_list() {
        let control = with_deploy_key(roster());
        let access = bearer(&mint_access_token(&control, 1, "user:ana", None));
        let project = bearer(&mint_access_token(&control, 2, "user:ana", Some("acme")));
        let authn = enforcing_with(
            control.ready_client().await,
            "user:root,service:boss",
            Arc::new(authority()),
        )
        .await;
        let (router, hits) = app(Arc::new(authn));
        // Another project's data answers as it does to a non-member, not as a missing table.
        let (status, _, body) = send(&router, "GET", "/v1/orgs/beta/tables", &project).await;
        assert_eq!(status, 404);
        assert!(body.contains("user:ana has no access"), "{body}");
        // (who, headers, the token paths, `?creator=me`)
        let cases = [
            ("none", vec![], 401, 401),
            ("sign-in", bearer(&issuer_token("ana")), 200, 200),
            ("superadmin", bearer(&issuer_token("root")), 200, 200),
            ("access token", access, 403, 200),
            ("project token", project, 403, 200),
            ("delegated", bearer(&delegated_token("ana")), 401, 401),
            ("agent", bearer("stair-agent.bot.1.ab"), 401, 401),
            (
                "service, no org",
                bearer(&service_token("integrations", "acme")),
                401,
                401,
            ),
            ("service", service_bearer("integrations"), 403, 403),
            ("global service", bearer(&global_token("boss")), 403, 200),
            ("deploy key", bearer(&deploy_token("web", "acme")), 403, 403),
            ("admin token", bearer(ADMIN), 403, 403),
        ];
        let requests = [
            ("POST", ACCESS_TOKENS_PATH),
            ("GET", ACCESS_TOKENS_PATH),
            ("DELETE", "/v1/access-tokens/x1"),
            ("GET", "/v1/orgs?creator=me"),
        ];
        for (who, headers, tokens, own) in cases {
            for (method, uri) in requests {
                let want = if uri.starts_with(ORGS_PATH) {
                    own
                } else {
                    tokens
                };
                let before = hits.load(Ordering::SeqCst);
                let status = send(&router, method, uri, &headers).await.0;
                assert_eq!(status, want, "{who} {method} {uri}");
                let reached = hits.load(Ordering::SeqCst) - before;
                assert_eq!(
                    reached,
                    usize::from(want == 200),
                    "{who} {method} {uri}: handler reached"
                );
            }
        }
    }

    #[derive(Clone, Default)]
    struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // V21
    #[tokio::test]
    async fn access_class_each_request_with_a_token_leaves_one_line() {
        let control = roster();
        let token = mint_access_token(&control, 1, "user:ana", Some("acme"));
        let authn = enforcing_with(control.ready_client().await, "", Arc::new(authority())).await;
        let started = Arc::new(Notify::new());
        let waiting = Arc::clone(&started);
        let router = Router::new()
            .route("/v1/orgs/{org}/tables", any(|| async {}))
            .route(ORGS_PATH, any(|| async {}))
            .route(
                "/v1/orgs/{org}/statements",
                any(move || {
                    waiting.notify_one();
                    std::future::pending::<()>()
                }),
            )
            .route_layer(from_fn_with_state(Arc::new(authn), authenticate));
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let _capture = tracing::subscriber::set_default(subscriber);

        let headers = bearer(&token);
        for (method, uri, want) in [
            ("GET", "/v1/orgs/acme/tables", 200),
            ("POST", "/v1/orgs", 403),
            ("GET", "/v1/orgs/beta/tables", 404),
        ] {
            assert_eq!(send(&router, method, uri, &headers).await.0, want, "{uri}");
        }
        tokio::select! {
            _ = send(&router, "GET", "/v1/orgs/acme/statements", &headers) => {
                panic!("the handler never answers")
            }
            () = started.notified() => {}
        }
        let wrong = format!("{}{}", &token[..token.len() - 64], "0".repeat(64));
        let uri = "/v1/orgs/acme/tables";
        assert_eq!(send(&router, "GET", uri, &bearer(&wrong)).await.0, 401);

        let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let lines: Vec<_> = text
            .lines()
            .filter(|line| line.contains("access token request"))
            .collect();
        let wanted = [
            ("GET", "/v1/orgs/{org}/tables", r#"Some("acme")"#, "200"),
            ("POST", "/v1/orgs", "None", "403"),
            ("GET", "/v1/orgs/{org}/tables", r#"Some("beta")"#, "404"),
            (
                "GET",
                "/v1/orgs/{org}/statements",
                r#"Some("acme")"#,
                "aborted",
            ),
        ];
        assert_eq!(lines.len(), wanted.len(), "{text}");
        for (line, (method, route, project, status)) in lines.iter().zip(wanted) {
            let fields = format!(
                r#"id=00000000-0000-0000-0000-000000000001 person=user:ana method={method} route={route} project={project} status="{status}""#
            );
            assert!(line.ends_with(&fields), "{line}");
        }
        for secret in [&token[token.len() - 64..], &wrong[wrong.len() - 64..]] {
            assert!(!text.contains(secret), "{text}");
        }
    }

    // V22
    #[tokio::test]
    async fn access_class_off_refuses_both_new_classes() {
        let (router, hits) = off_app();
        for (method, uri) in [
            ("GET", "/v1/orgs?creator=me"),
            ("POST", ACCESS_TOKENS_PATH),
            ("GET", ACCESS_TOKENS_PATH),
            ("DELETE", "/v1/access-tokens/x1"),
        ] {
            let (status, _, body) = send(&router, method, uri, &bearer(ADMIN)).await;
            assert_eq!(status, 403, "{method} {uri}");
            assert!(body.contains("STAIR_AUTH_MODE=enforce"), "{body}");
        }
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }
}
