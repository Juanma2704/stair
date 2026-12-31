// SPDX-License-Identifier: Apache-2.0
//! Service-token routes (P12.44 PD8): an admin mints, lists and revokes through the Table API,
//! which asks the controller. The secret shows once, in the mint reply.

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, post};
use serde_json::{Value, json};
use stair_control::pb::control::{
    ListServiceTokensRequest, MintServiceTokenRequest, RevokeServiceTokenRequest,
};
use stair_table::{OrgId, Principal, SourceId, TableError};
use tonic::{Code, Status};

use crate::Controller;
use crate::auth::classed;
use crate::rest::error::error_json;
use crate::rest::path_segment;
use crate::rest::reply::JSON_CONTENT_TYPE;

pub(crate) const ORG_TOKENS: &str = "/v1/orgs/{org}/service-tokens";
pub(crate) const ORG_TOKEN: &str = "/v1/orgs/{org}/service-tokens/{id}";
pub(crate) const GLOBAL_TOKENS: &str = "/v1/service-tokens";
pub(crate) const GLOBAL_TOKEN: &str = "/v1/service-tokens/{id}";
/// Deploy keys of one org (P19.3 PD12): the same RPCs with kind `deploy`.
pub(crate) const DEPLOY_KEYS: &str = "/v1/orgs/{org}/deploy-keys";
pub(crate) const DEPLOY_KEY: &str = "/v1/orgs/{org}/deploy-keys/{id}";

/// A source principal's token name: `src-<source id>` (P14.6 E4).
pub(crate) const SOURCE_PREFIX: &str = "src-";
/// A mint body is one short name and, for an org token, its role.
const MINT_BODY_BYTES: usize = 1024;
/// The roles an org token may carry (PD21).
const ROLES: [&str; 3] = ["admin", "writer", "reader"];

/// Which rows a route reads and writes: service tokens, or deploy keys (P19.3 PD12).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Service,
    Deploy,
}

impl Kind {
    /// The kind sent on every call, so neither route revokes the other kind.
    fn wire(self) -> Option<String> {
        Some(
            match self {
                Kind::Service => "service",
                Kind::Deploy => "deploy",
            }
            .to_owned(),
        )
    }
}

/// The global-token and deploy-key routes, the same in every build. The route layer admitted
/// the caller by class: an org `Admin` or a superadmin for the org paths, a superadmin for the
/// global ones (§ 4.5).
pub(crate) fn routes(control: Controller) -> Router {
    let router = classed(
        Router::new(),
        GLOBAL_TOKENS,
        post(mint_global).get(list_global),
    );
    let router = classed(router, GLOBAL_TOKEN, delete(revoke_global));
    let router = classed(router, DEPLOY_KEYS, post(mint_deploy).get(list_deploy));
    classed(router, DEPLOY_KEY, delete(revoke_deploy)).with_state(control)
}

/// The three org token routes of a build with no API keys (P13.10 PD2). With keys,
/// `api_keys::routes` serves these paths instead.
pub(crate) fn org_routes(control: Controller) -> Router {
    let router = classed(Router::new(), ORG_TOKENS, post(mint_org).get(list_org));
    classed(router, ORG_TOKEN, delete(revoke_org)).with_state(control)
}

async fn mint_org(
    State(control): State<Controller>,
    Path(org): Path<String>,
    body: Bytes,
) -> Response {
    mint(control, Some(org), &body, Kind::Service).await
}

async fn mint_global(State(control): State<Controller>, body: Bytes) -> Response {
    mint(control, None, &body, Kind::Service).await
}

async fn mint_deploy(
    State(control): State<Controller>,
    Path(org): Path<String>,
    body: Bytes,
) -> Response {
    mint(control, Some(org), &body, Kind::Deploy).await
}

async fn list_org(State(control): State<Controller>, Path(org): Path<String>) -> Response {
    list(control, Some(org), Kind::Service).await
}

async fn list_global(State(control): State<Controller>) -> Response {
    list(control, None, Kind::Service).await
}

async fn list_deploy(State(control): State<Controller>, Path(org): Path<String>) -> Response {
    list(control, Some(org), Kind::Deploy).await
}

async fn revoke_org(
    State(control): State<Controller>,
    Path((org, id)): Path<(String, String)>,
) -> Response {
    revoke(control, Some(org), id, Kind::Service).await
}

async fn revoke_global(State(control): State<Controller>, Path(id): Path<String>) -> Response {
    revoke(control, None, id, Kind::Service).await
}

async fn revoke_deploy(
    State(control): State<Controller>,
    Path((org, id)): Path<(String, String)>,
) -> Response {
    revoke(control, Some(org), id, Kind::Deploy).await
}

/// The org of an org path, or `None` for a global one.
fn scope(org: Option<String>) -> Result<Option<String>, TableError> {
    org.map(path_segment).transpose()
}

pub(crate) fn not_found_org() -> Response {
    failure(
        StatusCode::NOT_FOUND,
        "not_found",
        "The organization was not found.",
    )
}

/// `{"name": "<name>", "role": "<role>"}` for an org token, `{"name": "<name>"}` for a global one
/// or a deploy key, and nothing else, with a name the Table API will accept at login (PD21).
/// `Err` is the refusal's code: `reserved_name` for a `src-` name (P14.6 E4), which only the
/// source routes mint, else `invalid_record`.
fn mint_body(body: &[u8], org: bool, kind: Kind) -> Result<(String, Option<String>), &'static str> {
    const SHAPE: &str = "invalid_record";
    if body.len() > MINT_BODY_BYTES {
        return Err(SHAPE);
    }
    let Ok(Value::Object(object)) = serde_json::from_slice(body) else {
        return Err(SHAPE);
    };
    let name = object.get("name").and_then(Value::as_str).ok_or(SHAPE)?;
    let role = match (kind, org, object.get("role")) {
        (Kind::Service, true, Some(Value::String(role))) if ROLES.contains(&role.as_str()) => {
            Some(role.clone())
        }
        (Kind::Service, false, None) | (Kind::Deploy, true, None) => None,
        _ => return Err(SHAPE),
    };
    let fields = 1 + usize::from(role.is_some());
    if object.len() != fields || Principal::service(name, false).is_none() {
        return Err(SHAPE);
    }
    if name.starts_with(SOURCE_PREFIX) {
        return Err("reserved_name");
    }
    Ok((name.to_owned(), role))
}

/// The name and role of an org token's mint body. `Err` is the code [`org_body_refusal`] answers.
pub(crate) fn org_mint_body(body: &[u8]) -> Result<(String, String), &'static str> {
    let (name, role) = mint_body(body, true, Kind::Service)?;
    // `mint_body` takes no org service token without a role.
    Ok((name, role.ok_or("invalid_record")?))
}

/// The 400 of an org token's mint body.
pub(crate) fn org_body_refusal(code: &str) -> Response {
    refused_body(code, Kind::Service)
}

fn refused_body(code: &str, kind: Kind) -> Response {
    let message = match (code, kind) {
        ("reserved_name", _) => "Names starting src- belong to sources; pick another name.",
        (_, Kind::Service) => {
            "The body must be {\"name\": \"<service name>\", \"role\": \"admin\" | \"writer\" | \"reader\"}, without role for a global token."
        }
        (_, Kind::Deploy) => "The body must be {\"name\": \"<key name>\"}.",
    };
    failure(StatusCode::BAD_REQUEST, code, message)
}

async fn mint(mut control: Controller, org: Option<String>, body: &[u8], kind: Kind) -> Response {
    let Ok(org) = scope(org) else {
        return not_found_org();
    };
    let (name, role) = match mint_body(body, org.is_some(), kind) {
        Ok(fields) => fields,
        Err(code) => return refused_body(code, kind),
    };
    match control
        .mint_service_token(MintServiceTokenRequest {
            org_id: org,
            name,
            role,
            kind: kind.wire(),
            key_id: None,
            max_live: None,
        })
        .await
    {
        Ok(reply) => {
            let reply = reply.into_inner();
            json_response(
                StatusCode::CREATED,
                json!({"id": reply.id, "token": reply.token}),
            )
        }
        Err(status) => refused(&status),
    }
}

async fn list(mut control: Controller, org: Option<String>, kind: Kind) -> Response {
    let Ok(org) = scope(org) else {
        return not_found_org();
    };
    match control
        .list_service_tokens(ListServiceTokensRequest {
            org_id: org,
            kind: kind.wire(),
        })
        .await
    {
        Ok(reply) => {
            let tokens: Vec<Value> = reply
                .into_inner()
                .tokens
                .into_iter()
                .map(|token| json!({"id": token.id, "name": token.name}))
                .collect();
            json_response(StatusCode::OK, json!({"tokens": tokens}))
        }
        Err(status) => refused(&status),
    }
}

/// The controller revokes by id alone, so the id must first be one of this scope's tokens: an
/// admin of one org never revokes the token of another.
async fn revoke(mut control: Controller, org: Option<String>, id: String, kind: Kind) -> Response {
    let Ok(org) = scope(org) else {
        return not_found_org();
    };
    let listed = match control
        .list_service_tokens(ListServiceTokensRequest {
            org_id: org,
            kind: kind.wire(),
        })
        .await
    {
        Ok(reply) => reply.into_inner().tokens,
        Err(status) => return refused(&status),
    };
    if !listed.iter().any(|token| token.id == id) {
        return not_found_token();
    }
    match control
        .revoke_service_token(RevokeServiceTokenRequest {
            id,
            kind: kind.wire(),
        })
        .await
    {
        Ok(reply) if reply.get_ref().revoked => StatusCode::NO_CONTENT.into_response(),
        Ok(_) => not_found_token(),
        Err(status) => refused(&status),
    }
}

/// Source `id`'s token name, `src-<id>`; its principal is `service:` and this name.
pub(crate) fn source_token_name(id: &SourceId) -> String {
    format!("{SOURCE_PREFIX}{}", id.as_str())
}

/// Revokes every service token of `org` named `src-<id>`.
pub(crate) async fn revoke_source_tokens(
    control: &mut Controller,
    org: &OrgId,
    id: &SourceId,
) -> Result<(), TableError> {
    let name = source_token_name(id);
    let listed = control
        .list_service_tokens(ListServiceTokensRequest {
            org_id: Some(org.as_str().to_owned()),
            kind: Kind::Service.wire(),
        })
        .await
        .map_err(source_call)?
        .into_inner()
        .tokens;
    for token in listed.into_iter().filter(|token| token.name == name) {
        control
            .revoke_service_token(RevokeServiceTokenRequest {
                id: token.id,
                kind: Kind::Service.wire(),
            })
            .await
            .map_err(source_call)?;
    }
    Ok(())
}

/// The source principal's one token (architecture E3): its earlier tokens revoked, then one
/// minted with role `writer`. Called only from `org_config::source`; the caller seals it.
pub(crate) async fn mint_source_token(
    control: &mut Controller,
    org: &OrgId,
    id: &SourceId,
) -> Result<String, TableError> {
    revoke_source_tokens(control, org, id).await?;
    let reply = control
        .mint_service_token(MintServiceTokenRequest {
            org_id: Some(org.as_str().to_owned()),
            name: source_token_name(id),
            role: Some("writer".to_owned()),
            kind: Kind::Service.wire(),
            key_id: None,
            max_live: None,
        })
        .await
        .map_err(source_call)?;
    Ok(reply.into_inner().token)
}

/// A failed token call of a source route: a resend finishes the step (architecture E3).
fn source_call(status: Status) -> TableError {
    tracing::warn!(code = ?status.code(), "the controller failed a source token call");
    TableError::Unavailable {
        retry_after: std::time::Duration::from_secs(1),
    }
}

pub(crate) fn not_found_token() -> Response {
    failure(
        StatusCode::NOT_FOUND,
        "not_found",
        "The service token was not found.",
    )
}

/// A controller refusal in the error envelope. The controller's message never reaches the client.
pub(crate) fn refused(status: &Status) -> Response {
    match status.code() {
        Code::InvalidArgument => failure(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The controller refused the request.",
        ),
        Code::NotFound => not_found_token(),
        Code::Unavailable | Code::DeadlineExceeded => controller_unavailable(),
        code => {
            tracing::error!(?code, "the controller failed a service-token call");
            failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "Internal error.",
            )
        }
    }
}

/// The 503 of a controller that cannot serve the call now, with its `Retry-After`.
pub(crate) fn controller_unavailable() -> Response {
    let mut response = failure(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "The controller is unavailable.",
    );
    response
        .headers_mut()
        .insert("Retry-After", axum::http::HeaderValue::from_static("1"));
    response
}

pub(crate) fn failure(status: StatusCode, code: &str, message: &str) -> Response {
    let body = error_json(
        code,
        message,
        None,
        "Fix the request and send it again.",
        "no",
        None,
    );
    json_response(status, body)
}

/// Every reply is `no-store`: a mint reply holds the only copy of a secret.
pub(crate) fn json_response(status: StatusCode, body: impl ToString) -> Response {
    (
        status,
        [
            ("Content-Type", JSON_CONTENT_TYPE),
            ("Cache-Control", "no-store"),
        ],
        body.to_string(),
    )
        .into_response()
}

#[cfg(any(test, feature = "test-util"))]
pub mod fake {
    //! A fake `StairControl` that holds service tokens like the controller does: it mints,
    //! lists and revokes them and serves their hashes. Role and query-token calls answer a fixed
    //! text and count. It creates, lists, revokes and looks up access tokens. Every other call is
    //! `Unimplemented`.

    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{SystemTime, UNIX_EPOCH};

    use sha2::{Digest, Sha256};
    use stair_control::pb;
    use stair_control::pb::control::stair_control_server::{StairControl, StairControlServer};
    use stair_control::pb::control::{
        AccessTokenInfo, CreateAccessTokenRequest, CreateAccessTokenResponse,
        GetAccessTokenRequest, GetAccessTokenResponse, ListAccessTokensRequest,
        ListAccessTokensResponse, RevokeAccessTokenRequest, RevokeAccessTokenResponse,
    };
    use stair_control::pb::control::{
        GetQueryTokenRequest, GetQueryTokenResponse, GetRoleCredentialRequest,
        GetRoleCredentialResponse, ListServiceTokensRequest, ListServiceTokensResponse,
        ListTokenHashesRequest, ListTokenHashesResponse, MintServiceTokenRequest,
        MintServiceTokenResponse, RevokeServiceTokenRequest, RevokeServiceTokenResponse,
        ServiceHash, ServiceTokenInfo,
    };
    use stair_control::{Credential, CredentialClient};
    use tokio::net::TcpListener;
    use tokio::sync::watch;
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tokio_util::sync::CancellationToken;
    use tonic::transport::{Channel, Endpoint, Server};
    use tonic::{Code, Request, Response, Status};

    #[derive(Clone)]
    struct Row {
        id: String,
        org: Option<String>,
        name: String,
        secret: String,
        role: Option<String>,
        kind: String,
        key_id: Option<String>,
    }

    /// How `mint_service_token` behaves.
    #[derive(Clone, Copy, Default, PartialEq, Eq)]
    pub enum Mint {
        #[default]
        Served,
        /// Answers the code and stores nothing.
        Refused(Code),
        /// Stores the secret, then answers `Unavailable`.
        ReplyLost,
        /// A controller that predates `key_id` and `max_live`: it drops both.
        Older,
    }

    /// The kind a request names; absent means `service`, as the controller reads it.
    fn kind_of(kind: Option<String>) -> String {
        kind.unwrap_or_else(|| "service".to_owned())
    }

    /// One access-token row: what the list shows, and what a lookup answers.
    struct AccessRow {
        name: String,
        created_at: i64,
        held: GetAccessTokenResponse,
    }

    #[derive(Clone, Default)]
    pub struct FakeControl {
        services: Arc<Mutex<Vec<Row>>>,
        /// Rows ever stored, so an id is never used twice.
        stored: Arc<AtomicUsize>,
        mint: Arc<Mutex<Mint>>,
        mint_calls: Arc<AtomicUsize>,
        /// `true` holds every mint.
        mint_gate: Arc<watch::Sender<bool>>,
        role_calls: Arc<AtomicUsize>,
        query_calls: Arc<AtomicUsize>,
        access_rows: Arc<Mutex<HashMap<String, AccessRow>>>,
        /// Create, list and revoke calls.
        access_calls: Arc<AtomicUsize>,
        /// The code every create, list and revoke answers, while set.
        access_call_failure: Arc<Mutex<Option<Code>>>,
        access_lookups: Arc<AtomicUsize>,
        /// The code every access-token lookup answers, while set.
        access_lookup_failure: Arc<Mutex<Option<Code>>>,
        /// `true` holds every access-token lookup.
        access_lookup_gate: Arc<watch::Sender<bool>>,
    }

    impl FakeControl {
        /// Holds the row of access token `id`, as if created earlier.
        pub fn add_access_token(
            &self,
            id: &str,
            person: &str,
            secret: &str,
            project: Option<&str>,
            expires_at: i64,
        ) {
            self.access_rows.lock().expect("access rows").insert(
                id.to_owned(),
                AccessRow {
                    name: "seeded".to_owned(),
                    created_at: 0,
                    held: GetAccessTokenResponse {
                        person: person.to_owned(),
                        sha256: Sha256::digest(secret.as_bytes()).to_vec(),
                        project: project.map(str::to_owned),
                        expires_at,
                    },
                },
            );
        }

        pub fn access_calls(&self) -> usize {
            self.access_calls.load(Ordering::SeqCst)
        }

        pub fn fail_access_calls(&self, code: Option<Code>) {
            *self
                .access_call_failure
                .lock()
                .expect("access call failure") = code;
        }

        /// Counts a create, list or revoke and fails it while the switch is set. Returns its
        /// number.
        fn access_call(&self) -> Result<usize, Status> {
            let number = self.access_calls.fetch_add(1, Ordering::SeqCst);
            match *self
                .access_call_failure
                .lock()
                .expect("access call failure")
            {
                Some(code) => Err(Status::new(code, "fake detail")),
                None => Ok(number),
            }
        }

        pub fn remove_access_token(&self, id: &str) {
            self.access_rows.lock().expect("access rows").remove(id);
        }

        pub fn access_lookups(&self) -> usize {
            self.access_lookups.load(Ordering::SeqCst)
        }

        pub fn fail_access_lookups(&self, code: Option<Code>) {
            *self
                .access_lookup_failure
                .lock()
                .expect("access lookup failure") = code;
        }

        pub fn hold_access_lookups(&self, held: bool) {
            self.access_lookup_gate.send_replace(held);
        }

        /// Lists a service token with a known `secret` and `role`, as if minted earlier.
        pub fn with_service(
            self,
            name: &str,
            org: Option<&str>,
            secret: &str,
            role: Option<&str>,
        ) -> Self {
            self.store(org, name, secret, role, "service", None);
            self
        }

        /// Lists a secret of the API key `key_id`, named `name`, as if minted earlier.
        pub fn with_key_secret(self, name: &str, org: &str, secret: &str, key_id: &str) -> Self {
            self.store(
                Some(org),
                name,
                secret,
                Some("reader"),
                "service",
                Some(key_id),
            );
            self
        }

        /// Lists a deploy key of `org` with a known `secret`, as if minted earlier.
        pub fn with_deploy_key(self, name: &str, org: &str, secret: &str) -> Self {
            self.store(Some(org), name, secret, None, "deploy", None);
            self
        }

        fn store(
            &self,
            org: Option<&str>,
            name: &str,
            secret: &str,
            role: Option<&str>,
            kind: &str,
            key_id: Option<&str>,
        ) {
            let mut services = self.services.lock().expect("services");
            let id = format!("id-{}", self.stored.fetch_add(1, Ordering::SeqCst));
            services.push(Row {
                id,
                org: org.map(str::to_owned),
                name: name.to_owned(),
                secret: secret.to_owned(),
                role: role.map(str::to_owned),
                kind: kind.to_owned(),
                key_id: key_id.map(str::to_owned),
            });
        }

        pub fn set_mint(&self, mint: Mint) {
            *self.mint.lock().expect("mint") = mint;
        }

        pub fn mint_calls(&self) -> usize {
            self.mint_calls.load(Ordering::SeqCst)
        }

        pub fn hold_mints(&self, held: bool) {
            self.mint_gate.send_replace(held);
        }

        /// `(id, name, key_id)` of every row, in mint order.
        pub fn secrets(&self) -> Vec<(String, String, Option<String>)> {
            self.services
                .lock()
                .expect("services")
                .iter()
                .map(|row| (row.id.clone(), row.name.clone(), row.key_id.clone()))
                .collect()
        }

        /// `(org, name, kind)` of every row, in mint order.
        pub fn rows(&self) -> Vec<(Option<String>, String, String)> {
            self.services
                .lock()
                .expect("services")
                .iter()
                .map(|row| (row.org.clone(), row.name.clone(), row.kind.clone()))
                .collect()
        }

        pub fn role_calls(&self) -> usize {
            self.role_calls.load(Ordering::SeqCst)
        }

        pub fn query_calls(&self) -> usize {
            self.query_calls.load(Ordering::SeqCst)
        }

        /// A channel to this fake over a local socket.
        pub async fn channel(&self) -> Channel {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let addr = listener.local_addr().expect("addr");
            let server = StairControlServer::new(self.clone());
            tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(server)
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await;
            });
            Endpoint::from_shared(format!("http://{addr}"))
                .expect("endpoint")
                .connect_lazy()
        }

        /// A credential client of this fake. Its hashes are empty until `first_hashes`.
        pub async fn client(&self) -> CredentialClient {
            CredentialClient::new(self.channel().await, Credential::new("boot".to_owned()))
        }

        /// A client whose hashes were fetched once.
        pub async fn ready_client(&self) -> CredentialClient {
            let client = self.client().await;
            client
                .first_hashes(&CancellationToken::new())
                .await
                .expect("first hashes");
            client
        }
    }

    fn unimplemented<T>(call: &str) -> Result<Response<T>, Status> {
        Err(Status::unimplemented(call.to_owned()))
    }

    #[tonic::async_trait]
    impl StairControl for FakeControl {
        type SubscribeStream = ReceiverStream<Result<pb::catalog::CatalogEvent, Status>>;

        async fn get_role_credential(
            &self,
            request: Request<GetRoleCredentialRequest>,
        ) -> Result<Response<GetRoleCredentialResponse>, Status> {
            self.role_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(GetRoleCredentialResponse {
                password: format!("pw-{}", request.into_inner().role),
            }))
        }

        async fn get_query_token(
            &self,
            request: Request<GetQueryTokenRequest>,
        ) -> Result<Response<GetQueryTokenResponse>, Status> {
            self.query_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(GetQueryTokenResponse {
                token: format!("qt-{}", request.into_inner().org_id),
            }))
        }

        async fn get_runtime_key(
            &self,
            _: Request<pb::control::GetRuntimeKeyRequest>,
        ) -> Result<Response<pb::control::GetRuntimeKeyResponse>, Status> {
            unimplemented("get_runtime_key")
        }

        async fn list_token_hashes(
            &self,
            _request: Request<ListTokenHashesRequest>,
        ) -> Result<Response<ListTokenHashesResponse>, Status> {
            let service = self
                .services
                .lock()
                .expect("services")
                .iter()
                .map(|row| ServiceHash {
                    key_id: row.key_id.clone(),
                    id: row.id.clone(),
                    org_id: row.org.clone(),
                    name: row.name.clone(),
                    sha256: Sha256::digest(row.secret.as_bytes()).to_vec(),
                    role: row.role.clone(),
                    kind: Some(row.kind.clone()),
                })
                .collect();
            Ok(Response::new(ListTokenHashesResponse {
                next: None,
                query: Vec::new(),
                service,
            }))
        }

        async fn mint_service_token(
            &self,
            request: Request<MintServiceTokenRequest>,
        ) -> Result<Response<MintServiceTokenResponse>, Status> {
            let MintServiceTokenRequest {
                org_id,
                name,
                role,
                kind,
                key_id,
                max_live,
            } = request.into_inner();
            self.mint_calls.fetch_add(1, Ordering::SeqCst);
            // The sender lives in `self`, so the wait ends only when the gate opens.
            let _ = self.mint_gate.subscribe().wait_for(|held| !*held).await;
            let mint = *self.mint.lock().expect("mint");
            if let Mint::Refused(code) = mint {
                return Err(Status::new(code, "fake detail"));
            }
            let (key_id, max_live) = match mint {
                Mint::Older => (None, None),
                _ => (key_id, max_live),
            };
            let kind = kind_of(kind);
            let mut services = self.services.lock().expect("services");
            if let Some(max) = max_live {
                let live = services.iter().filter(|row| row.key_id == key_id).count();
                if u32::try_from(live).is_ok_and(|live| live >= max) {
                    return Err(Status::resource_exhausted("secret limit"));
                }
            }
            let number = self.stored.fetch_add(1, Ordering::SeqCst);
            let secret = format!("{number:064x}");
            let prefix = match (kind.as_str(), org_id.is_some()) {
                ("deploy", _) => "stair-deploy",
                (_, true) => "stair-svc",
                (_, false) => "stair-svc-global",
            };
            let id = format!("id-{number}");
            services.push(Row {
                id: id.clone(),
                org: org_id,
                name: name.clone(),
                secret: secret.clone(),
                role,
                kind,
                key_id: key_id.clone(),
            });
            if mint == Mint::ReplyLost {
                return Err(Status::unavailable("reply lost"));
            }
            Ok(Response::new(MintServiceTokenResponse {
                id,
                token: format!("{prefix}.{name}.{secret}"),
                key_id,
            }))
        }

        async fn list_service_tokens(
            &self,
            request: Request<ListServiceTokensRequest>,
        ) -> Result<Response<ListServiceTokensResponse>, Status> {
            let ListServiceTokensRequest { org_id: org, kind } = request.into_inner();
            let kind = kind_of(kind);
            let tokens = self
                .services
                .lock()
                .expect("services")
                .iter()
                .filter(|row| row.org == org && row.kind == kind)
                .map(|row| ServiceTokenInfo {
                    key_id: row.key_id.clone(),
                    id: row.id.clone(),
                    org_id: row.org.clone(),
                    name: row.name.clone(),
                    role: row.role.clone(),
                    kind: Some(row.kind.clone()),
                })
                .collect();
            Ok(Response::new(ListServiceTokensResponse { tokens }))
        }

        async fn revoke_service_token(
            &self,
            request: Request<RevokeServiceTokenRequest>,
        ) -> Result<Response<RevokeServiceTokenResponse>, Status> {
            let RevokeServiceTokenRequest { id, kind } = request.into_inner();
            let kind = kind_of(kind);
            let mut services = self.services.lock().expect("services");
            if services.iter().any(|row| row.id == id && row.kind != kind) {
                return Err(Status::not_found("another kind"));
            }
            let before = services.len();
            services.retain(|row| row.id != id);
            Ok(Response::new(RevokeServiceTokenResponse {
                revoked: services.len() < before,
            }))
        }

        async fn register_worker(
            &self,
            _request: Request<pb::control::RegisterWorkerRequest>,
        ) -> Result<Response<pb::control::RegisterWorkerResponse>, Status> {
            unimplemented("register_worker")
        }

        async fn activate_worker(
            &self,
            _request: Request<pb::control::ActivateWorkerRequest>,
        ) -> Result<Response<pb::control::ActivateWorkerResponse>, Status> {
            unimplemented("activate_worker")
        }

        async fn heartbeat(
            &self,
            _request: Request<pb::control::HeartbeatRequest>,
        ) -> Result<Response<pb::control::HeartbeatResponse>, Status> {
            unimplemented("heartbeat")
        }

        async fn get_instance_config(
            &self,
            _request: Request<pb::control::GetInstanceConfigRequest>,
        ) -> Result<Response<pb::control::GetInstanceConfigResponse>, Status> {
            unimplemented("get_instance_config")
        }

        async fn set_schedulable(
            &self,
            _request: Request<pb::control::SetSchedulableRequest>,
        ) -> Result<Response<pb::control::SetSchedulableResponse>, Status> {
            unimplemented("set_schedulable")
        }

        async fn apply_pipeline(
            &self,
            _request: Request<pb::control::ApplyPipelineRequest>,
        ) -> Result<Response<pb::control::ApplyPipelineResponse>, Status> {
            unimplemented("apply_pipeline")
        }

        async fn drop_pipeline(
            &self,
            _request: Request<pb::control::DropPipelineRequest>,
        ) -> Result<Response<pb::control::DropPipelineResponse>, Status> {
            unimplemented("drop_pipeline")
        }

        async fn declare_lakehouse_table(
            &self,
            _request: Request<pb::control::DeclareLakehouseTableRequest>,
        ) -> Result<Response<pb::control::DeclareLakehouseTableResponse>, Status> {
            unimplemented("declare_lakehouse_table")
        }

        async fn get_stair_table(
            &self,
            _request: Request<pb::control::GetStairTableRequest>,
        ) -> Result<Response<pb::control::GetStairTableResponse>, Status> {
            unimplemented("get_stair_table")
        }

        async fn list_stair_tables(
            &self,
            _request: Request<pb::control::ListStairTablesRequest>,
        ) -> Result<Response<pb::control::ListStairTablesResponse>, Status> {
            unimplemented("list_stair_tables")
        }

        async fn org_exists(
            &self,
            _request: Request<pb::control::OrgExistsRequest>,
        ) -> Result<Response<pb::control::OrgExistsResponse>, Status> {
            unimplemented("org_exists")
        }

        async fn create_access_token(
            &self,
            request: Request<CreateAccessTokenRequest>,
        ) -> Result<Response<CreateAccessTokenResponse>, Status> {
            let number = self.access_call()?;
            let CreateAccessTokenRequest {
                person,
                name,
                expires_in_days,
                project,
            } = request.into_inner();
            let mut rows = self.access_rows.lock().expect("access rows");
            if rows
                .values()
                .filter(|row| row.held.person == person)
                .count()
                >= 20
            {
                return Err(Status::resource_exhausted("access token limit"));
            }
            let id = format!("00000000-0000-4000-8000-{number:012x}");
            let secret = format!("{number:064x}");
            let created_at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_secs()
                .cast_signed();
            let expires_at = created_at + i64::from(expires_in_days.unwrap_or(7)) * 86_400;
            rows.insert(
                id.clone(),
                AccessRow {
                    name: name.clone(),
                    created_at,
                    held: GetAccessTokenResponse {
                        person,
                        sha256: Sha256::digest(secret.as_bytes()).to_vec(),
                        project: project.clone(),
                        expires_at,
                    },
                },
            );
            Ok(Response::new(CreateAccessTokenResponse {
                token: format!("stair-access.{id}.{secret}"),
                info: Some(AccessTokenInfo {
                    id,
                    name,
                    project,
                    created_at,
                    expires_at,
                }),
            }))
        }

        async fn list_access_tokens(
            &self,
            request: Request<ListAccessTokensRequest>,
        ) -> Result<Response<ListAccessTokensResponse>, Status> {
            self.access_call()?;
            let person = request.into_inner().person;
            let tokens = self
                .access_rows
                .lock()
                .expect("access rows")
                .iter()
                .filter(|(_, row)| row.held.person == person)
                .map(|(id, row)| AccessTokenInfo {
                    id: id.clone(),
                    name: row.name.clone(),
                    project: row.held.project.clone(),
                    created_at: row.created_at,
                    expires_at: row.held.expires_at,
                })
                .collect();
            Ok(Response::new(ListAccessTokensResponse { tokens }))
        }

        async fn revoke_access_token(
            &self,
            request: Request<RevokeAccessTokenRequest>,
        ) -> Result<Response<RevokeAccessTokenResponse>, Status> {
            self.access_call()?;
            let RevokeAccessTokenRequest { id, person, .. } = request.into_inner();
            let mut rows = self.access_rows.lock().expect("access rows");
            let revoked = rows.get(&id).is_some_and(|row| {
                person
                    .as_ref()
                    .is_none_or(|person| *person == row.held.person)
            });
            if revoked {
                rows.remove(&id);
            }
            Ok(Response::new(RevokeAccessTokenResponse { revoked }))
        }

        async fn get_access_token(
            &self,
            request: Request<GetAccessTokenRequest>,
        ) -> Result<Response<GetAccessTokenResponse>, Status> {
            self.access_lookups.fetch_add(1, Ordering::SeqCst);
            // The sender lives in `self`, so the wait ends only when the gate opens.
            let _ = self
                .access_lookup_gate
                .subscribe()
                .wait_for(|held| !*held)
                .await;
            if let Some(code) = *self
                .access_lookup_failure
                .lock()
                .expect("access lookup failure")
            {
                return Err(Status::new(code, "access token lookups are failing"));
            }
            self.access_rows
                .lock()
                .expect("access rows")
                .get(&request.into_inner().id)
                .map(|row| Response::new(row.held.clone()))
                .ok_or_else(|| Status::not_found("no such access token"))
        }

        async fn report_usage(
            &self,
            _request: Request<pb::control::ReportUsageRequest>,
        ) -> Result<Response<pb::control::ReportUsageResponse>, Status> {
            Err(Status::unimplemented("report_usage"))
        }

        async fn get_usage(
            &self,
            _request: Request<pb::control::GetUsageRequest>,
        ) -> Result<Response<pb::control::GetUsageResponse>, Status> {
            Err(Status::unimplemented("get_usage"))
        }

        async fn subscribe(
            &self,
            _request: Request<pb::control::SubscribeRequest>,
        ) -> Result<Response<Self::SubscribeStream>, Status> {
            unimplemented("subscribe")
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::body::{Body, to_bytes};
    use axum::extract::Request;
    use axum::middleware::from_fn_with_state;
    use stair_control::CredentialClient;
    use stair_control::pb::control::stair_control_client::StairControlClient;
    use std::collections::HashMap;

    use stair_table::{OrgId, OrgRole, TokenRole};
    use tokio_util::sync::CancellationToken;
    use tower::ServiceExt;

    use super::fake::FakeControl;
    use super::*;
    use crate::ControlAuth;
    use crate::auth::class::testkit::{Authority, bearer};
    use crate::auth::fixture::{enforcing_with, issuer_token};
    use crate::auth::{Authn, Credential, authenticate};

    /// `ana` administers every org, `cy` is a writer member of every org; `root` is a listed
    /// superadmin.
    fn authority() -> Authority {
        Authority {
            roles: HashMap::from([("user:ana", OrgRole::Admin), ("user:cy", OrgRole::Member)]),
            writers: vec!["user:cy"],
            ..Authority::default()
        }
    }

    struct Harness {
        router: Router,
        authn: Arc<Authn>,
        client: CredentialClient,
        control: FakeControl,
    }

    async fn harness() -> Harness {
        let control = FakeControl::default();
        let client = control.ready_client().await;
        let authn =
            Arc::new(enforcing_with(client.clone(), "user:root", Arc::new(authority())).await);
        let controller = StairControlClient::with_interceptor(
            control.channel().await,
            ControlAuth(client.clone()),
        );
        let router = org_routes(controller.clone())
            .merge(routes(controller))
            .route_layer(from_fn_with_state(Arc::clone(&authn), authenticate));
        Harness {
            router,
            authn,
            client,
            control,
        }
    }

    impl Harness {
        async fn send(&self, method: &str, uri: &str, who: &str, body: &str) -> (u16, String) {
            self.send_token(method, uri, &issuer_token(who), body).await
        }

        async fn send_token(
            &self,
            method: &str,
            uri: &str,
            token: &str,
            body: &str,
        ) -> (u16, String) {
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
            let bytes = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            (status, String::from_utf8(bytes.to_vec()).expect("utf8"))
        }

        /// Fetches the hash list again, as the 30 s refresh does.
        async fn refresh(&self) {
            self.client
                .first_hashes(&CancellationToken::new())
                .await
                .expect("hashes");
        }

        async fn accepts(&self, token: &str, org: &str) -> bool {
            self.role_of(token, org).await.is_some()
        }

        /// `Some(role)` when the token is accepted in `org`, with the role it carries.
        async fn role_of(&self, token: &str, org: &str) -> Option<Option<TokenRole>> {
            let headers: axum::http::HeaderMap = bearer(token)
                .into_iter()
                .map(|(name, value)| {
                    let name = axum::http::HeaderName::from_static(name);
                    (name, value.parse().expect("header"))
                })
                .collect();
            match self
                .authn
                .credential(&headers, Some(&OrgId::new(org)))
                .await
            {
                Ok(Credential::Service(principal)) => Some(principal.token_role),
                _ => None,
            }
        }
    }

    fn field(body: &str, key: &str) -> String {
        let value: Value = serde_json::from_str(body).expect("json");
        value[key].as_str().expect("string field").to_owned()
    }

    /// P13.10 V21, PD2: without the kernel a second mint of a name is another token, as before.
    #[tokio::test]
    async fn p1310_open_edition_mints_a_name_again_as_before() {
        let h = harness().await;
        let body = r#"{"name":"ci","role":"writer"}"#;
        let mut ids = Vec::new();
        for _ in 0..3 {
            let (status, reply) = h
                .send("POST", "/v1/orgs/acme/service-tokens", "ana", body)
                .await;
            assert_eq!(status, 201, "{reply}");
            let reply: Value = serde_json::from_str(&reply).expect("json");
            let mut keys: Vec<&String> = reply.as_object().expect("an object").keys().collect();
            keys.sort();
            assert_eq!(keys, ["id", "token"]);
            ids.push(field(&reply.to_string(), "id"));
        }
        ids.dedup();
        assert_eq!(ids.len(), 3);
    }

    #[tokio::test]
    async fn tokens_an_org_admin_mints_lists_and_revokes_and_the_hash_refresh_decides_validity() {
        let h = harness().await;
        let (status, body) = h
            .send(
                "POST",
                "/v1/orgs/acme/service-tokens",
                "ana",
                r#"{"name":"ci","role":"writer"}"#,
            )
            .await;
        assert_eq!(status, 201, "{body}");
        let (id, token) = (field(&body, "id"), field(&body, "token"));
        assert!(token.starts_with("stair-svc.ci."), "{token}");
        // p1310: these are the open edition's routes, whose role alone grants; no next step.
        assert!(!body.contains("\"next\""), "{body}");

        let (status, listed) = h
            .send("GET", "/v1/orgs/acme/service-tokens", "ana", "")
            .await;
        assert_eq!(status, 200, "{listed}");
        let secret = token.rsplit('.').next().expect("secret");
        assert!(
            listed.contains(&id) && listed.contains("\"ci\""),
            "{listed}"
        );
        assert!(
            !listed.contains(secret),
            "a list never holds the secret: {listed}"
        );

        assert_eq!(
            h.role_of(&token, "acme").await,
            Some(Some(TokenRole::Writer)),
            "accepted at once, with its role"
        );
        assert!(!h.accepts(&token, "beta").await, "another org refuses it");

        let (status, _) = h
            .send(
                "DELETE",
                &format!("/v1/orgs/acme/service-tokens/{id}"),
                "ana",
                "",
            )
            .await;
        assert_eq!(status, 204);
        h.refresh().await;
        assert!(
            !h.accepts(&token, "acme").await,
            "refused after the revoke refresh"
        );
    }

    #[tokio::test]
    async fn tokens_an_org_route_never_revokes_another_scopes_token() {
        let h = harness().await;
        let (_, beta) = h
            .send(
                "POST",
                "/v1/orgs/beta/service-tokens",
                "ana",
                r#"{"name":"ci","role":"reader"}"#,
            )
            .await;
        let (_, global) = h
            .send("POST", "/v1/service-tokens", "root", r#"{"name":"ops"}"#)
            .await;
        for (uri, id) in [
            ("/v1/orgs/acme/service-tokens", field(&beta, "id")),
            ("/v1/orgs/acme/service-tokens", field(&global, "id")),
            ("/v1/service-tokens", field(&beta, "id")),
        ] {
            let who = if uri.starts_with("/v1/service") {
                "root"
            } else {
                "ana"
            };
            let (status, _) = h.send("DELETE", &format!("{uri}/{id}"), who, "").await;
            assert_eq!(status, 404, "{uri}/{id}");
        }
        let (_, listed) = h
            .send("GET", "/v1/orgs/beta/service-tokens", "ana", "")
            .await;
        assert!(listed.contains(&field(&beta, "id")), "{listed}");
    }

    #[tokio::test]
    async fn tokens_the_global_routes_are_the_superadmins_and_the_org_routes_an_admins() {
        let h = harness().await;
        let cases = [
            ("POST", "/v1/service-tokens", "ana", 403),
            ("GET", "/v1/service-tokens", "ana", 403),
            ("POST", "/v1/orgs/acme/service-tokens", "cy", 403),
            ("GET", "/v1/orgs/acme/service-tokens", "cy", 403),
            ("GET", "/v1/orgs/acme/service-tokens", "eve", 404),
            ("GET", "/v1/service-tokens", "root", 200),
            ("GET", "/v1/orgs/acme/service-tokens", "root", 200),
        ];
        for (method, uri, who, want) in cases {
            let body = match method {
                "POST" if uri.starts_with("/v1/orgs") => r#"{"name":"ci","role":"admin"}"#,
                "POST" => r#"{"name":"ci"}"#,
                _ => "",
            };
            let (status, _) = h.send(method, uri, who, body).await;
            assert_eq!(status, want, "{who} {method} {uri}");
        }
        let (status, body) = h
            .send("POST", "/v1/service-tokens", "root", r#"{"name":"ops"}"#)
            .await;
        assert_eq!(status, 201, "{body}");
        assert!(field(&body, "token").starts_with("stair-svc-global.ops."));
    }

    /// V60: an org token needs exactly one role of three; a global token takes none.
    #[tokio::test]
    async fn tokens_a_mint_body_is_one_acceptable_name() {
        let h = harness().await;
        for body in [
            "",
            "{}",
            "[]",
            r#"{"name":"admin","role":"writer"}"#,
            r#"{"name":"a b","role":"writer"}"#,
            r#"{"name":"ci","role":"writer","org":"beta"}"#,
            r#"{"name":7,"role":"writer"}"#,
            r#"{"name":"ci"}"#,
            r#"{"name":"ci","role":"editor"}"#,
            r#"{"name":"ci","role":"Writer"}"#,
            r#"{"name":"ci","role":null}"#,
            r#"{"name":"ci","role":1}"#,
        ] {
            let (status, reply) = h
                .send("POST", "/v1/orgs/acme/service-tokens", "ana", body)
                .await;
            assert_eq!(status, 400, "{body}: {reply}");
            assert!(
                reply.contains("\"code\":\"invalid_record\""),
                "{body}: {reply}"
            );
        }
        for (uri, who, body) in [
            (
                "/v1/orgs/acme/service-tokens",
                "ana",
                r#"{"name":"src-abcdefgh","role":"writer"}"#,
            ),
            ("/v1/service-tokens", "root", r#"{"name":"src-abcdefgh"}"#),
            (
                "/v1/orgs/acme/deploy-keys",
                "ana",
                r#"{"name":"src-abcdefgh"}"#,
            ),
        ] {
            let (status, reply) = h.send("POST", uri, who, body).await;
            assert_eq!(status, 400, "{uri}: {reply}");
            assert!(
                reply.contains("\"code\":\"reserved_name\""),
                "{uri}: {reply}"
            );
        }
        for role in ROLES {
            let body = format!(r#"{{"name":"ci","role":"{role}"}}"#);
            let (status, reply) = h
                .send("POST", "/v1/orgs/acme/service-tokens", "ana", &body)
                .await;
            assert_eq!(status, 201, "{body}: {reply}");
        }
        let (status, _) = h
            .send(
                "POST",
                "/v1/service-tokens",
                "root",
                r#"{"name":"ops","role":"admin"}"#,
            )
            .await;
        assert_eq!(status, 400, "a global token takes no role");
        let (status, _) = h
            .send(
                "POST",
                "/v1/orgs/acme/service-tokens",
                "ana",
                &"x".repeat(MINT_BODY_BYTES + 1),
            )
            .await;
        assert_eq!(status, 400);
    }

    /// V13 (PD12, AM-3): the deploy-key routes send kind `deploy`; the service-token revoke sends
    /// kind `service`, so neither revokes the other; a deploy key reaches none of them.
    #[tokio::test]
    async fn deploy_keys_route_mints_lists_and_revokes_by_kind() {
        let h = harness().await;
        let (status, body) = h
            .send(
                "POST",
                "/v1/orgs/acme/deploy-keys",
                "ana",
                r#"{"name":"web"}"#,
            )
            .await;
        assert_eq!(status, 201, "{body}");
        let (id, token) = (field(&body, "id"), field(&body, "token"));
        assert!(token.starts_with("stair-deploy.web."), "{token}");
        assert_eq!(
            h.control.rows(),
            vec![(
                Some("acme".to_owned()),
                "web".to_owned(),
                "deploy".to_owned()
            )]
        );
        let (status, _) = h
            .send(
                "POST",
                "/v1/orgs/acme/deploy-keys",
                "ana",
                r#"{"name":"web","role":"admin"}"#,
            )
            .await;
        assert_eq!(status, 400, "a deploy key takes no role");
        let (status, body) = h
            .send(
                "POST",
                "/v1/orgs/acme/service-tokens",
                "ana",
                r#"{"name":"ci","role":"reader"}"#,
            )
            .await;
        assert_eq!(status, 201, "{body}");
        let service_id = field(&body, "id");

        let (status, listed) = h.send("GET", "/v1/orgs/acme/deploy-keys", "ana", "").await;
        assert_eq!(status, 200, "{listed}");
        assert!(
            listed.contains(&id) && !listed.contains(&service_id),
            "{listed}"
        );
        let (_, services) = h
            .send("GET", "/v1/orgs/acme/service-tokens", "ana", "")
            .await;
        assert!(
            services.contains(&service_id) && !services.contains(&id),
            "{services}"
        );

        h.refresh().await;
        for (method, uri) in [
            ("POST", "/v1/orgs/acme/deploy-keys"),
            ("GET", "/v1/orgs/acme/deploy-keys"),
            ("DELETE", &format!("/v1/orgs/acme/deploy-keys/{id}")[..]),
        ] {
            let (status, body) = h.send_token(method, uri, &token, r#"{"name":"x"}"#).await;
            assert_eq!(status, 403, "{method} {uri}: {body}");
        }

        let (status, _) = h
            .send(
                "DELETE",
                &format!("/v1/orgs/acme/service-tokens/{id}"),
                "ana",
                "",
            )
            .await;
        assert_eq!(
            status, 404,
            "the service-token route never revokes a deploy key"
        );
        let (status, _) = h
            .send(
                "DELETE",
                &format!("/v1/orgs/acme/deploy-keys/{service_id}"),
                "ana",
                "",
            )
            .await;
        assert_eq!(
            status, 404,
            "the deploy-key route never revokes a service token"
        );
        let (status, body) = h
            .send(
                "DELETE",
                &format!("/v1/orgs/acme/deploy-keys/{id}"),
                "ana",
                "",
            )
            .await;
        assert_eq!(status, 204, "{body}");
        assert_eq!(h.control.rows().len(), 1);
    }
}
