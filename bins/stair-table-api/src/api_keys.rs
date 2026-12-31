// SPDX-License-Identifier: Apache-2.0
//! API keys over the Table API (P13.10 D2, D4, D7). A key is a kernel row ([`KeyAuthority`]);
//! its secrets are controller rows that carry the key's id. The kernel decides who may do what,
//! and these routes order the two halves. A secret of a removed key grants nothing whether or
//! not its row is revoked.

use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use serde_json::{Value, json};
use stair_control::pb::control::{
    ListServiceTokensRequest, MintServiceTokenRequest, RevokeServiceTokenRequest, ServiceTokenInfo,
};
use stair_table::{
    CreateKeyError, KeyAuthority, KeyId, OrgAuthority, OrgId, OrgRole, Principal, TableError,
};
use tonic::{Code, Status};

use crate::Controller;
use crate::auth::{SERVICE_KIND, classed};
use crate::rest::error::early_response;
use crate::rest::path_segment;
use crate::tokens::{
    ORG_TOKEN, ORG_TOKENS, SOURCE_PREFIX, failure, json_response, not_found_org, not_found_token,
    org_body_refusal, org_mint_body, refused,
};

/// The secrets of one key.
pub(crate) const KEY_SECRETS: &str = "/v1/orgs/{org}/api-keys/{name}/secrets";
/// Secrets an owned key may hold at one time (D7).
const OWNED_KEY_SECRETS: u32 = 2;
/// The role on an added secret's row. The kernel reads no role; the controller wants one.
const ADDED_ROLE: &str = "reader";

/// The catalog half of a key. Cheap to clone.
#[derive(Clone)]
pub struct KeySecrets {
    control: Controller,
}

/// A key that is already gone from the kernel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemovedKey {
    pub id: KeyId,
    pub name: String,
}

impl KeySecrets {
    pub fn new(control: Controller) -> Self {
        Self { control }
    }

    /// Over a fake controller, for an edition's own tests.
    #[cfg(feature = "test-util")]
    pub async fn over(fake: &crate::FakeControl) -> Self {
        Self::new(
            stair_control::pb::control::stair_control_client::StairControlClient::with_interceptor(
                fake.channel().await,
                crate::ControlAuth(fake.client().await),
            ),
        )
    }

    /// Revokes every secret of `keys`: rows with their ids, and rows of their names with no id.
    /// Call only after the kernel commit. A failure is logged; the secrets are already dead.
    pub async fn revoke_removed(&self, org: &OrgId, keys: &[RemovedKey]) {
        if keys.is_empty() {
            return;
        }
        let tokens = match self.list(org).await {
            Ok(tokens) => tokens,
            Err(status) => {
                tracing::error!(
                    org = org.as_str(),
                    code = ?status.code(),
                    "the secrets of removed keys were not listed"
                );
                return;
            }
        };
        for token in tokens {
            if !is_of(keys, token.key_id.as_deref(), &token.name) {
                continue;
            }
            if let Err(status) = self.revoke(&token.id).await {
                tracing::error!(
                    org = org.as_str(),
                    token_id = %token.id,
                    code = ?status.code(),
                    "a secret of a removed key was not revoked"
                );
            }
        }
    }

    /// Every key secret row of `org`: its own and its sources' service tokens.
    async fn list(&self, org: &OrgId) -> Result<Vec<ServiceTokenInfo>, Status> {
        let reply = self
            .control
            .clone()
            .list_service_tokens(ListServiceTokensRequest {
                org_id: Some(org.as_str().to_owned()),
                kind: Some(SERVICE_KIND.to_owned()),
            })
            .await?;
        Ok(reply.into_inner().tokens)
    }

    /// Whether the row `id` was there to revoke. The controller revokes by id alone, so the
    /// caller must have read `id` from [`Self::list`] or from its own mint.
    async fn revoke(&self, id: &str) -> Result<bool, Status> {
        let reply = self
            .control
            .clone()
            .revoke_service_token(RevokeServiceTokenRequest {
                id: id.to_owned(),
                kind: Some(SERVICE_KIND.to_owned()),
            })
            .await?;
        Ok(reply.into_inner().revoked)
    }

    /// Mints a secret of key `id`: the row's id and the token. A reply that does not echo the
    /// key id is from a controller that predates key ids; its row is no secret of this key, so it
    /// is revoked and the answer is `Unavailable`.
    async fn mint(
        &self,
        org: &OrgId,
        name: &str,
        id: &KeyId,
        role: &str,
        max_live: Option<u32>,
    ) -> Result<(String, String), Status> {
        let reply = self
            .control
            .clone()
            .mint_service_token(MintServiceTokenRequest {
                org_id: Some(org.as_str().to_owned()),
                name: name.to_owned(),
                role: Some(role.to_owned()),
                kind: Some(SERVICE_KIND.to_owned()),
                key_id: Some(id.as_str().to_owned()),
                max_live,
            })
            .await?
            .into_inner();
        if reply.key_id.as_deref() != Some(id.as_str()) {
            if let Err(status) = self.revoke(&reply.id).await {
                tracing::error!(
                    org = org.as_str(),
                    token_id = %reply.id,
                    code = ?status.code(),
                    "a secret with no key id was not revoked"
                );
            }
            tracing::error!("the controller does not store key ids; upgrade it");
            return Err(Status::unavailable("no key id"));
        }
        Ok((reply.id, reply.token))
    }
}

/// What the key routes hold.
#[derive(Clone)]
struct KeyRoutes {
    secrets: KeySecrets,
    keys: Arc<dyn KeyAuthority>,
    authority: Arc<dyn OrgAuthority>,
}

/// The key routes of an edition with a [`KeyAuthority`]. They serve the org's service-token paths
/// in place of `tokens::org_routes`. The route layer admitted the caller by class: `OrgTokens` for
/// the admin's list, `OrgKeys` for the rest.
pub(crate) fn routes(
    control: Controller,
    keys: Arc<dyn KeyAuthority>,
    authority: Arc<dyn OrgAuthority>,
) -> Router {
    let router = classed(Router::new(), ORG_TOKENS, post(create).get(list));
    let router = classed(router, ORG_TOKEN, delete(revoke));
    classed(router, KEY_SECRETS, get(secrets).post(add_secret)).with_state(KeyRoutes {
        secrets: KeySecrets::new(control),
        keys,
        authority,
    })
}

/// `POST …/service-tokens` `{"name", "role"}`: a key and its first secret, or neither (AK-4).
async fn create(
    State(routes): State<KeyRoutes>,
    Path(org): Path<String>,
    Extension(caller): Extension<Principal>,
    body: Bytes,
) -> Response {
    let Ok(org) = path_segment(org) else {
        return not_found_org();
    };
    let (name, role) = match org_mint_body(&body) {
        Ok(fields) => fields,
        Err(code) => return org_body_refusal(code),
    };
    // Its own task, so a caller that goes away never leaves a key half made.
    tokio::spawn(make_key(routes, OrgId::new(org), caller, name, role))
        .await
        .unwrap_or_else(|error| {
            tracing::error!(%error, "the create of a key did not finish");
            failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "Internal error.",
            )
        })
}

async fn make_key(
    routes: KeyRoutes,
    org: OrgId,
    caller: Principal,
    name: String,
    role: String,
) -> Response {
    let key = match routes.keys.create_key(&org, &caller, &name).await {
        Ok(key) => key,
        Err(CreateKeyError::NameTaken) => {
            return failure(
                StatusCode::CONFLICT,
                "name_taken",
                "The name is in use; pick another one.",
            );
        }
        Err(CreateKeyError::LimitReached) => {
            return failure(
                StatusCode::CONFLICT,
                "key_limit",
                "You hold as many keys as this organization allows.",
            );
        }
        Err(CreateKeyError::Refused(refusal)) if refusal.error == TableError::NotFound => {
            return not_found_org();
        }
        Err(CreateKeyError::Refused(refusal)) => return early_response(refusal.error),
    };
    let max_live = key.owner.is_some().then_some(OWNED_KEY_SECRETS);
    match routes
        .secrets
        .mint(&org, &name, &key.id, &role, max_live)
        .await
    {
        Ok((id, token)) => {
            let right = if role == "reader" { "reader" } else { "writer" };
            let next = format!(
                "The key has no rights yet. Grant it one, for example: stair access dataset set <dataset> service:{name} {right}"
            );
            let mut body = secret_reply(&id, &token, &key.id, &name, key.owner.as_deref());
            body["next"] = json!(next);
            json_response(StatusCode::CREATED, body)
        }
        Err(status) => {
            // The key first: with it gone, a secret whose reply was lost grants nothing.
            if let Err(refusal) = routes.keys.remove_key(&org, &caller, &key.id).await {
                tracing::error!(
                    org = org.as_str(),
                    key_id = key.id.as_str(),
                    code = refusal.error.code(),
                    "a key whose create failed was not removed"
                );
            }
            let removed = RemovedKey { id: key.id, name };
            routes.secrets.revoke_removed(&org, &[removed]).await;
            refused(&status)
        }
    }
}

/// The one reply that shows a secret.
fn secret_reply(id: &str, token: &str, key: &KeyId, name: &str, owner: Option<&str>) -> Value {
    json!({
        "id": id,
        "token": token,
        "key": {"id": key.as_str(), "principal": format!("service:{name}"), "owner": owner},
    })
}

/// `GET …/service-tokens`: every secret of the org with its key id, and whether no key accepts it.
async fn list(
    State(routes): State<KeyRoutes>,
    Path(org): Path<String>,
    Extension(caller): Extension<Principal>,
) -> Response {
    let Ok(org) = path_segment(org).map(OrgId::new) else {
        return not_found_org();
    };
    // The secrets first: a key made in between is then among the keys, and not shown dead.
    let rows = match routes.secrets.list(&org).await {
        Ok(rows) => rows,
        Err(status) => return refused(&status),
    };
    let keys = match routes.keys.keys(&org, &caller).await {
        Ok(keys) => keys,
        Err(refusal) if refusal.error == TableError::NotFound => return not_found_org(),
        Err(refusal) => return early_response(refusal.error),
    };
    let tokens: Vec<Value> = rows
        .into_iter()
        .map(|row| {
            // A source's token from before key ids is no key's secret, and it is not dead.
            let source = row.key_id.is_none() && row.name.starts_with(SOURCE_PREFIX);
            let dead = !source
                && !keys.iter().any(|key| {
                    let unmarked = key.takes_unmarked.then_some(key.name.as_str());
                    holds(&key.id, unmarked, row.key_id.as_deref(), &row.name)
                });
            json!({"id": row.id, "name": row.name, "key": row.key_id, "dead": dead})
        })
        .collect();
    json_response(StatusCode::OK, json!({"tokens": tokens}))
}

/// `DELETE …/service-tokens/{id}`: an admin revokes any secret of the org; anyone else one of a
/// key they manage, and learns nothing about any other id.
async fn revoke(
    State(routes): State<KeyRoutes>,
    Path((org, id)): Path<(String, String)>,
    Extension(caller): Extension<Principal>,
) -> Response {
    let Ok(org) = path_segment(org).map(OrgId::new) else {
        return not_found_org();
    };
    let rows = match routes.secrets.list(&org).await {
        Ok(rows) => rows,
        Err(status) => return refused(&status),
    };
    let Some(row) = rows.into_iter().find(|row| row.id == id) else {
        return not_found_token();
    };
    if let Err(refusal) = may_revoke(&routes, &org, &caller, &row).await {
        return match refusal {
            TableError::NotFound | TableError::Unauthorized => not_found_token(),
            error => early_response(error),
        };
    }
    match routes.secrets.revoke(&row.id).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found_token(),
        Err(status) => refused(&status),
    }
}

/// Whether `caller` may revoke the secret `row` of `org`.
async fn may_revoke(
    routes: &KeyRoutes,
    org: &OrgId,
    caller: &Principal,
    row: &ServiceTokenInfo,
) -> Result<(), TableError> {
    let role = async || {
        let role = routes.authority.role(org, caller).await;
        role.map_err(|refusal| refusal.error)
    };
    if caller.superadmin || role().await? == Some(OrgRole::Admin) {
        return Ok(());
    }
    // The name finds the key; the id must be the row's, so a new key of an old name has no say
    // over the old key's secrets.
    let key = routes
        .keys
        .managed_key(org, caller, &row.name)
        .await
        .map_err(|refusal| refusal.error)?;
    if row.key_id.as_deref() == Some(key.id.as_str()) {
        Ok(())
    } else {
        Err(TableError::NotFound)
    }
}

/// `GET …/api-keys/{name}/secrets`: the ids of the key's secrets.
async fn secrets(
    State(routes): State<KeyRoutes>,
    Path((org, name)): Path<(String, String)>,
    Extension(caller): Extension<Principal>,
) -> Response {
    let (Ok(org), Ok(name)) = (path_segment(org).map(OrgId::new), path_segment(name)) else {
        return not_found_key();
    };
    let key = match routes.keys.managed_key(&org, &caller, &name).await {
        Ok(key) => key,
        Err(refusal) => return key_refusal(refusal.error),
    };
    let rows = match routes.secrets.list(&org).await {
        Ok(rows) => rows,
        Err(status) => return refused(&status),
    };
    let own: Vec<Value> = rows
        .into_iter()
        .filter(|row| {
            let unmarked = key.takes_unmarked.then_some(name.as_str());
            holds(&key.id, unmarked, row.key_id.as_deref(), &row.name)
        })
        .map(|row| json!({"id": row.id}))
        .collect();
    json_response(StatusCode::OK, json!({"secrets": own}))
}

/// `POST …/api-keys/{name}/secrets`: one more secret, by the owner of an owned key or an admin on
/// a project key (PD5). An owned key holds two at most (D7).
async fn add_secret(
    State(routes): State<KeyRoutes>,
    Path((org, name)): Path<(String, String)>,
    Extension(caller): Extension<Principal>,
) -> Response {
    let (Ok(org), Ok(name)) = (path_segment(org).map(OrgId::new), path_segment(name)) else {
        return not_found_key();
    };
    let key = match routes.keys.managed_key(&org, &caller, &name).await {
        Ok(key) => key,
        Err(refusal) => return key_refusal(refusal.error),
    };
    if !key.may_mint {
        return early_response(TableError::Unauthorized);
    }
    let max_live = key.owned.then_some(OWNED_KEY_SECRETS);
    match routes
        .secrets
        .mint(&org, &name, &key.id, ADDED_ROLE, max_live)
        .await
    {
        Ok((id, token)) => {
            // Only its owner mints for an owned key.
            let owner = key.owned.then_some(caller.principal.as_str());
            let body = secret_reply(&id, &token, &key.id, &name, owner);
            json_response(StatusCode::CREATED, body)
        }
        Err(status) if status.code() == Code::ResourceExhausted => failure(
            StatusCode::CONFLICT,
            "secret_limit",
            "The key holds two secrets; revoke one first.",
        ),
        Err(status) => refused(&status),
    }
}

fn not_found_key() -> Response {
    failure(StatusCode::NOT_FOUND, "not_found", "The key was not found.")
}

fn key_refusal(error: TableError) -> Response {
    match error {
        TableError::NotFound => not_found_key(),
        error => early_response(error),
    }
}

/// Whether the secret row `(key_id, name)` is of the key `id`. A row with an id belongs to that key
/// only, so a later key of the same name keeps its own. A row with no id was minted before the
/// upgrade, under a key's name: `unmarked` is the name under which this key holds such rows.
fn holds(id: &KeyId, unmarked: Option<&str>, key_id: Option<&str>, name: &str) -> bool {
    match key_id {
        Some(row) => row == id.as_str(),
        None => unmarked == Some(name),
    }
}

/// Whether the secret row `(key_id, name)` is one of the removed `keys`.
fn is_of(keys: &[RemovedKey], key_id: Option<&str>, name: &str) -> bool {
    keys.iter()
        .any(|key| holds(&key.id, Some(&key.name), key_id, name))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use axum::body::{Body, to_bytes};
    use axum::extract::Request;
    use axum::middleware::from_fn_with_state;
    use stair_control::pb::control::stair_control_client::StairControlClient;
    use stair_table::{ApiKey, ManagedKey, Refusal};
    use tower::ServiceExt;

    use super::*;
    use crate::ControlAuth;
    use crate::auth::class::testkit::{Authority, BareKernel, refusal};
    use crate::auth::fixture::{enforcing_with, issuer_token};
    use crate::auth::{Authn, authenticate};
    use crate::tokens::fake::{FakeControl, Mint};

    fn removed(name: &str) -> RemovedKey {
        RemovedKey {
            id: KeyId::parse("0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f").expect("a key id"),
            name: name.to_owned(),
        }
    }

    #[test]
    fn p1310_a_removed_key_takes_its_own_rows_and_the_rows_of_its_name_with_no_id() {
        let keys = [removed("bot")];
        let own = keys[0].id.as_str();
        let other = "11111111-2222-3333-4444-555555555555";
        assert!(is_of(&keys, Some(own), "bot"));
        assert!(is_of(&keys, None, "bot"));
        // A later key of the same name, and another name's unmarked row.
        assert!(!is_of(&keys, Some(other), "bot"));
        assert!(!is_of(&keys, None, "relay"));
        assert!(!is_of(&[], None, "bot"));
    }

    #[tokio::test]
    async fn p1310_revoke_removed_revokes_the_org_rows_of_the_name_and_no_other() {
        let fake = FakeControl::default()
            .with_service("bot", Some("acme"), "s1", Some("reader"))
            .with_service("relay", Some("acme"), "s2", Some("reader"))
            .with_service("bot", Some("beta"), "s3", Some("reader"))
            .with_deploy_key("bot", "acme", "s4");
        let secrets = KeySecrets::new(StairControlClient::with_interceptor(
            fake.channel().await,
            ControlAuth(fake.client().await),
        ));

        secrets
            .revoke_removed(&OrgId::new("acme"), &[removed("bot")])
            .await;

        let row = |org: &str, name: &str, kind: &str| {
            (Some(org.to_owned()), name.to_owned(), kind.to_owned())
        };
        assert_eq!(
            fake.rows(),
            [
                row("acme", "relay", "service"),
                row("beta", "bot", "service"),
                row("acme", "bot", "deploy"),
            ]
        );
    }

    const BOT: &str = "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f";
    const RELAY: &str = "11111111-2222-3333-4444-555555555555";
    const OLD: &str = "99999999-2222-3333-4444-555555555555";

    fn key(id: &str, name: &str, owner: Option<&str>, takes_unmarked: bool) -> ApiKey {
        ApiKey {
            id: KeyId::parse(id).expect("a key id"),
            name: name.to_owned(),
            owner: owner.map(str::to_owned),
            takes_unmarked,
        }
    }

    /// The kernel's key rules over a list in memory: `ana` and `root` administer, anyone else
    /// manages only the keys they own.
    #[derive(Default)]
    struct FakeKeys {
        keys: Mutex<Vec<ApiKey>>,
        made: AtomicUsize,
        /// The ids `remove_key` was asked for.
        undone: Mutex<Vec<String>>,
        refuse_undo: bool,
    }

    impl FakeKeys {
        fn holding(keys: Vec<ApiKey>) -> Self {
            Self {
                keys: Mutex::new(keys),
                ..Self::default()
            }
        }

        fn names(&self) -> Vec<String> {
            let keys = self.keys.lock().expect("keys");
            keys.iter().map(|key| key.name.clone()).collect()
        }

        fn undone(&self) -> Vec<String> {
            self.undone.lock().expect("undone").clone()
        }
    }

    fn admin(caller: &Principal) -> bool {
        caller.superadmin || caller.principal == "user:ana"
    }

    #[async_trait]
    impl KeyAuthority for FakeKeys {
        async fn create_key(
            &self,
            _: &OrgId,
            caller: &Principal,
            name: &str,
        ) -> Result<ApiKey, CreateKeyError> {
            let mut keys = self.keys.lock().expect("keys");
            if keys.iter().any(|key| key.name == name) {
                return Err(CreateKeyError::NameTaken);
            }
            if name == "one-too-many" {
                return Err(CreateKeyError::LimitReached);
            }
            let number = self.made.fetch_add(1, Ordering::SeqCst);
            let owner = (!admin(caller)).then_some(caller.principal.as_str());
            let id = format!("22222222-0000-4000-8000-{number:012}");
            let made = key(&id, name, owner, false);
            keys.push(made.clone());
            Ok(made)
        }

        async fn managed_key(
            &self,
            _: &OrgId,
            caller: &Principal,
            name: &str,
        ) -> Result<ManagedKey, Refusal> {
            let keys = self.keys.lock().expect("keys");
            let key = keys
                .iter()
                .find(|key| key.name == name)
                .ok_or(refusal(TableError::NotFound))?;
            let owns = key.owner.as_deref() == Some(caller.principal.as_str());
            if !owns && !admin(caller) {
                return Err(refusal(TableError::Unauthorized));
            }
            Ok(ManagedKey {
                id: key.id.clone(),
                owned: key.owner.is_some(),
                may_mint: owns || key.owner.is_none(),
                takes_unmarked: key.takes_unmarked,
            })
        }

        async fn remove_key(&self, _: &OrgId, _: &Principal, id: &KeyId) -> Result<(), Refusal> {
            self.undone
                .lock()
                .expect("undone")
                .push(id.as_str().to_owned());
            if self.refuse_undo {
                return Err(refusal(TableError::Unauthorized));
            }
            self.keys.lock().expect("keys").retain(|key| key.id != *id);
            Ok(())
        }

        async fn keys(&self, _: &OrgId, _: &Principal) -> Result<Vec<ApiKey>, Refusal> {
            Ok(self.keys.lock().expect("keys").clone())
        }

        async fn project_key(
            &self,
            _: &OrgId,
            _: &Principal,
            _: &str,
        ) -> Result<Option<KeyId>, Refusal> {
            unreachable!("no key route asks")
        }
    }

    struct Harness {
        router: Router,
        control: FakeControl,
        keys: Arc<FakeKeys>,
    }

    async fn harness(control: FakeControl, keys: FakeKeys) -> Harness {
        let client = control.ready_client().await;
        let authority = Arc::new(Authority {
            roles: HashMap::from([
                ("user:ana", OrgRole::Admin),
                ("user:bob", OrgRole::Member),
                ("user:cy", OrgRole::Member),
            ]),
            ..Authority::default()
        });
        let authn: Authn = enforcing_with(
            client.clone(),
            "user:root",
            Arc::clone(&authority) as Arc<dyn OrgAuthority>,
        )
        .await
        .with_authority(Arc::clone(&authority) as _, Some(Arc::new(BareKernel)));
        let controller =
            StairControlClient::with_interceptor(control.channel().await, ControlAuth(client));
        let keys = Arc::new(keys);
        let router = routes(controller, Arc::clone(&keys) as _, authority)
            .route_layer(from_fn_with_state(Arc::new(authn), authenticate));
        Harness {
            router,
            control,
            keys,
        }
    }

    /// `who`'s request under `/v1/orgs/acme`: the status and the JSON body, null when empty.
    async fn ask(router: Router, method: &str, path: &str, who: &str, body: &str) -> (u16, Value) {
        let request = Request::builder()
            .method(method)
            .uri(format!("/v1/orgs/acme/{path}"))
            .header("authorization", format!("Bearer {}", issuer_token(who)))
            .body(Body::from(body.to_owned()))
            .expect("request");
        let response = router.oneshot(request).await.expect("a response");
        let status = response.status().as_u16();
        if status == 201 {
            assert_eq!(response.headers()["cache-control"], "no-store");
        }
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }

    impl Harness {
        async fn ask(&self, method: &str, path: &str, who: &str, body: &str) -> (u16, Value) {
            ask(self.router.clone(), method, path, who, body).await
        }

        async fn create(&self, who: &str, name: &str) -> (u16, Value) {
            let body = format!(r#"{{"name":"{name}","role":"reader"}}"#);
            self.ask("POST", "service-tokens", who, &body).await
        }

        fn row_ids(&self) -> Vec<String> {
            self.control
                .secrets()
                .into_iter()
                .map(|(id, ..)| id)
                .collect()
        }
    }

    async fn until(done: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("it happens");
    }

    /// V21 and V22: a member's key is theirs and holds two secrets; an admin's is a project key
    /// with no bound; only the owner of an owned key adds a secret to it, whatever name is asked.
    #[tokio::test]
    async fn p1310_a_member_makes_an_owned_key_with_two_secrets_at_most() {
        let h = harness(FakeControl::default(), FakeKeys::default()).await;

        let (status, made) = h.create("bob", "bot").await;

        assert_eq!(status, 201, "{made}");
        let id = made["key"]["id"].as_str().expect("a key id");
        assert_eq!(
            made["key"],
            json!({"id": id, "principal": "service:bot", "owner": "user:bob"})
        );
        let token = made["token"].as_str().expect("a token");
        assert!(token.starts_with("stair-svc.bot."), "{token}");
        let next = made["next"].as_str().expect("the next step");
        assert!(next.ends_with("service:bot reader"), "{next}");
        let row = made["id"].as_str().expect("a row id").to_owned();
        assert_eq!(
            h.control.secrets(),
            [(row, "bot".to_owned(), Some(id.to_owned()))]
        );

        let add = "api-keys/bot/secrets";
        let (status, second) = h.ask("POST", add, "bob", "").await;
        assert_eq!(status, 201, "{second}");
        assert_eq!(second["key"], made["key"]);
        let (status, third) = h.ask("POST", add, "bob", "").await;
        assert_eq!(
            (status, &third["code"]),
            (409, &json!("secret_limit")),
            "{third}"
        );
        for other in ["cy", "ana"] {
            let status = h.ask("POST", add, other, "").await.0;
            assert_eq!(status, 403, "{other} is not the owner");
        }
        assert_eq!(h.control.rows().len(), 2);

        let (status, relay) = h.create("ana", "relay").await;
        assert_eq!(
            (status, &relay["key"]["owner"]),
            (201, &Value::Null),
            "{relay}"
        );
        for _ in 0..2 {
            let status = h.ask("POST", "api-keys/relay/secrets", "ana", "").await.0;
            assert_eq!(status, 201, "a project key has no bound");
        }
        let status = h.ask("POST", "api-keys/relay/secrets", "bob", "").await.0;
        assert_eq!(status, 403);
        assert_eq!(h.control.rows().len(), 5);

        let (status, taken) = h.create("cy", "bot").await;
        assert_eq!(
            (status, &taken["code"]),
            (409, &json!("name_taken")),
            "{taken}"
        );
        let (status, full) = h.create("cy", "one-too-many").await;
        assert_eq!(
            (status, &full["code"]),
            (409, &json!("key_limit")),
            "{full}"
        );
        let calls = h.control.mint_calls();
        for body in [
            r#"{"name":"admin","role":"reader"}"#,
            r#"{"name":"x"}"#,
            r#"{"name":"src-x","role":"reader"}"#,
        ] {
            let status = h.ask("POST", "service-tokens", "cy", body).await.0;
            assert_eq!(status, 400, "{body}");
        }
        assert_eq!(h.keys.names(), ["bot", "relay"]);
        assert_eq!(
            h.control.mint_calls(),
            calls,
            "a refused body writes nothing"
        );
    }

    /// V15, AK-4: a mint that is refused, loses its reply or comes back with no key id leaves no
    /// key and no secret, and the key is removed by id even when the removal is refused.
    #[tokio::test]
    async fn p1310_a_create_that_fails_leaves_no_usable_key() {
        let cases = [
            (Mint::Refused(Code::Unavailable), false, 503),
            (Mint::Refused(Code::Internal), false, 500),
            (Mint::ReplyLost, false, 503),
            (Mint::ReplyLost, true, 503),
            (Mint::Older, false, 503),
        ];
        for (number, (mint, refuse_undo, want)) in cases.into_iter().enumerate() {
            let keys = FakeKeys {
                refuse_undo,
                ..FakeKeys::default()
            };
            let h = harness(FakeControl::default(), keys).await;
            h.control.set_mint(mint);

            let (status, body) = h.create("bob", "bot").await;

            assert_eq!(status, want, "case {number}: {body}");
            assert!(body["token"].is_null(), "case {number}");
            assert_eq!(
                h.keys.undone(),
                ["22222222-0000-4000-8000-000000000000"],
                "case {number}: removed by id"
            );
            assert_eq!(
                h.keys.names().len(),
                usize::from(refuse_undo),
                "case {number}"
            );
            assert_eq!(
                h.row_ids(),
                Vec::<String>::new(),
                "case {number}: no secret"
            );
        }
    }

    /// V15: an older controller adds no secret to a key that has one.
    #[tokio::test]
    async fn p1310_an_older_controller_adds_no_secret() {
        let h = harness(FakeControl::default(), FakeKeys::default()).await;
        assert_eq!(h.create("bob", "bot").await.0, 201);
        let held = h.row_ids();
        h.control.set_mint(Mint::Older);

        let (status, body) = h.ask("POST", "api-keys/bot/secrets", "bob", "").await;

        assert_eq!(status, 503, "{body}");
        assert_eq!(h.row_ids(), held);
        assert_eq!(h.keys.names(), ["bot"]);
    }

    /// V15: a caller that goes away mid-mint stops nothing: a create that succeeds stays, and
    /// one that fails is still undone.
    #[tokio::test]
    async fn p1310_a_caller_that_goes_away_does_not_stop_a_create() {
        for mint in [Mint::Served, Mint::ReplyLost] {
            let h = harness(FakeControl::default(), FakeKeys::default()).await;
            h.control.hold_mints(true);
            let router = h.router.clone();
            let request = tokio::spawn(async move {
                let body = r#"{"name":"bot","role":"reader"}"#;
                ask(router, "POST", "service-tokens", "bob", body).await
            });
            until(|| h.control.mint_calls() == 1).await;
            request.abort();
            assert!(request.await.expect_err("aborted").is_cancelled());
            h.control.set_mint(mint);

            h.control.hold_mints(false);

            if mint == Mint::Served {
                until(|| h.row_ids().len() == 1).await;
                assert_eq!(h.keys.names(), ["bot"]);
                assert_eq!(h.keys.undone(), Vec::<String>::new());
            } else {
                until(|| h.keys.names().is_empty() && h.row_ids().is_empty()).await;
                assert_eq!(h.keys.undone().len(), 1);
            }
        }
    }

    /// `bot` is `bob`'s; `relay` is a project key that takes unmarked secrets. The rows:
    /// `id-0` of `bot`, `id-1` of `relay` with no id, `id-2` a source's, `id-3` of an earlier
    /// key named `bot`, `id-4` with no id and `bot`'s name.
    async fn seeded() -> Harness {
        let secret = |n: u8| format!("{n}").repeat(64);
        let control = FakeControl::default()
            .with_key_secret("bot", "acme", &secret(1), BOT)
            .with_service("relay", Some("acme"), &secret(2), Some("reader"))
            .with_service("src-crm", Some("acme"), &secret(3), Some("writer"))
            .with_key_secret("bot", "acme", &secret(4), OLD)
            .with_service("bot", Some("acme"), &secret(5), Some("reader"));
        let keys = FakeKeys::holding(vec![
            key(BOT, "bot", Some("user:bob"), false),
            key(RELAY, "relay", None, true),
        ]);
        harness(control, keys).await
    }

    /// V19, D4 and D5: the admin's list says which key each secret names and whether any key
    /// accepts it, so a removed key's secret reads dead also after its name is used again.
    #[tokio::test]
    async fn p1310_the_admin_list_marks_the_secrets_no_key_accepts() {
        let h = seeded().await;

        let (status, body) = h.ask("GET", "service-tokens", "ana", "").await;

        assert_eq!(status, 200, "{body}");
        let row = |id: &str, name: &str, key: Value, dead: bool| json!({"id": id, "name": name, "key": key, "dead": dead});
        assert_eq!(
            body,
            json!({"tokens": [
                row("id-0", "bot", json!(BOT), false),
                row("id-1", "relay", Value::Null, false),
                row("id-2", "src-crm", Value::Null, false),
                row("id-3", "bot", json!(OLD), true),
                row("id-4", "bot", Value::Null, true),
            ]})
        );
        assert_eq!(h.ask("GET", "service-tokens", "bob", "").await.0, 403);
    }

    #[tokio::test]
    async fn p1310_a_keys_secrets_are_listed_to_its_owner_and_an_admin() {
        let h = seeded().await;
        let own = json!({"secrets": [{"id": "id-0"}]});

        for who in ["bob", "ana", "root"] {
            let got = h.ask("GET", "api-keys/bot/secrets", who, "").await;
            assert_eq!(got, (200, own.clone()), "{who}");
        }
        let relay = h.ask("GET", "api-keys/relay/secrets", "ana", "").await;
        assert_eq!(relay, (200, json!({"secrets": [{"id": "id-1"}]})));
        assert_eq!(h.ask("GET", "api-keys/bot/secrets", "cy", "").await.0, 403);
        assert_eq!(
            h.ask("GET", "api-keys/relay/secrets", "bob", "").await.0,
            403
        );
        assert_eq!(
            h.ask("GET", "api-keys/nope/secrets", "ana", "").await.0,
            404
        );
    }

    /// An owner revokes the secrets of their key and learns nothing about any other id; an admin
    /// revokes any secret of the org.
    #[tokio::test]
    async fn p1310_a_member_revokes_only_the_secrets_of_their_own_key() {
        let h = seeded().await;
        let at = |id: &str| format!("service-tokens/{id}");

        for id in ["id-1", "id-2", "id-3", "id-4", "id-9"] {
            let (status, body) = h.ask("DELETE", &at(id), "bob", "").await;
            assert_eq!(status, 404, "{id}: {body}");
            assert_eq!(body["message"], "The service token was not found.", "{id}");
        }
        assert_eq!(h.ask("DELETE", &at("id-0"), "cy", "").await.0, 404);
        assert_eq!(h.row_ids().len(), 5);

        assert_eq!(h.ask("DELETE", &at("id-0"), "bob", "").await.0, 204);
        for id in ["id-1", "id-2", "id-3"] {
            assert_eq!(h.ask("DELETE", &at(id), "ana", "").await.0, 204, "{id}");
        }
        assert_eq!(h.ask("DELETE", &at("id-4"), "root", "").await.0, 204);
        assert_eq!(h.row_ids(), Vec::<String>::new());
    }
}
