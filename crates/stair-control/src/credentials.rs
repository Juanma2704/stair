// SPDX-License-Identifier: Apache-2.0
//! Credentials the controller delivers over `StairControl` (P12.44 § 1.7): login-role
//! passwords, query tokens and the token-hash sets a server checks presented tokens
//! against. `stair-control` has no `stair-bridge` dependency; callers wrap
//! [`Credential`] in their own secret type.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant};

use rand::SeedableRng;
use rand::rngs::SmallRng;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio_util::sync::CancellationToken;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

use crate::backoff;
use crate::pb::control::stair_control_client::StairControlClient;
use crate::pb::control::{
    GetAccessTokenRequest, GetQueryTokenRequest, GetRoleCredentialRequest, ListTokenHashesRequest,
    ListTokenHashesResponse,
};

/// How often `spawn_refresh` asks for the hash sets.
const REFRESH_EVERY: Duration = Duration::from_secs(30);
/// The least time between two fetches that unmatched tokens ask for, so bad tokens cannot load
/// the controller.
const MISS_REFRESH_GAP: Duration = Duration::from_secs(1);
/// The deadline of one hash fetch: callers that missed wait on it.
const HASHES_DEADLINE: Duration = Duration::from_secs(10);
/// A hash set older than this is not trusted: a revoked token must not outlive failing refreshes.
const HASHES_MAX_AGE: Duration = Duration::from_secs(90);
/// Spec secret names the controller serves start with this; the request drops `pg-`.
const ROLE_SECRET_PREFIX: &str = "pg-stair_";
const SECRET_NAME_PREFIX: &str = "pg-";
/// The deadline of one access-token lookup (P17.4 PD2).
const ACCESS_TOKEN_DEADLINE: Duration = Duration::from_secs(2);

/// A secret as the controller sent it. `Debug` never shows it.
#[derive(Clone, PartialEq, Eq)]
pub struct Credential(String);

impl Credential {
    #[must_use]
    pub const fn new(secret: String) -> Self {
        Self(secret)
    }

    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Every variant is retryable at the caller, `FailedPrecondition` included: one
/// controller with a stale key must not stop running tasks for good.
#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error("credential call failed: {0}")]
    Rpc(#[from] Status),
    #[error("controller sent a token hash that is not 32 bytes")]
    BadHash,
    #[error("the controller sent a token hash page that does not advance")]
    BadPage,
    #[error("fetch cancelled")]
    Cancelled,
}

/// `true` when both slices are equal; unequal lengths are `false`, not a panic.
#[must_use]
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.ct_eq(b).into()
}

/// The kind of a service-token row whose wire `kind` is absent (P19.3 PD12).
const SERVICE_KIND: &str = "service";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceHash {
    pub id: String,
    pub org: Option<String>,
    pub name: String,
    pub sha256: [u8; 32],
    /// `admin`, `writer` or `reader` for an org token; `None` for a global one (PD21).
    pub role: Option<String>,
    /// `None` for a service token; `Some("deploy")` for a deploy key (P19.3 PD12).
    pub kind: Option<String>,
    /// The API key this secret belongs to (P13.10 D5).
    pub key_id: Option<String>,
}

/// The hash sets of query tokens (per org) and service tokens.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TokenHashes {
    query: Vec<(String, [u8; 32])>,
    /// By token name, so a request compares only the rows of the name it carries.
    service: HashMap<String, Vec<ServiceHash>>,
}

fn sha256_array(bytes: &[u8]) -> Result<[u8; 32], FetchError> {
    bytes.try_into().map_err(|_| FetchError::BadHash)
}

impl TokenHashes {
    fn from_wire(wire: ListTokenHashesResponse) -> Result<Self, FetchError> {
        let query = wire
            .query
            .into_iter()
            .map(|row| Ok((row.org_id, sha256_array(&row.sha256)?)))
            .collect::<Result<_, FetchError>>()?;
        let mut service: HashMap<String, Vec<ServiceHash>> = HashMap::new();
        for row in wire.service {
            let row = ServiceHash {
                id: row.id,
                org: row.org_id,
                name: row.name,
                sha256: sha256_array(&row.sha256)?,
                role: row.role,
                kind: row.kind,
                key_id: row.key_id,
            };
            service.entry(row.name.clone()).or_default().push(row);
        }
        Ok(Self { query, service })
    }

    /// Hashes `presented` and compares it with the hash stored for `org`.
    #[must_use]
    pub fn matches_query(&self, org: &str, presented: &str) -> bool {
        let digest = Sha256::digest(presented.as_bytes());
        !presented.is_empty()
            && self
                .query
                .iter()
                .any(|(stored_org, hash)| stored_org == org && ct_eq(hash, &digest))
    }

    /// The row of the token name `name` and of `kind` (`service` or `deploy`) whose stored hash
    /// equals the hash of `presented`. A row with no kind is a service token (P19.3 PD12), so a deploy key never
    /// passes as a service token, nor the reverse.
    #[must_use]
    pub fn match_service(&self, name: &str, presented: &str, kind: &str) -> Option<&ServiceHash> {
        let digest = Sha256::digest(presented.as_bytes());
        if presented.is_empty() {
            return None;
        }
        self.service.get(name)?.iter().find(|row| {
            row.kind.as_deref().unwrap_or(SERVICE_KIND) == kind && ct_eq(&row.sha256, &digest)
        })
    }
}

/// One access-token row as `GetAccessToken` answers it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessTokenLookup {
    pub person: String,
    pub sha256: [u8; 32],
    pub project: Option<String>,
    pub expires_at: i64,
}

struct Inner {
    channel: Channel,
    bootstrap: Credential,
    worker: RwLock<Option<(String, Credential)>>,
    passwords: Mutex<HashMap<String, Credential>>,
    /// Counts `refused` calls: a password fetched before one is not cached after it.
    refusals: AtomicU64,
    /// Query tokens by org, dropped whenever the hash sets are replaced so a re-key reaches them
    /// as fast as it reaches the hashes.
    query_tokens: Mutex<HashMap<String, Credential>>,
    /// The set and when it was fetched.
    hashes: RwLock<(Arc<TokenHashes>, Instant)>,
    /// When the last fetch an unmatched token asked for started.
    miss_fetch: Arc<tokio::sync::Mutex<Option<tokio::time::Instant>>>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The controller's credential RPCs behind one cache. Cheap to clone.
#[derive(Clone)]
pub struct CredentialClient {
    inner: Arc<Inner>,
}

fn header(text: &str) -> Result<MetadataValue<Ascii>, Status> {
    let mut value: MetadataValue<Ascii> = text
        .parse()
        .map_err(|_| Status::invalid_argument("credential is not valid header text"))?;
    value.set_sensitive(true);
    Ok(value)
}

impl CredentialClient {
    #[must_use]
    pub fn new(channel: Channel, bootstrap: Credential) -> Self {
        Self {
            inner: Arc::new(Inner {
                channel,
                bootstrap,
                worker: RwLock::new(None),
                passwords: Mutex::new(HashMap::new()),
                refusals: AtomicU64::new(0),
                query_tokens: Mutex::new(HashMap::new()),
                hashes: RwLock::new((Arc::new(TokenHashes::default()), Instant::now())),
                miss_fetch: Arc::default(),
            }),
        }
    }

    /// Call after `RegisterWorker`; later calls carry the worker id and secret.
    pub fn set_worker(&self, id: String, secret: Credential) {
        let mut worker = self
            .inner
            .worker
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        *worker = Some((id, secret));
    }

    /// Adds the bootstrap and worker metadata; for other `StairControl` clients.
    pub fn intercept(&self) -> impl Interceptor + Clone {
        let inner = Arc::clone(&self.inner);
        move |mut request: Request<()>| {
            let metadata = request.metadata_mut();
            let bearer = format!("Bearer {}", inner.bootstrap.expose());
            metadata.insert("authorization", header(&bearer)?);
            let worker = inner.worker.read().unwrap_or_else(PoisonError::into_inner);
            if let Some((id, secret)) = worker.as_ref() {
                metadata.insert("x-stair-worker-id", header(id)?);
                metadata.insert("x-stair-worker-secret", header(secret.expose())?);
            }
            Ok(request)
        }
    }

    fn rpc(&self) -> StairControlClient<InterceptedService<Channel, impl Interceptor + Clone>> {
        StairControlClient::with_interceptor(self.inner.channel.clone(), self.intercept())
    }

    /// `name` is a spec secret name. `None` when it does not start with `pg-stair_`: the
    /// caller then asks its `SecretSource`. The request carries the name without `pg-`.
    pub async fn role_password(&self, name: &str) -> Option<Result<Credential, FetchError>> {
        if !name.starts_with(ROLE_SECRET_PREFIX) {
            return None;
        }
        Some(self.cached_password(name).await)
    }

    async fn cached_password(&self, name: &str) -> Result<Credential, FetchError> {
        if let Some(password) = locked(&self.inner.passwords).get(name) {
            return Ok(password.clone());
        }
        let refusals = self.inner.refusals.load(Ordering::SeqCst);
        let role = name
            .strip_prefix(SECRET_NAME_PREFIX)
            .unwrap_or(name)
            .to_owned();
        let reply = self
            .rpc()
            .get_role_credential(GetRoleCredentialRequest { role })
            .await?;
        let password = Credential::new(reply.into_inner().password);
        let mut held = locked(&self.inner.passwords);
        // A refusal that arrived during the call made this password stale: use it once, keep nothing.
        if self.inner.refusals.load(Ordering::SeqCst) == refusals {
            held.insert(name.to_owned(), password.clone());
        }
        Ok(password)
    }

    /// Drops the cached password of `name`; the next call fetches.
    pub fn refused(&self, name: &str) {
        let mut held = locked(&self.inner.passwords);
        self.inner.refusals.fetch_add(1, Ordering::SeqCst);
        held.remove(name);
    }

    /// The query token of `org`. Held until the next hash refresh, so a read costs no call.
    pub async fn query_token(&self, org: &str) -> Result<Credential, FetchError> {
        if let Some(token) = locked(&self.inner.query_tokens).get(org) {
            return Ok(token.clone());
        }
        let request = GetQueryTokenRequest {
            org_id: org.to_owned(),
        };
        let reply = self.rpc().get_query_token(request).await?;
        let token = Credential::new(reply.into_inner().token);
        locked(&self.inner.query_tokens).insert(org.to_owned(), token.clone());
        Ok(token)
    }

    /// `None` when the controller answers NOT_FOUND. A hash that is not 32 bytes is
    /// `FetchError::BadHash`. Never cached here.
    pub async fn access_token(&self, id: &str) -> Result<Option<AccessTokenLookup>, FetchError> {
        let mut request = Request::new(GetAccessTokenRequest { id: id.to_owned() });
        request.set_timeout(ACCESS_TOKEN_DEADLINE);
        // tonic starts `grpc-timeout` once the channel is ready; this bound also covers connecting.
        let answered =
            tokio::time::timeout(ACCESS_TOKEN_DEADLINE, self.rpc().get_access_token(request))
                .await
                .unwrap_or_else(|_| {
                    Err(Status::deadline_exceeded("access token lookup timed out"))
                });
        let row = match answered {
            Ok(reply) => reply.into_inner(),
            Err(status) if status.code() == Code::NotFound => return Ok(None),
            Err(status) => return Err(status.into()),
        };
        Ok(Some(AccessTokenLookup {
            person: row.person,
            sha256: sha256_array(&row.sha256)?,
            project: row.project,
            expires_at: row.expires_at,
        }))
    }

    /// The latest hashes: empty until `first_hashes`, then replaced by `spawn_refresh`.
    /// Empty again once the last successful fetch is older than `HASHES_MAX_AGE` (fail closed).
    #[must_use]
    pub fn hashes(&self) -> Arc<TokenHashes> {
        let hashes = self
            .inner
            .hashes
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let (set, fetched_at) = &*hashes;
        if fetched_at.elapsed() > HASHES_MAX_AGE {
            return Arc::default();
        }
        Arc::clone(set)
    }

    /// Every page of the hash list, and when the fetch started: the set ages from there. Any
    /// failed page fails the whole fetch.
    async fn fetch_hashes(&self) -> Result<(TokenHashes, Instant), FetchError> {
        let started = Instant::now();
        let mut all = ListTokenHashesResponse::default();
        let mut after = String::new();
        loop {
            let page = self.hash_page(after.clone()).await?;
            let is_empty = page.query.is_empty() && page.service.is_empty();
            all.query.extend(page.query);
            all.service.extend(page.service);
            let Some(next) = page.next else {
                return Ok((TokenHashes::from_wire(all)?, started));
            };
            // A faulty controller must not loop the client.
            if is_empty || next == after {
                return Err(FetchError::BadPage);
            }
            after = next;
        }
    }

    async fn hash_page(&self, after: String) -> Result<ListTokenHashesResponse, FetchError> {
        let mut request = Request::new(ListTokenHashesRequest { after: Some(after) });
        request.set_timeout(HASHES_DEADLINE);
        // As in `access_token`: this bound also covers connecting.
        let reply = tokio::time::timeout(HASHES_DEADLINE, self.rpc().list_token_hashes(request))
            .await
            .map_err(|_| Status::deadline_exceeded("token hash fetch timed out"))??;
        Ok(reply.into_inner())
    }

    fn store_hashes(&self, (fetched, started): (TokenHashes, Instant)) {
        let mut hashes = self
            .inner
            .hashes
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        *hashes = (Arc::new(fetched), started);
        locked(&self.inner.query_tokens).clear();
    }

    /// Blocks, retrying with backoff, until the first `ListTokenHashes` succeeds or
    /// `cancel` fires. A process calls it at boot before it serves, then `spawn_refresh`.
    pub async fn first_hashes(&self, cancel: &CancellationToken) -> Result<(), FetchError> {
        let mut delays = backoff::reconnect(SmallRng::from_os_rng());
        loop {
            let fetched = tokio::select! {
                () = cancel.cancelled() => return Err(FetchError::Cancelled),
                fetched = self.fetch_hashes() => fetched,
            };
            let error = match fetched {
                Ok(hashes) => {
                    self.store_hashes(hashes);
                    return Ok(());
                }
                Err(error) => error,
            };
            tracing::warn!(%error, "first token hash fetch failed; retrying");
            let delay = delays.next().unwrap_or(REFRESH_EVERY);
            tokio::select! {
                () = cancel.cancelled() => return Err(FetchError::Cancelled),
                () = tokio::time::sleep(delay) => {}
            }
        }
    }

    /// One refresh. A failure keeps the last set until it ages out.
    async fn refresh(&self) {
        match self.fetch_hashes().await {
            Ok(hashes) => self.store_hashes(hashes),
            Err(error) => {
                tracing::warn!(%error, "token hash refresh failed; the set expires if refreshes keep failing")
            }
        }
    }

    /// Fetches the hashes again for a token that matched none, so a token minted a moment ago
    /// works at once. Callers that waited share one fetch, and these fetches start at least
    /// `MISS_REFRESH_GAP` apart. A started fetch finishes even when its caller is dropped.
    pub async fn refresh_after_miss(&self) {
        let asked = tokio::time::Instant::now();
        let mut last = Arc::clone(&self.inner.miss_fetch).lock_owned().await;
        if let Some(started) = *last {
            // A fetch that started after the caller asked has seen its token.
            if started >= asked {
                return;
            }
            tokio::time::sleep_until(started + MISS_REFRESH_GAP).await;
        }
        *last = Some(tokio::time::Instant::now());
        // Its own task, holding the lock: a client that disconnects must not end the fetch.
        let client = self.clone();
        let fetch = tokio::spawn(async move {
            client.refresh().await;
            drop(last);
        });
        if let Err(error) = fetch.await {
            tracing::error!(%error, "token hash fetch task failed");
        }
    }

    /// Refreshes the hashes every 30 s until `cancel` fires.
    pub fn spawn_refresh(&self, cancel: CancellationToken) {
        let client = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    () = tokio::time::sleep(REFRESH_EVERY) => client.refresh().await,
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio_stream::wrappers::ReceiverStream;
    use tonic::Response;
    use tonic::transport::{Endpoint, Server, Uri};

    use super::*;
    use crate::pb;
    use crate::pb::control::stair_control_server::{StairControl, StairControlServer};
    use crate::pb::control::{
        GetAccessTokenResponse, GetRoleCredentialResponse, GetRuntimeKeyRequest,
        GetRuntimeKeyResponse, ListTokenHashesRequest, ListTokenHashesResponse, QueryHash,
    };

    #[derive(Default)]
    struct State {
        role_calls: AtomicUsize,
        query_calls: AtomicUsize,
        hash_calls: AtomicUsize,
        hash_asked: Mutex<Vec<Option<String>>>,
        roles: Mutex<Vec<String>>,
        metadata: Mutex<Vec<(String, String)>>,
        hash_script: Mutex<VecDeque<Result<ListTokenHashesResponse, Status>>>,
        access_script: Mutex<VecDeque<Result<GetAccessTokenResponse, Status>>>,
        /// The id and `grpc-timeout` of each access-token lookup.
        access_asked: Mutex<Vec<(String, String)>>,
    }

    #[derive(Clone, Default)]
    struct Fake(Arc<State>);

    fn text(request: &Request<GetRoleCredentialRequest>, key: &str) -> String {
        request
            .metadata()
            .get(key)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned()
    }

    #[tonic::async_trait]
    impl StairControl for Fake {
        type SubscribeStream = ReceiverStream<Result<pb::catalog::CatalogEvent, Status>>;

        async fn get_role_credential(
            &self,
            request: Request<GetRoleCredentialRequest>,
        ) -> Result<Response<GetRoleCredentialResponse>, Status> {
            self.0.role_calls.fetch_add(1, Ordering::SeqCst);
            let seen = [
                ("authorization", text(&request, "authorization")),
                ("worker", text(&request, "x-stair-worker-id")),
                ("secret", text(&request, "x-stair-worker-secret")),
            ];
            *self.0.metadata.lock().unwrap() = seen.map(|(k, v)| (k.to_owned(), v)).to_vec();
            let role = request.into_inner().role;
            self.0.roles.lock().unwrap().push(role.clone());
            Ok(Response::new(GetRoleCredentialResponse {
                password: format!("pw-{role}"),
            }))
        }

        async fn get_runtime_key(
            &self,
            _: Request<GetRuntimeKeyRequest>,
        ) -> Result<Response<GetRuntimeKeyResponse>, Status> {
            Err(Status::unimplemented("get_runtime_key"))
        }

        async fn list_token_hashes(
            &self,
            request: Request<ListTokenHashesRequest>,
        ) -> Result<Response<ListTokenHashesResponse>, Status> {
            self.0.hash_calls.fetch_add(1, Ordering::SeqCst);
            let after = request.into_inner().after;
            self.0.hash_asked.lock().unwrap().push(after);
            let next = self.0.hash_script.lock().unwrap().pop_front();
            next.unwrap_or_else(|| Err(Status::unavailable("script is empty")))
                .map(Response::new)
        }

        async fn register_worker(
            &self,
            _request: Request<pb::control::RegisterWorkerRequest>,
        ) -> Result<Response<pb::control::RegisterWorkerResponse>, Status> {
            Err(Status::unimplemented("register_worker"))
        }

        async fn activate_worker(
            &self,
            _request: Request<pb::control::ActivateWorkerRequest>,
        ) -> Result<Response<pb::control::ActivateWorkerResponse>, Status> {
            Err(Status::unimplemented("activate_worker"))
        }

        async fn heartbeat(
            &self,
            _request: Request<pb::control::HeartbeatRequest>,
        ) -> Result<Response<pb::control::HeartbeatResponse>, Status> {
            Err(Status::unimplemented("heartbeat"))
        }

        async fn get_instance_config(
            &self,
            _request: Request<pb::control::GetInstanceConfigRequest>,
        ) -> Result<Response<pb::control::GetInstanceConfigResponse>, Status> {
            Err(Status::unimplemented("get_instance_config"))
        }

        async fn set_schedulable(
            &self,
            _request: Request<pb::control::SetSchedulableRequest>,
        ) -> Result<Response<pb::control::SetSchedulableResponse>, Status> {
            Err(Status::unimplemented("set_schedulable"))
        }

        async fn apply_pipeline(
            &self,
            _request: Request<pb::control::ApplyPipelineRequest>,
        ) -> Result<Response<pb::control::ApplyPipelineResponse>, Status> {
            Err(Status::unimplemented("apply_pipeline"))
        }

        async fn drop_pipeline(
            &self,
            _request: Request<pb::control::DropPipelineRequest>,
        ) -> Result<Response<pb::control::DropPipelineResponse>, Status> {
            Err(Status::unimplemented("drop_pipeline"))
        }

        async fn declare_lakehouse_table(
            &self,
            _request: Request<pb::control::DeclareLakehouseTableRequest>,
        ) -> Result<Response<pb::control::DeclareLakehouseTableResponse>, Status> {
            Err(Status::unimplemented("declare_lakehouse_table"))
        }

        async fn get_stair_table(
            &self,
            _request: Request<pb::control::GetStairTableRequest>,
        ) -> Result<Response<pb::control::GetStairTableResponse>, Status> {
            Err(Status::unimplemented("get_stair_table"))
        }

        async fn list_stair_tables(
            &self,
            _request: Request<pb::control::ListStairTablesRequest>,
        ) -> Result<Response<pb::control::ListStairTablesResponse>, Status> {
            Err(Status::unimplemented("list_stair_tables"))
        }

        async fn org_exists(
            &self,
            _request: Request<pb::control::OrgExistsRequest>,
        ) -> Result<Response<pb::control::OrgExistsResponse>, Status> {
            Err(Status::unimplemented("org_exists"))
        }

        async fn get_query_token(
            &self,
            request: Request<pb::control::GetQueryTokenRequest>,
        ) -> Result<Response<pb::control::GetQueryTokenResponse>, Status> {
            self.0.query_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(pb::control::GetQueryTokenResponse {
                token: format!("qt-{}", request.into_inner().org_id),
            }))
        }

        async fn mint_service_token(
            &self,
            _request: Request<pb::control::MintServiceTokenRequest>,
        ) -> Result<Response<pb::control::MintServiceTokenResponse>, Status> {
            Err(Status::unimplemented("mint_service_token"))
        }

        async fn list_service_tokens(
            &self,
            _request: Request<pb::control::ListServiceTokensRequest>,
        ) -> Result<Response<pb::control::ListServiceTokensResponse>, Status> {
            Err(Status::unimplemented("list_service_tokens"))
        }

        async fn revoke_service_token(
            &self,
            _request: Request<pb::control::RevokeServiceTokenRequest>,
        ) -> Result<Response<pb::control::RevokeServiceTokenResponse>, Status> {
            Err(Status::unimplemented("revoke_service_token"))
        }

        async fn create_access_token(
            &self,
            _request: Request<pb::control::CreateAccessTokenRequest>,
        ) -> Result<Response<pb::control::CreateAccessTokenResponse>, Status> {
            Err(Status::unimplemented("create_access_token"))
        }

        async fn list_access_tokens(
            &self,
            _request: Request<pb::control::ListAccessTokensRequest>,
        ) -> Result<Response<pb::control::ListAccessTokensResponse>, Status> {
            Err(Status::unimplemented("list_access_tokens"))
        }

        async fn revoke_access_token(
            &self,
            _request: Request<pb::control::RevokeAccessTokenRequest>,
        ) -> Result<Response<pb::control::RevokeAccessTokenResponse>, Status> {
            Err(Status::unimplemented("revoke_access_token"))
        }

        async fn get_access_token(
            &self,
            request: Request<pb::control::GetAccessTokenRequest>,
        ) -> Result<Response<GetAccessTokenResponse>, Status> {
            let timeout = request
                .metadata()
                .get("grpc-timeout")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            let asked = (request.into_inner().id, timeout);
            self.0.access_asked.lock().unwrap().push(asked);
            let next = self.0.access_script.lock().unwrap().pop_front();
            next.unwrap_or_else(|| Err(Status::unavailable("script is empty")))
                .map(Response::new)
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
            Err(Status::unimplemented("subscribe"))
        }
    }

    async fn client(fake: &Fake) -> CredentialClient {
        let (client_io, server_io) = tokio::io::duplex(1024 * 1024);
        let server = StairControlServer::new(fake.clone());
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(server)
                .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(server_io)))
                .await;
        });
        let mut client_io = Some(client_io);
        let connector = tower::service_fn(move |_: Uri| {
            let io = client_io.take();
            async move {
                io.map(hyper_util::rt::TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("duplex connector already used"))
            }
        });
        let channel = Endpoint::from_static("http://duplex")
            .connect_with_connector(connector)
            .await
            .unwrap();
        CredentialClient::new(channel, Credential::new("boot".to_owned()))
    }

    /// PD2: `grpc-timeout` starts only once the channel is ready, so a connect that never
    /// completes needs the caller's own bound.
    #[tokio::test(start_paused = true)]
    async fn credentials_access_token_deadline_covers_connecting() {
        let connector = tower::service_fn(|_: Uri| {
            std::future::pending::<
                Result<hyper_util::rt::TokioIo<tokio::io::DuplexStream>, std::io::Error>,
            >()
        });
        let channel = Endpoint::from_static("http://stuck").connect_with_connector_lazy(connector);
        let client = CredentialClient::new(channel, Credential::new("boot".to_owned()));
        let asked = tokio::time::Instant::now();

        let answer = tokio::time::timeout(Duration::from_secs(60), client.access_token("id"))
            .await
            .expect("the lookup bounds itself");

        assert!(
            matches!(&answer, Err(FetchError::Rpc(status)) if status.code() == Code::DeadlineExceeded),
            "{answer:?}"
        );
        assert!(asked.elapsed() < ACCESS_TOKEN_DEADLINE + Duration::from_millis(100));
    }

    /// A client whose connect never completes, so every call hangs.
    fn stuck_client() -> CredentialClient {
        let connector = tower::service_fn(|_: Uri| {
            std::future::pending::<
                Result<hyper_util::rt::TokioIo<tokio::io::DuplexStream>, std::io::Error>,
            >()
        });
        let channel = Endpoint::from_static("http://stuck").connect_with_connector_lazy(connector);
        CredentialClient::new(channel, Credential::new("boot".to_owned()))
    }

    #[tokio::test(start_paused = true)]
    async fn credentials_miss_fetch_ends_when_the_controller_hangs() {
        let client = stuck_client();

        tokio::time::timeout(Duration::from_secs(60), client.refresh_after_miss())
            .await
            .expect("the fetch bounds itself");
    }

    /// A caller that goes away does not end its fetch, so the next one still waits for it.
    #[tokio::test(start_paused = true)]
    async fn credentials_miss_fetch_outlives_its_cancelled_caller() {
        let client = stuck_client();
        let first = tokio::spawn({
            let client = client.clone();
            async move { client.refresh_after_miss().await }
        });
        tokio::time::sleep(Duration::from_millis(1)).await;
        first.abort();
        let asked = tokio::time::Instant::now();

        tokio::time::timeout(Duration::from_secs(60), client.refresh_after_miss())
            .await
            .expect("the fetch bounds itself");

        // The rest of the first fetch, then one of its own.
        assert!(asked.elapsed() > HASHES_DEADLINE + HASHES_DEADLINE / 2);
    }

    #[tokio::test]
    async fn credentials_misses_share_a_fetch_and_are_spaced() {
        let fake = Fake::default();
        let client = client(&fake).await;
        let asked = tokio::time::Instant::now();

        // The first starts a fetch; the two that ask while it runs share the next one.
        tokio::join!(
            client.refresh_after_miss(),
            client.refresh_after_miss(),
            client.refresh_after_miss()
        );

        assert_eq!(fake.0.hash_calls.load(Ordering::SeqCst), 2);
        assert!(asked.elapsed() >= MISS_REFRESH_GAP);
    }

    fn hash_of(token: &str) -> Vec<u8> {
        Sha256::digest(token.as_bytes()).to_vec()
    }

    fn one_query_hash() -> ListTokenHashesResponse {
        ListTokenHashesResponse {
            query: vec![QueryHash {
                org_id: "a".to_owned(),
                sha256: hash_of("tok"),
            }],
            service: Vec::new(),
            next: None,
        }
    }

    #[tokio::test]
    async fn credentials_role_password_is_cached_until_refused() {
        let fake = Fake::default();
        let client = client(&fake).await;
        client.set_worker("7".to_owned(), Credential::new("sec".to_owned()));
        let first = client
            .role_password("pg-stair_a_writer")
            .await
            .unwrap()
            .unwrap();
        let again = client
            .role_password("pg-stair_a_writer")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (first.expose(), again.expose()),
            ("pw-stair_a_writer", "pw-stair_a_writer")
        );
        assert_eq!(fake.0.role_calls.load(Ordering::SeqCst), 1);
        assert_eq!(*fake.0.roles.lock().unwrap(), ["stair_a_writer"]);
        let seen = fake.0.metadata.lock().unwrap().clone();
        let expected = [
            ("authorization", "Bearer boot"),
            ("worker", "7"),
            ("secret", "sec"),
        ];
        assert_eq!(seen, expected.map(|(k, v)| (k.to_owned(), v.to_owned())));

        client.refused("pg-stair_a_writer");
        client
            .role_password("pg-stair_a_writer")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fake.0.role_calls.load(Ordering::SeqCst), 2);

        assert!(client.role_password("pg-other").await.is_none());
        assert_eq!(fake.0.role_calls.load(Ordering::SeqCst), 2);
        let shown = format!("{first:?}");
        assert_eq!(shown, "<redacted>");
        assert!(!shown.contains("pw-"));
    }

    #[test]
    fn credentials_token_hashes_match_the_right_org_and_token_only() {
        let hashes = TokenHashes::from_wire(ListTokenHashesResponse {
            query: vec![QueryHash {
                org_id: "a".to_owned(),
                sha256: hash_of("tok"),
            }],
            service: vec![pb::control::ServiceHash {
                id: "i".to_owned(),
                org_id: Some("a".to_owned()),
                name: "n".to_owned(),
                sha256: hash_of("svc"),
                role: Some("writer".to_owned()),
                kind: None,
                key_id: None,
            }],
            next: None,
        })
        .unwrap();
        assert!(hashes.matches_query("a", "tok"));
        assert!(!hashes.matches_query("b", "tok"));
        assert!(!hashes.matches_query("a", "toj"));
        assert!(!hashes.matches_query("a", ""));
        assert_eq!(
            hashes
                .match_service("n", "svc", SERVICE_KIND)
                .map(|row| row.name.as_str()),
            Some("n")
        );
        assert_eq!(
            hashes
                .match_service("n", "svc", SERVICE_KIND)
                .and_then(|row| row.role.as_deref()),
            Some("writer")
        );
        assert!(hashes.match_service("n", "svd", SERVICE_KIND).is_none());
        assert!(hashes.match_service("n", "", SERVICE_KIND).is_none());
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"ab"));
        assert!(!ct_eq(b"", b"a"));
    }

    #[tokio::test]
    async fn credentials_access_token_answers_a_row_none_a_bad_hash_or_the_error() {
        let fake = Fake::default();
        let row = |sha256: Vec<u8>| GetAccessTokenResponse {
            person: "user:ana".to_owned(),
            sha256,
            project: Some("shop".to_owned()),
            expires_at: 42,
        };
        {
            let mut script = fake.0.access_script.lock().unwrap();
            script.push_back(Ok(row(hash_of("s"))));
            script.push_back(Err(Status::not_found("no such token")));
            script.push_back(Ok(row(vec![1; 31])));
            script.push_back(Err(Status::unavailable("down")));
        }
        let client = client(&fake).await;

        let found = client.access_token("id-1").await.unwrap();
        assert_eq!(
            found,
            Some(AccessTokenLookup {
                person: "user:ana".to_owned(),
                sha256: Sha256::digest(b"s").into(),
                project: Some("shop".to_owned()),
                expires_at: 42,
            })
        );
        assert_eq!(client.access_token("id-1").await.unwrap(), None);
        assert!(matches!(
            client.access_token("id-1").await,
            Err(FetchError::BadHash)
        ));
        assert!(matches!(
            client.access_token("id-1").await,
            Err(FetchError::Rpc(status)) if status.code() == Code::Unavailable
        ));
        // Four calls, none cached, each with the 2 s deadline.
        let asked = fake.0.access_asked.lock().unwrap().clone();
        assert_eq!(asked, vec![("id-1".to_owned(), "2000000u".to_owned()); 4]);
    }

    #[test]
    fn credentials_token_hashes_refuse_a_short_hash() {
        let wire = ListTokenHashesResponse {
            query: vec![QueryHash {
                org_id: "a".to_owned(),
                sha256: vec![1; 31],
            }],
            service: Vec::new(),
            next: None,
        };
        assert!(matches!(
            TokenHashes::from_wire(wire),
            Err(FetchError::BadHash)
        ));
    }

    #[tokio::test]
    async fn credentials_first_hashes_retries_until_success_then_refresh_keeps_the_set() {
        let fake = Fake::default();
        {
            let mut script = fake.0.hash_script.lock().unwrap();
            script.push_back(Err(Status::unavailable("a")));
            script.push_back(Err(Status::failed_precondition("b")));
            script.push_back(Ok(one_query_hash()));
        }
        let client = client(&fake).await;
        client
            .first_hashes(&CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(fake.0.hash_calls.load(Ordering::SeqCst), 3);
        let before = client.hashes();
        assert!(before.matches_query("a", "tok"));

        client.refresh().await;
        assert_eq!(fake.0.hash_calls.load(Ordering::SeqCst), 4);
        assert_eq!(*client.hashes(), *before);
    }

    #[tokio::test]
    async fn credentials_first_hashes_stops_when_cancelled_during_retry() {
        let fake = Fake::default();
        let client = client(&fake).await;
        let cancel = CancellationToken::new();
        let waiting = {
            let (client, cancel) = (client.clone(), cancel.clone());
            tokio::spawn(async move { client.first_hashes(&cancel).await })
        };
        while fake.0.hash_calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        assert!(matches!(waiting.await.unwrap(), Err(FetchError::Cancelled)));
        assert!(!client.hashes().matches_query("a", "tok"));
    }

    #[tokio::test]
    async fn credential_client_query_token_is_held_until_the_hashes_are_replaced() {
        let fake = Fake::default();
        fake.0
            .hash_script
            .lock()
            .unwrap()
            .push_back(Ok(ListTokenHashesResponse::default()));
        let client = client(&fake).await;

        let first = client.query_token("acme").await.expect("token");
        client.query_token("acme").await.expect("held");
        assert_eq!(first.expose(), "qt-acme");
        assert_eq!(fake.0.query_calls.load(Ordering::SeqCst), 1);

        client
            .first_hashes(&CancellationToken::new())
            .await
            .expect("hashes");
        client.query_token("acme").await.expect("fetched again");
        assert_eq!(fake.0.query_calls.load(Ordering::SeqCst), 2);
    }

    /// Rows `from..to`, each a service token named `k` whose secret is its number.
    fn page(from: usize, to: usize, next: Option<&str>) -> ListTokenHashesResponse {
        ListTokenHashesResponse {
            query: Vec::new(),
            service: (from..to)
                .map(|number| pb::control::ServiceHash {
                    id: number.to_string(),
                    org_id: Some("a".to_owned()),
                    name: "k".to_owned(),
                    sha256: hash_of(&number.to_string()),
                    role: None,
                    kind: None,
                    key_id: Some("key".to_owned()),
                })
                .collect(),
            next: next.map(str::to_owned),
        }
    }

    fn held(client: &CredentialClient, number: usize) -> bool {
        let secret = number.to_string();
        client
            .hashes()
            .match_service("k", &secret, SERVICE_KIND)
            .is_some_and(|row| row.id == secret && row.key_id.as_deref() == Some("key"))
    }

    #[tokio::test]
    async fn credentials_p1310_every_page_is_held_and_a_failed_one_keeps_the_old_set() {
        let fake = Fake::default();
        let client = client(&fake).await;
        fake.0.hash_script.lock().unwrap().extend([
            Ok(page(0, 2_000, Some("p1"))),
            Ok(page(2_000, 4_000, Some("p2"))),
            Ok(page(4_000, 4_001, None)),
        ]);
        client.refresh().await;
        assert!((0..4_001).all(|number| held(&client, number)));
        let asked = fake.0.hash_asked.lock().unwrap().clone();
        assert_eq!(asked, ["", "p1", "p2"].map(|after| Some(after.to_owned())));

        fake.0.hash_script.lock().unwrap().extend([
            Ok(page(5_000, 5_001, Some("p1"))),
            Err(Status::unavailable("page two")),
        ]);
        client.refresh().await;
        assert!(held(&client, 0) && held(&client, 4_000) && !held(&client, 5_000));

        // An older controller sends the whole list and no `next`.
        let whole = Ok(page(6_000, 6_002, None));
        fake.0.hash_script.lock().unwrap().push_back(whole);
        client.refresh().await;
        assert!(held(&client, 6_001) && !held(&client, 0));
    }

    #[tokio::test]
    async fn credentials_p1310_a_page_that_does_not_advance_ends_the_fetch() {
        let fake = Fake::default();
        let client = client(&fake).await;
        let repeated = [
            Ok(page(0, 1, Some("p1"))),
            Ok(page(1, 2, Some("p1"))),
            Ok(page(2, 3, None)),
        ];
        let empty = [Ok(page(0, 0, Some("p1"))), Ok(page(0, 1, None))];
        for script in [repeated.to_vec(), empty.to_vec()] {
            *fake.0.hash_script.lock().unwrap() = script.into();
            let fetched = client.fetch_hashes().await;
            assert!(matches!(fetched, Err(FetchError::BadPage)), "{fetched:?}");
            assert_eq!(fake.0.hash_script.lock().unwrap().len(), 1);
        }
    }

    #[test]
    fn kind_match_service_filters_by_kind() {
        let row = |id: &str, secret: &str, kind: Option<&str>| pb::control::ServiceHash {
            id: id.to_owned(),
            org_id: Some("a".to_owned()),
            name: "web".to_owned(),
            sha256: hash_of(secret),
            role: None,
            kind: kind.map(str::to_owned),
            key_id: None,
        };
        let hashes = TokenHashes::from_wire(ListTokenHashesResponse {
            query: Vec::new(),
            service: vec![
                row("svc", "s1", None),
                row("named", "s2", Some("service")),
                row("dep", "d1", Some("deploy")),
            ],
            next: None,
        })
        .unwrap();
        let id = |presented: &str, kind: &str| {
            hashes
                .match_service("web", presented, kind)
                .map(|row| row.id.as_str())
        };
        assert_eq!(id("s1", SERVICE_KIND), Some("svc"));
        assert_eq!(id("s2", SERVICE_KIND), Some("named"));
        assert_eq!(id("d1", "deploy"), Some("dep"));
        assert_eq!(id("d1", SERVICE_KIND), None);
        assert_eq!(id("s1", "deploy"), None);
    }
}
