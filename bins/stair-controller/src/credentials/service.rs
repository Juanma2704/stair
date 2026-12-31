// SPDX-License-Identifier: Apache-2.0
//! The credential RPCs of `StairControl` (P12.44 § 1.6, § 4.4, § 4.5). The interceptor knows
//! the caller's kind. A worker proves its id with the secret `RegisterWorker` returned, and its
//! scope is the org set the loop publishes (PD10).

use std::sync::Arc;

use sha2::{Digest, Sha256};
use stair_catalog::{
    CredentialError, CredentialStore, OrgId, OrgRecords, RoleKind, ServiceTokenRow, TokenKind,
};
use stair_control::WorkerId;
use stair_control::pb::control::{
    GetQueryTokenRequest, GetQueryTokenResponse, GetRoleCredentialRequest,
    GetRoleCredentialResponse, GetRuntimeKeyRequest, GetRuntimeKeyResponse,
    ListServiceTokensRequest, ListServiceTokensResponse, ListTokenHashesRequest,
    ListTokenHashesResponse, MintServiceTokenRequest, MintServiceTokenResponse, QueryHash,
    RevokeServiceTokenRequest, RevokeServiceTokenResponse, RuntimeKey, ServiceHash,
    ServiceTokenInfo,
};
use tokio::sync::watch;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::identity::{Caller, CallerKind, caller, only};
use super::{OrgSets, Sealer, query_token_context, random_hex, role_context};
use crate::registry::WorkerRegistry;

/// Random bytes in a service token (256 bits, so an unsalted hash is enough, D10).
const TOKEN_BYTES: usize = 32;
const SERVICE_NAME_MAX: usize = 64;

pub(crate) struct CredentialService {
    store: Arc<dyn CredentialStore>,
    sealer: Arc<Sealer>,
    registry: Arc<WorkerRegistry>,
    orgs: watch::Receiver<OrgSets>,
    /// `None` when a test injects the job store alone; `GetRuntimeKey` then refuses.
    records: Option<Arc<dyn OrgRecords>>,
}

fn store_failure(error: &CredentialError) -> Status {
    tracing::error!(%error, "credential store failed");
    Status::internal("credential store failure")
}

fn denied() -> Status {
    Status::permission_denied("not allowed for this caller")
}

/// The text of a deploy key starts `stair-deploy.` (P19.3 PD12).
const DEPLOY_PREFIX: &str = "stair-deploy";

/// The kind a request names; absent means `service`.
fn token_kind(kind: Option<&str>) -> Result<TokenKind, Status> {
    match kind {
        None | Some("service") => Ok(TokenKind::Service),
        Some("deploy") => Ok(TokenKind::Deploy),
        Some(_) => Err(Status::invalid_argument("kind is service or deploy")),
    }
}

/// A deploy key holds no role, whatever the column default stored (P13.6 D4, P19.3 AM-3).
fn wire_role(kind: TokenKind, role: Option<String>) -> Option<String> {
    match kind {
        TokenKind::Service => role,
        TokenKind::Deploy => None,
    }
}

/// The roles an org service token may carry (PD21); the catalog's check holds the same three.
const SERVICE_ROLES: [&str; 3] = ["admin", "writer", "reader"];

/// A service token's name: it sits between dots in the token text.
fn valid_service_name(name: &str) -> bool {
    (1..=SERVICE_NAME_MAX).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// Rows in one page of `ListTokenHashes` (P13.10 D7). A row is under 512 bytes, so a page
/// stays near 1 MiB.
const HASH_PAGE_ROWS: u32 = 2_000;

fn service_hash(row: ServiceTokenRow) -> ServiceHash {
    ServiceHash {
        id: row.id.to_string(),
        org_id: row.org.map(|org| org.as_str().to_owned()),
        name: row.name,
        sha256: row.hash.to_vec(),
        role: wire_role(row.kind, row.role),
        kind: Some(row.kind.as_str().to_owned()),
        key_id: row.key_id.map(|id| id.to_string()),
    }
}

/// Deletes `org`'s service tokens named `src-<id>` for each of `ids`, the sources step 5 swept
/// (P14.6 E3, PD3).
pub(crate) async fn revoke_source_tokens(
    store: &dyn CredentialStore,
    org: &OrgId,
    ids: &[String],
) -> Result<(), CredentialError> {
    for row in store.service_tokens(Some(org)).await? {
        let swept = row
            .name
            .strip_prefix("src-")
            .is_some_and(|id| ids.iter().any(|swept| swept == id));
        if row.kind == TokenKind::Service && swept {
            store.delete_service_token(row.id).await?;
        }
    }
    Ok(())
}

impl CredentialService {
    pub(crate) fn new(
        store: Arc<dyn CredentialStore>,
        sealer: Arc<Sealer>,
        registry: Arc<WorkerRegistry>,
        orgs: watch::Receiver<OrgSets>,
        records: Option<Arc<dyn OrgRecords>>,
    ) -> Self {
        Self {
            store,
            sealer,
            registry,
            orgs,
            records,
        }
    }

    fn in_set(&self, worker: WorkerId, org: &OrgId) -> bool {
        self.orgs
            .borrow()
            .get(&worker)
            .is_some_and(|orgs| orgs.contains(org))
    }

    /// `context` names the row ([`role_context`], [`query_token_context`]): it is logged, never the value.
    fn open(&self, context: &str, key_id: &str, sealed: &[u8]) -> Result<String, Status> {
        self.sealer
            .open(key_id, context, sealed)
            .map(stair_bridge::Secret::into_inner)
            .map_err(|_| {
                tracing::error!(
                    context,
                    key_id,
                    "sealed credential cannot be opened with this key"
                );
                Status::failed_precondition("credential cannot be opened")
            })
    }

    pub(crate) async fn get_role_credential(
        &self,
        request: Request<GetRoleCredentialRequest>,
    ) -> Result<Response<GetRoleCredentialResponse>, Status> {
        let caller = caller(&request, &self.registry)?;
        let role = request.into_inner().role;
        let row = self
            .store
            .role(&role)
            .await
            .map_err(|error| store_failure(&error))?;
        // A missing role and a role the caller may not read answer alike, so no caller learns
        // which names exist.
        let row = match (row, caller) {
            (Some(row), Caller::TableApi) if row.kind == RoleKind::TableApi => row,
            // Batch reads the org's tables as the Table API role (PD-RW7), so a worker may read
            // that password for the orgs it serves.
            (Some(row), Caller::Worker(worker)) if self.in_set(worker, &row.org) => row,
            _ => return Err(denied()),
        };
        let password = self.open(&role_context(&role), &row.key_id, &row.sealed)?;
        Ok(Response::new(GetRoleCredentialResponse { password }))
    }

    pub(crate) async fn get_query_token(
        &self,
        request: Request<GetQueryTokenRequest>,
    ) -> Result<Response<GetQueryTokenResponse>, Status> {
        if matches!(caller(&request, &self.registry)?, Caller::Worker(_)) {
            return Err(denied());
        }
        let org = OrgId::new(request.into_inner().org_id);
        let rows = self
            .store
            .query_tokens()
            .await
            .map_err(|error| store_failure(&error))?;
        let row = rows
            .into_iter()
            .find(|row| row.org == org)
            .ok_or_else(|| Status::not_found("no query token for this org"))?;
        let token = self.open(&query_token_context(org.as_str()), &row.key_id, &row.sealed)?;
        Ok(Response::new(GetQueryTokenResponse { token }))
    }

    /// The org's runtime key, for the callers [`Self::get_role_credential`] admits for that
    /// org (P12.46 SA8). A runtime principal with no key id is no runtime key.
    pub(crate) async fn get_runtime_key(
        &self,
        request: Request<GetRuntimeKeyRequest>,
    ) -> Result<Response<GetRuntimeKeyResponse>, Status> {
        let caller = caller(&request, &self.registry)?;
        let org = OrgId::new(request.into_inner().org_id);
        if matches!(caller, Caller::Worker(worker) if !self.in_set(worker, &org)) {
            return Err(denied());
        }
        let records = self
            .records
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("no org records"))?;
        let app = records.app(&org).await.map_err(|error| {
            tracing::error!(%error, "org record read failed");
            Status::internal("org record read failure")
        })?;
        let key = app.and_then(|app| app.runtime).and_then(|runtime| {
            Some(RuntimeKey {
                principal: runtime.principal,
                key_id: runtime.key_id?.to_string(),
            })
        });
        Ok(Response::new(GetRuntimeKeyResponse { key }))
    }

    pub(crate) async fn list_token_hashes(
        &self,
        request: Request<ListTokenHashesRequest>,
    ) -> Result<Response<ListTokenHashesResponse>, Status> {
        let caller = caller(&request, &self.registry)?;
        let after = request.into_inner().after;
        let tokens = self
            .store
            .query_tokens()
            .await
            .map_err(|error| store_failure(&error))?;
        let reply = match caller {
            Caller::Worker(worker) => ListTokenHashesResponse {
                query: tokens
                    .into_iter()
                    .filter(|row| self.in_set(worker, &row.org))
                    .map(|row| QueryHash {
                        org_id: row.org.as_str().to_owned(),
                        sha256: row.hash.to_vec(),
                    })
                    .collect(),
                service: Vec::new(),
                next: None,
            },
            Caller::TableApi => {
                if let Some(after) = after {
                    return self.hash_page(&after).await.map(Response::new);
                }
                ListTokenHashesResponse {
                    query: Vec::new(),
                    service: self
                        .all_tokens()
                        .await?
                        .into_iter()
                        .map(service_hash)
                        .collect(),
                    next: None,
                }
            }
        };
        Ok(Response::new(reply))
    }

    /// The page of service hashes after `after`; empty asks for the first one.
    async fn hash_page(&self, after: &str) -> Result<ListTokenHashesResponse, Status> {
        let after = (!after.is_empty())
            .then(|| Uuid::parse_str(after))
            .transpose()
            .map_err(|_| Status::invalid_argument("page position is malformed"))?;
        let rows = self
            .store
            .service_tokens_after(after, HASH_PAGE_ROWS)
            .await
            .map_err(|error| store_failure(&error))?;
        // A short page is the last one.
        let next = rows
            .last()
            .filter(|_| rows.len() == HASH_PAGE_ROWS as usize)
            .map(|row| row.id.to_string());
        Ok(ListTokenHashesResponse {
            query: Vec::new(),
            service: rows.into_iter().map(service_hash).collect(),
            next,
        })
    }

    /// Every service-token row, global and per org; orgs are named by their query-token rows.
    async fn all_tokens(&self) -> Result<Vec<ServiceTokenRow>, Status> {
        let tokens = self
            .store
            .query_tokens()
            .await
            .map_err(|error| store_failure(&error))?;
        let mut rows = self
            .store
            .service_tokens(None)
            .await
            .map_err(|error| store_failure(&error))?;
        for token in &tokens {
            let org_rows = self
                .store
                .service_tokens(Some(&token.org))
                .await
                .map_err(|error| store_failure(&error))?;
            rows.extend(org_rows);
        }
        Ok(rows)
    }

    async fn find_token(&self, id: Uuid) -> Result<Option<ServiceTokenRow>, Status> {
        Ok(self
            .all_tokens()
            .await?
            .into_iter()
            .find(|row| row.id == id))
    }

    pub(crate) async fn mint_service_token(
        &self,
        request: Request<MintServiceTokenRequest>,
    ) -> Result<Response<MintServiceTokenResponse>, Status> {
        only(&request, CallerKind::TableApi)?;
        let MintServiceTokenRequest {
            org_id,
            name,
            role,
            kind,
            key_id,
            max_live,
        } = request.into_inner();
        if !valid_service_name(&name) || org_id.as_deref() == Some("") {
            return Err(Status::invalid_argument(
                "service token name or org is malformed",
            ));
        }
        let kind = token_kind(kind.as_deref())?;
        if kind == TokenKind::Deploy && (org_id.is_none() || role.is_some()) {
            return Err(Status::invalid_argument(
                "a deploy key needs an org and takes no role",
            ));
        }
        let role_ok = match (kind, &org_id, role.as_deref()) {
            (TokenKind::Deploy, ..) | (TokenKind::Service, None, None) => true,
            (TokenKind::Service, Some(_), Some(role)) => SERVICE_ROLES.contains(&role),
            (TokenKind::Service, Some(_), None) | (TokenKind::Service, None, Some(_)) => false,
        };
        if !role_ok {
            return Err(Status::invalid_argument(
                "an org service token needs a role of admin, writer or reader; a global one takes none",
            ));
        }
        let key_id = match key_id {
            None => None,
            Some(id) if kind == TokenKind::Service && org_id.is_some() => Some(
                Uuid::parse_str(&id)
                    .map_err(|_| Status::invalid_argument("key id is malformed"))?,
            ),
            Some(_) => {
                return Err(Status::invalid_argument(
                    "only an org service token takes a key id",
                ));
            }
        };
        if max_live.is_some() && key_id.is_none() {
            return Err(Status::invalid_argument("max_live needs a key id"));
        }
        let secret = random_hex(TOKEN_BYTES);
        let id = Uuid::new_v4();
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&Sha256::digest(secret.as_bytes()));
        let prefix = match (kind, org_id.is_some()) {
            (TokenKind::Deploy, _) => DEPLOY_PREFIX,
            (TokenKind::Service, true) => "stair-svc",
            (TokenKind::Service, false) => "stair-svc-global",
        };
        let row = ServiceTokenRow {
            id,
            org: org_id.map(OrgId::new),
            name: name.clone(),
            hash,
            role,
            kind,
            key_id,
        };
        let inserted = self
            .store
            .insert_service_token(row, max_live)
            .await
            .map_err(|error| store_failure(&error))?;
        if !inserted {
            return Err(Status::resource_exhausted(
                "this key holds its most secrets",
            ));
        }
        Ok(Response::new(MintServiceTokenResponse {
            id: id.to_string(),
            token: format!("{prefix}.{name}.{secret}"),
            key_id: key_id.map(|id| id.to_string()),
        }))
    }

    pub(crate) async fn list_service_tokens(
        &self,
        request: Request<ListServiceTokensRequest>,
    ) -> Result<Response<ListServiceTokensResponse>, Status> {
        only(&request, CallerKind::TableApi)?;
        let ListServiceTokensRequest { org_id, kind } = request.into_inner();
        let kind = token_kind(kind.as_deref())?;
        let org = org_id.map(OrgId::new);
        let rows = self
            .store
            .service_tokens(org.as_ref())
            .await
            .map_err(|error| store_failure(&error))?;
        let tokens = rows
            .into_iter()
            .filter(|row| row.kind == kind)
            .map(|row| ServiceTokenInfo {
                id: row.id.to_string(),
                org_id: row.org.map(|org| org.as_str().to_owned()),
                name: row.name,
                role: wire_role(row.kind, row.role),
                kind: Some(row.kind.as_str().to_owned()),
                key_id: row.key_id.map(|id| id.to_string()),
            })
            .collect();
        Ok(Response::new(ListServiceTokensResponse { tokens }))
    }

    pub(crate) async fn revoke_service_token(
        &self,
        request: Request<RevokeServiceTokenRequest>,
    ) -> Result<Response<RevokeServiceTokenResponse>, Status> {
        only(&request, CallerKind::TableApi)?;
        let RevokeServiceTokenRequest { id, kind } = request.into_inner();
        let kind = token_kind(kind.as_deref())?;
        let id = Uuid::parse_str(&id)
            .map_err(|_| Status::invalid_argument("service token id is malformed"))?;
        // A deploy-key route never revokes a service token, nor the reverse (PD12).
        if let Some(row) = self.find_token(id).await?
            && row.kind != kind
        {
            return Err(Status::not_found(format!(
                "no {} with this id",
                kind.as_str()
            )));
        }
        let revoked = self
            .store
            .delete_service_token(id)
            .await
            .map_err(|error| store_failure(&error))?;
        Ok(Response::new(RevokeServiceTokenResponse { revoked }))
    }
}

#[cfg(test)]
mod tests {
    use stair_bridge::SecretSource;
    use stair_catalog::{CatalogStoreBackend, RoleRow, SqlJobSpecStore};
    use stair_control::{ResourceGroup, ScopeId};
    use tonic::service::Interceptor;

    use super::*;
    use crate::credentials::identity::{WORKER_ID_HEADER, WORKER_SECRET_HEADER};
    use crate::credentials::{Identity, OrgSetWriter};
    use crate::registry::HostAddress;

    const KEY_A: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";
    const KEY_B: &str = "QkxVRSBTVUJNQVJJTkUgQkxVRSBTVUJNQVJJTkUgQkw=";
    const WORKER_TOKEN: &str = "worker-token";
    const API_TOKEN: &str = "api-token";

    fn sealer(key: &str) -> Arc<Sealer> {
        // One directory per call: parallel fixtures must not remove each other's key file.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "stair-service-{}-{n}-{}",
            std::process::id(),
            &key[..8]
        ));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("credential-key"), key).expect("key file");
        let sealer = Sealer::from_secrets(&SecretSource::with_root(&dir)).expect("key");
        let _ = std::fs::remove_dir_all(&dir);
        Arc::new(sealer)
    }

    struct Fixture {
        service: CredentialService,
        store: Arc<SqlJobSpecStore>,
        sealer: Arc<Sealer>,
        registry: Arc<WorkerRegistry>,
        orgs: OrgSetWriter,
        identity: Identity,
        worker: WorkerId,
        secret: String,
    }

    impl Fixture {
        async fn new() -> Self {
            let store = Arc::new(
                SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                    .await
                    .expect("an in-memory catalog always connects"),
            );
            let sealer = sealer(KEY_A);
            let registry = Arc::new(WorkerRegistry::new(std::time::Duration::from_secs(15)));
            let host = HostAddress::new("worker-0".to_owned(), 6700);
            let worker = registry
                .register(host, 4, ResourceGroup::new("default"), "0.1".to_owned())
                .worker_id();
            let secret = registry.issue_secret(worker).expect("registered");
            let (orgs, reader) = OrgSetWriter::channel();
            let service = CredentialService::new(
                Arc::clone(&store) as Arc<dyn CredentialStore>,
                Arc::clone(&sealer),
                Arc::clone(&registry),
                reader,
                Some(Arc::clone(&store) as Arc<dyn OrgRecords>),
            );
            Self {
                service,
                store,
                sealer,
                registry,
                orgs,
                identity: Identity::new(WORKER_TOKEN.to_owned(), API_TOKEN.to_owned()),
                worker,
                secret,
            }
        }

        async fn seed_role(&self, sealer: &Sealer, org: &str, kind: RoleKind, role: &str) {
            let row = RoleRow {
                role: role.to_owned(),
                org: OrgId::new(org.to_owned()),
                kind,
                sealed: sealer.seal(&role_context(role), &format!("password-of-{role}")),
                verifier: "SCRAM-SHA-256$4096:salt$stored:server".to_owned(),
                key_id: sealer.id().to_owned(),
            };
            self.store.insert_role(row).await.expect("insert");
        }

        /// A request through the real interceptor, as a worker with the right pair.
        fn worker_call<T>(&self, message: T) -> Request<T> {
            self.call(
                Some(WORKER_TOKEN),
                Some((self.worker.get().to_string(), self.secret.clone())),
                message,
            )
        }

        async fn ask(
            &self,
            worker: bool,
            role: &str,
        ) -> Result<Response<GetRoleCredentialResponse>, Status> {
            let request = if worker {
                self.worker_call(role_request(role))
            } else {
                self.api_call(role_request(role))
            };
            self.service.get_role_credential(request).await
        }

        fn api_call<T>(&self, message: T) -> Request<T> {
            self.call(Some(API_TOKEN), None, message)
        }

        fn call<T>(
            &self,
            token: Option<&str>,
            worker: Option<(String, String)>,
            message: T,
        ) -> Request<T> {
            let mut request = Request::new(());
            if let Some(token) = token {
                let bearer = format!("Bearer {token}").parse().expect("ascii");
                request.metadata_mut().insert("authorization", bearer);
            }
            if let Some((id, secret)) = worker {
                request
                    .metadata_mut()
                    .insert(WORKER_ID_HEADER, id.parse().expect("ascii"));
                request
                    .metadata_mut()
                    .insert(WORKER_SECRET_HEADER, secret.parse().expect("ascii"));
            }
            let (metadata, extensions, ()) = self
                .identity
                .clone()
                .call(request)
                .expect("a known token")
                .into_parts();
            Request::from_parts(metadata, extensions, message)
        }
    }

    fn role_request(role: &str) -> GetRoleCredentialRequest {
        GetRoleCredentialRequest {
            role: role.to_owned(),
        }
    }

    fn code<T>(result: Result<Response<T>, Status>) -> tonic::Code {
        result.err().expect("refused").code()
    }

    #[tokio::test]
    async fn credential_service_scopes_role_passwords_by_caller_kind_and_org() {
        let mut f = Fixture::new().await;
        let sealer = Arc::clone(&f.sealer);
        for org in ["acme-long-org-id-aaaaaaaaaa", "beta-long-org-id-bbbbbbbbbb"] {
            let tag = &org[..4];
            f.seed_role(
                &sealer,
                org,
                RoleKind::Writer,
                &format!("stair_{tag}_writer"),
            )
            .await;
            f.seed_role(
                &sealer,
                org,
                RoleKind::TableApi,
                &format!("stair_{tag}_table_api"),
            )
            .await;
            f.seed_role(
                &sealer,
                org,
                RoleKind::Egress,
                &format!("stair_{tag}_egress"),
            )
            .await;
        }
        f.orgs.assign(
            f.worker,
            ScopeId::new(1),
            OrgId::new("acme-long-org-id-aaaaaaaaaa".to_owned()),
        );
        let granted = f
            .ask(true, "stair_acme_writer")
            .await
            .expect("acme writer")
            .into_inner();
        assert_eq!(granted.password, "password-of-stair_acme_writer");
        assert!(f.ask(true, "stair_acme_egress").await.is_ok());
        assert_eq!(
            code(f.ask(true, "stair_beta_writer").await),
            tonic::Code::PermissionDenied
        );
        assert!(f.ask(true, "stair_acme_table_api").await.is_ok());
        assert_eq!(
            code(f.ask(true, "stair_beta_table_api").await),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            code(f.ask(true, "stair_nobody_writer").await),
            tonic::Code::PermissionDenied,
            "a missing role answers like a foreign one"
        );
        assert_eq!(
            code(f.ask(false, "stair_acme_writer").await),
            tonic::Code::PermissionDenied
        );
        assert!(f.ask(false, "stair_beta_table_api").await.is_ok());
    }

    #[tokio::test]
    async fn runtime_key_goes_to_the_table_api_and_the_orgs_worker_only() {
        let mut f = Fixture::new().await;
        let org = OrgId::new("acme");
        let key_id = "0b0f6c1e-2f4a-4c58-9d3e-5a1b2c3d4e5f";
        let app = |key_id| stair_catalog::AppRecord {
            app: "web".to_owned(),
            production: true,
            runtime: Some(stair_catalog::RuntimeKey {
                principal: "service:web-runtime".to_owned(),
                key_id,
            }),
        };
        let request = |org: &str| GetRuntimeKeyRequest {
            org_id: org.to_owned(),
        };
        f.store
            .set_app(&org, &app(Uuid::parse_str(key_id).ok()))
            .await
            .expect("set");
        f.orgs.assign(f.worker, ScopeId::new(1), org.clone());
        let stored = Some(RuntimeKey {
            principal: "service:web-runtime".to_owned(),
            key_id: key_id.to_owned(),
        });

        for call in [f.worker_call(request("acme")), f.api_call(request("acme"))] {
            let reply = f.service.get_runtime_key(call).await.expect("admitted");
            assert_eq!(reply.into_inner().key, stored);
        }
        f.store
            .set_app(&OrgId::new("beta"), &app(Uuid::parse_str(key_id).ok()))
            .await
            .expect("set");
        assert_eq!(
            code(
                f.service
                    .get_runtime_key(f.worker_call(request("beta")))
                    .await
            ),
            tonic::Code::PermissionDenied,
            "a worker of another org"
        );

        // A principal with no key id is no runtime key.
        f.store.set_app(&org, &app(None)).await.expect("set");
        let reply = f.service.get_runtime_key(f.api_call(request("acme"))).await;
        assert_eq!(reply.expect("admitted").into_inner().key, None);
    }

    #[tokio::test]
    async fn credential_service_a_row_sealed_under_another_key_is_failed_precondition() {
        let f = Fixture::new().await;
        f.seed_role(
            &sealer(KEY_B),
            "acme",
            RoleKind::TableApi,
            "stair_acme_table_api",
        )
        .await;

        let refused = f
            .service
            .get_role_credential(f.api_call(role_request("stair_acme_table_api")))
            .await;

        assert_eq!(code(refused), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn credential_service_a_worker_needs_the_id_and_the_secret_registered_for_it() {
        let f = Fixture::new().await;
        let wrong_secret = Some((f.worker.get().to_string(), "nope".to_owned()));
        let wrong_id = Some(("99".to_owned(), f.secret.clone()));

        for worker in [None, wrong_secret, wrong_id] {
            let request = f.call(
                Some(WORKER_TOKEN),
                worker,
                role_request("stair_acme_writer"),
            );
            assert_eq!(
                code(f.service.get_role_credential(request).await),
                tonic::Code::Unauthenticated
            );
        }
        let right = f.worker_call(role_request("stair_acme_writer"));
        assert_eq!(
            code(f.service.get_role_credential(right).await),
            tonic::Code::PermissionDenied
        );
    }

    #[tokio::test]
    async fn credential_service_a_re_registered_worker_loses_its_old_secret() {
        let f = Fixture::new().await;
        let old = f.secret.clone();
        let fresh = f.registry.issue_secret(f.worker).expect("registered");

        let request = f.call(
            Some(WORKER_TOKEN),
            Some((f.worker.get().to_string(), old)),
            role_request("x"),
        );

        assert_eq!(
            code(f.service.get_role_credential(request).await),
            tonic::Code::Unauthenticated
        );
        assert!(f.registry.secret_matches(f.worker, &fresh));
    }

    #[tokio::test]
    async fn credential_service_query_token_goes_to_the_table_api_and_its_hash_to_the_workers_of_the_org()
     {
        let mut f = Fixture::new().await;
        let token = "query-token-of-acme";
        let row = stair_catalog::QueryTokenRow {
            org: OrgId::new("acme".to_owned()),
            sealed: f.sealer.seal(&query_token_context("acme"), token),
            key_id: f.sealer.id().to_owned(),
            hash: Sha256::digest(token.as_bytes()).into(),
        };
        f.store
            .insert_query_token(row.clone())
            .await
            .expect("insert");
        let ask = |org: &str| GetQueryTokenRequest {
            org_id: org.to_owned(),
        };

        let given = f
            .service
            .get_query_token(f.api_call(ask("acme")))
            .await
            .expect("token");
        assert_eq!(given.into_inner().token, token);
        assert_eq!(
            code(f.service.get_query_token(f.api_call(ask("beta"))).await),
            tonic::Code::NotFound
        );
        assert_eq!(
            code(f.service.get_query_token(f.worker_call(ask("acme"))).await),
            tonic::Code::PermissionDenied
        );

        let none_yet = f
            .service
            .list_token_hashes(f.worker_call(ListTokenHashesRequest { after: None }))
            .await
            .expect("list");
        assert!(
            none_yet.into_inner().query.is_empty(),
            "an empty org set sees no hash"
        );
        f.orgs
            .assign(f.worker, ScopeId::new(1), OrgId::new("acme".to_owned()));
        let hashes = f
            .service
            .list_token_hashes(f.worker_call(ListTokenHashesRequest { after: None }))
            .await
            .expect("list")
            .into_inner();
        assert_eq!(hashes.query.len(), 1);
        assert_eq!(hashes.query[0].sha256, row.hash.to_vec());
        assert!(hashes.service.is_empty());
        let for_api = f
            .service
            .list_token_hashes(f.api_call(ListTokenHashesRequest { after: None }))
            .await
            .expect("list")
            .into_inner();
        assert!(for_api.query.is_empty());
    }

    #[tokio::test]
    async fn credential_service_mint_is_the_table_apis_and_a_bad_name_is_invalid() {
        let f = Fixture::new().await;
        let mint = |org: Option<&str>, name: &str| MintServiceTokenRequest {
            org_id: org.map(str::to_owned),
            name: name.to_owned(),
            role: org.map(|_| "reader".to_owned()),
            kind: None,
            key_id: None,
            max_live: None,
        };

        let from_worker = f
            .service
            .mint_service_token(f.worker_call(mint(Some("acme"), "ci")))
            .await;
        assert_eq!(code(from_worker), tonic::Code::PermissionDenied);
        for bad in ["", "has.dot", "has space", &"x".repeat(65)] {
            let refused = f
                .service
                .mint_service_token(f.api_call(mint(Some("acme"), bad)))
                .await;
            assert_eq!(code(refused), tonic::Code::InvalidArgument, "{bad:?}");
        }
        let org = f
            .service
            .mint_service_token(f.api_call(mint(Some("acme"), "ci")))
            .await
            .expect("minted")
            .into_inner();
        let global = f
            .service
            .mint_service_token(f.api_call(mint(None, "ops")))
            .await
            .expect("minted")
            .into_inner();

        assert!(org.token.starts_with("stair-svc.ci."));
        assert!(global.token.starts_with("stair-svc-global.ops."));
        let listed = f
            .service
            .list_service_tokens(f.api_call(ListServiceTokensRequest {
                org_id: Some("acme".to_owned()),
                kind: None,
            }))
            .await
            .expect("list")
            .into_inner();
        assert_eq!(listed.tokens.len(), 1);
        assert_eq!(listed.tokens[0].id, org.id);
        assert!(!format!("{listed:?}").contains(org.token.rsplit('.').next().expect("secret")));
    }

    #[tokio::test]
    async fn credential_service_service_hashes_reach_the_table_api_and_revoke_removes_them() {
        let f = Fixture::new().await;
        let query = stair_catalog::QueryTokenRow {
            org: OrgId::new("acme".to_owned()),
            sealed: f.sealer.seal(&query_token_context("acme"), "t"),
            key_id: f.sealer.id().to_owned(),
            hash: [0; 32],
        };
        f.store.insert_query_token(query).await.expect("insert");
        let mint = |org: Option<&str>| MintServiceTokenRequest {
            org_id: org.map(str::to_owned),
            name: "ci".to_owned(),
            role: org.map(|_| "writer".to_owned()),
            kind: None,
            key_id: None,
            max_live: None,
        };
        let per_org = f
            .service
            .mint_service_token(f.api_call(mint(Some("acme"))))
            .await
            .expect("minted")
            .into_inner();
        f.service
            .mint_service_token(f.api_call(mint(None)))
            .await
            .expect("minted");
        let secret = per_org.token.rsplit('.').next().expect("secret").to_owned();

        let hashes = f
            .service
            .list_token_hashes(f.api_call(ListTokenHashesRequest { after: None }))
            .await
            .expect("list")
            .into_inner();
        assert_eq!(hashes.service.len(), 2);
        let mine = hashes
            .service
            .iter()
            .find(|row| row.id == per_org.id)
            .expect("per-org row");
        assert_eq!(mine.sha256, Sha256::digest(secret.as_bytes()).to_vec());

        let revoke = |id: &str| RevokeServiceTokenRequest {
            id: id.to_owned(),
            kind: None,
        };
        let revoked = f
            .service
            .revoke_service_token(f.api_call(revoke(&per_org.id)))
            .await
            .expect("revoked");
        assert!(revoked.into_inner().revoked);
        let again = f
            .service
            .revoke_service_token(f.api_call(revoke(&per_org.id)))
            .await
            .expect("again");
        assert!(!again.into_inner().revoked);
        assert_eq!(
            code(
                f.service
                    .revoke_service_token(f.api_call(revoke("not-a-uuid")))
                    .await
            ),
            tonic::Code::InvalidArgument
        );
        let hashes = f
            .service
            .list_token_hashes(f.api_call(ListTokenHashesRequest { after: None }))
            .await
            .expect("list")
            .into_inner();
        assert_eq!(hashes.service.len(), 1);
    }

    #[tokio::test]
    async fn token_role_mint_needs_a_known_role_for_an_org_token_and_none_for_a_global_one() {
        let f = Fixture::new().await;
        let mint = |org: Option<&str>, role: Option<&str>| MintServiceTokenRequest {
            org_id: org.map(str::to_owned),
            name: "ci".to_owned(),
            role: role.map(str::to_owned),
            kind: None,
            key_id: None,
            max_live: None,
        };
        for (org, role) in [
            (Some("acme"), None),
            (Some("acme"), Some("")),
            (Some("acme"), Some("owner")),
            (Some("acme"), Some("Admin")),
            (None, Some("admin")),
        ] {
            let refused = f
                .service
                .mint_service_token(f.api_call(mint(org, role)))
                .await;
            assert_eq!(
                code(refused),
                tonic::Code::InvalidArgument,
                "{org:?} {role:?}"
            );
        }
        let mut ids = Vec::new();
        for role in ["admin", "writer", "reader"] {
            let minted = f
                .service
                .mint_service_token(f.api_call(mint(Some("acme"), Some(role))))
                .await
                .expect("minted")
                .into_inner();
            ids.push((minted.id, Some(role.to_owned())));
        }
        let global = f
            .service
            .mint_service_token(f.api_call(mint(None, None)))
            .await
            .expect("minted")
            .into_inner();
        ids.push((global.id, None));
        ids.sort();

        let listed = f
            .service
            .list_service_tokens(f.api_call(ListServiceTokensRequest {
                org_id: Some("acme".to_owned()),
                kind: None,
            }))
            .await
            .expect("list")
            .into_inner();
        let mut infos: Vec<_> = listed
            .tokens
            .into_iter()
            .map(|row| (row.id, row.role))
            .collect();
        let globals = f
            .service
            .list_service_tokens(f.api_call(ListServiceTokensRequest {
                org_id: None,
                kind: None,
            }))
            .await
            .expect("list")
            .into_inner();
        infos.extend(globals.tokens.into_iter().map(|row| (row.id, row.role)));
        infos.sort();
        assert_eq!(infos, ids);

        let query = stair_catalog::QueryTokenRow {
            org: OrgId::new("acme".to_owned()),
            sealed: f.sealer.seal(&query_token_context("acme"), "t"),
            key_id: f.sealer.id().to_owned(),
            hash: [0; 32],
        };
        f.store.insert_query_token(query).await.expect("insert");
        let hashes = f
            .service
            .list_token_hashes(f.api_call(ListTokenHashesRequest { after: None }))
            .await
            .expect("list")
            .into_inner();
        let mut hashed: Vec<_> = hashes
            .service
            .into_iter()
            .map(|row| (row.id, row.role))
            .collect();
        hashed.sort();
        assert_eq!(hashed, ids);
    }

    #[tokio::test]
    async fn credential_service_a_call_that_skipped_the_interceptor_is_unauthenticated() {
        let f = Fixture::new().await;

        let bare = f
            .service
            .get_role_credential(Request::new(role_request("x")))
            .await;

        assert_eq!(code(bare), tonic::Code::Unauthenticated);
    }

    fn key_mint(key_id: Option<&str>, max_live: Option<u32>) -> MintServiceTokenRequest {
        MintServiceTokenRequest {
            org_id: Some("acme".to_owned()),
            name: "bot".to_owned(),
            role: Some("reader".to_owned()),
            kind: None,
            key_id: key_id.map(str::to_owned),
            max_live,
        }
    }

    #[tokio::test]
    async fn credential_service_p1310_a_mint_stores_the_key_id_and_holds_the_bound() {
        let f = Fixture::new().await;
        let key = "6f9619ff-8b86-4d01-b42d-00c04fc964ff";
        for bad in [
            key_mint(Some("not-a-uuid"), None),
            key_mint(None, Some(2)),
            MintServiceTokenRequest {
                org_id: None,
                role: None,
                ..key_mint(Some(key), None)
            },
            MintServiceTokenRequest {
                role: None,
                kind: Some("deploy".to_owned()),
                ..key_mint(Some(key), None)
            },
        ] {
            let refused = f.service.mint_service_token(f.api_call(bad)).await;
            assert_eq!(code(refused), tonic::Code::InvalidArgument);
        }
        for _ in 0..2 {
            let minted = f
                .service
                .mint_service_token(f.api_call(key_mint(Some(key), Some(2))))
                .await
                .expect("minted")
                .into_inner();
            assert_eq!(minted.key_id.as_deref(), Some(key));
        }
        let third = f
            .service
            .mint_service_token(f.api_call(key_mint(Some(key), Some(2))))
            .await;
        assert_eq!(code(third), tonic::Code::ResourceExhausted);
        let listed = f
            .service
            .list_service_tokens(f.api_call(ListServiceTokensRequest {
                org_id: Some("acme".to_owned()),
                kind: None,
            }))
            .await
            .expect("list")
            .into_inner()
            .tokens;
        assert_eq!(listed.len(), 2);
        assert!(listed.iter().all(|row| row.key_id.as_deref() == Some(key)));
    }

    #[tokio::test]
    async fn credential_service_p1310_the_table_api_reads_the_hashes_in_pages() {
        let f = Fixture::new().await;
        for number in 0..=HASH_PAGE_ROWS {
            let row = ServiceTokenRow {
                id: Uuid::new_v4(),
                org: Some(OrgId::new("acme".to_owned())),
                name: format!("t{number}"),
                hash: [1; 32],
                role: Some("reader".to_owned()),
                kind: TokenKind::Service,
                key_id: None,
            };
            f.store
                .insert_service_token(row, None)
                .await
                .expect("insert");
        }
        let page = async |after: &str| {
            let request = ListTokenHashesRequest {
                after: Some(after.to_owned()),
            };
            f.service
                .list_token_hashes(f.api_call(request))
                .await
                .map(Response::into_inner)
        };
        let first = page("").await.expect("first page");
        assert_eq!(first.service.len(), HASH_PAGE_ROWS as usize);
        let next = first.next.expect("another page");
        let last = page(&next).await.expect("last page");
        assert_eq!((last.service.len(), last.next), (1, None));
        assert_eq!(
            code(page("junk").await.map(Response::new)),
            tonic::Code::InvalidArgument
        );
    }

    fn deploy_mint(org: Option<&str>, role: Option<&str>, name: &str) -> MintServiceTokenRequest {
        MintServiceTokenRequest {
            org_id: org.map(str::to_owned),
            name: name.to_owned(),
            role: role.map(str::to_owned),
            kind: Some("deploy".to_owned()),
            key_id: None,
            max_live: None,
        }
    }

    async fn seed_query_token(f: &Fixture, org: &str) {
        let query = stair_catalog::QueryTokenRow {
            org: OrgId::new(org.to_owned()),
            sealed: f.sealer.seal(&query_token_context(org), "t"),
            key_id: f.sealer.id().to_owned(),
            hash: [0; 32],
        };
        f.store.insert_query_token(query).await.expect("insert");
    }

    #[tokio::test]
    async fn deploy_key_mint_needs_an_org_takes_no_role_and_answers_the_deploy_prefix() {
        let f = Fixture::new().await;
        for (org, role) in [(None, None), (Some("acme"), Some("admin"))] {
            let refused = f
                .service
                .mint_service_token(f.api_call(deploy_mint(org, role, "web")))
                .await;
            assert_eq!(
                code(refused),
                tonic::Code::InvalidArgument,
                "{org:?} {role:?}"
            );
        }
        let mut other = deploy_mint(Some("acme"), None, "web");
        other.kind = Some("other".to_owned());
        let refused = f.service.mint_service_token(f.api_call(other)).await;
        assert_eq!(code(refused), tonic::Code::InvalidArgument);

        let minted = f
            .service
            .mint_service_token(f.api_call(deploy_mint(Some("acme"), None, "web")))
            .await
            .expect("minted")
            .into_inner();
        assert!(
            minted.token.starts_with("stair-deploy.web."),
            "{}",
            minted.token
        );
        let rows = f
            .store
            .service_tokens(Some(&OrgId::new("acme".to_owned())))
            .await
            .expect("rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, TokenKind::Deploy);
    }

    #[tokio::test]
    async fn deploy_key_list_filters_by_kind_and_hashes_carry_it() {
        let f = Fixture::new().await;
        seed_query_token(&f, "acme").await;
        let deploy = f
            .service
            .mint_service_token(f.api_call(deploy_mint(Some("acme"), None, "web")))
            .await
            .expect("minted")
            .into_inner();
        let service = f
            .service
            .mint_service_token(f.api_call(MintServiceTokenRequest {
                org_id: Some("acme".to_owned()),
                name: "ci".to_owned(),
                role: Some("reader".to_owned()),
                kind: None,
                key_id: None,
                max_live: None,
            }))
            .await
            .expect("minted")
            .into_inner();
        let list = |kind: Option<&str>| ListServiceTokensRequest {
            org_id: Some("acme".to_owned()),
            kind: kind.map(str::to_owned),
        };
        let deploys = f
            .service
            .list_service_tokens(f.api_call(list(Some("deploy"))))
            .await
            .expect("list")
            .into_inner()
            .tokens;
        assert_eq!(
            deploys
                .iter()
                .map(|t| (t.id.as_str(), t.role.as_deref(), t.kind.as_deref()))
                .collect::<Vec<_>>(),
            vec![(deploy.id.as_str(), None, Some("deploy"))]
        );
        let services = f
            .service
            .list_service_tokens(f.api_call(list(None)))
            .await
            .expect("list")
            .into_inner()
            .tokens;
        assert_eq!(
            services
                .iter()
                .map(|t| (t.id.as_str(), t.kind.as_deref()))
                .collect::<Vec<_>>(),
            vec![(service.id.as_str(), Some("service"))]
        );

        let mut hashes: Vec<_> = f
            .service
            .list_token_hashes(f.api_call(ListTokenHashesRequest { after: None }))
            .await
            .expect("list")
            .into_inner()
            .service
            .into_iter()
            .map(|row| (row.id, row.kind, row.role))
            .collect();
        hashes.sort();
        let mut want = vec![
            (deploy.id.clone(), Some("deploy".to_owned()), None),
            (
                service.id.clone(),
                Some("service".to_owned()),
                Some("reader".to_owned()),
            ),
        ];
        want.sort();
        assert_eq!(hashes, want);
    }

    #[tokio::test]
    async fn deploy_key_revoke_of_another_kind_is_not_found() {
        let f = Fixture::new().await;
        seed_query_token(&f, "acme").await;
        let deploy = f
            .service
            .mint_service_token(f.api_call(deploy_mint(Some("acme"), None, "web")))
            .await
            .expect("minted")
            .into_inner();
        let service = f
            .service
            .mint_service_token(f.api_call(MintServiceTokenRequest {
                org_id: Some("acme".to_owned()),
                name: "ci".to_owned(),
                role: Some("reader".to_owned()),
                kind: None,
                key_id: None,
                max_live: None,
            }))
            .await
            .expect("minted")
            .into_inner();
        let revoke = |id: &str, kind: Option<&str>| RevokeServiceTokenRequest {
            id: id.to_owned(),
            kind: kind.map(str::to_owned),
        };
        let wrong = f
            .service
            .revoke_service_token(f.api_call(revoke(&deploy.id, Some("service"))))
            .await;
        assert_eq!(code(wrong), tonic::Code::NotFound);
        let absent_kind = f
            .service
            .revoke_service_token(f.api_call(revoke(&deploy.id, None)))
            .await;
        assert_eq!(code(absent_kind), tonic::Code::NotFound);
        let reverse = f
            .service
            .revoke_service_token(f.api_call(revoke(&service.id, Some("deploy"))))
            .await;
        assert_eq!(code(reverse), tonic::Code::NotFound);

        for (id, kind) in [(&deploy.id, Some("deploy")), (&service.id, Some("service"))] {
            let revoked = f
                .service
                .revoke_service_token(f.api_call(revoke(id, kind)))
                .await
                .expect("revoked");
            assert!(revoked.into_inner().revoked, "{kind:?}");
        }
    }
}
