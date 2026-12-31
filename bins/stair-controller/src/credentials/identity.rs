// SPDX-License-Identifier: Apache-2.0
//! Who is calling `StairControl` (P12.44 D9): one bootstrap token per process kind, compared
//! in constant time, and the kind stored for the handlers.

use stair_bridge::{
    CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER, Secret, SecretName, SecretSource,
};
use stair_control::{WorkerId, ct_eq};
use tonic::service::Interceptor;
use tonic::{Request, Status};

use crate::registry::WorkerRegistry;

pub(crate) const WORKER_ID_HEADER: &str = "x-stair-worker-id";
pub(crate) const WORKER_SECRET_HEADER: &str = "x-stair-worker-secret";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CallerKind {
    Worker,
    TableApi,
}

/// Refuses a request that the interceptor did not stamp as made by `allowed`: the other kind
/// is `PermissionDenied`, no stamp at all is `Unauthenticated`.
pub(crate) fn only<T>(request: &Request<T>, allowed: CallerKind) -> Result<(), Status> {
    match request.extensions().get::<CallerKind>() {
        Some(kind) if *kind == allowed => Ok(()),
        Some(_) => Err(Status::permission_denied("not allowed for this caller")),
        None => Err(Status::unauthenticated("no caller identity")),
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Caller {
    Worker(WorkerId),
    TableApi,
}

/// The caller's kind, and for a worker its id once the secret matches the registry row.
pub(crate) fn caller<T>(request: &Request<T>, registry: &WorkerRegistry) -> Result<Caller, Status> {
    let kind = request
        .extensions()
        .get::<CallerKind>()
        .ok_or_else(|| Status::unauthenticated("no caller identity"))?;
    if *kind == CallerKind::TableApi {
        return Ok(Caller::TableApi);
    }
    let header = |name| request.metadata().get(name)?.to_str().ok();
    let worker = header(WORKER_ID_HEADER)
        .and_then(|id| id.parse().ok())
        .map(WorkerId::new);
    match (worker, header(WORKER_SECRET_HEADER)) {
        (Some(worker), Some(secret)) if registry.secret_matches(worker, secret) => {
            Ok(Caller::Worker(worker))
        }
        _ => Err(Status::unauthenticated("worker identity refused")),
    }
}

/// A bootstrap token that is missing, empty or shared by both kinds. Names the secret.
#[derive(Debug, thiserror::Error)]
#[error("secret `{0}` is missing, empty or equal to the other control token")]
pub(crate) struct TokenError(&'static str);

/// The two expected bootstrap tokens. The interceptor of `StairControlServer`.
#[derive(Clone)]
pub(crate) struct Identity {
    worker: Secret<String>,
    table_api: Secret<String>,
}

impl Identity {
    pub(crate) fn new(worker: String, table_api: String) -> Self {
        Self {
            worker: Secret::new(worker),
            table_api: Secret::new(table_api),
        }
    }

    pub(crate) fn from_secrets(secrets: &SecretSource) -> Result<Self, TokenError> {
        let read = |name: &'static str| {
            SecretName::parse(name)
                .ok()
                .and_then(|parsed| secrets.resolve(&parsed).ok())
                .map(Secret::into_inner)
                .filter(|token| !token.is_empty())
                .ok_or(TokenError(name))
        };
        let worker = read(CONTROL_TOKEN_WORKER)?;
        let table_api = read(CONTROL_TOKEN_TABLE_API)?;
        if ct_eq(worker.as_bytes(), table_api.as_bytes()) {
            return Err(TokenError(CONTROL_TOKEN_TABLE_API));
        }
        Ok(Self::new(worker, table_api))
    }
}

impl Interceptor for Identity {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let presented = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or_else(|| Status::unauthenticated("missing bearer token"))?;
        let is_worker = ct_eq(presented.as_bytes(), self.worker.expose().as_bytes());
        let is_table_api = ct_eq(presented.as_bytes(), self.table_api.expose().as_bytes());
        let kind = match (is_worker, is_table_api) {
            (true, _) => CallerKind::Worker,
            (_, true) => CallerKind::TableApi,
            _ => return Err(Status::unauthenticated("bearer token refused")),
        };
        request.extensions_mut().insert(kind);
        Ok(request)
    }
}

/// The interceptor of `StairOrgServer` (P13.7 ticket 12a): the same bootstrap tokens as
/// [`Identity`], but only the Table API may call. Org calls create, drop and destroy orgs, and
/// `create_org` honours `creator` and `superadmin` from the request, so a worker token or no
/// token at all never reaches a handler.
#[derive(Clone)]
pub(crate) struct OrgIdentity(Identity);

impl Identity {
    /// This identity, narrowed to the Table API for the org service.
    pub(crate) fn for_org(&self) -> OrgIdentity {
        OrgIdentity(self.clone())
    }
}

impl Interceptor for OrgIdentity {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let request = self.0.call(request)?;
        only(&request, CallerKind::TableApi)?;
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(identity: &mut Identity, header: Option<&str>) -> Result<Request<()>, Status> {
        let mut request = Request::new(());
        if let Some(header) = header {
            request
                .metadata_mut()
                .insert("authorization", header.parse().expect("ascii"));
        }
        identity.call(request)
    }

    fn kind(result: Result<Request<()>, Status>) -> Result<CallerKind, tonic::Code> {
        result
            .map(|request| *request.extensions().get::<CallerKind>().expect("kind"))
            .map_err(|status| status.code())
    }

    #[test]
    fn identity_stores_the_kind_of_the_token_and_refuses_everything_else() {
        let mut identity = Identity::new("worker-token".to_owned(), "api-token".to_owned());

        let unauthenticated = Err(tonic::Code::Unauthenticated);
        assert_eq!(
            kind(call(&mut identity, Some("Bearer worker-token"))),
            Ok(CallerKind::Worker)
        );
        assert_eq!(
            kind(call(&mut identity, Some("Bearer api-token"))),
            Ok(CallerKind::TableApi)
        );
        assert_eq!(kind(call(&mut identity, None)), unauthenticated);
        assert_eq!(
            kind(call(&mut identity, Some("Bearer wrong"))),
            unauthenticated
        );
        assert_eq!(kind(call(&mut identity, Some("Bearer "))), unauthenticated);
        assert_eq!(
            kind(call(&mut identity, Some("Bearer worker-token-longer"))),
            unauthenticated
        );
        assert_eq!(
            kind(call(&mut identity, Some("worker-token"))),
            unauthenticated
        );
    }

    #[test]
    fn identity_only_admits_the_named_kind() {
        let mut request = Request::new(());
        assert_eq!(
            only(&request, CallerKind::Worker).map_err(|status| status.code()),
            Err(tonic::Code::Unauthenticated)
        );
        request.extensions_mut().insert(CallerKind::TableApi);
        assert_eq!(
            only(&request, CallerKind::Worker).map_err(|status| status.code()),
            Err(tonic::Code::PermissionDenied)
        );
        assert!(only(&request, CallerKind::TableApi).is_ok());
    }

    #[test]
    fn identity_boot_refuses_a_missing_empty_or_shared_token_by_name() {
        let dir = std::env::temp_dir().join(format!("stair-identity-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let secrets = SecretSource::with_root(&dir);
        let boot = || {
            Identity::from_secrets(&secrets)
                .err()
                .map(|error| error.to_string())
        };

        let missing = boot().expect("missing worker token");
        std::fs::write(dir.join(CONTROL_TOKEN_WORKER), "w").expect("write");
        let missing_api = boot().expect("missing table api token");
        std::fs::write(dir.join(CONTROL_TOKEN_TABLE_API), "w").expect("write");
        let shared = boot().expect("shared token");
        std::fs::write(dir.join(CONTROL_TOKEN_TABLE_API), "t").expect("write");
        let valid = boot();
        let _ = std::fs::remove_dir_all(&dir);

        assert!(missing.contains(CONTROL_TOKEN_WORKER));
        assert!(missing_api.contains(CONTROL_TOKEN_TABLE_API));
        assert!(shared.contains(CONTROL_TOKEN_TABLE_API));
        assert_eq!(valid, None);
    }

    fn org_call(header: Option<&str>) -> Result<CallerKind, tonic::Code> {
        let mut org = Identity::new("worker-token".to_owned(), "api-token".to_owned()).for_org();
        let mut request = Request::new(());
        if let Some(header) = header {
            request
                .metadata_mut()
                .insert("authorization", header.parse().expect("ascii"));
        }
        kind(org.call(request))
    }

    #[test]
    fn org_identity_admits_only_the_table_api_token() {
        assert_eq!(org_call(Some("Bearer api-token")), Ok(CallerKind::TableApi));
        assert_eq!(
            org_call(Some("Bearer worker-token")),
            Err(tonic::Code::PermissionDenied)
        );
        assert_eq!(org_call(None), Err(tonic::Code::Unauthenticated));
        assert_eq!(
            org_call(Some("Bearer wrong")),
            Err(tonic::Code::Unauthenticated)
        );
        assert_eq!(
            org_call(Some("api-token")),
            Err(tonic::Code::Unauthenticated)
        );
    }

    #[test]
    fn org_identity_refusals_never_echo_the_presented_token() {
        let mut org = Identity::new("worker-token".to_owned(), "api-token".to_owned()).for_org();
        for header in ["Bearer marker-wrong-token", "Bearer worker-token"] {
            let mut request = Request::new(());
            request
                .metadata_mut()
                .insert("authorization", header.parse().expect("ascii"));
            let status = org.call(request).expect_err("refused");
            assert!(!status.message().contains("marker-wrong-token"));
            assert!(!status.message().contains("worker-token"));
        }
    }
}
