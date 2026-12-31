// SPDX-License-Identifier: Apache-2.0
//! The credential layer (D1, D2, D14): `Authorization: Bearer` becomes a caller, or a 401 or a 503,
//! before any handler runs. This module is the only reader of the header under `enforce` (PD9).

mod access_token;
pub mod class;

use std::collections::BTreeSet;
use std::env;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, Method};
use reqwest::Url;
use stair_control::CredentialClient;
use stair_jwks::{Claims, Verifier, VerifyError, unverified_claims};
use stair_runlog::RunLog;
use stair_table::{
    AuthMode, KeyId, OrgAuthority, OrgId, OrgRole, Principal, TableError, TokenRole,
};

pub use access_token::AccessToken;
pub(crate) use access_token::parse_token_id;
pub use class::{RouteClass, authenticate, classed};

use access_token::AccessTokens;

use crate::config::ConfigError;
use crate::instance::InstanceView;
use crate::legacy;
use crate::org_config::AdminToken;
use crate::origin::KeyOwners;

const ISSUER: &str = "STAIR_AUTHN_ISSUER";
const AUDIENCE: &str = "STAIR_AUTHN_AUDIENCE";
const JWKS_URL: &str = "STAIR_AUTHN_JWKS_URL";
const DELEGATED_ISSUER: &str = "STAIR_AUTHN_DELEGATED_ISSUER";
const DELEGATED_AUDIENCE: &str = "STAIR_AUTHN_DELEGATED_AUDIENCE";
const DELEGATED_JWKS_URL: &str = "STAIR_AUTHN_DELEGATED_JWKS_URL";
const DELEGATED_ACTOR: &str = "STAIR_AUTHN_DELEGATED_ACTOR";
/// `Retry-After` of a key-set outage, and of an access token no usable row can be had for
/// (P17.4 D13). The key-set design names no value; this matches the gate's.
pub(crate) const UNAVAILABLE_RETRY_AFTER: Duration = Duration::from_secs(1);
const SUPERADMINS: &str = "STAIR_SUPERADMINS";
const SERVICE_PREFIX: &str = "stair-svc.";
const GLOBAL_PREFIX: &str = "stair-svc-global.";
/// A deploy key (P19.3 PD12, PD13): `stair-deploy.<name>.<secret>`.
const DEPLOY_PREFIX: &str = "stair-deploy.";
/// The `kind` of a service-token row and of a deploy key's row (P19.3 PD12).
pub(crate) const SERVICE_KIND: &str = "service";
const DEPLOY_KIND: &str = "deploy";

/// Who a token is, and which kind of token it was (D14). `Delegated` comes only from a build with
/// the kernel, through its [`CredentialExtension`].
pub enum Credential {
    Issuer(Principal),
    Service(Principal),
    Delegated(Principal),
    /// A deploy key, already matched to its org: admitted only on `DEPLOY_ROUTES` (PD13).
    Deploy(Principal),
    /// An access token: it runs as its person, never as a superadmin (P17.4 D1).
    Access(AccessToken),
    Admin,
}

impl Credential {
    pub fn principal(&self) -> Principal {
        match self {
            Self::Issuer(principal)
            | Self::Service(principal)
            | Self::Delegated(principal)
            | Self::Deploy(principal) => principal.clone(),
            Self::Access(token) => token.person().clone(),
            Self::Admin => Principal::admin(),
        }
    }
}

/// What a build with the `kernel` feature adds to the credential layer (PD19): the delegated
/// credential and its class rules, and the class rows of the routes only the kernel serves. The
/// open build has none, so a delegated token is not a credential (401).
#[async_trait]
pub trait CredentialExtension: Send + Sync {
    /// The class rows of the kernel's routes (`KERNEL_ROUTE_CLASSES`).
    fn classes(&self) -> &'static [(&'static str, RouteClass)];
    /// The class rule and the entry check for a `Delegated` credential (PD8): the checked caller,
    /// or the refusal.
    async fn admit(
        &self,
        class: RouteClass,
        method: &Method,
        org: Option<&OrgId>,
        credential: Credential,
    ) -> Result<Principal, TableError>;
    /// Fields the org list adds to one org's row for `caller` (PD27). `None` when the caller is
    /// neither a member nor a superadmin. Replaces `delegated_agent`.
    async fn org_list_fields(
        &self,
        org: &OrgId,
        caller: &Principal,
    ) -> Result<Option<serde_json::Map<String, serde_json::Value>>, TableError>;
}

/// The token after `current` or its pre-rename `legacy` prefix: the same kind either way (RN3).
fn strip_either<'a>(token: &'a str, current: &str, legacy: &str) -> Option<&'a str> {
    token
        .strip_prefix(current)
        .or_else(|| token.strip_prefix(legacy))
}

/// The token after a `Bearer ` scheme, matched without regard to case (RFC 9110 § 11.1).
fn bearer_token(text: &str) -> Option<&str> {
    const SCHEME: &str = "Bearer ";
    let (scheme, token) = text.split_at_checked(SCHEME.len())?;
    scheme.eq_ignore_ascii_case(SCHEME).then_some(token)
}

/// One token family: who signs it, whom it is for, and which application may act in a delegated one.
struct Family {
    verifier: Verifier,
    issuer: String,
    audience: String,
    /// `None` for the primary family, which refuses any `act`.
    actor: Option<String>,
}

pub struct Authn {
    mode: AuthMode,
    /// Primary first; the delegated family second when configured.
    families: Vec<Family>,
    credentials: CredentialClient,
    access: AccessTokens,
    admin: Option<AdminToken>,
    superadmins: BTreeSet<String>,
    /// The selected implementation's org questions (AM-8): class rules ask `role` and `org_writer`.
    authority: Option<Arc<dyn OrgAuthority>>,
    kernel: Option<Arc<dyn CredentialExtension>>,
    /// Where the route layer records a refusal: it runs before the `RunLog` extension is added.
    run_log: Option<RunLog>,
    key_owners: KeyOwners,
    /// The tenancy check of a single-org installation (P13.7 A4-D9); `None` checks nothing.
    instance: Option<Arc<InstanceView>>,
}

impl Authn {
    pub fn from_env(
        mode: AuthMode,
        credentials: CredentialClient,
        admin: Option<AdminToken>,
    ) -> Result<Self, ConfigError> {
        Self::from_lookup(mode, credentials, admin, |name| env::var(name).ok())
    }

    /// What `from_env` runs, with the variable lookup injected so tests set no process environment.
    /// Under `off` no variable is read.
    fn from_lookup(
        mode: AuthMode,
        credentials: CredentialClient,
        admin: Option<AdminToken>,
        var: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let mut authn = Self {
            mode,
            families: Vec::new(),
            access: AccessTokens::new(credentials.clone()),
            credentials,
            admin,
            superadmins: BTreeSet::new(),
            authority: None,
            kernel: None,
            run_log: None,
            key_owners: KeyOwners::default(),
            instance: None,
        };
        if mode == AuthMode::Off {
            return Ok(authn);
        }
        let required = |name: &'static str| {
            var(name)
                .filter(|value| !value.is_empty())
                .ok_or(ConfigError::Missing(name))
        };
        let (issuer, audience, jwks) =
            (required(ISSUER)?, required(AUDIENCE)?, required(JWKS_URL)?);
        let primary = (issuer, audience, jwks_url(&jwks, JWKS_URL)?);
        if authn.admin.as_ref().is_some_and(AdminToken::contains_dot) {
            return Err(ConfigError::AdminTokenHasDot);
        }
        authn.superadmins = parse_superadmins(&var(SUPERADMINS).unwrap_or_default())?;
        let delegated = [
            DELEGATED_ISSUER,
            DELEGATED_AUDIENCE,
            DELEGATED_JWKS_URL,
            DELEGATED_ACTOR,
        ]
        .map(|name| var(name).filter(|value| !value.is_empty()));
        let delegated = match delegated {
            [None, None, None, None] => None,
            [Some(issuer), Some(audience), Some(jwks), Some(actor)] => {
                if (&issuer, &audience) == (&primary.0, &primary.1) {
                    return Err(ConfigError::DelegatedSameFamily);
                }
                Some((
                    issuer,
                    audience,
                    jwks_url(&jwks, DELEGATED_JWKS_URL)?,
                    Some(actor),
                ))
            }
            _ => return Err(ConfigError::DelegatedPartial),
        };
        authn.families = [Some((primary.0, primary.1, primary.2, None)), delegated]
            .into_iter()
            .flatten()
            .map(|(issuer, audience, url, actor)| Family {
                verifier: Verifier::new(issuer.clone(), audience.clone(), url),
                issuer,
                audience,
                actor,
            })
            .collect();
        Ok(authn)
    }

    /// Where class rules ask about a caller's org, and the kernel's credentials when the kernel
    /// is the selected implementation.
    pub fn with_authority(
        mut self,
        authority: Arc<dyn OrgAuthority>,
        kernel: Option<Arc<dyn CredentialExtension>>,
    ) -> Self {
        self.authority = Some(authority);
        self.kernel = kernel;
        self
    }

    /// Serves only the org a single-org controller binds.
    pub fn with_instance(mut self, instance: Option<Arc<InstanceView>>) -> Self {
        self.instance = instance;
        self
    }

    /// The execution log that takes refusals (A1-D2). Without one, none is recorded.
    pub(crate) fn with_run_log(mut self, run_log: RunLog) -> Self {
        self.run_log = Some(run_log);
        self
    }

    /// The token's kind and principal; a service token is checked against `org`. A token of
    /// one kind is never tried as another (D14).
    pub async fn credential(
        &self,
        headers: &HeaderMap,
        org: Option<&OrgId>,
    ) -> Result<Credential, TableError> {
        let mut values = headers.get_all(AUTHORIZATION).iter();
        let token = match (values.next(), values.next()) {
            (Some(value), None) => value
                .to_str()
                .ok()
                .and_then(bearer_token)
                .filter(|token| !token.is_empty()),
            _ => None,
        }
        .ok_or(TableError::Unauthenticated)?;
        if let Some(rest) = strip_either(token, GLOBAL_PREFIX, legacy::GLOBAL_PREFIX) {
            return self.hashed(|| self.global_service(rest)).await;
        }
        if let Some(rest) = strip_either(token, SERVICE_PREFIX, legacy::SERVICE_PREFIX) {
            return self.hashed(|| self.service(rest, org)).await;
        }
        if let Some(rest) = token.strip_prefix(DEPLOY_PREFIX) {
            return self.hashed(|| self.deploy(rest, org)).await;
        }
        // Before the JWT branch: an access token has a JWT's three segments.
        if let Some(rest) = token.strip_prefix(access_token::PREFIX) {
            return self.access.verify(rest).await.map(Credential::Access);
        }
        if has_jwt_shape(token) {
            return self.issuer(token).await;
        }
        self.admin
            .as_ref()
            .filter(|admin| admin.matches(token))
            .map(|_| Credential::Admin)
            .ok_or(TableError::Unauthenticated)
    }

    /// A token checked against the controller's hashes. One that matches none is checked once
    /// more against fresh hashes: it may have been minted since the last refresh.
    async fn hashed(
        &self,
        check: impl Fn() -> Result<Credential, TableError>,
    ) -> Result<Credential, TableError> {
        match check() {
            Err(TableError::Unauthenticated) => {
                self.credentials.refresh_after_miss().await;
                check()
            }
            checked => checked,
        }
    }

    /// `rest` is `<name>.<secret>` of `stair-svc-global.<name>.<secret>`. No org is read: a
    /// listed service holds superadmin reach in every org (AM-1).
    fn global_service(&self, rest: &str) -> Result<Credential, TableError> {
        let (name, secret) = rest
            .split_once('.')
            .filter(|(_, secret)| !secret.contains('.'))
            .ok_or(TableError::Unauthenticated)?;
        if !self.superadmins.contains(&format!("service:{name}")) {
            return Err(TableError::Unauthenticated);
        }
        let principal = Principal::service(name, true).ok_or(TableError::Unauthenticated)?;
        self.minted(name, secret, None, SERVICE_KIND)?;
        Ok(Credential::Service(principal))
    }

    /// `rest` is `<name>.<secret>` of `stair-svc.<name>.<secret>`.
    fn service(&self, rest: &str, org: Option<&OrgId>) -> Result<Credential, TableError> {
        let (name, secret) = rest
            .split_once('.')
            .filter(|(_, secret)| !secret.contains('.'))
            .ok_or(TableError::Unauthenticated)?;
        let org = org.ok_or(TableError::Unauthenticated)?;
        // An org admin mints these, so a per-org token never holds superadmin reach, whatever its name.
        let principal = Principal::service(name, false).ok_or(TableError::Unauthenticated)?;
        let (role, key_id) = self.minted(name, secret, Some(org.as_str()), SERVICE_KIND)?;
        Ok(Credential::Service(Principal {
            token_role: role.as_deref().and_then(token_role),
            key: key_of(key_id.as_deref())?,
            ..principal
        }))
    }

    /// `rest` is `<name>.<secret>` of `stair-deploy.<name>.<secret>`. The key's row names its
    /// org; a request for another org is 403, so a key never reaches a second org (PD13). A
    /// route with no org (the document schema) takes the key as it is.
    fn deploy(&self, rest: &str, org: Option<&OrgId>) -> Result<Credential, TableError> {
        let (name, secret) = rest
            .split_once('.')
            .filter(|(_, secret)| !secret.contains('.'))
            .ok_or(TableError::Unauthenticated)?;
        let principal = Principal::deploy(name).ok_or(TableError::Unauthenticated)?;
        let hashes = self.credentials.hashes();
        let row = hashes
            .match_service(name, secret, DEPLOY_KIND)
            .ok_or(TableError::Unauthenticated)?;
        let key_org = row.org.as_deref().ok_or(TableError::Unauthenticated)?;
        if org.is_some_and(|org| org.as_str() != key_org) {
            return Err(TableError::Unauthorized);
        }
        Ok(Credential::Deploy(principal))
    }

    /// The controller minted `secret` for `name` in `org` (`None`: deployment-wide) as a row of
    /// `kind`: its hash is in the latest set, compared in constant time (D10), with the same
    /// name and org. The matched row's role (PD21) and key id (P13.10 D5) come back.
    fn minted(
        &self,
        name: &str,
        secret: &str,
        org: Option<&str>,
        kind: &str,
    ) -> Result<(Option<String>, Option<String>), TableError> {
        self.credentials
            .hashes()
            .match_service(name, secret, kind)
            .filter(|row| row.org.as_deref() == org)
            .map(|row| (row.role.clone(), row.key_id.clone()))
            .ok_or(TableError::Unauthenticated)
    }

    /// The family named by the token's unverified `iss` and `aud` verifies it; the `act` rule and the
    /// `sub` form follow (P13.5 pass 17).
    async fn issuer(&self, token: &str) -> Result<Credential, TableError> {
        let family = unverified_claims(token)
            .and_then(|claims| self.family_of(&claims))
            .ok_or(TableError::Unauthenticated)?;
        let claims = family
            .verifier
            .verify(token)
            .await
            .map_err(|error| match error {
                VerifyError::Refused => TableError::Unauthenticated,
                VerifyError::Unavailable => TableError::Unavailable {
                    retry_after: UNAVAILABLE_RETRY_AFTER,
                },
            })?;
        if !acts_as_family(&claims, family.actor.as_deref()) {
            tracing::debug!("token refused: act");
            return Err(TableError::Unauthenticated);
        }
        let sub = claims
            .get("sub")
            .and_then(|sub| sub.as_str())
            .ok_or(TableError::Unauthenticated)?;
        let listed = self.superadmins.contains(&format!("user:{sub}"));
        if family.actor.is_none() {
            return Principal::user(sub, listed)
                .map(Credential::Issuer)
                .ok_or(TableError::Unauthenticated);
        }
        // A delegated token is a credential only where the kernel has its entry check (D7).
        if self.kernel.is_none() {
            return Err(TableError::Unauthenticated);
        }
        Principal::delegated(sub, listed)
            .map(Credential::Delegated)
            .ok_or(TableError::Unauthenticated)
    }

    fn family_of(&self, claims: &Claims) -> Option<&Family> {
        let iss = claims.get("iss")?.as_str()?;
        let aud = claims.get("aud")?;
        self.families.iter().find(|family| {
            family.issuer == iss
                && match aud {
                    serde_json::Value::String(aud) => *aud == family.audience,
                    serde_json::Value::Array(auds) => auds
                        .iter()
                        .any(|aud| aud.as_str() == Some(&family.audience)),
                    _ => false,
                }
        })
    }

    /// The selected implementation's org questions; `Unauthenticated` when none is wired.
    fn authority(&self) -> Result<&dyn OrgAuthority, TableError> {
        self.authority.as_deref().ok_or_else(|| {
            tracing::error!("no org authority is wired");
            TableError::Unauthenticated
        })
    }

    /// The caller's role in `org`; `NotFound` for a caller that is neither a member nor a superadmin.
    async fn org_role(
        &self,
        org: &OrgId,
        caller: &Principal,
    ) -> Result<Option<OrgRole>, TableError> {
        self.authority()?
            .role(org, caller)
            .await
            .map_err(|refusal| refusal.error)
    }

    /// Whether the caller holds `writer` on the org (D4).
    async fn org_writer(&self, org: &OrgId, caller: &Principal) -> Result<bool, TableError> {
        self.authority()?
            .org_writer(org, caller)
            .await
            .map_err(|refusal| refusal.error)
    }

    /// Whether the caller may declare a table in `dataset` (P16.3 A6).
    async fn can_create(
        &self,
        org: &OrgId,
        caller: &Principal,
        dataset: &str,
    ) -> Result<bool, TableError> {
        self.authority()?
            .can_create(org, caller, dataset)
            .await
            .map_err(|refusal| refusal.error)
    }
}

/// A matched org token's role (PD21). Any other text gives no role, so the token holds no right.
fn token_role(text: &str) -> Option<TokenRole> {
    match text {
        "admin" => Some(TokenRole::Admin),
        "writer" => Some(TokenRole::Writer),
        "reader" => Some(TokenRole::Reader),
        _ => None,
    }
}

/// The key id of a matched secret row (P13.10 D5). A row with none was minted before the upgrade;
/// text that is not an id authenticates nothing.
fn key_of(id: Option<&str>) -> Result<Option<KeyId>, TableError> {
    id.map(|id| KeyId::parse(id).ok_or(TableError::Unauthenticated))
        .transpose()
}

fn jwks_url(text: &str, name: &'static str) -> Result<Url, ConfigError> {
    let url = Url::parse(text).map_err(|_| ConfigError::Invalid(name))?;
    (url.scheme() == "https")
        .then_some(url)
        .ok_or(ConfigError::JwksNotHttps)
}

/// A primary family (`actor: None`) refuses any `act`. A delegated one needs `act` to be an
/// object whose `sub` is the actor and that holds no `act` of its own.
fn acts_as_family(claims: &Claims, actor: Option<&str>) -> bool {
    match (claims.get("act"), actor) {
        (None, None) => true,
        (Some(serde_json::Value::Object(act)), Some(actor)) => {
            !act.contains_key("act") && act.get("sub").and_then(|sub| sub.as_str()) == Some(actor)
        }
        _ => false,
    }
}

/// Three non-empty base64url segments (D14).
fn has_jwt_shape(token: &str) -> bool {
    let mut segments = token.split('.');
    let valid = segments
        .by_ref()
        .take(3)
        .filter(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        })
        .count();
    valid == 3 && segments.next().is_none()
}

/// A comma-separated list of `user:<sub>` and `service:<name>`; an empty list is no superadmin.
fn parse_superadmins(list: &str) -> Result<BTreeSet<String>, ConfigError> {
    if list.trim().is_empty() {
        return Ok(BTreeSet::new());
    }
    list.split(',')
        .map(str::trim)
        .map(|entry| {
            let valid = match entry.split_once(':') {
                Some(("user", sub)) => Principal::user(sub, false).is_some(),
                Some(("service", name)) => Principal::service(name, false).is_some(),
                _ => false,
            };
            valid
                .then(|| entry.to_owned())
                .ok_or(ConfigError::Invalid(SUPERADMINS))
        })
        .collect()
}

#[cfg(any(test, feature = "test-util"))]
pub mod fixture {
    //! Test keys, a key server, and tokens. Throwaway material, never used outside tests.

    use std::collections::HashMap;

    use axum::Router;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use jsonwebtoken::{Algorithm, EncodingKey, Header};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use stair_control::Credential;
    use stair_table::Refusal;
    use tonic::transport::Channel;

    use super::*;
    use crate::tokens::fake::FakeControl;

    pub const ADMIN: &str = "0123456789abcdef0123456789abcdef";
    pub const ISSUER_URL: &str = "https://issuer.test";
    pub const AUDIENCE_NAME: &str = "stair";
    pub const DELEGATED_ISSUER_URL: &str = "https://authkit.test";
    pub const DELEGATED_AUDIENCE_NAME: &str = "https://mcp.test/";
    pub const ACTOR: &str = "client_mcp";
    pub const DELEGATED: [(&str, &str); 4] = [
        (DELEGATED_ISSUER, DELEGATED_ISSUER_URL),
        (DELEGATED_AUDIENCE, DELEGATED_AUDIENCE_NAME),
        (DELEGATED_JWKS_URL, "https://authkit.test/keys"),
        (DELEGATED_ACTOR, ACTOR),
    ];
    pub const GOOD: [(&str, &str); 3] = [
        (ISSUER, ISSUER_URL),
        (AUDIENCE, AUDIENCE_NAME),
        (JWKS_URL, "https://issuer.test/keys"),
    ];
    const EC_KID: &str = "ec-1";
    const EC_PKCS8_DER: &str = "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgOMJZTOodbk72Rk6tPqVUGzVR4Lmau7JuYG8NRPD72JChRANCAARLPWgYquj78ci5ZdVTeA+hnojgbBaEg0z8OVQMOExBV5wGMUn4luwoNCVWssnLgQGu1be6CXKBStJ9r6FFHFoI";
    const EC_X: &str = "Sz1oGKro-_HIuWXVU3gPoZ6I4GwWhINM_DlUDDhMQVc";
    const EC_Y: &str = "nAYxSfiW7Cg0JVayycuBAa7Vt7oJcoFK0n2voUUcWgg";

    pub fn lookup(pairs: &[(&'static str, &str)]) -> impl Fn(&str) -> Option<String> {
        let vars: HashMap<String, String> = pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        move |name| vars.get(name).cloned()
    }

    /// The service tokens the fake controller lists in these tests, `(name, org, role)`; no org
    /// is deployment-wide and has no role. The names a near-miss uses are listed too, so the rule
    /// refuses them and not an absent hash. `console` in `beta` has a role the Table API does
    /// not know, so it holds none.
    const ROSTER: [(&str, Option<&str>, Option<&str>); 10] = [
        ("integrations", Some("acme"), Some("writer")),
        ("integrations", Some("beta"), Some("reader")),
        ("boss", Some("acme"), Some("admin")),
        ("admin", Some("acme"), Some("reader")),
        ("or bit", Some("acme"), Some("reader")),
        ("console", Some("acme"), Some("reader")),
        ("console", Some("beta"), Some("owner")),
        ("console", None, None),
        ("boss", None, None),
        ("admin", None, None),
    ];

    fn secret_of(name: &str, org: Option<&str>) -> String {
        Sha256::digest(format!("test|{name}|{org:?}"))
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    pub fn service_token(name: &str, org: &str) -> String {
        format!("stair-svc.{name}.{}", secret_of(name, Some(org)))
    }

    /// The secret of the deploy key `name` of `org` in [`with_deploy_key`].
    pub fn deploy_secret(name: &str, org: &str) -> String {
        Sha256::digest(format!("deploy|{name}|{org}"))
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    pub fn deploy_token(name: &str, org: &str) -> String {
        format!("stair-deploy.{name}.{}", deploy_secret(name, org))
    }

    /// Seeds `control` with the access token `number` of `person`, limited to `project`, and
    /// gives the token. It expires when [`expiry`] says.
    pub fn mint_access_token(
        control: &FakeControl,
        number: u128,
        person: &str,
        project: Option<&str>,
    ) -> String {
        let id = uuid::Uuid::from_u128(number).to_string();
        let secret: String = Sha256::digest(format!("access|{number}"))
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let expires_at = i64::try_from(expiry()).unwrap();
        control.add_access_token(&id, person, &secret, project, expires_at);
        format!("{}{id}.{secret}", access_token::PREFIX)
    }

    /// `control` with the deploy key `web` of `acme` beside its other rows.
    pub fn with_deploy_key(control: FakeControl) -> FakeControl {
        control.with_deploy_key("web", "acme", &deploy_secret("web", "acme"))
    }

    pub fn global_token(name: &str) -> String {
        format!("stair-svc-global.{name}.{}", secret_of(name, None))
    }

    /// A fake controller listing the [`ROSTER`].
    pub fn roster() -> FakeControl {
        ROSTER
            .iter()
            .fold(FakeControl::default(), |control, (name, org, role)| {
                control.with_service(name, *org, &secret_of(name, *org), *role)
            })
    }

    /// A client whose controller never answers: its hash set stays empty.
    pub fn idle_client() -> CredentialClient {
        let channel = Channel::from_static("http://127.0.0.1:1").connect_lazy();
        CredentialClient::new(channel, Credential::new("boot".to_owned()))
    }

    /// An `ES256` token of the test issuer for `sub`.
    pub fn issuer_token(sub: &str) -> String {
        token_with(&json!({"iss": ISSUER_URL, "aud": AUDIENCE_NAME, "sub": sub, "exp": expiry()}))
    }

    pub fn expiry() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 300
    }

    /// An `ES256` token signed with the test key over `claims`.
    pub fn token_with(claims: &serde_json::Value) -> String {
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some(EC_KID.to_owned());
        let key = EncodingKey::from_ec_der(&STANDARD.decode(EC_PKCS8_DER).unwrap());
        jsonwebtoken::encode(&header, claims, &key).unwrap()
    }

    /// Serves the test issuer's key set on a loopback port.
    pub async fn key_server() -> Url {
        let keys = json!({"keys": [
            {"kty": "EC", "kid": EC_KID, "crv": "P-256", "x": EC_X, "y": EC_Y}
        ]})
        .to_string();
        let app = Router::new().fallback(move || {
            let keys = keys.clone();
            async move { keys }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "http://{}/jwks.json",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        url
    }

    /// [`enforcing_with`] over the [`ROSTER`], its hashes fetched.
    pub async fn enforcing(listed: &str, authority: Arc<dyn OrgAuthority>) -> Authn {
        enforcing_with(roster().ready_client().await, listed, authority).await
    }

    /// An `enforce` `Authn` over `credentials`, the admin token, the listed superadmins and both
    /// families, verifying on a live key server. `authority` answers the class rules; no kernel
    /// layer.
    pub async fn enforcing_with(
        credentials: CredentialClient,
        listed: &str,
        authority: Arc<dyn OrgAuthority>,
    ) -> Authn {
        let mut vars = vec![GOOD[0], GOOD[1], GOOD[2], (SUPERADMINS, listed)];
        vars.extend(DELEGATED);
        let admin = Some(AdminToken::new(ADMIN).unwrap());
        let authn =
            Authn::from_lookup(AuthMode::Enforce, credentials, admin, lookup(&vars)).unwrap();
        on_key_server(authn).await.with_authority(authority, None)
    }

    /// An `enforce` `Authn` with both families, each verifying against the live test key server.
    pub async fn two_families() -> Authn {
        let vars: Vec<_> = GOOD.into_iter().chain(DELEGATED).collect();
        let authn =
            Authn::from_lookup(AuthMode::Enforce, idle_client(), None, lookup(&vars)).unwrap();
        on_key_server(authn).await
    }

    /// `authn`'s two families, each verifying against the live test key server.
    async fn on_key_server(mut authn: Authn) -> Authn {
        for (family, (issuer, audience)) in authn.families.iter_mut().zip([
            (ISSUER_URL, AUDIENCE_NAME),
            (DELEGATED_ISSUER_URL, DELEGATED_AUDIENCE_NAME),
        ]) {
            family.verifier = Verifier::new(issuer.into(), audience.into(), key_server().await);
        }
        authn
    }

    /// Claims of the delegated family for `ana`, with `act` unless it is null.
    pub fn delegated_claims(act: serde_json::Value) -> serde_json::Value {
        let mut claims = json!({
            "iss": DELEGATED_ISSUER_URL, "aud": DELEGATED_AUDIENCE_NAME, "sub": "ana", "exp": expiry(),
        });
        if !act.is_null() {
            claims["act"] = act;
        }
        claims
    }

    /// A delegated token for `sub`, acting through the configured actor.
    pub fn delegated_token(sub: &str) -> String {
        let mut claims = delegated_claims(json!({"sub": ACTOR}));
        claims["sub"] = json!(sub);
        token_with(&claims)
    }

    /// An `off` `Authn` that reads no variable.
    pub fn off() -> Authn {
        Authn::from_lookup(AuthMode::Off, idle_client(), None, |name| {
            panic!("off read {name}")
        })
        .unwrap()
    }

    /// An authority no class rule may ask.
    pub struct NoAuthority;

    #[async_trait]
    impl OrgAuthority for NoAuthority {
        async fn role(&self, _: &OrgId, _: &Principal) -> Result<Option<OrgRole>, Refusal> {
            unreachable!("no role is asked here")
        }
        async fn org_writer(&self, _: &OrgId, _: &Principal) -> Result<bool, Refusal> {
            unreachable!("no org_writer is asked here")
        }
        async fn whoami(&self, _: &OrgId, _: &Principal) -> Result<serde_json::Value, Refusal> {
            unreachable!("no whoami is asked here")
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::fixture::*;
    use super::*;

    fn build(
        mode: AuthMode,
        admin: Option<&str>,
        vars: &[(&'static str, &str)],
    ) -> Result<Authn, ConfigError> {
        let admin = admin.map(|secret| AdminToken::new(secret).unwrap());
        Authn::from_lookup(mode, idle_client(), admin, lookup(vars))
    }

    #[test]
    fn p1310_key_of_takes_the_row_id_and_refuses_text_that_is_not_one() {
        let id = "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f";
        assert_eq!(key_of(None).expect("a secret with no id"), None);
        let key = key_of(Some(id)).expect("a key id").expect("present");
        assert_eq!(key.as_str(), id);
        for bad in ["", "not-a-key", "0B6F2B1E-9D0A-4C7E-8F00-1A2B3C4D5E6F"] {
            assert!(
                matches!(key_of(Some(bad)), Err(TableError::Unauthenticated)),
                "{bad}"
            );
        }
    }

    #[tokio::test]
    async fn authn_enforce_starts_with_all_three_variables() {
        let authn = build(AuthMode::Enforce, None, &GOOD).expect("starts");
        assert_eq!(authn.families.len(), 1);
        assert!(authn.superadmins.is_empty());
    }

    #[tokio::test]
    async fn authn_enforce_names_each_missing_variable() {
        for missing in [ISSUER, AUDIENCE, JWKS_URL] {
            let vars: Vec<_> = GOOD
                .into_iter()
                .filter(|(name, _)| *name != missing)
                .collect();
            let error = build(AuthMode::Enforce, None, &vars)
                .err()
                .expect("refused");
            assert!(error.to_string().contains(missing), "{error}");
        }
    }

    #[tokio::test]
    async fn authn_enforce_refuses_a_plain_http_or_unparsable_jwks_url() {
        for url in ["http://issuer.test/keys", "not a url", ""] {
            let vars = [GOOD[0], GOOD[1], (JWKS_URL, url)];
            assert!(build(AuthMode::Enforce, None, &vars).is_err(), "{url}");
        }
    }

    #[tokio::test]
    async fn authn_enforce_refuses_a_bad_superadmin_entry_or_an_admin_token_with_a_dot() {
        for entry in [
            "bob",
            "agent:x",
            "service:admin",
            "user:",
            "user:a,bob",
            "user:a,",
        ] {
            let mut vars = GOOD.to_vec();
            vars.push((SUPERADMINS, entry));
            assert!(build(AuthMode::Enforce, None, &vars).is_err(), "{entry}");
        }
        let dotted = format!("{ADMIN}.x");
        assert!(build(AuthMode::Enforce, Some(&dotted), &GOOD).is_err());
        assert!(build(AuthMode::Enforce, Some(ADMIN), &GOOD).is_ok());
    }

    #[tokio::test]
    async fn authn_superadmins_are_the_listed_user_and_service_principals() {
        let mut vars = GOOD.to_vec();
        vars.push((SUPERADMINS, "user:ana, service:integrations"));
        let authn = build(AuthMode::Enforce, None, &vars).expect("starts");
        let listed: Vec<_> = authn.superadmins.iter().map(String::as_str).collect();
        assert_eq!(listed, ["service:integrations", "user:ana"]);
    }

    #[tokio::test]
    async fn authn_off_reads_no_variable() {
        let authn = Authn::from_lookup(AuthMode::Off, idle_client(), None, |name| {
            panic!("off read {name}")
        })
        .expect("off starts");
        assert!(authn.families.is_empty());
    }

    async fn principal_of(authn: &Authn, claims: &serde_json::Value) -> Option<String> {
        match authn.credential(&bearer(&token_with(claims)), None).await {
            Ok(Credential::Issuer(principal)) => Some(principal.principal),
            Err(TableError::Unauthenticated) => None,
            other => panic!("{:?}", other.err()),
        }
    }

    /// The `act` rules hold in both builds. A well-formed delegated token is a credential only
    /// with the kernel (`kernel::credential` tests); without it, it is 401 like the near-misses.
    #[tokio::test]
    async fn authn_families_a_delegated_token_needs_the_actor_and_no_nesting() {
        let authn = two_families().await;
        let actor = serde_json::json!({"sub": ACTOR});
        assert_eq!(principal_of(&authn, &delegated_claims(actor)).await, None);
        let refused = [
            ("wrong act.sub", serde_json::json!({"sub": "someone"})),
            (
                "nested act",
                serde_json::json!({"sub": ACTOR, "act": {"sub": ACTOR}}),
            ),
            ("act not an object", serde_json::json!(ACTOR)),
            ("no act", serde_json::Value::Null),
        ];
        for (case, act) in refused {
            assert_eq!(
                principal_of(&authn, &delegated_claims(act)).await,
                None,
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn authn_families_a_primary_token_with_act_is_refused() {
        let authn = two_families().await;
        let claims = serde_json::json!({
            "iss": ISSUER_URL, "aud": AUDIENCE_NAME, "sub": "ana", "exp": expiry(), "act": {"sub": ACTOR},
        });
        assert_eq!(principal_of(&authn, &claims).await, None);
        let plain = serde_json::json!({
            "iss": ISSUER_URL, "aud": AUDIENCE_NAME, "sub": "ana", "exp": expiry(),
        });
        assert_eq!(
            principal_of(&authn, &plain).await.as_deref(),
            Some("user:ana")
        );
    }

    #[tokio::test]
    async fn authn_families_mixed_or_payloadless_tokens_are_unauthenticated() {
        let authn = two_families().await;
        let mixed = serde_json::json!({
            "iss": ISSUER_URL, "aud": DELEGATED_AUDIENCE_NAME, "sub": "ana", "exp": expiry(),
            "act": {"sub": ACTOR},
        });
        assert_eq!(principal_of(&authn, &mixed).await, None);
        for token in ["a.b.c", "a-.b-.c-"] {
            let result = authn.credential(&bearer(token), None).await;
            assert!(
                matches!(result, Err(TableError::Unauthenticated)),
                "{token}"
            );
        }
    }

    #[tokio::test]
    async fn authn_families_sub_form_is_user_safe_up_to_128_bytes() {
        let authn = two_families().await;
        let claims = |sub: &str| serde_json::json!({"iss": ISSUER_URL, "aud": AUDIENCE_NAME, "sub": sub, "exp": expiry()});
        for sub in ["", "user:x", "auth0|123", "a:b", "a b", &"a".repeat(129)] {
            assert_eq!(principal_of(&authn, &claims(sub)).await, None, "{sub:?}");
        }
        let longest = "a".repeat(128);
        assert_eq!(
            principal_of(&authn, &claims(&longest)).await,
            Some(format!("user:{longest}"))
        );
    }

    #[tokio::test]
    async fn authn_delegated_config_is_all_or_none_https_and_a_second_family() {
        let with = |delegated: &[(&'static str, &str)]| {
            let vars: Vec<_> = GOOD.iter().chain(delegated).copied().collect();
            build(AuthMode::Enforce, None, &vars)
        };
        assert_eq!(with(&DELEGATED).expect("starts").families.len(), 2);
        let empty = DELEGATED.map(|(name, _)| (name, ""));
        assert_eq!(with(&empty).expect("starts").families.len(), 1);
        assert!(matches!(
            with(&DELEGATED[..3]),
            Err(ConfigError::DelegatedPartial)
        ));
        let mut http = DELEGATED;
        http[2].1 = "http://authkit.test/keys";
        assert!(matches!(with(&http), Err(ConfigError::JwksNotHttps)));
        let mut same = DELEGATED;
        same[0].1 = ISSUER_URL;
        same[1].1 = AUDIENCE_NAME;
        assert!(matches!(with(&same), Err(ConfigError::DelegatedSameFamily)));
    }

    fn headers(values: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(AUTHORIZATION, HeaderValue::from_str(value).unwrap());
        }
        headers
    }

    fn bearer(token: &str) -> HeaderMap {
        headers(&[&format!("Bearer {token}")])
    }

    #[test]
    fn authn_shape_has_three_nonempty_base64url_segments() {
        assert!(has_jwt_shape("a.b.c"));
        assert!(has_jwt_shape("a-_9.B.c"));
        for token in [
            "a.b", "a.b.c.d", "a..c", ".b.c", "a.b.", "a.b.c=", "a b.c.d", "",
        ] {
            assert!(!has_jwt_shape(token), "{token}");
        }
    }

    #[tokio::test]
    async fn authn_the_admin_token_is_one_kind_and_is_never_a_jwt_or_service() {
        let authn = enforcing("", Arc::new(NoAuthority)).await;
        let admin = authn.credential(&bearer(ADMIN), None).await;
        assert!(matches!(admin, Ok(Credential::Admin)));
        // A service-shaped token is never compared with the admin token, nor the reverse.
        let acme = OrgId::new("acme");
        for token in ["stair-svc.integrations.nothex", "stair-svc.a.b.c", "nope"] {
            let result = authn.credential(&bearer(token), Some(&acme)).await;
            assert!(
                matches!(result, Err(TableError::Unauthenticated)),
                "{token}"
            );
        }
    }

    #[test]
    fn authn_bearer_scheme_is_case_insensitive() {
        assert_eq!(bearer_token("bearer abc"), Some("abc"));
        assert_eq!(bearer_token("BEARER abc"), Some("abc"));
        assert_eq!(bearer_token("Basic abc"), None);
        assert_eq!(bearer_token("Bearer"), None);
    }

    #[tokio::test]
    async fn authn_headers_must_be_one_bearer_header() {
        let authn = enforcing("", Arc::new(NoAuthority)).await;
        let ok = format!("Bearer {ADMIN}");
        let basic = format!("Basic {ADMIN}");
        for set in [
            vec![],
            vec![basic.as_str()],
            vec![ADMIN],
            vec!["Bearer "],
            vec![ok.as_str(), ok.as_str()],
        ] {
            let result = authn.credential(&headers(&set), None).await;
            assert!(
                matches!(result, Err(TableError::Unauthenticated)),
                "{set:?}"
            );
        }
    }

    #[tokio::test]
    async fn authn_service_token_opens_one_service_in_one_org() {
        let authn = enforcing("service:integrations", Arc::new(NoAuthority)).await;
        let acme = OrgId::new("acme");
        let token = service_token("integrations", "acme");

        let Ok(Credential::Service(principal)) =
            authn.credential(&bearer(&token), Some(&acme)).await
        else {
            panic!("baseline refused");
        };
        assert_eq!(principal.principal, "service:integrations");
        assert!(
            !principal.superadmin,
            "a per-org token never holds superadmin"
        );

        let beta = OrgId::new("beta");
        let near_misses = [
            (token.clone(), Some(&beta)),
            (token.clone(), None),
            (service_token("admin", "acme"), Some(&acme)),
            (service_token("or bit", "acme"), Some(&acme)),
            (token.replace("integrations", "other"), Some(&acme)),
        ];
        for (token, org) in near_misses {
            let result = authn.credential(&bearer(&token), org).await;
            assert!(
                matches!(result, Err(TableError::Unauthenticated)),
                "{token}"
            );
        }
    }

    #[tokio::test]
    async fn authn_a_service_token_missing_from_the_set_is_checked_against_a_fresh_one() {
        let client = roster().client().await;
        let authn = Authn::from_lookup(AuthMode::Enforce, client.clone(), None, lookup(&GOOD))
            .expect("starts");
        let acme = OrgId::new("acme");
        let token = bearer(&service_token("integrations", "acme"));

        // No list was fetched yet: the miss fetches one.
        let result = authn.credential(&token, Some(&acme)).await;
        assert!(matches!(result, Ok(Credential::Service(_))));
    }

    #[tokio::test]
    async fn authn_a_bad_service_token_is_never_retried_as_another_kind() {
        // The verifier would answer `Unavailable` if it ran; the admin token would be `Admin`.
        let authn = enforcing("", Arc::new(NoAuthority)).await;
        let result = authn
            .credential(
                &bearer("stair-svc.integrations.deadbeef"),
                Some(&OrgId::new("acme")),
            )
            .await;
        assert!(matches!(result, Err(TableError::Unauthenticated)));
    }

    #[tokio::test]
    async fn global_service_token_opens_a_listed_service_in_every_org() {
        let authn = enforcing("service:console", Arc::new(NoAuthority)).await;
        let token = global_token("console");
        for org in [Some(OrgId::new("acme")), Some(OrgId::new("beta")), None] {
            let Ok(Credential::Service(principal)) =
                authn.credential(&bearer(&token), org.as_ref()).await
            else {
                panic!("baseline refused in {org:?}");
            };
            assert_eq!(principal.principal, "service:console");
            assert!(principal.superadmin);
        }
    }

    #[tokio::test]
    async fn legacy_prefixes_open_their_own_kind_only() {
        let authn = enforcing("service:console", Arc::new(NoAuthority)).await;
        let acme = OrgId::new("acme");
        let org =
            service_token("console", "acme").replacen("stair-svc.", legacy::SERVICE_PREFIX, 1);
        let global =
            global_token("console").replacen("stair-svc-global.", legacy::GLOBAL_PREFIX, 1);
        assert!(authn.credential(&bearer(&org), Some(&acme)).await.is_ok());
        assert!(
            authn
                .credential(&bearer(&global), Some(&acme))
                .await
                .is_ok()
        );
        let org_as_global = org.replacen(legacy::SERVICE_PREFIX, legacy::GLOBAL_PREFIX, 1);
        let global_as_org = global.replacen(legacy::GLOBAL_PREFIX, legacy::SERVICE_PREFIX, 1);
        for token in [org_as_global, global_as_org] {
            let result = authn.credential(&bearer(&token), Some(&acme)).await;
            assert!(
                matches!(result, Err(TableError::Unauthenticated)),
                "{token}"
            );
        }
    }

    #[tokio::test]
    async fn global_service_token_near_misses_are_unauthenticated() {
        let listed = enforcing("service:console", Arc::new(NoAuthority)).await;
        let unlisted = enforcing("service:other", Arc::new(NoAuthority)).await;
        let per_org = service_token("console", "acme");
        let global = global_token("console");
        let (_, mac) = global.rsplit_once('.').unwrap();
        let mut flipped = mac.to_owned();
        flipped.replace_range(..1, if mac.starts_with('0') { "1" } else { "0" });
        let acme = OrgId::new("acme");
        let as_global = per_org.replacen("stair-svc.", "stair-svc-global.", 1);
        let as_per_org = global.replacen("stair-svc-global.", "stair-svc.", 1);
        let cases = [
            (&unlisted, global.clone()),
            (&listed, as_global),
            (&listed, as_per_org),
            (&listed, global_token("admin")),
            (&listed, format!("stair-svc-global.console.{flipped}")),
            (&listed, "stair-svc-global.console".to_owned()),
            (&listed, format!("{global}.x")),
        ];
        for (authn, token) in cases {
            let result = authn.credential(&bearer(&token), Some(&acme)).await;
            assert!(
                matches!(result, Err(TableError::Unauthenticated)),
                "{token}"
            );
        }
    }

    #[tokio::test]
    async fn global_service_token_with_an_empty_hash_set_is_refused() {
        let vars = [GOOD[0], GOOD[1], GOOD[2], (SUPERADMINS, "service:console")];
        let authn = build(AuthMode::Enforce, None, &vars).expect("starts");
        let result = authn
            .credential(&bearer(&global_token("console")), None)
            .await;
        assert!(matches!(result, Err(TableError::Unauthenticated)));
    }

    #[tokio::test]
    async fn authn_an_issuer_token_is_a_user_and_a_listed_sub_is_a_superadmin() {
        let authn = enforcing("user:root", Arc::new(NoAuthority)).await;
        for (sub, superadmin) in [("ana", false), ("root", true)] {
            let Ok(Credential::Issuer(principal)) =
                authn.credential(&bearer(&issuer_token(sub)), None).await
            else {
                panic!("{sub} refused");
            };
            assert_eq!(principal.principal, format!("user:{sub}"));
            assert_eq!(principal.superadmin, superadmin);
        }
    }

    /// A matched org token carries its row's role; an unknown role is none; a global token is a
    /// superadmin with no role (PD21).
    #[tokio::test]
    async fn authn_a_service_token_carries_its_row_role() {
        let authn = enforcing("service:console", Arc::new(NoAuthority)).await;
        let cases = [
            (
                service_token("integrations", "acme"),
                "acme",
                Some(TokenRole::Writer),
            ),
            (
                service_token("integrations", "beta"),
                "beta",
                Some(TokenRole::Reader),
            ),
            (
                service_token("boss", "acme"),
                "acme",
                Some(TokenRole::Admin),
            ),
            (service_token("console", "beta"), "beta", None),
            (global_token("console"), "acme", None),
        ];
        for (token, org, role) in cases {
            let Ok(Credential::Service(principal)) = authn
                .credential(&bearer(&token), Some(&OrgId::new(org)))
                .await
            else {
                panic!("{token} refused");
            };
            assert_eq!(principal.token_role, role, "{token}");
        }
        assert_eq!(token_role("Writer"), None);
    }

    /// Without the kernel an agent-shaped or a delegated token is no credential, and neither is
    /// ever tried as another kind (V34, V35).
    #[tokio::test]
    async fn authn_open_build_refuses_agent_and_delegated_tokens() {
        let authn = two_families().await;
        let acme = OrgId::new("acme");
        let agent = format!("stair-agent.bot.1.{}", "a".repeat(64));
        for token in [agent, delegated_token("ana")] {
            let result = authn.credential(&bearer(&token), Some(&acme)).await;
            assert!(
                matches!(result, Err(TableError::Unauthenticated)),
                "{token}"
            );
        }
    }

    fn bearer_headers(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        headers
    }

    async fn deploy_authn() -> Authn {
        let client = with_deploy_key(roster()).ready_client().await;
        enforcing_with(client, "", Arc::new(NoAuthority)).await
    }

    /// V10 (PD13): a deploy key matches only a deploy row, and only its own org.
    #[tokio::test]
    async fn deploy_credential_matches_only_a_deploy_row_of_its_org() {
        let authn = deploy_authn().await;
        let acme = OrgId::new("acme");
        let deploy = authn
            .credential(&bearer_headers(&deploy_token("web", "acme")), Some(&acme))
            .await;
        match deploy {
            Ok(Credential::Deploy(caller)) => {
                assert_eq!(caller.principal, "deploy:web");
                assert!(!caller.superadmin);
                assert_eq!(caller.token_role, None);
            }
            _ => panic!("a deploy key of acme is a deploy credential"),
        }
        let schema = authn
            .credential(&bearer_headers(&deploy_token("web", "acme")), None)
            .await;
        assert!(matches!(schema, Ok(Credential::Deploy(_))));
        let other_org = authn
            .credential(
                &bearer_headers(&deploy_token("web", "acme")),
                Some(&OrgId::new("beta")),
            )
            .await;
        assert!(matches!(other_org, Err(TableError::Unauthorized)));

        let service_rest = service_token("integrations", "acme")
            .strip_prefix(SERVICE_PREFIX)
            .unwrap()
            .to_owned();
        let service_as_deploy = authn
            .credential(
                &bearer_headers(&format!("{DEPLOY_PREFIX}{service_rest}")),
                Some(&acme),
            )
            .await;
        assert!(matches!(
            service_as_deploy,
            Err(TableError::Unauthenticated)
        ));
        let deploy_as_service = authn
            .credential(
                &bearer_headers(&format!(
                    "{SERVICE_PREFIX}web.{}",
                    deploy_secret("web", "acme")
                )),
                Some(&acme),
            )
            .await;
        assert!(matches!(
            deploy_as_service,
            Err(TableError::Unauthenticated)
        ));
        let service = authn
            .credential(
                &bearer_headers(&service_token("integrations", "acme")),
                Some(&acme),
            )
            .await;
        assert!(matches!(service, Ok(Credential::Service(_))));
    }
}
