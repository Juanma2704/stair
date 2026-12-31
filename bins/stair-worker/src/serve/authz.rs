// SPDX-License-Identifier: Apache-2.0
//! Per-org bearer tokens, checked against the controller's token hashes (P13.1 D20, D21;
//! P12.44 D10).

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use stair_batch::{LakeReadStage, lake_read_stage};
use stair_control::CredentialClient;
use stair_control::pb::control::{ListStairTablesRequest, OrgExistsRequest};
use stair_flight::{Authorizer, AuthzError};
use stair_metrics::Timer;
use tonic::{Code, Status};

use crate::membership::Controller;

/// The control catalog's answer to "does this org exist" (P13.1 D21).
#[async_trait]
pub(crate) trait OrgDirectory: Send + Sync + 'static {
    /// `Ok(false)` when the controller does not know `org`.
    async fn knows(&self, org: &str) -> Result<bool, Status>;
}

#[async_trait]
impl OrgDirectory for Controller {
    /// `OrgExists` (LR4). A controller older than it answers `UNIMPLEMENTED`, and the check
    /// falls back to the table list it replaced.
    async fn knows(&self, org: &str) -> Result<bool, Status> {
        let request = OrgExistsRequest {
            org_id: org.to_owned(),
        };
        match self.clone().org_exists(request).await {
            Ok(answer) => Ok(answer.into_inner().exists),
            Err(status) if status.code() == Code::Unimplemented => listed(self, org).await,
            Err(status) => Err(status),
        }
    }
}

/// The org check before `OrgExists`: a one-row page of the org's tables.
async fn listed(controller: &Controller, org: &str) -> Result<bool, Status> {
    let request = ListStairTablesRequest {
        org_id: org.to_owned(),
        offset: 0,
        limit: 1,
    };
    match controller.clone().list_stair_tables(request).await {
        Ok(_) => Ok(true),
        Err(status) if status.code() == Code::NotFound => Ok(false),
        Err(status) => Err(status),
    }
}

/// [`Authorizer`] that checks each org's bearer token against the controller's hashes and
/// admits only orgs the controller knows.
pub(crate) struct TokenAuthorizer {
    credentials: CredentialClient,
    orgs: Arc<dyn OrgDirectory>,
}

impl TokenAuthorizer {
    pub(crate) fn new(credentials: CredentialClient, orgs: Arc<dyn OrgDirectory>) -> Self {
        Self { credentials, orgs }
    }
}

impl fmt::Debug for TokenAuthorizer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenAuthorizer").finish_non_exhaustive()
    }
}

fn unavailable(detail: &str) -> AuthzError {
    AuthzError::Unavailable {
        detail: detail.to_owned(),
    }
}

#[async_trait]
impl Authorizer for TokenAuthorizer {
    async fn authorize(&self, org: &str, credential: Option<&str>) -> Result<(), AuthzError> {
        let timer = Timer::start();
        let decided = self.decide(org, credential).await;
        lake_read_stage(LakeReadStage::Authorize, timer);
        decided
    }
}

impl TokenAuthorizer {
    async fn decide(&self, org: &str, credential: Option<&str>) -> Result<(), AuthzError> {
        let presented = bearer_token(credential)?;
        if !self.credentials.hashes().matches_query(org, presented) {
            return Err(AuthzError::PermissionDenied);
        }
        match self.orgs.knows(org).await {
            Ok(true) => Ok(()),
            Ok(false) => Err(AuthzError::PermissionDenied),
            Err(status) => Err(unavailable(&format!("org directory: {}", status.code()))),
        }
    }
}

/// `<scheme> <token>` with exactly one space; scheme is ASCII-case-insensitive `bearer`.
fn bearer_token(credential: Option<&str>) -> Result<&str, AuthzError> {
    let Some(raw) = credential else {
        return Err(AuthzError::Unauthenticated);
    };
    let Some((scheme, token)) = raw.split_once(' ') else {
        return Err(AuthzError::Unauthenticated);
    };
    if token.is_empty() || token.contains(' ') {
        return Err(AuthzError::Unauthenticated);
    }
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(AuthzError::Unauthenticated);
    }
    Ok(token)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    use crate::control_fake::FakeControl;

    struct Directory {
        known: BTreeSet<&'static str>,
        broken: bool,
    }

    #[async_trait]
    impl OrgDirectory for Directory {
        async fn knows(&self, org: &str) -> Result<bool, Status> {
            if self.broken {
                return Err(Status::unavailable("down"));
            }
            Ok(self.known.contains(org))
        }
    }

    /// An authorizer whose controller holds the query tokens `acme-token` and `beta-token`.
    async fn authorizer(known: &[&'static str], broken: bool) -> TokenAuthorizer {
        let control = FakeControl::default()
            .with_query_token("acme", "acme-token")
            .with_query_token("beta", "beta-token")
            .with_query_token("nope", "nope-token");
        let orgs = Arc::new(Directory {
            known: known.iter().copied().collect(),
            broken,
        });
        TokenAuthorizer::new(control.client().await, orgs)
    }

    #[tokio::test]
    async fn q4_credential_rules() {
        let auth = authorizer(&["acme"], false).await;

        for credential in [
            None,
            Some("Basic abc"),
            Some("Bearer"),
            Some("Bearer "),
            Some("Bearer  a"),
        ] {
            assert!(matches!(
                auth.authorize("acme", credential).await,
                Err(AuthzError::Unauthenticated)
            ));
        }
        assert!(matches!(
            auth.authorize("acme", Some("Bearer wrong")).await,
            Err(AuthzError::PermissionDenied)
        ));
        auth.authorize("acme", Some("Bearer acme-token"))
            .await
            .expect("token whose hash is held");
        auth.authorize("acme", Some("bearer acme-token"))
            .await
            .expect("lowercase bearer");
        assert!(!format!("{auth:?}").contains("acme-token"));
    }

    #[tokio::test]
    async fn lake_cross_org_a_token_of_one_org_is_refused_for_another() {
        let auth = authorizer(&["acme", "beta"], false).await;

        assert!(matches!(
            auth.authorize("beta", Some("Bearer acme-token")).await,
            Err(AuthzError::PermissionDenied)
        ));
        auth.authorize("beta", Some("Bearer beta-token"))
            .await
            .expect("its own org");
    }

    #[tokio::test]
    async fn an_empty_hash_set_refuses_every_token() {
        let orgs = Arc::new(Directory {
            known: BTreeSet::from(["acme"]),
            broken: false,
        });
        let auth = TokenAuthorizer::new(FakeControl::default().client().await, orgs);

        assert!(matches!(
            auth.authorize("acme", Some("Bearer acme-token")).await,
            Err(AuthzError::PermissionDenied)
        ));
    }

    #[tokio::test]
    async fn d21_unknown_org_is_refused_even_with_a_valid_token() {
        let auth = authorizer(&["acme"], false).await;

        assert!(matches!(
            auth.authorize("nope", Some("Bearer nope-token")).await,
            Err(AuthzError::PermissionDenied)
        ));
    }

    #[tokio::test]
    async fn org_exists_a_dropped_org_is_refused_on_the_next_statement() {
        let control = FakeControl::default()
            .with_query_token("acme", "acme-token")
            .with_org("acme");
        let auth =
            TokenAuthorizer::new(control.client().await, Arc::new(control.controller().await));

        auth.authorize("acme", Some("Bearer acme-token"))
            .await
            .expect("a known org");
        control.drop_org("acme");
        let second = auth.authorize("acme", Some("Bearer acme-token")).await;

        assert!(
            matches!(second, Err(AuthzError::PermissionDenied)),
            "{second:?}"
        );
    }

    #[tokio::test]
    async fn d21_a_directory_outage_is_unavailable_not_a_denial() {
        let auth = authorizer(&["acme"], true).await;

        assert!(matches!(
            auth.authorize("acme", Some("Bearer acme-token")).await,
            Err(AuthzError::Unavailable { .. })
        ));
    }
}
