// SPDX-License-Identifier: Apache-2.0
//! `GET /v1/orgs/{org}/whoami` (D8): the caller as the selected implementation sees it. Served in
//! both builds; the body is what `OrgAuthority::whoami` answers: `principal`, `superadmin`, `role`
//! and `right` from the open implementation, the kernel's six fields from the kernel. Every 200
//! body also carries `server`, this instance's facts (AM-4, PD14).

use std::sync::Arc;

use axum::Router;
use axum::extract::{Extension, Path, State};
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use stair_table::{AuthMode, OrgAuthority, OrgId, Principal};
use stair_wire::{Feature, ServerFacts, ServerLimits};

use crate::Limits;
use crate::auth::classed;
use crate::rest::error::early_response;

#[derive(Clone)]
struct WhoamiState {
    authority: Arc<dyn OrgAuthority>,
    mode: AuthMode,
    server: Value,
}

/// This instance's facts: the package version `stair_build_info` also reports, `files` when the
/// file routes are mounted, `lake` when the Lake engine is on, and the limits the SDK checks.
pub fn server_facts(limits: &Limits, files: bool, lake: bool) -> ServerFacts {
    let features = [(files, Feature::Files), (lake, Feature::Lake)]
        .into_iter()
        .filter_map(|(on, feature)| on.then_some(feature))
        .collect();
    ServerFacts {
        version: env!("CARGO_PKG_VERSION").to_owned(),
        features,
        limits: ServerLimits {
            max_rows: limits.bounds.max_rows,
            max_body_rows: limits.max_body_rows as u64,
            max_body_bytes: limits.max_body_bytes as u64,
            max_in_list: limits.bounds.max_in_list as u64,
        },
    }
}

/// The one project an access token is limited to; the route layer adds it.
#[derive(Clone)]
pub(crate) struct TokenProject(pub OrgId);

/// `GET /v1/whoami`: the caller with no project named, so an account with no role anywhere
/// can still see who it signed in as. Reads no authority.
async fn identity(
    Extension(caller): Extension<Principal>,
    project: Option<Extension<TokenProject>>,
) -> Response {
    let body = json!({
        "principal": caller.principal,
        "superadmin": caller.superadmin,
        "token_project": project.map(|Extension(TokenProject(org))| org.as_str().to_owned()),
    });
    ([(CONTENT_TYPE, "application/json")], body.to_string()).into_response()
}

/// The `whoami` routes; the project one is over the selected implementation's authority, registered through `classed`.
pub fn routes(authority: Arc<dyn OrgAuthority>, mode: AuthMode, server: ServerFacts) -> Router {
    let router = classed(
        Router::new(),
        crate::auth::class::IDENTITY_PATH,
        get(identity),
    );
    classed(router, crate::auth::class::WHOAMI_PATH, get(whoami)).with_state(WhoamiState {
        authority,
        mode,
        server: json!(server),
    })
}

/// Under `off` no implementation is asked: the org principal, with no role. Under `enforce`, the
/// authority's answer; 404 for a caller who is neither a member nor a superadmin. Each 200 body
/// gains `server`; a refusal is unchanged.
async fn whoami(
    State(state): State<WhoamiState>,
    Path(org): Path<String>,
    Extension(caller): Extension<Principal>,
) -> Response {
    let mut body = match state.mode {
        AuthMode::Off => json!({
            "principal": caller.principal,
            "superadmin": caller.superadmin,
            "role": null,
        }),
        AuthMode::Enforce => match state.authority.whoami(&OrgId::new(org), &caller).await {
            Ok(body) => body,
            Err(refusal) => return early_response(refusal.error),
        },
    };
    if let Some(fields) = body.as_object_mut() {
        fields.insert("server".to_owned(), state.server);
    }
    ([(CONTENT_TYPE, "application/json")], body.to_string()).into_response()
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;

    use super::*;

    #[tokio::test]
    async fn identity_names_the_caller_and_the_tokens_project() {
        let caller = Principal::user("ana", false).expect("principal");
        for (limit, want) in [
            (None, Value::Null),
            (Some(TokenProject(OrgId::new("acme"))), json!("acme")),
        ] {
            let response = identity(Extension(caller.clone()), limit.map(Extension)).await;
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let body: Value = serde_json::from_slice(&body).expect("json");
            assert_eq!(body["principal"], "user:ana");
            assert_eq!(body["token_project"], want);
        }
    }
}
