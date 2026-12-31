// SPDX-License-Identifier: Apache-2.0
//! A project's connection string over REST (P13.13 D5): `GET …/database-login` and
//! `POST …/database-login/password`, forwarded to the controller's org API. Every reply is
//! `no-store`, and none is logged: a ready one holds a password.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::extract::{Path, Request, State};
use axum::http::request::Parts;
use axum::response::Response;
use axum::routing::{get, post};
use serde_json::{Value, json};
use stair_control::pb::org::{DatabaseLoginRequest, DatabaseLoginResponse, GetOrgDocumentRequest};
use stair_table::{Principal, Refusal, TableError};
use tonic::{Code, Request as GrpcRequest, Status};

use crate::OrgClient;
use crate::auth::class::{DATABASE_LOGIN_PATH, DATABASE_PASSWORD_PATH, by_of};
use crate::auth::classed;
use crate::org_config::{
    AdminToken, Done, admin_token_check, failure, not_found, refused, status_response, success,
};
use crate::rest::error::{ErrorContext, ErrorResponse, to_response};
use crate::rest::path_segment;

/// The controller's refusal of a change for a project without a string.
const UNAVAILABLE: &str = "database_login_unavailable";

/// The controller calls of these routes. The one production impl is [`OrgClient`]; a test
/// answers them without a controller.
#[async_trait]
pub trait DatabaseLoginApi: Send + Sync + 'static {
    async fn read(
        &self,
        r: GrpcRequest<DatabaseLoginRequest>,
    ) -> Result<DatabaseLoginResponse, Status>;
    async fn change(
        &self,
        r: GrpcRequest<DatabaseLoginRequest>,
    ) -> Result<DatabaseLoginResponse, Status>;
    /// `NotFound` for a project that does not exist.
    async fn find(&self, r: GrpcRequest<GetOrgDocumentRequest>) -> Result<(), Status>;
}

#[async_trait]
impl DatabaseLoginApi for OrgClient {
    async fn read(
        &self,
        r: GrpcRequest<DatabaseLoginRequest>,
    ) -> Result<DatabaseLoginResponse, Status> {
        Ok(self.clone().get_database_login(r).await?.into_inner())
    }

    async fn change(
        &self,
        r: GrpcRequest<DatabaseLoginRequest>,
    ) -> Result<DatabaseLoginResponse, Status> {
        Ok(self.clone().change_database_password(r).await?.into_inner())
    }

    async fn find(&self, r: GrpcRequest<GetOrgDocumentRequest>) -> Result<(), Status> {
        self.clone().get_org_document(r).await.map(drop)
    }
}

#[derive(Clone)]
pub struct DatabaseLoginState {
    pub api: Arc<dyn DatabaseLoginApi>,
    /// Only the `off` check reads it, as on the org config routes.
    pub token: Option<AdminToken>,
    /// The deadline set on every controller call.
    pub deadline: Duration,
}

pub fn routes(state: DatabaseLoginState) -> Router {
    let router = classed(Router::new(), DATABASE_LOGIN_PATH, get(read));
    classed(router, DATABASE_PASSWORD_PATH, post(change)).with_state(state)
}

#[derive(Clone, Copy, Debug)]
enum Call {
    Read,
    Change,
}

async fn read(
    State(state): State<DatabaseLoginState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    answer(&state, org, &request.into_parts().0, Call::Read).await
}

async fn change(
    State(state): State<DatabaseLoginState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    answer(&state, org, &request.into_parts().0, Call::Change).await
}

async fn answer(state: &DatabaseLoginState, org: String, parts: &Parts, call: Call) -> Response {
    let outcome = body_of(state, org.clone(), parts, call).await;
    let status = outcome.as_ref().map_or_else(|error| error.status, |_| 200);
    tracing::info!(?call, org = ?org, status, "database login");
    match outcome {
        Ok(body) => success(Done { etag: None, body }),
        Err(error) => failure(error),
    }
}

async fn body_of(
    state: &DatabaseLoginState,
    org: String,
    parts: &Parts,
    call: Call,
) -> Result<String, ErrorResponse> {
    let org = path_segment(org).map_err(|_| not_found())?;
    // The route layer leaves no caller under `off`: the admin token is the whole check, and no
    // project has a string.
    let Some(caller) = parts.extensions.get::<Principal>() else {
        admin_token_check(state.token.as_ref(), parts)?;
        return match call {
            Call::Read => Ok(json!({"state": "none", "reason": "not_enforced"}).to_string()),
            Call::Change => Err(unavailable("not_enforced")),
        };
    };
    if !may_see(caller) {
        return Err(to_response(
            &Refusal {
                error: TableError::Unauthorized,
                schema_revision: None,
                token_decoded: false,
            },
            &ErrorContext {
                had_idempotency_key: false,
            },
        ));
    }
    let message = DatabaseLoginRequest {
        org_id: org.clone(),
        by: by_of(caller),
    };
    let reply = match call {
        Call::Read => state.api.read(timed(state, message)).await,
        Call::Change => state.api.change(timed(state, message)).await,
    }
    .map_err(|status| refusal_of(&status))?;
    // The controller answers `next_deploy` for a project that it does not know, too.
    if reply.reason == "next_deploy" {
        let known = timed(state, GetOrgDocumentRequest { org_id: org });
        state
            .api
            .find(known)
            .await
            .map_err(|status| status_response(&status))?;
    }
    Ok(json_of(reply))
}

/// D5: a person with the admin role, or a superadmin. The `OrgAdmin` class also lets an API key
/// with that role and the admin token pass, and hosted MCP carries its person.
fn may_see(caller: &Principal) -> bool {
    caller.via.is_none() && (caller.superadmin || caller.principal.starts_with("user:"))
}

fn timed<T>(state: &DatabaseLoginState, message: T) -> GrpcRequest<T> {
    let mut request = GrpcRequest::new(message);
    request.set_timeout(state.deadline);
    request
}

fn json_of(reply: DatabaseLoginResponse) -> String {
    if reply.state != "ready" {
        return json!({"state": reply.state, "reason": reply.reason}).to_string();
    }
    let mut body = json!({"state": reply.state, "url": reply.url});
    // A change of the password reads nothing from the project's database.
    if !reply.lake.is_empty() {
        body["lake"] = Value::from(reply.lake);
    }
    if let Some(rows) = reply.waiting_rows {
        body["waiting_rows"] = Value::from(rows);
    }
    if let Some(rows) = reply.refused_rows {
        body["refused_rows"] = Value::from(rows);
    }
    body.to_string()
}

fn refusal_of(status: &Status) -> ErrorResponse {
    let reason = status
        .message()
        .strip_prefix(UNAVAILABLE)
        .and_then(|rest| rest.strip_prefix(": "));
    match reason {
        Some(reason) if status.code() == Code::FailedPrecondition => unavailable(reason),
        _ => status_response(status),
    }
}

fn unavailable(reason: &str) -> ErrorResponse {
    refused(
        409,
        UNAVAILABLE,
        &format!("This project has no database connection string: {reason}."),
        "Read the database login for what is missing, then deploy the project.",
    )
}
