// SPDX-License-Identifier: Apache-2.0
//! `GET /v1/login-config`: the issuer endpoints and public client id `stair login` signs in with.
//! Open on purpose: the CLI has no token yet, and the three values are not secrets.

use std::sync::Arc;

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::json;

use crate::auth::classed;
use crate::config::CliLogin;

pub fn routes(login: CliLogin) -> Router {
    classed(Router::new(), "/v1/login-config", get(login_config)).with_state(Arc::new(login))
}

async fn login_config(State(login): State<Arc<CliLogin>>) -> Response {
    let body = json!({
        "device_url": login.device_url,
        "token_url": login.token_url,
        "client_id": login.client_id,
    });
    (
        StatusCode::OK,
        [(CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn serves_the_three_values_as_json() {
        let router = routes(CliLogin {
            device_url: "https://idp.example/device".to_owned(),
            token_url: "https://idp.example/token".to_owned(),
            client_id: "client_1".to_owned(),
        });
        let reply = router
            .oneshot(
                Request::get("/v1/login-config")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        let body = to_bytes(reply.into_body(), 4096).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["device_url"], "https://idp.example/device");
        assert_eq!(json["token_url"], "https://idp.example/token");
        assert_eq!(json["client_id"], "client_1");
    }
}
