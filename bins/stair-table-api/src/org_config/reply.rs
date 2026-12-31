// SPDX-License-Identifier: Apache-2.0
//! The one response builder; every reply is `no-store` (OC-L5).

use axum::body::Body;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use crate::rest::error::ErrorResponse;
use crate::rest::reply::JSON_CONTENT_TYPE;

/// A 200 reply.
pub struct Done {
    pub etag: Option<String>,
    pub body: String,
}

pub fn build(status: u16, headers: Vec<(String, String)>, body: String) -> Response {
    let mut builder = Response::builder()
        .status(status)
        .header("Cache-Control", "no-store");
    for (key, value) in headers {
        builder = builder.header(key, value);
    }
    builder
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

pub fn success(done: Done) -> Response {
    let mut headers = vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())];
    if let Some(etag) = done.etag {
        headers.push(("ETag".to_owned(), format!("\"{etag}\"")));
    }
    build(200, headers, done.body)
}

pub fn failure(error: ErrorResponse) -> Response {
    build(error.status, error.headers, error.body)
}
