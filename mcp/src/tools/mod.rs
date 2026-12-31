// SPDX-License-Identifier: Apache-2.0
//! Tool functions. Each row of `catalog::TOOLS` names one; the helpers here build the request and wrap the reply.
// The `Err` is the finished reply for the caller (a refusal), built once per call: boxing it buys nothing.
#![allow(clippy::result_large_err)]

pub mod destructive;
pub mod files;
pub mod orgs;
pub mod runs;
pub mod sources;
pub mod tables;

use bytes::Bytes;
use futures::future::BoxFuture;
use reqwest::Method;
use reqwest::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use rmcp::model::{CallToolResult, JsonObject};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::api::{Reply, TransportError};
use crate::catalog::Ctx;
use crate::wrap;

/// One Table API call, built from a tool's typed input.
pub struct Request {
    method: Method,
    path: Vec<String>,
    query: Option<String>,
    headers: Vec<(HeaderName, HeaderValue)>,
    body: Option<Bytes>,
}

impl Request {
    pub fn new<'a>(method: Method, path: impl IntoIterator<Item = &'a str>) -> Request {
        Request {
            method,
            path: path.into_iter().map(str::to_owned).collect(),
            query: None,
            headers: Vec::new(),
            body: None,
        }
    }

    pub fn query(mut self, query: Option<String>) -> Request {
        self.query = query;
        self
    }

    /// A header from agent text; text that cannot be a header value is refused.
    pub fn header(mut self, name: &'static str, value: &str) -> Result<Request, CallToolResult> {
        let value = HeaderValue::from_str(value)
            .map_err(|_| wrap::refusal("a header value holds a character that cannot be sent"))?;
        self.headers.push((HeaderName::from_static(name), value));
        Ok(self)
    }

    pub fn optional_header(
        self,
        name: &'static str,
        value: Option<&str>,
    ) -> Result<Request, CallToolResult> {
        match value {
            Some(value) => self.header(name, value),
            None => Ok(self),
        }
    }

    pub fn body(mut self, body: impl Into<Bytes>) -> Request {
        self.body = Some(body.into());
        self
    }

    pub fn json(mut self, body: &Value) -> Request {
        self.headers
            .push((CONTENT_TYPE, HeaderValue::from_static("application/json")));
        self.body = Some(Bytes::from(body.to_string()));
        self
    }

    pub async fn send(self, ctx: &Ctx) -> Result<Reply, TransportError> {
        let path: Vec<&str> = self.path.iter().map(String::as_str).collect();
        let mut headers = self.headers;
        if let Some(traceparent) = &ctx.traceparent {
            headers.push((HeaderName::from_static("traceparent"), traceparent.clone()));
        }
        ctx.api
            .call(
                &ctx.bearer,
                self.method,
                &path,
                self.query.as_deref(),
                &headers,
                self.body,
            )
            .await
    }
}

pub fn answer(reply: Result<Reply, TransportError>) -> CallToolResult {
    match reply {
        Ok(reply) => wrap::reply(reply.status, &reply.headers, &reply.body),
        Err(error) => wrap::transport(&error),
    }
}

/// Typed input of one tool; a bad shape is a refusal.
pub fn decode<P: DeserializeOwned>(args: JsonObject) -> Result<P, CallToolResult> {
    serde_json::from_value(Value::Object(args))
        .map_err(|_| wrap::refusal("the arguments do not match the tool's input schema"))
}

/// Decode `args`, build one request and return its reply wrapped.
pub fn forward<P, F>(ctx: &Ctx, args: JsonObject, build: F) -> BoxFuture<'_, CallToolResult>
where
    P: DeserializeOwned,
    F: FnOnce(P) -> Result<Request, CallToolResult> + Send + 'static,
{
    let request = decode(args).and_then(build);
    Box::pin(async move {
        match request {
            Ok(request) => answer(request.send(ctx).await),
            Err(refusal) => refusal,
        }
    })
}

/// `schemars` input schema as a JSON object, for `ToolDef::input`.
pub fn schema_of<P: JsonSchema>() -> JsonObject {
    match serde_json::to_value(schemars::schema_for!(P)) {
        Ok(Value::Object(schema)) => schema,
        _ => JsonObject::new(),
    }
}
