// SPDX-License-Identifier: Apache-2.0
//! The `files` group: list, delete, and inline or presigned transfer (D6, PD6).

use std::collections::BTreeMap;
use std::future::Future;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use futures::future::BoxFuture;
use reqwest::{Method, Url};
use rmcp::model::{CallToolResult, JsonObject};
use schemars::JsonSchema;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use super::{Request, answer, decode};
use crate::api::{TransportError, http_error};
use crate::catalog::Ctx;
use crate::wrap;

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListFiles {
    pub org: String,
    pub prefix: Option<String>,
    pub cursor: Option<String>,
    pub order: Option<String>,
    pub limit: Option<u32>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DownloadFile {
    pub org: String,
    pub path: String,
    pub version: Option<String>,
}

/// Inline: `content_base64` alone. URL mode: `size` and `sha256` together.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UploadFile {
    pub org: String,
    pub path: String,
    pub content_type: String,
    pub content_base64: Option<String>,
    pub size: Option<u64>,
    /// Lowercase hex.
    pub sha256: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RegisterUpload {
    pub org: String,
    pub upload_id: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteFile {
    pub org: String,
    pub path: String,
}

/// A presigned request the Table API issued. Only the URL and headers are used.
#[derive(Deserialize)]
struct Signed {
    url: String,
    headers: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct Issued {
    upload_id: String,
    url: Signed,
}

impl Signed {
    fn headers(&self) -> Vec<(String, String)> {
        self.headers
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    }
}

/// Decode `args`, then run the multi-step `steps`.
fn sequence<'a, P, Fut>(
    ctx: &'a Ctx,
    args: JsonObject,
    steps: fn(&'a Ctx, P) -> Fut,
) -> BoxFuture<'a, CallToolResult>
where
    P: DeserializeOwned + Send + 'a,
    Fut: Future<Output = CallToolResult> + Send + 'a,
{
    Box::pin(async move {
        match decode(args) {
            Ok(input) => steps(ctx, input).await,
            Err(refusal) => refusal,
        }
    })
}

/// `name=value` pairs of the present values, percent-encoded; `None` when none is present.
fn query_of(pairs: &[(&str, Option<String>)]) -> Option<String> {
    let present = pairs
        .iter()
        .filter_map(|(name, value)| value.as_deref().map(|value| (*name, value)));
    let url = Url::parse_with_params("http://query.invalid/", present).expect("a fixed URL parses");
    url.query().filter(|q| !q.is_empty()).map(str::to_owned)
}

fn files_path<'a>(org: &'a str, tail: &[&'a str]) -> Vec<&'a str> {
    ["v1", "orgs", org, "files"]
        .into_iter()
        .chain(tail.iter().copied())
        .collect()
}

pub fn list_files(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    super::forward(ctx, args, |input: ListFiles| {
        let query = query_of(&[
            ("prefix", input.prefix),
            ("cursor", input.cursor),
            ("order", input.order),
            ("limit", input.limit.map(|n| n.to_string())),
        ]);
        Ok(Request::new(Method::GET, files_path(&input.org, &[])).query(query))
    })
}

pub fn delete_file(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    super::forward(ctx, args, |input: DeleteFile| {
        let query = query_of(&[("path", Some(input.path))]);
        Ok(Request::new(Method::DELETE, files_path(&input.org, &[])).query(query))
    })
}

pub fn register_upload(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    super::forward(ctx, args, |input: RegisterUpload| {
        let path = files_path(&input.org, &["uploads", &input.upload_id, "register"]);
        Ok(Request::new(Method::POST, path))
    })
}

pub fn upload_file(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    sequence(ctx, args, upload)
}

pub fn download_file(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    sequence(ctx, args, download)
}

/// The bytes of an inline upload, or `None` for URL mode. Refuses before any request.
fn inline_bytes(input: &UploadFile, cap: u64) -> Result<Option<Vec<u8>>, CallToolResult> {
    match (&input.content_base64, input.size, &input.sha256) {
        (Some(text), None, None) => {
            let bytes = BASE64
                .decode(text)
                .map_err(|_| wrap::refusal("content_base64 is not standard base64"))?;
            if bytes.len() as u64 > cap {
                return Err(wrap::refusal("the content is over the inline limit"));
            }
            Ok(Some(bytes))
        }
        (None, Some(_), Some(_)) => Ok(None),
        _ => Err(wrap::refusal(
            "send content_base64 alone, or size and sha256 together",
        )),
    }
}

async fn upload(ctx: &Ctx, input: UploadFile) -> CallToolResult {
    let bytes = match inline_bytes(&input, ctx.inline_max_bytes) {
        Ok(bytes) => bytes,
        Err(refusal) => return refusal,
    };
    let (size, sha256) = match &bytes {
        Some(bytes) => (bytes.len() as u64, format!("{:x}", Sha256::digest(bytes))),
        None => (
            input.size.unwrap_or(0),
            input.sha256.clone().unwrap_or_default(),
        ),
    };
    let issue = Request::new(Method::POST, files_path(&input.org, &["uploads"])).json(&json!({
        "path": input.path,
        "size": size,
        "content_type": input.content_type,
        "sha256": sha256,
    }));
    let issued = match issue.send(ctx).await {
        Ok(reply) => reply,
        Err(error) => return wrap::transport(&error),
    };
    let Some(bytes) = bytes else {
        return answer(Ok(issued));
    };
    let step = |name: &str, reply: &crate::api::Reply| {
        wrap::reply_with(
            reply.status,
            &reply.headers,
            &[format!("step: {name}")],
            &reply.body,
        )
    };
    let issue_reply = serde_json::from_slice::<Issued>(&issued.body);
    let Some(issue_reply) = issue_reply.ok().filter(|_| issued.status == 201) else {
        return step("issue", &issued);
    };
    let put = ctx
        .api
        .presigned(
            Method::PUT,
            &issue_reply.url.url,
            &issue_reply.url.headers(),
            Some(Bytes::from(bytes)),
        )
        .await;
    match put {
        Ok(response) if response.status().is_success() => {}
        Ok(response) => return stopped("put", response, ctx.inline_max_bytes).await,
        Err(error) => return wrap::transport(&error),
    }
    let register = files_path(&input.org, &["uploads", &issue_reply.upload_id, "register"]);
    match Request::new(Method::POST, register).send(ctx).await {
        Ok(reply) => step("register", &reply),
        Err(error) => wrap::transport(&error),
    }
}

/// A presigned reply that is not a success: its status and a capped body, after a `step:` line.
async fn stopped(step: &str, response: reqwest::Response, cap: u64) -> CallToolResult {
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let body = read_capped(response, cap)
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    wrap::reply_with(status, &headers, &[format!("step: {step}")], &body)
}

/// The whole body, or `None` once it passes `cap` bytes.
async fn read_capped(
    mut response: reqwest::Response,
    cap: u64,
) -> Result<Option<Vec<u8>>, TransportError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(http_error)? {
        if (bytes.len() + chunk.len()) as u64 > cap {
            return Ok(None);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(Some(bytes))
}

/// `text/*`, `application/json` or `application/*+json`.
fn is_text_type(content_type: &str) -> bool {
    let essence = content_type.split(';').next().unwrap_or("").trim();
    let essence = essence.to_ascii_lowercase();
    essence.starts_with("text/")
        || essence == "application/json"
        || (essence.starts_with("application/") && essence.ends_with("+json"))
}

async fn download(ctx: &Ctx, input: DownloadFile) -> CallToolResult {
    let query = query_of(&[
        ("path", Some(input.path.clone())),
        ("version", input.version),
    ]);
    let request = Request::new(Method::GET, files_path(&input.org, &["download"])).query(query);
    let issued = match request.send(ctx).await {
        Ok(reply) => reply,
        Err(error) => return wrap::transport(&error),
    };
    let signed = serde_json::from_slice::<Value>(&issued.body)
        .ok()
        .filter(|_| issued.status == 200)
        .and_then(|body| Some((Signed::deserialize(&body).ok()?, body)));
    let Some((signed, body)) = signed else {
        return answer(Ok(issued));
    };
    let by_url = || {
        let mut fields = body.as_object().cloned().unwrap_or_default();
        fields.insert("delivery".to_owned(), json!("url"));
        wrap::composed(200, &Value::Object(fields))
    };
    let response = match ctx
        .api
        .presigned(Method::GET, &signed.url, &signed.headers(), None)
        .await
    {
        Ok(response) => response,
        Err(error) => return wrap::transport(&error),
    };
    if !response.status().is_success() {
        return stopped("get", response, ctx.inline_max_bytes).await;
    }
    let cap = ctx.inline_max_bytes;
    if response.content_length().is_some_and(|n| n > cap) {
        return by_url();
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_owned();
    let bytes = match read_capped(response, cap).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return by_url(),
        Err(error) => return wrap::transport(&error),
    };
    let text = is_text_type(&content_type)
        .then(|| String::from_utf8(bytes.clone()).ok())
        .flatten();
    let (encoding, content) = match text {
        Some(text) => ("utf8", text),
        None => ("base64", BASE64.encode(&bytes)),
    };
    let mut inline = Map::new();
    inline.insert("delivery".to_owned(), json!("inline"));
    inline.insert("path".to_owned(), json!(input.path));
    inline.insert("content_type".to_owned(), json!(content_type));
    inline.insert("encoding".to_owned(), json!(encoding));
    inline.insert("content".to_owned(), json!(content));
    wrap::composed(200, &Value::Object(inline))
}
