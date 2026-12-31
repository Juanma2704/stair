// SPDX-License-Identifier: Apache-2.0
//! File calls as steps (PD4, PD5). An upload issues a signed URL, has the caller send its bytes
//! there and registers the upload; a download issues a signed URL and has the caller keep the
//! bytes it answers. The bytes never enter the core. List and delete are one request each. The
//! file reply shapes stay here, out of `stair-wire`.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use percent_encoding::utf8_percent_encode;
use serde::Deserialize;
use serde_json::json;
use serde_json::value::RawValue;
use stair_wire::Feature;

use crate::errors::{ErrorClass, Failure};
use crate::http::{Body, HttpMethod, HttpReply, HttpRequest, RESERVED, api_request};
use crate::operation::{Outcome, Step};
use crate::retry::Replay;
use crate::session::Session;
use crate::write::{CONTENT_TYPE, JSON_MEDIA_TYPE};

/// What `POST …/files/uploads` needs up front. The language layer computes `size` and `sha256`
/// (lower-case hex) from the bytes (PD4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Upload {
    pub path: String,
    pub size: u64,
    pub content_type: String,
    pub sha256: String,
}

const FILES_ROUTE: &str = "files";
const UPLOADS_ROUTE: &str = "files/uploads";
const DOWNLOAD_ROUTE: &str = "files/download";

/// Object store statuses that say a later try may pass: timeout, throttling, server faults.
const RETRYABLE_STORE_STATUSES: [u16; 6] = [408, 429, 500, 502, 503, 504];

/// The upload issue reply (`rest/files.rs` `issue`).
#[derive(Deserialize)]
struct IssuedUpload {
    upload_id: String,
    url: SignedUrl,
}

/// A signed URL (`rest/files.rs` `signed_json`); `expires_at` is the caller's concern.
#[derive(Deserialize)]
struct SignedUrl {
    method: String,
    url: String,
    headers: BTreeMap<String, String>,
}

pub(crate) enum FileCall {
    Upload {
        upload: Upload,
        step: UploadStep,
    },
    /// `signed`: the signed GET is in flight.
    Download {
        path: String,
        signed: bool,
    },
    List {
        prefix: String,
        cursor: Option<String>,
        limit: Option<u64>,
    },
    Delete {
        path: String,
    },
}

pub(crate) enum UploadStep {
    Issue,
    /// The bytes go to the signed URL; `upload_id` registers them after.
    Signed {
        upload_id: String,
    },
    Register,
}

impl FileCall {
    /// The first request, after the `files` feature check (D11).
    pub(crate) fn begin(&self, session: &Session) -> Step {
        if let Err(failure) = session.require_feature(&Feature::Files) {
            return Step::Fail(failure);
        }
        let config = session.config();
        let request = match self {
            FileCall::Upload { upload, .. } => {
                let body = json!({
                    "path": upload.path,
                    "size": upload.size,
                    "content_type": upload.content_type,
                    "sha256": upload.sha256,
                });
                let mut request = api_request(config, HttpMethod::Post, UPLOADS_ROUTE);
                request
                    .headers
                    .push((CONTENT_TYPE.to_owned(), JSON_MEDIA_TYPE.to_owned()));
                request.body = Body::Json(body.to_string().into_bytes());
                request
            }
            FileCall::Download { path, .. } => {
                let route = format!("{DOWNLOAD_ROUTE}?path={}", encode(path));
                api_request(config, HttpMethod::Get, &route)
            }
            FileCall::List {
                prefix,
                cursor,
                limit,
            } => {
                let mut route = format!("{FILES_ROUTE}?prefix={}", encode(prefix));
                if let Some(cursor) = cursor {
                    let _ = write!(route, "&cursor={}", encode(cursor));
                }
                if let Some(limit) = limit {
                    let _ = write!(route, "&limit={limit}");
                }
                api_request(config, HttpMethod::Get, &route)
            }
            FileCall::Delete { path } => {
                let route = format!("{FILES_ROUTE}?path={}", encode(path));
                api_request(config, HttpMethod::Delete, &route)
            }
        };
        send(request)
    }

    /// The upload issue is in flight.
    pub(crate) fn issuing_upload(&self) -> bool {
        matches!(
            self,
            FileCall::Upload {
                step: UploadStep::Issue,
                ..
            }
        )
    }

    /// A step that changes nothing resends freely; an upload issue, the signed upload, register
    /// and delete carry no key (D1).
    pub(crate) fn replay(&self) -> Replay {
        match self {
            FileCall::Upload { .. } | FileCall::Delete { .. } => Replay::UnkeyedWrite,
            FileCall::Download { .. } | FileCall::List { .. } => Replay::Safe,
        }
    }

    /// A request to a signed URL is in flight.
    pub(crate) fn signed(&self) -> bool {
        matches!(
            self,
            FileCall::Upload {
                step: UploadStep::Signed { .. },
                ..
            } | FileCall::Download { signed: true, .. }
        )
    }

    /// An accepted reply: the next step of an upload or a download, or the end.
    pub(crate) fn accept(&mut self, session: &Session, reply: &HttpReply) -> Step {
        match self {
            FileCall::Upload { step, .. } => match std::mem::replace(step, UploadStep::Register) {
                UploadStep::Issue => {
                    let Ok(issued) = serde_json::from_slice::<IssuedUpload>(&reply.body) else {
                        return Step::Fail(Failure::unexpected_reply(reply.status));
                    };
                    *step = UploadStep::Signed {
                        upload_id: issued.upload_id,
                    };
                    signed_step(issued.url, Body::Payload, false, reply.status)
                }
                UploadStep::Signed { upload_id } => {
                    let route = format!("{UPLOADS_ROUTE}/{}/register", encode(&upload_id));
                    send(api_request(session.config(), HttpMethod::Post, &route))
                }
                UploadStep::Register => match json_text(reply) {
                    Some(text) => Step::Done(Outcome::Uploaded(text)),
                    None => Step::Fail(Failure::unexpected_reply(reply.status)),
                },
            },
            FileCall::Download { signed: true, .. } => Step::Done(Outcome::Downloaded),
            FileCall::Download { signed, .. } => {
                let Ok(url) = serde_json::from_slice::<SignedUrl>(&reply.body) else {
                    return Step::Fail(Failure::unexpected_reply(reply.status));
                };
                *signed = true;
                signed_step(url, Body::Empty, true, reply.status)
            }
            FileCall::List { .. } => match json_text(reply) {
                Some(text) => Step::Done(Outcome::Files(text)),
                None => Step::Fail(Failure::unexpected_reply(reply.status)),
            },
            FileCall::Delete { .. } => Step::Done(Outcome::FileDeleted),
        }
    }
}

/// A signed-URL reply outside 200. The object store's body is no `ErrorBody`, so the status
/// alone decides: `Retryable` when a later try may pass, else `Other`; never resent.
pub(crate) fn signed_failure(status: u16) -> Failure {
    let failure = Failure::unexpected_reply(status);
    if RETRYABLE_STORE_STATUSES.contains(&status) {
        Failure {
            class: ErrorClass::Retryable,
            ..failure
        }
    } else {
        failure
    }
}

/// The request to a signed URL: its method, URL and exactly its signed headers, no
/// `Authorization` (PD5). A method the core does not know fails `unexpected_reply` with the
/// status of the reply that named it.
fn signed_step(url: SignedUrl, body: Body, keep_reply_body: bool, status: u16) -> Step {
    let Some(method) = HttpMethod::parse(&url.method) else {
        return Step::Fail(Failure::unexpected_reply(status));
    };
    send(HttpRequest {
        method,
        url: url.url,
        headers: url.headers.into_iter().collect(),
        body,
        keep_reply_body,
    })
}

/// The reply's text when it is one JSON value.
fn json_text(reply: &HttpReply) -> Option<String> {
    let text = std::str::from_utf8(&reply.body).ok()?;
    serde_json::from_str::<&RawValue>(text).ok()?;
    Some(text.to_owned())
}

fn encode(text: &str) -> String {
    utf8_percent_encode(text, RESERVED).to_string()
}

fn send(request: HttpRequest) -> Step {
    Step::Send {
        request,
        delay_ms: 0,
    }
}
