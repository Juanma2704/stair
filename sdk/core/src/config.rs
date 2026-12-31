// SPDX-License-Identifier: Apache-2.0
//! The org-config operations (P19.3 AM-1, PD9): read, plan, apply and state of one org's
//! document, and org create. URLs, `Authorization`, error classes and retries come from the core.
//! Read, plan and state change nothing and resend under the P19.1 rules; apply and create carry
//! no idempotency key, so they resend only when the request never left.

use stair_wire::header;

use crate::errors::Failure;
use crate::http::{Body, HttpMethod, HttpReply, HttpRequest, api_request};
use crate::operation::{Outcome, Step};
use crate::session::Session;
use crate::write::{CONTENT_TYPE, JSON_MEDIA_TYPE};

const CONFIG_ROUTE: &str = "config";
const PLAN_ROUTE: &str = "plan";
const STATE_ROUTE: &str = "state";
const IF_MATCH: &str = "If-Match";
const ETAG: &str = "ETag";
const STATUS_OK: u16 = 200;
const STATUS_CREATED: u16 = 201;

/// Which org-config request a call sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConfigKind {
    Read,
    Plan,
    Apply,
    State,
    CreateOrg,
}

pub(crate) struct ConfigCall {
    kind: ConfigKind,
    /// The document (plan, apply) or the create body; empty otherwise.
    body: Vec<u8>,
    /// The revision the plan or apply is based on.
    if_match: Option<String>,
}

impl ConfigCall {
    pub(crate) fn read() -> ConfigCall {
        ConfigCall::new(ConfigKind::Read, Vec::new(), None)
    }

    pub(crate) fn state() -> ConfigCall {
        ConfigCall::new(ConfigKind::State, Vec::new(), None)
    }

    pub(crate) fn plan(document: &[u8], if_match: &str) -> ConfigCall {
        ConfigCall::new(
            ConfigKind::Plan,
            document.to_vec(),
            Some(if_match.to_owned()),
        )
    }

    pub(crate) fn apply(document: &[u8], if_match: &str) -> ConfigCall {
        ConfigCall::new(
            ConfigKind::Apply,
            document.to_vec(),
            Some(if_match.to_owned()),
        )
    }

    /// `POST /v1/orgs`. An open installation holds one org and answers 404: apply a document to
    /// create that org.
    pub(crate) fn create_org(name: &str, organization: Option<&str>) -> ConfigCall {
        let mut body = serde_json::json!({ "name": name });
        if let Some(organization) = organization {
            body["organization"] = organization.into();
        }
        ConfigCall::new(ConfigKind::CreateOrg, body.to_string().into_bytes(), None)
    }

    fn new(kind: ConfigKind, body: Vec<u8>, if_match: Option<String>) -> ConfigCall {
        ConfigCall {
            kind,
            body,
            if_match,
        }
    }

    /// Apply and org create change the server and carry no idempotency key.
    pub(crate) fn writes(&self) -> bool {
        matches!(self.kind, ConfigKind::Apply | ConfigKind::CreateOrg)
    }

    /// Org create answers 201; every other config call answers 200.
    pub(crate) fn accepts(&self, status: u16) -> bool {
        match self.kind {
            ConfigKind::CreateOrg => status == STATUS_CREATED || status == STATUS_OK,
            _ => status == STATUS_OK,
        }
    }

    pub(crate) fn begin(&self, session: &Session) -> Step {
        let config = session.config();
        let mut request = match self.kind {
            ConfigKind::Read => api_request(config, HttpMethod::Get, CONFIG_ROUTE),
            ConfigKind::State => api_request(config, HttpMethod::Get, STATE_ROUTE),
            ConfigKind::Plan => api_request(config, HttpMethod::Post, PLAN_ROUTE),
            ConfigKind::Apply => api_request(config, HttpMethod::Put, CONFIG_ROUTE),
            ConfigKind::CreateOrg => HttpRequest {
                method: HttpMethod::Post,
                url: format!("{}/v1/orgs", config.url),
                headers: vec![(
                    header::AUTHORIZATION.to_owned(),
                    format!("{}{}", header::BEARER, config.token),
                )],
                body: Body::Empty,
                keep_reply_body: false,
            },
        };
        if !self.body.is_empty() || matches!(self.kind, ConfigKind::Plan | ConfigKind::Apply) {
            request.body = Body::Json(self.body.clone());
            request
                .headers
                .push((CONTENT_TYPE.to_owned(), JSON_MEDIA_TYPE.to_owned()));
        }
        if let Some(revision) = &self.if_match {
            request
                .headers
                .push((IF_MATCH.to_owned(), quoted(revision)));
        }
        Step::Send {
            request,
            delay_ms: 0,
        }
    }

    /// The reply's text and its `ETag`, unquoted. A body that is not UTF-8 fails.
    pub(crate) fn accept(&self, reply: HttpReply) -> Step {
        let status = reply.status;
        let etag = reply
            .header(ETAG)
            .map(|value| value.trim_matches('"').to_owned())
            .filter(|value| !value.is_empty());
        match String::from_utf8(reply.body) {
            Ok(body) => Step::Done(Outcome::Config { body, etag }),
            Err(_) => Step::Fail(Failure::unexpected_reply(status)),
        }
    }
}

/// `If-Match` takes one quoted revision; a value already quoted is sent as given.
fn quoted(revision: &str) -> String {
    if revision.len() >= 2 && revision.starts_with('"') && revision.ends_with('"') {
        revision.to_owned()
    } else {
        format!("\"{revision}\"")
    }
}
