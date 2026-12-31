// SPDX-License-Identifier: Apache-2.0
//! The request the caller sends and the reply it passes back. `Authorization` goes only on URLs
//! built from the configured base (PD5).

use std::fmt;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use stair_wire::header;

use crate::session::Config;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpMethod {
    Get,
    Put,
    Post,
    Patch,
    Delete,
}

impl HttpMethod {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Put => "PUT",
            Self::Post => "POST",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
        }
    }

    /// The method a signed URL names, by its upper-case token.
    pub(crate) fn parse(token: &str) -> Option<HttpMethod> {
        [Self::Get, Self::Put, Self::Post, Self::Patch, Self::Delete]
            .into_iter()
            .find(|method| method.as_str() == token)
    }
}

/// One HTTP attempt. Its `Debug` shows `masked_headers`, never the token.
#[derive(Clone, PartialEq)]
pub struct HttpRequest {
    pub method: HttpMethod,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Body,
    pub keep_reply_body: bool,
}

const MASKED_BEARER: &str = "Bearer ***";

impl HttpRequest {
    /// The headers with `Authorization` shown as `Bearer ***`: the only view interceptors get.
    pub fn masked_headers(&self) -> Vec<(String, String)> {
        self.headers
            .iter()
            .map(|(name, value)| {
                if name.eq_ignore_ascii_case(header::AUTHORIZATION) {
                    (name.clone(), MASKED_BEARER.to_owned())
                } else {
                    (name.clone(), value.clone())
                }
            })
            .collect()
    }
}

impl fmt::Debug for HttpRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpRequest")
            .field("method", &self.method)
            .field("url", &self.url)
            .field("headers", &self.masked_headers())
            .field("body", &self.body)
            .field("keep_reply_body", &self.keep_reply_body)
            .finish()
    }
}

/// `Payload`: the caller attaches the upload bytes, which never enter the core (PD4).
#[derive(Clone, Debug, PartialEq)]
pub enum Body {
    Empty,
    Json(Vec<u8>),
    Payload,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HttpReply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpReply {
    /// The first value of `name`, compared ignoring ASCII case.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// `Stair-Schema-Revision`, when present and a decimal integer.
    pub(crate) fn schema_revision(&self) -> Option<u64> {
        self.header(header::SCHEMA_REVISION)?.parse().ok()
    }
}

/// `NotSent`: no byte of the request left the host. `Unknown`: any other transport failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    NotSent,
    Unknown,
}

/// RFC 3986 unreserved characters stay; everything else in a path segment or a query component
/// is escaped.
pub(crate) const RESERVED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// A request to `{base}/v1/orgs/{org}/{route}` with `Authorization: Bearer <token>`.
pub(crate) fn api_request(config: &Config, method: HttpMethod, route: &str) -> HttpRequest {
    let org = utf8_percent_encode(&config.org, RESERVED);
    HttpRequest {
        method,
        url: format!("{}/v1/orgs/{org}/{route}", config.url),
        headers: vec![(
            header::AUTHORIZATION.to_owned(),
            format!("{}{}", header::BEARER, config.token),
        )],
        body: Body::Empty,
        keep_reply_body: false,
    }
}
