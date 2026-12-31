// SPDX-License-Identifier: Apache-2.0
//! The forward to the integration layer's source API (P14.6 E4, PD6): `/v1/orgs/{org}/sources` and below.
//!
//! The route layer has already admitted the caller as class `Data`, refused `off` and the open
//! build. The forward refuses an allowance write from anyone but a person on their own token,
//! answers 404 to a person who is no member of the path's org (the only kind the class layer
//! does not bind to the org) before the integration layer hears of the request, sets `Stair-Org` from the path,
//! sends `Authorization` and `Content-Type` and nothing else, and passes back The integration layer's status and
//! body with `Content-Type`, `Retry-After` and `Location` only. It adds nothing to the body and
//! logs no header.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{Path, Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, LOCATION, RETRY_AFTER};
use axum::http::{HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use reqwest::Url;
use reqwest::redirect::Policy;
use stair_table::{OrgAuthority, OrgId, Principal, RecordFault, RetryClass, TableError};

use crate::auth::classed;
use crate::rest::error::{early_response, error_json};
use crate::rest::reply::JSON_CONTENT_TYPE;

pub const SOURCES_PATH: &str = "/v1/orgs/{org}/sources";
pub const SOURCES_REST_PATH: &str = "/v1/orgs/{org}/sources/{*rest}";
const ORG_HEADER: &str = "stair-org";
/// The integration layer's response headers the Table API serves under its own origin (review finding 23).
const PASSED_BACK: [axum::http::HeaderName; 2] = [CONTENT_TYPE, RETRY_AFTER];
/// `Retry-After` when the integration layer cannot be reached. The design names no value; this matches the
/// credential layer's.
const UNAVAILABLE_RETRY_AFTER: Duration = Duration::from_secs(1);

/// What the forward holds: The integration layer's base URL (`None`: `sources_need_integrations`), the authority that
/// answers membership, one HTTP client that follows no redirect and uses no proxy, the deadline,
/// the body cap and the integration layer's answer cap.
pub struct ForwardState {
    integrations: Option<Url>,
    authority: Arc<dyn OrgAuthority>,
    client: reqwest::Client,
    timeout: Duration,
    max_body_bytes: usize,
    max_result_bytes: usize,
}

impl ForwardState {
    pub fn new(
        integrations: Option<Url>,
        authority: Arc<dyn OrgAuthority>,
        timeout: Duration,
        max_body_bytes: usize,
        max_result_bytes: usize,
    ) -> Result<Self, reqwest::Error> {
        // No environment proxy ever sees the caller's bearer token.
        let client = reqwest::Client::builder()
            .redirect(Policy::none())
            .no_proxy()
            .build()?;
        Ok(Self {
            integrations,
            authority,
            client,
            timeout,
            max_body_bytes,
            max_result_bytes,
        })
    }
}

pub fn routes(state: ForwardState) -> Router {
    let router = classed(Router::new(), SOURCES_PATH, any(forward));
    classed(router, SOURCES_REST_PATH, any(forward)).with_state(Arc::new(state))
}

async fn forward(
    State(state): State<Arc<ForwardState>>,
    Path(params): Path<HashMap<String, String>>,
    request: Request,
) -> Response {
    let Some(caller) = request.extensions().get::<Principal>() else {
        return early_response(TableError::Unauthenticated);
    };
    let rest = params.get("rest").map_or("", String::as_str);
    if escapes(rest, request.uri().path()) {
        return early_response(TableError::NotFound);
    }
    if writes_allowance(request.method(), rest) && !is_person(caller) {
        return refused(
            403,
            "allowance_needs_person",
            "Only a person on their own token writes an allowance.",
            "Sign in as the person who owns the connection.",
            RetryClass::No,
        );
    }
    let org = params.get("org").map_or("", String::as_str);
    // A non-member is `NotFound`, a superadmin with no role `None` (D7). Delegated
    // sessions and per-org service tokens were bound to the org by the class layer; a global
    // service token is a superadmin.
    if is_person(caller)
        && let Err(refusal) = state.authority.role(&OrgId::new(org), caller).await
    {
        return early_response(refusal.error);
    }
    let Some(base) = &state.integrations else {
        return refused(
            503,
            "sources_need_integrations",
            "Sources are not configured on this deployment.",
            "Set STAIR_INTEGRATIONS_SOURCES_URL and STAIR_INTEGRATIONS_SEAL_KEY.",
            RetryClass::No,
        );
    };
    let Ok(org_header) = HeaderValue::from_str(org) else {
        return early_response(TableError::NotFound);
    };
    let Some(prefix) = sources_prefix(request.uri().path(), org) else {
        return early_response(TableError::NotFound);
    };
    let tail = request
        .uri()
        .path_and_query()
        .map_or("", |path| path.as_str());
    let Some(target) = target(base, &prefix, tail) else {
        return early_response(TableError::NotFound);
    };
    let (parts, body) = request.into_parts();
    let limit = state.max_body_bytes;
    let Ok(bytes) = to_bytes(body, limit).await else {
        return early_response(TableError::InvalidRecord {
            row: None,
            reason: RecordFault::TooLarge { limit },
        });
    };
    let mut outgoing = state
        .client
        .request(parts.method, target.clone())
        .header(ORG_HEADER, org_header)
        .body(bytes);
    for name in [AUTHORIZATION, CONTENT_TYPE] {
        if let Some(value) = parts.headers.get(&name) {
            outgoing = outgoing.header(name, value);
        }
    }
    let cap = state.max_result_bytes;
    // `None`: The integration layer's answer is over `max_result_bytes`.
    let exchange = async {
        let mut response = outgoing.send().await?;
        if response
            .content_length()
            .is_some_and(|length| length > cap as u64)
        {
            return Ok(None);
        }
        let status = response.status();
        let headers = response.headers().clone();
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if body.len() + chunk.len() > cap {
                return Ok(None);
            }
            body.extend_from_slice(&chunk);
        }
        Ok::<_, reqwest::Error>(Some((status, headers, body)))
    };
    let (status, headers, body) = match tokio::time::timeout(state.timeout, exchange).await {
        Ok(Ok(Some(answer))) => answer,
        Ok(Ok(None)) => {
            tracing::warn!(
                org,
                max_result_bytes = cap,
                "integrations answer over the cap"
            );
            return refused(
                502,
                "unavailable",
                "the integration layer's answer is over max_result_bytes.",
                "Ask the integration layer for less, for example a smaller page.",
                RetryClass::No,
            );
        }
        Ok(Err(error)) => {
            tracing::warn!(org, error = %error.without_url(), "integrations forward failed");
            return early_response(TableError::Unavailable {
                retry_after: UNAVAILABLE_RETRY_AFTER,
            });
        }
        Err(_) => {
            tracing::warn!(
                org,
                timeout_secs = state.timeout.as_secs(),
                "integrations forward timed out"
            );
            return refused(
                504,
                "integrations_timeout",
                "the integration layer did not answer in time.",
                "Retry; the integration layer answers a repeated create with the source it made.",
                RetryClass::YesWithCare,
            );
        }
    };
    let mut reply = Response::builder().status(status);
    for name in PASSED_BACK {
        if let Some(value) = headers.get(&name) {
            reply = reply.header(name, value);
        }
    }
    let location = headers
        .get(LOCATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| local_location(base, &target, &prefix, value));
    if let Some(location) = location {
        reply = reply.header(LOCATION, location);
    }
    reply
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

/// Any method but `GET` on `allowances` and below (review finding 4). `rest` is decoded, so an
/// escaped name or a doubled slash still counts.
fn writes_allowance(method: &Method, rest: &str) -> bool {
    method != Method::GET
        && rest
            .split('/')
            .find(|segment| !segment.is_empty())
            .is_some_and(|segment| segment.eq_ignore_ascii_case("allowances"))
}

/// A spelling the URL parser would fold into another path: a `.` or `..` segment (also from
/// `%2e`), a backslash, a `;`, or an escaped slash or backslash. Source names and ids hold none.
fn escapes(rest: &str, raw_path: &str) -> bool {
    let raw = raw_path.to_ascii_lowercase();
    rest.contains(['\\', ';'])
        || rest
            .split('/')
            .any(|segment| segment == "." || segment == "..")
        || raw.contains("%2f")
        || raw.contains("%5c")
}

/// A person on their own token: not a delegated session or a service token.
fn is_person(caller: &Principal) -> bool {
    caller.principal.starts_with("user:") && caller.via.is_none()
}

/// `/v1/orgs/<org>/sources` as the request spelled it, only when that spelling is the decoded
/// `org`: `Stair-Org` and the path sent to the integration layer name the same org.
fn sources_prefix(path: &str, org: &str) -> Option<String> {
    let mut segments = path.split('/');
    match (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) {
        (Some(""), Some("v1"), Some("orgs"), Some(raw), Some("sources")) if raw == org => {
            Some(format!("/v1/orgs/{org}/sources"))
        }
        _ => None,
    }
}

/// `{base}{tail}`, only while the parsed path stays under `{base}{prefix}`: a dot segment that
/// the URL parser folds away never reaches another the integration layer path with the caller's token.
fn target(base: &Url, prefix: &str, tail: &str) -> Option<Url> {
    let url = Url::parse(&format!("{}{tail}", base.as_str().trim_end_matches('/'))).ok()?;
    under(base, prefix, &url).then_some(url)
}

/// `url` is on The integration layer's origin and at or below `{base path}{prefix}`.
fn under(base: &Url, prefix: &str, url: &Url) -> bool {
    let root = format!("{}{prefix}", base.path().trim_end_matches('/'));
    url.origin() == base.origin()
        && (url.path() == root || url.path().starts_with(&format!("{root}/")))
}

/// The integration layer's `Location` as the Table API's path, or `None` when it points anywhere but the
/// caller's own `sources` tree, so the header never sends a client to another host.
fn local_location(base: &Url, target: &Url, prefix: &str, location: &str) -> Option<String> {
    let url = target.join(location).ok()?;
    if !under(base, prefix, &url) {
        return None;
    }
    let path = url.path().strip_prefix(base.path().trim_end_matches('/'))?;
    Some(match url.query() {
        Some(query) => format!("{path}?{query}"),
        None => path.to_owned(),
    })
}

/// The forward's own refusals, in the data routes' body shape.
fn refused(status: u16, code: &str, message: &str, hint: &str, retry: RetryClass) -> Response {
    let body = error_json(code, message, None, hint, retry.as_str(), None);
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, JSON_CONTENT_TYPE)
        .body(Body::from(Bytes::from(body)))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_allowance_is_any_method_but_get_on_allowances_and_below() {
        for (method, rest, writes) in [
            (Method::PUT, "allowances", true),
            (Method::DELETE, "allowances/a1", true),
            (Method::POST, "/allowances", true),
            (Method::PATCH, "Allowances", true),
            (Method::GET, "allowances", false),
            (Method::POST, "", false),
            (Method::POST, "daily/runs", false),
            (Method::POST, "allowancesx", false),
        ] {
            assert_eq!(writes_allowance(&method, rest), writes, "{method} {rest}");
        }
    }

    /// `(decoded rest, raw path)`: each folds into `sources/allowances` under `Url::parse`.
    #[test]
    fn escapes_catches_every_spelling_that_folds_into_allowances() {
        for (rest, raw) in [
            ("x/../allowances", "/v1/orgs/acme/sources/x/../allowances"),
            ("./allowances", "/v1/orgs/acme/sources/./allowances"),
            ("./allowances", "/v1/orgs/acme/sources/%2e/allowances"),
            (
                "x/../allowances/a1",
                "/v1/orgs/acme/sources/x/%2E%2e/allowances/a1",
            ),
            (r"x\..\allowances", r"/v1/orgs/acme/sources/x\..\allowances"),
            ("x;y/allowances", "/v1/orgs/acme/sources/x;y/allowances"),
            (
                "x/../allowances",
                "/v1/orgs/acme/sources/x%2F..%2Fallowances",
            ),
            (
                r"x\..\allowances",
                "/v1/orgs/acme/sources/x%5c..%5callowances",
            ),
        ] {
            assert!(escapes(rest, raw), "{raw}");
        }
        for (rest, raw) in [
            ("allowances/a1", "/v1/orgs/acme/sources/allowances/a1"),
            ("", "/v1/orgs/acme/sources"),
            ("daily.v2/runs", "/v1/orgs/acme/sources/daily.v2/runs"),
        ] {
            assert!(!escapes(rest, raw), "{raw}");
        }
    }

    #[test]
    fn an_escaped_org_has_no_prefix() {
        let path = "/v1/orgs/acme/sources/daily";
        assert_eq!(
            sources_prefix(path, "acme").as_deref(),
            Some("/v1/orgs/acme/sources")
        );
        assert_eq!(
            sources_prefix("/v1/orgs/%61cme/sources/daily", "acme"),
            None
        );
        assert_eq!(sources_prefix(path, "beta"), None);
    }

    #[test]
    fn a_dot_segment_never_leaves_the_sources_tree() {
        let base = Url::parse("https://integrations.internal:8443/inner").unwrap();
        let prefix = sources_prefix("/v1/orgs/acme/sources/x", "acme").unwrap();
        assert!(target(&base, &prefix, "/v1/orgs/acme/sources/daily?page=2").is_some());
        assert!(target(&base, &prefix, "/v1/orgs/acme/sources").is_some());
        for escape in [
            "/v1/orgs/acme/sources/../../beta/sources",
            "/v1/orgs/acme/sources/%2e%2e/keys",
            "/v1/orgs/acme/sourcesx",
        ] {
            assert!(target(&base, &prefix, escape).is_none(), "{escape}");
        }
    }

    #[test]
    fn location_keeps_only_the_callers_sources_tree() {
        let base = Url::parse("http://integrations.internal/inner/").unwrap();
        let prefix = "/v1/orgs/acme/sources";
        let target = Url::parse("http://integrations.internal/inner/v1/orgs/acme/sources").unwrap();
        let local = |location| local_location(&base, &target, prefix, location);
        assert_eq!(
            local("/inner/v1/orgs/acme/sources/daily").as_deref(),
            Some("/v1/orgs/acme/sources/daily")
        );
        assert_eq!(
            local("http://integrations.internal/inner/v1/orgs/acme/sources/daily?x=1").as_deref(),
            Some("/v1/orgs/acme/sources/daily?x=1")
        );
        for elsewhere in [
            "https://evil.example/v1/orgs/acme/sources/daily",
            "/inner/v1/orgs/beta/sources/daily",
            "/inner/connections",
        ] {
            assert_eq!(local(elsewhere), None, "{elsewhere}");
        }
    }
}
