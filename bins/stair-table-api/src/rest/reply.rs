// SPDX-License-Identifier: Apache-2.0
//! Success status, `Preference-Applied` and the page signal (D-CT70).

use axum::body::Body as HttpBody;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use stair_table::Method;
use stair_wire::header;

use super::headers::{Prefs, Resolution, Return};

pub const JSON_CONTENT_TYPE: &str = "application/json; charset=utf-8";

pub(super) fn respond(status: u16, headers: Vec<(String, String)>, body: String) -> Response {
    let mut builder = Response::builder().status(status);
    for (key, value) in headers {
        builder = builder.header(key, value);
    }
    builder
        .body(HttpBody::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SuccessReply {
    pub status: u16,
    pub preference_applied: Option<String>,
    pub content_type: &'static str,
}

pub fn success_reply(
    method: Method,
    prefs: &Prefs,
    inserted: Option<u64>,
    lake: bool,
) -> SuccessReply {
    SuccessReply {
        status: success_status(method, prefs, inserted, lake),
        preference_applied: preference_applied(method, prefs),
        content_type: JSON_CONTENT_TYPE,
    }
}

/// `Content-Range` and an origin-relative `Link rel="next"` for a read cut at its page
/// bound. `offset` and `rows` are the returned page; the link repeats the query and
/// moves `offset` past it.
pub fn page_headers(path: &str, query: &str, offset: u64, rows: u64) -> Vec<(String, String)> {
    let next = offset.saturating_add(rows);
    let kept = query
        .split('&')
        .filter(|pair| !pair.is_empty() && pair.split('=').next() != Some("offset"));
    let query: Vec<String> = kept
        .map(str::to_owned)
        .chain(std::iter::once(format!("offset={next}")))
        .collect();
    vec![
        (
            header::CONTENT_RANGE.to_owned(),
            format!("{offset}-{}/*", next.saturating_sub(1)),
        ),
        (
            header::LINK.to_owned(),
            format!("<{path}?{}>; rel=\"next\"", query.join("&")),
        ),
    ]
}

pub fn success_status(method: Method, prefs: &Prefs, inserted: Option<u64>, lake: bool) -> u16 {
    if lake && method == Method::Post {
        return 200;
    }
    match method {
        Method::Get | Method::Head => 200,
        Method::Post => {
            if prefs.resolution == Some(Resolution::Merge) && inserted == Some(0) {
                200
            } else {
                201
            }
        }
        Method::Patch | Method::Delete => match prefs.ret {
            Return::Representation => 200,
            Return::Minimal => 204,
        },
        Method::Other => 501,
    }
}

pub fn preference_applied(method: Method, prefs: &Prefs) -> Option<String> {
    let mut parts = Vec::new();
    if method == Method::Post
        && let Some(resolution) = prefs.resolution
    {
        let value = match resolution {
            Resolution::Merge => "merge-duplicates",
            Resolution::Ignore => "ignore-duplicates",
        };
        parts.push(format!("resolution={value}"));
    }
    if prefs.ret_sent && matches!(method, Method::Post | Method::Patch | Method::Delete) {
        let value = match prefs.ret {
            Return::Minimal => "minimal",
            Return::Representation => "representation",
        };
        parts.push(format!("return={value}"));
    }
    if prefs.count_exact {
        parts.push("count=exact".to_owned());
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(", "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rest::headers::Prefs;

    fn prefs(ret: Return, resolution: Option<Resolution>, count_exact: bool) -> Prefs {
        Prefs {
            ret,
            ret_sent: true,
            resolution,
            count_exact,
        }
    }

    #[test]
    fn page_headers_move_offset_past_the_page() {
        let headers = page_headers(
            "/v1/orgs/a/tables/t",
            "order=id&offset=1000&limit=500",
            1000,
            500,
        );
        assert_eq!(headers[0].1, "1000-1499/*");
        assert_eq!(
            headers[1].1,
            "</v1/orgs/a/tables/t?order=id&limit=500&offset=1500>; rel=\"next\""
        );
        let bare = page_headers("/p", "", 0, 1000);
        assert_eq!(bare[0].1, "0-999/*");
        assert_eq!(bare[1].1, "</p?offset=1000>; rel=\"next\"");
    }

    #[test]
    fn preference_applied_order_and_status() {
        let all = prefs(Return::Representation, Some(Resolution::Merge), true);
        assert_eq!(
            preference_applied(Method::Post, &all).as_deref(),
            Some("resolution=merge-duplicates, return=representation, count=exact")
        );
        assert_eq!(
            preference_applied(Method::Patch, &all).as_deref(),
            Some("return=representation, count=exact")
        );
        assert_eq!(
            preference_applied(Method::Get, &all).as_deref(),
            Some("count=exact")
        );
        assert_eq!(
            preference_applied(Method::Get, &prefs(Return::Minimal, None, false)),
            None
        );

        assert_eq!(
            success_status(
                Method::Post,
                &prefs(Return::Minimal, None, false),
                None,
                false
            ),
            201
        );
        assert_eq!(
            success_status(
                Method::Post,
                &prefs(Return::Minimal, Some(Resolution::Merge), false),
                Some(0),
                false
            ),
            200
        );
        assert_eq!(
            success_status(
                Method::Patch,
                &prefs(Return::Minimal, None, false),
                None,
                false
            ),
            204
        );
        assert_eq!(success_status(Method::Post, &all, None, true), 200);
        assert_eq!(success_status(Method::Get, &all, None, false), 200);
    }
}
