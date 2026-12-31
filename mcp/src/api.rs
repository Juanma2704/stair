// SPDX-License-Identifier: Apache-2.0
//! One HTTP client for the Table API. No retry, no redirect (MCP-L3, PD3).

use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, Url, redirect};

const TIMEOUT: Duration = Duration::from_secs(90);
/// How [`bearer`] starts for a person's access token. The prefix is wire format (P17.4), and
/// `mcp` depends on no `stair-*` crate, so it holds its own.
const ACCESS_TOKEN_BEARER: &[u8] = b"Bearer stair-access.";

#[derive(Clone)]
pub struct Api {
    http: reqwest::Client,
    base: Url,
}

pub struct Reply {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: Bytes,
}

/// The request never got an HTTP reply, or the segments or query were refused before sending.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    /// `reqwest::Error::without_url()` text, so no signature or token reaches a message (MCP-L1).
    #[error("{0}")]
    Http(String),
    #[error("query holds #, CR or LF")]
    Query,
    #[error("a path segment is empty, `.` or `..`")]
    Segment,
}

/// `Bearer <token>`, marked sensitive. A token with a control byte gives a bare `Bearer`, which every call then fails with.
pub fn bearer(token: &str) -> HeaderValue {
    let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
        .unwrap_or_else(|_| HeaderValue::from_static("Bearer"));
    value.set_sensitive(true);
    value
}

/// Whether a [`bearer`] value carries a person's access token.
pub(crate) fn is_access_token(bearer: &HeaderValue) -> bool {
    bearer.as_bytes().starts_with(ACCESS_TOKEN_BEARER)
}

/// What a timed-out request tells the agent: it may still be running.
const TIMED_OUT: &str = "no reply in time. The request may still be running: for apply_org_config, call get_org_state, then plan_org_config, before sending it again.";

pub(crate) fn http_error(error: reqwest::Error) -> TransportError {
    if error.is_timeout() {
        return TransportError::Http(TIMED_OUT.to_owned());
    }
    TransportError::Http(error.without_url().to_string())
}

impl Api {
    pub fn new(base: Url) -> Api {
        Api::with_timeout(base, TIMEOUT)
    }

    fn with_timeout(base: Url, timeout: Duration) -> Api {
        let http = reqwest::Client::builder()
            .redirect(redirect::Policy::none())
            .timeout(timeout)
            .build()
            .expect("the system TLS roots load");
        Api { http, base }
    }

    /// One Table API request: `base` + `segments` + `query`, the bearer, and `headers`.
    pub async fn call(
        &self,
        bearer: &HeaderValue,
        method: Method,
        segments: &[&str],
        query: Option<&str>,
        headers: &[(HeaderName, HeaderValue)],
        body: Option<Bytes>,
    ) -> Result<Reply, TransportError> {
        if segments.iter().any(|s| matches!(*s, "" | "." | "..")) {
            return Err(TransportError::Segment);
        }
        if query.is_some_and(|q| q.contains(['#', '\r', '\n'])) {
            return Err(TransportError::Query);
        }
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|()| TransportError::Segment)?
            .pop_if_empty()
            .extend(segments);
        url.set_query(query);
        let mut request = self
            .http
            .request(method, url)
            .header(AUTHORIZATION, bearer.clone());
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if let Some(body) = body {
            request = request.body(body);
        }
        let response = request.send().await.map_err(http_error)?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let body = response.bytes().await.map_err(http_error)?;
        Ok(Reply {
            status,
            headers,
            body,
        })
    }

    /// One request to a URL the Table API presigned. Sends only `headers`; never the bearer.
    pub async fn presigned(
        &self,
        method: Method,
        url: &str,
        headers: &[(String, String)],
        body: Option<Bytes>,
    ) -> Result<reqwest::Response, TransportError> {
        let refused = || TransportError::Http("the presigned request is malformed".to_owned());
        let url = Url::parse(url).map_err(|_| refused())?;
        let mut request = self.http.request(method, url);
        for (name, value) in headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| refused())?;
            let value = HeaderValue::from_str(value).map_err(|_| refused())?;
            request = request.header(name, value);
        }
        if let Some(body) = body {
            request = request.body(body);
        }
        request.send().await.map_err(http_error)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    use super::*;

    async fn api_at(listener: &TcpListener) -> (Api, HeaderValue) {
        let url = format!("http://{}", listener.local_addr().unwrap());
        (Api::new(url.parse().unwrap()), bearer("tok"))
    }

    async fn saw_connection(listener: &TcpListener) -> bool {
        tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn a_timeout_says_the_request_may_still_be_running() {
        // Accepts the connection and never answers.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let api = Api::with_timeout(url.parse().unwrap(), Duration::from_millis(200));

        let result = api
            .call(
                &bearer("tok"),
                Method::PUT,
                &["v1", "orgs", "a", "config"],
                None,
                &[],
                None,
            )
            .await;

        let Err(TransportError::Http(text)) = result else {
            panic!("expected a transport error");
        };
        assert!(text.contains("may still be running"), "{text}");
        assert!(text.contains("get_org_state"), "{text}");
    }

    #[tokio::test]
    async fn v23_refused_input_sends_nothing() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (api, bearer) = api_at(&listener).await;
        for segment in ["", ".", ".."] {
            let result = api
                .call(&bearer, Method::GET, &["v1", segment], None, &[], None)
                .await;
            assert!(
                matches!(result, Err(TransportError::Segment)),
                "{segment:?}"
            );
        }
        for query in ["a#b", "a\rb", "a\nb"] {
            let result = api
                .call(&bearer, Method::GET, &["v1"], Some(query), &[], None)
                .await;
            assert!(matches!(result, Err(TransportError::Query)), "{query:?}");
        }
        assert!(!saw_connection(&listener).await);
    }

    #[tokio::test]
    async fn v7_errors_drop_urls_and_tokens() {
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = closed.local_addr().unwrap().port();
        let (api, bearer) = api_at(&closed).await;
        drop(closed);
        let url = format!("http://127.0.0.1:{port}/b/k?X-Amz-Signature=SIG-SECRET");
        let Err(TransportError::Http(text)) = api.presigned(Method::GET, &url, &[], None).await
        else {
            panic!("expected a transport error");
        };
        assert!(
            !text.contains("SIG-SECRET") && !text.contains("X-Amz"),
            "{text}"
        );
        let Err(TransportError::Http(text)) = api
            .call(&bearer, Method::GET, &["v1"], None, &[], None)
            .await
        else {
            panic!("expected a transport error");
        };
        assert!(!text.contains("tok"), "{text}");
    }

    #[tokio::test]
    async fn v23_valid_segment_and_query_travel_verbatim() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (api, bearer) = api_at(&listener).await;
        let call = tokio::spawn(async move {
            let _ = api
                .call(
                    &bearer,
                    Method::GET,
                    &["v1", "a b/c"],
                    Some("qty=gt.2&order=id"),
                    &[],
                    None,
                )
                .await;
        });
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 512];
        let read = stream.read(&mut buffer).await.unwrap();
        let text = String::from_utf8_lossy(&buffer[..read]);
        assert!(
            text.starts_with("GET /v1/a%20b%2Fc?qty=gt.2&order=id HTTP/1.1"),
            "{text}"
        );
        call.abort();
    }
}
