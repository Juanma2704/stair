// SPDX-License-Identifier: Apache-2.0
//! The forward to the integration layer (P14.6 V20 to V22) against this file's own recording server: the
//! route layer's caller is put in the extensions, as `enforce` leaves it, and a fake authority
//! answers membership.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use reqwest::Url;
use stair_table::{OrgRole, Principal, Via};
use stair_table_api::auth::class::testkit::Authority;
use stair_table_api::integrations_forward::{ForwardState, routes};
use tower::ServiceExt;

const BEARER: &str = "Bearer marker-caller-token";
const BODY: &str = r#"{"connection_id":"c1","grantee":"agent:bot"}"#;
const MAX_RESULT_BYTES: usize = 1024;

/// One request as The integration layer saw it: method, path and query, headers, body.
type Seen = (String, String, HeaderMap, Bytes);

/// Records every request; a path holding `slow` stalls past any test timeout, and one holding
/// `big` answers over the test's `max_result_bytes`. Every answer carries headers the Table API
/// must not serve, beside the three it passes back.
async fn integrations(State(seen): State<Arc<Mutex<Vec<Seen>>>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .map_or(String::new(), |path| path.to_string());
    let body = to_bytes(body, usize::MAX).await.unwrap();
    seen.lock()
        .unwrap()
        .push((parts.method.to_string(), path.clone(), parts.headers, body));
    if path.contains("slow") {
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
    if path.contains("big") {
        return "x".repeat(2 * MAX_RESULT_BYTES).into_response();
    }
    (
        StatusCode::CREATED,
        [
            ("content-type", "application/json"),
            ("set-cookie", "integrations_session=1; Path=/"),
            ("access-control-allow-origin", "*"),
            ("retry-after", "7"),
            ("location", "/v1/orgs/acme/sources/allowances/a1"),
            ("x-integrations-internal", "1"),
        ],
        r#"{"id":"a1"}"#,
    )
        .into_response()
}

struct App {
    router: Router,
    seen: Arc<Mutex<Vec<Seen>>>,
    authority: Arc<Authority>,
}

/// `user:ana` is the only member of every org.
fn authority() -> Arc<Authority> {
    Arc::new(Authority {
        roles: [("user:ana", OrgRole::Member)].into(),
        ..Authority::default()
    })
}

async fn app(timeout: Duration) -> App {
    app_with(timeout, 1024).await
}

async fn app_with(timeout: Duration, max_body_bytes: usize) -> App {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let server = Router::new()
        .fallback(integrations)
        .with_state(Arc::clone(&seen));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    tokio::spawn(async move { axum::serve(listener, server).await });
    let authority = authority();
    let state = ForwardState::new(
        Some(url),
        Arc::clone(&authority) as _,
        timeout,
        max_body_bytes,
        MAX_RESULT_BYTES,
    )
    .unwrap();
    App {
        router: routes(state),
        seen,
        authority,
    }
}

impl App {
    async fn send(&self, caller: Principal, method: &str, uri: &str) -> (Response, String) {
        send(&self.router, caller, method, uri).await
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

/// `method uri` as `caller`, with the client headers V21 attacks with.
async fn send(router: &Router, caller: Principal, method: &str, uri: &str) -> (Response, String) {
    let router = router.clone().layer(axum::middleware::from_fn(
        move |mut request: Request, next: axum::middleware::Next| {
            let caller = caller.clone();
            async move {
                request.extensions_mut().insert(caller);
                next.run(request).await
            }
        },
    ));
    let request = axum::http::Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", BEARER)
        .header("content-type", "application/json")
        .header("stair-org", "other")
        .header("stair-by", "user:mallory")
        .header("cookie", "console_session=s")
        .body(Body::from(BODY))
        .unwrap();
    let response = router.oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = to_bytes(body, usize::MAX).await.unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    (Response::from_parts(parts, Body::empty()), body)
}

fn person(name: &str) -> Principal {
    Principal::user(name, false).unwrap()
}

/// V20: `PUT …/sources/allowances` from a delegated session or a service token is
/// refused before the integration layer hears of it; a person's is forwarded.
#[tokio::test]
async fn v20_allowance_writes_are_forwarded_for_a_person_only() {
    let app = app(Duration::from_secs(5)).await;
    let refused = [
        Principal {
            via: Some(Via::HostedMcp),
            ..person("dee")
        },
        Principal::service("integrations", false).unwrap(),
    ];
    for caller in refused {
        let who = caller.principal.clone();
        for uri in [
            "/v1/orgs/acme/sources/allowances",
            "/v1/orgs/acme/sources/allowances/a1",
        ] {
            let (response, body) = app.send(caller.clone(), "PUT", uri).await;
            assert_eq!(response.status(), 403, "{who} {uri}: {body}");
            assert!(
                body.contains("\"code\":\"allowance_needs_person\""),
                "{body}"
            );
        }
    }
    for uri in [
        "/v1/orgs/acme/sources/x/../allowances",
        "/v1/orgs/acme/sources/./allowances",
        "/v1/orgs/acme/sources/%2e/allowances",
        "/v1/orgs/acme/sources/x/%2E%2e/allowances/a1",
        "/v1/orgs/acme/sources/x%2F..%2Fallowances",
    ] {
        let caller = Principal::service("integrations", false).unwrap();
        let (response, body) = app.send(caller, "PUT", uri).await;
        assert_eq!(response.status(), 404, "{uri}: {body}");
    }
    assert!(
        app.seen().is_empty(),
        "no refused caller reached the integration layer"
    );
    let service = Principal::service("integrations", false).unwrap();
    let (response, _) = app
        .send(service, "GET", "/v1/orgs/acme/sources/allowances")
        .await;
    assert_eq!(response.status(), 201, "a service reads its allowances");
    let (response, body) = app
        .send(person("ana"), "PUT", "/v1/orgs/acme/sources/allowances")
        .await;
    assert_eq!(response.status(), 201, "{body}");
    let seen = app.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        (seen[1].0.as_str(), seen[1].1.as_str()),
        ("PUT", "/v1/orgs/acme/sources/allowances")
    );
}

/// V21: `Stair-Org` is the path's, no `Stair-By` or cookie goes out, the token and body go
/// through unchanged, and only `Content-Type`, `Retry-After` and `Location` come back.
#[tokio::test]
async fn v21_headers_are_rewritten_both_ways() {
    let app = app(Duration::from_secs(5)).await;
    let (response, body) = app
        .send(person("ana"), "POST", "/v1/orgs/acme/sources?page=2")
        .await;
    assert_eq!(response.status(), 201);
    assert_eq!(
        body, r#"{"id":"a1"}"#,
        "the integration layer's body unchanged"
    );
    let seen = app.seen();
    let (method, path, headers, sent) = &seen[0];
    assert_eq!(
        (method.as_str(), path.as_str()),
        ("POST", "/v1/orgs/acme/sources?page=2")
    );
    assert_eq!(headers.get("stair-org").unwrap(), "acme");
    assert_eq!(headers.get_all("stair-org").iter().count(), 1);
    assert!(headers.get("stair-by").is_none(), "no Stair-By forwarded");
    assert!(
        headers.get("cookie").is_none(),
        "no client cookie forwarded"
    );
    assert_eq!(headers.get("authorization").unwrap(), BEARER);
    assert_eq!(headers.get("content-type").unwrap(), "application/json");
    assert_eq!(sent.as_ref(), BODY.as_bytes(), "the forward adds nothing");
    let back = response.headers();
    assert!(back.get("set-cookie").is_none(), "Set-Cookie passed back");
    assert!(back.get("access-control-allow-origin").is_none());
    assert!(back.get("x-integrations-internal").is_none());
    assert_eq!(back.get("content-type").unwrap(), "application/json");
    assert_eq!(back.get("retry-after").unwrap(), "7");
    assert_eq!(
        back.get("location").unwrap(),
        "/v1/orgs/acme/sources/allowances/a1"
    );
    let (response, _) = app
        .send(person("ana"), "GET", "/v1/orgs/beta/sources/daily")
        .await;
    assert!(
        response.headers().get("location").is_none(),
        "a Location outside the path's org is dropped"
    );
}

/// V22: The integration layer stalling past the timeout is 504 `integrations_timeout`.
#[tokio::test]
async fn v22_a_stalled_integrations_is_504_integrations_timeout() {
    let app = app(Duration::from_millis(200)).await;
    let (response, body) = app
        .send(person("ana"), "POST", "/v1/orgs/acme/sources/slow/runs")
        .await;
    assert_eq!(response.status(), 504, "{body}");
    assert!(body.contains("\"code\":\"integrations_timeout\""), "{body}");
}

/// Without The integration layer's URL the forward answers `sources_need_integrations`; a body over the cap is 413 and
/// reaches nobody.
#[tokio::test]
async fn the_forward_needs_integrations_and_caps_the_body() {
    let router =
        routes(ForwardState::new(None, authority(), Duration::from_secs(5), 1024, 1024).unwrap());
    let (response, body) = send(&router, person("ana"), "GET", "/v1/orgs/acme/sources").await;
    assert_eq!(response.status(), 503, "{body}");
    assert!(
        body.contains("\"code\":\"sources_need_integrations\""),
        "{body}"
    );
    // A non-member does not learn whether the integration layer is configured.
    let (response, body) = send(&router, person("mallory"), "GET", "/v1/orgs/acme/sources").await;
    assert_eq!(response.status(), 404, "{body}");

    let small = app_with(Duration::from_secs(5), 8).await;
    let (response, _) = small
        .send(person("ana"), "POST", "/v1/orgs/acme/sources")
        .await;
    assert_eq!(response.status(), 413);
    assert!(small.seen().is_empty());
}

/// The integration layer's answer over `max_result_bytes` is 502 `unavailable`, and none of it comes back.
#[tokio::test]
async fn an_answer_over_the_cap_is_502() {
    let app = app(Duration::from_secs(5)).await;
    let (response, body) = app
        .send(person("ana"), "GET", "/v1/orgs/acme/sources/big")
        .await;
    assert_eq!(response.status(), 502, "{body}");
    assert!(body.contains("\"code\":\"unavailable\""), "{body}");
    assert!(!body.contains("xxxx"), "{body}");
}

/// A person who is no member of the path's org is 404 `not_found` and The integration layer hears nothing
/// (owner, 2026-12-22); a member is forwarded. Delegated sessions and service tokens
/// are bound to the org by the class layer, so the forward asks nothing for them.
#[tokio::test]
async fn a_non_member_person_is_404_before_integrations() {
    let app = app(Duration::from_secs(5)).await;
    for (method, uri) in [
        ("GET", "/v1/orgs/acme/sources"),
        ("POST", "/v1/orgs/acme/sources/daily/runs"),
        ("PUT", "/v1/orgs/acme/sources/allowances"),
    ] {
        let (response, body) = app.send(person("mallory"), method, uri).await;
        assert_eq!(response.status(), 404, "{method} {uri}: {body}");
        assert!(body.contains("\"code\":\"not_found\""), "{body}");
    }
    assert!(
        app.seen().is_empty(),
        "no non-member reached the integration layer"
    );
    let asked = app.authority.asked();
    assert_eq!(asked, 3);

    let bound = [
        Principal {
            via: Some(Via::HostedMcp),
            ..person("dee")
        },
        Principal::service("integrations", false).unwrap(),
        Principal::service("ops", true).unwrap(),
    ];
    for caller in bound {
        let who = caller.principal.clone();
        let (response, body) = app.send(caller, "GET", "/v1/orgs/acme/sources").await;
        assert_eq!(response.status(), 201, "{who}: {body}");
    }
    assert_eq!(app.authority.asked(), asked, "the class layer bound these");

    let (response, body) = app
        .send(person("ana"), "GET", "/v1/orgs/acme/sources")
        .await;
    assert_eq!(response.status(), 201, "{body}");
    assert_eq!(app.seen().len(), 4);
}
