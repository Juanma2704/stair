// SPDX-License-Identifier: Apache-2.0
//! The Table API's front door (P13.9 ticket 3): every request counted by route template, method
//! and status code, its latency, the requests in flight, and every refused credential by route
//! class and reason. Routes are `MatchedPath` templates (`/v1/orgs/{org}/tables/{table}`), never
//! the path itself, so an org or table name never becomes a label (architecture D5).

use std::sync::LazyLock;

use axum::extract::{MatchedPath, Request};
use axum::http::Method;
use axum::middleware::Next;
use axum::response::Response;
use stair_metrics::{
    Counter, EncodeLabelSet, EncodeLabelValue, Family, Gauge, Histogram, Timer, latency,
};
use stair_table::TableError;

/// The route label of a request no route matched.
const UNMATCHED: &str = "unmatched";

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, EncodeLabelValue)]
#[allow(
    clippy::upper_case_acronyms,
    reason = "label values are the HTTP method names"
)]
enum HttpMethod {
    GET,
    HEAD,
    POST,
    PUT,
    PATCH,
    DELETE,
    OPTIONS,
    OTHER,
}

impl From<&Method> for HttpMethod {
    fn from(method: &Method) -> Self {
        match *method {
            Method::GET => HttpMethod::GET,
            Method::HEAD => HttpMethod::HEAD,
            Method::POST => HttpMethod::POST,
            Method::PUT => HttpMethod::PUT,
            Method::PATCH => HttpMethod::PATCH,
            Method::DELETE => HttpMethod::DELETE,
            Method::OPTIONS => HttpMethod::OPTIONS,
            _ => HttpMethod::OTHER,
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RequestLabels {
    route: String,
    method: HttpMethod,
    code: u16,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RouteLabels {
    route: String,
    method: HttpMethod,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RefusalLabels {
    class: &'static str,
    reason: &'static str,
}

type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

struct HttpMetrics {
    requests: Family<RequestLabels, Counter>,
    duration: Histograms<RouteLabels>,
    in_flight: Gauge,
    refusals: Family<RefusalLabels, Counter>,
    lake_render: Histogram,
}

static HTTP: LazyLock<HttpMetrics> = LazyLock::new(|| {
    let metrics = HttpMetrics {
        requests: Family::default(),
        duration: Family::new_with_constructor(latency),
        in_flight: Gauge::default(),
        refusals: Family::default(),
        lake_render: latency(),
    };
    let mut registry = stair_metrics::registry();
    registry.register(
        "http_requests",
        "Table API requests by route template, method and status code",
        metrics.requests.clone(),
    );
    registry.register_with_unit(
        "http_request_duration",
        "Table API request latency, from routing to the response head",
        stair_metrics::Unit::Seconds,
        metrics.duration.clone(),
    );
    registry.register(
        "http_requests_in_flight",
        "Table API requests being served now",
        metrics.in_flight.clone(),
    );
    registry.register(
        "http_auth_refusals",
        "Requests the credential layer refused, by route class and reason",
        metrics.refusals.clone(),
    );
    registry.register_with_unit(
        "lake_read_render",
        "Rendering one Lake read's record batches as the JSON rows the response carries",
        stair_metrics::Unit::Seconds,
        metrics.lake_render.clone(),
    );
    metrics
});

/// Records the render stage of one Lake read (Lake read tickets LR0).
pub(crate) fn lake_rendered(timer: Timer) {
    timer.observe(&HTTP.lake_render);
}

/// Registers the families, so they show on the first scrape.
pub(crate) fn init() {
    LazyLock::force(&HTTP);
}

/// Decrements the in-flight gauge however the request ends, a dropped future included.
struct InFlight;

impl InFlight {
    fn enter() -> Self {
        HTTP.in_flight.inc();
        InFlight
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        HTTP.in_flight.dec();
    }
}

/// The outermost layer: counts and times every request, refused ones included.
pub(crate) async fn track(request: Request, next: Next) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or(UNMATCHED, MatchedPath::as_str)
        .to_owned();
    let method = HttpMethod::from(request.method());
    let _in_flight = InFlight::enter();
    let timer = Timer::start();
    let response = next.run(request).await;
    timer.observe(&HTTP.duration.get_or_create(&RouteLabels {
        route: route.clone(),
        method,
    }));
    HTTP.requests
        .get_or_create(&RequestLabels {
            route,
            method,
            code: response.status().as_u16(),
        })
        .inc();
    response
}

/// Counts one refusal of the credential layer. `class` is the route class's name.
pub(crate) fn refused(class: &'static str, error: &TableError) {
    HTTP.refusals
        .get_or_create(&RefusalLabels {
            class,
            reason: reason_of(error),
        })
        .inc();
}

/// The few reasons the credential layer gives, and `other` for the rest.
fn reason_of(error: &TableError) -> &'static str {
    match error {
        TableError::Unauthenticated => "unauthenticated",
        TableError::Unauthorized => "unauthorized",
        TableError::NotFound => "not_found",
        TableError::McpOff => "mcp_off",
        TableError::Unavailable { .. } => "unavailable",
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::body::Body;
    use axum::http::StatusCode;
    use axum::middleware::from_fn;
    use axum::routing::get;
    use tower::ServiceExt;

    use super::*;

    fn count(route: &str, code: u16) -> u64 {
        HTTP.requests
            .get_or_create(&RequestLabels {
                route: route.to_owned(),
                method: HttpMethod::GET,
                code,
            })
            .get()
    }

    #[tokio::test]
    async fn http_metrics_label_by_template_never_by_path() {
        let app = Router::new()
            .route("/v1/orgs/{org}/tables/{table}", get(|| async { "ok" }))
            .fallback(|| async { StatusCode::NOT_FOUND })
            .layer(from_fn(track));
        let template = "/v1/orgs/{org}/tables/{table}";
        let before = (count(template, 200), count(UNMATCHED, 404));
        for uri in ["/v1/orgs/acme/tables/orders", "/v1/orgs/globex/tables/x"] {
            let request = axum::http::Request::get(uri).body(Body::empty()).unwrap();
            assert_eq!(app.clone().oneshot(request).await.unwrap().status(), 200);
        }
        let request = axum::http::Request::get("/nowhere")
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.oneshot(request).await.unwrap().status(), 404);
        assert_eq!(count(template, 200), before.0 + 2);
        assert_eq!(count(UNMATCHED, 404), before.1 + 1);
        init();
        let page = stair_metrics::encode();
        assert!(!page.contains("acme"), "{page}");
        assert!(
            page.contains("stair_http_request_duration_seconds_bucket"),
            "{page}"
        );
        assert_eq!(HTTP.in_flight.get(), 0);
        stair_metrics::init_process("table_api", stair_metrics::Edition::Open);
        stair_table::init_metrics();
        stair_bridge::init_metrics();
        refused("data", &TableError::Unauthorized);
        lake_rendered(Timer::start());
        assert!(
            stair_metrics::encode().contains("stair_lake_read_render_seconds_count"),
            "the render stage shows"
        );
        stair_metrics::assert_clean();
    }

    #[test]
    fn mcp_off_refusal_reason_is_mcp_off() {
        assert_eq!(reason_of(&TableError::McpOff), "mcp_off");
    }

    #[test]
    fn http_metrics_refusal_reasons_are_bounded() {
        assert_eq!(reason_of(&TableError::Unauthenticated), "unauthenticated");
        assert_eq!(reason_of(&TableError::Conflict), "other");
        let before = HTTP
            .refusals
            .get_or_create(&RefusalLabels {
                class: "data",
                reason: "unauthorized",
            })
            .get();
        refused("data", &TableError::Unauthorized);
        let after = HTTP
            .refusals
            .get_or_create(&RefusalLabels {
                class: "data",
                reason: "unauthorized",
            })
            .get();
        assert_eq!(after, before + 1);
    }
}
