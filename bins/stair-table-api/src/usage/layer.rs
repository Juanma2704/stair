// SPDX-License-Identifier: Apache-2.0
//! Counts one request per 2xx reply of a classed route (P20.1 D7). Reads the method, the
//! matched route, the path's org, the status and [`Replayed`]; never a body.

use std::sync::Arc;

use axum::extract::{FromRequestParts, MatchedPath, RawPathParams, Request, State};
use axum::middleware::Next;
use axum::response::Response;
use stair_usage::{Counters, OrgId};

use super::Replayed;
use super::classify::classify;

pub(crate) async fn count_request(
    State(counters): State<Arc<Counters>>,
    request: Request,
    next: Next,
) -> Response {
    let (mut parts, body) = request.into_parts();
    let class = parts
        .extensions
        .get::<MatchedPath>()
        .and_then(|path| classify(&parts.method, path.as_str()));
    // The decoded segment, as the handler reads it: `%61cme` counts for `acme`.
    let params = match class {
        Some(_) => RawPathParams::from_request_parts(&mut parts, &())
            .await
            .ok(),
        None => None,
    };
    let response = next.run(Request::from_parts(parts, body)).await;
    if response.status().is_success()
        && response.extensions().get::<Replayed>().is_none()
        && let (Some(class), Some(params)) = (class, params)
        && let Some((_, org)) = params.iter().find(|(name, _)| *name == "org")
    {
        counters.add(&OrgId::new(org), class, 1);
    }
    response
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};
    use std::sync::{Mutex, PoisonError};

    use async_trait::async_trait;
    use axum::Router;
    use axum::body::Body;
    use axum::extract::Path;
    use axum::http::{HeaderMap, StatusCode};
    use axum::middleware::from_fn_with_state;
    use axum::response::IntoResponse;
    use axum::routing::any;
    use stair_usage::{
        Clock, Flusher, InstanceId, Producer, ProducerKind, Refusal, RequestClass, SinkError,
        Timestamp, UsageEvent, UsageSink,
    };
    use tower::ServiceExt;

    use super::*;

    #[derive(Default)]
    struct Sink(Mutex<Vec<UsageEvent>>);

    #[async_trait]
    impl UsageSink for Sink {
        async fn report(&self, events: &[UsageEvent]) -> Result<Vec<Refusal>, SinkError> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend_from_slice(events);
            Ok(Vec::new())
        }
    }

    struct Now(Mutex<i64>);

    impl Clock for Now {
        fn now(&self) -> Timestamp {
            let seconds = *self.0.lock().unwrap_or_else(PoisonError::into_inner);
            Timestamp::from_timestamp(seconds, 0).expect("time")
        }
    }

    /// Stands in for the handlers: the last segment `missing` is 404, `down` is 503, and a
    /// repeated `Idempotency-Key` marks the reply [`Replayed`].
    fn app(counters: Arc<Counters>) -> Router {
        let keys = Arc::new(Mutex::new(HashSet::new()));
        let stub = any(
            move |Path(params): Path<Vec<(String, String)>>, headers: HeaderMap| async move {
                let name = params.last().map_or("", |(_, value)| value.as_str());
                match name {
                    "missing" => return StatusCode::NOT_FOUND.into_response(),
                    "down" => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
                    _ => {}
                }
                let mut response = StatusCode::OK.into_response();
                let replay = headers.get("idempotency-key").is_some_and(|key| {
                    !keys
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert((name.to_owned(), key.clone()))
                });
                if replay {
                    response.extensions_mut().insert(Replayed);
                }
                response
            },
        );
        Router::new()
            .route("/v1/orgs/{org}/tables/{table}", stub.clone())
            .route("/v1/orgs/{org}/functions/{name}", stub)
            .layer(from_fn_with_state(counters, count_request))
    }

    async fn send(app: &Router, method: &str, uri: &str, key: Option<&str>) {
        let mut request = Request::builder().method(method).uri(uri);
        if let Some(key) = key {
            request = request.header("idempotency-key", key);
        }
        app.clone()
            .oneshot(request.body(Body::empty()).expect("request"))
            .await
            .expect("answered");
    }

    /// Runs `requests` through the layer and returns what one window reports, by org.
    async fn metered(
        requests: &[(&str, &str, Option<&str>)],
    ) -> BTreeMap<String, (u64, BTreeMap<RequestClass, u64>)> {
        let counters = Arc::new(Counters::default());
        let sink = Arc::new(Sink::default());
        let clock = Arc::new(Now(Mutex::new(600)));
        let producer = Producer {
            kind: ProducerKind::TableApi,
            instance: InstanceId::random(),
        };
        let flusher = Flusher::new(
            Arc::clone(&counters),
            producer,
            Arc::clone(&sink) as Arc<dyn UsageSink>,
            Arc::clone(&clock) as Arc<dyn Clock>,
        );
        let app = app(counters);
        for (method, uri, key) in requests {
            send(&app, method, uri, *key).await;
        }
        *clock.0.lock().unwrap_or_else(PoisonError::into_inner) = 900;
        flusher.tick().await;
        let events = sink.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mut by_org = BTreeMap::new();
        for event in events.iter() {
            let classes = event.classes.clone().unwrap_or_default();
            let earlier = by_org.insert(event.org.as_str().to_owned(), (event.value, classes));
            assert!(earlier.is_none(), "two events for one org in one window");
        }
        by_org
    }

    #[tokio::test]
    async fn usage_layer_counts_a_success_and_no_failure() {
        let got = metered(&[
            ("GET", "/v1/orgs/acme/tables/orders", None),
            ("GET", "/v1/orgs/acme/tables/missing", None),
            ("GET", "/v1/orgs/acme/tables/down", None),
            ("GET", "/v1/orgs/acme/unmatched", None),
        ])
        .await;
        let read = BTreeMap::from([(RequestClass::Read, 1)]);
        assert_eq!(got, BTreeMap::from([("acme".to_owned(), (1, read))]));
    }

    #[tokio::test]
    async fn usage_layer_counts_the_first_send_and_no_replay() {
        let write = ("POST", "/v1/orgs/acme/tables/orders", Some("k1"));
        let call = ("POST", "/v1/orgs/acme/functions/add", Some("k1"));
        let got = metered(&[write, write, call, call]).await;
        let classes = BTreeMap::from([(RequestClass::Write, 1), (RequestClass::Function, 1)]);
        assert_eq!(got, BTreeMap::from([("acme".to_owned(), (2, classes))]));
    }

    #[tokio::test]
    async fn usage_layer_reports_one_event_per_org_under_the_decoded_name() {
        let got = metered(&[
            ("GET", "/v1/orgs/acme/tables/orders", None),
            ("GET", "/v1/orgs/%61cme/tables/orders", None),
            ("PATCH", "/v1/orgs/acme/tables/orders", None),
            ("GET", "/v1/orgs/other/functions/total", None),
        ])
        .await;
        let acme = BTreeMap::from([(RequestClass::Read, 2), (RequestClass::Write, 1)]);
        let other = BTreeMap::from([(RequestClass::Function, 1)]);
        assert_eq!(
            got,
            BTreeMap::from([
                ("acme".to_owned(), (3, acme)),
                ("other".to_owned(), (1, other))
            ])
        );
    }
}
