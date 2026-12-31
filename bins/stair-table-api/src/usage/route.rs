// SPDX-License-Identifier: Apache-2.0
//! `GET /v1/orgs/{org}/usage?from=&to=&granularity=&unit=` (P20.1 D12, PD13). The route class
//! admits an org admin and the admin token; the controller checks nothing more. Values are the
//! stored ones: storage in byte-hours, requests as counts, workflow time in seconds.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::{DateTime, Datelike, NaiveTime, SecondsFormat, Utc};
use serde_json::json;
use stair_control::pb::control::stair_control_client::StairControlClient;
use stair_control::pb::control::{GetUsageRequest, GetUsageResponse, UsageGrain, UsageUnit};
use tonic::{Code, Request, Status};

use crate::Controller;
use crate::auth::class::USAGE_PATH;
use crate::auth::classed;
use crate::rest::error::error_json;
use crate::rest::path_segment;
use crate::rest::reply::JSON_CONTENT_TYPE;

const DEADLINE: Duration = Duration::from_secs(10);

/// The unit names of the reply and of `unit=`.
const UNITS: [(&str, UsageUnit); 5] = [
    (
        "storage_operational_bytes",
        UsageUnit::StorageOperationalBytes,
    ),
    ("storage_lake_bytes", UsageUnit::StorageLakeBytes),
    ("storage_files_bytes", UsageUnit::StorageFilesBytes),
    ("requests", UsageUnit::Requests),
    ("workflow_seconds", UsageUnit::WorkflowSeconds),
];

/// The one controller call this route makes; a test answers it without a controller.
#[async_trait]
pub(crate) trait UsageApi: Send + Sync + 'static {
    async fn get_usage(&self, request: GetUsageRequest) -> Result<GetUsageResponse, Status>;
}

#[async_trait]
impl UsageApi for Controller {
    async fn get_usage(&self, request: GetUsageRequest) -> Result<GetUsageResponse, Status> {
        let mut request = Request::new(request);
        request.set_timeout(DEADLINE);
        let mut control = self.clone();
        Ok(StairControlClient::get_usage(&mut control, request)
            .await?
            .into_inner())
    }
}

pub(crate) fn routes(api: Arc<dyn UsageApi>) -> Router {
    classed(Router::new(), USAGE_PATH, get(usage)).with_state(api)
}

#[derive(Default)]
struct Params {
    from: Option<String>,
    to: Option<String>,
    granularity: Option<String>,
    unit: Option<String>,
}

/// Any other key, or a key sent twice, is `None`.
fn parse_query(raw: &str) -> Option<Params> {
    let mut params = Params::default();
    for (key, value) in form_urlencoded::parse(raw.as_bytes()) {
        let slot = match &*key {
            "from" => &mut params.from,
            "to" => &mut params.to,
            "granularity" => &mut params.granularity,
            "unit" => &mut params.unit,
            _ => return None,
        };
        if slot.replace(value.into_owned()).is_some() {
            return None;
        }
    }
    Some(params)
}

async fn usage(
    State(api): State<Arc<dyn UsageApi>>,
    Path(org): Path<String>,
    RawQuery(raw): RawQuery,
) -> Response {
    let Ok(org_id) = path_segment(org) else {
        return failure(
            StatusCode::NOT_FOUND,
            "not_found",
            "The organization was not found.",
        );
    };
    let params = parse_query(raw.as_deref().unwrap_or_default());
    let Some(request) = params.and_then(|params| read_request(org_id, &params, Utc::now())) else {
        return invalid_query();
    };
    match api.get_usage(request).await {
        Ok(reply) => rows(&reply),
        Err(status) => refused(&status),
    }
}

/// `from` and `to` are RFC 3339; they default to the start of the current month and now.
/// `granularity` is `hour`, `day` (default) or `month`; no `unit` means every unit.
fn read_request(org_id: String, params: &Params, now: DateTime<Utc>) -> Option<GetUsageRequest> {
    let time = |text: &str| {
        DateTime::parse_from_rfc3339(text)
            .ok()
            .map(|t| t.timestamp_micros())
    };
    let month_start = now
        .date_naive()
        .with_day(1)?
        .and_time(NaiveTime::MIN)
        .and_utc();
    let from_us = params
        .from
        .as_deref()
        .map_or(Some(month_start.timestamp_micros()), time)?;
    let to_us = params
        .to
        .as_deref()
        .map_or(Some(now.timestamp_micros()), time)?;
    let grain = match params.granularity.as_deref().unwrap_or("day") {
        "hour" => UsageGrain::Hour,
        "day" => UsageGrain::Day,
        "month" => UsageGrain::Month,
        _ => return None,
    };
    let unit = match params.unit.as_deref() {
        None => None,
        Some(name) => Some(UNITS.iter().find(|(known, _)| *known == name)?.1 as i32),
    };
    Some(GetUsageRequest {
        org_id,
        from_us,
        to_us,
        grain: grain.into(),
        unit,
    })
}

fn rows(reply: &GetUsageResponse) -> Response {
    let rows: Vec<_> = reply
        .rows
        .iter()
        .map(|row| {
            let unit = UNITS
                .iter()
                .find(|(_, wire)| *wire == row.unit())
                .map(|(name, _)| *name);
            let start = DateTime::from_timestamp_micros(row.period_start_us)
                .map(|t| t.to_rfc3339_opts(SecondsFormat::Secs, true));
            json!({
                "unit": unit,
                "period_start": start,
                "billed_month": row.billed_month,
                "value": row.value,
                "flagged": row.flagged,
                "closed": row.closed,
            })
        })
        .collect();
    json_response(StatusCode::OK, json!({ "rows": rows }))
}

fn invalid_query() -> Response {
    failure(
        StatusCode::BAD_REQUEST,
        "invalid_query",
        "from and to are RFC 3339 times with from before to; granularity is hour, day or month; unit is a known unit; an hourly read covers at most 31 days.",
    )
}

/// The controller's message never reaches the client.
fn refused(status: &Status) -> Response {
    match status.code() {
        Code::InvalidArgument => invalid_query(),
        Code::Unavailable | Code::DeadlineExceeded => {
            let mut response = failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "The controller is unavailable.",
            );
            response
                .headers_mut()
                .insert("Retry-After", axum::http::HeaderValue::from_static("1"));
            response
        }
        code => {
            tracing::error!(?code, "the controller failed a usage read");
            failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "Internal error.",
            )
        }
    }
}

fn failure(status: StatusCode, code: &str, message: &str) -> Response {
    let body = error_json(
        code,
        message,
        None,
        "Fix the request and send it again.",
        "no",
        None,
    );
    json_response(status, body)
}

fn json_response(status: StatusCode, body: impl ToString) -> Response {
    (
        status,
        [("Content-Type", JSON_CONTENT_TYPE)],
        body.to_string(),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use axum::body::{Body, to_bytes};
    use axum::extract::Request as HttpRequest;
    use axum::middleware::from_fn_with_state;
    use stair_control::pb::control::UsageRow;
    use stair_table::OrgRole;
    use tower::ServiceExt;

    use super::*;
    use crate::auth::class::testkit::{Authority, bearer};
    use crate::auth::fixture::{ADMIN, enforcing, issuer_token};
    use crate::auth::{Authn, authenticate};

    #[derive(Default)]
    struct Canned(Mutex<Vec<GetUsageRequest>>);

    #[async_trait]
    impl UsageApi for Canned {
        async fn get_usage(&self, request: GetUsageRequest) -> Result<GetUsageResponse, Status> {
            self.0.lock().expect("seen").push(request);
            Ok(GetUsageResponse {
                rows: vec![UsageRow {
                    unit: UsageUnit::StorageLakeBytes.into(),
                    period_start_us: 1_764_547_200_000_000,
                    billed_month: "2025-12".to_owned(),
                    value: 744_000_000_000,
                    flagged: false,
                    closed: true,
                }],
            })
        }
    }

    async fn get(token: &str, uri: &str) -> (u16, String, Arc<Canned>) {
        let authority = Authority {
            roles: HashMap::from([("user:ana", OrgRole::Admin), ("user:cy", OrgRole::Member)]),
            ..Authority::default()
        };
        let authn: Arc<Authn> = Arc::new(enforcing("user:root", Arc::new(authority)).await);
        let canned = Arc::new(Canned::default());
        let app = routes(canned.clone()).route_layer(from_fn_with_state(authn, authenticate));
        let request = bearer(token)
            .into_iter()
            .fold(HttpRequest::builder().uri(uri), |builder, (name, value)| {
                builder.header(name, value)
            })
            .body(Body::empty())
            .expect("request");
        let response = app.oneshot(request).await.expect("response");
        let status = response.status().as_u16();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (
            status,
            String::from_utf8(body.to_vec()).expect("utf8"),
            canned,
        )
    }

    const URI: &str = "/v1/orgs/acme/usage?from=2025-12-01T00:00:00Z&to=2026-01-01T00:00:00Z&granularity=month&unit=storage_lake_bytes";

    #[tokio::test]
    async fn usage_route_admits_an_org_admin_and_the_admin_token_and_refuses_a_writer() {
        let (status, body, canned) = get(&issuer_token("ana"), URI).await;
        assert_eq!(status, 200, "{body}");
        let reply: serde_json::Value = serde_json::from_str(&body).expect("json");
        assert_eq!(
            reply["rows"][0],
            json!({
                "unit": "storage_lake_bytes",
                "period_start": "2025-12-01T00:00:00Z",
                "billed_month": "2025-12",
                "value": 744_000_000_000_i64,
                "flagged": false,
                "closed": true,
            })
        );
        {
            let sent = canned.0.lock().expect("seen");
            assert_eq!(sent[0].org_id, "acme");
            assert_eq!(sent[0].grain, i32::from(UsageGrain::Month));
            assert_eq!(sent[0].unit, Some(UsageUnit::StorageLakeBytes as i32));
            assert_eq!(sent[0].to_us - sent[0].from_us, 31 * 86_400 * 1_000_000);
        }

        assert_eq!(get(ADMIN, URI).await.0, 200);
        let (status, _, canned) = get(&issuer_token("cy"), URI).await;
        assert_eq!(status, 403);
        assert!(canned.0.lock().expect("seen").is_empty());
    }

    #[tokio::test]
    async fn usage_route_refuses_a_bad_query_before_the_controller() {
        for query in ["granularity=week", "unit=gold", "from=yesterday", "extra=1"] {
            let uri = format!("/v1/orgs/acme/usage?{query}");
            let (status, _, canned) = get(ADMIN, &uri).await;
            assert_eq!(status, 400, "{query}");
            assert!(canned.0.lock().expect("seen").is_empty(), "{query}");
        }
    }
}
