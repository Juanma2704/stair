// SPDX-License-Identifier: Apache-2.0
pub mod body;
pub mod discover;
pub mod error;
pub mod files;
pub mod function;
pub mod handler;
pub mod headers;
pub mod query;
pub mod reply;
pub(crate) mod run_log;
pub mod runs;
pub mod stage;
pub mod statements;

use std::sync::Arc;

use axum::Router;
use axum::http::request::Parts;
use axum::routing::{any, get};
use stair_table::{AuthMode, Method, OrgId, Page, Principal, QueryFault, TableError, TableService};

use crate::auth::classed;
use crate::config::Limits;
use query::{QueryLimits, parse_query};
use stage::Stage;

#[derive(Clone)]
pub struct AppState {
    pub service: Arc<TableService>,
    pub limits: Arc<Limits>,
    pub stage: Stage,
    pub auth_mode: AuthMode,
}

const MAX_NAME_BYTES: usize = 256;

/// The request target (path and query) is over `max_url_bytes`.
fn url_within_limit(app: &AppState, parts: &Parts) -> Result<(), TableError> {
    let target = parts
        .uri
        .path_and_query()
        .map_or(0, |path| path.as_str().len());
    if target > app.limits.max_url_bytes {
        return Err(TableError::InvalidQuery {
            fault: QueryFault::LimitExceeded {
                limit: "max_url_bytes".to_owned(),
                n: app.limits.max_url_bytes as u64,
            },
        });
    }
    Ok(())
}

/// A name no catalog entry can have is `NotFound`, with no hint about the charset.
pub(crate) fn path_segment(segment: String) -> Result<String, TableError> {
    let bad_char = |c: char| c.is_control() || matches!(c, '/' | '\\');
    if segment.is_empty() || segment.len() > MAX_NAME_BYTES || segment.chars().any(bad_char) {
        return Err(TableError::NotFound);
    }
    Ok(segment)
}

/// A list route's `limit` and `offset`; any other query key is `InvalidQuery`.
pub fn list_page(raw: &str) -> Result<Page, TableError> {
    if !raw.is_empty() {
        for (key, _) in form_urlencoded::parse(raw.as_bytes()) {
            if key != "limit" && key != "offset" {
                return Err(TableError::InvalidQuery {
                    fault: QueryFault::UnknownOperator,
                });
            }
        }
    }
    let query = parse_query(raw, Method::Get, &QueryLimits { max_depth: 3 })
        .map_err(|refusal| refusal.error)?;
    Ok(Page {
        offset: query.page.offset,
        limit: query.page.limit,
    })
}

/// The caller `authenticate` put in the extensions. With none, `off` is `org:<org id>` (D10)
/// and `enforce` refuses: a router built without the layer never serves a caller (AZ-2).
pub(crate) fn caller(app: &AppState, parts: &Parts, org: &OrgId) -> Result<Principal, TableError> {
    match (parts.extensions.get::<Principal>(), app.auth_mode) {
        (Some(caller), _) => Ok(caller.clone()),
        (None, AuthMode::Off) => Ok(Principal::org(org)),
        (None, AuthMode::Enforce) => {
            tracing::error!("a data route ran without the route layer");
            Err(TableError::Unauthenticated)
        }
    }
}

/// Layer order (§ 1.1): the request span and the URL limit sit in the handler
/// and the fallback, which run first; the credential layer (`auth::authenticate`) wraps these
/// routes in `serve`; the body limit is read inside the handler.
pub fn router(state: AppState) -> Router {
    let router = Router::new();
    let router = classed(router, "/healthz", get(handler::healthz));
    let router = classed(
        router,
        "/v1/orgs/{org}/tables/{table}/describe",
        any(discover::describe),
    );
    let router = classed(router, "/v1/orgs/{org}/tables/{table}", any(handler::table));
    let router = classed(router, "/v1/orgs/{org}/tables", any(discover::tables));
    let router = classed(
        router,
        "/v1/orgs/{org}/statements",
        any(statements::statements),
    );
    let router = classed(router, "/v1/orgs/{org}/functions", any(discover::functions));
    classed(
        router,
        "/v1/orgs/{org}/functions/{name}",
        any(function::function),
    )
    .fallback(handler::fallback)
    .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn f12_encoded_slash_name_is_not_found() {
        for name in ["../../etc", "a/b", "a\\b", ""] {
            assert_eq!(path_segment(name.to_owned()), Err(TableError::NotFound));
        }
        assert_eq!(path_segment("tasks".to_owned()), Ok("tasks".to_owned()));
    }
}
