// SPDX-License-Identifier: Apache-2.0
//! Which routes are counted, and as what (P20.1 D7, PD8). A route not listed is not counted.

use axum::http::Method;
use stair_usage::RequestClass;

pub(super) fn classify(method: &Method, matched_path: &str) -> Option<RequestClass> {
    let is_read = method == Method::GET || method == Method::HEAD;
    let is_get = method == Method::GET;
    let is_post = method == Method::POST;
    let is_delete = method == Method::DELETE;
    let is_change = is_post || is_delete || method == Method::PATCH;
    match matched_path {
        "/v1/orgs/{org}/tables/{table}" if is_read => Some(RequestClass::Read),
        "/v1/orgs/{org}/tables/{table}" if is_change => Some(RequestClass::Write),
        "/v1/orgs/{org}/statements" if is_post => Some(RequestClass::Statement),
        "/v1/orgs/{org}/functions/{name}" if is_get || is_post => Some(RequestClass::Function),
        "/v1/orgs/{org}/files" if is_get || is_delete => Some(RequestClass::File),
        "/v1/orgs/{org}/files/uploads" | "/v1/orgs/{org}/files/uploads/{upload_id}/register"
            if is_post =>
        {
            Some(RequestClass::File)
        }
        "/v1/orgs/{org}/files/download" if is_get => Some(RequestClass::File),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::class::ROUTE_CLASSES;

    /// Listings, self-description and control plane (D7). A new route must be added here or to
    /// `classify`.
    const UNCOUNTED: [&str; 43] = [
        "/healthz",
        "/v1/instance",
        "/v1/login-config",
        "/v1/access-tokens",
        "/v1/access-tokens/{id}",
        "/v1/orgs/{org}/tables/{table}/describe",
        "/v1/orgs/{org}/tables",
        "/v1/orgs/{org}/functions",
        "/v1/orgs/{org}/whoami",
        "/v1/whoami",
        "/v1/orgs/{org}/logs",
        "/v1/orgs",
        "/v1/orgs/{org}",
        "/v1/orgs/{org}/destroy",
        "/v1/org-document/schema",
        "/v1/orgs/{org}/config",
        "/v1/orgs/{org}/service-tokens",
        "/v1/orgs/{org}/service-tokens/{id}",
        "/v1/orgs/{org}/api-keys/{name}/secrets",
        "/v1/service-tokens",
        "/v1/service-tokens/{id}",
        "/v1/orgs/{org}/deploy-keys",
        "/v1/orgs/{org}/deploy-keys/{id}",
        "/v1/orgs/{org}/plan",
        "/v1/orgs/{org}/state",
        "/v1/orgs/{org}/app",
        "/v1/orgs/{org}/tables/{label}/{action}",
        "/v1/orgs/{org}/materialized-views/{name}/purge",
        "/v1/orgs/{org}/synced-tables/{name}/give-back",
        "/v1/orgs/{org}/database-login",
        "/v1/orgs/{org}/database-login/password",
        "/v1/orgs/{org}/schedules",
        "/v1/orgs/{org}/runs",
        "/v1/orgs/{org}/runs/{id}",
        "/v1/orgs/{org}/runs/{id}/cancel",
        "/v1/orgs/{org}/usage",
        "/v1/orgs/{org}/datasets/{dataset}/tables",
        "/v1/orgs/{org}/datasets/{dataset}/source-destinations",
        "/v1/orgs/{org}/datasets/{dataset}/source-destinations/import",
        "/v1/orgs/{org}/source-destinations",
        "/v1/orgs/{org}/source-destinations/{id}",
        "/v1/orgs/{org}/sources",
        "/v1/orgs/{org}/sources/{*rest}",
    ];

    const METHODS: [Method; 6] = [
        Method::GET,
        Method::HEAD,
        Method::POST,
        Method::PUT,
        Method::PATCH,
        Method::DELETE,
    ];

    #[test]
    fn usage_classify_names_every_registered_route() {
        for (path, _) in ROUTE_CLASSES {
            let counted = METHODS
                .iter()
                .any(|method| classify(method, path).is_some());
            assert_ne!(
                counted,
                UNCOUNTED.contains(path),
                "{path} must be classed or listed as uncounted, not both"
            );
        }
        for path in UNCOUNTED {
            assert!(
                ROUTE_CLASSES.iter().any(|(row, _)| *row == path),
                "{path} is not a registered route"
            );
        }
    }

    #[test]
    fn usage_classify_follows_the_d7_table() {
        use RequestClass::{File, Function, Read, Statement, Write};
        let org = |rest: &str| format!("/v1/orgs/{{org}}/{rest}");
        let cases: [(Method, &str, Option<RequestClass>); 17] = [
            (Method::GET, "tables/{table}", Some(Read)),
            (Method::HEAD, "tables/{table}", Some(Read)),
            (Method::POST, "tables/{table}", Some(Write)),
            (Method::PATCH, "tables/{table}", Some(Write)),
            (Method::DELETE, "tables/{table}", Some(Write)),
            (Method::GET, "tables", None),
            (Method::GET, "tables/{table}/describe", None),
            (Method::POST, "statements", Some(Statement)),
            (Method::GET, "functions/{name}", Some(Function)),
            (Method::POST, "functions/{name}", Some(Function)),
            (Method::GET, "functions", None),
            (Method::GET, "files", Some(File)),
            (Method::DELETE, "files", Some(File)),
            (Method::POST, "files/uploads", Some(File)),
            (
                Method::POST,
                "files/uploads/{upload_id}/register",
                Some(File),
            ),
            (Method::GET, "files/download", Some(File)),
            (Method::GET, "whoami", None),
        ];
        for (method, rest, class) in cases {
            assert_eq!(classify(&method, &org(rest)), class, "{method} {rest}");
        }
    }
}
