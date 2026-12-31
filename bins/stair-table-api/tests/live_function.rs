// SPDX-License-Identifier: Apache-2.0
//! The function route (P12.32) and run routes (P12.46) over HTTP against a real Postgres 16.
//!
//! Ignored, and a no-op without `SERVING_POSTGRES_URL`. Run one thread at a time:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-table-api --test live_function -- --ignored --test-threads=1
//! ```

use std::sync::Arc;

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::http::Request;
use axum::middleware::from_fn_with_state;
use stair_bridge::provision::{
    DefaultDdl, FunctionDdlSpec, OrgRoles, ParamDdl, ReturnsDdl, Volatility, org_db_secret,
    render_function_ddl, render_meta,
};
use stair_bridge::{ColumnName, LogicalType, ObjectName, PgConfig, PgSession, SecretSource};
use stair_log::MemLog;
use stair_table::{
    AuthMode, Bounds, LogFormat, OrgAuthority, OrgDatabases, OrgId, OrgRole, Page, ResolvedTable,
    TableDirectory, TableError, TableName, TableService, TableSummary,
};
use stair_table_api::auth::class::testkit::Authority;
use stair_table_api::auth::{authenticate, fixture};
use stair_table_api::logs::SharedLog;
use stair_table_api::rest::runs::{RunsState, routes};
use stair_table_api::rest::{AppState, stage::Stage};
use stair_table_api::{Limits, router};
use tower::ServiceExt;

struct NoTables;

#[async_trait]
impl TableDirectory for NoTables {
    async fn resolve(&self, _: &OrgId, _: &TableName) -> Result<ResolvedTable, TableError> {
        Err(TableError::NotFound)
    }

    async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
        Ok(Vec::new())
    }
}

fn spec(
    name: &str,
    params: Vec<ParamDdl>,
    returns: ReturnsDdl,
    volatility: Volatility,
    body: &str,
    role: &str,
) -> FunctionDdlSpec {
    FunctionDdlSpec {
        name: ObjectName::new(name),
        params,
        returns,
        volatility,
        body: body.to_owned(),
        table_api_role: role.to_owned(),
    }
}

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).expect("json body")
}

fn bigint(name: &str) -> ParamDdl {
    ParamDdl {
        name: ColumnName::new(name),
        ty: LogicalType::BigInt,
        default: DefaultDdl::Absent,
    }
}

async fn send(app: &axum::Router, method: &str, uri: &str, body: &str) -> (u16, String) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_owned()))
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8(bytes.to_vec()).expect("utf8"))
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn a_client_calls_declared_functions_over_http() {
    let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
        return;
    };
    let org = "acme";
    let database = format!("fnroute_{}", std::process::id());
    let role = format!("{database}_api");
    let mut server = PgConfig::from_url(&url)
        .expect("url")
        .connect()
        .await
        .expect("server");
    server
        .execute(&format!("CREATE DATABASE {database}"))
        .await
        .expect("database");
    server
        .execute(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'pw' NOSUPERUSER NOBYPASSRLS"
        ))
        .await
        .expect("role");
    let mut config = PgConfig::from_url(&url).expect("url");
    config.database.clone_from(&database);
    let (host, port) = (config.host.clone(), config.port);
    let mut admin = config.connect().await.expect("admin");
    admin.ensure_table_api_request().await.expect("requests");
    for sql in [
        "CREATE TABLE public.t_a (id bigint PRIMARY KEY, status text)",
        "INSERT INTO public.t_a VALUES (1, 'open'), (2, 'closed'), (3, 'open')",
        "CREATE SCHEMA stair_fn",
    ] {
        admin.execute(sql).await.expect(sql);
    }
    for sql in [
        format!("GRANT CONNECT ON DATABASE {database} TO {role}"),
        format!("GRANT USAGE ON SCHEMA public, stair_meta, stair_fn TO {role}"),
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON public.t_a TO {role}"),
        format!("GRANT SELECT, INSERT, UPDATE ON stair_meta.table_api_request TO {role}"),
    ] {
        admin.execute(&sql).await.expect(&sql);
    }
    let functions = [
        spec(
            "by_status",
            vec![ParamDdl {
                name: ColumnName::new("wanted"),
                ty: LogicalType::Text,
                default: DefaultDdl::Absent,
            }],
            ReturnsDdl::Table(vec![
                (ColumnName::new("id"), LogicalType::BigInt),
                (ColumnName::new("status"), LogicalType::Text),
            ]),
            Volatility::Stable,
            "SELECT t.id, t.status FROM public.t_a t WHERE t.status = wanted",
            &role,
        ),
        spec(
            "total",
            vec![],
            ReturnsDdl::Scalar(LogicalType::BigInt),
            Volatility::Stable,
            "SELECT count(*) FROM public.t_a",
            &role,
        ),
        spec(
            "remove",
            vec![bigint("gone")],
            ReturnsDdl::Void,
            Volatility::Volatile,
            "DELETE FROM public.t_a WHERE id = gone",
            &role,
        ),
    ];
    for function in &functions {
        for statement in render_function_ddl(function) {
            admin
                .execute(statement.sql())
                .await
                .unwrap_or_else(|err| panic!("{}: {err:?}", statement.sql()));
        }
    }
    // The secret name the route derives for this org holds the role's URL.
    let secret = org_db_secret(org);
    let role_url = format!("postgres://{role}:pw@{host}:{port}/{database}");
    // SAFETY: ignored live tests run `--test-threads=1`.
    unsafe { std::env::set_var(secret.as_str(), role_url) };
    let service = TableService::new(
        Arc::new(NoTables),
        Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
        Arc::new(OrgDatabases::new(
            SecretSource::from_env(),
            AuthMode::Enforce,
        )),
        None,
        Bounds::default(),
        std::time::Duration::from_secs(1),
    );
    let app = router(AppState {
        service: Arc::new(service),
        limits: Arc::new(Limits::default()),
        stage: Stage::V1,
        auth_mode: AuthMode::Enforce,
    });
    let base = format!("/v1/orgs/{org}/functions");

    let (status, body) = send(
        &app,
        "GET",
        &format!("{base}/by_status?wanted=open&order=id.desc"),
        "",
    )
    .await;
    assert_eq!(
        (status, json(&body)),
        (
            200,
            json(r#"[{"id":3,"status":"open"},{"id":1,"status":"open"}]"#)
        )
    );
    let (status, body) = send(
        &app,
        "GET",
        &format!("{base}/by_status?wanted=open&id=eq.1"),
        "",
    )
    .await;
    assert_eq!(
        (status, json(&body)),
        (200, json(r#"[{"id":1,"status":"open"}]"#))
    );
    let (status, body) = send(
        &app,
        "POST",
        &format!("{base}/by_status"),
        r#"{"wanted":"closed"}"#,
    )
    .await;
    assert_eq!(
        (status, json(&body)),
        (200, json(r#"[{"id":2,"status":"closed"}]"#))
    );
    let (status, body) = send(&app, "GET", &format!("{base}/total"), "").await;
    assert_eq!((status, body.as_str()), (200, "3"));

    let (status, body) = send(&app, "GET", &format!("{base}/by_status"), "").await;
    assert_eq!(status, 404, "{body}");
    assert!(body.contains("PGRST202"), "{body}");
    let (status, _) = send(&app, "GET", &format!("{base}/nope"), "").await;
    assert_eq!(status, 404);
    let (status, body) = send(&app, "GET", &format!("{base}/remove?gone=1"), "").await;
    assert_eq!(status, 405, "a GET on a function that writes: {body}");
    assert!(body.contains("25006"), "{body}");
    assert_eq!(
        admin
            .query_i64("SELECT count(*) FROM public.t_a")
            .await
            .unwrap(),
        3
    );

    let (status, body) = send(&app, "POST", &format!("{base}/remove"), r#"{"gone":1}"#).await;
    assert_eq!((status, body.as_str()), (204, ""));
    assert_eq!(
        admin
            .query_i64("SELECT count(*) FROM public.t_a")
            .await
            .unwrap(),
        2
    );
    let (status, body) = send(&app, "POST", &format!("{base}/remove"), r#"{"gone":"x"}"#).await;
    assert_eq!(status, 400, "{body}");
    assert!(body.contains("invalid_record"), "{body}");

    admin.close().await;
    server
        .execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
        .await
        .expect("drop database");
    server
        .execute(&format!("DROP ROLE {role}"))
        .await
        .expect("drop role");
    server.close().await;
}

// --- run routes (P12.46 SA10) ------------------------------------------------

/// The argument a refused caller must never see.
const SECRET_ARG: &str = "order-7-secret";
const FUNCTION_RUN: &str = "00000000-0000-4000-8000-000000000001";
const PIPELINE_RUN: &str = "00000000-0000-4000-8000-000000000002";

/// The meta database of `org` and its Table API secret; returns the owner session.
async fn org_with_meta(url: &str, org: &str, database: &str) -> PgSession {
    let (writer, api) = (format!("{database}_w"), format!("{database}_api"));
    let mut server = PgConfig::from_url(url)
        .expect("url")
        .connect()
        .await
        .expect("server");
    for sql in [
        format!("CREATE DATABASE {database}"),
        format!("CREATE ROLE {writer}"),
        format!("CREATE ROLE {api} LOGIN PASSWORD 'pw' NOSUPERUSER NOBYPASSRLS"),
    ] {
        server.execute(&sql).await.expect(&sql);
    }
    let mut config = PgConfig::from_url(url).expect("url");
    database.clone_into(&mut config.database);
    let (host, port) = (config.host.clone(), config.port);
    let roles = OrgRoles {
        owner: config.user.clone(),
        writer,
        table_api: api.clone(),
    };
    let mut admin = config.connect().await.expect("admin");
    for statement in render_meta(&roles).expect("meta") {
        admin
            .execute(statement.sql())
            .await
            .unwrap_or_else(|err| panic!("{}: {err:?}", statement.sql()));
    }
    let grant = format!("GRANT CONNECT ON DATABASE {database} TO {api}");
    admin.execute(&grant).await.expect(&grant);
    let role_url = format!("postgres://{api}:pw@{host}:{port}/{database}");
    // SAFETY: ignored live tests run `--test-threads=1`.
    unsafe { std::env::set_var(org_db_secret(org).as_str(), role_url) };
    admin
}

/// `user:cy` and `service:integrations` hold `writer`; `user:ana` is only a member.
async fn runs_app(max_rows: u64) -> axum::Router {
    let authority = Arc::new(Authority {
        roles: [
            ("user:ana", OrgRole::Member),
            ("user:cy", OrgRole::Member),
            ("service:integrations", OrgRole::Member),
        ]
        .into(),
        writers: vec!["user:cy", "service:integrations"],
        ..Authority::default()
    });
    let authn = fixture::enforcing_with(
        fixture::roster().ready_client().await,
        "",
        authority as Arc<dyn OrgAuthority>,
    )
    .await;
    let orgs = Arc::new(OrgDatabases::new(
        SecretSource::from_env(),
        AuthMode::Enforce,
    ));
    let service = TableService::new(
        Arc::new(NoTables),
        Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
        Arc::clone(&orgs),
        None,
        Bounds::default(),
        std::time::Duration::from_secs(1),
    );
    let mut limits = Limits::default();
    limits.bounds = Bounds {
        max_rows,
        ..limits.bounds
    };
    let app = AppState {
        service: Arc::new(service),
        limits: Arc::new(limits),
        stage: Stage::V1,
        auth_mode: AuthMode::Enforce,
    };
    routes(RunsState { app, orgs }).route_layer(from_fn_with_state(Arc::new(authn), authenticate))
}

/// Status, `Link` header and body.
async fn send_as(
    app: &axum::Router,
    token: &str,
    method: &str,
    uri: &str,
) -> (u16, Option<String>, String) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"))
        .body(Body::empty())
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status().as_u16();
    let link = response
        .headers()
        .get("link")
        .map(|value| value.to_str().expect("link").to_owned());
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        link,
        String::from_utf8(bytes.to_vec()).expect("utf8"),
    )
}

fn ids(body: &str) -> Vec<String> {
    json(body)
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| row["id"].as_str().expect("id").to_owned())
        .collect()
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn runs_route_answers_writers_only_and_stays_inside_its_org() {
    let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
        return;
    };
    let acme = format!("runsroute_{}_a", std::process::id());
    let beta = format!("runsroute_{}_b", std::process::id());
    let mut admin = org_with_meta(&url, "acme", &acme).await;
    org_with_meta(&url, "beta", &beta).await.close().await;
    for sql in [
        format!(
            "INSERT INTO stair_meta.run \
             (run_id, kind, name, args, cause, caused_by, status, due_at, next_attempt_at) \
             VALUES ('{FUNCTION_RUN}', 'function', 'expire_order', \
             '{{\"order\":\"{SECRET_ARG}\"}}', 'schedule', 'nightly', 'pending', \
             '2026-12-24T03:00:00Z', '2026-12-24T03:00:00Z')"
        ),
        format!(
            "INSERT INTO stair_meta.run \
             (run_id, kind, name, cause, status, due_at, next_attempt_at, views, finished_at) \
             VALUES ('{PIPELINE_RUN}', 'pipeline', 'stats', 'deploy', 'success', \
             '2026-12-24T02:00:00Z', '2026-12-24T02:00:00Z', \
             '[{{\"view\":\"per_day\",\"status\":\"success\",\"tries\":1,\"rows\":3,\
             \"error\":null}}]', '2026-12-24T02:00:02Z')"
        ),
        "INSERT INTO stair_meta.schedule_slot (kind, name, declaration, last_slot) \
         VALUES ('schedule', 'nightly', '{\"kind\":\"schedule\",\"name\":\"nightly\",\
         \"every\":\"24h\",\"call\":{\"function\":\"expire_order\",\"args\":{}}}', \
         '2026-12-24T03:00:00Z')"
            .to_owned(),
    ] {
        admin.execute(&sql).await.expect(&sql);
    }
    let app = runs_app(10_000).await;
    let reader = fixture::issuer_token("ana");
    let writer = fixture::issuer_token("cy");
    let runtime_key = fixture::service_token("integrations", "acme");
    let run = format!("/v1/orgs/acme/runs/{FUNCTION_RUN}");
    let cancel = format!("{run}/cancel");

    // A member without `writer` and the admin token see and change nothing.
    for token in [reader.as_str(), fixture::ADMIN] {
        for (method, uri) in [
            ("GET", "/v1/orgs/acme/schedules"),
            ("GET", "/v1/orgs/acme/runs"),
            ("GET", run.as_str()),
            ("POST", cancel.as_str()),
        ] {
            let (status, _, body) = send_as(&app, token, method, uri).await;
            assert_eq!(status, 403, "{method} {uri}: {body}");
            assert!(!body.contains(SECRET_ARG), "{body}");
        }
    }

    // A writer and the runtime key read; only one run shows arguments.
    for token in [writer.as_str(), runtime_key.as_str()] {
        let (status, _, body) = send_as(&app, token, "GET", "/v1/orgs/acme/runs").await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(ids(&body), [FUNCTION_RUN, PIPELINE_RUN]);
        assert!(!body.contains(SECRET_ARG), "{body}");
        let (status, _, body) = send_as(&app, token, "GET", &run).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(json(&body)["args"]["order"], SECRET_ARG);
    }
    let one = format!("/v1/orgs/acme/runs/{PIPELINE_RUN}");
    let (status, _, body) = send_as(&app, &writer, "GET", &one).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(json(&body)["views"][0]["view"], "per_day");

    // Another org's run id is not found there.
    let foreign = format!("/v1/orgs/beta/runs/{FUNCTION_RUN}");
    for (method, uri) in [
        ("GET", foreign.clone()),
        ("POST", format!("{foreign}/cancel")),
    ] {
        let (status, _, body) = send_as(&app, &writer, method, &uri).await;
        assert_eq!(status, 404, "{method} {uri}: {body}");
        assert!(!body.contains(SECRET_ARG), "{body}");
    }

    let (status, _, body) = send_as(&app, &writer, "GET", "/v1/orgs/acme/schedules").await;
    assert_eq!(status, 200, "{body}");
    let schedules = json(&body);
    assert_eq!(schedules[0]["name"], "nightly");
    assert_eq!(schedules[0]["next_time"], "2026-12-25T03:00:00.000000Z");
    assert_eq!(schedules[0]["last_run"]["id"], FUNCTION_RUN);

    let hostile = "x%27%20OR%201%3D1--";
    let filters: [(String, &[&str]); 13] = [
        ("kind=pipeline".to_owned(), &[PIPELINE_RUN]),
        ("status=pending".to_owned(), &[FUNCTION_RUN]),
        ("function=expire_order".to_owned(), &[FUNCTION_RUN]),
        ("pipeline=stats".to_owned(), &[PIPELINE_RUN]),
        ("view=per_day".to_owned(), &[PIPELINE_RUN]),
        ("schedule=nightly".to_owned(), &[FUNCTION_RUN]),
        ("since=2026-12-24T02:30:00Z".to_owned(), &[FUNCTION_RUN]),
        ("until=2026-12-24T02:30:00Z".to_owned(), &[PIPELINE_RUN]),
        ("offset=1".to_owned(), &[PIPELINE_RUN]),
        (format!("function={hostile}"), &[]),
        (format!("pipeline={hostile}"), &[]),
        (format!("view={hostile}"), &[]),
        (format!("schedule={hostile}"), &[]),
    ];
    for (query, expected) in filters {
        let uri = format!("/v1/orgs/acme/runs?{query}");
        let (status, _, body) = send_as(&app, &writer, "GET", &uri).await;
        assert_eq!(status, 200, "{query}: {body}");
        assert_eq!(ids(&body), expected, "{query}");
    }

    let none = "/v1/orgs/acme/runs?limit=0";
    let (status, link, body) = send_as(&app, &writer, "GET", none).await;
    assert_eq!((status, link), (200, None), "{body}");
    assert!(ids(&body).is_empty(), "{body}");

    let small = runs_app(1).await;
    let (status, link, body) =
        send_as(&small, &writer, "GET", "/v1/orgs/acme/runs?limit=1000").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(ids(&body), [FUNCTION_RUN]);
    assert!(link.is_some_and(|link| link.contains("offset=1")));

    let (status, _, body) = send_as(&app, &writer, "POST", &cancel).await;
    assert_eq!(status, 204, "{body}");
    let (status, _, body) = send_as(&app, &writer, "POST", &cancel).await;
    assert_eq!(status, 409, "{body}");
    assert!(body.contains("canceled"), "{body}");
    let missing = "/v1/orgs/acme/runs/00000000-0000-4000-8000-000000000009/cancel";
    let (status, _, body) = send_as(&app, &writer, "POST", missing).await;
    assert_eq!(status, 404, "{body}");

    let mut server = PgConfig::from_url(&url)
        .expect("url")
        .connect()
        .await
        .expect("server");
    for database in [acme, beta] {
        for sql in [
            format!("DROP DATABASE {database} WITH (FORCE)"),
            format!("DROP ROLE {database}_w"),
            format!("DROP ROLE {database}_api"),
        ] {
            server.execute(&sql).await.expect(&sql);
        }
    }
}
