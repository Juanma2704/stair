// SPDX-License-Identifier: Apache-2.0
//! Live function-call tests (P12.32): the executor against a real Postgres 16.
//!
//! Every test is `#[ignore]` and returns early when `SERVING_POSTGRES_URL` is unset. Each
//! test makes its own database, so they never share `stair_fn`. Run:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-table --test live_function -j 2 -- --ignored --test-threads=1
//! ```

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::json;
use stair_bridge::provision::{
    DefaultDdl, FunctionDdlSpec, OrgRoles, ParamDdl, PgRelation, ReturnsDdl, Volatility,
    org_db_secret, render_function_ddl, render_function_schema, render_meta,
};
use stair_bridge::schedule::{
    AttemptEnd, Cancel, RunError, RunErrorCode, cancel_run, claim_functions, end_attempt,
};
use stair_bridge::table_sql::Statement;
use stair_bridge::{ColumnName, LogicalType, ObjectName, PgConfig, PgSchema, PgSession};
use stair_log::LogAppend;
use stair_table::{
    ArgInput, AuthMode, Bounds, CallEnd, ChangeLogs, FunctionReply, FunctionRequest,
    IdempotencyKey, LogFormat, OrgDatabases, OrgId, Page, Principal, Query, QueryFault,
    ResolvedTable, ScheduledCall, SecretRef, TableDirectory, TableError, TableName, TableService,
    TableSummary, TokenRole, panic_hook, run_scheduled,
};
use tokio::task::JoinSet;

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

struct NoLogs;

#[async_trait]
impl ChangeLogs for NoLogs {
    async fn log_for(&self, _: &ResolvedTable) -> Result<Arc<dyn LogAppend>, TableError> {
        Err(TableError::Retired)
    }

    fn format(&self) -> LogFormat {
        LogFormat::MEM_1
    }
}

fn col(name: &str) -> ColumnName {
    ColumnName::new(name)
}

fn param(name: &str, ty: LogicalType, default: DefaultDdl) -> ParamDdl {
    ParamDdl {
        name: col(name),
        ty,
        default,
    }
}

struct Fixture {
    admin: PgSession,
    database: String,
    role: String,
    secret: String,
    url: String,
}

fn url() -> Option<String> {
    std::env::var("SERVING_POSTGRES_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
}

impl Fixture {
    async fn new(label: &str) -> Option<Self> {
        static N: AtomicU64 = AtomicU64::new(0);
        let url = url()?;
        let n = N.fetch_add(1, Ordering::SeqCst);
        let database = format!("fn_{label}_{}_{n}", std::process::id());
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
        let _ = server.execute(&format!("DROP ROLE IF EXISTS {role}")).await;
        server
            .execute(&format!(
                "CREATE ROLE {role} LOGIN PASSWORD 'pw' NOSUPERUSER NOBYPASSRLS"
            ))
            .await
            .expect("role");
        server.close().await;
        let mut config = PgConfig::from_url(&url).expect("url");
        config.database.clone_from(&database);
        let (host, port) = (config.host.clone(), config.port);
        let mut admin = config.connect().await.expect("admin");
        admin
            .ensure_table_api_request()
            .await
            .expect("request table");
        for sql in [
            "CREATE TABLE public.t_a (id bigint PRIMARY KEY, status text)".to_owned(),
            "INSERT INTO public.t_a VALUES (1, 'open'), (2, 'closed'), (3, 'open')".to_owned(),
            "CREATE SCHEMA stair_fn".to_owned(),
            format!("GRANT CONNECT ON DATABASE {database} TO {role}"),
            format!("GRANT USAGE ON SCHEMA public, stair_meta, stair_fn TO {role}"),
            format!("GRANT SELECT, INSERT, UPDATE, DELETE ON public.t_a TO {role}"),
            format!("GRANT SELECT, INSERT, UPDATE ON stair_meta.table_api_request TO {role}"),
        ] {
            admin.execute(&sql).await.expect(&sql);
        }
        let secret = format!("STAIR_FN_TEST_{database}");
        let role_url = format!("postgres://{role}:pw@{host}:{port}/{database}");
        // SAFETY: ignored live tests run `--test-threads=1`; the name is unique per fixture.
        unsafe { std::env::set_var(&secret, role_url) };
        Some(Self {
            admin,
            database,
            role,
            secret,
            url,
        })
    }

    async fn create(&mut self, spec: FunctionDdlSpec) {
        for statement in render_function_ddl(&spec) {
            self.admin
                .execute(statement.sql())
                .await
                .unwrap_or_else(|err| panic!("{}: {err:?}", statement.sql()));
        }
    }

    fn function(
        &self,
        name: &str,
        params: Vec<ParamDdl>,
        returns: ReturnsDdl,
        volatility: Volatility,
        body: &str,
    ) -> FunctionDdlSpec {
        FunctionDdlSpec {
            name: ObjectName::new(name),
            params,
            returns,
            volatility,
            body: body.to_owned(),
            table_api_role: self.role.clone(),
        }
    }

    fn service(&self, bounds: Bounds) -> TableService {
        let orgs = OrgDatabases::new(stair_bridge::SecretSource::from_env(), AuthMode::Enforce);
        self.service_on(orgs, bounds)
    }

    fn service_on(&self, orgs: OrgDatabases, bounds: Bounds) -> TableService {
        TableService::new(
            Arc::new(NoTables),
            Arc::new(NoLogs),
            Arc::new(orgs),
            None,
            bounds,
            Duration::from_secs(1),
        )
    }

    fn request(&self, name: &str, get: bool, args: &[(&str, ArgInput)]) -> FunctionRequest {
        FunctionRequest {
            org: OrgId::new("acme"),
            org_db_secret_ref: SecretRef::new(&self.secret),
            name: name.to_owned(),
            read_only_method: get,
            args: args
                .iter()
                .map(|(name, input)| ((*name).to_owned(), input.clone()))
                .collect(),
            query: Query::empty(),
            // Under enforce a caller needs a role to see a function at all.
            principal: Principal {
                token_role: Some(TokenRole::Writer),
                ..Principal::org(&OrgId::new("acme"))
            },
            idempotency_key: None,
        }
    }

    async fn count(&mut self, sql: &str) -> i64 {
        self.admin.query_i64(sql).await.expect(sql)
    }

    async fn finish(self) {
        let Self {
            admin,
            database,
            role,
            url,
            ..
        } = self;
        admin.close().await;
        let mut server = PgConfig::from_url(&url)
            .expect("url")
            .connect()
            .await
            .expect("server");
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
}

fn text(value: &str) -> ArgInput {
    ArgInput::Text(value.to_owned())
}

async fn call(
    service: &TableService,
    request: FunctionRequest,
) -> Result<FunctionReply, TableError> {
    service
        .call_function(request)
        .await
        .result
        .map(|outcome| outcome.reply)
        .map_err(|refusal| refusal.error)
}

fn rows_body(reply: FunctionReply) -> serde_json::Value {
    let FunctionReply::Rows { body, .. } = reply else {
        panic!("rows, got {reply:?}");
    };
    serde_json::from_str(&body).expect("json body")
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn a_stable_function_returns_rows_filters_orders_and_uses_defaults() {
    let Some(mut fx) = Fixture::new("rows").await else {
        return;
    };
    let spec = fx.function(
        "open_orders",
        vec![
            param("wanted", LogicalType::Text, DefaultDdl::Absent),
            param(
                "since",
                LogicalType::Timestamptz,
                DefaultDdl::Literal("1970-01-01T00:00:00Z".into()),
            ),
        ],
        ReturnsDdl::Table(vec![
            (col("id"), LogicalType::BigInt),
            (col("status"), LogicalType::Text),
        ]),
        Volatility::Stable,
        "SELECT t.id, t.status FROM public.t_a t WHERE t.status = wanted AND now() >= since",
    );
    fx.create(spec).await;
    let service = fx.service(Bounds::default());

    let reply = call(
        &service,
        fx.request("open_orders", true, &[("wanted", text("open"))]),
    )
    .await
    .expect("call");
    assert_eq!(
        rows_body(reply),
        json!([{"id": 1, "status": "open"}, {"id": 3, "status": "open"}])
    );

    let mut ordered = fx.request("open_orders", true, &[("wanted", text("open"))]);
    ordered.query = stair_table_query("order=id.desc&limit=1");
    let reply = call(&service, ordered).await.expect("ordered");
    let FunctionReply::Rows {
        body, rows, more, ..
    } = reply
    else {
        panic!("rows");
    };
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        json!([{"id": 3, "status": "open"}])
    );
    assert_eq!((rows, more), (1, true));

    for (request, expected) in [
        (
            fx.request("open_orders", true, &[]),
            TableError::FunctionNotFound,
        ),
        (fx.request("nope", true, &[]), TableError::FunctionNotFound),
        (
            fx.request(
                "open_orders",
                true,
                &[("wanted", text("x")), ("extra", text("y"))],
            ),
            TableError::FunctionNotFound,
        ),
    ] {
        assert_eq!(call(&service, request).await.err(), Some(expected));
    }
    let bad = fx.request(
        "open_orders",
        true,
        &[("wanted", text("open")), ("since", text("not a time"))],
    );
    assert!(matches!(
        call(&service, bad).await.err(),
        Some(TableError::InvalidRecord { .. })
    ));
    fx.finish().await;
}

/// The result filters of a test, parsed the way the route would: only the shapes the
/// executor binds.
fn stair_table_query(terms: &str) -> Query {
    let mut query = Query::empty();
    for term in terms.split('&') {
        match term.split_once('=') {
            Some(("order", "id.desc")) => {
                query.order = vec![stair_table::OrderItem {
                    column: "id".into(),
                    descending: true,
                    nulls: None,
                }];
            }
            Some(("limit", n)) => query.page.limit = Some(n.parse().expect("limit")),
            other => panic!("unsupported test term {other:?}"),
        }
    }
    query
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn scalar_and_void_functions_answer_a_value_and_no_content() {
    let Some(mut fx) = Fixture::new("scalar").await else {
        return;
    };
    let count = fx.function(
        "total",
        vec![],
        ReturnsDdl::Scalar(LogicalType::BigInt),
        Volatility::Stable,
        "SELECT count(*) FROM public.t_a",
    );
    let touch = fx.function(
        "touch",
        vec![],
        ReturnsDdl::Void,
        Volatility::Stable,
        "SELECT 1",
    );
    fx.create(count).await;
    fx.create(touch).await;
    let service = fx.service(Bounds::default());

    assert_eq!(
        call(&service, fx.request("total", true, &[]))
            .await
            .unwrap(),
        FunctionReply::Scalar { body: "3".into() }
    );
    assert_eq!(
        call(&service, fx.request("touch", false, &[]))
            .await
            .unwrap(),
        FunctionReply::NoContent
    );
    let mut filtered = fx.request("total", true, &[]);
    filtered.query = stair_table_query("limit=1");
    assert_eq!(
        call(&service, filtered).await.err(),
        Some(TableError::InvalidQuery {
            fault: QueryFault::NotFilterable
        })
    );
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn a_volatile_post_commits_once_per_key_and_a_get_cannot_write() {
    let Some(mut fx) = Fixture::new("volatile").await else {
        return;
    };
    let rel = PgRelation {
        schema: PgSchema::public(),
        table: ObjectName::new("t_a"),
    };
    let add = fx.function(
        "add_order",
        vec![param("new_id", LogicalType::BigInt, DefaultDdl::Absent)],
        ReturnsDdl::Setof(rel),
        Volatility::Volatile,
        "INSERT INTO public.t_a (id, status) VALUES (new_id, 'new'); \
         SELECT * FROM public.t_a WHERE id = new_id",
    );
    fx.create(add).await;
    let service = fx.service(Bounds::default());
    let key = |text: &str| Some(IdempotencyKey::parse(text).expect("key"));
    let post = |fx: &Fixture, id: i64, key: Option<IdempotencyKey>| {
        let mut request = fx.request("add_order", false, &[("new_id", ArgInput::Json(json!(id)))]);
        request.idempotency_key = key;
        request
    };

    let first = call(&service, post(&fx, 10, key("k1")))
        .await
        .expect("first");
    assert_eq!(
        rows_body(first.clone()),
        json!([{"id": 10, "status": "new"}])
    );
    let again = call(&service, post(&fx, 10, key("k1")))
        .await
        .expect("replay");
    assert_eq!(rows_body(again), json!([{"id": 10, "status": "new"}]));
    assert_eq!(
        fx.count("SELECT count(*) FROM public.t_a WHERE id = 10")
            .await,
        1
    );
    assert_eq!(
        call(&service, post(&fx, 11, key("k1"))).await.err(),
        Some(TableError::IdempotencyKeyReused),
        "same key, other arguments"
    );
    assert_eq!(
        fx.count("SELECT count(*) FROM public.t_a WHERE id = 11")
            .await,
        0
    );

    let mut filtered = post(&fx, 12, None);
    filtered.query = stair_table_query("limit=1");
    assert_eq!(
        call(&service, filtered).await.err(),
        Some(TableError::InvalidQuery {
            fault: QueryFault::NotFilterable
        })
    );
    assert_eq!(
        fx.count("SELECT count(*) FROM public.t_a WHERE id = 12")
            .await,
        0
    );

    let mut get = fx.request("add_order", true, &[("new_id", ArgInput::Json(json!(13)))]);
    get.read_only_method = true;
    assert_eq!(
        call(&service, get).await.err(),
        Some(TableError::ReadOnlyViolation)
    );
    assert_eq!(
        fx.count("SELECT count(*) FROM public.t_a WHERE id = 13")
            .await,
        0
    );
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn a_reply_over_max_rows_is_an_error_and_a_volatile_one_rolls_back() {
    let Some(mut fx) = Fixture::new("maxrows").await else {
        return;
    };
    let many = fx.function(
        "many",
        vec![],
        ReturnsDdl::Table(vec![(col("n"), LogicalType::BigInt)]),
        Volatility::Stable,
        "SELECT g::bigint FROM generate_series(1, 5) AS g",
    );
    let grow = fx.function(
        "grow",
        vec![],
        ReturnsDdl::Table(vec![(col("n"), LogicalType::BigInt)]),
        Volatility::Volatile,
        "INSERT INTO public.t_a (id, status) VALUES (99, 'x'); \
         SELECT g::bigint FROM generate_series(1, 5) AS g",
    );
    fx.create(many).await;
    fx.create(grow).await;
    let bounds = Bounds {
        max_rows: 3,
        request_timeout: Duration::from_secs(10),
        ..Bounds::default()
    };
    let service = fx.service(bounds);
    let limit_error = Some(TableError::InvalidQuery {
        fault: QueryFault::LimitExceeded {
            limit: "max_rows".into(),
            n: 3,
        },
    });

    assert_eq!(
        call(&service, fx.request("many", true, &[])).await.err(),
        limit_error
    );
    assert_eq!(
        call(&service, fx.request("grow", false, &[])).await.err(),
        limit_error
    );
    assert_eq!(
        fx.count("SELECT count(*) FROM public.t_a WHERE id = 99")
            .await,
        0
    );
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn function_failed_rolls_back_and_the_same_key_runs_again() {
    let Some(mut fx) = Fixture::new("fail").await else {
        return;
    };
    for statement in render_function_schema(&fx.role) {
        fx.admin
            .execute(statement.sql())
            .await
            .unwrap_or_else(|err| panic!("{}: {err:?}", statement.sql()));
    }
    let rel = PgRelation {
        schema: PgSchema::public(),
        table: ObjectName::new("t_a"),
    };
    let add = fx.function(
        "add_then_fail",
        vec![],
        ReturnsDdl::Setof(rel),
        Volatility::Volatile,
        "INSERT INTO public.t_a (id, status) VALUES (20, 'new'); \
         SELECT stair_util.fail('out of stock'); \
         SELECT * FROM public.t_a WHERE id = 20",
    );
    fx.create(add).await;
    let service = fx.service(Bounds::default());

    // A stored key would answer the second call from its claim instead of failing again.
    for attempt in 1..=2 {
        let mut request = fx.request("add_then_fail", false, &[]);
        request.idempotency_key = Some(IdempotencyKey::parse("k1").expect("key"));
        assert_eq!(
            call(&service, request).await.err(),
            Some(TableError::FunctionFailed {
                message: "out of stock".into()
            }),
            "attempt {attempt}"
        );
        assert_eq!(
            fx.count("SELECT count(*) FROM public.t_a WHERE id = 20")
                .await,
            0,
            "attempt {attempt}"
        );
    }
    assert_eq!(
        fx.count("SELECT count(*) FROM stair_meta.table_api_request")
            .await,
        0
    );
    fx.finish().await;
}

/// V8: what the log records hangs on `admitted`, `replayed` and `sqlstate`.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn live_runlog_only_an_admitted_call_is_marked_and_a_failure_names_its_sqlstate() {
    let Some(mut fx) = Fixture::new("runlog").await else {
        return;
    };
    let touch = fx.function(
        "touch",
        vec![param("wanted", LogicalType::BigInt, DefaultDdl::Absent)],
        ReturnsDdl::Scalar(LogicalType::BigInt),
        Volatility::Volatile,
        "INSERT INTO public.t_a (id, status) VALUES (wanted, 'new') RETURNING id",
    );
    fx.create(touch).await;
    let service = fx.service(Bounds::default());
    // The open gate admits a token role; the fixture's `org:` caller holds none.
    let writer = Principal {
        token_role: Some(TokenRole::Writer),
        ..Principal::service("test", false).expect("name")
    };
    let as_writer = |name: &str, args: &[(&str, ArgInput)]| {
        let mut request = fx.request(name, false, args);
        request.principal = writer.clone();
        request
    };
    let touch = |id: &str| {
        let mut request = as_writer("touch", &[("wanted", text(id))]);
        request.idempotency_key = Some(IdempotencyKey::parse(&format!("k{id}")).expect("key"));
        request
    };

    let unknown = service.call_function(as_writer("absent", &[])).await;
    assert_eq!(
        (unknown.admitted, unknown.result.map_err(|r| r.error).err()),
        (false, Some(TableError::FunctionNotFound))
    );

    let first = service.call_function(touch("40")).await;
    assert!(first.admitted && first.sqlstate.is_none(), "{first:?}");
    assert!(!first.result.expect("first").replayed);
    let again = service.call_function(touch("40")).await;
    assert!(again.admitted && again.result.expect("replay").replayed);

    // Row 1 exists: the body's insert fails with a unique violation.
    let failed = service.call_function(touch("1")).await;
    assert!(failed.admitted, "{failed:?}");
    assert_eq!(failed.sqlstate.as_deref(), Some("23505"));
    assert!(failed.result.is_err());
    fx.finish().await;
}

/// The open gate admits a token role; the fixture's `org:` caller holds none.
fn writer() -> Principal {
    Principal {
        token_role: Some(TokenRole::Writer),
        ..Principal::service("test", false).expect("name")
    }
}

/// `stair_meta` and `stair_util` with a provisioned org's own statements and grants: the
/// Table API role gets what a real org gives it, and the writer is the test's admin.
async fn provision_run_later(fx: &mut Fixture) {
    let admin = PgConfig::from_url(&fx.url).expect("url").user;
    let roles = OrgRoles {
        owner: admin.clone(),
        writer: admin,
        table_api: fx.role.clone(),
    };
    let statements = render_meta(&roles)
        .expect("roles")
        .into_iter()
        .chain(render_function_schema(&fx.role));
    for statement in statements {
        fx.admin
            .execute(statement.sql())
            .await
            .unwrap_or_else(|err| panic!("{}: {err:?}", statement.sql()));
    }
}

/// A volatile `void` function, as the controller creates one that calls `run_later`.
async fn create_scheduler(fx: &mut Fixture, name: &str, params: Vec<ParamDdl>, body: &str) {
    let spec = fx.function(name, params, ReturnsDdl::Void, Volatility::Volatile, body);
    fx.create(spec).await;
}

fn assert_limit(outcome: Result<FunctionReply, TableError>, limit: &str) {
    let Err(TableError::FunctionFailed { message }) = outcome else {
        panic!("a limit failure, got {outcome:?}");
    };
    assert!(message.contains(limit), "{message}");
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn run_later_adds_a_row_only_when_its_caller_commits() {
    let Some(mut fx) = Fixture::new("later").await else {
        return;
    };
    provision_run_later(&mut fx).await;
    let later = "SELECT stair_util.run_later('noop', jsonb_build_object('n', 1), \
                 now() + INTERVAL '15 minutes', 'later')";
    create_scheduler(&mut fx, "later", vec![], later).await;
    let failing = format!("{later}; SELECT stair_util.fail('out of stock')");
    create_scheduler(&mut fx, "later_then_fail", vec![], &failing).await;
    let service = fx.service(Bounds::default());
    let as_writer = |name: &str| {
        let mut request = fx.request(name, false, &[]);
        request.principal = writer();
        request
    };
    let (rolled_back, committed) = (as_writer("later_then_fail"), as_writer("later"));

    assert_limit(call(&service, rolled_back).await, "out of stock");
    assert_eq!(fx.count("SELECT count(*) FROM stair_meta.run").await, 0);

    call(&service, committed).await.expect("scheduled");
    assert_eq!(
        fx.count(
            "SELECT count(*) FROM stair_meta.run WHERE kind = 'function' AND name = 'noop' \
             AND args = '{\"n\": 1}' AND cause = 'function' AND caused_by = 'later' \
             AND asked_by IS NULL AND status = 'pending' AND attempts = 0 \
             AND next_attempt_at = due_at AND due_at > now() + interval '14 minutes'"
        )
        .await,
        1
    );

    // The open gate binds no principal, so the row above names none. A bound one is stored.
    fx.admin.begin().await.expect("begin");
    for sql in [
        "SELECT set_config('stair.principal', 'user:ana', true)",
        "SELECT stair_util.run_later('bound', '{}'::jsonb, now(), 'later')",
    ] {
        fx.admin.execute(sql).await.expect(sql);
    }
    fx.admin.commit().await.expect("commit");
    assert_eq!(
        fx.count(
            "SELECT count(*) FROM stair_meta.run WHERE name = 'bound' AND asked_by = 'user:ana'"
        )
        .await,
        1
    );
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn run_later_limits_pass_at_the_boundary_and_fail_one_past_it() {
    let Some(mut fx) = Fixture::new("limits").await else {
        return;
    };
    provision_run_later(&mut fx).await;
    let noop = "stair_util.run_later('noop', jsonb_build_object()";
    create_scheduler(
        &mut fx,
        "many",
        vec![param("how_many", LogicalType::BigInt, DefaultDdl::Absent)],
        &format!("SELECT {noop}, now(), 'many') FROM generate_series(1, how_many)"),
    )
    .await;
    create_scheduler(
        &mut fx,
        "big",
        vec![param("payload", LogicalType::Text, DefaultDdl::Absent)],
        "SELECT stair_util.run_later('noop', jsonb_build_object('payload', payload), now(), 'big')",
    )
    .await;
    create_scheduler(
        &mut fx,
        "at_time",
        vec![param(
            "run_at",
            LogicalType::Timestamptz,
            DefaultDdl::Absent,
        )],
        &format!("SELECT {noop}, run_at, 'at_time')"),
    )
    .await;
    for (name, ahead) in [("year", "1 year"), ("past_year", "1 year 1 microsecond")] {
        let body = format!("SELECT {noop}, now() + INTERVAL '{ahead}', '{name}')");
        create_scheduler(&mut fx, name, vec![], &body).await;
    }
    let service = fx.service(Bounds::default());
    let run = async |fx: &Fixture, name: &str, args: &[(&str, ArgInput)]| {
        let mut request = fx.request(name, false, args);
        request.principal = writer();
        call(&service, request).await
    };
    let many = |n: &'static str| [("how_many", text(n))];
    let runs = "SELECT count(*) FROM stair_meta.run";

    // SA11: 1,000 runs a call. The count starts again in each transaction.
    for _ in 0..2 {
        run(&fx, "many", &many("1000")).await.expect("1000 runs");
    }
    assert_limit(run(&fx, "many", &many("1001")).await, "at most 1000 runs");
    assert_eq!(fx.count(runs).await, 2000);

    // 64 KiB of arguments, measured as the stored `jsonb` text.
    let room = 64 * 1024 - r#"{"payload": ""}"#.len();
    let payload = |bytes: usize| [("payload", text(&"x".repeat(bytes)))];
    run(&fx, "big", &payload(room)).await.expect("64 KiB");
    assert_limit(run(&fx, "big", &payload(room + 1)).await, "65536 bytes");

    // 1 year ahead. A caller cannot store an infinite time, which no reader could decode.
    run(&fx, "year", &[]).await.expect("1 year");
    assert_limit(run(&fx, "past_year", &[]).await, "1 year ahead");
    let at = |time: &'static str| [("run_at", text(time))];
    run(&fx, "at_time", &at("2020-01-01T00:00:00Z"))
        .await
        .expect("a past time runs at once");
    for time in ["infinity", "-infinity"] {
        assert_limit(run(&fx, "at_time", &at(time)).await, "1 year ahead");
    }
    assert_eq!(fx.count(runs).await, 2003);

    // 100,000 pending function runs, counted at the first call of a transaction.
    fx.admin
        .execute(
            "INSERT INTO stair_meta.run (kind, name, cause, status, due_at, next_attempt_at) \
             SELECT 'function', 'noop', 'deploy', 'pending', now(), now() \
             FROM generate_series(1, 99999 - 2003)",
        )
        .await
        .expect("seed");
    run(&fx, "many", &many("1")).await.expect("the last place");
    assert_limit(
        run(&fx, "many", &many("1")).await,
        "100000 function runs are already pending",
    );
    assert_eq!(fx.count(runs).await, 100_000);
    fx.finish().await;
}

/// Org databases that reach this fixture's database, with its run tables, as the Table API role.
/// The org is named after the database.
async fn scheduled_orgs(fx: &mut Fixture, mode: AuthMode) -> OrgDatabases {
    provision_run_later(fx).await;
    let role_url = std::env::var(&fx.secret).expect("role url");
    // SAFETY: ignored live tests run `--test-threads=1`; the name is unique per fixture.
    unsafe { std::env::set_var(org_db_secret(&fx.database).as_str(), role_url) };
    OrgDatabases::new(stair_bridge::SecretSource::from_env(), mode)
}

/// Claims the one due run, as the function lane does, for a writer.
async fn claim(fx: &mut Fixture) -> ScheduledCall {
    fx.admin.begin().await.expect("begin");
    let mut claimed = claim_functions(&mut fx.admin, 10).await.expect("claim");
    fx.admin.commit().await.expect("commit");
    assert_eq!(claimed.len(), 1, "{claimed:?}");
    let run = claimed.remove(0);
    ScheduledCall {
        org: OrgId::new(&fx.database),
        attempt: run.attempt,
        function: run.name,
        args: run.args.expect("readable arguments"),
        principal: writer(),
    }
}

/// A run of `function` made by `run_later`, then claimed. `args` is SQL that gives a `jsonb`.
async fn scheduled(fx: &mut Fixture, function: &str, args: &str) -> ScheduledCall {
    let later = format!("SELECT stair_util.run_later('{function}', {args}, now(), 'test')");
    fx.admin.execute(&later).await.expect(&later);
    claim(fx).await
}

/// Stores `end` as the function lane does. `false` when the run had already ended.
async fn store(fx: &mut Fixture, call: &ScheduledCall, end: &AttemptEnd) -> bool {
    fx.admin.begin().await.expect("begin");
    let stored = end_attempt(&mut fx.admin, &call.attempt, end)
        .await
        .expect("end");
    fx.admin.commit().await.expect("commit");
    stored
}

/// Whether the run of `call` is in `status` with `attempts`.
async fn run_is(fx: &mut Fixture, call: &ScheduledCall, status: &str, attempts: u32) -> bool {
    let sql = format!(
        "SELECT count(*) FROM stair_meta.run WHERE run_id = '{}' AND status = '{status}' \
         AND attempts = {attempts}",
        call.attempt.run_id
    );
    fx.count(&sql).await == 1
}

async fn rows_with_id(fx: &mut Fixture, id: i64) -> i64 {
    let sql = format!("SELECT count(*) FROM public.t_a WHERE id = {id}");
    fx.count(&sql).await
}

/// A volatile function `add(n bigint)` that inserts row `n`.
async fn create_add(fx: &mut Fixture) {
    let spec = fx.function(
        "add",
        vec![param("n", LogicalType::BigInt, DefaultDdl::Absent)],
        ReturnsDdl::Void,
        Volatility::Volatile,
        "INSERT INTO public.t_a (id, status) VALUES (n, 'new')",
    );
    fx.create(spec).await;
}

fn lost_reply() -> AttemptEnd {
    AttemptEnd::Retry {
        after: Duration::from_secs(1),
        error: RunError {
            code: RunErrorCode::Database,
            detail: None,
        },
    }
}

/// V14, SA-L1: the function's row and the run's status agree.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn scheduled_call_commits_the_write_and_the_success_mark_together() {
    let Some(mut fx) = Fixture::new("sched").await else {
        return;
    };
    let orgs = scheduled_orgs(&mut fx, AuthMode::Enforce).await;
    create_add(&mut fx).await;
    let bounds = Bounds::default();

    let call = scheduled(&mut fx, "add", "jsonb_build_object('n', 10)").await;
    panic_hook::arm(panic_hook::Point::BeforeCommit);
    let end = run_scheduled(&orgs, &bounds, &call).await;
    assert_eq!(end, CallEnd::Ended(lost_reply()));
    assert_eq!(rows_with_id(&mut fx, 10).await, 0);
    assert!(run_is(&mut fx, &call, "pending", 1).await);
    assert!(store(&mut fx, &call, &lost_reply()).await);

    // The retry of the same run commits.
    fx.admin
        .execute("UPDATE stair_meta.run SET next_attempt_at = now()")
        .await
        .expect("due");
    let retry = claim(&mut fx).await;
    let end = run_scheduled(&orgs, &bounds, &retry).await;
    assert_eq!(end, CallEnd::Committed);
    assert_eq!(rows_with_id(&mut fx, 10).await, 1);
    assert!(run_is(&mut fx, &retry, "success", 2).await);

    let call = scheduled(&mut fx, "add", "jsonb_build_object('n', 11)").await;
    panic_hook::arm(panic_hook::Point::AfterCommit);
    let end = run_scheduled(&orgs, &bounds, &call).await;
    assert_eq!(end, CallEnd::Ended(lost_reply()));
    assert_eq!(rows_with_id(&mut fx, 11).await, 1);
    assert!(run_is(&mut fx, &call, "success", 1).await);
    assert!(
        !store(&mut fx, &call, &lost_reply()).await,
        "a finished run stays finished"
    );
    assert!(run_is(&mut fx, &call, "success", 1).await);
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn scheduled_call_does_nothing_for_a_canceled_run_or_an_old_attempt() {
    let Some(mut fx) = Fixture::new("owned").await else {
        return;
    };
    let orgs = scheduled_orgs(&mut fx, AuthMode::Enforce).await;
    create_add(&mut fx).await;
    let bounds = Bounds::default();

    let canceled = scheduled(&mut fx, "add", "jsonb_build_object('n', 10)").await;
    fx.admin.begin().await.expect("begin");
    let cancel = cancel_run(&mut fx.admin, canceled.attempt.run_id).await;
    fx.admin.commit().await.expect("commit");
    assert_eq!(cancel.expect("cancel"), Cancel::Canceled);
    let end = run_scheduled(&orgs, &bounds, &canceled).await;
    assert_eq!(end, CallEnd::NotOwned);
    assert!(run_is(&mut fx, &canceled, "canceled", 1).await);

    let old = scheduled(&mut fx, "add", "jsonb_build_object('n', 10)").await;
    fx.admin
        .execute("UPDATE stair_meta.run SET next_attempt_at = now() WHERE status = 'pending'")
        .await
        .expect("due");
    let newer = claim(&mut fx).await;
    assert_eq!(
        (newer.attempt.run_id, newer.attempt.number),
        (old.attempt.run_id, 2)
    );
    let end = run_scheduled(&orgs, &bounds, &old).await;
    assert_eq!(end, CallEnd::NotOwned);
    assert_eq!(rows_with_id(&mut fx, 10).await, 0);
    assert!(run_is(&mut fx, &newer, "pending", 2).await);
    fx.finish().await;
}

/// V16, SA-L3: a gate that refuses lets nothing run. Under `off` no gate is asked.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn scheduled_call_a_refusing_gate_writes_no_row() {
    let Some(mut fx) = Fixture::new("refused").await else {
        return;
    };
    let orgs = scheduled_orgs(&mut fx, AuthMode::Enforce).await;
    create_add(&mut fx).await;
    let bounds = Bounds::default();
    let mut call = scheduled(&mut fx, "add", "jsonb_build_object('n', 10)").await;
    let reader = Principal {
        token_role: Some(TokenRole::Reader),
        ..writer()
    };

    // No right at all, which the gate answers as no such function, and a read right only.
    for principal in [Principal::org(&call.org), reader] {
        call.principal = principal;
        let end = run_scheduled(&orgs, &bounds, &call).await;
        assert_eq!(end, CallEnd::Ended(AttemptEnd::Refused));
        assert_eq!(rows_with_id(&mut fx, 10).await, 0);
        assert!(run_is(&mut fx, &call, "pending", 1).await);
    }

    let open = scheduled_orgs(&mut fx, AuthMode::Off).await;
    call.principal = Principal::org(&call.org);
    assert_eq!(
        run_scheduled(&open, &bounds, &call).await,
        CallEnd::Committed
    );
    assert_eq!(rows_with_id(&mut fx, 10).await, 1);
    fx.finish().await;
}

/// SA5: each way a call fails, with nothing written and no server message kept but `fail()`'s.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn scheduled_call_a_failure_rolls_back_and_names_why() {
    let Some(mut fx) = Fixture::new("ends").await else {
        return;
    };
    let orgs = scheduled_orgs(&mut fx, AuthMode::Enforce).await;
    create_add(&mut fx).await;
    let insert = "INSERT INTO public.t_a (id, status) VALUES (20, 'new')";
    for (name, then) in [
        ("stops", "SELECT stair_util.fail('out of stock')"),
        ("divides", "SELECT 1 / (id - id) FROM public.t_a"),
        ("sleeps", "SELECT pg_sleep(5)"),
    ] {
        create_scheduler(&mut fx, name, vec![], &format!("{insert}; {then}")).await;
    }
    let many = fx.function(
        "many",
        vec![],
        ReturnsDdl::Table(vec![(col("n"), LogicalType::BigInt)]),
        Volatility::Volatile,
        &format!("{insert}; SELECT g::bigint FROM generate_series(1, 5) AS g"),
    );
    fx.create(many).await;
    let bounds = Bounds {
        statement_timeout_ms: 500,
        max_rows: 3,
        ..Bounds::default()
    };
    let failed = |code, detail: Option<&str>| {
        AttemptEnd::Failed(RunError {
            code,
            detail: detail.map(str::to_owned),
        })
    };
    let bad_arguments = failed(RunErrorCode::BadArguments, None);
    let database = |sqlstate| failed(RunErrorCode::Database, Some(sqlstate));
    let timed_out = AttemptEnd::Retry {
        after: Duration::from_secs(1),
        error: RunError {
            code: RunErrorCode::Database,
            detail: Some("57014".into()),
        },
    };
    let none = "jsonb_build_object()";

    for (name, args, expected) in [
        ("gone", none, failed(RunErrorCode::FunctionMissing, None)),
        ("add", none, bad_arguments.clone()),
        (
            "add",
            "jsonb_build_object('n', 1, 'm', 2)",
            bad_arguments.clone(),
        ),
        ("add", "jsonb_build_object('n', 'one')", bad_arguments),
        // Row 1 exists. The server's message would quote it.
        ("add", "jsonb_build_object('n', 1)", database("23505")),
        (
            "stops",
            none,
            failed(RunErrorCode::FunctionFailed, Some("out of stock")),
        ),
        ("divides", none, database("22012")),
        ("sleeps", none, timed_out),
        ("many", none, failed(RunErrorCode::Database, None)),
    ] {
        let call = scheduled(&mut fx, name, args).await;
        let end = run_scheduled(&orgs, &bounds, &call).await;
        assert_eq!(end, CallEnd::Ended(expected.clone()), "{name} {args}");
        assert_eq!(rows_with_id(&mut fx, 20).await, 0, "{name}");
        assert!(store(&mut fx, &call, &expected).await, "{name}");
        // A stored retry is due after a second, and the next claim must find one run only.
        fx.admin
            .execute("DELETE FROM stair_meta.run")
            .await
            .expect("clear");
    }
    fx.finish().await;
}

/// B-3: what `jsonb` stores for each parameter type reaches the function unchanged.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn scheduled_call_an_argument_of_each_type_arrives_as_stored() {
    let Some(mut fx) = Fixture::new("args").await else {
        return;
    };
    let orgs = scheduled_orgs(&mut fx, AuthMode::Enforce).await;
    let cases: [(LogicalType, &str, &[&str]); 8] = [
        (
            LogicalType::BigInt,
            "bigint",
            &["'9223372036854775807'", "'-9223372036854775808'"],
        ),
        (LogicalType::Integer, "integer", &["'-2147483648'"]),
        (
            LogicalType::DoublePrecision,
            "double precision",
            &["0.1", "5", "'NaN'", "'Infinity'", "'-Infinity'"],
        ),
        (LogicalType::Boolean, "boolean", &["false"]),
        (LogicalType::Text, "text", &["'a \"quoted\" \\ ☃'", "NULL"]),
        (LogicalType::Varchar, "character varying", &["''", "'NaN'"]),
        (
            LogicalType::Timestamp,
            "timestamp",
            &["'2026-12-25 10:11:12.123456'", "'infinity'"],
        ),
        (
            LogicalType::Timestamptz,
            "timestamptz",
            &["'2026-12-25 10:11:12.123456+02'", "'-infinity'"],
        ),
    ];
    let mut id = 100;
    for (at, (ty, sql_type, values)) in cases.into_iter().enumerate() {
        let name = format!("keep{at}");
        create_scheduler(
            &mut fx,
            &name,
            vec![
                param("row_id", LogicalType::BigInt, DefaultDdl::Absent),
                param("given", ty, DefaultDdl::Absent),
            ],
            "INSERT INTO public.t_a (id, status) VALUES (row_id, given::text)",
        )
        .await;
        for value in values {
            id += 1;
            let stored = format!("({value})::{sql_type}");
            let args = format!("jsonb_build_object('row_id', {id}, 'given', {stored})");
            let call = scheduled(&mut fx, &name, &args).await;
            let end = run_scheduled(&orgs, &Bounds::default(), &call).await;
            assert_eq!(end, CallEnd::Committed, "{stored}: {:?}", call.args);
            let kept = format!(
                "SELECT count(*) FROM public.t_a WHERE id = {id} \
                 AND status IS NOT DISTINCT FROM ({stored})::text"
            );
            assert_eq!(fx.count(&kept).await, 1, "{stored}: {:?}", call.args);
        }
    }
    fx.finish().await;
}

// P12.48 ST6, E4: a function asks for the synced tables that its comment names.

/// What an apply leaves on a synced table that the Table API looks for.
async fn sync_t_a(fx: &mut Fixture) {
    for sql in [
        "CREATE FUNCTION public.no_op() RETURNS trigger LANGUAGE plpgsql \
         AS 'BEGIN RETURN NULL; END'",
        "CREATE TRIGGER stair_sync_ins AFTER INSERT ON public.t_a \
         FOR EACH STATEMENT EXECUTE FUNCTION public.no_op()",
    ] {
        fx.admin.execute(sql).await.expect(sql);
    }
}

/// A volatile function with the comment of the function step: `t_a` is what its body writes
/// when `writes`, and what it locks when `locks`.
async fn create_commented(
    fx: &mut Fixture,
    name: &str,
    returns: ReturnsDdl,
    body: &str,
    (writes, locks): (bool, bool),
) {
    let spec = fx.function(name, vec![], returns, Volatility::Volatile, body);
    let t_a = PgRelation {
        schema: PgSchema::public(),
        table: ObjectName::new("t_a"),
    };
    let named = |yes: bool| {
        if yes { std::slice::from_ref(&t_a) } else { &[] }
    };
    let comment = spec.render_comment(&spec.comment("", named(writes), named(locks)));
    fx.create(spec).await;
    fx.admin.execute_statement(&comment).await.expect("comment");
}

/// Holds `t_a` as a merge does, until the session rolls back.
async fn hold_t_a(fx: &Fixture) -> PgSession {
    let mut config = PgConfig::from_url(&fx.url).expect("url");
    config.database.clone_from(&fx.database);
    let mut holder = config.connect().await.expect("holder");
    holder.execute("BEGIN").await.expect("begin");
    holder
        .execute("LOCK TABLE public.t_a IN EXCLUSIVE MODE")
        .await
        .expect("lock");
    holder
}

/// Returns when `count` sessions wait for a lock of `t_a`.
async fn until_waiting(fx: &mut Fixture, count: i64) {
    let sql = "SELECT count(*) FROM pg_catalog.pg_locks l \
               JOIN pg_catalog.pg_database d \
                 ON d.oid = l.database AND d.datname = current_database() \
               WHERE l.relation = 'public.t_a'::regclass AND NOT l.granted";
    for _ in 0..200 {
        if fx.count(sql).await == count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never {count} waiting");
}

fn with_sessions(orgs: OrgDatabases, sessions: usize) -> OrgDatabases {
    orgs.with_sessions_per_org(NonZeroUsize::new(sessions).expect("sessions"))
}

/// V12: of three functions, the one that only reads runs, and the one that writes and the one
/// with `for update` ask. 8 sessions, 2 places.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn waiting_place_only_a_function_that_writes_or_locks_a_synced_table_asks() {
    let Some(mut fx) = Fixture::new("asks").await else {
        return;
    };
    sync_t_a(&mut fx).await;
    let total = ReturnsDdl::Scalar(LogicalType::BigInt);
    create_commented(
        &mut fx,
        "reads",
        total,
        "SELECT count(*) FROM public.t_a",
        (false, false),
    )
    .await;
    let touch = "UPDATE public.t_a SET status = 'seen' WHERE id = 1";
    create_commented(&mut fx, "writes", ReturnsDdl::Void, touch, (true, false)).await;
    create_commented(
        &mut fx,
        "locks",
        ReturnsDdl::Scalar(LogicalType::Text),
        "SELECT status FROM public.t_a WHERE id = 2 FOR UPDATE",
        (false, true),
    )
    .await;
    // No comment, as before the first apply of the function step: the path of today.
    let spec = fx.function(
        "plain",
        vec![],
        ReturnsDdl::Void,
        Volatility::Volatile,
        touch,
    );
    fx.create(spec).await;
    let orgs = OrgDatabases::new(stair_bridge::SecretSource::from_env(), AuthMode::Enforce);
    let service = Arc::new(fx.service_on(with_sessions(orgs, 8), Bounds::default()));
    let request = |fx: &Fixture, name: &str, principal: Principal| {
        let mut request = fx.request(name, false, &[]);
        request.principal = principal;
        request
    };
    let holder = hold_t_a(&fx).await;

    let mut waiting = JoinSet::new();
    let mut wait = |request: FunctionRequest| {
        let service = Arc::clone(&service);
        waiting.spawn(async move { call(&service, request).await });
    };
    wait(request(&fx, "writes", writer()));
    wait(request(&fx, "locks", writer()));
    until_waiting(&mut fx, 2).await;

    // Both places are taken, so each that asks is told at once.
    for name in ["writes", "locks"] {
        let started = Instant::now();
        assert_eq!(
            call(&service, request(&fx, name, writer())).await.err(),
            Some(TableError::Unavailable {
                retry_after: Bounds::default().unavailable_retry_after
            }),
            "{name}"
        );
        assert!(started.elapsed() < Duration::from_secs(1), "{name}");
    }
    assert_eq!(
        call(&service, request(&fx, "reads", writer())).await,
        Ok(FunctionReply::Scalar { body: "3".into() })
    );
    // The rights check comes first.
    let reader = Principal {
        token_role: Some(TokenRole::Reader),
        ..writer()
    };
    assert_eq!(
        call(&service, request(&fx, "writes", reader)).await.err(),
        Some(TableError::Unauthorized)
    );
    wait(request(&fx, "plain", writer()));
    until_waiting(&mut fx, 3).await;

    let mut holder = holder;
    holder.execute("ROLLBACK").await.expect("let go");
    while let Some(called) = waiting.join_next().await {
        called.expect("no panic").expect("waited and ran");
    }
    assert_eq!(
        fx.count("SELECT count(*) FROM public.t_a WHERE status = 'seen'")
            .await,
        1
    );
    fx.finish().await;
}

/// E4: a scheduled function waits only with a place, is retried without one, and locks its run
/// before all of that. 4 sessions, 1 place.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn waiting_place_a_scheduled_function_is_retried_when_none_is_left() {
    let Some(mut fx) = Fixture::new("waits").await else {
        return;
    };
    let orgs = scheduled_orgs(&mut fx, AuthMode::Enforce).await;
    let orgs = Arc::new(with_sessions(orgs, 4));
    sync_t_a(&mut fx).await;
    let add = "INSERT INTO public.t_a (id, status) SELECT coalesce(max(id), 0) + 1, 'new' \
               FROM public.t_a";
    create_commented(&mut fx, "add", ReturnsDdl::Void, add, (true, false)).await;
    let none = "jsonb_build_object()";
    let first = scheduled(&mut fx, "add", none).await;
    let second = scheduled(&mut fx, "add", none).await;
    let canceled = scheduled(&mut fx, "add", none).await;
    fx.admin.begin().await.expect("begin");
    let cancel = cancel_run(&mut fx.admin, canceled.attempt.run_id).await;
    fx.admin.commit().await.expect("commit");
    assert_eq!(cancel.expect("cancel"), Cancel::Canceled);
    let mut holder = hold_t_a(&fx).await;

    let run_first = tokio::spawn({
        let orgs = Arc::clone(&orgs);
        async move { run_scheduled(&orgs, &Bounds::default(), &first).await }
    });
    until_waiting(&mut fx, 1).await;
    assert_eq!(
        run_scheduled(&orgs, &Bounds::default(), &second).await,
        CallEnd::Ended(AttemptEnd::Retry {
            after: Duration::from_secs(1),
            error: RunError {
                code: RunErrorCode::Database,
                detail: Some("55P03".into()),
            },
        })
    );
    assert_eq!(
        run_scheduled(&orgs, &Bounds::default(), &canceled).await,
        CallEnd::NotOwned
    );

    holder.execute("ROLLBACK").await.expect("let go");
    assert_eq!(run_first.await.expect("no panic"), CallEnd::Committed);
    assert_eq!(rows_with_id(&mut fx, 4).await, 1);
    assert_eq!(rows_with_id(&mut fx, 5).await, 0);
    assert!(run_is(&mut fx, &second, "pending", 1).await);
    fx.finish().await;
}

/// PD4: a `POST` turns read-only before a function that is not volatile, and stays read-write
/// for a volatile one.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn a_post_is_read_only_unless_the_function_is_volatile() {
    let Some(mut fx) = Fixture::new("mode").await else {
        return;
    };
    for (name, volatility) in [
        ("stable_mode", Volatility::Stable),
        ("volatile_mode", Volatility::Volatile),
    ] {
        let spec = fx.function(
            name,
            Vec::new(),
            ReturnsDdl::Scalar(LogicalType::Text),
            volatility,
            "SELECT current_setting('transaction_read_only')",
        );
        fx.create(spec).await;
    }
    let service = fx.service(Bounds::default());

    for (name, get, read_only) in [
        ("stable_mode", true, "on"),
        ("stable_mode", false, "on"),
        ("volatile_mode", true, "on"),
        ("volatile_mode", false, "off"),
    ] {
        let reply = call(&service, fx.request(name, get, &[]))
            .await
            .expect(name);
        let FunctionReply::Scalar { body } = reply else {
            panic!("scalar, got {reply:?}");
        };
        assert!(body.contains(read_only), "{name} get={get}: {body}");
    }
    fx.finish().await;
}

/// A session that keeps its statements drops one that failed, so a changed column type costs
/// one error and not every later call.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn a_kept_statement_that_fails_is_prepared_again() {
    let Some(mut fx) = Fixture::new("kept").await else {
        return;
    };
    fx.admin.cache_statements();
    let read = Statement::rendered(
        "SELECT status FROM public.t_a WHERE id = 1".to_owned(),
        Vec::new(),
    );
    let open = vec![Some("open".to_owned())];
    for _ in 0..2 {
        assert_eq!(fx.admin.query_row_text(&read).await.expect("read"), open);
    }
    fx.admin
        .execute("ALTER TABLE public.t_a ALTER COLUMN status TYPE varchar(20)")
        .await
        .expect("alter");

    // The kept statement still names `text`; Postgres refuses it, which shows it was kept.
    assert!(fx.admin.query_row_text(&read).await.is_err());
    assert_eq!(fx.admin.query_row_text(&read).await.expect("again"), open);
    fx.finish().await;
}
