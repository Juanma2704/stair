// SPDX-License-Identifier: Apache-2.0
use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};
use stair_catalog::PgRelation;
use stair_org::OrgDocument;

use super::*;

fn column(name: &str, ty: &str) -> Value {
    json!({ "name": name, "type": ty })
}

fn tables() -> Value {
    json!({
        "orders": { "kind": "operational", "key": ["id"], "columns": [
            { "name": "id", "type": "bigint", "nullable": false },
            column("status", "text"), column("customer_id", "bigint"),
            column("created_at", "timestamptz")
        ]},
        "customers": { "kind": "operational", "key": ["id"], "columns": [
            { "name": "id", "type": "bigint", "nullable": false }, column("name", "text")
        ]},
        "blobs": { "kind": "operational", "key": ["id"], "columns": [
            { "name": "id", "type": "bigint", "nullable": false }, column("data", "bytea")
        ]},
        "events": { "kind": "lake", "write": "append_only", "columns": [column("kind", "text")] }
    })
}

fn function(name: &str, extra: Value, sql: &str) -> Value {
    let mut base = json!({ "name": name, "returns": "bigint", "sql": sql });
    base.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    base
}

fn document(functions: Vec<Value>) -> OrgDocument {
    let doc = json!({ "tables": tables(), "functions": functions });
    OrgDocument::from_authored(&doc.to_string()).expect("document decodes")
}

fn check_with(functions: Vec<Value>, retiring: &[&str]) -> Result<CheckedFunctions, FunctionError> {
    let document = document(functions);
    let retiring: BTreeSet<String> = retiring.iter().map(|s| (*s).to_owned()).collect();
    check_functions(&ApplyTables {
        document: &document,
        retiring: &retiring,
    })
}

fn rule(sql: &str) -> FunctionRule {
    rule_of(function("f", json!({}), sql))
}

fn rule_of(entry: Value) -> FunctionRule {
    check_with(vec![entry], &[]).err().expect("refused").rule
}

fn accepts(sql: &str) {
    let entry = function("f", json!({}), sql);
    assert!(check_with(vec![entry], &[]).is_ok(), "{sql}");
}

fn relations() -> BTreeMap<String, PgRelation> {
    ["orders", "customers", "blobs"]
        .iter()
        .map(|label| {
            (
                (*label).to_owned(),
                PgRelation {
                    schema: "public".to_owned(),
                    table: format!("t_{label}"),
                },
            )
        })
        .collect()
}

fn ids() -> BTreeMap<String, TableId> {
    ["orders", "customers", "blobs"]
        .iter()
        .zip(1..)
        .map(|(label, n)| ((*label).to_owned(), TableId(uuid::Uuid::from_u128(n))))
        .collect()
}

fn rendered(functions: Vec<Value>) -> Vec<FunctionSql> {
    check_with(functions, &[])
        .expect("checked")
        .render(&relations(), &ids(), "api_role")
        .expect("rendered")
}

#[test]
fn the_architecture_example_checks_and_renders_each_label_as_its_relation() {
    let open = function(
        "open_orders",
        json!({
            "params": [
                { "name": "customer", "type": "text" },
                { "name": "since", "type": "timestamptz", "default": "1970-01-01T00:00:00Z" }
            ],
            "returns": { "table": [column("id", "bigint"), column("status", "text")] },
            "volatility": "stable"
        }),
        "SELECT o.id, o.status FROM orders o JOIN customers c ON c.id = o.customer_id \
         WHERE c.name = customer AND o.created_at >= since AND o.status = 'open'",
    );
    let close = function(
        "close_order",
        json!({ "params": [{ "name": "order_id", "type": "bigint" }], "returns": "setof orders" }),
        "UPDATE orders SET status = 'closed' WHERE id = order_id; \
         SELECT * FROM orders WHERE id = order_id",
    );
    let out = rendered(vec![open, close]);
    assert_eq!(
        out[0].spec.body,
        "SELECT o.id, o.status FROM public.\"t_orders\" o JOIN public.\"t_customers\" c \
         ON c.id = o.customer_id WHERE c.name = customer AND o.created_at >= since \
         AND o.status = 'open'"
    );
    assert_eq!(
        out[1].spec.body,
        "UPDATE public.\"t_orders\" AS \"orders\" SET status = 'closed' WHERE id = order_id; \
         SELECT * FROM public.\"t_orders\" AS \"orders\" WHERE id = order_id"
    );
    assert_eq!(out[1].spec.table_api_role, "api_role");
}

#[test]
fn insert_and_delete_targets_are_rewritten_and_aliased() {
    let out = rendered(vec![function(
        "w",
        json!({}),
        "INSERT INTO orders (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET status = orders.status; \
         DELETE FROM customers WHERE id = 1; SELECT 1",
    )]);
    let body = &out[0].spec.body;
    assert!(
        body.contains("INSERT INTO public.\"t_orders\" AS \"orders\""),
        "{body}"
    );
    assert!(
        body.contains("DELETE FROM public.\"t_customers\" AS \"customers\""),
        "{body}"
    );
}

#[test]
fn syntax_ctes_keyword_calls_and_listed_functions_pass() {
    accepts("SELECT count(*) FROM orders WHERE created_at < CURRENT_TIMESTAMP");
    accepts("SELECT lower(status), pg_catalog.upper(status) FROM orders");
    accepts("SELECT g FROM generate_series(1, 3) AS g");
    accepts("SELECT x FROM unnest(ARRAY[1, 2]) AS x");
    accepts("SELECT CASE WHEN id > 1 THEN 1 ELSE 0 END, CAST(id AS text) FROM orders");
    accepts("SELECT EXTRACT(year FROM created_at), id::text FROM orders");
    accepts("WITH a AS (SELECT id FROM orders), b AS (SELECT id FROM a) SELECT id FROM b");
    accepts(
        "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
    );
    accepts("WITH moved AS (UPDATE orders SET status = 'x' RETURNING id) SELECT id FROM moved");
}

#[test]
fn a_statement_that_is_not_dml_or_select_is_refused() {
    for sql in [
        "DROP TABLE orders",
        "TRUNCATE orders",
        "SET search_path = public",
        "COPY orders TO STDOUT",
        "CREATE TABLE x (a int)",
        "BEGIN",
    ] {
        assert_eq!(rule(sql), FunctionRule::StatementKind, "{sql}");
    }
    assert!(matches!(rule("SELEC 1"), FunctionRule::Parse(_)));
    assert!(matches!(rule(" ; "), FunctionRule::Parse(_)));
    assert_eq!(
        rule("SELECT id INTO t FROM orders"),
        FunctionRule::SelectInto
    );
}

#[test]
fn a_write_in_a_stable_body_is_refused_anywhere_in_the_tree() {
    for sql in [
        "UPDATE orders SET status = 'x'",
        "INSERT INTO orders (id) VALUES (1)",
        "DELETE FROM orders",
        "WITH w AS (DELETE FROM orders RETURNING id) SELECT id FROM w",
    ] {
        let entry = function("f", json!({ "volatility": "stable" }), sql);
        assert_eq!(rule_of(entry), FunctionRule::WriteInNonVolatile, "{sql}");
        let entry = function("f", json!({ "volatility": "immutable" }), sql);
        assert_eq!(rule_of(entry), FunctionRule::WriteInNonVolatile, "{sql}");
    }
}

#[test]
fn a_function_off_the_list_is_refused_in_every_position() {
    for name in [
        "query_to_xml('select 1', true, false, '')",
        "nextval('s')",
        "set_config('a', 'b', false)",
        "pg_sleep(1)",
        "current_setting('x')",
        "pg_read_file('x')",
        "dblink('a', 'b')",
        "myschema.lower('x')",
        "public.lower('x')",
    ] {
        let sql = format!("SELECT {name}");
        assert!(
            matches!(rule(&sql), FunctionRule::FunctionNotAllowed(_)),
            "{sql}: {:?}",
            rule(&sql)
        );
    }
    assert!(matches!(
        rule("SELECT id FROM orders WHERE status = ANY(ARRAY[pg_sleep(1)::text])"),
        FunctionRule::FunctionNotAllowed(_)
    ));
    assert!(matches!(
        rule("SELECT * FROM query_to_xml('select 1', true, false, '') AS x"),
        FunctionRule::FunctionNotAllowed(_)
    ));
    assert!(matches!(
        rule("SELECT * FROM pg_ls_dir('.') AS d"),
        FunctionRule::FunctionNotAllowed(_)
    ));
}

#[test]
fn a_reg_cast_or_typed_string_is_refused() {
    for sql in [
        "SELECT 'orders'::regclass",
        "SELECT CAST('orders' AS regclass)",
        "SELECT regclass 'orders'",
        "SELECT 'x'::pg_catalog.regproc",
        "SELECT 'x'::REGTYPE",
        "SELECT 'x'::regclass[]",
    ] {
        assert_eq!(rule(sql), FunctionRule::RegCast, "{sql}");
    }
    accepts("SELECT date '2020-01-01', '5'::bigint");
}

#[test]
fn a_relation_must_be_one_declared_operational_live_label() {
    assert!(matches!(
        rule("SELECT * FROM public.orders"),
        FunctionRule::QualifiedName(_)
    ));
    assert!(matches!(
        rule("SELECT * FROM pg_catalog.pg_class"),
        FunctionRule::QualifiedName(_)
    ));
    assert_eq!(
        rule("SELECT * FROM pg_class"),
        FunctionRule::Undeclared("pg_class".into())
    );
    assert_eq!(
        rule("SELECT * FROM events"),
        FunctionRule::NotOperational("events".into())
    );
    assert_eq!(
        rule("SELECT * FROM orders WHERE id IN (SELECT id FROM pg_authid)"),
        FunctionRule::Undeclared("pg_authid".into())
    );
    assert!(matches!(rule("TABLE orders"), FunctionRule::Parse(_)));
    assert_eq!(
        rule("SELECT 1 UNION ALL TABLE orders"),
        FunctionRule::FromItem
    );
    let retiring = check_with(
        vec![function("f", json!({}), "SELECT id FROM orders")],
        &["orders"],
    );
    assert_eq!(
        retiring.err().unwrap().rule,
        FunctionRule::Retiring("orders".into())
    );
}

#[test]
fn a_cte_is_in_scope_only_after_it_is_defined() {
    assert_eq!(
        rule("WITH a AS (SELECT * FROM pg_class), pg_class AS (SELECT 1) SELECT * FROM a"),
        FunctionRule::Undeclared("pg_class".into())
    );
    assert_eq!(
        rule(
            "SELECT * FROM (WITH inner_cte AS (SELECT 1) SELECT * FROM inner_cte) AS s, inner_cte"
        ),
        FunctionRule::Undeclared("inner_cte".into())
    );
}

#[test]
fn a_cte_or_alias_named_like_a_label_is_refused() {
    for sql in [
        "WITH orders AS (SELECT 1) SELECT * FROM orders",
        "SELECT * FROM customers AS orders",
        "SELECT * FROM (SELECT 1) AS customers",
    ] {
        assert!(matches!(rule(sql), FunctionRule::ShadowingCte(_)), "{sql}");
    }
}

#[test]
fn a_parameter_that_a_column_or_alias_would_shadow_is_refused() {
    let param = |name: &str| json!({ "params": [{ "name": name, "type": "text" }] });
    assert_eq!(
        rule_of(function(
            "f",
            param("status"),
            "SELECT id FROM orders WHERE status = status"
        )),
        FunctionRule::ShadowedParameter("status".into())
    );
    assert_eq!(
        rule_of(function(
            "f",
            param("total"),
            "SELECT count(*) AS total FROM orders"
        )),
        FunctionRule::ShadowedParameter("total".into())
    );
    assert_eq!(
        rule_of(function("f", param("o"), "SELECT o.id FROM orders o")),
        FunctionRule::ShadowedParameter("o".into())
    );
    assert!(
        check_with(
            vec![function(
                "f",
                param("name"),
                "SELECT id FROM orders WHERE status = name"
            )],
            &[]
        )
        .is_ok()
    );
    assert_eq!(
        rule_of(function("f", param("x"), "SELECT f.x")),
        FunctionRule::QualifiedParameter("x".into())
    );
}

#[test]
fn setof_names_a_live_operational_table_without_bytea() {
    let setof = |label: &str| {
        function(
            "f",
            json!({ "returns": format!("setof {label}") }),
            "SELECT 1",
        )
    };
    assert_eq!(
        rule_of(setof("blobs")),
        FunctionRule::SetofBytea("blobs".into())
    );
    assert_eq!(
        rule_of(setof("events")),
        FunctionRule::NotOperational("events".into())
    );
    assert_eq!(
        rule_of(setof("nope")),
        FunctionRule::Undeclared("nope".into())
    );
    let gone = check_with(vec![setof("orders")], &["orders"]);
    assert_eq!(
        gone.err().unwrap().rule,
        FunctionRule::Retiring("orders".into())
    );
}

#[test]
fn from_items_outside_the_plain_forms_are_refused() {
    assert_eq!(
        rule("SELECT * FROM jsonb_to_recordset('[]') AS x(a int)"),
        FunctionRule::FunctionNotAllowed("jsonb_to_recordset".into())
    );
    assert_eq!(
        rule("SELECT * FROM XMLTABLE('/a' PASSING '<a/>' COLUMNS id int PATH 'id') AS x"),
        FunctionRule::FromItem
    );
}

#[test]
fn stair_util_fail_checks_and_renders_in_an_expression() {
    let body = "INSERT INTO orders (id) VALUES (order_id); \
                SELECT stair_util.fail('out of stock') \
                WHERE NOT coalesce((EXISTS (SELECT 1 FROM orders WHERE id = order_id)), false); \
                SELECT * FROM orders WHERE id = order_id";
    let out = rendered(vec![function(
        "place_order",
        json!({ "params": [{ "name": "order_id", "type": "bigint" }], "returns": "setof orders" }),
        body,
    )]);
    assert!(
        out[0]
            .spec
            .body
            .contains("SELECT stair_util.fail('out of stock') WHERE NOT coalesce("),
        "{}",
        out[0].spec.body
    );
}

#[test]
fn stair_util_is_refused_outside_one_literal_in_an_expression() {
    for (sql, call) in [
        ("SELECT * FROM stair_util.fail('x')", "stair_util.fail"),
        (
            "SELECT stair_util.fail(status) FROM orders",
            "stair_util.fail",
        ),
        ("SELECT stair_util.fail('a' || 'b')", "stair_util.fail"),
        ("SELECT stair_util.fail('a', 'b')", "stair_util.fail"),
        ("SELECT stair_util.fail()", "stair_util.fail"),
        ("SELECT stair_util.other('x')", "stair_util.other"),
        ("SELECT public.fail('x')", "public.fail"),
        ("SELECT fail('x')", "fail"),
    ] {
        assert_eq!(
            rule(sql),
            FunctionRule::FunctionNotAllowed(call.into()),
            "{sql}"
        );
    }
}

#[test]
fn render_prints_what_was_checked_and_a_hostile_label_cannot_reach_the_text() {
    let out = rendered(vec![function(
        "f",
        json!({}),
        "SELECT 'x'' ; DROP TABLE t; --' FROM orders",
    )]);
    assert_eq!(
        out[0].spec.body,
        "SELECT 'x'' ; DROP TABLE t; --' FROM public.\"t_orders\" AS \"orders\""
    );
}

/// UV-1: every body of the corpus, rendered from the checked tree, creates on Postgres 16
/// with `check_function_bodies` on. Needs `STAIR_FN_CORPUS_URL`, a superuser URL of a
/// disposable server.
#[tokio::test]
#[ignore = "needs a disposable Postgres 16 (STAIR_FN_CORPUS_URL)"]
async fn the_rendered_corpus_creates_on_postgres() {
    use stair_bridge::PgConfig;
    use stair_bridge::provision::{render_function_ddl, render_function_schema};

    let url = std::env::var("STAIR_FN_CORPUS_URL").expect("blocked: STAIR_FN_CORPUS_URL");
    let database = format!("fn_corpus_{}", std::process::id());
    let mut admin = PgConfig::from_url(&url)
        .expect("url")
        .connect()
        .await
        .expect("admin");
    for ddl in [
        format!("CREATE DATABASE {database}"),
        "DROP ROLE IF EXISTS api_role".to_owned(),
        "CREATE ROLE api_role".to_owned(),
    ] {
        admin.execute(&ddl).await.expect(&ddl);
    }
    let mut config = PgConfig::from_url(&url).expect("url");
    config.database.clone_from(&database);
    let mut session = config.connect().await.expect("session");
    for ddl in [
        "CREATE TABLE public.t_orders (id bigint PRIMARY KEY, status text, customer_id bigint, \
         created_at timestamptz)",
        "CREATE TABLE public.t_customers (id bigint PRIMARY KEY, name text)",
        "CREATE TABLE public.t_blobs (id bigint PRIMARY KEY, data bytea)",
        "SET check_function_bodies = on",
    ] {
        session.execute(ddl).await.expect(ddl);
    }
    for statement in render_function_schema("api_role") {
        session
            .execute_statement(&statement)
            .await
            .unwrap_or_else(|_| panic!("{}", statement.sql()));
    }

    let corpus = [
        "SELECT count(*) FROM orders o JOIN customers c ON c.id = o.customer_id \
         WHERE c.name = 'x' AND o.created_at >= now()",
        "UPDATE orders SET status = 'closed' WHERE id = 1; \
         SELECT count(*) FROM orders WHERE status = 'closed'",
        "INSERT INTO orders (id, status) VALUES (1, 'a') ON CONFLICT (id) \
         DO UPDATE SET status = excluded.status; SELECT count(*) FROM orders",
        "INSERT INTO orders (id) VALUES (2) ON CONFLICT (id) \
         DO UPDATE SET status = orders.status; SELECT 1::bigint",
        "DELETE FROM customers WHERE id = 1 RETURNING id; SELECT 1::bigint",
        "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
         SELECT count(*) FROM r",
        "WITH moved AS (UPDATE orders SET status = 'x' RETURNING id) SELECT count(*) FROM moved",
        "SELECT count(*) FROM generate_series(1, 3) AS g",
        "SELECT count(x) FROM unnest(ARRAY[1, 2]) AS x",
        "SELECT CASE WHEN count(*) > 1 THEN 1::bigint ELSE 0::bigint END FROM orders \
         WHERE created_at < CURRENT_TIMESTAMP",
        "SELECT EXTRACT(year FROM now())::bigint",
        "SELECT row_number() OVER (ORDER BY id) FROM orders LIMIT 1",
        "SELECT count(*) FILTER (WHERE status = 'a') FROM orders",
        "SELECT count(*) FROM orders WHERE EXISTS \
         (SELECT 1 FROM customers c WHERE c.id = orders.customer_id)",
        "SELECT count(*) FROM orders WHERE id IN (SELECT id FROM customers)",
        "SELECT id FROM orders LIMIT 1 FOR UPDATE OF orders",
        "SELECT 1::bigint UNION ALL SELECT count(*) FROM orders",
        "SELECT length('it''s ; DROP TABLE t; --')::bigint",
        "SELECT length(substring(status from 1 for 2))::bigint FROM orders LIMIT 1",
        "SELECT count(*) FROM orders WHERE status ILIKE 'a%' AND NOT (id = 3) \
         AND status IS NOT NULL AND id BETWEEN 1 AND 10",
        "SELECT sum(id)::bigint FROM orders GROUP BY status HAVING count(*) > 0 \
         ORDER BY 1 DESC NULLS LAST LIMIT 1 OFFSET 0",
        "SELECT count(*) FROM orders WHERE created_at > now() - INTERVAL '1 day'",
        "SELECT length((jsonb_build_object('a', status)->>'a'))::bigint FROM orders LIMIT 1",
        "SELECT coalesce(array_length(array_agg(id), 1), 0)::bigint FROM orders",
        "SELECT count(*) FROM orders WHERE status = wanted AND $1 IS NOT NULL",
        "SELECT stair_util.fail('out of stock') \
         WHERE NOT coalesce((EXISTS (SELECT 1 FROM orders)), false); SELECT count(*) FROM orders",
        "SELECT stair_util.run_later('c0', jsonb_build_object('wanted', status), \
         now() + INTERVAL '15 minutes') FROM orders WHERE status = wanted; SELECT 1::bigint",
    ];
    let functions = corpus
        .iter()
        .enumerate()
        .map(|(i, sql)| {
            function(
                &format!("c{i}"),
                json!({ "params": [{ "name": "wanted", "type": "text" }] }),
                sql,
            )
        })
        .collect();
    let mut failures = Vec::new();
    for function in rendered(functions) {
        for statement in render_function_ddl(&function.spec) {
            if let Err(err) = session.execute(statement.sql()).await {
                let message = stair_bridge::provision::server_message(&err).unwrap_or_default();
                failures.push(format!("{}: {message}\n{}", function.name, statement.sql()));
                break;
            }
        }
    }
    session.close().await;
    admin
        .execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
        .await
        .expect("cleanup");
    admin.execute("DROP ROLE api_role").await.expect("role");
    admin.close().await;
    assert!(failures.is_empty(), "{}", failures.join("\n---\n"));
}

/// The relations that the comment of `function` lists under `key`.
fn listed(function: &FunctionSql, key: &str) -> Vec<String> {
    let relations = &function.relations;
    let comment = function
        .spec
        .comment("", &relations.writes, &relations.locks);
    let comment: Value = serde_json::from_str(&comment).expect("json");
    comment[key]
        .as_array()
        .expect("a list")
        .iter()
        .map(|pair| pair[1].as_str().expect("table").to_owned())
        .collect()
}

// V24, V12: a comment lists what its own body writes and whose rows it locks.
#[test]
fn function_step_the_comment_lists_what_the_body_writes_and_locks() {
    let functions = rendered(vec![
        function(
            "close",
            json!({}),
            "UPDATE orders SET status = 'x' FROM customers WHERE customers.id = orders.customer_id; \
             SELECT 1::bigint",
        ),
        function(
            "claim",
            json!({}),
            "WITH c AS (SELECT id FROM blobs) SELECT count(*) FROM (SELECT o.id FROM c, \
             orders o JOIN (SELECT id FROM customers) s ON s.id = o.customer_id \
             WHERE EXISTS (SELECT 1 FROM blobs) FOR UPDATE) AS claimed",
        ),
        function(
            "share",
            json!({}),
            "SELECT o.id FROM (orders o JOIN customers c ON c.id = o.customer_id) FOR SHARE",
        ),
        function(
            "count",
            json!({ "volatility": "stable", "returns": "setof orders" }),
            "SELECT id, name, id, NULL::timestamptz FROM customers",
        ),
        function(
            "later",
            json!({}),
            "SELECT stair_util.run_later('close', jsonb_build_object(), now()); SELECT 1::bigint",
        ),
    ]);
    let [close, claim, share, count, later] = functions.as_slice() else {
        panic!("five functions");
    };

    assert_eq!(listed(close, "writes"), ["t_orders"]);
    assert!(listed(close, "locks").is_empty());
    // Neither the CTE nor the sub-query of `WHERE` is locked.
    assert_eq!(listed(claim, "locks"), ["t_customers", "t_orders"]);
    assert!(listed(claim, "writes").is_empty());
    assert_eq!(listed(share, "locks"), ["t_customers", "t_orders"]);
    assert!(listed(count, "writes").is_empty() && listed(count, "locks").is_empty());
    // A scheduled function asks for its own locks when it runs.
    assert!(listed(later, "writes").is_empty());
    assert_eq!(later.writes, [ids()["orders"]]);

    let named: Vec<&str> = count
        .relations
        .named
        .iter()
        .map(|relation| relation.table.as_str())
        .collect();
    assert_eq!(
        named,
        ["t_customers", "t_orders"],
        "`setof` counts as named"
    );
}

// V16
#[test]
fn authz_function_reads_and_writes_are_table_ids() {
    let volatile = json!({ "volatility": "volatile" });
    let functions = rendered(vec![
        function(
            "close_order",
            volatile.clone(),
            "UPDATE orders SET status = 'closed' FROM customers WHERE customers.id = orders.customer_id; \
             SELECT 1::bigint",
        ),
        function(
            "purge",
            volatile.clone(),
            "WITH gone AS (DELETE FROM customers RETURNING id) SELECT count(*) FROM gone",
        ),
        function(
            "add",
            volatile,
            "INSERT INTO orders (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET status = orders.status; \
             SELECT count(*) FROM orders",
        ),
        function(
            "count",
            json!({ "volatility": "stable" }),
            "SELECT count(*) FROM blobs",
        ),
    ]);
    let ids = ids();
    let of = |labels: &[&str]| -> Vec<TableId> { labels.iter().map(|label| ids[*label]).collect() };

    assert_eq!(functions[0].writes, of(&["orders"]));
    assert_eq!(functions[0].reads, of(&["customers"]));
    assert_eq!(functions[1].writes, of(&["customers"]));
    assert!(functions[1].reads.is_empty());
    assert_eq!(functions[2].writes, of(&["orders"]));
    assert!(
        functions[2].reads.is_empty(),
        "a written table is not also a read"
    );
    assert!(functions[3].writes.is_empty());
    assert_eq!(functions[3].reads, of(&["blobs"]));
}

/// `close(order_id bigint, note text default null)`, the volatile target of most cases.
fn close() -> Value {
    function(
        "close",
        json!({ "params": [
            { "name": "order_id", "type": "bigint" },
            { "name": "note", "type": "text", "default": null }
        ]}),
        "SELECT 1::bigint",
    )
}

/// `f` with this body, beside `close` and the stable `peek`.
fn scheduling(extra: Value, sql: &str) -> Result<CheckedFunctions, FunctionError> {
    let peek = function(
        "peek",
        json!({ "volatility": "stable" }),
        "SELECT 1::bigint",
    );
    check_with(vec![function("f", extra, sql), close(), peek], &[])
}

fn later(target: &str, args: &str) -> String {
    format!("SELECT stair_util.run_later({target}, {args}, now())")
}

fn refusal(sql: &str) -> FunctionRule {
    scheduling(json!({}), sql).err().expect(sql).rule
}

const ORDER: &str = "jsonb_build_object('order_id', 1)";

#[test]
fn run_later_takes_three_arguments_and_render_appends_the_caller() {
    let sql = "SELECT stair_util.run_later('close', jsonb_build_object('order_id', id, 'note', status), \
               now() + INTERVAL '15 minutes') FROM orders; \
               SELECT CASE WHEN count(*) > 0 THEN STAIR_UTIL.Run_Later('close', \
               pg_catalog.jsonb_build_object('order_id', 2), now()) END FROM orders";
    let checked = scheduling(json!({}), sql).expect("a valid body");
    let out = checked
        .render(&relations(), &ids(), "api_role")
        .expect("rendered");

    let body = &out[0].spec.body;
    assert!(
        body.contains("now() + INTERVAL '15 minutes', 'f') FROM"),
        "{body}"
    );
    assert!(
        body.contains("jsonb_build_object('order_id', 2), now(), 'f')"),
        "{body}"
    );
    assert_eq!(out[1].spec.body, "SELECT 1::BIGINT");
}

#[test]
fn run_later_refuses_a_fourth_argument_and_anything_but_literals_for_names() {
    assert!(scheduling(json!({}), &later("'close'", ORDER)).is_ok());
    for sql in [
        "SELECT stair_util.run_later('close', jsonb_build_object('order_id', 1), now(), 'admin')"
            .to_owned(),
        "SELECT stair_util.run_later('close', jsonb_build_object('order_id', 1))".to_owned(),
        "SELECT stair_util.run_later()".to_owned(),
        "SELECT stair_util.run_later('close', jsonb_build_object('order_id', 1), run_at => now())"
            .to_owned(),
        later("status", ORDER),
        later("'clo' || 'se'", ORDER),
        later("E'close'", ORDER),
        later("'close'", "'{}'"),
        later("'close'", "to_jsonb(1)"),
        later("'close'", "jsonb_build_object('order_id', 1)::jsonb"),
        later("'close'", "jsonb_build_object(status, 1)"),
        later("'close'", "jsonb_build_object('order_id')"),
    ] {
        assert_eq!(refusal(&sql), FunctionRule::RunLaterShape, "{sql}");
    }
}

#[test]
fn run_later_needs_a_declared_volatile_target() {
    assert!(scheduling(json!({}), &later("'close'", ORDER)).is_ok());
    for target in ["nope", "peek", "Close"] {
        assert_eq!(
            refusal(&later(&format!("'{target}'"), "jsonb_build_object()")),
            FunctionRule::RunLaterTarget(target.to_owned())
        );
    }
}

#[test]
fn run_later_arguments_must_fit_the_target_parameters() {
    for args in [ORDER, "jsonb_build_object('order_id', 1, 'note', NULL)"] {
        assert!(
            scheduling(json!({}), &later("'close'", args)).is_ok(),
            "{args}"
        );
    }
    for args in [
        "jsonb_build_object()",
        "jsonb_build_object('note', 'x')",
        "jsonb_build_object('order_id', 1, 'other', 2)",
        "jsonb_build_object('Order_id', 1)",
        "jsonb_build_object('order_id', 1, 'order_id', 2)",
    ] {
        assert_eq!(
            refusal(&later("'close'", args)),
            FunctionRule::RunLaterArgs("close".to_owned()),
            "{args}"
        );
    }
}

#[test]
fn run_later_is_refused_in_a_function_that_is_not_volatile() {
    let sql = later("'close'", ORDER);
    assert!(scheduling(json!({ "volatility": "volatile" }), &sql).is_ok());
    for volatility in ["stable", "immutable"] {
        let refused = scheduling(json!({ "volatility": volatility }), &sql);
        assert_eq!(
            refused.err().expect(volatility).rule,
            FunctionRule::RunLaterInNonVolatile
        );
    }
}

/// The count of calls is a setting, which no body can reach, and the call is no `FROM` item.
#[test]
fn run_later_count_cannot_be_read_or_set_by_a_body() {
    for sql in [
        "SELECT set_config('stair.run_later_calls', '0', true)",
        "SELECT current_setting('stair.run_later_calls', true)",
        "SELECT * FROM stair_util.run_later('close', jsonb_build_object('order_id', 1), now())",
    ] {
        assert!(
            matches!(refusal(sql), FunctionRule::FunctionNotAllowed(_)),
            "{sql}"
        );
    }
    for sql in [
        "SET LOCAL stair.run_later_calls = '0'",
        "RESET stair.run_later_calls",
    ] {
        assert!(scheduling(json!({}), sql).is_err(), "{sql}");
    }
}

/// SA8: the tables of every function a function can schedule are its own.
#[test]
fn run_later_targets_add_their_tables_directly_and_through_others() {
    let call = |target: &str| {
        format!("SELECT stair_util.run_later('{target}', jsonb_build_object(), now())")
    };
    let chain = |last: &str| {
        rendered(vec![
            function(
                "a",
                json!({}),
                &format!("SELECT count(*) FROM blobs; {}", call("b")),
            ),
            function(
                "b",
                json!({}),
                &format!("SELECT count(*) FROM orders; {}", call("c")),
            ),
            function(
                "c",
                json!({}),
                &format!("UPDATE orders SET status = 'x' FROM customers; {last}"),
            ),
        ])
    };
    let ids = ids();
    let of = |labels: &[&str]| -> Vec<TableId> { labels.iter().map(|label| ids[*label]).collect() };

    let out = chain("SELECT 1::bigint");
    // `orders` is read by `b` and written by `c`: a written table is not also a read.
    assert_eq!(out[0].reads, of(&["blobs", "customers"]));
    assert_eq!(out[0].writes, of(&["orders"]));
    assert_eq!(out[1].reads, of(&["customers"]));
    assert_eq!(out[1].writes, of(&["orders"]));
    assert_eq!(out[2].reads, of(&["customers"]));
    assert_eq!(out[2].writes, of(&["orders"]));

    // A cycle of calls, and a function that schedules itself, both end.
    for last in [call("a"), call("c")] {
        let out = chain(&last);
        assert_eq!(out[0].reads, of(&["blobs", "customers"]), "{last}");
        assert_eq!(out[0].writes, of(&["orders"]), "{last}");
    }
    let out = chain(&call("a"));
    assert_eq!(out[2].reads, of(&["blobs", "customers"]));
    assert_eq!(out[2].writes, of(&["orders"]));
}
