// SPDX-License-Identifier: Apache-2.0
mod common;

use common::{Canned, Client, Fake, TOKEN, call, canned, connect, text};
use rmcp::service::ServiceError;
use serde_json::{Value, json};
use stair_mcp::catalog::TOOLS;

fn error_message(error: ServiceError) -> String {
    match error {
        ServiceError::McpError(data) => data.message.to_string(),
        other => panic!("not a protocol error: {other}"),
    }
}

/// The text between the opening and closing boundary tags.
fn inside(text: &str) -> &str {
    let open = text.match_indices("<untrusted-data-").nth(1).unwrap().0;
    let after = &text[open..];
    let start = after.find(">\n").unwrap() + 2;
    let end = after.find("\n</untrusted-data-").unwrap();
    &after[start..end]
}

#[tokio::test]
async fn v36_no_probe_at_start() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    client.list_all_tools().await.unwrap();
    assert_eq!(fake.count(), 0);
}

#[tokio::test]
async fn v12_pin_fixes_the_org() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &["--org", "acme"]).await;
    let tools = client.list_all_tools().await.unwrap();
    assert!(tools.iter().all(|t| t.name != "list_orgs"));
    for tool in &tools {
        let schema = Value::Object((*tool.input_schema).clone());
        assert!(schema["properties"].get("org").is_none(), "{}", tool.name);
        assert!(
            !schema["required"]
                .as_array()
                .is_some_and(|r| r.contains(&json!("org"))),
            "{}",
            tool.name
        );
    }
    call(&client, "get_org_config", json!({})).await.unwrap();
    assert_eq!(fake.requests()[0].path, "/v1/orgs/acme/config");
    let refused = call(&client, "get_org_config", json!({"org": "other"}))
        .await
        .err()
        .unwrap();
    assert_eq!(error_message(refused), "org is fixed by the server");
    assert_eq!(fake.count(), 1);

    let open_fake = Fake::start().await;
    let open = connect(&open_fake.url(), &[]).await;
    call(&open, "get_org_config", json!({"org": "other"}))
        .await
        .unwrap();
    assert_eq!(open_fake.requests()[0].path, "/v1/orgs/other/config");
    assert_eq!(
        open_fake.requests()[0].header("authorization"),
        Some(format!("Bearer {TOKEN}").as_str())
    );
}

#[tokio::test]
async fn v8_hidden_and_unknown_look_the_same() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &["--read-only"]).await;
    let hidden = call(
        &client,
        "apply_org_config",
        json!({"org": "a", "document": "{}", "revision": null}),
    )
    .await
    .err()
    .unwrap();
    let unknown = call(&client, "no_such_tool", json!({}))
        .await
        .err()
        .unwrap();
    assert_eq!(error_message(hidden), "tool not found");
    assert_eq!(error_message(unknown), "tool not found");
    assert_eq!(fake.count(), 0);
}

#[tokio::test]
async fn v13_and_v15_revision_picks_the_precondition() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    for name in ["plan_org_config", "apply_org_config"] {
        call(
            &client,
            name,
            json!({"org": "a", "document": "{\"x\":1}", "revision": "r7"}),
        )
        .await
        .unwrap();
        call(
            &client,
            name,
            json!({"org": "a", "document": "{\"x\":1}", "revision": null}),
        )
        .await
        .unwrap();
    }
    let missing = call(
        &client,
        "plan_org_config",
        json!({"org": "a", "document": "{}"}),
    )
    .await
    .unwrap();
    assert_eq!(missing.is_error, Some(true));
    let requests = fake.requests();
    assert_eq!(requests.len(), 4, "the refused call sent nothing");
    for (i, (method, path)) in [
        ("POST", "plan"),
        ("POST", "plan"),
        ("PUT", "config"),
        ("PUT", "config"),
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(requests[i].method, *method);
        assert_eq!(requests[i].path, format!("/v1/orgs/a/{path}"));
        assert_eq!(requests[i].body, b"{\"x\":1}");
        let (match_header, none_match) = (
            requests[i].header("if-match"),
            requests[i].header("if-none-match"),
        );
        if i % 2 == 0 {
            assert_eq!((match_header, none_match), (Some("\"r7\""), None));
        } else {
            assert_eq!((match_header, none_match), (None, Some("*")));
        }
        assert_eq!(
            requests[i].header("stair-by"),
            (i >= 2).then_some("stair-mcp")
        );
    }
}

#[tokio::test]
async fn v19_revision_line_opens_the_boundary() {
    let fake = Fake::start().await;
    fake.reply(
        "/v1/orgs/a/config",
        Canned {
            status: 200,
            headers: vec![("etag", "\"r7\"".into())],
            body: "{\"x\":1}\n".into(),
        },
    );
    let client = connect(&fake.url(), &[]).await;
    let result = call(&client, "get_org_config", json!({"org": "a"}))
        .await
        .unwrap();
    let text = text(&result);
    assert_eq!(inside(&text), "revision: r7\n{\"x\":1}\n");
    assert!(!text[..text.find("Below is").unwrap()].contains("revision"));
}

#[tokio::test]
async fn v20_no_retry_and_no_generated_key() {
    let fake = Fake::start().await;
    fake.reply(
        "/v1/orgs/a/tables/t",
        canned(
            503,
            r#"{"code":"unavailable","retryable":"yes","retry_after_ms":5}"#,
        ),
    );
    let client = connect(&fake.url(), &[]).await;
    let result = call(
        &client,
        "insert_rows",
        json!({"org": "a", "table": "t", "rows": {"a": 1}}),
    )
    .await
    .unwrap();
    assert_eq!(result.is_error, Some(true));
    assert!(
        text(&result)
            .starts_with("status: 503\ncode: unavailable\nretryable: yes\nretry_after_ms: 5\n")
    );
    assert_eq!(fake.count(), 1);
    assert_eq!(fake.requests()[0].header("idempotency-key"), None);
    call(
        &client,
        "insert_rows",
        json!({"org": "a", "table": "t", "rows": [{"a": 1}], "idempotency_key": "k1"}),
    )
    .await
    .unwrap();
    assert_eq!(fake.requests()[1].header("idempotency-key"), Some("k1"));
}

#[tokio::test]
async fn v21_redirect_is_a_reply() {
    let fake = Fake::start().await;
    let target = format!("{}/elsewhere", fake.url());
    fake.reply(
        "/v1/orgs/a/tables",
        Canned {
            status: 302,
            headers: vec![("location", target)],
            body: String::new(),
        },
    );
    let client = connect(&fake.url(), &[]).await;
    let result = call(&client, "list_tables", json!({"org": "a"}))
        .await
        .unwrap();
    assert!(text(&result).starts_with("status: 302"));
    assert_eq!(fake.count(), 1);
}

#[tokio::test]
async fn v24_url_prefix_is_kept() {
    let fake = Fake::start().await;
    let client = connect(&format!("{}/prefix", fake.url()), &[]).await;
    call(&client, "list_orgs", json!({})).await.unwrap();
    assert_eq!(fake.requests()[0].path, "/prefix/v1/orgs");
}

#[tokio::test]
async fn v25_list_tables_builds_its_query() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    call(
        &client,
        "list_tables",
        json!({"org": "a", "limit": 5, "offset": 10}),
    )
    .await
    .unwrap();
    call(&client, "list_tables", json!({"org": "a"}))
        .await
        .unwrap();
    let refused = call(&client, "list_tables", json!({"org": "a", "query": "x=1"}))
        .await
        .unwrap();
    assert_eq!(refused.is_error, Some(true));
    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].query.as_deref(), Some("limit=5&offset=10"));
    assert_eq!(requests[1].query, None);
}

#[tokio::test]
async fn va4_whoami_and_list_functions_read_their_routes() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    let tools = client.list_all_tools().await.unwrap();
    for name in ["whoami", "list_functions"] {
        let tool = tools.iter().find(|t| t.name == name).expect(name);
        let hints = tool.annotations.as_ref().expect("annotations");
        assert_eq!(hints.read_only_hint, Some(true), "{name}");
    }
    call(&client, "whoami", json!({"org": "a"})).await.unwrap();
    call(&client, "list_functions", json!({"org": "a", "limit": 3}))
        .await
        .unwrap();
    {
        let requests = fake.requests();
        assert_eq!(
            (requests[0].method.as_str(), requests[0].path.as_str()),
            ("GET", "/v1/orgs/a/whoami")
        );
        assert_eq!(
            (requests[1].method.as_str(), requests[1].path.as_str()),
            ("GET", "/v1/orgs/a/functions")
        );
        assert_eq!(requests[1].query.as_deref(), Some("limit=3"));
    }
    let read_only = connect(&fake.url(), &["--read-only"]).await;
    let names: Vec<String> = read_only
        .list_all_tools()
        .await
        .unwrap()
        .iter()
        .map(|t| t.name.to_string())
        .collect();
    assert!(names.iter().any(|n| n == "whoami") && names.iter().any(|n| n == "list_functions"));
}

#[tokio::test]
async fn va6_explain_sql_sends_a_plain_explain() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    call(
        &client,
        "explain_sql",
        json!({"org": "a", "statement": "SELECT * FROM t WHERE a = :a", "parameters": [{"name": "a", "value": "1", "type": "int"}]}),
    )
    .await
    .unwrap();
    let requests = fake.requests();
    assert_eq!(
        (requests[0].method.as_str(), requests[0].path.as_str()),
        ("POST", "/v1/orgs/a/statements")
    );
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["statement"], "EXPLAIN SELECT * FROM t WHERE a = :a");
    assert!(!body["statement"].as_str().unwrap().contains("ANALYZE"));
    assert_eq!(body["parameters"][0]["name"], "a");
    assert!(body.get("row_limit").is_none());
}

#[tokio::test]
async fn va12_declare_table_is_opt_in_and_posts_one_entry() {
    let fake = Fake::start().await;
    let default = connect(&fake.url(), &[]).await;
    let names: Vec<String> = default
        .list_all_tools()
        .await
        .unwrap()
        .iter()
        .map(|t| t.name.to_string())
        .collect();
    assert!(!names.iter().any(|n| n == "declare_table"));
    let schema = connect(&fake.url(), &["--features", "schema"]).await;
    let tools = schema.list_all_tools().await.unwrap();
    let names: Vec<&str> = tools.iter().map(|t| &*t.name).collect();
    assert_eq!(names, ["declare_table"]);
    let hints = tools[0].annotations.as_ref().unwrap();
    assert_eq!(
        (hints.read_only_hint, hints.destructive_hint),
        (Some(false), Some(false))
    );
    call(
        &schema,
        "declare_table",
        json!({"org": "a", "dataset": "agent_x", "label": "notes",
               "table": {"kind": "operational", "columns": [{"name": "id", "type": "text"}]}}),
    )
    .await
    .unwrap();
    call(
        &schema,
        "declare_table",
        json!({"org": "a", "dataset": "agent_x", "label": "notes", "dry_run": false,
               "table": {"kind": "operational"}}),
    )
    .await
    .unwrap();
    let requests = fake.requests();
    assert_eq!(
        (requests[0].method.as_str(), requests[0].path.as_str()),
        ("POST", "/v1/orgs/a/datasets/agent_x/tables")
    );
    assert_eq!(requests[0].header("stair-by"), Some("stair-mcp"));
    let first: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(first["label"], "notes");
    assert!(first["table"].get("dataset").is_none());
    assert!(first.get("dry_run").is_none());
    let second: Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(second["dry_run"], false);
}

#[tokio::test]
async fn v26_run_sql_omits_absent_fields() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    call(
        &client,
        "run_sql",
        json!({"org": "a", "statement": "select 1"}),
    )
    .await
    .unwrap();
    call(
        &client,
        "run_sql",
        json!({"org": "a", "statement": "select $1", "parameters": [1], "row_limit": 10}),
    )
    .await
    .unwrap();
    let requests = fake.requests();
    let first: Value = serde_json::from_slice(&requests[0].body).unwrap();
    let second: Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(first, json!({"statement": "select 1"}));
    assert_eq!(
        second,
        json!({"statement": "select $1", "parameters": [1], "row_limit": 10})
    );
}

#[tokio::test]
async fn v27_call_function_posts() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    call(&client, "call_function", json!({"org": "a", "name": "f"}))
        .await
        .unwrap();
    call(
        &client,
        "call_function",
        json!({"org": "a", "name": "f", "args": {"a": 1}, "query": "select=x"}),
    )
    .await
    .unwrap();
    let requests = fake.requests();
    assert_eq!(
        (requests[0].method.as_str(), requests[0].path.as_str()),
        ("POST", "/v1/orgs/a/functions/f")
    );
    assert_eq!(requests[0].body, b"{}");
    assert_eq!(requests[1].body, b"{\"a\":1}");
    assert_eq!(requests[1].query.as_deref(), Some("select=x"));
    assert_eq!(requests[0].header("idempotency-key"), None);
}

#[tokio::test]
async fn va5_call_function_sends_its_idempotency_key() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    for _ in 0..2 {
        call(
            &client,
            "call_function",
            json!({"org": "a", "name": "f", "idempotency_key": "k7"}),
        )
        .await
        .unwrap();
    }
    let refused = call(
        &client,
        "call_function",
        json!({"org": "a", "name": "f", "idempotency_key": "a\nb"}),
    )
    .await
    .unwrap();
    assert_eq!(refused.is_error, Some(true));
    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        assert_eq!(request.header("idempotency-key"), Some("k7"));
    }
}

#[tokio::test]
async fn pipeline_run_tools_call_the_run_routes() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    call(&client, "list_schedules", json!({"org": "a"}))
        .await
        .unwrap();
    call(&client, "list_runs", json!({"org": "a"}))
        .await
        .unwrap();
    call(
        &client,
        "list_runs",
        json!({"org": "a", "status": "failed", "pipeline": "a&b", "limit": 5}),
    )
    .await
    .unwrap();
    call(&client, "get_run", json!({"org": "a", "id": "r1"}))
        .await
        .unwrap();
    call(&client, "cancel_run", json!({"org": "a", "id": "r1"}))
        .await
        .unwrap();
    let escaped = call(&client, "get_run", json!({"org": "a", "id": ".."}))
        .await
        .unwrap();
    assert_eq!(escaped.is_error, Some(true));
    {
        let requests = fake.requests();
        let seen: Vec<(&str, &str, Option<&str>)> = requests
            .iter()
            .map(|r| (r.method.as_str(), r.path.as_str(), r.query.as_deref()))
            .collect();
        assert_eq!(
            seen,
            [
                ("GET", "/v1/orgs/a/schedules", None),
                ("GET", "/v1/orgs/a/runs", None),
                (
                    "GET",
                    "/v1/orgs/a/runs",
                    Some("status=failed&pipeline=a%26b&limit=5")
                ),
                ("GET", "/v1/orgs/a/runs/r1", None),
                ("POST", "/v1/orgs/a/runs/r1/cancel", None),
            ]
        );
    }
    let read_only = connect(&fake.url(), &["--read-only"]).await;
    let tools = read_only.list_all_tools().await.unwrap();
    assert!(tools.iter().any(|t| t.name == "get_run"));
    assert!(tools.iter().all(|t| t.name != "cancel_run"));
}

const ALL_GROUPS: &str = "orgs,tables,files,destructive,schema,sources";

fn minimal(name: &str) -> Value {
    let doc = json!({"org": "a", "document": "{}", "revision": null});
    match name {
        "list_orgs" | "get_org_document_schema" => json!({}),
        "get_org_config" | "get_org_state" => json!({"org": "a"}),
        "plan_org_config" | "apply_org_config" => doc,
        "list_tables" | "whoami" | "list_functions" => json!({"org": "a"}),
        "describe_table" | "read_rows" => json!({"org": "a", "table": "t"}),
        "insert_rows" | "upsert_rows" => json!({"org": "a", "table": "t", "rows": {"a": 1}}),
        "update_rows" => json!({"org": "a", "table": "t", "query": "a=eq.1", "set": {"a": 2}}),
        "delete_rows" => json!({"org": "a", "table": "t", "query": "a=eq.1"}),
        "run_sql" | "explain_sql" => json!({"org": "a", "statement": "select 1"}),
        "call_function" => json!({"org": "a", "name": "f"}),
        "list_schedules" | "list_runs" => json!({"org": "a"}),
        "get_run" | "cancel_run" => json!({"org": "a", "id": "r1"}),
        "declare_table" => {
            json!({"org": "a", "dataset": "agent_x", "label": "t", "table": {"kind": "operational"}})
        }
        "list_connectors" | "list_sources" => json!({"org": "a"}),
        "get_source" | "delete_source" | "run_source" => json!({"org": "a", "name": "s"}),
        "preview_source" => json!({"org": "a", "connector": "c", "settings": {}}),
        "create_source" => json!({"org": "a", "name": "s", "connector": "c", "settings": {},
               "table": {"dataset": "agent_x", "label": "t", "kind": "operational"},
               "schedule": {"every_minutes": 60}}),
        "update_source" => json!({"org": "a", "name": "s"}),
        "list_files" => json!({"org": "a"}),
        "download_file" | "delete_file" => json!({"org": "a", "path": "p"}),
        "upload_file" => {
            json!({"org": "a", "path": "p", "content_type": "text/plain", "content_base64": "aGk="})
        }
        "register_upload" => json!({"org": "a", "upload_id": "u"}),
        "retire_table" | "purge_table" => json!({"org": "a", "label": "t", "table_id": "id1"}),
        "delete_org" | "destroy_org" => json!({"org": "a"}),
        other => panic!("no minimal input for {other}"),
    }
}

#[tokio::test]
async fn v28_every_row_is_callable() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &["--features", ALL_GROUPS]).await;
    let listed = client.list_all_tools().await.unwrap();
    for row in TOOLS
        .iter()
        .filter(|row| listed.iter().any(|t| t.name == row.name))
    {
        let result = call(&client, row.name, minimal(row.name)).await;
        assert!(
            result.is_ok(),
            "{} answered {:?}",
            row.name,
            result.err().map(error_message)
        );
    }
    assert_eq!(listed.len(), TOOLS.len());
}

/// P13.6 V49: the hosted server drops `apply_org_config`; the stdio server still offers it.
#[tokio::test]
async fn v49_stdio_keeps_apply_org_config() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &[]).await;
    let listed = client.list_all_tools().await.unwrap();
    assert!(listed.iter().any(|t| t.name == "apply_org_config"));
    assert!(stair_mcp::catalog::NOT_HOSTED.contains(&"apply_org_config"));
}

#[test]
fn v41_start_without_url_exits_2() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_stair-mcp"))
        .env_remove("STAIR_URL")
        .env("STAIR_TOKEN", "t")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("STAIR_URL is not set"));
    assert!(output.stdout.is_empty());
}

const FILE_TOOLS: [&str; 5] = [
    "list_files",
    "download_file",
    "upload_file",
    "register_upload",
    "delete_file",
];
const DESTRUCTIVE_TOOLS: [&str; 4] = ["retire_table", "purge_table", "delete_org", "destroy_org"];

#[tokio::test]
async fn v36_and_v35_groups_are_opt_in() {
    let fake = Fake::start().await;
    let default = connect(&fake.url(), &[]).await;
    let names: Vec<String> = default
        .list_all_tools()
        .await
        .unwrap()
        .iter()
        .map(|t| t.name.to_string())
        .collect();
    for hidden in FILE_TOOLS.iter().chain(&DESTRUCTIVE_TOOLS) {
        assert!(!names.iter().any(|n| n == hidden), "{hidden}");
    }
    let files = connect(&fake.url(), &["--features", "files"]).await;
    let names: Vec<String> = files
        .list_all_tools()
        .await
        .unwrap()
        .iter()
        .map(|t| t.name.to_string())
        .collect();
    assert_eq!(names, FILE_TOOLS);
}

#[tokio::test]
async fn v35_and_v15_destructive_requests() {
    let fake = Fake::start().await;
    let client = connect(&fake.url(), &["--features", "destructive"]).await;
    for name in DESTRUCTIVE_TOOLS {
        call(&client, name, minimal(name)).await.unwrap();
    }
    let requests = fake.requests();
    let seen: Vec<(&str, &str)> = requests
        .iter()
        .map(|r| (r.method.as_str(), r.path.as_str()))
        .collect();
    assert_eq!(
        seen,
        [
            ("POST", "/v1/orgs/a/tables/t/retire"),
            ("POST", "/v1/orgs/a/tables/t/purge"),
            ("DELETE", "/v1/orgs/a"),
            ("POST", "/v1/orgs/a/destroy"),
        ]
    );
    assert_eq!(requests[0].body, b"{\"table_id\":\"id1\"}");
    assert_eq!(requests[1].body, b"{\"table_id\":\"id1\"}");
    for request in requests.iter() {
        assert_eq!(request.header("stair-by"), Some("stair-mcp"));
    }
}

fn signed(fake: &Fake, path: &str) -> Value {
    json!({
        "method": "PUT",
        "url": format!("{}{path}", fake.url()),
        "headers": {"content-length": "5", "if-none-match": "*", "x-amz-meta": "m"},
        "expires_at": "2030-01-01T00:00:00Z",
    })
}

fn upload_args(content: &str) -> Value {
    json!({"org": "a", "path": "p.txt", "content_type": "text/plain", "content_base64": content})
}

/// `hello` base64.
const HELLO: &str = "aGVsbG8=";
const HELLO_SHA: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";

fn issue_reply(fake: &Fake) {
    let body = json!({"upload_id": "u1", "url": signed(fake, "/s3/put")});
    fake.reply("/v1/orgs/a/files/uploads", canned(201, &body.to_string()));
}

#[tokio::test]
async fn v29_and_v22_inline_upload_sequence() {
    let fake = Fake::start().await;
    issue_reply(&fake);
    let client = connect(&fake.url(), &["--features", "files"]).await;
    let result = call(&client, "upload_file", upload_args(HELLO))
        .await
        .unwrap();
    let text = text(&result);
    assert_eq!(result.is_error, Some(false));
    assert!(inside(&text).starts_with("step: register\n"), "{text}");
    let requests = fake.requests();
    let seen: Vec<(&str, &str)> = requests
        .iter()
        .map(|r| (r.method.as_str(), r.path.as_str()))
        .collect();
    assert_eq!(
        seen,
        [
            ("POST", "/v1/orgs/a/files/uploads"),
            ("PUT", "/s3/put"),
            ("POST", "/v1/orgs/a/files/uploads/u1/register"),
        ]
    );
    let issue: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(issue["size"], 5);
    assert_eq!(issue["sha256"], HELLO_SHA);
    assert_eq!(requests[1].body, b"hello");
    assert_eq!(requests[1].header("authorization"), None);
    assert_eq!(requests[1].header("if-none-match"), Some("*"));
    assert_eq!(requests[1].header("x-amz-meta"), Some("m"));
    let bearer = format!("Bearer {TOKEN}");
    assert_eq!(requests[0].header("authorization"), Some(bearer.as_str()));
    assert_eq!(requests[2].header("authorization"), Some(bearer.as_str()));
}

#[tokio::test]
async fn v30_refusals_send_nothing() {
    let fake = Fake::start().await;
    let mut issued = signed(&fake, "/s3/put");
    issued["headers"]["content-length"] = json!("4");
    let body = json!({"upload_id": "u1", "url": issued});
    fake.reply("/v1/orgs/a/files/uploads", canned(201, &body.to_string()));
    let client = connect(
        &fake.url(),
        &["--features", "files", "--inline-max-bytes", "4"],
    )
    .await;
    let refused = |args: Value| {
        let client = &client;
        async move {
            let result = call(client, "upload_file", args).await.unwrap();
            assert_eq!(result.is_error, Some(true));
        }
    };
    refused(upload_args(HELLO)).await;
    refused(upload_args("!!not base64")).await;
    refused(json!({"org": "a", "path": "p", "content_type": "t"})).await;
    refused(json!({"org": "a", "path": "p", "content_type": "t", "content_base64": "aGk=", "size": 2, "sha256": HELLO_SHA})).await;
    assert_eq!(fake.count(), 0);
    let ok = call(&client, "upload_file", upload_args("aGVsbA=="))
        .await
        .unwrap();
    assert_eq!(ok.is_error, Some(false));
    assert_eq!(fake.count(), 3);
}

#[tokio::test]
async fn v31_failed_step_stops_the_sequence() {
    let fake = Fake::start().await;
    fake.reply(
        "/v1/orgs/a/files/uploads",
        canned(409, r#"{"code":"conflict"}"#),
    );
    let client = connect(&fake.url(), &["--features", "files"]).await;
    let result = call(&client, "upload_file", upload_args(HELLO))
        .await
        .unwrap();
    assert!(inside(&text(&result)).starts_with("step: issue\n"));
    assert_eq!(fake.count(), 1);

    let fake = Fake::start().await;
    issue_reply(&fake);
    fake.reply("/s3/put", canned(403, "denied"));
    let client = connect(&fake.url(), &["--features", "files"]).await;
    let result = call(&client, "upload_file", upload_args(HELLO))
        .await
        .unwrap();
    let text = text(&result);
    assert!(inside(&text).starts_with("step: put\n"), "{text}");
    assert!(text.starts_with("status: 403"));
    assert_eq!(fake.count(), 2);
}

#[tokio::test]
async fn v32_url_mode_issues_only_and_register_is_reachable() {
    let fake = Fake::start().await;
    issue_reply(&fake);
    let client = connect(&fake.url(), &["--features", "files"]).await;
    let args =
        json!({"org": "a", "path": "p", "content_type": "t", "size": 5, "sha256": HELLO_SHA});
    let result = call(&client, "upload_file", args).await.unwrap();
    assert!(inside(&text(&result)).contains("\"upload_id\""));
    assert_eq!(fake.count(), 1);
    call(
        &client,
        "register_upload",
        json!({"org": "a", "upload_id": "u1"}),
    )
    .await
    .unwrap();
    let requests = fake.requests();
    assert_eq!(requests[1].method, "POST");
    assert_eq!(requests[1].path, "/v1/orgs/a/files/uploads/u1/register");
}

fn download_reply(fake: &Fake, object: &str) {
    let body = json!({
        "method": "GET",
        "url": format!("{}{object}", fake.url()),
        "headers": {},
        "expires_at": "2030-01-01T00:00:00Z",
    });
    fake.reply("/v1/orgs/a/files/download", canned(200, &body.to_string()));
}

fn typed(content_type: &str, body: &[u8]) -> Canned {
    Canned {
        status: 200,
        headers: vec![("content-type", content_type.to_owned())],
        body: String::from_utf8_lossy(body).into_owned(),
    }
}

async fn download(client: &Client) -> String {
    let result = call(client, "download_file", json!({"org": "a", "path": "p"}))
        .await
        .unwrap();
    text(&result)
}

#[tokio::test]
async fn v33_download_cap() {
    let fake = Fake::start().await;
    download_reply(&fake, "/s3/obj");
    let client = connect(
        &fake.url(),
        &["--features", "files", "--inline-max-bytes", "4"],
    )
    .await;
    fake.reply("/s3/obj", typed("text/plain", b"abcd"));
    let text4 = download(&client).await;
    assert!(
        inside(&text4).contains("\"delivery\":\"inline\""),
        "{text4}"
    );
    fake.reply("/s3/obj", typed("text/plain", b"abcde"));
    let text5 = download(&client).await;
    assert!(inside(&text5).contains("\"delivery\":\"url\""), "{text5}");
    assert!(inside(&text5).contains("/s3/obj"));
    fake.stream("/s3/obj", "text/plain", b"abcde");
    let streamed = download(&client).await;
    assert!(
        inside(&streamed).contains("\"delivery\":\"url\""),
        "{streamed}"
    );
    let outside = &streamed[..streamed.find("Below is").unwrap()];
    assert!(!outside.contains("delivery"));
}

#[tokio::test]
async fn v34_download_encoding() {
    let fake = Fake::start().await;
    download_reply(&fake, "/s3/obj");
    let client = connect(&fake.url(), &["--features", "files"]).await;
    for (content_type, body, encoding) in [
        ("text/plain", "hi", "utf8"),
        ("application/octet-stream", "hi", "base64"),
        ("application/vnd.x+json", "{}", "utf8"),
    ] {
        fake.reply("/s3/obj", typed(content_type, body.as_bytes()));
        let text = download(&client).await;
        assert!(
            inside(&text).contains(&format!("\"encoding\":\"{encoding}\"")),
            "{content_type}: {text}"
        );
    }
    fake.stream("/s3/obj", "text/plain", &[0xff]);
    assert!(inside(&download(&client).await).contains("\"encoding\":\"base64\""));
}

#[tokio::test]
async fn v22_presigned_redirect_is_a_reply() {
    let fake = Fake::start().await;
    issue_reply(&fake);
    fake.reply(
        "/s3/put",
        Canned {
            status: 302,
            headers: vec![("location", format!("{}/elsewhere", fake.url()))],
            body: String::new(),
        },
    );
    let client = connect(&fake.url(), &["--features", "files"]).await;
    let result = call(&client, "upload_file", upload_args(HELLO))
        .await
        .unwrap();
    let text = text(&result);
    assert!(text.starts_with("status: 302"), "{text}");
    assert!(inside(&text).starts_with("step: put\n"));
    assert_eq!(fake.count(), 2, "no second request to the redirect target");
}
