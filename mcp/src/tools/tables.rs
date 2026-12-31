// SPDX-License-Identifier: Apache-2.0
//! The `tables` group: REST design § 3.6 plus `run_sql` and `call_function` (D3, PD8).

use futures::future::BoxFuture;
use reqwest::Method;
use rmcp::model::{CallToolResult, JsonObject};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{Request, forward};
use crate::catalog::Ctx;

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListTables {
    pub org: String,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DescribeTable {
    pub org: String,
    pub table: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReadRows {
    pub org: String,
    pub table: String,
    pub query: Option<String>,
    pub stair_token: Option<String>,
    pub schema_revision: Option<String>,
}

/// `insert_rows` and `upsert_rows`.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WriteRows {
    pub org: String,
    pub table: String,
    /// One row object or an array of row objects.
    pub rows: Value,
    pub query: Option<String>,
    pub return_rows: Option<bool>,
    pub idempotency_key: Option<String>,
    pub stair_token: Option<String>,
    pub schema_revision: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateRows {
    pub org: String,
    pub table: String,
    pub query: String,
    pub set: Map<String, Value>,
    pub return_rows: Option<bool>,
    pub idempotency_key: Option<String>,
    pub stair_token: Option<String>,
    pub schema_revision: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteRows {
    pub org: String,
    pub table: String,
    pub query: String,
    pub return_rows: Option<bool>,
    pub idempotency_key: Option<String>,
    pub stair_token: Option<String>,
    pub schema_revision: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunSql {
    pub org: String,
    pub statement: String,
    pub parameters: Option<Vec<Value>>,
    pub row_limit: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Whoami {
    pub org: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListFunctions {
    pub org: String,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExplainSql {
    pub org: String,
    /// One read-only `SELECT`, as `run_sql` takes it, without `EXPLAIN`.
    pub statement: String,
    pub parameters: Option<Vec<Value>>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeclareTable {
    pub org: String,
    /// The dataset the table goes in. It starts with `agent_`, and the caller needs `creator`
    /// on it (or on the org) unless it is an org admin.
    pub dataset: String,
    /// The new table's label.
    pub label: String,
    /// One `tables` entry of the org document. Its `dataset` is taken from `dataset` above:
    /// leave it out, or give the same name.
    pub table: Map<String, Value>,
    /// Absent means `true`: the reply is the plan and nothing is created.
    pub dry_run: Option<bool>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CallFunction {
    pub org: String,
    pub name: String,
    pub args: Option<Map<String, Value>>,
    pub query: Option<String>,
    /// Sent as `Idempotency-Key`: a repeat with the same key and arguments replays the first
    /// result of a function that writes (P12.32 D-SF6).
    pub idempotency_key: Option<String>,
}

fn table_request<'a>(method: Method, org: &'a str, table: &'a str) -> Request {
    Request::new(method, ["v1", "orgs", org, "tables", table])
}

/// The headers § 3.6 maps from the optional inputs; `prefer` holds the extra `Prefer` terms.
fn data_headers(
    request: Request,
    prefer: &[&str],
    keys: [Option<&str>; 3],
) -> Result<Request, CallToolResult> {
    let [idempotency_key, stair_token, schema_revision] = keys;
    let request = if prefer.is_empty() {
        request
    } else {
        request.header("prefer", &prefer.join(", "))?
    };
    request
        .optional_header("idempotency-key", idempotency_key)?
        .optional_header("stair-token", stair_token)?
        .optional_header("stair-schema-revision", schema_revision)
}

fn return_rows(wanted: Option<bool>) -> Option<&'static str> {
    wanted.unwrap_or(false).then_some("return=representation")
}

/// `limit` and `offset` as a query string, or `None` when neither is set.
fn page_query(limit: Option<u64>, offset: Option<u64>) -> Option<String> {
    let terms: Vec<String> = [("limit", limit), ("offset", offset)]
        .into_iter()
        .filter_map(|(name, value)| value.map(|n| format!("{name}={n}")))
        .collect();
    (!terms.is_empty()).then(|| terms.join("&"))
}

pub fn list_tables(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: ListTables| {
        Ok(
            Request::new(Method::GET, ["v1", "orgs", &input.org, "tables"])
                .query(page_query(input.limit, input.offset)),
        )
    })
}

/// `GET /v1/orgs/{org}/whoami` (P16.3 A2): the caller as the org's authority sees it.
pub fn whoami(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: Whoami| {
        Ok(Request::new(
            Method::GET,
            ["v1", "orgs", &input.org, "whoami"],
        ))
    })
}

/// `GET /v1/orgs/{org}/functions` (P16.3 A2): the functions the caller may call now.
pub fn list_functions(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: ListFunctions| {
        Ok(
            Request::new(Method::GET, ["v1", "orgs", &input.org, "functions"])
                .query(page_query(input.limit, input.offset)),
        )
    })
}

pub fn describe_table(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: DescribeTable| {
        Ok(Request::new(
            Method::GET,
            ["v1", "orgs", &input.org, "tables", &input.table, "describe"],
        ))
    })
}

pub fn read_rows(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: ReadRows| {
        let request =
            table_request(Method::GET, &input.org, &input.table).query(input.query.clone());
        data_headers(
            request,
            &[],
            [
                None,
                input.stair_token.as_deref(),
                input.schema_revision.as_deref(),
            ],
        )
    })
}

fn write_rows(
    input: WriteRows,
    extra_prefer: Option<&'static str>,
) -> Result<Request, CallToolResult> {
    let request = table_request(Method::POST, &input.org, &input.table)
        .query(input.query.clone())
        .json(&input.rows);
    let prefer: Vec<&str> = return_rows(input.return_rows)
        .into_iter()
        .chain(extra_prefer)
        .collect();
    let keys = [
        input.idempotency_key.as_deref(),
        input.stair_token.as_deref(),
        input.schema_revision.as_deref(),
    ];
    data_headers(request, &prefer, keys)
}

pub fn insert_rows(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: WriteRows| write_rows(input, None))
}

pub fn upsert_rows(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: WriteRows| {
        write_rows(input, Some("resolution=merge-duplicates"))
    })
}

pub fn update_rows(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: UpdateRows| {
        let request = table_request(Method::PATCH, &input.org, &input.table)
            .query(Some(input.query.clone()))
            .json(&Value::Object(input.set.clone()));
        let keys = [
            input.idempotency_key.as_deref(),
            input.stair_token.as_deref(),
            input.schema_revision.as_deref(),
        ];
        data_headers(
            request,
            &return_rows(input.return_rows)
                .into_iter()
                .collect::<Vec<_>>(),
            keys,
        )
    })
}

pub fn delete_rows(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: DeleteRows| {
        let request = table_request(Method::DELETE, &input.org, &input.table)
            .query(Some(input.query.clone()));
        let keys = [
            input.idempotency_key.as_deref(),
            input.stair_token.as_deref(),
            input.schema_revision.as_deref(),
        ];
        data_headers(
            request,
            &return_rows(input.return_rows)
                .into_iter()
                .collect::<Vec<_>>(),
            keys,
        )
    })
}

/// `parameters` and `row_limit` are sent only when present: the Table API refuses `null` (`statements.rs:99-106`).
pub fn run_sql(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: RunSql| {
        let mut body = json!({ "statement": input.statement });
        if let Some(parameters) = input.parameters {
            body["parameters"] = Value::Array(parameters);
        }
        if let Some(row_limit) = input.row_limit {
            body["row_limit"] = json!(row_limit);
        }
        Ok(Request::new(Method::POST, ["v1", "orgs", &input.org, "statements"]).json(&body))
    })
}

/// `run_sql` with `EXPLAIN ` in front (P16.3 A7). The statement route validates the whole text:
/// it accepts a plain `EXPLAIN` of one `SELECT` over Operational tables and refuses `ANALYZE`,
/// so the plan is computed and the query never runs.
pub fn explain_sql(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: ExplainSql| {
        let mut body = json!({ "statement": format!("EXPLAIN {}", input.statement) });
        if let Some(parameters) = input.parameters {
            body["parameters"] = Value::Array(parameters);
        }
        Ok(Request::new(Method::POST, ["v1", "orgs", &input.org, "statements"]).json(&body))
    })
}

/// `POST /v1/orgs/{org}/datasets/{dataset}/tables` (P16.3 A5, A6): one new table through the
/// apply door.
pub fn declare_table(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: DeclareTable| {
        let mut body = json!({ "label": input.label, "table": Value::Object(input.table) });
        if let Some(dry_run) = input.dry_run {
            body["dry_run"] = json!(dry_run);
        }
        Request::new(
            Method::POST,
            [
                "v1",
                "orgs",
                &input.org,
                "datasets",
                &input.dataset,
                "tables",
            ],
        )
        .json(&body)
        .header("stair-by", "stair-mcp")
    })
}

/// Always `POST`: it works for every volatility, and the server never reads one (PD8).
pub fn call_function(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: CallFunction| {
        let body = Value::Object(input.args.unwrap_or_default());
        Request::new(
            Method::POST,
            ["v1", "orgs", &input.org, "functions", &input.name],
        )
        .query(input.query)
        .json(&body)
        .optional_header("idempotency-key", input.idempotency_key.as_deref())
    })
}
