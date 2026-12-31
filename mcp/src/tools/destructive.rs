// SPDX-License-Identifier: Apache-2.0
//! The `destructive` group: retire, purge, delete and destroy (D3, D5). No reply body is parsed.

use futures::future::BoxFuture;
use reqwest::Method;
use rmcp::model::{CallToolResult, JsonObject};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

use super::orgs::OrgInput;
use super::{Request, forward};
use crate::catalog::Ctx;

const STAIR_BY: &str = "stair-mcp";

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableAction {
    pub org: String,
    pub label: String,
    pub table_id: String,
}

fn table_action<'a>(
    ctx: &'a Ctx,
    args: JsonObject,
    action: &'static str,
) -> BoxFuture<'a, CallToolResult> {
    forward(ctx, args, move |input: TableAction| {
        Request::new(
            Method::POST,
            ["v1", "orgs", &input.org, "tables", &input.label, action],
        )
        .json(&json!({ "table_id": input.table_id }))
        .header("stair-by", STAIR_BY)
    })
}

pub fn retire_table(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    table_action(ctx, args, "retire")
}

pub fn purge_table(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    table_action(ctx, args, "purge")
}

pub fn delete_org(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: OrgInput| {
        Request::new(Method::DELETE, ["v1", "orgs", &input.org]).header("stair-by", STAIR_BY)
    })
}

pub fn destroy_org(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: OrgInput| {
        Request::new(Method::POST, ["v1", "orgs", &input.org, "destroy"])
            .header("stair-by", STAIR_BY)
    })
}
