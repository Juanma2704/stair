// SPDX-License-Identifier: Apache-2.0
//! The run routes (P12.46 SA10). Org admin or `writer`; a delegated token is refused, so the
//! hosted server offers none of these (`catalog::NOT_HOSTED`).

use futures::future::BoxFuture;
use reqwest::Method;
use rmcp::model::{CallToolResult, JsonObject};
use schemars::JsonSchema;
use serde::Deserialize;

use super::orgs::OrgInput;
use super::{Request, forward};
use crate::catalog::Ctx;

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListRuns {
    pub org: String,
    /// `function` or `pipeline`.
    pub kind: Option<String>,
    /// `pending`, `running`, `success`, `failed`, `canceled` or `refused`.
    pub status: Option<String>,
    pub function: Option<String>,
    pub pipeline: Option<String>,
    pub view: Option<String>,
    pub schedule: Option<String>,
    /// ISO 8601 or microseconds since 1970.
    pub since: Option<String>,
    /// ISO 8601 or microseconds since 1970.
    pub until: Option<String>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

impl ListRuns {
    fn query(&self) -> Option<String> {
        let limit = self.limit.map(|limit| limit.to_string());
        let offset = self.offset.map(|offset| offset.to_string());
        let mut query = form_urlencoded::Serializer::new(String::new());
        for (key, value) in [
            ("kind", &self.kind),
            ("status", &self.status),
            ("function", &self.function),
            ("pipeline", &self.pipeline),
            ("view", &self.view),
            ("schedule", &self.schedule),
            ("since", &self.since),
            ("until", &self.until),
            ("limit", &limit),
            ("offset", &offset),
        ] {
            if let Some(value) = value {
                query.append_pair(key, value);
            }
        }
        Some(query.finish()).filter(|query| !query.is_empty())
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunId {
    pub org: String,
    /// The run's id, as `list_runs` shows it.
    pub id: String,
}

pub fn list_schedules(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: OrgInput| {
        Ok(Request::new(
            Method::GET,
            ["v1", "orgs", &input.org, "schedules"],
        ))
    })
}

pub fn list_runs(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: ListRuns| {
        let query = input.query();
        Ok(Request::new(Method::GET, ["v1", "orgs", &input.org, "runs"]).query(query))
    })
}

pub fn get_run(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: RunId| {
        Ok(Request::new(
            Method::GET,
            ["v1", "orgs", &input.org, "runs", &input.id],
        ))
    })
}

pub fn cancel_run(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: RunId| {
        Ok(Request::new(
            Method::POST,
            ["v1", "orgs", &input.org, "runs", &input.id, "cancel"],
        ))
    })
}
