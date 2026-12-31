// SPDX-License-Identifier: Apache-2.0
//! Connector sources (P14.6): one request each to the Table API's forward to the integration layer's source API,
//! `/v1/orgs/{org}/sources`. The read tools sit in `tables`, the writing tools in the opt-in
//! `sources` group. No tool reaches `…/sources/allowances`: an allowance is a person's to write
//! (O1), and a source name is checked here, so a name can never point a write at that path.

use futures::future::BoxFuture;
use reqwest::Method;
use rmcp::model::{CallToolResult, JsonObject};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{Request, decode};
use crate::api::{Reply, TransportError};
use crate::catalog::Ctx;
use crate::wrap;

/// Names The integration layer reserves under `/sources` (program § The integration layer's source API).
const RESERVED: [&str; 3] = ["connectors", "previews", "allowances"];
const NEED_INTEGRATIONS: &str = "sources_need_integrations: this Stair instance does not run the integration layer, so it has no connector sources.";
const NOT_IN_EDITION: &str =
    "source_not_in_this_edition: connector sources are not in this edition of Stair.";

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListConnectors {
    pub org: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListSources {
    pub org: String,
    pub page: Option<u64>,
}

/// `get_source`, `delete_source` and `run_source`.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NamedSource {
    pub org: String,
    /// The source's name: `[a-z][a-z0-9_]{0,62}`, not `connectors`, `previews` or `allowances`.
    pub name: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateSource {
    pub org: String,
    /// Unique in the org: `[a-z][a-z0-9_]{0,62}`, not `connectors`, `previews` or `allowances`.
    pub name: String,
    /// A `connector` from list_connectors.
    pub connector: String,
    /// The connector's settings, as its `settings_schema` describes them.
    pub settings: Map<String, Value>,
    /// `{dataset, label, kind, columns?, key?}`. Leave out `columns` and `key` for a connector
    /// with a `fixed_shape`.
    pub table: Map<String, Value>,
    /// `{every_minutes}`.
    pub schedule: Map<String, Value>,
    /// The id of an allowance a person gave you. An API key needs one; a person may leave it out.
    pub allowance: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateSource {
    pub org: String,
    pub name: String,
    pub settings: Option<Map<String, Value>>,
    pub schedule: Option<Map<String, Value>>,
    pub allowance: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PreviewSource {
    pub org: String,
    pub connector: String,
    pub settings: Map<String, Value>,
    pub allowance: Option<String>,
}

/// `[a-z][a-z0-9_]{0,62}` and not reserved.
fn source_name(name: &str) -> Result<&str, CallToolResult> {
    let bytes = name.as_bytes();
    let plain = (1..=63).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_');
    if plain && !RESERVED.contains(&name) {
        Ok(name)
    } else {
        Err(wrap::refusal(
            "a source name is 1 to 63 of a-z, 0-9 and _, starts with a letter, and is not connectors, previews or allowances",
        ))
    }
}

/// `/v1/orgs/{org}/sources` followed by `rest`.
fn sources<'a>(method: Method, org: &'a str, rest: &[&'a str]) -> Request {
    Request::new(
        method,
        ["v1", "orgs", org, "sources"]
            .into_iter()
            .chain(rest.iter().copied()),
    )
}

/// The Table API's own refusal for the two source codes becomes the tool's error text; every
/// other reply, the integration layer's errors included, passes through as `answer` wraps it.
fn answer(reply: Result<Reply, TransportError>) -> CallToolResult {
    if let Ok(found) = &reply
        && found.status >= 400
    {
        let code = serde_json::from_slice::<Value>(&found.body)
            .ok()
            .and_then(|body| body.get("code").and_then(Value::as_str).map(str::to_owned));
        match code.as_deref() {
            Some("sources_need_integrations") => return wrap::refusal(NEED_INTEGRATIONS),
            Some("source_not_in_this_edition") => return wrap::refusal(NOT_IN_EDITION),
            _ => {}
        }
    }
    super::answer(reply)
}

fn send<P, F>(ctx: &Ctx, args: JsonObject, build: F) -> BoxFuture<'_, CallToolResult>
where
    P: serde::de::DeserializeOwned,
    F: FnOnce(P) -> Result<Request, CallToolResult> + Send + 'static,
{
    let request = decode(args).and_then(build);
    Box::pin(async move {
        match request {
            Ok(request) => answer(request.send(ctx).await),
            Err(refusal) => refusal,
        }
    })
}

/// Adds `key` to `body` when `value` is set: The integration layer reads an absent field as "unchanged".
fn put(body: &mut Value, key: &str, value: Option<Value>) {
    if let Some(value) = value {
        body[key] = value;
    }
}

pub fn list_connectors(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    send(ctx, args, |input: ListConnectors| {
        Ok(sources(Method::GET, &input.org, &["connectors"]))
    })
}

pub fn list_sources(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    send(ctx, args, |input: ListSources| {
        Ok(sources(Method::GET, &input.org, &[]).query(input.page.map(|n| format!("page={n}"))))
    })
}

pub fn get_source(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    send(ctx, args, |input: NamedSource| {
        Ok(sources(
            Method::GET,
            &input.org,
            &[source_name(&input.name)?],
        ))
    })
}

pub fn preview_source(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    send(ctx, args, |input: PreviewSource| {
        let mut body = json!({ "connector": input.connector, "settings": input.settings });
        put(&mut body, "allowance", input.allowance.map(Value::String));
        Ok(sources(Method::POST, &input.org, &["previews"]).json(&body))
    })
}

pub fn create_source(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    send(ctx, args, |input: CreateSource| {
        source_name(&input.name)?;
        let mut body = json!({
            "name": input.name,
            "connector": input.connector,
            "settings": input.settings,
            "table": input.table,
            "schedule": input.schedule,
        });
        put(&mut body, "allowance", input.allowance.map(Value::String));
        Ok(sources(Method::POST, &input.org, &[]).json(&body))
    })
}

pub fn update_source(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    send(ctx, args, |input: UpdateSource| {
        let mut body = json!({});
        put(&mut body, "settings", input.settings.map(Value::Object));
        put(&mut body, "schedule", input.schedule.map(Value::Object));
        put(&mut body, "allowance", input.allowance.map(Value::String));
        Ok(sources(Method::PATCH, &input.org, &[source_name(&input.name)?]).json(&body))
    })
}

pub fn delete_source(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    send(ctx, args, |input: NamedSource| {
        Ok(sources(
            Method::DELETE,
            &input.org,
            &[source_name(&input.name)?],
        ))
    })
}

pub fn run_source(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    send(ctx, args, |input: NamedSource| {
        Ok(sources(
            Method::POST,
            &input.org,
            &[source_name(&input.name)?, "runs"],
        ))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::{Body, to_bytes};
    use axum::http::Request as HttpRequest;
    use axum::response::Response;

    use super::*;
    use crate::catalog::TOOLS;
    use crate::config::Group;

    type Seen = Arc<Mutex<Vec<(String, String, Vec<u8>)>>>;

    /// A fake Table API that records method, path (with query) and body, and answers
    /// `status` and `body` to every request.
    async fn fake(status: u16, body: &str) -> (Ctx, Seen) {
        let body = body.to_owned();
        let seen: Seen = Arc::default();
        let record = seen.clone();
        let app = Router::new().fallback(move |request: HttpRequest<Body>| {
            let record = record.clone();
            let body = body.clone();
            async move {
                let (parts, payload) = request.into_parts();
                let payload = to_bytes(payload, 1 << 20).await.unwrap().to_vec();
                let target = parts.uri.path_and_query().unwrap().to_string();
                record
                    .lock()
                    .unwrap()
                    .push((parts.method.to_string(), target, payload));
                Response::builder()
                    .status(status)
                    .body(Body::from(body))
                    .unwrap()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let ctx = Ctx {
            api: crate::api::Api::new(base.parse().unwrap()),
            bearer: crate::api::bearer("tok"),
            organization: None,
            inline_max_bytes: 1024,
            traceparent: None,
        };
        (ctx, seen)
    }

    fn object(value: Value) -> JsonObject {
        value.as_object().unwrap().clone()
    }

    fn text(result: &CallToolResult) -> String {
        result.content[0].as_text().unwrap().text.clone()
    }

    /// The eight source rows, by name.
    fn row(name: &str) -> &'static crate::catalog::ToolDef {
        TOOLS.iter().find(|t| t.name == name).unwrap()
    }

    const SOURCE_TOOLS: [&str; 8] = [
        "list_connectors",
        "list_sources",
        "get_source",
        "preview_source",
        "create_source",
        "update_source",
        "delete_source",
        "run_source",
    ];

    fn input(tool: &str, name: &str) -> JsonObject {
        object(match tool {
            "list_connectors" | "list_sources" => json!({"org": "acme"}),
            "get_source" | "delete_source" | "run_source" => json!({"org": "acme", "name": name}),
            "preview_source" => json!({"org": "acme", "connector": "stripe", "settings": {}}),
            "create_source" => json!({"org": "acme", "name": name, "connector": "stripe",
                "settings": {"account": "a"}, "table": {"dataset": "agent_x", "label": "charges",
                "kind": "operational"}, "schedule": {"every_minutes": 60}}),
            "update_source" => {
                json!({"org": "acme", "name": name, "schedule": {"every_minutes": 30}})
            }
            other => panic!("{other}"),
        })
    }

    #[tokio::test]
    async fn each_tool_sends_one_request_to_its_forward_path() {
        let (ctx, seen) = fake(200, "{}").await;
        for tool in SOURCE_TOOLS {
            (row(tool).run)(&ctx, input(tool, "billing")).await;
        }
        (row("list_sources").run)(&ctx, object(json!({"org": "acme", "page": 2}))).await;
        let seen = seen.lock().unwrap();
        let lines: Vec<(&str, &str)> = seen
            .iter()
            .map(|(m, p, _)| (m.as_str(), p.as_str()))
            .collect();
        assert_eq!(
            lines,
            [
                ("GET", "/v1/orgs/acme/sources/connectors"),
                ("GET", "/v1/orgs/acme/sources"),
                ("GET", "/v1/orgs/acme/sources/billing"),
                ("POST", "/v1/orgs/acme/sources/previews"),
                ("POST", "/v1/orgs/acme/sources"),
                ("PATCH", "/v1/orgs/acme/sources/billing"),
                ("DELETE", "/v1/orgs/acme/sources/billing"),
                ("POST", "/v1/orgs/acme/sources/billing/runs"),
                ("GET", "/v1/orgs/acme/sources?page=2"),
            ]
        );
        let create: Value = serde_json::from_slice(&seen[4].2).unwrap();
        assert_eq!(create["name"], "billing");
        assert_eq!(create["schedule"]["every_minutes"], 60);
        assert!(create.get("allowance").is_none());
        let update: Value = serde_json::from_slice(&seen[5].2).unwrap();
        assert_eq!(update, json!({"schedule": {"every_minutes": 30}}));
    }

    #[tokio::test]
    async fn the_two_source_codes_become_the_error_text_and_others_pass_through() {
        for (code, expected) in [
            ("sources_need_integrations", NEED_INTEGRATIONS),
            ("source_not_in_this_edition", NOT_IN_EDITION),
        ] {
            let (ctx, _) = fake(503, &format!(r#"{{"code":"{code}"}}"#)).await;
            let result = list_connectors(&ctx, input("list_connectors", "")).await;
            assert_eq!(result.is_error, Some(true));
            assert_eq!(text(&result), expected);
        }
        let integrations = r#"{"error":{"code":"allowance_missing","message":"no allowance"}}"#;
        let (ctx, _) = fake(403, integrations).await;
        let result = create_source(&ctx, input("create_source", "billing")).await;
        assert_eq!(result.is_error, Some(true));
        assert!(
            text(&result).contains(integrations),
            "the integration layer's body passes through"
        );
    }

    /// V24: no tool writes an allowance. No row is named for one, and no input, reserved names
    /// and path text included, sends anything but a `GET` under `…/sources/allowances`.
    #[tokio::test]
    async fn v24_no_tool_writes_an_allowance() {
        assert!(TOOLS.iter().all(|t| !t.name.contains("allowance")));
        let (ctx, seen) = fake(200, "{}").await;
        for tool in SOURCE_TOOLS {
            for name in [
                "allowances",
                "allowances/a1",
                "../allowances",
                "Allowances",
                "billing",
            ] {
                (row(tool).run)(&ctx, input(tool, name)).await;
            }
        }
        for (method, path, _) in seen.lock().unwrap().iter() {
            assert!(
                method == "GET" || !path.contains("/sources/allowances"),
                "{method} {path}"
            );
        }
        assert!(!seen.lock().unwrap().is_empty());
        let refused = get_source(&ctx, input("get_source", "allowances")).await;
        assert_eq!(refused.is_error, Some(true));
    }

    /// V23: `create_source` and the other writing tools are offered only with the `sources`
    /// group; the reads come with `tables`.
    #[test]
    fn v23_writing_source_tools_need_the_sources_group() {
        let offered = |groups: &[Group]| -> Vec<String> {
            let flags = crate::config::Flags {
                org: None,
                read_only: false,
                groups: groups.iter().copied().collect(),
                inline_max_bytes: 1,
            };
            crate::surface::Surface::new(&flags)
                .tools()
                .iter()
                .map(|t| t.name.to_string())
                .filter(|name| SOURCE_TOOLS.contains(&name.as_str()))
                .collect()
        };
        let without = [
            Group::Orgs,
            Group::Tables,
            Group::Files,
            Group::Destructive,
            Group::Schema,
        ];
        assert_eq!(
            offered(&without),
            [
                "list_connectors",
                "list_sources",
                "get_source",
                "preview_source"
            ]
        );
        assert_eq!(
            offered(&[Group::Sources]),
            [
                "create_source",
                "update_source",
                "delete_source",
                "run_source"
            ]
        );
        let mut with = without.to_vec();
        with.push(Group::Sources);
        assert_eq!(offered(&with), SOURCE_TOOLS);
    }
}
