// SPDX-License-Identifier: Apache-2.0
//! The `orgs` group: P12.34 routes and the document schema (D3, D5).

use futures::future::BoxFuture;
use reqwest::Method;
use rmcp::model::{CallToolResult, JsonObject};
use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer};

use super::{Request, decode, forward};
use crate::api::is_access_token;
use crate::catalog::Ctx;
use crate::wrap;

const STAIR_BY: &str = "stair-mcp";

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoInput {}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OrgInput {
    pub org: String,
}

/// Decoded from a required key: `null` is `New`, a string is `Existing`. A missing key is a decode error.
pub enum Revision {
    New,
    Existing(String),
}

impl<'de> Deserialize<'de> for Revision {
    /// `deserialize_any`, not `Option::deserialize`: serde fills an absent key with `None` through
    /// `deserialize_option`, and a missing `revision` must stay a decode error (D5).
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Text;
        impl Visitor<'_> for Text {
            type Value = Revision;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a revision string or null")
            }

            fn visit_unit<E: de::Error>(self) -> Result<Revision, E> {
                Ok(Revision::New)
            }

            fn visit_none<E: de::Error>(self) -> Result<Revision, E> {
                Ok(Revision::New)
            }

            fn visit_str<E: de::Error>(self, revision: &str) -> Result<Revision, E> {
                Ok(Revision::Existing(revision.to_owned()))
            }
        }
        deserializer.deserialize_any(Text)
    }
}

impl JsonSchema for Revision {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Revision".into()
    }

    fn inline_schema() -> bool {
        true
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        schemars::json_schema!({
            "type": ["string", "null"],
            "description": "The revision get_org_config returned, or null for an org that does not exist yet."
        })
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConfigWrite {
    pub org: String,
    pub document: String,
    pub revision: Revision,
}

impl ConfigWrite {
    /// `If-Match: "<revision>"`, or `If-None-Match: *` for a new org (D5).
    fn request(self, method: Method, tail: &str) -> Result<Request, CallToolResult> {
        let request = Request::new(method, ["v1", "orgs", &self.org, tail]).body(self.document);
        match self.revision {
            Revision::New => request.header("if-none-match", "*"),
            Revision::Existing(revision) => request.header("if-match", &format!("\"{revision}\"")),
        }
    }
}

/// A configured organization wins. Without one, an access token may not list every org, so it
/// asks for the ones its person created (P17.4 D9, PD9).
pub fn list_orgs(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    let query = match ctx.organization.as_deref() {
        Some(org) => {
            let org: String = form_urlencoded::byte_serialize(org.as_bytes()).collect();
            Some(format!("organization={org}"))
        }
        None => is_access_token(&ctx.bearer).then(|| "creator=me".to_owned()),
    };
    forward(ctx, args, |_: NoInput| {
        Ok(Request::new(Method::GET, ["v1", "orgs"]).query(query))
    })
}

pub fn get_org_document_schema(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |_: NoInput| {
        Ok(Request::new(Method::GET, ["v1", "org-document", "schema"]))
    })
}

/// The reply opens with `revision: <ETag without quotes>`, then the document byte for byte.
pub fn get_org_config(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    let input = decode::<OrgInput>(args);
    Box::pin(async move {
        let input = match input {
            Ok(input) => input,
            Err(refusal) => return refusal,
        };
        let reply = match Request::new(Method::GET, ["v1", "orgs", &input.org, "config"])
            .send(ctx)
            .await
        {
            Ok(reply) => reply,
            Err(error) => return wrap::transport(&error),
        };
        let revision = reply
            .headers
            .get("etag")
            .and_then(|value| value.to_str().ok())
            .map(|etag| format!("revision: {}", etag.trim_matches('"')));
        let prefix: Vec<String> = revision.into_iter().collect();
        wrap::reply_with(reply.status, &reply.headers, &prefix, &reply.body)
    })
}

pub fn plan(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: ConfigWrite| {
        input.request(Method::POST, "plan")
    })
}

pub fn get_org_state(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: OrgInput| {
        Ok(Request::new(
            Method::GET,
            ["v1", "orgs", &input.org, "state"],
        ))
    })
}

pub fn apply(ctx: &Ctx, args: JsonObject) -> BoxFuture<'_, CallToolResult> {
    forward(ctx, args, |input: ConfigWrite| {
        input
            .request(Method::PUT, "config")?
            .header("stair-by", STAIR_BY)
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn object(value: serde_json::Value) -> JsonObject {
        value.as_object().unwrap().clone()
    }

    fn ctx_at(base: &str, token: &str, organization: Option<&str>) -> Ctx {
        Ctx {
            api: crate::api::Api::new(base.parse().unwrap()),
            bearer: crate::api::bearer(token),
            organization: organization.map(str::to_owned),
            inline_max_bytes: 1024,
            traceparent: None,
        }
    }

    /// The request line `list_orgs` sends to a one-shot local server.
    async fn list_orgs_request_line(token: &str, organization: Option<&str>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let ctx = ctx_at(&base, token, organization);
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = [0u8; 512];
            let read = stream.read(&mut buffer).await.unwrap();
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n[]")
                .await;
            String::from_utf8_lossy(&buffer[..read]).into_owned()
        });
        list_orgs(&ctx, JsonObject::new()).await;
        server.await.unwrap().lines().next().unwrap().to_owned()
    }

    /// V30 (P17.4 D9, PD9): `creator=me` for an access token with no configured organization.
    #[tokio::test]
    async fn list_orgs_picks_the_list_by_organization_then_token_prefix() {
        for token in ["tok", "stair-access.t1.ab"] {
            assert_eq!(
                list_orgs_request_line(token, Some("org 1")).await,
                "GET /v1/orgs?organization=org+1 HTTP/1.1"
            );
        }
        assert_eq!(
            list_orgs_request_line("stair-access.t1.ab", None).await,
            "GET /v1/orgs?creator=me HTTP/1.1"
        );
        for token in ["tok", "stair-svc.t1.ab", "x.stair-access.t1.ab"] {
            assert_eq!(
                list_orgs_request_line(token, None).await,
                "GET /v1/orgs HTTP/1.1",
                "{token}"
            );
        }
    }

    /// P13.7 A4-D10: a single-org refusal is the tool's error, with its code and hint.
    #[tokio::test]
    async fn a_single_org_refusal_surfaces_its_hint() {
        for (code, hint) in [
            (
                "instance_bound",
                "This installation serves org `acme`. Running more orgs needs stair Enterprise.",
            ),
            (
                "instance_over_limit",
                "This installation holds more than one org. Drop or destroy all but one, or run stair Enterprise.",
            ),
        ] {
            let body = json!({"code": code, "hint": hint, "retryable": "no"}).to_string();
            let app = axum::Router::new()
                .fallback(move || async move { (axum::http::StatusCode::CONFLICT, body) });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, app).await });
            let ctx = ctx_at(&base, "tok", None);
            let args = object(json!({"org": "beta", "document": "{}", "revision": null}));

            for result in [plan(&ctx, args.clone()).await, apply(&ctx, args).await] {
                assert_eq!(result.is_error, Some(true), "{code}");
                let text = &result.content[0].as_text().expect("text block").text;
                assert!(text.contains(&format!("\ncode: {code}\n")), "{text}");
                assert!(text.contains(hint), "{text}");
            }
        }
    }

    #[test]
    fn v13_revision_is_a_required_key() {
        assert!(decode::<ConfigWrite>(object(json!({"org": "a", "document": "{}"}))).is_err());
        let new = decode::<ConfigWrite>(object(
            json!({"org": "a", "document": "{}", "revision": null}),
        ))
        .unwrap();
        assert!(matches!(new.revision, Revision::New));
        let old = decode::<ConfigWrite>(object(
            json!({"org": "a", "document": "{}", "revision": "r7"}),
        ))
        .unwrap();
        assert!(matches!(old.revision, Revision::Existing(r) if r == "r7"));
    }

    #[test]
    fn v13_revision_schema_is_string_or_null_and_required() {
        let schema = crate::tools::schema_of::<ConfigWrite>();
        assert_eq!(
            schema["properties"]["revision"]["type"],
            json!(["string", "null"])
        );
        assert!(
            schema["required"]
                .as_array()
                .unwrap()
                .contains(&json!("revision"))
        );
    }
}
