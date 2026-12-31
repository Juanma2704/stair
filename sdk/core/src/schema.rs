// SPDX-License-Identifier: Apache-2.0
//! The schema reads as steps: the table list page by page until an empty one, and one table's
//! describe, which also fills the describe cache.

use percent_encoding::utf8_percent_encode;
use serde_json::Value;
use stair_wire::Describe;

use crate::errors::Failure;
use crate::http::{HttpMethod, HttpReply, RESERVED, api_request};
use crate::operation::{Outcome, Step};
use crate::session::Session;

const TABLES_ROUTE: &str = "tables";

pub(crate) enum SchemaCall {
    /// The rows of the pages read so far.
    List(Vec<Value>),
    Describe(String),
}

impl SchemaCall {
    pub(crate) fn begin(&mut self, session: &Session) -> Step {
        let route = match self {
            SchemaCall::List(rows) => {
                let offset = rows.len();
                match session.server() {
                    Some(server) => format!(
                        "{TABLES_ROUTE}?limit={}&offset={offset}",
                        server.limits.max_rows
                    ),
                    None => format!("{TABLES_ROUTE}?offset={offset}"),
                }
            }
            SchemaCall::Describe(table) => format!(
                "{TABLES_ROUTE}/{}/describe",
                utf8_percent_encode(table, RESERVED)
            ),
        };
        Step::Send {
            request: api_request(session.config(), HttpMethod::Get, &route),
            delay_ms: 0,
        }
    }

    pub(crate) fn accept(&mut self, session: &Session, reply: HttpReply) -> Step {
        let unexpected = Step::Fail(Failure::unexpected_reply(reply.status));
        match self {
            SchemaCall::List(rows) => {
                let Ok(page) = serde_json::from_slice::<Vec<Value>>(&reply.body) else {
                    return unexpected;
                };
                if page.is_empty() {
                    let all = Value::Array(std::mem::take(rows));
                    return Step::Done(Outcome::Schema(all.to_string()));
                }
                rows.extend(page);
                self.begin(session)
            }
            SchemaCall::Describe(table) => {
                let Ok(describe) = serde_json::from_slice::<Describe>(&reply.body) else {
                    return unexpected;
                };
                let Ok(body) = String::from_utf8(reply.body) else {
                    return unexpected;
                };
                session.store_describe(table, describe);
                Step::Done(Outcome::Schema(body))
            }
        }
    }
}
