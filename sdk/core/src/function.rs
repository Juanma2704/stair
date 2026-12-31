// SPDX-License-Identifier: Apache-2.0
//! A function call: one `POST …/functions/{name}` with an idempotency key (D1, PD2, PD11).

use percent_encoding::utf8_percent_encode;
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use stair_wire::{ErrorCode, header};

use crate::errors::{ErrorClass, Failure};
use crate::http::{Body, HttpMethod, HttpReply, RESERVED, api_request};
use crate::operation::{Outcome, Step};
use crate::session::Session;
use crate::write::{CONTENT_TYPE, JSON_MEDIA_TYPE};

const FUNCTIONS_ROUTE: &str = "functions";
const STATUS_NO_CONTENT: u16 = 204;

pub(crate) struct FunctionCall {
    name: String,
    /// The caller's arguments: one JSON object, sent as given.
    args: Vec<u8>,
}

impl FunctionCall {
    pub(crate) fn new(name: &str, args: &[u8]) -> FunctionCall {
        FunctionCall {
            name: name.to_owned(),
            args: args.to_vec(),
        }
    }

    /// Checks the arguments before any `Send`; then the call. Every call gets a new key, which
    /// each resend keeps, so a function that writes never runs twice. A function that only reads
    /// ignores it (P12.32 D-SF6).
    pub(crate) fn begin(&self, session: &Session) -> Step {
        if serde_json::from_slice::<Map<String, Value>>(&self.args).is_err() {
            return Step::Fail(Failure::client(
                ErrorClass::InvalidRequest,
                ErrorCode::InvalidRecord.as_str(),
                "Function arguments must be one JSON object.",
            ));
        }
        let name = utf8_percent_encode(&self.name, RESERVED);
        let route = format!("{FUNCTIONS_ROUTE}/{name}");
        let mut request = api_request(session.config(), HttpMethod::Post, &route);
        request
            .headers
            .push((CONTENT_TYPE.to_owned(), JSON_MEDIA_TYPE.to_owned()));
        request
            .headers
            .push((header::IDEMPOTENCY_KEY.to_owned(), session.next_key()));
        request.body = Body::Json(self.args.clone());
        Step::Send {
            request,
            delay_ms: 0,
        }
    }
}

/// A 204 is a `void` function's `None`; a 200 is the rows array or the scalar as sent. A 200
/// whose body is not one JSON value fails `unexpected_reply`.
pub(crate) fn function_done(reply: &HttpReply) -> Step {
    if reply.status == STATUS_NO_CONTENT {
        return Step::Done(Outcome::Function(None));
    }
    let Ok(text) = std::str::from_utf8(&reply.body) else {
        return Step::Fail(Failure::unexpected_reply(reply.status));
    };
    if serde_json::from_str::<&RawValue>(text).is_err() {
        return Step::Fail(Failure::unexpected_reply(reply.status));
    }
    Step::Done(Outcome::Function(Some(text.to_owned())))
}
