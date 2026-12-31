// SPDX-License-Identifier: Apache-2.0
//! A statement as one step: the `row_limit` check, each parameter's text, one
//! `POST …/statements`, and the reply's rows as sent with `truncated` and `sources` (D3, D7,
//! PD3). This file alone writes a parameter's text, in the forms the server parses
//! (`crates/stair-table/src/statement/validate.rs:390-421`).

use serde_json::value::RawValue;
use stair_wire::{
    ErrorCode, ParamType, StatementColumn, StatementParam, StatementReply, StatementRequest,
    StatementSource,
};

use crate::check::check_row_limit;
use crate::errors::{ErrorClass, Failure};
use crate::http::{Body, HttpMethod, HttpReply, api_request};
use crate::operation::{Outcome, Step};
use crate::session::Session;
use crate::write::{CONTENT_TYPE, JSON_MEDIA_TYPE};

const STATEMENTS_ROUTE: &str = "statements";
/// The years the server's `%Y` date forms take.
const YEARS: std::ops::RangeInclusive<i32> = 1..=9999;
const MONTHS: std::ops::RangeInclusive<u32> = 1..=12;
const HOURS_PER_DAY: u32 = 24;
const MINUTES_PER_HOUR: u32 = 60;
const SECONDS_PER_MINUTE: u32 = 60;
const MICROS_PER_SECOND: u32 = 1_000_000;

/// One named parameter of a statement.
#[derive(Clone, Debug, PartialEq)]
pub struct StatementArg {
    pub name: String,
    pub value: ParamValue,
}

/// A parameter's value; `statement.rs` writes its text and type.
#[derive(Clone, Debug, PartialEq)]
pub enum ParamValue {
    Text(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Date {
        year: i32,
        month: u32,
        day: u32,
    },
    /// UTC.
    Timestamp {
        year: i32,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
        second: u32,
        micros: u32,
    },
    /// A caller's `Param`, sent as written.
    Typed {
        value: String,
        ty: ParamType,
    },
}

/// One statement result. `rows`: the reply's `data_array` as sent (PD3).
#[derive(Clone, Debug, PartialEq)]
pub struct StatementPage {
    pub rows: String,
    pub columns: Vec<StatementColumn>,
    pub truncated: bool,
    pub sources: Vec<StatementSource>,
}

pub(crate) struct StatementCall {
    sql: String,
    params: Vec<StatementArg>,
    row_limit: Option<u64>,
}

impl StatementCall {
    pub(crate) fn new(sql: &str, params: Vec<StatementArg>, row_limit: Option<u64>) -> Self {
        StatementCall {
            sql: sql.to_owned(),
            params,
            row_limit,
        }
    }

    /// The statement request, after the `row_limit` check and each parameter's text; a refusal
    /// comes before any `Send`.
    pub(crate) fn begin(&self, session: &Session) -> Step {
        if let Some(failure) = check_row_limit(session, self.row_limit) {
            return Step::Fail(failure);
        }
        let mut parameters = Vec::with_capacity(self.params.len());
        for arg in &self.params {
            match param(arg) {
                Ok(param) => parameters.push(param),
                Err(reason) => return Step::Fail(invalid_param(&arg.name, reason)),
            }
        }
        let body = StatementRequest {
            statement: self.sql.clone(),
            parameters,
            row_limit: self.row_limit,
        };
        let mut request = api_request(session.config(), HttpMethod::Post, STATEMENTS_ROUTE);
        request
            .headers
            .push((CONTENT_TYPE.to_owned(), JSON_MEDIA_TYPE.to_owned()));
        request.body =
            Body::Json(serde_json::to_vec(&body).expect("a statement request serializes"));
        Step::Send {
            request,
            delay_ms: 0,
        }
    }
}

/// A 200 whose body does not read as a statement reply fails `unexpected_reply`.
pub(crate) fn statement_done(reply: &HttpReply) -> Step {
    let Ok(parsed) = serde_json::from_slice::<StatementReply<Box<RawValue>>>(&reply.body) else {
        return Step::Fail(Failure::unexpected_reply(reply.status));
    };
    Step::Done(Outcome::Statement(StatementPage {
        rows: parsed.result.data_array.get().to_owned(),
        columns: parsed.manifest.schema.columns,
        truncated: parsed.manifest.truncated,
        sources: parsed.manifest.sources,
    }))
}

/// The wire parameter, or why the value cannot be sent.
fn param(arg: &StatementArg) -> Result<StatementParam, &'static str> {
    let (value, ty) = match &arg.value {
        ParamValue::Text(text) => (text.clone(), ParamType::String),
        ParamValue::Bool(flag) => (flag.to_string(), ParamType::Boolean),
        ParamValue::Int(number) => (number.to_string(), ParamType::Int),
        ParamValue::Double(number) if !number.is_finite() => {
            return Err("is NaN or infinite");
        }
        // The server's own form: Rust's shortest text that reads back to the same value.
        ParamValue::Double(number) => (format!("{number:?}"), ParamType::Double),
        &ParamValue::Date { year, month, day } => {
            if !date_in_range(year, month, day) {
                return Err("is a date out of range");
            }
            (format!("{year:04}-{month:02}-{day:02}"), ParamType::Date)
        }
        &ParamValue::Timestamp {
            year,
            month,
            day,
            hour,
            minute,
            second,
            micros,
        } => {
            let time_in_range = hour < HOURS_PER_DAY
                && minute < MINUTES_PER_HOUR
                && second < SECONDS_PER_MINUTE
                && micros < MICROS_PER_SECOND;
            if !date_in_range(year, month, day) || !time_in_range {
                return Err("is a timestamp out of range");
            }
            let text = format!(
                "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{micros:06}"
            );
            (text, ParamType::Timestamp)
        }
        ParamValue::Typed { value, ty } => (value.clone(), *ty),
    };
    Ok(StatementParam {
        name: arg.name.clone(),
        value,
        ty,
    })
}

/// Year 1 to 9999, month 1 to 12, and a day the month has.
fn date_in_range(year: i32, month: u32, day: u32) -> bool {
    YEARS.contains(&year) && MONTHS.contains(&month) && (1..=days_in(year, month)).contains(&day)
}

fn days_in(year: i32, month: u32) -> u32 {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn invalid_param(name: &str, reason: &str) -> Failure {
    Failure::client(
        ErrorClass::InvalidRequest,
        ErrorCode::InvalidFilter.as_str(),
        &format!("Parameter {name} {reason}; it is not sent."),
    )
}
