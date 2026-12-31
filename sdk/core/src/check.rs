// SPDX-License-Identifier: Apache-2.0
//! Client checks of a read against describe and the server's limits, and of a statement's
//! `row_limit`, before any data request (D7, D11, PD8). A refusal is `InvalidRequest` with the
//! code the server would send (PD19).

use serde_json::Value;
use stair_wire::{ColumnType, Describe, DescribedColumn, ErrorCode, Feature, Operator, TableKind};

use crate::encode::{Filter, ReadQuery};
use crate::errors::{ErrorClass, Failure};
use crate::session::Session;

/// The selection's columns, named as the rows name them, when the read passes every check.
#[expect(
    clippy::result_large_err,
    reason = "Failure is the program's public error; read.rs takes it unboxed"
)]
pub(crate) fn check_read(
    session: &Session,
    describe: &Describe,
    query: &ReadQuery,
) -> Result<Vec<(String, ColumnType)>, Failure> {
    if describe.kind == TableKind::Lake {
        session.require_feature(&Feature::Lake)?;
    }
    let read = &describe.operations.read;
    let asked = [
        ("read", read.allowed, true),
        ("select", read.select, query.select.is_some()),
        ("order", read.order, !query.order.is_empty()),
        ("limit", read.limit, query.limit.is_some()),
        ("offset", read.offset, query.offset.is_some()),
    ];
    if let Some((what, _, _)) = asked.iter().find(|(_, allowed, used)| *used && !*allowed) {
        return Err(refuse(
            ErrorCode::NotSupported,
            &format!("Table {} does not take {what} on a read.", describe.name),
        ));
    }
    let selection = selection(describe, query.select.as_deref())?;
    let max_in_list = session
        .server()
        .map_or(describe.limits.max_in_list, |server| {
            server.limits.max_in_list
        });
    for filter in &query.filters {
        check_filter(describe, filter, max_in_list)?;
    }
    for order in &query.order {
        column(describe, &order.column)?;
    }
    Ok(selection)
}

/// Every described column for no `select` or `*`; else each item, `alias:column` named by its
/// alias.
#[expect(
    clippy::result_large_err,
    reason = "Failure is the program's public error; read.rs takes it unboxed"
)]
fn selection(
    describe: &Describe,
    select: Option<&str>,
) -> Result<Vec<(String, ColumnType)>, Failure> {
    let all = || {
        describe
            .columns
            .iter()
            .map(|column| (column.name.clone(), column.ty.clone()))
    };
    let Some(select) = select else {
        return Ok(all().collect());
    };
    let mut columns = Vec::new();
    for item in select.split(',').map(trim) {
        if item == "*" {
            columns.extend(all());
            continue;
        }
        let (alias, name) = item.split_once(':').unwrap_or((item, item));
        let described = column(describe, &unquoted(name))?;
        columns.push((unquoted(alias), described.ty.clone()));
    }
    Ok(columns)
}

#[expect(
    clippy::result_large_err,
    reason = "Failure is the program's public error; read.rs takes it unboxed"
)]
fn check_filter(describe: &Describe, filter: &Filter, max_in_list: u64) -> Result<(), Failure> {
    let described = column(describe, &filter.column)?;
    let op = filter.op.as_str();
    if !described.operators.contains(&filter.op) {
        return Err(invalid_filter(&format!(
            "Operator {op} does not apply to column {}. describe lists each column's operators.",
            filter.column
        )));
    }
    let fits = match (&filter.op, &filter.value) {
        (Operator::In, Value::Array(items)) => {
            if items.len() as u64 > max_in_list {
                return Err(invalid_filter(&format!(
                    "The in-list on {} holds {} values; max_in_list is {max_in_list}.",
                    filter.column,
                    items.len()
                )));
            }
            !items.is_empty() && items.iter().all(is_scalar)
        }
        (Operator::In, _) => false,
        (Operator::Is, value) => matches!(value, Value::Null | Value::Bool(_)),
        (_, value) => is_scalar(value),
    };
    if !fits {
        return Err(invalid_filter(&format!(
            "The value of {op} on {} does not fit: in takes a non-empty array of strings, numbers \
             or booleans, is takes null, true or false, the others one string, number or boolean.",
            filter.column
        )));
    }
    Ok(())
}

/// The refusal of a `row_limit` over the server's `max_rows`, if any; with no facts, none (D7).
pub(crate) fn check_row_limit(session: &Session, row_limit: Option<u64>) -> Option<Failure> {
    let row_limit = row_limit?;
    let max_rows = session.server()?.limits.max_rows;
    (row_limit > max_rows).then(|| {
        invalid_filter(&format!(
            "row_limit {row_limit} is over the server's max_rows ({max_rows})."
        ))
    })
}

fn is_scalar(value: &Value) -> bool {
    matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_))
}

#[expect(
    clippy::result_large_err,
    reason = "Failure is the program's public error; read.rs takes it unboxed"
)]
fn column<'a>(describe: &'a Describe, name: &str) -> Result<&'a DescribedColumn, Failure> {
    describe
        .columns
        .iter()
        .find(|column| column.name == name)
        .ok_or_else(|| {
            invalid_filter(&format!(
                "Table {} has no column {name}. describe lists the columns.",
                describe.name
            ))
        })
}

/// A name as the server reads a field token: trimmed, and unquoted when it is `"…"`.
fn unquoted(token: &str) -> String {
    let token = trim(token);
    let Some(inner) = token
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    else {
        return token.to_owned();
    };
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        out.push(if ch == '\\' {
            chars.next().unwrap_or(ch)
        } else {
            ch
        });
    }
    out
}

/// The server trims spaces and tabs around select items and field tokens.
fn trim(text: &str) -> &str {
    text.trim_matches([' ', '\t'])
}

fn invalid_filter(message: &str) -> Failure {
    refuse(ErrorCode::InvalidFilter, message)
}

fn refuse(code: ErrorCode, message: &str) -> Failure {
    Failure::client(ErrorClass::InvalidRequest, code.as_str(), message)
}
