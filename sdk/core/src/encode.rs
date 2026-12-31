// SPDX-License-Identifier: Apache-2.0
//! A read query as the query string the Table API parses (`rest/query.rs`): `select`, one
//! `column=op.value` pair per filter, `order`, `limit` and `offset`, each key and value
//! percent-encoded. A write's filters and `on_conflict` the same way.

use percent_encoding::utf8_percent_encode;
use serde_json::Value;
use stair_wire::Operator;

use crate::http::RESERVED;

/// What a read asks for. `select` is sent as written, for example `id,label:name`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReadQuery {
    pub select: Option<String>,
    pub filters: Vec<Filter>,
    pub order: Vec<OrderBy>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

/// `column=op.value`. `value` is a string, number or boolean; for `in` an array of them; for `is`
/// null, true or false.
#[derive(Clone, Debug, PartialEq)]
pub struct Filter {
    pub column: String,
    pub op: Operator,
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderBy {
    pub column: String,
    pub descending: bool,
    pub nulls: Option<Nulls>,
}

/// `.nullsfirst` or `.nullslast`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Nulls {
    First,
    Last,
}

/// The query string, without `?`; empty when the query asks for nothing.
pub(crate) fn read_query(query: &ReadQuery) -> String {
    let mut pairs: Vec<(String, String)> = Vec::new();
    if let Some(select) = &query.select {
        pairs.push(("select".to_owned(), select.clone()));
    }
    for filter in &query.filters {
        pairs.push((field(&filter.column), filter_text(filter)));
    }
    if !query.order.is_empty() {
        let items: Vec<String> = query.order.iter().map(order_item).collect();
        pairs.push(("order".to_owned(), items.join(",")));
    }
    if let Some(limit) = query.limit {
        pairs.push(("limit".to_owned(), limit.to_string()));
    }
    if let Some(offset) = query.offset {
        pairs.push(("offset".to_owned(), offset.to_string()));
    }
    encode_pairs(&pairs)
}

/// The query string of a write, without `?`: one pair per filter, then `on_conflict` when given.
pub(crate) fn write_query(filters: &[Filter], on_conflict: Option<&[String]>) -> String {
    let mut pairs: Vec<(String, String)> = filters
        .iter()
        .map(|filter| (field(&filter.column), filter_text(filter)))
        .collect();
    if let Some(columns) = on_conflict {
        let names: Vec<String> = columns.iter().map(|column| field(column)).collect();
        pairs.push(("on_conflict".to_owned(), names.join(",")));
    }
    encode_pairs(&pairs)
}

fn encode_pairs(pairs: &[(String, String)]) -> String {
    let encoded: Vec<String> = pairs
        .iter()
        .map(|(key, value)| {
            format!(
                "{}={}",
                utf8_percent_encode(key, RESERVED),
                utf8_percent_encode(value, RESERVED)
            )
        })
        .collect();
    encoded.join("&")
}

/// `op.value`; `in.(a,"b c")` for a list. A string list item is always quoted.
fn filter_text(filter: &Filter) -> String {
    if filter.op != Operator::In {
        return format!("{}.{}", filter.op.as_str(), scalar_text(&filter.value));
    }
    let items: Vec<String> = filter
        .value
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(|item| match item {
            Value::String(text) => quoted(text),
            other => other.to_string(),
        })
        .collect();
    format!("in.({})", items.join(","))
}

/// A string as written; a number, boolean or null as its JSON text.
fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn order_item(order: &OrderBy) -> String {
    let mut item = field(&order.column);
    if order.descending {
        item.push_str(".desc");
    }
    match order.nulls {
        Some(Nulls::First) => item.push_str(".nullsfirst"),
        Some(Nulls::Last) => item.push_str(".nullslast"),
        None => {}
    }
    item
}

/// A column name bare when it is letters, digits, `_` and `$`; otherwise quoted.
fn field(name: &str) -> String {
    let bare = !name.is_empty()
        && name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$'));
    if bare { name.to_owned() } else { quoted(name) }
}

/// `"text"`, with `"` and `\` escaped by `\` as the server reads them.
fn quoted(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for ch in text.chars() {
        if matches!(ch, '"' | '\\') {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    out
}
