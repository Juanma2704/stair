// SPDX-License-Identifier: Apache-2.0
//! The `webhook` sink's `fields` template: the one reader of `{{column}}` (P14.2 D-OR8, PD7).
//!
//! The apply check calls [`Fields::parse`] and [`Fields::columns`]; the worker calls
//! [`Fields::fill`] per row. Both run this one grammar.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{OrgError, is_plain_identifier};

/// Largest compact-JSON size of a `fields` object (P14.2 D-OR8).
pub const FIELDS_MAX_BYTES: usize = 16 * 1024;

/// Case-insensitive object keys refused at any depth of `fields` (P14.2 D-OR8).
pub const SECRET_KEYS: &[&str] = &[
    "password",
    "secret",
    "token",
    "access_token",
    "refresh_token",
    "client_secret",
    "api_key",
    "private_key",
    "credentials",
];

/// Why [`Fields::parse`] refused a `fields` object.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("`{field}`: {reason}")]
pub struct FieldsError {
    /// Dotted path of the offending value, from `fields`.
    pub field: String,
    /// What is wrong.
    pub reason: String,
}

/// A `fields` template. `Serialize` writes the raw object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fields(Map<String, Value>);

enum Piece<'a> {
    Text(&'a str),
    Column(&'a str),
}

/// Split `text` at each `{{column}}`. A `{{` that does not form one is an error.
fn pieces(text: &str) -> Result<Vec<Piece<'_>>, String> {
    let mut out = Vec::new();
    let mut rest = text;
    while let Some(open) = rest.find("{{") {
        out.push(Piece::Text(&rest[..open]));
        let after = &rest[open + 2..];
        let close = after
            .find("}}")
            .ok_or_else(|| "`{{` is not closed by `}}`".to_owned())?;
        let name = &after[..close];
        if !is_plain_identifier(name) {
            return Err(format!("`{{{{{name}}}}}` does not name a column"));
        }
        out.push(Piece::Column(name));
        rest = &after[close + 2..];
    }
    out.push(Piece::Text(rest));
    Ok(out)
}

/// The value of `{"html": "<text>"}` when `map` is exactly that object.
fn html_text(map: &Map<String, Value>) -> Option<&str> {
    match (map.len(), map.get("html")) {
        (1, Some(Value::String(text))) => Some(text),
        _ => None,
    }
}

fn text_form(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            other => out.push(other),
        }
    }
    out
}

fn check_value(value: &Value, path: &str) -> Result<(), FieldsError> {
    let refuse = |reason: String| FieldsError {
        field: path.to_owned(),
        reason,
    };
    match value {
        Value::String(text) => pieces(text).map(drop).map_err(refuse),
        Value::Array(items) => items
            .iter()
            .enumerate()
            .try_for_each(|(i, item)| check_value(item, &format!("{path}.{i}"))),
        Value::Object(map) => map.iter().try_for_each(|(key, item)| {
            let at = format!("{path}.{key}");
            if SECRET_KEYS.iter().any(|s| key.eq_ignore_ascii_case(s)) {
                return Err(FieldsError {
                    field: at,
                    reason: "secret-named key; name an account instead".to_owned(),
                });
            }
            check_value(item, &at)
        }),
        _ => Ok(()),
    }
}

fn collect<'a>(value: &'a Value, out: &mut BTreeSet<&'a str>) {
    match value {
        Value::String(text) => {
            for piece in pieces(text).unwrap_or_default() {
                if let Piece::Column(name) = piece {
                    out.insert(name);
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|item| collect(item, out)),
        Value::Object(map) => map.values().for_each(|item| collect(item, out)),
        _ => {}
    }
}

fn fill_text<'v>(text: &str, cell: &impl Fn(&str) -> Option<&'v Value>, html: bool) -> String {
    let mut out = String::new();
    for piece in pieces(text).unwrap_or_else(|_| vec![Piece::Text(text)]) {
        match piece {
            Piece::Text(literal) => out.push_str(literal),
            Piece::Column(name) => {
                let form = cell(name).map(text_form).unwrap_or_default();
                out.push_str(&if html { escape(&form) } else { form });
            }
        }
    }
    out
}

fn fill_value<'v>(value: &Value, cell: &impl Fn(&str) -> Option<&'v Value>) -> Value {
    match value {
        Value::String(text) => match pieces(text).as_deref() {
            Ok([Piece::Text(""), Piece::Column(name), Piece::Text("")]) => {
                cell(name).cloned().unwrap_or(Value::Null)
            }
            _ => Value::String(fill_text(text, cell, false)),
        },
        Value::Array(items) => Value::Array(items.iter().map(|i| fill_value(i, cell)).collect()),
        Value::Object(map) => match html_text(map) {
            Some(text) => {
                let mut out = Map::new();
                out.insert(
                    "html".to_owned(),
                    Value::String(fill_text(text, cell, true)),
                );
                Value::Object(out)
            }
            None => Value::Object(
                map.iter()
                    .map(|(key, item)| (key.clone(), fill_value(item, cell)))
                    .collect(),
            ),
        },
        other => other.clone(),
    }
}

impl Fields {
    /// Check size, secret-named keys and the `{{` grammar.
    ///
    /// # Errors
    /// [`FieldsError`] naming the first offending value.
    pub fn parse(raw: &Map<String, Value>) -> Result<Self, FieldsError> {
        let bytes = serde_json::to_vec(raw).map_or(0, |compact| compact.len());
        if bytes > FIELDS_MAX_BYTES {
            return Err(FieldsError {
                field: "fields".to_owned(),
                reason: format!("{bytes} bytes, over the {FIELDS_MAX_BYTES} byte limit"),
            });
        }
        check_value(&Value::Object(raw.clone()), "fields")?;
        Ok(Self(raw.clone()))
    }

    /// Wrap an object the apply check has not read yet; `validate_structure` runs [`Self::check`].
    pub(crate) fn unchecked(raw: Map<String, Value>) -> Self {
        Self(raw)
    }

    /// [`Self::parse`], as the apply refusal that names the sink entry.
    pub(crate) fn check(&self, sink: &str) -> Result<(), OrgError> {
        Self::parse(&self.0)
            .map(drop)
            .map_err(|e| OrgError::WebhookFields {
                sink: sink.to_owned(),
                field: e.field,
                reason: e.reason,
            })
    }

    /// Every referenced column.
    #[must_use]
    pub fn columns(&self) -> BTreeSet<&str> {
        let mut out = BTreeSet::new();
        self.0.values().for_each(|value| collect(value, &mut out));
        out
    }

    /// The template filled from one row; a missing cell fills as `null` (P14.2 D-OR8).
    #[must_use]
    pub fn fill<'v>(&self, cell: impl Fn(&str) -> Option<&'v Value>) -> Value {
        Value::Object(
            self.0
                .iter()
                .map(|(key, value)| (key.clone(), fill_value(value, &cell)))
                .collect(),
        )
    }
}

impl Serialize for Fields {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Map::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}
