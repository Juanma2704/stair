// SPDX-License-Identifier: Apache-2.0
//! `functions`: named, parameterized SQL over Operational tables (P12.32 D-SF1).
//!
//! Decode and shape checks only. The body is checked by the controller.

use std::borrow::Cow;
use std::collections::BTreeSet;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::Deserialize;
use serde::de::{Deserializer, Error as _};
use serde_json::Value;

use crate::{ColumnType, OrgError};

/// Longest name Postgres keeps.
const MAX_NAME_BYTES: usize = 63;

/// A parameter named like a result filter would shadow it on the call route (D-SF1).
const RESERVED_PARAMS: [&str; 9] = [
    "select",
    "order",
    "limit",
    "offset",
    "and",
    "or",
    "not",
    "on_conflict",
    "columns",
];

/// One `functions` entry.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FunctionEntry {
    /// Function name, one function per name.
    pub name: String,
    /// Parameters in declared order.
    #[serde(default)]
    pub params: Vec<ParamEntry>,
    /// Return form.
    pub returns: ReturnsEntry,
    /// Postgres volatility. Default `volatile`.
    #[serde(default)]
    pub volatility: Volatility,
    /// Body: SQL statements of a `LANGUAGE sql` function.
    pub sql: String,
}

/// One function parameter.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParamEntry {
    /// Parameter name, referenced by that name in the body.
    pub name: String,
    /// One of [`ColumnType::FUNCTION`].
    #[serde(rename = "type")]
    #[schemars(schema_with = "function_type")]
    pub ty: ColumnType,
    /// Declared default. Absent means required.
    #[serde(default, deserialize_with = "default_entry")]
    pub default: DefaultEntry,
}

/// A parameter default in three states: a missing key, `null`, or a value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum DefaultEntry {
    /// No `default` key: the parameter is required.
    #[default]
    Absent,
    /// `default: null`: a declared `NULL` default.
    Null,
    /// Any other JSON value. Only a string, number or boolean passes validation.
    Value(Value),
}

fn default_entry<'de, D: Deserializer<'de>>(d: D) -> Result<DefaultEntry, D::Error> {
    Ok(match Value::deserialize(d)? {
        Value::Null => DefaultEntry::Null,
        other => DefaultEntry::Value(other),
    })
}

impl JsonSchema for DefaultEntry {
    fn schema_name() -> Cow<'static, str> {
        "DefaultEntry".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({ "type": ["string", "number", "boolean", "null"] })
    }
}

/// Schema of a function parameter or column type: the [`ColumnType::FUNCTION`] tokens.
fn function_type(_: &mut SchemaGenerator) -> Schema {
    json_schema!({ "type": "string", "enum": function_tokens() })
}

fn function_tokens() -> Vec<&'static str> {
    ColumnType::FUNCTION.iter().map(|ty| ty.token()).collect()
}

/// How a function answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReturnsEntry {
    /// One value of the type.
    Scalar(ColumnType),
    /// Rows shaped like the Operational table with this label.
    Setof(String),
    /// Rows with these columns.
    Table(Vec<ReturnColumn>),
    /// No reply.
    Void,
}

/// One `returns: { table: [...] }` column.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReturnColumn {
    /// Column name.
    pub name: String,
    /// One of [`ColumnType::FUNCTION`].
    #[serde(rename = "type")]
    #[schemars(schema_with = "function_type")]
    pub ty: ColumnType,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct TableForm {
    table: Vec<ReturnColumn>,
}

impl<'de> Deserialize<'de> for ReturnsEntry {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match Value::deserialize(d)? {
            Value::String(text) => parse_returns_text(&text).map_err(D::Error::custom),
            map @ Value::Object(_) => TableForm::deserialize(map)
                .map(|form| Self::Table(form.table))
                .map_err(D::Error::custom),
            _ => Err(D::Error::custom(
                "returns: expected a type token, `void`, `setof <label>` or `{ table: [...] }`",
            )),
        }
    }
}

impl JsonSchema for ReturnsEntry {
    fn schema_name() -> Cow<'static, str> {
        "ReturnsEntry".into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let mut tokens = function_tokens();
        tokens.push("void");
        json_schema!({
            "oneOf": [
                { "type": "string", "enum": tokens },
                { "type": "string", "pattern": r"^setof \S+$" },
                generator.subschema_for::<TableForm>(),
            ]
        })
    }
}

fn parse_returns_text(text: &str) -> Result<ReturnsEntry, String> {
    if text == "void" {
        return Ok(ReturnsEntry::Void);
    }
    let scalar = ColumnType::deserialize(Value::String(text.to_owned()));
    if let Some(ty) = scalar.ok().filter(|ty| ColumnType::FUNCTION.contains(ty)) {
        return Ok(ReturnsEntry::Scalar(ty));
    }
    match text.strip_prefix("setof ") {
        Some(label) if !label.is_empty() && !label.contains(char::is_whitespace) => {
            Ok(ReturnsEntry::Setof(label.to_owned()))
        }
        _ => Err(format!("returns: unknown form `{text}`")),
    }
}

/// Postgres volatility.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Volatility {
    /// May change data and give different results per call.
    #[default]
    Volatile,
    /// Reads only; same result inside one statement.
    Stable,
    /// Pure.
    Immutable,
}

/// Why a function declaration was refused. The function name rides on [`OrgError::Function`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FunctionProblem {
    /// A function, parameter or column name breaks the D-SF1 grammar.
    #[error("{what} `{name}` is not a valid name")]
    BadName {
        /// Function, parameter or column.
        what: &'static str,
        /// The rejected name.
        name: String,
    },
    /// Two entries share a function name.
    #[error("declared twice")]
    DuplicateFunction,
    /// Two parameters share a name.
    #[error("parameter `{name}` declared twice")]
    DuplicateParam {
        /// Repeated parameter.
        name: String,
    },
    /// Two `returns table` columns share a name.
    #[error("column `{name}` declared twice")]
    DuplicateColumn {
        /// Repeated column.
        name: String,
    },
    /// A parameter and a `returns table` column share a name.
    #[error("parameter `{name}` shares a name with a returned column")]
    ParamIsColumn {
        /// Shared name.
        name: String,
    },
    /// A parameter is named like a result filter.
    #[error("parameter name `{name}` is reserved")]
    ReservedParam {
        /// Reserved name.
        name: String,
    },
    /// A type outside [`ColumnType::FUNCTION`].
    #[error("type `{ty}` is not offered for functions")]
    BadType {
        /// The token.
        ty: &'static str,
    },
    /// `returns: { table: [] }`.
    #[error("`returns table` has no column")]
    NoColumns,
    /// Empty body.
    #[error("sql is empty")]
    EmptySql,
    /// A default that is not null, a string, a number or a boolean.
    #[error("parameter `{name}`: default must be null, a string, a number or a boolean")]
    BadDefault {
        /// Parameter.
        name: String,
    },
}

impl ColumnType {
    /// Tokens a function parameter or return column may use (D-SF1).
    pub const FUNCTION: [ColumnType; 8] = [
        Self::Bigint,
        Self::Integer,
        Self::DoublePrecision,
        Self::Boolean,
        Self::Text,
        Self::Varchar,
        Self::Timestamp,
        Self::Timestamptz,
    ];
}

fn name_fits(name: &str, first_ok: impl Fn(u8) -> bool) -> bool {
    let bytes = name.as_bytes();
    let Some((&first, rest)) = bytes.split_first() else {
        return false;
    };
    bytes.len() <= MAX_NAME_BYTES
        && first_ok(first)
        && rest
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}

fn check_name(
    what: &'static str,
    name: &str,
    first_ok: fn(u8) -> bool,
) -> Result<(), FunctionProblem> {
    if name_fits(name, first_ok) {
        return Ok(());
    }
    Err(FunctionProblem::BadName {
        what,
        name: name.to_owned(),
    })
}

fn check_type(ty: ColumnType) -> Result<(), FunctionProblem> {
    if ColumnType::FUNCTION.contains(&ty) {
        return Ok(());
    }
    Err(FunctionProblem::BadType { ty: ty.token() })
}

/// A string, number or boolean. A string cannot hold NUL, which Postgres text refuses.
fn default_fits(value: &Value) -> bool {
    match value {
        Value::String(text) => !text.contains('\0'),
        Value::Number(_) | Value::Bool(_) => true,
        _ => false,
    }
}

impl FunctionEntry {
    fn validate(&self) -> Result<(), FunctionProblem> {
        check_name("function", &self.name, |b| b.is_ascii_lowercase())?;
        if self.sql.trim().is_empty() {
            return Err(FunctionProblem::EmptySql);
        }
        let mut params = BTreeSet::new();
        for param in &self.params {
            check_name("parameter", &param.name, |b| {
                b.is_ascii_lowercase() || b == b'_'
            })?;
            if RESERVED_PARAMS.contains(&param.name.as_str()) {
                return Err(FunctionProblem::ReservedParam {
                    name: param.name.clone(),
                });
            }
            if !params.insert(param.name.as_str()) {
                return Err(FunctionProblem::DuplicateParam {
                    name: param.name.clone(),
                });
            }
            check_type(param.ty)?;
            if matches!(&param.default, DefaultEntry::Value(v) if !default_fits(v)) {
                return Err(FunctionProblem::BadDefault {
                    name: param.name.clone(),
                });
            }
        }
        match &self.returns {
            ReturnsEntry::Scalar(ty) => check_type(*ty),
            ReturnsEntry::Table(columns) => validate_columns(columns, &params),
            ReturnsEntry::Setof(_) | ReturnsEntry::Void => Ok(()),
        }
    }
}

fn validate_columns(
    columns: &[ReturnColumn],
    params: &BTreeSet<&str>,
) -> Result<(), FunctionProblem> {
    if columns.is_empty() {
        return Err(FunctionProblem::NoColumns);
    }
    let mut seen = BTreeSet::new();
    for column in columns {
        check_name("column", &column.name, |b| {
            b.is_ascii_lowercase() || b == b'_'
        })?;
        if !seen.insert(column.name.as_str()) {
            return Err(FunctionProblem::DuplicateColumn {
                name: column.name.clone(),
            });
        }
        if params.contains(column.name.as_str()) {
            return Err(FunctionProblem::ParamIsColumn {
                name: column.name.clone(),
            });
        }
        check_type(column.ty)?;
    }
    Ok(())
}

/// D-SF1: shape of every `functions` entry and no function name twice.
pub(crate) fn validate_functions(functions: &[FunctionEntry]) -> Result<(), OrgError> {
    let mut names = BTreeSet::new();
    for function in functions {
        let refuse = |problem| OrgError::Function {
            name: function.name.clone(),
            problem,
        };
        function.validate().map_err(refuse)?;
        if !names.insert(function.name.as_str()) {
            return Err(refuse(FunctionProblem::DuplicateFunction));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::OrgDocument;

    fn decode(functions: Value) -> Result<OrgDocument, OrgError> {
        let doc = json!({
            "tables": { "orders": {
                "kind": "operational", "key": ["id"],
                "columns": [{ "name": "id", "type": "bigint", "nullable": false }]
            }},
            "functions": functions,
        });
        OrgDocument::from_authored(&doc.to_string())
    }

    fn refusal(functions: Value) -> String {
        decode(functions).expect_err("refuse").to_string()
    }

    fn entry(extra: Value) -> Value {
        let mut base = json!({
            "name": "f", "returns": "bigint", "sql": "SELECT 1"
        });
        base.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        base
    }

    #[test]
    fn decodes_every_return_form_and_default_state() {
        let doc = decode(json!([
            entry(json!({
                "params": [
                    { "name": "a", "type": "text" },
                    { "name": "b", "type": "text", "default": null },
                    { "name": "c", "type": "bigint", "default": 3 }
                ],
                "volatility": "stable"
            })),
            entry(json!({ "name": "g", "returns": "double precision" })),
            entry(json!({ "name": "h", "returns": "void" })),
            entry(json!({ "name": "i", "returns": "setof orders" })),
            entry(json!({
                "name": "j", "returns": { "table": [{ "name": "id", "type": "bigint" }] }
            })),
        ]))
        .expect("decode");
        let f = &doc.functions;
        assert_eq!(f[0].volatility, Volatility::Stable);
        assert_eq!(f[0].params[0].default, DefaultEntry::Absent);
        assert_eq!(f[0].params[1].default, DefaultEntry::Null);
        assert_eq!(f[0].params[2].default, DefaultEntry::Value(json!(3)));
        assert_eq!(
            f[1].returns,
            ReturnsEntry::Scalar(ColumnType::DoublePrecision)
        );
        assert_eq!(f[1].volatility, Volatility::Volatile);
        assert_eq!(f[2].returns, ReturnsEntry::Void);
        assert_eq!(f[3].returns, ReturnsEntry::Setof("orders".into()));
        assert!(matches!(&f[4].returns, ReturnsEntry::Table(c) if c.len() == 1));
    }

    #[test]
    fn refuses_bad_shapes_at_decode() {
        for returns in [
            json!("numeric"),
            json!("setof"),
            json!("setof a b"),
            json!(3),
        ] {
            assert!(refusal(json!([entry(json!({ "returns": returns }))])).contains("returns"));
        }
        assert!(refusal(json!([entry(json!({ "extra": 1 }))])).contains("unknown field"));
    }

    #[test]
    fn refuses_each_function_rule() {
        let cases = [
            (json!({ "name": "Bad" }), "not a valid name"),
            (json!({ "name": "_f" }), "not a valid name"),
            (json!({ "name": "a".repeat(64) }), "not a valid name"),
            (json!({ "sql": "  " }), "sql is empty"),
            (
                json!({ "params": [{ "name": "limit", "type": "text" }] }),
                "reserved",
            ),
            (
                json!({ "params": [{ "name": "Q", "type": "text" }] }),
                "not a valid name",
            ),
            (
                json!({ "params": [{ "name": "p", "type": "text" }, { "name": "p", "type": "text" }] }),
                "declared twice",
            ),
            (
                json!({ "params": [{ "name": "p", "type": "bytea" }] }),
                "not offered",
            ),
            (
                json!({ "params": [{ "name": "p", "type": "jsonb" }] }),
                "not offered",
            ),
            (
                json!({ "params": [{ "name": "p", "type": "text", "default": [1] }] }),
                "default must be",
            ),
            (
                json!({ "params": [{ "name": "p", "type": "text", "default": {} }] }),
                "default must be",
            ),
            (
                json!({ "returns": { "table": [{ "name": "id", "type": "bytea" }] } }),
                "not offered",
            ),
            (json!({ "returns": { "table": [] } }), "no column"),
            (
                json!({ "returns": { "table": [
                    { "name": "id", "type": "bigint" }, { "name": "id", "type": "text" }
                ] } }),
                "column `id` declared twice",
            ),
            (
                json!({
                    "params": [{ "name": "id", "type": "bigint" }],
                    "returns": { "table": [{ "name": "id", "type": "bigint" }] }
                }),
                "shares a name",
            ),
        ];
        for (extra, needle) in cases {
            let text = refusal(json!([entry(extra)]));
            assert!(text.contains(needle), "{needle}: {text}");
            assert!(text.contains("function `"), "names the function: {text}");
        }
    }

    #[test]
    fn refuses_a_repeated_function_name() {
        let text = refusal(json!([entry(json!({})), entry(json!({}))]));
        assert!(text.contains("declared twice"), "{text}");
    }
}
