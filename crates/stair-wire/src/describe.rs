// SPDX-License-Identifier: Apache-2.0
//! The describe reply (`GET /tables/{table}/describe`).

use serde::{Deserialize, Serialize};

use crate::Operator;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Describe {
    pub name: String,
    pub kind: TableKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_mode: Option<WriteMode>,
    pub schema_revision: u64,
    pub key: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub producer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lookup: Option<Lookup>,
    pub warnings: Vec<Warning>,
    pub columns: Vec<DescribedColumn>,
    pub operations: Operations,
    pub limits: DescribeLimits,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct DescribedColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: ColumnType,
    pub nullable: bool,
    pub key: bool,
    pub operators: Vec<Operator>,
}

/// A column type as describe and the function list name it. `Other` holds a name this crate does
/// not know (PD16).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ColumnType {
    Integer,
    BigInt,
    DoublePrecision,
    Boolean,
    Timestamp,
    Timestamptz,
    Varchar,
    Text,
    Bytea,
    Jsonb,
    Other(String),
}

impl ColumnType {
    const KNOWN: [Self; 10] = [
        Self::Integer,
        Self::BigInt,
        Self::DoublePrecision,
        Self::Boolean,
        Self::Timestamp,
        Self::Timestamptz,
        Self::Varchar,
        Self::Text,
        Self::Bytea,
        Self::Jsonb,
    ];

    pub fn as_str(&self) -> &str {
        match self {
            Self::Integer => "integer",
            Self::BigInt => "bigint",
            Self::DoublePrecision => "double precision",
            Self::Boolean => "boolean",
            Self::Timestamp => "timestamp",
            Self::Timestamptz => "timestamptz",
            Self::Varchar => "varchar",
            Self::Text => "text",
            Self::Bytea => "bytea",
            Self::Jsonb => "jsonb",
            Self::Other(name) => name,
        }
    }

    pub fn parse(name: &str) -> ColumnType {
        Self::KNOWN
            .into_iter()
            .find(|known| known.as_str() == name)
            .unwrap_or_else(|| Self::Other(name.to_owned()))
    }
}

text_serde!(ColumnType, open);

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TableKind {
    Operational,
    Lake,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    Upsert,
    AppendOnly,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Operations {
    pub read: ReadOperations,
    pub insert: bool,
    pub upsert: UpsertOperation,
    pub update: bool,
    pub delete: bool,
    pub representation: bool,
    pub idempotency_key: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ReadOperations {
    pub allowed: bool,
    pub select: bool,
    pub order: bool,
    pub limit: bool,
    pub offset: bool,
    pub or: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct UpsertOperation {
    pub allowed: bool,
    pub on_conflict_required: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct DescribeLimits {
    pub max_rows: u64,
    pub max_body_rows: u64,
    pub max_in_list: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Lookup {
    pub key: Vec<String>,
    pub operators: Vec<Operator>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Warning {
    pub code: String,
    pub message: String,
    pub hint: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPERATIONS: &str = r#""operations":{"read":{"allowed":true,"select":true,"order":true,"limit":true,"offset":true,"or":false},"insert":true,"upsert":{"allowed":true,"on_conflict_required":false},"update":true,"delete":true,"representation":true,"idempotency_key":true}"#;
    const LIMITS: &str = r#""limits":{"max_rows":1000,"max_body_rows":500,"max_in_list":100}"#;

    #[test]
    fn round_trip_describe_keeps_key_order_and_optional_keys() {
        let operational = format!(
            r#"{{"name":"orders","kind":"operational","write_mode":"upsert","schema_revision":3,"key":["id"],"warnings":[],"columns":[{{"name":"id","type":"bigint","nullable":false,"key":true,"operators":["eq","neq","in","is"]}},{{"name":"price","type":"double precision","nullable":true,"key":false,"operators":["gt","lte"]}}],{OPERATIONS},{LIMITS}}}"#
        );
        let lake = format!(
            r#"{{"name":"events","kind":"lake","write_mode":"append_only","schema_revision":1,"key":["a","b"],"producer":"sink","lookup":{{"key":["a","b"],"operators":["eq","in"]}},"warnings":[{{"code":"no_key","message":"m","hint":"h"}}],"columns":[],{OPERATIONS},{LIMITS}}}"#
        );
        let no_mode = format!(
            r#"{{"name":"t","kind":"lake","schema_revision":0,"key":[],"warnings":[],"columns":[],{OPERATIONS},{LIMITS}}}"#
        );
        for body in [operational, lake, no_mode] {
            let parsed: Describe = serde_json::from_str(&body).unwrap();
            assert_eq!(serde_json::to_string(&parsed).unwrap(), body);
        }
    }

    #[test]
    fn round_trip_column_type_names_type_name_writes() {
        let names = [
            "integer",
            "bigint",
            "double precision",
            "boolean",
            "timestamp",
            "timestamptz",
            "varchar",
            "text",
            "bytea",
            "jsonb",
        ];
        for (ty, name) in ColumnType::KNOWN.into_iter().zip(names) {
            let json = format!("\"{name}\"");
            assert_eq!(serde_json::to_string(&ty).unwrap(), json);
            assert_eq!(serde_json::from_str::<ColumnType>(&json).unwrap(), ty);
        }
    }

    #[test]
    fn round_trip_kind_and_write_mode_in_snake_case() {
        for (kind, json) in [
            (TableKind::Operational, "\"operational\""),
            (TableKind::Lake, "\"lake\""),
        ] {
            assert_eq!(serde_json::to_string(&kind).unwrap(), json);
            assert_eq!(serde_json::from_str::<TableKind>(json).unwrap(), kind);
        }
        for (mode, json) in [
            (WriteMode::Upsert, "\"upsert\""),
            (WriteMode::AppendOnly, "\"append_only\""),
        ] {
            assert_eq!(serde_json::to_string(&mode).unwrap(), json);
            assert_eq!(serde_json::from_str::<WriteMode>(json).unwrap(), mode);
        }
    }

    #[test]
    fn unknown_column_type_reads_into_other_and_writes_back() {
        let parsed: ColumnType = serde_json::from_str("\"numeric\"").unwrap();
        assert_eq!(parsed, ColumnType::Other("numeric".to_owned()));
        assert_eq!(serde_json::to_string(&parsed).unwrap(), "\"numeric\"");
        assert_eq!(
            ColumnType::parse("double precision"),
            ColumnType::DoublePrecision
        );
    }
}
