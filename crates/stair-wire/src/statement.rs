// SPDX-License-Identifier: Apache-2.0
//! The statement request and reply (`POST /statements`).

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct StatementRequest {
    pub statement: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parameters: Vec<StatementParam>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_limit: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct StatementParam {
    pub name: String,
    pub value: String,
    #[serde(rename = "type")]
    pub ty: ParamType,
}

/// A parameter type: written in upper case, read in any case.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ParamType {
    String,
    Boolean,
    Int,
    Double,
    Date,
    Timestamp,
}

impl ParamType {
    const ALL: [Self; 6] = [
        Self::String,
        Self::Boolean,
        Self::Int,
        Self::Double,
        Self::Date,
        Self::Timestamp,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Boolean => "BOOLEAN",
            Self::Int => "INT",
            Self::Double => "DOUBLE",
            Self::Date => "DATE",
            Self::Timestamp => "TIMESTAMP",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|ty| ty.as_str().eq_ignore_ascii_case(text))
    }
}

text_serde!(ParamType, closed);

/// A statement reply. `R` is the row array: the server's values, or the core's raw text.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct StatementReply<R> {
    pub status: StatementStatus,
    pub manifest: Manifest,
    pub result: StatementRows<R>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct StatementStatus {
    pub state: String,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Manifest {
    pub format: String,
    pub schema: StatementSchema,
    pub total_row_count: u64,
    pub truncated: bool,
    pub sources: Vec<StatementSource>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct StatementSchema {
    pub column_count: u64,
    pub columns: Vec<StatementColumn>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct StatementColumn {
    pub name: String,
    pub type_name: String,
    pub position: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct StatementSource {
    pub table: String,
    pub engine: Engine,
    pub schema_revision: u64,
    pub mirror_position: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Engine {
    Postgres,
    Iceberg,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct StatementRows<R> {
    pub row_count: u64,
    pub data_array: R,
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    #[test]
    fn round_trip_param_type_reads_any_case_and_writes_upper() {
        for (ty, text) in [
            (ParamType::String, "STRING"),
            (ParamType::Boolean, "BOOLEAN"),
            (ParamType::Int, "INT"),
            (ParamType::Double, "DOUBLE"),
            (ParamType::Date, "DATE"),
            (ParamType::Timestamp, "TIMESTAMP"),
        ] {
            assert_eq!(serde_json::to_string(&ty).unwrap(), format!("\"{text}\""));
            assert_eq!(ParamType::parse(text), Some(ty));
            assert_eq!(ParamType::parse(&text.to_ascii_lowercase()), Some(ty));
        }
        assert_eq!(ParamType::parse("int"), Some(ParamType::Int));
        assert_eq!(serde_json::to_string(&ParamType::Int).unwrap(), "\"INT\"");
        assert_eq!(ParamType::parse("BLOB"), None);
    }

    #[test]
    fn round_trip_statement_request() {
        for body in [
            r#"{"statement":"SELECT 1 FROM t WHERE a = :a","parameters":[{"name":"a","value":"x","type":"STRING"}],"row_limit":5}"#,
            r#"{"statement":"SELECT 1"}"#,
        ] {
            let parsed: StatementRequest = serde_json::from_str(body).unwrap();
            assert_eq!(serde_json::to_string(&parsed).unwrap(), body);
        }
        let lower = r#"{"statement":"x","parameters":[{"name":"a","value":"1","type":"int"}]}"#;
        let parsed: StatementRequest = serde_json::from_str(lower).unwrap();
        assert_eq!(parsed.parameters[0].ty, ParamType::Int);
    }

    #[test]
    fn statement_request_refuses_what_the_server_refuses() {
        for body in [
            r#"{"statement":"SELECT 1","wait_timeout":"5s"}"#,
            r#"{"parameters":[]}"#,
            r#"{"statement":"x","parameters":[{"name":"a","value":"1","type":"INT","extra":1}]}"#,
            r#"{"statement":"x","parameters":[{"name":"a","value":"1","type":"BLOB"}]}"#,
            r#"{"statement":"x","row_limit":-1}"#,
        ] {
            assert!(
                serde_json::from_str::<StatementRequest>(body).is_err(),
                "{body}"
            );
        }
    }

    #[test]
    fn round_trip_statement_reply_and_engines() {
        let body = r#"{"status":{"state":"SUCCEEDED"},"manifest":{"format":"JSON_ARRAY","schema":{"column_count":1,"columns":[{"name":"a","type_name":"int4","position":0}]},"total_row_count":1,"truncated":false,"sources":[{"table":"t","engine":"postgres","schema_revision":3,"mirror_position":null},{"table":"l","engine":"iceberg","schema_revision":1,"mirror_position":"p"}]},"result":{"row_count":1,"data_array":[[1]]}}"#;
        let parsed: StatementReply<Vec<Vec<Value>>> = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.manifest.sources[1].engine, Engine::Iceberg);
        assert_eq!(serde_json::to_string(&parsed).unwrap(), body);
    }
}
