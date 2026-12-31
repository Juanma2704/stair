// SPDX-License-Identifier: Apache-2.0
//! # DEPRECATED / STOPPED (2026-09-08)
//!
//! Failed Phase-8 ontology-action attempt. Not production. Do not extend,
//! cite as law, or ship. Redesign from scratch in a later session.
//! Historical reference only of a rejected approach.

//! Serving-Postgres column facts. One `information_schema.columns` query; no PK.
//!
//! [`CastToken`] is the closed allowlist interpolated into statement text.
//! [`column_facts`] does not reuse the sink discover query and does not share
//! code with RisingWave `relation_columns`.

use crate::ids::{ColumnName, ObjectName};
use crate::write::{LogicalType, WriteError};

use super::config::PgSchema;
use super::error::{config, from_driver};
use super::session::PgSession;
use super::types::logical_to_ddl;

const FACTS_SQL: &str = "SELECT column_name, data_type, is_nullable \
     FROM information_schema.columns \
     WHERE table_schema = $1 AND table_name = $2 \
     ORDER BY ordinal_position";

/// Closed-allowlist SQL cast target. Interpolated into statement text; never a
/// pass-through of a catalog string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CastToken(&'static str);

impl CastToken {
    /// `information_schema.columns.data_type` spelling, or [`None`] when it is
    /// not a cast target (`ARRAY`, `USER-DEFINED`, and anything off the list).
    pub fn from_data_type(data_type: &str) -> Option<Self> {
        match data_type {
            "character varying" => Some(Self("character varying")),
            "text" => Some(Self("text")),
            "integer" => Some(Self("integer")),
            "bigint" => Some(Self("bigint")),
            "smallint" => Some(Self("smallint")),
            "numeric" => Some(Self("numeric")),
            "real" => Some(Self("real")),
            "double precision" => Some(Self("double precision")),
            "boolean" => Some(Self("boolean")),
            "date" => Some(Self("date")),
            "timestamp without time zone" => Some(Self("timestamp without time zone")),
            "timestamp with time zone" => Some(Self("timestamp with time zone")),
            "uuid" => Some(Self("uuid")),
            "json" => Some(Self("json")),
            "jsonb" => Some(Self("jsonb")),
            "ARRAY" | "USER-DEFINED" => None,
            _ => None,
        }
    }

    /// Token written after `::` in statement text.
    pub fn as_str(&self) -> &'static str {
        self.0
    }
}

impl From<LogicalType> for CastToken {
    fn from(ty: LogicalType) -> Self {
        Self(logical_to_ddl(ty))
    }
}

/// One column observed on a serving-Postgres table, in ordinal order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnFacts {
    /// Column name.
    pub name: ColumnName,
    /// Allowlisted cast token, or [`None`] when the column cannot be a CTE cast.
    pub cast: Option<CastToken>,
    /// `information_schema.columns.is_nullable = 'YES'`.
    pub nullable: bool,
}

/// Columns of `schema.table` in ordinal order.
///
/// [`None`] when the result is empty (the table does not exist).
///
/// # Errors
///
/// Returns a classified [`WriteError`] when the driver fails or a row cannot
/// be decoded.
pub async fn column_facts(
    session: &mut PgSession,
    schema: &PgSchema,
    table: &ObjectName,
) -> Result<Option<Vec<ColumnFacts>>, WriteError> {
    tracing::debug!(statement = FACTS_SQL, params = 2, "postgres query");
    let schema_s = schema.as_str();
    let table_s = table.as_str();
    let rows = session
        .client()?
        .query(FACTS_SQL, &[&schema_s, &table_s])
        .await
        .map_err(from_driver)?;
    if rows.is_empty() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let col_name: String = row.try_get(0).map_err(|_| config())?;
        let data_type: String = row.try_get(1).map_err(|_| config())?;
        let is_nullable: String = row.try_get(2).map_err(|_| config())?;
        out.push(ColumnFacts {
            name: ColumnName::new(col_name),
            cast: CastToken::from_data_type(&data_type),
            nullable: is_nullable == "YES",
        });
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowlisted_data_types_are_verbatim_tokens() {
        for spelling in [
            "character varying",
            "text",
            "integer",
            "bigint",
            "smallint",
            "numeric",
            "real",
            "double precision",
            "boolean",
            "date",
            "timestamp without time zone",
            "timestamp with time zone",
            "uuid",
            "json",
            "jsonb",
        ] {
            let tok = CastToken::from_data_type(spelling).expect(spelling);
            assert_eq!(tok.as_str(), spelling, "{spelling}");
        }
    }

    #[test]
    fn array_and_user_defined_are_none() {
        assert_eq!(CastToken::from_data_type("ARRAY"), None);
        assert_eq!(CastToken::from_data_type("USER-DEFINED"), None);
    }

    #[test]
    fn off_list_spellings_are_none() {
        assert_eq!(CastToken::from_data_type("bytea"), None);
        assert_eq!(CastToken::from_data_type("varchar"), None);
        assert_eq!(CastToken::from_data_type("TEXT"), None);
    }

    #[test]
    fn numeric_stays_numeric_not_double_precision() {
        let tok = CastToken::from_data_type("numeric").expect("numeric");
        assert_eq!(tok.as_str(), "numeric");
        assert_ne!(tok.as_str(), logical_to_ddl(LogicalType::DoublePrecision));
    }

    #[test]
    fn from_logical_matches_logical_to_ddl() {
        for ty in [
            LogicalType::BigInt,
            LogicalType::DoublePrecision,
            LogicalType::Boolean,
            LogicalType::Timestamp,
            LogicalType::Timestamptz,
            LogicalType::Varchar,
        ] {
            assert_eq!(CastToken::from(ty).as_str(), logical_to_ddl(ty));
        }
    }

    #[test]
    fn facts_sql_is_one_columns_query_without_pk() {
        assert!(FACTS_SQL.contains("information_schema.columns"));
        assert!(FACTS_SQL.contains("is_nullable"));
        assert!(!FACTS_SQL.contains("table_constraints"));
        assert!(!FACTS_SQL.contains("key_column_usage"));
        assert_eq!(FACTS_SQL.matches("SELECT").count(), 1);
    }
}
