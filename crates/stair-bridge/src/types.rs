// SPDX-License-Identifier: Apache-2.0
//! Column types and SQL literal vocabulary shared by every engine module.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::ids::ColumnName;

/// SQL column type. Variants are DDL tokens, not Python types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ColumnType {
    /// `INTEGER`
    Integer,
    /// `BIGINT`
    BigInt,
    /// `DOUBLE PRECISION`
    DoublePrecision,
    /// `TEXT`
    Text,
    /// `VARCHAR` (length from `information_schema` is discarded)
    Varchar,
    /// `BOOLEAN`
    Boolean,
    /// `DATE`
    Date,
    /// `TIMESTAMP`
    Timestamp,
    /// `TIMESTAMPTZ`
    Timestamptz,
    /// `INTERVAL`
    Interval,
    /// `BYTEA`
    Bytea,
}

impl ColumnType {
    /// DDL token written into `CREATE` / `ALTER`.
    pub const fn as_ddl(self) -> &'static str {
        match self {
            Self::Integer => "INTEGER",
            Self::BigInt => "BIGINT",
            Self::DoublePrecision => "DOUBLE PRECISION",
            Self::Text => "TEXT",
            Self::Varchar => "VARCHAR",
            Self::Boolean => "BOOLEAN",
            Self::Date => "DATE",
            Self::Timestamp => "TIMESTAMP",
            Self::Timestamptz => "TIMESTAMPTZ",
            Self::Interval => "INTERVAL",
            Self::Bytea => "BYTEA",
        }
    }

    /// `information_schema.columns.data_type` display name.
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::Integer => "integer",
            Self::BigInt => "bigint",
            Self::DoublePrecision => "double precision",
            Self::Text => "text",
            Self::Varchar => "character varying",
            Self::Boolean => "boolean",
            Self::Date => "date",
            Self::Timestamp => "timestamp without time zone",
            Self::Timestamptz => "timestamp with time zone",
            Self::Interval => "interval",
            Self::Bytea => "bytea",
        }
    }

    #[cfg(test)]
    const fn all() -> [Self; 11] {
        [
            Self::Integer,
            Self::BigInt,
            Self::DoublePrecision,
            Self::Text,
            Self::Varchar,
            Self::Boolean,
            Self::Date,
            Self::Timestamp,
            Self::Timestamptz,
            Self::Interval,
            Self::Bytea,
        ]
    }
}

impl fmt::Display for ColumnType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_ddl())
    }
}

impl FromStr for ColumnType {
    type Err = UnknownColumnType;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let collapsed: String = s
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_lowercase();
        match collapsed.as_str() {
            "integer" => Ok(Self::Integer),
            "bigint" => Ok(Self::BigInt),
            "double precision" => Ok(Self::DoublePrecision),
            "text" => Ok(Self::Text),
            "varchar" | "character varying" => Ok(Self::Varchar),
            "boolean" => Ok(Self::Boolean),
            "date" => Ok(Self::Date),
            "timestamp" | "timestamp without time zone" => Ok(Self::Timestamp),
            "timestamptz" | "timestamp with time zone" => Ok(Self::Timestamptz),
            "interval" => Ok(Self::Interval),
            "bytea" => Ok(Self::Bytea),
            _ => Err(UnknownColumnType { display: s.into() }),
        }
    }
}

/// A display or DDL string that names no [`ColumnType`].
#[derive(Debug, thiserror::Error)]
#[error("unknown column type {display}")]
pub struct UnknownColumnType {
    /// Raw `information_schema` / DDL string.
    pub display: String,
}

/// A named column. No value field — inference is illegal in this crate.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Column {
    /// Column name.
    pub name: ColumnName,
    /// Declared SQL type.
    pub ty: ColumnType,
}

impl Column {
    /// Named column of `ty`.
    pub fn new(name: ColumnName, ty: ColumnType) -> Self {
        Self { name, ty }
    }
}

/// SQL literal vocabulary for probe predicates, WITH-option values, and row writes.
///
/// `postgres` binds these via `ToSql` (P2.6). RisingWave INSERT renders them as
/// text literals (`simple_query`).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// SQL `NULL`.
    Null,
    /// Text / varchar literal.
    Text(String),
    /// Canonical JSON text, bound through `::text::jsonb` by the Postgres store.
    Json(String),
    /// 32-bit integer.
    Int(i32),
    /// 64-bit integer.
    BigInt(i64),
    /// Floating point.
    Float(f64),
    /// Boolean.
    Bool(bool),
    /// UTC instant as epoch milliseconds. INSERT renders RFC-3339.
    Timestamptz(i64),
    /// UTC instant as epoch microseconds, `TIMESTAMP` or `TIMESTAMPTZ`. The Lake planner, the
    /// Batch `runs` row and microsecond batch outputs produce it; `Timestamptz` keeps its
    /// millisecond meaning.
    TimestampMicros(i64),
    /// `BYTEA` bytes.
    Bytes(Vec<u8>),
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    #[test]
    fn ddl_round_trip_every_variant() {
        for ty in ColumnType::all() {
            assert_eq!(
                ColumnType::from_str(ty.as_ddl()).expect("ddl token"),
                ty,
                "from_str(as_ddl) for {ty:?}"
            );
            assert_eq!(
                ColumnType::from_str(ty.display_name()).expect("display name"),
                ty,
                "from_str(display_name) for {ty:?}"
            );
        }
    }

    #[test]
    fn from_str_is_case_insensitive() {
        assert_eq!(
            ColumnType::from_str("Double Precision").unwrap(),
            ColumnType::DoublePrecision
        );
        assert_eq!(
            ColumnType::from_str("TIMESTAMP WITH TIME ZONE").unwrap(),
            ColumnType::Timestamptz
        );
        assert_eq!(
            ColumnType::from_str("CHARACTER VARYING").unwrap(),
            ColumnType::Varchar
        );
    }

    #[test]
    fn unknown_display_type_preserves_input() {
        let UnknownColumnType { display } = ColumnType::from_str("geometry").unwrap_err();
        assert_eq!(display, "geometry");
    }

    #[test]
    fn column_has_no_value_field() {
        let col = Column::new(ColumnName::new("timestamp"), ColumnType::Integer);
        assert_eq!(col.name.as_str(), "timestamp");
        assert_eq!(col.ty, ColumnType::Integer);
    }
}

#[cfg(test)]
mod property_tests {
    use std::str::FromStr;

    use proptest::prelude::*;

    use super::ColumnType;

    fn any_column_type() -> impl Strategy<Value = ColumnType> {
        prop_oneof![
            Just(ColumnType::Integer),
            Just(ColumnType::BigInt),
            Just(ColumnType::DoublePrecision),
            Just(ColumnType::Text),
            Just(ColumnType::Varchar),
            Just(ColumnType::Boolean),
            Just(ColumnType::Date),
            Just(ColumnType::Timestamp),
            Just(ColumnType::Timestamptz),
            Just(ColumnType::Interval),
            Just(ColumnType::Bytea),
        ]
    }

    proptest! {
        #[test]
        fn from_str_as_ddl_is_identity(ty in any_column_type()) {
            prop_assert_eq!(ColumnType::from_str(ty.as_ddl()).unwrap(), ty);
        }

        #[test]
        fn from_str_display_name_is_identity(ty in any_column_type()) {
            prop_assert_eq!(ColumnType::from_str(ty.display_name()).unwrap(), ty);
        }
    }
}
