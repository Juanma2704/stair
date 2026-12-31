// SPDX-License-Identifier: Apache-2.0
//! The one lossless rule (D-CY4): may an Arrow value be stored in a declared type?
//!
//! Pure functions over Arrow types. No bridge, no org: callers convert their
//! own type into [`BatchType`].

use std::fmt;

use arrow::datatypes::{DataType, TimeUnit};

/// The nine tokens a Batch table reads and writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchType {
    /// `integer`.
    Integer,
    /// `bigint`.
    BigInt,
    /// `double precision`.
    DoublePrecision,
    /// `text`.
    Text,
    /// `varchar`.
    Varchar,
    /// `boolean`.
    Boolean,
    /// `bytea`.
    Bytea,
    /// `timestamp`.
    Timestamp,
    /// `timestamptz`.
    Timestamptz,
}

impl fmt::Display for BatchType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Integer => "integer",
            Self::BigInt => "bigint",
            Self::DoublePrecision => "double precision",
            Self::Text => "text",
            Self::Varchar => "varchar",
            Self::Boolean => "boolean",
            Self::Bytea => "bytea",
            Self::Timestamp => "timestamp",
            Self::Timestamptz => "timestamptz",
        })
    }
}

impl BatchType {
    /// The Arrow type a query reads this token as.
    pub(crate) fn arrow(self) -> DataType {
        match self {
            Self::Integer => DataType::Int32,
            Self::BigInt => DataType::Int64,
            Self::DoublePrecision => DataType::Float64,
            Self::Text | Self::Varchar => DataType::Utf8,
            Self::Boolean => DataType::Boolean,
            Self::Bytea => DataType::Binary,
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::Timestamptz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        }
    }
}

/// One declared output column of a Batch table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclaredColumn {
    /// Column name.
    pub name: String,
    /// Declared type.
    pub ty: BatchType,
    /// `false` is enforced by the writer, never proven at apply.
    pub nullable: bool,
}

/// A source type the destination cannot hold without loss.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lossy {
    /// Arrow type, as `Debug` prints it.
    pub source: String,
    /// The declared destination.
    pub dest: BatchType,
}

impl fmt::Display for Lossy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} does not fit {}", self.source, self.dest)
    }
}

impl std::error::Error for Lossy {}

/// Allow an exact match and the lossless widenings of D-CY4. Nothing else.
///
/// # Errors
///
/// [`Lossy`] for narrowing, `bigint` into `double precision`, `timestamp`
/// mixed with `timestamptz`, nanoseconds, decimals, dates and the rest.
pub fn fits(source: &DataType, dest: BatchType) -> Result<(), Lossy> {
    use DataType::{
        Binary, BinaryView, Boolean, Float32, Float64, Int8, Int16, Int32, Int64, LargeBinary,
        LargeUtf8, UInt8, UInt16, UInt32, Utf8, Utf8View,
    };
    let ok = match dest {
        BatchType::Integer => matches!(source, Int8 | Int16 | Int32 | UInt8 | UInt16),
        BatchType::BigInt => matches!(
            source,
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32
        ),
        BatchType::DoublePrecision => matches!(source, Float32 | Float64),
        BatchType::Text | BatchType::Varchar => matches!(source, Utf8 | LargeUtf8 | Utf8View),
        BatchType::Boolean => matches!(source, Boolean),
        BatchType::Bytea => matches!(source, Binary | LargeBinary | BinaryView),
        BatchType::Timestamp => {
            matches!(source, DataType::Timestamp(unit, None) if !is_nanos(unit))
        }
        BatchType::Timestamptz => {
            matches!(source, DataType::Timestamp(unit, Some(_)) if !is_nanos(unit))
        }
    };
    if ok {
        Ok(())
    } else {
        Err(Lossy {
            source: format!("{source:?}"),
            dest,
        })
    }
}

fn is_nanos(unit: &TimeUnit) -> bool {
    matches!(unit, TimeUnit::Nanosecond)
}

/// A timestamp that overflows `i64` microseconds or falls outside years 0001 to 9999.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("timestamp is outside years 0001 to 9999 or overflows microseconds")]
pub struct TimestampRange;

const MIN_MICROS: i64 = -62_135_596_800_000_000;
const MAX_MICROS: i64 = 253_402_300_799_999_999;

/// Scale `raw` of `unit` to microseconds. Checked: nothing wraps or saturates.
/// Nanoseconds are refused; the query casts them.
///
/// # Errors
///
/// [`TimestampRange`] on overflow, nanoseconds, or a result outside years 0001 to 9999.
pub fn to_micros(unit: TimeUnit, raw: i64) -> Result<i64, TimestampRange> {
    let micros = match unit {
        TimeUnit::Second => raw.checked_mul(1_000_000),
        TimeUnit::Millisecond => raw.checked_mul(1_000),
        TimeUnit::Microsecond => Some(raw),
        TimeUnit::Nanosecond => None,
    };
    micros
        .filter(|m| (MIN_MICROS..=MAX_MICROS).contains(m))
        .ok_or(TimestampRange)
}

#[cfg(test)]
mod tests {
    use super::*;
    use BatchType::*;

    fn ts(unit: TimeUnit, zone: Option<&str>) -> DataType {
        DataType::Timestamp(unit, zone.map(Into::into))
    }

    #[test]
    fn ct_batch_fits_matrix() {
        let accept = [
            (DataType::Int8, Integer),
            (DataType::Int32, Integer),
            (DataType::Int32, BigInt),
            (DataType::Int64, BigInt),
            (DataType::Float32, DoublePrecision),
            (ts(TimeUnit::Second, None), Timestamp),
            (ts(TimeUnit::Millisecond, None), Timestamp),
            (ts(TimeUnit::Microsecond, None), Timestamp),
            (ts(TimeUnit::Microsecond, Some("UTC")), Timestamptz),
            (DataType::Utf8, Text),
            (DataType::Utf8, Varchar),
            (DataType::Binary, Bytea),
        ];
        for (source, dest) in accept {
            assert_eq!(fits(&source, dest), Ok(()), "{source:?} into {dest}");
        }
        let refuse = [
            (DataType::Int64, Integer),
            (DataType::UInt64, BigInt),
            (DataType::Int64, DoublePrecision),
            (ts(TimeUnit::Microsecond, None), Timestamptz),
            (ts(TimeUnit::Microsecond, Some("UTC")), Timestamp),
            (ts(TimeUnit::Nanosecond, None), Timestamp),
            (DataType::Decimal128(10, 2), DoublePrecision),
            (DataType::Date32, Timestamp),
            (DataType::Utf8, Bytea),
        ];
        for (source, dest) in refuse {
            assert!(fits(&source, dest).is_err(), "{source:?} into {dest}");
        }
    }

    #[test]
    fn ct_batch_to_micros_bounds() {
        let s = TimeUnit::Second;
        assert!(to_micros(s, i64::MAX).is_err());
        assert!(to_micros(s, -62_135_596_801).is_err());
        assert_eq!(to_micros(s, -62_135_596_800), Ok(MIN_MICROS));
        assert_eq!(
            to_micros(TimeUnit::Microsecond, 253_402_300_799_999_999),
            Ok(MAX_MICROS)
        );
        assert!(to_micros(s, 253_402_300_800).is_err());
        assert!(to_micros(TimeUnit::Millisecond, i64::MAX / 500).is_err());
        assert!(to_micros(TimeUnit::Nanosecond, 0).is_err());
    }
}
