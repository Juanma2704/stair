// SPDX-License-Identifier: Apache-2.0
use crate::layout::{ColumnId, LakeType};

/// 0001-01-01T00:00:00 UTC in microseconds since the Unix epoch.
pub const TS_MIN_US: i64 = -62_135_596_800_000_000;
/// 9999-12-31T23:59:59.999999 UTC in microseconds since the Unix epoch.
pub const TS_MAX_US: i64 = 253_402_300_799_999_999;
pub const CANONICAL_NAN_BITS: u64 = 0x7FF8_0000_0000_0000;

#[derive(Debug, Clone, PartialEq)]
pub struct Cell {
    pub column: ColumnId,
    pub value: Value,
}

/// A NULL is an absent cell; there is no `Null` variant (U1-L2).
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Integer(i32),
    Bigint(i64),
    DoublePrecision(f64),
    Boolean(bool),
    Timestamp(i64),
    Timestamptz(i64),
    Varchar(String),
    Text(String),
    Bytea(Vec<u8>),
}

impl Value {
    pub(crate) fn is_type(&self, ty: LakeType) -> bool {
        matches!(
            (ty, self),
            (LakeType::Integer, Value::Integer(_))
                | (LakeType::Text, Value::Text(_))
                | (LakeType::Bytea, Value::Bytea(_))
                | (LakeType::Bigint, Value::Bigint(_))
                | (LakeType::DoublePrecision, Value::DoublePrecision(_))
                | (LakeType::Boolean, Value::Boolean(_))
                | (LakeType::Timestamp, Value::Timestamp(_))
                | (LakeType::Timestamptz, Value::Timestamptz(_))
                | (LakeType::Varchar, Value::Varchar(_))
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;

    #[test]
    fn bounds_match_calendar_edges() {
        let min = DateTime::from_timestamp_micros(TS_MIN_US).unwrap();
        let max = DateTime::from_timestamp_micros(TS_MAX_US).unwrap();
        assert_eq!(min.to_rfc3339(), "0001-01-01T00:00:00+00:00");
        assert_eq!(max.to_rfc3339(), "9999-12-31T23:59:59.999999+00:00");
        assert!(f64::from_bits(CANONICAL_NAN_BITS).is_nan());
    }
}
