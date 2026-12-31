// SPDX-License-Identifier: Apache-2.0
//! The one place an org column token becomes each surface's type (PD-CT7).
//!
//! `frozen` is total. The other three answer `None` for the tokens no surface
//! stores: `date`, `interval` and `jsonb`.

use stair_batch::BatchType;
use stair_bridge::LogicalType;
use stair_catalog::FrozenType;
use stair_codec::LakeType;
use stair_org::ColumnType;

/// The catalog's frozen form of a declared token.
pub(crate) fn frozen(ty: ColumnType) -> FrozenType {
    match ty {
        ColumnType::Integer => FrozenType::Integer,
        ColumnType::Bigint => FrozenType::Bigint,
        ColumnType::DoublePrecision => FrozenType::DoublePrecision,
        ColumnType::Text => FrozenType::Text,
        ColumnType::Varchar => FrozenType::Varchar,
        ColumnType::Boolean => FrozenType::Boolean,
        ColumnType::Date => FrozenType::Date,
        ColumnType::Timestamp => FrozenType::Timestamp,
        ColumnType::Timestamptz => FrozenType::Timestamptz,
        ColumnType::Interval => FrozenType::Interval,
        ColumnType::Bytea => FrozenType::Bytea,
        ColumnType::Jsonb => FrozenType::Jsonb,
    }
}

/// The Lake record cell type, or `None` when format 1 does not store it.
pub(crate) fn lake(ty: FrozenType) -> Option<LakeType> {
    match ty {
        FrozenType::Integer => Some(LakeType::Integer),
        FrozenType::Bigint => Some(LakeType::Bigint),
        FrozenType::DoublePrecision => Some(LakeType::DoublePrecision),
        FrozenType::Text => Some(LakeType::Text),
        FrozenType::Varchar => Some(LakeType::Varchar),
        FrozenType::Boolean => Some(LakeType::Boolean),
        FrozenType::Timestamp => Some(LakeType::Timestamp),
        FrozenType::Timestamptz => Some(LakeType::Timestamptz),
        FrozenType::Bytea => Some(LakeType::Bytea),
        FrozenType::Date | FrozenType::Interval | FrozenType::Jsonb => None,
    }
}

/// The type a view query plans with, or `None` when the engine has none.
pub(crate) fn batch(ty: FrozenType) -> Option<BatchType> {
    match ty {
        FrozenType::Integer => Some(BatchType::Integer),
        FrozenType::Bigint => Some(BatchType::BigInt),
        FrozenType::DoublePrecision => Some(BatchType::DoublePrecision),
        FrozenType::Text => Some(BatchType::Text),
        FrozenType::Varchar => Some(BatchType::Varchar),
        FrozenType::Boolean => Some(BatchType::Boolean),
        FrozenType::Timestamp => Some(BatchType::Timestamp),
        FrozenType::Timestamptz => Some(BatchType::Timestamptz),
        FrozenType::Bytea => Some(BatchType::Bytea),
        FrozenType::Date | FrozenType::Interval | FrozenType::Jsonb => None,
    }
}

/// The relation column type, or `None` when no relation stores it.
pub(crate) fn logical(ty: FrozenType) -> Option<LogicalType> {
    match ty {
        FrozenType::Integer => Some(LogicalType::Integer),
        FrozenType::Bigint => Some(LogicalType::BigInt),
        FrozenType::DoublePrecision => Some(LogicalType::DoublePrecision),
        FrozenType::Text => Some(LogicalType::Text),
        FrozenType::Varchar => Some(LogicalType::Varchar),
        FrozenType::Boolean => Some(LogicalType::Boolean),
        FrozenType::Timestamp => Some(LogicalType::Timestamp),
        FrozenType::Timestamptz => Some(LogicalType::Timestamptz),
        FrozenType::Bytea => Some(LogicalType::Bytea),
        FrozenType::Date | FrozenType::Interval | FrozenType::Jsonb => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TWELVE: [ColumnType; 12] = [
        ColumnType::Integer,
        ColumnType::Bigint,
        ColumnType::DoublePrecision,
        ColumnType::Text,
        ColumnType::Varchar,
        ColumnType::Boolean,
        ColumnType::Date,
        ColumnType::Timestamp,
        ColumnType::Timestamptz,
        ColumnType::Interval,
        ColumnType::Bytea,
        ColumnType::Jsonb,
    ];

    #[test]
    fn ct_controller_type_pin_matrix() {
        for ty in TWELVE {
            let frozen = frozen(ty);
            let answers = [
                lake(frozen).is_some(),
                logical(frozen).is_some(),
                batch(frozen).is_some(),
            ];
            let expected = ty.is_supported();
            assert_eq!(answers, [expected; 3], "{}", ty.token());
        }
        assert_eq!(TWELVE.len(), 12);
    }

    #[test]
    fn ct_controller_every_decoded_type_provisions() {
        for ty in ColumnType::SUPPORTED {
            let frozen = frozen(ty);
            assert!(
                logical(frozen).is_some(),
                "{} has no relation type",
                ty.token()
            );
            assert!(lake(frozen).is_some(), "{} has no lake type", ty.token());
        }
    }

    #[test]
    fn ct_controller_pairs_are_the_same_type() {
        assert_eq!(lake(FrozenType::Integer), Some(LakeType::Integer));
        assert_eq!(logical(FrozenType::Text), Some(LogicalType::Text));
        assert_eq!(lake(FrozenType::Bytea), Some(LakeType::Bytea));
    }
}
