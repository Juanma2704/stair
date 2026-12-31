// SPDX-License-Identifier: Apache-2.0
//! Closed refusals for the schema payload. No variant carries payload bytes.

/// Why a stored schema or declaration is refused (AUTH-18.3). A read never
/// defaults, skips a field or guesses a nearest type.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaReadError {
    #[error("no such revision or side row")]
    Missing,
    #[error("unknown format")]
    UnknownFormat,
    #[error("unknown tag")]
    UnknownTag,
    #[error("truncated bytes")]
    Truncated,
    #[error("trailing bytes")]
    Trailing,
    #[error("non-canonical encoding")]
    NonCanonical,
    #[error("payload digest mismatch")]
    DigestMismatch,
    #[error("payload disagrees with its row")]
    RowMismatch,
    #[error("payload breaks an invariant: {0}")]
    Defect(#[from] SchemaDefect),
}

/// An SCH-S1.3, AUTH-4.3 or AUTH-18.4 b invariant that does not hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SchemaDefect {
    #[error("duplicate column id")]
    DuplicateColumnId,
    #[error("column id above max_column_id")]
    ColumnIdAboveMax,
    #[error("position set on a dropped column or missing on a live one")]
    LivenessMismatch,
    #[error("live positions are not 1..=n")]
    PositionGap,
    #[error("duplicate live column name")]
    DuplicateLiveName,
    #[error("retyped_from does not name a column dropped in added_in")]
    RetypeBroken,
    #[error("non-null column added after the first revision")]
    NonNullAfterFirst,
    #[error("invalid Parse presence metadata")]
    ParsePresenceInvalid,
    #[error("table list names a missing or dropped column")]
    TableIdNotLive,
    #[error("base_schema_version does not precede schema_version")]
    BaseVersionInvalid,
    #[error("InitialEmpty revision reads itself")]
    SelfInput,
    #[error("max_column_id decreased from the base")]
    MaxColumnIdDecreased,
    #[error("column id dropped, changed or reallocated")]
    ColumnIdReused,
    #[error("origin.inputs names a revision outside the pins and group")]
    InputNotAllowed,
    #[error("duplicate declared column name")]
    DuplicateDeclaredName,
}
