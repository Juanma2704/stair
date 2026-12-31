// SPDX-License-Identifier: Apache-2.0
//! Lake record codec and JSON projection. Leaf crate: no `stair-*` dependency.

mod decode;
mod encode;
mod identity;
mod keys;
mod layout;
mod position;
mod project;
#[cfg(test)]
mod project_tests;
mod value;
mod wire;

pub use decode::{DecodeError, Decoded, Fault, Skew, decode};
pub use encode::{EncodeError, EncodedPut, encode_cdc_delete, encode_cdc_put, encode_put};
pub use identity::append_only_digest;
pub use keys::{CanonicalKey, KeyError, KeyKind, canonical_key, classify_key};
pub use layout::{
    ColumnId, Identity, LakeColumn, LakeLayout, LakeType, LayoutError, LayoutSpec, Revision,
    StreamKind, TableId, WriteMode,
};
pub use position::{PositionClass, SourcePosition};
pub use project::{
    FieldType, ParseCell, ParseValue, Projected, ProjectedField, Projection, Refusal,
    RefusalReason, project,
};
pub use value::{CANONICAL_NAN_BITS, Cell, TS_MAX_US, TS_MIN_US, Value};

pub const FORMAT_1: u8 = 0x01;
/// Longest key in bytes (D-U1-2).
pub const MAX_KEY_BYTES: usize = 2_048;
/// Writer cap on `key.len() + value.len()`, format byte included (D-U1-7).
pub const MAX_RECORD_BYTES: usize = 524_288;
