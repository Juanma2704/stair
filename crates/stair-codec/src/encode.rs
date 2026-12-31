// SPDX-License-Identifier: Apache-2.0
use bytes::Bytes;
use prost::Message;

use crate::keys::position_key;
use crate::layout::{ColumnId, Identity, LakeLayout, StreamKind};
use crate::position::{PositionClass, SourcePosition};
use crate::value::{CANONICAL_NAN_BITS, Cell, TS_MAX_US, TS_MIN_US, Value};
use crate::wire::{LakeRecord, WireCell};
use crate::{KeyError, MAX_RECORD_BYTES, append_only_digest, canonical_key};

/// Key and value of one put. `value` starts with the format byte.
#[derive(Debug, PartialEq, Eq)]
pub struct EncodedPut {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    #[error("arrival time is not positive")]
    ArrivalNotPositive,
    #[error("column {} is repeated", .0.get())]
    RepeatedCell(ColumnId),
    #[error("column {} is not live", .0.get())]
    ColumnNotLive(ColumnId),
    #[error("column {} has the wrong type", .0.get())]
    TypeMismatch(ColumnId),
    #[error("column {} contains U+0000", .0.get())]
    NulInText(ColumnId),
    #[error("column {} is outside 0001-9999", .0.get())]
    TimestampOutOfRange(ColumnId),
    #[error("key column {} is absent", .0.get())]
    NullKey(ColumnId),
    #[error("column {} is required", .0.get())]
    MissingRequired(ColumnId),
    #[error("key column {} is empty", .0.get())]
    EmptyKey(ColumnId),
    #[error("key is too long")]
    KeyTooLong,
    #[error("record is too large")]
    RecordTooLarge,
    #[error("layout is on the wrong stream kind")]
    StreamKind,
    #[error("column {} is not a key column", .0.get())]
    NotKeyColumn(ColumnId),
    #[error("a keyless layout has no delete record")]
    KeylessDelete,
}

/// First failure wins, in the program § 4.1 order. A Table API put only.
pub fn encode_put(
    layout: &LakeLayout,
    arrived_at_us: i64,
    cells: Vec<Cell>,
) -> Result<EncodedPut, EncodeError> {
    if layout.stream() != StreamKind::TableApi {
        return Err(EncodeError::StreamKind);
    }
    encode_row(layout, arrived_at_us, None, false, cells)
}

/// A CDC put: a full row with its source position. `commit_us` is the source commit time.
pub fn encode_cdc_put(
    layout: &LakeLayout,
    commit_us: i64,
    source: SourcePosition,
    cells: Vec<Cell>,
) -> Result<EncodedPut, EncodeError> {
    if layout.stream() != StreamKind::Cdc {
        return Err(EncodeError::StreamKind);
    }
    encode_row(layout, commit_us, Some(source), false, cells)
}

/// A CDC delete record: a value holding exactly the key cells, never a tombstone (D-U1-6).
pub fn encode_cdc_delete(
    layout: &LakeLayout,
    commit_us: i64,
    source: SourcePosition,
    key: Vec<Cell>,
) -> Result<EncodedPut, EncodeError> {
    if layout.stream() != StreamKind::Cdc {
        return Err(EncodeError::StreamKind);
    }
    if layout.identity() == Identity::Position {
        return Err(EncodeError::KeylessDelete);
    }
    encode_row(layout, commit_us, Some(source), true, key)
}

fn encode_row(
    layout: &LakeLayout,
    arrived_at_us: i64,
    source: Option<SourcePosition>,
    deleted: bool,
    mut cells: Vec<Cell>,
) -> Result<EncodedPut, EncodeError> {
    if arrived_at_us <= 0 {
        return Err(EncodeError::ArrivalNotPositive);
    }
    check_cells(layout, &mut cells)?;
    if deleted {
        check_only_key_cells(layout, &cells)?;
    } else {
        check_required(layout, &cells)?;
    }
    let key = put_key(layout, source, &cells)?;
    let value = encode_value(layout, arrived_at_us, source, deleted, cells);
    if key.len() + value.len() > MAX_RECORD_BYTES {
        return Err(EncodeError::RecordTooLarge);
    }
    Ok(EncodedPut {
        key: Bytes::from(key),
        value: Bytes::from(value),
    })
}

fn check_only_key_cells(layout: &LakeLayout, cells: &[Cell]) -> Result<(), EncodeError> {
    match cells
        .iter()
        .find(|cell| !layout.key().contains(&cell.column))
    {
        Some(cell) => Err(EncodeError::NotKeyColumn(cell.column)),
        None => Ok(()),
    }
}

fn check_cells(layout: &LakeLayout, cells: &mut [Cell]) -> Result<(), EncodeError> {
    cells.sort_by_key(|cell| cell.column);
    let revision = layout.revision();
    let mut previous = None;
    for cell in cells.iter_mut() {
        if previous == Some(cell.column) {
            return Err(EncodeError::RepeatedCell(cell.column));
        }
        previous = Some(cell.column);
        let Some(column) = layout.column(cell.column) else {
            return Err(EncodeError::ColumnNotLive(cell.column));
        };
        if !column.is_live(revision) {
            return Err(EncodeError::ColumnNotLive(cell.column));
        }
        if !cell.value.is_type(column.ty) {
            return Err(EncodeError::TypeMismatch(cell.column));
        }
        match &mut cell.value {
            Value::Varchar(text) | Value::Text(text) if text.as_bytes().contains(&0) => {
                return Err(EncodeError::NulInText(cell.column));
            }
            Value::Timestamp(us) | Value::Timestamptz(us)
                if !(TS_MIN_US..=TS_MAX_US).contains(us) =>
            {
                return Err(EncodeError::TimestampOutOfRange(cell.column));
            }
            Value::DoublePrecision(n) if n.is_nan() => {
                *n = f64::from_bits(CANONICAL_NAN_BITS);
            }
            _ => {}
        }
    }
    Ok(())
}

fn check_required(layout: &LakeLayout, cells: &[Cell]) -> Result<(), EncodeError> {
    for column in layout.columns() {
        if !column.is_live(layout.revision()) {
            continue;
        }
        if cells.iter().any(|cell| cell.column == column.id) {
            continue;
        }
        if layout.key().contains(&column.id) {
            return Err(EncodeError::NullKey(column.id));
        }
        if !column.nullable {
            return Err(EncodeError::MissingRequired(column.id));
        }
    }
    Ok(())
}

fn put_key(
    layout: &LakeLayout,
    source: Option<SourcePosition>,
    cells: &[Cell],
) -> Result<Vec<u8>, EncodeError> {
    match (layout.identity(), source) {
        (Identity::RecordId, _) => Ok(append_only_digest(layout, cells).to_vec()),
        (Identity::Position, Some(source)) => Ok(position_key(source).into_bytes()),
        (Identity::Position, None) => Err(EncodeError::StreamKind),
        (Identity::Key, _) => match canonical_key(layout, cells) {
            Ok(key) => Ok(key),
            Err(KeyError::EmptyKey(id)) => Err(EncodeError::EmptyKey(id)),
            Err(KeyError::KeyTooLong) => Err(EncodeError::KeyTooLong),
            Err(KeyError::NullKey(id)) => Err(EncodeError::NullKey(id)),
            Err(KeyError::TypeMismatch(id)) => Err(EncodeError::TypeMismatch(id)),
            Err(KeyError::TimestampOutOfRange(id)) => Err(EncodeError::TimestampOutOfRange(id)),
            Err(KeyError::BadKey) => unreachable!("keyed layout has a declared key"),
        },
    }
}

fn encode_value(
    layout: &LakeLayout,
    arrived_at_us: i64,
    source: Option<SourcePosition>,
    deleted: bool,
    cells: Vec<Cell>,
) -> Vec<u8> {
    let record = LakeRecord {
        table: layout.table().0.to_vec(),
        schema_version: layout.revision().get(),
        arrived_at_us,
        cells: cells.into_iter().map(WireCell::from).collect(),
        source_lsn: source.map(|position| position.lsn),
        source_ordinal: source.map_or(0, |position| position.ordinal),
        source_copy: source.is_some_and(|position| position.class == PositionClass::Copy),
        deleted,
    };
    let mut value = Vec::with_capacity(1 + record.encoded_len());
    value.push(crate::FORMAT_1);
    record
        .encode(&mut value)
        .expect("Vec<u8> accepts the encoded record");
    value
}
