// SPDX-License-Identifier: Apache-2.0
use crate::layout::ColumnId;
use crate::value::{Cell, Value};

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct LakeRecord {
    #[prost(bytes = "vec", tag = "1")]
    pub(crate) table: Vec<u8>,
    #[prost(uint32, tag = "2")]
    pub(crate) schema_version: u32,
    #[prost(sfixed64, tag = "3")]
    pub(crate) arrived_at_us: i64,
    #[prost(message, repeated, tag = "4")]
    pub(crate) cells: Vec<WireCell>,
    /// CDC only (U-1 pass 7): present exactly when the record has a source position.
    #[prost(fixed64, optional, tag = "5")]
    pub(crate) source_lsn: Option<u64>,
    #[prost(uint64, tag = "6")]
    pub(crate) source_ordinal: u64,
    #[prost(bool, tag = "7")]
    pub(crate) source_copy: bool,
    #[prost(bool, tag = "8")]
    pub(crate) deleted: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct WireCell {
    #[prost(uint32, tag = "1")]
    pub(crate) column: u32,
    #[prost(oneof = "WireValue", tags = "3, 4, 6, 8, 9, 5, 2, 7, 10")]
    pub(crate) value: Option<WireValue>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub(crate) enum WireValue {
    #[prost(sint64, tag = "3")]
    Bigint(i64),
    #[prost(double, tag = "4")]
    DoublePrecision(f64),
    #[prost(bool, tag = "6")]
    Boolean(bool),
    #[prost(sfixed64, tag = "8")]
    Timestamp(i64),
    #[prost(sfixed64, tag = "9")]
    Timestamptz(i64),
    #[prost(string, tag = "5")]
    Varchar(String),
    /// `sint64` on the wire; decode refuses values outside `i32`.
    #[prost(sint64, tag = "2")]
    Integer(i64),
    #[prost(string, tag = "7")]
    Text(String),
    #[prost(bytes = "vec", tag = "10")]
    Bytea(Vec<u8>),
}

impl From<Cell> for WireCell {
    fn from(cell: Cell) -> Self {
        let value = match cell.value {
            Value::Bigint(n) => WireValue::Bigint(n),
            Value::DoublePrecision(n) => WireValue::DoublePrecision(n),
            Value::Boolean(flag) => WireValue::Boolean(flag),
            Value::Timestamp(us) => WireValue::Timestamp(us),
            Value::Timestamptz(us) => WireValue::Timestamptz(us),
            Value::Varchar(text) => WireValue::Varchar(text),
            Value::Integer(n) => WireValue::Integer(i64::from(n)),
            Value::Text(text) => WireValue::Text(text),
            Value::Bytea(bytes) => WireValue::Bytea(bytes),
        };
        WireCell {
            column: cell.column.get(),
            value: Some(value),
        }
    }
}

impl From<&Cell> for WireCell {
    fn from(cell: &Cell) -> Self {
        cell.clone().into()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BadWireCell;

impl TryFrom<WireCell> for Cell {
    type Error = BadWireCell;

    fn try_from(wire: WireCell) -> Result<Self, Self::Error> {
        let column = ColumnId::new(wire.column).ok_or(BadWireCell)?;
        let value = match wire.value.ok_or(BadWireCell)? {
            WireValue::Bigint(n) => Value::Bigint(n),
            WireValue::DoublePrecision(n) => Value::DoublePrecision(n),
            WireValue::Boolean(flag) => Value::Boolean(flag),
            WireValue::Timestamp(us) => Value::Timestamp(us),
            WireValue::Timestamptz(us) => Value::Timestamptz(us),
            WireValue::Varchar(text) => Value::Varchar(text),
            WireValue::Integer(n) => Value::Integer(i32::try_from(n).map_err(|_| BadWireCell)?),
            WireValue::Text(text) => Value::Text(text),
            WireValue::Bytea(bytes) => Value::Bytea(bytes),
        };
        Ok(Cell { column, value })
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    fn cell(value: Value) -> Cell {
        Cell {
            column: ColumnId::new(1).unwrap(),
            value,
        }
    }

    #[test]
    fn wire_tags_match_hand_bytes() {
        // column = 1, then one value. Bytes written from the proto tags, not from this crate.
        let cases: &[(Value, &[u8])] = &[
            (Value::Bigint(-7), &[0x08, 0x01, 0x18, 0x0d]),
            (
                Value::DoublePrecision(1.0),
                &[
                    0x08, 0x01, 0x21, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x3f,
                ],
            ),
            (Value::Boolean(true), &[0x08, 0x01, 0x30, 0x01]),
            (Value::Boolean(false), &[0x08, 0x01, 0x30, 0x00]),
            (
                Value::Timestamp(1),
                &[
                    0x08, 0x01, 0x41, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                ],
            ),
            (
                Value::Timestamptz(1),
                &[
                    0x08, 0x01, 0x49, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                ],
            ),
            (
                Value::Varchar("a".to_string()),
                &[0x08, 0x01, 0x2a, 0x01, b'a'],
            ),
        ];
        for (value, bytes) in cases {
            let wire = WireCell::from(&cell(value.clone()));
            assert_eq!(wire.encode_to_vec(), *bytes);
            let decoded = WireCell::decode(*bytes).unwrap();
            let back = Cell::try_from(decoded).unwrap();
            assert_eq!(back, cell(value.clone()));
        }
    }

    #[test]
    fn missing_value_or_column_zero_is_not_a_cell() {
        let no_value = WireCell {
            column: 1,
            value: None,
        };
        let column_zero = WireCell {
            column: 0,
            value: Some(WireValue::Bigint(1)),
        };
        assert_eq!(Cell::try_from(no_value), Err(BadWireCell));
        assert_eq!(Cell::try_from(column_zero), Err(BadWireCell));
    }
}
