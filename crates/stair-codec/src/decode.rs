// SPDX-License-Identifier: Apache-2.0
use prost::Message;

use crate::identity::append_only_digest;
use crate::keys::{canonical_key, parse_tombstone_key, position_key};
use crate::layout::{Identity, LakeColumn, LakeLayout, Revision, StreamKind};
use crate::position::{PositionClass, SourcePosition};
use crate::value::{CANONICAL_NAN_BITS, Cell, TS_MAX_US, TS_MIN_US};
use crate::wire::{LakeRecord, WireCell, WireValue};

#[derive(Debug, PartialEq)]
pub enum Decoded {
    Put {
        revision: Revision,
        arrived_at_us: i64,
        cells: Vec<Cell>,
        /// `Some` exactly on a `Cdc` layout.
        source: Option<SourcePosition>,
    },
    Delete {
        key: Vec<Cell>,
        /// `Some` for a CDC delete record, `None` for a Table API tombstone.
        source: Option<SourcePosition>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    #[error("{0}")]
    Invalid(Fault),
    #[error("{0}")]
    Unsupported(Skew),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Fault {
    #[error("bad encoding")]
    BadEncoding,
    #[error("unbound table")]
    UnboundTable,
    #[error("row shape")]
    RowShape,
    #[error("null key")]
    NullKey,
    #[error("missing required field")]
    MissingRequiredField,
    #[error("bad key")]
    BadKey,
    #[error("tombstone is not a delete")]
    TombstoneNotDelete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Skew {
    #[error("newer format")]
    NewerFormat,
    #[error("newer revision")]
    NewerRevision,
}

/// First failure wins, in the program § 4.2 order.
pub fn decode(
    layout: &LakeLayout,
    key: &[u8],
    value: Option<&[u8]>,
) -> Result<Decoded, DecodeError> {
    let Some(value) = value else {
        return decode_tombstone(layout, key);
    };
    let Some((&format, body)) = value.split_first() else {
        return invalid(Fault::BadEncoding);
    };
    if format == 0 {
        return invalid(Fault::BadEncoding);
    }
    if format != crate::FORMAT_1 {
        return Err(DecodeError::Unsupported(Skew::NewerFormat));
    }

    let Ok(record) = LakeRecord::decode(body) else {
        return invalid(Fault::BadEncoding);
    };
    // shortcut: one allocation per decode; add a scratch buffer only if a sink profile shows it.
    let encoded = record.encode_to_vec();
    if encoded != body {
        return invalid(Fault::BadEncoding);
    }
    if record.table.len() != 16 || record.schema_version == 0 {
        return invalid(Fault::BadEncoding);
    }
    if record.arrived_at_us <= 0 {
        return invalid(Fault::BadEncoding);
    }
    let source = source_of(&record)?;
    check_cells_as_bytes(&record.cells)?;

    if record.table.as_slice() != layout.table().0 {
        return invalid(Fault::UnboundTable);
    }
    if record.schema_version > layout.revision().get() {
        return Err(DecodeError::Unsupported(Skew::NewerRevision));
    }

    let record_revision =
        Revision::new(record.schema_version).ok_or(DecodeError::Invalid(Fault::BadEncoding))?;
    let cells = record
        .cells
        .into_iter()
        .map(Cell::try_from)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| DecodeError::Invalid(Fault::BadEncoding))?;
    let (written, output) = split_shape(layout, record_revision, cells)?;
    check_stream_rules(layout, source, record.deleted)?;
    if record.deleted {
        return decode_delete_record(layout, key, written, source);
    }
    check_required(layout, record_revision, &output)?;
    check_put_key(layout, key, &written, source)?;
    Ok(Decoded::Put {
        revision: record_revision,
        arrived_at_us: record.arrived_at_us,
        cells: output,
        source,
    })
}

fn decode_tombstone(layout: &LakeLayout, key: &[u8]) -> Result<Decoded, DecodeError> {
    if layout.stream() == StreamKind::Cdc {
        return invalid(Fault::TombstoneNotDelete);
    }
    if layout.identity() != Identity::Key {
        return invalid(Fault::TombstoneNotDelete);
    }
    match parse_tombstone_key(layout, key) {
        Ok(cells) => Ok(Decoded::Delete {
            key: cells,
            source: None,
        }),
        Err(_) => invalid(Fault::BadKey),
    }
}

/// The position fields are all-or-nothing: a class or ordinal without an LSN is a bad body.
fn source_of(record: &LakeRecord) -> Result<Option<SourcePosition>, DecodeError> {
    let Some(lsn) = record.source_lsn else {
        if record.source_ordinal != 0 || record.source_copy {
            return invalid(Fault::BadEncoding);
        }
        return Ok(None);
    };
    let class = if record.source_copy {
        PositionClass::Copy
    } else {
        PositionClass::Change
    };
    Ok(Some(SourcePosition {
        lsn,
        class,
        ordinal: record.source_ordinal,
    }))
}

/// U-1 pass 6: a CDC record has a source position; a Table API record has no position and no
/// delete flag.
fn check_stream_rules(
    layout: &LakeLayout,
    source: Option<SourcePosition>,
    deleted: bool,
) -> Result<(), DecodeError> {
    let ok = match layout.stream() {
        StreamKind::Cdc => source.is_some(),
        StreamKind::TableApi => source.is_none() && !deleted,
    };
    if ok {
        Ok(())
    } else {
        invalid(Fault::BadEncoding)
    }
}

/// A delete record's cells are exactly the key cells; its key must match them (D-U1-4).
fn decode_delete_record(
    layout: &LakeLayout,
    key: &[u8],
    written: Vec<Cell>,
    source: Option<SourcePosition>,
) -> Result<Decoded, DecodeError> {
    if layout.identity() != Identity::Key {
        return invalid(Fault::RowShape);
    }
    let mut by_key = Vec::with_capacity(layout.key().len());
    for id in layout.key() {
        let Some(cell) = written.iter().find(|cell| cell.column == *id) else {
            return invalid(Fault::RowShape);
        };
        by_key.push(cell.clone());
    }
    if by_key.len() != written.len() {
        return invalid(Fault::RowShape);
    }
    match canonical_key(layout, &by_key) {
        Ok(expected) if expected.as_slice() == key => Ok(Decoded::Delete {
            key: by_key,
            source,
        }),
        _ => invalid(Fault::BadKey),
    }
}

fn invalid<T>(fault: Fault) -> Result<T, DecodeError> {
    Err(DecodeError::Invalid(fault))
}

fn check_cells_as_bytes(cells: &[WireCell]) -> Result<(), DecodeError> {
    let mut previous = None;
    for cell in cells {
        if previous.is_some_and(|id| cell.column <= id) {
            return invalid(Fault::BadEncoding);
        }
        previous = Some(cell.column);
        if cell.column == 0 {
            return invalid(Fault::BadEncoding);
        }
        match &cell.value {
            None => return invalid(Fault::BadEncoding),
            Some(WireValue::DoublePrecision(n))
                if n.is_nan() && n.to_bits() != CANONICAL_NAN_BITS =>
            {
                return invalid(Fault::BadEncoding);
            }
            Some(WireValue::Varchar(text) | WireValue::Text(text))
                if text.as_bytes().contains(&0) =>
            {
                return invalid(Fault::BadEncoding);
            }
            Some(WireValue::Timestamp(us) | WireValue::Timestamptz(us))
                if !(TS_MIN_US..=TS_MAX_US).contains(us) =>
            {
                return invalid(Fault::BadEncoding);
            }
            Some(_) => {}
        }
    }
    Ok(())
}

fn split_shape(
    layout: &LakeLayout,
    record_revision: Revision,
    cells: Vec<Cell>,
) -> Result<(Vec<Cell>, Vec<Cell>), DecodeError> {
    let mut output = Vec::with_capacity(cells.len());
    for cell in &cells {
        let Some(column) = layout.column(cell.column) else {
            return invalid(Fault::RowShape);
        };
        if column.added_in > record_revision
            || dropped_at_or_before(column, record_revision)
            || !cell.value.is_type(column.ty)
        {
            return invalid(Fault::RowShape);
        }
        if !dropped_after_record(column, record_revision, layout.revision()) {
            output.push(cell.clone());
        }
    }
    Ok((cells, output))
}

fn dropped_at_or_before(column: &LakeColumn, revision: Revision) -> bool {
    column.dropped_in.is_some_and(|dropped| dropped <= revision)
}

fn dropped_after_record(column: &LakeColumn, record_revision: Revision, binding: Revision) -> bool {
    column
        .dropped_in
        .is_some_and(|dropped| dropped > record_revision && dropped <= binding)
}

fn check_required(
    layout: &LakeLayout,
    record_revision: Revision,
    output: &[Cell],
) -> Result<(), DecodeError> {
    let binding = layout.revision();
    for column in layout.columns() {
        if column.added_in > record_revision || !column.is_live(binding) {
            continue;
        }
        if output.iter().any(|cell| cell.column == column.id) {
            continue;
        }
        if layout.key().contains(&column.id) {
            return invalid(Fault::NullKey);
        }
        if !column.nullable {
            return invalid(Fault::MissingRequiredField);
        }
    }
    Ok(())
}

fn check_put_key(
    layout: &LakeLayout,
    key: &[u8],
    written: &[Cell],
    source: Option<SourcePosition>,
) -> Result<(), DecodeError> {
    let matches = match layout.identity() {
        Identity::Key => canonical_key(layout, written).is_ok_and(|expected| expected == key),
        Identity::RecordId => append_only_digest(layout, written).as_slice() == key,
        Identity::Position => source.is_some_and(|at| position_key(at).as_bytes() == key),
    };
    if matches {
        Ok(())
    } else {
        invalid(Fault::BadKey)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::{ColumnId, LakeType, LayoutSpec, TableId};
    use crate::value::Value;
    use crate::{MAX_RECORD_BYTES, encode_put};

    const SECRET: &str = "SECRET-VALUE-0042";

    fn cid(n: u32) -> ColumnId {
        ColumnId::new(n).unwrap()
    }
    fn rev(n: u32) -> Revision {
        Revision::new(n).unwrap()
    }
    fn col(id: u32, ty: LakeType, nullable: bool) -> LakeColumn {
        LakeColumn {
            id: cid(id),
            ty,
            nullable,
            added_in: rev(1),
            dropped_in: None,
        }
    }
    fn upsert(columns: Vec<LakeColumn>, key: &[u32]) -> LakeLayout {
        LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev(1),
            stream: StreamKind::TableApi,
            columns,
            key: key.iter().copied().map(cid).collect(),
            record_id_inputs: vec![],
        })
        .unwrap()
    }
    fn varchar(id: u32, text: &str) -> Cell {
        Cell {
            column: cid(id),
            value: Value::Varchar(text.to_string()),
        }
    }
    fn bigint(id: u32, n: i64) -> Cell {
        Cell {
            column: cid(id),
            value: Value::Bigint(n),
        }
    }
    fn wrap(record: LakeRecord) -> Vec<u8> {
        let mut value = Vec::with_capacity(1 + record.encoded_len());
        value.push(crate::FORMAT_1);
        record.encode(&mut value).unwrap();
        value
    }
    fn record_of(layout: &LakeLayout, arrived: i64, cells: Vec<Cell>) -> LakeRecord {
        LakeRecord {
            table: layout.table().0.to_vec(),
            schema_version: layout.revision().get(),
            arrived_at_us: arrived,
            cells: cells.into_iter().map(WireCell::from).collect(),
            ..LakeRecord::default()
        }
    }
    fn put_of(layout: &LakeLayout, key: &[u8], record: LakeRecord) -> Result<Decoded, DecodeError> {
        decode(layout, key, Some(&wrap(record)))
    }
    fn shown(err: DecodeError) -> String {
        format!("{err} {err:?}")
    }

    fn key_layout() -> LakeLayout {
        upsert(vec![col(1, LakeType::Varchar, false)], &[1])
    }

    fn pair_layout() -> LakeLayout {
        upsert(
            vec![
                col(1, LakeType::Varchar, false),
                col(2, LakeType::Bigint, false),
            ],
            &[1],
        )
    }

    #[test]
    fn decode_order_first_fault_wins() {
        let append = LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev(1),
            stream: StreamKind::TableApi,
            columns: vec![col(1, LakeType::Varchar, true)],
            key: vec![],
            record_id_inputs: vec![],
        })
        .unwrap();
        assert_eq!(
            decode(&append, b"not-a-digest", None),
            invalid(Fault::TombstoneNotDelete)
        );

        let layout = key_layout();
        assert_eq!(
            decode(&layout, b"eu", Some(&[0x02, 0xff, 0x00])),
            Err(DecodeError::Unsupported(Skew::NewerFormat))
        );

        let mut body = record_of(&layout, 1, vec![varchar(1, "eu")]);
        body.table = vec![9; 16];
        let mut value = wrap(body);
        value.extend([0x78, 0x01]);
        assert_eq!(
            decode(&layout, b"eu", Some(&value)),
            invalid(Fault::BadEncoding)
        );

        let mut unbound_new = record_of(&layout, 1, vec![varchar(1, "eu")]);
        unbound_new.table = vec![9; 16];
        unbound_new.schema_version = 2;
        assert_eq!(
            put_of(&layout, b"eu", unbound_new),
            invalid(Fault::UnboundTable)
        );

        let newer = LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev(2),
            stream: StreamKind::TableApi,
            columns: vec![
                col(1, LakeType::Varchar, false),
                LakeColumn {
                    id: cid(2),
                    ty: LakeType::Bigint,
                    nullable: true,
                    added_in: rev(2),
                    dropped_in: None,
                },
            ],
            key: vec![cid(1)],
            record_id_inputs: vec![],
        })
        .unwrap();
        let mut shaped = record_of(&newer, 1, vec![varchar(1, "eu"), bigint(2, 1)]);
        shaped.schema_version = 3;
        assert_eq!(
            put_of(&newer, b"eu", shaped),
            Err(DecodeError::Unsupported(Skew::NewerRevision))
        );

        let mut mismatch = record_of(&pair_layout(), 1, vec![varchar(1, "eu"), varchar(2, "x")]);
        assert_eq!(
            put_of(&pair_layout(), b"nope", mismatch),
            invalid(Fault::RowShape)
        );
        mismatch = record_of(&layout, 1, vec![varchar(1, "eu")]);
        mismatch.schema_version = 0;
        let mut with_zero_col = mismatch.clone();
        with_zero_col.cells[0].column = 0;
        assert_eq!(
            put_of(&layout, b"eu", with_zero_col),
            invalid(Fault::BadEncoding)
        );
    }

    #[test]
    fn golden_near_misses_are_bad_encoding() {
        let layout = spike_layout();
        let put = encode_put(&layout, 1_793_880_000_000_000, spike_row()).unwrap();
        assert!(matches!(
            decode(&layout, &put.key, Some(&put.value)),
            Ok(Decoded::Put { .. })
        ));

        assert_eq!(
            decode(&layout, &put.key, Some(&[])),
            invalid(Fault::BadEncoding)
        );
        let mut zero = put.value.to_vec();
        zero[0] = 0x00;
        assert_eq!(
            decode(&layout, &put.key, Some(&zero)),
            invalid(Fault::BadEncoding)
        );

        let at = 1 + 18;
        assert_eq!(&put.value[at..at + 2], &[0x10, 0x01]);
        let mut non_minimal = put.value[..at + 1].to_vec();
        non_minimal.extend([0x81, 0x00]);
        non_minimal.extend_from_slice(&put.value[at + 2..]);
        assert_eq!(
            decode(&layout, &put.key, Some(&non_minimal)),
            invalid(Fault::BadEncoding)
        );

        let mut unknown = put.value.to_vec();
        unknown.extend([0x78, 0x01]);
        assert_eq!(
            decode(&layout, &put.key, Some(&unknown)),
            invalid(Fault::BadEncoding)
        );

        let mut wrong_type = put.value.to_vec();
        let arrived_tag = wrong_type
            .iter()
            .position(|&b| b == 0x19)
            .expect("arrived_at tag");
        wrong_type[arrived_tag] = 0x18;
        assert_eq!(
            decode(&layout, &put.key, Some(&wrong_type)),
            invalid(Fault::BadEncoding)
        );

        let layout = pair_layout();
        let misordered = record_of(&layout, 1, vec![bigint(2, 1), varchar(1, "eu")]);
        assert_eq!(
            put_of(&layout, b"eu", misordered),
            invalid(Fault::BadEncoding)
        );
        let repeated = LakeRecord {
            cells: vec![
                WireCell::from(varchar(1, "eu")),
                WireCell::from(varchar(1, "eu")),
            ],
            ..record_of(&layout, 1, vec![varchar(1, "eu")])
        };
        assert_eq!(
            put_of(&layout, b"eu", repeated),
            invalid(Fault::BadEncoding)
        );

        let mut column_zero = record_of(&key_layout(), 1, vec![varchar(1, "eu")]);
        column_zero.cells[0].column = 0;
        assert_eq!(
            put_of(&key_layout(), b"eu", column_zero),
            invalid(Fault::BadEncoding)
        );

        let valueless = LakeRecord {
            cells: vec![WireCell {
                column: 1,
                value: None,
            }],
            ..record_of(&key_layout(), 1, vec![varchar(1, "eu")])
        };
        assert_eq!(
            put_of(&key_layout(), b"eu", valueless),
            invalid(Fault::BadEncoding)
        );

        let nan_layout = upsert(
            vec![
                col(1, LakeType::Varchar, false),
                col(3, LakeType::DoublePrecision, true),
            ],
            &[1],
        );
        let nan = record_of(
            &nan_layout,
            1,
            vec![
                varchar(1, "eu"),
                Cell {
                    column: cid(3),
                    value: Value::DoublePrecision(f64::from_bits(CANONICAL_NAN_BITS + 1)),
                },
            ],
        );
        assert_eq!(put_of(&nan_layout, b"eu", nan), invalid(Fault::BadEncoding));

        let nul = record_of(&key_layout(), 1, vec![varchar(1, "e\0")]);
        assert_eq!(
            put_of(&key_layout(), b"e\0", nul),
            invalid(Fault::BadEncoding)
        );

        let ts_layout = upsert(
            vec![
                col(1, LakeType::Varchar, false),
                col(4, LakeType::Timestamp, true),
            ],
            &[1],
        );
        for us in [TS_MIN_US - 1, TS_MAX_US + 1] {
            let ts = record_of(
                &ts_layout,
                1,
                vec![
                    varchar(1, "eu"),
                    Cell {
                        column: cid(4),
                        value: Value::Timestamp(us),
                    },
                ],
            );
            assert_eq!(
                put_of(&ts_layout, b"eu", ts),
                invalid(Fault::BadEncoding),
                "{us}"
            );
        }

        let mut short_table = record_of(&key_layout(), 1, vec![varchar(1, "eu")]);
        short_table.table = vec![7; 15];
        assert_eq!(
            put_of(&key_layout(), b"eu", short_table),
            invalid(Fault::BadEncoding)
        );
        let mut version_zero = record_of(&key_layout(), 1, vec![varchar(1, "eu")]);
        version_zero.schema_version = 0;
        assert_eq!(
            put_of(&key_layout(), b"eu", version_zero),
            invalid(Fault::BadEncoding)
        );
        let mut arrival_zero = record_of(&key_layout(), 1, vec![varchar(1, "eu")]);
        arrival_zero.arrived_at_us = 0;
        assert_eq!(
            put_of(&key_layout(), b"eu", arrival_zero),
            invalid(Fault::BadEncoding)
        );
    }

    fn spike_layout() -> LakeLayout {
        upsert(
            vec![
                col(1, LakeType::Varchar, false),
                col(2, LakeType::Bigint, true),
                col(3, LakeType::DoublePrecision, true),
                col(4, LakeType::Timestamp, true),
                col(5, LakeType::Timestamptz, true),
                col(6, LakeType::Boolean, true),
            ],
            &[1],
        )
    }

    fn spike_row() -> Vec<Cell> {
        vec![
            varchar(1, "eu"),
            bigint(2, 42),
            Cell {
                column: cid(3),
                value: Value::DoublePrecision(1.5),
            },
            Cell {
                column: cid(4),
                value: Value::Timestamp(1_793_880_000_000_000),
            },
            Cell {
                column: cid(5),
                value: Value::Timestamptz(1_793_880_000_000_000),
            },
            Cell {
                column: cid(6),
                value: Value::Boolean(true),
            },
        ]
    }

    #[test]
    fn shape_follows_record_revision() {
        let binding = LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev(2),
            stream: StreamKind::TableApi,
            columns: vec![
                col(1, LakeType::Varchar, false),
                LakeColumn {
                    id: cid(2),
                    ty: LakeType::Bigint,
                    nullable: true,
                    added_in: rev(2),
                    dropped_in: None,
                },
                LakeColumn {
                    id: cid(3),
                    ty: LakeType::Varchar,
                    nullable: true,
                    added_in: rev(1),
                    dropped_in: Some(rev(2)),
                },
            ],
            key: vec![cid(1)],
            record_id_inputs: vec![],
        })
        .unwrap();

        let mut future = record_of(&binding, 1, vec![varchar(1, "eu"), bigint(2, 1)]);
        future.schema_version = 1;
        assert_eq!(put_of(&binding, b"eu", future), invalid(Fault::RowShape));

        let mut dropped_then = record_of(&binding, 1, vec![varchar(1, "eu"), varchar(3, "gone")]);
        dropped_then.schema_version = 2;
        assert_eq!(
            put_of(&binding, b"eu", dropped_then),
            invalid(Fault::RowShape)
        );

        let mut wrong_type = record_of(&binding, 1, vec![varchar(1, "eu"), varchar(2, "x")]);
        wrong_type.schema_version = 2;
        assert_eq!(
            put_of(&binding, b"eu", wrong_type),
            invalid(Fault::RowShape)
        );

        let mut kept_drop = record_of(&binding, 1, vec![varchar(1, "eu"), varchar(3, "old")]);
        kept_drop.schema_version = 1;
        let Decoded::Put { cells, .. } = put_of(&binding, b"eu", kept_drop).unwrap() else {
            panic!("expected put");
        };
        assert_eq!(cells, vec![varchar(1, "eu")]);

        let missing = record_of(&pair_layout(), 1, vec![varchar(1, "eu")]);
        assert_eq!(
            put_of(&pair_layout(), b"eu", missing),
            invalid(Fault::MissingRequiredField)
        );
        let null_key = record_of(&pair_layout(), 1, vec![bigint(2, 1)]);
        assert_eq!(
            put_of(&pair_layout(), b"eu", null_key),
            invalid(Fault::NullKey)
        );
    }

    #[test]
    fn append_only_keeps_dropped_inputs() {
        let binding = LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev(2),
            stream: StreamKind::TableApi,
            columns: vec![
                col(1, LakeType::Varchar, true),
                LakeColumn {
                    id: cid(2),
                    ty: LakeType::Bigint,
                    nullable: true,
                    added_in: rev(1),
                    dropped_in: Some(rev(2)),
                },
            ],
            key: vec![],
            record_id_inputs: vec![],
        })
        .unwrap();
        let written = vec![varchar(1, "evt-1"), bigint(2, 9)];
        let mut record = record_of(&binding, 1, written.clone());
        record.schema_version = 1;
        let digest = append_only_digest(&binding, &written);
        let Decoded::Put { cells, .. } = put_of(&binding, &digest, record).unwrap() else {
            panic!("expected put");
        };
        assert_eq!(cells, vec![varchar(1, "evt-1")]);
    }

    #[test]
    fn skew_format_and_revision() {
        let layout = key_layout();
        assert_eq!(
            decode(&layout, b"eu", Some(&[0x02])),
            Err(DecodeError::Unsupported(Skew::NewerFormat))
        );
        let mut newer = record_of(&layout, 1, vec![varchar(1, "eu")]);
        newer.schema_version = 2;
        assert_eq!(
            put_of(&layout, b"eu", newer),
            Err(DecodeError::Unsupported(Skew::NewerRevision))
        );
        assert!(matches!(
            put_of(
                &layout,
                b"eu",
                record_of(&layout, 1, vec![varchar(1, "eu")])
            ),
            Ok(Decoded::Put { .. })
        ));
    }

    #[test]
    fn key_must_match_row_or_tombstone() {
        let layout = key_layout();
        assert_eq!(
            put_of(
                &layout,
                b"other",
                record_of(&layout, 1, vec![varchar(1, "eu")])
            ),
            invalid(Fault::BadKey)
        );

        let composite = upsert(
            vec![
                col(1, LakeType::Varchar, false),
                col(2, LakeType::Bigint, false),
            ],
            &[1, 2],
        );
        let key = br#"{"1":"a","2":-7}"#;
        let Decoded::Delete { key: cells, .. } = decode(&composite, key, None).unwrap() else {
            panic!("expected delete");
        };
        assert_eq!(cells, vec![varchar(1, "a"), bigint(2, -7)]);
        assert_eq!(
            decode(&composite, br#"{"1":"a","2":-7 }"#, None),
            invalid(Fault::BadKey)
        );

        let append = LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev(1),
            stream: StreamKind::TableApi,
            columns: vec![col(1, LakeType::Varchar, true)],
            key: vec![],
            record_id_inputs: vec![cid(1)],
        })
        .unwrap();
        let cells = vec![varchar(1, "evt-1")];
        let record = record_of(&append, 1, cells.clone());
        assert_eq!(
            put_of(&append, b"not-the-digest", record),
            invalid(Fault::BadKey)
        );
    }

    #[test]
    fn over_cap_canonical_record_still_decodes() {
        let layout = upsert(
            vec![
                col(1, LakeType::Bigint, false),
                col(2, LakeType::Varchar, false),
            ],
            &[1],
        );
        let n = (524_000..MAX_RECORD_BYTES).find(|&n| {
            let value = wrap(record_of(
                &layout,
                1,
                vec![bigint(1, 1), varchar(2, &"x".repeat(n))],
            ));
            1 + value.len() == MAX_RECORD_BYTES + 1
        });
        let n = n.expect("over-cap size");
        let value = wrap(record_of(
            &layout,
            1,
            vec![bigint(1, 1), varchar(2, &"x".repeat(n))],
        ));
        assert_eq!(b"1".len() + value.len(), MAX_RECORD_BYTES + 1);
        assert!(matches!(
            decode(&layout, b"1", Some(&value)),
            Ok(Decoded::Put { .. })
        ));
    }

    #[test]
    fn fault_text_omits_values() {
        let layout = upsert(
            vec![
                col(1, LakeType::Varchar, false),
                col(2, LakeType::Varchar, true),
                col(3, LakeType::Bigint, false),
            ],
            &[1],
        );
        let cases = [
            decode(&layout, SECRET.as_bytes(), Some(&[])).unwrap_err(),
            put_of(
                &layout,
                SECRET.as_bytes(),
                LakeRecord {
                    table: vec![9; 16],
                    ..record_of(&layout, 1, vec![varchar(1, SECRET), bigint(3, 1)])
                },
            )
            .unwrap_err(),
            put_of(
                &layout,
                SECRET.as_bytes(),
                record_of(&layout, 1, vec![varchar(1, SECRET), varchar(3, SECRET)]),
            )
            .unwrap_err(),
            put_of(
                &layout,
                SECRET.as_bytes(),
                record_of(&layout, 1, vec![varchar(2, SECRET), bigint(3, 1)]),
            )
            .unwrap_err(),
            put_of(
                &layout,
                SECRET.as_bytes(),
                record_of(&layout, 1, vec![varchar(1, SECRET), varchar(2, SECRET)]),
            )
            .unwrap_err(),
            put_of(
                &layout,
                b"other",
                record_of(&layout, 1, vec![varchar(1, SECRET), bigint(3, 1)]),
            )
            .unwrap_err(),
            decode(
                &LakeLayout::new(LayoutSpec {
                    table: TableId([7; 16]),
                    revision: rev(1),
                    stream: StreamKind::TableApi,
                    columns: vec![col(1, LakeType::Varchar, true)],
                    key: vec![],
                    record_id_inputs: vec![],
                })
                .unwrap(),
                SECRET.as_bytes(),
                None,
            )
            .unwrap_err(),
        ];
        for err in cases {
            assert!(!shown(err).contains(SECRET), "{err:?}");
        }
    }
}
