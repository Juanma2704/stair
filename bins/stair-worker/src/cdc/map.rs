// SPDX-License-Identifier: Apache-2.0
//! Relation and row mapping (D-CDC3, D-CDC4, D-CDC8): which layout revision a Relation message
//! speaks, and how a pgoutput row becomes a U-1 CDC record.

use stair_bridge::cdc::{Datum, RelationMsg, Tuple};
use stair_codec::{
    Cell, ColumnId, Identity, LakeLayout, LakeType, LayoutSpec, Revision, SourcePosition,
    encode_cdc_delete, encode_cdc_put,
};
use stair_log::LogRecord;

use super::CdcTable;
use super::stop::CdcStop;
use crate::pg_text::parse_value;

/// Microseconds from 1970-01-01 to 2000-01-01, the epoch of pgoutput timestamps.
const PG_EPOCH_OFFSET_US: i64 = 946_684_800_000_000;
/// The text Postgres writes for a replica-identity-full relation (`f`).
const IDENTITY_FULL: u8 = b'f';

pub(crate) fn pg_to_unix_us(pg_us: i64) -> i64 {
    pg_us.saturating_add(PG_EPOCH_OFFSET_US)
}

/// The Lake type of a Postgres type oid; `None` for a type format 1 lacks.
fn lake_type(oid: u32) -> Option<LakeType> {
    Some(match oid {
        23 => LakeType::Integer,
        20 => LakeType::Bigint,
        701 => LakeType::DoublePrecision,
        16 => LakeType::Boolean,
        1114 => LakeType::Timestamp,
        1184 => LakeType::Timestamptz,
        1043 => LakeType::Varchar,
        25 => LakeType::Text,
        17 => LakeType::Bytea,
        _ => return None,
    })
}

fn column_id(t: &CdcTable, name: &str) -> Option<ColumnId> {
    t.columns.iter().find(|c| c.name == name).map(|c| c.id)
}

/// A layout, the catalog column behind each tuple position, and what each needs to read a row.
pub(crate) struct Shape {
    pub(crate) layout: LakeLayout,
    ids: Vec<ColumnId>,
    types: Vec<LakeType>,
    /// Tuple positions of the declared key columns, in key order.
    key: Vec<usize>,
}

impl Shape {
    /// `names` are the tuple's columns in order. `None` when a name is unknown or not live in
    /// the layout.
    pub(crate) fn new(t: &CdcTable, layout: &LakeLayout, names: &[&str]) -> Option<Self> {
        let spec = LayoutSpec::from(layout.clone());
        let mut ids = Vec::with_capacity(names.len());
        let mut types = Vec::with_capacity(names.len());
        for name in names {
            let id = column_id(t, name)?;
            let column = spec
                .columns
                .iter()
                .find(|c| c.id == id && live(c, spec.revision))?;
            ids.push(id);
            types.push(column.ty);
        }
        let key = spec
            .key
            .iter()
            .map(|k| ids.iter().position(|id| id == k))
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            layout: layout.clone(),
            ids,
            types,
            key,
        })
    }

    /// The shape of the layout `revision` of `t` for the relation `rel`.
    pub(crate) fn of_relation(t: &CdcTable, revision: Revision, rel: &RelationMsg) -> Option<Self> {
        let layout = t.layouts.iter().find(|l| l.revision() == revision)?;
        let names: Vec<&str> = rel.columns.iter().map(|c| c.name.as_str()).collect();
        Self::new(t, layout, &names)
    }
}

fn live(column: &stair_codec::LakeColumn, revision: Revision) -> bool {
    column.added_in <= revision && column.dropped_in.is_none_or(|dropped| dropped > revision)
}

/// The newest layout whose live columns equal `rel.columns` by name and type, whose key columns
/// equal the key flags (unless the relation is `REPLICA IDENTITY FULL`, which flags every
/// column), and whose oid equals `known_oid` when set. Otherwise `Mismatch`.
pub(crate) fn match_revision(
    t: &CdcTable,
    known_oid: Option<u32>,
    rel: &RelationMsg,
) -> Result<Revision, CdcStop> {
    let mismatch = || CdcStop::Mismatch {
        table: t.table_id,
        relation: rel.clone(),
    };
    if known_oid.is_some_and(|oid| oid != rel.oid) {
        return Err(mismatch());
    }
    t.layouts
        .iter()
        .rev()
        .find(|layout| matches_layout(t, layout, rel))
        .map(LakeLayout::revision)
        .ok_or_else(mismatch)
}

fn matches_layout(t: &CdcTable, layout: &LakeLayout, rel: &RelationMsg) -> bool {
    let spec = LayoutSpec::from(layout.clone());
    let live_count = spec
        .columns
        .iter()
        .filter(|c| live(c, spec.revision))
        .count();
    if live_count != rel.columns.len() {
        return false;
    }
    let typed = rel.columns.iter().all(|rc| {
        let Some(id) = column_id(t, &rc.name) else {
            return false;
        };
        spec.columns
            .iter()
            .any(|c| c.id == id && live(c, spec.revision) && Some(c.ty) == lake_type(rc.type_oid))
    });
    if !typed {
        return false;
    }
    if rel.replica_identity == IDENTITY_FULL {
        return true;
    }
    let flagged: Vec<ColumnId> = rel
        .columns
        .iter()
        .filter(|rc| rc.key)
        .filter_map(|rc| column_id(t, &rc.name))
        .collect();
    flagged.len() == spec.key.len() && spec.key.iter().all(|k| flagged.contains(k))
}

/// Replaces each `Datum::Unchanged` from `old`; an unfilled one is a `Fault` (D-CDC3).
pub(crate) fn fill_unchanged(new: Tuple, old: Option<&Tuple>) -> Result<Tuple, CdcStop> {
    let Tuple(mut datums) = new;
    for (index, datum) in datums.iter_mut().enumerate() {
        if *datum != Datum::Unchanged {
            continue;
        }
        match old.and_then(|old| old.0.get(index)) {
            Some(Datum::Unchanged) | None => {
                return Err(CdcStop::fault("unchanged column has no old value"));
            }
            Some(filled) => *datum = filled.clone(),
        }
    }
    Ok(Tuple(datums))
}

pub(crate) enum Change {
    Insert(Tuple),
    Update {
        old: Option<Tuple>,
        new: Tuple,
    },
    Delete(Tuple),
    /// A row of a table copy.
    Copy(Tuple),
}

/// One put, one delete record, or a delete then a put for a key change (D-CDC8). The first record
/// has `source`; the second has the next ordinal. A keyless layout (D-CDC14) yields one put for an
/// insert or a copy row, and a `Fault` for any other change (CDC-L6 backstop).
pub(crate) fn to_record(
    shape: &Shape,
    change: Change,
    source: SourcePosition,
    commit_us: i64,
) -> Result<Vec<LogRecord>, CdcStop> {
    if shape.layout.identity() == Identity::Position
        && !matches!(change, Change::Insert(_) | Change::Copy(_))
    {
        return Err(CdcStop::fault("keyless table: only inserts are mirrored"));
    }
    let put = |tuple: &Tuple, source| encode(shape, commit_us, source, tuple);
    match change {
        Change::Insert(new) | Change::Copy(new) => Ok(vec![put(&new, source)?]),
        Change::Delete(old) => Ok(vec![delete(shape, &old, commit_us, source)?]),
        Change::Update { old, new } => {
            let new = fill_unchanged(new, old.as_ref())?;
            let Some(old) = old.filter(|old| key_of(shape, old) != key_of(shape, &new)) else {
                return Ok(vec![put(&new, source)?]);
            };
            let next = SourcePosition {
                ordinal: source.ordinal + 1,
                ..source
            };
            Ok(vec![
                delete(shape, &old, commit_us, source)?,
                put(&new, next)?,
            ])
        }
    }
}

fn key_of<'a>(shape: &Shape, tuple: &'a Tuple) -> Vec<Option<&'a Datum>> {
    shape.key.iter().map(|i| tuple.0.get(*i)).collect()
}

fn delete(
    shape: &Shape,
    old: &Tuple,
    commit_us: i64,
    source: SourcePosition,
) -> Result<LogRecord, CdcStop> {
    let cells = shape
        .key
        .iter()
        .map(|&i| cell(shape, old, i)?.ok_or_else(|| CdcStop::fault("delete without key")))
        .collect::<Result<Vec<_>, _>>()?;
    let encoded = encode_cdc_delete(&shape.layout, commit_us, source, cells)
        .map_err(|err| CdcStop::fault(err.to_string()))?;
    Ok(LogRecord {
        key: encoded.key,
        value: Some(encoded.value),
    })
}

fn encode(
    shape: &Shape,
    commit_us: i64,
    source: SourcePosition,
    tuple: &Tuple,
) -> Result<LogRecord, CdcStop> {
    if tuple.0.len() != shape.ids.len() {
        return Err(CdcStop::fault("tuple width differs from the relation"));
    }
    let cells = (0..shape.ids.len())
        .map(|i| cell(shape, tuple, i))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .collect();
    let encoded = encode_cdc_put(&shape.layout, commit_us, source, cells)
        .map_err(|err| CdcStop::fault(err.to_string()))?;
    Ok(LogRecord {
        key: encoded.key,
        value: Some(encoded.value),
    })
}

/// `None` for SQL NULL, which is an absent cell (U1-L2).
fn cell(shape: &Shape, tuple: &Tuple, index: usize) -> Result<Option<Cell>, CdcStop> {
    let (Some(datum), Some(&column), Some(&ty)) = (
        tuple.0.get(index),
        shape.ids.get(index),
        shape.types.get(index),
    ) else {
        return Err(CdcStop::fault("tuple width differs from the relation"));
    };
    match datum {
        Datum::Null => Ok(None),
        Datum::Unchanged => Err(CdcStop::fault("unchanged column was not filled")),
        Datum::Text(text) => Ok(Some(Cell {
            column,
            value: parse_value(ty, text).ok_or_else(|| CdcStop::fault("cell does not parse"))?,
        })),
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use stair_bridge::cdc::RelColumn;
    use stair_codec::{Decoded, PositionClass, Value, decode};

    use super::*;
    use crate::cdc::tests::{keyless_rel, keyless_table, rel, table, text};

    fn at(lsn: u64, ordinal: u64) -> SourcePosition {
        SourcePosition {
            lsn,
            class: PositionClass::Change,
            ordinal,
        }
    }

    #[test]
    fn pg_epoch_is_946_684_800_seconds_after_the_unix_epoch() {
        assert_eq!(pg_to_unix_us(0), 946_684_800_000_000);
    }

    #[test]
    fn match_revision_takes_the_newest_layout_and_names_every_near_miss() {
        let t = table();
        let valid = rel(10, false);
        assert_eq!(
            match_revision(&t, None, &valid),
            Ok(Revision::new(1).unwrap())
        );
        assert_eq!(
            match_revision(&t, Some(10), &valid),
            Ok(Revision::new(1).unwrap())
        );

        let moved = RelationMsg {
            oid: 11,
            ..rel(10, false)
        };
        let mut flagged = rel(10, false);
        flagged.columns[1].key = true;
        let mut wider = rel(10, false);
        wider.columns.push(RelColumn {
            name: "extra".to_owned(),
            type_oid: 25,
            key: false,
        });
        for (known, relation) in [(Some(10), moved), (None, flagged), (None, wider)] {
            let Err(CdcStop::Mismatch { table, .. }) = match_revision(&t, known, &relation) else {
                panic!("a changed relation must be a mismatch");
            };
            assert_eq!(table, t.table_id);
        }
    }

    #[test]
    fn replica_identity_full_flags_every_column_and_still_matches() {
        assert!(match_revision(&table(), None, &rel(10, true)).is_ok());
    }

    #[test]
    fn an_unchanged_datum_fills_from_the_old_tuple_or_faults() {
        let new = Tuple(vec![text("1"), Datum::Unchanged]);
        let old = Tuple(vec![text("1"), text("kept")]);
        assert_eq!(
            fill_unchanged(new.clone(), Some(&old)),
            Ok(Tuple(vec![text("1"), text("kept")]))
        );
        assert!(matches!(fill_unchanged(new, None), Err(CdcStop::Fault(_))));
    }

    #[test]
    fn a_key_change_is_a_delete_then_a_put_with_consecutive_ordinals() {
        let t = table();
        let shape = Shape::of_relation(&t, Revision::new(1).unwrap(), &rel(10, true)).unwrap();
        let records = to_record(
            &shape,
            Change::Update {
                old: Some(Tuple(vec![text("1"), text("a")])),
                new: Tuple(vec![text("2"), Datum::Unchanged]),
            },
            at(100, 4),
            1,
        );
        let records = records.expect("records");
        assert_eq!(records.len(), 2);
        let layout = &t.layouts[0];
        let sources: Vec<_> = records
            .iter()
            .map(
                |r| match decode(layout, &r.key, r.value.as_deref()).unwrap() {
                    Decoded::Delete { source, .. } | Decoded::Put { source, .. } => source.unwrap(),
                },
            )
            .collect();
        assert_eq!(sources, vec![at(100, 4), at(100, 5)]);
        assert!(matches!(
            decode(layout, &records[0].key, records[0].value.as_deref()).unwrap(),
            Decoded::Delete { .. }
        ));
    }

    #[test]
    fn keyless_to_record_puts_an_insert_and_a_copy_row_by_position_and_faults_on_the_rest() {
        let t = keyless_table();
        let shape = Shape::of_relation(&t, Revision::new(1).unwrap(), &keyless_rel(10)).unwrap();
        let row = || Tuple(vec![text("1"), text("a")]);
        let copy_at = SourcePosition {
            lsn: 0x5A0,
            class: PositionClass::Copy,
            ordinal: 7,
        };

        let insert = to_record(&shape, Change::Insert(row()), at(0x5A0, 0), 1).unwrap();
        let copy = to_record(&shape, Change::Copy(row()), copy_at, 1).unwrap();
        assert_eq!(insert.len(), 1);
        assert_eq!(&insert[0].key[..], b"w:00000000000005a0:0000000000000000");
        assert_eq!(copy.len(), 1);
        assert_eq!(&copy[0].key[..], b"c:00000000000005a0:0000000000000007");

        let update = Change::Update {
            old: Some(row()),
            new: row(),
        };
        for change in [update, Change::Delete(row())] {
            let result = to_record(&shape, change, at(0x5A0, 1), 1);
            assert!(matches!(result, Err(CdcStop::Fault(_))));
        }
    }

    #[test]
    fn values_parse_from_pgoutput_text() {
        let ts = parse_value(LakeType::Timestamp, &Bytes::from("2026-12-02 10:00:00.5"));
        assert_eq!(ts, Some(Value::Timestamp(1_796_205_600_500_000)));
        let tz = parse_value(
            LakeType::Timestamptz,
            &Bytes::from("2026-12-02 10:00:00+00"),
        );
        assert_eq!(tz, Some(Value::Timestamptz(1_796_205_600_000_000)));
        assert_eq!(
            parse_value(LakeType::Bytea, &Bytes::from("\\x5c00ff")),
            Some(Value::Bytea(vec![0x5c, 0x00, 0xff]))
        );
        assert_eq!(
            parse_value(LakeType::Timestamp, &Bytes::from("infinity")),
            None
        );
        assert_eq!(
            parse_value(LakeType::Boolean, &Bytes::from("t")),
            Some(Value::Boolean(true))
        );
    }
}
