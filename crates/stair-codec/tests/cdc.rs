// SPDX-License-Identifier: Apache-2.0
//! CDC surface (P12.38 program § 1.1; U-1 pass 6 and 7): V1 to V3, and keyless V4, V5.

use stair_codec::{
    Cell, ColumnId, DecodeError, Decoded, EncodeError, Fault, LakeColumn, LakeLayout, LakeType,
    LayoutSpec, PositionClass, Revision, SourcePosition, StreamKind, TableId, Value, decode,
    encode_cdc_delete, encode_cdc_put, encode_put,
};

const COMMIT_US: i64 = 1_793_880_000_000_000;

fn cid(n: u32) -> ColumnId {
    ColumnId::new(n).unwrap()
}

fn layout(stream: StreamKind) -> LakeLayout {
    let column = |id, ty, nullable| LakeColumn {
        id: cid(id),
        ty,
        nullable,
        added_in: Revision::new(1).unwrap(),
        dropped_in: None,
    };
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: Revision::new(1).unwrap(),
        stream,
        columns: vec![
            column(1, LakeType::Bigint, false),
            column(2, LakeType::Varchar, true),
        ],
        key: vec![cid(1)],
        record_id_inputs: vec![],
    })
    .unwrap()
}

/// A keyless `Cdc` layout: no key, both columns nullable.
fn keyless() -> LakeLayout {
    let column = |id, ty| LakeColumn {
        id: cid(id),
        ty,
        nullable: true,
        added_in: Revision::new(1).unwrap(),
        dropped_in: None,
    };
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: Revision::new(1).unwrap(),
        stream: StreamKind::Cdc,
        columns: vec![column(1, LakeType::Bigint), column(2, LakeType::Varchar)],
        key: vec![],
        record_id_inputs: vec![],
    })
    .unwrap()
}

fn key_cell(n: i64) -> Cell {
    Cell {
        column: cid(1),
        value: Value::Bigint(n),
    }
}

fn row() -> Vec<Cell> {
    vec![
        key_cell(42),
        Cell {
            column: cid(2),
            value: Value::Varchar("paid".into()),
        },
    ]
}

fn position(class: PositionClass, ordinal: u64) -> SourcePosition {
    SourcePosition {
        lsn: 0x0000_0001_0000_00A0,
        class,
        ordinal,
    }
}

fn fault(result: Result<Decoded, DecodeError>) -> Fault {
    match result {
        Err(DecodeError::Invalid(fault)) => fault,
        other => panic!("expected a fault, got {other:?}"),
    }
}

#[test]
fn v1_cdc_put_and_delete_round_trip_with_source() {
    let cdc = layout(StreamKind::Cdc);
    // Past `u32::MAX`: a copy of more than 2^32 rows must not overflow (V3).
    let big = u64::from(u32::MAX) + 1;
    for (class, ordinal) in [
        (PositionClass::Copy, 0),
        (PositionClass::Change, 7),
        (PositionClass::Copy, big),
    ] {
        let source = position(class, ordinal);
        let put = encode_cdc_put(&cdc, COMMIT_US, source, row()).unwrap();
        assert_eq!(
            decode(&cdc, &put.key, Some(&put.value)),
            Ok(Decoded::Put {
                revision: Revision::new(1).unwrap(),
                arrived_at_us: COMMIT_US,
                cells: row(),
                source: Some(source),
            })
        );

        let delete = encode_cdc_delete(&cdc, COMMIT_US, source, vec![key_cell(42)]).unwrap();
        assert_eq!(delete.key, put.key);
        assert_eq!(
            decode(&cdc, &delete.key, Some(&delete.value)),
            Ok(Decoded::Delete {
                key: vec![key_cell(42)],
                source: Some(source),
            })
        );
    }
}

#[test]
fn v1_stream_kind_mismatch_is_refused_on_encode() {
    let cdc = layout(StreamKind::Cdc);
    let table_api = layout(StreamKind::TableApi);
    let source = position(PositionClass::Change, 0);
    assert_eq!(
        encode_put(&cdc, COMMIT_US, row()),
        Err(EncodeError::StreamKind)
    );
    assert_eq!(
        encode_cdc_put(&table_api, COMMIT_US, source, row()),
        Err(EncodeError::StreamKind)
    );
    assert_eq!(
        encode_cdc_delete(&table_api, COMMIT_US, source, vec![key_cell(42)]),
        Err(EncodeError::StreamKind)
    );
    encode_put(&table_api, COMMIT_US, row()).unwrap();
}

#[test]
fn v1_delete_record_takes_exactly_the_key_cells() {
    let cdc = layout(StreamKind::Cdc);
    let source = position(PositionClass::Change, 0);
    assert_eq!(
        encode_cdc_delete(&cdc, COMMIT_US, source, row()),
        Err(EncodeError::NotKeyColumn(cid(2)))
    );
    assert_eq!(
        encode_cdc_delete(&cdc, COMMIT_US, source, vec![]),
        Err(EncodeError::NullKey(cid(1)))
    );
    assert_eq!(
        encode_cdc_delete(&cdc, 0, source, vec![key_cell(42)]),
        Err(EncodeError::ArrivalNotPositive)
    );
}

#[test]
fn v1_wire_tags_5_to_8_match_hand_bytes() {
    let cdc = layout(StreamKind::Cdc);
    let source = SourcePosition {
        lsn: 1,
        class: PositionClass::Copy,
        ordinal: 2,
    };
    let delete = encode_cdc_delete(&cdc, COMMIT_US, source, vec![key_cell(42)]).unwrap();
    // 5 source_lsn fixed64, 6 source_ordinal varint, 7 source_copy, 8 deleted.
    let tail = [
        0x29, 1, 0, 0, 0, 0, 0, 0, 0, 0x30, 0x02, 0x38, 0x01, 0x40, 0x01,
    ];
    assert!(delete.value.ends_with(&tail), "{:02x?}", delete.value);

    let change = SourcePosition {
        class: PositionClass::Change,
        ordinal: 0,
        ..source
    };
    let put = encode_cdc_put(&cdc, COMMIT_US, change, row()).unwrap();
    assert!(
        put.value.ends_with(&[0x29, 1, 0, 0, 0, 0, 0, 0, 0]),
        "{:02x?}",
        put.value
    );
}

#[test]
fn v2_decode_refuses_the_cdc_near_misses() {
    let cdc = layout(StreamKind::Cdc);
    let table_api = layout(StreamKind::TableApi);
    let source = position(PositionClass::Change, 3);

    assert_eq!(fault(decode(&cdc, b"42", None)), Fault::TombstoneNotDelete);

    let plain = encode_put(&table_api, COMMIT_US, row()).unwrap();
    assert_eq!(
        fault(decode(&cdc, &plain.key, Some(&plain.value))),
        Fault::BadEncoding
    );

    let cdc_put = encode_cdc_put(&cdc, COMMIT_US, source, row()).unwrap();
    assert_eq!(
        fault(decode(&table_api, &cdc_put.key, Some(&cdc_put.value))),
        Fault::BadEncoding
    );

    // A delete flag on a CDC put leaves the non-key cell in a delete record.
    let mut non_key = cdc_put.value.to_vec();
    non_key.extend([0x40, 0x01]);
    assert_eq!(
        fault(decode(&cdc, &cdc_put.key, Some(&non_key))),
        Fault::RowShape
    );

    // A delete flag on a Table API put.
    let mut flagged = plain.value.to_vec();
    flagged.extend([0x40, 0x01]);
    assert_eq!(
        fault(decode(&table_api, &plain.key, Some(&flagged))),
        Fault::BadEncoding
    );

    // A position class without an LSN.
    let mut classed = plain.value.to_vec();
    classed.extend([0x38, 0x01]);
    assert_eq!(
        fault(decode(&table_api, &plain.key, Some(&classed))),
        Fault::BadEncoding
    );

    // A delete record under another row's key.
    let delete = encode_cdc_delete(&cdc, COMMIT_US, source, vec![key_cell(42)]).unwrap();
    assert_eq!(
        fault(decode(&cdc, b"43", Some(&delete.value))),
        Fault::BadKey
    );
}

#[test]
fn keyless_put_is_keyed_by_its_source_position() {
    let cdc = keyless();
    let at = |lsn, class, ordinal| SourcePosition {
        lsn,
        class,
        ordinal,
    };
    for (source, key) in [
        (
            at(0x5A0, PositionClass::Change, 0),
            "w:00000000000005a0:0000000000000000",
        ),
        (
            at(0x5A0, PositionClass::Copy, 7),
            "c:00000000000005a0:0000000000000007",
        ),
    ] {
        let put = encode_cdc_put(&cdc, COMMIT_US, source, row()).unwrap();
        assert_eq!(put.key.as_ref(), key.as_bytes());
        assert_eq!(
            decode(&cdc, &put.key, Some(&put.value)),
            Ok(Decoded::Put {
                revision: Revision::new(1).unwrap(),
                arrived_at_us: COMMIT_US,
                cells: row(),
                source: Some(source),
            })
        );
    }

    let source = at(0x5A0, PositionClass::Change, 0);
    let put = encode_cdc_put(&cdc, COMMIT_US, source, row()).unwrap();
    let mut changed = put.key.to_vec();
    changed[2] = b'1';
    assert_eq!(
        fault(decode(&cdc, &changed, Some(&put.value))),
        Fault::BadKey
    );
}

#[test]
fn keyless_delete_and_tombstone_are_refused() {
    let cdc = keyless();
    let source = position(PositionClass::Change, 0);
    assert_eq!(
        encode_cdc_delete(&cdc, COMMIT_US, source, vec![key_cell(42)]),
        Err(EncodeError::KeylessDelete)
    );
    assert_eq!(fault(decode(&cdc, b"", None)), Fault::TombstoneNotDelete);

    for cells in [row(), vec![]] {
        let put = encode_cdc_put(&cdc, COMMIT_US, source, cells).unwrap();
        let mut flagged = put.value.to_vec();
        flagged.extend([0x40, 0x01]);
        assert_eq!(
            fault(decode(&cdc, &put.key, Some(&flagged))),
            Fault::RowShape
        );
    }
}
