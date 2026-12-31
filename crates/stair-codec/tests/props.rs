// SPDX-License-Identifier: Apache-2.0
use proptest::prelude::*;
use stair_codec::{
    Cell, ColumnId, LakeColumn, LakeLayout, LakeType, LayoutSpec, Revision, TS_MAX_US, TS_MIN_US,
    TableId, Value, canonical_key, decode, encode_put,
};

fn cid(n: u32) -> ColumnId {
    ColumnId::new(n).unwrap()
}

fn rev(n: u32) -> Revision {
    Revision::new(n).unwrap()
}

fn col(id: u32, ty: LakeType) -> LakeColumn {
    LakeColumn {
        id: cid(id),
        ty,
        nullable: false,
        added_in: rev(1),
        dropped_in: None,
    }
}

fn varchar_layout() -> LakeLayout {
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: rev(1),
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![col(1, LakeType::Varchar), col(2, LakeType::Bigint)],
        key: vec![cid(1)],
        record_id_inputs: vec![],
    })
    .unwrap()
}

fn bigint_layout() -> LakeLayout {
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: rev(1),
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![col(1, LakeType::Bigint)],
        key: vec![cid(1)],
        record_id_inputs: vec![],
    })
    .unwrap()
}

fn boolean_layout() -> LakeLayout {
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: rev(1),
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![col(1, LakeType::Boolean)],
        key: vec![cid(1)],
        record_id_inputs: vec![],
    })
    .unwrap()
}

fn timestamp_layout(ty: LakeType) -> LakeLayout {
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: rev(1),
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![col(1, ty)],
        key: vec![cid(1)],
        record_id_inputs: vec![],
    })
    .unwrap()
}

fn cell(id: u32, value: Value) -> Cell {
    Cell {
        column: cid(id),
        value,
    }
}

proptest! {
    #[test]
    fn put_round_trips_live_cells(
        text in "[a-zA-Z0-9]{1,32}",
        n in any::<i64>(),
    ) {
        let layout = varchar_layout();
        let cells = vec![
            cell(1, Value::Varchar(text)),
            cell(2, Value::Bigint(n)),
        ];
        let put = encode_put(&layout, 1, cells.clone()).unwrap();
        let decoded = decode(&layout, &put.key, Some(&put.value)).unwrap();
        match decoded {
            stair_codec::Decoded::Put { cells: back, .. } => {
                prop_assert_eq!(back, cells);
            }
            other => prop_assert!(false, "not a put: {other:?}"),
        }
    }

    #[test]
    fn decode_never_panics_on_bytes(
        key in prop::collection::vec(any::<u8>(), 0..64),
        value in prop::option::of(prop::collection::vec(any::<u8>(), 0..128)),
    ) {
        let layout = varchar_layout();
        let _ = decode(&layout, &key, value.as_deref());
    }

    #[test]
    fn bigint_keys_match_equality(a in any::<i64>(), b in any::<i64>()) {
        let layout = bigint_layout();
        let ka = canonical_key(&layout, &[cell(1, Value::Bigint(a))]).unwrap();
        let kb = canonical_key(&layout, &[cell(1, Value::Bigint(b))]).unwrap();
        prop_assert_eq!(ka == kb, a == b);
    }

    #[test]
    fn boolean_keys_match_equality(a in any::<bool>(), b in any::<bool>()) {
        let layout = boolean_layout();
        let ka = canonical_key(&layout, &[cell(1, Value::Boolean(a))]).unwrap();
        let kb = canonical_key(&layout, &[cell(1, Value::Boolean(b))]).unwrap();
        prop_assert_eq!(ka == kb, a == b);
    }

    #[test]
    fn varchar_keys_match_equality(
        a in "[a-zA-Z0-9]{1,24}",
        b in "[a-zA-Z0-9]{1,24}",
    ) {
        let layout = varchar_layout();
        let ka = canonical_key(&layout, &[cell(1, Value::Varchar(a.clone()))]).unwrap();
        let kb = canonical_key(&layout, &[cell(1, Value::Varchar(b.clone()))]).unwrap();
        prop_assert_eq!(ka == kb, a == b);
    }

    #[test]
    fn timestamp_keys_match_equality(a in TS_MIN_US..=TS_MAX_US, b in TS_MIN_US..=TS_MAX_US) {
        let layout = timestamp_layout(LakeType::Timestamp);
        let ka = canonical_key(&layout, &[cell(1, Value::Timestamp(a))]).unwrap();
        let kb = canonical_key(&layout, &[cell(1, Value::Timestamp(b))]).unwrap();
        prop_assert_eq!(ka == kb, a == b);
    }

    #[test]
    fn timestamptz_keys_match_equality(a in TS_MIN_US..=TS_MAX_US, b in TS_MIN_US..=TS_MAX_US) {
        let layout = timestamp_layout(LakeType::Timestamptz);
        let ka = canonical_key(&layout, &[cell(1, Value::Timestamptz(a))]).unwrap();
        let kb = canonical_key(&layout, &[cell(1, Value::Timestamptz(b))]).unwrap();
        prop_assert_eq!(ka == kb, a == b);
    }
}
