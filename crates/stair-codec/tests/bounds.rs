// SPDX-License-Identifier: Apache-2.0
use stair_codec::{
    Cell, ColumnId, DecodeError, Decoded, EncodeError, Fault, LakeColumn, LakeLayout, LakeType,
    LayoutSpec, MAX_RECORD_BYTES, Revision, Skew, TS_MAX_US, TS_MIN_US, TableId, Value, decode,
    encode_put,
};

fn cid(n: u32) -> ColumnId {
    ColumnId::new(n).unwrap()
}

fn rev(n: u32) -> Revision {
    Revision::new(n).unwrap()
}

fn column(id: u32, ty: LakeType, nullable: bool) -> LakeColumn {
    LakeColumn {
        id: cid(id),
        ty,
        nullable,
        added_in: rev(1),
        dropped_in: None,
    }
}

fn layout(columns: Vec<LakeColumn>, key: &[u32], inputs: &[u32]) -> LakeLayout {
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: rev(1),
        stream: stair_codec::StreamKind::TableApi,
        columns,
        key: key.iter().copied().map(cid).collect(),
        record_id_inputs: inputs.iter().copied().map(cid).collect(),
    })
    .unwrap()
}

fn upsert(columns: Vec<LakeColumn>, key: &[u32]) -> LakeLayout {
    layout(columns, key, &[])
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

fn key_layout() -> LakeLayout {
    upsert(vec![column(1, LakeType::Varchar, false)], &[1])
}

fn pair_layout() -> LakeLayout {
    upsert(
        vec![
            column(1, LakeType::Varchar, false),
            column(2, LakeType::Bigint, false),
        ],
        &[1],
    )
}

fn put(layout: &LakeLayout, arrived: i64, cells: Vec<Cell>) -> Result<(), EncodeError> {
    encode_put(layout, arrived, cells).map(|_| ())
}

#[test]
fn arrival_not_positive_is_first() {
    let layout = key_layout();
    let bad_type = vec![bigint(1, 1)];
    assert_eq!(
        put(&layout, 0, bad_type),
        Err(EncodeError::ArrivalNotPositive)
    );
    assert!(put(&layout, 1, vec![varchar(1, "a")]).is_ok());
}

#[test]
fn repeated_unknown_and_dropped_columns() {
    let layout = key_layout();
    assert_eq!(
        put(&layout, 1, vec![varchar(1, "a"), varchar(1, "b")]),
        Err(EncodeError::RepeatedCell(cid(1)))
    );
    assert!(put(&layout, 1, vec![varchar(1, "a")]).is_ok());

    assert_eq!(
        put(&layout, 1, vec![varchar(1, "a"), varchar(9, "z")]),
        Err(EncodeError::ColumnNotLive(cid(9)))
    );
    let with_nine = upsert(
        vec![
            column(1, LakeType::Varchar, false),
            column(9, LakeType::Varchar, true),
        ],
        &[1],
    );
    assert!(put(&with_nine, 1, vec![varchar(1, "a"), varchar(9, "z")]).is_ok());

    let mut dropped = column(2, LakeType::Bigint, true);
    dropped.added_in = rev(1);
    dropped.dropped_in = Some(rev(2));
    let layout = LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: rev(2),
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![column(1, LakeType::Varchar, false), dropped],
        key: vec![cid(1)],
        record_id_inputs: vec![],
    })
    .unwrap();
    assert_eq!(
        put(&layout, 1, vec![varchar(1, "a"), bigint(2, 1)]),
        Err(EncodeError::ColumnNotLive(cid(2)))
    );
    assert!(put(&layout, 1, vec![varchar(1, "a")]).is_ok());
}

#[test]
fn type_mismatch_beats_a_missing_key() {
    let layout = pair_layout();
    assert_eq!(
        put(&layout, 1, vec![varchar(2, "nope")]),
        Err(EncodeError::TypeMismatch(cid(2)))
    );
    assert!(put(&layout, 1, vec![varchar(1, "a"), bigint(2, 1)]).is_ok());
}

#[test]
fn nul_in_value_and_key() {
    let layout = upsert(
        vec![
            column(1, LakeType::Varchar, false),
            column(2, LakeType::Varchar, true),
        ],
        &[1],
    );
    assert_eq!(
        put(&layout, 1, vec![varchar(1, "a"), varchar(2, "a\0b")]),
        Err(EncodeError::NulInText(cid(2)))
    );
    assert_eq!(
        put(&layout, 1, vec![varchar(1, "a\0")]),
        Err(EncodeError::NulInText(cid(1)))
    );
    assert!(put(&layout, 1, vec![varchar(1, "a"), varchar(2, "ab")]).is_ok());
}

#[test]
fn timestamp_range_both_sides() {
    for ty in [LakeType::Timestamp, LakeType::Timestamptz] {
        let layout = upsert(
            vec![column(1, LakeType::Varchar, false), column(2, ty, false)],
            &[1],
        );
        let cell = |us| Cell {
            column: cid(2),
            value: match ty {
                LakeType::Timestamp => Value::Timestamp(us),
                LakeType::Timestamptz => Value::Timestamptz(us),
                _ => unreachable!(),
            },
        };
        for us in [TS_MIN_US - 1, TS_MAX_US + 1, i64::MIN, i64::MAX] {
            assert_eq!(
                put(&layout, 1, vec![varchar(1, "a"), cell(us)]),
                Err(EncodeError::TimestampOutOfRange(cid(2))),
                "{ty:?} {us}"
            );
        }
        for us in [TS_MIN_US, TS_MAX_US] {
            assert!(
                put(&layout, 1, vec![varchar(1, "a"), cell(us)]).is_ok(),
                "{ty:?} {us}"
            );
        }
    }
}

#[test]
fn null_key_and_missing_required() {
    let layout = pair_layout();
    assert_eq!(
        put(&layout, 1, vec![bigint(2, 1)]),
        Err(EncodeError::NullKey(cid(1)))
    );
    assert_eq!(
        put(&layout, 1, vec![varchar(1, "a")]),
        Err(EncodeError::MissingRequired(cid(2)))
    );
    assert!(put(&layout, 1, vec![varchar(1, "a"), bigint(2, 1)]).is_ok());
}

#[test]
fn empty_key_and_key_length() {
    let layout = key_layout();
    assert_eq!(
        put(&layout, 1, vec![varchar(1, "")]),
        Err(EncodeError::EmptyKey(cid(1)))
    );
    assert!(put(&layout, 1, vec![varchar(1, &"a".repeat(2048))]).is_ok());
    assert_eq!(
        put(&layout, 1, vec![varchar(1, &"a".repeat(2049))]),
        Err(EncodeError::KeyTooLong)
    );
}

#[test]
fn record_size_is_key_plus_value() {
    let layout = upsert(
        vec![
            column(1, LakeType::Bigint, false),
            column(2, LakeType::Varchar, false),
        ],
        &[1],
    );
    // Header 29, bigint cell field 6, format byte, key "1". Varchar length varint stays 3 bytes.
    let at_cap = 524_241;
    let put = encode_put(
        &layout,
        1,
        vec![bigint(1, 1), varchar(2, &"x".repeat(at_cap))],
    )
    .unwrap();
    assert_eq!(put.key.len() + put.value.len(), MAX_RECORD_BYTES);
    assert_eq!(
        encode_put(
            &layout,
            1,
            vec![bigint(1, 1), varchar(2, &"x".repeat(at_cap + 1))]
        ),
        Err(EncodeError::RecordTooLarge)
    );
}

const SECRET: &str = "SECRET-VALUE-0042";

fn hides_secret(err: EncodeError, expected: EncodeError) {
    assert_eq!(err, expected);
    let shown = format!("{err} {err:?}");
    assert!(!shown.contains(SECRET), "{shown}");
}

#[test]
fn encode_errors_omit_values() {
    let layout = upsert(
        vec![
            column(1, LakeType::Varchar, false),
            column(2, LakeType::Varchar, true),
            column(3, LakeType::Bigint, true),
            column(4, LakeType::Timestamp, true),
        ],
        &[1],
    );
    hides_secret(
        encode_put(&layout, 0, vec![varchar(2, SECRET)]).unwrap_err(),
        EncodeError::ArrivalNotPositive,
    );
    hides_secret(
        encode_put(&layout, 1, vec![varchar(2, SECRET), varchar(2, SECRET)]).unwrap_err(),
        EncodeError::RepeatedCell(cid(2)),
    );
    hides_secret(
        encode_put(&layout, 1, vec![varchar(1, "a"), varchar(9, SECRET)]).unwrap_err(),
        EncodeError::ColumnNotLive(cid(9)),
    );
    hides_secret(
        encode_put(&layout, 1, vec![varchar(1, "a"), varchar(3, SECRET)]).unwrap_err(),
        EncodeError::TypeMismatch(cid(3)),
    );
    hides_secret(
        encode_put(
            &layout,
            1,
            vec![varchar(1, "a"), varchar(2, &format!("{SECRET}\0"))],
        )
        .unwrap_err(),
        EncodeError::NulInText(cid(2)),
    );
    hides_secret(
        encode_put(
            &layout,
            1,
            vec![
                varchar(1, "a"),
                varchar(2, SECRET),
                Cell {
                    column: cid(4),
                    value: Value::Timestamp(i64::MIN),
                },
            ],
        )
        .unwrap_err(),
        EncodeError::TimestampOutOfRange(cid(4)),
    );
    hides_secret(
        encode_put(&layout, 1, vec![varchar(2, SECRET)]).unwrap_err(),
        EncodeError::NullKey(cid(1)),
    );
    hides_secret(
        encode_put(&pair_layout(), 1, vec![varchar(1, SECRET)]).unwrap_err(),
        EncodeError::MissingRequired(cid(2)),
    );
    let empty_key = upsert(
        vec![
            column(1, LakeType::Varchar, false),
            column(2, LakeType::Varchar, true),
        ],
        &[1],
    );
    hides_secret(
        encode_put(&empty_key, 1, vec![varchar(1, ""), varchar(2, SECRET)]).unwrap_err(),
        EncodeError::EmptyKey(cid(1)),
    );
    let marked = format!("{SECRET}{}", "x".repeat(2049 - SECRET.len()));
    hides_secret(
        encode_put(&key_layout(), 1, vec![varchar(1, &marked)]).unwrap_err(),
        EncodeError::KeyTooLong,
    );
    hides_secret(
        encode_put(
            &upsert(
                vec![
                    column(1, LakeType::Bigint, false),
                    column(2, LakeType::Varchar, false),
                ],
                &[1],
            ),
            1,
            vec![
                bigint(1, 1),
                varchar(2, &format!("{SECRET}{}", "x".repeat(524_242))),
            ],
        )
        .unwrap_err(),
        EncodeError::RecordTooLarge,
    );
}

fn hex_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn golden_put_decodes_and_near_misses_fail() {
    let layout = upsert(
        vec![
            column(1, LakeType::Varchar, false),
            column(2, LakeType::Bigint, true),
            column(3, LakeType::DoublePrecision, true),
            column(4, LakeType::Timestamp, true),
            column(5, LakeType::Timestamptz, true),
            column(6, LakeType::Boolean, true),
        ],
        &[1],
    );
    let golden = hex_bytes(include_str!("fixtures/golden_put.hex").trim());
    let decoded = decode(&layout, b"eu", Some(&golden)).unwrap();
    let Decoded::Put {
        revision,
        arrived_at_us,
        cells,
        ..
    } = decoded
    else {
        panic!("expected put");
    };
    assert_eq!(revision, rev(1));
    assert_eq!(arrived_at_us, 1_793_880_000_000_000);
    assert_eq!(cells[0], varchar(1, "eu"));

    assert_eq!(
        decode(&layout, b"eu", Some(&[])),
        Err(DecodeError::Invalid(Fault::BadEncoding))
    );
    let mut zero = golden.clone();
    zero[0] = 0x00;
    assert_eq!(
        decode(&layout, b"eu", Some(&zero)),
        Err(DecodeError::Invalid(Fault::BadEncoding))
    );
    let at = 1 + 18;
    assert_eq!(&golden[at..at + 2], &[0x10, 0x01]);
    let mut non_minimal = golden[..at + 1].to_vec();
    non_minimal.extend([0x81, 0x00]);
    non_minimal.extend_from_slice(&golden[at + 2..]);
    assert_eq!(
        decode(&layout, b"eu", Some(&non_minimal)),
        Err(DecodeError::Invalid(Fault::BadEncoding))
    );
    let mut unknown = golden.clone();
    unknown.extend([0x78, 0x01]);
    assert_eq!(
        decode(&layout, b"eu", Some(&unknown)),
        Err(DecodeError::Invalid(Fault::BadEncoding))
    );
    let mut wrong_wire = golden.clone();
    let tag = wrong_wire.iter().position(|&b| b == 0x19).unwrap();
    wrong_wire[tag] = 0x18;
    assert_eq!(
        decode(&layout, b"eu", Some(&wrong_wire)),
        Err(DecodeError::Invalid(Fault::BadEncoding))
    );
}

#[test]
fn decode_order_on_public_bytes() {
    let append = layout(vec![column(1, LakeType::Varchar, true)], &[], &[]);
    assert_eq!(
        decode(&append, b"not-hex", None),
        Err(DecodeError::Invalid(Fault::TombstoneNotDelete))
    );
    let layout = key_layout();
    assert_eq!(
        decode(&layout, b"eu", Some(&[0x02, 0xff])),
        Err(DecodeError::Unsupported(Skew::NewerFormat))
    );
    let put = encode_put(&layout, 1, vec![varchar(1, "eu")]).unwrap();
    assert_eq!(
        decode(&layout, b"nope", Some(&put.value)),
        Err(DecodeError::Invalid(Fault::BadKey))
    );
    let equal = decode(&layout, &put.key, Some(&put.value)).unwrap();
    assert!(matches!(equal, Decoded::Put { .. }));
}

#[test]
fn tombstone_returns_declared_key_cells() {
    let layout = upsert(
        vec![
            column(1, LakeType::Varchar, false),
            column(2, LakeType::Bigint, false),
        ],
        &[1, 2],
    );
    let Decoded::Delete { key, .. } = decode(&layout, br#"{"1":"a","2":-7}"#, None).unwrap() else {
        panic!("expected delete");
    };
    assert_eq!(key, vec![varchar(1, "a"), bigint(2, -7)]);
    assert_eq!(
        decode(&layout, br#"{"2":-7,"1":"a"}"#, None),
        Err(DecodeError::Invalid(Fault::BadKey))
    );
}

#[test]
fn decode_errors_omit_values() {
    let keyed = key_layout();
    let err = decode(&keyed, SECRET.as_bytes(), Some(&[])).unwrap_err();
    let shown = format!("{err} {err:?}");
    assert!(!shown.contains(SECRET), "{shown}");
    let append = layout(vec![column(1, LakeType::Varchar, true)], &[], &[]);
    let err = decode(&append, SECRET.as_bytes(), None).unwrap_err();
    let shown = format!("{err} {err:?}");
    assert!(!shown.contains(SECRET), "{shown}");
}
