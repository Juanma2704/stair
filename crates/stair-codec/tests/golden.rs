// SPDX-License-Identifier: Apache-2.0
use stair_codec::{
    Cell, ColumnId, DecodeError, Decoded, Fault, LakeColumn, LakeLayout, LakeType, LayoutSpec,
    Revision, TableId, Value, append_only_digest, canonical_key, decode, encode_put,
};

fn cid(n: u32) -> ColumnId {
    ColumnId::new(n).unwrap()
}

fn layout() -> LakeLayout {
    let column = |id, ty| LakeColumn {
        id: cid(id),
        ty,
        nullable: false,
        added_in: Revision::new(1).unwrap(),
        dropped_in: None,
    };
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: Revision::new(1).unwrap(),
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![column(1, LakeType::Varchar), column(2, LakeType::Bigint)],
        key: vec![cid(1), cid(2)],
        record_id_inputs: vec![],
    })
    .unwrap()
}

fn cells(text: &str, n: i64) -> Vec<Cell> {
    vec![
        Cell {
            column: cid(1),
            value: Value::Varchar(text.to_string()),
        },
        Cell {
            column: cid(2),
            value: Value::Bigint(n),
        },
    ]
}

fn decode_hex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn escape_vectors_match_hand_written_bytes() {
    let layout = layout();
    let inputs: &[(&str, &str, i64)] = &[
        ("quote", "a\"b", 1),
        ("backslash", "a\\b", 1),
        ("controls", "\u{0008}\u{000c}\n\r\t", 1),
        ("low_controls", "\u{0001}\u{001f}", 1),
        ("delete", "\u{007f}", 1),
        ("non_ascii", "é", 1),
        ("slash", "a/b", 1),
        ("s_u1_1", "a\"b\\c\n\u{0001}", -7),
    ];
    let fixture = include_str!("fixtures/keys.txt");
    let mut lines = fixture
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'));
    for (name, text, n) in inputs {
        let fixture_name = lines
            .next()
            .unwrap_or_else(|| panic!("missing name for {name}"));
        let hex = lines
            .next()
            .unwrap_or_else(|| panic!("missing hex for {name}"));
        assert_eq!(fixture_name, *name);
        let got = canonical_key(&layout, &cells(text, *n)).unwrap();
        assert_eq!(got, decode_hex(hex), "{name}");
    }
    assert!(lines.next().is_none());
}

fn append_only(inputs: &[u32]) -> LakeLayout {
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
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![
            column(1, LakeType::Varchar),
            column(2, LakeType::Bigint),
            column(6, LakeType::Boolean),
        ],
        key: vec![],
        record_id_inputs: inputs.iter().copied().map(cid).collect(),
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

fn digest_text(digest: [u8; 64]) -> String {
    String::from_utf8(digest.to_vec()).unwrap()
}

fn fixture_digest(text: &str) -> &str {
    text.strip_suffix('\n').unwrap()
}

#[test]
fn digest_fixtures_match_spike_bytes() {
    let inputs = append_only(&[1]);
    let all = append_only(&[]);
    let base = vec![varchar(1, "evt-1"), bigint(2, 1)];
    let declared = digest_text(append_only_digest(&inputs, &base));
    let every = digest_text(append_only_digest(&all, &base));
    assert_eq!(declared.len(), 64);
    assert!(
        declared
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    );
    assert_eq!(
        declared,
        fixture_digest(include_str!("fixtures/digest_inputs.hex"))
    );
    assert_eq!(
        every,
        fixture_digest(include_str!("fixtures/digest_all.hex"))
    );
    let mut flipped = base.clone();
    flipped.reverse();
    assert_eq!(
        append_only_digest(&inputs, &flipped),
        append_only_digest(&inputs, &base)
    );
}

#[test]
fn digest_follows_declared_inputs_or_every_cell() {
    let inputs = append_only(&[1]);
    let base = vec![varchar(1, "evt-1"), bigint(2, 1)];
    let outside = vec![
        varchar(1, "evt-1"),
        bigint(2, 99),
        Cell {
            column: cid(6),
            value: Value::Boolean(false),
        },
    ];
    assert_eq!(
        append_only_digest(&inputs, &base),
        append_only_digest(&inputs, &outside)
    );
    assert_ne!(
        append_only_digest(&inputs, &base),
        append_only_digest(&inputs, &[varchar(1, "evt-2")])
    );

    let all = append_only(&[]);
    let same = append_only_digest(&all, &base);
    assert_eq!(same, append_only_digest(&all, &base));
    assert_ne!(
        same,
        append_only_digest(&all, &[varchar(1, "evt-1"), bigint(2, 2)])
    );
    assert_ne!(same, append_only_digest(&all, &outside));
}

const PUT_ARRIVED_AT_US: i64 = 1_793_880_000_000_000;

fn spike_put_layout() -> LakeLayout {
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
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![
            column(1, LakeType::Varchar, false),
            column(2, LakeType::Bigint, true),
            column(3, LakeType::DoublePrecision, true),
            column(4, LakeType::Timestamp, true),
            column(5, LakeType::Timestamptz, true),
            column(6, LakeType::Boolean, true),
        ],
        key: vec![cid(1)],
        record_id_inputs: vec![],
    })
    .unwrap()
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
            value: Value::Timestamp(PUT_ARRIVED_AT_US),
        },
        Cell {
            column: cid(5),
            value: Value::Timestamptz(PUT_ARRIVED_AT_US),
        },
        Cell {
            column: cid(6),
            value: Value::Boolean(true),
        },
    ]
}

#[test]
fn golden_put_matches_spike_bytes() {
    let layout = spike_put_layout();
    let put = encode_put(&layout, PUT_ARRIVED_AT_US, spike_row()).unwrap();
    assert_eq!(put.key.as_ref(), b"eu");
    assert_eq!(
        put.value,
        decode_hex(include_str!("fixtures/golden_put.hex").trim())
    );
}

fn all_types_layout() -> LakeLayout {
    let column = |id, ty| LakeColumn {
        id: cid(id),
        ty,
        nullable: false,
        added_in: Revision::new(1).unwrap(),
        dropped_in: None,
    };
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: Revision::new(1).unwrap(),
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![
            column(1, LakeType::Varchar),
            column(2, LakeType::Bigint),
            column(3, LakeType::DoublePrecision),
            column(4, LakeType::Timestamp),
            column(5, LakeType::Timestamptz),
            column(6, LakeType::Boolean),
        ],
        key: vec![cid(1)],
        record_id_inputs: vec![],
    })
    .unwrap()
}

fn all_types_cells(bits: u64) -> Vec<Cell> {
    vec![
        varchar(1, "a"),
        bigint(2, -7),
        Cell {
            column: cid(3),
            value: Value::DoublePrecision(f64::from_bits(bits)),
        },
        Cell {
            column: cid(4),
            value: Value::Timestamp(1),
        },
        Cell {
            column: cid(5),
            value: Value::Timestamptz(1),
        },
        Cell {
            column: cid(6),
            value: Value::Boolean(true),
        },
    ]
}

fn put_vectors() -> Vec<(&'static str, &'static str, &'static str)> {
    let mut lines = include_str!("fixtures/put_vectors.txt")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'));
    let mut rows = Vec::new();
    while let Some(name) = lines.next() {
        let key = lines
            .next()
            .unwrap_or_else(|| panic!("missing key for {name}"));
        let value = lines
            .next()
            .unwrap_or_else(|| panic!("missing value for {name}"));
        rows.push((name, key, value));
    }
    rows
}

#[test]
fn hand_put_vectors_match_byte_for_byte() {
    let rows = put_vectors();
    let all = all_types_layout();
    let cases = [
        ("all_types", &all, all_types_cells(0x3FF0_0000_0000_0000)),
        ("nan", &all, all_types_cells(0x7FF8_0000_0000_0001)),
    ];
    for (name, layout, cells) in cases {
        let (_, key, value) = rows.iter().find(|row| row.0 == name).unwrap();
        let put = encode_put(layout, 1, cells.clone()).unwrap();
        assert_eq!(put.key.as_ref(), decode_hex(key), "{name} key");
        assert_eq!(put.value.as_ref(), decode_hex(value), "{name}");
        let mut shuffled = cells;
        shuffled.reverse();
        let again = encode_put(layout, 1, shuffled).unwrap();
        assert_eq!(again.value.as_ref(), decode_hex(value), "{name} order");
    }

    let append = LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: Revision::new(1).unwrap(),
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![LakeColumn {
            id: cid(1),
            ty: LakeType::Varchar,
            nullable: true,
            added_in: Revision::new(1).unwrap(),
            dropped_in: None,
        }],
        key: vec![],
        record_id_inputs: vec![cid(1)],
    })
    .unwrap();
    let (_, key, value) = rows.iter().find(|row| row.0 == "append_only").unwrap();
    let put = encode_put(&append, 1, vec![varchar(1, "evt-1")]).unwrap();
    assert_eq!(put.key.as_ref(), decode_hex(key));
    assert_eq!(put.value.as_ref(), decode_hex(value));
}

fn new_type_layout(ty: LakeType) -> LakeLayout {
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
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![column(1, LakeType::Varchar, false), column(2, ty, true)],
        key: vec![cid(1)],
        record_id_inputs: vec![],
    })
    .unwrap()
}

fn new_cells(second: Value) -> Vec<Cell> {
    vec![
        Cell {
            column: cid(1),
            value: Value::Varchar("a".into()),
        },
        Cell {
            column: cid(2),
            value: second,
        },
    ]
}

#[test]
fn ct_codec_golden_new_cells() {
    let rows = put_vectors();
    let cases = [
        (
            "ct_integer_min",
            LakeType::Integer,
            Value::Integer(i32::MIN),
        ),
        (
            "ct_integer_max",
            LakeType::Integer,
            Value::Integer(i32::MAX),
        ),
        ("ct_text_ascii", LakeType::Text, Value::Text("hi".into())),
        ("ct_text_multibyte", LakeType::Text, Value::Text("é".into())),
        ("ct_bytea_empty", LakeType::Bytea, Value::Bytea(vec![])),
        (
            "ct_bytea_ff00ff",
            LakeType::Bytea,
            Value::Bytea(vec![0xff, 0x00, 0xff]),
        ),
    ];
    for (name, ty, value) in cases {
        let layout = new_type_layout(ty);
        let (_, key, hex) = rows.iter().find(|row| row.0 == name).unwrap();
        let put = encode_put(&layout, 1, new_cells(value.clone())).unwrap();
        assert_eq!(put.key.as_ref(), decode_hex(key), "{name} key");
        assert_eq!(put.value.as_ref(), decode_hex(hex), "{name}");
        let decoded = decode(&layout, put.key.as_ref(), Some(put.value.as_ref())).unwrap();
        let Decoded::Put { cells, .. } = decoded else {
            panic!("{name}: put expected");
        };
        assert_eq!(cells, new_cells(value), "{name} round trip");
    }
}

const PREFIX: &str = "010a10070707070707070707070707070707071001190100000000000000220508012a0161";

fn decode_with_cell(ty: LakeType, cell_hex: &str) -> Result<Decoded, DecodeError> {
    let value = decode_hex(&format!("{PREFIX}{cell_hex}"));
    decode(&new_type_layout(ty), b"a", Some(&value))
}

fn bad_encoding(result: Result<Decoded, DecodeError>) -> bool {
    matches!(result, Err(DecodeError::Invalid(Fault::BadEncoding)))
}

#[test]
fn ct_codec_canonical_rejects() {
    // Baseline: i32::MAX in minimal form decodes.
    assert!(decode_with_cell(LakeType::Integer, "2208080210feffffff0f").is_ok());
    // 2147483648 zigzags to 4294967296, outside i32.
    let over = decode_with_cell(LakeType::Integer, "22080802108080808010");
    assert!(bad_encoding(over));
    // Zero as a non-minimal varint.
    assert!(bad_encoding(decode_with_cell(
        LakeType::Integer,
        "22050802108000"
    )));
    // Tag 2 with wire type 2.
    assert!(bad_encoding(decode_with_cell(
        LakeType::Integer,
        "2205080212010a"
    )));
    // Text with U+0000.
    assert!(bad_encoding(decode_with_cell(
        LakeType::Text,
        "220608023a026100"
    )));
}
