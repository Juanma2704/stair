// SPDX-License-Identifier: Apache-2.0
use chrono::{DateTime, NaiveDateTime};

use crate::MAX_KEY_BYTES;
use crate::layout::{ColumnId, Identity, LakeLayout, LakeType};
use crate::position::{PositionClass, SourcePosition};
use crate::value::{Cell, TS_MAX_US, TS_MIN_US, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum KeyError {
    #[error("key column {} is absent", .0.get())]
    NullKey(ColumnId),
    #[error("key column {} is empty", .0.get())]
    EmptyKey(ColumnId),
    #[error("key is too long")]
    KeyTooLong,
    #[error("key column {} has the wrong type", .0.get())]
    TypeMismatch(ColumnId),
    #[error("key column {} is outside 0001-9999", .0.get())]
    TimestampOutOfRange(ColumnId),
    #[error("key is not canonical")]
    BadKey,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyKind {
    Str,
    Json,
    Bytes,
}

enum TextForm {
    Bare,
    Quoted,
}

/// Canonical upsert key bytes (D-U1-2). Record-id and position identities are not this function.
pub fn canonical_key(layout: &LakeLayout, cells: &[Cell]) -> Result<Vec<u8>, KeyError> {
    if layout.identity() != Identity::Key {
        return Err(KeyError::BadKey);
    }
    let mut out = Vec::new();
    if layout.key().len() == 1 {
        append_member(&mut out, layout, layout.key()[0], cells, TextForm::Bare)?;
    } else {
        out.push(b'{');
        for (index, &id) in layout.key().iter().enumerate() {
            if index > 0 {
                out.push(b',');
            }
            push_json_string(&mut out, &id.get().to_string());
            out.push(b':');
            append_member(&mut out, layout, id, cells, TextForm::Quoted)?;
        }
        out.push(b'}');
    }
    if out.len() > MAX_KEY_BYTES {
        return Err(KeyError::KeyTooLong);
    }
    Ok(out)
}

/// The record key of a keyless CDC row: class letter, LSN and ordinal as 16 hex digits each.
pub(crate) fn position_key(source: SourcePosition) -> String {
    let class = match source.class {
        PositionClass::Copy => 'c',
        PositionClass::Change => 'w',
    };
    format!("{class}:{:016x}:{:016x}", source.lsn, source.ordinal)
}

/// A key that `canonical_key` encoded and bounded (PD16). Only [`CanonicalKey::of`] builds
/// one, so the key index holds no byte the codec did not produce.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CanonicalKey(Vec<u8>);

/// `-2147483648`.
const INTEGER_MAX_LEN: usize = 11;
/// `-9223372036854775808`.
const BIGINT_MAX_LEN: usize = 20;
/// `false`.
const BOOLEAN_MAX_LEN: usize = 5;
/// `0001-01-01T00:00:00.000000`, plus `Z` for `timestamptz`.
const TIMESTAMP_MAX_LEN: usize = 26;

impl CanonicalKey {
    /// The key cells of `cells`, re-encoded by `canonical_key`. Refuses an append-only layout,
    /// a missing or empty key cell, a wrong type and more than `MAX_KEY_BYTES`.
    pub fn of(layout: &LakeLayout, cells: &[Cell]) -> Result<Self, KeyError> {
        canonical_key(layout, cells).map(Self)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// An upper bound on the canonical length of any key of `layout`: fixed per type for
    /// integer, bigint, boolean and timestamps, `MAX_KEY_BYTES` once a key column is
    /// varchar or text.
    pub fn max_len(layout: &LakeLayout) -> usize {
        let mut total = 0;
        for &id in layout.key() {
            let member = match layout.column(id).map(|column| column.ty) {
                Some(LakeType::Integer) => INTEGER_MAX_LEN,
                Some(LakeType::Bigint) => BIGINT_MAX_LEN,
                Some(LakeType::Boolean) => BOOLEAN_MAX_LEN,
                // The quotes of the composite form, and the trailing `Z`.
                Some(LakeType::Timestamp) => TIMESTAMP_MAX_LEN + 2,
                Some(LakeType::Timestamptz) => TIMESTAMP_MAX_LEN + 3,
                _ => return MAX_KEY_BYTES,
            };
            // `"<id>":` and a comma, for the composite form.
            total += member + id.get().to_string().len() + 4;
        }
        // The braces; a single key column has none, so this stays an upper bound.
        (total + 2).min(MAX_KEY_BYTES)
    }
}

impl std::fmt::Debug for CanonicalKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CanonicalKey({} bytes)", self.0.len())
    }
}

/// Tombstone key check: parse, re-encode, compare. Cells come back in declared key order.
pub(crate) fn parse_tombstone_key(layout: &LakeLayout, key: &[u8]) -> Result<Vec<Cell>, KeyError> {
    if layout.identity() != Identity::Key {
        return Err(KeyError::BadKey);
    }
    let cells = if layout.key().len() == 1 {
        vec![parse_single(layout, key)?]
    } else {
        parse_composite(layout, key)?
    };
    let encoded = canonical_key(layout, &cells)?;
    // serde_json accepts whitespace, duplicate members, extras, and any member order.
    if encoded.as_slice() != key {
        return Err(KeyError::BadKey);
    }
    Ok(cells)
}

pub fn classify_key(layout: &LakeLayout, key: &[u8]) -> KeyKind {
    if layout.identity() == Identity::RecordId {
        return if is_lower_hex_64(key) {
            KeyKind::Str
        } else {
            KeyKind::Bytes
        };
    }
    match parse_tombstone_key(layout, key) {
        Ok(_) if layout.key().len() == 1 => KeyKind::Str,
        Ok(_) => KeyKind::Json,
        Err(_) => KeyKind::Bytes,
    }
}

fn is_lower_hex_64(key: &[u8]) -> bool {
    key.len() == 64
        && key
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn append_member(
    out: &mut Vec<u8>,
    layout: &LakeLayout,
    id: ColumnId,
    cells: &[Cell],
    form: TextForm,
) -> Result<(), KeyError> {
    let ty = layout.column(id).ok_or(KeyError::BadKey)?.ty;
    let value = cell_value(cells, id)?;
    match (ty, value) {
        (LakeType::Bigint, Value::Bigint(n)) => out.extend(n.to_string().as_bytes()),
        (LakeType::Integer, Value::Integer(n)) => out.extend(n.to_string().as_bytes()),
        (LakeType::Boolean, Value::Boolean(true)) => out.extend_from_slice(b"true"),
        (LakeType::Boolean, Value::Boolean(false)) => out.extend_from_slice(b"false"),
        (LakeType::Varchar, Value::Varchar(text)) | (LakeType::Text, Value::Text(text)) => {
            if text.is_empty() {
                return Err(KeyError::EmptyKey(id));
            }
            match form {
                TextForm::Bare => out.extend_from_slice(text.as_bytes()),
                TextForm::Quoted => push_json_string(out, text),
            }
        }
        (LakeType::Timestamp, Value::Timestamp(us)) => {
            append_timestamp(out, *us, id, false, form)?;
        }
        (LakeType::Timestamptz, Value::Timestamptz(us)) => {
            append_timestamp(out, *us, id, true, form)?;
        }
        (LakeType::DoublePrecision | LakeType::Bytea, _) => {
            return Err(KeyError::TypeMismatch(id));
        }
        _ => return Err(KeyError::TypeMismatch(id)),
    }
    Ok(())
}

fn append_timestamp(
    out: &mut Vec<u8>,
    us: i64,
    id: ColumnId,
    with_z: bool,
    form: TextForm,
) -> Result<(), KeyError> {
    if !(TS_MIN_US..=TS_MAX_US).contains(&us) {
        return Err(KeyError::TimestampOutOfRange(id));
    }
    let Some(instant) = DateTime::from_timestamp_micros(us) else {
        return Err(KeyError::TimestampOutOfRange(id));
    };
    let mut text = instant.format("%Y-%m-%dT%H:%M:%S%.6f").to_string();
    if with_z {
        text.push('Z');
    }
    match form {
        TextForm::Bare => out.extend_from_slice(text.as_bytes()),
        TextForm::Quoted => push_json_string(out, &text),
    }
    Ok(())
}

fn cell_value(cells: &[Cell], id: ColumnId) -> Result<&Value, KeyError> {
    cells
        .iter()
        .find(|cell| cell.column == id)
        .map(|cell| &cell.value)
        .ok_or(KeyError::NullKey(id))
}

fn push_json_string(out: &mut Vec<u8>, text: &str) {
    out.push(b'"');
    for ch in text.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\u{0008}' => out.extend_from_slice(b"\\b"),
            '\u{000c}' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            ch if (ch as u32) < 0x20 => push_u00(out, ch as u32),
            ch => {
                let mut buf = [0; 4];
                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.push(b'"');
}

fn push_u00(out: &mut Vec<u8>, code: u32) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.extend_from_slice(b"\\u00");
    out.push(HEX[((code >> 4) & 0xf) as usize]);
    out.push(HEX[(code & 0xf) as usize]);
}

fn parse_single(layout: &LakeLayout, key: &[u8]) -> Result<Cell, KeyError> {
    let id = layout.key()[0];
    let ty = layout.column(id).ok_or(KeyError::BadKey)?.ty;
    let text = std::str::from_utf8(key).map_err(|_| KeyError::BadKey)?;
    let value = match ty {
        LakeType::Bigint => Value::Bigint(text.parse().map_err(|_| KeyError::BadKey)?),
        LakeType::Integer => Value::Integer(text.parse().map_err(|_| KeyError::BadKey)?),
        LakeType::Boolean => match text {
            "true" => Value::Boolean(true),
            "false" => Value::Boolean(false),
            _ => return Err(KeyError::BadKey),
        },
        LakeType::Varchar | LakeType::Text => {
            if text.is_empty() {
                return Err(KeyError::EmptyKey(id));
            }
            if text.as_bytes().contains(&0) {
                return Err(KeyError::BadKey);
            }
            if ty == LakeType::Text {
                Value::Text(text.to_string())
            } else {
                Value::Varchar(text.to_string())
            }
        }
        LakeType::Timestamp => Value::Timestamp(parse_timestamp(text, false)?),
        LakeType::Timestamptz => Value::Timestamptz(parse_timestamp(text, true)?),
        LakeType::DoublePrecision | LakeType::Bytea => return Err(KeyError::TypeMismatch(id)),
    };
    Ok(Cell { column: id, value })
}

fn parse_timestamp(text: &str, with_z: bool) -> Result<i64, KeyError> {
    let bare = if with_z {
        text.strip_suffix('Z').ok_or(KeyError::BadKey)?
    } else {
        text
    };
    let naive = NaiveDateTime::parse_from_str(bare, "%Y-%m-%dT%H:%M:%S%.f")
        .map_err(|_| KeyError::BadKey)?;
    Ok(naive.and_utc().timestamp_micros())
}

fn parse_composite(layout: &LakeLayout, key: &[u8]) -> Result<Vec<Cell>, KeyError> {
    let value: serde_json::Value = serde_json::from_slice(key).map_err(|_| KeyError::BadKey)?;
    let Some(object) = value.as_object() else {
        return Err(KeyError::BadKey);
    };
    let mut cells = Vec::with_capacity(layout.key().len());
    for &id in layout.key() {
        let ty = layout.column(id).ok_or(KeyError::BadKey)?.ty;
        let member = object.get(&id.get().to_string()).ok_or(KeyError::BadKey)?;
        cells.push(Cell {
            column: id,
            value: value_from_json(id, ty, member)?,
        });
    }
    Ok(cells)
}

fn value_from_json(
    id: ColumnId,
    ty: LakeType,
    member: &serde_json::Value,
) -> Result<Value, KeyError> {
    match ty {
        LakeType::Bigint => Ok(Value::Bigint(member.as_i64().ok_or(KeyError::BadKey)?)),
        LakeType::Integer => {
            let n = member.as_i64().ok_or(KeyError::BadKey)?;
            Ok(Value::Integer(
                i32::try_from(n).map_err(|_| KeyError::BadKey)?,
            ))
        }
        LakeType::Boolean => Ok(Value::Boolean(member.as_bool().ok_or(KeyError::BadKey)?)),
        LakeType::Varchar | LakeType::Text => {
            let text = member.as_str().ok_or(KeyError::BadKey)?;
            if text.is_empty() {
                return Err(KeyError::EmptyKey(id));
            }
            if text.as_bytes().contains(&0) {
                return Err(KeyError::BadKey);
            }
            Ok(if ty == LakeType::Text {
                Value::Text(text.to_string())
            } else {
                Value::Varchar(text.to_string())
            })
        }
        LakeType::Timestamp => Ok(Value::Timestamp(parse_timestamp(
            member.as_str().ok_or(KeyError::BadKey)?,
            false,
        )?)),
        LakeType::Timestamptz => Ok(Value::Timestamptz(parse_timestamp(
            member.as_str().ok_or(KeyError::BadKey)?,
            true,
        )?)),
        LakeType::DoublePrecision | LakeType::Bytea => Err(KeyError::TypeMismatch(id)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::{LakeColumn, LayoutSpec, Revision, StreamKind, TableId};
    use chrono::{NaiveDate, NaiveTime};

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
    fn upsert(columns: Vec<LakeColumn>, key: Vec<ColumnId>) -> LakeLayout {
        LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev(1),
            stream: StreamKind::TableApi,
            columns,
            key,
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
    fn noon_2026_11_05_us() -> i64 {
        NaiveDate::from_ymd_opt(2026, 11, 5)
            .unwrap()
            .and_time(NaiveTime::from_hms_micro_opt(12, 0, 0, 0).unwrap())
            .and_utc()
            .timestamp_micros()
    }

    #[test]
    fn key_bounds_bigint_text_and_distinct_unicode() {
        let text = upsert(vec![col(1, LakeType::Varchar)], vec![cid(1)]);
        let accepted = "a".repeat(MAX_KEY_BYTES);
        assert_eq!(
            canonical_key(&text, &[cell(1, Value::Varchar(accepted.clone()))]).unwrap(),
            accepted.as_bytes()
        );
        let over = "x".repeat(MAX_KEY_BYTES + 1);
        assert_eq!(
            canonical_key(&text, &[cell(1, Value::Varchar(over))]).unwrap_err(),
            KeyError::KeyTooLong
        );
        let mut marked = "x".repeat(MAX_KEY_BYTES + 1);
        marked.insert_str(0, "SECRET-VALUE-0042");
        let err = canonical_key(&text, &[cell(1, Value::Varchar(marked))]).unwrap_err();
        assert_eq!(err, KeyError::KeyTooLong);
        assert!(!format!("{err}").contains("SECRET-VALUE-0042"));
        assert!(!format!("{err:?}").contains("SECRET-VALUE-0042"));
        assert_eq!(
            canonical_key(&text, &[cell(1, Value::Varchar(String::new()))]).unwrap_err(),
            KeyError::EmptyKey(cid(1))
        );

        let numbers = upsert(vec![col(1, LakeType::Bigint)], vec![cid(1)]);
        for (n, text) in [(-7, "-7"), (0, "0"), (i64::MIN, "-9223372036854775808")] {
            assert_eq!(
                canonical_key(&numbers, &[cell(1, Value::Bigint(n))]).unwrap(),
                text.as_bytes(),
                "{n}"
            );
        }

        let nfc = "\u{00e9}";
        let nfd = "e\u{0301}";
        let nfc_key = canonical_key(&text, &[cell(1, Value::Varchar(nfc.into()))]).unwrap();
        let nfd_key = canonical_key(&text, &[cell(1, Value::Varchar(nfd.into()))]).unwrap();
        assert_ne!(nfc_key, nfd_key);
        assert_eq!(nfc_key, nfc.as_bytes());
        assert_eq!(nfd_key, nfd.as_bytes());
    }

    #[test]
    fn canonical_text_for_each_keyable_type() {
        let us = noon_2026_11_05_us();
        let boolean = upsert(vec![col(1, LakeType::Boolean)], vec![cid(1)]);
        assert_eq!(
            canonical_key(&boolean, &[cell(1, Value::Boolean(true))]).unwrap(),
            b"true"
        );
        assert_eq!(
            canonical_key(&boolean, &[cell(1, Value::Boolean(false))]).unwrap(),
            b"false"
        );
        let timestamp = upsert(vec![col(1, LakeType::Timestamp)], vec![cid(1)]);
        let stamp = canonical_key(&timestamp, &[cell(1, Value::Timestamp(us))]).unwrap();
        assert_eq!(stamp, b"2026-11-05T12:00:00.000000");
        assert_eq!(
            parse_tombstone_key(&timestamp, &stamp).unwrap(),
            vec![cell(1, Value::Timestamp(us))]
        );
        let timestamptz = upsert(vec![col(1, LakeType::Timestamptz)], vec![cid(1)]);
        let zoned = canonical_key(&timestamptz, &[cell(1, Value::Timestamptz(us))]).unwrap();
        assert_eq!(zoned, b"2026-11-05T12:00:00.000000Z");
        assert_eq!(
            parse_tombstone_key(&timestamptz, &zoned).unwrap(),
            vec![cell(1, Value::Timestamptz(us))]
        );
        assert_eq!(
            canonical_key(&timestamp, &[cell(1, Value::Timestamp(i64::MIN))]).unwrap_err(),
            KeyError::TimestampOutOfRange(cid(1))
        );
    }

    #[test]
    fn tombstone_canonical_composite_returns_cells_in_key_order() {
        let layout = upsert(
            vec![col(1, LakeType::Varchar), col(2, LakeType::Bigint)],
            vec![cid(1), cid(2)],
        );
        let key = br#"{"1":"a\"b\\c\n\u0001","2":-7}"#;
        let cells = parse_tombstone_key(&layout, key).unwrap();
        assert_eq!(
            cells,
            vec![
                cell(1, Value::Varchar("a\"b\\c\n\u{0001}".into())),
                cell(2, Value::Bigint(-7)),
            ]
        );
    }

    #[test]
    fn tombstone_near_miss_is_rejected() {
        let layout = upsert(
            vec![col(1, LakeType::Varchar), col(2, LakeType::Bigint)],
            vec![cid(1), cid(2)],
        );
        let cases: &[(&str, &[u8])] = &[
            ("space", br#"{"1":"a","2": 42}"#),
            ("duplicate", br#"{"1":"a","2":42,"2":42}"#),
            ("extra", br#"{"1":"a","2":42,"3":0}"#),
            ("order", br#"{"2":42,"1":"a"}"#),
            ("plus", br#"{"1":"a","2":+42}"#),
            ("leading_zero", br#"{"1":"a","2":042}"#),
            ("one_point_zero", br#"{"1":"a","2":1.0}"#),
            ("scientific", br#"{"1":"a","2":1e2}"#),
        ];
        let mut accepted = Vec::new();
        for (name, bytes) in cases {
            if parse_tombstone_key(&layout, bytes).is_ok() {
                accepted.push(*name);
            }
        }
        assert!(accepted.is_empty(), "accepted {accepted:?}");
    }

    #[test]
    fn classify_key_str_json_or_bytes() {
        let single = upsert(vec![col(1, LakeType::Bigint)], vec![cid(1)]);
        assert_eq!(
            classify_key(
                &single,
                canonical_key(&single, &[cell(1, Value::Bigint(42))])
                    .unwrap()
                    .as_slice()
            ),
            KeyKind::Str
        );
        let composite = upsert(
            vec![col(1, LakeType::Varchar), col(2, LakeType::Bigint)],
            vec![cid(1), cid(2)],
        );
        let key = canonical_key(
            &composite,
            &[
                cell(1, Value::Varchar("eu".into())),
                cell(2, Value::Bigint(42)),
            ],
        )
        .unwrap();
        assert_eq!(classify_key(&composite, &key), KeyKind::Json);
        assert_eq!(classify_key(&composite, br#"{"1": 5}"#), KeyKind::Bytes);

        let append_only = LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev(1),
            stream: StreamKind::TableApi,
            columns: vec![col(1, LakeType::Varchar)],
            key: vec![],
            record_id_inputs: vec![],
        })
        .unwrap();
        let hex = "ab".repeat(32);
        assert_eq!(hex.len(), 64);
        assert_eq!(classify_key(&append_only, hex.as_bytes()), KeyKind::Str);
        assert_eq!(
            classify_key(&append_only, hex.to_ascii_uppercase().as_bytes()),
            KeyKind::Bytes
        );
        assert_eq!(
            classify_key(&append_only, &hex.as_bytes()[..63]),
            KeyKind::Bytes
        );
        assert_eq!(classify_key(&append_only, &[0xff, 0xfe]), KeyKind::Bytes);
    }
}

#[cfg(test)]
mod new_type_tests {
    use super::*;
    use crate::layout::{LakeColumn, LayoutError, LayoutSpec, Revision, StreamKind, TableId};

    fn cid(n: u32) -> ColumnId {
        ColumnId::new(n).unwrap()
    }

    fn layout(ty: LakeType) -> Result<LakeLayout, LayoutError> {
        LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: Revision::new(1).unwrap(),
            stream: StreamKind::TableApi,
            columns: vec![LakeColumn {
                id: cid(1),
                ty,
                nullable: false,
                added_in: Revision::new(1).unwrap(),
                dropped_in: None,
            }],
            key: vec![cid(1)],
            record_id_inputs: vec![],
        })
    }

    fn key_of(ty: LakeType, value: Value) -> Vec<u8> {
        let cell = Cell {
            column: cid(1),
            value,
        };
        canonical_key(&layout(ty).unwrap(), &[cell]).unwrap()
    }

    #[test]
    fn ct_codec_keys_new_types() {
        assert_eq!(
            key_of(LakeType::Integer, Value::Integer(-7)),
            key_of(LakeType::Bigint, Value::Bigint(-7))
        );
        assert_eq!(
            key_of(LakeType::Text, Value::Text("a b".into())),
            key_of(LakeType::Varchar, Value::Varchar("a b".into()))
        );
        assert_eq!(
            layout(LakeType::Bytea),
            Err(LayoutError::ByteaKey { column: cid(1) })
        );
    }
}

#[cfg(test)]
mod canonical_key_tests {
    use proptest::prelude::*;

    use super::*;
    use crate::layout::{LakeColumn, LayoutSpec, Revision, StreamKind, TableId};

    fn cid(n: u32) -> ColumnId {
        ColumnId::new(n).unwrap()
    }

    fn upsert(types: &[LakeType]) -> LakeLayout {
        let rev = Revision::new(1).unwrap();
        let columns: Vec<LakeColumn> = types
            .iter()
            .zip(1_u32..)
            .map(|(ty, n)| LakeColumn {
                id: cid(n),
                ty: *ty,
                nullable: false,
                added_in: rev,
                dropped_in: None,
            })
            .collect();
        let key = columns.iter().map(|c| c.id).collect();
        LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev,
            stream: StreamKind::TableApi,
            columns,
            key,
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

    fn timestamp() -> impl Strategy<Value = i64> {
        TS_MIN_US..=TS_MAX_US
    }

    proptest! {
        #[test]
        fn of_equals_canonical_key_and_fits_max_len(
            n in any::<i64>(), i in any::<i32>(), flag in any::<bool>(),
            text in "[^\\x00]{1,40}", us in timestamp(),
        ) {
            let layout = upsert(&[
                LakeType::Bigint, LakeType::Integer, LakeType::Boolean,
                LakeType::Timestamp, LakeType::Timestamptz,
            ]);
            let cells = [
                cell(1, Value::Bigint(n)), cell(2, Value::Integer(i)), cell(3, Value::Boolean(flag)),
                cell(4, Value::Timestamp(us)), cell(5, Value::Timestamptz(us)),
            ];
            let key = CanonicalKey::of(&layout, &cells).unwrap();
            let plain = canonical_key(&layout, &cells).unwrap();
            prop_assert_eq!(key.as_bytes(), plain.as_slice());
            prop_assert!(key.as_bytes().len() <= CanonicalKey::max_len(&layout));

            let single = upsert(&[LakeType::Text]);
            let key = CanonicalKey::of(&single, &[cell(1, Value::Text(text.clone()))]).unwrap();
            prop_assert_eq!(key.as_bytes(), text.as_bytes());
        }

        #[test]
        fn max_len_bounds_every_fixed_width_single_key(
            n in any::<i64>(), i in any::<i32>(), us in timestamp(),
        ) {
            for (ty, value) in [
                (LakeType::Bigint, Value::Bigint(n)), (LakeType::Integer, Value::Integer(i)),
                (LakeType::Boolean, Value::Boolean(false)), (LakeType::Timestamp, Value::Timestamp(us)),
                (LakeType::Timestamptz, Value::Timestamptz(us)),
            ] {
                let layout = upsert(&[ty]);
                let key = CanonicalKey::of(&layout, &[cell(1, value)]).unwrap();
                prop_assert!(key.as_bytes().len() <= CanonicalKey::max_len(&layout), "{:?}", ty);
            }
        }
    }

    #[test]
    fn debug_prints_the_length_never_a_byte() {
        let layout = upsert(&[LakeType::Text]);
        let key =
            CanonicalKey::of(&layout, &[cell(1, Value::Text("SECRET-7".to_owned()))]).unwrap();
        assert_eq!(format!("{key:?}"), "CanonicalKey(8 bytes)");
    }

    #[test]
    fn a_key_over_the_bound_an_append_only_layout_and_an_empty_key_are_refused() {
        let layout = upsert(&[LakeType::Text]);
        let over = "x".repeat(MAX_KEY_BYTES + 1);
        assert_eq!(
            CanonicalKey::of(&layout, &[cell(1, Value::Text(over))]).unwrap_err(),
            KeyError::KeyTooLong
        );
        assert_eq!(
            CanonicalKey::of(&layout, &[cell(1, Value::Text(String::new()))]).unwrap_err(),
            KeyError::EmptyKey(cid(1))
        );
        let rev = Revision::new(1).unwrap();
        let append_only = LakeLayout::new(LayoutSpec {
            table: TableId([7; 16]),
            revision: rev,
            stream: StreamKind::TableApi,
            columns: vec![],
            key: vec![],
            record_id_inputs: vec![],
        })
        .unwrap();
        assert_eq!(
            CanonicalKey::of(&append_only, &[]).unwrap_err(),
            KeyError::BadKey
        );
    }

    #[test]
    fn max_len_is_the_key_bound_once_a_key_column_is_text() {
        assert_eq!(
            CanonicalKey::max_len(&upsert(&[LakeType::Bigint, LakeType::Varchar])),
            MAX_KEY_BYTES
        );
        assert!(CanonicalKey::max_len(&upsert(&[LakeType::Bigint])) < MAX_KEY_BYTES);
    }
}
