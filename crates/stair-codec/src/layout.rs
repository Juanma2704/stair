// SPDX-License-Identifier: Apache-2.0
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ColumnId(NonZeroU32);

impl ColumnId {
    pub fn new(id: u32) -> Option<Self> {
        NonZeroU32::new(id).map(Self)
    }
    pub fn get(self) -> u32 {
        self.0.get()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Revision(NonZeroU32);

impl Revision {
    pub fn new(rev: u32) -> Option<Self> {
        NonZeroU32::new(rev).map(Self)
    }
    pub fn get(self) -> u32 {
        self.0.get()
    }
}

/// The table's `table_id` (B-U1-1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TableId(pub [u8; 16]);

/// Which rules apply to a layout's records: Table API writes or a CDC stream (P12.38 PD9).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamKind {
    #[default]
    TableApi,
    Cdc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteMode {
    Upsert,
    AppendOnly,
}

/// How a record names its row: by the declared key, by a digest of its cells (Table API, no
/// key), or by its source position (CDC, no key). Derived from stream and key (PD13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Identity {
    Key,
    RecordId,
    Position,
}

/// Format-1 types only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LakeType {
    Integer,
    Bigint,
    DoublePrecision,
    Boolean,
    Timestamp,
    Timestamptz,
    Varchar,
    Text,
    Bytea,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LakeColumn {
    pub id: ColumnId,
    pub ty: LakeType,
    pub nullable: bool,
    pub added_in: Revision,
    pub dropped_in: Option<Revision>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "LayoutSpecStored")]
pub struct LayoutSpec {
    pub table: TableId,
    /// `R_s`, the binding's revision.
    pub revision: Revision,
    #[serde(default)]
    pub stream: StreamKind,
    /// Live and dropped, any order.
    pub columns: Vec<LakeColumn>,
    /// Declared key order; empty for a keyless table.
    pub key: Vec<ColumnId>,
    /// Record-id identity inputs, used only without a key on a Table API layout; may be empty.
    pub record_id_inputs: Vec<ColumnId>,
}

/// What a stored spec may hold: [`LayoutSpec`] plus the legacy `mode` key, read and dropped (PD14).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LayoutSpecStored {
    table: TableId,
    revision: Revision,
    #[serde(default, rename = "mode")]
    _legacy_mode: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    stream: StreamKind,
    columns: Vec<LakeColumn>,
    key: Vec<ColumnId>,
    record_id_inputs: Vec<ColumnId>,
}

impl From<LayoutSpecStored> for LayoutSpec {
    fn from(stored: LayoutSpecStored) -> Self {
        Self {
            table: stored.table,
            revision: stored.revision,
            stream: stored.stream,
            columns: stored.columns,
            key: stored.key,
            record_id_inputs: stored.record_id_inputs,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LayoutError {
    #[error("column {} repeated", .0.get())]
    RepeatedColumn(ColumnId),
    #[error("column {} has inconsistent revisions", .0.get())]
    ColumnRevisions(ColumnId),
    #[error("column {} cannot be a key column", .0.get())]
    KeyColumn(ColumnId),
    #[error("column {} is bytea and cannot be a key column", column.get())]
    ByteaKey { column: ColumnId },
    #[error("record id input {} is not a column", .0.get())]
    RecordIdInput(ColumnId),
}

/// A validated [`LayoutSpec`] with columns sorted by id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "LayoutSpec", into = "LayoutSpec")]
pub struct LakeLayout {
    table: TableId,
    revision: Revision,
    stream: StreamKind,
    columns: Vec<LakeColumn>,
    key: Vec<ColumnId>,
    record_id_inputs: Vec<ColumnId>,
}

const FIRST_REVISION: Revision = Revision(NonZeroU32::MIN);

impl LakeLayout {
    /// First failure wins: columns, key ids, identity inputs (program § 1.2).
    pub fn new(spec: LayoutSpec) -> Result<Self, LayoutError> {
        let LayoutSpec {
            table,
            revision,
            stream,
            mut columns,
            key,
            record_id_inputs,
        } = spec;
        columns.sort_by_key(|c| c.id);
        for (i, c) in columns.iter().enumerate() {
            if i > 0 && columns[i - 1].id == c.id {
                return Err(LayoutError::RepeatedColumn(c.id));
            }
            let bad_drop = c
                .dropped_in
                .is_some_and(|d| d <= c.added_in || d > revision);
            if c.added_in > revision || bad_drop {
                return Err(LayoutError::ColumnRevisions(c.id));
            }
        }
        let find = |id: ColumnId| columns.binary_search_by_key(&id, |c| c.id).ok();
        for (i, &id) in key.iter().enumerate() {
            if key[..i].contains(&id) {
                return Err(LayoutError::KeyColumn(id));
            }
            let Some(column) = find(id).map(|n| &columns[n]) else {
                return Err(LayoutError::KeyColumn(id));
            };
            if column.ty == LakeType::Bytea {
                return Err(LayoutError::ByteaKey { column: id });
            }
            if column.dropped_in.is_some()
                || column.ty == LakeType::DoublePrecision
                || column.nullable
                || column.added_in != FIRST_REVISION
            {
                return Err(LayoutError::KeyColumn(id));
            }
        }
        let layout = Self {
            table,
            revision,
            stream,
            columns,
            key,
            record_id_inputs,
        };
        if layout.identity() == Identity::RecordId
            && let Some(&id) = layout
                .record_id_inputs
                .iter()
                .find(|&&id| layout.column(id).is_none())
        {
            return Err(LayoutError::RecordIdInput(id));
        }
        Ok(layout)
    }

    pub fn table(&self) -> TableId {
        self.table
    }
    pub fn revision(&self) -> Revision {
        self.revision
    }
    pub fn identity(&self) -> Identity {
        match (self.key.is_empty(), self.stream) {
            (false, _) => Identity::Key,
            (true, StreamKind::TableApi) => Identity::RecordId,
            (true, StreamKind::Cdc) => Identity::Position,
        }
    }
    pub fn stream(&self) -> StreamKind {
        self.stream
    }
    pub fn key(&self) -> &[ColumnId] {
        &self.key
    }

    pub(crate) fn columns(&self) -> &[LakeColumn] {
        &self.columns
    }

    pub(crate) fn record_id_inputs(&self) -> &[ColumnId] {
        &self.record_id_inputs
    }

    pub(crate) fn column(&self, id: ColumnId) -> Option<&LakeColumn> {
        self.columns
            .binary_search_by_key(&id, |column| column.id)
            .ok()
            .map(|index| &self.columns[index])
    }
}

impl LakeColumn {
    pub(crate) fn is_live(&self, revision: Revision) -> bool {
        self.added_in <= revision && self.dropped_in.is_none_or(|dropped| dropped > revision)
    }
}

impl TryFrom<LayoutSpec> for LakeLayout {
    type Error = LayoutError;

    fn try_from(spec: LayoutSpec) -> Result<Self, Self::Error> {
        Self::new(spec)
    }
}

impl From<LakeLayout> for LayoutSpec {
    fn from(layout: LakeLayout) -> Self {
        Self {
            table: layout.table,
            revision: layout.revision,
            stream: layout.stream,
            columns: layout.columns,
            key: layout.key,
            record_id_inputs: layout.record_id_inputs,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn spec() -> LayoutSpec {
        LayoutSpec {
            table: TableId([7; 16]),
            revision: rev(3),
            stream: StreamKind::TableApi,
            columns: vec![col(2, LakeType::Varchar), col(1, LakeType::Bigint)],
            key: vec![cid(1)],
            record_id_inputs: vec![],
        }
    }
    fn err(f: impl FnOnce(&mut LayoutSpec)) -> LayoutError {
        let mut s = spec();
        f(&mut s);
        LakeLayout::new(s).unwrap_err()
    }

    #[test]
    fn ids_are_non_zero() {
        assert!(ColumnId::new(0).is_none() && Revision::new(0).is_none());
        for n in [1, u32::MAX] {
            assert_eq!(ColumnId::new(n).unwrap().get(), n);
            assert_eq!(Revision::new(n).unwrap().get(), n);
        }
    }

    #[test]
    fn baseline_builds_and_sorts() {
        let l = LakeLayout::new(spec()).unwrap();
        assert_eq!(l.columns[0].id, cid(1));
        assert_eq!(
            (l.table(), l.revision(), l.identity(), l.key()),
            (TableId([7; 16]), rev(3), Identity::Key, &[cid(1)][..])
        );
    }

    #[test]
    fn column_faults() {
        assert_eq!(
            err(|s| s.columns.push(col(2, LakeType::Bigint))),
            LayoutError::RepeatedColumn(cid(2))
        );
        assert_eq!(
            err(|s| s.columns[0].added_in = rev(4)),
            LayoutError::ColumnRevisions(cid(2))
        );
        assert_eq!(
            err(|s| s.columns[0].dropped_in = Some(rev(1))),
            LayoutError::ColumnRevisions(cid(2))
        );
        assert_eq!(
            err(|s| s.columns[0].dropped_in = Some(rev(4))),
            LayoutError::ColumnRevisions(cid(2))
        );
        let mut s = spec();
        s.columns[0].dropped_in = Some(rev(3));
        s.columns[0].added_in = rev(2);
        assert!(LakeLayout::new(s).is_ok());
    }

    #[test]
    fn keyless_identity_follows_stream_and_key() {
        let identity = |stream, keyless: bool| {
            let mut s = spec();
            s.stream = stream;
            if keyless {
                s.key.clear();
            }
            LakeLayout::new(s).unwrap().identity()
        };
        assert_eq!(identity(StreamKind::TableApi, false), Identity::Key);
        assert_eq!(identity(StreamKind::Cdc, false), Identity::Key);
        assert_eq!(identity(StreamKind::TableApi, true), Identity::RecordId);
        assert_eq!(identity(StreamKind::Cdc, true), Identity::Position);
    }

    #[test]
    fn key_faults() {
        let k = |id| LayoutError::KeyColumn(cid(id));
        assert_eq!(err(|s| s.key = vec![cid(9)]), k(9));
        assert_eq!(err(|s| s.key = vec![cid(1), cid(1)]), k(1));
        assert_eq!(err(|s| s.columns[1].dropped_in = Some(rev(2))), k(1));
        assert_eq!(err(|s| s.columns[1].ty = LakeType::DoublePrecision), k(1));
        assert_eq!(err(|s| s.columns[1].nullable = true), k(1));
        assert_eq!(err(|s| s.columns[1].added_in = rev(2)), k(1));
    }

    #[test]
    fn keyless_record_id_input_fault_only_for_record_id_identity() {
        let with = |stream, keyless: bool| {
            let mut s = spec();
            s.record_id_inputs = vec![cid(9)];
            s.stream = stream;
            if keyless {
                s.key.clear();
            }
            LakeLayout::new(s)
        };
        assert!(with(StreamKind::TableApi, false).is_ok());
        assert!(with(StreamKind::Cdc, true).is_ok());
        assert_eq!(
            with(StreamKind::TableApi, true).unwrap_err(),
            LayoutError::RecordIdInput(cid(9))
        );
    }

    #[test]
    fn precedence() {
        assert_eq!(
            err(|s| {
                s.columns.push(col(1, LakeType::Bigint));
                s.key.clear();
            }),
            LayoutError::RepeatedColumn(cid(1))
        );
        let mut u = spec();
        u.columns[1].nullable = true;
        u.record_id_inputs = vec![cid(9)];
        assert_eq!(
            LakeLayout::new(u).unwrap_err(),
            LayoutError::KeyColumn(cid(1))
        );
    }

    #[test]
    fn layout_spec_json_round_trips_to_equal_layout() {
        let expected = LakeLayout::new(spec()).unwrap();
        let from_spec: LakeLayout =
            serde_json::from_str(&serde_json::to_string(&spec()).unwrap()).unwrap();
        let from_layout: LakeLayout =
            serde_json::from_str(&serde_json::to_string(&expected).unwrap()).unwrap();
        assert_eq!(from_spec, expected);
        assert_eq!(from_layout, expected);
    }

    #[test]
    fn layout_json_nullable_key_fails_with_layout_error_text() {
        let mut s = spec();
        s.columns
            .iter_mut()
            .find(|c| c.id == cid(1))
            .unwrap()
            .nullable = true;
        let json = serde_json::to_string(&s).unwrap();
        let err = serde_json::from_str::<LakeLayout>(&json).unwrap_err();
        let text = LayoutError::KeyColumn(cid(1)).to_string();
        assert!(
            err.to_string().contains(&text),
            "serde error {err} lacks {text}"
        );
    }

    #[test]
    fn layout_json_without_stream_is_table_api() {
        let mut value = serde_json::to_value(spec()).unwrap();
        value.as_object_mut().unwrap().remove("stream");
        let layout: LakeLayout = serde_json::from_value(value).unwrap();
        assert_eq!(layout.stream(), StreamKind::TableApi);
    }

    #[test]
    fn keyless_stored_spec_with_legacy_mode_decodes_and_drops_it() {
        let mut value = serde_json::to_value(spec()).unwrap();
        assert!(value.get("mode").is_none());
        value
            .as_object_mut()
            .unwrap()
            .insert("mode".into(), serde_json::json!("upsert"));
        let layout: LakeLayout = serde_json::from_value(value).unwrap();
        assert_eq!(layout, LakeLayout::new(spec()).unwrap());
        assert!(!serde_json::to_string(&layout).unwrap().contains("\"mode\""));
    }

    #[test]
    fn layout_json_unknown_field_is_refused() {
        let mut value = serde_json::to_value(spec()).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .insert("extra".into(), serde_json::json!(true));
        assert!(serde_json::from_value::<LakeLayout>(value).is_err());
    }
}
