// SPDX-License-Identifier: Apache-2.0
//! Format-1 canonical encoding (AUTH-18.2): fixed-width big-endian integers,
//! `u32` length prefixes, closed one-byte tags, an explicit option tag, no
//! maps. `columns` and `origin.inputs` are written sorted, so one value has
//! one byte string; `decode` re-encodes and compares.

use std::num::NonZeroU32;

use uuid::Uuid;

use super::{
    ColdProjection, ColumnDecl, ColumnId, ColumnLabel, DeclaredSchema, DefinitionVersion,
    DerivationOrigin, DerivationRoute, Digest, EngineVersion, EvidenceRef, FORMAT_V1, FrozenColumn,
    FrozenSchema, FrozenType, InitialSchema, ParsePresence, PartitionSpec, RowClass,
    SchemaReadError, SchemaRow, SchemaVersion, TableId, TableMeta, TablePlacement,
    TemporalSchemaRef,
};

macro_rules! tagged {
    ($ty:ident { $($variant:ident = $tag:literal),+ $(,)? }) => {
        impl $ty {
            fn tag(self) -> u8 {
                match self { $(Self::$variant => $tag),+ }
            }

            fn from_tag(tag: u8) -> Result<Self, SchemaReadError> {
                match tag {
                    $($tag => Ok(Self::$variant),)+
                    _ => Err(SchemaReadError::UnknownTag),
                }
            }
        }
    };
}

tagged!(FrozenType {
    Integer = 1, Bigint = 2, DoublePrecision = 3, Text = 4, Varchar = 5, Boolean = 6,
    Date = 7, Timestamp = 8, Timestamptz = 9, Interval = 10, Bytea = 11, Jsonb = 12,
});
tagged!(ParsePresence { Optional = 1, Required = 2 });
tagged!(ColdProjection { Mapped = 1, ExcludedNoIcebergType = 2 });
tagged!(RowClass { Append = 1, Keyed = 2 });
tagged!(TablePlacement { HotOnly = 1, Mirrored = 2, ServingAddress = 3, ExportTopic = 4 });
tagged!(DerivationRoute {
    Fixed = 1, ParseDeclared = 2, BatchPlan = 3, RwPlanProbe = 4, Declared = 5,
    ExportProjection = 6, ServingProjection = 7,
});

const NONE: u8 = 0;
const SOME: u8 = 1;
const TEMPORAL_PREVIOUS: u8 = 1;
const TEMPORAL_INITIAL_EMPTY: u8 = 2;
const INITIAL_DECLARED: u8 = 1;

impl FrozenSchema {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_u16(&mut out, FORMAT_V1);
        out.extend_from_slice(self.table_id.0.as_bytes());
        put_u32(&mut out, self.schema_version.0.get());
        put_option(&mut out, self.base_schema_version, |o, v| {
            put_u32(o, v.0.get())
        });
        put_u32(&mut out, self.max_column_id.0);
        let mut columns: Vec<_> = self.columns.iter().collect();
        columns.sort_by_key(|c| c.id);
        put_vec(&mut out, &columns, |o, c| put_column(o, c));
        put_table(&mut out, &self.table);
        put_origin(&mut out, &self.origin);
        out
    }

    /// Checks, in order: the row's format, the digest, the bytes (truncated,
    /// trailing, unknown tag), canonicality, SCH-S1.3 and the row's columns.
    /// Nothing is defaulted or skipped.
    pub fn decode(bytes: &[u8], digest: &Digest, row: &SchemaRow) -> Result<Self, SchemaReadError> {
        if row.format != FORMAT_V1 {
            return Err(SchemaReadError::UnknownFormat);
        }
        if Digest::of(bytes) != *digest {
            return Err(SchemaReadError::DigestMismatch);
        }
        let mut r = Reader(bytes);
        let schema = read_schema(&mut r)?;
        r.finish()?;
        if schema.encode() != bytes {
            return Err(SchemaReadError::NonCanonical);
        }
        schema.check()?;
        let agrees = schema.table_id == row.table_id
            && schema.schema_version == row.schema_version
            && schema.base_schema_version == row.base_schema_version
            && schema.max_column_id == row.max_column_id;
        if !agrees {
            return Err(SchemaReadError::RowMismatch);
        }
        Ok(schema)
    }
}

impl DeclaredSchema {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_u16(&mut out, FORMAT_V1);
        put_vec(&mut out, &self.columns, |o, c| {
            put_bytes(o, c.name.0.as_bytes());
            o.push(c.ty.tag());
            o.push(u8::from(c.nullable));
        });
        out
    }

    /// Same refusal order as [`FrozenSchema::decode`]; the side row's format
    /// column is `format`.
    pub fn decode(format: u16, bytes: &[u8], digest: &Digest) -> Result<Self, SchemaReadError> {
        if format != FORMAT_V1 {
            return Err(SchemaReadError::UnknownFormat);
        }
        if Digest::of(bytes) != *digest {
            return Err(SchemaReadError::DigestMismatch);
        }
        let mut r = Reader(bytes);
        r.format()?;
        let columns = r.vec(|r| {
            Ok(ColumnDecl {
                name: ColumnLabel(r.string()?),
                ty: FrozenType::from_tag(r.u8()?)?,
                nullable: r.bool()?,
            })
        })?;
        r.finish()?;
        let declared = Self { columns };
        declared.check()?;
        Ok(declared)
    }
}

fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_be_bytes());
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_be_bytes());
}

fn put_len(out: &mut Vec<u8>, len: usize) {
    put_u32(
        out,
        u32::try_from(len).expect("payload fields stay far below u32::MAX"),
    );
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

fn put_vec<T>(out: &mut Vec<u8>, items: &[T], put: impl Fn(&mut Vec<u8>, &T)) {
    put_len(out, items.len());
    items.iter().for_each(|item| put(out, item));
}

fn put_option<T>(out: &mut Vec<u8>, value: Option<T>, put: impl FnOnce(&mut Vec<u8>, T)) {
    match value {
        None => out.push(NONE),
        Some(v) => {
            out.push(SOME);
            put(out, v);
        }
    }
}

fn put_column(out: &mut Vec<u8>, c: &FrozenColumn) {
    put_u32(out, c.id.0);
    put_bytes(out, c.name.0.as_bytes());
    out.push(c.ty.tag());
    out.push(u8::from(c.nullable));
    put_option(out, c.parse_presence, |o, p| o.push(p.tag()));
    put_option(out, c.position, put_u16);
    put_u32(out, c.added_in.0.get());
    put_option(out, c.dropped_in, |o, v| put_u32(o, v.0.get()));
    put_option(out, c.retyped_from, |o, id| put_u32(o, id.0));
    put_vec(out, &c.type_history, |o, (v, from, to)| {
        put_u32(o, v.0.get());
        o.push(from.tag());
        o.push(to.tag());
    });
    out.push(c.cold.tag());
}

fn put_ids(out: &mut Vec<u8>, ids: &[ColumnId]) {
    put_vec(out, ids, |o, id| put_u32(o, id.0));
}

fn put_table(out: &mut Vec<u8>, t: &TableMeta) {
    out.push(t.class.tag());
    out.push(t.placement.tag());
    put_ids(out, &t.key);
    put_ids(out, &t.upsert);
    put_ids(out, &t.record_id_inputs);
    put_option(out, t.time_column, |o, id| put_u32(o, id.0));
    put_option(out, t.partition.as_ref(), |o, p| put_bytes(o, &p.0));
}

fn put_origin(out: &mut Vec<u8>, origin: &DerivationOrigin) {
    out.push(origin.route.tag());
    put_option(out, origin.engine.as_ref(), |o, e| {
        put_bytes(o, e.0.as_bytes())
    });
    put_option(out, origin.evidence.as_ref(), |o, e| {
        put_bytes(o, e.0.as_bytes())
    });
    let mut inputs = origin.inputs.clone();
    inputs.sort();
    put_vec(out, &inputs, |o, (lr, v)| {
        o.extend_from_slice(lr.0.as_bytes());
        put_u32(o, v.0.get());
    });
    put_option(out, origin.temporal, |o, t| match t {
        TemporalSchemaRef::Previous { schema_version } => {
            o.push(TEMPORAL_PREVIOUS);
            put_u32(o, schema_version.0.get());
        }
        TemporalSchemaRef::InitialEmpty {
            initial: InitialSchema::Declared { definition_version },
        } => {
            o.push(TEMPORAL_INITIAL_EMPTY);
            o.push(INITIAL_DECLARED);
            put_u32(o, definition_version.0.get());
        }
    });
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], SchemaReadError> {
        let (head, tail) = self
            .0
            .split_at_checked(n)
            .ok_or(SchemaReadError::Truncated)?;
        self.0 = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], SchemaReadError> {
        self.take(N)?
            .try_into()
            .map_err(|_| SchemaReadError::Truncated)
    }

    fn u8(&mut self) -> Result<u8, SchemaReadError> {
        Ok(u8::from_be_bytes(self.array()?))
    }

    fn u16(&mut self) -> Result<u16, SchemaReadError> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32, SchemaReadError> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn non_zero(&mut self) -> Result<NonZeroU32, SchemaReadError> {
        NonZeroU32::new(self.u32()?).ok_or(SchemaReadError::NonCanonical)
    }

    fn version(&mut self) -> Result<SchemaVersion, SchemaReadError> {
        Ok(SchemaVersion(self.non_zero()?))
    }

    fn uuid(&mut self) -> Result<Uuid, SchemaReadError> {
        Ok(Uuid::from_bytes(self.array()?))
    }

    fn bool(&mut self) -> Result<bool, SchemaReadError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(SchemaReadError::UnknownTag),
        }
    }

    fn bytes(&mut self) -> Result<&'a [u8], SchemaReadError> {
        let len = self.u32()? as usize;
        self.take(len)
    }

    fn string(&mut self) -> Result<String, SchemaReadError> {
        let bytes = self.bytes()?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| SchemaReadError::NonCanonical)
    }

    fn format(&mut self) -> Result<(), SchemaReadError> {
        if self.u16()? == FORMAT_V1 {
            Ok(())
        } else {
            Err(SchemaReadError::UnknownFormat)
        }
    }

    fn finish(&self) -> Result<(), SchemaReadError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(SchemaReadError::Trailing)
        }
    }

    fn option<T>(
        &mut self,
        read: impl FnOnce(&mut Self) -> Result<T, SchemaReadError>,
    ) -> Result<Option<T>, SchemaReadError> {
        match self.u8()? {
            NONE => Ok(None),
            SOME => read(self).map(Some),
            _ => Err(SchemaReadError::UnknownTag),
        }
    }

    fn vec<T>(
        &mut self,
        mut read: impl FnMut(&mut Self) -> Result<T, SchemaReadError>,
    ) -> Result<Vec<T>, SchemaReadError> {
        let count = self.u32()?;
        (0..count).map(|_| read(self)).collect()
    }

    fn ids(&mut self) -> Result<Vec<ColumnId>, SchemaReadError> {
        self.vec(|r| Ok(ColumnId(r.u32()?)))
    }
}

fn read_schema(r: &mut Reader) -> Result<FrozenSchema, SchemaReadError> {
    r.format()?;
    Ok(FrozenSchema {
        table_id: TableId(r.uuid()?),
        schema_version: r.version()?,
        base_schema_version: r.option(Reader::version)?,
        max_column_id: ColumnId(r.u32()?),
        columns: r.vec(read_column)?,
        table: read_table(r)?,
        origin: read_origin(r)?,
    })
}

fn read_column(r: &mut Reader) -> Result<FrozenColumn, SchemaReadError> {
    Ok(FrozenColumn {
        id: ColumnId(r.u32()?),
        name: ColumnLabel(r.string()?),
        ty: FrozenType::from_tag(r.u8()?)?,
        nullable: r.bool()?,
        parse_presence: r.option(|r| ParsePresence::from_tag(r.u8()?))?,
        position: r.option(Reader::u16)?,
        added_in: r.version()?,
        dropped_in: r.option(Reader::version)?,
        retyped_from: r.option(|r| Ok(ColumnId(r.u32()?)))?,
        type_history: r.vec(|r| {
            Ok((
                r.version()?,
                FrozenType::from_tag(r.u8()?)?,
                FrozenType::from_tag(r.u8()?)?,
            ))
        })?,
        cold: ColdProjection::from_tag(r.u8()?)?,
    })
}

fn read_table(r: &mut Reader) -> Result<TableMeta, SchemaReadError> {
    Ok(TableMeta {
        class: RowClass::from_tag(r.u8()?)?,
        placement: TablePlacement::from_tag(r.u8()?)?,
        key: r.ids()?,
        upsert: r.ids()?,
        record_id_inputs: r.ids()?,
        time_column: r.option(|r| Ok(ColumnId(r.u32()?)))?,
        partition: r.option(|r| Ok(PartitionSpec(r.bytes()?.to_vec())))?,
    })
}

fn read_origin(r: &mut Reader) -> Result<DerivationOrigin, SchemaReadError> {
    Ok(DerivationOrigin {
        route: DerivationRoute::from_tag(r.u8()?)?,
        engine: r.option(|r| Ok(EngineVersion(r.string()?)))?,
        evidence: r.option(|r| Ok(EvidenceRef(r.string()?)))?,
        inputs: r.vec(|r| Ok((TableId(r.uuid()?), r.version()?)))?,
        temporal: r.option(read_temporal)?,
    })
}

fn read_temporal(r: &mut Reader) -> Result<TemporalSchemaRef, SchemaReadError> {
    match r.u8()? {
        TEMPORAL_PREVIOUS => Ok(TemporalSchemaRef::Previous {
            schema_version: r.version()?,
        }),
        TEMPORAL_INITIAL_EMPTY if r.u8()? == INITIAL_DECLARED => {
            let definition_version = DefinitionVersion(r.non_zero()?);
            Ok(TemporalSchemaRef::InitialEmpty {
                initial: InitialSchema::Declared { definition_version },
            })
        }
        _ => Err(SchemaReadError::UnknownTag),
    }
}

#[cfg(test)]
mod tests {
    use super::super::sample;
    use super::*;

    fn row(schema: &FrozenSchema) -> SchemaRow {
        SchemaRow {
            format: FORMAT_V1,
            table_id: schema.table_id,
            schema_version: schema.schema_version,
            base_schema_version: schema.base_schema_version,
            max_column_id: schema.max_column_id,
        }
    }

    /// Decodes `bytes` with a digest recomputed over them, so a refusal comes
    /// from the decoder and not from the digest check.
    fn decode(bytes: &[u8], row: &SchemaRow) -> Result<FrozenSchema, SchemaReadError> {
        FrozenSchema::decode(bytes, &Digest::of(bytes), row)
    }

    #[test]
    fn a_valid_schema_round_trips_byte_for_byte() {
        let schema = sample();
        let bytes = schema.encode();

        let read = decode(&bytes, &row(&schema)).unwrap();

        assert_eq!(read, schema);
        assert_eq!(read.encode(), bytes);
    }

    #[test]
    fn a_wrong_row_format_or_digest_is_refused() {
        let schema = sample();
        let bytes = schema.encode();
        let mut other = row(&schema);
        other.format = 2;
        assert_eq!(decode(&bytes, &other), Err(SchemaReadError::UnknownFormat));

        let wrong = Digest::of(b"other");
        let got = FrozenSchema::decode(&bytes, &wrong, &row(&schema));
        assert_eq!(got, Err(SchemaReadError::DigestMismatch));
    }

    #[test]
    fn a_payload_format_other_than_one_is_refused() {
        let schema = sample();
        let mut bytes = schema.encode();
        bytes[1] = 2;
        assert_eq!(
            decode(&bytes, &row(&schema)),
            Err(SchemaReadError::UnknownFormat)
        );
    }

    #[test]
    fn an_unknown_type_tag_is_refused() {
        let schema = sample();
        let mut bytes = schema.encode();
        let mut one = Vec::new();
        put_column(&mut one, &schema.columns[0]);
        let at = bytes.windows(one.len()).position(|w| w == one).unwrap();
        let type_tag = at + 4 + 4 + schema.columns[0].name.0.len();
        assert_eq!(bytes[type_tag], FrozenType::Bigint.tag());
        bytes[type_tag] = 13;
        assert_eq!(
            decode(&bytes, &row(&schema)),
            Err(SchemaReadError::UnknownTag)
        );
    }

    #[test]
    fn trailing_and_truncated_bytes_are_refused() {
        let schema = sample();
        let mut longer = schema.encode();
        longer.push(0);
        assert_eq!(
            decode(&longer, &row(&schema)),
            Err(SchemaReadError::Trailing)
        );

        let mut shorter = schema.encode();
        shorter.pop();
        assert_eq!(
            decode(&shorter, &row(&schema)),
            Err(SchemaReadError::Truncated)
        );
    }

    #[test]
    fn a_valid_value_in_a_non_canonical_order_is_refused() {
        let schema = sample();
        let canonical = schema.encode();
        let (mut first, mut second) = (Vec::new(), Vec::new());
        put_column(&mut first, &schema.columns[0]);
        put_column(&mut second, &schema.columns[1]);
        let ordered = [first.clone(), second.clone()].concat();
        let at = canonical
            .windows(ordered.len())
            .position(|w| w == ordered)
            .unwrap();
        let swapped = [second, first].concat();
        let mut bytes = canonical.clone();
        bytes.splice(at..at + ordered.len(), swapped);

        assert_ne!(bytes, canonical);
        assert_eq!(
            decode(&bytes, &row(&schema)),
            Err(SchemaReadError::NonCanonical)
        );
    }

    #[test]
    fn a_payload_that_disagrees_with_its_row_is_refused() {
        let schema = sample();
        let mut other = row(&schema);
        other.max_column_id = ColumnId(4);
        assert_eq!(
            decode(&schema.encode(), &other),
            Err(SchemaReadError::RowMismatch)
        );
    }

    #[test]
    fn a_payload_that_breaks_an_invariant_is_refused() {
        let mut schema = sample();
        schema.columns[2].position = Some(3);
        let got = decode(&schema.encode(), &row(&schema));
        assert_eq!(
            got,
            Err(SchemaReadError::Defect(
                super::super::SchemaDefect::PositionGap
            ))
        );
    }

    fn declared() -> DeclaredSchema {
        let column = |name: &str, ty, nullable| ColumnDecl {
            name: ColumnLabel(name.to_owned()),
            ty,
            nullable,
        };
        DeclaredSchema {
            columns: vec![
                column("b", FrozenType::Text, true),
                column("a", FrozenType::Jsonb, false),
            ],
        }
    }

    fn decode_declared(bytes: &[u8]) -> Result<DeclaredSchema, SchemaReadError> {
        DeclaredSchema::decode(FORMAT_V1, bytes, &Digest::of(bytes))
    }

    #[test]
    fn a_declaration_round_trips_in_authored_order() {
        let declared = declared();
        let bytes = declared.encode();
        assert_eq!(decode_declared(&bytes), Ok(declared));
    }

    #[test]
    fn a_declaration_refuses_each_malformed_shape() {
        let bytes = declared().encode();
        let mut tag = bytes.clone();
        let last_type = tag.len() - 2;
        tag[last_type] = 99;
        let mut format = bytes.clone();
        format[1] = 2;
        let mut duplicate = declared();
        duplicate.columns[1].name = duplicate.columns[0].name.clone();

        assert_eq!(decode_declared(&tag), Err(SchemaReadError::UnknownTag));
        assert_eq!(
            decode_declared(&format),
            Err(SchemaReadError::UnknownFormat)
        );
        assert_eq!(
            decode_declared(&[bytes.as_slice(), &[0]].concat()),
            Err(SchemaReadError::Trailing)
        );
        assert_eq!(
            decode_declared(&bytes[..bytes.len() - 1]),
            Err(SchemaReadError::Truncated)
        );
        assert_eq!(
            decode_declared(&duplicate.encode()),
            Err(SchemaReadError::Defect(
                super::super::SchemaDefect::DuplicateDeclaredName
            ))
        );
        assert_eq!(
            DeclaredSchema::decode(2, &bytes, &Digest::of(&bytes)),
            Err(SchemaReadError::UnknownFormat)
        );
        assert_eq!(
            DeclaredSchema::decode(FORMAT_V1, &bytes, &Digest::of(b"x")),
            Err(SchemaReadError::DigestMismatch)
        );
    }
}
