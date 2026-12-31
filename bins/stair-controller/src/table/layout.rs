// SPDX-License-Identifier: Apache-2.0
//! The `FrozenSchema` to `LakeLayout` map (D-RW5; codec program § 8, controller map).
//!
//! The one place a catalog schema becomes the codec's layout. Rows are checked
//! top to bottom; the first failure wins, then `LakeLayout::new`'s own error.

use stair_catalog::{ColumnId, ColumnLabel, FrozenColumn, FrozenSchema};
use stair_codec::{
    ColumnId as LakeId, LakeColumn, LakeLayout, LakeType, LayoutError, LayoutSpec, Revision,
    StreamKind, TableId,
};

/// Why a table's schema cannot be a Lake binding.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum LayoutRefusal {
    #[error("schema revision is zero")]
    ZeroRevision,
    #[error("a column id is zero")]
    ZeroColumnId,
    #[error("column `{}` has a type outside format 1", .column.0)]
    TypeNotInFormat1 { column: ColumnLabel },
    #[error("column `{}` was widened or retyped", .column.0)]
    Widened { column: ColumnLabel },
    #[error("upsert list differs from the key")]
    DistinctUpsert,
    #[error("{0}")]
    Layout(LayoutError),
}

fn lake_id(id: ColumnId) -> Result<LakeId, LayoutRefusal> {
    LakeId::new(id.0).ok_or(LayoutRefusal::ZeroColumnId)
}

fn lake_ids(ids: &[ColumnId]) -> Result<Vec<LakeId>, LayoutRefusal> {
    ids.iter().map(|&id| lake_id(id)).collect()
}

/// The layout of `schema`, or the first refusal row it meets.
pub(crate) fn lake_layout(schema: &FrozenSchema) -> Result<LakeLayout, LayoutRefusal> {
    layout_of(schema, StreamKind::TableApi)
}

/// The layout of an Operational table's CDC stream and mirror (P12.38 PD6).
pub(crate) fn cdc_layout(schema: &FrozenSchema) -> Result<LakeLayout, LayoutRefusal> {
    layout_of(schema, StreamKind::Cdc)
}

fn layout_of(schema: &FrozenSchema, stream: StreamKind) -> Result<LakeLayout, LayoutRefusal> {
    let revision =
        Revision::new(schema.schema_version.0.get()).ok_or(LayoutRefusal::ZeroRevision)?;
    let key = lake_ids(&schema.table.key)?;
    lake_ids(&schema.table.upsert)?;
    let record_id_inputs = lake_ids(&schema.table.record_id_inputs)?;
    let ids = schema
        .columns
        .iter()
        .map(|c| lake_id(c.id))
        .collect::<Result<Vec<_>, _>>()?;

    // A column dropped at or before the revision with a type format 1 lacks
    // carries no cell in any format-1 record: it is left out, not refused.
    let kept: Vec<(&FrozenColumn, LakeId, Option<LakeType>)> = schema
        .columns
        .iter()
        .zip(ids)
        .map(|(c, id)| (c, id, crate::column_types::lake(c.ty)))
        .filter(|(c, _, ty)| {
            ty.is_some()
                || c.dropped_in
                    .is_none_or(|dropped| dropped > schema.schema_version)
        })
        .collect();
    if let Some((c, ..)) = kept.iter().find(|(.., ty)| ty.is_none()) {
        return Err(LayoutRefusal::TypeNotInFormat1 {
            column: c.name.clone(),
        });
    }
    if let Some((c, ..)) = kept
        .iter()
        .find(|(c, ..)| !c.type_history.is_empty() || c.retyped_from.is_some())
    {
        return Err(LayoutRefusal::Widened {
            column: c.name.clone(),
        });
    }
    if !schema.table.upsert.is_empty() && schema.table.upsert != schema.table.key {
        return Err(LayoutRefusal::DistinctUpsert);
    }

    let rev = |v: stair_catalog::SchemaVersion| {
        Revision::new(v.0.get()).ok_or(LayoutRefusal::ZeroRevision)
    };
    let columns = kept
        .into_iter()
        .map(|(c, id, ty)| {
            let ty = ty.ok_or_else(|| LayoutRefusal::TypeNotInFormat1 {
                column: c.name.clone(),
            })?;
            Ok(LakeColumn {
                id,
                ty,
                nullable: c.nullable,
                added_in: rev(c.added_in)?,
                dropped_in: c.dropped_in.map(rev).transpose()?,
            })
        })
        .collect::<Result<_, LayoutRefusal>>()?;
    LakeLayout::new(LayoutSpec {
        table: TableId(*schema.table_id.0.as_bytes()),
        revision,
        stream,
        columns,
        key,
        record_id_inputs,
    })
    .map_err(LayoutRefusal::Layout)
}
