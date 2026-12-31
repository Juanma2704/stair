// SPDX-License-Identifier: Apache-2.0
//! The table shape module (P12.37 D-IC13): the only code that builds an
//! Iceberg schema or partition spec.
//!
//! A field's name is `c<id>`, the only link to a catalog column. Iceberg field
//! ids are the catalog's to assign and no code reads one back, so a column
//! dropped and added again gets a new name and a new field.

use std::collections::BTreeSet;

use iceberg::spec::{
    NestedField, NestedFieldRef, NullOrder, PrimitiveType, Schema, SortDirection, SortField,
    SortOrder, Transform, Type, UnboundPartitionSpec,
};
use stair_codec::{ColumnId, Identity, LakeColumn, LakeLayout, LakeType, LayoutSpec};

/// Buckets for a non-timestamp partition column (**UNVERIFIED**, D-IC9).
const LAKE_BUCKETS: u32 = 16;

pub(crate) struct TableShape {
    pub schema: Schema,
    pub partition: UnboundPartitionSpec,
    /// The key columns, ascending, nulls first (D-IC9); `None` for an append-only table.
    pub sort_order: Option<SortOrder>,
}

pub(crate) enum SchemaChange {
    None,
    Update {
        add: Vec<(String, Type)>,
        drop: Vec<String>,
    },
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ShapeError {
    #[error("partition column {0} is not a live column")]
    UnknownPartitionColumn(u32),
    #[error("column {0} cannot partition a lake table")]
    PartitionType(u32),
    #[error("the partition column {0} is dropped from the layout")]
    PartitionDropped(u32),
    #[error("the layout does not form an Iceberg schema")]
    Invalid,
}

fn iceberg_type(ty: LakeType) -> Type {
    Type::Primitive(match ty {
        LakeType::Integer => PrimitiveType::Int,
        LakeType::Bigint => PrimitiveType::Long,
        LakeType::DoublePrecision => PrimitiveType::Double,
        LakeType::Boolean => PrimitiveType::Boolean,
        LakeType::Timestamp => PrimitiveType::Timestamp,
        LakeType::Timestamptz => PrimitiveType::Timestamptz,
        LakeType::Varchar | LakeType::Text => PrimitiveType::String,
        LakeType::Bytea => PrimitiveType::Binary,
    })
}

/// The layout carries ids and types, not names (see ticket 1 Choices).
pub fn field_name(id: ColumnId) -> String {
    format!("c{}", id.get())
}

/// Columns live at the layout's revision.
fn live_columns(layout: &LakeLayout) -> Vec<LakeColumn> {
    let spec = LayoutSpec::from(layout.clone());
    let revision = spec.revision;
    spec.columns
        .into_iter()
        .filter(|c| c.added_in <= revision && c.dropped_in.is_none_or(|dropped| dropped > revision))
        .collect()
}

/// The inverse of [`field_name`]; `None` for a name this module did not write.
pub(crate) fn column_of(name: &str) -> Option<ColumnId> {
    name.strip_prefix('c')?.parse().ok().and_then(ColumnId::new)
}

/// A provisional field id: the fork reassigns ids at create and remaps the spec.
fn provisional_field(position: usize, column: &LakeColumn) -> NestedFieldRef {
    let id = i32::try_from(position + 1).unwrap_or(i32::MAX);
    NestedField::optional(id, field_name(column.id), iceberg_type(column.ty)).into()
}

/// The partition transform of a non-key column, and its name suffix; `None` for a type that
/// cannot partition.
fn transform(ty: LakeType) -> Option<(Transform, &'static str)> {
    match ty {
        LakeType::Timestamp | LakeType::Timestamptz => Some((Transform::Day, "day")),
        LakeType::Integer | LakeType::Bigint | LakeType::Varchar | LakeType::Text => {
            Some((Transform::Bucket(LAKE_BUCKETS), "bucket"))
        }
        LakeType::Boolean | LakeType::DoublePrecision | LakeType::Bytea => None,
    }
}

fn is_time(ty: LakeType) -> bool {
    matches!(ty, LakeType::Timestamp | LakeType::Timestamptz)
}

/// The provisional field id of the column at `position` in `columns`.
fn source_id(position: usize) -> Result<i32, ShapeError> {
    i32::try_from(position + 1).map_err(|_| ShapeError::Invalid)
}

/// The partition fields of a keyed table (D-IC9): `bucket` on the first key column that is not
/// `boolean`, then `day` on the declared time column. A declared key column adds nothing.
fn keyed_partition(
    layout: &LakeLayout,
    columns: &[LakeColumn],
    partition: Option<ColumnId>,
) -> Result<Vec<(i32, String, Transform)>, ShapeError> {
    let position_of = |id: ColumnId| columns.iter().position(|c| c.id == id);
    let mut fields = Vec::new();
    let bucketed = layout
        .key()
        .iter()
        .find_map(|&id| position_of(id).filter(|&at| columns[at].ty != LakeType::Boolean));
    if let Some(at) = bucketed {
        let name = format!("{}_bucket", field_name(columns[at].id));
        fields.push((source_id(at)?, name, Transform::Bucket(LAKE_BUCKETS)));
    }
    let Some(id) = partition else {
        return Ok(fields);
    };
    let at = position_of(id).ok_or(ShapeError::UnknownPartitionColumn(id.get()))?;
    if layout.key().contains(&id) {
        return Ok(fields);
    }
    if !is_time(columns[at].ty) {
        return Err(ShapeError::PartitionType(id.get()));
    }
    fields.push((
        source_id(at)?,
        format!("{}_day", field_name(id)),
        Transform::Day,
    ));
    Ok(fields)
}

fn appended_partition(
    columns: &[LakeColumn],
    partition: Option<ColumnId>,
) -> Result<Vec<(i32, String, Transform)>, ShapeError> {
    let Some(id) = partition else {
        return Ok(Vec::new());
    };
    let at = columns
        .iter()
        .position(|c| c.id == id)
        .ok_or(ShapeError::UnknownPartitionColumn(id.get()))?;
    let (transform, label) =
        transform(columns[at].ty).ok_or(ShapeError::PartitionType(id.get()))?;
    Ok(vec![(
        source_id(at)?,
        format!("{}_{label}", field_name(id)),
        transform,
    )])
}

pub(crate) fn table_shape(
    layout: &LakeLayout,
    partition: Option<ColumnId>,
) -> Result<TableShape, ShapeError> {
    let columns = live_columns(layout);
    let schema = Schema::builder()
        .with_fields(
            columns
                .iter()
                .enumerate()
                .map(|(position, column)| provisional_field(position, column)),
        )
        .build()
        .map_err(|_| ShapeError::Invalid)?;
    let keyed = layout.identity() == Identity::Key;
    let fields = if keyed {
        keyed_partition(layout, &columns, partition)?
    } else {
        appended_partition(&columns, partition)?
    };
    let mut spec = UnboundPartitionSpec::builder();
    for (source, name, transform) in fields {
        spec = spec
            .add_partition_field(source, name, transform)
            .map_err(|_| ShapeError::Invalid)?;
    }
    let sort_order = keyed
        .then(|| {
            let sorted = layout.key().iter().map(|&id| {
                let at = columns
                    .iter()
                    .position(|c| c.id == id)
                    .ok_or(ShapeError::Invalid)?;
                Ok::<_, ShapeError>(SortField {
                    source_id: source_id(at)?,
                    transform: Transform::Identity,
                    direction: SortDirection::Ascending,
                    null_order: NullOrder::First,
                })
            });
            let fields = sorted.collect::<Result<Vec<_>, _>>()?;
            SortOrder::builder()
                .with_fields(fields)
                .build(&schema)
                .map_err(|_| ShapeError::Invalid)
        })
        .transpose()?;
    Ok(TableShape {
        schema,
        partition: spec.build(),
        sort_order,
    })
}

/// Diffs by field name: a live column whose `c<id>` is absent from `current` is
/// added; a field whose name no live column has is dropped. Dropping the
/// partition column is refused (the table's spec still names it).
pub(crate) fn schema_change(
    layout: &LakeLayout,
    current: &Schema,
    partition: Option<ColumnId>,
) -> Result<SchemaChange, ShapeError> {
    let columns = live_columns(layout);
    let wanted: BTreeSet<String> = columns.iter().map(|c| field_name(c.id)).collect();
    let have: BTreeSet<&str> = current
        .as_struct()
        .fields()
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    if let Some(id) = partition
        && !wanted.contains(&field_name(id))
    {
        return Err(ShapeError::PartitionDropped(id.get()));
    }
    let add: Vec<(String, Type)> = columns
        .iter()
        .filter(|c| !have.contains(field_name(c.id).as_str()))
        .map(|c| (field_name(c.id), iceberg_type(c.ty)))
        .collect();
    let drop: Vec<String> = have
        .iter()
        .filter(|name| !wanted.contains(**name))
        .map(|name| (*name).to_owned())
        .collect();
    if add.is_empty() && drop.is_empty() {
        return Ok(SchemaChange::None);
    }
    Ok(SchemaChange::Update { add, drop })
}
