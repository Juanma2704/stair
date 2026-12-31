// SPDX-License-Identifier: Apache-2.0
use iceberg::spec::{PrimitiveType, Transform, Type};
use stair_codec::{ColumnId, LakeColumn, LakeLayout, LakeType, LayoutSpec, Revision, TableId};

use super::shape::{SchemaChange, ShapeError, column_of, field_name, schema_change, table_shape};

fn id(n: u32) -> ColumnId {
    ColumnId::new(n).expect("nonzero")
}

fn rev(n: u32) -> Revision {
    Revision::new(n).expect("nonzero")
}

fn column(n: u32, ty: LakeType, added_in: u32, dropped_in: Option<u32>) -> LakeColumn {
    LakeColumn {
        id: id(n),
        ty,
        nullable: true,
        added_in: rev(added_in),
        dropped_in: dropped_in.map(rev),
    }
}

fn layout(revision: u32, columns: Vec<LakeColumn>) -> LakeLayout {
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: rev(revision),
        stream: stair_codec::StreamKind::TableApi,
        columns,
        key: vec![],
        record_id_inputs: vec![],
    })
    .expect("layout")
}

#[test]
fn lake_shape_field_name_is_the_column_id_and_ids_are_provisional() {
    let l = layout(
        1,
        vec![
            column(7, LakeType::Bigint, 1, None),
            column(3, LakeType::Text, 1, None),
            column(12, LakeType::Boolean, 1, None),
        ],
    );
    let shape = table_shape(&l, None).expect("shape");
    let fields: Vec<(i32, &str)> = shape
        .schema
        .as_struct()
        .fields()
        .iter()
        .map(|f| (f.id, f.name.as_str()))
        .collect();
    assert_eq!(fields, [(1, "c3"), (2, "c7"), (3, "c12")]);
    assert_eq!(column_of(&field_name(id(12))), Some(id(12)));
    for foreign in ["", "c", "c0", "x7", "c7x", "C7"] {
        assert_eq!(column_of(foreign), None, "{foreign}");
    }
}

#[test]
fn lake_shape_maps_the_nine_types_and_every_field_is_optional() {
    let types = [
        (LakeType::Integer, PrimitiveType::Int),
        (LakeType::Bigint, PrimitiveType::Long),
        (LakeType::DoublePrecision, PrimitiveType::Double),
        (LakeType::Boolean, PrimitiveType::Boolean),
        (LakeType::Timestamp, PrimitiveType::Timestamp),
        (LakeType::Timestamptz, PrimitiveType::Timestamptz),
        (LakeType::Varchar, PrimitiveType::String),
        (LakeType::Text, PrimitiveType::String),
        (LakeType::Bytea, PrimitiveType::Binary),
    ];
    let columns = types
        .iter()
        .zip(1_u32..)
        .map(|((ty, _), n)| column(n, *ty, 1, None))
        .collect();
    let shape = table_shape(&layout(1, columns), None).expect("shape");
    for ((_, expected), n) in types.iter().zip(1_i32..) {
        let field = shape.schema.field_by_name(&format!("c{n}")).expect("field");
        assert_eq!(*field.field_type, Type::Primitive(expected.clone()));
        assert!(!field.required, "every field is optional");
    }
}

#[test]
fn lake_shape_only_live_columns_are_mapped() {
    let l = layout(
        3,
        vec![
            column(1, LakeType::Text, 1, None),
            column(2, LakeType::Text, 1, Some(3)),
            column(3, LakeType::Text, 3, None),
        ],
    );
    let shape = table_shape(&l, None).expect("shape");
    assert!(shape.schema.field_by_name("c1").is_some());
    assert!(
        shape.schema.field_by_name("c2").is_none(),
        "dropped at the revision"
    );
    assert!(shape.schema.field_by_name("c3").is_some());
}

#[test]
fn lake_shape_partition_transform_follows_the_column_type() {
    let l = layout(
        1,
        vec![
            column(1, LakeType::Timestamp, 1, None),
            column(2, LakeType::Timestamptz, 1, None),
            column(3, LakeType::Integer, 1, None),
            column(4, LakeType::Varchar, 1, None),
        ],
    );
    let expect = [
        (1, Transform::Day),
        (2, Transform::Day),
        (3, Transform::Bucket(16)),
        (4, Transform::Bucket(16)),
    ];
    for (n, transform) in expect {
        let shape = table_shape(&l, Some(id(n))).expect("shape");
        let field = &shape.partition.fields()[0];
        assert_eq!(field.source_id, i32::try_from(n).expect("small"));
        assert_eq!(field.transform, transform);
    }
}

#[test]
fn lake_shape_refuses_a_partition_it_cannot_build() {
    let l = layout(
        1,
        vec![
            column(1, LakeType::DoublePrecision, 1, None),
            column(2, LakeType::Bytea, 1, None),
        ],
    );
    for n in [1, 2] {
        assert_eq!(
            table_shape(&l, Some(id(n))).err(),
            Some(ShapeError::PartitionType(n))
        );
    }
    assert_eq!(
        table_shape(&l, Some(id(9))).err(),
        Some(ShapeError::UnknownPartitionColumn(9))
    );
}

#[test]
fn lake_shape_schema_change_adds_new_names_and_drops_absent_ones() {
    let before = layout(
        1,
        vec![
            column(1, LakeType::Text, 1, None),
            column(2, LakeType::Text, 1, None),
        ],
    );
    let current = table_shape(&before, None).expect("shape").schema;
    let after = layout(
        2,
        vec![
            column(1, LakeType::Text, 1, None),
            column(2, LakeType::Text, 1, Some(2)),
            column(5, LakeType::Bigint, 2, None),
        ],
    );
    let SchemaChange::Update { add, drop } = schema_change(&after, &current, None).expect("diff")
    else {
        panic!("expected an update");
    };
    assert_eq!(
        add.iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["c5"]
    );
    assert_eq!(drop, ["c2"]);
    assert!(matches!(
        schema_change(&before, &current, None).expect("same"),
        SchemaChange::None
    ));
}

#[test]
fn lake_shape_a_column_dropped_and_added_again_has_a_new_name() {
    let before = layout(1, vec![column(1, LakeType::Text, 1, None)]);
    let current = table_shape(&before, None).expect("shape").schema;
    let after = layout(
        2,
        vec![
            column(1, LakeType::Text, 1, Some(2)),
            column(2, LakeType::Text, 2, None),
        ],
    );
    let SchemaChange::Update { add, drop } = schema_change(&after, &current, None).expect("diff")
    else {
        panic!("expected an update");
    };
    assert_eq!(
        add.iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["c2"]
    );
    assert_eq!(drop, ["c1"], "the old name is dropped, never reused");
}

#[test]
fn lake_shape_dropping_the_partition_column_is_refused() {
    let before = layout(1, vec![column(1, LakeType::Timestamp, 1, None)]);
    let current = table_shape(&before, Some(id(1))).expect("shape").schema;
    let after = layout(2, vec![column(1, LakeType::Timestamp, 1, Some(2))]);
    assert_eq!(
        schema_change(&after, &current, Some(id(1))).err(),
        Some(ShapeError::PartitionDropped(1))
    );
}

#[test]
fn lake_shape_record_id_is_not_a_field() {
    let l = layout(1, vec![column(1, LakeType::Text, 1, None)]);
    let shape = table_shape(&l, None).expect("shape");
    assert!(
        shape
            .schema
            .as_struct()
            .fields()
            .iter()
            .all(|f| f.name != "_record_id")
    );
}

#[test]
fn lake_shape_schema_change_ignores_iceberg_field_ids() {
    // A table created after a drop: its field ids no longer equal the column ids.
    let current = iceberg::spec::Schema::builder()
        .with_fields([
            iceberg::spec::NestedField::optional(1, "c2", Type::Primitive(PrimitiveType::Long))
                .into(),
            iceberg::spec::NestedField::optional(2, "c5", Type::Primitive(PrimitiveType::String))
                .into(),
        ])
        .build()
        .expect("schema");
    let l = layout(
        3,
        vec![
            column(2, LakeType::Bigint, 1, None),
            column(5, LakeType::Text, 2, None),
            column(6, LakeType::Boolean, 3, None),
        ],
    );
    let SchemaChange::Update { add, drop } = schema_change(&l, &current, None).expect("diff")
    else {
        panic!("expected an update");
    };
    assert_eq!(
        add,
        [("c6".to_owned(), Type::Primitive(PrimitiveType::Boolean))]
    );
    assert!(drop.is_empty());
}
