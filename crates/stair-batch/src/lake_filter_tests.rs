// SPDX-License-Identifier: Apache-2.0
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::scalar::ScalarValue;
use futures::TryStreamExt;
use iceberg::arrow::{RecordBatchPartitionSplitter, schema_to_arrow_schema};
use iceberg::expr::{Predicate, Reference};
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{
    DataFileFormat, Datum, NestedField, PrimitiveType, Schema, Transform, Type,
    UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::task_writer::TaskWriter;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};

use super::to_predicate;

fn stored(name: &str) -> Option<String> {
    match name {
        "id" => Some("c1".to_owned()),
        "name" => Some("c2".to_owned()),
        _ => None,
    }
}

fn one(filter: &Expr) -> Option<Predicate> {
    to_predicate(std::slice::from_ref(filter), &stored)
}

fn c1() -> Reference {
    Reference::new("c1")
}

#[test]
fn every_comparison_converts_over_a_stored_name_and_a_typed_datum() {
    let id = col("id");
    assert_eq!(
        one(&id.clone().eq(lit(5i64))),
        Some(c1().equal_to(Datum::long(5)))
    );
    assert_eq!(
        one(&id.clone().not_eq(lit(5i64))),
        Some(c1().not_equal_to(Datum::long(5)))
    );
    assert_eq!(
        one(&id.clone().lt(lit(5i64))),
        Some(c1().less_than(Datum::long(5)))
    );
    assert_eq!(
        one(&id.clone().lt_eq(lit(5i64))),
        Some(c1().less_than_or_equal_to(Datum::long(5)))
    );
    assert_eq!(
        one(&id.clone().gt(lit(5i64))),
        Some(c1().greater_than(Datum::long(5)))
    );
    assert_eq!(
        one(&id.clone().gt_eq(lit(5i64))),
        Some(c1().greater_than_or_equal_to(Datum::long(5)))
    );
    assert_eq!(
        one(&id.clone().in_list(vec![lit(1i64), lit(2i64)], false)),
        Some(c1().is_in([Datum::long(1), Datum::long(2)]))
    );
    assert_eq!(one(&id.clone().is_null()), Some(c1().is_null()));
    assert_eq!(one(&id.is_not_null()), Some(c1().is_not_null()));
}

#[test]
fn a_literal_on_the_left_turns_the_operator_around() {
    assert_eq!(
        one(&lit(5i64).lt(col("id"))),
        Some(c1().greater_than(Datum::long(5)))
    );
}

#[test]
fn every_column_type_gets_its_datum() {
    let literal = |value: ScalarValue| one(&col("id").eq(Expr::Literal(value, None)));
    let eq = |datum| Some(c1().equal_to(datum));
    assert_eq!(literal(ScalarValue::Int32(Some(1))), eq(Datum::int(1)));
    assert_eq!(
        literal(ScalarValue::Float64(Some(1.5))),
        eq(Datum::double(1.5))
    );
    assert_eq!(
        literal(ScalarValue::Boolean(Some(true))),
        eq(Datum::bool(true))
    );
    assert_eq!(
        literal(ScalarValue::Utf8(Some("a".to_owned()))),
        eq(Datum::string("a"))
    );
    assert_eq!(
        literal(ScalarValue::TimestampMicrosecond(Some(9), None)),
        eq(Datum::timestamp_micros(9))
    );
    assert_eq!(
        literal(ScalarValue::TimestampMicrosecond(
            Some(9),
            Some("UTC".into())
        )),
        eq(Datum::timestamptz_micros(9))
    );
    assert_eq!(
        literal(ScalarValue::Int64(None)),
        None,
        "a null literal never converts"
    );
}

#[test]
fn an_unknown_column_or_a_non_literal_value_converts_to_nothing() {
    assert_eq!(one(&col("nope").eq(lit(1i64))), None);
    assert_eq!(one(&col("id").eq(col("name"))), None);
}

#[test]
fn and_keeps_the_side_it_can_convert_and_or_needs_both() {
    let known = col("id").eq(lit(1i64));
    let unknown = col("nope").eq(lit(1i64));

    assert_eq!(
        one(&known.clone().and(unknown.clone())),
        Some(c1().equal_to(Datum::long(1)))
    );
    assert_eq!(one(&known.clone().or(unknown)), None);
    assert_eq!(
        one(&known.clone().or(col("id").eq(lit(2i64)))),
        Some(
            c1().equal_to(Datum::long(1))
                .or(c1().equal_to(Datum::long(2)))
        )
    );
}

#[test]
fn not_flips_a_leaf_and_refuses_anything_wider() {
    assert_eq!(
        one(&Expr::Not(Box::new(col("id").lt(lit(5i64))))),
        Some(c1().greater_than_or_equal_to(Datum::long(5)))
    );
    assert_eq!(
        one(&Expr::Not(Box::new(col("id").is_null()))),
        Some(c1().is_not_null())
    );
    let wide = col("id").lt(lit(5i64)).and(col("nope").eq(lit(1i64)));
    assert_eq!(
        one(&Expr::Not(Box::new(wide))),
        None,
        "NOT of a half-converted AND drops rows"
    );
}

// ---- a 16-bucket table: `id = k` plans one bucket's files ----

fn schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "c1", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .expect("schema")
}

/// A committed table of 200 ids spread over more than eight data files.
pub(crate) async fn bucketed_table(dir: &std::path::Path) -> Table {
    bucketed_table_with(dir, Arc::new(LocalFsStorageFactory)).await
}

/// [`bucketed_table`] whose files go through `factory`.
pub(crate) async fn bucketed_table_with(
    dir: &std::path::Path,
    factory: Arc<dyn iceberg::io::StorageFactory>,
) -> Table {
    bucketed_table_of(dir, factory, 200).await
}

/// [`bucketed_table_with`] with the ids `0..rows`.
pub(crate) async fn bucketed_table_of(
    dir: &std::path::Path,
    factory: Arc<dyn iceberg::io::StorageFactory>,
    rows: i64,
) -> Table {
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(factory)
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                format!("file://{}", dir.display()),
            )]),
        )
        .await
        .expect("catalog");
    let ns = NamespaceIdent::new("ns".to_owned());
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("namespace");
    let creation = TableCreation::builder()
        .name("t".to_owned())
        .schema(schema())
        .partition_spec(
            UnboundPartitionSpec::builder()
                .add_partition_field(1, "c1_bucket", Transform::Bucket(16))
                .expect("field")
                .build(),
        )
        .build();
    let table = catalog.create_table(&ns, creation).await.expect("create");
    let metadata = table.metadata();
    let schema = metadata.current_schema().clone();
    let spec = metadata.default_partition_spec().clone();
    let parquet = ParquetWriterBuilder::from_table_properties(
        &iceberg::spec::TableProperties::try_from(metadata.properties()).expect("props"),
        schema.clone(),
    )
    .expect("parquet");
    let rolling = RollingFileWriterBuilder::new(
        parquet,
        128 * 1024 * 1024,
        table.file_io().clone(),
        DefaultLocationGenerator::new(metadata).expect("locations"),
        DefaultFileNameGenerator::new("part".to_owned(), None, DataFileFormat::Parquet),
    );
    let splitter =
        RecordBatchPartitionSplitter::try_new_with_computed_values(schema.clone(), spec.clone())
            .expect("splitter");
    let mut writer = TaskWriter::new_with_partition_splitter(
        DataFileWriterBuilder::new(rolling),
        true,
        schema,
        spec,
        Some(splitter),
    );
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).expect("arrow"));
    let ids: ArrayRef = Arc::new(Int64Array::from((0..rows).collect::<Vec<i64>>()));
    writer
        .write(RecordBatch::try_new(arrow, vec![ids]).expect("batch"))
        .await
        .expect("write");
    let files = writer.close().await.expect("close");
    assert!(
        files.len() > 8,
        "the keys spread over the 16 buckets: {}",
        files.len()
    );
    let tx = Transaction::new(&table);
    let tx = tx
        .fast_append()
        .add_data_files(files)
        .apply(tx)
        .expect("append");
    tx.commit(&catalog).await.expect("commit")
}

async fn planned(table: &Table, predicate: Option<Predicate>) -> usize {
    let mut scan = table.scan().select_all();
    if let Some(predicate) = predicate {
        scan = scan.with_filter(predicate);
    }
    scan.build()
        .expect("scan")
        .plan_files()
        .await
        .expect("plan")
        .try_collect::<Vec<_>>()
        .await
        .expect("tasks")
        .len()
}

#[tokio::test]
async fn an_equality_on_the_bucketed_key_plans_one_buckets_files() {
    let dir = std::env::temp_dir().join(format!("lake_filter_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let table = bucketed_table(&dir).await;
    let identity = |name: &str| Some(name.replace("id", "c1"));

    let all = planned(&table, None).await;
    let one_key = planned(&table, to_predicate(&[col("id").eq(lit(77i64))], &identity)).await;
    let a_range = planned(&table, to_predicate(&[col("id").gt(lit(-1i64))], &identity)).await;
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(one_key, 1, "one bucket of {all} files");
    assert_eq!(a_range, all, "a range cannot prune by bucket");
}
