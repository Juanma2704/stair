// SPDX-License-Identifier: Apache-2.0
//! Table metadata observation. Behind `feature = "iceberg"`.
//!
//! Reads the current snapshot's manifest list through the table's own
//! [`FileIO`](iceberg::io::FileIO). Never opens a Parquet file.

use std::time::Duration;

use chrono::Utc;
use iceberg::spec::{DataContentType, ManifestList, TableMetadata};
use iceberg::table::Table;

use super::error::IcebergError;

/// Metadata-only layout of the current snapshot. No Parquet is opened.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TableLayoutStats {
    /// Live data files in the current snapshot.
    pub data_file_count: u64,
    /// Live equality/position delete files in the current snapshot.
    pub delete_file_count: u64,
    /// Live data files strictly smaller than the caller's threshold.
    pub small_file_count: u64,
    /// Mean live data-file size in bytes. Zero when there are no data files.
    pub avg_file_size_bytes: u64,
    /// Snapshots listed in table metadata. No I/O.
    pub snapshot_count: usize,
    /// Age of the oldest metadata snapshot. `None` when the table has none.
    pub oldest_snapshot_age: Option<Duration>,
    /// Length of `table.metadata().metadata_log()`. No I/O.
    pub metadata_log_entries: usize,
}

/// One walk of the current snapshot's manifest list. Snapshot count, oldest
/// snapshot age, and metadata-log length come from `table.metadata()` with no
/// I/O. `small_file_threshold` is a caller parameter, never a table property.
///
/// An empty table (no current snapshot) returns a zeroed file stats value. It
/// is never [`Err`] for emptiness. `oldest_snapshot_age` still comes from
/// metadata if any snapshots exist.
///
/// # Errors
///
/// Classified [`IcebergError`] if a manifest list or manifest cannot be read.
pub async fn layout_stats(
    table: &Table,
    small_file_threshold: u64,
) -> Result<TableLayoutStats, IcebergError> {
    let metadata = table.metadata();
    let snapshot_count = metadata.snapshots().len();
    let oldest_snapshot_age = age_of_oldest_snapshot(metadata);
    let metadata_log_entries = metadata.metadata_log().len();

    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(TableLayoutStats {
            data_file_count: 0,
            delete_file_count: 0,
            small_file_count: 0,
            avg_file_size_bytes: 0,
            snapshot_count,
            oldest_snapshot_age,
            metadata_log_entries,
        });
    };

    let bytes = table
        .file_io()
        .new_input(snapshot.manifest_list())?
        .read()
        .await?;
    let manifest_list =
        ManifestList::parse_with_version(&bytes, table.metadata().format_version())?;

    let mut data_file_count = 0_u64;
    let mut delete_file_count = 0_u64;
    let mut small_file_count = 0_u64;
    let mut total_size = 0_u64;

    for file in manifest_list.entries() {
        let manifest = file.load_manifest(table.file_io()).await?;
        for entry in manifest.entries() {
            if !entry.is_alive() {
                continue;
            }
            let data_file = entry.data_file();
            match data_file.content_type() {
                DataContentType::Data => {
                    data_file_count += 1;
                    let size = data_file.file_size_in_bytes();
                    total_size += size;
                    if size < small_file_threshold {
                        small_file_count += 1;
                    }
                }
                DataContentType::EqualityDeletes | DataContentType::PositionDeletes => {
                    delete_file_count += 1;
                }
            }
        }
    }

    let avg_file_size_bytes = total_size.checked_div(data_file_count).unwrap_or(0);

    Ok(TableLayoutStats {
        data_file_count,
        delete_file_count,
        small_file_count,
        avg_file_size_bytes,
        snapshot_count,
        oldest_snapshot_age,
        metadata_log_entries,
    })
}

fn age_of_oldest_snapshot(metadata: &TableMetadata) -> Option<Duration> {
    let oldest_ms = metadata.snapshots().map(|s| s.timestamp_ms()).min()?;
    let age_ms = Utc::now().timestamp_millis().saturating_sub(oldest_ms);
    u64::try_from(age_ms).ok().map(Duration::from_millis)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::io::FileIO;
    use iceberg::spec::{
        DataFileBuilder, DataFileFormat, Literal, MAIN_BRANCH, ManifestListWriter,
        ManifestWriterBuilder, NestedField, Operation, PrimitiveType, Schema, Snapshot,
        SnapshotReference, SnapshotRetention, Struct, Summary, TableMetadata, TableMetadataBuilder,
        Transform, Type, UnboundPartitionSpec,
    };
    use iceberg::{Runtime, TableCreation, TableIdent};

    use super::*;

    const SNAPSHOT_ID: i64 = 1;

    fn schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema")
    }

    fn empty_metadata() -> TableMetadata {
        let creation = TableCreation::builder()
            .name("t".to_owned())
            .location("memory://warehouse/t".to_owned())
            .schema(schema())
            .build();
        TableMetadataBuilder::from_table_creation(creation)
            .expect("from_table_creation")
            .build()
            .expect("metadata")
            .metadata
    }

    fn partitioned_metadata() -> TableMetadata {
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(1, "id", Transform::Identity)
            .expect("partition field")
            .build();
        let creation = TableCreation::builder()
            .name("t".to_owned())
            .location("memory://warehouse/t".to_owned())
            .schema(schema())
            .partition_spec(spec)
            .build();
        TableMetadataBuilder::from_table_creation(creation)
            .expect("from_table_creation")
            .build()
            .expect("metadata")
            .metadata
    }

    fn table_from(metadata: TableMetadata, file_io: FileIO) -> Table {
        Table::builder()
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "t"]).expect("ident"))
            .file_io(file_io)
            .runtime(Runtime::try_current().expect("tokio test runtime"))
            .readonly(true)
            .build()
            .expect("table")
    }

    fn snap(id: i64, timestamp_ms: i64, manifest_list: &str) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(id)
            .with_sequence_number(id)
            .with_timestamp_ms(timestamp_ms)
            .with_manifest_list(manifest_list.to_owned())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .build()
    }

    fn data_file(path: &str, size: u64, partition: i64) -> iceberg::spec::DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_owned())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(size)
            .record_count(1)
            .partition(Struct::from_iter([Some(Literal::long(partition))]))
            .build()
            .expect("data file")
    }

    fn delete_file(path: &str) -> iceberg::spec::DataFile {
        DataFileBuilder::default()
            .content(DataContentType::EqualityDeletes)
            .file_path(path.to_owned())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(10)
            .record_count(1)
            .partition(Struct::from_iter([Some(Literal::long(1))]))
            .equality_ids(Some(vec![1]))
            .build()
            .expect("delete file")
    }

    #[tokio::test]
    async fn layout_stats_empty_table_is_zeroed() {
        let table = table_from(empty_metadata(), FileIO::new_with_memory());
        assert!(table.metadata().current_snapshot().is_none());
        let stats = layout_stats(&table, 100)
            .await
            .expect("empty table is never Err");
        assert_eq!(stats.data_file_count, 0);
        assert_eq!(stats.delete_file_count, 0);
        assert_eq!(stats.small_file_count, 0);
        assert_eq!(stats.avg_file_size_bytes, 0);
        assert_eq!(stats.snapshot_count, 0);
        assert_eq!(stats.oldest_snapshot_age, None);
        assert_eq!(stats.metadata_log_entries, 0);
    }

    #[tokio::test]
    async fn layout_stats_empty_table_keeps_snapshot_age_from_metadata() {
        let snapshot = snap(
            1,
            Utc::now().timestamp_millis(),
            "memory://warehouse/t/metadata/snap-1.avro",
        );
        let metadata = empty_metadata()
            .into_builder(None)
            .add_snapshot(snapshot)
            .expect("add_snapshot")
            .build()
            .expect("rebuild")
            .metadata;
        let table = table_from(metadata, FileIO::new_with_memory());
        assert!(table.metadata().current_snapshot().is_none());
        let stats = layout_stats(&table, 100)
            .await
            .expect("empty table is never Err");
        assert_eq!(stats.data_file_count, 0);
        assert_eq!(stats.snapshot_count, 1);
        assert!(stats.oldest_snapshot_age.is_some());
    }

    /// One data manifest with three data files of 99, 100 and 200 bytes over
    /// two partitions, plus a delete manifest. `entry_snapshot_id` is the
    /// snapshot the manifest entries claim added them; table metadata only ever
    /// holds `SNAPSHOT_ID`.
    async fn table_with_data_and_deletes(entry_snapshot_id: i64) -> Table {
        let file_io = FileIO::new_with_memory();
        let metadata = partitioned_metadata();
        let schema = metadata.current_schema().clone();
        let spec = metadata.default_partition_spec().as_ref().clone();

        let data_out = file_io
            .new_output("memory://warehouse/t/metadata/m-data.avro")
            .expect("data output");
        let mut data_writer = ManifestWriterBuilder::new(
            data_out,
            Some(entry_snapshot_id),
            schema.clone(),
            spec.clone(),
        )
        .build_v2_data();
        for (path, size, partition) in [
            ("memory://warehouse/t/data/a-small.parquet", 99, 1),
            ("memory://warehouse/t/data/a-boundary.parquet", 100, 1),
            ("memory://warehouse/t/data/b.parquet", 200, 2),
        ] {
            data_writer
                .add_file(data_file(path, size, partition), SNAPSHOT_ID)
                .expect("add data file");
        }
        let data_manifest = data_writer
            .write_manifest_file()
            .await
            .expect("data manifest");

        let delete_out = file_io
            .new_output("memory://warehouse/t/metadata/m-delete.avro")
            .expect("delete output");
        let mut delete_writer =
            ManifestWriterBuilder::new(delete_out, Some(entry_snapshot_id), schema, spec)
                .build_v2_deletes();
        delete_writer
            .add_file(
                delete_file("memory://warehouse/t/data/eq-delete.parquet"),
                SNAPSHOT_ID,
            )
            .expect("add delete");
        let delete_manifest = delete_writer
            .write_manifest_file()
            .await
            .expect("delete manifest");

        let list_path = "memory://warehouse/t/metadata/snap-1.avro";
        let list_writer = file_io
            .new_output(list_path)
            .expect("list output")
            .writer()
            .await
            .expect("list writer");
        let mut list =
            ManifestListWriter::v2(list_writer, entry_snapshot_id, None, entry_snapshot_id);
        list.add_manifests([data_manifest, delete_manifest].into_iter())
            .expect("add manifests");
        list.close().await.expect("close list");

        let metadata = metadata
            .into_builder(Some(
                "memory://warehouse/t/metadata/v0.metadata.json".to_owned(),
            ))
            .add_snapshot(snap(SNAPSHOT_ID, Utc::now().timestamp_millis(), list_path))
            .expect("add_snapshot")
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(SNAPSHOT_ID, SnapshotRetention::branch(None, None, None)),
            )
            .expect("set_ref")
            .build()
            .expect("current")
            .metadata;
        table_from(metadata, file_io)
    }

    #[tokio::test]
    async fn layout_stats_counts_threshold_and_delete_files() {
        const THRESHOLD: u64 = 100;
        let table = table_with_data_and_deletes(SNAPSHOT_ID).await;

        let stats = layout_stats(&table, THRESHOLD).await.expect("layout_stats");
        assert_eq!(stats.data_file_count, 3);
        assert_eq!(stats.delete_file_count, 1);
        assert_eq!(stats.small_file_count, 1, "size == threshold is not small");
        assert_eq!(stats.avg_file_size_bytes, (99 + 100 + 200) / 3);
        assert_eq!(stats.snapshot_count, 1);
        assert!(stats.oldest_snapshot_age.is_some());
        assert_eq!(stats.metadata_log_entries, 1);
    }
}
