// SPDX-License-Identifier: Apache-2.0
//! The billed bytes of a table: what the current snapshot's manifests list (P20.1 D9, PD11).
//! The snapshot summary's running total is never read, stair's tables do not keep it.

use std::collections::{HashMap, HashSet};
use std::future::Future;

use ::iceberg::io::FileIO;
use ::iceberg::spec::ManifestFile;
use ::iceberg::table::Table;

use super::IcebergError;

/// Why a table could not be sized.
pub type SizeError = IcebergError;

/// Reads one manifest's size sum; tests count the reads.
pub trait ManifestReader: Send + Sync {
    /// Sum of the file sizes of the manifest's added and existing entries.
    fn live_bytes(
        &self,
        file_io: &FileIO,
        manifest: &ManifestFile,
    ) -> impl Future<Output = Result<u64, SizeError>> + Send;
}

/// Reads manifests through the table's own `FileIO`.
#[derive(Debug, Default)]
pub struct FileManifests;

impl ManifestReader for FileManifests {
    async fn live_bytes(
        &self,
        file_io: &FileIO,
        manifest: &ManifestFile,
    ) -> Result<u64, SizeError> {
        let manifest = manifest.load_manifest(file_io).await?;
        Ok(manifest
            .entries()
            .iter()
            .filter(|entry| entry.is_alive())
            .fold(0, |sum, entry| {
                sum.saturating_add(entry.file_size_in_bytes())
            }))
    }
}

/// Each manifest's sum by path, kept between calls for one table. Manifests are immutable.
#[derive(Debug, Default)]
pub struct ManifestSizes<R = FileManifests> {
    reader: R,
    by_path: HashMap<String, u64>,
}

impl<R> ManifestSizes<R> {
    /// An empty cache over `reader`.
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            by_path: HashMap::new(),
        }
    }
}

/// Data and delete file bytes of the current snapshot; 0 with no snapshot. Only manifests not
/// in `cache` are read, and those no longer listed leave it.
///
/// # Errors
///
/// A [`SizeError`] if the manifest list or a manifest cannot be read.
pub async fn current_bytes<R: ManifestReader>(
    table: &Table,
    cache: &mut ManifestSizes<R>,
) -> Result<u64, SizeError> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        cache.by_path.clear();
        return Ok(0);
    };
    let list = table.manifest_list_reader(snapshot).load().await?;
    let mut total = 0_u64;
    for manifest in list.entries() {
        let bytes = match cache.by_path.get(&manifest.manifest_path) {
            Some(&bytes) => bytes,
            None => {
                let bytes = cache.reader.live_bytes(table.file_io(), manifest).await?;
                cache.by_path.insert(manifest.manifest_path.clone(), bytes);
                bytes
            }
        };
        total = total.saturating_add(bytes);
    }
    let listed: HashSet<&str> = list
        .entries()
        .iter()
        .map(|manifest| manifest.manifest_path.as_str())
        .collect();
    cache
        .by_path
        .retain(|path, _| listed.contains(path.as_str()));
    Ok(total)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use ::iceberg::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, MAIN_BRANCH,
        ManifestListWriter, ManifestWriter, ManifestWriterBuilder, NestedField, Operation,
        PrimitiveType, Schema, Snapshot, SnapshotReference, SnapshotRetention, Struct, Summary,
        TableMetadata, TableMetadataBuilder, Type,
    };
    use ::iceberg::{Runtime, TableCreation, TableIdent};

    use super::*;

    #[derive(Default)]
    struct Counted(AtomicUsize);

    impl ManifestReader for Counted {
        async fn live_bytes(
            &self,
            file_io: &FileIO,
            manifest: &ManifestFile,
        ) -> Result<u64, SizeError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            FileManifests.live_bytes(file_io, manifest).await
        }
    }

    fn metadata() -> TableMetadata {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema");
        let creation = TableCreation::builder()
            .name("t".to_owned())
            .location("memory://warehouse/t".to_owned())
            .schema(schema)
            .build();
        TableMetadataBuilder::from_table_creation(creation)
            .expect("creation")
            .build()
            .expect("metadata")
            .metadata
    }

    fn file(content: DataContentType, name: &str, size: u64) -> DataFile {
        let mut file = DataFileBuilder::default();
        file.content(content)
            .file_path(format!("memory://warehouse/t/data/{name}.parquet"))
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .record_count(1)
            .file_size_in_bytes(size);
        if content == DataContentType::EqualityDeletes {
            file.equality_ids(Some(vec![1]));
        }
        file.build().expect("data file")
    }

    async fn writer(file_io: &FileIO, name: &str, snapshot: i64) -> ManifestWriterBuilder {
        let output = file_io
            .new_output(format!("memory://warehouse/t/metadata/{name}.avro"))
            .expect("output");
        let metadata = metadata();
        ManifestWriterBuilder::new(
            output,
            Some(snapshot),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        )
    }

    /// A manifest of one data file, written by the commit of snapshot `snapshot`.
    async fn data_manifest(file_io: &FileIO, snapshot: i64, size: u64) -> ManifestFile {
        let name = format!("m{snapshot}");
        let mut manifest: ManifestWriter = writer(file_io, &name, snapshot).await.build_v2_data();
        manifest
            .add_file(file(DataContentType::Data, &name, size), snapshot)
            .expect("add");
        manifest.write_manifest_file().await.expect("manifest")
    }

    /// A table whose snapshot `id` lists `manifests`.
    async fn table(file_io: &FileIO, id: i64, manifests: Vec<ManifestFile>) -> Table {
        let list_path = format!("memory://warehouse/t/metadata/snap-{id}.avro");
        let output = file_io
            .new_output(&list_path)
            .expect("list output")
            .writer()
            .await
            .expect("list writer");
        let mut list = ManifestListWriter::v2(output, id, None, id);
        list.add_manifests(manifests.into_iter()).expect("add");
        list.close().await.expect("close");
        let snapshot = Snapshot::builder()
            .with_snapshot_id(id)
            .with_sequence_number(id)
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_manifest_list(list_path)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .build();
        let metadata = metadata()
            .into_builder(None)
            .add_snapshot(snapshot)
            .expect("add snapshot")
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(id, SnapshotRetention::branch(None, None, None)),
            )
            .expect("set ref")
            .build()
            .expect("build")
            .metadata;
        built(metadata, file_io.clone())
    }

    /// The `at`th entry of the manifest list of `table`'s current snapshot.
    async fn listed(table: &Table, at: usize) -> ManifestFile {
        let snapshot = table.metadata().current_snapshot().expect("snapshot");
        let list = table.manifest_list_reader(snapshot).load().await;
        list.expect("list").entries()[at].clone()
    }

    fn built(metadata: TableMetadata, file_io: FileIO) -> Table {
        Table::builder()
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "t"]).expect("ident"))
            .file_io(file_io)
            .runtime(Runtime::try_current().expect("runtime"))
            .readonly(true)
            .build()
            .expect("table")
    }

    #[tokio::test]
    async fn size_is_added_plus_existing_data_and_delete_files_and_no_deleted_entry() {
        let file_io = FileIO::new_with_memory();
        let mut data = writer(&file_io, "data", 1).await.build_v2_data();
        data.add_file(file(DataContentType::Data, "added", 100), 1)
            .expect("added");
        data.add_existing_file(file(DataContentType::Data, "existing", 20), 1, 1, Some(1))
            .expect("existing");
        data.add_delete_file(file(DataContentType::Data, "deleted", 9_000), 1, Some(1))
            .expect("deleted");
        let data = data.write_manifest_file().await.expect("data");
        let mut deletes = writer(&file_io, "deletes", 1).await.build_v2_deletes();
        deletes
            .add_file(file(DataContentType::EqualityDeletes, "eq", 3), 1)
            .expect("delete file");
        let deletes = deletes.write_manifest_file().await.expect("deletes");

        let table = table(&file_io, 1, vec![data, deletes]).await;

        let bytes = current_bytes(&table, &mut ManifestSizes::<FileManifests>::default()).await;
        assert_eq!(bytes.expect("size"), 123);
    }

    #[tokio::test]
    async fn size_of_a_second_snapshot_reads_only_the_new_manifest() {
        let file_io = FileIO::new_with_memory();
        let first = data_manifest(&file_io, 1, 10).await;
        let second = data_manifest(&file_io, 2, 5).await;
        let mut cache = ManifestSizes::new(Counted::default());

        let before = table(&file_io, 1, vec![first]).await;
        assert_eq!(current_bytes(&before, &mut cache).await.expect("size"), 10);
        // As listed, with the sequence number the first commit gave it.
        let first = listed(&before, 0).await;
        let after = table(&file_io, 2, vec![first, second]).await;
        assert_eq!(current_bytes(&after, &mut cache).await.expect("size"), 15);
        assert_eq!(cache.reader.0.load(Ordering::Relaxed), 2);

        let second = listed(&after, 1).await;
        let rewritten = table(&file_io, 3, vec![second]).await;
        assert_eq!(
            current_bytes(&rewritten, &mut cache).await.expect("size"),
            5
        );
        assert_eq!(cache.by_path.len(), 1, "an unlisted manifest leaves");
    }

    #[tokio::test]
    async fn size_of_a_table_with_no_snapshot_is_zero() {
        let table = built(metadata(), FileIO::new_with_memory());

        let bytes = current_bytes(&table, &mut ManifestSizes::<FileManifests>::default()).await;
        assert_eq!(bytes.expect("size"), 0);
    }
}
