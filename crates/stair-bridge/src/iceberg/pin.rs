// SPDX-License-Identifier: Apache-2.0
//! Snapshot pin selection. Behind `feature = "iceberg"`.
//!
//! Reads a candidate's manifest list through the table's own
//! [`FileIO`](iceberg::io::FileIO). Never opens a Parquet file, never tags,
//! never commits.

use iceberg::spec::{ManifestContentType, ManifestFile, ManifestList, Operation};
use iceberg::table::Table;

use super::error::IcebergError;

/// What a reader wants out of cold history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PinPolicy {
    /// Append cold: no equality deletes exist. Pin the current snapshot.
    Current,
    /// Keyed cold: prefer the newest [`Operation::Replace`] snapshot with no
    /// live delete manifest, so the scan pays no anti-join. Specified and
    /// unit-tested in P4.4; the only P4.4 caller is [`Self::Current`]. P4.8
    /// is the caller.
    PreferCleanReplace,
}

/// Why [`select_pin`] chose this snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PinReason {
    /// Current snapshot, as asked.
    Current,
    /// A REPLACE snapshot verified to reference no live delete manifest.
    CleanReplace,
    /// No clean REPLACE in retained history. Reading the current snapshot;
    /// correct, and slower. Python's `NoCleanSnapshot`, demoted: iceberg-rust
    /// merges deletes, so a dirty snapshot is slow, not wrong.
    DeletesPresent,
}

/// Snapshot chosen for one cold read. Not durable state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotPin {
    /// Iceberg snapshot id.
    pub snapshot_id: i64,
    /// Why this id was chosen.
    pub reason: PinReason,
}

/// Select the snapshot a cold read should pin.
///
/// `None` when the table has no snapshot at all — cold is empty, and the
/// caller must fall back to hot rather than register an empty relation.
///
/// [`PinPolicy::Current`] returns the current snapshot and does not read a
/// manifest list. [`PinPolicy::PreferCleanReplace`] walks `REPLACE` snapshots
/// newest-first by `timestamp_ms`; the first whose manifest list has no live
/// [`ManifestContentType::Deletes`] entry wins. All dirty, or none present,
/// returns the current snapshot with [`PinReason::DeletesPresent`].
///
/// # Errors
///
/// Classified [`IcebergError`] if a REPLACE candidate's manifest list cannot
/// be read. [`PinPolicy::Current`] does not perform that I/O.
pub async fn select_pin(
    table: &Table,
    policy: PinPolicy,
) -> Result<Option<SnapshotPin>, IcebergError> {
    if table.metadata().snapshots().len() == 0 {
        return Ok(None);
    }
    match policy {
        PinPolicy::Current => Ok(table
            .metadata()
            .current_snapshot()
            .map(|current| SnapshotPin {
                snapshot_id: current.snapshot_id(),
                reason: PinReason::Current,
            })),
        PinPolicy::PreferCleanReplace => {
            let mut replaces: Vec<_> = table
                .metadata()
                .snapshots()
                .filter(|snapshot| snapshot.summary().operation == Operation::Replace)
                .collect();
            replaces.sort_by_key(|snapshot| {
                std::cmp::Reverse((snapshot.timestamp_ms(), snapshot.snapshot_id()))
            });
            for snapshot in replaces {
                if !has_live_delete_manifest(table, snapshot.manifest_list()).await? {
                    return Ok(Some(SnapshotPin {
                        snapshot_id: snapshot.snapshot_id(),
                        reason: PinReason::CleanReplace,
                    }));
                }
            }
            Ok(table
                .metadata()
                .current_snapshot()
                .map(|current| SnapshotPin {
                    snapshot_id: current.snapshot_id(),
                    reason: PinReason::DeletesPresent,
                }))
        }
    }
}

/// A delete-manifest entry is live when `added_files_count` or
/// `existing_files_count` is non-zero. `None` means non-zero (Iceberg spec).
fn is_live_delete(file: &ManifestFile) -> bool {
    file.content == ManifestContentType::Deletes
        && (file.has_added_files() || file.has_existing_files())
}

async fn has_live_delete_manifest(
    table: &Table,
    manifest_list_path: &str,
) -> Result<bool, IcebergError> {
    let bytes = table
        .file_io()
        .new_input(manifest_list_path)?
        .read()
        .await?;
    let manifest_list =
        ManifestList::parse_with_version(&bytes, table.metadata().format_version())?;
    Ok(manifest_list.entries().iter().any(is_live_delete))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::io::FileIO;
    use iceberg::spec::{
        MAIN_BRANCH, ManifestFile, ManifestListWriter, NestedField, PrimitiveType, Schema,
        Snapshot, SnapshotReference, SnapshotRetention, Summary, TableMetadata,
        TableMetadataBuilder, Type,
    };
    use iceberg::{Runtime, TableCreation, TableIdent};

    use super::*;

    const CURRENT: i64 = 30;
    const NEWEST_REPLACE: i64 = 20;
    const OLDER_REPLACE: i64 = 10;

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

    fn manifest(
        content: ManifestContentType,
        added: Option<u32>,
        existing: Option<u32>,
        snapshot_id: i64,
    ) -> ManifestFile {
        ManifestFile {
            manifest_path: format!("memory://warehouse/t/metadata/m-{snapshot_id}.avro"),
            manifest_length: 0,
            partition_spec_id: 0,
            content,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: snapshot_id,
            added_files_count: added,
            existing_files_count: existing,
            deleted_files_count: Some(0),
            added_rows_count: Some(0),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: Some(vec![]),
            key_metadata: None,
            first_row_id: None,
        }
    }

    fn data(snapshot_id: i64) -> ManifestFile {
        manifest(ManifestContentType::Data, Some(1), Some(0), snapshot_id)
    }

    fn live_delete(snapshot_id: i64) -> ManifestFile {
        manifest(ManifestContentType::Deletes, Some(1), Some(0), snapshot_id)
    }

    fn empty_delete(snapshot_id: i64) -> ManifestFile {
        manifest(ManifestContentType::Deletes, Some(0), Some(0), snapshot_id)
    }

    fn snap(id: i64, op: Operation, timestamp_ms: i64, manifest_list: &str) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(id)
            .with_sequence_number(id)
            .with_timestamp_ms(timestamp_ms)
            .with_manifest_list(manifest_list.to_owned())
            .with_summary(Summary {
                operation: op,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .build()
    }

    async fn write_list(
        file_io: &FileIO,
        path: &str,
        snapshot_id: i64,
        entries: Vec<ManifestFile>,
    ) {
        let writer = file_io
            .new_output(path)
            .expect("output")
            .writer()
            .await
            .expect("writer");
        let mut list = ManifestListWriter::v2(writer, snapshot_id, None, snapshot_id);
        list.add_manifests(entries.into_iter()).expect("add");
        list.close().await.expect("close");
    }

    struct SnapSpec {
        id: i64,
        op: Operation,
        entries: Vec<ManifestFile>,
        write_list: bool,
    }

    async fn table_with(current_id: i64, specs: Vec<SnapSpec>) -> Table {
        let file_io = FileIO::new_with_memory();
        let t0 = chrono::Utc::now().timestamp_millis();
        let mut metadata = empty_metadata();
        for (i, spec) in specs.into_iter().enumerate() {
            let path = format!("memory://warehouse/t/metadata/snap-{}.avro", spec.id);
            if spec.write_list {
                write_list(&file_io, &path, spec.id, spec.entries).await;
            }
            let snapshot = snap(spec.id, spec.op, t0 + (i as i64 + 1) * 1_000, &path);
            metadata = metadata
                .into_builder(None)
                .add_snapshot(snapshot)
                .expect("add_snapshot")
                .build()
                .expect("rebuild")
                .metadata;
        }
        metadata = metadata
            .into_builder(None)
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(current_id, SnapshotRetention::branch(None, None, None)),
            )
            .expect("set_ref")
            .build()
            .expect("current")
            .metadata;
        table_from(metadata, file_io)
    }

    #[test]
    fn live_delete_treats_null_counts_as_nonzero() {
        assert!(is_live_delete(&manifest(
            ManifestContentType::Deletes,
            None,
            None,
            1
        )));
        assert!(is_live_delete(&manifest(
            ManifestContentType::Deletes,
            Some(0),
            Some(1),
            1
        )));
        assert!(!is_live_delete(&manifest(
            ManifestContentType::Deletes,
            Some(0),
            Some(0),
            1
        )));
        assert!(!is_live_delete(&manifest(
            ManifestContentType::Data,
            None,
            None,
            1
        )));
    }

    #[tokio::test]
    async fn no_snapshots_is_none() {
        let table = table_from(empty_metadata(), FileIO::new_with_memory());
        assert!(table.metadata().current_snapshot().is_none());
        assert_eq!(select_pin(&table, PinPolicy::Current).await.unwrap(), None);
        assert_eq!(
            select_pin(&table, PinPolicy::PreferCleanReplace)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn current_never_reads_a_manifest_list() {
        let table = table_with(
            CURRENT,
            vec![SnapSpec {
                id: CURRENT,
                op: Operation::Replace,
                entries: vec![],
                write_list: false,
            }],
        )
        .await;
        let pin = select_pin(&table, PinPolicy::Current)
            .await
            .expect("Current must not read the missing manifest list");
        assert_eq!(
            pin,
            Some(SnapshotPin {
                snapshot_id: CURRENT,
                reason: PinReason::Current,
            })
        );
        let err = select_pin(&table, PinPolicy::PreferCleanReplace)
            .await
            .expect_err("PreferCleanReplace reads the missing list");
        assert!(
            matches!(err, IcebergError::Catalog { .. }),
            "missing list must classify, got {err:?}"
        );
    }

    #[tokio::test]
    async fn newest_clean_replace_wins() {
        let table = table_with(
            CURRENT,
            vec![
                SnapSpec {
                    id: OLDER_REPLACE,
                    op: Operation::Replace,
                    entries: vec![data(OLDER_REPLACE)],
                    write_list: true,
                },
                SnapSpec {
                    id: NEWEST_REPLACE,
                    op: Operation::Replace,
                    entries: vec![data(NEWEST_REPLACE)],
                    write_list: true,
                },
                SnapSpec {
                    id: CURRENT,
                    op: Operation::Append,
                    entries: vec![data(CURRENT)],
                    write_list: true,
                },
            ],
        )
        .await;
        let pin = select_pin(&table, PinPolicy::PreferCleanReplace)
            .await
            .unwrap();
        assert_eq!(
            pin,
            Some(SnapshotPin {
                snapshot_id: NEWEST_REPLACE,
                reason: PinReason::CleanReplace,
            })
        );
    }

    #[tokio::test]
    async fn dirty_newest_replace_is_skipped_for_older_clean() {
        let table = table_with(
            CURRENT,
            vec![
                SnapSpec {
                    id: OLDER_REPLACE,
                    op: Operation::Replace,
                    entries: vec![data(OLDER_REPLACE)],
                    write_list: true,
                },
                SnapSpec {
                    id: NEWEST_REPLACE,
                    op: Operation::Replace,
                    entries: vec![data(NEWEST_REPLACE), live_delete(NEWEST_REPLACE)],
                    write_list: true,
                },
                SnapSpec {
                    id: CURRENT,
                    op: Operation::Append,
                    entries: vec![data(CURRENT)],
                    write_list: true,
                },
            ],
        )
        .await;
        let pin = select_pin(&table, PinPolicy::PreferCleanReplace)
            .await
            .unwrap();
        assert_eq!(
            pin,
            Some(SnapshotPin {
                snapshot_id: OLDER_REPLACE,
                reason: PinReason::CleanReplace,
            })
        );
    }

    #[tokio::test]
    async fn all_dirty_falls_back_to_current_deletes_present() {
        let table = table_with(
            CURRENT,
            vec![
                SnapSpec {
                    id: OLDER_REPLACE,
                    op: Operation::Replace,
                    entries: vec![live_delete(OLDER_REPLACE)],
                    write_list: true,
                },
                SnapSpec {
                    id: NEWEST_REPLACE,
                    op: Operation::Replace,
                    entries: vec![live_delete(NEWEST_REPLACE)],
                    write_list: true,
                },
                SnapSpec {
                    id: CURRENT,
                    op: Operation::Append,
                    entries: vec![data(CURRENT)],
                    write_list: true,
                },
            ],
        )
        .await;
        let pin = select_pin(&table, PinPolicy::PreferCleanReplace)
            .await
            .unwrap();
        assert_eq!(
            pin,
            Some(SnapshotPin {
                snapshot_id: CURRENT,
                reason: PinReason::DeletesPresent,
            })
        );
    }

    #[tokio::test]
    async fn no_replace_falls_back_to_current_deletes_present() {
        let table = table_with(
            CURRENT,
            vec![SnapSpec {
                id: CURRENT,
                op: Operation::Append,
                entries: vec![data(CURRENT)],
                write_list: true,
            }],
        )
        .await;
        let pin = select_pin(&table, PinPolicy::PreferCleanReplace)
            .await
            .unwrap();
        assert_eq!(
            pin,
            Some(SnapshotPin {
                snapshot_id: CURRENT,
                reason: PinReason::DeletesPresent,
            })
        );
    }

    #[tokio::test]
    async fn empty_delete_manifest_is_not_live() {
        let table = table_with(
            CURRENT,
            vec![
                SnapSpec {
                    id: NEWEST_REPLACE,
                    op: Operation::Replace,
                    entries: vec![data(NEWEST_REPLACE), empty_delete(NEWEST_REPLACE)],
                    write_list: true,
                },
                SnapSpec {
                    id: CURRENT,
                    op: Operation::Append,
                    entries: vec![data(CURRENT)],
                    write_list: true,
                },
            ],
        )
        .await;
        let pin = select_pin(&table, PinPolicy::PreferCleanReplace)
            .await
            .unwrap();
        assert_eq!(
            pin,
            Some(SnapshotPin {
                snapshot_id: NEWEST_REPLACE,
                reason: PinReason::CleanReplace,
            })
        );
    }
}
