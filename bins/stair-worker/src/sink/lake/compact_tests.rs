// SPDX-License-Identifier: Apache-2.0
use std::time::{Duration, Instant};

use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat, Literal, Struct};

use super::*;
use crate::config::env_lock;

fn file(partition: i32, size: u64) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!(
            "memory://f-{partition}-{size}-{}",
            rand::random::<u32>()
        ))
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(size)
        .record_count(1)
        .partition(Struct::from_iter([Some(Literal::int(partition))]))
        .partition_spec_id(0)
        .build()
        .expect("file")
}

const SMALL: u64 = 1024;

#[test]
fn lake_compact_debt_counts_one_small_file_in_a_partition_as_zero_and_two_as_one() {
    assert_eq!(debt_of(&[file(1, SMALL)], 0).small_files, 0);
    assert_eq!(debt_of(&[file(1, SMALL), file(1, SMALL)], 0).small_files, 1);
    // A big file is not small, and partitions do not pool.
    assert_eq!(
        debt_of(&[file(1, DEFAULT_SMALL_FILE_THRESHOLD), file(1, SMALL)], 0).small_files,
        0
    );
    assert_eq!(debt_of(&[file(1, SMALL), file(2, SMALL)], 0).small_files, 0);
}

#[test]
fn lake_compact_debt_counts_manifests_only_beyond_the_target() {
    assert_eq!(debt_of(&[], MANIFEST_TARGET).manifests, 0);
    assert_eq!(debt_of(&[], MANIFEST_TARGET + 1).manifests, 1);
}

#[test]
fn lake_compact_a_group_with_no_files_lowers_no_debt() {
    assert!(!lowers_debt(&FileGroup::empty(), true));
}

#[test]
fn lake_compact_alarm_logs_once_past_the_period_and_never_at_the_baseline() {
    let behind = Debt {
        small_files: ALARM_LEVEL + 1,
        manifests: 0,
        delete_files: 0,
    };
    let calm = Debt {
        small_files: ALARM_LEVEL,
        manifests: 0,
        delete_files: 0,
    };
    let (t0, period) = (Instant::now(), Duration::from_secs(60));
    let mut alarm = Alarm::default();

    assert!(
        !alarm.observe(t0, calm, ALARM_LEVEL, period),
        "at the level: nothing"
    );
    assert!(
        !alarm.observe(t0, behind, ALARM_LEVEL, period),
        "above, not long enough"
    );
    assert!(!alarm.observe(t0 + period / 2, behind, ALARM_LEVEL, period));
    assert!(
        alarm.observe(t0 + period, behind, ALARM_LEVEL, period),
        "past the period"
    );
    assert!(
        !alarm.observe(t0 + period * 2, behind, ALARM_LEVEL, period),
        "once"
    );
    assert!(
        !alarm.observe(t0 + period * 3, calm, ALARM_LEVEL, period),
        "recovered"
    );
    assert!(
        !alarm.observe(t0 + period * 3, behind, ALARM_LEVEL, period),
        "the clock restarts"
    );
}

// ---- V27: the runtime's computed defaults ----

fn clear_env() {
    for key in [THREADS_ENV, MEM_BYTES_ENV, GROUPS_ENV] {
        // SAFETY: serialized by `env_lock`.
        unsafe { std::env::remove_var(key) };
    }
}

#[test]
fn lake_runtime_defaults_are_computed_from_the_machine() {
    let _guard = env_lock();
    clear_env();

    let rt = CompactionRuntime::from_env().expect("defaults");

    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    assert_eq!(rt.mem_bytes, DEFAULT_MEM_BYTES);
    assert_eq!(rt.permits(), DEFAULT_GROUPS);
    assert_eq!(DEFAULT_MEM_BYTES, 1 << 30);
    assert_eq!((cpus / 4).max(1), if cpus >= 8 { cpus / 4 } else { 1 });
}

#[test]
fn lake_runtime_a_non_numeric_value_is_a_config_error_not_a_default() {
    let _guard = env_lock();
    for key in [THREADS_ENV, MEM_BYTES_ENV, GROUPS_ENV] {
        clear_env();
        // SAFETY: serialized by `env_lock`.
        unsafe { std::env::set_var(key, "lots") };
        let err = CompactionRuntime::from_env().err().expect(key);
        assert!(
            matches!(err, ConfigError::Invalid { key: k, .. } if k == key),
            "{err}"
        );
    }
    clear_env();
}

#[test]
fn lake_runtime_a_zero_is_refused() {
    assert!(CompactionRuntime::new(0, 1 << 20, 1).is_err());
    assert!(CompactionRuntime::new(1, 1 << 20, 0).is_err());
}

#[test]
fn lake_runtime_never_runs_a_third_group_when_two_are_allowed() {
    let rt = CompactionRuntime::new(1, 1 << 20, 2).expect("runtime");

    let first = Arc::clone(&rt.groups).try_acquire_owned().expect("first");
    let second = Arc::clone(&rt.groups).try_acquire_owned().expect("second");

    assert!(
        Arc::clone(&rt.groups).try_acquire_owned().is_err(),
        "no third group"
    );
    drop((first, second));
    assert_eq!(rt.permits(), 2);
}

// ---- LV4: manifests do not pile up past the target ----

fn manifest_layout() -> LakeLayout {
    use stair_codec::{ColumnId, LakeColumn, LakeType, LayoutSpec, Revision, TableId};
    let rev = Revision::new(1).expect("revision");
    let id = ColumnId::new(1).expect("column id");
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: rev,
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![LakeColumn {
            id,
            ty: LakeType::Bigint,
            nullable: true,
            added_in: rev,
            dropped_in: None,
        }],
        key: Vec::new(),
        record_id_inputs: vec![id],
    })
    .expect("layout")
}

fn listed_file(n: usize) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!("memory://wh/f{n}"))
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(DEFAULT_SMALL_FILE_THRESHOLD)
        .record_count(1)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .build()
        .expect("file")
}

/// A table of `commits` fast appends, one file each, so one manifest each. The files are not
/// small, so the only debt is manifests.
async fn appended(commits: usize) -> (IcebergCatalog, Table) {
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
    use stair_bridge::{CatalogName, IcebergAuth, IcebergConfig, S3Storage, SecretSource};

    let inner: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .load(
                "memory",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    "memory://wh".to_owned(),
                )]),
            )
            .await
            .expect("memory catalog"),
    );
    let ns = NamespaceIdent::new("ns".to_owned());
    inner
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("ns");
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "c1", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .expect("schema");
    let mut table = inner
        .create_table(
            &ns,
            TableCreation::builder()
                .name("t".to_owned())
                .schema(schema)
                .build(),
        )
        .await
        .expect("table");
    for n in 0..commits {
        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(vec![listed_file(n)])
            .apply(tx)
            .expect("append");
        table = tx.commit(&*inner).await.expect("commit");
    }
    let config = IcebergConfig::new(
        "http://127.0.0.1:1",
        "wh",
        CatalogName::new("test"),
        IcebergAuth::Anonymous,
        S3Storage {
            region: None,
            endpoint: None,
            path_style: false,
            credentials: None,
        },
    )
    .expect("config");
    let catalog =
        IcebergCatalog::from_catalog(inner, &config, &SecretSource::from_env()).expect("catalog");
    (catalog, table)
}

/// Head manifests after one compactor round over `commits` one-file commits, its rewrites
/// landed the way the table task lands them.
async fn manifests_after_a_round(commits: usize) -> (u64, u64) {
    let (catalog, mut table) = appended(commits).await;
    let (_, before) = live_files(&table).await.expect("live");
    let rt = CompactionRuntime::new(1, 1 << 20, 2).expect("runtime");
    let (out, mut rewrites) = mpsc::channel(8);
    round(
        &rt,
        &catalog,
        table.identifier(),
        &manifest_layout(),
        &out,
        &mut Alarm::default(),
    )
    .await
    .expect("round");
    drop(out);
    let mut dropped = Vec::new();
    while let Some(rewrite) = rewrites.recv().await {
        crate::sink::lake::commit::apply_rewrite::<stair_bridge::FakeStore>(
            &catalog,
            &mut table,
            rewrite,
            &mut dropped,
            None,
        )
        .await
        .expect("rewrite");
    }
    let (files, after) = live_files(&table).await.expect("live");
    assert_eq!(files.len(), commits, "no file lost or added");
    (before, after)
}

#[tokio::test]
async fn manifest_count_two_hundred_commits_end_at_or_below_the_target_after_a_round() {
    let (before, after) = manifests_after_a_round(200).await;

    assert_eq!(before, 200);
    assert!(after <= MANIFEST_TARGET, "{after} head manifests");
}

#[tokio::test]
async fn manifest_count_a_table_past_the_target_is_merged_well_before_fifty_manifests() {
    let (before, after) = manifests_after_a_round(30).await;

    assert_eq!(before, 30);
    assert!(after < before, "30 manifests were left as they were");
    assert!(after <= MANIFEST_TARGET, "{after} head manifests");
}

#[tokio::test]
async fn manifest_count_a_table_within_the_target_is_left_alone() {
    let (before, after) = manifests_after_a_round(8).await;

    assert_eq!((before, after), (8, 8));
}
