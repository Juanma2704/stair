// SPDX-License-Identifier: Apache-2.0
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Schema,
    Struct, Type,
};
use iceberg::transaction::ApplyTransactionAction;
use iceberg::{
    Catalog, CatalogBuilder, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit,
    TableCreation, TableIdent,
};
use stair_bridge::{CatalogName, IcebergAuth, IcebergConfig, S3Storage, SecretSource};
use stair_log::{LogError, Partition, Position};

use super::super::watermark::BatchRange;
use super::*;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const MINUTE_MS: i64 = 60 * 1000;

fn pos(n: u64) -> Position {
    Position::new(
        Bytes::from_static(b"inst"),
        Bytes::copy_from_slice(&n.to_be_bytes()),
        Bytes::new(),
    )
    .expect("position")
}

fn w(n: u64) -> Watermark {
    Watermark::default().advanced(&BatchRange {
        start: BTreeMap::new(),
        end: BTreeMap::from([(Partition::new(0), pos(n))]),
    })
}

fn data_file(path: &str) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.to_owned())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(10)
        .record_count(1)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .build()
        .expect("file")
}

/// Records every trim the round asks for.
#[derive(Default)]
struct Recorder(Mutex<Vec<(Partition, Position)>>);

#[async_trait]
impl LogAdmin for Recorder {
    async fn trim_before(
        &self,
        _stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<Position, LogError> {
        self.0
            .lock()
            .expect("lock")
            .push((partition, boundary.clone()));
        Ok(boundary.clone())
    }
}

/// The in-memory catalog, but every commit is refused: expiry fails.
#[derive(Debug)]
struct RefusesCommits(Arc<dyn Catalog>);

type R<T> = iceberg::Result<T>;

#[async_trait]
impl Catalog for RefusesCommits {
    async fn list_namespaces(&self, p: Option<&NamespaceIdent>) -> R<Vec<NamespaceIdent>> {
        self.0.list_namespaces(p).await
    }
    async fn create_namespace(
        &self,
        n: &NamespaceIdent,
        p: HashMap<String, String>,
    ) -> R<Namespace> {
        self.0.create_namespace(n, p).await
    }
    async fn get_namespace(&self, n: &NamespaceIdent) -> R<Namespace> {
        self.0.get_namespace(n).await
    }
    async fn namespace_exists(&self, n: &NamespaceIdent) -> R<bool> {
        self.0.namespace_exists(n).await
    }
    async fn update_namespace(&self, n: &NamespaceIdent, p: HashMap<String, String>) -> R<()> {
        self.0.update_namespace(n, p).await
    }
    async fn drop_namespace(&self, n: &NamespaceIdent) -> R<()> {
        self.0.drop_namespace(n).await
    }
    async fn list_tables(&self, n: &NamespaceIdent) -> R<Vec<TableIdent>> {
        self.0.list_tables(n).await
    }
    async fn create_table(&self, n: &NamespaceIdent, c: TableCreation) -> R<Table> {
        self.0.create_table(n, c).await
    }
    async fn load_table(&self, t: &TableIdent) -> R<Table> {
        self.0.load_table(t).await
    }
    async fn drop_table(&self, t: &TableIdent) -> R<()> {
        self.0.drop_table(t).await
    }
    async fn purge_table(&self, t: &TableIdent) -> R<()> {
        self.0.purge_table(t).await
    }
    async fn table_exists(&self, t: &TableIdent) -> R<bool> {
        self.0.table_exists(t).await
    }
    async fn rename_table(&self, s: &TableIdent, d: &TableIdent) -> R<()> {
        self.0.rename_table(s, d).await
    }
    async fn register_table(&self, t: &TableIdent, loc: String) -> R<Table> {
        self.0.register_table(t, loc).await
    }
    async fn update_table(&self, _commit: TableCommit) -> R<Table> {
        Err(Error::new(ErrorKind::CatalogCommitConflicts, "refused"))
    }
}

fn config() -> IcebergConfig {
    IcebergConfig::new(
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
    .expect("config")
}

fn ident() -> TableIdent {
    TableIdent::from_strs(["ns", "t"]).expect("ident")
}

/// Three snapshots: no `W`, then `W` = 2, then `W` = 3 (the head).
async fn table_with_snapshots() -> (Arc<dyn Catalog>, IcebergCatalog) {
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
            .expect("memory"),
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
    let created = inner
        .create_table(
            &ns,
            TableCreation::builder()
                .name("t".to_owned())
                .schema(schema)
                .build(),
        )
        .await
        .expect("table");
    let plain =
        IcebergCatalog::from_catalog(Arc::clone(&inner), &config(), &SecretSource::from_env())
            .expect("catalog");
    let mut table = created;
    for (path, mark) in [
        ("memory://wh/a", None),
        ("memory://wh/b", Some(2)),
        ("memory://wh/c", Some(3)),
    ] {
        table = plain
            .commit(&table, |tx| {
                let mut append = tx.fast_append().add_data_files(vec![data_file(path)]);
                if let Some(n) = mark {
                    append = append.set_snapshot_properties(w(n).summary());
                }
                Ok(append.apply(tx)?)
            })
            .await
            .expect("append");
    }
    (inner, plain)
}

#[tokio::test]
async fn lake_maintain_trims_at_the_oldest_kept_snapshots_w_skipping_one_without() {
    let (_inner, catalog) = table_with_snapshots().await;
    let log = Recorder::default();

    round(
        &catalog,
        &ident(),
        Some((&log, &StreamId::new("s"))),
        false,
        now_ms(),
    )
    .await
    .expect("round");

    let trims = log.0.lock().expect("lock");
    assert_eq!(trims.len(), 1);
    assert_eq!(trims[0].0, Partition::new(0));
    assert_eq!(
        trims[0].1.identity(),
        pos(2).identity(),
        "the oldest kept snapshot with a W, not the head's"
    );
}

#[tokio::test]
async fn lake_maintain_a_failed_expiry_skips_the_trim_and_the_loop_survives() {
    let (inner, _) = table_with_snapshots().await;
    let refusing = IcebergCatalog::from_catalog(
        Arc::new(RefusesCommits(inner)),
        &config(),
        &SecretSource::from_env(),
    )
    .expect("catalog");
    let log = Arc::new(Recorder::default());

    let failed = round(
        &refusing,
        &ident(),
        Some((&*log, &StreamId::new("s"))),
        false,
        now_ms() + 30 * DAY_MS,
    )
    .await;
    assert!(failed.is_err(), "expiry fails");
    assert!(
        log.0.lock().expect("lock").is_empty(),
        "no trim after a failed expiry"
    );

    // A failing round (here: the table is gone): the loop logs it and waits for the next round: it ends only on cancel.
    let cancel = CancellationToken::new();
    let task = tokio::spawn(run_maintenance(
        refusing,
        LakeTableRef {
            namespace: "ns".to_owned(),
            table: "missing".to_owned(),
        },
        Arc::clone(&log),
        StreamId::new("s"),
        cancel.clone(),
    ));
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!task.is_finished(), "a failed round never stops the task");
    cancel.cancel();
    task.await.expect("join").expect("clean stop");
    assert!(log.0.lock().expect("lock").is_empty());
}

#[tokio::test]
async fn lake_maintain_a_table_with_no_w_trims_nothing() {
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
            .expect("memory"),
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
    inner
        .create_table(
            &ns,
            TableCreation::builder()
                .name("t".to_owned())
                .schema(schema)
                .build(),
        )
        .await
        .expect("table");
    let catalog =
        IcebergCatalog::from_catalog(inner, &config(), &SecretSource::from_env()).expect("catalog");
    let log = Recorder::default();

    round(
        &catalog,
        &ident(),
        Some((&log, &StreamId::new("s"))),
        false,
        now_ms(),
    )
    .await
    .expect("round");

    assert!(log.0.lock().expect("lock").is_empty());
}

#[tokio::test]
async fn lake_maintenance_a_round_expires_past_the_age_and_trims_at_the_heads_w() {
    let (_inner, catalog) = table_with_snapshots().await;
    let log = Recorder::default();

    round(
        &catalog,
        &ident(),
        Some((&log, &StreamId::new("s"))),
        false,
        now_ms() + 30 * DAY_MS,
    )
    .await
    .expect("round");

    let table = catalog.load_table(&ident()).await.expect("load");
    assert_eq!(table.metadata().snapshots().count(), 1, "only the head");
    let trims = log.0.lock().expect("lock");
    assert_eq!(trims[0].1.identity(), pos(3).identity());
}

/// One snapshot a minute for six days; ids are the minute index.
fn six_days() -> Vec<(i64, i64)> {
    (0..6 * 24 * 60).map(|m| (m, m * MINUTE_MS)).collect()
}

#[test]
fn lake_maintenance_thins_old_snapshots_to_one_per_hour() {
    let snapshots = six_days();
    let now = 6 * DAY_MS;
    let head = snapshots.last().map(|s| s.0);

    let expired = thinned(&snapshots, head, now, KEEP_SNAPSHOTS);

    let kept: Vec<_> = snapshots
        .iter()
        .filter(|s| !expired.contains(&s.0))
        .collect();
    // 60 in the last hour, one per hour for the 119 older hours inside 5 days.
    assert!(kept.len() <= 60 + 120, "kept {}", kept.len());
    assert!(
        kept.iter().any(|s| Some(s.0) == head),
        "the head always stays"
    );
    let older: Vec<_> = kept.iter().filter(|s| s.1 < now - HOUR_MS).collect();
    let hours: std::collections::BTreeSet<_> = older.iter().map(|s| s.1 / HOUR_MS).collect();
    assert_eq!(older.len(), hours.len(), "one per hour");
    assert!(
        older
            .iter()
            .all(|s| (s.1 + 1) % HOUR_MS == 0 || s.1 % HOUR_MS == 59 * MINUTE_MS)
    );
}

#[test]
fn lake_maintenance_the_replay_floor_moves_by_at_most_one_hour() {
    let snapshots = six_days();
    let now = 6 * DAY_MS;
    let age_cutoff = now - 5 * DAY_MS;

    let expired = thinned(&snapshots, None, now, KEEP_SNAPSHOTS);

    let oldest_kept = snapshots
        .iter()
        .find(|s| !expired.contains(&s.0))
        .expect("kept");
    assert!(
        oldest_kept.1 >= age_cutoff,
        "nothing older than the age stays"
    );
    assert!(
        oldest_kept.1 - age_cutoff <= HOUR_MS,
        "floor within one hour"
    );
}

#[test]
fn lake_maintenance_keeps_a_head_older_than_the_age() {
    let expired = thinned(&[(1, 0), (2, 1)], Some(2), 30 * DAY_MS, KEEP_SNAPSHOTS);
    assert_eq!(expired, vec![1]);
}

#[test]
fn replaced_snapshot_stays_for_an_hour_after_its_replacement() {
    // Snapshot 1 is days old; only the time of its replacement differs.
    let now = 30 * DAY_MS;
    let replaced = |ago| thinned(&[(1, 0), (2, now - ago)], Some(2), now, KEEP_SNAPSHOTS);
    assert_eq!(replaced(59 * MINUTE_MS), Vec::<i64>::new());
    assert_eq!(replaced(61 * MINUTE_MS), vec![1]);
}

#[test]
fn refresh_view_snapshot_expires_an_hour_after_its_replacement() {
    let now = 30 * DAY_MS;
    // One snapshot an hour: a Lake table keeps each as its hour's newest, a view keeps none
    // that was replaced over an hour ago.
    let snapshots: Vec<_> = [180, 120, 59, 0]
        .into_iter()
        .zip(1..)
        .map(|(ago, id)| (id, now - ago * MINUTE_MS))
        .collect();
    let view = thinned(&snapshots, Some(4), now, Duration::ZERO);
    // 1 was replaced 120 minutes ago; 2 only 59, and 3 just now.
    assert_eq!(view, vec![1]);
    assert_eq!(
        thinned(&snapshots, Some(4), now, KEEP_SNAPSHOTS),
        Vec::<i64>::new()
    );
}

/// A view that never refreshed has no table: the round does nothing, for a view only.
#[tokio::test]
async fn refresh_view_upkeep_of_a_missing_table_is_quiet() {
    let (_inner, catalog) = table_with_snapshots().await;
    let missing = iceberg::TableIdent::from_strs(["ns", "missing"]).expect("ident");
    let view = round(
        &catalog,
        &missing,
        None::<(&Recorder, &StreamId)>,
        true,
        now_ms(),
    )
    .await;
    assert_eq!(view, Ok(()));
    let log = Recorder::default();
    let lake = round(
        &catalog,
        &missing,
        Some((&log, &StreamId::new("s"))),
        true,
        now_ms(),
    )
    .await;
    assert!(lake.is_err());
}

#[tokio::test]
async fn refresh_view_round_keeps_only_the_head_after_an_hour() {
    let (_inner, catalog) = table_with_snapshots().await;
    round(
        &catalog,
        &ident(),
        None::<(&Recorder, &StreamId)>,
        false,
        now_ms() + 2 * HOUR_MS,
    )
    .await
    .expect("round");

    let table = catalog.load_table(&ident()).await.expect("load");
    assert_eq!(table.metadata().snapshots().count(), 1, "only the head");
    assert_eq!(head_files(&table).await.expect("files").len(), 3);
}
