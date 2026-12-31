// SPDX-License-Identifier: Apache-2.0
//! Pipeline reservation (P1.2 §7.1) through the public store, on `Mem` and a
//! SQLite file URL. Each store starts empty, so ids are exact.

use std::num::NonZeroU32;
use std::time::{SystemTime, UNIX_EPOCH};

use stair_catalog::{
    ApplyError, CatalogStoreBackend, CatalogUrl, JobSpecMutation, JobSpecStore, Namespace, OrgId,
    Parallelism, Pipeline, PipelineId, PipelineKind, ProvisionPhase, Reserve, SpecId, SpecRelation,
    SqlJobSpecStore, TableId, TaskSpec, TaskSpecRecord, TopicName,
};
use uuid::Uuid;

fn acme() -> Namespace {
    Namespace::Org(OrgId::new("acme"))
}

fn globex() -> Namespace {
    Namespace::Org(OrgId::new("globex"))
}

fn run(width: u32) -> JobSpecMutation {
    JobSpecMutation::ReservePipelineIds(Reserve::Run(NonZeroU32::new(width).unwrap()))
}

fn table(n: u128) -> JobSpecMutation {
    JobSpecMutation::ReservePipelineIds(Reserve::Table(TableId(Uuid::from_u128(n))))
}

fn pipeline(org: &str, id: u32) -> Pipeline {
    Pipeline {
        pipeline_id: PipelineId::new(id),
        org_id: OrgId::new(org),
        kind: PipelineKind::Provision,
        phase: ProvisionPhase::Pending,
        parallelism: Parallelism::Singleton,
    }
}

fn create(org: &str, id: u32) -> JobSpecMutation {
    JobSpecMutation::CreatePipeline {
        pipeline: pipeline(org, id),
        specs: vec![],
    }
}

async fn delete(store: &SqlJobSpecStore, id: u32) {
    store
        .apply(
            acme(),
            None,
            JobSpecMutation::DeletePipeline {
                pipeline_id: PipelineId::new(id),
            },
        )
        .await
        .unwrap();
}

async fn reserve(
    store: &SqlJobSpecStore,
    ns: Namespace,
    mutation: JobSpecMutation,
) -> Result<(u32, u64), ApplyError> {
    let committed = store.apply(ns, None, mutation).await?;
    Ok((
        committed.reserved.map_or(0, PipelineId::get),
        committed.revision.get(),
    ))
}

fn file_url() -> CatalogStoreBackend {
    let path = std::env::temp_dir().join(format!(
        "stair_catalog_reservation_{}_{}.db",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let url = format!("sqlite://{}", path.display());
    CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(&url).expect("valid sqlite url"),
    }
}

#[tokio::test]
async fn v15_runs_start_above_everything_and_never_overlap() {
    for backend in [CatalogStoreBackend::Mem, file_url()] {
        let store = SqlJobSpecStore::connect(backend).await.unwrap();

        assert_eq!(reserve(&store, acme(), run(5)).await.unwrap(), (1, 1));
        assert_eq!(reserve(&store, globex(), run(5)).await.unwrap(), (6, 1));
        assert_eq!(reserve(&store, acme(), run(1)).await.unwrap(), (11, 2));
    }
}

/// The database refuses an overlap that the leader's cache does not know about.
/// The row is written behind the store: only one store may write (P13.11 D1).
#[tokio::test]
async fn a_stale_cache_cannot_commit_overlapping_reservations() {
    let path = std::env::temp_dir().join(format!(
        "stair_catalog_stale_cache_{}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite://{}", path.display());
    let backend = CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(&url).expect("valid sqlite url"),
    };
    let store = SqlJobSpecStore::connect(backend.clone()).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    sqlx::query(
        "INSERT INTO pipeline_reservation (first_id, last_id, ns) VALUES (3, 3, 'org:acme')",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    // The store plans [1, 5] around the already committed [3, 3].
    assert_eq!(store.snapshot().await.reservations().count(), 0);
    let error = store.apply(globex(), None, run(5)).await.unwrap_err();
    assert!(matches!(error, ApplyError::Reserved { pipeline_id } if pipeline_id.get() == 1));

    drop(store);
    let reopened = SqlJobSpecStore::connect(backend).await.unwrap();
    let snapshot = reopened.snapshot().await;
    let ranges: Vec<_> = snapshot
        .reservations()
        .map(|row| (row.first.get(), row.last.get()))
        .collect();
    assert_eq!(ranges, [(3, 3)]);
    assert!(snapshot.namespace(&globex()).is_none());
}

#[tokio::test]
async fn v15_run_above_a_high_pipeline_and_reservation_starts_after_both() {
    let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
        .await
        .unwrap();
    store
        .apply(globex(), None, create("globex", 40))
        .await
        .unwrap();
    store.apply(globex(), None, run(16)).await.unwrap();

    let (first, _) = reserve(&store, acme(), run(5)).await.unwrap();

    assert_eq!(first, 57);
}

#[tokio::test]
async fn v15_overflow_is_ids_exhausted_and_commits_nothing() {
    let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
        .await
        .unwrap();
    store
        .apply(acme(), None, run(u32::MAX - 2))
        .await
        .expect("fits");
    let rows = store.snapshot().await.reservations().count();
    let revision = store.namespace(acme()).await.unwrap().revision;

    let err = store.apply(acme(), None, run(5)).await.unwrap_err();

    assert!(matches!(err, ApplyError::IdsExhausted { width: 5 }));
    let snapshot = store.snapshot().await;
    assert_eq!(snapshot.reservations().count(), rows);
    assert_eq!(snapshot.namespace(&acme()).unwrap().revision, revision);
}

#[tokio::test]
async fn a_table_reservation_requires_the_whole_spec_block_to_fit() {
    let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
        .await
        .unwrap();
    store.apply(acme(), None, run(42_949_670)).await.unwrap();
    assert_eq!(
        reserve(&store, acme(), table(1)).await.unwrap(),
        (42_949_671, 2)
    );
    assert!(matches!(
        reserve(&store, acme(), table(2)).await,
        Err(ApplyError::IdsExhausted { width: 1 })
    ));
    assert_eq!(store.namespace(acme()).await.unwrap().revision.get(), 2);
}

#[tokio::test]
async fn v16_a_table_keeps_one_id_across_deletes_and_owners() {
    for backend in [CatalogStoreBackend::Mem, file_url()] {
        let store = SqlJobSpecStore::connect(backend).await.unwrap();

        store.apply(acme(), None, run(5)).await.unwrap();
        store.apply(acme(), None, create("acme", 1)).await.unwrap();
        let (id, revision) = reserve(&store, acme(), table(7)).await.unwrap();
        assert_eq!(
            reserve(&store, acme(), table(7)).await.unwrap(),
            (id, revision)
        );
        delete(&store, 1).await;
        let after_delete = store.namespace(acme()).await.unwrap();
        assert!(after_delete.pipelines.is_empty());
        assert_eq!(
            reserve(&store, acme(), table(7)).await.unwrap(),
            (id, after_delete.revision.get())
        );
        assert_eq!(store.snapshot().await.reservations().count(), 2);

        let err = store.apply(globex(), None, table(7)).await.unwrap_err();
        assert!(matches!(err, ApplyError::Reserved { pipeline_id } if pipeline_id.get() == id));

        store
            .apply(acme(), None, create("acme", id))
            .await
            .unwrap_err();
    }
}

#[tokio::test]
async fn same_namespace_can_recreate_from_its_run_but_a_legacy_id_stays_reserved() {
    let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
        .await
        .unwrap();
    store.apply(acme(), None, run(5)).await.unwrap();
    store.apply(acme(), None, create("acme", 1)).await.unwrap();
    let batch = JobSpecMutation::CreatePipeline {
        pipeline: Pipeline {
            kind: PipelineKind::Batch,
            ..pipeline("acme", 2)
        },
        specs: vec![],
    };
    store.apply(acme(), None, batch.clone()).await.unwrap();
    delete(&store, 2).await;
    store.apply(acme(), None, batch).await.unwrap();

    store.apply(acme(), None, create("acme", 40)).await.unwrap();
    delete(&store, 40).await;
    let before = store.namespace(acme()).await.unwrap();
    let error = store
        .apply(acme(), None, create("acme", 40))
        .await
        .unwrap_err();
    assert!(matches!(error, ApplyError::Reserved { pipeline_id } if pipeline_id.get() == 40));
    assert_eq!(store.namespace(acme()).await.unwrap(), before);
    assert_eq!(store.snapshot().await.reservations().count(), 2);
}

#[tokio::test]
async fn create_and_replace_refuse_a_spec_from_a_deleted_pipelines_block() {
    let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
        .await
        .unwrap();
    store.apply(acme(), None, create("acme", 1)).await.unwrap();
    delete(&store, 1).await;

    let pipeline = pipeline("globex", 2);
    let pipeline_id = pipeline.pipeline_id;
    let spec = TaskSpecRecord {
        spec_id: SpecId::new(100),
        pipeline_id,
        spec_key: "staging".into(),
        body: TaskSpec::OrgStore {
            org: OrgId::new("acme"),
        },
        parallelism: None,
        input: None,
    };
    let create_invalid = JobSpecMutation::CreatePipeline {
        pipeline,
        specs: vec![spec.clone()],
    };
    assert!(matches!(
        store.apply(globex(), None, create_invalid).await,
        Err(ApplyError::InvalidSpec { .. })
    ));
    assert!(store.namespace(globex()).await.is_none());
    assert_eq!(store.snapshot().await.reservations().count(), 1);

    store
        .apply(globex(), None, create("globex", 2))
        .await
        .unwrap();
    let before = store.namespace(globex()).await.unwrap();
    let replace_invalid = JobSpecMutation::ReplacePipelineSpecs {
        pipeline_id,
        specs: vec![spec],
    };
    assert!(matches!(
        store.apply(globex(), None, replace_invalid).await,
        Err(ApplyError::InvalidSpec { .. })
    ));
    assert_eq!(store.namespace(globex()).await.unwrap(), before);
}

#[tokio::test]
async fn v16_create_follows_the_covering_reservation() {
    let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
        .await
        .unwrap();
    store.apply(acme(), None, run(5)).await.unwrap();

    let err = store
        .apply(globex(), None, create("globex", 3))
        .await
        .unwrap_err();
    assert!(matches!(err, ApplyError::Reserved { .. }));

    store.apply(acme(), None, create("acme", 1)).await.unwrap();
    assert_eq!(
        store.snapshot().await.reservations().count(),
        1,
        "own run: no row"
    );

    store.apply(acme(), None, create("acme", 40)).await.unwrap();
    let rows: Vec<_> = store
        .snapshot()
        .await
        .reservations()
        .map(|r| (r.first.get(), r.last.get()))
        .collect();
    assert_eq!(rows, vec![(1, 5), (40, 40)]);
}

#[tokio::test]
async fn v16_rows_survive_delete_and_reopen() {
    let backend = file_url();
    let url = match &backend {
        CatalogStoreBackend::Sql { url } => url.clone(),
        _ => unreachable!(),
    };
    let store = SqlJobSpecStore::connect(backend).await.unwrap();
    store.apply(acme(), None, run(5)).await.unwrap();
    store.apply(acme(), None, create("acme", 1)).await.unwrap();
    store
        .apply(
            acme(),
            None,
            JobSpecMutation::DeletePipeline {
                pipeline_id: PipelineId::new(1),
            },
        )
        .await
        .unwrap();
    store.apply(acme(), None, table(9)).await.unwrap();
    assert_eq!(store.snapshot().await.reservations().count(), 2);
    drop(store);

    let reopened = SqlJobSpecStore::connect(CatalogStoreBackend::Sql { url })
        .await
        .unwrap();

    let snapshot = reopened.snapshot().await;
    assert_eq!(snapshot.reservations().count(), 2);
    assert!(
        snapshot
            .reservation_of(&TableId(Uuid::from_u128(9)))
            .is_some()
    );
}

fn materialize(org: &str, id: u32, lr: u128) -> (Pipeline, Vec<TaskSpecRecord>) {
    let mut table_pipeline = pipeline(org, id);
    table_pipeline.kind = PipelineKind::Materialize;
    let spec = TaskSpecRecord {
        spec_id: SpecId::new(id * 100),
        pipeline_id: PipelineId::new(id),
        spec_key: "materialize".to_string(),
        body: TaskSpec::Materialize {
            stream: TopicName::new("t"),
            table_id: TableId(Uuid::from_u128(lr)),
            definition_version: 1,
            relation: SpecRelation {
                schema: "stair_lake".to_string(),
                table: format!("t_{lr}"),
            },
        },
        parallelism: None,
        input: None,
    };
    (table_pipeline, vec![spec])
}

fn create_materialize(org: &str, id: u32, lr: u128) -> JobSpecMutation {
    let (pipeline, specs) = materialize(org, id, lr);
    JobSpecMutation::CreatePipeline { pipeline, specs }
}

#[tokio::test]
async fn v32_materialize_rows_follow_the_table_reservation() {
    for backend in [CatalogStoreBackend::Mem, file_url()] {
        let store = SqlJobSpecStore::connect(backend).await.unwrap();

        store.apply(acme(), None, run(5)).await.unwrap();
        let (first, _) = reserve(&store, acme(), table(7)).await.unwrap();
        let (second, _) = reserve(&store, acme(), table(8)).await.unwrap();
        assert_ne!(first, second);
        assert_eq!(reserve(&store, acme(), table(7)).await.unwrap().0, first);

        // Uncovered id, wrong table_id, wrong namespace: all Reserved.
        for bad in [
            create_materialize("acme", 99, 7),
            create_materialize("acme", first, 8),
        ] {
            let err = store.apply(acme(), None, bad).await.unwrap_err();
            assert!(matches!(err, ApplyError::Reserved { .. }));
        }
        let err = store
            .apply(globex(), None, create_materialize("globex", first, 7))
            .await
            .unwrap_err();
        assert!(matches!(err, ApplyError::Reserved { .. }));

        // Not exactly one spec: Reserved.
        let (pipeline, _) = materialize("acme", first, 7);
        let err = store
            .apply(
                acme(),
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline,
                    specs: vec![],
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ApplyError::Reserved { .. }));

        store
            .apply(acme(), None, create_materialize("acme", first, 7))
            .await
            .unwrap();

        // Replace: another table's spec is Reserved; none and the same one are fine.
        let (_, other_table) = materialize("acme", first, 8);
        let err = store
            .apply(
                acme(),
                None,
                JobSpecMutation::ReplacePipelineSpecs {
                    pipeline_id: PipelineId::new(first),
                    specs: other_table,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ApplyError::Reserved { .. }));
        for specs in [vec![], materialize("acme", first, 7).1] {
            store
                .apply(
                    acme(),
                    None,
                    JobSpecMutation::ReplacePipelineSpecs {
                        pipeline_id: PipelineId::new(first),
                        specs,
                    },
                )
                .await
                .unwrap();
        }
        // A table whose pipeline lost its spec keeps its id.
        assert_eq!(reserve(&store, acme(), table(7)).await.unwrap().0, first);
    }
}
