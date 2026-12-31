// SPDX-License-Identifier: Apache-2.0
//! `SqlJobSpecStore` integration tests against the public API.
//!
//! `cases()` yields `Mem` always, plus Postgres when
//! `STAIR_CATALOG_TEST_POSTGRES_URL` is set.
//!
//! ```text
//! docker run --rm -p 5432:5432 -e POSTGRES_PASSWORD=stair postgres:16
//! STAIR_CATALOG_TEST_POSTGRES_URL=postgres://postgres:stair@localhost/postgres \
//!     cargo test -p stair-catalog --test sql_store -- --test-threads=1
//! ```
//!
//! `--test-threads=1` is required (session advisory lock). Ids/namespaces are
//! run-unique so a durable Postgres DB can be reused.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use sqlx::{Connection, PgConnection, SqliteConnection};
use stair_bridge::Secret;
use stair_catalog::{
    AppRecord, AppliedPlanError, AppliedPlanStore, ApplyError, CatalogStoreBackend, CatalogUrl,
    Creation, CredentialStore, DatabaseLoginRow, DeployId, DeployRecord, DeployResult, DeployState,
    Deploys, JobSpecMutation, JobSpecStore, KafkaConnect, Limits, Namespace, OrgDocumentError,
    OrgId, OrgRecord, OrgRecords, Parallelism, PartitionId, Pipeline, PipelineId, PipelineKind,
    ProvisionAction, ProvisionConfig, ProvisionPhase, ProvisionPlan, ProvisionStep, Reserve,
    Revision, RuntimeKey, RwObjectSpec, SchemaName, SecretRef, ServiceTokenRow, SpecId,
    SqlJobSpecStore, TaskSpec, TaskSpecRecord, TokenKind,
};
use uuid::Uuid;

const MAX_PIPELINE_ID: u32 = (u32::MAX - 99) / 100;

/// One backend under test, with a namespace and an id window nothing else uses.
struct Case {
    backend: &'static str,
    store: SqlJobSpecStore,
    ns: Namespace,
    id_base: u32,
}

impl Case {
    fn pipeline(&self, offset: u32) -> Pipeline {
        Pipeline {
            pipeline_id: self.pipeline_id(offset),
            org_id: self.org_id(),
            kind: PipelineKind::Provision,
            phase: ProvisionPhase::Pending,
            parallelism: Parallelism::Partitioned(NonZeroU32::new(1).unwrap()),
        }
    }

    fn spec(&self, offset: u32, pipeline_offset: u32) -> TaskSpecRecord {
        let spec_id = self.spec_id(pipeline_offset, offset);
        TaskSpecRecord {
            spec_id,
            pipeline_id: self.pipeline_id(pipeline_offset),
            spec_key: format!("spec-{}", spec_id.get()),
            body: TaskSpec::OrgStore {
                org: OrgId::new("acme"),
            },
            parallelism: None,
            input: None,
        }
    }

    fn pipeline_id(&self, offset: u32) -> PipelineId {
        PipelineId::new(self.id_base + offset)
    }

    fn spec_id(&self, pipeline_offset: u32, spec_offset: u32) -> SpecId {
        SpecId::new(self.pipeline_id(pipeline_offset).get() * 100 + spec_offset)
    }

    fn org_id(&self) -> OrgId {
        match &self.ns {
            Namespace::Org(org) => org.clone(),
            Namespace::Cluster => unreachable!("cases always use an org namespace"),
        }
    }

    /// `expected: None` — these tests assert on outcomes, not on optimistic
    /// concurrency, except where they say so.
    async fn apply(&self, mutation: JobSpecMutation) -> Result<Revision, ApplyError> {
        self.store
            .apply(self.ns.clone(), None, mutation)
            .await
            .map(|committed| committed.revision)
    }

    async fn create(&self, pipeline: Pipeline, specs: Vec<TaskSpecRecord>) -> Revision {
        self.apply(JobSpecMutation::CreatePipeline { pipeline, specs })
            .await
            .unwrap_or_else(|e| panic!("[{}] create should commit: {e}", self.backend))
    }

    async fn doc(&self) -> std::sync::Arc<stair_catalog::NamespaceDoc> {
        self.store
            .namespace(self.ns.clone())
            .await
            .unwrap_or_else(|| panic!("[{}] namespace should exist", self.backend))
    }
}

fn sql_backend(url: &str) -> CatalogStoreBackend {
    CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(url).unwrap_or_else(|e| panic!("valid catalog url {url}: {e}")),
    }
}

/// A fresh store per backend. Ids and the namespace are unique per case so a
/// durable Postgres can be reused across runs without leftover rows colliding.
async fn cases() -> Vec<Case> {
    static SEQ: AtomicU32 = AtomicU32::new(0);
    /// Each case owns this many consecutive ids.
    const WINDOW: u32 = 64;

    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .subsec_nanos();
    let windows = MAX_PIPELINE_ID / WINDOW;
    let id_base = (nanos.wrapping_add(seq) % windows) * WINDOW;
    let ns = Namespace::Org(OrgId::new(format!("test{id_base}")));

    let mut backends = vec![("sqlite::memory:", CatalogStoreBackend::Mem)];
    if let Ok(url) = std::env::var("STAIR_CATALOG_TEST_POSTGRES_URL") {
        backends.push(("postgres", sql_backend(&url)));
    }

    let mut cases = Vec::with_capacity(backends.len());
    for (backend, spec) in backends {
        let store = SqlJobSpecStore::connect(spec)
            .await
            .unwrap_or_else(|e| panic!("[{backend}] connect should succeed: {e}"));
        cases.push(Case {
            backend,
            store,
            ns: ns.clone(),
            id_base,
        });
    }
    cases
}

#[tokio::test]
async fn create_pipeline_bumps_revision_and_updates_cache() {
    for case in cases().await {
        let pipeline = case.pipeline(1);
        let spec = case.spec(10, 1);

        let revision = case.create(pipeline.clone(), vec![spec.clone()]).await;
        assert_eq!(revision, Revision::new(1), "[{}]", case.backend);

        let doc = case.doc().await;
        assert_eq!(doc.revision, Revision::new(1), "[{}]", case.backend);
        assert_eq!(
            doc.pipelines.get(&pipeline.pipeline_id),
            Some(&pipeline),
            "[{}]",
            case.backend
        );
        assert_eq!(
            doc.specs.get(&spec.spec_id),
            Some(&spec),
            "[{}]",
            case.backend
        );
    }
}

#[tokio::test]
async fn batch_kind_round_trips_through_sql_store() {
    for case in cases().await {
        let mut pipeline = case.pipeline(1);
        pipeline.kind = PipelineKind::Batch;
        let spec = TaskSpecRecord {
            spec_id: case.spec_id(1, 10),
            pipeline_id: case.pipeline_id(1),
            spec_key: format!("spec-{}", case.spec_id(1, 10).get()),
            body: TaskSpec::Batch,
            parallelism: None,
            input: Some(r#"{"workflows":[]}"#.to_string()),
        };

        case.create(pipeline.clone(), vec![spec.clone()]).await;

        let doc = case.doc().await;
        let stored = doc
            .pipelines
            .get(&pipeline.pipeline_id)
            .unwrap_or_else(|| panic!("[{}] batch pipeline should be stored", case.backend));
        assert_eq!(stored.kind, PipelineKind::Batch, "[{}]", case.backend);
        assert_eq!(
            PipelineKind::parse(stored.kind.as_str()),
            Some(PipelineKind::Batch),
            "[{}]",
            case.backend
        );
        assert_eq!(
            doc.specs.get(&spec.spec_id),
            Some(&spec),
            "[{}]",
            case.backend
        );
    }
}

#[tokio::test]
async fn duplicate_create_pipeline_is_already_exists_and_does_not_bump() {
    for case in cases().await {
        let pipeline = case.pipeline(1);
        case.create(pipeline.clone(), vec![]).await;

        let err = case
            .apply(JobSpecMutation::CreatePipeline {
                pipeline: pipeline.clone(),
                specs: vec![],
            })
            .await
            .expect_err("duplicate create should be rejected");
        assert!(
            matches!(err, ApplyError::AlreadyExists { pipeline_id } if pipeline_id == pipeline.pipeline_id),
            "[{}] got {err:?}",
            case.backend
        );

        assert_eq!(
            case.doc().await.revision,
            Revision::new(1),
            "[{}] a rejected apply must not bump",
            case.backend
        );
    }
}

#[tokio::test]
async fn expected_revision_mismatch_is_conflict() {
    for case in cases().await {
        let err = case
            .store
            .apply(
                case.ns.clone(),
                Some(Revision::new(5)),
                JobSpecMutation::CreatePipeline {
                    pipeline: case.pipeline(1),
                    specs: vec![],
                },
            )
            .await
            .expect_err("stale expected revision should conflict");

        assert!(
            matches!(
                err,
                ApplyError::RevisionConflict { expected, actual }
                    if expected == Revision::new(5) && actual == Revision::new(0)
            ),
            "[{}] got {err:?}",
            case.backend
        );
    }
}

#[tokio::test]
async fn illegal_provision_phase_transition_is_rejected() {
    for case in cases().await {
        let pipeline = case.pipeline(1);
        case.create(pipeline.clone(), vec![]).await;

        let err = case
            .apply(JobSpecMutation::SetProvisionPhase {
                pipeline_id: pipeline.pipeline_id,
                phase: ProvisionPhase::Ready,
            })
            .await
            .expect_err("Pending -> Ready should be rejected");

        assert!(
            matches!(
                err,
                ApplyError::IllegalTransition {
                    from: ProvisionPhase::Pending,
                    to: ProvisionPhase::Ready
                }
            ),
            "[{}] got {err:?}",
            case.backend
        );
    }
}

#[tokio::test]
async fn legal_provision_phase_transition_updates_cache_and_bumps_revision() {
    for case in cases().await {
        let pipeline = case.pipeline(1);
        case.create(pipeline.clone(), vec![]).await;

        case.apply(JobSpecMutation::SetProvisionPhase {
            pipeline_id: pipeline.pipeline_id,
            phase: ProvisionPhase::Provisioning,
        })
        .await
        .expect("Pending -> Provisioning is a legal edge");

        let doc = case.doc().await;
        assert_eq!(
            doc.pipelines[&pipeline.pipeline_id].phase,
            ProvisionPhase::Provisioning,
            "[{}]",
            case.backend
        );
        assert_eq!(doc.revision, Revision::new(2), "[{}]", case.backend);
    }
}

#[tokio::test]
async fn delete_missing_pipeline_is_not_found() {
    for case in cases().await {
        let missing = case.pipeline_id(99);
        let err = case
            .apply(JobSpecMutation::DeletePipeline {
                pipeline_id: missing,
            })
            .await
            .expect_err("deleting an absent pipeline should be NotFound");

        assert!(
            matches!(err, ApplyError::NotFound { pipeline_id } if pipeline_id == missing),
            "[{}] got {err:?}",
            case.backend
        );
    }
}

#[tokio::test]
async fn delete_pipeline_removes_its_specs_and_bindings() {
    for case in cases().await {
        let pipeline = case.pipeline(1);
        let spec = case.spec(10, 1);
        case.create(pipeline.clone(), vec![spec.clone()]).await;
        case.apply(JobSpecMutation::SetPartitionBinding {
            spec_id: spec.spec_id,
            partitions: vec![PartitionId::new(0)],
        })
        .await
        .expect("binding a partition to a live spec should commit");

        case.apply(JobSpecMutation::DeletePipeline {
            pipeline_id: pipeline.pipeline_id,
        })
        .await
        .expect("delete should commit");

        let doc = case.doc().await;
        assert!(
            !doc.pipelines.contains_key(&pipeline.pipeline_id),
            "[{}]",
            case.backend
        );
        assert!(doc.specs.is_empty(), "[{}] specs cascade", case.backend);
        assert!(
            doc.partition_bindings.is_empty(),
            "[{}] bindings cascade",
            case.backend
        );
    }
}

#[tokio::test]
async fn snapshot_is_stable_across_commits() {
    for case in cases().await {
        case.create(case.pipeline(1), vec![]).await;
        let held = case.store.snapshot().await;

        case.create(case.pipeline(2), vec![]).await;

        let doc = held
            .namespace(&case.ns)
            .expect("held snapshot has the namespace");
        assert_eq!(
            doc.revision,
            Revision::new(1),
            "[{}] a snapshot must not observe a later commit",
            case.backend
        );
        assert!(
            !doc.pipelines.contains_key(&case.pipeline_id(2)),
            "[{}] a snapshot must not observe a later commit",
            case.backend
        );
        assert_eq!(
            case.store
                .snapshot()
                .await
                .namespace(&case.ns)
                .unwrap()
                .revision,
            Revision::new(2),
            "[{}] a fresh snapshot does observe it",
            case.backend
        );
    }
}

#[tokio::test]
async fn bell_fires_once_per_commit() {
    for case in cases().await {
        let mut rx = case.store.watch();
        case.create(case.pipeline(1), vec![]).await;

        tokio::time::timeout(Duration::from_secs(5), rx.changed())
            .await
            .unwrap_or_else(|_| panic!("[{}] bell should fire promptly", case.backend))
            .unwrap_or_else(|_| panic!("[{}] sender still alive", case.backend));
    }
}

#[tokio::test]
async fn rejected_apply_does_not_ring_the_bell() {
    for case in cases().await {
        let mut rx = case.store.watch();

        case.apply(JobSpecMutation::DeletePipeline {
            pipeline_id: case.pipeline_id(99),
        })
        .await
        .expect_err("deleting an absent pipeline should fail");

        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.changed())
                .await
                .is_err(),
            "[{}] a rejected apply must not wake the reconcile loop",
            case.backend
        );
    }
}

/// Restart durability (§13). Not runnable on `Mem` — an in-memory SQLite
/// database dies with its connection by design (§6) — so this one uses a
/// temp file, plus the env-gated Postgres if present.
#[tokio::test]
async fn restart_preserves_state_and_revisions() {
    let path = std::env::temp_dir().join(format!(
        "stair_catalog_restart_{}_{}.db",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);

    let mut urls = vec![format!("sqlite://{}", path.display())];
    if let Ok(url) = std::env::var("STAIR_CATALOG_TEST_POSTGRES_URL") {
        urls.push(url);
    }

    for url in urls {
        let ns = Namespace::Org(OrgId::new(format!(
            "restart{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .subsec_nanos()
        )));
        let pipeline = Pipeline {
            pipeline_id: PipelineId::new(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .subsec_nanos()
                    % MAX_PIPELINE_ID
                    + 1,
            ),
            org_id: match &ns {
                Namespace::Org(org) => org.clone(),
                Namespace::Cluster => unreachable!(),
            },
            kind: PipelineKind::Provision,
            phase: ProvisionPhase::Pending,
            parallelism: Parallelism::Singleton,
        };

        {
            let store = SqlJobSpecStore::connect(sql_backend(&url))
                .await
                .expect("connect should succeed");
            store
                .apply(
                    ns.clone(),
                    None,
                    JobSpecMutation::CreatePipeline {
                        pipeline: pipeline.clone(),
                        specs: vec![],
                    },
                )
                .await
                .expect("create should commit");
        }

        let reloaded = SqlJobSpecStore::connect(sql_backend(&url))
            .await
            .expect("reconnect should succeed");
        let doc = reloaded
            .namespace(ns)
            .await
            .expect("namespace survives restart");
        assert_eq!(doc.revision, Revision::new(1));
        assert_eq!(doc.pipelines.get(&pipeline.pipeline_id), Some(&pipeline));
    }

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn in_memory_sqlite_url_is_rejected_under_sql() {
    for url in [
        "sqlite::memory:",
        "sqlite://:memory:",
        "sqlite://file::memory:?cache=shared",
        "sqlite:///tmp/x.db?mode=memory",
    ] {
        let result = SqlJobSpecStore::connect(sql_backend(url)).await;
        let err = match result {
            Ok(_) => panic!("{url} should be rejected under Sql — use Mem"),
            Err(err) => err,
        };
        let text = err.to_string();
        assert!(
            !text.contains(url),
            "BackendError must not echo the DSN: {text}"
        );
        assert!(text.contains("sqlite"), "{text}");
        assert!(text.contains("CatalogStoreBackend::Sql"), "{text}");
    }
}

#[test]
fn unsupported_url_scheme_is_rejected() {
    let dsn = "mysql://root:secret@localhost/stair";
    let err = CatalogUrl::parse(dsn).expect_err("MySQL is not a supported catalog backend");
    let text = err.to_string();
    assert!(!text.contains(dsn), "{text}");
    assert!(!text.contains("secret"), "{text}");
    assert!(!text.contains("mysql://"), "{text}");
}

/// The Postgres single-writer guard (§6, locked Q7-A). Env-gated *and*
/// `#[ignore]`d: it deliberately opens a second store against the same
/// database, which every other test in this file must not do.
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn postgres_refuses_a_second_writer() {
    let Ok(url) = std::env::var("STAIR_CATALOG_TEST_POSTGRES_URL") else {
        return;
    };

    let first = SqlJobSpecStore::connect(sql_backend(&url))
        .await
        .expect("first connect should acquire the advisory lock");

    let second = SqlJobSpecStore::connect(sql_backend(&url)).await;
    assert!(
        second.is_err(),
        "a second connect while the first is alive should fail fast"
    );

    drop(first);
}

/// P13.10 D7: 20 inserts for one key at once, bounded at two, leave two rows.
#[tokio::test]
async fn p1310_parallel_bounded_inserts_never_pass_the_bound() {
    for case in cases().await {
        let backend = case.backend;
        let key_id = uuid::Uuid::new_v4();
        let store = Arc::new(case.store);
        let row = |key_id| ServiceTokenRow {
            id: uuid::Uuid::new_v4(),
            org: Some(OrgId::new(format!("p1310-{}", case.id_base))),
            name: "bot".to_owned(),
            hash: [1; 32],
            role: Some("reader".to_owned()),
            kind: TokenKind::Service,
            key_id,
        };
        let inserts: Vec<_> = (0..20)
            .map(|_| {
                let (store, row) = (Arc::clone(&store), row(Some(key_id)));
                tokio::spawn(async move { store.insert_service_token(row, Some(2)).await })
            })
            .collect();
        let mut inserted = 0;
        for insert in inserts {
            inserted += u32::from(insert.await.expect("join").expect("insert"));
        }
        assert_eq!(inserted, 2, "[{backend}]");
        let org = OrgId::new(format!("p1310-{}", case.id_base));
        let held = store.service_tokens(Some(&org)).await.expect("list");
        assert_eq!(held.len(), 2, "[{backend}]");
        // A project key has no bound.
        let unbounded = store.insert_service_token(row(Some(key_id)), None).await;
        assert!(unbounded.expect("insert"), "[{backend}]");
        store.delete_org(&org).await.expect("cleanup");
    }
}

/// P13.13 PD9: one login row for each org, written over, and gone with its org.
#[tokio::test]
async fn p1313_an_org_has_one_database_login_until_it_is_deleted() {
    for case in cases().await {
        let backend = case.backend;
        let store = case.store;
        let row = |org: &str, sealed: u8, key_id: &str| DatabaseLoginRow {
            org: OrgId::new(format!("{org}-{}", case.id_base)),
            sealed: vec![sealed],
            key_id: key_id.to_owned(),
        };
        let (acme, beta) = (row("p1313a", 1, "k1"), row("p1313b", 2, "k1"));
        let held = async |org: &OrgId| store.database_login(org).await.expect("read");

        assert_eq!(held(&acme.org).await, None, "[{backend}]");
        store.put_database_login(acme.clone()).await.expect("put");
        store.put_database_login(beta.clone()).await.expect("put");
        assert_eq!(held(&acme.org).await, Some(acme.clone()), "[{backend}]");

        let resealed = row("p1313a", 3, "k2");
        store
            .put_database_login(resealed.clone())
            .await
            .expect("put");
        assert_eq!(held(&acme.org).await, Some(resealed), "[{backend}]");

        store
            .delete_database_login(&acme.org)
            .await
            .expect("delete");
        assert_eq!(held(&acme.org).await, None, "[{backend}]");
        assert_eq!(held(&beta.org).await, Some(beta.clone()), "[{backend}]");

        store.delete_org(&beta.org).await.expect("delete org");
        assert_eq!(held(&beta.org).await, None, "[{backend}]");
    }
}

#[tokio::test]
async fn partial_row_failure_commits_nothing() {
    for case in cases().await {
        case.create(case.pipeline(1), vec![case.spec(10, 1)]).await;
        let before = case.doc().await;

        let colliding = case.spec(11, 2);
        let err = case
            .apply(JobSpecMutation::CreatePipeline {
                pipeline: case.pipeline(2),
                specs: vec![colliding.clone(), colliding],
            })
            .await
            .expect_err("a duplicate spec_id inside one mutation must fail the row-op loop");
        assert!(
            matches!(err, ApplyError::Backend(_)),
            "[{}] unique-constraint failure is a backend error, got {err:?}",
            case.backend
        );

        let after = case.doc().await;
        assert_eq!(after.revision, before.revision, "[{}]", case.backend);
        assert_eq!(
            after.pipelines.len(),
            before.pipelines.len(),
            "[{}] a rolled-back create must not leave a pipeline row",
            case.backend
        );
        assert_eq!(
            after.specs.len(),
            before.specs.len(),
            "[{}] a rolled-back create must not leave a spec row",
            case.backend
        );
        assert!(
            !after.pipelines.contains_key(&case.pipeline_id(2)),
            "[{}]",
            case.backend
        );
    }

    let path = std::env::temp_dir().join(format!(
        "stair_catalog_partial_{}_{}.db",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let url = format!("sqlite://{}", path.display());
    let ns = Namespace::Org(OrgId::new(format!(
        "partial{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .subsec_nanos()
    )));
    let pipeline = Pipeline {
        pipeline_id: PipelineId::new(1),
        org_id: match &ns {
            Namespace::Org(org) => org.clone(),
            Namespace::Cluster => unreachable!(),
        },
        kind: PipelineKind::Provision,
        phase: ProvisionPhase::Pending,
        parallelism: Parallelism::Singleton,
    };
    let colliding = TaskSpecRecord {
        spec_id: SpecId::new(211),
        pipeline_id: PipelineId::new(2),
        spec_key: "spec-211".to_string(),
        body: TaskSpec::OrgStore {
            org: OrgId::new("acme"),
        },
        parallelism: None,
        input: None,
    };

    {
        let store = SqlJobSpecStore::connect(sql_backend(&url))
            .await
            .expect("connect should succeed");
        store
            .apply(
                ns.clone(),
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline: pipeline.clone(),
                    specs: vec![],
                },
            )
            .await
            .expect("seed create should commit");
        store
            .apply(
                ns.clone(),
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline: Pipeline {
                        pipeline_id: PipelineId::new(2),
                        ..pipeline.clone()
                    },
                    specs: vec![colliding.clone(), colliding],
                },
            )
            .await
            .expect_err("duplicate spec_id must roll back");
    }

    let reloaded = SqlJobSpecStore::connect(sql_backend(&url))
        .await
        .expect("reconnect should succeed");
    let doc = reloaded
        .namespace(ns)
        .await
        .expect("namespace survives the rolled-back apply");
    assert_eq!(doc.revision, Revision::new(1));
    assert_eq!(doc.pipelines.len(), 1);
    assert!(doc.pipelines.contains_key(&PipelineId::new(1)));
    assert!(!doc.pipelines.contains_key(&PipelineId::new(2)));
    assert!(doc.specs.is_empty());

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn rejected_apply_leaves_the_same_snapshot_arc() {
    for case in cases().await {
        case.create(case.pipeline(1), vec![]).await;

        let cases: [(&str, Option<Revision>, JobSpecMutation); 4] = [
            (
                "RevisionConflict",
                Some(Revision::new(5)),
                JobSpecMutation::CreatePipeline {
                    pipeline: case.pipeline(2),
                    specs: vec![],
                },
            ),
            (
                "AlreadyExists",
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline: case.pipeline(1),
                    specs: vec![],
                },
            ),
            (
                "NotFound",
                None,
                JobSpecMutation::DeletePipeline {
                    pipeline_id: case.pipeline_id(99),
                },
            ),
            (
                "IllegalTransition",
                None,
                JobSpecMutation::SetProvisionPhase {
                    pipeline_id: case.pipeline_id(1),
                    phase: ProvisionPhase::Ready,
                },
            ),
        ];

        for (name, expected, mutation) in cases {
            let before = case.store.snapshot().await;
            let mut rx = case.store.watch();

            case.store
                .apply(case.ns.clone(), expected, mutation)
                .await
                .expect_err("typed rejections must not commit");

            let after = case.store.snapshot().await;
            assert!(
                Arc::ptr_eq(&before, &after),
                "[{}] {name}: a rejected apply must keep the same snapshot Arc",
                case.backend
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(100), rx.changed())
                    .await
                    .is_err(),
                "[{}] {name}: a rejected apply must not ring the bell",
                case.backend
            );
        }
    }
}

#[tokio::test]
async fn readers_only_ever_see_committed_pairs() {
    const N: u64 = 16;
    let store = Arc::new(
        SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .expect("mem catalog connects"),
    );
    let ns = Namespace::Org(OrgId::new("pairs"));

    let reader = {
        let store = Arc::clone(&store);
        let ns = ns.clone();
        tokio::spawn(async move {
            let mut last = 0;
            for _ in 0..100_000 {
                let snap = store.snapshot().await;
                if let Some(doc) = snap.namespace(&ns) {
                    assert_eq!(
                        doc.revision.get() as usize,
                        doc.pipelines.len(),
                        "a reader must never see a revision without its rows"
                    );
                    last = doc.revision.get();
                    if last == N {
                        break;
                    }
                }
            }
            last
        })
    };

    for offset in 1..=N {
        let id = u32::try_from(offset).expect("N fits in u32");
        store
            .apply(
                ns.clone(),
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline: Pipeline {
                        pipeline_id: PipelineId::new(id),
                        org_id: OrgId::new("pairs"),
                        kind: PipelineKind::Provision,
                        phase: ProvisionPhase::Pending,
                        parallelism: Parallelism::Singleton,
                    },
                    specs: vec![],
                },
            )
            .await
            .unwrap_or_else(|e| panic!("create {offset} should commit: {e}"));
    }

    let last = reader.await.expect("reader task does not panic");
    assert_eq!(
        last, N,
        "the reader must observe the final committed revision"
    );
    let doc = store
        .namespace(ns)
        .await
        .expect("namespace exists after N creates");
    assert_eq!(doc.revision, Revision::new(N));
    assert_eq!(doc.pipelines.len(), N as usize);
}

// --- applied plan (P2.17): the last ProvisionConfig an apply run reached
// Ready with. Observed state, so no revision and no bell.

fn applied_config(org: &OrgId, password: SecretRef) -> ProvisionConfig {
    ProvisionConfig::new(
        ProvisionPlan::new(
            org.clone(),
            vec![ProvisionStep::new(
                RwObjectSpec::Schema {
                    name: SchemaName::Staging,
                },
                ProvisionAction::Ensure,
                Vec::new(),
            )],
        ),
        Some(KafkaConnect::new(
            "broker:9092",
            None,
            None,
            Some("user".to_owned()),
            Some(password),
        )),
        3,
    )
}

/// T1.
#[tokio::test]
async fn applied_plan_put_then_load_round_trips() {
    for case in cases().await {
        let id = case.pipeline_id(1);
        let config = applied_config(&case.org_id(), SecretRef::named("kafka-password"));

        AppliedPlanStore::put(&case.store, id, &config)
            .await
            .unwrap_or_else(|e| panic!("[{}] put: {e}", case.backend));
        let loaded = AppliedPlanStore::load(&case.store)
            .await
            .unwrap_or_else(|e| panic!("[{}] load: {e}", case.backend));

        assert_eq!(loaded.get(&id), Some(&config), "[{}]", case.backend);
    }
}

/// T2 (G4): a literal credential refuses the write, before any SQL.
#[tokio::test]
async fn applied_plan_put_refuses_a_secret_literal_and_writes_no_row() {
    for case in cases().await {
        let id = case.pipeline_id(2);
        let config = applied_config(
            &case.org_id(),
            SecretRef::Literal(Secret::new("hunter2".to_owned())),
        );

        let err = AppliedPlanStore::put(&case.store, id, &config)
            .await
            .expect_err("a secret literal cannot be persisted");
        assert!(
            matches!(err, AppliedPlanError::Decode { column: "config" }),
            "[{}] {err}",
            case.backend
        );
        assert!(!err.to_string().contains("hunter2"), "[{}]", case.backend);

        let loaded = AppliedPlanStore::load(&case.store)
            .await
            .unwrap_or_else(|e| panic!("[{}] load: {e}", case.backend));
        assert!(!loaded.contains_key(&id), "[{}]", case.backend);
    }
}

/// T4.
#[tokio::test]
async fn applied_plan_forget_removes_the_row_and_an_absent_id_is_a_no_op() {
    for case in cases().await {
        let id = case.pipeline_id(3);
        AppliedPlanStore::forget(&case.store, id)
            .await
            .unwrap_or_else(|e| panic!("[{}] forget of an absent id: {e}", case.backend));

        let config = applied_config(&case.org_id(), SecretRef::named("kafka-password"));
        AppliedPlanStore::put(&case.store, id, &config)
            .await
            .unwrap_or_else(|e| panic!("[{}] put: {e}", case.backend));
        AppliedPlanStore::forget(&case.store, id)
            .await
            .unwrap_or_else(|e| panic!("[{}] forget: {e}", case.backend));

        let loaded = AppliedPlanStore::load(&case.store)
            .await
            .unwrap_or_else(|e| panic!("[{}] load: {e}", case.backend));
        assert!(!loaded.contains_key(&id), "[{}]", case.backend);
    }
}

/// T3: a corrupt `config` column names itself at the store boundary. Needs raw
/// SQL, so it uses a temp file rather than `Mem`.
#[tokio::test]
async fn applied_plan_corrupt_config_column_is_a_decode_error() {
    let path = std::env::temp_dir().join(format!(
        "stair_catalog_applied_{}_{}.db",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let dsn = format!("sqlite://{}", path.display());
    let org = OrgId::new("acme");
    let id = PipelineId::new(7);

    {
        let store = SqlJobSpecStore::connect(sql_backend(&dsn))
            .await
            .expect("connect should succeed");
        AppliedPlanStore::put(&store, id, &applied_config(&org, SecretRef::named("p")))
            .await
            .expect("put should commit");
    }

    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&dsn)
        .await
        .expect("side pool");
    sqlx::query("UPDATE applied_plan SET config = '{not json' WHERE pipeline_id = $1")
        .bind(i64::from(id.get()))
        .execute(&pool)
        .await
        .expect("corrupt the row");
    pool.close().await;

    let store = SqlJobSpecStore::connect(sql_backend(&dsn))
        .await
        .expect("reconnect should succeed");
    let err = AppliedPlanStore::load(&store)
        .await
        .expect_err("a corrupt config column must not decode");
    assert!(
        matches!(err, AppliedPlanError::Decode { column: "config" }),
        "{err}"
    );

    let _ = std::fs::remove_file(&path);
}

/// Reservation rules on every backend. Ids are relative: a durable Postgres
/// already holds other runs' rows.
#[tokio::test]
async fn reservations_hand_out_each_id_once() {
    for case in cases().await {
        let backend = case.backend;
        let reserve = |ns: Namespace, mutation| {
            let store = &case.store;
            async move { store.apply(ns, None, mutation).await }
        };
        let run = |width| {
            JobSpecMutation::ReservePipelineIds(Reserve::Run(NonZeroU32::new(width).unwrap()))
        };
        let other_org = OrgId::new(format!("other{}", case.id_base));
        let other = Namespace::Org(other_org.clone());

        let first = reserve(case.ns.clone(), run(5))
            .await
            .unwrap()
            .reserved
            .unwrap();
        let second = reserve(case.ns.clone(), run(5))
            .await
            .unwrap()
            .reserved
            .unwrap();
        assert_eq!(
            second.get(),
            first.get() + 5,
            "[{backend}] runs do not overlap"
        );

        let inside = Pipeline {
            pipeline_id: first,
            org_id: other_org,
            ..case.pipeline(0)
        };
        let refused = reserve(
            other,
            JobSpecMutation::CreatePipeline {
                pipeline: inside,
                specs: vec![],
            },
        )
        .await;
        assert!(
            matches!(refused, Err(ApplyError::Reserved { pipeline_id }) if pipeline_id == first),
            "[{backend}] another namespace cannot create inside the run"
        );

        let own = Pipeline {
            pipeline_id: first,
            ..case.pipeline(0)
        };
        case.apply(JobSpecMutation::CreatePipeline {
            pipeline: own,
            specs: vec![],
        })
        .await
        .unwrap_or_else(|e| panic!("[{backend}] own run id creates: {e}"));
    }
}

#[tokio::test]
async fn runtime_key_set_app_upserts_and_reads_the_id_back() {
    for case in cases().await {
        let org = case.org_id();
        let app = |production, key_id| AppRecord {
            app: "web".to_owned(),
            production,
            runtime: Some(RuntimeKey {
                principal: "service:web-runtime".to_owned(),
                key_id,
            }),
        };
        // The first write inserts the missing record; the second updates it.
        for record in [
            app(false, None),
            app(true, Some(uuid::Uuid::from_u128(u128::from(case.id_base)))),
        ] {
            case.store.set_app(&org, &record).await.unwrap();
            assert_eq!(
                case.store.app(&org).await.unwrap(),
                Some(record),
                "[{}]",
                case.backend
            );
        }
    }
}

/// Runs one statement beside the store, to see and to age what the store wrote.
async fn raw_sql(url: &str, sql: &str) -> Vec<String> {
    if url.starts_with("sqlite:") {
        let mut conn = SqliteConnection::connect(url).await.unwrap();
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut conn)
            .await
            .unwrap()
    } else {
        let mut conn = PgConnection::connect(url).await.unwrap();
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(&mut conn)
            .await
            .unwrap()
    }
}

/// Reserves a project and returns the record of one deploy of it, not yet written.
async fn unwritten_deploy(store: &SqlJobSpecStore, creation: bool) -> DeployRecord {
    let org = OrgId::new(format!("p1311{}", Uuid::new_v4().simple()));
    let record = OrgRecord {
        org: org.clone(),
        creator: org.as_str().to_owned(),
        name: "p".to_owned(),
        organization: None,
        app: None,
    };
    let no_limits = Limits {
        per_creator: None,
        ceiling: None,
    };
    store.reserve(&record, &no_limits, None).await.unwrap();
    DeployRecord {
        id: DeployId::new(Uuid::new_v4()),
        org,
        caller: "user:a".to_owned(),
        request: b"secret-document\0\xff".to_vec(),
        creation: creation.then(|| Creation {
            first_admin: Some("user:a".to_owned()),
        }),
        limit: Duration::from_millis(90_500),
        state: DeployState::Unfinished { cuts: 0 },
    }
}

/// The creator is the org id, so this counts one project.
async fn live_projects(store: &SqlJobSpecStore, record: &DeployRecord) -> u64 {
    store.by_creator(record.org.as_str(), 1).await.unwrap().1
}

async fn state_of(store: &SqlJobSpecStore, id: DeployId) -> Option<DeployState> {
    store.find(id).await.unwrap().map(|record| record.state)
}

/// P13.11 V15 and V16.
async fn deploy_record(url: &str) {
    let store = SqlJobSpecStore::connect(sql_backend(url)).await.unwrap();

    let creation = unwritten_deploy(&store, true).await;
    let id = creation.id;
    store.begin(&creation).await.unwrap();
    assert_eq!(store.find(id).await.unwrap(), Some(creation.clone()));
    assert_eq!(
        store.unfinished(Some(&creation.org)).await.unwrap(),
        vec![creation.clone()]
    );
    assert!(store.unfinished(None).await.unwrap().contains(&creation));
    assert!(!format!("{creation:?}").contains("request"));

    // V15: no other column holds a decoded copy of the request.
    let other_columns = raw_sql(
        url,
        &format!(
            "SELECT org || '|' || caller || '|' || COALESCE(first_admin, '') || '|' \
             || COALESCE(message, '') || '|' \
             || CASE WHEN reply IS NULL THEN '' ELSE 'has a reply' END \
             FROM deploy WHERE id = '{}'",
            id.get()
        ),
    )
    .await;
    assert_eq!(
        other_columns,
        vec![format!("{}|user:a|user:a||", creation.org.as_str())]
    );

    assert_eq!(store.resume(id).await.unwrap(), 1);
    assert_eq!(store.resume(id).await.unwrap(), 2);
    assert_eq!(
        state_of(&store, id).await,
        Some(DeployState::Unfinished { cuts: 2 })
    );

    // A failed creation drops its project; a result is stored once.
    let failed = DeployResult::Err {
        code: 9,
        message: "no".to_owned(),
    };
    assert_eq!(live_projects(&store, &creation).await, 1);
    store.finish(id, &failed).await.unwrap();
    assert_eq!(live_projects(&store, &creation).await, 0);
    assert!(
        store
            .unfinished(Some(&creation.org))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.finish(id, &DeployResult::Ok(vec![1])).await.is_err());
    assert!(store.resume(id).await.is_err());
    assert_eq!(
        state_of(&store, id).await,
        Some(DeployState::Done(failed.clone()))
    );

    // Neither a successful creation nor a failed change drops a project. An empty reply is a
    // result too.
    for (creates, result) in [
        (true, DeployResult::Ok(Vec::new())),
        (false, failed.clone()),
    ] {
        let record = unwritten_deploy(&store, creates).await;
        store.begin(&record).await.unwrap();
        store.finish(record.id, &result).await.unwrap();
        assert_eq!(live_projects(&store, &record).await, 1);
        assert_eq!(
            state_of(&store, record.id).await,
            Some(DeployState::Done(result))
        );
    }

    // V16: `begin` deletes a result older than a day, and only that.
    let [young, old, unfinished, next] = [
        unwritten_deploy(&store, false).await,
        unwritten_deploy(&store, false).await,
        unwritten_deploy(&store, false).await,
        unwritten_deploy(&store, false).await,
    ];
    for (record, hours) in [(&young, 23), (&old, 25)] {
        store.begin(record).await.unwrap();
        store
            .finish(record.id, &DeployResult::Ok(vec![1]))
            .await
            .unwrap();
        let at = (DateTime::<Utc>::from(SystemTime::now()) - TimeDelta::hours(hours))
            .to_rfc3339_opts(SecondsFormat::Micros, true);
        raw_sql(
            url,
            &format!(
                "UPDATE deploy SET finished_at = '{at}' WHERE id = '{}'",
                record.id.get()
            ),
        )
        .await;
    }
    store.begin(&unfinished).await.unwrap();
    store.begin(&next).await.unwrap();
    assert!(state_of(&store, young.id).await.is_some());
    assert!(state_of(&store, old.id).await.is_none());
    assert!(state_of(&store, unfinished.id).await.is_some());

    // V16: after a newer epoch, nothing is written.
    raw_sql(url, "UPDATE owner_fence SET epoch = epoch + 1").await;
    let id = unfinished.id;
    let again = DeployRecord {
        id: DeployId::new(Uuid::new_v4()),
        ..unfinished.clone()
    };
    for refused in [
        store.finish(id, &DeployResult::Ok(vec![1])).await,
        store.resume(id).await.map(drop),
        store.begin(&again).await,
    ] {
        assert!(
            matches!(refused, Err(OrgDocumentError::Fenced)),
            "{refused:?}"
        );
    }
    let row = raw_sql(
        url,
        &format!(
            "SELECT CAST(cuts AS TEXT) FROM deploy WHERE id = '{}' AND finished_at IS NULL",
            id.get()
        ),
    )
    .await;
    assert_eq!(row, vec!["0"]);
}

#[tokio::test]
async fn p1311_deploy_record_on_sqlite() {
    let path = std::env::temp_dir().join(format!("stair_deploy_{}.db", Uuid::new_v4().simple()));
    deploy_record(&format!("sqlite://{}", path.display())).await;
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn p1311_deploy_record_on_postgres() {
    let url =
        std::env::var("STAIR_CATALOG_TEST_POSTGRES_URL").expect("STAIR_CATALOG_TEST_POSTGRES_URL");
    deploy_record(&url).await;
}
