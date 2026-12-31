// SPDX-License-Identifier: Apache-2.0
//! `CdcReconciler::tick` against an in-memory catalog and fakes for the org database, the mirror
//! summary and the generation objects (P12.38 § 5, V19 to V22).

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use stair_catalog::{
    CatalogStoreBackend, OrgDocumentError, Parallelism, Pipeline, PipelineKind, ProvisionPhase,
    Reserve, SpecId, SqlJobSpecStore, StoredOrgDocument,
};
use stair_codec::PositionClass;
use uuid::Uuid;

use super::config::tests::declared;
use super::generation::Copied;
use super::*;
use crate::command::mailbox;

const TABLE: u128 = 7;

fn org() -> OrgId {
    OrgId::new("acme")
}

fn lr() -> TableId {
    TableId(Uuid::from_u128(TABLE))
}

#[derive(Default)]
struct FakeDb {
    requests: Mutex<Vec<StoredRequest>>,
    answered: Mutex<Vec<i64>>,
    copies: Mutex<Vec<TableCopy>>,
    live: Mutex<Vec<String>>,
    resets: AtomicUsize,
    /// The epoch every `reset_stale` was asked about.
    stale_checks: Mutex<Vec<u32>>,
    ensured: Mutex<Vec<String>>,
    dropped: Mutex<Vec<(String, String)>>,
    /// The org database lacks the relay's tables.
    unprovisioned: std::sync::atomic::AtomicBool,
    /// WAL the inactive slot retains; `None` is an active or absent slot.
    retained: Mutex<Option<u64>>,
    /// `poll` fails, as a later step of a tick can.
    poll_fails: AtomicBool,
}

#[async_trait]
impl CdcDb for FakeDb {
    async fn provisioned(&self, _: &OrgId) -> Result<bool, OrgFailure> {
        Ok(!self.unprovisioned.load(Ordering::SeqCst))
    }
    async fn poll(&self, _: &OrgId) -> Result<Vec<StoredRequest>, OrgFailure> {
        if self.poll_fails.load(Ordering::SeqCst) {
            return Err(catalog_refused("cdc_request"));
        }
        let answered = self.answered.lock().expect("lock").clone();
        Ok(self
            .requests
            .lock()
            .expect("lock")
            .iter()
            .filter(|request| !answered.contains(&request.id))
            .cloned()
            .collect())
    }
    async fn answer(&self, _: &OrgId, id: i64) -> Result<(), OrgFailure> {
        self.answered.lock().expect("lock").push(id);
        Ok(())
    }
    async fn copies(&self, _: &OrgId) -> Result<Vec<TableCopy>, OrgFailure> {
        Ok(self.copies.lock().expect("lock").clone())
    }
    async fn reset(&self, _: &OrgId) -> Result<(), OrgFailure> {
        self.resets.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn reset_stale(&self, _: &OrgId, epoch: u32) -> Result<(), OrgFailure> {
        self.stale_checks.lock().expect("lock").push(epoch);
        Ok(())
    }
    async fn inactive_slot_bytes(&self, _: &OrgId, _: &str) -> Result<Option<u64>, OrgFailure> {
        Ok(*self.retained.lock().expect("lock"))
    }
    async fn live_columns(&self, _: &OrgId, _: &SpecRelation) -> Result<Vec<String>, OrgFailure> {
        Ok(self.live.lock().expect("lock").clone())
    }
    async fn drop_cdc(&self, _: &OrgId, slot: &str, publication: &str) -> Result<(), OrgFailure> {
        self.dropped
            .lock()
            .expect("lock")
            .push((slot.to_owned(), publication.to_owned()));
        Ok(())
    }
    async fn ensure_stream(&self, _: &OrgId, stream: &StreamId) -> Result<(), OrgFailure> {
        self.ensured
            .lock()
            .expect("lock")
            .push(stream.as_str().to_owned());
        Ok(())
    }
}

struct FakeMirror(Mutex<Option<SourcePosition>>);

#[async_trait]
impl MirrorSource for FakeMirror {
    async fn source(&self, _: &LakeTableRef) -> Result<Option<SourcePosition>, OrgFailure> {
        Ok(*self.0.lock().expect("lock"))
    }
}

/// Removes the mirror spec like production, and records the table and stream removals.
struct FakeOps {
    jobs: Arc<dyn JobSpecStore>,
    removed: Mutex<Vec<(&'static str, u32)>>,
}

#[async_trait]
impl GenerationOps for FakeOps {
    async fn drop_spec(
        &self,
        org: &OrgId,
        table: TableId,
        generation: u32,
    ) -> Result<(), OrgFailure> {
        let ns = Namespace::Org(org.clone());
        let doc = self.jobs.namespace(ns.clone()).await.expect("doc");
        let pipeline = TablePipeline::of(&doc, table).expect("pipeline");
        replace_table(
            self.jobs.as_ref(),
            &ns,
            pipeline.pipeline_id,
            pipeline.without_mirror(generation),
        )
        .await?;
        self.removed
            .lock()
            .expect("lock")
            .push(("spec", generation));
        Ok(())
    }
    async fn drop_table(&self, _: &OrgId, _: TableId, generation: u32) -> Result<(), OrgFailure> {
        self.removed
            .lock()
            .expect("lock")
            .push(("table", generation));
        Ok(())
    }
    async fn drop_stream(&self, _: &OrgId, _: TableId, generation: u32) -> Result<(), OrgFailure> {
        self.removed
            .lock()
            .expect("lock")
            .push(("stream", generation));
        Ok(())
    }
}

/// What the fake document store answers for the org.
enum Stored {
    Absent,
    Text(String),
    Failing,
}

struct FakeDocuments(Mutex<Stored>);

#[async_trait]
impl OrgDocuments for FakeDocuments {
    async fn org_document(&self, _: &OrgId) -> Result<Option<StoredOrgDocument>, OrgDocumentError> {
        match &*self.0.lock().expect("lock") {
            Stored::Absent => Ok(None),
            Stored::Text(document) => Ok(Some(StoredOrgDocument {
                revision: String::new(),
                document: document.clone(),
            })),
            Stored::Failing => Err(OrgDocumentError::Fenced),
        }
    }

    async fn put_org_document(
        &self,
        _: &OrgId,
        _: Option<&str>,
        _: &str,
        _: &str,
    ) -> Result<bool, OrgDocumentError> {
        unreachable!("the reconciler never writes a document")
    }

    async fn delete_org_document(&self, _: &OrgId) -> Result<(), OrgDocumentError> {
        unreachable!("the reconciler never deletes a document")
    }

    async fn list_org_documents(&self) -> Result<Vec<(OrgId, String)>, OrgDocumentError> {
        unreachable!("the reconciler never lists documents")
    }
}

/// A document that decodes and validates, with `settings.cdc` as given.
fn document(cdc: bool) -> String {
    format!(
        r#"{{"settings":{{"cdc":{cdc}}},"tables":{{"t":{{"kind":"operational","key":["id"],
        "columns":[{{"name":"id","type":"bigint","nullable":false}}]}}}}}}"#
    )
}

struct Fixture {
    documents: Arc<FakeDocuments>,
    jobs: Arc<SqlJobSpecStore>,
    db: Arc<FakeDb>,
    mirror: Arc<FakeMirror>,
    ops: Arc<FakeOps>,
    reconciler: CdcReconciler,
    /// The pipelines the loop was asked to restart, in order.
    restarted: Arc<Mutex<Vec<PipelineId>>>,
    /// While set, the loop refuses every restart.
    refuse_restarts: Arc<AtomicBool>,
}

fn at(lsn: u64, class: PositionClass, ordinal: u64) -> SourcePosition {
    SourcePosition {
        lsn,
        class,
        ordinal,
    }
}

/// An org with one Operational table at generation 0 `Done` and `mirror-g0`, the relay's config,
/// and the stored document's `settings.cdc` as `on`.
async fn fixture(on: bool) -> Fixture {
    fixture_over(on, None).await
}

/// [`fixture`], with the real org database of `live` in place of the fake.
async fn fixture_over(on: bool, live: Option<crate::config::OrgDbAdmin>) -> Fixture {
    let jobs = Arc::new(
        SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .expect("store"),
    );
    let ns = Namespace::Org(org());
    let apply = |mutation| {
        let jobs = Arc::clone(&jobs);
        let ns = ns.clone();
        async move { jobs.apply(ns, None, mutation).await.expect("apply") }
    };
    let run = apply(JobSpecMutation::ReservePipelineIds(Reserve::Run(
        5.try_into().expect("width"),
    )))
    .await
    .reserved
    .expect("run");
    let table = apply(JobSpecMutation::ReservePipelineIds(Reserve::Table(lr())))
        .await
        .reserved
        .expect("table");
    let declared = declared(TABLE, 1);
    let cfg = build_config(
        &org(),
        None,
        std::slice::from_ref(&declared),
        &BTreeMap::new(),
    )
    .expect("config");
    let pipeline = |id, kind| Pipeline {
        pipeline_id: id,
        org_id: org(),
        kind,
        phase: ProvisionPhase::Provisioning,
        parallelism: Parallelism::Singleton,
    };
    let cdc_id = PipelineId::new(run.get() + 4);
    apply(JobSpecMutation::CreatePipeline {
        pipeline: pipeline(cdc_id, PipelineKind::Cdc),
        specs: vec![TaskSpecRecord {
            spec_id: SpecId::new(cdc_id.get() * 100),
            pipeline_id: cdc_id,
            spec_key: "cdc".to_owned(),
            body: TaskSpec::Cdc { org: org() },
            parallelism: None,
            input: Some(serde_json::to_string(&cfg).expect("json")),
        }],
    })
    .await;
    let start = table.get() * 100;
    let relation = SpecRelation {
        schema: "public".to_owned(),
        table: "t_7".to_owned(),
    };
    let layout = cfg.tables[0].newest().expect("layout").clone();
    let mirror = mirror_record(
        &MirrorOf {
            org: &org(),
            table: lr(),
            definition_version: 1,
            relation: &relation,
            layout: &layout,
            stream: &cfg.tables[0].stream,
            deployment: crate::Deployment::Cloud,
        },
        0,
        table,
        start,
    )
    .expect("mirror");
    apply(JobSpecMutation::CreatePipeline {
        pipeline: pipeline(table, PipelineKind::Materialize),
        specs: vec![
            TaskSpecRecord {
                spec_id: SpecId::new(start),
                pipeline_id: table,
                spec_key: "operational".to_owned(),
                body: TaskSpec::Operational {
                    table_id: lr(),
                    definition_version: 1,
                    relation,
                    mirror: None,
                    synced: false,
                },
                parallelism: None,
                input: None,
            },
            mirror,
        ],
    })
    .await;
    let (tx, mut commands) = mailbox(4);
    let store: Arc<dyn JobSpecStore> = Arc::clone(&jobs) as Arc<dyn JobSpecStore>;
    let restarted = Arc::new(Mutex::new(Vec::new()));
    let refuse_restarts = Arc::new(AtomicBool::new(false));
    let acker = (
        Arc::clone(&store),
        Arc::clone(&restarted),
        Arc::clone(&refuse_restarts),
    );
    tokio::spawn(async move {
        while let Some(command) = commands.recv().await {
            if let crate::command::ControllerCommand::ApplyPipeline {
                ns,
                pipeline_id,
                acked,
                ..
            } = command
            {
                acker.1.lock().expect("lock").push(pipeline_id);
                let revision = acker.0.namespace(ns).await.map(|doc| doc.revision);
                let refused = acker.2.load(Ordering::SeqCst);
                let _ = acked.send(
                    revision
                        .filter(|_| !refused)
                        .map(|revision| stair_catalog::Committed {
                            revision,
                            reserved: None,
                        })
                        .ok_or(stair_catalog::ApplyError::NotFound { pipeline_id }),
                );
            }
        }
    });
    let gate = AdmissionGate::new(Arc::clone(&store), tx, 4);
    gate.handle().mark_ready();
    let db = Arc::new(FakeDb::default());
    let mirror_source = Arc::new(FakeMirror(Mutex::new(None)));
    let ops = Arc::new(FakeOps {
        jobs: Arc::clone(&store),
        removed: Mutex::new(Vec::new()),
    });
    let documents = Arc::new(FakeDocuments(Mutex::new(Stored::Text(document(on)))));
    let reconciler = match live {
        Some(pg) => Live::reconciler(
            documents.clone(),
            gate,
            store,
            pg,
            crate::export::testing::fake_sinks(),
        ),
        None => CdcReconciler::new(
            documents.clone(),
            crate::Deployment::Cloud,
            gate,
            store,
            db.clone(),
            mirror_source.clone(),
            ops.clone(),
        )
        .with_sinks(crate::export::testing::fake_sinks()),
    };
    Fixture {
        documents,
        jobs,
        db,
        mirror: mirror_source,
        ops,
        reconciler,
        restarted,
        refuse_restarts,
    }
}

impl Fixture {
    async fn pipeline(&self) -> TablePipeline {
        let doc = self
            .jobs
            .namespace(Namespace::Org(org()))
            .await
            .expect("doc");
        TablePipeline::of(&doc, lr()).expect("table pipeline")
    }

    async fn config(&self) -> Option<CdcConfig> {
        let doc = self
            .jobs
            .namespace(Namespace::Org(org()))
            .await
            .expect("doc");
        cdc_of(&doc).map(|(_, config)| config)
    }

    fn request(&self, id: i64, reason: Reason) {
        self.db.requests.lock().expect("lock").push(StoredRequest {
            id,
            reason,
            tables: Vec::new(),
            detail: None,
        });
    }
}

#[tokio::test]
async fn a_generation_that_started_empty_becomes_the_read_generation_at_the_first_tick() {
    let fx = fixture(true).await;
    assert_eq!(fx.pipeline().await.read(), None);

    fx.reconciler.tick(&org()).await.expect("tick");

    assert_eq!(fx.pipeline().await.read(), Some(0));
}

#[tokio::test]
async fn a_lost_slot_bumps_the_epoch_resets_progress_mints_a_generation_and_answers() {
    let fx = fixture(true).await;
    fx.reconciler.tick(&org()).await.expect("first tick");
    let before = fx.config().await.expect("config");
    fx.request(9, Reason::SlotLost);

    fx.reconciler.tick(&org()).await.expect("tick");

    let after = fx.config().await.expect("config");
    assert_eq!(after.slot_epoch, before.slot_epoch + 1);
    assert_eq!(fx.db.resets.load(Ordering::SeqCst), 1);
    assert_eq!(
        (after.tables[0].generation, after.tables[0].copy),
        (1, CopyState::Pending)
    );
    assert_eq!(fx.db.answered.lock().expect("lock").as_slice(), [9]);
    assert!(fx.db.ensured.lock().expect("lock")[0].ends_with(".g1"));
    let pipeline = fx.pipeline().await;
    assert_eq!(pipeline.generations(), [0, 1]);
    assert_eq!(
        pipeline.read(),
        Some(0),
        "reads stay on generation 0 until the copy lands"
    );
    // The same request is not handled twice.
    fx.reconciler.tick(&org()).await.expect("second tick");
    assert_eq!(fx.config().await.expect("config").tables[0].generation, 1);
}

#[tokio::test]
async fn a_pending_generation_swaps_at_the_copy_end_and_the_old_one_is_then_removed() {
    let fx = fixture(true).await;
    fx.reconciler.tick(&org()).await.expect("first tick");
    fx.request(1, Reason::Truncate);
    fx.reconciler.tick(&org()).await.expect("rebuild tick");
    fx.db.copies.lock().expect("lock").push(TableCopy {
        table: lr(),
        generation: 1,
        copied: Some(Copied { lsn: 50, rows: 3 }),
    });
    *fx.mirror.0.lock().expect("lock") = Some(at(50, PositionClass::Copy, 1));

    fx.reconciler.tick(&org()).await.expect("short tick");
    assert_eq!(fx.pipeline().await.read(), Some(0), "one ordinal short");
    assert!(fx.ops.removed.lock().expect("lock").is_empty());

    *fx.mirror.0.lock().expect("lock") = Some(at(50, PositionClass::Copy, 2));
    fx.reconciler.tick(&org()).await.expect("swap tick");

    let pipeline = fx.pipeline().await;
    assert_eq!(pipeline.read(), Some(1));
    assert_eq!(pipeline.generations(), [1], "generation 0's spec is gone");
    assert_eq!(
        fx.ops.removed.lock().expect("lock").as_slice(),
        [("spec", 0), ("table", 0), ("stream", 0)]
    );
}

fn mirror_of(generation: u32, pipeline: &TablePipeline) -> TaskSpecRecord {
    pipeline
        .specs
        .iter()
        .find(|spec| mirror_generation(spec) == Some(generation))
        .cloned()
        .expect("mirror spec")
}

/// An egress pipeline of the table's generation 0, as an apply stores it.
async fn add_egress(fx: &Fixture) -> (PipelineId, stair_catalog::TopicName) {
    let ns = Namespace::Org(org());
    let g0 = mirror_of(0, &fx.pipeline().await);
    let TaskSpec::Materialize { stream: old, .. } = &g0.body else {
        panic!("a mirror is a Materialize spec");
    };
    let mirror_input: serde_json::Value =
        serde_json::from_str(g0.input.as_deref().expect("input")).expect("json");
    let egress_id = fx
        .jobs
        .apply(
            ns.clone(),
            None,
            JobSpecMutation::ReservePipelineIds(Reserve::Egress {
                table: lr(),
                sink: "warehouse".to_owned(),
            }),
        )
        .await
        .expect("reserve")
        .reserved
        .expect("id");
    fx.jobs
        .apply(
            ns,
            None,
            JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id: egress_id,
                    org_id: org(),
                    kind: PipelineKind::Egress,
                    phase: ProvisionPhase::Provisioning,
                    parallelism: Parallelism::Singleton,
                },
                specs: vec![TaskSpecRecord {
                    spec_id: SpecId::new(egress_id.get() * 100),
                    pipeline_id: egress_id,
                    spec_key: "egress".to_owned(),
                    body: TaskSpec::Egress {
                        table_id: lr(),
                        sink: "warehouse".to_owned(),
                    },
                    parallelism: None,
                    input: Some(
                        serde_json::json!({
                            "writer": "egress:warehouse:7",
                            "stream": old.as_str(),
                            "layout": mirror_input["layout"],
                            "source": mirror_input["table"],
                            "destination": {"Postgres": {"table": "t"}},
                        })
                        .to_string(),
                    ),
                }],
            },
        )
        .await
        .expect("egress pipeline");
    (egress_id, old.clone())
}

/// V14: the egress of a table follows the table to the new read generation in the swap's tick,
/// before the sweep removes the old generation's stream.
#[tokio::test]
async fn a_swap_rebinds_the_tables_egress_to_the_new_generation_in_the_same_tick() {
    let fx = fixture(true).await;
    fx.reconciler.tick(&org()).await.expect("first tick");
    let ns = Namespace::Org(org());
    let spec_of = mirror_of;
    let (egress_id, old) = add_egress(&fx).await;

    fx.request(1, Reason::Truncate);
    fx.reconciler.tick(&org()).await.expect("rebuild tick");
    let g1 = spec_of(1, &fx.pipeline().await);
    let TaskSpec::Materialize { stream: new, .. } = &g1.body else {
        panic!("a mirror is a Materialize spec");
    };
    assert_ne!(*new, old);
    assert!(fx.restarted.lock().expect("lock").is_empty(), "no swap yet");
    fx.db.copies.lock().expect("lock").push(TableCopy {
        table: lr(),
        generation: 1,
        copied: Some(Copied { lsn: 50, rows: 3 }),
    });
    *fx.mirror.0.lock().expect("lock") = Some(at(50, PositionClass::Copy, 2));

    fx.reconciler.tick(&org()).await.expect("swap tick");

    assert_eq!(fx.pipeline().await.read(), Some(1));
    let doc = fx.jobs.namespace(ns).await.expect("doc");
    let egress = doc
        .specs
        .values()
        .find(|spec| spec.pipeline_id == egress_id)
        .expect("the egress spec");
    let input: serde_json::Value =
        serde_json::from_str(egress.input.as_deref().expect("input")).expect("json");
    assert_eq!(input["stream"], new.as_str());
    assert_eq!(input["writer"], "egress:warehouse:7", "the writer id stays");
    assert_eq!(fx.restarted.lock().expect("lock").as_slice(), [egress_id]);
    assert!(
        !fx.ops.removed.lock().expect("lock").is_empty(),
        "the sweep ran after the rebind"
    );
    fx.reconciler.tick(&org()).await.expect("a later tick");
    assert_eq!(
        fx.restarted.lock().expect("lock").len(),
        1,
        "a rebound egress is left alone"
    );
}

/// A refused restart leaves the egress on the old spec and the old stream in place, so the next
/// tick rebinds and restarts again instead of finding nothing to change.
#[tokio::test]
async fn a_refused_restart_after_a_swap_is_retried_by_the_next_tick() {
    let fx = fixture(true).await;
    fx.reconciler.tick(&org()).await.expect("first tick");
    let (egress_id, old) = add_egress(&fx).await;
    fx.request(1, Reason::Truncate);
    fx.reconciler.tick(&org()).await.expect("rebuild tick");
    fx.db.copies.lock().expect("lock").push(TableCopy {
        table: lr(),
        generation: 1,
        copied: Some(Copied { lsn: 50, rows: 3 }),
    });
    *fx.mirror.0.lock().expect("lock") = Some(at(50, PositionClass::Copy, 2));
    let stream_of = |fx: &Fixture| {
        let fx_jobs = Arc::clone(&fx.jobs);
        async move {
            let doc = fx_jobs.namespace(Namespace::Org(org())).await.expect("doc");
            let egress = doc
                .specs
                .values()
                .find(|spec| spec.pipeline_id == egress_id)
                .expect("the egress spec")
                .clone();
            let input: serde_json::Value =
                serde_json::from_str(egress.input.as_deref().expect("input")).expect("json");
            input["stream"].as_str().expect("stream").to_owned()
        }
    };

    fx.refuse_restarts.store(true, Ordering::SeqCst);
    fx.reconciler
        .tick(&org())
        .await
        .expect_err("the restart is refused");
    assert_eq!(stream_of(&fx).await, old.as_str(), "the old spec is back");
    assert!(
        fx.ops.removed.lock().expect("lock").is_empty(),
        "the sweep never ran under the running task"
    );

    fx.refuse_restarts.store(false, Ordering::SeqCst);
    fx.reconciler.tick(&org()).await.expect("the retry tick");
    assert_ne!(stream_of(&fx).await, old.as_str(), "rebound");
    assert_eq!(
        fx.restarted.lock().expect("lock").last(),
        Some(&egress_id),
        "restarted"
    );
    assert!(!fx.ops.removed.lock().expect("lock").is_empty());
}

#[tokio::test]
async fn a_mismatch_the_config_already_describes_replaces_the_relay_and_mints_nothing() {
    let fx = fixture(true).await;
    fx.reconciler.tick(&org()).await.expect("first tick");
    *fx.db.live.lock().expect("lock") = vec!["id".to_owned(), "name".to_owned()];
    fx.request(2, Reason::Mismatch);

    fx.reconciler.tick(&org()).await.expect("tick");

    assert_eq!(fx.config().await.expect("config").tables[0].generation, 0);
    assert_eq!(fx.db.answered.lock().expect("lock").as_slice(), [2]);
}

#[tokio::test]
async fn a_mismatch_nobody_declared_is_rebuilt_like_an_out_of_band_ddl() {
    let fx = fixture(true).await;
    fx.reconciler.tick(&org()).await.expect("first tick");
    *fx.db.live.lock().expect("lock") = vec!["id".to_owned()];
    fx.request(3, Reason::Mismatch);

    fx.reconciler.tick(&org()).await.expect("tick");

    let config = fx.config().await.expect("config");
    assert_eq!(
        (config.tables[0].generation, config.slot_epoch),
        (1, 1),
        "a new generation, the same slot"
    );
    assert_eq!(fx.db.resets.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn off_drops_the_slot_and_publication_then_the_spec_and_keeps_the_mirror() {
    let fx = fixture(false).await;

    fx.reconciler.tick(&org()).await.expect("tick");

    assert_eq!(fx.db.dropped.lock().expect("lock").len(), 1);
    assert!(fx.config().await.is_none(), "the Cdc spec is gone");
    assert_eq!(fx.pipeline().await.generations(), [0], "the mirror stays");
    assert!(fx.reconciler.orgs().await.is_empty());
}

#[tokio::test]
async fn a_tick_while_on_asks_for_a_reset_of_a_row_newer_than_its_config() {
    let fx = fixture(true).await;
    let epoch = fx.config().await.expect("config").slot_epoch;

    fx.reconciler.tick(&org()).await.expect("tick");

    assert_eq!(fx.db.stale_checks.lock().expect("lock").as_slice(), [epoch]);
}

#[tokio::test]
async fn an_org_whose_database_is_not_provisioned_is_skipped_while_on() {
    let fx = fixture(true).await;
    fx.db.unprovisioned.store(true, Ordering::SeqCst);
    fx.request(4, Reason::SlotLost);

    fx.reconciler.tick(&org()).await.expect("no failure");

    assert!(fx.db.answered.lock().expect("lock").is_empty());
    assert!(fx.db.stale_checks.lock().expect("lock").is_empty());
    assert_eq!(fx.db.resets.load(Ordering::SeqCst), 0);
    assert!(fx.config().await.is_some(), "the spec waits for its apply");
}

#[tokio::test]
async fn off_takes_the_spec_of_an_unprovisioned_org_without_touching_its_database() {
    let fx = fixture(false).await;
    fx.db.unprovisioned.store(true, Ordering::SeqCst);

    fx.reconciler.tick(&org()).await.expect("tick");

    assert!(fx.db.dropped.lock().expect("lock").is_empty());
    assert!(fx.config().await.is_none(), "the Cdc spec is gone");
}

#[tokio::test]
async fn a_minted_mirror_spec_is_the_workers_materialize_config_on_a_cdc_layout() {
    let fx = fixture(true).await;
    fx.request(4, Reason::Truncate);
    fx.reconciler.tick(&org()).await.expect("tick");

    let pipeline = fx.pipeline().await;
    let mirror = pipeline
        .specs
        .iter()
        .find(|spec| spec.spec_key == "mirror-g1")
        .expect("the minted mirror spec");

    let config = serde_json::from_str::<stair_worker::MaterializeConfig>(
        mirror.input.as_deref().expect("input"),
    )
    .expect("the worker decodes it");
    assert_eq!(config.layout.stream(), stair_codec::StreamKind::Cdc);
    assert!(config.table.table.ends_with("_g1"));
    assert_eq!(config.partition, None);
}

/// The fields of every event a test emits, one text per event.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<String>>>);

struct FieldText(String);

impl tracing::field::Visit for FieldText {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{}={value:?} ", field.name()));
    }
}

impl tracing::Subscriber for Captured {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = FieldText(String::new());
        event.record(&mut fields);
        self.0.lock().expect("lock").push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

impl Captured {
    fn slot_alarms(&self) -> Vec<String> {
        self.0
            .lock()
            .expect("lock")
            .iter()
            .filter(|fields| fields.contains("cdc.slot_inactive"))
            .cloned()
            .collect()
    }
}

#[tokio::test]
async fn slot_alarm_stays_quiet_at_the_threshold_and_warns_once_above_it() {
    let fx = fixture(true).await;
    let captured = Captured::default();
    let _scope = tracing::subscriber::set_default(captured.clone());
    let slot = fx.config().await.expect("config").slot;

    for retained in [None, Some(0), Some(INACTIVE_SLOT_ALARM_BYTES)] {
        *fx.db.retained.lock().expect("lock") = retained;
        fx.reconciler.tick(&org()).await.expect("tick");
    }
    assert!(captured.slot_alarms().is_empty(), "{:?}", captured.0);

    *fx.db.retained.lock().expect("lock") = Some(INACTIVE_SLOT_ALARM_BYTES + 1);
    fx.reconciler.tick(&org()).await.expect("tick");

    let alarms = captured.slot_alarms();
    assert_eq!(alarms.len(), 1, "{alarms:?}");
    assert!(alarms[0].contains(&slot), "{alarms:?}");
    assert!(
        alarms[0].contains(&(INACTIVE_SLOT_ALARM_BYTES + 1).to_string()),
        "{alarms:?}"
    );
}

#[tokio::test]
async fn slot_alarm_is_emitted_although_a_later_step_of_the_tick_fails() {
    let fx = fixture(true).await;
    let captured = Captured::default();
    let _scope = tracing::subscriber::set_default(captured.clone());
    *fx.db.retained.lock().expect("lock") = Some(INACTIVE_SLOT_ALARM_BYTES + 1);
    fx.db.poll_fails.store(true, Ordering::SeqCst);

    fx.reconciler.tick(&org()).await.expect_err("poll fails");

    assert_eq!(captured.slot_alarms().len(), 1, "{:?}", captured.0);
}

#[tokio::test]
async fn cdc_setting_on_keeps_the_spec_and_a_false_or_missing_document_takes_it_away() {
    let on = fixture(true).await;
    on.reconciler.tick(&org()).await.expect("on");
    assert!(on.db.dropped.lock().expect("lock").is_empty());
    assert!(on.config().await.is_some());

    for stored in [Stored::Text(document(false)), Stored::Absent] {
        let fx = fixture(true).await;
        *fx.documents.0.lock().expect("lock") = stored;

        fx.reconciler.tick(&org()).await.expect("off");

        assert_eq!(fx.db.dropped.lock().expect("lock").len(), 1);
        assert!(fx.config().await.is_none(), "the Cdc spec is gone");
    }
}

#[tokio::test]
async fn cdc_setting_an_unreadable_document_fails_the_tick_and_drops_nothing() {
    for stored in [
        Stored::Failing,
        Stored::Text(r#"{"settings":{"cdc":"on"}}"#.to_owned()),
    ] {
        let fx = fixture(true).await;
        *fx.documents.0.lock().expect("lock") = stored;

        fx.reconciler.tick(&org()).await.expect_err("failed tick");

        assert!(fx.db.dropped.lock().expect("lock").is_empty());
        assert!(fx.config().await.is_some(), "the Cdc spec stays");
    }
}

fn live_var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("blocked: {name} is not set"))
}

async fn live_admin() -> crate::config::OrgDbAdmin {
    let dir = std::env::temp_dir().join(format!("stair-live-key-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("key dir");
    std::fs::write(
        dir.join("credential-key"),
        "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=",
    )
    .expect("key file");
    let sealer =
        crate::credentials::Sealer::from_secrets(&stair_bridge::SecretSource::with_root(&dir))
            .expect("key");
    let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
        .await
        .expect("catalog");
    crate::config::OrgDbAdmin {
        host: live_var("STAIR_ORG_PG_HOST"),
        port: live_var("STAIR_ORG_PG_PORT").parse().expect("port"),
        user: live_var("STAIR_ORG_PG_USER"),
        password: stair_bridge::SecretName::parse(&live_var("STAIR_ORG_PG_PASSWORD_SECRET"))
            .expect("secret name"),
        ssl_mode: stair_bridge::SslMode::Disabled,
        maintenance_database: "postgres".into(),
        password_mode: crate::config::PasswordMode::Verifier,
        deployment: crate::Deployment::Cloud,
        credentials: Some(crate::credentials::Credentials::new(
            Arc::new(store),
            Arc::new(sealer),
        )),
        install: Arc::new(crate::NoInstallHook),
        lead: None,
    }
}

/// V10: the stored document's `settings.cdc` alone decides whether the slot lives. The relay,
/// which creates the slot in production, is stood in for by a statement.
#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn cdc_setting_journey() {
    use crate::names::storage::{PublicationKind, cdc_publication, cdc_slot, cdc_stream};
    use crate::provision::{CdcPlan, OrgPlan, apply_org};

    struct Done;
    impl crate::provision::TablePublisher for Done {
        async fn table_done(
            &mut self,
            _: &crate::provision::DeclaredTable,
            _: &crate::provision::TableOutcome,
        ) -> Result<(), crate::provision::PublishFailed> {
            Ok(())
        }

        async fn run_log_done(&mut self, _: crate::provision::RunLogKind) {}
    }
    let admin = live_admin().await;
    let su_url = live_var("STAIR_ORG_PG_SETUP_URL");
    let count = |sql: String, database: Option<String>| {
        let su_url = su_url.clone();
        async move {
            let mut config = stair_bridge::PgConfig::from_url(&su_url).expect("setup url");
            if let Some(database) = database {
                config.database = database;
            }
            let mut session = config.connect().await.expect("setup session");
            let n = session.query_i64(&sql).await.expect("count");
            session.close().await;
            n
        }
    };
    let org = org();
    let database = crate::names::storage::org_database(&org);
    let roles = crate::names::storage::org_roles(&org, &admin.user);
    let relay = crate::names::storage::relay_role(&org);
    let mut su = stair_bridge::PgConfig::from_url(&su_url)
        .expect("setup url")
        .connect()
        .await
        .expect("setup session");
    su.execute(&format!("DROP DATABASE IF EXISTS {database} WITH (FORCE)"))
        .await
        .expect("drop stale database");
    for role in [&roles.writer, &roles.table_api, &relay] {
        su.execute(&format!("DROP ROLE IF EXISTS {role}"))
            .await
            .expect("drop stale role");
    }
    su.close().await;

    let table = declared(TABLE, 1);
    let plan = OrgPlan {
        org: org.clone(),
        cdc: Some(CdcPlan {
            relay: relay.clone(),
            main_publication: cdc_publication(&org, PublicationKind::Main),
            insert_publication: cdc_publication(&org, PublicationKind::Insert),
            streams: BTreeMap::from([(table.table_id, cdc_stream(&org, table.table_id, 0))]),
            max_message_bytes: 589_824,
        }),
        tables: vec![table],
        egress: false,
        outputs: Vec::new(),
        first_admin: None,
        output_grant: None,
    };
    let log = stair_log::MemLog::new(6);
    apply_org(
        &plan,
        &admin,
        &log,
        false,
        std::time::Instant::now() + std::time::Duration::from_secs(120),
        &mut Done,
    )
    .await
    .expect("apply with settings.cdc");
    let slot = cdc_slot(&org);
    let mut in_org = {
        let mut config = stair_bridge::PgConfig::from_url(&su_url).expect("setup url");
        config.database = database.clone();
        config.connect().await.expect("org session")
    };
    in_org
        .execute(&format!(
            "SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput')"
        ))
        .await
        .expect("the relay's slot");
    in_org.close().await;
    let slots = format!("SELECT count(*) FROM pg_replication_slots WHERE slot_name = '{slot}'");

    let fx = fixture_over(true, Some(admin)).await;
    fx.reconciler.tick(&org).await.expect("tick while on");
    assert_eq!(
        count(slots.clone(), None).await,
        1,
        "the slot stays while on"
    );
    assert!(fx.config().await.is_some());

    *fx.documents.0.lock().expect("lock") = Stored::Text(document(false));
    fx.reconciler.tick(&org).await.expect("tick once off");

    assert_eq!(count(slots, None).await, 0, "the slot went with the switch");
    assert_eq!(
        count(
            format!(
                "SELECT count(*) FROM pg_publication WHERE pubname = '{}'",
                cdc_publication(&org, PublicationKind::Main)
            ),
            Some(database)
        )
        .await,
        0
    );
    assert!(fx.config().await.is_none(), "the Cdc spec is gone");
}
