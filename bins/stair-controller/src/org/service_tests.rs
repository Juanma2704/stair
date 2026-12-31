// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use stair_bridge::schedule::{Slot, SlotKey};
use stair_bridge::synced::{Owner, Phase, RowColumn, SyncedRow};
use stair_catalog::{
    ApplyError, BindOutcome, CatalogStoreBackend, Committed, DeployId, DeployResult, DeployState,
    DesiredState, Digest, InstanceBinding, JobSpecMutation, JobSpecStore, LrKind, Namespace,
    OrgDocuments, OrgId, Parallelism, PartitionId, PgRelation, Pipeline, PipelineId, PipelineKind,
    ProvisionPhase, ReserveTable, Retire, Revision, SinkRef, SpecId, SqlJobSpecStore, TableCatalog,
    TableId, TableLookup, TableState as CatalogTableState, TableWriter, TaskSpec, TaskSpecRecord,
};
use stair_control::pb::org::stair_org_server::StairOrg;
use stair_control::pb::org::{
    ApplyOrgDocumentRequest, CreateOrgRequest, CreateOrgResponse, DestroyOrgRequest,
    DropOrgRequest, GetOrgDocumentRequest, GetOrgStateRequest, GetOrgStateResponse,
    GiveBackRequest, GiveBackScope, ListOrgsRequest, PlanOrgDocumentRequest,
    PlanOrgDocumentResponse, PurgeTableRequest, RetireTableRequest, SetOrgAppRequest, StateRow,
};
use stair_org::names::{SchemaLabel, TableLabel};
use stair_org::{BatchInput, BatchWork, ColumnType, OrgDocument, SyncTarget, SyncedTable};
use tokio::sync::watch;
use tonic::{Code, Request, Response, Status};

use super::*;
use crate::command::{ControllerCommand, mailbox};
use crate::names::storage::{org_database, org_roles, output_stream, role_secret, run_log_id};
use crate::names::{LabelKey, label_slot};
use crate::org::create::{EMPTY_DOCUMENT, MAX_LISTED, generate_org_id};
use crate::provision::Provisioned;
use crate::table::layout::lake_layout;

const ORG: &str = "acme";
const BY: &str = "tester";

/// The tenancy of the fixtures that serve any number of orgs.
fn multi_org() -> Tenancy {
    Tenancy::MultiOrg(limits(8, 512))
}

/// What the fake provisioner reports for each declared table.
#[derive(Clone, Copy)]
enum Script {
    Ready,
    Deferred(&'static str),
    NotReached,
    Permanent,
    /// The CDC preflight refuses the enable.
    Refused,
    /// Steps 1 to 4 refuse, whatever the plan holds.
    OrgDatabase,
}

/// The fake org-database seam: the provisioner script, and the binding rows the
/// retirement cut marks. `cut` is what `table_binding.retired_at` would hold.
struct Seam {
    script: Mutex<Script>,
    calls: Mutex<u32>,
    cut: Mutex<BTreeSet<TableId>>,
    /// Binding rows the fake org database still holds.
    bindings: Mutex<BTreeSet<TableId>>,
    /// Binding rows purge deleted.
    binding_drops: AtomicU32,
    /// Org-database drops destroy requested.
    database_drops: AtomicU32,
    /// Every cut call, with how many pipelines the org still held.
    cut_log: Mutex<Vec<(TableId, usize)>>,
    cut_fails: AtomicBool,
    /// The bodies each function step was asked to create, per call.
    functions: Mutex<Vec<Vec<String>>>,
    /// Postgres's message when the function step refuses its first function.
    function_refusal: Mutex<Option<&'static str>>,
    /// The log the output stream is ensured on.
    log: Arc<stair_log::MemLog>,
    /// Per provisioner call: the newest layout revision of the first table in the org's `Cdc`
    /// spec at that moment (`None` without a `Cdc` spec), and the plan's CDC half.
    at_ddl: Mutex<Vec<(Option<u32>, Option<crate::provision::CdcPlan>)>>,
    /// Per provisioner call: the output ids of the plan (PD8).
    outputs: Mutex<Vec<Vec<[u8; 16]>>>,
    /// Per provisioner call: the plan's first admin.
    first_admins: Mutex<Vec<Option<String>>>,
    /// Per provisioner call: the plan's output grant (PD16).
    output_grants: Mutex<Vec<Option<String>>>,
    /// The access rows `LakeWave.grants` answers from: `(kind, object, principal)` (PD17).
    grant_rows: Mutex<Vec<(&'static str, String, String)>>,
    /// The output purge steps, in order: `purge <id>` then `drop <table>` (PD19).
    purge_log: Mutex<Vec<String>>,
    /// `LakeWave.drop_output` fails.
    drop_fails: AtomicBool,
    /// Table ids `LakeWave.source_tables` answers as named by a `source_writer` row (P14.6 PD5).
    source_rows: Mutex<Vec<String>>,
    /// `LakeWave.source_tables` fails.
    source_rows_fail: AtomicBool,
    /// What each `LakeWave.source_sweep` answers: swept source ids, orphan members or why they
    /// cannot be read (P14.6 E3).
    sweep: Mutex<SourceSweep>,
    /// `LakeWave.source_sweep` calls.
    sweeps: AtomicU32,
    /// The log kind the provisioner publishes after the tables; `None` publishes no log.
    run_log: Mutex<Option<RunLogKind>>,
    /// Per schedule step: its input, the function steps run before it, and whether a Batch
    /// spec was already placed.
    scheduled: Mutex<Vec<(BatchInput, usize, bool)>>,
    /// Steps the fake seams have passed, and the one at which the leader dies (0: none).
    steps: AtomicU32,
    stop_at: AtomicU32,
    /// Rounds in which the provisioner finds a table held, after it reported the tables.
    busy_rounds: AtomicU32,
}

impl Seam {
    fn set(&self, script: Script) {
        *self.script.lock().unwrap() = script;
    }

    /// The leader dies here: the run panics, so it stores nothing.
    fn step(&self) {
        let step = self.steps.fetch_add(1, Ordering::SeqCst) + 1;
        assert!(
            step != self.stop_at.load(Ordering::SeqCst),
            "cut at step {step}"
        );
    }

    /// Stops the leader at the `n`th step from now.
    fn stop_in(&self, n: u32) {
        let now = self.steps.load(Ordering::SeqCst);
        self.stop_at.store(now + n, Ordering::SeqCst);
    }
}

struct Fixture {
    sql: Arc<SqlJobSpecStore>,
    store: Arc<dyn JobSpecStore>,
    gate: AdmissionGate,
    service: StairOrgService,
    seam: Arc<Seam>,
    /// The pipelines the loop was asked to apply, in order.
    applied: Arc<Mutex<Vec<PipelineId>>>,
}

fn ready(table: &DeclaredTable) -> TableOutcome {
    let DeclaredKind::Lake { schema, .. } = &table.kind else {
        let DeclaredKind::Operational { relation, .. } = &table.kind else {
            unreachable!("a table is Lake or Operational");
        };
        return TableOutcome::OperationalReady {
            relation: relation.clone(),
            synced: false,
        };
    };
    TableOutcome::Ready(Provisioned {
        relation: PgRelation {
            schema: "stair_lake".to_owned(),
            table: format!("t_{}", table.table_id.0.simple()),
        },
        layout: lake_layout(schema).expect("layout"),
        partitions: vec![PartitionId::new(0)],
        table: stair_bridge::LakeTableRef {
            namespace: "org_db".to_owned(),
            table: format!("t_{}", table.table_id.0.simple()),
        },
        partition: None,
    })
}

fn wave(sql: &Arc<SqlJobSpecStore>, store: &Arc<dyn JobSpecStore>, seam: &Arc<Seam>) -> LakeWave {
    let (driver, cutter, purger, dropper, cut_store) = (
        Arc::clone(seam),
        Arc::clone(seam),
        Arc::clone(seam),
        Arc::clone(seam),
        Arc::clone(store),
    );
    let functioner = Arc::clone(seam);
    let (scheduler, schedule_store) = (Arc::clone(seam), Arc::clone(store));
    let output_log = Arc::clone(&seam.log);
    let mut wave = LakeWave::with_provisioner(
        sql,
        LakeTopicConfig {
            partitions: 6.try_into().unwrap(),
            kafka_profile: stair_bridge::LakeKafkaProfile::Standard,
            log: stair_bridge::LakeLogKind::Kafka,
        },
        "owner".to_owned(),
        move |plan, _until, run| {
            let seam = Arc::clone(&driver);
            Box::pin(async move {
                *seam.calls.lock().unwrap() += 1;
                seam.step();
                let doc = run.service.jobs.namespace(run.ns.clone()).await;
                let newest = doc
                    .as_deref()
                    .and_then(crate::cdc::cdc_of)
                    .and_then(|(_, config)| {
                        config
                            .tables
                            .first()?
                            .newest()
                            .map(|layout| layout.revision().get())
                    });
                seam.at_ddl.lock().unwrap().push((newest, plan.cdc.clone()));
                seam.outputs.lock().unwrap().push(plan.outputs.clone());
                seam.first_admins
                    .lock()
                    .unwrap()
                    .push(plan.first_admin.clone());
                seam.output_grants
                    .lock()
                    .unwrap()
                    .push(plan.output_grant.clone());
                let script = *seam.script.lock().unwrap();
                if matches!(script, Script::Refused) {
                    return Err(OrgFailure::Refused {
                        reason: "cdc preflight failed: 1 free replication slots, 2 needed"
                            .to_owned(),
                    });
                }
                if matches!(script, Script::OrgDatabase) {
                    return Err(OrgFailure::Permanent {
                        object: "stair_lake".to_owned(),
                        reason: "org database step refused",
                    });
                }
                for table in &plan.tables {
                    if seam.cut.lock().unwrap().contains(&table.table_id) {
                        return Err(OrgFailure::Cut(table.table_id));
                    }
                    let outcome = match script {
                        Script::Ready => {
                            seam.bindings.lock().unwrap().insert(table.table_id);
                            ready(table)
                        }
                        Script::Deferred(condition) => TableOutcome::Deferred { condition },
                        Script::NotReached => TableOutcome::NotReached,
                        Script::Permanent | Script::OrgDatabase | Script::Refused => {
                            return Err(OrgFailure::Permanent {
                                object: "stair_meta".to_owned(),
                                reason: "audit difference",
                            });
                        }
                    };
                    run.table_done(table, &outcome)
                        .await
                        .map_err(|_| OrgFailure::Publish)?;
                    seam.step();
                }
                let held = plan.tables.iter().find_map(|table| match &table.kind {
                    DeclaredKind::Operational { relation, .. } => Some(relation.table.clone()),
                    DeclaredKind::Lake { .. } => None,
                });
                #[allow(deprecated)]
                if let Some(relation) = held
                    && seam
                        .busy_rounds
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                            left.checked_sub(1)
                        })
                        .is_ok()
                {
                    return Err(OrgFailure::Busy { relation });
                }
                let run_log = *seam.run_log.lock().unwrap();
                if let Some(kind) = run_log {
                    run.run_log_done(kind).await;
                    seam.step();
                }
                Ok(())
            })
        },
        move |org, table| {
            let (seam, store) = (Arc::clone(&cutter), Arc::clone(&cut_store));
            let ns = Namespace::Org(org.clone());
            Box::pin(async move {
                let held = store
                    .namespace(ns)
                    .await
                    .map_or(0, |doc| doc.pipelines.len());
                seam.cut_log.lock().unwrap().push((table, held));
                if seam.cut_fails.load(Ordering::SeqCst) {
                    return Err(OrgFailure::Permanent {
                        object: "stair_meta".to_owned(),
                        reason: "cut refused",
                    });
                }
                seam.cut.lock().unwrap().insert(table);
                seam.step();
                Ok(())
            })
        },
        move |plan, _until| {
            let seam = Arc::clone(&functioner);
            Box::pin(async move {
                let bodies = plan.functions.iter().map(|f| f.spec.body.clone()).collect();
                seam.functions.lock().unwrap().push(bodies);
                seam.step();
                match (
                    *seam.function_refusal.lock().unwrap(),
                    plan.functions.first(),
                ) {
                    (Some(message), Some(first)) => Err(OrgFailure::Function {
                        name: first.name.clone(),
                        message: message.to_owned(),
                    }),
                    _ => Ok(()),
                }
            })
        },
        Some(Box::new(move |stream| {
            let log = Arc::clone(&output_log);
            let stream = stream.clone();
            Box::pin(async move {
                ensure_output(log.as_ref(), &stream, std::num::NonZeroU32::MIN).await
            }) as super::OutputFuture
        })),
    );
    wave.purge = Box::new(move |_org, table| {
        let seam = Arc::clone(&purger);
        Box::pin(async move {
            if seam.bindings.lock().unwrap().remove(&table) {
                seam.binding_drops.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        })
    });
    wave.drop_database = Box::new(move |_org| {
        let seam = Arc::clone(&dropper);
        Box::pin(async move {
            seam.database_drops.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    });
    wave.inventory = Box::new(|_org| -> InventoryFuture { Box::pin(async { Ok(Vec::new()) }) });
    let granter = Arc::clone(seam);
    wave.grants = Box::new(move |_org, kind, objects| {
        let rows: Vec<(String, String)> = granter
            .grant_rows
            .lock()
            .unwrap()
            .iter()
            .filter(|(row_kind, object, _)| *row_kind == kind && objects.contains(object))
            .map(|(_, object, principal)| (object.clone(), principal.clone()))
            .collect();
        Box::pin(async move { Ok(rows) })
    });
    let sourcer = Arc::clone(seam);
    wave.source_tables = Some(Box::new(move |_org, objects| {
        if sourcer.source_rows_fail.load(Ordering::SeqCst) {
            return Box::pin(async { Err("org database read failed".to_owned()) });
        }
        let rows: Vec<String> = sourcer
            .source_rows
            .lock()
            .unwrap()
            .iter()
            .filter(|id| objects.contains(id))
            .cloned()
            .collect();
        Box::pin(async move { Ok(rows) })
    }));
    let sweeper = Arc::clone(seam);
    wave.source_sweep = Box::new(move |_org| {
        sweeper.sweeps.fetch_add(1, Ordering::SeqCst);
        let found = sweeper.sweep.lock().unwrap().clone();
        Box::pin(async move { Ok(found) })
    });
    wave.tokens = Some(Arc::clone(sql) as Arc<dyn stair_catalog::CredentialStore>);
    let output_purger = Arc::clone(seam);
    wave.purge_view = Box::new(move |_org, table| {
        output_purger
            .purge_log
            .lock()
            .unwrap()
            .push(format!("purge {}", table.0));
        Box::pin(async { Ok(()) })
    });
    let output_dropper = Arc::clone(seam);
    wave.drop_view = Box::new(move |table| {
        output_dropper
            .purge_log
            .lock()
            .unwrap()
            .push(format!("drop {}", table.table));
        let answer = if output_dropper.drop_fails.load(Ordering::SeqCst) {
            Err("lakekeeper refused".to_owned())
        } else {
            Ok(())
        };
        Box::pin(async move { answer })
    });
    wave.schedules = Box::new(move |_org, input, _until| {
        let (seam, store) = (Arc::clone(&scheduler), Arc::clone(&schedule_store));
        let input = input.clone();
        Box::pin(async move {
            let placed = store
                .namespace(Namespace::Org(OrgId::new(ORG)))
                .await
                .is_some_and(|doc| batch_input_of(&doc).is_some());
            let functions = seam.functions.lock().unwrap().len();
            seam.scheduled
                .lock()
                .unwrap()
                .push((input, functions, placed));
            seam.step();
            Ok(())
        })
    });
    wave.sinks = crate::export::testing::fake_sinks();
    wave
}

impl Fixture {
    /// A service with the org database seam.
    async fn new() -> Self {
        Self::build(true).await
    }

    /// A service with no org database configured.
    async fn without_org_database() -> Self {
        Self::build(false).await
    }

    /// A service on a deployment that runs CDC (`settings.cdc` on, `STAIR_LAKE_LOG=pg`).
    async fn with_cdc() -> Self {
        Self::build_with(true, true, false).await
    }

    /// A service whose instance Lake flag is on.
    async fn with_lake_engine() -> Self {
        Self::build_with(true, false, true).await
    }

    async fn build(with_org_database: bool) -> Self {
        Self::build_with(with_org_database, false, false).await
    }

    async fn build_with(with_org_database: bool, cdc: bool, lake_engine: bool) -> Self {
        let sql = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("mem catalog"),
        );
        let store: Arc<dyn JobSpecStore> = Arc::clone(&sql) as Arc<dyn JobSpecStore>;
        let (command_tx, command_rx) = mailbox(16);
        let gate = AdmissionGate::new(Arc::clone(&store), command_tx, 8);
        gate.handle().mark_ready();
        let applied = Arc::new(Mutex::new(Vec::new()));
        spawn_ack(command_rx, Arc::clone(&store), Arc::clone(&applied));
        let seam = Arc::new(Seam {
            script: Mutex::new(Script::Ready),
            calls: Mutex::new(0),
            cut: Mutex::new(BTreeSet::new()),
            bindings: Mutex::new(BTreeSet::new()),
            binding_drops: AtomicU32::new(0),
            database_drops: AtomicU32::new(0),
            cut_log: Mutex::new(Vec::new()),
            cut_fails: AtomicBool::new(false),
            functions: Mutex::new(Vec::new()),
            function_refusal: Mutex::new(None),
            log: Arc::new(stair_log::MemLog::new(1)),
            at_ddl: Mutex::new(Vec::new()),
            outputs: Mutex::new(Vec::new()),
            first_admins: Mutex::new(Vec::new()),
            output_grants: Mutex::new(Vec::new()),
            grant_rows: Mutex::new(Vec::new()),
            purge_log: Mutex::new(Vec::new()),
            drop_fails: AtomicBool::new(false),
            source_rows: Mutex::new(Vec::new()),
            source_rows_fail: AtomicBool::new(false),
            sweep: Mutex::new((Vec::new(), Ok(Vec::new()))),
            sweeps: AtomicU32::new(0),
            run_log: Mutex::new(None),
            scheduled: Mutex::new(Vec::new()),
            steps: AtomicU32::new(0),
            stop_at: AtomicU32::new(0),
            busy_rounds: AtomicU32::new(0),
        });
        let mut service = StairOrgService::new(
            gate.clone(),
            Arc::clone(&store),
            Arc::clone(&sql) as Arc<dyn stair_catalog::OrgDocuments>,
            Arc::clone(&sql) as Arc<dyn stair_catalog::Deploys>,
        )
        .with_tenancy(multi_org(), None);
        if with_org_database {
            let mut wave = wave(&sql, &store, &seam);
            wave.pg_log = cdc;
            wave.lake_engine = lake_engine;
            service = service.with_lake_wave(wave);
        }
        Self {
            sql,
            store,
            gate,
            service,
            seam,
            applied,
        }
    }

    async fn apply(&self, document: &str) -> Result<ApplyOrgDocumentResponse, Status> {
        apply_doc(&self.service, ORG, document).await
    }

    async fn drop_org(&self) -> Result<stair_control::pb::org::DropOrgResponse, Status> {
        self.service
            .drop_org(Request::new(DropOrgRequest {
                org_id: ORG.to_owned(),
                by: BY.to_owned(),
            }))
            .await
            .map(Response::into_inner)
    }

    async fn doc(&self) -> stair_catalog::NamespaceDoc {
        let doc = self
            .store
            .namespace(Namespace::Org(OrgId::new(ORG)))
            .await
            .expect("org namespace");
        (*doc).clone()
    }

    /// Declares `Pending` `label` with no define or publish.
    async fn reserve_pending(&self, label: &str) -> TableId {
        let slot = label_slot(&LabelKey::relation(
            &SchemaLabel::public(),
            &TableLabel::parse(label).expect("label"),
        ));
        let request = ReserveTable {
            org: OrgId::new(ORG),
            slot,
            kind: LrKind::Table,
            key: Digest([7; 32]),
        };
        match TableWriter::of(&self.sql)
            .reserve(request)
            .await
            .expect("T0")
        {
            Step::Written(id) => id,
            other => panic!("expected Written, got {other:?}"),
        }
    }

    async fn lookup(&self, id: TableId) -> TableLookup {
        self.sql
            .table(
                &OrgId::new(ORG),
                id,
                stair_catalog::TableSelection::Published,
            )
            .await
            .expect("table read")
    }

    async fn labels(&self) -> Vec<(String, TableId)> {
        self.sql
            .org_labels(&OrgId::new(ORG))
            .await
            .expect("labels")
            .into_iter()
            .filter_map(|row| match row.state {
                stair_catalog::LabelState::Live { table_id, .. } => {
                    Some((row.slot.label, table_id))
                }
                _ => None,
            })
            .collect()
    }
}

fn table_id_of(reply: &ApplyOrgDocumentResponse, name: &str) -> TableId {
    let row = reply
        .tables
        .iter()
        .find(|row| row.name == name)
        .unwrap_or_else(|| panic!("no row for {name}"));
    TableId(row.table_id.parse().expect("canonical UUID text"))
}

fn spawn_ack(
    mut rx: crate::command::CommandReceiver,
    store: Arc<dyn JobSpecStore>,
    applied: Arc<Mutex<Vec<PipelineId>>>,
) {
    tokio::spawn(async move {
        while let Some(cmd) = rx.recv().await {
            match cmd {
                ControllerCommand::ApplyPipeline {
                    ns,
                    pipeline_id,
                    acked,
                    permit,
                } => {
                    applied.lock().unwrap().push(pipeline_id);
                    let result = settle(store.as_ref(), ns, pipeline_id)
                        .await
                        .map(|revision| Committed {
                            revision,
                            reserved: None,
                        });
                    let _ = acked.send(result);
                    drop(permit);
                }
                ControllerCommand::DropPipeline {
                    ns,
                    pipeline_id,
                    expected,
                    done,
                    ..
                } => {
                    let result = store
                        .apply(
                            ns,
                            expected,
                            JobSpecMutation::DeletePipeline { pipeline_id },
                        )
                        .await;
                    let _ = done.send(result);
                }
            }
        }
    });
}

async fn settle(
    store: &dyn JobSpecStore,
    ns: Namespace,
    pipeline_id: PipelineId,
) -> Result<Revision, ApplyError> {
    let doc = store
        .namespace(ns.clone())
        .await
        .ok_or(ApplyError::NotFound { pipeline_id })?;
    let phase = doc
        .pipelines
        .get(&pipeline_id)
        .map(|p| p.phase)
        .ok_or(ApplyError::NotFound { pipeline_id })?;
    let mut expected = Some(doc.revision);
    if phase == ProvisionPhase::Pending {
        let committed = store
            .apply(
                ns.clone(),
                expected,
                JobSpecMutation::SetProvisionPhase {
                    pipeline_id,
                    phase: ProvisionPhase::Provisioning,
                },
            )
            .await?;
        expected = Some(committed.revision);
    }
    let doc = store
        .namespace(ns.clone())
        .await
        .ok_or(ApplyError::NotFound { pipeline_id })?;
    if doc
        .pipelines
        .get(&pipeline_id)
        .is_some_and(|p| p.phase == ProvisionPhase::Provisioning)
    {
        let committed = store
            .apply(
                ns,
                expected,
                JobSpecMutation::SetProvisionPhase {
                    pipeline_id,
                    phase: ProvisionPhase::Ready,
                },
            )
            .await?;
        return Ok(committed.revision);
    }
    Ok(doc.revision)
}

/// Applies on top of the stored document, as a caller that just pulled would.
async fn apply_doc(
    service: &StairOrgService,
    org: &str,
    document: &str,
) -> Result<ApplyOrgDocumentResponse, Status> {
    let base = service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: org.to_owned(),
        }))
        .await
        .ok()
        .map(|reply| reply.into_inner().revision);
    apply_doc_with_base(service, org, document, base).await
}

async fn apply_doc_with_base(
    service: &StairOrgService,
    org: &str,
    document: &str,
    base_revision: Option<String>,
) -> Result<ApplyOrgDocumentResponse, Status> {
    let mut request = Request::new(ApplyOrgDocumentRequest {
        org_id: org.to_owned(),
        document: document.to_owned(),
        by: BY.to_owned(),
        base_revision,
        deploy: false,
        source_destination: false,
        deploy_id: String::new(),
    });
    request.set_timeout(Duration::from_secs(5));
    service
        .apply_org_document(request)
        .await
        .map(Response::into_inner)
}

/// Another writer's spec change landing after the call's first namespace read
/// (the chain's baseline), so the chain's next write must see it (D-RW25 rule 2).
struct BumpAfterSnapshot {
    inner: Arc<dyn JobSpecStore>,
    ns: Namespace,
    armed: AtomicBool,
}

#[async_trait]
impl JobSpecStore for BumpAfterSnapshot {
    async fn snapshot(&self) -> Arc<DesiredState> {
        self.inner.snapshot().await
    }

    async fn namespace(&self, ns: Namespace) -> Option<Arc<stair_catalog::NamespaceDoc>> {
        let read = self.inner.namespace(ns).await;
        if self.armed.swap(false, Ordering::SeqCst) {
            let expected = read.as_ref().map(|d| d.revision);
            let dummy = JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id: PipelineId::new(99),
                    org_id: OrgId::new(ORG),
                    kind: PipelineKind::Sink,
                    phase: ProvisionPhase::Pending,
                    parallelism: Parallelism::Singleton,
                },
                specs: vec![TaskSpecRecord {
                    spec_id: SpecId::new(9900),
                    pipeline_id: PipelineId::new(99),
                    spec_key: "9900".into(),
                    body: TaskSpec::Sink {
                        stream: stair_bridge::TopicName::new("bump.topic"),
                        destination: SinkRef::new("bump"),
                    },
                    parallelism: None,
                    input: None,
                }],
            };
            let _ = self.inner.apply(self.ns.clone(), expected, dummy).await;
        }
        read
    }

    async fn apply(
        &self,
        ns: Namespace,
        expected: Option<Revision>,
        mutation: JobSpecMutation,
    ) -> Result<Committed, ApplyError> {
        self.inner.apply(ns, expected, mutation).await
    }

    fn watch(&self) -> watch::Receiver<()> {
        self.inner.watch()
    }
}

// --- documents --------------------------------------------------------------

fn table_json(name: &str) -> String {
    format!(
        r#""{name}":{{"kind":"lake","write":"append_only",
        "columns":[{{"name":"order_id","type":"bigint","nullable":false}},
                   {{"name":"total","type":"double precision"}}]}}"#
    )
}

/// `tables` and `retire` only.
fn doc(tables: &[&str], retire: &[(&str, TableId)]) -> String {
    doc_with(tables, retire, "")
}

fn doc_with(tables: &[&str], retire: &[(&str, TableId)], extra: &str) -> String {
    let mut parts = Vec::new();
    if !tables.is_empty() {
        let entries: Vec<_> = tables.iter().map(|name| table_json(name)).collect();
        parts.push(format!(r#""tables":{{{}}}"#, entries.join(",")));
    }
    if !retire.is_empty() {
        let entries: Vec<_> = retire
            .iter()
            .map(|(label, id)| format!(r#"{{"label":"{label}","table_id":"{}"}}"#, id.0))
            .collect();
        parts.push(format!(r#""retire":[{}]"#, entries.join(",")));
    }
    if !extra.is_empty() {
        parts.push(extra.to_owned());
    }
    format!("{{{}}}", parts.join(","))
}

fn materialize_pipelines(doc: &stair_catalog::NamespaceDoc) -> Vec<&Pipeline> {
    doc.pipelines
        .values()
        .filter(|p| p.kind == PipelineKind::Materialize)
        .collect()
}

fn spec_of<'a>(
    doc: &'a stair_catalog::NamespaceDoc,
    pipeline: &Pipeline,
) -> Option<&'a TaskSpecRecord> {
    doc.specs
        .values()
        .find(|spec| spec.pipeline_id == pipeline.pipeline_id)
}

fn running_tables(doc: &stair_catalog::NamespaceDoc) -> usize {
    materialize_pipelines(doc)
        .into_iter()
        .filter(|p| spec_of(doc, p).is_some())
        .count()
}

fn reserved_runs(snapshot: &DesiredState) -> Vec<(u32, u32)> {
    snapshot
        .reservations()
        .filter(|r| r.table_id.is_none())
        .map(|r| (r.first.get(), r.last.get()))
        .collect()
}

fn provision_ids(snapshot: &DesiredState, org: &str) -> Vec<u32> {
    snapshot
        .namespace(&Namespace::Org(OrgId::new(org)))
        .map(|doc| {
            doc.pipelines
                .values()
                .filter(|p| p.kind == PipelineKind::Provision)
                .map(|p| p.pipeline_id.get())
                .collect()
        })
        .unwrap_or_default()
}

/// The refusal left the catalog as it was: no spec, pipeline, label or table row.
async fn assert_nothing_written(
    fx: &Fixture,
    snapshot: &DesiredState,
    labels: &[(String, TableId)],
) {
    assert_eq!(*fx.store.snapshot().await, *snapshot, "namespace unchanged");
    assert_eq!(fx.labels().await, labels, "no label or T0 row written");
}

// --- the apply path (V52, V54) ---------------------------------------------

#[tokio::test]
async fn a_document_writes_the_org_store_and_one_materialize_pipeline() {
    let fx = Fixture::new().await;

    let reply = fx.apply(&doc(&["orders"], &[])).await.expect("applies");

    assert_eq!(reply.tables.len(), 1);
    assert_eq!(reply.tables[0].state, "ready");
    let id = table_id_of(&reply, "orders");
    assert!(matches!(fx.lookup(id).await, TableLookup::Published(_)));
    assert_eq!(reply.declared_tables, ["orders"]);
    let doc = fx.doc().await;
    let org_stores = doc
        .specs
        .values()
        .filter(|s| matches!(s.body, TaskSpec::OrgStore { .. }))
        .count();
    assert_eq!(org_stores, 1, "one OrgStore spec");
    let tables = materialize_pipelines(&doc);
    assert_eq!(tables.len(), 1);
    let spec = spec_of(&doc, tables[0]).expect("spec");
    let TaskSpec::Materialize {
        relation, stream, ..
    } = &spec.body
    else {
        panic!("materialize spec");
    };
    // U-RW28: step 6 stores `DeclaredKind::Lake.stream` as `table_binding.stream`,
    // and the spec carries the same value, which the worker claims under.
    assert_eq!(
        stream.as_str(),
        crate::names::storage::lake_stream(&OrgId::new(ORG), id).to_string()
    );
    assert_eq!(relation.schema, "stair_lake");
    assert!(relation.table.starts_with("t_"));
    let input: Value = serde_json::from_str(spec.input.as_deref().unwrap()).unwrap();
    // P12.37 PD3: the config names the Iceberg table, not the Postgres relation.
    assert_eq!(input["table"]["table"], relation.table.as_str());
    assert!(input.get("binding").is_none() && input.get("cadence").is_none());
    // The first apply probes the org database, then runs the full plan.
    assert_eq!(*fx.seam.calls.lock().unwrap(), 2);
}

/// V54: sources and streams keep one `OrgStore` spec; a StreamQuery reports `deferred` and a
/// Parse table gets a Parse spec, not a row (V70, V71).
#[tokio::test]
async fn sources_and_streams_keep_one_org_store() {
    let fx = Fixture::new().await;
    let stream = r#""sources":{"cnc":{"type":"kafka","streams":[{"name":"state"}]}},
        "stream":{"workflows":[{"name":"w","tables":[
          {"name":"parsed","operation":"parse","from":"cnc_state",
           "parse_model":{"fields":[{"name":"x","path":"x","ty":"Str"}]}}]}]}"#;

    let reply = fx
        .apply(&doc_with(&["orders"], &[], stream))
        .await
        .expect("applies");

    let rows: Vec<_> = reply
        .tables
        .iter()
        .map(|r| (r.name.as_str(), r.state.as_str(), r.condition.as_str()))
        .collect();
    assert_eq!(rows, [("orders", "ready", "")]);
    assert!(!reply.tables[0].table_id.is_empty());
    let doc = fx.doc().await;
    let provision: Vec<_> = doc
        .specs
        .values()
        .filter(|s| {
            doc.pipelines
                .get(&s.pipeline_id)
                .is_some_and(|p| p.kind == PipelineKind::Provision)
        })
        .collect();
    assert_eq!(provision.len(), 1);
    assert!(matches!(provision[0].body, TaskSpec::OrgStore { .. }));
    assert_eq!(parse_specs(&doc).len(), 1);
}

// --- Parse (RW-9d) ----------------------------------------------------------

const KEY: &str = "acme.k1";

fn parse_field(name: &str, ty: &str, required: bool, key: Option<&str>) -> String {
    let key = key.map_or(String::new(), |key| format!(r#","encrypt_key":"{key}""#));
    format!(r#"{{"name":"{name}","path":"{name}","ty":"{ty}","required":{required}{key}}}"#)
}

fn parse_table_json(name: &str, upsert: &str, fields: &[String]) -> String {
    format!(
        r#"{{"name":"{name}","operation":"parse","from":"cnc_state","upsert_constraints":{upsert},
        "parse_model":{{"fields":[{}]}}}}"#,
        fields.join(",")
    )
}

fn parse_document(tables: &[String]) -> String {
    doc_with(
        &[],
        &[],
        &format!(
            r#""sources":{{"cnc":{{"type":"kafka","streams":[{{"name":"state"}}]}}}},
            "stream":{{"workflows":[{{"name":"w","tables":[{}]}}]}}"#,
            tables.join(",")
        ),
    )
}

fn readings(extra: &[String]) -> String {
    let mut fields = vec![
        parse_field("machine", "Str", true, None),
        parse_field("owner", "Str", true, Some(KEY)),
    ];
    fields.extend_from_slice(extra);
    parse_table_json("Readings", r#"["machine"]"#, &fields)
}

fn parse_specs(doc: &stair_catalog::NamespaceDoc) -> Vec<&TaskSpecRecord> {
    doc.specs
        .values()
        .filter(|spec| matches!(spec.body, TaskSpec::Parse { .. }))
        .collect()
}

/// V70: one `TaskSpec::Parse` per Parse table, in a `parse` pipeline at `base + 3`, whose input
/// is the worker's `ParseConfig` without its cadence. `sink_config` keeps the Parse binding.
#[tokio::test]
async fn each_parse_table_gets_one_parse_spec_matching_the_worker_wire() {
    let fx = Fixture::new().await;
    let tables = [
        parse_table_json("Zeta", "[]", &[parse_field("a", "Int", false, None)]),
        readings(&[]),
    ];
    let json = doc_with(
        &[],
        &[],
        &format!(
            r#""sources":{{"cnc":{{"type":"kafka","streams":[{{"name":"state"}}]}}}},
            "stream":{{"workflows":[{{"name":"w","tables":[{}]}}]}},
            "sinks":{{"wh":{{"type":"postgresql","exports":["Readings"],"host":"h","port":5432,
              "user":"u","password":"acme.pw","database":"d","schema":"s"}}}}"#,
            tables.join(",")
        ),
    );

    let reply = fx.apply(&json).await.expect("applies");

    assert!(reply.tables.is_empty());
    let doc = fx.doc().await;
    let specs = parse_specs(&doc);
    assert_eq!(specs.len(), 2);
    let pipeline = &doc.pipelines[&specs[0].pipeline_id];
    assert_eq!(pipeline.kind, PipelineKind::Parse);
    let provision = doc
        .pipelines
        .values()
        .find(|p| p.kind == PipelineKind::Provision)
        .expect("provision");
    assert_eq!(pipeline.pipeline_id.get(), provision.pipeline_id.get() + 3);
    assert!(specs.iter().all(|s| s.pipeline_id == pipeline.pipeline_id));
    for spec in &specs {
        let TaskSpec::Parse { stream } = &spec.body else {
            unreachable!("filtered");
        };
        assert_eq!(stream.as_str(), "acme.cnc.state");
        // The worker's `ParseEnvelope` reads exactly this blob.
        assert_eq!(
            serde_json::to_value(&spec.body).unwrap(),
            serde_json::json!({"Parse": {"stream": "acme.cnc.state"}})
        );
    }
    let wire: Vec<Value> = specs
        .iter()
        .map(|s| serde_json::from_str(s.input.as_deref().expect("input")).expect("json"))
        .collect();
    let owner = serde_json::json!({
        "name": "owner", "path": "owner", "ty": "Str", "required": true, "encrypt_key": KEY
    });
    let machine = serde_json::json!({
        "name": "machine", "path": "machine", "ty": "Str", "required": true, "encrypt_key": null
    });
    let writer = org_roles(&OrgId::new(ORG), "owner").writer;
    let readings_wire = serde_json::json!({
        "table": {
            "name": "Readings", "operation": "parse", "from": "cnc_state",
            "parse_model": {"key": null, "fields": [machine, owner]},
            "upsert_constraints": ["machine"],
        },
        "relation": "readings",
        "republish": true,
        "output": output_stream(&OrgId::new(ORG), provision.pipeline_id.get()).as_str(),
        "org": ORG,
        "user": writer,
        "password": {"Named": role_secret(&writer).as_str()},
        "database": org_database(&OrgId::new(ORG)),
        "schema": "stair_lake",
    });
    // Spec ids follow the lowercased table name: `readings` before `zeta`.
    assert_eq!(wire[0], readings_wire);
    assert_eq!(wire[1]["table"]["name"], "Zeta");
    assert_eq!(wire[1]["republish"], false);
    assert!(wire.iter().all(|w| w.get("cadence").is_none()));
    let sink = doc
        .specs
        .values()
        .find(|s| matches!(s.body, TaskSpec::Sink { .. }))
        .expect("sink");
    let sink_input: Value = serde_json::from_str(sink.input.as_deref().expect("input")).unwrap();
    assert_eq!(sink_input["bindings"]["Readings"]["key"][0], "machine");
}

/// V70, V74: every refusal returns before the first catalog write.
#[tokio::test]
async fn parse_refusals_come_before_any_write() {
    let id = parse_field("id", "Int", true, None);
    let owner = parse_field("owner", "Str", true, Some(KEY));
    let cases = [
        (
            "encrypting table without upsert_constraints",
            parse_table_json("t", "[]", &[id.clone(), owner.clone()]),
            Code::InvalidArgument,
            "needs upsert_constraints",
        ),
        (
            "encrypted upsert column",
            parse_table_json("t", r#"["owner"]"#, &[id.clone(), owner.clone()]),
            Code::InvalidArgument,
            "is encrypted",
        ),
        (
            "optional upsert column",
            parse_table_json("t", r#"["id"]"#, &[parse_field("id", "Int", false, None)]),
            Code::InvalidArgument,
            "must be a required field",
        ),
        (
            "two key names",
            parse_table_json(
                "t",
                r#"["id"]"#,
                &[
                    id.clone(),
                    owner.clone(),
                    parse_field("b", "Str", true, Some("acme.k2")),
                ],
            ),
            Code::InvalidArgument,
            "more than one distinct encrypt_key",
        ),
        (
            "empty key name",
            parse_table_json(
                "t",
                r#"["id"]"#,
                &[id.clone(), parse_field("b", "Str", true, Some(""))],
            ),
            Code::InvalidArgument,
            "not a secret name",
        ),
        (
            "key name with whitespace",
            parse_table_json(
                "t",
                r#"["id"]"#,
                &[id.clone(), parse_field("b", "Str", true, Some("acme k"))],
            ),
            Code::InvalidArgument,
            "not a secret name",
        ),
        (
            "foreign org key",
            parse_table_json(
                "t",
                r#"["id"]"#,
                &[id.clone(), parse_field("b", "Str", true, Some("globex.k1"))],
            ),
            Code::InvalidArgument,
            "does not belong to the org",
        ),
        (
            "key without a separator",
            parse_table_json(
                "t",
                r#"["id"]"#,
                &[id.clone(), parse_field("b", "Str", true, Some("acmek1"))],
            ),
            Code::InvalidArgument,
            "does not belong to the org",
        ),
        (
            "unknown source stream",
            parse_table_json("t", "[]", std::slice::from_ref(&id)).replace("cnc_state", "nowhere"),
            Code::InvalidArgument,
            "unknown source stream",
        ),
    ];
    for (what, table, code, message) in cases {
        let fx = Fixture::new().await;

        let err = fx.apply(&parse_document(&[table])).await.expect_err(what);

        assert_eq!(err.code(), code, "{what}: {err}");
        assert!(err.message().contains(message), "{what}: {err}");
        let namespace = fx.store.namespace(Namespace::Org(OrgId::new(ORG))).await;
        assert!(namespace.is_none(), "{what}: a write happened");
        assert_eq!(*fx.seam.calls.lock().unwrap(), 0, "{what}");
    }
}

/// V74: one key name on several fields, and the org's own prefix with each separator, apply.
#[tokio::test]
async fn one_org_prefixed_key_name_on_several_fields_applies() {
    for key in ["acme.k1", "acme_k1", "acme-k1", "ACME.k1"] {
        let fx = Fixture::new().await;
        let table = parse_table_json(
            "t",
            r#"["id"]"#,
            &[
                parse_field("id", "Int", true, None),
                parse_field("a", "Str", true, Some(key)),
                parse_field("b", "Str", false, Some(key)),
            ],
        );

        fx.apply(&parse_document(&[table])).await.expect(key);

        assert_eq!(parse_specs(&fx.doc().await).len(), 1, "{key}");
    }
}

/// V70: a re-apply is checked against the stored Parse spec before the provision hop.
#[tokio::test]
async fn a_reapply_that_changes_a_stored_parse_field_is_refused_with_no_write() {
    let fx = Fixture::new().await;
    fx.apply(&parse_document(&[readings(&[])]))
        .await
        .expect("first");
    let before = fx.doc().await;
    let calls = *fx.seam.calls.lock().unwrap();

    let id = parse_field("machine", "Str", true, None);
    let owner = |required: bool, key: &str| parse_field("owner", "Str", required, Some(key));
    let refused = [
        (
            "type change",
            vec![parse_field("machine", "Int", true, None), owner(true, KEY)],
            "`machine`",
        ),
        (
            "required flag",
            vec![id.clone(), owner(false, KEY)],
            "`owner`",
        ),
        (
            "encrypt key",
            vec![id.clone(), owner(true, "acme.k2")],
            "`owner`",
        ),
        ("removed field", vec![id.clone()], "`owner`"),
        (
            "added required field",
            vec![
                id.clone(),
                owner(true, KEY),
                parse_field("extra", "Str", true, None),
            ],
            "`extra`",
        ),
    ];
    for (what, fields, field) in refused {
        let table = parse_table_json("Readings", r#"["machine"]"#, &fields);

        let err = fx.apply(&parse_document(&[table])).await.expect_err(what);

        assert_eq!(err.code(), Code::FailedPrecondition, "{what}: {err}");
        assert!(err.message().contains(field), "{what}: {err}");
        assert_eq!(fx.doc().await, before, "{what}: a write happened");
        assert_eq!(*fx.seam.calls.lock().unwrap(), calls, "{what}");
    }
}

/// V70, PA-PS2: an added optional field is accepted and replaces the Parse spec.
#[tokio::test]
async fn an_added_optional_field_replaces_the_parse_spec() {
    let fx = Fixture::new().await;
    fx.apply(&parse_document(&[readings(&[])]))
        .await
        .expect("first");
    let first = parse_specs(&fx.doc().await)[0].clone();

    fx.apply(&parse_document(&[readings(&[parse_field(
        "note", "Str", false, None,
    )])]))
    .await
    .expect("optional field");

    let doc = fx.doc().await;
    let specs = parse_specs(&doc);
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].spec_id, first.spec_id);
    assert_ne!(specs[0].input, first.input);
    assert!(specs[0].input.as_deref().unwrap().contains(r#""note""#));
}

/// A re-apply with the same document leaves the Parse spec as it was.
#[tokio::test]
async fn an_unchanged_reapply_keeps_the_parse_spec() {
    let fx = Fixture::new().await;
    fx.apply(&parse_document(&[readings(&[])]))
        .await
        .expect("first");
    let before = fx.doc().await;

    fx.apply(&parse_document(&[readings(&[])]))
        .await
        .expect("second");

    assert_eq!(parse_specs(&fx.doc().await), parse_specs(&before));
}

/// Dropping every Parse table removes the Parse pipeline; `DropOrg` removes it too.
#[tokio::test]
async fn removing_the_parse_tables_drops_the_parse_pipeline() {
    let fx = Fixture::new().await;
    fx.apply(&parse_document(&[readings(&[])]))
        .await
        .expect("first");
    assert_eq!(parse_specs(&fx.doc().await).len(), 1);

    fx.apply(&doc(&["orders"], &[])).await.expect("no parse");

    let doc = fx.doc().await;
    assert!(parse_specs(&doc).is_empty());
    assert!(
        doc.pipelines
            .values()
            .all(|p| p.kind != PipelineKind::Parse)
    );
}

#[tokio::test]
async fn a_reapply_over_an_unchanged_ready_table_writes_nothing_and_keeps_its_binding() {
    let fx = Fixture::new().await;
    fx.apply(&doc(&["orders"], &[])).await.expect("first");
    let before = fx.doc().await;
    let table = materialize_pipelines(&before)[0].pipeline_id;
    let spec_id = spec_of(&before, materialize_pipelines(&before)[0])
        .unwrap()
        .spec_id;
    fx.store
        .apply(
            Namespace::Org(OrgId::new(ORG)),
            None,
            JobSpecMutation::SetPartitionBinding {
                spec_id,
                partitions: vec![stair_catalog::PartitionId::new(0)],
            },
        )
        .await
        .expect("bind");

    fx.apply(&doc(&["orders"], &[])).await.expect("second");

    let after = fx.doc().await;
    assert!(after.partition_bindings.contains_key(&spec_id));
    assert_eq!(materialize_pipelines(&after)[0].pipeline_id, table);
}

#[tokio::test]
async fn a_deferred_table_is_retired_in_place_and_not_reached_writes_nothing() {
    let fx = Fixture::new().await;
    let orders = doc(&["orders"], &[]);
    fx.apply(&orders).await.expect("first");

    fx.seam.set(Script::Deferred("topic config"));
    let reply = fx.apply(&orders).await.expect("deferred");

    assert_eq!(reply.tables[0].state, "deferred");
    assert_eq!(reply.tables[0].condition, "topic config");
    let after = fx.doc().await;
    let table = materialize_pipelines(&after);
    assert_eq!(table.len(), 1, "the pipeline row stays");
    assert!(spec_of(&after, table[0]).is_none(), "its spec is gone");

    fx.seam.set(Script::NotReached);
    let other = apply_doc(&fx.service, "other", &doc(&["lots"], &[]))
        .await
        .expect("not reached");
    assert_eq!(other.tables[0].state, "not_reached");
    let other = fx
        .store
        .namespace(Namespace::Org(OrgId::new("other")))
        .await
        .expect("other namespace");
    assert!(materialize_pipelines(&other).is_empty());
}

// 7a
#[tokio::test]
async fn a_permanent_refusal_retires_every_materialize_pipeline_then_fails() {
    let fx = Fixture::new().await;
    let orders = doc(&["orders"], &[]);
    fx.apply(&orders).await.expect("first");

    fx.seam.set(Script::Permanent);
    let err = fx.apply(&orders).await.expect_err("refused");

    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("stair_meta"), "{}", err.message());
    assert_eq!(running_tables(&fx.doc().await), 0);
}

// V32
#[tokio::test]
async fn a_preflight_refusal_names_the_checks_and_retires_no_pipeline() {
    let fx = Fixture::new().await;
    let orders = doc(&["orders"], &[]);
    fx.apply(&orders).await.expect("first");

    fx.seam.set(Script::Refused);
    let err = fx.apply(&orders).await.expect_err("refused");

    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(
        err.message().contains("free replication slots"),
        "{}",
        err.message()
    );
    assert_eq!(running_tables(&fx.doc().await), 1);
}

// V34, V52
#[tokio::test]
async fn a_table_without_an_org_database_fails_before_any_write() {
    let fx = Fixture::without_org_database().await;
    let cases = [
        doc(&["orders"], &[]),
        EMPTY_SOURCES.to_owned(),
        doc(&[], &[("orders", TableId(uuid::Uuid::nil()))]),
        doc_with(
            &[],
            &[],
            r#""sources":{"cnc":{"type":"kafka","streams":[{"name":"s"}]}},
               "stream":{"workflows":[{"name":"w","tables":[
                 {"name":"q","operation":"parse","from":"cnc_s","parse_model":{"fields":[]}}]}]}"#,
        ),
    ];

    for document in cases {
        let err = fx.apply(&document).await.expect_err("no org db");

        assert_eq!(err.code(), Code::FailedPrecondition, "{document}");
        assert_eq!(err.message(), "org database not configured");
    }
    assert!(
        fx.store
            .namespace(Namespace::Org(OrgId::new(ORG)))
            .await
            .is_none()
    );
}

/// A document that declares no table, stream table, batch table or retire entry.
const EMPTY_SOURCES: &str = r#"{"sources":{"cnc":{"type":"kafka","streams":[{"name":"s"}]}}}"#;

// V13
#[tokio::test]
async fn authz_an_empty_document_still_provisions_the_org_database() {
    let fx = Fixture::new().await;

    fx.apply(EMPTY_SOURCES).await.expect("empty document");

    assert_eq!(*fx.seam.calls.lock().unwrap(), 2, "probe, then the plan");
    assert_eq!(
        *fx.seam.functions.lock().unwrap(),
        [Vec::<String>::new()],
        "the function step runs too"
    );
}

// V13
#[tokio::test]
async fn authz_a_deployment_with_no_org_database_refuses_an_empty_document() {
    let fx = Fixture::without_org_database().await;

    let err = fx.apply(EMPTY_SOURCES).await.expect_err("no org db");

    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "org database not configured");
}

// V18
#[tokio::test]
async fn authz_plan_outputs_are_empty_without_a_batch_table() {
    let fx = Fixture::new().await;

    fx.apply(&doc(&["orders"], &[])).await.expect("one table");

    assert_eq!(
        *fx.seam.outputs.lock().unwrap(),
        [Vec::<[u8; 16]>::new(), Vec::new()]
    );
}

/// F18: a first apply the org database refuses leaves no catalog row and no pipeline, and the
/// caller sees a fixed sentence, not the database's own text.
#[tokio::test]
async fn a_first_apply_the_org_database_refuses_leaves_nothing_live() {
    let fx = Fixture::new().await;
    fx.seam.set(Script::OrgDatabase);

    let err = fx.apply(&doc(&["orders"], &[])).await.expect_err("refused");

    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "org database step refused: stair_lake");
    assert_eq!(*fx.seam.calls.lock().unwrap(), 1, "stopped at the probe");
    assert!(
        fx.store
            .namespace(Namespace::Org(OrgId::new(ORG)))
            .await
            .is_none()
    );
    let labels = fx.sql.org_labels(&OrgId::new(ORG)).await.expect("labels");
    assert!(labels.is_empty(), "a table was declared");

    fx.seam.set(Script::Ready);
    fx.apply(&doc(&["orders"], &[]))
        .await
        .expect("retry completes");
}

/// V52: `stream` without sources still fails `EmptySources`.
#[tokio::test]
async fn stream_without_sources_still_fails() {
    let fx = Fixture::new().await;
    let document = r#"{"stream":{"workflows":[]}}"#;
    let err = fx.apply(document).await.expect_err("refused");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        OrgDocument::from_authored(document)
            .expect_err("refused")
            .to_string()
    );
    assert_eq!(*fx.seam.calls.lock().unwrap(), 0);
}

// V26
#[tokio::test]
async fn a_caller_that_leaves_cannot_stop_the_apply_or_release_the_lock() {
    let fx = Fixture::new().await;
    let service = fx.service.clone();
    let orders = doc(&["orders"], &[]);
    let call = apply_doc_with_base(&service, ORG, &orders, None);
    // Drop the handler future right after it started: the task detaches.
    let _ = tokio::time::timeout(Duration::from_millis(1), call).await;

    let guard = fx.gate.org_locks().acquire(ORG).await;
    drop(guard);
    // The lock came back only after the task ended, so the apply is complete.
    assert_eq!(materialize_pipelines(&fx.doc().await).len(), 1);
}

#[tokio::test]
async fn v9_stale_expected_revision_is_aborted() {
    let fx = Fixture::new().await;
    let orders = doc(&["orders"], &[]);
    fx.apply(&orders).await.expect("first");

    let jobs = Arc::new(BumpAfterSnapshot {
        inner: Arc::clone(&fx.store),
        ns: Namespace::Org(OrgId::new(ORG)),
        armed: AtomicBool::new(true),
    });
    let service = StairOrgService::new(
        fx.gate.clone(),
        jobs,
        Arc::clone(&fx.sql) as Arc<dyn stair_catalog::OrgDocuments>,
        Arc::clone(&fx.sql) as Arc<dyn stair_catalog::Deploys>,
    )
    .with_tenancy(multi_org(), None)
    .with_lake_wave(wave(&fx.sql, &fx.store, &fx.seam));
    let err = apply_doc(&service, ORG, &orders).await.expect_err("stale");
    assert_eq!(err.code(), Code::Aborted);
    // The document row is written before the hop fails, so the message names its token (D-RW27 rule 7).
    assert_eq!(
        err.message(),
        format!(
            "{STALE_REVISION}; stored revision={}",
            stair_catalog::org_document_revision(&orders)
        )
    );
}

/// The open edition's service over the same catalog: no sink planning.
fn open_service(fx: &Fixture) -> StairOrgService {
    let mut open = wave(&fx.sql, &fx.store, &fx.seam);
    open.sinks = None;
    StairOrgService::new(
        fx.gate.clone(),
        Arc::clone(&fx.store),
        Arc::clone(&fx.sql) as Arc<dyn stair_catalog::OrgDocuments>,
        Arc::clone(&fx.sql) as Arc<dyn stair_catalog::Deploys>,
    )
    .with_tenancy(multi_org(), None)
    .with_lake_wave(open)
}

/// P13.7 egress E2: every `sinks` entry is refused at apply, plan and deploy, stream-table and
/// exportless ones included, before any catalog write.
#[tokio::test]
async fn egress_edition_open_controller_refuses_sinks_at_plan_apply_and_deploy() {
    let fx = Fixture::new().await;
    let open = open_service(&fx);
    let refusal = "sink `warehouse`: sinks are a Stair enterprise feature; remove the `sinks` \
                   entry to apply on this server";

    for exports in [&["orders"][..], &[]] {
        let with_sink = doc_with(&["orders"], &[], &warehouse(exports));

        let applied = apply_doc(&open, ORG, &with_sink).await.expect_err("apply");
        assert_eq!(applied.code(), Code::InvalidArgument);
        assert_eq!(applied.message(), refusal);

        let planned = plan_doc(&open, &with_sink, None).await;
        assert!(format!("{planned:?}").contains(refusal), "{planned:?}");

        let deployed = apply_with_deploy(&open, ORG, &with_sink, true)
            .await
            .expect_err("deploy");
        assert_eq!(deployed.message(), refusal);
    }
    let written = fx.store.namespace(Namespace::Org(OrgId::new(ORG))).await;
    assert!(written.is_none(), "a refused apply wrote catalog state");
}

/// P13.7 egress E4: an org with sinks moves between editions. The open controller refuses its
/// document and leaves the egress pipeline; enterprise applies the same document and keeps it;
/// only an open apply without `sinks` deletes it, and the reservation stays.
#[tokio::test]
async fn egress_edition_an_org_with_sinks_keeps_its_pipeline_until_sinks_are_removed() {
    let fx = Fixture::new().await;
    let with_sink = doc_with(&["orders"], &[], &warehouse(&["orders"]));
    fx.apply(&with_sink).await.expect("enterprise applies");
    let doc = fx.doc().await;
    let [egress] = egress_pipelines(&doc)[..] else {
        panic!("one egress pipeline");
    };
    let id = egress.pipeline_id;
    let spec = spec_of(&doc, egress).cloned();
    let open = open_service(&fx);

    apply_doc(&open, ORG, &with_sink)
        .await
        .expect_err("the open edition refuses the stored document");
    let doc = fx.doc().await;
    assert_eq!(spec_of(&doc, egress_pipelines(&doc)[0]).cloned(), spec);

    fx.apply(&with_sink)
        .await
        .expect("enterprise applies again");
    assert_eq!(egress_pipelines(&fx.doc().await)[0].pipeline_id, id);

    apply_doc(&open, ORG, &doc_with(&["orders"], &[], ""))
        .await
        .expect("without sinks the open edition applies");
    assert!(egress_pipelines(&fx.doc().await).is_empty());
    assert!(
        fx.store
            .snapshot()
            .await
            .reservations()
            .any(|row| row.sink.as_deref() == Some("warehouse")),
        "the reservation outlives the pipeline"
    );
}

#[test]
fn org_id_over_255_bytes_is_invalid_argument() {
    assert!(require_org_id(&"a".repeat(255)).is_ok());
    let err = require_org_id(&"a".repeat(256)).expect_err("256 bytes");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "org_id is at most 255 bytes");
}

#[tokio::test]
async fn an_org_id_with_a_dot_or_a_reserved_name_is_refused_before_any_catalog_write() {
    let fx = Fixture::new().await;
    let orders = doc(&["orders"], &[]);
    for org in ["a.b", ".a", "stream", "stair"] {
        let err = apply_doc(&fx.service, org, &orders).await.expect_err(org);
        assert_eq!(err.code(), Code::InvalidArgument, "{org}");
        let written = fx.store.namespace(Namespace::Org(OrgId::new(org))).await;
        assert!(written.is_none(), "{org} wrote catalog state");
    }
}

#[tokio::test]
async fn v12_bad_by_and_org_errors_are_invalid_argument() {
    let fx = Fixture::new().await;
    let orders = doc(&["orders"], &[]);
    let cases = [
        ("", "by is required"),
        ("   ", "by is required"),
        (&"a".repeat(701), "by is at most 700 characters"),
        ("\u{7}", "by must not contain control characters"),
    ];
    for (by, want) in cases {
        let mut request = Request::new(ApplyOrgDocumentRequest {
            org_id: ORG.to_owned(),
            document: orders.clone(),
            by: by.to_owned(),
            base_revision: None,
            deploy: false,
            source_destination: false,
            deploy_id: String::new(),
        });
        request.set_timeout(Duration::from_secs(5));
        let err = fx.service.apply_org_document(request).await.expect_err(by);
        assert_eq!(err.code(), Code::InvalidArgument, "{by:?}");
        assert_eq!(err.message(), want, "{by:?}");
    }
    for unknown in [
        r#"{"events":[],"tables":{}}"#,
        r#"{"nope":true}"#,
        r#"{"sources":{"s":{"type":"mqtt","streams":[{"name":"a"}]}}}"#,
    ] {
        let err = fx.apply(unknown).await.expect_err(unknown);
        assert_eq!(err.code(), Code::InvalidArgument, "{unknown}");
        assert_eq!(
            err.message(),
            OrgDocument::from_authored(unknown)
                .expect_err(unknown)
                .to_string()
        );
    }
}

#[tokio::test]
async fn v13_missing_deadline_is_invalid_argument() {
    let fx = Fixture::new().await;
    let request = Request::new(ApplyOrgDocumentRequest {
        org_id: ORG.to_owned(),
        document: doc(&["orders"], &[]),
        by: BY.to_owned(),
        base_revision: None,
        deploy: false,
        source_destination: false,
        deploy_id: String::new(),
    });
    let err = fx
        .service
        .apply_org_document(request)
        .await
        .expect_err("no deadline");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), NO_DEADLINE);
}

#[tokio::test]
async fn v18_first_apply_reserves_one_run_and_provisions_at_its_base() {
    let fx = Fixture::new().await;
    fx.apply(EMPTY_SOURCES).await.expect("first");

    let snapshot = fx.store.snapshot().await;
    assert_eq!(reserved_runs(&snapshot), vec![(1, 5)]);
    assert_eq!(provision_ids(&snapshot, ORG), vec![1]);

    fx.apply(EMPTY_SOURCES).await.expect("again");
    let again = fx.store.snapshot().await;
    assert_eq!(
        reserved_runs(&again),
        vec![(1, 5)],
        "re-apply reserves nothing"
    );
}

#[tokio::test]
async fn v18_second_org_reserves_the_next_run() {
    let fx = Fixture::new().await;
    fx.apply(EMPTY_SOURCES).await.expect("first");

    apply_doc(&fx.service, "globex", EMPTY_SOURCES)
        .await
        .expect("second org");
    let both = fx.store.snapshot().await;
    assert_eq!(reserved_runs(&both), vec![(1, 5), (6, 10)]);
    assert_eq!(provision_ids(&both, "globex"), vec![6]);
}

#[tokio::test]
async fn v18_two_first_applies_at_once_leave_one_provision_pipeline() {
    let fx = Fixture::new().await;

    let (a, b) = tokio::join!(fx.apply(EMPTY_SOURCES), fx.apply(EMPTY_SOURCES));

    assert!(a.is_ok() || b.is_ok(), "one of them wins");
    let snapshot = fx.store.snapshot().await;
    assert_eq!(provision_ids(&snapshot, ORG).len(), 1);
}

#[tokio::test]
async fn v18_refused_document_reserves_nothing() {
    let fx = Fixture::new().await;

    let err = fx.apply("{").await.expect_err("bad document");

    assert_eq!(err.code(), Code::InvalidArgument);
    let snapshot = fx.store.snapshot().await;
    assert!(reserved_runs(&snapshot).is_empty());
    assert!(
        snapshot
            .namespace(&Namespace::Org(OrgId::new(ORG)))
            .is_none()
    );
}

#[tokio::test]
async fn v18_run_too_large_to_bind_is_resource_exhausted_and_stays_reserved() {
    let fx = Fixture::new().await;
    let huge = std::num::NonZeroU32::new(u32::MAX / 100).expect("non-zero");
    fx.store
        .apply(
            Namespace::Org(OrgId::new("globex")),
            None,
            JobSpecMutation::ReservePipelineIds(stair_catalog::Reserve::Run(huge)),
        )
        .await
        .expect("reserve");

    let err = fx.apply(EMPTY_SOURCES).await.expect_err("cannot bind");

    assert_eq!(err.code(), Code::ResourceExhausted);
    let snapshot = fx.store.snapshot().await;
    assert_eq!(reserved_runs(&snapshot).len(), 2, "the run stays reserved");
    assert!(provision_ids(&snapshot, ORG).is_empty(), "and unused");
}

// --- retire admission and layer 2 (V50, V52) --------------------------------

/// V52: every step-4 refusal returns its message and writes nothing.
#[tokio::test]
async fn every_step_4_refusal_names_its_message_and_writes_nothing() {
    let fx = Fixture::new().await;
    let both = fx
        .apply(&doc(&["orders", "items"], &[]))
        .await
        .expect("two");
    let (orders, items) = (table_id_of(&both, "orders"), table_id_of(&both, "items"));
    let pending = fx.reserve_pending("lots").await;
    let snapshot = (*fx.store.snapshot().await).clone();
    let labels = fx.labels().await;
    let cases: Vec<(String, Code, String)> = vec![
        (
            doc_with(
                &["items"],
                &[],
                r#""retire":[{"label":"orders","table_id":"nope"}]"#,
            ),
            Code::InvalidArgument,
            "retire `orders`: table_id is not a UUID".to_owned(),
        ),
        (
            doc(&["orders", "items", "extra"], &[("orders", orders)]),
            Code::InvalidArgument,
            "table `orders` is under both `tables` and `retire`".to_owned(),
        ),
        (
            doc(&["orders", "items", "extra"], &[("ghost", orders)]),
            Code::FailedPrecondition,
            "retire `ghost`: no table holds this label".to_owned(),
        ),
        (
            doc(&["items", "extra"], &[("orders", items)]),
            Code::FailedPrecondition,
            format!(
                "retire `orders`: label belongs to `{}`, not `{}`",
                orders.0, items.0
            ),
        ),
        (
            doc(&["items", "extra"], &[("lots", pending)]),
            Code::FailedPrecondition,
            "retire `lots`: table is not published".to_owned(),
        ),
        (
            doc(&["items", "extra"], &[]),
            Code::FailedPrecondition,
            format!(
                "table `orders` (table_id `{}`) is live; list it under `tables` or `retire`",
                orders.0
            ),
        ),
    ];

    for (document, code, message) in cases {
        let err = fx.apply(&document).await.expect_err(&message);

        assert_eq!(err.code(), code, "{message}");
        assert_eq!(err.message(), message);
        assert_nothing_written(&fx, &snapshot, &labels).await;
    }
    assert!(fx.seam.cut_log.lock().unwrap().is_empty(), "no cut either");
}

const LEDGER: &str = r#"{"tables":{"ledger":{"kind":"operational","key":["id"],
    "columns":[{"name":"id","type":"bigint","nullable":false},{"name":"note","type":"varchar"}]}}}"#;

const KEYLESS_AND_KEYED: &str = r#"{"tables":{
    "logs":{"kind":"operational","columns":[{"name":"id","type":"bigint","nullable":false}]},
    "ledger":{"kind":"operational","key":["id"],
      "columns":[{"name":"id","type":"bigint","nullable":false}]}}}"#;

#[tokio::test]
async fn keyless_apply_warns_only_for_the_keyless_operational_table() {
    let fx = Fixture::new().await;

    let reply = fx.apply(KEYLESS_AND_KEYED).await.expect("applies");

    let warned = |name: &str| {
        let row = reply.tables.iter().find(|r| r.name == name).expect("row");
        row.warnings
            .iter()
            .map(|w| w.code.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(warned("logs"), ["no_key"]);
    assert!(warned("ledger").is_empty());
    let message = &reply
        .tables
        .iter()
        .find(|r| r.name == "logs")
        .unwrap()
        .warnings[0];
    assert_eq!(message.message, "no key: lake copy is insert-only");
    assert_eq!(message.hint, "declare a key to mirror updates and deletes");
}

/// A Lake entry whose keys are out of order, naming its dataset with `spelling` (or none).
fn lake_entry(name: &str, spelling: &str) -> String {
    let dataset = if spelling.is_empty() {
        String::new()
    } else {
        format!(r#""{spelling}":"sales","#)
    };
    format!(
        r#""{name}":{{"write":"append_only",{dataset}"kind":"lake",
        "columns":[{{"type":"bigint","name":"order_id","nullable":false}}]}}"#
    )
}

fn tables_of(entries: &[String]) -> String {
    format!(r#"{{"tables":{{{}}}}}"#, entries.join(","))
}

fn warned(reply: &ApplyOrgDocumentResponse, name: &str) -> Vec<String> {
    let row = reply.tables.iter().find(|r| r.name == name).expect("row");
    row.warnings.iter().map(|w| w.code.clone()).collect()
}

async fn pulled(fx: &Fixture) -> Result<(String, String), Status> {
    fx.service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .map(|reply| {
            let reply = reply.into_inner();
            (reply.document, reply.revision)
        })
}

// V67: the old spelling warns on its own table only.
#[tokio::test]
async fn dataset_old_spelling_warns_only_on_its_table() {
    let fx = Fixture::new().await;
    let mixed = tables_of(&[
        lake_entry("orders", "schema"),
        lake_entry("audit_log", "dataset"),
    ]);

    let reply = fx.apply(&mixed).await.expect("applies");

    assert_eq!(warned(&reply, "orders"), ["schema_spelling"]);
    assert!(warned(&reply, "audit_log").is_empty());
    let warning = &reply
        .tables
        .iter()
        .find(|r| r.name == "orders")
        .unwrap()
        .warnings[0];
    assert_eq!(warning.message, "`schema` is the old spelling of `dataset`");
    assert_eq!(
        warning.hint,
        "rename the entry's `schema` field to `dataset`"
    );

    let both = tables_of(&[
        lake_entry("orders", "dataset"),
        lake_entry("audit_log", "dataset"),
    ]);
    let reply = fx.apply(&both).await.expect("applies");
    assert!(warned(&reply, "orders").is_empty());
    assert!(warned(&reply, "audit_log").is_empty());
}

// V68: apply stores `dataset` in place of `schema`, sorted, under the stored text's revision.
#[tokio::test]
async fn dataset_apply_rewrites_the_old_spelling_before_it_stores() {
    let fx = Fixture::new().await;
    let authored = tables_of(&[lake_entry("orders", "schema")]);

    let reply = apply_doc_with_base(&fx.service, ORG, &authored, None)
        .await
        .expect("applies");

    let (document, revision) = pulled(&fx).await.expect("stored");
    assert_eq!(
        document,
        r#"{"tables":{"orders":{"columns":[{"name":"order_id","nullable":false,"type":"bigint"}],"dataset":"sales","kind":"lake","write":"append_only"}}}"#
    );
    assert_eq!(revision, stair_catalog::org_document_revision(&document));
    assert_ne!(revision, stair_catalog::org_document_revision(&authored));
    assert_eq!(reply.revision, revision);
}

// V68 near-misses: a document without `schema` is stored byte for byte.
#[tokio::test]
async fn dataset_apply_stores_a_document_without_schema_as_authored() {
    for spelling in ["dataset", ""] {
        let fx = Fixture::new().await;
        let authored = tables_of(&[lake_entry("orders", spelling)]);

        let reply = apply_doc_with_base(&fx.service, ORG, &authored, None)
            .await
            .expect("applies");

        let stored = pulled(&fx).await.expect("stored");
        let want = stair_catalog::org_document_revision(&authored);
        assert_eq!(stored, (authored, want.clone()), "{spelling:?}");
        assert_eq!(reply.revision, want, "{spelling:?}");
    }
}

// V68: both spellings are refused and nothing is stored; a plan stores nothing.
#[tokio::test]
async fn dataset_both_spellings_refused_and_plan_stores_nothing() {
    let fx = Fixture::new().await;
    let both = r#"{"tables":{"orders":{"kind":"lake","write":"append_only","dataset":"a","schema":"a",
        "columns":[{"name":"order_id","type":"bigint","nullable":false}]}}}"#;

    let err = apply_doc_with_base(&fx.service, ORG, both, None)
        .await
        .expect_err("both spellings");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        err.message().contains("`schema` is its old spelling"),
        "{err:?}"
    );
    assert!(pulled(&fx).await.is_err(), "nothing stored");

    let old = tables_of(&[lake_entry("orders", "schema")]);
    plan_doc(&fx.service, &old, None).await.expect("plans");
    assert!(pulled(&fx).await.is_err(), "a plan stores nothing");
}

fn operational_specs(doc: &stair_catalog::NamespaceDoc) -> Vec<&TaskSpecRecord> {
    doc.specs
        .values()
        .filter(|spec| matches!(spec.body, TaskSpec::Operational { .. }))
        .collect()
}

#[tokio::test]
async fn an_operational_table_gets_its_spec_after_step_5_and_a_deferral_removes_it() {
    let fx = Fixture::new().await;

    let reply = fx.apply(LEDGER).await.expect("first");

    assert_eq!(reply.tables[0].state, "ready");
    let ledger = table_id_of(&reply, "ledger");
    let after = fx.doc().await;
    let [spec] = operational_specs(&after)[..] else {
        panic!("one Operational spec");
    };
    let TaskSpec::Operational {
        table_id,
        definition_version,
        relation,
        ..
    } = &spec.body
    else {
        unreachable!();
    };
    assert_eq!((*table_id, *definition_version), (ledger, 1));
    assert_eq!(
        (relation.schema.as_str(), relation.table.as_str()),
        ("public", format!("t_{}", ledger.0.simple()).as_str())
    );
    assert_eq!(
        after.pipelines[&spec.pipeline_id].kind,
        PipelineKind::Materialize
    );

    fx.seam.set(Script::Deferred("relation audit"));
    let deferred = fx.apply(LEDGER).await.expect("deferred");

    assert_eq!(deferred.tables[0].state, "deferred");
    assert_eq!(deferred.tables[0].condition, "relation audit");
    assert!(operational_specs(&fx.doc().await).is_empty());

    fx.seam.set(Script::Ready);
    fx.apply(LEDGER).await.expect("healed");
    assert_eq!(operational_specs(&fx.doc().await).len(), 1);
}

#[tokio::test]
async fn an_unchanged_reapply_over_a_ready_operational_table_writes_nothing() {
    let fx = Fixture::new().await;
    fx.apply(LEDGER).await.expect("first");
    let before = fx.doc().await;

    fx.apply(LEDGER).await.expect("second");

    assert_eq!(fx.doc().await.specs, before.specs);
}

#[tokio::test]
async fn retiring_an_operational_table_runs_its_cut_and_removes_its_spec() {
    let fx = Fixture::new().await;
    let reply = fx.apply(LEDGER).await.expect("first");
    let ledger = table_id_of(&reply, "ledger");

    fx.apply(&doc(&[], &[("ledger", ledger)]))
        .await
        .expect("retires");

    assert!(operational_specs(&fx.doc().await).is_empty());
    assert!(matches!(fx.lookup(ledger).await, TableLookup::Retired(_)));
    let cuts: Vec<_> = fx
        .seam
        .cut_log
        .lock()
        .unwrap()
        .iter()
        .map(|c| c.0)
        .collect();
    assert_eq!(cuts, [ledger], "the org-database cut ran for the table");
}

#[tokio::test]
async fn drop_org_cuts_and_unserves_an_operational_table() {
    let fx = Fixture::new().await;
    let reply = fx.apply(LEDGER).await.expect("first");
    let ledger = table_id_of(&reply, "ledger");

    fx.drop_org().await.expect("drop");

    assert!(matches!(fx.lookup(ledger).await, TableLookup::Retired(_)));
    assert!(fx.seam.cut.lock().unwrap().contains(&ledger));
    assert!(operational_specs(&fx.doc().await).is_empty());
}

#[tokio::test]
async fn a_retire_only_document_retires_the_last_table_and_its_replay_writes_nothing() {
    let fx = Fixture::new().await;
    let reply = fx.apply(&doc(&["orders"], &[])).await.expect("first");
    let orders = table_id_of(&reply, "orders");
    let retire = doc(&[], &[("orders", orders)]);

    let first = fx.apply(&retire).await.expect("retires");

    assert!(first.tables.is_empty());
    assert_eq!(
        running_tables(&fx.doc().await),
        0,
        "spec removed in the call"
    );
    let TableLookup::Retired(retired) = fx.lookup(orders).await else {
        panic!("orders is Retired");
    };
    let after_first = (retired.version, fx.doc().await.specs.clone());
    assert_eq!(
        fx.seam
            .cut_log
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.0)
            .collect::<Vec<_>>(),
        [orders]
    );

    fx.apply(&retire).await.expect("replay");

    let TableLookup::Retired(again) = fx.lookup(orders).await else {
        panic!("still Retired");
    };
    assert_eq!((again.version, fx.doc().await.specs.clone()), after_first);
    assert_eq!(fx.seam.cut.lock().unwrap().len(), 1, "one binding cut");
}

/// V52: a crash between the catalog transition and the spec removal converges
/// on the next apply through `Same` and the sweep.
#[tokio::test]
async fn a_crash_after_the_catalog_retirement_converges_through_same_and_the_sweep() {
    let fx = Fixture::new().await;
    let both = fx
        .apply(&doc(&["orders", "items"], &[]))
        .await
        .expect("two");
    let (orders, items) = (table_id_of(&both, "orders"), table_id_of(&both, "items"));
    // The cut and the catalog transition committed; the spec removal did not.
    fx.seam.cut.lock().unwrap().insert(orders);
    let writer = TableWriter::of(&fx.sql);
    writer
        .retire(Retire {
            org: OrgId::new(ORG),
            lr: orders,
        })
        .await
        .expect("retired");
    assert_eq!(running_tables(&fx.doc().await), 2);

    fx.apply(&doc(&["items"], &[])).await.expect("the sweep");

    assert_eq!(running_tables(&fx.doc().await), 1, "only items runs");
    assert!(matches!(fx.lookup(items).await, TableLookup::Published(_)));

    fx.apply(&doc(&["items"], &[]))
        .await
        .expect("replay is quiet");
    assert_eq!(running_tables(&fx.doc().await), 1);
}

// --- the retirement cut and replay (V51, controller level) ------------------

/// V51: interrupt after the cut. The re-listed `Live` table fails the whole
/// apply, names the retire entry, and leaves siblings and later hops alone. An
/// explicit retire then finishes the transition and the spec removal.
#[tokio::test]
async fn a_cut_binding_fails_the_apply_and_an_explicit_retire_finishes_it() {
    let fx = Fixture::new().await;
    let both = fx
        .apply(&doc(&["orders", "items"], &[]))
        .await
        .expect("two");
    let (orders, items) = (table_id_of(&both, "orders"), table_id_of(&both, "items"));
    fx.seam.cut.lock().unwrap().insert(orders);
    let before = fx.doc().await;
    let relist = doc(&["orders", "items"], &[]);

    let err = fx.apply(&relist).await.expect_err("cut binding");

    assert_eq!(err.code(), Code::FailedPrecondition);
    let message = err.message();
    assert!(message.contains("`orders`"), "{message}");
    assert!(message.contains(&orders.0.to_string()), "{message}");
    assert!(message.contains("retire: [{"), "{message}");
    let after = fx.doc().await;
    assert_eq!(after.specs, before.specs, "no sibling cleanup, no new spec");
    assert!(
        after
            .pipelines
            .values()
            .all(|p| p.kind != PipelineKind::Batch),
        "no later Batch publication"
    );
    assert!(matches!(fx.lookup(orders).await, TableLookup::Published(_)));

    let retire = doc(&["items"], &[("orders", orders)]);
    fx.apply(&retire).await.expect("explicit retire");

    assert!(matches!(fx.lookup(orders).await, TableLookup::Retired(_)));
    assert_eq!(running_tables(&fx.doc().await), 1);
    assert!(matches!(fx.lookup(items).await, TableLookup::Published(_)));
    assert_eq!(
        fx.seam.cut.lock().unwrap().len(),
        1,
        "the cut stayed one binding"
    );
}

/// V51: interrupt after the transition. The replay returns `Same` and removes
/// the remaining spec exactly once.
#[tokio::test]
async fn a_replay_after_the_transition_removes_the_remaining_spec_once() {
    let fx = Fixture::new().await;
    let both = fx
        .apply(&doc(&["orders", "items"], &[]))
        .await
        .expect("two");
    let orders = table_id_of(&both, "orders");
    fx.seam.cut.lock().unwrap().insert(orders);
    TableWriter::of(&fx.sql)
        .retire(Retire {
            org: OrgId::new(ORG),
            lr: orders,
        })
        .await
        .expect("retired");
    let retire = doc(&["items"], &[("orders", orders)]);

    fx.apply(&retire).await.expect("replay");

    assert_eq!(running_tables(&fx.doc().await), 1);
    let TableLookup::Retired(first) = fx.lookup(orders).await else {
        panic!("Retired");
    };
    let specs = fx.doc().await.specs.clone();

    fx.apply(&retire).await.expect("again");

    let TableLookup::Retired(second) = fx.lookup(orders).await else {
        panic!("Retired");
    };
    assert_eq!(first.version, second.version, "no second transition");
    assert_eq!(fx.doc().await.specs, specs, "no second removal");
}

/// A failed cut starts no catalog transition.
#[tokio::test]
async fn a_failed_cut_starts_no_catalog_transition() {
    let fx = Fixture::new().await;
    let reply = fx.apply(&doc(&["orders"], &[])).await.expect("first");
    let orders = table_id_of(&reply, "orders");
    fx.seam.cut_fails.store(true, Ordering::SeqCst);

    let err = fx
        .apply(&doc(&[], &[("orders", orders)]))
        .await
        .expect_err("cut refused");

    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(matches!(fx.lookup(orders).await, TableLookup::Published(_)));
    assert_eq!(running_tables(&fx.doc().await), 1);
}

// --- DropOrg (V53) ----------------------------------------------------------

/// V53: tables transition before the first pipeline delete; the empty `Provision`
/// pipeline stays as evidence and refuses a re-apply, also after a restart.
#[tokio::test]
async fn drop_org_retires_and_abandons_before_deleting_and_refuses_a_reapply() {
    let fx = Fixture::new().await;
    let both = fx
        .apply(&doc(&["orders", "items"], &[]))
        .await
        .expect("two");
    let (orders, items) = (table_id_of(&both, "orders"), table_id_of(&both, "items"));
    let pending = fx.reserve_pending("lots").await;
    let held = fx.doc().await.pipelines.len();
    let materialize_ids: Vec<u64> = materialize_pipelines(&fx.doc().await)
        .iter()
        .map(|p| u64::from(p.pipeline_id.get()))
        .collect();

    let dropped = fx.drop_org().await.expect("drop");

    let cuts = fx.seam.cut_log.lock().unwrap().clone();
    assert_eq!(cuts.len(), 2);
    assert!(
        cuts.iter().all(|(_, pipelines)| *pipelines == held),
        "every cut ran before the first delete: {cuts:?}"
    );
    assert!(matches!(fx.lookup(orders).await, TableLookup::Retired(_)));
    assert!(matches!(fx.lookup(items).await, TableLookup::Retired(_)));
    let TableLookup::Unpublished(identity) = fx.lookup(pending).await else {
        panic!("the pending table is unpublished");
    };
    assert_eq!(identity.state, CatalogTableState::Abandoned);
    assert!(
        dropped.dropped_pipeline_ids[..materialize_ids.len()]
            .iter()
            .all(|id| materialize_ids.contains(id)),
        "Materialize first: {dropped:?}"
    );
    let doc = fx.doc().await;
    assert_eq!(doc.pipelines.len(), 1, "only the Provision pipeline stays");
    assert!(doc.specs.is_empty(), "and it holds no spec");

    let message = "org `acme` was dropped; org ids are never reused";
    let err = fx
        .apply(&doc_with(&["orders"], &[], ""))
        .await
        .expect_err("dropped");
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), message);
    let restarted = StairOrgService::new(
        fx.gate.clone(),
        Arc::clone(&fx.store),
        Arc::clone(&fx.sql) as Arc<dyn stair_catalog::OrgDocuments>,
        Arc::clone(&fx.sql) as Arc<dyn stair_catalog::Deploys>,
    )
    .with_tenancy(multi_org(), None)
    .with_lake_wave(wave(&fx.sql, &fx.store, &fx.seam));
    let err = apply_doc(&restarted, ORG, EMPTY_SOURCES)
        .await
        .expect_err("after restart");
    assert_eq!(err.message(), message);
}

/// V53: a retry skips finished tables and finishes the interrupted one.
#[tokio::test]
async fn a_drop_org_retry_finishes_interrupted_work() {
    let fx = Fixture::new().await;
    let both = fx
        .apply(&doc(&["orders", "items"], &[]))
        .await
        .expect("two");
    let (orders, items) = (table_id_of(&both, "orders"), table_id_of(&both, "items"));
    // `items` was cut and left `Live`; the first drop then fails on `orders`.
    fx.seam.cut.lock().unwrap().insert(items);
    fx.seam.cut_fails.store(true, Ordering::SeqCst);

    let err = fx.drop_org().await.expect_err("cut refused");

    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(fx.doc().await.pipelines.len() > 1, "nothing was deleted");

    fx.seam.cut_fails.store(false, Ordering::SeqCst);
    fx.drop_org().await.expect("retry");

    assert!(matches!(fx.lookup(orders).await, TableLookup::Retired(_)));
    assert!(matches!(fx.lookup(items).await, TableLookup::Retired(_)));
    assert_eq!(fx.doc().await.pipelines.len(), 1);
    let again = fx.drop_org().await.expect("idempotent");
    assert!(again.dropped_pipeline_ids.is_empty());
}

#[test]
fn a_refused_declare_is_invalid_argument() {
    let status = declare_status(DeclareError::Refused("batch table `t`: parse".to_owned()));
    assert_eq!(status.code(), Code::InvalidArgument);
}

async fn stored(fx: &Fixture) -> Result<String, Status> {
    fx.service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .map(|reply| reply.into_inner().revision)
}

#[tokio::test]
async fn d_rw27_first_apply_needs_no_base_and_returns_the_token_of_the_text() {
    let fx = Fixture::new().await;
    let orders = doc(&["orders"], &[]);

    let reply = apply_doc_with_base(&fx.service, ORG, &orders, None)
        .await
        .expect("first apply");

    assert_eq!(
        reply.revision,
        stair_catalog::org_document_revision(&orders)
    );
    let pulled = fx
        .service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .expect("pull")
        .into_inner();
    assert_eq!((pulled.document, pulled.revision), (orders, reply.revision));
}

#[tokio::test]
async fn d_rw27_a_reapply_of_the_same_text_keeps_the_token_and_needs_the_base() {
    let fx = Fixture::new().await;
    let orders = doc(&["orders"], &[]);
    let first = apply_doc_with_base(&fx.service, ORG, &orders, None)
        .await
        .expect("first");

    let again = apply_doc_with_base(&fx.service, ORG, &orders, Some(first.revision.clone()))
        .await
        .expect("same revision");
    let without = apply_doc_with_base(&fx.service, ORG, &orders, None)
        .await
        .expect_err("no base on an existing org");

    assert_eq!(again.revision, first.revision);
    assert_eq!(stored(&fx).await.unwrap(), first.revision);
    assert_eq!(without.code(), Code::AlreadyExists);
    assert!(without.message().contains(&first.revision));
}

#[tokio::test]
async fn d_rw27_a_stale_base_is_aborted_and_writes_nothing() {
    let fx = Fixture::new().await;
    let one = doc(&["orders"], &[]);
    let two = doc(&["orders", "items"], &[]);
    let first = apply_doc_with_base(&fx.service, ORG, &one, None)
        .await
        .expect("first");
    let second = apply_doc_with_base(&fx.service, ORG, &two, Some(first.revision.clone()))
        .await
        .expect("newer apply");
    let before = fx.doc().await.revision;

    let err = apply_doc_with_base(&fx.service, ORG, &one, Some(first.revision))
        .await
        .expect_err("stale copy");

    assert_eq!(err.code(), Code::Aborted);
    assert_eq!(
        err.message(),
        format!("base_revision is stale; current={}", second.revision)
    );
    assert_eq!(stored(&fx).await.unwrap(), second.revision);
    assert_eq!(fx.doc().await.revision, before);
}

#[tokio::test]
async fn d_rw27_an_unknown_org_reads_not_found_and_a_base_with_no_row_is_not_found() {
    let fx = Fixture::new().await;

    assert_eq!(stored(&fx).await.unwrap_err().code(), Code::NotFound);
    let err = apply_doc_with_base(
        &fx.service,
        ORG,
        &doc(&["orders"], &[]),
        Some("sha256:x".into()),
    )
    .await
    .expect_err("base with no row");
    assert_eq!(err.code(), Code::NotFound);
    let empty = apply_doc_with_base(
        &fx.service,
        ORG,
        &doc(&["orders"], &[]),
        Some(String::new()),
    )
    .await
    .expect_err("empty base");
    assert_eq!(empty.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn d_rw27_the_token_is_stable_across_a_noop_reapply() {
    let fx = Fixture::new().await;
    let orders = doc(&["orders"], &[]);
    let first = apply_doc_with_base(&fx.service, ORG, &orders, None)
        .await
        .expect("first");

    apply_doc(&fx.service, ORG, &orders).await.expect("noop");
    apply_doc(&fx.service, ORG, &orders).await.expect("noop");

    assert_eq!(stored(&fx).await.unwrap(), first.revision);
    assert!(first.revision.starts_with("sha256:") && first.revision.len() == 71);
}

// --- functions (P12.32) -----------------------------------------------------

const FUNCTION_TABLE: &str = r#""tables":{"orders":{"kind":"operational","key":["id"],"columns":[{"name":"id","type":"bigint","nullable":false},
    {"name":"status","type":"text"}]}}"#;

fn function_doc(sql: &str) -> String {
    format!(
        r#"{{{FUNCTION_TABLE},"functions":[{{"name":"by_status","volatility":"stable",
        "params":[{{"name":"wanted","type":"text"}}],
        "returns":{{"table":[{{"name":"id","type":"bigint"}}]}},"sql":"{sql}"}}]}}"#
    )
}

#[tokio::test]
async fn a_function_reaches_the_step_with_each_label_as_its_relation() {
    let fx = Fixture::new().await;

    let reply = fx
        .apply(&function_doc("SELECT id FROM orders WHERE status = wanted"))
        .await
        .expect("applies");

    let id = table_id_of(&reply, "orders");
    let calls = fx.seam.functions.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0],
        [format!(
            r#"SELECT id FROM public."t_{}" AS "orders" WHERE status = wanted"#,
            id.0.simple()
        )]
    );
}

#[tokio::test]
async fn a_body_the_check_refuses_writes_nothing_and_never_reaches_the_step() {
    let fx = Fixture::new().await;
    let before = (*fx.store.snapshot().await).clone();

    for sql in [
        "SELECT pg_sleep(1)",
        "SELECT * FROM pg_class",
        "DROP TABLE orders",
    ] {
        let err = fx
            .apply(&function_doc(sql))
            .await
            .expect_err("refused before any write");

        assert_eq!(err.code(), Code::InvalidArgument, "{sql}");
        assert!(
            err.message().contains("function `by_status`"),
            "{}",
            err.message()
        );
    }
    assert_nothing_written(&fx, &before, &[]).await;
    assert!(fx.seam.functions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_function_postgres_refuses_fails_naming_it_and_keeps_the_document() {
    let fx = Fixture::new().await;
    *fx.seam.function_refusal.lock().unwrap() = Some(r#"column "nope" does not exist"#);

    let err = fx
        .apply(&function_doc("SELECT id FROM orders WHERE status = wanted"))
        .await
        .expect_err("refused");

    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(
        err.message()
            .starts_with(r#"function `by_status`: column "nope" does not exist"#),
        "{}",
        err.message()
    );
    let stored = fx
        .service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .expect("the document is stored");
    assert!(stored.into_inner().document.contains("by_status"));
}

#[tokio::test]
async fn removing_the_last_function_still_runs_the_step_with_no_function() {
    let fx = Fixture::new().await;
    fx.apply(&function_doc("SELECT id FROM orders WHERE status = wanted"))
        .await
        .expect("first");

    fx.apply(&format!("{{{FUNCTION_TABLE}}}"))
        .await
        .expect("second");

    let calls = fx.seam.functions.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    assert!(calls[1].is_empty(), "drop-all with nothing to create");
}

/// SK-5 (P2.6b PD-S2): the provision step ensures the output stream once per apply, before it
/// writes any spec, and the Parse and Sink specs name that same stream.
#[tokio::test]
async fn a_parse_apply_ensures_the_output_stream_once_before_any_spec() {
    let fx = Fixture::new().await;
    let json = parse_document(&[parse_table_json(
        "Zeta",
        "[]",
        &[parse_field("a", "Int", false, None)],
    )]);
    fx.apply(&json).await.expect("applies");
    let doc = fx.doc().await;
    let provision = doc
        .pipelines
        .values()
        .find(|pipeline| pipeline.kind == PipelineKind::Provision)
        .expect("provision pipeline");
    let wanted = output_stream(&OrgId::new(ORG), provision.pipeline_id.get());
    assert_eq!(
        fx.seam.log.provision_calls(),
        vec![stair_log::ProvisionCall::Ensure(stair_log::StreamId::new(
            wanted.as_str()
        ))],
        "one ensure of the name the specs carry"
    );
    let parse = parse_specs(&doc);
    assert!(
        parse[0]
            .input
            .as_deref()
            .is_some_and(|input| input.contains(wanted.as_str())),
        "the Parse spec names the ensured stream"
    );
}

#[tokio::test]
async fn a_failed_ensure_writes_no_spec_and_an_org_with_no_stream_ensures_nothing() {
    let fx = Fixture::new().await;
    let json = parse_document(&[parse_table_json(
        "Zeta",
        "[]",
        &[parse_field("a", "Int", false, None)],
    )]);
    fx.seam.log.fail_next_provision();
    let err = fx.apply(&json).await.expect_err("the ensure fails");
    assert_eq!(err.code(), Code::Unavailable);
    assert!(fx.doc().await.specs.is_empty(), "no spec was written");

    let again = Fixture::new().await;
    again.seam.log.set_durable(false);
    let err = again.apply(&json).await.expect_err("not durable");
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(again.doc().await.specs.is_empty());

    let no_stream = Fixture::new().await;
    no_stream.apply(EMPTY_SOURCES).await.expect("applies");
    assert!(no_stream.seam.log.provision_calls().is_empty());
}

#[tokio::test]
async fn live_pg_without_kafka_bootstrap_returns_some() {
    let sql = Arc::new(
        SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .expect("mem"),
    );
    let mut config =
        crate::config::Config::new(CatalogStoreBackend::Mem, "127.0.0.1:0".parse().unwrap());
    config.lake.log = stair_bridge::LakeLogKind::Pg;
    config.kafka = None;
    config.org_db = Some(crate::config::OrgDbAdmin {
        host: "127.0.0.1".into(),
        port: 5432,
        user: "postgres".into(),
        password: stair_bridge::SecretName::parse("pg").expect("name"),
        ssl_mode: stair_bridge::SslMode::Disabled,
        maintenance_database: "postgres".into(),
        password_mode: crate::config::PasswordMode::Verifier,
        deployment: crate::Deployment::Cloud,
        credentials: None,
        install: std::sync::Arc::new(crate::install::NoInstallHook),
        lead: None,
    });
    assert!(LakeWave::live(&sql, &config, std::sync::Arc::default()).is_some());
}

#[test]
fn p1313_the_catalogs_database_name_comes_from_the_config() {
    let name = |catalog| {
        let config = crate::config::Config::new(catalog, "127.0.0.1:0".parse().unwrap());
        super::catalog_database(&config.catalog)
    };
    let sql = |url: &str| CatalogStoreBackend::Sql {
        url: url.parse().expect("catalog url"),
    };

    assert_eq!(name(CatalogStoreBackend::Mem), None);
    assert_eq!(name(sql("sqlite:///tmp/stair.db")), None);
    assert_eq!(
        name(sql("postgres://u@h:5432/stair_catalog")).as_deref(),
        Some("stair_catalog")
    );
}

fn timed<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(Duration::from_secs(5));
    request
}

/// A timed request stamped as the Table API, as `OrgIdentity` stamps it on the wire.
fn from_table_api<T>(body: T) -> Request<T> {
    let mut request = timed(body);
    request
        .extensions_mut()
        .insert(crate::credentials::CallerKind::TableApi);
    request
}

impl Fixture {
    async fn stored_document(&self) -> String {
        self.service
            .get_org_document(Request::new(GetOrgDocumentRequest {
                org_id: ORG.to_owned(),
            }))
            .await
            .expect("stored document")
            .into_inner()
            .document
    }

    async fn retire_one(&self, label: &str, id: TableId) -> Result<(), Status> {
        self.service
            .retire_table(timed(RetireTableRequest {
                org_id: ORG.to_owned(),
                label: label.to_owned(),
                table_id: id.0.to_string(),
                by: BY.to_owned(),
            }))
            .await
            .map(|_| ())
    }

    async fn purge_one(&self, label: &str, id: TableId) -> Result<(), Status> {
        self.service
            .purge_table(timed(PurgeTableRequest {
                org_id: ORG.to_owned(),
                label: label.to_owned(),
                table_id: id.0.to_string(),
                by: BY.to_owned(),
            }))
            .await
            .map(|_| ())
    }

    async fn destroy(&self) -> Result<(), Status> {
        self.service
            .destroy_org(timed(DestroyOrgRequest {
                org_id: ORG.to_owned(),
                by: BY.to_owned(),
            }))
            .await
            .map(|_| ())
    }
}

#[tokio::test]
async fn retire_then_purge_keeps_the_stored_document_and_a_second_purge_writes_nothing() {
    let fx = Fixture::new().await;
    let document = doc(&["orders"], &[]);
    let applied = fx.apply(&document).await.expect("declares");
    let orders = table_id_of(&applied, "orders");
    let stored = fx.stored_document().await;
    assert_eq!(running_tables(&fx.doc().await), 1);

    fx.retire_one("orders", orders).await.expect("retires");
    assert!(matches!(fx.lookup(orders).await, TableLookup::Retired(_)));
    assert_eq!(running_tables(&fx.doc().await), 0);
    assert_eq!(fx.stored_document().await, stored);
    assert_eq!(fx.seam.binding_drops.load(Ordering::SeqCst), 0);

    fx.purge_one("orders", orders).await.expect("purges");
    let TableLookup::Retired(retired) = fx.lookup(orders).await else {
        panic!("stays retired");
    };
    assert!(retired.identity.label.is_none());
    assert!(!fx.labels().await.iter().any(|(label, _)| label == "orders"));
    assert_eq!(fx.seam.binding_drops.load(Ordering::SeqCst), 1);
    assert_eq!(fx.stored_document().await, stored);
    let version = retired.version;

    fx.purge_one("orders", orders).await.expect("second purge");
    let TableLookup::Retired(again) = fx.lookup(orders).await else {
        panic!("stays retired");
    };
    assert_eq!(again.version, version);
    assert_eq!(fx.seam.binding_drops.load(Ordering::SeqCst), 1);
    assert_eq!(fx.stored_document().await, stored);

    let minted = table_id_of(
        &fx.apply(&document).await.expect("declares again"),
        "orders",
    );
    assert_ne!(minted, orders);
    assert!(matches!(fx.lookup(orders).await, TableLookup::Retired(_)));
}

#[tokio::test]
async fn purge_of_a_live_table_is_refused() {
    let fx = Fixture::new().await;
    let document = doc(&["orders"], &[]);
    let orders = table_id_of(&fx.apply(&document).await.expect("declares"), "orders");
    let stored = fx.stored_document().await;

    let err = fx.purge_one("orders", orders).await.expect_err("live");
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("purge does not retire"));
    assert!(matches!(fx.lookup(orders).await, TableLookup::Published(_)));
    assert!(
        fx.labels()
            .await
            .iter()
            .any(|(label, id)| label == "orders" && *id == orders)
    );
    assert_eq!(fx.seam.binding_drops.load(Ordering::SeqCst), 0);
    assert_eq!(fx.stored_document().await, stored);
}

#[tokio::test]
async fn destroy_removes_the_table_the_pipelines_and_the_document() {
    let fx = Fixture::new().await;
    let document = doc(&["orders"], &[]);
    let orders = table_id_of(&fx.apply(&document).await.expect("declares"), "orders");

    fx.destroy().await.expect("destroys");
    assert!(fx.labels().await.is_empty());
    assert!(matches!(fx.lookup(orders).await, TableLookup::Retired(_)));
    assert_eq!(running_tables(&fx.doc().await), 0);
    assert_eq!(fx.seam.binding_drops.load(Ordering::SeqCst), 1);
    assert_eq!(fx.seam.database_drops.load(Ordering::SeqCst), 1);
    let missing = fx
        .service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .expect_err("document gone");
    assert_eq!(missing.code(), Code::NotFound);
    let burned = fx.apply(&document).await.expect_err("org id stays burned");
    assert_eq!(burned.code(), Code::FailedPrecondition);
    assert!(burned.message().contains("was dropped"));

    fx.destroy().await.expect("second destroy");
    assert_eq!(fx.seam.binding_drops.load(Ordering::SeqCst), 1);
}

// --- plan, state and list (P12.34 pass 2) -----------------------------------

async fn plan_doc(
    service: &StairOrgService,
    document: &str,
    base_revision: Option<String>,
) -> Result<PlanOrgDocumentResponse, Status> {
    let mut request = Request::new(PlanOrgDocumentRequest {
        org_id: ORG.to_owned(),
        document: document.to_owned(),
        base_revision,
        deploy: false,
        source_destination: false,
    });
    request.set_timeout(Duration::from_secs(5));
    service
        .plan_org_document(request)
        .await
        .map(Response::into_inner)
}

async fn state_of(fx: &Fixture) -> Result<GetOrgStateResponse, Status> {
    fx.service
        .get_org_state(Request::new(GetOrgStateRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .map(Response::into_inner)
}

fn changes_of(reply: &PlanOrgDocumentResponse) -> Vec<(&str, &str, &str, &str)> {
    reply
        .changes
        .iter()
        .map(|c| {
            (
                c.kind.as_str(),
                c.name.as_str(),
                c.action.as_str(),
                c.detail.as_str(),
            )
        })
        .collect()
}

fn row_of<'a>(reply: &'a GetOrgStateResponse, kind: &str, name: &str) -> &'a StateRow {
    reply
        .rows
        .iter()
        .find(|r| r.kind == kind && r.name == name)
        .unwrap_or_else(|| panic!("no {kind} row named {name}"))
}

#[tokio::test]
async fn a_plan_names_each_change_and_writes_nothing() {
    let fx = Fixture::new().await;
    let applied = fx.apply(&doc(&["orders"], &[])).await.expect("applies");
    let snapshot = (*fx.store.snapshot().await).clone();
    let labels = fx.labels().await;
    let calls = *fx.seam.calls.lock().unwrap();

    let plan = plan_doc(
        &fx.service,
        &doc(&["orders", "items"], &[]),
        Some(applied.revision.clone()),
    )
    .await
    .expect("plans");

    assert_eq!(plan.revision, applied.revision);
    assert_eq!(
        changes_of(&plan),
        [
            ("table", "items", "create", ""),
            ("table", "orders", "unchanged", "")
        ]
    );
    assert_nothing_written(&fx, &snapshot, &labels).await;
    assert_eq!(
        *fx.seam.calls.lock().unwrap(),
        calls,
        "no provisioner step ran"
    );
}

#[tokio::test]
async fn a_plan_of_a_refused_document_is_a_refused_row_the_same_as_apply() {
    let fx = Fixture::new().await;
    let bad = doc_with(
        &["items"],
        &[],
        r#""retire":[{"label":"orders","table_id":"nope"}]"#,
    );

    let plan = plan_doc(&fx.service, &bad, None)
        .await
        .expect("a refusal is a reply");

    let [refused] = plan.changes.as_slice() else {
        panic!("one refused row, got {:?}", changes_of(&plan));
    };
    assert_eq!(
        (refused.kind.as_str(), refused.action.as_str()),
        ("document", "refused")
    );
    let apply = fx.apply(&bad).await.expect_err("apply refuses too");
    assert_eq!(refused.detail, apply.message());
    assert!(fx.labels().await.is_empty(), "nothing written");
}

#[tokio::test]
async fn a_plan_against_a_stale_revision_is_aborted_not_a_reply() {
    let fx = Fixture::new().await;
    fx.apply(&doc(&["orders"], &[])).await.expect("applies");

    let status = plan_doc(
        &fx.service,
        &doc(&["orders"], &[]),
        Some("sha256:old".to_owned()),
    )
    .await
    .expect_err("stale");

    assert_eq!(status.code(), Code::Aborted);
    assert!(
        status
            .message()
            .starts_with("base_revision is stale; current=")
    );
}

#[tokio::test]
async fn a_plan_waits_behind_the_org_lock() {
    let fx = Fixture::new().await;
    let applied = fx.apply(&doc(&["orders"], &[])).await.expect("applies");
    let held = fx.gate.org_locks().acquire(ORG).await;
    let same = doc(&["orders"], &[]);

    let waiting = plan_doc(&fx.service, &same, Some(applied.revision.clone()));
    let blocked = tokio::time::timeout(Duration::from_millis(200), waiting)
        .await
        .is_err();
    drop(held);

    assert!(blocked, "the plan ran while an apply held the org lock");
    let after = plan_doc(&fx.service, &doc(&["orders"], &[]), Some(applied.revision))
        .await
        .expect("plans once the lock is free");
    assert_eq!(changes_of(&after), [("table", "orders", "unchanged", "")]);
}

#[tokio::test]
async fn state_reports_the_live_table_and_its_pipelines() {
    let fx = Fixture::new().await;
    let applied = fx.apply(&doc(&["orders"], &[])).await.expect("applies");

    let state = state_of(&fx).await.expect("state");

    let table = row_of(&state, "table", "orders");
    assert_eq!(table.state, "live");
    assert_eq!(
        table.detail,
        format!("{} schema 1", table_id_of(&applied, "orders").0)
    );
    assert!(
        state
            .rows
            .iter()
            .any(|r| r.kind == "pipeline" && r.detail == "provision"),
        "a provision pipeline row"
    );
    assert!(state.rows.iter().all(|r| r.kind != "function"));
}

/// V6: `table_id` is the canonical UUID on published, retired and unpublished table rows,
/// empty on every other row, and `detail` keeps its text.
#[tokio::test]
async fn state_rows_carry_table_id_on_published_retired_and_unpublished_tables() {
    let fx = Fixture::new().await;
    let applied = fx
        .apply(&doc(&["orders", "items"], &[]))
        .await
        .expect("applies");
    let (orders, items) = (
        table_id_of(&applied, "orders"),
        table_id_of(&applied, "items"),
    );
    let pending = fx.reserve_pending("lots").await;
    fx.service
        .retire_table(timed(RetireTableRequest {
            org_id: ORG.to_owned(),
            label: "items".to_owned(),
            table_id: items.0.to_string(),
            by: BY.to_owned(),
        }))
        .await
        .expect("retires");

    let state = state_of(&fx).await.expect("state");

    let published = row_of(&state, "table", "orders");
    assert_eq!(published.table_id, orders.0.to_string());
    assert_eq!(published.detail, format!("{} schema 1", orders.0));
    let retired = row_of(&state, "table", "items");
    assert_eq!(retired.table_id, items.0.to_string());
    assert_eq!(retired.detail, items.0.to_string());
    let unpublished = row_of(&state, "table", "lots");
    assert_eq!(unpublished.table_id, pending.0.to_string());
    assert_eq!(unpublished.detail, pending.0.to_string());
    assert!(
        state
            .rows
            .iter()
            .filter(|r| r.kind != "table")
            .all(|r| r.table_id.is_empty()),
        "only table rows carry a table_id"
    );
}

#[tokio::test]
async fn a_source_is_live_only_when_its_parse_pipeline_is_ready() {
    let fx = Fixture::new().await;
    let stream = r#""sources":{"cnc":{"type":"kafka","streams":[{"name":"state"}]}},
        "stream":{"workflows":[{"name":"w","tables":[
          {"name":"parsed","operation":"parse","from":"cnc_state",
           "parse_model":{"fields":[{"name":"x","path":"x","ty":"Str"}]}}]}]}"#;
    fx.apply(&doc_with(&["orders"], &[], stream))
        .await
        .expect("applies");
    let parse = PipelineId::new(
        resolve(ORG, &*fx.store.snapshot().await)
            .expect("ids")
            .expect("a run")
            .parse,
    );
    assert_eq!(
        row_of(&state_of(&fx).await.expect("state"), "source", "cnc").state,
        "live"
    );

    for (phase, state) in [
        (ProvisionPhase::Provisioning, "provisioning"),
        (ProvisionPhase::Ready, "live"),
    ] {
        let revision = fx
            .store
            .namespace(Namespace::Org(OrgId::new(ORG)))
            .await
            .expect("org")
            .revision;
        fx.store
            .apply(
                Namespace::Org(OrgId::new(ORG)),
                Some(revision),
                JobSpecMutation::SetProvisionPhase {
                    pipeline_id: parse,
                    phase,
                },
            )
            .await
            .expect("phase");
        let reply = state_of(&fx).await.expect("state");
        assert_eq!(row_of(&reply, "source", "cnc").state, state);
    }
}

#[tokio::test]
async fn state_reads_a_retired_table_whose_label_is_still_held() {
    let fx = Fixture::new().await;
    let applied = fx.apply(&doc(&["orders"], &[])).await.expect("applies");
    let id = table_id_of(&applied, "orders");
    let retire = RetireTableRequest {
        org_id: ORG.to_owned(),
        label: "orders".to_owned(),
        table_id: id.0.to_string(),
        by: BY.to_owned(),
    };
    fx.service
        .retire_table(timed(retire))
        .await
        .expect("retires");

    let state = state_of(&fx).await.expect("state");

    let table = row_of(&state, "table", "orders");
    assert_eq!(table.state, "retired");
    assert_eq!(table.detail, id.0.to_string());
}

#[tokio::test]
async fn state_of_an_org_with_nothing_is_not_found() {
    let fx = Fixture::new().await;

    let status = state_of(&fx).await.expect_err("no org");

    assert_eq!(status.code(), Code::NotFound);
}

#[tokio::test]
async fn list_orgs_names_each_stored_document_with_its_revision() {
    let fx = Fixture::new().await;
    let applied = fx.apply(&doc(&["orders"], &[])).await.expect("applies");

    let listed = fx
        .service
        .list_orgs(Request::new(ListOrgsRequest::default()))
        .await
        .expect("lists")
        .into_inner();

    let [org] = listed.orgs.as_slice() else {
        panic!("one stored org, got {}", listed.orgs.len());
    };
    assert_eq!(
        (org.org_id.as_str(), org.revision.as_str()),
        (ORG, applied.revision.as_str())
    );
}

#[test]
fn an_inventory_signature_names_its_function_without_quotes() {
    assert_eq!(
        function_name("stair_fn.total(integer, text)").as_deref(),
        Some("total")
    );
    assert_eq!(
        function_name("stair_fn.\"Total\"()").as_deref(),
        Some("Total")
    );
    assert_eq!(function_name("no_dot_here()"), None);
}

const LEDGER_CDC: &str = r#"{"settings":{"cdc":true},"tables":{"ledger":{"kind":"operational","key":["id"],
    "columns":[{"name":"id","type":"bigint","nullable":false},{"name":"note","type":"varchar"}]}}}"#;

const LEDGER_PLUS_COLUMN_CDC: &str = r#"{"settings":{"cdc":true},"tables":{"ledger":{"kind":"operational","key":["id"],
    "columns":[{"name":"id","type":"bigint","nullable":false},{"name":"note","type":"varchar"},
    {"name":"extra","type":"varchar"}]}}}"#;

/// The served columns, barrier flag and listed revision of `ledger`, asked with `known`.
async fn served_ledger(
    fx: &Fixture,
    known: Option<stair_control::pb::control::StairTableStamp>,
) -> (stair_control::pb::control::StairTable, u64) {
    let jobs = Arc::clone(&fx.store);
    let serving = Arc::new(crate::table::PlanServing::new(jobs, None));
    let reads = crate::table::TableReads::new(
        Arc::clone(&fx.sql) as Arc<dyn TableCatalog>,
        Some(serving),
        Deployment::Cloud,
    );
    let got = reads
        .get(stair_control::pb::control::GetStairTableRequest {
            org_id: ORG.to_owned(),
            table: "ledger".to_owned(),
            known,
        })
        .await
        .expect("serves");
    let Some(stair_control::pb::control::get_stair_table_response::Answer::Table(table)) =
        got.answer
    else {
        panic!("a full table: {:?}", got.answer);
    };
    let listed = reads
        .list(stair_control::pb::control::ListStairTablesRequest {
            org_id: ORG.to_owned(),
            offset: 0,
            limit: 100,
        })
        .await
        .expect("lists");
    (table, listed.tables[0].schema_revision)
}

/// D-RW28 rule 5: between the catalog's `Alter` and the serving spec, here left open by a
/// failed provision, reads get the previous revision; the next apply closes the barrier.
#[tokio::test]
async fn an_open_barrier_serves_the_previous_revision_until_a_reapply() {
    let columns = |table: &stair_control::pb::control::StairTable| {
        table
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>()
    };
    let fx = Fixture::with_cdc().await;
    fx.apply(LEDGER_CDC).await.expect("first apply");
    let (before, _) = served_ledger(&fx, None).await;
    assert_eq!((columns(&before).len(), before.barrier_open), (2, false));
    let known = stair_control::pb::control::StairTableStamp {
        table_id: before.table_id.clone(),
        definition_version: before.definition_version,
        catalog_revision: before.catalog_revision,
        synced: false,
        mirrored: false,
    };

    // A refusal that leaves the serving specs as they are; a permanent one removes them.
    fx.seam.set(Script::Refused);
    fx.apply(LEDGER_PLUS_COLUMN_CDC)
        .await
        .expect_err("the provision step fails");
    // The caller's copy has the same stamp, and still learns of the barrier.
    let (behind, listed) = served_ledger(&fx, Some(known)).await;
    assert_eq!(columns(&behind), ["id", "note"]);
    assert!(behind.barrier_open);
    assert_eq!(
        (behind.schema_revision, behind.catalog_revision, listed),
        (1, before.catalog_revision, 1)
    );

    fx.seam.set(Script::Ready);
    fx.apply(LEDGER_PLUS_COLUMN_CDC).await.expect("re-apply");
    let (after, listed) = served_ledger(&fx, None).await;
    assert_eq!(columns(&after), ["id", "note", "extra"]);
    assert!(!after.barrier_open);
    assert_eq!((after.schema_revision, listed), (2, 2));
}

/// The newest layout revision the `Cdc` spec holds for its first table, and the revisions it keeps.
fn cdc_revisions(doc: &stair_catalog::NamespaceDoc) -> Vec<u32> {
    let (_, config) = crate::cdc::cdc_of(doc).expect("a Cdc spec");
    config.tables[0]
        .layouts
        .iter()
        .map(|layout| layout.revision().get())
        .collect()
}

#[tokio::test]
async fn cdc_a_column_add_reaches_the_cdc_spec_before_the_ddl_step_runs() {
    let fx = Fixture::with_cdc().await;

    fx.apply(LEDGER_CDC).await.expect("first apply");
    let first = fx.seam.at_ddl.lock().unwrap().clone();
    assert_eq!(first.len(), 2, "the probe, then the full run");
    assert_eq!(first[1].0, Some(1), "the Cdc spec exists before step 5");
    let plan = first[1].1.as_ref().expect("the plan carries the relay");
    assert_eq!(plan.streams.len(), 1);

    fx.apply(LEDGER_PLUS_COLUMN_CDC).await.expect("column add");

    let seen = fx.seam.at_ddl.lock().unwrap().clone();
    assert_eq!(
        seen.last().expect("a run").0,
        Some(2),
        "the new revision was in the Cdc spec when the DDL step ran"
    );
    assert_eq!(cdc_revisions(&fx.doc().await), [1, 2]);
}

#[tokio::test]
async fn cdc_a_new_operational_table_gets_its_mirror_spec_and_a_reapply_keeps_the_read_generation()
{
    let fx = Fixture::with_cdc().await;
    fx.apply(LEDGER_CDC).await.expect("first apply");
    let after = fx.doc().await;
    let [operational] = operational_specs(&after)[..] else {
        panic!("one Operational spec");
    };
    let in_pipeline: Vec<&TaskSpecRecord> = after
        .specs
        .values()
        .filter(|spec| spec.pipeline_id == operational.pipeline_id)
        .collect();
    let keys: Vec<&str> = in_pipeline
        .iter()
        .map(|spec| spec.spec_key.as_str())
        .collect();
    assert_eq!(keys, ["operational", "mirror-g0"]);
    let TaskSpec::Operational { mirror, .. } = &operational.body else {
        unreachable!();
    };
    assert_eq!(*mirror, None, "the reconciler chooses the read generation");

    let mirror_input = |doc: &stair_catalog::NamespaceDoc| {
        doc.specs
            .values()
            .find(|spec| spec.spec_key == "mirror-g0")
            .and_then(|spec| spec.input.clone())
            .expect("a mirror-g0 spec")
    };
    let before = mirror_input(&after);

    // The reconciler's swap, then an apply that adds a column.
    let mut swapped = operational.clone();
    if let TaskSpec::Operational { mirror, .. } = &mut swapped.body {
        *mirror = Some(0);
    }
    let mut specs: Vec<TaskSpecRecord> = in_pipeline.into_iter().cloned().collect();
    specs[0] = swapped;
    fx.store
        .apply(
            Namespace::Org(OrgId::new(ORG)),
            None,
            JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id: operational.pipeline_id,
                specs,
            },
        )
        .await
        .expect("swap");
    fx.apply(LEDGER_PLUS_COLUMN_CDC).await.expect("column add");

    let after = fx.doc().await;
    let [operational] = operational_specs(&after)[..] else {
        panic!("one Operational spec");
    };
    let TaskSpec::Operational { mirror, .. } = &operational.body else {
        unreachable!();
    };
    assert_eq!(*mirror, Some(0), "an apply keeps the read generation");
    assert_ne!(
        mirror_input(&after),
        before,
        "the kept mirror spec follows the newest layout"
    );
}

/// P14.5 D-OW4, V11: an apply that declares a new Operational table and its export starts the
/// egress on the table's newest generation, before the reconciler picks a read generation. The
/// swap to that generation leaves the egress spec as it is.
#[tokio::test]
async fn cdc_a_new_operational_table_and_its_export_get_an_egress_in_one_apply() {
    let fx = Fixture::with_cdc().await;
    let root = LEDGER_CDC.strip_suffix('}').expect("a JSON object");
    let document = format!("{root},{}}}", warehouse(&["ledger"]));
    fx.apply(&document).await.expect("first apply");
    let doc = fx.doc().await;
    let [egress] = egress_pipelines(&doc)[..] else {
        panic!("one egress pipeline before the first read generation");
    };
    let spec = spec_of(&doc, egress).expect("an egress spec").clone();
    let input: Value = serde_json::from_str(spec.input.as_deref().expect("input")).expect("json");
    let mirror_stream = doc
        .specs
        .values()
        .find(|s| s.spec_key == "mirror-g0")
        .and_then(|s| match &s.body {
            TaskSpec::Materialize { stream, .. } => Some(stream.as_str().to_owned()),
            _ => None,
        })
        .expect("a mirror-g0 stream");
    assert_eq!(
        input["stream"], mirror_stream,
        "bound to the newest generation"
    );

    // The reconciler's swap to generation 0, then a re-apply: the egress spec is unchanged.
    let [operational] = operational_specs(&doc)[..] else {
        panic!("one Operational spec");
    };
    let mut swapped = operational.clone();
    if let TaskSpec::Operational { mirror, .. } = &mut swapped.body {
        *mirror = Some(0);
    }
    let specs: Vec<TaskSpecRecord> = doc
        .specs
        .values()
        .filter(|s| s.pipeline_id == operational.pipeline_id)
        .map(|s| {
            if s.spec_key == "operational" {
                swapped.clone()
            } else {
                s.clone()
            }
        })
        .collect();
    fx.store
        .apply(
            Namespace::Org(OrgId::new(ORG)),
            None,
            JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id: operational.pipeline_id,
                specs,
            },
        )
        .await
        .expect("swap");
    fx.apply(&document).await.expect("re-apply");
    let doc = fx.doc().await;
    let [again] = egress_pipelines(&doc)[..] else {
        panic!("still one egress pipeline");
    };
    assert_eq!(again.pipeline_id, egress.pipeline_id);
    assert_eq!(
        spec_of(&doc, again).expect("spec"),
        &spec,
        "the swap changes nothing"
    );
}

#[tokio::test]
async fn cdc_a_column_add_restarts_the_table_pipeline_and_an_unchanged_apply_does_not() {
    let fx = Fixture::with_cdc().await;
    fx.apply(LEDGER_CDC).await.expect("first apply");
    let table_pipeline = {
        let doc = fx.doc().await;
        operational_specs(&doc)[0].pipeline_id
    };
    let restarts = || {
        fx.applied
            .lock()
            .unwrap()
            .iter()
            .filter(|id| **id == table_pipeline)
            .count()
    };
    assert_eq!(restarts(), 0, "a new table pipeline is not restarted");

    fx.apply(LEDGER_CDC).await.expect("same document");
    assert_eq!(restarts(), 0, "an unchanged apply leaves the tasks running");

    fx.apply(LEDGER_PLUS_COLUMN_CDC).await.expect("column add");
    assert_eq!(restarts(), 1, "the mirror restarts on the new layout");
}

#[tokio::test]
async fn cdc_a_failed_first_apply_leaves_no_cdc_spec_but_a_failed_later_apply_keeps_it() {
    let fx = Fixture::with_cdc().await;
    fx.seam.set(Script::Permanent);

    fx.apply(LEDGER_CDC)
        .await
        .expect_err("the org database refuses");
    let held = fx.store.namespace(Namespace::Org(OrgId::new(ORG))).await;
    assert!(
        held.as_deref().and_then(crate::cdc::cdc_of).is_none(),
        "no relay role was made, so no relay config stays"
    );

    fx.seam.set(Script::Ready);
    fx.apply(LEDGER_CDC).await.expect("apply");
    fx.seam.set(Script::Permanent);
    fx.apply(LEDGER_PLUS_COLUMN_CDC)
        .await
        .expect_err("the org database refuses");
    let held = fx.store.namespace(Namespace::Org(OrgId::new(ORG))).await;
    assert!(
        held.as_deref().and_then(crate::cdc::cdc_of).is_some(),
        "the relay role of the earlier apply still exists"
    );
}

#[tokio::test]
async fn cdc_setting_the_document_decides_whether_an_apply_writes_a_relay() {
    let on = Fixture::with_cdc().await;
    on.apply(LEDGER_CDC).await.expect("apply");
    assert!(crate::cdc::cdc_of(&on.doc().await).is_some());

    let absent = Fixture::with_cdc().await;
    absent.apply(LEDGER).await.expect("apply");
    assert!(crate::cdc::cdc_of(&absent.doc().await).is_none());
}

#[tokio::test]
async fn cdc_setting_plan_refuses_the_setting_without_the_pg_log() {
    let fx = Fixture::new().await;

    let reply = plan_doc(&fx.service, LEDGER_CDC, None).await.expect("plan");
    let [change] = &reply.changes[..] else {
        panic!("one row: {:?}", reply.changes);
    };
    assert_eq!(
        (change.kind.as_str(), change.action.as_str()),
        ("document", "refused")
    );
    assert!(change.detail.contains("settings.cdc"), "{}", change.detail);

    let reply = plan_doc(&fx.service, LEDGER, None).await.expect("plan");
    assert!(reply.changes.iter().all(|c| c.action != "refused"));
}

#[tokio::test]
async fn cdc_off_writes_no_cdc_spec_and_asks_the_provisioner_for_no_relay() {
    let fx = Fixture::new().await;

    fx.apply(LEDGER).await.expect("apply");

    assert!(crate::cdc::cdc_of(&fx.doc().await).is_none());
    let seen = fx.seam.at_ddl.lock().unwrap().clone();
    assert!(
        seen.iter()
            .all(|(newest, plan)| newest.is_none() && plan.is_none())
    );
    let doc = fx.doc().await;
    assert!(
        doc.specs
            .values()
            .all(|spec| !spec.spec_key.starts_with("mirror-")),
        "no mirror spec without CDC"
    );
}

// --- P12.36 egress ----------------------------------------------------------

fn warehouse(exports: &[&str]) -> String {
    let exports: Vec<String> = exports.iter().map(|name| format!(r#""{name}""#)).collect();
    format!(
        r#""sinks":{{"warehouse":{{"type":"postgresql","exports":[{}],"host":"db.example",
        "port":5432,"user":"u","password":"acme.pw","database":"wh","schema":"public"}}}}"#,
        exports.join(",")
    )
}

fn egress_pipelines(doc: &stair_catalog::NamespaceDoc) -> Vec<&Pipeline> {
    doc.pipelines
        .values()
        .filter(|p| p.kind == PipelineKind::Egress)
        .collect()
}

/// V12: one pipeline per export, on the id its reservation keeps.
#[tokio::test]
async fn an_export_gets_one_egress_pipeline_that_a_removed_export_deletes_and_a_re_added_one_regains()
 {
    let fx = Fixture::new().await;
    let reply = fx
        .apply(&doc_with(&["orders"], &[], &warehouse(&["orders"])))
        .await
        .expect("applies");
    let orders = table_id_of(&reply, "orders");
    let doc = fx.doc().await;
    let first = egress_pipelines(&doc);
    assert_eq!(first.len(), 1);
    let id = first[0].pipeline_id;
    assert_eq!(first[0].parallelism, Parallelism::Singleton);
    let spec = spec_of(&doc, first[0]).expect("an egress spec");
    assert_eq!(
        spec.body,
        TaskSpec::Egress {
            table_id: orders,
            sink: "warehouse".to_owned()
        }
    );
    let input: Value = serde_json::from_str(spec.input.as_deref().expect("input")).expect("json");
    assert!(input["stream"].as_str().is_some_and(|s| !s.is_empty()));
    assert!(input["layout"].is_object());
    assert!(input["source"]["table"].is_string());

    fx.apply(&doc_with(&["orders"], &[], &warehouse(&[])))
        .await
        .expect("a paused entry applies");
    let doc = fx.doc().await;
    assert!(
        egress_pipelines(&doc).is_empty(),
        "the paused export holds no pipeline"
    );
    assert!(
        fx.store
            .snapshot()
            .await
            .reservations()
            .any(|row| row.sink.as_deref() == Some("warehouse")),
        "the reservation outlives the pipeline"
    );

    fx.apply(&doc_with(&["orders"], &[], &warehouse(&["orders"])))
        .await
        .expect("a re-added export applies");
    let doc = fx.doc().await;
    let again = egress_pipelines(&doc);
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].pipeline_id, id, "the same id as the first time");
}

/// V12: a retired table takes its egress with it.
#[tokio::test]
async fn a_table_that_leaves_the_document_takes_its_egress_pipeline() {
    let fx = Fixture::new().await;
    let reply = fx
        .apply(&doc_with(
            &["orders", "other"],
            &[],
            &warehouse(&["orders"]),
        ))
        .await
        .expect("applies");
    let orders = table_id_of(&reply, "orders");
    assert_eq!(egress_pipelines(&fx.doc().await).len(), 1);

    fx.apply(&doc_with(
        &["other"],
        &[("orders", orders)],
        &warehouse(&[]),
    ))
    .await
    .expect("retires");
    assert!(egress_pipelines(&fx.doc().await).is_empty());
}

/// V13: `DropOrg` deletes the egress pipelines it finds.
#[tokio::test]
async fn drop_org_deletes_the_egress_pipelines() {
    let fx = Fixture::new().await;
    fx.apply(&doc_with(&["orders"], &[], &warehouse(&["orders"])))
        .await
        .expect("applies");
    assert_eq!(egress_pipelines(&fx.doc().await).len(), 1);

    fx.drop_org().await.expect("drops");

    assert!(egress_pipelines(&fx.doc().await).is_empty());
}

/// V15: a Lake table in `exports` is an egress, not an org `Sink` table.
#[tokio::test]
async fn a_lake_export_reaches_egress_and_never_the_org_sink_tables() {
    let fx = Fixture::new().await;
    let tables = [readings(&[])];
    let json = doc_with(
        &["orders"],
        &[],
        &format!(
            r#""sources":{{"cnc":{{"type":"kafka","streams":[{{"name":"state"}}]}}}},
            "stream":{{"workflows":[{{"name":"w","tables":[{}]}}]}},
            "sinks":{{"warehouse":{{"type":"postgresql","exports":["Readings","orders"],
              "host":"db.example","port":5432,"user":"u","password":"acme.pw","database":"wh",
              "schema":"public"}}}}"#,
            tables.join(",")
        ),
    );

    fx.apply(&json).await.expect("applies");

    let doc = fx.doc().await;
    let sink = doc
        .specs
        .values()
        .find(|spec| matches!(spec.body, TaskSpec::Sink { .. }))
        .expect("the org sink spec");
    let wire: Value = serde_json::from_str(sink.input.as_deref().expect("input")).expect("json");
    assert_eq!(
        wire["serving"][0]["tables"],
        serde_json::json!(["Readings"])
    );
    assert_eq!(egress_pipelines(&doc).len(), 1, "orders has its egress");
}

fn indexed_ledger(indexes: &str) -> String {
    format!(
        r#"{{"tables":{{"ledger":{{"kind":"operational","key":["id"],
        "columns":[{{"name":"id","type":"bigint","nullable":false}},{{"name":"open","type":"boolean"}}],
        "indexes":{indexes}}}}}}}"#
    )
}

/// PD4: an Operational table with `indexes` applies and reaches provisioning once. An entry on an
/// undeclared column is refused before any write.
#[tokio::test]
async fn operational_indexes_apply_and_a_bad_entry_writes_nothing() {
    let fx = Fixture::new().await;
    let good = indexed_ledger(r#"[{"columns":["id"]},{"columns":["id"],"where":{"open":true}}]"#);

    let reply = fx.apply(&good).await.expect("applies");

    assert_eq!(reply.tables[0].state, "ready");
    assert_eq!(reply.declared_tables, ["ledger"]);

    let fx = Fixture::new().await;
    let bad = indexed_ledger(r#"[{"columns":["nope"]}]"#);

    let err = fx.apply(&bad).await.expect_err("undeclared index column");

    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    assert!(err.message().contains("ledger"), "{err}");
    let namespace = fx.store.namespace(Namespace::Org(OrgId::new(ORG))).await;
    assert!(namespace.is_none(), "a write happened");
    assert_eq!(*fx.seam.calls.lock().unwrap(), 0);
}

// P17.2 ticket 5: `CreateOrg`, the create limits, the start sweep, the record fields of `ListOrgs`.

const CREATOR: &str = "user:user_01ANA";

fn limits(per_creator: u32, ceiling: u32) -> stair_catalog::Limits {
    stair_catalog::Limits {
        per_creator: Some(per_creator),
        ceiling: Some(ceiling),
    }
}

async fn creating(per_creator: u32, ceiling: u32) -> Fixture {
    let mut fx = Fixture::new().await;
    let records = Arc::clone(&fx.sql) as Arc<dyn stair_catalog::OrgRecords>;
    fx.service = fx
        .service
        .clone()
        .with_records(records)
        .with_tenancy(Tenancy::MultiOrg(limits(per_creator, ceiling)), None);
    fx
}

async fn create_as(
    service: &StairOrgService,
    creator: &str,
    superadmin: bool,
    organization: &str,
) -> Result<CreateOrgResponse, Status> {
    let request = CreateOrgRequest {
        creator: creator.to_owned(),
        superadmin,
        name: "orders".to_owned(),
        organization: organization.to_owned(),
        by: BY.to_owned(),
        deploy_id: String::new(),
    };
    service
        .create_org(from_table_api(request))
        .await
        .map(Response::into_inner)
}

async fn create(fx: &Fixture) -> Result<CreateOrgResponse, Status> {
    create_as(&fx.service, CREATOR, false, "org_01ACME").await
}

#[test]
fn a_generated_org_id_is_twenty_letters_a_to_z() {
    let id = generate_org_id();

    assert_eq!(id.len(), 20);
    assert!(id.bytes().all(|b| b.is_ascii_lowercase()), "{id}");
}

#[tokio::test]
async fn create_records_the_creator_and_applies_the_empty_document_with_a_first_admin() {
    let fx = creating(2, 8).await;

    let created = create(&fx).await.expect("creates");

    assert_eq!(created.org_id.len(), 20);
    assert_eq!(created.name, "orders");
    let stored = fx
        .service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: created.org_id.clone(),
        }))
        .await
        .expect("stored")
        .into_inner();
    assert_eq!(stored.document, EMPTY_DOCUMENT);
    assert_eq!(
        fx.seam
            .first_admins
            .lock()
            .unwrap()
            .last()
            .cloned()
            .flatten(),
        Some(CREATOR.to_owned())
    );
}

#[tokio::test]
async fn a_service_creator_that_is_a_superadmin_gets_no_first_admin() {
    let fx = creating(2, 8).await;

    create_as(&fx.service, "service:sync", true, "")
        .await
        .expect("creates");

    assert!(
        fx.seam
            .first_admins
            .lock()
            .unwrap()
            .iter()
            .all(Option::is_none)
    );
}

#[tokio::test]
async fn create_refuses_a_bad_creator_name_or_organization_with_no_record() {
    let fx = creating(2, 8).await;
    let service = &fx.service;

    let service_creator = create_as(service, "service:sync", false, "").await;
    let no_prefix = create_as(service, "ana", false, "").await;
    let odd_id = create_as(service, "user:a b", false, "").await;
    let odd_organization = create_as(service, CREATOR, false, "caf\u{e9}").await;
    let mut request = CreateOrgRequest {
        creator: CREATOR.to_owned(),
        name: "x\ny".to_owned(),
        by: BY.to_owned(),
        ..CreateOrgRequest::default()
    };
    let control_name = service.create_org(from_table_api(request.clone())).await;
    request.name = String::new();
    let empty_name = service.create_org(from_table_api(request)).await;

    for refused in [service_creator, no_prefix, odd_id, odd_organization] {
        assert_eq!(refused.expect_err("refused").code(), Code::InvalidArgument);
    }
    for refused in [control_name, empty_name] {
        assert_eq!(refused.expect_err("refused").code(), Code::InvalidArgument);
    }
    assert!(fx.sql.all().await.expect("records").is_empty());
}

#[tokio::test]
async fn create_without_records_is_a_failed_precondition() {
    let fx = Fixture::new().await;

    let status = create(&fx).await.expect_err("no records");

    assert_eq!(status.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn a_create_past_the_per_creator_cap_is_refused_and_a_superadmin_is_exempt() {
    let fx = creating(2, 8).await;
    create(&fx).await.expect("first");
    create(&fx).await.expect("second");

    let third = create(&fx).await.expect_err("past the cap");
    let other = create_as(&fx.service, "user:user_01BOB", false, "").await;
    let exempt = create_as(&fx.service, CREATOR, true, "").await;

    assert_eq!(third.code(), Code::ResourceExhausted);
    assert_eq!(third.message(), "org cap");
    other.expect("another creator has its own cap");
    exempt.expect("a superadmin has no cap");
}

#[tokio::test]
async fn org_identity_create_honours_superadmin_only_from_the_table_api() {
    let fx = creating(1, 8).await;
    create(&fx).await.expect("first");
    let request = CreateOrgRequest {
        creator: CREATOR.to_owned(),
        superadmin: true,
        name: "orders".to_owned(),
        by: BY.to_owned(),
        ..CreateOrgRequest::default()
    };
    let mut from_worker = timed(request.clone());
    from_worker
        .extensions_mut()
        .insert(crate::credentials::CallerKind::Worker);

    let unstamped = fx.service.create_org(timed(request.clone())).await;
    let worker = fx.service.create_org(from_worker).await;
    let records_after_refusals = fx.sql.all().await.expect("records").len();
    let table_api = fx.service.create_org(from_table_api(request)).await;

    assert_eq!(
        unstamped.expect_err("no identity").code(),
        Code::Unauthenticated
    );
    assert_eq!(
        worker.expect_err("worker identity").code(),
        Code::PermissionDenied
    );
    assert_eq!(records_after_refusals, 1, "a refused create wrote a record");
    table_api.expect("the Table API superadmin is past the cap");
}

#[tokio::test]
async fn a_create_past_the_ceiling_is_refused_and_a_superadmin_is_exempt() {
    let fx = creating(8, 1).await;
    create(&fx).await.expect("first");

    let second = create_as(&fx.service, "user:user_01BOB", false, "")
        .await
        .expect_err("past the ceiling");
    let exempt = create_as(&fx.service, "user:user_01BOB", true, "").await;

    assert_eq!(second.code(), Code::ResourceExhausted);
    assert_eq!(second.message(), "org ceiling");
    exempt.expect("a superadmin has no ceiling");
}

#[tokio::test]
async fn a_failed_provision_marks_the_record_dropped_and_frees_the_cap() {
    let fx = creating(1, 8).await;
    fx.seam.set(Script::OrgDatabase);

    let failed = create(&fx).await.expect_err("provision refuses");

    assert_ne!(failed.code(), Code::ResourceExhausted);
    fx.seam.set(Script::Ready);
    create(&fx)
        .await
        .expect("the failed create no longer counts");
}

#[tokio::test]
async fn a_drop_and_a_destroy_free_the_cap() {
    let fx = creating(1, 8).await;
    let first = create(&fx).await.expect("first");
    assert_eq!(create(&fx).await.expect_err("full").message(), "org cap");

    fx.service
        .drop_org(Request::new(DropOrgRequest {
            org_id: first.org_id,
            by: BY.to_owned(),
        }))
        .await
        .expect("drops");
    let second = create(&fx).await.expect("a drop frees the cap");
    assert_eq!(
        create(&fx).await.expect_err("full again").message(),
        "org cap"
    );
    fx.service
        .destroy_org(timed(DestroyOrgRequest {
            org_id: second.org_id,
            by: BY.to_owned(),
        }))
        .await
        .expect("destroys");

    create(&fx).await.expect("a destroy frees the cap");
}

#[tokio::test]
async fn a_record_reserved_and_never_provisioned_is_swept_and_frees_the_cap() {
    let fx = creating(1, 8).await;
    let orphan = stair_catalog::OrgRecord {
        org: OrgId::new("orphan"),
        creator: CREATOR.to_owned(),
        name: "orders".to_owned(),
        organization: None,
        app: None,
    };
    let none = stair_catalog::Limits {
        per_creator: None,
        ceiling: None,
    };
    fx.sql
        .reserve(&orphan, &none, None)
        .await
        .expect("reserved");
    assert_eq!(create(&fx).await.expect_err("counts").message(), "org cap");

    let swept = fx.sql.sweep_unprovisioned().await.expect("sweeps");

    assert_eq!(swept, 1);
    create(&fx).await.expect("the swept record is free");
}

#[tokio::test]
async fn two_concurrent_creates_by_one_creator_never_pass_the_cap() {
    let fx = creating(1, 8).await;

    let calls = (0..4).map(|_| {
        let service = fx.service.clone();
        tokio::spawn(async move { create_as(&service, CREATOR, false, "").await })
    });
    let mut results = Vec::new();
    for call in calls {
        results.push(call.await.expect("joins"));
    }

    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert!(results.iter().flatten().count() == 1);
    for refused in results.iter().filter_map(|r| r.as_ref().err()) {
        assert_eq!(refused.message(), "org cap");
    }
}

#[tokio::test]
async fn list_with_an_organization_returns_its_live_records_and_the_full_total() {
    let fx = creating(8, 512).await;
    let none = stair_catalog::Limits {
        per_creator: None,
        ceiling: None,
    };
    for n in 0..=MAX_LISTED {
        let record = stair_catalog::OrgRecord {
            org: OrgId::new(format!("p{n:04}")),
            creator: CREATOR.to_owned(),
            name: format!("project {n}"),
            organization: Some("org_01ACME".to_owned()),
            app: None,
        };
        fx.sql
            .reserve(&record, &none, None)
            .await
            .expect("reserved");
    }
    let other = create_as(&fx.service, "user:user_01BOB", false, "org_01OTHER")
        .await
        .expect("other organization");

    let listed = fx
        .service
        .list_orgs(Request::new(ListOrgsRequest {
            organization: "org_01ACME".to_owned(),
            ..ListOrgsRequest::default()
        }))
        .await
        .expect("lists")
        .into_inner();

    assert_eq!(listed.orgs.len(), MAX_LISTED as usize);
    assert_eq!(listed.total, u64::from(MAX_LISTED) + 1);
    assert!(
        listed
            .orgs
            .iter()
            .all(|o| o.organization == "org_01ACME" && o.revision.is_empty())
    );
    assert!(listed.orgs.iter().all(|o| o.org_id != other.org_id));
    assert!(listed.orgs.windows(2).all(|w| w[0].org_id < w[1].org_id));
}

#[tokio::test]
async fn list_with_a_creator_returns_that_creators_live_records_and_no_revision() {
    let fx = creating(8, 512).await;
    let kept = create(&fx).await.expect("creates");
    let dropped = create(&fx).await.expect("creates");
    create_as(&fx.service, "user:user_01BOB", false, "")
        .await
        .expect("another creator");
    stair_catalog::OrgRecords::mark_dropped(fx.sql.as_ref(), &OrgId::new(&dropped.org_id))
        .await
        .expect("dropped");
    let list = |organization: &str| {
        Request::new(ListOrgsRequest {
            organization: organization.to_owned(),
            creator: CREATOR.to_owned(),
        })
    };

    let listed = fx
        .service
        .list_orgs(list(""))
        .await
        .expect("lists")
        .into_inner();

    let rows: Vec<_> = listed
        .orgs
        .iter()
        .map(|o| (o.org_id.as_str(), o.creator.as_str(), o.revision.as_str()))
        .collect();
    assert_eq!(rows, [(kept.org_id.as_str(), CREATOR, "")]);
    assert_eq!(listed.total, 1);
    let refused = fx.service.list_orgs(list("org_01ACME")).await;
    assert_eq!(refused.expect_err("both").code(), Code::InvalidArgument);
}

#[tokio::test]
async fn list_without_an_organization_fills_the_record_fields_when_a_record_exists() {
    let fx = creating(8, 512).await;
    let created = create(&fx).await.expect("creates");
    fx.apply(&doc(&["orders"], &[]))
        .await
        .expect("a plain apply has no record");

    let listed = fx
        .service
        .list_orgs(Request::new(ListOrgsRequest::default()))
        .await
        .expect("lists")
        .into_inner();

    let by_id = |id: &str| listed.orgs.iter().find(|o| o.org_id == id).expect("listed");
    let made = by_id(&created.org_id);
    assert_eq!(
        (
            made.creator.as_str(),
            made.name.as_str(),
            made.organization.as_str()
        ),
        (CREATOR, "orders", "org_01ACME")
    );
    assert!(!made.revision.is_empty());
    let plain = by_id(ORG);
    assert_eq!((plain.creator.as_str(), plain.name.as_str()), ("", ""));
}

fn set_app_request(org: &str, app: &str, production: bool, runtime: &str) -> SetOrgAppRequest {
    SetOrgAppRequest {
        org_id: org.to_owned(),
        app: app.to_owned(),
        production,
        runtime: runtime.to_owned(),
        by: BY.to_owned(),
        runtime_key_id: String::new(),
    }
}

#[tokio::test]
async fn org_app_set_stores_the_record_and_the_list_returns_it() {
    let fx = creating(8, 512).await;
    let created = create(&fx).await.expect("creates");
    let other = create(&fx).await.expect("creates");

    fx.service
        .set_org_app(Request::new(set_app_request(
            &created.org_id,
            "web",
            true,
            "service:web-runtime",
        )))
        .await
        .expect("set");

    let record = stair_catalog::OrgRecords::app(fx.sql.as_ref(), &OrgId::new(&created.org_id))
        .await
        .expect("read");
    assert_eq!(
        record,
        Some(stair_catalog::AppRecord {
            app: "web".to_owned(),
            production: true,
            runtime: Some(stair_catalog::RuntimeKey {
                principal: "service:web-runtime".to_owned(),
                key_id: None,
            }),
        })
    );
    let listed = fx
        .service
        .list_orgs(Request::new(ListOrgsRequest::default()))
        .await
        .expect("lists")
        .into_inner();
    let by_id = |id: &str| listed.orgs.iter().find(|o| o.org_id == id).expect("listed");
    let made = by_id(&created.org_id);
    assert_eq!((made.app.as_str(), made.production), ("web", true));
    let bare = by_id(&other.org_id);
    assert_eq!((bare.app.as_str(), bare.production), ("", false));

    let by_organization = fx
        .service
        .list_orgs(Request::new(ListOrgsRequest {
            organization: "org_01ACME".to_owned(),
            ..ListOrgsRequest::default()
        }))
        .await
        .expect("lists")
        .into_inner();
    let made = by_organization
        .orgs
        .iter()
        .find(|o| o.org_id == created.org_id)
        .expect("listed");
    assert_eq!((made.app.as_str(), made.production), ("web", true));
}

const KEY_ID: &str = "0b0f6c1e-2f4a-4c58-9d3e-5a1b2c3d4e5f";

fn set_runtime_key(org: &str, key_id: &str) -> SetOrgAppRequest {
    SetOrgAppRequest {
        runtime_key_id: key_id.to_owned(),
        ..set_app_request(org, "web", true, "service:web-runtime")
    }
}

#[tokio::test]
async fn runtime_key_set_app_stores_the_id_and_a_recreated_key_replaces_it() {
    let fx = creating(8, 512).await;
    let org = create(&fx).await.expect("creates").org_id;
    let recreated = "7d1a9c30-8b52-4f6e-a1d4-9e0c7b6a5f21";

    for id in [KEY_ID, recreated] {
        fx.service
            .set_org_app(Request::new(set_runtime_key(&org, id)))
            .await
            .expect("set");
        let app = stair_catalog::OrgRecords::app(fx.sql.as_ref(), &OrgId::new(&org))
            .await
            .expect("read")
            .expect("app");
        let stored = app.runtime.and_then(|key| key.key_id);
        assert_eq!(stored.map(|key| key.to_string()).as_deref(), Some(id));
    }

    let malformed = fx
        .service
        .set_org_app(Request::new(set_runtime_key(&org, "not-a-key-id")))
        .await
        .expect_err("malformed id");
    assert_eq!(malformed.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn org_app_an_empty_runtime_is_stored_as_none_and_production_false_stays_false() {
    let fx = creating(8, 512).await;
    let created = create(&fx).await.expect("creates");

    fx.service
        .set_org_app(Request::new(set_app_request(
            &created.org_id,
            "web",
            false,
            "",
        )))
        .await
        .expect("set");

    let record = stair_catalog::OrgRecords::app(fx.sql.as_ref(), &OrgId::new(&created.org_id))
        .await
        .expect("read");
    assert_eq!(
        record,
        Some(stair_catalog::AppRecord {
            app: "web".to_owned(),
            production: false,
            runtime: None,
        })
    );
}

#[tokio::test]
async fn org_app_refuses_an_empty_app_an_unknown_org_and_a_service_without_records() {
    let fx = creating(8, 512).await;
    let created = create(&fx).await.expect("creates");

    let empty = fx
        .service
        .set_org_app(Request::new(set_app_request(
            &created.org_id,
            "",
            false,
            "",
        )))
        .await
        .expect_err("empty app");
    assert_eq!(empty.code(), Code::InvalidArgument);
    let unknown = fx
        .service
        .set_org_app(Request::new(set_app_request("nosuchorg", "web", false, "")))
        .await
        .expect_err("unknown org");
    assert_eq!(unknown.code(), Code::NotFound);

    let plain = Fixture::new().await;
    plain.apply(&doc(&["orders"], &[])).await.expect("applies");
    let no_records = plain
        .service
        .set_org_app(Request::new(set_app_request(ORG, "web", false, "")))
        .await
        .expect_err("no records");
    assert_eq!(no_records.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn org_sessions_third_operation_waits_until_a_permit_frees() {
    let fx = Fixture::build(false).await;
    let first = fx.service.org_session_permit().await.expect("first");
    let second = fx.service.org_session_permit().await.expect("second");
    assert_eq!(fx.service.org_sessions.available_permits(), 0);

    let service = fx.service.clone();
    let third = tokio::spawn(async move {
        service
            .drop_org(Request::new(DropOrgRequest {
                org_id: ORG.to_owned(),
                by: BY.to_owned(),
            }))
            .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !third.is_finished(),
        "the third operation ran with no permit"
    );

    drop(first);
    let dropped = tokio::time::timeout(Duration::from_secs(5), third)
        .await
        .expect("the third proceeds once a permit frees")
        .expect("task")
        .expect("drop");
    assert!(dropped.into_inner().dropped_pipeline_ids.is_empty());
    drop(second);
}

#[tokio::test]
async fn org_sessions_a_failing_operation_releases_its_permit() {
    let fx = Fixture::build(false).await;
    let err = fx
        .service
        .retire_table(timed(RetireTableRequest {
            org_id: ORG.to_owned(),
            label: "orders".to_owned(),
            table_id: uuid::Uuid::from_u128(7).to_string(),
            by: BY.to_owned(),
        }))
        .await
        .expect_err("no org database");
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(
        fx.service.org_sessions.available_permits(),
        ORG_SESSION_PERMITS
    );
}

/// Applies `document` on top of the stored one, with the request's `deploy` flag set.
async fn apply_with_deploy(
    service: &StairOrgService,
    org: &str,
    document: &str,
    deploy: bool,
) -> Result<ApplyOrgDocumentResponse, Status> {
    let base = service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: org.to_owned(),
        }))
        .await
        .ok()
        .map(|reply| reply.into_inner().revision);
    let mut request = Request::new(ApplyOrgDocumentRequest {
        org_id: org.to_owned(),
        document: document.to_owned(),
        by: BY.to_owned(),
        base_revision: base,
        deploy,
        source_destination: false,
        deploy_id: String::new(),
    });
    request.set_timeout(Duration::from_secs(5));
    service
        .apply_org_document(request)
        .await
        .map(Response::into_inner)
}

/// Creates an org, sets its app fields when `app` is given, applies a document with the
/// `deploy` flag, and returns the output grant of that apply's provisioner call.
async fn output_grant_after(app: Option<(&str, &str)>, deploy: bool) -> Option<String> {
    let fx = creating(8, 512).await;
    let created = create(&fx).await.expect("creates");
    if let Some((app, runtime)) = app {
        fx.service
            .set_org_app(Request::new(set_app_request(
                &created.org_id,
                app,
                true,
                runtime,
            )))
            .await
            .expect("set");
    }

    apply_with_deploy(&fx.service, &created.org_id, EMPTY_DOCUMENT, deploy)
        .await
        .expect("applies");

    fx.seam
        .output_grants
        .lock()
        .unwrap()
        .last()
        .cloned()
        .expect("a provisioner call")
}

// V17
#[tokio::test]
async fn output_grant_an_admin_apply_on_an_app_org_grants_the_runtime() {
    let grant = output_grant_after(Some(("web", "service:web-runtime")), false).await;

    assert_eq!(grant.as_deref(), Some("service:web-runtime"));
}

// V17
#[tokio::test]
async fn output_grant_a_deploy_apply_grants_the_same_runtime() {
    let grant = output_grant_after(Some(("web", "service:web-runtime")), true).await;

    assert_eq!(grant.as_deref(), Some("service:web-runtime"));
}

// V17
#[tokio::test]
async fn output_grant_an_org_without_an_app_grants_none() {
    assert_eq!(output_grant_after(None, false).await, None);
    assert_eq!(output_grant_after(None, true).await, None);
}

// V17
#[tokio::test]
async fn output_grant_an_empty_runtime_grants_none() {
    assert_eq!(output_grant_after(Some(("web", "")), false).await, None);
    assert_eq!(output_grant_after(Some(("web", "")), true).await, None);
}

// --- deploy and output refusals, plan rows (P19.3 ticket 8) ------------------

/// `orders` in `dataset` (none: the default).
fn deploy_doc(dataset: Option<&str>) -> String {
    let dataset = dataset.map_or(String::new(), |d| format!(r#""dataset":"{d}","#));
    format!(
        r#"{{"tables":{{"orders":{{"kind":"lake","write":"append_only",{dataset}
        "columns":[{{"name":"order_id","type":"bigint","nullable":false}}]}}}}}}"#
    )
}

async fn stored_revision(fx: &Fixture) -> String {
    fx.service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .expect("stored")
        .into_inner()
        .revision
}

async fn plan_with_deploy(
    service: &StairOrgService,
    document: &str,
    base_revision: Option<String>,
    deploy: bool,
) -> Result<PlanOrgDocumentResponse, Status> {
    let mut request = Request::new(PlanOrgDocumentRequest {
        org_id: ORG.to_owned(),
        document: document.to_owned(),
        base_revision,
        deploy,
        source_destination: false,
    });
    request.set_timeout(Duration::from_secs(5));
    service
        .plan_org_document(request)
        .await
        .map(Response::into_inner)
}

// V21
#[tokio::test]
async fn deploy_apply_refused_by_d8_writes_no_document_and_names_each_object() {
    let fx = Fixture::new().await;
    fx.apply(&deploy_doc(None)).await.expect("applies");
    let before = stored_revision(&fx).await;

    let err = apply_with_deploy(&fx.service, ORG, &deploy_doc(Some("sales")), true)
        .await
        .expect_err("refused");

    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(
        err.message().starts_with(stair_wire::DEPLOY_REFUSED_PREFIX),
        "{}",
        err.message()
    );
    assert!(
        err.message().contains("table `orders`"),
        "{}",
        err.message()
    );
    assert!(err.message().ends_with("an org admin applies this change"));
    assert_eq!(stored_revision(&fx).await, before, "no document written");

    fx.apply(&deploy_doc(Some("sales")))
        .await
        .expect("the same document from an admin applies");
}

// V21
#[tokio::test]
async fn deploy_apply_plan_answers_the_same_refusal_as_a_row() {
    let fx = Fixture::new().await;
    fx.apply(&deploy_doc(None)).await.expect("applies");
    let before = stored_revision(&fx).await;

    let plan = plan_with_deploy(
        &fx.service,
        &deploy_doc(Some("sales")),
        Some(before.clone()),
        true,
    )
    .await
    .expect("plans");

    assert!(changes_of(&plan).contains(&(
        "table",
        "orders",
        "refused",
        "table `orders` moves from dataset `default` to `sales`; an org admin applies this change"
    )));
    let admin = plan_with_deploy(
        &fx.service,
        &deploy_doc(Some("sales")),
        Some(before.clone()),
        false,
    )
    .await
    .expect("plans");
    assert!(changes_of(&admin).iter().all(|row| row.2 != "refused"));
    assert_eq!(stored_revision(&fx).await, before);
}

// V22
#[tokio::test]
async fn plan_rows_name_each_grant_a_changed_function_loses() {
    let fx = Fixture::new().await;
    let applied = fx
        .apply(&function_doc("SELECT id FROM orders WHERE status = wanted"))
        .await
        .expect("applies");
    *fx.seam.grant_rows.lock().unwrap() = vec![
        (
            "function",
            "by_status".to_owned(),
            "group:readers".to_owned(),
        ),
        (
            "function",
            "by_status".to_owned(),
            "service:sync".to_owned(),
        ),
        ("table", "by_status".to_owned(), "user:ana".to_owned()),
    ];

    let changed = plan_doc(
        &fx.service,
        &function_doc("SELECT id FROM orders WHERE status <> wanted"),
        Some(applied.revision.clone()),
    )
    .await
    .expect("plans");
    let same = plan_doc(
        &fx.service,
        &function_doc("SELECT id FROM orders WHERE status = wanted"),
        Some(applied.revision),
    )
    .await
    .expect("plans");

    let grants = |plan: &PlanOrgDocumentResponse| -> Vec<(String, String, String)> {
        plan.changes
            .iter()
            .filter(|c| c.kind == "grant")
            .map(|c| (c.name.clone(), c.action.clone(), c.detail.clone()))
            .collect()
    };
    assert_eq!(
        grants(&changed),
        [
            (
                "group:readers".to_owned(),
                "retire".to_owned(),
                "function by_status".to_owned()
            ),
            (
                "service:sync".to_owned(),
                "retire".to_owned(),
                "function by_status".to_owned()
            ),
        ]
    );
    assert!(grants(&same).is_empty());
}

// --- retired views (P19.3 ticket 10) ---------------------------------------

/// A service with org records, so a left view can retire (PD19).
async fn with_records() -> Fixture {
    creating(8, 512).await
}

async fn retired_of(fx: &Fixture) -> Vec<stair_catalog::RetiredView> {
    stair_catalog::OrgRecords::retired_views(fx.sql.as_ref(), &OrgId::new(ORG))
        .await
        .expect("read")
}

// --- view purge (P19.3 ticket 11) ------------------------------------------

async fn purge_output(fx: &Fixture, name: &str) -> Result<(), Status> {
    fx.service
        .purge_output(timed(stair_control::pb::org::PurgeOutputRequest {
            org_id: ORG.to_owned(),
            name: name.to_owned(),
            by: BY.to_owned(),
        }))
        .await
        .map(|_| ())
}

/// A service with records whose view `t` was retired; returns its record.
async fn with_retired_t() -> (Fixture, stair_catalog::RetiredView) {
    let fx = with_records().await;
    fx.apply(&deploy_doc(None)).await.expect("applies");
    let record = stair_catalog::RetiredView {
        name: "t".to_owned(),
        authored: "t".to_owned(),
        table: stair_bridge::LakeTableRef {
            namespace: org_database(&OrgId::new(ORG)),
            table: "v_t".to_owned(),
        },
    };
    stair_catalog::OrgRecords::retire_views(
        fx.sql.as_ref(),
        &OrgId::new(ORG),
        std::slice::from_ref(&record),
    )
    .await
    .expect("retire");
    (fx, record)
}

// V27
#[tokio::test]
async fn retired_view_purge_runs_the_purge_statement_then_the_drop_then_forgets() {
    let (fx, record) = with_retired_t().await;

    purge_output(&fx, "T").await.expect("purges");

    let id = Uuid::from_bytes(crate::table::view::table_id(&OrgId::new(ORG), "t"));
    assert_eq!(
        *fx.seam.purge_log.lock().unwrap(),
        [
            format!("purge {id}"),
            format!("drop {}", record.table.table)
        ]
    );
    assert!(retired_of(&fx).await.is_empty());
}

// V27
#[tokio::test]
async fn retired_view_purge_with_a_failed_drop_keeps_the_record() {
    let (fx, record) = with_retired_t().await;
    fx.seam.drop_fails.store(true, Ordering::SeqCst);

    let err = purge_output(&fx, "t").await.expect_err("drop fails");

    assert_eq!(err.code(), Code::Unavailable);
    assert_eq!(retired_of(&fx).await, [record]);
    fx.seam.drop_fails.store(false, Ordering::SeqCst);
    purge_output(&fx, "t").await.expect("runs again");
    assert!(retired_of(&fx).await.is_empty());
}

// V27
#[tokio::test]
async fn retired_view_purge_of_an_unknown_name_is_not_found() {
    let (fx, _) = with_retired_t().await;

    let err = purge_output(&fx, "nosuch").await.expect_err("unknown");

    assert_eq!(err.code(), Code::NotFound);
    assert!(fx.seam.purge_log.lock().unwrap().is_empty());
}

// V27
#[tokio::test]
async fn retired_view_stays_when_a_table_of_the_same_label_is_purged() {
    let (fx, record) = with_retired_t().await;
    let applied = fx
        .apply(&doc(&["orders", "t"], &[]))
        .await
        .expect("a table may share the view's name");
    let table = table_id_of(&applied, "t");

    fx.retire_one("t", table).await.expect("retires the table");
    fx.purge_one("t", table).await.expect("purges the table");

    assert_eq!(retired_of(&fx).await, [record]);
    assert!(fx.seam.purge_log.lock().unwrap().is_empty());
}

// P14.6: `origin`, `table_has_source`, the webhook refusal and step 5's source sweep.

const SOURCE_ID: &str = "abc12345";

fn origin_table(name: &str, source: &str, creator: &str) -> String {
    let plain = table_json(name);
    let body = plain.trim_end_matches('}');
    format!(r#"{body},"origin":{{"source":"{source}","creator":"{creator}"}}}}"#)
}

/// Applies on top of the stored document with `source_destination` set, as the source routes do.
async fn apply_from_source_route(
    service: &StairOrgService,
    document: &str,
) -> Result<ApplyOrgDocumentResponse, Status> {
    let base = service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .ok()
        .map(|reply| reply.into_inner().revision);
    let mut request = Request::new(ApplyOrgDocumentRequest {
        org_id: ORG.to_owned(),
        document: document.to_owned(),
        by: BY.to_owned(),
        base_revision: base,
        deploy: false,
        source_destination: true,
        deploy_id: String::new(),
    });
    request.set_timeout(Duration::from_secs(5));
    service
        .apply_org_document(request)
        .await
        .map(Response::into_inner)
}

fn assert_origin_refused(result: Result<ApplyOrgDocumentResponse, Status>, label: &str) {
    let err = result.expect_err("origin without the source route");
    assert_eq!(err.code(), Code::InvalidArgument, "{}", err.message());
    assert!(
        err.message().starts_with("origin_needs_source_route")
            && err.message().contains(&format!("`{label}`")),
        "{}",
        err.message()
    );
}

// Program § import: a source never owns a table a function writes.
#[tokio::test]
async fn origin_on_a_table_a_function_writes_is_refused() {
    let fx = Fixture::new().await;
    let written_doc = |origin: &str| {
        format!(
            r#"{{"tables":{{"orders":{{"kind":"operational","key":["order_id"],
            "columns":[{{"name":"order_id","type":"bigint","nullable":false}}]{origin}}}}},
            "functions":[{{"name":"add","volatility":"volatile","returns":"bigint",
            "sql":"INSERT INTO orders (order_id) VALUES (1)"}}]}}"#
        )
    };
    let written = written_doc(&format!(
        r#","origin":{{"source":"{SOURCE_ID}","creator":"user:ana"}}"#
    ));
    let err = apply_from_source_route(&fx.service, &written)
        .await
        .expect_err("origin on a written table");
    assert_eq!(err.code(), Code::InvalidArgument, "{}", err.message());
    assert!(
        err.message()
            .starts_with("origin_on_written_table: table `orders`"),
        "{}",
        err.message()
    );
    assert!(
        fx.labels().await.is_empty(),
        "a refused apply declared a table"
    );

    fx.apply(&written_doc(""))
        .await
        .expect("a plain written table");
    let err = apply_from_source_route(&fx.service, &written)
        .await
        .expect_err("an existing written table gains origin");
    assert!(
        err.message()
            .starts_with("origin_on_written_table: table `orders`"),
        "{}",
        err.message()
    );
}

// V11
#[tokio::test]
async fn origin_is_written_only_through_the_source_route_and_carried_unchanged() {
    let fx = Fixture::new().await;
    let marked = tables_of(&[origin_table("mail", SOURCE_ID, "agent:bea-bot")]);

    assert_origin_refused(fx.apply(&marked).await, "mail");
    assert!(
        fx.labels().await.is_empty(),
        "a refused create declared a table"
    );
    let plan = plan_doc(&fx.service, &marked, None).await.expect("plan");
    assert!(
        plan.changes
            .iter()
            .any(|row| row.action == "refused"
                && row.detail.starts_with("origin_needs_source_route")),
        "{:?}",
        plan.changes
    );

    apply_from_source_route(&fx.service, &marked)
        .await
        .expect("the source route creates a marked table");
    fx.apply(&marked)
        .await
        .expect("carrying origin unchanged is no change");

    let other_creator = tables_of(&[origin_table("mail", SOURCE_ID, "user:ana")]);
    assert_origin_refused(fx.apply(&other_creator).await, "mail");
    let dropped = tables_of(&[table_json("mail")]);
    assert_origin_refused(fx.apply(&dropped).await, "mail");

    let with_plain = tables_of(&[
        origin_table("mail", SOURCE_ID, "agent:bea-bot"),
        table_json("orders"),
    ]);
    fx.apply(&with_plain).await.expect("a plain table beside");
    let added = tables_of(&[
        origin_table("mail", SOURCE_ID, "agent:bea-bot"),
        origin_table("orders", "zzz99999", "user:ana"),
    ]);
    assert_origin_refused(fx.apply(&added).await, "orders");
    let unmarked = tables_of(&[table_json("mail"), table_json("orders")]);
    apply_from_source_route(&fx.service, &unmarked)
        .await
        .expect("the source route may drop origin");
}

fn src_grant(fx: &Fixture, table: TableId, principal: &str) {
    fx.seam
        .grant_rows
        .lock()
        .unwrap()
        .push(("table", table.0.to_string(), principal.to_owned()));
}

// V12: retire keys on a `service:src-` grant or a `source_writer` row, never on `origin`.
#[tokio::test]
async fn retire_of_a_table_a_source_writes_is_table_has_source() {
    for (grant, record, refused) in [
        (Some("service:src-abc12345"), false, true),
        (None, true, true),
        (Some("user:ana"), false, false),
    ] {
        let fx = Fixture::new().await;
        let reply = fx.apply(&doc(&["orders"], &[])).await.expect("first");
        let orders = table_id_of(&reply, "orders");
        if let Some(principal) = grant {
            src_grant(&fx, orders, principal);
        }
        if record {
            fx.seam
                .source_rows
                .lock()
                .unwrap()
                .push(orders.0.to_string());
        }

        let result = fx.apply(&doc(&[], &[("orders", orders)])).await;

        if refused {
            let err = result.expect_err("a source writes orders");
            assert_eq!(err.code(), Code::FailedPrecondition, "{}", err.message());
            assert!(
                err.message()
                    .starts_with("table_has_source: retire `orders`"),
                "{}",
                err.message()
            );
            assert!(matches!(fx.lookup(orders).await, TableLookup::Published(_)));
        } else {
            result.expect("no source writes orders");
            assert!(matches!(fx.lookup(orders).await, TableLookup::Retired(_)));
        }
    }
}

// V12: the P14.5 D-OW5 refusal also covers a table a source writes.
#[tokio::test]
async fn webhook_export_of_a_table_a_source_writes_is_refused() {
    for (grant, record, refused) in [
        (Some("service:src-abc12345"), false, true),
        (None, true, true),
        (Some("user:ana"), false, false),
    ] {
        let fx = Fixture::new().await;
        let mut integrations = wave(&fx.sql, &fx.store, &fx.seam);
        integrations.integrations = true;
        let service = StairOrgService::new(
            fx.gate.clone(),
            Arc::clone(&fx.store),
            Arc::clone(&fx.sql) as Arc<dyn stair_catalog::OrgDocuments>,
            Arc::clone(&fx.sql) as Arc<dyn stair_catalog::Deploys>,
        )
        .with_tenancy(multi_org(), None)
        .with_lake_wave(integrations);
        let reply = apply_doc(&service, ORG, &doc(&["orders"], &[]))
            .await
            .expect("first");
        let orders = table_id_of(&reply, "orders");
        if let Some(principal) = grant {
            src_grant(&fx, orders, principal);
        }
        if record {
            fx.seam
                .source_rows
                .lock()
                .unwrap()
                .push(orders.0.to_string());
        }
        let with_sink = doc_with(
            &["orders"],
            &[],
            r#""sinks":{"notify":{"type":"webhook","exports":["orders"]}}"#,
        );

        let result = apply_doc(&service, ORG, &with_sink).await;

        if refused {
            let err = result.expect_err("a source writes orders");
            assert_eq!(err.code(), Code::FailedPrecondition, "{}", err.message());
            assert_eq!(
                err.message(),
                "sink `notify` exports `orders`, which a source writes; a webhook on it would loop"
            );
        } else {
            result.expect("no source writes orders");
        }
    }
}

async fn seed_token(fx: &Fixture, org: &str, name: &str) {
    use stair_catalog::{CredentialStore, ServiceTokenRow, TokenKind};
    fx.sql
        .insert_service_token(
            ServiceTokenRow {
                id: uuid::Uuid::new_v4(),
                org: Some(OrgId::new(org)),
                name: name.to_owned(),
                hash: [name.len() as u8; 32],
                role: Some("writer".to_owned()),
                kind: TokenKind::Service,
                key_id: None,
            },
            None,
        )
        .await
        .expect("token");
}

async fn token_names(fx: &Fixture, org: &str) -> Vec<String> {
    use stair_catalog::CredentialStore;
    let mut names: Vec<String> = fx
        .sql
        .service_tokens(Some(&OrgId::new(org)))
        .await
        .expect("tokens")
        .into_iter()
        .map(|row| row.name)
        .collect();
    names.sort();
    names
}

// V13: step 5 sweeps, the swept ids' `src-<id>` tokens of this org go, a claimed source's token
// stays, and each orphan member is an apply warning.
#[tokio::test]
async fn step_5_sweeps_sources_revokes_their_tokens_and_warns_of_orphans() {
    let fx = Fixture::new().await;
    for name in ["src-expired1", "src-claimed1", "src-expired10", "web"] {
        seed_token(&fx, ORG, name).await;
    }
    seed_token(&fx, "other", "src-expired1").await;
    *fx.seam.sweep.lock().unwrap() = (
        vec!["expired1".to_owned()],
        Ok(vec!["service:src-old00001".to_owned()]),
    );

    let reply = fx.apply(&doc(&["orders"], &[])).await.expect("apply");

    assert_eq!(fx.seam.sweeps.load(Ordering::SeqCst), 1);
    assert_eq!(
        token_names(&fx, ORG).await,
        ["src-claimed1", "src-expired10", "web"]
    );
    assert_eq!(token_names(&fx, "other").await, ["src-expired1"]);
    assert_eq!(
        reply.warnings,
        ["source principal with no record: service:src-old00001"]
    );

    *fx.seam.sweep.lock().unwrap() = (Vec::new(), Ok(Vec::new()));
    let again = fx.apply(&doc(&["orders"], &[])).await.expect("again");
    assert!(again.warnings.is_empty());
    assert_eq!(fx.seam.sweeps.load(Ordering::SeqCst), 2);
}

// V12 on the single-table retire (architecture E7).
#[tokio::test]
async fn retire_table_of_a_table_a_source_writes_is_table_has_source() {
    for (grant, record, refused) in [
        (Some("service:src-abc12345"), false, true),
        (None, true, true),
        (Some("user:ana"), false, false),
    ] {
        let fx = Fixture::new().await;
        let reply = fx.apply(&doc(&["orders"], &[])).await.expect("first");
        let orders = table_id_of(&reply, "orders");
        if let Some(principal) = grant {
            src_grant(&fx, orders, principal);
        }
        if record {
            fx.seam
                .source_rows
                .lock()
                .unwrap()
                .push(orders.0.to_string());
        }

        let result = fx.retire_one("orders", orders).await;

        if refused {
            let err = result.expect_err("a source writes orders");
            assert_eq!(err.code(), Code::FailedPrecondition, "{}", err.message());
            assert!(
                err.message()
                    .starts_with("table_has_source: retire `orders`"),
                "{}",
                err.message()
            );
            assert!(matches!(fx.lookup(orders).await, TableLookup::Published(_)));
        } else {
            result.expect("no source writes orders");
            assert!(matches!(fx.lookup(orders).await, TableLookup::Retired(_)));
        }
    }
}

// An unreadable `source_writer` read refuses the retire: fail closed.
#[tokio::test]
async fn unreadable_source_writers_make_the_apply_unavailable() {
    let fx = Fixture::new().await;
    let reply = fx.apply(&doc(&["orders"], &[])).await.expect("first");
    let orders = table_id_of(&reply, "orders");
    fx.seam.source_rows_fail.store(true, Ordering::SeqCst);

    let err = fx
        .apply(&doc(&[], &[("orders", orders)]))
        .await
        .expect_err("source writers unreadable");

    assert_eq!(err.code(), Code::Unavailable, "{}", err.message());
    assert!(matches!(fx.lookup(orders).await, TableLookup::Published(_)));
}

// A failed orphan read after the sweep committed keeps the swept ids: their tokens still go.
#[tokio::test]
async fn a_failed_orphan_read_still_revokes_the_swept_tokens() {
    let fx = Fixture::new().await;
    seed_token(&fx, ORG, "src-expired1").await;
    *fx.seam.sweep.lock().unwrap() = (
        vec!["expired1".to_owned()],
        Err("org database orphan read failed".to_owned()),
    );

    let reply = fx.apply(&doc(&["orders"], &[])).await.expect("apply");

    assert!(token_names(&fx, ORG).await.is_empty());
    assert!(reply.warnings.is_empty());
}

// --- the execution log (P21.1) ----------------------------------------------

fn log_id() -> TableId {
    run_log_id(&OrgId::new(ORG))
}

/// The published log spec of `fx`'s org, `None` with no log pipeline.
async fn log_spec(fx: &Fixture) -> Option<TaskSpec> {
    crate::table::run_log::published(&fx.doc().await, log_id()).cloned()
}

/// Applies `orders` with a log of `kind` published after it.
async fn apply_with_log(fx: &Fixture, kind: RunLogKind) -> TableId {
    *fx.seam.run_log.lock().unwrap() = Some(kind);
    let reply = fx.apply(&doc(&["orders"], &[])).await.expect("applies");
    table_id_of(&reply, "orders")
}

#[test]
fn runlog_the_label_is_reserved_and_the_stream_takes_lake_records() {
    let label = TableLabel::parse(stair_runlog::LABEL).expect("a plain label");
    assert!(stair_org::names::is_reserved_table_label(&label));
    assert_eq!(
        crate::provision::run_log::MAX_MESSAGE_BYTES,
        crate::org::declare::LAKE_MAX_MESSAGE_BYTES
    );
}

#[tokio::test]
async fn runlog_a_document_that_declares_the_label_writes_nothing() {
    let fx = Fixture::new().await;

    let err = fx
        .apply(&doc(&[stair_runlog::LABEL], &[]))
        .await
        .expect_err("reserved");

    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("reserved label"), "{err}");
    assert!(fx.labels().await.is_empty());
}

#[tokio::test]
async fn runlog_a_published_log_is_answered_but_never_listed() {
    let fx = Fixture::new().await;
    let reads = crate::table::TableReads::new(
        Arc::clone(&fx.sql) as Arc<dyn TableCatalog>,
        None,
        Deployment::Cloud,
    )
    .with_run_log(Arc::clone(&fx.store), None, false);
    let get = || {
        reads.get(stair_control::pb::control::GetStairTableRequest {
            org_id: ORG.to_owned(),
            table: stair_runlog::LABEL.to_owned(),
            known: None,
        })
    };
    fx.apply(&doc(&["orders"], &[])).await.expect("applies");
    assert_eq!(get().await.expect_err("no log yet").code(), Code::NotFound);

    apply_with_log(&fx, RunLogKind::Operational).await;

    assert!(get().await.is_ok());
    let listed = reads
        .list(stair_control::pb::control::ListStairTablesRequest {
            org_id: ORG.to_owned(),
            offset: 0,
            limit: 100,
        })
        .await
        .expect("lists");
    let names: Vec<_> = listed.tables.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, ["orders"]);
}

/// An org document store that answers one scripted read; `Err` is a failed read.
struct ScriptedDocument(Result<Option<String>, ()>);

#[async_trait]
impl stair_catalog::OrgDocuments for ScriptedDocument {
    async fn org_document(
        &self,
        _: &OrgId,
    ) -> Result<Option<stair_catalog::StoredOrgDocument>, stair_catalog::OrgDocumentError> {
        let stored = self
            .0
            .clone()
            .map_err(|()| stair_catalog::OrgDocumentError::Fenced)?;
        Ok(stored.map(|document| stair_catalog::StoredOrgDocument {
            revision: String::new(),
            document,
        }))
    }

    async fn put_org_document(
        &self,
        _: &OrgId,
        _: Option<&str>,
        _: &str,
        _: &str,
    ) -> Result<bool, stair_catalog::OrgDocumentError> {
        unreachable!("the log answer never writes a document")
    }

    async fn delete_org_document(&self, _: &OrgId) -> Result<(), stair_catalog::OrgDocumentError> {
        unreachable!("the log answer never deletes a document")
    }

    async fn list_org_documents(
        &self,
    ) -> Result<Vec<(OrgId, String)>, stair_catalog::OrgDocumentError> {
        unreachable!("the log answer never lists documents")
    }
}

#[tokio::test]
async fn traces_setting_on_the_log_answer_follows_the_stored_document() {
    let fx = Fixture::new().await;
    apply_with_log(&fx, RunLogKind::Operational).await;
    let answer = |documents: Option<ScriptedDocument>| {
        let reads = crate::table::TableReads::new(
            Arc::clone(&fx.sql) as Arc<dyn TableCatalog>,
            None,
            Deployment::Cloud,
        )
        .with_run_log(
            Arc::clone(&fx.store),
            documents.map(|d| Arc::new(d) as Arc<dyn stair_catalog::OrgDocuments>),
            false,
        );
        async move {
            let reply = reads
                .get(stair_control::pb::control::GetStairTableRequest {
                    org_id: ORG.to_owned(),
                    table: stair_runlog::LABEL.to_owned(),
                    known: None,
                })
                .await?;
            match reply.answer {
                Some(stair_control::pb::control::get_stair_table_response::Answer::Table(t)) => {
                    Ok(t.traces)
                }
                other => panic!("table expected: {other:?}"),
            }
        }
    };
    let stored = |settings: &str| {
        let mut document: serde_json::Value =
            serde_json::from_str(&doc(&["orders"], &[])).expect("json");
        document["settings"] = serde_json::from_str(settings).expect("settings");
        Some(ScriptedDocument(Ok(Some(document.to_string()))))
    };
    let flag = |result: Result<bool, tonic::Status>| result.expect("answers");

    assert!(flag(answer(stored(r#"{"traces": {}}"#)).await));
    assert!(!flag(answer(stored("{}")).await));
    assert!(!flag(answer(Some(ScriptedDocument(Ok(None)))).await));
    assert!(!flag(answer(None).await));
    for broken in [Err(()), Ok(Some("not a document".to_owned()))] {
        let err = answer(Some(ScriptedDocument(broken)))
            .await
            .expect_err("never a table");
        assert_eq!(err.code(), Code::Unavailable);
    }
}

#[tokio::test]
async fn runlog_a_retire_and_a_permanent_refusal_keep_the_log_pipeline() {
    let fx = Fixture::new().await;
    let orders = apply_with_log(&fx, RunLogKind::Operational).await;
    let published = log_spec(&fx).await;
    assert!(matches!(published, Some(TaskSpec::Operational { .. })));
    // An Operational record is a `Materialize`-kind pipeline too: `orders` and the log.
    assert_eq!(running_tables(&fx.doc().await), 2);

    fx.apply(&doc(&[], &[("orders", orders)]))
        .await
        .expect("retires every table");
    assert_eq!(log_spec(&fx).await, published);
    assert_eq!(running_tables(&fx.doc().await), 1, "the log");

    fx.seam.set(Script::Permanent);
    fx.apply(&doc(&["items"], &[])).await.expect_err("refused");
    assert_eq!(log_spec(&fx).await, published);
}

#[tokio::test]
async fn runlog_destroy_cuts_a_lake_log_then_drops_its_iceberg_table() {
    let fx = Fixture::new().await;
    apply_with_log(&fx, RunLogKind::Lake).await;
    assert!(matches!(
        log_spec(&fx).await,
        Some(TaskSpec::Materialize { .. })
    ));

    fx.destroy().await.expect("destroys");

    let cuts = fx.seam.cut_log.lock().unwrap().clone();
    assert!(cuts.iter().any(|(table, _)| *table == log_id()));
    assert_eq!(
        *fx.seam.purge_log.lock().unwrap(),
        vec![format!("drop t_{}", log_id().0.simple()); 2]
    );
    assert_eq!(log_spec(&fx).await, None);
    assert_eq!(fx.seam.database_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn runlog_destroy_of_an_operational_log_never_asks_lakekeeper() {
    let fx = Fixture::new().await;
    apply_with_log(&fx, RunLogKind::Operational).await;

    fx.destroy().await.expect("destroys");

    assert!(fx.seam.purge_log.lock().unwrap().is_empty());
    assert_eq!(log_spec(&fx).await, None);
}

#[tokio::test]
async fn runlog_a_refused_lake_drop_keeps_the_org_database_until_a_retry_drops_it() {
    let fx = Fixture::with_lake_engine().await;
    apply_with_log(&fx, RunLogKind::Lake).await;
    fx.seam.drop_fails.store(true, Ordering::SeqCst);

    let err = fx.destroy().await.expect_err("Lakekeeper refuses");
    assert_eq!(err.code(), Code::Unavailable);
    assert_eq!(fx.seam.database_drops.load(Ordering::SeqCst), 0);

    fx.seam.drop_fails.store(false, Ordering::SeqCst);
    fx.destroy().await.expect("retry");
    assert_eq!(fx.seam.purge_log.lock().unwrap().len(), 3);
    assert_eq!(fx.seam.database_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn runlog_a_refused_lake_drop_with_the_engine_off_is_dropped_by_the_retry() {
    let fx = Fixture::new().await;
    apply_with_log(&fx, RunLogKind::Lake).await;
    fx.seam.drop_fails.store(true, Ordering::SeqCst);

    fx.destroy().await.expect_err("Lakekeeper refuses");
    assert_eq!(fx.seam.database_drops.load(Ordering::SeqCst), 0);

    fx.seam.drop_fails.store(false, Ordering::SeqCst);
    fx.destroy().await.expect("retry");
    assert_eq!(fx.seam.purge_log.lock().unwrap().len(), 3);
    assert_eq!(fx.seam.database_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn runlog_an_admin_drop_keeps_the_log_table_and_binding() {
    let fx = Fixture::new().await;
    apply_with_log(&fx, RunLogKind::Lake).await;

    fx.drop_org().await.expect("drops");

    assert!(!fx.seam.cut.lock().unwrap().contains(&log_id()));
    assert!(fx.seam.purge_log.lock().unwrap().is_empty());
    assert_eq!(fx.seam.database_drops.load(Ordering::SeqCst), 0);
}

// --- schedules (P12.46 ticket 7) ---------------------------------------------

/// The input of the org's Batch spec, `None` when no Batch spec is placed.
fn batch_input_of(doc: &stair_catalog::NamespaceDoc) -> Option<BatchInput> {
    doc.specs
        .values()
        .find(|spec| matches!(spec.body, TaskSpec::Batch))
        .map(|spec| {
            serde_json::from_str(spec.input.as_deref().expect("input")).expect("batch input")
        })
}

/// The volatile function `sweep(days integer)`, a `stable` one and these schedules.
fn scheduled_doc(schedules: &[Value]) -> String {
    serde_json::json!({
        "functions": [
            {"name": "sweep", "params": [{"name": "days", "type": "integer"}],
             "returns": "void", "sql": "SELECT 1"},
            {"name": "peek", "returns": "void", "volatility": "stable", "sql": "SELECT 1"}
        ],
        "schedules": schedules,
    })
    .to_string()
}

fn nightly(call: Value) -> Value {
    serde_json::json!({"name": "nightly", "every": "1d", "call": call})
}

fn sweep_nightly() -> String {
    scheduled_doc(&[nightly(
        serde_json::json!({"function": "sweep", "args": {"days": 30}}),
    )])
}

/// No schedule; the one function schedules itself.
fn run_later_doc() -> String {
    serde_json::json!({"functions": [{"name": "chain", "returns": "void",
        "sql": "SELECT stair_util.run_later('chain', jsonb_build_object(), now())"}]})
    .to_string()
}

async fn with_auth_mode(mode: AuthMode) -> Fixture {
    let mut fx = with_records().await;
    let lake = fx.service.lake.as_mut().expect("lake");
    Arc::get_mut(lake).expect("sole owner").auth_mode = mode;
    fx
}

async fn assert_apply_wrote_nothing(fx: &Fixture) {
    let stored = fx
        .service
        .documents
        .org_document(&OrgId::new(ORG))
        .await
        .expect("read");
    assert!(stored.is_none(), "no document");
    let placed = fx.store.namespace(Namespace::Org(OrgId::new(ORG))).await;
    assert!(placed.is_none_or(|doc| doc.pipelines.is_empty()));
    assert!(fx.seam.functions.lock().unwrap().is_empty());
    assert!(fx.seam.scheduled.lock().unwrap().is_empty());
}

#[tokio::test]
async fn schedule_doc_apply_refuses_a_target_or_arguments_that_do_not_fit() {
    let fx = with_auth_mode(AuthMode::Off).await;
    let call = |function: &str, args: Value| {
        nightly(serde_json::json!({"function": function, "args": args}))
    };
    let target = "is not a declared volatile function";
    let args = "the arguments do not fit";
    let days = serde_json::json!({"days": 1});
    let cases = [
        (call("missing", days.clone()), target),
        (call("peek", serde_json::json!({})), target),
        (call("sweep", serde_json::json!({})), args),
        (
            call("sweep", serde_json::json!({"days": 1, "other": 2})),
            args,
        ),
        (call("sweep", serde_json::json!({"days": "1"})), args),
        (call("sweep", serde_json::json!({"days": 1.5})), args),
        (
            call("sweep", serde_json::json!({"days": 2_147_483_648_i64})),
            args,
        ),
        (
            serde_json::json!({"name": "nightly", "every": "59s",
                "call": {"function": "sweep", "args": days}}),
            "1m floor",
        ),
    ];
    for (schedule, refused) in cases {
        let err = fx
            .apply(&scheduled_doc(std::slice::from_ref(&schedule)))
            .await
            .expect_err("refused");

        assert_eq!(err.code(), Code::InvalidArgument, "{schedule}: {err}");
        assert!(err.message().contains(refused), "{schedule}: {err}");
    }
    assert_apply_wrote_nothing(&fx).await;
}

#[tokio::test]
async fn schedule_doc_apply_under_enforce_needs_a_runtime_key() {
    for document in [sweep_nightly(), run_later_doc()] {
        let fx = with_auth_mode(AuthMode::Enforce).await;

        let err = fx.apply(&document).await.expect_err("no runtime key");

        assert_eq!(err.code(), Code::InvalidArgument, "{err}");
        assert!(err.message().contains("PUT /v1/orgs/{org}/app"), "{err}");
        assert_apply_wrote_nothing(&fx).await;

        fx.apply("{}").await.expect("the org comes first");
        fx.service
            .set_org_app(Request::new(set_runtime_key(
                ORG,
                "00000000-0000-4000-8000-000000000001",
            )))
            .await
            .expect("set the runtime key");
        fx.apply(&document).await.expect("applies with a key");
    }

    let off = with_auth_mode(AuthMode::Off).await;
    off.apply(&sweep_nightly())
        .await
        .expect("no key is needed under off");
    let plain = with_auth_mode(AuthMode::Enforce).await;
    plain
        .apply(&scheduled_doc(&[]))
        .await
        .expect("no schedule, no key");
}

#[tokio::test]
async fn schedule_doc_apply_places_the_batch_task_after_the_rows_and_keeps_it() {
    let fx = with_auth_mode(AuthMode::Off).await;

    let empty = fx.apply("{}").await.expect("applies");
    assert!(empty.batch.is_none(), "nothing needs a task");
    assert!(batch_input_of(&fx.doc().await).is_none());

    let placed = fx.apply(&sweep_nightly()).await.expect("applies");
    assert!(placed.batch.is_some());
    let input = batch_input_of(&fx.doc().await).expect("placed");
    let org = OrgId::new(ORG);
    let roles = org_roles(&org, "owner");
    assert_eq!(input.work.len(), 1);
    assert_eq!(input.document.len(), 64);
    assert_eq!(input.writer.user, roles.writer);
    assert_eq!(input.writer.secret, role_secret(&roles.writer).as_str());
    assert_eq!(input.table_api.user, roles.table_api);
    assert!(input.sources.is_empty());

    let kept = fx.apply("{}").await.expect("applies");
    assert!(kept.batch.is_some(), "a placed task stays");
    let emptied = batch_input_of(&fx.doc().await).expect("still placed");
    assert!(emptied.work.is_empty());
    assert_ne!(emptied.document, input.document);

    let steps = fx.seam.scheduled.lock().unwrap();
    let inputs: Vec<&BatchInput> = steps.iter().map(|(input, ..)| input).collect();
    assert_eq!(inputs.len(), 3, "every apply reconciles");
    assert_eq!(inputs[1..], [&input, &emptied]);
    assert_eq!(
        steps
            .iter()
            .map(|(_, functions, placed)| (*functions, *placed))
            .collect::<Vec<_>>(),
        [(1, false), (2, false), (3, true)],
        "after the functions, and before the Batch hop"
    );
}

#[tokio::test]
async fn schedule_doc_apply_places_the_batch_task_for_run_later() {
    let fx = with_auth_mode(AuthMode::Off).await;

    let applied = fx.apply(&run_later_doc()).await.expect("applies");

    assert!(applied.batch.is_some());
    assert!(
        batch_input_of(&fx.doc().await)
            .expect("placed")
            .work
            .is_empty()
    );
}

// --- materialized views (P12.46 SA7, SA15) -----------------------------------

/// A deployment with a lake and org records.
async fn lake_with_records() -> Fixture {
    let mut fx = Fixture::with_lake_engine().await;
    let records = Arc::clone(&fx.sql) as Arc<dyn stair_catalog::OrgRecords>;
    fx.service = fx.service.clone().with_records(records);
    fx
}

/// The Lake tables `orders` and `items`, and one hourly pipeline over `views`, each a name and
/// its query.
fn view_doc(views: &[(&str, &str)]) -> String {
    let tables: serde_json::Value = serde_json::from_str(&format!(
        "{{{},{}}}",
        table_json("orders"),
        table_json("items")
    ))
    .expect("tables");
    let declared: Vec<_> = views
        .iter()
        .map(|(name, query)| {
            serde_json::json!(
                {"name": name, "columns": [{"name": "n", "type": "bigint"}], "query": query}
            )
        })
        .collect();
    let pipelines = if views.is_empty() {
        Vec::new()
    } else {
        let names: Vec<_> = views.iter().map(|(name, _)| name).collect();
        vec![serde_json::json!({"name": "stats", "views": names, "refresh": {"every": "1h"}})]
    };
    serde_json::json!(
        {"tables": tables, "materialized_views": declared, "pipelines": pipelines}
    )
    .to_string()
}

const PER_DAY: (&str, &str) = ("per_day", "select count(*) as n from orders");

#[tokio::test]
async fn batch_input_names_each_view_and_each_table_it_reads() {
    let fx = lake_with_records().await;

    fx.apply(&view_doc(&[("top", "select n from per_day"), PER_DAY]))
        .await
        .expect("applies");

    let scheduled = fx.seam.scheduled.lock().unwrap().clone();
    let (input, _, _) = scheduled.last().expect("an input");
    let names: Vec<&str> = input.sources.keys().map(String::as_str).collect();
    assert_eq!(
        names,
        ["orders", "per_day", "top"],
        "`items` is read by no view"
    );
    let namespace = org_database(&OrgId::new(ORG));
    assert_eq!(
        input.sources["per_day"],
        stair_org::SourceTable::View {
            table: stair_org::IcebergName {
                namespace: namespace.clone(),
                table: "v_per_day".to_owned(),
            }
        }
    );
    let stair_org::SourceTable::Analytical { table, columns } = &input.sources["orders"] else {
        panic!("a Lake table: {:?}", input.sources["orders"]);
    };
    assert_eq!(table.namespace, namespace);
    assert_eq!(
        columns,
        &[(1, "order_id".to_owned()), (2, "total".to_owned())]
    );
    assert_eq!(batch_input_of(&fx.doc().await).as_ref(), Some(input));
}

#[tokio::test]
async fn batch_input_is_refused_for_a_view_without_a_lake() {
    let fx = Fixture::new().await;

    let err = fx.apply(&view_doc(&[PER_DAY])).await.expect_err("lake off");

    assert_eq!(err.code(), Code::InvalidArgument, "{}", err.message());
    assert!(err.message().contains("no lake"), "{}", err.message());
    fx.apply(&view_doc(&[])).await.expect("without the view");
}

#[tokio::test]
async fn pipeline_apply_refuses_a_parse_table_an_unknown_table_and_a_cycle() {
    let fx = lake_with_records().await;
    let parsed = {
        let mut doc: serde_json::Value =
            serde_json::from_str(&view_doc(&[("v", "select n from events")])).expect("doc");
        doc["sources"] = serde_json::json!({"k": {"type": "kafka", "streams": [{"name": "raw"}]}});
        doc["stream"] = serde_json::json!({"workflows": [{"name": "w", "tables": [{
            "name": "events", "operation": "parse", "from": "k_raw",
            "parse_model": {"fields": [{"name": "n", "path": "n", "ty": "Int"}]}
        }]}]});
        doc.to_string()
    };
    let unknown = view_doc(&[("v", "select n from gone")]);
    let cycle = view_doc(&[("a", "select n from b"), ("b", "select n from a")]);

    for (document, refused) in [
        (parsed, "it is a parse table"),
        (unknown, "reads unknown table `gone`"),
        (cycle, "cycle"),
    ] {
        let err = fx.apply(&document).await.expect_err(refused);

        assert_eq!(err.code(), Code::InvalidArgument, "{}", err.message());
        assert!(err.message().contains(refused), "{}", err.message());
    }
    assert!(
        fx.seam.scheduled.lock().unwrap().is_empty(),
        "nothing written"
    );
}

#[tokio::test]
async fn retired_view_keeps_its_name_until_its_purge() {
    let fx = lake_with_records().await;
    fx.apply(&view_doc(&[PER_DAY])).await.expect("declares");

    fx.apply(&view_doc(&[])).await.expect("leaves");

    let id = crate::table::view::table_id(&OrgId::new(ORG), "per_day");
    assert_eq!(
        retired_of(&fx).await,
        [stair_catalog::RetiredView {
            name: "per_day".to_owned(),
            authored: "per_day".to_owned(),
            table: stair_bridge::LakeTableRef {
                namespace: org_database(&OrgId::new(ORG)),
                table: "v_per_day".to_owned(),
            },
        }]
    );
    assert!(
        fx.seam
            .outputs
            .lock()
            .unwrap()
            .last()
            .expect("a plan")
            .contains(&id),
        "a retired view keeps its access rows"
    );
    let again = view_doc(&[PER_DAY]);
    let err = fx.apply(&again).await.expect_err("held");
    assert_eq!(err.code(), Code::InvalidArgument, "{}", err.message());
    assert!(
        err.message().contains("held by a retired view"),
        "{}",
        err.message()
    );
    let base = fx
        .service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .expect("stored")
        .into_inner()
        .revision;
    let plan = plan_doc(&fx.service, &again, Some(base))
        .await
        .expect("plan");
    assert!(
        plan.changes
            .iter()
            .any(|row| row.kind == "materialized-view"
                && row.name == "per_day"
                && row.action == "refused"),
        "{:?}",
        plan.changes
    );

    purge_output(&fx, "per_day").await.expect("purges");

    fx.apply(&again).await.expect("the name is free");
}

// --- plan counts and state rows (P12.46 SA10, SA14) ---------------------------

/// `view_doc` of `per_day` with the functions and the schedule of `sweep_nightly`.
fn scheduled_view_doc() -> String {
    let mut doc: Value = serde_json::from_str(&view_doc(&[PER_DAY])).expect("doc");
    let scheduled: Value = serde_json::from_str(&sweep_nightly()).expect("doc");
    doc["functions"] = scheduled["functions"].clone();
    doc["schedules"] = scheduled["schedules"].clone();
    doc.to_string()
}

/// A lake deployment that needs no runtime key.
async fn lake_without_auth() -> Fixture {
    let mut fx = lake_with_records().await;
    let lake = fx.service.lake.as_mut().expect("lake");
    Arc::get_mut(lake).expect("sole owner").auth_mode = AuthMode::Off;
    fx
}

#[tokio::test]
async fn plan_rows_name_removed_schedules_pipelines_and_views() {
    let fx = lake_without_auth().await;
    let applied = fx.apply(&scheduled_view_doc()).await.expect("declares");

    let reply = plan_doc(&fx.service, &view_doc(&[]), Some(applied.revision))
        .await
        .expect("plans");

    let rows = changes_of(&reply);
    for row in [
        ("schedule", "nightly", "retire", ""),
        ("materialized-view", "per_day", "retire", ""),
        ("pipeline", "stats", "retire", ""),
    ] {
        assert!(rows.contains(&row), "{row:?} in {rows:?}");
    }
}

#[tokio::test]
async fn plan_counts_the_pending_runs_of_changed_and_removed_functions() {
    let mut fx = Fixture::new().await;
    let unreadable = Arc::new(AtomicBool::new(false));
    let fails = Arc::clone(&unreadable);
    let lake = fx.service.lake.as_mut().expect("lake");
    Arc::get_mut(lake).expect("sole owner").pending_runs = Box::new(move |_org, functions| {
        let fails = fails.load(Ordering::SeqCst);
        Box::pin(async move {
            if fails {
                return Err("org database read failed".to_owned());
            }
            Ok(functions.into_iter().map(|name| (name, 3)).collect())
        })
    });
    let sweep = |sql: &str| serde_json::json!({"name": "sweep", "returns": "void", "sql": sql});
    let peek = serde_json::json!(
        {"name": "peek", "returns": "void", "volatility": "stable", "sql": "SELECT 1"}
    );
    let document = |functions: &[Value]| serde_json::json!({"functions": functions}).to_string();
    let applied = fx
        .apply(&document(&[sweep("SELECT 1"), peek.clone()]))
        .await
        .expect("declares");
    let revision = Some(applied.revision);
    let edited = document(&[sweep("SELECT 2"), peek.clone()]);

    let changed = plan_doc(&fx.service, &edited, revision.clone())
        .await
        .expect("plans");
    let removed = plan_doc(&fx.service, &document(&[peek]), revision.clone())
        .await
        .expect("plans");
    unreadable.store(true, Ordering::SeqCst);
    let refused = plan_doc(&fx.service, &edited, revision)
        .await
        .expect_err("unreadable runs");

    let rows = changes_of(&changed);
    assert!(
        rows.contains(&("function", "sweep", "change", "sql; 3 pending runs")),
        "{rows:?}"
    );
    assert!(
        rows.contains(&("function", "peek", "unchanged", "")),
        "{rows:?}"
    );
    let rows = changes_of(&removed);
    assert!(
        rows.contains(&("function", "sweep", "retire", "3 pending runs")),
        "{rows:?}"
    );
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
}

#[tokio::test]
async fn state_names_schedules_views_and_what_a_pipeline_waits_for() {
    let mut fx = lake_without_auth().await;
    let lake = fx.service.lake.as_mut().expect("lake");
    Arc::get_mut(lake).expect("sole owner").slots = Box::new(|_org| {
        Box::pin(async {
            Ok(vec![Slot {
                key: SlotKey::Pipeline("stats".to_owned()),
                declaration: String::new(),
                last_slot: None,
                skipped: 0,
                positions: BTreeMap::new(),
                waiting_for: Some("orders".to_owned()),
            }])
        })
    });
    fx.apply(&scheduled_view_doc()).await.expect("declares");

    let reply = state_of(&fx).await.expect("state");

    for (kind, name) in [
        ("schedule", "nightly"),
        ("pipeline", "stats"),
        ("materialized-view", "per_day"),
    ] {
        let row = row_of(&reply, kind, name);
        assert!(
            !["missing", "unknown"].contains(&row.state.as_str()),
            "{kind} {name}: {}",
            row.state
        );
    }
    assert_eq!(
        row_of(&reply, "pipeline", "stats").detail,
        "waiting_for orders"
    );
    assert_eq!(row_of(&reply, "schedule", "nightly").detail, "");
}

// ---- P13.11 D15: a cut deploy is finished, a repeated one is answered

fn deploy_request(
    id: DeployId,
    org: &str,
    document: &str,
    base: Option<String>,
) -> Request<ApplyOrgDocumentRequest> {
    let mut request = Request::new(ApplyOrgDocumentRequest {
        org_id: org.to_owned(),
        document: document.to_owned(),
        by: BY.to_owned(),
        base_revision: base,
        deploy: false,
        source_destination: false,
        deploy_id: id.get().to_string(),
    });
    request.set_timeout(Duration::from_secs(5));
    request
}

async fn send(
    service: &StairOrgService,
    id: DeployId,
    document: &str,
    base: Option<String>,
) -> Result<ApplyOrgDocumentResponse, Status> {
    service
        .apply_org_document(deploy_request(id, ORG, document, base))
        .await
        .map(Response::into_inner)
}

fn new_deploy_id() -> DeployId {
    DeployId::new(Uuid::new_v4())
}

fn settled(status: &Status) -> bool {
    status.metadata().contains_key("stair-deploy")
}

async fn deploy_state(fx: &Fixture, id: DeployId) -> Option<DeployState> {
    fx.sql
        .find(id)
        .await
        .expect("find")
        .map(|record| record.state)
}

async fn deploy_revision(fx: &Fixture, org: &str) -> Option<String> {
    let stored = fx
        .sql
        .org_document(&OrgId::new(org))
        .await
        .expect("document");
    stored.map(|stored| stored.revision)
}

/// Runs the loop of a leader until `id` has its result.
async fn finish_cut(fx: &Fixture, id: DeployId) -> DeployResult {
    let stop = CancellationToken::new();
    let task = tokio::spawn(crate::org::finish_cut_deploys(
        fx.service.clone(),
        Instant::now(),
        stop.clone(),
    ));
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(DeployState::Done(result)) = deploy_state(fx, id).await {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the loop finishes the deploy");
    stop.cancel();
    task.await.expect("loop");
    result
}

/// What an org holds, without the ids that differ from run to run.
async fn end_state(fx: &Fixture, org: &str) -> (Vec<String>, Vec<String>, Option<String>) {
    let org_id = OrgId::new(org);
    let doc = fx.store.namespace(Namespace::Org(org_id.clone())).await;
    let mut pipelines: Vec<String> = doc
        .iter()
        .flat_map(|doc| {
            doc.pipelines.values().map(|pipeline| {
                let mut specs: Vec<&str> = doc
                    .specs
                    .values()
                    .filter(|spec| spec.pipeline_id == pipeline.pipeline_id)
                    .map(|spec| spec.spec_key.as_str())
                    .collect();
                specs.sort_unstable();
                format!("{:?} {:?} {specs:?}", pipeline.kind, pipeline.phase)
            })
        })
        .collect();
    pipelines.sort();
    let mut tables = Vec::new();
    for row in fx.sql.org_labels(&org_id).await.expect("labels") {
        if let stair_catalog::LabelState::Live { table_id, .. } = row.state {
            let found = fx
                .sql
                .table(&org_id, table_id, stair_catalog::TableSelection::Published)
                .await
                .expect("table");
            let state = match found {
                TableLookup::Published(_) => "live",
                TableLookup::Retired(_) => "retired",
                _ => "other",
            };
            tables.push(format!("{} {state}", row.slot.label));
        }
    }
    tables.sort();
    (pipelines, tables, deploy_revision(fx, org).await)
}

/// A first deploy, or a second one that retires `orders` and adds `parts`.
async fn prepared_deploy(changed: bool) -> (Fixture, String, Option<String>) {
    let fx = Fixture::new().await;
    *fx.seam.run_log.lock().unwrap() = Some(RunLogKind::Lake);
    if !changed {
        return (fx, doc(&["orders", "lines"], &[]), None);
    }
    let first = fx
        .apply(&doc(&["orders", "lines"], &[]))
        .await
        .expect("first");
    let retire = [
        ("orders", table_id_of(&first, "orders")),
        ("lines", table_id_of(&first, "lines")),
    ];
    let base = deploy_revision(&fx, ORG).await;
    (fx, doc(&["parts"], &retire), base)
}

#[tokio::test]
async fn p1311_a_deploy_cut_at_any_step_ends_as_one_that_was_not_cut() {
    for changed in [false, true] {
        let (fx, document, base) = prepared_deploy(changed).await;
        let before = fx.seam.steps.load(Ordering::SeqCst);
        send(&fx.service, new_deploy_id(), &document, base)
            .await
            .expect("uncut");
        let steps = fx.seam.steps.load(Ordering::SeqCst) - before;
        let whole = end_state(&fx, ORG).await;
        assert!(steps >= 4, "too few steps to prove anything: {steps}");

        for step in 1..=steps {
            let (fx, document, base) = prepared_deploy(changed).await;
            let id = new_deploy_id();
            fx.seam.stop_in(step);

            let cut = send(&fx.service, id, &document, base)
                .await
                .expect_err("cut");
            let result = finish_cut(&fx, id).await;

            assert_eq!(
                cut.code(),
                Code::Unavailable,
                "changed={changed} step={step}"
            );
            assert!(!settled(&cut), "a cut deploy is not settled");
            assert!(
                matches!(result, DeployResult::Ok(_)),
                "changed={changed} step={step}: {result:?}"
            );
            let (pipelines, tables, revision) = end_state(&fx, ORG).await;
            assert_eq!(
                (pipelines, tables, revision.is_some()),
                (whole.0.clone(), whole.1.clone(), true),
                "changed={changed} step={step}"
            );
        }
    }
}

#[tokio::test]
async fn p1311_a_repeated_deploy_runs_once() {
    let fx = Fixture::new().await;
    let id = new_deploy_id();
    let document = doc(&["orders"], &[]);

    let (first, second) = tokio::join!(
        send(&fx.service, id, &document, None),
        send(&fx.service, id, &document, None),
    );
    let runs = *fx.seam.calls.lock().unwrap();
    let third = send(&fx.service, id, &document, None).await;
    let mut other_caller = deploy_request(id, ORG, &document, None);
    other_caller.get_mut().by = "someone else".to_owned();
    let other_caller = fx.service.apply_org_document(other_caller).await;
    let other_org = fx
        .service
        .apply_org_document(deploy_request(id, "globex", &document, None))
        .await;
    let mut not_a_uuid = deploy_request(id, ORG, &document, None);
    not_a_uuid.get_mut().deploy_id = "nope".to_owned();
    let not_a_uuid = fx.service.apply_org_document(not_a_uuid).await;

    let first = first.expect("first");
    assert_eq!(second.expect("second"), first);
    assert_eq!(third.expect("third"), first);
    assert_eq!(runs, 2, "one first apply: the probe and the full run");
    assert_eq!(*fx.seam.calls.lock().unwrap(), runs);
    for refused in [other_caller, other_org, not_a_uuid] {
        assert_eq!(refused.expect_err("refused").code(), Code::InvalidArgument);
    }
}

#[tokio::test]
async fn p1311_a_new_deploy_finishes_the_cut_one_first() {
    let fx = Fixture::new().await;
    let cut = new_deploy_id();
    fx.seam.stop_in(2);
    send(&fx.service, cut, &doc(&["orders"], &[]), None)
        .await
        .expect_err("cut");
    let base = deploy_revision(&fx, ORG).await;

    let next = send(
        &fx.service,
        new_deploy_id(),
        &doc(&["orders", "lines"], &[]),
        base,
    )
    .await;

    assert_eq!(next.expect("next").declared_tables, ["lines", "orders"]);
    assert!(matches!(
        deploy_state(&fx, cut).await,
        Some(DeployState::Done(DeployResult::Ok(_)))
    ));
}

#[tokio::test]
async fn p1311_a_deploy_cut_twice_runs_again_and_one_cut_three_times_fails() {
    let document = doc(&["orders"], &[]);
    for cuts in [2, 3] {
        let fx = Fixture::new().await;
        let id = new_deploy_id();
        for _ in 0..cuts {
            fx.seam.stop_in(1);
            let status = send(&fx.service, id, &document, None)
                .await
                .expect_err("cut");
            assert!(!settled(&status), "{status:?}");
        }
        fx.seam.stop_at.store(0, Ordering::SeqCst);
        let runs = *fx.seam.calls.lock().unwrap();

        let last = send(&fx.service, id, &document, None).await;

        if cuts == 2 {
            last.expect("cut twice runs again");
        } else {
            let status = last.expect_err("cut three times");
            assert_eq!(status.message(), "the deploy was cut three times");
            assert!(settled(&status));
            assert_eq!(
                *fx.seam.calls.lock().unwrap(),
                runs,
                "it must not run again"
            );
        }
    }
}

/// The catalog, failing from its `fail_at`th call on.
struct Flaky {
    sql: Arc<SqlJobSpecStore>,
    calls: AtomicU32,
    fail_at: u32,
}

impl Flaky {
    fn down(&self) -> bool {
        self.calls.fetch_add(1, Ordering::SeqCst) + 1 >= self.fail_at
    }

    fn check(&self) -> Result<(), stair_catalog::OrgDocumentError> {
        if self.down() {
            return Err(stair_catalog::OrgDocumentError::Fenced);
        }
        Ok(())
    }
}

#[async_trait]
impl stair_catalog::OrgDocuments for Flaky {
    async fn org_document(
        &self,
        org: &OrgId,
    ) -> Result<Option<stair_catalog::StoredOrgDocument>, stair_catalog::OrgDocumentError> {
        self.check()?;
        self.sql.org_document(org).await
    }

    async fn put_org_document(
        &self,
        org: &OrgId,
        base: Option<&str>,
        document: &str,
        by: &str,
    ) -> Result<bool, stair_catalog::OrgDocumentError> {
        self.check()?;
        self.sql.put_org_document(org, base, document, by).await
    }

    async fn delete_org_document(
        &self,
        org: &OrgId,
    ) -> Result<(), stair_catalog::OrgDocumentError> {
        self.check()?;
        self.sql.delete_org_document(org).await
    }

    async fn list_org_documents(
        &self,
    ) -> Result<Vec<(OrgId, String)>, stair_catalog::OrgDocumentError> {
        self.check()?;
        self.sql.list_org_documents().await
    }
}

#[async_trait]
impl Deploys for Flaky {
    async fn find(
        &self,
        id: DeployId,
    ) -> Result<Option<stair_catalog::DeployRecord>, stair_catalog::OrgDocumentError> {
        self.check()?;
        self.sql.find(id).await
    }

    async fn unfinished(
        &self,
        org: Option<&OrgId>,
    ) -> Result<Vec<stair_catalog::DeployRecord>, stair_catalog::OrgDocumentError> {
        self.check()?;
        self.sql.unfinished(org).await
    }

    async fn begin(
        &self,
        record: &stair_catalog::DeployRecord,
    ) -> Result<(), stair_catalog::OrgDocumentError> {
        self.check()?;
        self.sql.begin(record).await
    }

    async fn resume(&self, id: DeployId) -> Result<u32, stair_catalog::OrgDocumentError> {
        self.check()?;
        self.sql.resume(id).await
    }

    async fn finish(
        &self,
        id: DeployId,
        result: &DeployResult,
    ) -> Result<(), stair_catalog::OrgDocumentError> {
        self.check()?;
        self.sql.finish(id, result).await
    }
}

#[async_trait]
impl JobSpecStore for Flaky {
    async fn snapshot(&self) -> Arc<DesiredState> {
        self.sql.snapshot().await
    }

    async fn namespace(&self, ns: Namespace) -> Option<Arc<stair_catalog::NamespaceDoc>> {
        self.sql.namespace(ns).await
    }

    async fn apply(
        &self,
        ns: Namespace,
        expected: Option<Revision>,
        mutation: JobSpecMutation,
    ) -> Result<Committed, ApplyError> {
        if self.down() {
            return Err(ApplyError::Fenced);
        }
        self.sql.apply(ns, expected, mutation).await
    }

    fn watch(&self) -> watch::Receiver<()> {
        self.sql.watch()
    }
}

#[tokio::test]
async fn p1311_a_catalog_error_at_any_call_settles_nothing() {
    let document = doc(&["orders"], &[]);
    let mut fail_at = 1;
    loop {
        let fx = Fixture::new().await;
        let flaky = Arc::new(Flaky {
            sql: Arc::clone(&fx.sql),
            calls: AtomicU32::new(0),
            fail_at,
        });
        let service = StairOrgService::new(
            fx.gate.clone(),
            Arc::clone(&flaky) as Arc<dyn JobSpecStore>,
            Arc::clone(&flaky) as Arc<dyn stair_catalog::OrgDocuments>,
            flaky as Arc<dyn Deploys>,
        )
        .with_tenancy(multi_org(), None)
        .with_lake_wave(wave(&fx.sql, &fx.store, &fx.seam));
        let id = new_deploy_id();

        let Err(status) = send(&service, id, &document, None).await else {
            break;
        };

        assert_eq!(
            (status.code(), settled(&status)),
            (Code::Unavailable, false),
            "call {fail_at}: {status:?}"
        );
        assert!(
            !matches!(deploy_state(&fx, id).await, Some(DeployState::Done(_))),
            "call {fail_at} stored a result"
        );
        fail_at += 1;
    }
    assert!(
        fail_at > 6,
        "too few catalog calls to prove anything: {fail_at}"
    );
}

#[tokio::test]
async fn p1311_a_refusal_and_an_org_database_error_are_settled() {
    let fx = Fixture::new().await;
    let document = doc(&["orders"], &[]);
    let refused_id = new_deploy_id();
    let stale = send(&fx.service, refused_id, &document, Some("stale".to_owned()))
        .await
        .expect_err("no stored document");
    let id = new_deploy_id();
    fx.seam.set(Script::OrgDatabase);

    let failed = send(&fx.service, id, &document, None)
        .await
        .expect_err("org database");
    let runs = *fx.seam.calls.lock().unwrap();
    fx.seam.set(Script::Ready);
    let again = send(&fx.service, id, &document, None)
        .await
        .expect_err("stored");

    assert!(settled(&stale), "{stale:?}");
    assert_eq!(
        deploy_state(&fx, refused_id).await,
        None,
        "a refusal writes no record"
    );
    assert!(settled(&failed) && settled(&again), "{failed:?}");
    assert_eq!(
        (again.code(), again.message()),
        (failed.code(), failed.message())
    );
    assert_eq!(*fx.seam.calls.lock().unwrap(), runs);
}

#[tokio::test]
async fn p1311_a_closed_gate_and_a_lost_lead_store_no_failure() {
    let fx = Fixture::new().await;
    let document = doc(&["orders"], &[]);
    let id = new_deploy_id();
    fx.gate.handle().mark_blocked(crate::admission::RECOVERING);
    for _ in 0..3 {
        let status = send(&fx.service, id, &document, None)
            .await
            .expect_err("closed");
        assert!(!settled(&status), "{status:?}");
    }
    assert_eq!(
        deploy_state(&fx, id).await,
        Some(DeployState::Unfinished { cuts: 0 })
    );
    fx.gate.handle().mark_ready();
    fx.seam.set(Script::OrgDatabase);
    let lost = CancellationToken::new();
    lost.cancel();
    let deposed = fx.service.clone().with_ownership(lost);

    let status = send(&deposed, id, &document, None).await.expect_err("lost");

    assert!(!settled(&status), "{status:?}");
    assert!(matches!(
        deploy_state(&fx, id).await,
        Some(DeployState::Unfinished { .. })
    ));
}

#[tokio::test]
async fn p1311_dropping_a_project_fails_its_unfinished_deploy_and_it_stays_dropped() {
    for destroy in [false, true] {
        let fx = Fixture::new().await;
        let id = new_deploy_id();
        fx.seam.stop_in(2);
        send(&fx.service, id, &doc(&["orders"], &[]), None)
            .await
            .expect_err("cut");

        if destroy {
            destroy_org(&fx).await;
        } else {
            fx.drop_org().await.expect("drop");
        }
        let after = end_state(&fx, ORG).await;
        let runs = *fx.seam.calls.lock().unwrap();
        let stop = CancellationToken::new();
        let task = tokio::spawn(crate::org::finish_cut_deploys(
            fx.service.clone(),
            Instant::now(),
            stop.clone(),
        ));
        tokio::time::sleep(Duration::from_millis(50)).await;
        stop.cancel();
        task.await.expect("loop");

        assert_eq!(
            deploy_state(&fx, id).await,
            Some(DeployState::Done(DeployResult::Err {
                code: Code::FailedPrecondition as i32,
                message: "project dropped".to_owned(),
            }))
        );
        assert_eq!(end_state(&fx, ORG).await, after, "destroy={destroy}");
        assert_eq!(*fx.seam.calls.lock().unwrap(), runs);
    }
}

async fn destroy_org(fx: &Fixture) {
    let mut request = Request::new(DestroyOrgRequest {
        org_id: ORG.to_owned(),
        by: BY.to_owned(),
    });
    request.set_timeout(Duration::from_secs(5));
    fx.service.destroy_org(request).await.expect("destroy");
}

fn create_request(id: DeployId) -> CreateOrgRequest {
    CreateOrgRequest {
        creator: CREATOR.to_owned(),
        superadmin: false,
        name: "orders".to_owned(),
        organization: String::new(),
        by: BY.to_owned(),
        deploy_id: id.get().to_string(),
    }
}

async fn create_with(fx: &Fixture, id: DeployId) -> Result<CreateOrgResponse, Status> {
    fx.service
        .create_org(from_table_api(create_request(id)))
        .await
        .map(Response::into_inner)
}

/// The org ids of the creator's live projects.
async fn projects(fx: &Fixture) -> Vec<String> {
    let (records, _) = stair_catalog::OrgRecords::by_creator(fx.sql.as_ref(), CREATOR, 8)
        .await
        .expect("records");
    records
        .into_iter()
        .map(|record| record.org.as_str().to_owned())
        .collect()
}

#[tokio::test]
async fn p1311_a_creation_cut_at_any_step_is_finished_and_answered_once() {
    let uncut = creating(2, 8).await;
    create_with(&uncut, new_deploy_id()).await.expect("uncut");
    let steps = uncut.seam.steps.load(Ordering::SeqCst);
    assert!(steps >= 2, "{steps}");

    for step in 1..=steps {
        let fx = creating(2, 8).await;
        let id = new_deploy_id();
        fx.seam.stop_in(step);

        let cut = create_with(&fx, id).await.expect_err("cut");
        let swept = stair_catalog::OrgRecords::sweep_unprovisioned(fx.sql.as_ref())
            .await
            .expect("sweep");
        let result = finish_cut(&fx, id).await;
        let again = create_with(&fx, id).await.expect("sent again");

        assert_eq!(
            (cut.code(), settled(&cut)),
            (Code::Unavailable, false),
            "step {step}"
        );
        assert_eq!(
            swept, 0,
            "step {step}: an unfinished creation is not abandoned"
        );
        assert!(
            matches!(result, DeployResult::Ok(_)),
            "step {step}: {result:?}"
        );
        assert_eq!(projects(&fx).await, [again.org_id.as_str()], "step {step}");
        assert_eq!(
            fx.seam
                .first_admins
                .lock()
                .unwrap()
                .last()
                .cloned()
                .flatten(),
            Some(CREATOR.to_owned())
        );
    }
}

#[tokio::test]
async fn p1311_a_failed_creation_drops_its_project_and_answers_its_failure_again() {
    let fx = creating(2, 8).await;
    let id = new_deploy_id();
    fx.seam.set(Script::OrgDatabase);

    let failed = create_with(&fx, id).await.expect_err("org database");
    fx.seam.set(Script::Ready);
    let again = create_with(&fx, id).await.expect_err("stored");
    let apply_id_reused = send(&fx.service, id, EMPTY_DOCUMENT, None).await;

    assert!(settled(&failed) && settled(&again), "{failed:?}");
    assert_eq!(again.message(), failed.message());
    assert_eq!(projects(&fx).await, Vec::<String>::new());
    assert_eq!(
        apply_id_reused.expect_err("another org").code(),
        Code::InvalidArgument
    );
}

// --- deploy keys and granted views (P19.3 D8) ---------------------------------

/// A lake org whose app runtime is `service:web-runtime`, with `views` applied by an admin.
async fn granted_views(views: &[(&str, &str)]) -> Fixture {
    let fx = lake_with_records().await;
    fx.apply("{}").await.expect("the org comes first");
    fx.service
        .set_org_app(Request::new(set_app_request(
            ORG,
            "web",
            false,
            "service:web-runtime",
        )))
        .await
        .expect("set the app");
    fx.apply(&view_doc(views)).await.expect("declares");
    fx
}

fn grant_on_view(fx: &Fixture, view: &str, principal: &str) {
    let id = Uuid::from_bytes(crate::table::view::table_id(&OrgId::new(ORG), view));
    fx.seam
        .grant_rows
        .lock()
        .unwrap()
        .push(("table", id.to_string(), principal.to_owned()));
}

const PER_DAY_CHANGED: (&str, &str) = ("per_day", "select count(*) as n from items");
const TOP: (&str, &str) = ("top", "select n from per_day");

#[tokio::test]
async fn deploy_view_query_change_is_allowed_when_only_the_runtime_is_granted() {
    let fx = granted_views(&[PER_DAY]).await;
    grant_on_view(&fx, "per_day", "service:web-runtime");

    apply_with_deploy(&fx.service, ORG, &view_doc(&[PER_DAY_CHANGED]), true)
        .await
        .expect("applies");
}

#[tokio::test]
async fn deploy_view_query_change_read_by_a_granted_view_is_refused_until_an_admin_applies() {
    let fx = granted_views(&[PER_DAY, TOP]).await;
    grant_on_view(&fx, "top", "group:readers");
    let before = stored_revision(&fx).await;
    let changed = view_doc(&[PER_DAY_CHANGED, TOP]);

    let err = apply_with_deploy(&fx.service, ORG, &changed, true)
        .await
        .expect_err("refused");
    let plan = plan_with_deploy(&fx.service, &changed, Some(before.clone()), true)
        .await
        .expect("plans");

    assert_eq!(err.code(), Code::PermissionDenied, "{}", err.message());
    assert!(err.message().contains("`per_day`"), "{}", err.message());
    assert!(
        plan.changes
            .iter()
            .any(|row| row.kind == "materialized-view"
                && row.name == "per_day"
                && row.action == "refused"),
        "{:?}",
        plan.changes
    );
    assert_eq!(stored_revision(&fx).await, before);
    apply_with_deploy(&fx.service, ORG, &changed, false)
        .await
        .expect("an admin applies");
}

#[tokio::test]
async fn deploy_table_that_replaces_a_granted_view_is_refused() {
    let fx = granted_views(&[PER_DAY]).await;
    grant_on_view(&fx, "per_day", "group:readers");
    let mut next: serde_json::Value = serde_json::from_str(&view_doc(&[])).expect("document");
    next["tables"]["per_day"] =
        serde_json::from_str::<serde_json::Value>(&format!("{{{}}}", table_json("per_day")))
            .expect("table")["per_day"]
            .take();

    let err = apply_with_deploy(&fx.service, ORG, &next.to_string(), true)
        .await
        .expect_err("refused");

    assert_eq!(err.code(), Code::PermissionDenied, "{}", err.message());
    assert!(err.message().contains("`per_day`"), "{}", err.message());
}

#[tokio::test]
async fn deploy_is_refused_when_view_grants_cannot_be_read() {
    let mut fx = granted_views(&[PER_DAY]).await;
    let lake = fx.service.lake.as_mut().expect("lake");
    Arc::get_mut(lake).expect("sole owner").grants = Box::new(|_org, _kind, _objects| {
        Box::pin(async { Err("org database read failed".to_owned()) })
    });

    let err = apply_with_deploy(&fx.service, ORG, &view_doc(&[PER_DAY_CHANGED]), true)
        .await
        .expect_err("fails closed");

    assert_eq!(err.code(), Code::Unavailable, "{}", err.message());
}

// V25, PD10: the steps that met a held table repeat, and each table is reported once.
#[tokio::test]
async fn lock_wait_a_held_table_repeats_the_apply_and_reports_each_table_once() {
    let fx = Fixture::new().await;
    fx.seam.busy_rounds.store(2, Ordering::SeqCst);

    let reply = fx.apply(KEYLESS_AND_KEYED).await.expect("applies");

    let mut reported: Vec<_> = reply.tables.iter().map(|t| t.name.as_str()).collect();
    reported.sort_unstable();
    assert_eq!(reported, ["ledger", "logs"]);
    // The probe of a first apply, two held rounds and the one that passes.
    assert_eq!(*fx.seam.calls.lock().unwrap(), 4);
}

#[tokio::test]
async fn lock_wait_an_apply_that_waits_holds_no_place() {
    let fx = Fixture::new().await;
    // Another org's apply holds one of the two places.
    let _other = fx.service.org_session_permit().await.expect("a place");
    fx.seam.busy_rounds.store(1, Ordering::SeqCst);
    let service = fx.service.clone();
    let apply = tokio::spawn(async move { apply_doc(&service, ORG, LEDGER).await });
    while fx.seam.busy_rounds.load(Ordering::SeqCst) > 0 {
        assert!(
            !apply.is_finished(),
            "the apply ended before it met the table"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let free = tokio::time::timeout(Duration::from_millis(500), fx.service.org_session_permit())
        .await
        .expect("the waiting apply gave its place back")
        .expect("a place");
    drop(free);

    apply.await.expect("apply task").expect("applies");
}

#[tokio::test]
async fn lock_wait_a_table_held_to_the_deadline_ends_the_apply_with_its_name() {
    let fx = Fixture::new().await;
    fx.seam.busy_rounds.store(u32::MAX, Ordering::SeqCst);

    let started = std::time::Instant::now();
    let err = fx.apply(LEDGER).await.expect_err("held");

    assert!(
        started.elapsed() < Duration::from_secs(5),
        "answered in time"
    );
    assert_eq!(err.code(), Code::DeadlineExceeded, "{}", err.message());
    let expected = "`ledger` is busy with reads or writes that do not end; send the same \
                    document again; stored revision=sha256:";
    assert!(err.message().starts_with(expected), "{}", err.message());

    fx.seam.busy_rounds.store(0, Ordering::SeqCst);
    fx.apply(LEDGER)
        .await
        .expect("the same document, sent again");
}

// --- synced tables (P12.48) --------------------------------------------------

/// `view_doc`'s pipeline, and the table `scores` that shows its view.
fn synced_table_doc() -> String {
    let mut document: serde_json::Value =
        serde_json::from_str(&view_doc(&[PER_DAY])).expect("document");
    document["tables"]["scores"] = serde_json::json!({
        "kind": "operational", "from": "per_day", "key": ["n"],
        "columns": [{"name": "note", "type": "text"}]
    });
    document.to_string()
}

/// P12.48 V35: a document with `from` plans and applies, with no setting.
#[tokio::test]
async fn synced_open_a_document_with_from_plans_and_applies() {
    let fx = lake_with_records().await;
    let mut wave = wave(&fx.sql, &fx.store, &fx.seam);
    wave.lake_engine = true;
    let service = fx.service.clone().with_lake_wave(wave);

    let plan = plan_doc(&service, &synced_table_doc(), None)
        .await
        .expect("plan");
    let applied = apply_doc(&service, ORG, &synced_table_doc()).await;

    let created: Vec<&str> = plan
        .changes
        .iter()
        .filter(|row| row.action == "create")
        .map(|row| row.name.as_str())
        .collect();
    assert!(created.contains(&"scores"), "{created:?}");
    applied.expect("apply");
    let stored = service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .expect("the document was passed on")
        .into_inner();
    assert_eq!(stored.document, synced_table_doc());
}

// --- the resolved document (P12.48 PD5, PD15) --------------------------------

/// What the faked org database answers about synced tables, and how often it was asked.
struct SyncedDb {
    answer: Mutex<Result<Held, String>>,
    reads: AtomicU32,
}

impl SyncedDb {
    fn set(&self, answer: Result<Held, String>) {
        *self.answer.lock().unwrap() = answer;
    }
}

/// A service with Lake on, over an org database that holds nothing.
async fn synced_fixture() -> (Fixture, Arc<SyncedDb>) {
    let mut fx = lake_with_records().await;
    let org_db = Arc::new(SyncedDb {
        answer: Mutex::new(Ok(Held::default())),
        reads: AtomicU32::new(0),
    });
    let mut wave = wave(&fx.sql, &fx.store, &fx.seam);
    wave.lake_engine = true;
    wave.pg_log = true;
    let asked = Arc::clone(&org_db);
    wave.held = Box::new(move |_org, _tables| {
        asked.reads.fetch_add(1, Ordering::SeqCst);
        let answer = asked.answer.lock().unwrap().clone();
        Box::pin(async move { answer })
    });
    fx.service = fx.service.clone().with_lake_wave(wave);
    (fx, org_db)
}

/// `view_doc`'s pipeline over a `per_day` view with these columns and this query, and the table
/// `label` as `entry` writes it.
fn scores_doc(view: &[(&str, &str)], query: &str, label: &str, entry: Value) -> String {
    let mut document: Value = serde_json::from_str(&view_doc(&[PER_DAY])).expect("document");
    let columns: Vec<Value> = view
        .iter()
        .map(|(name, ty)| serde_json::json!({"name": name, "type": ty}))
        .collect();
    document["materialized_views"][0] =
        serde_json::json!({"name": "per_day", "columns": columns, "query": query});
    document["tables"][label] = entry;
    document.to_string()
}

const SCORE_VIEW: [(&str, &str); 2] = [("n", "bigint"), ("total", "double precision")];
const SCORE_QUERY: &str = "select order_id as n, total from orders";

/// A synced table that lists `own` text columns. Its key and its index are on view columns.
fn synced_entry(own: &[&str]) -> Value {
    let columns: Vec<Value> = own
        .iter()
        .map(|name| serde_json::json!({"name": name, "type": "text"}))
        .collect();
    serde_json::json!({
        "kind": "operational", "from": "per_day", "key": ["n"],
        "indexes": [{"columns": ["total"]}], "columns": columns
    })
}

/// The row of a live table with the key `n`, the pipeline's `total` and the own `note`, over a
/// relation that has the three.
fn live_table(table_id: TableId) -> Held {
    let columns = [
        (1, "n", Owner::Key),
        (2, "total", Owner::Pipeline),
        (3, "note", Owner::Own),
    ];
    let row = SyncedRow {
        phase: Phase::Live,
        columns: columns
            .iter()
            .map(|&(id, name, owner)| RowColumn {
                id,
                name: name.to_owned(),
                owner,
            })
            .collect(),
        snapshot_id: None,
    };
    let relation = columns
        .iter()
        .map(|(_, name, _)| (*name).to_owned())
        .collect();
    Held {
        rows: BTreeMap::from([(table_id, row)]),
        relations: BTreeMap::from([(table_id, relation)]),
        ..Held::default()
    }
}

fn applied_table(response: &ApplyOrgDocumentResponse, name: &str) -> TableId {
    let state = response
        .tables
        .iter()
        .find(|state| state.name == name)
        .expect("table state");
    TableId(Uuid::parse_str(&state.table_id).expect("table id"))
}

/// The synced tables of the Batch input's one pipeline.
fn pipeline_synced(input: &BatchInput) -> &[SyncedTable] {
    input
        .work
        .iter()
        .find_map(|work| match work {
            BatchWork::Pipeline { synced, .. } => Some(synced.as_slice()),
            BatchWork::Schedule(_) => None,
        })
        .expect("a pipeline")
}

fn last_input(fx: &Fixture) -> BatchInput {
    let scheduled = fx.seam.scheduled.lock().unwrap();
    scheduled.last().expect("an input").0.clone()
}

#[tokio::test]
async fn resolved_doc_reaches_the_function_checks_the_declaration_and_the_batch_input() {
    let (fx, org_db) = synced_fixture().await;
    let mut document: Value = serde_json::from_str(&scores_doc(
        &SCORE_VIEW,
        SCORE_QUERY,
        "scores",
        synced_entry(&["note"]),
    ))
    .expect("document");
    document["functions"] = serde_json::json!([{
        "name": "noted", "volatility": "stable", "returns": "setof scores",
        "sql": "select n, total, note from scores where note is not null"
    }]);
    let document = document.to_string();

    let applied = apply_doc(&fx.service, ORG, &document)
        .await
        .expect("applies");

    let table = applied_table(&applied, "scores");
    let input = last_input(&fx);
    let owned = |names: &[&str]| names.iter().map(|&name| name.to_owned()).collect();
    assert_eq!(
        pipeline_synced(&input),
        [SyncedTable {
            table: "scores".to_owned(),
            view: "per_day".to_owned(),
            key: owned(&["n"]),
            refreshed: owned(&["n", "total"]),
            stopped: Vec::new(),
            own: owned(&["note"]),
            move_edits: BTreeMap::new(),
        }]
    );
    assert_eq!(
        input.synced,
        BTreeMap::from([(
            "scores".to_owned(),
            SyncTarget {
                table_id: table.0.into_bytes(),
                schema: "public".to_owned(),
                relation: format!("t_{}", table.0.simple()),
                columns: vec![
                    (1, "n".to_owned(), ColumnType::Bigint),
                    (2, "total".to_owned(), ColumnType::DoublePrecision),
                    (3, "note".to_owned(), ColumnType::Text),
                ],
            },
        )])
    );
    assert_eq!(
        org_db.reads.load(Ordering::SeqCst),
        0,
        "nothing is provisioned yet"
    );
    let pulled = fx
        .service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .expect("pull")
        .into_inner();
    assert_eq!(pulled.document, document, "pull returns the authored text");
}

// The catalog folds a label, and `resolve` keeps it as the document writes it.
#[tokio::test]
async fn resolved_doc_a_label_with_a_capital_gets_its_columns_and_its_target() {
    let (fx, _org_db) = synced_fixture().await;
    let document = scores_doc(&SCORE_VIEW, SCORE_QUERY, "Scores", synced_entry(&["note"]));

    apply_doc(&fx.service, ORG, &document)
        .await
        .expect("applies");

    let input = last_input(&fx);
    assert_eq!(input.synced["Scores"].columns.len(), 3);
}

#[tokio::test]
async fn resolved_doc_owners_come_from_the_row_when_the_catalog_is_ahead() {
    let (fx, org_db) = synced_fixture().await;
    let doc = |view: &[(&str, &str)], query: &str, own: &[&str]| {
        scores_doc(view, query, "scores", synced_entry(own))
    };
    let applied = apply_doc(&fx.service, ORG, &doc(&SCORE_VIEW, SCORE_QUERY, &["note"]))
        .await
        .expect("applies");
    org_db.set(Ok(live_table(applied_table(&applied, "scores"))));
    // Stops after the catalog has `memo` as the author's, and before the org database has it.
    fx.seam.set(Script::OrgDatabase);
    apply_doc(
        &fx.service,
        ORG,
        &doc(&SCORE_VIEW, SCORE_QUERY, &["note", "memo"]),
    )
    .await
    .expect_err("stops in step 5");
    fx.seam.set(Script::Ready);

    let with_memo = [SCORE_VIEW[0], SCORE_VIEW[1], ("memo", "text")];
    apply_doc(
        &fx.service,
        ORG,
        &doc(
            &with_memo,
            "select order_id as n, total, 'x' as memo from orders",
            &["note"],
        ),
    )
    .await
    .expect("no row owns `memo`, so the view may return it");
    let synced = pipeline_synced(&last_input(&fx))[0].clone();
    let refused = apply_doc(
        &fx.service,
        ORG,
        &doc(
            &[SCORE_VIEW[0], ("memo", "text")],
            "select order_id as n, 'x' as memo from orders",
            &["note", "total"],
        ),
    )
    .await
    .expect_err("the row owns `total`");

    assert_eq!(synced.refreshed, ["n", "total", "memo"]);
    assert_eq!(synced.own, ["note"]);
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(
        refused.message(),
        "synced table `scores`: column `total` is a pipeline column and stays one"
    );
}

#[tokio::test]
async fn resolved_doc_needs_the_org_database_only_where_a_synced_table_is_or_was() {
    let (fx, org_db) = synced_fixture().await;
    org_db.set(Err("org database read failed".to_owned()));
    let without = view_doc(&[PER_DAY]);
    let synced = scores_doc(&SCORE_VIEW, SCORE_QUERY, "scores", synced_entry(&["note"]));
    let dropped = scores_doc(
        &SCORE_VIEW,
        SCORE_QUERY,
        "scores",
        serde_json::json!({
            "kind": "operational", "key": ["n"], "columns": [
                {"name": "n", "type": "bigint", "nullable": false},
                {"name": "total", "type": "double precision"},
                {"name": "note", "type": "text"}
            ]
        }),
    );
    for _ in 0..2 {
        apply_doc(&fx.service, ORG, &without)
            .await
            .expect("a document without `from`");
    }
    assert_eq!(org_db.reads.load(Ordering::SeqCst), 0);

    let apply = apply_doc(&fx.service, ORG, &synced)
        .await
        .expect_err("apply");
    let pulled = fx
        .service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .expect("pull")
        .into_inner();
    let plan = plan_doc(&fx.service, &synced, Some(pulled.revision))
        .await
        .expect_err("plan");

    assert_eq!(apply.code(), Code::Unavailable);
    assert_eq!(plan.code(), Code::Unavailable);
    assert_eq!(pulled.document, without, "nothing was stored");

    org_db.set(Ok(Held::default()));
    apply_doc(&fx.service, ORG, &synced).await.expect("applies");
    org_db.set(Err("org database read failed".to_owned()));
    let removal = apply_doc(&fx.service, ORG, &dropped)
        .await
        .expect_err("the stored document has `from`");
    assert_eq!(removal.code(), Code::Unavailable);
}

// --- the refusals around a synced table (P12.48 ST9, ST12) -------------------

/// The table `scores` without `from`, with the columns that the synced one resolves to.
fn plain_scores() -> Value {
    serde_json::json!({
        "kind": "operational", "key": ["n"], "columns": [
            {"name": "n", "type": "bigint", "nullable": false},
            {"name": "total", "type": "double precision"},
            {"name": "note", "type": "text"}
        ]
    })
}

/// `per_day` over `orders`, the table `scores` as `entry` writes it, CDC on, and `extra` added.
fn read_scores(entry: &Value, extra: impl FnOnce(&mut Value)) -> String {
    let document = scores_doc(&SCORE_VIEW, SCORE_QUERY, "scores", entry.clone());
    let mut document: Value = serde_json::from_str(&document).expect("document");
    document["settings"] = serde_json::json!({"cdc": true});
    extra(&mut document);
    document.to_string()
}

/// The view `top` over `query`, in the pipeline `echo` with `refresh`.
fn add_top(document: &mut Value, query: &str, refresh: Value) {
    let view = serde_json::json!(
        {"name": "top", "columns": [{"name": "n", "type": "bigint"}], "query": query}
    );
    let pipeline = serde_json::json!({"name": "echo", "views": ["top"], "refresh": refresh});
    document["materialized_views"]
        .as_array_mut()
        .expect("views")
        .push(view);
    document["pipelines"]
        .as_array_mut()
        .expect("pipelines")
        .push(pipeline);
}

/// A synced table is refused with `message` in plan and in apply, and a plain one passes.
async fn assert_only_a_plain_table_is_read(extra: impl Fn(&mut Value), message: &str) {
    let (fx, _org_db) = synced_fixture().await;
    let synced = read_scores(&synced_entry(&["note"]), &extra);

    let apply = fx.apply(&synced).await.expect_err("apply");
    let plan = plan_doc(&fx.service, &synced, None).await.expect("plan");

    assert_eq!(apply.code(), Code::InvalidArgument);
    assert_eq!(apply.message(), message);
    let rows: Vec<(&str, &str)> = plan
        .changes
        .iter()
        .map(|row| (row.action.as_str(), row.detail.as_str()))
        .collect();
    assert_eq!(rows, [("refused", message)]);
    let written = fx.store.namespace(Namespace::Org(OrgId::new(ORG))).await;
    assert!(written.is_none(), "a refused apply wrote catalog state");
    fx.apply(&read_scores(&plain_scores(), &extra))
        .await
        .expect("the same on a plain table");
}

#[tokio::test]
async fn synced_refusal_a_view_cannot_read_a_synced_table() {
    assert_only_a_plain_table_is_read(
        |document| {
            add_top(
                document,
                "select n from scores",
                serde_json::json!({"every": "1h"}),
            );
        },
        "materialized view `top` cannot read synced table `scores`: synced tables have no lake \
         copy yet",
    )
    .await;
}

#[tokio::test]
async fn synced_refusal_a_pipeline_cannot_watch_a_synced_table() {
    assert_only_a_plain_table_is_read(
        |document| {
            add_top(
                document,
                "select order_id as n from orders",
                serde_json::json!({"on_change": ["scores"]}),
            );
        },
        "pipeline `echo` cannot watch synced table `scores`: synced tables have no lake copy yet",
    )
    .await;
}

#[tokio::test]
async fn synced_refusal_a_sink_cannot_export_a_synced_table() {
    let message =
        "sink `warehouse` cannot export synced table `scores`: synced tables have no lake copy yet";
    let export = |document: &mut Value| {
        let sinks: Value =
            serde_json::from_str(&format!("{{{}}}", warehouse(&["scores"]))).expect("sinks");
        document["sinks"] = sinks["sinks"].clone();
    };
    assert_only_a_plain_table_is_read(export, message).await;

    // Also with CDC off, and for a webhook: not the advice to turn CDC on.
    let (fx, _org_db) = synced_fixture().await;
    let cdc_off = read_scores(&synced_entry(&["note"]), |document| {
        export(document);
        document["settings"] = serde_json::json!({});
    });
    let webhook = read_scores(&synced_entry(&["note"]), |document| {
        document["sinks"] =
            serde_json::json!({"notify": {"type": "webhook", "exports": ["scores"]}});
    });

    let cdc_off = fx.apply(&cdc_off).await.expect_err("CDC off");
    let webhook = fx.apply(&webhook).await.expect_err("webhook");

    assert_eq!(cdc_off.message(), message);
    assert_eq!(
        webhook.message(),
        "sink `notify` cannot export synced table `scores`: synced tables have no lake copy yet"
    );
}

/// The views `base`, `mid` over it and `per_day` over that, `other_day` that no view reads, one
/// pipeline, and the table `scores` as `entry` writes it. `changed` names a view whose query
/// differs.
fn chain_doc(entry: &Value, changed: Option<&str>) -> String {
    let views = [
        ("base", "select order_id as n, total from orders"),
        ("mid", "select n, total from base"),
        ("per_day", "select n, total from mid"),
        ("other_day", "select order_id as n, total from orders"),
    ];
    let columns: Vec<Value> = SCORE_VIEW
        .iter()
        .map(|(name, ty)| serde_json::json!({"name": name, "type": ty}))
        .collect();
    let declared: Vec<Value> = views
        .iter()
        .map(|&(name, query)| {
            let filter = if changed == Some(name) {
                " where total > 0"
            } else {
                ""
            };
            serde_json::json!(
                {"name": name, "columns": columns, "query": format!("{query}{filter}")}
            )
        })
        .collect();
    let mut document: Value = serde_json::from_str(&view_doc(&[])).expect("document");
    document["materialized_views"] = Value::Array(declared);
    document["pipelines"] = serde_json::json!([{
        "name": "stats", "views": views.map(|(name, _)| name), "refresh": {"every": "1h"}
    }]);
    document["tables"]["scores"] = entry.clone();
    document.to_string()
}

/// A deploy key is refused `document` with a reason that holds `reason`, and nothing is stored.
async fn assert_deploy_refused(fx: &Fixture, document: &str, reason: &str) {
    let before = fx
        .service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .ok()
        .map(|reply| reply.into_inner().revision);

    let err = apply_with_deploy(&fx.service, ORG, document, true)
        .await
        .expect_err(reason);

    assert_eq!(err.code(), Code::PermissionDenied, "{}", err.message());
    assert!(
        err.message().starts_with(stair_wire::DEPLOY_REFUSED_PREFIX),
        "{}",
        err.message()
    );
    assert!(err.message().contains(reason), "{}", err.message());
    assert!(
        err.message().ends_with("an org admin applies this change"),
        "{}",
        err.message()
    );
    let after = fx
        .service
        .get_org_document(Request::new(GetOrgDocumentRequest {
            org_id: ORG.to_owned(),
        }))
        .await
        .ok()
        .map(|reply| reply.into_inner().revision);
    assert_eq!(after, before, "a refused apply stored a document");
}

#[tokio::test]
async fn synced_refusal_a_deploy_key_cannot_add_change_or_remove_from() {
    let (fx, _org_db) = synced_fixture().await;
    let synced = synced_entry(&["note"]);
    let mut moved = synced.clone();
    moved["from"] = Value::from("other_day");
    let added = chain_doc(&synced, None);

    // Also on the first document of an org, which has nothing to compare with.
    assert_deploy_refused(
        &fx,
        &added,
        "table `scores` starts to show materialized view `per_day`",
    )
    .await;

    let changes = [
        (
            added.clone(),
            "table `scores` starts to show materialized view `per_day`",
        ),
        (
            chain_doc(&moved, None),
            "table `scores` changes from materialized view `per_day` to `other_day`",
        ),
        (
            chain_doc(&plain_scores(), None),
            "table `scores` stops showing materialized view `other_day`",
        ),
    ];
    fx.apply(&chain_doc(&plain_scores(), None))
        .await
        .expect("the plain table");
    for (document, reason) in changes {
        assert_deploy_refused(&fx, &document, reason).await;
        fx.apply(&document).await.expect("an admin applies it");
    }

    // A retirement removes `from` too.
    let applied = fx.apply(&added).await.expect("synced again");
    let mut retired: Value = serde_json::from_str(&added).expect("document");
    retired["tables"]
        .as_object_mut()
        .expect("tables")
        .remove("scores");
    retired["retire"] = serde_json::json!([
        {"label": "scores", "table_id": applied_table(&applied, "scores").0.to_string()}
    ]);
    let retired = retired.to_string();
    assert_deploy_refused(
        &fx,
        &retired,
        "table `scores` stops showing materialized view `per_day`",
    )
    .await;
    fx.apply(&retired).await.expect("an admin retires it");
}

#[tokio::test]
async fn synced_refusal_a_deploy_key_cannot_change_a_view_that_feeds_a_synced_table() {
    let (fx, _org_db) = synced_fixture().await;
    let synced = synced_entry(&["note"]);
    fx.apply(&chain_doc(&synced, None)).await.expect("declares");

    for view in ["base", "mid", "per_day"] {
        let changed = chain_doc(&synced, Some(view));
        let reason = format!(
            "materialized-view `{view}`: a deploy key cannot change materialized view `{view}`, \
             which feeds synced table `scores`"
        );
        assert_deploy_refused(&fx, &changed, &reason).await;
    }
    let changed = chain_doc(&synced, Some("base"));
    let base = stored_revision(&fx).await;
    let plan = plan_with_deploy(&fx.service, &changed, Some(base), true)
        .await
        .expect("plans");
    let refused: Vec<(&str, &str)> = plan
        .changes
        .iter()
        .filter(|row| row.action == "refused")
        .map(|row| (row.kind.as_str(), row.name.as_str()))
        .collect();
    assert_eq!(refused, [("materialized-view", "base")]);

    apply_with_deploy(&fx.service, ORG, &chain_doc(&synced, None), true)
        .await
        .expect("a deploy key may send what is stored");
    apply_with_deploy(
        &fx.service,
        ORG,
        &chain_doc(&synced, Some("other_day")),
        true,
    )
    .await
    .expect("a deploy key may change a view that feeds nothing");
    fx.apply(&changed).await.expect("an admin applies");
}

// D8 holds a granted view to its query too: each reason has its row.
#[tokio::test]
async fn synced_refusal_a_granted_view_that_feeds_is_refused_for_both_reasons() {
    let (fx, _org_db) = synced_fixture().await;
    let synced = synced_entry(&["note"]);
    fx.apply(&chain_doc(&synced, None)).await.expect("declares");
    grant_on_view(&fx, "mid", "group:readers");
    let changed = chain_doc(&synced, Some("base"));

    assert_deploy_refused(
        &fx,
        &changed,
        "materialized view `mid`, granted beyond the app's runtime principal, reads it",
    )
    .await;
    assert_deploy_refused(&fx, &changed, "which feeds synced table `scores`").await;
}

#[tokio::test]
async fn synced_refusal_a_deploy_key_is_compared_with_the_catalogs_document() {
    let (fx, _org_db) = synced_fixture().await;
    let older = chain_doc(&plain_scores(), None);
    let stopped = chain_doc(&synced_entry(&["note"]), None);
    fx.apply(&older).await.expect("the plain table");
    fx.seam.set(Script::OrgDatabase);
    fx.apply(&stopped).await.expect_err("stops in step 5");
    fx.seam.set(Script::Ready);

    assert_deploy_refused(&fx, &older, "table `scores` stops showing").await;
    apply_with_deploy(&fx.service, ORG, &stopped, true)
        .await
        .expect("the document that the admin's apply left");
}

// --- synced tables in an apply (P12.48 E1, E2) -------------------------------

mod synced_apply {
    use stair_bridge::synced::{self, Compare, Stage, SyncValue, synced_rows};
    use stair_bridge::{PgSession, WriteError};

    use super::*;
    use crate::cdc::CdcReconciler;
    use crate::provision::stop_at::{self, Point};

    /// The service over `fx` with the changes of `set` to the faked wave.
    fn with_wave(fx: &mut Fixture, set: impl FnOnce(&mut LakeWave)) {
        let mut wave = wave(&fx.sql, &fx.store, &fx.seam);
        wave.lake_engine = true;
        wave.held = Box::new(|_org, _tables| Box::pin(async { Ok(Held::default()) }));
        set(&mut wave);
        fx.service = fx.service.clone().with_lake_wave(wave);
    }

    fn synced_doc(own: &[&str]) -> String {
        scores_doc(&SCORE_VIEW, SCORE_QUERY, "scores", synced_entry(own))
    }

    #[tokio::test]
    async fn synced_apply_gives_step5_the_shape_and_settles_after_the_rows() {
        let mut fx = lake_with_records().await;
        let shapes = Arc::new(Mutex::new(Vec::new()));
        let order = Arc::new(Mutex::new(Vec::new()));
        let (seen, scheduled, settled) = (shapes.clone(), order.clone(), order.clone());
        with_wave(&mut fx, |wave| {
            wave.provision = Box::new(move |plan, _until, run| {
                let seen = seen.clone();
                Box::pin(async move {
                    for table in &plan.tables {
                        let outcome = match &table.kind {
                            DeclaredKind::Operational {
                                relation,
                                synced: Some(shape),
                                ..
                            } => {
                                seen.lock().unwrap().push(shape.clone());
                                TableOutcome::OperationalReady {
                                    relation: relation.clone(),
                                    synced: true,
                                }
                            }
                            _ => ready(table),
                        };
                        run.table_done(table, &outcome)
                            .await
                            .map_err(|_| OrgFailure::Publish)?;
                    }
                    Ok(())
                })
            });
            wave.schedules = Box::new(move |_org, _input, _until| {
                scheduled.lock().unwrap().push("rows");
                Box::pin(async { Ok(()) })
            });
            wave.settle = Box::new(move |_plan, _until, _taken| {
                settled.lock().unwrap().push("settle");
                Box::pin(async { Ok(()) })
            });
        });

        fx.apply(&synced_doc(&["note"])).await.expect("applies");
        let doc = fx.doc().await;

        assert_eq!(*order.lock().unwrap(), ["rows", "settle"]);
        let shapes = shapes.lock().unwrap();
        let columns: Vec<(&str, Owner, bool)> = shapes[0]
            .columns
            .iter()
            .map(|column| (column.name.as_str(), column.owner, column.returned))
            .collect();
        assert_eq!(
            columns,
            [
                ("n", Owner::Key, true),
                ("total", Owner::Pipeline, true),
                ("note", Owner::Own, false),
            ]
        );
        let [spec] = operational_specs(&doc)[..] else {
            panic!("one Operational spec");
        };
        assert!(
            matches!(spec.body, TaskSpec::Operational { synced: true, .. }),
            "{:?}",
            spec.body
        );
    }

    #[tokio::test]
    async fn synced_apply_keeps_a_table_with_from_out_of_cdc() {
        let mut fx = Fixture::with_cdc().await;
        let records = Arc::clone(&fx.sql) as Arc<dyn stair_catalog::OrgRecords>;
        fx.service = fx.service.clone().with_records(records);
        with_wave(&mut fx, |wave| wave.pg_log = true);
        let mut document: Value = serde_json::from_str(&synced_doc(&["note"])).expect("document");
        document["settings"] = serde_json::json!({"cdc": true});
        document["tables"]["accounts"] = serde_json::json!({
            "kind": "operational", "key": ["id"],
            "columns": [{"name": "id", "type": "bigint", "nullable": false}]
        });

        let applied = fx.apply(&document.to_string()).await.expect("applies");

        let doc = fx.doc().await;
        let (_, config) = crate::cdc::cdc_of(&doc).expect("a Cdc spec");
        let relayed: Vec<[u8; 16]> = config.tables.iter().map(|table| table.table_id.0).collect();
        let accounts = applied_table(&applied, "accounts");
        assert_eq!(relayed, [accounts.0.into_bytes()]);
    }

    #[tokio::test]
    async fn synced_apply_answers_why_a_table_is_not_ready_and_who_holds_one() {
        let mut fx = lake_with_records().await;
        let held = Arc::new(AtomicBool::new(true));
        let is_held = Arc::clone(&held);
        with_wave(&mut fx, |wave| {
            wave.provision = Box::new(move |plan, _until, _run| {
                let relation = plan.tables.iter().find_map(|table| match &table.kind {
                    DeclaredKind::Operational { relation, .. } => Some(relation.table.clone()),
                    DeclaredKind::Lake { .. } => None,
                });
                // A run with no table only prepares the org database.
                let failure = relation.map(|relation| {
                    if is_held.load(Ordering::SeqCst) {
                        OrgFailure::Busy {
                            relation: relation.as_str().to_owned(),
                        }
                    } else {
                        OrgFailure::NotReady {
                            table: "scores".to_owned(),
                            condition: "it has a lake copy".to_owned(),
                        }
                    }
                });
                Box::pin(async move { failure.map_or(Ok(()), Err) })
            });
            wave.refreshing = Box::new(|_org, table| {
                Box::pin(async move { (table == "scores").then(|| "stats".to_owned()) })
            });
        });

        let busy = fx.apply(&synced_doc(&["note"])).await.expect_err("held");
        held.store(false, Ordering::SeqCst);
        let refused = fx
            .apply(&synced_doc(&["note"]))
            .await
            .expect_err("not ready");

        assert_eq!(busy.code(), Code::DeadlineExceeded, "{busy:?}");
        // The stored text is ahead of the org database, so the revision follows each answer.
        let starts = |status: &Status, text: &str| {
            let rest = status.message().strip_prefix(text);
            assert!(
                rest.is_some_and(|rest| rest.starts_with("; stored revision=")),
                "{status:?}"
            );
        };
        starts(
            &busy,
            "`scores` is being refreshed by pipeline `stats`; send the same document again",
        );
        assert_eq!(refused.code(), Code::FailedPrecondition);
        starts(
            &refused,
            "`scores` is not ready to be synced: it has a lake copy; nothing changed, send the \
             same document again",
        );
    }

    // --- over a real org database --------------------------------------------

    /// Where an apply stops, in the order of E1 and E2.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Stop {
        /// The catalog holds the document, and the org database is untouched.
        Step5,
        /// The store and its triggers are there, and no row is marked.
        Marking,
        /// Step 5 is done.
        Provisioned,
        Functions,
        /// The document row and the sync rows are the new document's.
        Rows,
        /// A removed `from`: the triggers, the store and the row of one table are gone.
        TakingDown,
        Settled,
    }

    type Armed = Arc<Mutex<Option<Stop>>>;

    fn stop_here(armed: &Armed, stop: Stop) -> Result<(), OrgFailure> {
        if *armed.lock().unwrap() == Some(stop) {
            return Err(OrgFailure::Deadline);
        }
        Ok(())
    }

    fn env(name: &str) -> String {
        std::env::var(name).unwrap_or_else(|_| panic!("blocked: {name} is not set"))
    }

    fn org_admin(catalog: &Arc<SqlJobSpecStore>) -> crate::config::OrgDbAdmin {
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
        crate::config::OrgDbAdmin {
            host: env("STAIR_ORG_PG_HOST"),
            port: env("STAIR_ORG_PG_PORT").parse().expect("port"),
            user: env("STAIR_ORG_PG_USER"),
            password: stair_bridge::SecretName::parse(&env("STAIR_ORG_PG_PASSWORD_SECRET"))
                .expect("secret name"),
            ssl_mode: stair_bridge::SslMode::Disabled,
            maintenance_database: "postgres".into(),
            password_mode: crate::config::PasswordMode::Verifier,
            lead: None,
            deployment: crate::Deployment::Cloud,
            credentials: Some(crate::credentials::Credentials::new(
                Arc::clone(catalog) as Arc<dyn stair_catalog::CredentialStore>,
                Arc::new(sealer),
            )),
            install: Arc::new(crate::NoInstallHook),
        }
    }

    async fn superuser(database: Option<&str>) -> PgSession {
        let mut config = PgConfig::from_url(&env("STAIR_ORG_PG_SETUP_URL")).expect("setup url");
        if let Some(database) = database {
            database.clone_into(&mut config.database);
        }
        config.connect().await.expect("setup session")
    }

    async fn execute(session: &mut PgSession, sql: &str) {
        if let Err(err) = session.execute(sql).await {
            panic!("{sql}: {err} {}", err.sqlstate());
        }
    }

    async fn lines(session: &mut PgSession, sql: &str) -> Vec<String> {
        session
            .query_rows_text(sql)
            .await
            .unwrap_or_else(|err| panic!("{sql}: {}", err.sqlstate()))
            .into_iter()
            .map(|cells| {
                let cells: Vec<String> = cells.into_iter().map(Option::unwrap_or_default).collect();
                cells.join("|")
            })
            .collect()
    }

    /// A service over the real org database, with one org of its own.
    struct Live {
        fx: Fixture,
        org: String,
        admin: crate::config::OrgDbAdmin,
        database: String,
        roles: stair_bridge::provision::OrgRoles,
        armed: Armed,
        /// The Batch input of each apply that reached the sync rows.
        inputs: Arc<Mutex<Vec<BatchInput>>>,
        /// The relation and the store of `scores`, once an apply has answered.
        table: Option<TableId>,
    }

    impl Live {
        async fn new() -> Live {
            Live::build(false).await
        }

        /// With `cdc`, the deployment runs CDC, over the real org database and no Lakekeeper.
        async fn build(cdc: bool) -> Live {
            Live::over(cdc, |_, _| {}).await
        }

        /// [`Live::build`] with the changes of `change` to its wave.
        async fn over(
            cdc: bool,
            change: impl FnOnce(&mut LakeWave, &crate::config::OrgDbAdmin),
        ) -> Live {
            static NEXT: AtomicU32 = AtomicU32::new(0);
            let org = format!(
                "sa{}x{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::SeqCst)
            );
            let mut fx = lake_with_records().await;
            let admin = org_admin(&fx.sql);
            let id = OrgId::new(org.clone());
            let armed = Armed::default();
            let inputs = Arc::new(Mutex::new(Vec::new()));
            let mut wave = wave(&fx.sql, &fx.store, &fx.seam);
            wave.lake_engine = true;
            wave.pg_user.clone_from(&admin.user);
            wave.topics.log = stair_bridge::LakeLogKind::Pg;
            wave.pg_log = cdc;
            let (pg, stop) = (admin.clone(), armed.clone());
            wave.provision = Box::new(move |plan, until, run| {
                let (pg, stop) = (pg.clone(), stop.clone());
                Box::pin(async move {
                    stop_here(&stop, Stop::Step5)?;
                    let log = PgProvision::new(org_pg_config(&pg, &plan.org)?);
                    apply_org(plan, &pg, &log, false, until, run).await?;
                    stop_here(&stop, Stop::Provisioned)
                })
            });
            let (pg, stop) = (admin.clone(), armed.clone());
            wave.functions = Box::new(move |plan, until| {
                let (pg, stop) = (pg.clone(), stop.clone());
                Box::pin(async move {
                    apply_functions(plan, &pg, until).await?;
                    stop_here(&stop, Stop::Functions)
                })
            });
            let (pg, stop, seen) = (admin.clone(), armed.clone(), inputs.clone());
            wave.schedules = Box::new(move |org, input, until| {
                let (pg, stop) = (pg.clone(), stop.clone());
                seen.lock().unwrap().push(input.clone());
                Box::pin(async move {
                    apply_schedules(&pg, org, input, until).await?;
                    stop_here(&stop, Stop::Rows)
                })
            });
            let pg = admin.clone();
            wave.held = Box::new(move |org, tables| {
                let (pg, org) = (pg.clone(), org.clone());
                Box::pin(async move { read_held(&pg, &org, &tables).await })
            });
            let pg = admin.clone();
            wave.stores = Box::new(move |org, asks| {
                let (pg, org) = (pg.clone(), org.clone());
                Box::pin(async move { read_stores(&pg, &org, &asks).await })
            });
            let (pg, stop) = (admin.clone(), armed.clone());
            wave.settle = Box::new(move |plan, until, taken| {
                let (pg, stop) = (pg.clone(), stop.clone());
                Box::pin(async move {
                    settle_synced(&pg, plan, until, taken).await?;
                    stop_here(&stop, Stop::Settled)
                })
            });
            let pg = admin.clone();
            wave.refreshing = Box::new(move |org, table| {
                let (pg, org) = (pg.clone(), org.clone());
                Box::pin(async move { refreshing_pipeline(&pg, &org, &table).await })
            });
            let pg = admin.clone();
            wave.give_back = Box::new(move |ask| {
                let (pg, ask) = (pg.clone(), ask.clone());
                Box::pin(async move { give_back_once(&pg, &ask).await })
            });
            let pg = admin.clone();
            wave.cut = Box::new(move |org, table| {
                let pg = pg.clone();
                Box::pin(async move { retire_binding(&pg, org, table).await })
            });
            let pg = admin.clone();
            wave.purge = Box::new(move |org, table| {
                let pg = pg.clone();
                Box::pin(async move { purge_binding(&pg, org, table).await })
            });
            change(&mut wave, &admin);
            fx.service = fx.service.clone().with_lake_wave(wave);
            Live {
                database: org_database(&id),
                roles: org_roles(&id, &admin.user),
                admin,
                fx,
                org,
                armed,
                inputs,
                table: None,
            }
        }

        async fn send(&self, document: &str) -> Result<ApplyOrgDocumentResponse, Status> {
            send(
                self.fx.service.clone(),
                self.org.clone(),
                document.to_owned(),
            )
            .await
        }

        async fn apply(&mut self, document: &str) {
            let reply = self
                .send(document)
                .await
                .unwrap_or_else(|status| panic!("apply: {status:?}"));
            self.table = Some(applied_table(&reply, "scores"));
        }

        /// Sends `document` and stops it at `stop`.
        async fn stopped(&self, stop: Stop, document: &str) {
            let point = match stop {
                Stop::Marking => Some(Point::Prepared),
                Stop::TakingDown => Some(Point::TakenDown),
                _ => None,
            };
            match point {
                Some(point) => stop_at::arm(&self.database, point),
                None => *self.armed.lock().unwrap() = Some(stop),
            }
            self.send(document).await.expect_err("stops");
            *self.armed.lock().unwrap() = None;
            if let Some(point) = point {
                assert!(
                    !stop_at::hit(&self.database, point),
                    "never got to {stop:?}"
                );
            }
        }

        fn input(&self) -> BatchInput {
            self.inputs
                .lock()
                .unwrap()
                .last()
                .expect("an input")
                .clone()
        }

        fn id(&self) -> String {
            self.table.expect("a table").0.simple().to_string()
        }

        fn relation(&self) -> String {
            format!("public.t_{}", self.id())
        }

        fn store(&self) -> String {
            format!("stair_sync.t_{}", self.id())
        }

        async fn session(&self) -> PgSession {
            superuser(Some(&self.database)).await
        }

        async fn lines(&self, sql: &str) -> Vec<String> {
            let mut session = self.session().await;
            let lines = lines(&mut session, sql).await;
            session.close().await;
            lines
        }

        async fn run(&self, sql: &str) {
            let mut session = self.session().await;
            execute(&mut session, sql).await;
            session.close().await;
        }

        /// What an app writes, as the Table API's role.
        async fn app(&self, sql: &str) {
            let mut session = self.session().await;
            execute(&mut session, &format!("SET ROLE {}", self.roles.table_api)).await;
            let relation = format!(" {} ", self.relation());
            execute(&mut session, &sql.replace(" T ", &relation)).await;
            session.close().await;
        }

        /// `n|total|score|note` of every row, by key.
        async fn rows(&self) -> Vec<String> {
            self.lines(&format!(
                "SELECT n, to_jsonb(t)->>'total', to_jsonb(t)->>'score', to_jsonb(t)->>'note' \
                 FROM {} t ORDER BY n",
                self.relation()
            ))
            .await
        }

        /// A writer's session, with the sync of `input` done and not committed: the view holds
        /// `rows`, each a key and the value of every column that it returns. `None` when the
        /// document of `input` is not the current one, so a task of it writes nothing.
        async fn merge(&self, input: &BatchInput, rows: &[(i64, f64)]) -> Option<PgSession> {
            self.try_merge(input, rows).await.expect("merge")
        }

        async fn try_merge(
            &self,
            input: &BatchInput,
            rows: &[(i64, f64)],
        ) -> Result<Option<PgSession>, WriteError> {
            let synced = pipeline_synced(input)
                .iter()
                .find(|table| table.table == "scores")
                .expect("scores");
            let shape = sync_shape(synced, &input.synced["scores"]).expect("shape");
            let returned = shape
                .columns
                .iter()
                .filter(|column| column.returned && column.owner != Owner::Key)
                .count();
            let rows: Vec<Vec<SyncValue>> = rows
                .iter()
                .map(|&(n, value)| {
                    std::iter::once(SyncValue::BigInt(n))
                        .chain(std::iter::repeat_n(SyncValue::Double(value), returned))
                        .collect()
                })
                .collect();
            let mut writer = self.session().await;
            execute(&mut writer, &format!("SET ROLE {}", self.roles.writer)).await;
            writer.begin().await?;
            let mut stage = Stage::open(&mut writer, &shape).await?;
            stage.rows(&rows).await?;
            stage.close().await?;
            if !schedule::hold_document(&mut writer, &input.document).await? {
                writer.close().await;
                return Ok(None);
            }
            synced::merge(&mut writer, &shape, Compare::Full, 1).await?;
            Ok(Some(writer))
        }

        async fn sync(&self, input: &BatchInput, rows: &[(i64, f64)]) -> bool {
            let Some(mut writer) = self.merge(input, rows).await else {
                return false;
            };
            writer.commit().await.expect("commit");
            writer.close().await;
            true
        }

        /// The table is synced: a live row with these owners, the store, a trigger for each
        /// way an app can write, and the writer's rights.
        async fn is_synced(&self, owners: &[(&str, Owner)]) {
            let mut session = self.session().await;
            let mut rows = synced_rows(&mut session).await.expect("rows");
            session.close().await;
            let id = *self.table.expect("a table").0.as_bytes();
            let row = rows.remove(&id).expect("a row");
            assert_eq!(row.phase, Phase::Live);
            let mut held: Vec<(&str, Owner)> = row
                .columns
                .iter()
                .map(|column| (column.name.as_str(), column.owner))
                .collect();
            held.sort_by_key(|(name, _)| *name);
            let mut owners = owners.to_vec();
            owners.sort_by_key(|(name, _)| *name);
            assert_eq!(held, owners);
            let pipeline = owners
                .iter()
                .filter(|(_, owner)| *owner == Owner::Pipeline)
                .count();
            assert_eq!(
                self.protection().await,
                [format!("{}|true|true", 3 + pipeline)]
            );
        }

        /// The table is a plain one: nothing of a sync is left on it.
        async fn is_plain(&self) {
            assert_eq!(self.protection().await, ["0|false|false"]);
            let exists = self
                .lines("SELECT to_regclass('stair_sync.synced_table') IS NOT NULL")
                .await;
            if exists == ["t"] {
                let id = self.id();
                assert_eq!(
                    self.lines(&format!(
                        "SELECT count(*) FROM stair_sync.synced_table \
                         WHERE table_id = decode('{id}', 'hex')"
                    ))
                    .await,
                    ["0"]
                );
            }
        }

        /// `triggers|store|writer may insert`.
        async fn protection(&self) -> Vec<String> {
            let (relation, store, writer) = (self.relation(), self.store(), &self.roles.writer);
            self.lines(&format!(
                "SELECT (SELECT count(*) FROM pg_trigger WHERE tgrelid = '{relation}'::regclass \
                   AND tgname LIKE 'stair\\_sync\\_%' AND tgenabled = 'O'), \
                 (to_regclass('{store}') IS NOT NULL)::text, \
                 has_table_privilege('{writer}', '{relation}', 'INSERT')::text"
            ))
            .await
        }

        async fn drop(self) {
            let mut su = superuser(None).await;
            let drop = format!("DROP DATABASE IF EXISTS {} WITH (FORCE)", self.database);
            execute(&mut su, &drop).await;
            for role in [&self.roles.writer, &self.roles.table_api] {
                execute(&mut su, &format!("DROP ROLE IF EXISTS {role}")).await;
            }
            su.close().await;
        }
    }

    /// As an org admin: a deploy key may not change what fills a synced table (ST9), nor
    /// `settings`.
    async fn send(
        service: StairOrgService,
        org: String,
        document: String,
    ) -> Result<ApplyOrgDocumentResponse, Status> {
        let base_revision = service
            .get_org_document(Request::new(GetOrgDocumentRequest {
                org_id: org.clone(),
            }))
            .await
            .ok()
            .map(|reply| reply.into_inner().revision);
        let mut request = Request::new(ApplyOrgDocumentRequest {
            org_id: org,
            document,
            by: BY.to_owned(),
            base_revision,
            deploy: false,
            source_destination: false,
            deploy_id: String::new(),
        });
        request.set_timeout(Duration::from_secs(60));
        service
            .apply_org_document(request)
            .await
            .map(Response::into_inner)
    }

    // --- the documents -------------------------------------------------------

    const OWNERS: [(&str, Owner); 3] = [
        ("n", Owner::Key),
        ("total", Owner::Pipeline),
        ("note", Owner::Own),
    ];

    fn columns(columns: &[(&str, &str)]) -> Vec<Value> {
        columns
            .iter()
            .map(|(name, ty)| serde_json::json!({"name": name, "type": ty}))
            .collect()
    }

    /// `scores` as a plain table that an app writes, with `more` columns.
    fn plain_doc(more: &[(&str, &str)]) -> String {
        let mut all = vec![serde_json::json!({"name": "n", "type": "bigint", "nullable": false})];
        all.extend(columns(&[("total", "double precision"), ("note", "text")]));
        all.extend(columns(more));
        scores_doc(
            &SCORE_VIEW,
            SCORE_QUERY,
            "scores",
            serde_json::json!({"kind": "operational", "key": ["n"], "columns": all}),
        )
    }

    /// The view returns `score` in place of `total`, and the table lists `own`; with `moves`
    /// the document gives the edits of `total` to `score`.
    fn score_doc(own: &[&str], moves: bool) -> String {
        let own: Vec<(&str, &str)> = own.iter().map(|&name| (name, "text")).collect();
        let mut entry = serde_json::json!({
            "kind": "operational", "from": "per_day", "key": ["n"], "columns": columns(&own)
        });
        if moves {
            entry["moveEdits"] = serde_json::json!({"total": "score"});
        }
        scores_doc(
            &[("n", "bigint"), ("score", "double precision")],
            "select order_id as n, total as score from orders",
            "scores",
            entry,
        )
    }

    const MOVED: [(&str, Owner); 4] = [
        ("n", Owner::Key),
        ("total", Owner::Pipeline),
        ("score", Owner::Pipeline),
        ("note", Owner::Own),
    ];

    // --- an apply stopped after each step, and the document after it ----------

    /// What the table is after a document.
    #[derive(Clone, Copy)]
    enum Then {
        Plain,
        Synced(&'static [(&'static str, Owner)]),
    }

    /// One change of the document, and the two other documents that can follow a stop.
    struct Change {
        /// Applied before the change; an app and a sync write after each.
        from: Vec<String>,
        to: (String, Then),
        older: (String, Then),
        other: (String, Then),
        stops: &'static [Stop],
        /// From these stops on, the row holds an own column that the older document leaves
        /// out, so that document is refused.
        older_refused: &'static [Stop],
    }

    #[derive(Debug, Clone, Copy)]
    enum Follow {
        Same,
        Older,
        Other,
    }

    /// Writes of an app that no later step may lose: a row of its own, and an edit of a row
    /// that a sync made, when the table is synced by then.
    async fn writes(live: &Live, key: i64) {
        live.app(&format!(
            "INSERT INTO T (n, note) VALUES ({key}, 'app{key}')"
        ))
        .await;
    }

    /// Stops `change` after each of its steps, and follows it with each of the three
    /// documents. After each: the owners are the document's, no row that an app made or
    /// edited lost its value, and a task of an older document writes nothing.
    async fn stopped_and_followed(change: Change) {
        for &stop in change.stops {
            for follow in [Follow::Same, Follow::Older, Follow::Other] {
                eprintln!("stop {stop:?}, then {follow:?}");
                let mut live = Live::new().await;
                let mut before = None;
                for (step, document) in change.from.iter().enumerate() {
                    live.apply(document).await;
                    if step == 0 {
                        writes(&live, 1).await;
                        live.app("UPDATE T SET total = 1.5 WHERE n = 1").await;
                    }
                    if !document.contains("\"from\"") {
                        continue;
                    }
                    let input = live.input();
                    assert!(live.sync(&input, &[(5, 50.5)]).await);
                    // The edit of a row that the sync made: `total`, or `score` later.
                    if step == 1 {
                        live.app("UPDATE T SET total = 55.5 WHERE n = 5").await;
                    }
                    before = Some(input);
                }

                live.stopped(stop, &change.to.0).await;
                writes(&live, 2).await;
                let (document, then) = match follow {
                    Follow::Same => &change.to,
                    Follow::Older => &change.older,
                    Follow::Other => &change.other,
                };
                let reached_rows = live.inputs.lock().unwrap().len() > change.from.len()
                    && matches!(stop, Stop::Rows | Stop::TakingDown | Stop::Settled);
                if let Some(old) = &before {
                    // It writes while its document is the current one, and not after.
                    let rows = [(5, 50.5), (6, 60.5)];
                    assert_eq!(live.sync(old, &rows).await, !reached_rows, "{stop:?}");
                }
                let mut then = *then;
                if matches!(follow, Follow::Older) && change.older_refused.contains(&stop) {
                    let status = live.send(document).await.expect_err("refused");
                    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
                    // Nothing is lost by it: the stopped document still goes through.
                    then = change.to.1;
                    live.apply(&change.to.0).await;
                } else {
                    live.apply(document).await;
                }
                writes(&live, 3).await;

                let edited = before.is_some();
                match then {
                    Then::Plain => live.is_plain().await,
                    Then::Synced(owners) => {
                        live.is_synced(owners).await;
                        let view = [(1, 100.5), (2, 200.5), (3, 300.5), (5, 500.5), (7, 70.5)];
                        assert!(live.sync(&live.input(), &view).await);
                    }
                }
                let rows = live.rows().await;
                for app in [1, 2, 3] {
                    let row = rows
                        .iter()
                        .find(|row| row.starts_with(&format!("{app}|")))
                        .unwrap_or_else(|| panic!("row {app} is gone: {rows:?}"));
                    assert!(row.ends_with(&format!("|app{app}")), "{rows:?}");
                }
                assert!(rows[0].starts_with("1|1.5||"), "{rows:?}");
                if edited {
                    // A document with `moveEdits` shows the edit of `total` in `score` too.
                    let moved = document.contains("moveEdits");
                    let edit = if moved { "5|55.5|55.5|" } else { "5|55.5|" };
                    assert!(
                        rows.iter().any(|row| row.starts_with(edit)),
                        "the edit is lost: {rows:?}"
                    );
                }
                if matches!(then, Then::Synced(_)) {
                    assert!(
                        rows.iter().any(|row| row.starts_with("7|")),
                        "the sync did not write: {rows:?}"
                    );
                }
                live.drop().await;
            }
        }
    }

    const E1: [Stop; 4] = [Stop::Step5, Stop::Provisioned, Stop::Functions, Stop::Rows];

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_apply_a_table_gets_from_and_stops_after_each_step() {
        stopped_and_followed(Change {
            from: vec![plain_doc(&[])],
            to: (synced_doc(&["note"]), Then::Synced(&OWNERS)),
            older: (plain_doc(&[]), Then::Plain),
            older_refused: &[],
            other: (
                synced_doc(&["note", "memo"]),
                Then::Synced(&[
                    ("n", Owner::Key),
                    ("total", Owner::Pipeline),
                    ("note", Owner::Own),
                    ("memo", Owner::Own),
                ]),
            ),
            stops: &[
                Stop::Step5,
                Stop::Marking,
                Stop::Provisioned,
                Stop::Functions,
                Stop::Rows,
            ],
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_apply_columns_change_and_stop_after_each_step() {
        // A new view column, a new own column and a view column that the view stops.
        stopped_and_followed(Change {
            from: vec![plain_doc(&[]), synced_doc(&["note"])],
            to: (
                score_doc(&["note", "memo"], false),
                Then::Synced(&[
                    ("n", Owner::Key),
                    ("total", Owner::Pipeline),
                    ("score", Owner::Pipeline),
                    ("note", Owner::Own),
                    ("memo", Owner::Own),
                ]),
            ),
            // Stopped before the org database had them, the two new columns are only the
            // catalog's: they hold no value, and are pipeline columns that stopped.
            older: (
                synced_doc(&["note"]),
                Then::Synced(&[
                    ("n", Owner::Key),
                    ("total", Owner::Pipeline),
                    ("score", Owner::Pipeline),
                    ("note", Owner::Own),
                    ("memo", Owner::Pipeline),
                ]),
            ),
            older_refused: &[Stop::Provisioned, Stop::Functions, Stop::Rows],
            other: (
                score_doc(&["note", "memo", "more"], false),
                Then::Synced(&[
                    ("n", Owner::Key),
                    ("total", Owner::Pipeline),
                    ("score", Owner::Pipeline),
                    ("note", Owner::Own),
                    ("memo", Owner::Own),
                    ("more", Owner::Own),
                ]),
            ),
            stops: &E1,
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_apply_move_edits_later_stops_after_each_step() {
        stopped_and_followed(Change {
            from: vec![
                plain_doc(&[]),
                synced_doc(&["note"]),
                score_doc(&["note"], false),
            ],
            to: (score_doc(&["note"], true), Then::Synced(&MOVED)),
            older: (score_doc(&["note"], false), Then::Synced(&MOVED)),
            older_refused: &[],
            other: (
                score_doc(&["note", "memo"], true),
                Then::Synced(&[
                    ("n", Owner::Key),
                    ("total", Owner::Pipeline),
                    ("score", Owner::Pipeline),
                    ("note", Owner::Own),
                    ("memo", Owner::Own),
                ]),
            ),
            stops: &E1,
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_apply_removes_from_stops_after_each_step_and_adds_it_again() {
        stopped_and_followed(Change {
            from: vec![plain_doc(&[]), synced_doc(&["note"])],
            to: (plain_doc(&[]), Then::Plain),
            older: (synced_doc(&["note"]), Then::Synced(&OWNERS)),
            older_refused: &[],
            other: (plain_doc(&[("memo", "text")]), Then::Plain),
            stops: &[
                Stop::Step5,
                Stop::Provisioned,
                Stop::Functions,
                Stop::Rows,
                Stop::TakingDown,
                Stop::Settled,
            ],
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_apply_a_new_table_then_move_edits_and_removal_during_a_merge() {
        let mut live = Live::new().await;
        live.apply(&synced_doc(&["note"])).await;
        live.is_synced(&OWNERS).await;
        assert!(live.sync(&live.input(), &[(1, 10.5), (2, 20.5)]).await);
        live.app("UPDATE T SET total = 111.5 WHERE n = 1").await;

        // In the same deploy that stops `total`.
        live.apply(&score_doc(&["note"], true)).await;
        live.is_synced(&MOVED).await;
        assert!(live.sync(&live.input(), &[(1, 30.5), (2, 40.5)]).await);
        assert_eq!(live.rows().await, ["1|111.5|111.5|", "2|20.5|40.5|"]);

        // The pipeline that a busy table's error names is the one with a working run.
        let id = OrgId::new(live.org.clone());
        let refreshing = async || refreshing_pipeline(&live.admin, &id, "scores").await;
        assert_eq!(refreshing().await, None, "nothing runs");
        live.run("UPDATE stair_meta.run SET status = 'running' WHERE name = 'stats'")
            .await;
        assert_eq!(refreshing().await.as_deref(), Some("stats"));

        // A merge holds the document row and the table while `from` goes.
        let writing = live
            .merge(&live.input(), &[(1, 30.5), (2, 41.5)])
            .await
            .expect("current");
        let old = live.input();
        let removal = tokio::spawn(send(
            live.fx.service.clone(),
            live.org.clone(),
            plain_doc(&[("score", "double precision")]),
        ));
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(!removal.is_finished(), "the apply waits for the merge");
        let mut writing = writing;
        writing.commit().await.expect("commit");
        writing.close().await;
        removal.await.expect("join").expect("applies");

        live.is_plain().await;
        assert!(!live.sync(&old, &[(2, 99.5)]).await, "an old task writes");
        assert_eq!(live.rows().await, ["1|111.5|111.5|", "2|20.5|41.5|"]);
        live.drop().await;
    }

    // --- retire and purge ----------------------------------------------------

    /// The document that retires `scores` and removes the view that filled it.
    fn retire_doc(table: TableId) -> String {
        let mut document: Value = serde_json::from_str(&view_doc(&[])).expect("document");
        document["retire"] =
            serde_json::json!([{"label": "scores", "table_id": table.0.to_string()}]);
        document.to_string()
    }

    impl Live {
        async fn retire(&self, label: &str, table: TableId) -> Result<(), Status> {
            let request = RetireTableRequest {
                org_id: self.org.clone(),
                label: label.to_owned(),
                table_id: table.0.to_string(),
                by: BY.to_owned(),
            };
            self.fx.service.retire_table(timed(request)).await.map(drop)
        }

        async fn purge(&self, label: &str, table: TableId) -> Result<(), Status> {
            let request = PurgeTableRequest {
                org_id: self.org.clone(),
                label: label.to_owned(),
                table_id: table.0.to_string(),
                by: BY.to_owned(),
            };
            self.fx.service.purge_table(timed(request)).await.map(drop)
        }

        /// `select|insert|update|delete` that `role` holds on the relation.
        async fn rights(&self, role: &str) -> Vec<String> {
            let relation = self.relation();
            let may = |right| format!("has_table_privilege('{role}', '{relation}', '{right}')");
            self.lines(&format!(
                "SELECT {}, {}, {}, {}",
                may("SELECT"),
                may("INSERT"),
                may("UPDATE"),
                may("DELETE")
            ))
            .await
        }

        /// `phase of the row|relation|store|trigger functions` of `table`.
        async fn left_of(&self, table: TableId) -> String {
            let id = table.0.simple();
            let row = self
                .lines(&format!(
                    "SELECT phase FROM stair_sync.synced_table \
                     WHERE table_id = decode('{id}', 'hex')"
                ))
                .await
                .concat();
            let rest = self
                .lines(&format!(
                    "SELECT (to_regclass('public.t_{id}') IS NOT NULL)::text, \
                     (to_regclass('stair_sync.t_{id}') IS NOT NULL)::text, \
                     (SELECT count(*) FROM pg_proc AS p \
                      JOIN pg_namespace AS n ON n.oid = p.pronamespace \
                      WHERE n.nspname = 'stair_sync' AND starts_with(p.proname, 't_{id}_'))"
                ))
                .await
                .concat();
            format!("{row}|{rest}")
        }
    }

    const NONE: &str = "f|f|f|f";
    const ALL: &str = "t|t|t|t";
    const READ: &str = "t|f|f|f";
    /// What a purge leaves of a synced table.
    const NOTHING: &str = "|false|false|0";

    /// The fakes: removing the view alone is refused (ST1), and removing it with the table
    /// retired is one document that cuts the table.
    #[tokio::test]
    async fn synced_retire_in_one_document_with_its_view_cuts_the_table() {
        let mut fx = lake_with_records().await;
        with_wave(&mut fx, |_| {});
        let first = fx.apply(&synced_doc(&["note"])).await.expect("applies");
        let scores = applied_table(&first, "scores");
        let mut left: Value = serde_json::from_str(&view_doc(&[])).expect("document");
        left["tables"]["scores"] = synced_entry(&["note"]);

        let refused = fx.apply(&left.to_string()).await.expect_err("no view");
        assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
        assert!(fx.seam.cut_log.lock().unwrap().is_empty());

        fx.apply(&retire_doc(scores)).await.expect("retires");
        let cut: Vec<TableId> = fx
            .seam
            .cut_log
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.0)
            .collect();
        assert_eq!(cut, [scores]);
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_retire_by_a_document_keeps_the_rows_and_the_store_until_the_purge() {
        let mut live = Live::new().await;
        live.apply(&synced_doc(&["note"])).await;
        let scores = live.table.expect("a table");
        assert!(live.sync(&live.input(), &[(1, 10.5), (2, 20.5)]).await);
        live.app("UPDATE T SET total = 111.5 WHERE n = 1").await;
        let old = live.input();
        let api = live.roles.table_api.clone();
        let writer = live.roles.writer.clone();

        live.send(&retire_doc(scores)).await.expect("retires");

        assert_eq!(live.rights(&writer).await, [NONE]);
        assert_eq!(live.rights(&api).await, [READ]);
        live.app("SELECT total FROM T WHERE n = 1").await;
        assert!(!live.sync(&old, &[(2, 99.5)]).await, "an old task writes");
        assert_eq!(live.rows().await, ["1|111.5||", "2|20.5||"]);
        assert_eq!(live.left_of(scores).await, "leaving|true|true|4");
        let store = format!("SELECT count(*) FROM {}", live.store());
        assert_eq!(
            live.lines(&store).await,
            ["1"],
            "the edit stays in the store"
        );

        // The same document again, then one that no longer lists the retirement: each runs
        // every step and its audits over the retired table.
        live.send(&retire_doc(scores)).await.expect("again");
        live.send(&view_doc(&[])).await.expect("later");

        live.purge("scores", scores).await.expect("purges");
        assert_eq!(live.left_of(scores).await, NOTHING);
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_retire_by_a_call_ends_after_an_open_merge_and_no_later_merge_writes() {
        let mut live = Live::new().await;
        live.apply(&synced_doc(&["note"])).await;
        let scores = live.table.expect("a table");
        let input = live.input();
        assert!(live.sync(&input, &[(1, 10.5), (2, 20.5)]).await);
        let writer = live.roles.writer.clone();
        let mut writing = live
            .merge(&input, &[(1, 11.5), (2, 20.5)])
            .await
            .expect("current");

        let held = live.retire("scores", scores).await.expect_err("held");

        assert_eq!(held.code(), Code::Unavailable, "{held:?}");
        assert_eq!(live.rights(&writer).await, [ALL]);
        assert_eq!(live.left_of(scores).await, "live|true|true|4");
        writing.commit().await.expect("commit");
        writing.close().await;

        live.retire("scores", scores).await.expect("retires");

        // The document still names the view, so only the rights keep the sync out.
        let refused = live.try_merge(&input, &[(2, 99.5)]).await.err();
        assert_eq!(refused.expect("no rights").sqlstate(), "42501");
        assert_eq!(live.rows().await, ["1|11.5||", "2|20.5||"]);
        assert_eq!(live.rights(&writer).await, [NONE]);
        assert_eq!(live.left_of(scores).await, "leaving|true|true|4");
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_retire_of_a_table_that_stopped_while_marking_is_purged_whole() {
        let mut live = Live::new().await;
        live.apply(&plain_doc(&[])).await;
        let scores = live.table.expect("a table");
        live.app("INSERT INTO T (n, total) VALUES (1, 1.5)").await;
        live.stopped(Stop::Marking, &synced_doc(&["note"])).await;
        let writer = live.roles.writer.clone();

        live.retire("scores", scores).await.expect("retires");

        assert_eq!(live.rights(&writer).await, [NONE]);
        live.purge("scores", scores).await.expect("purges");
        assert_eq!(live.left_of(scores).await, NOTHING);
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_retire_a_stopped_purge_is_finished_by_the_next_and_keeps_another_store() {
        let mut live = Live::new().await;
        let mut document: Value = serde_json::from_str(&synced_doc(&["note"])).expect("document");
        document["tables"]["more"] = synced_entry(&["note"]);
        let reply = live.send(&document.to_string()).await.expect("applies");
        let scores = applied_table(&reply, "scores");
        let more = applied_table(&reply, "more");
        let writer = live.roles.writer.clone();
        for table in [scores, more] {
            live.table = Some(table);
            live.app("INSERT INTO T (n, note) VALUES (1, 'mine')").await;
        }
        let kept = format!("SELECT * FROM {}", live.store());
        let edits = live.lines(&kept).await;
        assert_eq!(edits.len(), 1);
        live.retire("scores", scores).await.expect("retires");
        // The purge fails after the store is taken down, so the whole of it rolls back.
        for sql in [
            "CREATE SCHEMA chaos",
            "CREATE FUNCTION chaos.fail() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'chaos'; END $$",
            "CREATE TRIGGER fail BEFORE DELETE ON stair_meta.table_binding \
             FOR EACH STATEMENT EXECUTE FUNCTION chaos.fail()",
        ] {
            live.run(sql).await;
        }

        live.purge("scores", scores).await.expect_err("stopped");

        assert_eq!(live.left_of(scores).await, "leaving|true|true|4");
        live.run("DROP SCHEMA chaos CASCADE").await;

        live.purge("scores", scores).await.expect("purges");

        assert_eq!(live.left_of(scores).await, NOTHING);
        assert_eq!(live.left_of(more).await, "live|true|true|4");
        assert_eq!(live.rights(&writer).await, [ALL]);
        assert_eq!(live.lines(&kept).await, edits);
        live.drop().await;
    }

    // --- marking -------------------------------------------------------------

    /// `scores` with the key `(n, flag)`, plain or with `from`.
    fn flag_doc(from: bool) -> String {
        let flag = ("flag", "boolean");
        let view = [("n", "bigint"), flag, ("total", "double precision")];
        let entry = if from {
            serde_json::json!({
                "kind": "operational", "from": "per_day", "key": ["n", "flag"],
                "columns": columns(&[("note", "text")])
            })
        } else {
            let mut all = vec![
                serde_json::json!({"name": "n", "type": "bigint", "nullable": false}),
                serde_json::json!({"name": "flag", "type": "boolean", "nullable": false}),
            ];
            all.extend(columns(&[("total", "double precision"), ("note", "text")]));
            serde_json::json!({"kind": "operational", "key": ["n", "flag"], "columns": all})
        };
        scores_doc(
            &view,
            "select order_id as n, order_id > 0 as flag, total from orders",
            "scores",
            entry,
        )
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_apply_marks_25000_rows_in_batches_and_goes_on_after_a_lost_connection() {
        const ROWS: i64 = 25_000;
        let mut live = Live::new().await;
        live.apply(&flag_doc(false)).await;
        live.app(&format!(
            "INSERT INTO T (n, flag, total) SELECT g, g % 2 = 0, g FROM generate_series(1, {ROWS}) g"
        ))
        .await;
        live.stopped(Stop::Marking, &flag_doc(true)).await;
        let store = live.store();
        let marked = format!("SELECT count(*) FROM {store} WHERE mark = 'created'");
        assert_eq!(live.lines(&marked).await, ["0"]);
        // The second batch loses its connection.
        for sql in [
            "CREATE SCHEMA chaos",
            "CREATE FUNCTION chaos.hang_up() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$",
            "CREATE TRIGGER hang_up BEFORE UPDATE ON stair_sync.synced_table FOR EACH ROW \
             WHEN (OLD.marked_to IS NOT NULL) EXECUTE FUNCTION chaos.hang_up()",
        ] {
            live.run(sql).await;
        }

        live.send(&flag_doc(true)).await.expect_err("lost");

        let first = format!("SELECT k1, k2, xmin FROM {store} ORDER BY k1, k2");
        let first = live.lines(&first).await;
        assert_eq!(first.len(), 10_000);
        let phase = "SELECT phase FROM stair_sync.synced_table";
        assert_eq!(live.lines(phase).await, ["marking"]);
        live.run("DROP TRIGGER hang_up ON stair_sync.synced_table")
            .await;
        live.run("DROP SCHEMA chaos CASCADE").await;
        // Writes between the batches, on a marked row, an unmarked one and a new one.
        live.app("UPDATE T SET total = -1 WHERE n IN (1, 24999)")
            .await;
        live.app("INSERT INTO T (n, flag, total) VALUES (30000, true, -1)")
            .await;

        live.apply(&flag_doc(true)).await;

        live.is_synced(&[
            ("n", Owner::Key),
            ("flag", Owner::Key),
            ("total", Owner::Pipeline),
            ("note", Owner::Own),
        ])
        .await;
        assert_eq!(live.lines(&marked).await, [(ROWS + 1).to_string()]);
        let after = format!("SELECT k1, k2, xmin FROM {store} ORDER BY k1, k2 LIMIT 10000");
        assert_eq!(live.lines(&after).await, first, "it started over");
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_apply_a_published_table_is_not_ready() {
        let mut live = Live::new().await;
        live.apply(&plain_doc(&[])).await;
        let publication = format!("CREATE PUBLICATION by_hand FOR TABLE {}", live.relation());
        live.run(&publication).await;

        let refused = live
            .send(&synced_doc(&["note"]))
            .await
            .expect_err("published");

        assert_eq!(refused.code(), Code::FailedPrecondition, "{refused:?}");
        assert!(
            refused.message().contains("it has a lake copy"),
            "{refused:?}"
        );
        live.is_plain().await;
        live.run("DROP PUBLICATION by_hand").await;
        live.apply(&synced_doc(&["note"])).await;
        live.is_synced(&OWNERS).await;
        live.drop().await;
    }

    // --- CDC over a real org database ------------------------------------------

    /// Lakekeeper, faked: no mirror has a snapshot, and a dropped generation loses its spec.
    struct NoLake(Arc<dyn JobSpecStore>);

    #[async_trait::async_trait]
    impl crate::cdc::MirrorSource for NoLake {
        async fn source(
            &self,
            _: &stair_bridge::LakeTableRef,
        ) -> Result<Option<stair_codec::SourcePosition>, OrgFailure> {
            Ok(None)
        }
    }

    #[async_trait::async_trait]
    impl crate::cdc::GenerationOps for NoLake {
        async fn drop_spec(
            &self,
            org: &OrgId,
            table: TableId,
            generation: u32,
        ) -> Result<(), OrgFailure> {
            let ns = Namespace::Org(org.clone());
            let Some(doc) = self.0.namespace(ns.clone()).await else {
                return Ok(());
            };
            let Some(pipeline) = TablePipeline::of(&doc, table) else {
                return Ok(());
            };
            let rest = pipeline.without_mirror(generation);
            if rest.len() == pipeline.specs.len() {
                return Ok(());
            }
            crate::cdc::replace_table(self.0.as_ref(), &ns, pipeline.pipeline_id, rest).await
        }
        async fn drop_table(&self, _: &OrgId, _: TableId, _: u32) -> Result<(), OrgFailure> {
            Ok(())
        }
        async fn drop_stream(&self, _: &OrgId, _: TableId, _: u32) -> Result<(), OrgFailure> {
            Ok(())
        }
    }

    fn faked_cdc(service: &StairOrgService, pg: &crate::config::OrgDbAdmin) -> CdcReconciler {
        let lake = Arc::new(NoLake(Arc::clone(&service.jobs)));
        CdcReconciler::new(
            Arc::clone(&service.documents),
            pg.deployment,
            service.gate.clone(),
            Arc::clone(&service.jobs),
            crate::cdc::Live::db_only(pg.clone(), Arc::clone(&service.jobs)),
            lake.clone(),
            lake,
        )
    }

    /// `document` with `settings.cdc` as `on`.
    fn with_cdc_setting(document: &str, on: bool) -> String {
        let mut document: Value = serde_json::from_str(document).expect("document");
        document["settings"]["cdc"] = Value::Bool(on);
        document.to_string()
    }

    /// What CDC holds of the `scores` table of `live`.
    #[derive(Debug, PartialEq)]
    struct Replication {
        published: bool,
        /// The relation has the full replica identity and the relay may read it.
        relay_rights: bool,
        /// The generation that the relay's config lists.
        listed: Option<u32>,
        read: Option<u32>,
    }

    impl Live {
        async fn replication(&self) -> Replication {
            let relation = self.relation();
            let relay = crate::names::storage::relay_role(&OrgId::new(self.org.clone()));
            let sql = format!(
                "SELECT (SELECT count(*) FROM pg_publication_rel \
                   WHERE prrelid = '{relation}'::regclass), \
                 (SELECT relreplident = 'f' FROM pg_class WHERE oid = '{relation}'::regclass), \
                 coalesce(has_table_privilege(to_regrole('{relay}'), '{relation}', 'SELECT'), false)"
            );
            let catalog = self.lines(&sql).await;
            let [published, full, select] = catalog[0].split('|').collect::<Vec<_>>()[..] else {
                panic!("{catalog:?}");
            };
            assert!(full == "t" || select == "f", "{catalog:?}");
            let doc = self
                .fx
                .store
                .namespace(Namespace::Org(OrgId::new(self.org.clone())))
                .await
                .expect("org namespace");
            let table = self.table.expect("a table");
            Replication {
                published: published == "1",
                relay_rights: full == "t" && select == "t",
                listed: cdc_of(&doc)
                    .and_then(|(_, config)| config.table(table).map(|entry| entry.generation)),
                read: TablePipeline::of(&doc, table).and_then(|pipeline| pipeline.read()),
            }
        }

        async fn tick(&self) {
            faked_cdc(&self.fx.service, &self.admin)
                .tick(&OrgId::new(self.org.clone()))
                .await
                .expect("tick");
        }

        async fn drop_with_relay(self) {
            let relay = crate::names::storage::relay_role(&OrgId::new(self.org.clone()));
            self.drop().await;
            let mut su = superuser(None).await;
            execute(&mut su, &format!("DROP ROLE IF EXISTS {relay}")).await;
            su.close().await;
        }
    }

    fn replication(published: bool, listed: Option<u32>, read: Option<u32>) -> Replication {
        Replication {
            published,
            relay_rights: published,
            listed,
            read,
        }
    }

    // --- a table with a lake copy gains no `from` (P12.48 E5) ------------------

    /// `document` with one more table, `label`.
    fn with_table(document: &str, label: &str, entry: &Value) -> String {
        let mut document: Value = serde_json::from_str(document).expect("document");
        document["tables"][label] = entry.clone();
        document.to_string()
    }

    impl Live {
        /// Plan and apply both refuse `document` for the lake copy of `scores`, and the
        /// stored document and the table stay as they are.
        async fn lake_copy_refuses(&self, document: &str) {
            let before = (self.revision().await, self.replication().await);
            let mut request = Request::new(PlanOrgDocumentRequest {
                org_id: self.org.clone(),
                document: document.to_owned(),
                base_revision: before.0.clone(),
                deploy: false,
                source_destination: false,
            });
            request.set_timeout(Duration::from_secs(60));
            let planned = self.fx.service.plan_org_document(request).await.map(drop);
            let applied = self.send(document).await.map(drop);
            for refused in [planned, applied] {
                let refused = refused.expect_err("refused");
                assert_eq!(refused.code(), Code::FailedPrecondition, "{refused:?}");
                let said = "`scores` has or had a lake copy, so it cannot take `from`; \
                            declare a new table";
                assert!(refused.message().contains(said), "{refused:?}");
            }
            assert_eq!((self.revision().await, self.replication().await), before);
            self.is_plain().await;
        }
    }

    #[tokio::test]
    #[ignore = "needs Postgres with wal_level = logical: STAIR_ORG_PG_*"]
    async fn lake_copy_a_table_that_has_or_had_one_takes_no_from() {
        // Beside each of these a new table takes `from`.
        let late = synced_entry(&["note"]);
        let plain = |cdc| with_cdc_setting(&plain_doc(&[]), cdc);
        let beside = |cdc| with_table(&plain(cdc), "late", &late);
        let gains = |cdc| {
            with_table(
                &with_cdc_setting(&synced_doc(&["note"]), cdc),
                "late",
                &late,
            )
        };
        let mut live = Live::build(true).await;
        live.apply(&plain(true)).await;
        live.tick().await;
        live.app("INSERT INTO T (n, total) VALUES (1, 2)").await;
        live.apply(&beside(true)).await;
        let phases = "SELECT phase FROM stair_sync.synced_table";
        assert_eq!(live.lines(phases).await, ["live"]);

        // It has one.
        live.lake_copy_refuses(&gains(true)).await;

        // Its copy is frozen, because CDC is off.
        live.apply(&beside(false)).await;
        live.tick().await;
        assert_eq!(live.replication().await.read, Some(0));
        assert_eq!(live.replication().await.listed, None);
        live.lake_copy_refuses(&gains(false)).await;
        live.lake_copy_refuses(&gains(true)).await;
        assert_eq!(live.rows().await.len(), 1);
        live.drop_with_relay().await;

        // A stopped apply published it, and the catalog's document never turned CDC on for it.
        let mut live = Live::build(true).await;
        live.apply(&plain(false)).await;
        live.stopped(Stop::Provisioned, &plain(true)).await;
        assert!(live.replication().await.published);
        live.lake_copy_refuses(&with_cdc_setting(&synced_doc(&["note"]), true))
            .await;
        live.drop_with_relay().await;

        // Only the replica identity says it, as when a stopped apply left nothing else. A
        // table with rows in an org that never had CDC is accepted.
        let mut live = Live::build(true).await;
        live.apply(&plain(false)).await;
        live.app("INSERT INTO T (n, total) VALUES (1, 2)").await;
        let identity = format!("ALTER TABLE {} REPLICA IDENTITY", live.relation());
        live.run(&format!("{identity} FULL")).await;
        let gains = with_cdc_setting(&synced_doc(&["note"]), false);
        live.lake_copy_refuses(&gains).await;
        live.run(&format!("{identity} DEFAULT")).await;
        live.apply(&gains).await;
        live.is_synced(&OWNERS).await;
        live.drop_with_relay().await;
    }

    #[tokio::test]
    #[ignore = "needs Postgres with wal_level = logical: STAIR_ORG_PG_*"]
    async fn lake_copy_a_synced_table_gets_none_while_cdc_comes_on() {
        let accounts = serde_json::json!({
            "kind": "operational", "key": ["id"],
            "columns": [{"name": "id", "type": "bigint", "nullable": false}]
        });
        let document = |cdc| {
            let synced = with_cdc_setting(&synced_doc(&["note"]), cdc);
            with_table(&synced, "accounts", &accounts)
        };
        let mut live = Live::build(true).await;
        live.apply(&document(false)).await;
        assert!(live.sync(&live.input(), &[(1, 10.5)]).await);
        assert_eq!(live.plan_rows(&document(true)).await, [""; 0]);

        live.apply(&document(true)).await;

        let checks = format!(
            "SELECT count(*) FROM pg_constraint WHERE conrelid = '{}'::regclass \
             AND conname LIKE 'stair\\_cdc\\_%'",
            live.relation()
        );
        for _ in 0..3 {
            assert_eq!(live.replication().await, replication(false, None, None));
            assert_eq!(live.lines(&checks).await, ["0"]);
            // The other table is all that the publications name.
            let published = "SELECT count(*) FROM pg_publication_rel";
            assert_eq!(live.lines(published).await, ["1"]);
            live.tick().await;
        }
        live.is_synced(&OWNERS).await;
        live.drop_with_relay().await;
    }

    #[tokio::test]
    #[ignore = "needs Postgres with wal_level = logical: STAIR_ORG_PG_*"]
    async fn lake_copy_a_stopped_removal_is_finished_and_the_table_gets_one() {
        let synced = with_cdc_setting(&synced_doc(&["note"]), true);
        let plain = with_cdc_setting(&plain_doc(&[]), true);
        let other = with_cdc_setting(&plain_doc(&[("memo", "text")]), true);
        // `from` again, with every column of the table listed, so only the lake copy refuses.
        let gains = with_cdc_setting(&synced_doc(&["note", "memo"]), true);
        for stop in [
            Stop::Provisioned,
            Stop::Functions,
            Stop::Rows,
            Stop::TakingDown,
            Stop::Settled,
        ] {
            for (next, again) in [(&plain, &synced), (&other, &gains)] {
                let mut live = Live::build(true).await;
                live.apply(&synced).await;
                assert!(live.sync(&live.input(), &[(1, 10.5)]).await);
                let scores = live.table.expect("a table");
                let rows = live.plan_rows(&plain).await;
                assert!(
                    rows[0].ends_with("; it gets a lake copy and cannot gain `from` again"),
                    "{rows:?}"
                );

                live.stopped(stop, &plain).await;

                // The org database's document changes with its rows. Before `take_down` the
                // store is there, and after it nothing is.
                let left = match stop {
                    Stop::TakingDown | Stop::Settled => "|true|false|0",
                    Stop::Rows => "leaving|true|true|4",
                    _ => "live|true|true|4",
                };
                assert_eq!(live.left_of(scores).await, left, "{stop:?}");

                live.apply(next).await;

                live.is_plain().await;
                assert_eq!(
                    live.replication().await,
                    replication(true, Some(0), None),
                    "{stop:?}"
                );
                assert_eq!(live.rows().await.len(), 1);
                live.lake_copy_refuses(again).await;
                live.drop_with_relay().await;
            }
        }
    }

    // --- the admin action (ST10, V15) ------------------------------------------

    fn give_back_request(
        org: &str,
        scope: GiveBackScope,
        column: Option<&str>,
        preview: bool,
    ) -> GiveBackRequest {
        GiveBackRequest {
            org_id: org.to_owned(),
            table: "scores".to_owned(),
            scope: scope.into(),
            column: column.map(str::to_owned),
            preview,
            by: BY.to_owned(),
        }
    }

    async fn give_back_sent(
        service: &StairOrgService,
        request: GiveBackRequest,
        deadline: Duration,
    ) -> Result<(u64, u64, u64), Status> {
        let mut request = Request::new(request);
        request.set_timeout(deadline);
        let gone = service.give_back(request).await?.into_inner();
        Ok((gone.edits, gone.created, gone.deleted))
    }

    /// The faked wave over a published `scores`, with an org database that answers `answer`
    /// and counts its calls.
    async fn give_back_faked(
        answer: fn() -> Result<Given, OrgFailure>,
    ) -> (Fixture, Arc<AtomicUsize>) {
        let mut fx = lake_with_records().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let asked = Arc::clone(&calls);
        with_wave(&mut fx, |wave| {
            wave.give_back = Box::new(move |_ask| {
                asked.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move { answer() })
            });
        });
        fx.apply(&plain_doc(&[])).await.expect("applies");
        (fx, calls)
    }

    #[tokio::test]
    async fn give_back_refuses_an_unclear_request_before_the_org_database() {
        let (fx, calls) = give_back_faked(|| Ok(Err(Status::internal("reached")))).await;
        let deadline = Duration::from_secs(30);
        let ask = |scope, column| give_back_request(ORG, scope, column, false);
        let cases = [
            ask(GiveBackScope::Unspecified, None),
            ask(GiveBackScope::Column, None),
            ask(GiveBackScope::Column, Some("")),
            ask(GiveBackScope::Edits, Some("total")),
            ask(GiveBackScope::Rows, Some("total")),
            GiveBackRequest {
                scope: 9,
                ..ask(GiveBackScope::Rows, None)
            },
            GiveBackRequest {
                by: " ".to_owned(),
                ..ask(GiveBackScope::Rows, None)
            },
            GiveBackRequest {
                table: "no such; table".to_owned(),
                ..ask(GiveBackScope::Rows, None)
            },
        ];
        for request in cases {
            let status = give_back_sent(&fx.service, request.clone(), deadline)
                .await
                .expect_err("refused");
            assert_eq!(
                status.code(),
                Code::InvalidArgument,
                "{request:?} {status:?}"
            );
        }
        let no_deadline = fx
            .service
            .give_back(Request::new(ask(GiveBackScope::Rows, None)))
            .await
            .expect_err("no deadline");
        assert_eq!(no_deadline.code(), Code::InvalidArgument);
        let unknown = GiveBackRequest {
            table: "nothing".to_owned(),
            ..ask(GiveBackScope::Rows, None)
        };
        let status = give_back_sent(&fx.service, unknown, deadline)
            .await
            .expect_err("unknown");
        assert_eq!(status.code(), Code::NotFound, "{status:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn give_back_tries_a_held_lock_again_and_names_what_is_held() {
        let (fx, calls) = give_back_faked(|| {
            Err(OrgFailure::Busy {
                relation: "t_held".to_owned(),
            })
        })
        .await;
        let request = give_back_request(ORG, GiveBackScope::Edits, None, false);

        let status = give_back_sent(&fx.service, request, Duration::from_secs(3))
            .await
            .expect_err("held");

        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
        assert!(
            status.message().starts_with("`scores` is busy"),
            "{status:?}"
        );
        assert!(calls.load(Ordering::SeqCst) > 1, "tried once only");
    }

    const GIVE_BACK_ROWS: [(i64, f64); 3] = [(1, 10.0), (2, 20.0), (3, 30.0)];

    // --- the plan and state rows ----------------------------------------------

    impl Live {
        async fn revision(&self) -> Option<String> {
            let request = GetOrgDocumentRequest {
                org_id: self.org.clone(),
            };
            let reply = self
                .fx
                .service
                .get_org_document(Request::new(request))
                .await;
            reply.ok().map(|reply| reply.into_inner().revision)
        }

        /// `name:action:detail` of the plan's synced rows.
        async fn plan_rows(&self, document: &str) -> Vec<String> {
            let mut request = Request::new(PlanOrgDocumentRequest {
                org_id: self.org.clone(),
                document: document.to_owned(),
                base_revision: self.revision().await,
                deploy: false,
                source_destination: false,
            });
            request.set_timeout(Duration::from_secs(60));
            let reply = self.fx.service.plan_org_document(request).await;
            reply
                .unwrap_or_else(|status| panic!("plan: {status:?}"))
                .into_inner()
                .changes
                .into_iter()
                .filter(|row| row.kind == "synced_table")
                .map(|row| format!("{}:{}:{}", row.name, row.action, row.detail))
                .collect()
        }

        /// `name:state:detail` of the state's synced rows.
        async fn state_rows(&self) -> Vec<String> {
            let request = GetOrgStateRequest {
                org_id: self.org.clone(),
            };
            let reply = self.fx.service.get_org_state(Request::new(request)).await;
            reply
                .unwrap_or_else(|status| panic!("state: {status:?}"))
                .into_inner()
                .rows
                .into_iter()
                .filter(|row| row.kind == "synced_table")
                .map(|row| format!("{}:{}:{}", row.name, row.state, row.detail))
                .collect()
        }

        /// All that a plan or a state call could have written.
        async fn written(&self) -> Vec<String> {
            let mut written = self.give_back_state().await;
            written.extend(self.rows().await);
            written.extend(
                self.lines("SELECT to_jsonb(s)::text FROM stair_sync.synced_table s")
                    .await,
            );
            written.extend(self.protection().await);
            written.extend(self.revision().await);
            written
        }
    }

    /// The pipeline drops the key 4, adds 6 and changes 3.
    const LATER: [(i64, f64); 2] = [(3, 31.0), (6, 60.0)];

    /// `scores` shows `per_day` with rows 1 and 2 of an app's own, edits of `total` on 3 and on
    /// the row 4 that the view has dropped since, a deleted key 5 and a created row 9.
    async fn filled() -> Live {
        let mut live = Live::new().await;
        live.apply(&plain_doc(&[])).await;
        writes(&live, 1).await;
        writes(&live, 2).await;
        live.apply(&synced_doc(&["note"])).await;
        let input = live.input();
        assert!(live.sync(&input, &[(3, 30.0), (4, 40.0), (5, 50.0)]).await);
        live.app("UPDATE T SET total = 1.5 WHERE n IN (3, 4)").await;
        live.app("DELETE FROM T WHERE n = 5").await;
        writes(&live, 9).await;
        assert!(live.sync(&input, &LATER).await);
        live
    }

    const SHOWS: &str = "shows the rows of view `per_day` to everyone who may read dataset \
                         `default`";

    const STILL_DECLARED: &str = "the table then declares: `n bigint, total double precision, \
                                  note text`";

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_rows_of_a_new_from_stay_until_the_document_is_through() {
        let mut live = Live::new().await;
        live.apply(&plain_doc(&[])).await;
        let added = synced_doc(&["note"]);
        assert_eq!(
            live.plan_rows(&added).await,
            [format!("scores:create:{SHOWS}")],
            "no rows to keep"
        );
        writes(&live, 1).await;
        let kept = [format!("scores:create:{SHOWS}; its rows stay as they are")];
        assert_eq!(live.plan_rows(&added).await, kept);
        assert!(live.state_rows().await.is_empty());

        // The catalog has the document and the org database does not.
        for stop in [Stop::Step5, Stop::Marking, Stop::Provisioned] {
            live.stopped(stop, &added).await;
            assert_eq!(live.plan_rows(&added).await, kept, "{stop:?}");
        }
        assert_eq!(live.state_rows().await, ["scores:adding:view `per_day`"]);

        live.apply(&added).await;
        assert!(live.plan_rows(&added).await.is_empty());
        assert_eq!(
            live.state_rows().await,
            [
                "scores:live:view `per_day`; edits: total 0; created rows 1; deleted keys 0; \
                 saved rows 0"
            ]
        );
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_rows_count_what_a_filled_store_holds_and_write_nothing() {
        let mut live = filled().await;
        let (same, plain) = (synced_doc(&["note"]), plain_doc(&[]));
        assert_eq!(
            live.state_rows().await,
            [
                "scores:live:view `per_day`; edits: total 2; created rows 3; deleted keys 1; \
                 saved rows 1"
            ]
        );
        let written = live.written().await;

        assert!(live.plan_rows(&same).await.is_empty(), "nothing changes");
        let stops = "`total` stops refreshing";
        assert_eq!(
            live.plan_rows(&score_doc(&["note"], false)).await,
            [format!(
                "scores:change:{SHOWS}; {stops}, 2 edits stay on it"
            )]
        );
        // `score` is new, so every edit of `total` moves.
        assert_eq!(
            live.plan_rows(&score_doc(&["note"], true)).await,
            [format!(
                "scores:change:{SHOWS}; {stops}, 0 edits stay on it; 2 edits move from `total` \
                 to `score`; `score` stays empty in 3 rows that an app created"
            )]
        );
        let loses = format!(
            "scores:retire:loses 2 edits, 3 created rows' marks, 1 deleted key and 1 saved row; \
             {STILL_DECLARED}"
        );
        assert_eq!(live.plan_rows(&plain).await, std::slice::from_ref(&loses));
        // The author has not seen the list: a plan with a shorter one still prints it.
        let mut shorter: Value = serde_json::from_str(&plain).expect("document");
        shorter["tables"]["scores"]["columns"]
            .as_array_mut()
            .expect("columns")
            .pop();
        assert_eq!(
            live.plan_rows(&shorter.to_string()).await,
            std::slice::from_ref(&loses)
        );
        assert_eq!(
            live.written().await,
            written,
            "a plan or a state call wrote"
        );

        // A removal that stopped after the document changed is still shown.
        live.stopped(Stop::Rows, &plain).await;
        assert_eq!(live.plan_rows(&plain).await, [loses]);
        assert_eq!(live.state_rows().await, ["scores:removing:"]);
        // Once its store and its row are gone, nothing is left to lose or to show.
        live.apply(&same).await;
        live.stopped(Stop::TakingDown, &plain).await;
        assert!(live.plan_rows(&plain).await.is_empty());
        assert!(live.state_rows().await.is_empty());
        live.apply(&plain).await;
        assert!(live.plan_rows(&plain).await.is_empty());
        assert!(live.state_rows().await.is_empty());
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_rows_move_only_the_edits_that_the_new_column_lacks() {
        let mut live = filled().await;
        live.apply(&score_doc(&["note"], false)).await;
        assert!(live.sync(&live.input(), &LATER).await);
        live.app("UPDATE T SET score = 2.5 WHERE n = 3").await;

        // Row 3 keeps its own edit of `score`; the dropped row 4 has none.
        assert_eq!(
            live.plan_rows(&score_doc(&["note"], true)).await,
            [
                "scores:change:1 edit moves from `total` to `score`; `score` stays empty in 3 \
                 rows that an app created"
            ]
        );
        assert!(
            live.plan_rows(&score_doc(&["note"], false))
                .await
                .is_empty()
        );
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_rows_too_slow_a_count_reads_as_unknown() {
        let live = filled().await;
        let mut holder = live.session().await;
        execute(&mut holder, "BEGIN").await;
        let lock = format!("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE", live.store());
        execute(&mut holder, &lock).await;

        assert_eq!(
            live.plan_rows(&plain_doc(&[])).await,
            [format!(
                "scores:retire:loses an unknown number of edits, an unknown number of created \
                 rows' marks, an unknown number of deleted keys and an unknown number of saved \
                 rows; {STILL_DECLARED}"
            )]
        );
        assert_eq!(
            live.state_rows().await,
            ["scores:unknown:its store did not count in time"]
        );
        holder.close().await;
        live.drop().await;
    }

    /// `per_day` reads `base`, which reads the orders of `filter`; `scores` shows `from`.
    fn chain_doc(from: &str, filter: &str) -> String {
        let mut entry = synced_entry(&["note"]);
        entry["from"] = from.into();
        let mut document: Value = serde_json::from_str(&scores_doc(
            &SCORE_VIEW,
            "select n, total from base",
            "scores",
            entry,
        ))
        .expect("document");
        let mut base = document["materialized_views"][0].clone();
        base["name"] = "base".into();
        base["query"] = format!("select order_id as n, total from orders{filter}").into();
        document["materialized_views"]
            .as_array_mut()
            .expect("views")
            .push(base);
        document["pipelines"][0]["views"] = serde_json::json!(["base", "per_day"]);
        document.to_string()
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn synced_rows_name_a_change_of_a_view_two_steps_away_or_of_the_view() {
        let mut live = Live::new().await;
        live.apply(&chain_doc("per_day", "")).await;

        assert!(live.plan_rows(&chain_doc("per_day", "")).await.is_empty());
        assert_eq!(
            live.plan_rows(&chain_doc("per_day", " where order_id > 0"))
                .await,
            [format!("scores:change:{SHOWS}")]
        );
        assert_eq!(
            live.plan_rows(&chain_doc("base", "")).await,
            [
                "scores:change:shows the rows of view `base` to everyone who may read dataset \
              `default`"
            ]
        );
        live.drop().await;
    }

    /// Two columns that the view returns, and the own `note`.
    fn give_back_doc() -> String {
        scores_doc(
            &[
                ("n", "bigint"),
                ("total", "double precision"),
                ("score", "double precision"),
            ],
            "select order_id as n, total as total, total as score from orders",
            "scores",
            synced_entry(&["note"]),
        )
    }

    impl Live {
        async fn give_back(
            &self,
            scope: GiveBackScope,
            column: Option<&str>,
            preview: bool,
        ) -> Result<(u64, u64, u64), Status> {
            let request = give_back_request(&self.org, scope, column, preview);
            give_back_sent(&self.fx.service, request, Duration::from_secs(60)).await
        }

        /// The applied snapshot, the store and the pipeline runs: all that the action changes.
        async fn give_back_state(&self) -> Vec<String> {
            let mut state = self
                .lines("SELECT coalesce(snapshot_id::text, '-') FROM stair_sync.synced_table")
                .await;
            let store = format!(
                "SELECT to_jsonb(s)::text FROM {} s ORDER BY 1",
                self.store()
            );
            state.extend(self.lines(&store).await);
            state.extend(self.give_back_runs().await);
            state
        }

        /// `cause|status` of each pipeline run.
        async fn give_back_runs(&self) -> Vec<String> {
            self.lines(
                "SELECT cause, status FROM stair_meta.run WHERE kind = 'pipeline' \
                 ORDER BY due_at, run_id",
            )
            .await
        }

        async fn give_back_finish_runs(&self) {
            self.run(
                "UPDATE stair_meta.run SET status = 'success', finished_at = now() \
                 WHERE finished_at IS NULL",
            )
            .await;
        }
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn give_back_each_scope_removes_what_its_preview_counted() {
        use GiveBackScope::{Column, Edits, Rows};
        let mut live = Live::new().await;
        live.apply(&give_back_doc()).await;
        assert!(live.sync(&live.input(), &GIVE_BACK_ROWS).await);
        live.app("UPDATE T SET total = 1.5, score = 2.5 WHERE n = 1")
            .await;
        live.app("UPDATE T SET total = 3.5 WHERE n = 2").await;
        live.app("INSERT INTO T (n, note) VALUES (9, 'app')").await;
        live.app("DELETE FROM T WHERE n = 3").await;
        let edited = ["1|1.5|2.5|", "2|3.5|20|", "9|||app"];
        assert_eq!(live.rows().await, edited);
        live.give_back_finish_runs().await;
        let before = live.give_back_state().await;
        assert_eq!(before[0], "1", "the applied snapshot");

        // A preview answers the counts of each scope, and changes nothing.
        for (scope, column, counts) in [
            (Column, Some("total"), (2, 0, 0)),
            (Column, Some("score"), (1, 0, 0)),
            (Edits, None, (3, 0, 0)),
            (Rows, None, (3, 1, 1)),
        ] {
            let preview = live.give_back(scope, column, true).await.expect("preview");
            assert_eq!(preview, counts, "{scope:?} {column:?}");
        }
        assert_eq!(live.give_back_state().await, before);
        assert_eq!(live.rows().await, edited);

        // One column: the table keeps its values until the next sync.
        let gone = live.give_back(Column, Some("total"), false).await;
        assert_eq!(gone.expect("column"), (2, 0, 0));
        assert_eq!(live.rows().await, edited);
        let state = live.give_back_state().await;
        assert_eq!(state[0], "-", "the next sync compares everything");
        assert_eq!(state.last().expect("a run"), "admin|pending");
        assert!(live.sync(&live.input(), &GIVE_BACK_ROWS).await);
        assert_eq!(live.rows().await, ["1|10|2.5|", "2|20|20|", "9|||app"]);

        // Every edit; the run that is pending is the only one.
        let preview = live.give_back(Edits, None, true).await.expect("preview");
        let gone = live.give_back(Edits, None, false).await.expect("edits");
        assert_eq!((preview, gone), ((1, 0, 0), (1, 0, 0)));
        let runs = live.give_back_runs().await;
        let pending = runs.iter().filter(|run| run.ends_with("|pending")).count();
        assert_eq!(pending, 1, "{runs:?}");
        assert!(live.sync(&live.input(), &GIVE_BACK_ROWS).await);
        assert_eq!(live.rows().await, ["1|10|10|", "2|20|20|", "9|||app"]);

        // Every row: the deleted key returns, and the created row that the view lacks goes.
        live.app("UPDATE T SET total = 7.5 WHERE n = 2").await;
        let preview = live.give_back(Rows, None, true).await.expect("preview");
        let gone = live.give_back(Rows, None, false).await.expect("rows");
        assert_eq!((preview, gone), ((1, 1, 1), (1, 1, 1)));
        assert!(live.sync(&live.input(), &GIVE_BACK_ROWS).await);
        assert_eq!(live.rows().await, ["1|10|10|", "2|20|20|", "3|30|30|"]);
        // Its own column was saved, and comes back with the key.
        let rows = [(1, 10.0), (2, 20.0), (3, 30.0), (9, 90.0)];
        assert!(live.sync(&live.input(), &rows).await);
        assert_eq!(live.rows().await.last().expect("row"), "9|90|90|app");
        live.is_synced(&[
            ("n", Owner::Key),
            ("total", Owner::Pipeline),
            ("score", Owner::Pipeline),
            ("note", Owner::Own),
        ])
        .await;
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn give_back_during_a_merge_waits_for_it_and_then_clears_its_snapshot() {
        let mut live = Live::new().await;
        live.apply(&give_back_doc()).await;
        let input = live.input();
        assert!(live.sync(&input, &[(1, 10.0)]).await);
        live.app("UPDATE T SET total = 1.5 WHERE n = 1").await;
        let mut writing = live.merge(&input, &[(1, 11.0)]).await.expect("current");

        let service = live.fx.service.clone();
        let request = give_back_request(&live.org, GiveBackScope::Edits, None, false);
        let action = tokio::spawn(async move {
            give_back_sent(&service, request, Duration::from_secs(60)).await
        });
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(!action.is_finished(), "it did not wait for the merge");
        writing.commit().await.expect("commit");
        writing.close().await;

        let gone = action.await.expect("task").expect("gives back");
        assert_eq!(gone, (1, 0, 0));
        // The merge stored its snapshot, and the action cleared it after.
        assert_eq!(live.give_back_state().await[0], "-");
        assert_eq!(live.rows().await, ["1|1.5|11|"]);
        assert!(live.sync(&input, &[(1, 11.0)]).await);
        assert_eq!(live.rows().await, ["1|11|11|"]);
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn give_back_twice_at_once_gives_once_and_adds_one_run() {
        let mut live = Live::new().await;
        live.apply(&give_back_doc()).await;
        assert!(live.sync(&live.input(), &[(1, 10.0)]).await);
        live.app("UPDATE T SET total = 1.5 WHERE n = 1").await;
        live.give_back_finish_runs().await;

        let (first, second) = tokio::join!(
            live.give_back(GiveBackScope::Edits, None, false),
            live.give_back(GiveBackScope::Edits, None, false),
        );

        let mut edits = [first.expect("first").0, second.expect("second").0];
        edits.sort_unstable();
        assert_eq!(edits, [0, 1]);
        let runs = live.give_back_runs().await;
        let admin: Vec<_> = runs.iter().filter(|run| run.starts_with("admin")).collect();
        assert_eq!(admin, ["admin|pending"], "{runs:?}");
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn give_back_against_an_open_write_ends_at_the_deadline_with_nothing_changed() {
        let mut live = Live::new().await;
        live.apply(&give_back_doc()).await;
        assert!(live.sync(&live.input(), &[(1, 10.0)]).await);
        live.app("UPDATE T SET total = 1.5 WHERE n = 1").await;
        live.give_back_finish_runs().await;
        let before = live.give_back_state().await;
        let mut app = live.session().await;
        app.begin().await.expect("begin");
        let write = format!("UPDATE {} SET note = 'held' WHERE n = 1", live.relation());
        execute(&mut app, &write).await;

        let request = give_back_request(&live.org, GiveBackScope::Edits, None, false);
        let status = give_back_sent(&live.fx.service, request, Duration::from_secs(5))
            .await
            .expect_err("held");

        assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
        assert!(
            status.message().starts_with("`scores` is busy"),
            "{status:?}"
        );
        app.rollback().await.expect("rollback");
        app.close().await;
        // The run that the transaction had added went with it.
        assert_eq!(live.give_back_state().await, before);
        live.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a disposable Postgres (STAIR_ORG_PG_*)"]
    async fn give_back_refuses_what_is_not_a_synced_table_or_a_pipeline_column() {
        use GiveBackScope::{Column, Edits, Rows};
        let mut live = Live::new().await;
        live.apply(&plain_doc(&[])).await;
        let scores = live.table.expect("a table");
        let plain = live.give_back(Rows, None, false).await.expect_err("plain");
        assert_eq!(plain.code(), Code::FailedPrecondition, "{plain:?}");

        live.apply(&give_back_doc()).await;
        assert!(live.sync(&live.input(), &[(1, 10.0)]).await);
        live.app("UPDATE T SET total = 1.5 WHERE n = 1").await;
        live.give_back_finish_runs().await;
        let before = live.give_back_state().await;
        for column in ["nothing", "Total", "note", "n"] {
            for preview in [true, false] {
                let status = live
                    .give_back(Column, Some(column), preview)
                    .await
                    .expect_err("refused");
                assert_eq!(status.code(), Code::InvalidArgument, "{column} {status:?}");
            }
        }
        assert_eq!(live.give_back_state().await, before);

        // A retired table: the document still names its view, and its row says `leaving`.
        live.retire("scores", scores).await.expect("retires");
        let before = live.give_back_state().await;
        for preview in [true, false] {
            let status = live
                .give_back(Edits, None, preview)
                .await
                .expect_err("retired");
            assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
        }
        assert_eq!(live.give_back_state().await, before);
        live.drop().await;
    }

    // --- the database login (P13.13 ticket 7) ---------------------------------

    mod app_login_apply {
        use stair_bridge::Secret;
        use stair_bridge::app_login::{self, AppLogin, FrontAddress};
        use stair_bridge::provision::LoginPassword;
        use stair_org::view_shape::ViewShape;

        use super::*;
        use crate::login::DatabaseLogins;
        use crate::provision::files::files_step;
        use crate::provision::{LakeNamespaces, app_objects, apply_org_with};

        const PASSWORD: &str = "p1313AppPassword0000000000000000";

        struct Namespaces;

        #[async_trait]
        impl LakeNamespaces for Namespaces {
            async fn ensure(&self, _: &OrgId) -> Result<(), &'static str> {
                Ok(())
            }
        }

        /// A project whose applies keep the database login's objects, with Lake tables and
        /// `files`, and no Lakekeeper. No front listens at its address: no statement here asks
        /// it for rows.
        struct Project {
            live: Live,
            /// Where the database server reaches the Lake front, as each apply reads it.
            front: Arc<Mutex<Option<FrontAddress>>>,
            /// The columns of each materialized view's Iceberg table, by the table's name.
            shapes: Arc<Mutex<BTreeMap<String, ViewShape>>>,
        }

        fn front() -> FrontAddress {
            FrontAddress {
                host: "127.0.0.1".to_owned(),
                port: 1,
            }
        }

        fn shape(columns: &[(&str, &str)]) -> ViewShape {
            ViewShape {
                columns: columns
                    .iter()
                    .map(|(name, ty)| ((*name).to_owned(), (*ty).to_owned()))
                    .collect(),
            }
        }

        impl Project {
            async fn new() -> Project {
                let front = Arc::new(Mutex::new(Some(front())));
                let shapes = Arc::new(Mutex::new(BTreeMap::from([(
                    "v_per_day".to_owned(),
                    shape(&SCORE_VIEW),
                )])));
                let (address, held) = (front.clone(), shapes.clone());
                let live = Live::over(false, move |wave, admin| {
                    let pg = admin.clone();
                    wave.provision = Box::new(move |plan, until, run| {
                        let pg = pg.clone();
                        Box::pin(async move {
                            let log = PgProvision::new(org_pg_config(&pg, &plan.org)?);
                            apply_org_with(plan, &pg, &log, &Namespaces, false, until, run).await?;
                            files_step(&plan.org, &pg, until)
                                .await
                                .unwrap_or_else(|_| panic!("files step"));
                            Ok(())
                        })
                    });
                    let pg = admin.clone();
                    wave.app_objects = Some(Box::new(move |org, tables| {
                        let (pg, org) = (pg.clone(), org.clone());
                        let front = address.lock().unwrap().clone();
                        Box::pin(async move {
                            app_objects::apply(&pg, &org, &tables, front.as_ref()).await
                        })
                    }));
                    wave.view_shape = Box::new(move |table| {
                        let shape = held.lock().unwrap().get(&table.table).cloned();
                        Box::pin(async move { Ok(shape) })
                    });
                    let pg = admin.clone();
                    wave.purge_view = Box::new(move |org, table| {
                        let pg = pg.clone();
                        Box::pin(async move { purge_view_rows(&pg, org, table).await })
                    });
                    wave.drop_view = Box::new(|_table| Box::pin(async { Ok(()) }));
                })
                .await;
                Project {
                    live,
                    front,
                    shapes,
                }
            }

            fn login(&self) -> AppLogin {
                AppLogin::of(&OrgId::new(&self.live.org))
            }

            /// Applies `document` and answers its warnings about the login.
            async fn apply(&self, document: &Value) -> (ApplyOrgDocumentResponse, Vec<String>) {
                let reply = self
                    .live
                    .send(&document.to_string())
                    .await
                    .unwrap_or_else(|status| panic!("apply: {status:?}"));
                let warnings = reply
                    .warnings
                    .iter()
                    .filter(|warning| warning.contains("database"))
                    .cloned()
                    .collect();
                (reply, warnings)
            }

            /// An administrator's two statements, run once in the project's database.
            async fn install_extension(&self) {
                self.live
                    .run("CREATE EXTENSION IF NOT EXISTS postgres_fdw")
                    .await;
                self.live
                    .run(&format!(
                        "GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw TO {}",
                        self.live.admin.user
                    ))
                    .await;
            }

            /// Applies `document` in a database that has the extension, and asserts that
            /// nothing is left out.
            async fn applied(&self, document: &Value) -> ApplyOrgDocumentResponse {
                let (_, first) = self.apply(document).await;
                if !first.is_empty() {
                    self.install_extension().await;
                }
                let (reply, warnings) = self.apply(document).await;
                assert_eq!(warnings, Vec::<String>::new());
                reply
            }

            /// Opens the login with the statements of ticket 1, as ticket 8's apply does.
            async fn open(&self) -> PgSession {
                let login = self.login();
                let password = Secret::new(PASSWORD.to_owned());
                let open =
                    app_login::render_open_login(&login, LoginPassword::Plaintext(&password))
                        .expect("open");
                let mut su = superuser(None).await;
                su.begin().await.expect("begin");
                for statement in &open {
                    su.execute_statement(statement).await.expect("open");
                }
                su.commit().await.expect("commit");
                su.close().await;
                self.connect(&self.live.database)
                    .await
                    .expect("the login connects")
            }

            async fn connect(&self, database: &str) -> Result<PgSession, WriteError> {
                let mut config =
                    PgConfig::from_url(&env("STAIR_ORG_PG_SETUP_URL")).expect("setup url");
                self.login().role().clone_into(&mut config.user);
                config.password = Secret::new(PASSWORD.to_owned());
                database.clone_into(&mut config.database);
                config.connect().await
            }

            /// The names in `public` that the login may read.
            async fn views(&self) -> Vec<String> {
                self.live
                    .lines(&format!(
                        "SELECT c.relname FROM pg_class c WHERE c.relnamespace = \
                         'public'::regnamespace AND c.relkind = 'v' \
                         AND has_table_privilege('{}', c.oid, 'SELECT') ORDER BY 1",
                        self.login().role()
                    ))
                    .await
            }

            /// `column type` of the view `name`, in order.
            async fn columns(&self, name: &str) -> Vec<String> {
                self.live
                    .lines(&format!(
                        "SELECT attname || ' ' || format_type(atttypid, atttypmod) \
                         FROM pg_attribute WHERE attrelid = 'public.\"{name}\"'::regclass \
                         AND attnum > 0 AND NOT attisdropped ORDER BY attnum"
                    ))
                    .await
            }

            async fn saved_rows(&self, table: TableId) -> Vec<String> {
                self.live
                    .lines(&format!(
                        "SELECT count(*) FROM stair_meta.saved_row \
                         WHERE table_id = decode('{}', 'hex')",
                        table.0.simple()
                    ))
                    .await
            }

            async fn drop(self) {
                self.live.drop().await;
            }
        }

        fn column(name: &str, ty: &str) -> Value {
            serde_json::json!({"name": name, "type": ty})
        }

        fn key_column() -> Value {
            serde_json::json!({"name": "id", "type": "bigint", "nullable": false})
        }

        /// The Operational table `tasks`, the Lake tables `events` (upsert) and `logs`
        /// (append only), and the materialized view `per_day` over `orders`.
        fn app_doc(extra: &[String]) -> Value {
            let mut document: Value =
                serde_json::from_str(&view_doc(&[PER_DAY])).expect("document");
            document["materialized_views"][0] = serde_json::json!({
                "name": "per_day",
                "columns": [column("n", "bigint"), column("total", "double precision")],
                "query": SCORE_QUERY,
            });
            let mut columns = vec![key_column(), column("title", "text")];
            columns.extend(extra.iter().map(|name| column(name, "bigint")));
            document["tables"]["tasks"] = serde_json::json!(
                {"kind": "operational", "key": ["id"], "columns": columns});
            document["tables"]["events"] = serde_json::json!(
                {"kind": "lake", "write": "upsert", "key": ["id"], "columns": columns});
            document["tables"]["logs"] = serde_json::json!(
                {"kind": "lake", "write": "append_only",
                 "columns": [key_column(), column("title", "text")]});
            document
        }

        fn with_scores(mut document: Value) -> Value {
            document["tables"]["scores"] = synced_entry(&["note"]);
            document
        }

        fn without(mut document: Value, retire: &[(&str, TableId)]) -> Value {
            for (label, _) in retire {
                document["tables"]
                    .as_object_mut()
                    .expect("tables")
                    .remove(*label);
            }
            document["retire"] = retire
                .iter()
                .map(
                    |(label, id)| serde_json::json!({"label": label, "table_id": id.0.to_string()}),
                )
                .collect();
            document
        }

        /// The SQLSTATE that `sql` is refused with, or `None` when it runs.
        async fn refused(session: &mut PgSession, sql: &str) -> Option<String> {
            session
                .execute(sql)
                .await
                .err()
                .map(|err| err.sqlstate().to_owned())
        }

        /// V1, V2: what the login reaches, and what it does not.
        #[tokio::test]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_the_login_reaches_every_table_and_nothing_of_stairs() {
            let mut project = Project::new().await;
            let document = with_scores(app_doc(&[]));
            let reply = project.applied(&document).await;
            project.live.table = Some(applied_table(&reply, "scores"));
            let input = project.live.input();
            assert!(project.live.sync(&input, &[(1, 10.0), (2, 20.0)]).await);
            assert_eq!(
                project.views().await,
                [
                    "events", "items", "logs", "orders", "per_day", "scores", "tasks"
                ]
            );
            // Row-level security on a stored table hides nothing from the string.
            let tasks = applied_table(&reply, "tasks").0.simple().to_string();
            project
                .live
                .run(&format!(
                    "ALTER TABLE public.t_{tasks} ENABLE ROW LEVEL SECURITY"
                ))
                .await;
            project
                .live
                .run(&format!(
                    "INSERT INTO public.t_{tasks} (id, title) VALUES (7, 'filled')"
                ))
                .await;
            let mut app = project.open().await;

            assert_eq!(
                lines(&mut app, "SELECT id, title FROM tasks").await,
                ["7|filled"]
            );
            for sql in [
                "INSERT INTO tasks (id, title) VALUES (1, 'a'), (2, 'b')",
                "INSERT INTO tasks (id, title) VALUES (1, 'c') \
                 ON CONFLICT (id) DO UPDATE SET title = excluded.title RETURNING id",
                "UPDATE tasks SET title = 'd' WHERE id = 2",
                "DELETE FROM tasks WHERE id = 7",
                "INSERT INTO events (id, title) VALUES (1, 'a'), (1, 'b')",
                "INSERT INTO logs (id, title) VALUES (1, 'a')",
                // A synced table: an edit of a pipeline column, an own column, a row, a removal.
                "UPDATE scores SET total = 99, note = 'mine' WHERE n = 1",
                "INSERT INTO scores (n, total, note) VALUES (3, 30, 'new')",
                "DELETE FROM scores WHERE n = 2",
            ] {
                execute(&mut app, sql).await;
            }
            assert_eq!(
                lines(&mut app, "SELECT id, title FROM tasks ORDER BY id").await,
                ["1|c", "2|d"]
            );
            assert!(project.live.sync(&input, &[(1, 11.0), (2, 21.0)]).await);
            assert_eq!(
                lines(&mut app, "SELECT n, total, note FROM scores ORDER BY n").await,
                ["1|99|mine", "3|30|new"],
                "a sync takes no edit back"
            );
            for table in ["events", "logs"] {
                let id = applied_table(&reply, table);
                let rows = if table == "events" { "2" } else { "1" };
                assert_eq!(project.saved_rows(id).await, [rows]);
            }
            for (sql, code) in [
                ("UPDATE events SET title = 'x'", "42501"),
                ("DELETE FROM logs", "42501"),
                ("UPDATE per_day SET n = 1", "42501"),
                (
                    "INSERT INTO events (id) VALUES (1) ON CONFLICT DO NOTHING",
                    "0A000",
                ),
            ] {
                assert_eq!(refused(&mut app, sql).await.as_deref(), Some(code), "{sql}");
            }

            // Nothing of stair's: every relation outside `public` and the catalogs, the stored
            // tables, `files` and the execution log.
            let others = project
                .live
                .lines(
                    "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c \
                     JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE c.relkind IN ('r', 'v', 'f', 'm', 'p') \
                       AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') \
                       AND (n.nspname <> 'public' OR c.relkind <> 'v' \
                            OR c.relname NOT IN ('events', 'items', 'logs', 'orders', 'per_day', 'scores', 'tasks'))",
                )
                .await;
            for schema in ["stair_files.", "stair_meta.", "stair_sync.", "stair_link."] {
                assert!(
                    others.iter().any(|name| name.starts_with(schema)),
                    "{schema} in {others:?}"
                );
            }
            for relation in &others {
                for sql in [
                    format!("SELECT * FROM {relation}"),
                    format!("DELETE FROM {relation}"),
                ] {
                    let code = refused(&mut app, &sql).await;
                    assert_eq!(code.as_deref(), Some("42501"), "{sql}");
                }
            }
            let schemas = project
                .live
                .lines(
                    "SELECT nspname FROM pg_namespace WHERE nspname NOT LIKE 'pg\\_%' \
                     AND nspname <> 'information_schema'",
                )
                .await;
            for schema in schemas {
                let sql = format!("CREATE TABLE \"{schema}\".mine (id int)");
                assert_eq!(
                    refused(&mut app, &sql).await.as_deref(),
                    Some("42501"),
                    "{sql}"
                );
            }
            for sql in ["CREATE TEMP TABLE mine (id int)", "CREATE SCHEMA mine"] {
                assert_eq!(
                    refused(&mut app, sql).await.as_deref(),
                    Some("42501"),
                    "{sql}"
                );
            }
            assert_eq!(
                lines(
                    &mut app,
                    "SELECT count(*) FROM pg_user_mappings WHERE umoptions IS NOT NULL"
                )
                .await,
                ["0"],
                "the link's password is shown to nobody else"
            );
            app.close().await;
            // Another project's database.
            let other = Project::new().await;
            other.applied(&app_doc(&[])).await;
            let refusal = project.connect(&other.live.database).await.err();
            assert_eq!(
                refusal.map(|err| err.sqlstate().to_owned()).as_deref(),
                Some("42501")
            );
            let id = OrgId::new(&project.live.org);
            let until = std::time::Instant::now() + Duration::from_secs(30);
            assert!(files_step(&id, &project.live.admin, until).await.is_ok());
            other.drop().await;
            project.drop().await;
        }

        /// V5: an apply that changes nothing waits for no transaction of the app.
        #[tokio::test]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_an_apply_that_changes_nothing_waits_for_no_reader() {
            let project = Project::new().await;
            let document = app_doc(&[]);
            project.applied(&document).await;
            let mut app = project.open().await;
            app.begin().await.expect("begin");
            // A plan of a Lake view takes its locks and asks the front for nothing.
            for view in ["tasks", "events", "logs", "per_day"] {
                execute(&mut app, &format!("EXPLAIN SELECT * FROM {view}")).await;
            }
            execute(&mut app, "INSERT INTO events (id, title) VALUES (1, 'a')").await;

            let started = std::time::Instant::now();
            let (_, warnings) = project.apply(&document).await;

            assert_eq!(warnings, Vec::<String>::new());
            assert!(
                started.elapsed() < Duration::from_secs(8),
                "{:?}",
                started.elapsed()
            );
            app.commit().await.expect("commit");
            app.close().await;
            project.drop().await;
        }

        /// V6: columns come while the app reads and inserts.
        #[tokio::test(flavor = "multi_thread")]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_columns_come_while_the_app_reads_and_writes() {
            let project = Project::new().await;
            project.applied(&app_doc(&[])).await;
            let mut app = project.open().await;
            let done = Arc::new(AtomicBool::new(false));
            let stop = done.clone();
            let used = tokio::spawn(async move {
                let mut rounds = 0_u64;
                while !stop.load(Ordering::SeqCst) {
                    // Each statement on the Operational table is a transaction of its own: a
                    // transaction that reads it and then writes it can deadlock with step 5,
                    // which locks the stored table in two moves (P12.48 PD7).
                    execute(
                        &mut app,
                        &format!("INSERT INTO tasks (id, title) VALUES ({rounds}, 'a')"),
                    )
                    .await;
                    app.begin().await.expect("begin");
                    for sql in [
                        "EXPLAIN SELECT * FROM events".to_owned(),
                        "SELECT * FROM tasks".to_owned(),
                        format!("INSERT INTO events (id, title) VALUES ({rounds}, 'a')"),
                    ] {
                        execute(&mut app, &sql).await;
                    }
                    app.commit().await.expect("commit");
                    rounds += 1;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                app.close().await;
                rounds
            });

            let mut extra = Vec::new();
            for round in 0..50 {
                extra.push(format!("c{round}"));
                let (_, warnings) = project.apply(&app_doc(&extra)).await;
                assert_eq!(warnings, Vec::<String>::new(), "round {round}");
                for view in ["tasks", "events"] {
                    let columns = project.columns(view).await;
                    assert_eq!(
                        columns.last(),
                        Some(&format!("c{round} bigint")),
                        "{view} {columns:?}"
                    );
                }
            }
            done.store(true, Ordering::SeqCst);
            assert!(used.await.expect("the app met no error") > 0);
            project.drop().await;
        }

        /// V7: a materialized view loses a column, takes one in the middle and widens a type.
        #[tokio::test]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_a_materialized_view_that_changes_shape_is_made_again() {
            let project = Project::new().await;
            let document = app_doc(&[]);
            project.applied(&document).await;
            let mut app = project.open().await;
            for columns in [
                &[("n", "bigint")][..],
                &[("n", "bigint"), ("total", "double precision")],
                &[
                    ("n", "bigint"),
                    ("kind", "text"),
                    ("total", "double precision"),
                ],
                &[
                    ("n", "integer"),
                    ("kind", "text"),
                    ("total", "double precision"),
                ],
                &[
                    ("n", "bigint"),
                    ("kind", "text"),
                    ("total", "double precision"),
                ],
            ] {
                project
                    .shapes
                    .lock()
                    .unwrap()
                    .insert("v_per_day".to_owned(), shape(columns));
                let (_, warnings) = project.apply(&document).await;
                assert_eq!(warnings, Vec::<String>::new());
                let want: Vec<String> = columns
                    .iter()
                    .map(|(name, ty)| format!("{name} {ty}"))
                    .collect();
                assert_eq!(project.columns("per_day").await, want);
                execute(&mut app, "EXPLAIN SELECT * FROM per_day").await;
            }
            app.close().await;
            project.drop().await;
        }

        /// V8: the extension is missing and then installed; the address comes later.
        #[tokio::test]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_a_missing_address_or_extension_leaves_only_the_lake_tables_out() {
            let project = Project::new().await;
            *project.front.lock().unwrap() = None;
            let document = app_doc(&[]);

            let (_, warnings) = project.apply(&document).await;
            assert_eq!(warnings.len(), 1, "{warnings:?}");
            assert!(
                warnings[0].contains("STAIR_LAKE_FRONT_ADDRESS"),
                "{warnings:?}"
            );
            assert!(warnings[0].contains("`events`"), "{warnings:?}");
            assert_eq!(project.views().await, ["tasks"]);

            *project.front.lock().unwrap() = Some(front());
            let (_, warnings) = project.apply(&document).await;
            assert_eq!(warnings.len(), 1, "{warnings:?}");
            assert!(
                warnings[0].contains("CREATE EXTENSION postgres_fdw"),
                "{warnings:?}"
            );
            assert_eq!(project.views().await, ["tasks"]);

            project.install_extension().await;
            let (_, warnings) = project.apply(&document).await;
            assert_eq!(warnings, Vec::<String>::new());
            assert_eq!(
                project.views().await,
                ["events", "items", "logs", "orders", "per_day", "tasks"]
            );

            // A front that moved is in the server's options after the next apply.
            project.front.lock().unwrap().as_mut().expect("front").port = 2;
            project.apply(&document).await;
            assert_eq!(
                project
                    .live
                    .lines("SELECT srvoptions::text LIKE '%port=2,%' FROM pg_foreign_server")
                    .await,
                ["t"]
            );
            project.drop().await;
        }

        /// V9: after a purge the login reads no old rows, and the next table of the name has a
        /// view.
        #[tokio::test]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_a_purge_frees_the_name_for_the_next_table() {
            let project = Project::new().await;
            let document = app_doc(&[]);
            let reply = project.applied(&document).await;
            let tasks = applied_table(&reply, "tasks");
            let events = applied_table(&reply, "events");
            let mut app = project.open().await;
            execute(&mut app, "INSERT INTO tasks (id, title) VALUES (1, 'old')").await;
            execute(&mut app, "INSERT INTO events (id, title) VALUES (1, 'old')").await;

            let retired = without(document.clone(), &[("tasks", tasks), ("events", events)]);
            project.apply(&retired).await;
            assert_eq!(
                lines(&mut app, "SELECT title FROM tasks").await,
                ["old"],
                "a retired table is read"
            );
            assert_eq!(
                refused(&mut app, "INSERT INTO tasks (id) VALUES (2)")
                    .await
                    .as_deref(),
                Some("42501")
            );
            assert_eq!(
                refused(&mut app, "INSERT INTO events (id) VALUES (2)")
                    .await
                    .as_deref(),
                Some("42501")
            );

            // A view in use answers as a table in use, and the purge can be sent again.
            app.begin().await.expect("begin");
            execute(&mut app, "SELECT * FROM tasks").await;
            let busy = project
                .live
                .purge("tasks", tasks)
                .await
                .expect_err("in use");
            assert_eq!(busy.code(), Code::Unavailable, "{busy:?}");
            app.commit().await.expect("commit");
            project.live.purge("tasks", tasks).await.expect("purges");
            project.live.purge("events", events).await.expect("purges");
            assert_eq!(project.saved_rows(events).await, ["0"]);

            let mut without_view = document.clone();
            for table in ["tasks", "events"] {
                without_view["tables"]
                    .as_object_mut()
                    .expect("tables")
                    .remove(table);
            }
            without_view["materialized_views"] = serde_json::json!([]);
            without_view["pipelines"] = serde_json::json!([]);
            project.apply(&without_view).await;
            assert_eq!(
                project.views().await,
                ["items", "logs", "orders", "per_day"]
            );
            let request = stair_control::pb::org::PurgeOutputRequest {
                org_id: project.live.org.clone(),
                name: "per_day".to_owned(),
                by: BY.to_owned(),
            };
            project
                .live
                .fx
                .service
                .purge_output(timed(request))
                .await
                .expect("purges the view");
            assert_eq!(project.views().await, ["items", "logs", "orders"]);
            assert_eq!(
                project
                    .live
                    .lines(
                        "SELECT relname FROM pg_class WHERE relnamespace = \
                         'stair_link'::regnamespace AND relkind = 'f' ORDER BY 1"
                    )
                    .await,
                ["items", "logs", "orders"]
            );

            let (_, warnings) = project.apply(&document).await;
            assert_eq!(warnings, Vec::<String>::new());
            assert_eq!(
                project.views().await,
                ["events", "items", "logs", "orders", "per_day", "tasks"]
            );
            assert_eq!(lines(&mut app, "SELECT count(*) FROM tasks").await, ["0"]);
            execute(&mut app, "INSERT INTO events (id, title) VALUES (3, 'new')").await;
            app.close().await;
            project.drop().await;
        }

        /// V22: a Lake table retires while the app inserts into it. No worker runs.
        #[tokio::test(flavor = "multi_thread")]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_a_retirement_does_not_wait_for_the_apps_rows() {
            let project = Project::new().await;
            let document = app_doc(&[]);
            let reply = project.applied(&document).await;
            let events = applied_table(&reply, "events");
            let mut app = project.open().await;
            let inserting = tokio::spawn(async move {
                let mut rows = 0_u64;
                loop {
                    let sql = format!("INSERT INTO events (id, title) VALUES ({rows}, 'a')");
                    if let Some(code) = refused(&mut app, &sql).await {
                        app.close().await;
                        return (rows, code);
                    }
                    rows += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            });
            // One row that is not committed when the retirement comes.
            let mut open = project
                .connect(&project.live.database)
                .await
                .expect("connects");
            open.begin().await.expect("begin");
            execute(
                &mut open,
                "INSERT INTO events (id, title) VALUES (-1, 'open')",
            )
            .await;

            let retired = without(document, &[("events", events)]);
            let (_, warnings) = project.apply(&retired).await;

            assert_eq!(warnings, Vec::<String>::new());
            let (rows, code) = tokio::time::timeout(Duration::from_secs(10), inserting)
                .await
                .expect("the inserts end")
                .expect("app");
            assert!(rows > 0);
            assert_eq!(code, "42501");
            assert_eq!(project.saved_rows(events).await, ["0"]);
            // The row of the open transaction comes after the cut; the next apply deletes it.
            open.commit().await.expect("commit");
            assert_eq!(project.saved_rows(events).await, ["1"]);
            project.apply(&retired).await;
            assert_eq!(project.saved_rows(events).await, ["0"]);
            assert_eq!(
                refused(&mut open, "INSERT INTO events (id) VALUES (9)")
                    .await
                    .as_deref(),
                Some("42501")
            );
            open.close().await;
            project.drop().await;
        }

        // --- P13.13 ticket 8: the project's login, in the apply and beside it -------

        /// The server's own address, on this machine, so a string signs in as it is.
        fn public_address() -> crate::config::PublicAddress {
            crate::config::PublicAddress {
                host: env("STAIR_ORG_PG_HOST"),
                port: env("STAIR_ORG_PG_PORT").parse().expect("port"),
            }
        }

        /// What the operator does once: no database of the server takes a connection from
        /// every role.
        async fn close_server() {
            let mut su = superuser(None).await;
            let open = lines(
                &mut su,
                "SELECT d.datname FROM pg_database d WHERE d.datallowconn AND EXISTS (SELECT 1 \
                 FROM aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a \
                 WHERE a.grantee = 0 AND a.privilege_type = 'CONNECT')",
            )
            .await;
            for name in open {
                execute(
                    &mut su,
                    &format!("REVOKE CONNECT ON DATABASE \"{name}\" FROM PUBLIC"),
                )
                .await;
            }
            execute(
                &mut su,
                &format!(
                    "GRANT CONNECT ON DATABASE postgres TO {}",
                    env("STAIR_ORG_PG_USER")
                ),
            )
            .await;
            su.close().await;
        }

        /// A plain connection with a connection string.
        async fn sign_in(url: &str) -> Result<PgSession, WriteError> {
            PgConfig::from_url(url)
                .expect("a connection string")
                .connect()
                .await
        }

        impl Project {
            fn wave(&mut self) -> &mut LakeWave {
                let wave = self.live.fx.service.lake.as_mut().expect("wave");
                Arc::get_mut(wave).expect("no call is running")
            }

            /// What a controller with the public address does with the project's login.
            fn enable_logins(&mut self) {
                let logins = DatabaseLogins::new(
                    self.live.admin.clone(),
                    Some(public_address()),
                    self.front.lock().unwrap().clone(),
                    true,
                    None,
                );
                self.wave().logins = Some(Arc::new(logins));
            }

            async fn with_logins() -> Project {
                close_server().await;
                let mut project = Project::new().await;
                project.enable_logins();
                let pg = project.live.admin.clone();
                project.wave().drop_database = Box::new(move |org| {
                    let pg = pg.clone();
                    Box::pin(async move { drop_org_database(&pg, org).await })
                });
                project
            }

            /// The first apply makes the database, in which an administrator then installs
            /// the extension.
            async fn install_extension_after(&self, document: &Value) {
                self.apply(document).await;
                self.install_extension().await;
            }

            async fn login_of(&self, org: &str) -> Result<DatabaseLoginResponse, Status> {
                let request = DatabaseLoginRequest {
                    org_id: org.to_owned(),
                    by: BY.to_owned(),
                };
                StairOrg::get_database_login(&self.live.fx.service, Request::new(request))
                    .await
                    .map(Response::into_inner)
            }

            async fn login_reply(&self) -> DatabaseLoginResponse {
                self.login_of(&self.live.org).await.expect("login")
            }

            async fn change(&self) -> Result<DatabaseLoginResponse, Status> {
                let request = DatabaseLoginRequest {
                    org_id: self.live.org.clone(),
                    by: BY.to_owned(),
                };
                StairOrg::change_database_password(&self.live.fx.service, Request::new(request))
                    .await
                    .map(Response::into_inner)
            }

            async fn destroy_org(&self, org: &str) {
                let mut request = Request::new(DestroyOrgRequest {
                    org_id: org.to_owned(),
                    by: BY.to_owned(),
                });
                request.set_timeout(Duration::from_secs(60));
                self.live
                    .fx
                    .service
                    .destroy_org(request)
                    .await
                    .expect("destroy");
            }

            /// Destroys the fixture's project, and asserts that nothing of its login stays.
            async fn destroyed(self) {
                let login = self.login();
                self.destroy_org(&self.live.org).await;
                assert_gone(&login).await;
            }
        }

        /// Neither the login's role nor its database is on the server.
        async fn assert_gone(login: &AppLogin) {
            let mut su = superuser(None).await;
            let left = lines(
                &mut su,
                &format!(
                    "SELECT rolname FROM pg_roles WHERE rolname = '{}' \
                     UNION ALL SELECT datname FROM pg_database WHERE datname = '{}'",
                    login.role(),
                    login.database()
                ),
            )
            .await;
            su.close().await;
            assert_eq!(left, Vec::<String>::new());
        }

        async fn stored_login(project: &Project) -> bool {
            let store = Arc::clone(&project.live.fx.sql) as Arc<dyn stair_catalog::CredentialStore>;
            store
                .database_login(&OrgId::new(&project.live.org))
                .await
                .expect("catalog")
                .is_some()
        }

        /// V24: a new project has its string with no table, and an older one after its next
        /// apply.
        #[tokio::test]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_a_new_and_an_older_project_have_their_string_after_an_apply() {
            let mut project = Project::with_logins().await;

            // Created, with no table.
            let request = create_request(DeployId::new(Uuid::from_u128(0x1313)));
            let created = project
                .live
                .fx
                .service
                .create_org(from_table_api(request))
                .await
                .expect("create")
                .into_inner();
            let reply = project.login_of(&created.org_id).await.expect("login");
            assert_eq!((reply.state.as_str(), reply.reason.as_str()), ("ready", ""));
            let app = sign_in(&reply.url).await.expect("the string signs in");
            app.close().await;
            project.destroy_org(&created.org_id).await;
            assert_gone(&AppLogin::of(&OrgId::new(&created.org_id))).await;

            // Applied by a controller that had no address.
            let document = app_doc(&[]);
            let held = project.wave().app_objects.take();
            project.wave().logins = None;
            project.apply(&document).await;
            let refused = project.login_of(&project.live.org).await.expect_err("none");
            assert_eq!(refused.code(), Code::FailedPrecondition);
            assert!(!stored_login(&project).await);

            // The address is set: the next apply gives the string.
            project.wave().app_objects = held;
            project.enable_logins();
            let none = project.login_reply().await;
            assert_eq!(
                (none.state.as_str(), none.reason.as_str(), none.url.as_str()),
                ("none", "next_deploy", "")
            );
            project.apply(&document).await;
            let ready = project.login_reply().await;
            assert_eq!(ready.state, "ready");
            assert_eq!(ready.lake, "no_extension");
            let mut app = sign_in(&ready.url).await.expect("the string signs in");
            execute(&mut app, "INSERT INTO tasks (id, title) VALUES (1, 'a')").await;

            project.install_extension().await;
            project.apply(&document).await;
            execute(&mut app, "INSERT INTO events (id, title) VALUES (1, 'a')").await;
            let ready_with_lake = project.login_reply().await;
            assert_eq!(ready_with_lake.url, ready.url);
            assert_eq!(ready_with_lake.lake, "ready");
            assert_eq!(
                (ready_with_lake.waiting_rows, ready_with_lake.refused_rows),
                (Some(1), Some(0))
            );
            app.close().await;

            // The change answers the new string, and reads nothing in the project's database.
            let changed = project.change().await.expect("change");
            assert_eq!(changed.state, "ready");
            assert_eq!(changed.lake, "");
            assert_eq!((changed.waiting_rows, changed.refused_rows), (None, None));
            assert_ne!(changed.url, ready.url);
            assert_eq!(project.login_reply().await.url, changed.url);
            assert!(sign_in(&ready.url).await.is_err());
            sign_in(&changed.url).await.expect("new").close().await;
            project.destroyed().await;
        }

        /// V23 in an apply: a database open to every login is a warning, never a failure.
        #[tokio::test]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_an_open_database_is_a_warning_of_the_apply() {
            let project = Project::with_logins().await;
            let open = format!("p1313_open_apply_{}", std::process::id());
            let mut su = superuser(None).await;
            execute(&mut su, &format!("CREATE DATABASE {open}")).await;

            let document = app_doc(&[]);
            project.install_extension_after(&document).await;
            let (_, warnings) = project.apply(&document).await;

            assert_eq!(warnings.len(), 1, "{warnings:?}");
            assert!(warnings[0].contains(&open), "{warnings:?}");
            let none = project.login_reply().await;
            assert_eq!(
                (none.state.as_str(), none.reason),
                ("none", format!("open_database:{open}"))
            );
            let refused = project.change().await.expect_err("refused");
            assert_eq!(refused.code(), Code::FailedPrecondition);
            assert_eq!(
                refused.message(),
                format!("database_login_unavailable: open_database:{open}")
            );

            execute(&mut su, &format!("DROP DATABASE {open}")).await;
            su.close().await;
            let (_, warnings) = project.apply(&document).await;
            assert_eq!(warnings, Vec::<String>::new());
            let ready = project.login_reply().await;
            sign_in(&ready.url).await.expect("signs in").close().await;
            project.destroyed().await;
        }

        /// V29: a change of the password waits for no apply.
        #[tokio::test]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_a_password_change_waits_for_no_apply() {
            let project = Project::with_logins().await;
            project.applied(&app_doc(&[])).await;
            let before = project.login_reply().await.url;

            // Something holds a table that the apply reads, so it hangs in the project's
            // database with the org lock and a session permit.
            let mut held = superuser(Some(&project.live.database)).await;
            execute(&mut held, "BEGIN").await;
            execute(
                &mut held,
                "LOCK TABLE stair_meta.table_binding IN ACCESS EXCLUSIVE MODE",
            )
            .await;
            let applying = tokio::spawn(send(
                project.live.fx.service.clone(),
                project.live.org.clone(),
                app_doc(&["added".to_owned()]).to_string(),
            ));
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert!(!applying.is_finished(), "the apply hangs");

            let changed = tokio::time::timeout(Duration::from_secs(10), project.change())
                .await
                .expect("the change waits for no apply")
                .expect("change");

            assert!(!applying.is_finished(), "the apply still hangs");
            assert_ne!(changed.url, before);
            sign_in(&changed.url).await.expect("new").close().await;
            execute(&mut held, "COMMIT").await;
            held.close().await;
            applying.await.expect("task").expect("apply");
            assert_eq!(project.login_reply().await.url, changed.url);
            project.destroyed().await;
        }

        /// E4: a drop closes the login and forgets its password; a destroy removes it.
        #[tokio::test]
        #[ignore = "needs STAIR_ORG_PG_*"]
        async fn p1313_a_drop_closes_the_login_and_a_destroy_removes_it() {
            let project = Project::with_logins().await;
            project.applied(&app_doc(&[])).await;
            let url = project.login_reply().await.url;
            let mut app = sign_in(&url).await.expect("signs in");
            assert!(stored_login(&project).await);

            StairOrg::drop_org(
                &project.live.fx.service,
                Request::new(DropOrgRequest {
                    org_id: project.live.org.clone(),
                    by: BY.to_owned(),
                }),
            )
            .await
            .expect("drop");

            assert!(
                app.execute("SELECT 1").await.is_err(),
                "the connection ends"
            );
            assert!(sign_in(&url).await.is_err());
            assert!(!stored_login(&project).await);
            let mut su = superuser(None).await;
            let closed = lines(
                &mut su,
                &format!(
                    "SELECT rolcanlogin::text FROM pg_roles WHERE rolname = '{}'",
                    project.login().role()
                ),
            )
            .await;
            su.close().await;
            assert_eq!(closed, ["false"], "the data and the role are kept");
            assert_eq!(project.login_reply().await.reason, "next_deploy");
            project.destroyed().await;
        }
    }
}

// P13.7 A4: one live org per single-org installation.

impl Fixture {
    async fn single_org() -> Self {
        let mut fx = Self::new().await;
        let binding: Arc<dyn InstanceBinding> = Arc::clone(&fx.sql) as _;
        fx.service = fx
            .service
            .clone()
            .with_tenancy(Tenancy::SingleOrg, Some(binding));
        fx
    }

    async fn bound(&self) -> Option<OrgId> {
        InstanceBinding::bound(self.sql.as_ref())
            .await
            .expect("binding")
    }

    async fn document_of(&self, org: &str) -> Option<stair_catalog::StoredOrgDocument> {
        self.sql
            .org_document(&OrgId::new(org))
            .await
            .expect("documents")
    }
}

async fn plan_for(
    service: &StairOrgService,
    org: &str,
    document: &str,
    base_revision: Option<String>,
) -> Result<PlanOrgDocumentResponse, Status> {
    let request = PlanOrgDocumentRequest {
        org_id: org.to_owned(),
        document: document.to_owned(),
        base_revision,
        deploy: false,
        source_destination: false,
    };
    service
        .plan_org_document(timed(request))
        .await
        .map(Response::into_inner)
}

fn assert_bound_elsewhere(status: &Status, held: &str) {
    assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
    assert_eq!(status.message(), format!("instance_bound: {held}"));
}

#[tokio::test]
async fn single_org_the_first_apply_binds_and_another_org_writes_nothing() {
    let fx = Fixture::single_org().await;
    let orders = doc(&["orders"], &[]);
    fx.apply(&orders).await.expect("the first org");
    assert_eq!(fx.bound().await, Some(OrgId::new(ORG)));
    let provisions = *fx.seam.calls.lock().unwrap();

    let applied = apply_doc(&fx.service, "beta", &orders).await;
    let planned = plan_for(&fx.service, "beta", &orders, None).await;

    assert_bound_elsewhere(&applied.expect_err("apply"), ORG);
    assert_bound_elsewhere(&planned.expect_err("plan"), ORG);
    assert!(fx.document_of("beta").await.is_none());
    let namespace = fx.store.namespace(Namespace::Org(OrgId::new("beta"))).await;
    assert!(namespace.is_none());
    assert_eq!(*fx.seam.calls.lock().unwrap(), provisions);

    // The bound org plans and applies again.
    let revision = fx.document_of(ORG).await.map(|stored| stored.revision);
    plan_for(&fx.service, ORG, &orders, revision)
        .await
        .expect("plan");
    fx.apply(&orders).await.expect("apply again");
}

#[tokio::test]
async fn single_org_another_org_with_a_stored_document_is_refused() {
    let fx = Fixture::single_org().await;
    fx.apply(EMPTY_SOURCES).await.expect("the first org");
    let beta = OrgId::new("beta");
    assert!(
        fx.sql
            .put_org_document(&beta, None, "{}", BY)
            .await
            .expect("write")
    );
    let revision = fx.document_of("beta").await.map(|stored| stored.revision);

    let applied = apply_doc_with_base(&fx.service, "beta", EMPTY_SOURCES, revision.clone()).await;
    let planned = plan_for(&fx.service, "beta", EMPTY_SOURCES, revision).await;

    assert_bound_elsewhere(&applied.expect_err("apply"), ORG);
    assert_bound_elsewhere(&planned.expect_err("plan"), ORG);
}

#[tokio::test]
async fn single_org_a_plan_binds_nothing() {
    let fx = Fixture::single_org().await;

    plan_for(&fx.service, ORG, EMPTY_SOURCES, None)
        .await
        .expect("plan");
    plan_for(&fx.service, "beta", EMPTY_SOURCES, None)
        .await
        .expect("another plan");

    assert_eq!(fx.bound().await, None);
}

#[tokio::test]
async fn single_org_two_first_applies_bind_one_of_them() {
    let fx = Fixture::single_org().await;

    let (acme, beta) = tokio::join!(
        apply_doc(&fx.service, ORG, EMPTY_SOURCES),
        apply_doc(&fx.service, "beta", EMPTY_SOURCES),
    );

    let winner = fx.bound().await.expect("one is bound");
    assert_ne!(acme.is_ok(), beta.is_ok());
    let refused = acme.and(beta).expect_err("the other one");
    assert_bound_elsewhere(&refused, winner.as_str());
    let documents = fx.sql.list_org_documents().await.expect("documents");
    assert_eq!(documents.len(), 1);
}

#[tokio::test]
async fn single_org_a_first_apply_whose_probe_fails_leaves_no_binding() {
    let fx = Fixture::single_org().await;
    fx.seam.set(Script::OrgDatabase);

    fx.apply(&doc(&["orders"], &[]))
        .await
        .expect_err("the probe fails");

    assert_eq!(fx.bound().await, None);
    assert!(fx.document_of(ORG).await.is_none());
    fx.seam.set(Script::Ready);
    apply_doc(&fx.service, "beta", EMPTY_SOURCES)
        .await
        .expect("the installation is free");
}

#[tokio::test]
async fn single_org_a_failed_apply_of_a_stored_document_keeps_the_binding() {
    let fx = Fixture::single_org().await;
    fx.apply(&doc(&["orders"], &[])).await.expect("applies");
    fx.seam.set(Script::OrgDatabase);

    fx.apply(&doc(&["orders", "lots"], &[]))
        .await
        .expect_err("a later apply fails");

    assert_eq!(fx.bound().await, Some(OrgId::new(ORG)));
}

#[tokio::test]
async fn single_org_create_org_is_unimplemented() {
    let mut fx = Fixture::single_org().await;
    let records = Arc::clone(&fx.sql) as Arc<dyn stair_catalog::OrgRecords>;
    fx.service = fx.service.clone().with_records(records);

    let as_member = create(&fx).await.expect_err("closed");
    let as_superadmin = create_as(&fx.service, CREATOR, true, "")
        .await
        .expect_err("closed to a superadmin too");

    assert_eq!(as_member.code(), Code::Unimplemented);
    assert_eq!(as_superadmin.code(), Code::Unimplemented);
    assert!(fx.sql.all().await.expect("records").is_empty());
}

#[tokio::test]
async fn single_org_without_a_binding_refuses_a_new_org() {
    let mut fx = Fixture::new().await;
    fx.service = fx.service.clone().with_tenancy(Tenancy::SingleOrg, None);

    let applied = fx.apply(EMPTY_SOURCES).await.expect_err("apply");
    let planned = plan_for(&fx.service, ORG, EMPTY_SOURCES, None)
        .await
        .expect_err("plan");

    assert_eq!(applied.code(), Code::FailedPrecondition);
    assert_eq!(planned.code(), Code::FailedPrecondition);
    assert!(fx.document_of(ORG).await.is_none());
}

#[tokio::test]
async fn single_org_drop_frees_the_installation_and_the_id_stays_used() {
    let fx = Fixture::single_org().await;
    fx.apply(&doc(&["orders"], &[])).await.expect("applies");

    fx.drop_org().await.expect("drops");

    assert_eq!(fx.bound().await, None);
    let again = fx.apply(EMPTY_SOURCES).await.expect_err("dropped");
    assert_eq!(again.code(), Code::FailedPrecondition);
    assert_eq!(fx.bound().await, None);
    apply_doc(&fx.service, "beta", EMPTY_SOURCES)
        .await
        .expect("a new org at once");
    assert_eq!(fx.bound().await, Some(OrgId::new("beta")));
    let again = fx.apply(EMPTY_SOURCES).await.expect_err("still refused");
    assert_bound_elsewhere(&again, "beta");
}

#[tokio::test]
async fn single_org_destroy_frees_the_installation() {
    let fx = Fixture::single_org().await;
    fx.apply(&doc(&["orders"], &[])).await.expect("applies");

    fx.destroy().await.expect("destroys");

    assert_eq!(fx.bound().await, None);
    apply_doc(&fx.service, "beta", EMPTY_SOURCES)
        .await
        .expect("a new org");
}

#[tokio::test]
async fn single_org_a_failed_destroy_keeps_the_binding() {
    let mut fx = Fixture::single_org().await;
    fx.apply(&doc(&["orders"], &[])).await.expect("applies");
    let mut refusing = wave(&fx.sql, &fx.store, &fx.seam);
    refusing.drop_database = Box::new(|_| Box::pin(async { Err(OrgFailure::Deadline) }));
    fx.service = fx.service.clone().with_lake_wave(refusing);

    fx.destroy().await.expect_err("the database stays");

    assert_eq!(fx.bound().await, Some(OrgId::new(ORG)));
    assert!(fx.document_of(ORG).await.is_some());
}

/// Fails the test if a multi-org installation touches the binding.
struct UntouchedBinding;

#[async_trait]
impl InstanceBinding for UntouchedBinding {
    async fn bind(&self, _: &OrgId) -> Result<BindOutcome, stair_catalog::OrgDocumentError> {
        unreachable!("MultiOrg binds nothing")
    }

    async fn bound(&self) -> Result<Option<OrgId>, stair_catalog::OrgDocumentError> {
        unreachable!("MultiOrg reads no binding")
    }

    async fn clear_if(&self, _: &OrgId) -> Result<bool, stair_catalog::OrgDocumentError> {
        unreachable!("MultiOrg clears nothing")
    }

    async fn live_orgs(&self) -> Result<Vec<OrgId>, stair_catalog::OrgDocumentError> {
        unreachable!("MultiOrg lists no live org")
    }
}

#[tokio::test]
async fn single_org_off_every_org_applies_and_the_binding_is_never_touched() {
    let mut fx = creating(1, 8).await;
    let binding: Arc<dyn InstanceBinding> = Arc::new(UntouchedBinding);
    fx.service = fx
        .service
        .clone()
        .with_tenancy(Tenancy::MultiOrg(limits(1, 8)), Some(binding));

    for org in [ORG, "beta", "globex"] {
        plan_for(&fx.service, org, EMPTY_SOURCES, None)
            .await
            .expect("plan");
        apply_doc(&fx.service, org, EMPTY_SOURCES)
            .await
            .expect("apply");
    }
    create(&fx).await.expect("under the cap");
    let capped = create(&fx).await.expect_err("past the cap");
    fx.seam.set(Script::OrgDatabase);
    apply_doc(&fx.service, "initech", &doc(&["orders"], &[]))
        .await
        .expect_err("a failed first apply");
    fx.drop_org().await.expect("drops");
    fx.destroy().await.expect("destroys");

    assert_eq!(capped.message(), "org cap");
    assert_eq!(fx.bound().await, None);
}

// P13.7 A4-D6: boot and over-limit.

impl Fixture {
    /// Applies and drops as a multi-org installation, then boots single-org on the same catalog.
    async fn booted(bound: Option<&str>, live: &[&str], dropped: &[&str]) -> Self {
        let mut fx = Self::new().await;
        for org in live.iter().chain(dropped) {
            apply_doc(&fx.service, org, EMPTY_SOURCES)
                .await
                .expect("applies");
        }
        for org in dropped {
            drop_of(&fx.service, org).await;
        }
        let sql = Arc::clone(&fx.sql);
        let binding: Arc<dyn InstanceBinding> = Arc::clone(&sql) as _;
        if let Some(bound) = bound {
            binding.bind(&OrgId::new(bound)).await.expect("binds");
        }
        let over_limit = Arc::default();
        Tenancy::SingleOrg
            .settle_at_boot(binding.as_ref(), &over_limit)
            .await
            .expect("boots");
        fx.service = fx
            .service
            .clone()
            .with_tenancy(Tenancy::SingleOrg, Some(binding))
            .with_over_limit(over_limit)
            .with_records(sql);
        fx
    }
}

async fn drop_of(service: &StairOrgService, org: &str) {
    service
        .drop_org(Request::new(DropOrgRequest {
            org_id: org.to_owned(),
            by: BY.to_owned(),
        }))
        .await
        .expect("drops");
}

async fn destroy_of(service: &StairOrgService, org: &str) {
    service
        .destroy_org(timed(DestroyOrgRequest {
            org_id: org.to_owned(),
            by: BY.to_owned(),
        }))
        .await
        .expect("destroys");
}

fn assert_over_limit(status: &Status, live: &str) {
    assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
    assert_eq!(status.message(), format!("instance_over_limit: {live}"));
}

#[tokio::test]
async fn single_org_boot_settles_every_row_of_the_table() {
    /// Binding, live orgs, dropped orgs, binding after boot, orgs that over-limit names.
    type Row = (
        Option<&'static str>,
        &'static [&'static str],
        &'static [&'static str],
        Option<&'static str>,
        Option<&'static str>,
    );
    let rows: [Row; 12] = [
        (None, &[], &[], None, None),
        (None, &["acme"], &[], Some("acme"), None),
        (Some("ghost"), &[], &[], None, None),
        (Some("ghost"), &["acme"], &[], Some("acme"), None),
        (
            Some("ghost"),
            &["acme", "beta"],
            &[],
            None,
            Some("acme, beta"),
        ),
        (Some("gone"), &[], &["gone"], None, None),
        (Some("gone"), &["beta"], &["gone"], Some("beta"), None),
        (Some("acme"), &["acme"], &[], Some("acme"), None),
        (
            Some("acme"),
            &["acme", "beta", "globex"],
            &[],
            Some("acme"),
            Some("acme, beta, globex"),
        ),
        (
            Some("gone"),
            &["acme", "beta"],
            &["gone"],
            None,
            Some("acme, beta"),
        ),
        (None, &["acme", "beta"], &[], None, Some("acme, beta")),
        // Two orgs of which one is dropped boots normally.
        (None, &["beta"], &["acme"], Some("beta"), None),
    ];

    for row @ (bound, live, dropped, after, over) in rows {
        let fx = Fixture::booted(bound, live, dropped).await;

        assert_eq!(fx.bound().await, after.map(OrgId::new), "{row:?}");
        let asked = after.or_else(|| live.first().copied()).unwrap_or("initech");
        let revision = fx.document_of(asked).await.map(|stored| stored.revision);
        let planned = plan_for(&fx.service, asked, EMPTY_SOURCES, revision).await;
        match over {
            Some(named) => assert_over_limit(&planned.expect_err("over"), named),
            None => assert!(planned.is_ok(), "{row:?}: {planned:?}"),
        }
    }
}

/// The RPC names of `StairOrg`, so a new one must be put on one side of over-limit here.
fn org_rpcs() -> impl Iterator<Item = &'static str> {
    include_str!("../../../../crates/stair-control/proto/org.proto")
        .lines()
        .filter_map(|line| line.trim().strip_prefix("rpc "))
        .filter_map(|line| line.split('(').next())
}

/// Calls one RPC for `acme`. `DropOrg` and `DestroyOrg` are left to the test.
async fn call_rpc(service: &StairOrgService, rpc: &str) -> Option<Result<(), Status>> {
    let org = || ORG.to_owned();
    let by = || BY.to_owned();
    let login = || DatabaseLoginRequest {
        org_id: org(),
        by: by(),
    };
    Some(match rpc {
        "ApplyOrgDocument" => apply_doc(service, ORG, EMPTY_SOURCES).await.map(|_| ()),
        "PlanOrgDocument" => plan_for(service, ORG, EMPTY_SOURCES, None)
            .await
            .map(|_| ()),
        "CreateOrg" => service
            .create_org(from_table_api(CreateOrgRequest::default()))
            .await
            .map(|_| ()),
        "SetOrgApp" => service
            .set_org_app(timed(SetOrgAppRequest::default()))
            .await
            .map(|_| ()),
        "RetireTable" => service
            .retire_table(timed(RetireTableRequest::default()))
            .await
            .map(|_| ()),
        "PurgeTable" => service
            .purge_table(timed(PurgeTableRequest::default()))
            .await
            .map(|_| ()),
        "PurgeOutput" => service
            .purge_output(timed(PurgeOutputRequest::default()))
            .await
            .map(|_| ()),
        "GiveBack" => service
            .give_back(timed(GiveBackRequest::default()))
            .await
            .map(|_| ()),
        "ChangeDatabasePassword" => service
            .change_database_password(timed(login()))
            .await
            .map(|_| ()),
        "GetDatabaseLogin" => service.get_database_login(timed(login())).await.map(|_| ()),
        "GetOrgDocument" => service
            .get_org_document(timed(GetOrgDocumentRequest { org_id: org() }))
            .await
            .map(|_| ()),
        "GetOrgState" => service
            .get_org_state(timed(GetOrgStateRequest { org_id: org() }))
            .await
            .map(|_| ()),
        "ListOrgs" => service
            .list_orgs(timed(ListOrgsRequest::default()))
            .await
            .map(|_| ()),
        "DropOrg" | "DestroyOrg" => return None,
        other => panic!("`{other}`: does over-limit refuse it?"),
    })
}

#[tokio::test]
async fn single_org_boot_over_limit_refuses_every_write_and_answers_reads() {
    let fx = Fixture::booted(None, &["acme", "beta"], &[]).await;
    let stored = fx.stored_document().await;

    for rpc in org_rpcs() {
        let Some(answer) = call_rpc(&fx.service, rpc).await else {
            continue;
        };
        match rpc {
            "GetOrgDocument" | "GetOrgState" | "ListOrgs" => {
                assert!(answer.is_ok(), "{rpc}: {answer:?}");
            }
            // A read, refused here only because the fixture serves no login.
            "GetDatabaseLogin" => {
                let refused = answer.expect_err("no login");
                assert!(!refused.message().starts_with("instance_"), "{refused}");
            }
            _ => assert_over_limit(&answer.expect_err(rpc), "acme, beta"),
        }
    }

    assert_eq!(fx.stored_document().await, stored);
    assert_eq!(fx.bound().await, None);
}

#[tokio::test]
async fn single_org_boot_over_limit_ends_at_one_live_org_without_a_restart() {
    for destroy in [false, true] {
        let fx = Fixture::booted(Some("acme"), &["acme", "beta", "globex"], &[]).await;
        let remove = async |org: &str| {
            if destroy {
                destroy_of(&fx.service, org).await;
            } else {
                drop_of(&fx.service, org).await;
            }
        };
        let plan = async |org: &str| {
            let revision = fx.document_of(org).await.map(|stored| stored.revision);
            plan_for(&fx.service, org, EMPTY_SOURCES, revision).await
        };

        // The bound org goes: the binding is cleared, and two live orgs stay over the limit.
        remove("acme").await;
        assert_eq!(fx.bound().await, None, "destroy {destroy}");
        assert_over_limit(&plan("beta").await.expect_err("still over"), "beta, globex");

        remove("globex").await;
        assert_eq!(fx.bound().await, Some(OrgId::new("beta")));
        plan("beta").await.expect("the limit is met");

        remove("beta").await;
        assert_eq!(fx.bound().await, None);
    }
}

#[tokio::test]
async fn single_org_boot_two_drops_at_once_leave_the_org_that_stays_bound() {
    let fx = Fixture::booted(None, &["acme", "beta", "globex"], &[]).await;

    tokio::join!(drop_of(&fx.service, "acme"), drop_of(&fx.service, "beta"));

    assert_eq!(fx.bound().await, Some(OrgId::new("globex")));
}

#[tokio::test]
async fn single_org_boot_a_drop_keeps_the_binding_of_an_apply_with_no_document_yet() {
    let fx = Fixture::booted(None, &[], &[]).await;
    let held = OrgId::new("beta");
    InstanceBinding::bind(fx.sql.as_ref(), &held)
        .await
        .expect("an apply binds before it stores");

    drop_of(&fx.service, "nobody").await;

    assert_eq!(fx.bound().await, Some(held));
}
