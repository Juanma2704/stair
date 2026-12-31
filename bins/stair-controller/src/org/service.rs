// SPDX-License-Identifier: Apache-2.0
//! `StairOrg` tonic service: one document apply and its inverse (P7.11 D2, D6, D10;
//! P12.24 § 4.2).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant as StdInstant;

use serde_json::Value;
use stair_bridge::provision::render_function_inventory;
use stair_bridge::schedule::{self, Slot};
use stair_bridge::{
    EgressPolicy, IcebergCatalog, IcebergError, LakeLogKind, LakeTableRef, PgConfig, PgProvision,
    SecretSource, SessionLead,
};
#[cfg(feature = "kafka")]
use stair_bridge::{KafkaConfig, KafkaProvision};
use stair_catalog::{
    Abandon, AppRecord, ApplyError, CatalogStoreBackend, Committed, CredentialStore, Deploys,
    InstanceBinding, JobSpecMutation, JobSpecStore, LabelHold, LabelSlot, LabelState, LrKind,
    Namespace, NamespaceDoc, OrgDocumentError, OrgDocuments, OrgId, OrgRecords, Parallelism,
    PgRelation, Pipeline, PipelineId, PipelineKind, ProvisionPhase, Reserve, Retire, RetiredView,
    Revision, SpecId, SpecRelation, SqlJobSpecStore, Step, StoreError, StoredOrgDocument,
    TableCatalog, TableId, TableKind, TableLookup, TableSelection, TableWriter, TaskSpec,
    TaskSpecRecord, TopicName, org_document_revision,
};
use stair_control::pb::control::{ApplyPipelineRequest, DropPipelineRequest};
use stair_control::pb::org::stair_org_server::{StairOrg, StairOrgServer};
use stair_control::pb::org::{
    ApplyOrgDocumentRequest, ApplyOrgDocumentResponse, Change, CreateOrgRequest, CreateOrgResponse,
    DatabaseLoginRequest, DatabaseLoginResponse, DestroyOrgRequest, DestroyOrgResponse,
    DropOrgRequest, DropOrgResponse, GetOrgDocumentRequest, GetOrgDocumentResponse,
    GetOrgStateRequest, GetOrgStateResponse, GiveBackRequest, GiveBackResponse, ListOrgsRequest,
    ListOrgsResponse, PipelineOutcome, PlanOrgDocumentRequest, PlanOrgDocumentResponse,
    PurgeOutputRequest, PurgeOutputResponse, PurgeTableRequest, PurgeTableResponse,
    RetireTableRequest, RetireTableResponse, SetOrgAppRequest, SetOrgAppResponse, TableState,
    TableWarning,
};
use stair_log::{LogProvision, ProvisionError, StreamId, StreamSpec};
use stair_org::names::{SchemaLabel, TableLabel};
use stair_org::view_shape::{COLUMNS_PROPERTY, ViewShape};
use stair_org::{
    BatchInput, OrgDocument, OrgError, ParseTable, Resolved, StreamTable, SyncedTable,
    TableEntryKind, check_parse_revision, table_warnings,
};
use stair_rt::{AuthMode, CancellationToken};
use stair_wire::DEPLOY_REFUSED_PREFIX;
use tokio::sync::Semaphore;
use tokio::time::Instant;
use tokio_util::task::TaskTracker;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::chain::{ChainError, OrgChain};
use super::create::run_create;
use super::declare::{DeclareError, LakeTopicConfig, declare_tables};
use super::deploy::{DeployFacts, deploy_refusals};
use super::egress::{self, admit_cdc};
use super::function::CheckedFunctions;
use super::function::{ApplyTables, check_functions};
use super::ids::{PipelineIds, spec_id_base};
use super::lower::Lowered;
use super::lower::{batch_input, batch_spec, calls_run_later, cdc_spec, materialize_input};
use super::plan::{refused_plan, run_plan};
use super::retire::{Admitted, admit, check_batch_inputs};
use super::schedule::{apply_schedules, check_schedules};
use super::state::{run_list, run_set_app, run_state};
use super::submit::{
    Basis, Sent, Unsettled, deploy_id, fail_unfinished, reply, says_nothing, submit,
};
use super::synced::{
    GiveBackAsk, Given, Held, OrgPermit, Part, StoreAsk, StoreRead, busy_status, give_back_once,
    held_table, label_of, lake_copy_refusal, not_ready_status, read_held, read_stores,
    reader_refusals, refreshing_pipeline, resolve_document, run_give_back, settle_synced,
    sync_shape, while_busy,
};
use super::tenancy::{Tenancy, Write};
use super::view::{changed_shapes, current_views, left, view_refusals};
use super::{IdError, LowerError, PROVISIONAL, RUN_WIDTH, bind_run, lower, rebase, resolve};
use crate::admission::{AdmissionError, AdmissionGate, ApplySpec, CreateType, request_deadline};
use crate::cdc::{
    CdcConfig, MirrorOf, TablePipeline, build_config, cdc_of, mirror_generation, mirror_partitions,
    mirror_record,
};
use crate::config::{Config, OrgDbAdmin};
use crate::credentials::{CallerKind, only, revoke_source_tokens};
use crate::deployment::Deployment;
use crate::export::{RoleLogin, SinkExport, SinkOrg};
use crate::login::{DatabaseLogins, LoginError, LoginState};
use crate::names::storage::{
    PublicationKind, cdc_publication, check_org_scope, lake_table, org_database, org_roles,
    output_stream, relay_role, run_log_id,
};
use crate::names::storage::{
    catalog_secret_for, egress_role, lake_principals, role_secret, writer_schema,
};
use crate::names::{LabelKey, label_slot};
use crate::provision::app_objects::{self, AppTable, LakeMissing, LakePart, Synced};
use crate::provision::files::{FilesReady, run_and_mark};
use crate::provision::functions::{FunctionPlan, apply_functions};
use crate::provision::run_log::as_declared;
use crate::provision::steps::{drop_org_database, purge_binding, retire_binding};
use crate::provision::{
    CdcPlan, DeclaredKind, DeclaredTable, OrgFailure, OrgPlan, PublishFailed, RunLogKind,
    TableOutcome, TablePublisher, apply_org,
};
use crate::table::run_log;
use crate::table::view::{self, View};

/// Maximum number of characters in trimmed audit provenance.
const MAX_BY_CHARS: usize = 700;
/// Databricks Unity Catalog object-name cap.
const MAX_ORG_ID_BYTES: usize = 255;
pub(super) const OPAQUE_BACKEND: &str = "catalog store failure";
const CATALOG_LOST: &str = "catalog unavailable";
const STALE_REVISION: &str = "desired state changed; re-read and retry";
const NO_DEADLINE: &str = "a Foreground apply must carry a request deadline";
pub(super) const NO_ORG_DATABASE: &str = "org database not configured";
/// A service built without org records cannot record a retired view (PD19).
const NO_RECORDS: &str = "this document leaves a materialized view, and org records are \
     not configured to retire it";
const NO_LAKE: &str = "this deployment has no lake (`STAIR_LAKE_ENGINE` is off), so it takes \
     no materialized view";
const TASK_ENDED: &str = "org apply task ended unexpectedly";
/// SA8: how to set the key, and why the first document of a new org cannot need one (PD5).
const NO_RUNTIME_KEY: &str = "this document has a schedule or a function that calls run_later, \
     and the org has no runtime key; an admin sets one with PUT /v1/orgs/{org}/app. A key needs \
     the org first, so the first document of a new org can hold neither";
/// Org-server operations the service runs at once; each holds at most two sessions, so the
/// service holds at most four of the budget's six (P12.44 PD3).
const ORG_SESSION_PERMITS: usize = 2;
const DEADLINE_EXPIRED: &str = "org apply deadline exceeded";
const STREAM_QUERY_DEFERRED: &str = "stream query not in Stage 1";

type ProvisionFuture<'a> = Pin<Box<dyn Future<Output = Result<(), OrgFailure>> + Send + 'a>>;
type ProvisionFn = Box<
    dyn for<'a> Fn(&'a OrgPlan, StdInstant, &'a mut ApplyRun) -> ProvisionFuture<'a> + Send + Sync,
>;
/// The retirement cut of one table (PA-RC8).
type CutFuture<'a> = Pin<Box<dyn Future<Output = Result<(), OrgFailure>> + Send + 'a>>;
type CutFn = Box<dyn for<'a> Fn(&'a OrgId, TableId) -> CutFuture<'a> + Send + Sync>;
type DropDbFuture<'a> = Pin<Box<dyn Future<Output = Result<(), OrgFailure>> + Send + 'a>>;
type DropDbFn = Box<dyn for<'a> Fn(&'a OrgId) -> DropDbFuture<'a> + Send + Sync>;
/// The `ensure` of the org's output stream (P2.6b PD-S2).
type OutputFuture = Pin<Box<dyn Future<Output = Result<(), ProvisionError>> + Send>>;
type OutputFn = Box<dyn Fn(&TopicName) -> OutputFuture + Send + Sync>;
/// The function step of one apply (P12.32 PD2).
type FunctionFn =
    Box<dyn for<'a> Fn(&'a FunctionPlan, StdInstant) -> ProvisionFuture<'a> + Send + Sync>;
/// Makes the org database's schedule rows match the Batch input (P12.46 SA4).
type ScheduleFn =
    Box<dyn for<'a> Fn(&'a OrgId, &'a BatchInput, StdInstant) -> ProvisionFuture<'a> + Send + Sync>;
/// Takes down what the plan's tables with no `from` still have of a synced table (P12.48 E2),
/// and names the tables it took down.
type SettleFn = Box<
    dyn for<'a> Fn(&'a OrgPlan, StdInstant, &'a mut BTreeSet<TableId>) -> ProvisionFuture<'a>
        + Send
        + Sync,
>;
/// The pipeline whose working run holds a table, when the org database says.
type RefreshingFuture = Pin<Box<dyn Future<Output = Option<String>> + Send>>;
type RefreshingFn = Box<dyn Fn(&OrgId, String) -> RefreshingFuture + Send + Sync>;
/// One try of the admin action on a synced table (P12.48 E6).
type GiveBackFuture = Pin<Box<dyn Future<Output = Result<Given, OrgFailure>> + Send>>;
type GiveBackFn = Box<dyn Fn(&GiveBackAsk) -> GiveBackFuture + Send + Sync>;
/// The function names in the org database, or the reason they cannot be read.
type InventoryFuture = Pin<Box<dyn Future<Output = Result<Vec<String>, String>> + Send>>;
type InventoryFn = Box<dyn Fn(&OrgId) -> InventoryFuture + Send + Sync>;
/// The slot rows of the org database, or the reason they cannot be read (P12.46 SA10).
type SlotsFuture = Pin<Box<dyn Future<Output = Result<Vec<Slot>, String>> + Send>>;
type SlotsFn = Box<dyn Fn(&OrgId) -> SlotsFuture + Send + Sync>;
/// What the org database holds of its synced tables, with the relations of the given ones, or
/// the reason it cannot be read (P12.48 PD15).
type HeldFuture = Pin<Box<dyn Future<Output = Result<Held, String>> + Send>>;
type HeldFn = Box<dyn Fn(&OrgId, Vec<TableId>) -> HeldFuture + Send + Sync>;
/// What the stores of the asked synced tables hold, or the reason they cannot be read (ST14).
type StoresFuture =
    Pin<Box<dyn Future<Output = Result<BTreeMap<TableId, StoreRead>, String>> + Send>>;
type StoresFn = Box<dyn Fn(&OrgId, Vec<StoreAsk>) -> StoresFuture + Send + Sync>;
/// `(function, pending runs)` of the named functions, or the reason they cannot be read.
type PendingRunsFuture = Pin<Box<dyn Future<Output = Result<Vec<(String, u64)>, String>> + Send>>;
type PendingRunsFn = Box<dyn Fn(&OrgId, Vec<String>) -> PendingRunsFuture + Send + Sync>;
/// `(object, principal)` access rows of one kind, or the reason they cannot be read (PD17).
type GrantsFuture = Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, String>> + Send>>;
type GrantsFn = Box<dyn Fn(&OrgId, &'static str, Vec<String>) -> GrantsFuture + Send + Sync>;
/// The table ids among the given ones that a `source_writer` row names, or the reason they cannot
/// be read (P14.6 PD5).
type SourceTablesFn = Box<dyn Fn(&OrgId, Vec<String>) -> InventoryFuture + Send + Sync>;
/// Step 5's source cleanup (P14.6 E3, review finding 8): the swept source ids, then the
/// `service:src-` members with no record or the reason they cannot be read.
type SourceSweep = (Vec<String>, Result<Vec<String>, String>);
/// The cleanup, or the reason the sweep did not run.
type SourceSweepFuture = Pin<Box<dyn Future<Output = Result<SourceSweep, String>> + Send>>;
type SourceSweepFn = Box<dyn Fn(&OrgId) -> SourceSweepFuture + Send + Sync>;
/// Drops one retired view's Iceberg table; missing is success (PD19, OQ-3 A).
type DropViewFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;
type DropViewFn = Box<dyn Fn(&LakeTableRef) -> DropViewFuture + Send + Sync>;
/// The stored column list of one view's table (P19.3 D16); `None` without a table.
type ShapeFuture = Pin<Box<dyn Future<Output = Result<Option<ViewShape>, String>> + Send>>;
type ShapeFn = Box<dyn Fn(&LakeTableRef) -> ShapeFuture + Send + Sync>;
/// Makes what the database login sees fit the given tables (P13.13 E6).
type AppObjectsFuture = Pin<Box<dyn Future<Output = Result<Synced, OrgFailure>> + Send>>;
type AppObjectsFn = Box<dyn Fn(&OrgId, Vec<AppTable>) -> AppObjectsFuture + Send + Sync>;

/// What the apply needs beyond the catalog: the declare writer, the provisioner,
/// the retirement cut and the owning role's name. Built once at boot.
pub struct LakeWave {
    writer: TableWriter,
    pub(super) catalog: Arc<dyn TableCatalog>,
    topics: LakeTopicConfig,
    pg_user: String,
    /// `STAIR_LAKE_ENGINE`: a new execution log is a Lake table (P21.1 D2).
    lake_engine: bool,
    deployment: Deployment,
    provision: ProvisionFn,
    cut: CutFn,
    purge: CutFn,
    drop_database: DropDbFn,
    functions: FunctionFn,
    schedules: ScheduleFn,
    settle: SettleFn,
    pub(super) refreshing: RefreshingFn,
    pub(super) give_back: GiveBackFn,
    /// `STAIR_AUTH_MODE`: under `enforce` a scheduled function needs a runtime key.
    auth_mode: AuthMode,
    /// `STAIR_LAKE_LOG=pg`: the log CDC needs (P12.38 PD3).
    pg_log: bool,
    /// `STAIR_INTEGRATIONS_URL` is set (P12.36 PD6).
    integrations: bool,
    /// The edition's sink planning. `None` refuses every `sinks` entry (P13.7 egress E2).
    pub(super) sinks: Option<Arc<dyn SinkExport>>,
    output: Option<OutputFn>,
    /// The names of the functions the org database holds (`GetOrgState`, read only).
    pub(super) inventory: InventoryFn,
    /// The schedule and pipeline rows, for `waiting_for`; read only.
    pub(super) slots: SlotsFn,
    /// The synced tables as the org database holds them, for `resolve`; read only.
    pub(super) held: HeldFn,
    /// The counts of synced tables, for the plan and the state rows; read only.
    pub(super) stores: StoresFn,
    /// The pending runs of changed and removed functions, for the plan; read only.
    pub(super) pending_runs: PendingRunsFn,
    /// Access rows of one kind, through the install hook's `grants`; read only (PD17).
    pub(super) grants: GrantsFn,
    /// `source_writer` rows' table ids, through the install hook's `source_tables`; read only
    /// (P14.6 PD5). `None` when the hook has no source support: no source read runs.
    pub(super) source_tables: Option<SourceTablesFn>,
    /// The install hook's source sweep and orphan read, after step 5 (P14.6 E3).
    pub(super) source_sweep: SourceSweepFn,
    /// Where swept sources' `src-<id>` tokens are revoked; `None` until boot sets it (P14.6 E3).
    pub(super) tokens: Option<Arc<dyn CredentialStore>>,
    /// The install hook's purge statement for one view id, in one org-database transaction.
    purge_view: CutFn,
    /// Drops one retired view's Iceberg table (PD19, OQ-3 A).
    drop_view: DropViewFn,
    /// The stored columns of a view's table, for the column rule at apply.
    pub(super) view_shape: ShapeFn,
    /// Where an org document's sinks may point (P13.7 ticket 12c). Strict until boot sets it.
    pub(super) egress: Arc<EgressPolicy>,
    /// The database login's views. `None` without `STAIR_DATABASE_LOGIN_ADDRESS` (P13.13 E6).
    app_objects: Option<AppObjectsFn>,
    /// The database login itself (P13.13 E1, E2, E4). `None` without the org database's
    /// credential store.
    logins: Option<Arc<DatabaseLogins>>,
}

impl LakeWave {
    /// `None` when `STAIR_ORG_PG_HOST` is unset. On `kafka`, also `None` when no Kafka admin
    /// can be built. On `pg`, Kafka bootstrap is not required.
    #[must_use]
    pub fn live(
        sql: &Arc<SqlJobSpecStore>,
        config: &Config,
        files: Arc<FilesReady>,
    ) -> Option<Self> {
        let pg = config.org_db.clone()?;
        let sources = pg.install.source_sweep().is_some();
        let kafka = kafka_provision(config);
        if cfg!(feature = "kafka") && config.lake.log == LakeLogKind::Kafka && kafka.is_none() {
            tracing::warn!("kafka provision unavailable; Lake-wave apply is off");
            return None;
        }
        let (cut_pg, purge_pg, drop_pg, functions_pg, inventory_pg, grants_pg, output_pg) = (
            pg.clone(),
            pg.clone(),
            pg.clone(),
            pg.clone(),
            pg.clone(),
            pg.clone(),
            pg.clone(),
        );
        let (source_pg, sweep_pg) = (pg.clone(), pg.clone());
        let schedules_pg = pg.clone();
        let drop_lead = pg.lead.clone();
        let (slots_pg, pending_pg, held_pg) = (pg.clone(), pg.clone(), pg.clone());
        let (settle_pg, refreshing_pg) = (pg.clone(), pg.clone());
        let stores_pg = pg.clone();
        let give_back_pg = pg.clone();
        let app_pg = pg.clone();
        let tokens = pg
            .credentials
            .as_ref()
            .map(|credentials| Arc::clone(&credentials.store));
        let logins = pg.credentials.is_some().then(|| {
            Arc::new(DatabaseLogins::new(
                pg.clone(),
                config.database_login_address.clone(),
                config.lake_front_address.clone(),
                config.auth_mode == AuthMode::Enforce,
                catalog_database(&config.catalog),
            ))
        });
        let output_partitions =
            NonZeroU32::new(config.output_topic_partitions).unwrap_or(NonZeroU32::MIN);
        let output_kafka = kafka.clone();
        let lake_log = config.lake.log;
        let files = config.files.then_some(files);
        let lake_engine = config.lake_engine;
        let mut wave = Self::with_provisioner(
            sql,
            config.lake,
            pg.user.clone(),
            move |plan, until, run| {
                let (pg, kafka, files) = (pg.clone(), kafka.clone(), files.clone());
                Box::pin(async move {
                    let timer = stair_metrics::Timer::start();
                    let applied = match lake_log {
                        LakeLogKind::Kafka => {
                            let Some(kafka) = kafka.as_deref() else {
                                return Err(OrgFailure::Permanent {
                                    object: "kafka".to_owned(),
                                    reason: KAFKA_UNAVAILABLE,
                                });
                            };
                            apply_org(plan, &pg, kafka, lake_engine, until, run).await
                        }
                        LakeLogKind::Pg => {
                            let provision = PgProvision::new(org_pg_config(&pg, &plan.org)?);
                            apply_org(plan, &pg, &provision, lake_engine, until, run).await
                        }
                    };
                    crate::metrics::provisioned(timer, &applied);
                    // The files step follows steps 1 to 4 whatever the tables did (PD5).
                    if let Some(files) = &files {
                        run_and_mark(&plan.org, &pg, files, until).await;
                    }
                    applied
                })
            },
            move |org, table| {
                let pg = cut_pg.clone();
                Box::pin(async move { retire_binding(&pg, org, table).await })
            },
            move |plan, until| {
                let pg = functions_pg.clone();
                Box::pin(async move { apply_functions(plan, &pg, until).await })
            },
            output_kafka.map(|kafka| {
                Box::new(move |stream: &TopicName| {
                    let kafka = Arc::clone(&kafka);
                    let stream = stream.clone();
                    Box::pin(async move {
                        ensure_output(kafka.as_ref(), &stream, output_partitions).await
                    }) as OutputFuture
                }) as OutputFn
            }),
        );
        wave.lake_engine = lake_engine;
        wave.pg_log = config.lake.log == LakeLogKind::Pg;
        wave.integrations = config.integrations;
        wave.sinks = config.sinks.clone();
        wave.deployment = config.deployment;
        wave.auth_mode = config.auth_mode;
        wave.schedules = Box::new(move |org, input, until| {
            let pg = schedules_pg.clone();
            Box::pin(async move { apply_schedules(&pg, org, input, until).await })
        });
        wave.settle = Box::new(move |plan, until, taken| {
            let pg = settle_pg.clone();
            Box::pin(async move { settle_synced(&pg, plan, until, taken).await })
        });
        wave.refreshing = Box::new(move |org, table| {
            let (pg, org) = (refreshing_pg.clone(), org.clone());
            Box::pin(async move { refreshing_pipeline(&pg, &org, &table).await })
        });
        wave.give_back = Box::new(move |ask| {
            let (pg, ask) = (give_back_pg.clone(), ask.clone());
            Box::pin(async move { give_back_once(&pg, &ask).await })
        });
        wave.egress = Arc::clone(&config.sink_egress);
        wave.purge = Box::new(move |org, table| {
            let pg = purge_pg.clone();
            Box::pin(async move { purge_binding(&pg, org, table).await })
        });
        wave.drop_database = Box::new(move |org| {
            let pg = drop_pg.clone();
            Box::pin(async move { drop_org_database(&pg, org).await })
        });
        wave.inventory = Box::new(move |org| {
            let (pg, org) = (inventory_pg.clone(), org.clone());
            Box::pin(async move { function_names(&pg, &org).await })
        });
        wave.slots = Box::new(move |org| {
            let (pg, org) = (slots_pg.clone(), org.clone());
            Box::pin(async move { slot_rows(&pg, &org).await })
        });
        wave.held = Box::new(move |org, tables| {
            let (pg, org) = (held_pg.clone(), org.clone());
            Box::pin(async move { read_held(&pg, &org, &tables).await })
        });
        wave.stores = Box::new(move |org, asks| {
            let (pg, org) = (stores_pg.clone(), org.clone());
            Box::pin(async move { read_stores(&pg, &org, &asks).await })
        });
        wave.pending_runs = Box::new(move |org, functions| {
            let (pg, org) = (pending_pg.clone(), org.clone());
            Box::pin(async move { pending_run_counts(&pg, &org, &functions).await })
        });
        wave.grants = Box::new(move |org, kind, objects| {
            let (pg, org) = (grants_pg.clone(), org.clone());
            Box::pin(async move { access_rows(&pg, &org, kind, &objects).await })
        });
        if sources {
            wave.source_tables = Some(Box::new(move |org, objects| {
                let (pg, org) = (source_pg.clone(), org.clone());
                Box::pin(async move { source_rows(&pg, &org, &objects).await })
            }));
        }
        wave.source_sweep = Box::new(move |org| {
            let (pg, org) = (sweep_pg.clone(), org.clone());
            Box::pin(async move { sweep_sources(&pg, &org).await })
        });
        wave.tokens = tokens;
        wave.purge_view = Box::new(move |org, table| {
            let pg = output_pg.clone();
            Box::pin(async move { purge_view_rows(&pg, org, table).await })
        });
        wave.drop_view = Box::new(move |table| {
            let (lead, table) = (drop_lead.clone(), table.clone());
            Box::pin(async move { drop_view_table(lead.as_ref(), &table).await })
        });
        wave.view_shape = Box::new(|table| {
            let table = table.clone();
            Box::pin(async move { stored_shape(&table).await })
        });
        if config.database_login_address.is_some() {
            let front = config.lake_front_address.clone();
            wave.app_objects = Some(Box::new(move |org, tables| {
                let (pg, org, front) = (app_pg.clone(), org.clone(), front.clone());
                Box::pin(
                    async move { app_objects::apply(&pg, &org, &tables, front.as_ref()).await },
                )
            }));
        }
        wave.logins = logins;
        Some(wave)
    }

    fn with_provisioner(
        sql: &Arc<SqlJobSpecStore>,
        topics: LakeTopicConfig,
        pg_user: String,
        provision: impl for<'a> Fn(&'a OrgPlan, StdInstant, &'a mut ApplyRun) -> ProvisionFuture<'a>
        + Send
        + Sync
        + 'static,
        cut: impl for<'a> Fn(&'a OrgId, TableId) -> CutFuture<'a> + Send + Sync + 'static,
        functions: impl for<'a> Fn(&'a FunctionPlan, StdInstant) -> ProvisionFuture<'a>
        + Send
        + Sync
        + 'static,
        output: Option<OutputFn>,
    ) -> Self {
        Self {
            writer: TableWriter::of(sql),
            catalog: Arc::clone(sql) as Arc<dyn TableCatalog>,
            topics,
            pg_user,
            deployment: Deployment::Cloud,
            egress: Arc::new(EgressPolicy::strict()),
            provision: Box::new(provision),
            cut: Box::new(cut),
            purge: Box::new(|_org, table| {
                Box::pin(async move {
                    Err(OrgFailure::Permanent {
                        object: table.0.to_string(),
                        reason: "org database purge is not configured",
                    })
                })
            }),
            drop_database: Box::new(|org| {
                let name = org.as_str().to_owned();
                Box::pin(async move {
                    Err(OrgFailure::Permanent {
                        object: name,
                        reason: "org database drop is not configured",
                    })
                })
            }),
            functions: Box::new(functions),
            schedules: Box::new(|_org, _input, _until| Box::pin(async { Ok(()) })),
            settle: Box::new(|_plan, _until, _taken| Box::pin(async { Ok(()) })),
            refreshing: Box::new(|_org, _table| Box::pin(async { None })),
            give_back: Box::new(|_ask| {
                Box::pin(async { Ok(Err(Status::failed_precondition(NO_ORG_DATABASE))) })
            }),
            // Fail closed until boot reads the deployment's mode.
            auth_mode: AuthMode::Enforce,
            lake_engine: false,
            pg_log: false,
            integrations: false,
            sinks: None,
            output,
            inventory: Box::new(|_org| {
                Box::pin(async { Err("org database not configured".to_owned()) })
            }),
            slots: Box::new(|_org| Box::pin(async { Ok(Vec::new()) })),
            held: Box::new(|_org, _tables| {
                Box::pin(async { Err("org database not configured".to_owned()) })
            }),
            stores: Box::new(|_org, _asks| Box::pin(async { Ok(BTreeMap::new()) })),
            pending_runs: Box::new(|_org, _functions| Box::pin(async { Ok(Vec::new()) })),
            grants: Box::new(|_org, _kind, _objects| Box::pin(async { Ok(Vec::new()) })),
            source_tables: None,
            source_sweep: Box::new(|_org| Box::pin(async { Ok((Vec::new(), Ok(Vec::new()))) })),
            tokens: None,
            view_shape: Box::new(|_table| Box::pin(async { Ok(None) })),
            purge_view: Box::new(|_org, table| {
                Box::pin(async move {
                    Err(OrgFailure::Permanent {
                        object: table.0.to_string(),
                        reason: "org database purge is not configured",
                    })
                })
            }),
            drop_view: Box::new(|_table| {
                Box::pin(async { Err("Lakekeeper is not configured".to_owned()) })
            }),
            app_objects: None,
            logins: None,
        }
    }
}

/// The `(object, principal)` access rows of `objects` of `kind`, through the install hook. One
/// org-database session; a failure gives a fixed reason.
async fn access_rows(
    pg: &OrgDbAdmin,
    org: &OrgId,
    kind: &'static str,
    objects: &[String],
) -> Result<Vec<(String, String)>, String> {
    const UNREADABLE: &str = "org database read failed";
    if objects.is_empty() {
        return Ok(Vec::new());
    }
    let config = org_pg_config(pg, org).map_err(|_| UNREADABLE.to_owned())?;
    let mut session = config
        .connect_provisioned()
        .await
        .map_err(|_| UNREADABLE.to_owned())?;
    let rows = pg.install.grants(&mut session, kind, objects).await;
    session.close().await;
    rows.map_err(|_| UNREADABLE.to_owned())
}

/// The ids among `objects` (table ids) that a `source_writer` row names, through the install
/// hook. One org-database session; a failure gives a fixed reason. `source_written`, the one
/// caller, never asks for no objects.
async fn source_rows(
    pg: &OrgDbAdmin,
    org: &OrgId,
    objects: &[String],
) -> Result<Vec<String>, String> {
    const UNREADABLE: &str = "org database read failed";
    let config = org_pg_config(pg, org).map_err(|_| UNREADABLE.to_owned())?;
    let mut session = config
        .connect_provisioned()
        .await
        .map_err(|_| UNREADABLE.to_owned())?;
    let rows = pg.install.source_tables(&mut session, objects).await;
    session.close().await;
    rows.map_err(|_| UNREADABLE.to_owned())
}

/// The install hook's sweep, alone in one owner transaction, then its orphan read, in one
/// org-database session: the swept source ids and the orphan members. A failed orphan read
/// keeps the swept ids. The open build has no sweep, so nothing connects and nothing is read
/// (P14.6 E3, PD3).
async fn sweep_sources(pg: &OrgDbAdmin, org: &OrgId) -> Result<SourceSweep, String> {
    const FAILED: &str = "org database source sweep failed";
    const ORPHANS_UNREADABLE: &str = "org database orphan read failed";
    let Some(statement) = pg.install.source_sweep() else {
        return Ok((Vec::new(), Ok(Vec::new())));
    };
    let config = org_pg_config(pg, org).map_err(|_| FAILED.to_owned())?;
    let mut session = config
        .connect_provisioned()
        .await
        .map_err(|_| FAILED.to_owned())?;
    let swept = async {
        session.begin().await.map_err(drop)?;
        let rows = session
            .query_statement_rows(&statement)
            .await
            .map_err(drop)?;
        session.commit().await.map_err(drop)?;
        Ok::<Vec<String>, ()>(
            rows.into_iter()
                .filter_map(|row| row.into_iter().next().flatten())
                .collect(),
        )
    }
    .await;
    let Ok(swept) = swept else {
        let _ = session.rollback().await;
        session.close().await;
        return Err(FAILED.to_owned());
    };
    let orphans = pg
        .install
        .orphan_source_members(&mut session)
        .await
        .map_err(|_| ORPHANS_UNREADABLE.to_owned());
    session.close().await;
    Ok((swept, orphans))
}

/// Drops the database login's view of one materialized view, in both editions (P13.13 D3), then
/// runs the install hook's purge statement for its id, each in one org-database transaction.
async fn purge_view_rows(pg: &OrgDbAdmin, org: &OrgId, table: TableId) -> Result<(), OrgFailure> {
    let statement = pg.install.purge_table(table);
    let database = org_database(org);
    let config = org_pg_config(pg, org)?;
    let mut session = config
        .connect_provisioned()
        .await
        .map_err(OrgFailure::Transient)?;
    let ran = async {
        app_objects::drop_view_of(&mut session, table).await?;
        let Some(statement) = statement else {
            return Ok(());
        };
        session.begin().await?;
        session.execute_statement(&statement).await?;
        session.commit().await.map(drop)
    }
    .await;
    if ran.is_err() {
        let _ = session.rollback().await;
    }
    session.close().await;
    ran.map_err(|err: stair_bridge::WriteError| {
        if err.retry_hint() == stair_bridge::RetryHint::Retryable {
            OrgFailure::Transient(err)
        } else {
            tracing::warn!(error = err.redacted_message(), "view purge refused");
            OrgFailure::Permanent {
                object: database,
                reason: "org database step refused",
            }
        }
    })
}

/// The column list of one view's table, through an admin connection. `None` when the table
/// does not exist or holds no list.
async fn stored_shape(table: &LakeTableRef) -> Result<Option<ViewShape>, String> {
    let config = crate::provision::steps::admin_config()?;
    let catalog = IcebergCatalog::connect(&config, &SecretSource::from_env())
        .await
        .map_err(|err| err.to_string())?;
    let ident = table.ident().map_err(|err| err.to_string())?;
    let loaded = match catalog.load_table(&ident).await {
        Ok(loaded) => loaded,
        Err(IcebergError::TableNotFound { .. }) => return Ok(None),
        Err(err) => return Err(err.to_string()),
    };
    Ok(loaded
        .metadata()
        .properties()
        .get(COLUMNS_PROPERTY)
        .and_then(|columns| ViewShape::from_properties(columns)))
}

/// Drops one view's Iceberg table through an admin connection; missing is success.
async fn drop_view_table(lead: Option<&SessionLead>, table: &LakeTableRef) -> Result<(), String> {
    let config = crate::provision::steps::admin_config()?;
    let catalog = IcebergCatalog::connect(&config, &SecretSource::from_env())
        .await
        .map_err(|err| err.to_string())?;
    let ident = table.ident().map_err(|err| err.to_string())?;
    // Ending sessions does not reach a lake table, so the lead is checked right before (D14).
    if let Some(lead) = lead {
        lead.check.leads().await.map_err(|err| err.to_string())?;
    }
    catalog
        .drop_table(&ident)
        .await
        .map_err(|err| err.to_string())
}

/// The function names in the org's `stair_fn` schema. A read only: no schema is created.
/// A failure gives a fixed reason; the database error text is not returned.
async fn function_names(pg: &OrgDbAdmin, org: &OrgId) -> Result<Vec<String>, String> {
    const UNREADABLE: &str = "org database read failed";
    let config = org_pg_config(pg, org).map_err(|_| UNREADABLE.to_owned())?;
    let mut session = config
        .connect_provisioned()
        .await
        .map_err(|_| UNREADABLE.to_owned())?;
    let rows = session
        .query_statement_rows(&render_function_inventory())
        .await;
    session.close().await;
    let rows = rows.map_err(|_| UNREADABLE.to_owned())?;
    let names: BTreeSet<String> = rows
        .into_iter()
        .filter_map(|mut row| row.pop().flatten())
        .filter_map(|signature| function_name(&signature))
        .collect();
    Ok(names.into_iter().collect())
}

/// The slot rows of the org database, through the provisioning login. A read only.
async fn slot_rows(pg: &OrgDbAdmin, org: &OrgId) -> Result<Vec<Slot>, String> {
    const UNREADABLE: &str = "org database read failed";
    let config = org_pg_config(pg, org).map_err(|_| UNREADABLE.to_owned())?;
    let mut session = config
        .connect_provisioned()
        .await
        .map_err(|_| UNREADABLE.to_owned())?;
    // Closing the session ends the transaction, which wrote nothing.
    let rows = async {
        session.begin().await?;
        schedule::slots(&mut session).await
    }
    .await;
    session.close().await;
    rows.map_err(|_| UNREADABLE.to_owned())
}

/// The pending runs of each of `functions`, through the provisioning login. A read only.
async fn pending_run_counts(
    pg: &OrgDbAdmin,
    org: &OrgId,
    functions: &[String],
) -> Result<Vec<(String, u64)>, String> {
    const UNREADABLE: &str = "org database read failed";
    let config = org_pg_config(pg, org).map_err(|_| UNREADABLE.to_owned())?;
    let mut session = config
        .connect_provisioned()
        .await
        .map_err(|_| UNREADABLE.to_owned())?;
    // Closing the session ends the transaction, which wrote nothing.
    let counts = async {
        session.begin().await?;
        let mut counts = Vec::with_capacity(functions.len());
        for function in functions {
            let pending = schedule::pending_function_runs(&mut session, function).await?;
            counts.push((function.clone(), pending));
        }
        Ok::<_, stair_bridge::WriteError>(counts)
    }
    .await;
    session.close().await;
    counts.map_err(|_| UNREADABLE.to_owned())
}

/// The bare name of a `schema.name(arguments)` signature from the inventory query.
fn function_name(signature: &str) -> Option<String> {
    let head = signature.split('(').next()?;
    let (_, name) = head.split_once('.')?;
    Some(name.trim_matches('"').to_owned())
}

/// Why a Kafka-log apply is refused.
#[cfg(feature = "kafka")]
const KAFKA_UNAVAILABLE: &str = "kafka provision unavailable";
#[cfg(not(feature = "kafka"))]
const KAFKA_UNAVAILABLE: &str = "this build has no Kafka; rebuild with `--features kafka`";

#[cfg(not(feature = "kafka"))]
fn kafka_provision(_: &Config) -> Option<Arc<dyn LogProvision>> {
    None
}

#[cfg(feature = "kafka")]
fn kafka_provision(config: &Config) -> Option<Arc<dyn LogProvision>> {
    config.kafka.as_ref()?;
    let secrets = SecretSource::from_env();
    match KafkaConfig::from_env(&secrets)
        .and_then(|cfg| KafkaProvision::connect(&cfg, config.lake.kafka_profile))
    {
        Ok(provision) => Some(Arc::new(provision)),
        Err(err) => {
            tracing::warn!(error = %err, "kafka provision unavailable");
            None
        }
    }
}

pub(crate) fn org_pg_config(
    pg: &crate::config::OrgDbAdmin,
    org: &OrgId,
) -> Result<PgConfig, OrgFailure> {
    let password = SecretSource::from_env()
        .resolve(&pg.password)
        .map_err(|_| OrgFailure::Permanent {
            object: pg.password.as_str().to_owned(),
            reason: "org database secret unreadable",
        })?;
    let mut config = PgConfig::new(
        pg.host.as_str(),
        pg.port,
        pg.user.as_str(),
        password,
        org_database(org),
    );
    config.ssl_mode = pg.ssl_mode;
    config.lead = pg.lead.clone();
    Ok(config)
}

/// The handler tasks of one generation (P13.11 D12). A deploy outlives its caller, but not
/// the generation: each task holds the catalog store, and with it the lock.
#[derive(Clone, Default)]
pub(crate) struct Running {
    tasks: TaskTracker,
    abort: CancellationToken,
}

impl Running {
    /// Runs `run` in a task of its own, so a caller that leaves cannot stop it half-way.
    /// `None`: it panicked, or the generation aborted it.
    pub(super) fn spawn<F>(&self, run: F) -> impl Future<Output = Option<F::Output>> + use<F>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let task = self
            .tasks
            .spawn(self.abort.clone().run_until_cancelled_owned(run));
        async move { task.await.ok().flatten() }
    }

    /// Waits for every task. At `deadline` the ones left are aborted.
    pub(crate) async fn join_by(&self, deadline: Option<Instant>) {
        self.tasks.close();
        let Some(deadline) = deadline else {
            return self.tasks.wait().await;
        };
        if tokio::time::timeout_at(deadline, self.tasks.wait())
            .await
            .is_err()
        {
            tracing::warn!(tasks = self.tasks.len(), "running deploys are aborted");
            self.abort.cancel();
            self.tasks.wait().await;
        }
    }
}

/// Serves `ApplyOrgDocument` / `DropOrg`. The gate is a clone of the control
/// service's gate, never a second [`AdmissionGate::new`]. Each call runs in its
/// own task under the org lock, so a caller that leaves cannot stop it half-way.
#[derive(Clone)]
pub struct StairOrgService {
    pub(super) gate: AdmissionGate,
    pub(super) jobs: Arc<dyn JobSpecStore>,
    pub(super) documents: Arc<dyn OrgDocuments>,
    /// The deploy records (P13.11 D15).
    pub(super) deploys: Arc<dyn Deploys>,
    pub(super) lost: CancellationToken,
    pub(super) lake: Option<Arc<LakeWave>>,
    /// The org records. `None` refuses `CreateOrg`.
    pub(super) records: Option<Arc<dyn OrgRecords>>,
    /// How many orgs the installation holds (P13.7 A4-D2).
    pub(super) tenancy: Tenancy,
    /// The one org of a single-org installation.
    binding: Option<Arc<dyn InstanceBinding>>,
    /// Held over one release of the binding: a drop must not bind an org that another drop is
    /// removing. Shared by every clone.
    releasing: Arc<tokio::sync::Mutex<()>>,
    /// Over-limit mode (P13.7 A4-D6).
    over_limit: Arc<AtomicBool>,
    /// One permit per org-server operation (P12.44 PD3); shared by every clone.
    org_sessions: Arc<Semaphore>,
    /// The handler tasks, shared by every clone.
    pub(super) running: Running,
}

impl StairOrgService {
    /// Wrap already-open handles. Single-org with no binding, which serves no org, until
    /// [`Self::with_tenancy`].
    pub fn new(
        gate: AdmissionGate,
        jobs: Arc<dyn JobSpecStore>,
        documents: Arc<dyn OrgDocuments>,
        deploys: Arc<dyn Deploys>,
    ) -> Self {
        Self {
            gate,
            jobs,
            documents,
            deploys,
            lost: CancellationToken::new(),
            lake: None,
            records: None,
            tenancy: Tenancy::SingleOrg,
            binding: None,
            releasing: Arc::default(),
            over_limit: Arc::default(),
            org_sessions: Arc::new(Semaphore::new(ORG_SESSION_PERMITS)),
            running: Running::default(),
        }
    }

    /// The handler tasks, for the generation that owns this service (P13.11 D12).
    pub(crate) fn running(&self) -> Running {
        self.running.clone()
    }

    /// Waits for one of the two org-server operation slots. Hold the permit to the operation's end.
    pub(super) async fn org_session_permit(&self) -> Result<OrgPermit, Status> {
        Arc::clone(&self.org_sessions)
            .acquire_owned()
            .await
            .map_err(|_| Status::internal(TASK_ENDED))
    }

    /// The record fields of `ListOrgs`, the dropped mark, and under `MultiOrg` `CreateOrg`.
    #[must_use]
    pub fn with_records(mut self, records: Arc<dyn OrgRecords>) -> Self {
        self.records = Some(records);
        self
    }

    /// The installation's tenancy and, for a single-org one, the binding to its org.
    #[must_use]
    pub fn with_tenancy(
        mut self,
        tenancy: Tenancy,
        binding: Option<Arc<dyn InstanceBinding>>,
    ) -> Self {
        self.tenancy = tenancy;
        self.binding = binding;
        self
    }

    /// The over-limit flag that boot set, shared with the control service.
    #[must_use]
    pub(crate) fn with_over_limit(mut self, over_limit: Arc<AtomicBool>) -> Self {
        self.over_limit = over_limit;
        self
    }

    /// Frees a single-org installation that is bound to `org`, and binds the one live org left.
    async fn release(&self, org: &OrgId) -> Result<(), Status> {
        let _releasing = self.releasing.lock().await;
        let binding = self.binding.as_deref();
        self.tenancy.release(binding, org, &self.over_limit).await
    }

    /// Over-limit mode (P13.7 A4-D6). Every handler that writes calls it first; only `DropOrg`
    /// and `DestroyOrg`, which fix it, and the reads do not.
    pub(super) fn is_over_limit(&self) -> bool {
        self.over_limit.load(Ordering::SeqCst)
    }

    async fn refuse_over_limit(&self) -> Result<(), Status> {
        let binding = self.binding.as_deref();
        self.tenancy
            .refuse_over_limit(binding, &self.over_limit)
            .await
    }

    /// Frees the installation after a deploy that failed with no document stored, so another
    /// org can be applied at once (P13.7 A4-D2). Best effort: the deploy's failure is the answer.
    pub(super) async fn release_unstored(&self, org: &OrgId) {
        if self.tenancy != Tenancy::SingleOrg {
            return;
        }
        let released = match self.documents.org_document(org).await {
            Ok(None) => self.release(org).await,
            Ok(Some(_)) => Ok(()),
            Err(err) => Err(document_status(err)),
        };
        if released.is_err() {
            tracing::warn!(org = org.as_str(), "instance binding not released");
        }
    }

    /// Sets the record's dropped flag once an org's last write succeeded. No records: nothing to mark.
    async fn mark_dropped(&self, org: &OrgId) -> Result<(), Status> {
        match &self.records {
            Some(records) => records.mark_dropped(org).await.map_err(document_status),
            None => Ok(()),
        }
    }

    /// The token boot cancels when the catalog owner is lost (D19).
    #[must_use]
    pub fn with_ownership(mut self, lost: CancellationToken) -> Self {
        self.lost = lost;
        self
    }

    /// Enables org-database provisioning, declares and retirement.
    #[must_use]
    pub fn with_lake_wave(mut self, lake: LakeWave) -> Self {
        self.lake = Some(Arc::new(lake));
        self
    }

    /// Wrap for `Server::add_service`.
    pub fn into_server(self) -> StairOrgServer<Self> {
        StairOrgServer::new(self)
    }

    async fn drop_one(&self, org: &str, pipeline_id: u64) -> Result<bool, AdmissionError> {
        match self
            .gate
            .drop_pipeline(DropPipelineRequest {
                org_id: org.to_owned(),
                pipeline_id,
                expected_revision: None,
            })
            .await
        {
            Ok(_) => Ok(true),
            Err(AdmissionError::Catalog(ApplyError::NotFound { .. })) => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn outcome(
        &self,
        org: &str,
        kind: &str,
        pipeline_id: u32,
        revision: u64,
    ) -> PipelineOutcome {
        let ns = Namespace::Org(OrgId::new(org));
        let phase = self
            .jobs
            .namespace(ns)
            .await
            .and_then(|doc| {
                doc.pipelines
                    .get(&PipelineId::new(pipeline_id))
                    .map(|p| p.phase.as_str().to_owned())
            })
            .unwrap_or_else(|| "pending".to_owned());
        PipelineOutcome {
            pipeline_id: u64::from(pipeline_id),
            revision,
            phase,
            label: format!("{org} {kind}"),
        }
    }
}

/// One decoded call, owned by the task that runs it.
pub(super) struct Call {
    pub(super) org: String,
    pub(super) deadline: Instant,
    pub(super) document: OrgDocument,
    pub(super) authored: String,
    pub(super) by: String,
    pub(super) base_revision: Option<String>,
    /// `user:<id>` of a project's creator; only `CreateOrg` sets it.
    pub(super) first_admin: Option<String>,
    /// The Table API classified the caller as a deploy principal: D8's refusals apply (PD14).
    pub(super) deploy: bool,
    /// The Table API's source routes sent this apply: it may write `origin` (P14.6 D4).
    pub(super) source_destination: bool,
}

/// The state of one apply that the chain and the publisher share: the fenced
/// writer, and what the tables reported.
pub(crate) struct ApplyRun {
    service: StairOrgService,
    chain: OrgChain,
    org: OrgId,
    ns: Namespace,
    pg_user: String,
    deployment: Deployment,
    sinks: Option<Arc<dyn SinkExport>>,
    states: Vec<TableState>,
    cause: Option<Status>,
    /// The org's CDC config of this apply, when the deployment runs CDC and the org has an
    /// Operational table (P12.38).
    cdc: Option<CdcConfig>,
}

impl ApplyRun {
    /// What the edition's sink planning is told of this org.
    fn sink_org(&self) -> SinkOrg<'_> {
        let roles = org_roles(&self.org, &self.pg_user);
        let progress = egress_role(&self.org);
        let (_, reader) = lake_principals(&self.org);
        let login = |user: String| RoleLogin {
            password: role_secret(&user),
            user,
        };
        SinkOrg {
            org: &self.org,
            database: org_database(&self.org),
            writer_schema: writer_schema(),
            catalog_secret: catalog_secret_for(self.deployment, &reader),
            log: login(roles.table_api),
            progress: login(progress),
        }
    }

    /// One catalog mutation through the chain.
    async fn mutate(&mut self, mutation: JobSpecMutation) -> Result<Committed, Status> {
        let jobs = Arc::clone(&self.service.jobs);
        let ns = self.ns.clone();
        self.chain
            .write(jobs.as_ref(), |expected| {
                let (jobs, ns, mutation) = (Arc::clone(&jobs), ns.clone(), mutation.clone());
                async move {
                    jobs.apply(ns, expected, mutation)
                        .await
                        .map_err(AdmissionError::from)
                }
            })
            .await
            .map_err(|err| chain_status(&self.org, err))
    }

    /// One `Provision`, `Batch` or `Sink` hop through the gate, fenced by the chain.
    async fn hop(
        &mut self,
        pipeline_id: u32,
        spec: Option<ApplySpec>,
        foreground: bool,
        deadline: Instant,
    ) -> Result<Option<u64>, ChainError> {
        let jobs = Arc::clone(&self.service.jobs);
        let gate = self.service.gate.clone();
        let org = self.org.as_str().to_owned();
        self.chain
            .write(jobs.as_ref(), |expected| {
                let (gate, org, spec) = (gate.clone(), org.clone(), spec.clone());
                async move {
                    match spec {
                        Some(spec) => apply_one(
                            &gate,
                            &org,
                            pipeline_id,
                            spec,
                            expected,
                            deadline,
                            foreground,
                        )
                        .await
                        .map(Some),
                        None => drop_one(&gate, &org, pipeline_id, expected)
                            .await
                            .map(|_| None),
                    }
                }
            })
            .await
    }

    /// Whether the org has a Batch task. Once placed it stays, so rows that `run_later` made
    /// do not lose their task (P12.46 SA9).
    async fn has_batch_task(&self) -> bool {
        let doc = self.service.jobs.namespace(self.ns.clone()).await;
        doc.is_some_and(|doc| {
            doc.specs
                .values()
                .any(|spec| matches!(spec.body, TaskSpec::Batch))
        })
    }

    /// Retires every table pipeline (Materialize or Operational) whose table `retire` selects.
    /// Never the execution log's: it lives as long as the project (P21.1 D2).
    async fn retire_where(
        &mut self,
        retire: impl Fn(&stair_catalog::TableId) -> bool,
    ) -> Result<(), Status> {
        let log = run_log_id(&self.org);
        self.unpublish_where(|table| *table != log && retire(table))
            .await
    }

    /// Removes the specs of every table pipeline `remove` selects: one `ReplacePipelineSpecs` with
    /// no spec each (program § 4.2).
    async fn unpublish_where(
        &mut self,
        remove: impl Fn(&stair_catalog::TableId) -> bool,
    ) -> Result<(), Status> {
        let doc = self.service.jobs.namespace(self.ns.clone()).await;
        let victims: Vec<PipelineId> = doc
            .iter()
            .flat_map(|doc| doc.specs.values())
            .filter_map(|spec| match &spec.body {
                TaskSpec::Materialize { table_id, .. } | TaskSpec::Operational { table_id, .. }
                    if remove(table_id) =>
                {
                    Some(spec.pipeline_id)
                }
                _ => None,
            })
            .collect();
        for pipeline_id in victims {
            self.mutate(JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id,
                specs: Vec::new(),
            })
            .await?;
        }
        Ok(())
    }

    /// The Lake table's `Materialize` spec.
    async fn write_materialize(
        &mut self,
        table: &DeclaredTable,
        provisioned: &crate::provision::Provisioned,
    ) -> Result<(), Status> {
        let DeclaredKind::Lake { stream, .. } = &table.kind else {
            return Err(Status::internal("a ready outcome for a non-lake table"));
        };
        let input = materialize_input(&self.org, provisioned, &self.pg_user, self.deployment)
            .map_err(|_| Status::internal("materialize input is not serializable"))?;
        let body = TaskSpec::Materialize {
            stream: stream.clone(),
            table_id: table.table_id,
            definition_version: table.definition_version,
            relation: SpecRelation {
                schema: provisioned.relation.schema.clone(),
                table: provisioned.relation.table.clone(),
            },
        };
        let (pipeline_id, spec_id) = self.reserve_table(table.table_id).await?;
        let record = TaskSpecRecord {
            spec_id,
            pipeline_id,
            spec_key: "materialize".to_owned(),
            body,
            parallelism: None,
            input: Some(input),
        };
        self.put_table_records(pipeline_id, vec![record]).await?;
        if provisioned.partitions.is_empty() {
            return Ok(());
        }
        self.mutate(JobSpecMutation::SetPartitionBinding {
            spec_id,
            partitions: provisioned.partitions.clone(),
        })
        .await
        .map(drop)
    }

    /// The Operational table's serving record (PD-RW15), and with CDC its mirror specs: one
    /// `mirror-g<n>` per generation the table holds, on the newest layout. The read generation
    /// the reconciler chose is kept (P12.38 PD4).
    async fn write_operational(
        &mut self,
        table: &DeclaredTable,
        relation: &stair_catalog::PgRelation,
        synced: bool,
    ) -> Result<(), Status> {
        let (pipeline_id, spec_id) = self.reserve_table(table.table_id).await?;
        let held = self
            .service
            .jobs
            .namespace(self.ns.clone())
            .await
            .and_then(|doc| TablePipeline::of(&doc, table.table_id));
        let spec_relation = SpecRelation {
            schema: relation.schema.clone(),
            table: relation.table.clone(),
        };
        let operational = TaskSpecRecord {
            spec_id,
            pipeline_id,
            spec_key: "operational".to_owned(),
            body: TaskSpec::Operational {
                table_id: table.table_id,
                definition_version: table.definition_version,
                relation: spec_relation.clone(),
                mirror: held.as_ref().and_then(TablePipeline::read),
                synced,
            },
            parallelism: None,
            input: None,
        };
        let mut records = vec![operational];
        let kept = held
            .iter()
            .flat_map(|held| &held.specs)
            .filter(|spec| mirror_generation(spec).is_some());
        let current = self.cdc.as_ref().and_then(|cdc| cdc.table(table.table_id));
        match current {
            None => records.extend(kept.cloned()),
            Some(current) => {
                let layout = current
                    .newest()
                    .ok_or_else(|| Status::internal("a cdc table without a layout"))?;
                let mut generations: Vec<(u32, String)> = kept
                    .filter_map(|spec| {
                        let TaskSpec::Materialize { stream, .. } = &spec.body else {
                            return None;
                        };
                        Some((mirror_generation(spec)?, stream.as_str().to_owned()))
                    })
                    .filter(|(generation, _)| *generation != current.generation)
                    .collect();
                generations.push((current.generation, current.stream.clone()));
                for (generation, stream) in generations {
                    let mirror = mirror_record(
                        &MirrorOf {
                            org: &self.org,
                            table: table.table_id,
                            definition_version: table.definition_version,
                            relation: &spec_relation,
                            layout,
                            stream: &stream,
                            deployment: self.deployment,
                        },
                        generation,
                        pipeline_id,
                        spec_id.get(),
                    )
                    .map_err(|_| Status::internal("mirror input is not serializable"))?;
                    records.push(mirror);
                }
            }
        }
        records.sort_by_key(|record| record.spec_id);
        // A running mirror holds the layout it started with, so a changed layout restarts it.
        let restart = held.is_some_and(|held| {
            records.iter().any(|record| {
                held.specs.iter().any(|spec| {
                    mirror_generation(spec).is_some()
                        && spec.spec_key == record.spec_key
                        && spec.input != record.input
                })
            })
        });
        self.put_table_records(pipeline_id, records).await?;
        if restart {
            self.service
                .gate
                .restart_pipeline(self.ns.clone(), pipeline_id)
                .await?;
        }
        Ok(())
    }

    /// P12.36 D-EG1: one `Egress` pipeline per (entry, exported table), on the id its reservation
    /// keeps. A pipeline whose export is gone, paused or retired is deleted; its reservation, its
    /// progress row and its destination stay, so a re-added export resumes (D-EG1).
    async fn write_egress(
        &mut self,
        document: &OrgDocument,
        declared: &[DeclaredTable],
        deadline: Instant,
        applied: &[&str],
    ) -> Result<(), Status> {
        let doc = self.service.jobs.namespace(self.ns.clone()).await;
        // No sink planning wants no egress: the document holds no `sinks`, so what is left of an
        // earlier edition's is stale.
        let records = match &self.sinks {
            Some(sinks) => {
                let tables = doc
                    .as_deref()
                    .map(|doc| egress::bindings(doc, declared))
                    .unwrap_or_default();
                sinks
                    .records(&self.sink_org(), document, &tables)
                    .map_err(|err| lower_status(LowerError::Input(err)))?
            }
            None => Vec::new(),
        };
        let mut wanted = BTreeSet::new();
        for record in records {
            let reserved = self
                .mutate(JobSpecMutation::ReservePipelineIds(Reserve::Egress {
                    table: record.table,
                    sink: record.sink.clone(),
                }))
                .await?
                .reserved
                .ok_or_else(|| Status::internal(OPAQUE_BACKEND))?;
            wanted.insert(reserved);
            let spec_id = SpecId::new(spec_id_base(u64::from(reserved.get())).map_err(id_status)?);
            let spec = egress::egress_spec(record, reserved, spec_id);
            self.put_egress(doc.as_deref(), reserved, spec).await?;
        }
        // Every pipeline this loop created is in `wanted`, so the snapshot taken before it is enough.
        let stale: Vec<PipelineId> = doc
            .iter()
            .flat_map(|doc| doc.pipelines.values())
            .filter(|pipeline| pipeline.kind == PipelineKind::Egress)
            .map(|pipeline| pipeline.pipeline_id)
            .filter(|id| !wanted.contains(id))
            .collect();
        for pipeline_id in stale {
            self.hop(pipeline_id.get(), None, false, deadline)
                .await
                .map_err(|err| hop_status(self.org.as_str(), "egress", applied, err))?;
        }
        Ok(())
    }

    /// Create the egress pipeline, or replace its spec and restart it when its input changed: a
    /// running task holds the config it started with.
    async fn put_egress(
        &mut self,
        doc: Option<&NamespaceDoc>,
        pipeline_id: PipelineId,
        spec: TaskSpecRecord,
    ) -> Result<(), Status> {
        let exists = doc.is_some_and(|doc| doc.pipelines.contains_key(&pipeline_id));
        if !exists {
            return self
                .mutate(JobSpecMutation::CreatePipeline {
                    pipeline: Pipeline {
                        pipeline_id,
                        org_id: self.org.clone(),
                        kind: PipelineKind::Egress,
                        phase: ProvisionPhase::Provisioning,
                        parallelism: Parallelism::Singleton,
                    },
                    specs: vec![spec],
                })
                .await
                .map(drop);
        }
        let held = doc
            .iter()
            .flat_map(|doc| doc.specs.values())
            .find(|held| held.pipeline_id == pipeline_id)
            .cloned();
        if held.as_ref() == Some(&spec) {
            return Ok(());
        }
        self.mutate(JobSpecMutation::ReplacePipelineSpecs {
            pipeline_id,
            specs: vec![spec],
        })
        .await?;
        let restarted = self
            .service
            .gate
            .restart_pipeline(self.ns.clone(), pipeline_id)
            .await;
        if let (Err(_), Some(held)) = (&restarted, held) {
            // The task still runs the old spec. A re-apply that finds the new one stored would
            // skip the restart for good: put the old one back so it repeats both steps.
            let _ = self
                .mutate(JobSpecMutation::ReplacePipelineSpecs {
                    pipeline_id,
                    specs: vec![held],
                })
                .await;
        }
        restarted?;
        Ok(())
    }

    /// The table's one reserved pipeline id, and the first spec id of its block.
    async fn reserve_table(&mut self, table_id: TableId) -> Result<(PipelineId, SpecId), Status> {
        let reserved = self
            .mutate(JobSpecMutation::ReservePipelineIds(Reserve::Table(
                table_id,
            )))
            .await?
            .reserved
            .ok_or_else(|| Status::internal(OPAQUE_BACKEND))?;
        let spec_id = SpecId::new(spec_id_base(u64::from(reserved.get())).map_err(id_status)?);
        Ok((reserved, spec_id))
    }

    /// Create, replace or leave the table's pipeline, so that it holds exactly `records`. Mirror
    /// specs are bound to their stream's one partition after a write, which a replace unbinds.
    async fn put_table_records(
        &mut self,
        pipeline_id: PipelineId,
        records: Vec<TaskSpecRecord>,
    ) -> Result<(), Status> {
        let doc = self.service.jobs.namespace(self.ns.clone()).await;
        let mut held: Vec<TaskSpecRecord> = doc
            .iter()
            .flat_map(|doc| doc.specs.values())
            .filter(|spec| spec.pipeline_id == pipeline_id)
            .cloned()
            .collect();
        held.sort_by_key(|spec| spec.spec_id);
        let exists = doc
            .iter()
            .any(|doc| doc.pipelines.contains_key(&pipeline_id));
        if exists && held == records {
            return Ok(());
        }
        let mirrors: Vec<SpecId> = records
            .iter()
            .filter(|record| mirror_generation(record).is_some())
            .map(|record| record.spec_id)
            .collect();
        let mutation = if exists {
            JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id,
                specs: records,
            }
        } else {
            JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id,
                    org_id: self.org.clone(),
                    kind: PipelineKind::Materialize,
                    phase: ProvisionPhase::Provisioning,
                    parallelism: Parallelism::Singleton,
                },
                specs: records,
            }
        };
        self.mutate(mutation).await?;
        for spec_id in mirrors {
            self.mutate(JobSpecMutation::SetPartitionBinding {
                spec_id,
                partitions: mirror_partitions(),
            })
            .await?;
        }
        Ok(())
    }

    async fn publish(
        &mut self,
        table: &DeclaredTable,
        outcome: &TableOutcome,
    ) -> Result<TableState, Status> {
        let (state, condition) = match outcome {
            TableOutcome::Ready(provisioned) => {
                self.write_materialize(table, provisioned).await?;
                ("ready", "")
            }
            TableOutcome::OperationalReady { relation, synced } => {
                self.write_operational(table, relation, *synced).await?;
                ("ready", "")
            }
            TableOutcome::Deferred { condition } => {
                self.retire_where(|lr| *lr == table.table_id).await?;
                ("deferred", *condition)
            }
            TableOutcome::NotReached => ("not_reached", ""),
        };
        Ok(TableState {
            name: table.name.clone(),
            state: state.to_owned(),
            condition: condition.to_owned(),
            table_id: table.table_id.0.to_string(),
            warnings: warnings_of(table),
        })
    }
}

/// The warnings of a declared table, computed from its kind and key (PD-RW34) and the
/// spelling of its dataset (P13.6 PD30).
fn warnings_of(table: &DeclaredTable) -> Vec<TableWarning> {
    let (kind, schema) = match &table.kind {
        DeclaredKind::Operational { schema, .. } => (TableEntryKind::Operational, schema),
        DeclaredKind::Lake { schema, .. } => (TableEntryKind::Lake, schema),
    };
    let mut warnings = table_warnings(kind, schema.table.key.len());
    if table.old_spelling {
        warnings.push(stair_org::TableWarning::SchemaSpelling);
    }
    warnings
        .into_iter()
        .map(|w| TableWarning {
            code: w.code().to_owned(),
            message: w.message().to_owned(),
            hint: w.hint().to_owned(),
        })
        .collect()
}

impl TablePublisher for ApplyRun {
    async fn table_done(
        &mut self,
        table: &DeclaredTable,
        outcome: &TableOutcome,
    ) -> Result<(), PublishFailed> {
        match self.publish(table, outcome).await {
            Ok(state) => {
                self.states.push(state);
                Ok(())
            }
            Err(status) => {
                self.cause = Some(status);
                Err(PublishFailed)
            }
        }
    }

    async fn run_log_done(&mut self, kind: RunLogKind) {
        let (table, outcome) = as_declared(&self.org, kind);
        if let Err(status) = self.publish(&table, &outcome).await {
            tracing::warn!(
                org = self.org.as_str(),
                code = ?status.code(),
                "execution log not published"
            );
        }
    }
}

async fn apply_one(
    gate: &AdmissionGate,
    org: &str,
    pipeline_id: u32,
    mut spec: ApplySpec,
    expected: Option<Revision>,
    deadline: Instant,
    foreground: bool,
) -> Result<u64, AdmissionError> {
    spec.if_not_exists = false;
    spec.create_type = if foreground {
        CreateType::Foreground
    } else {
        CreateType::Background
    };
    let revision = gate
        .apply_pipeline(
            ApplyPipelineRequest {
                org_id: org.to_owned(),
                pipeline_id: u64::from(pipeline_id),
                spec: spec.encode(),
                expected_revision: expected.map(Revision::get),
            },
            Some(deadline),
        )
        .await?;
    Ok(revision.get())
}

async fn drop_one(
    gate: &AdmissionGate,
    org: &str,
    pipeline_id: u32,
    expected: Option<Revision>,
) -> Result<(), AdmissionError> {
    match gate
        .drop_pipeline(DropPipelineRequest {
            org_id: org.to_owned(),
            pipeline_id: u64::from(pipeline_id),
            expected_revision: expected.map(Revision::get),
        })
        .await
    {
        Ok(_) | Err(AdmissionError::Catalog(ApplyError::NotFound { .. })) => Ok(()),
        Err(err) => Err(err),
    }
}

#[tonic::async_trait]
impl StairOrg for StairOrgService {
    async fn apply_org_document(
        &self,
        request: Request<ApplyOrgDocumentRequest>,
    ) -> Result<Response<ApplyOrgDocumentResponse>, Status> {
        self.refuse_over_limit().await?;
        let deadline = request_deadline(request.metadata());
        let req = request.into_inner();
        let org = require_org_id(&req.org_id)?.to_owned();
        let by = provenance(&req.by)?.to_owned();
        let deadline = request_frame(req.base_revision.as_deref(), deadline)?;
        let sent = Sent {
            id: deploy_id(&req.deploy_id)?,
            org,
            caller: by,
            limit: deadline.saturating_duration_since(Instant::now()),
            request: req,
        };
        let service = self.clone();
        // A task that panicked or was aborted says nothing about the deploy.
        let outcome = self
            .running
            .spawn(async move { submit(&service, sent).await })
            .await
            .unwrap_or(Err(Unsettled));
        reply(outcome).map(Response::new)
    }

    async fn plan_org_document(
        &self,
        request: Request<PlanOrgDocumentRequest>,
    ) -> Result<Response<PlanOrgDocumentResponse>, Status> {
        self.refuse_over_limit().await?;
        let deadline = request_deadline(request.metadata());
        let req = request.into_inner();
        let org = require_org_id(&req.org_id)?.to_owned();
        let deadline = request_frame(req.base_revision.as_deref(), deadline)?;
        // A plan records no provenance: the proto has no `by`.
        let call = match self.decode_call(
            &org,
            deadline,
            req.document,
            String::new(),
            req.base_revision,
        ) {
            Ok(call) => Call {
                deploy: req.deploy,
                source_destination: req.source_destination,
                ..call
            },
            Err(status) => return refused_plan(&org, status).map(Response::new),
        };
        let service = self.clone();
        self.running
            .spawn(run_plan(service, call))
            .await
            .ok_or_else(|| Status::internal(TASK_ENDED))?
            .map(Response::new)
    }

    async fn get_org_state(
        &self,
        request: Request<GetOrgStateRequest>,
    ) -> Result<Response<GetOrgStateResponse>, Status> {
        let req = request.into_inner();
        let org = require_org_id(&req.org_id)?.to_owned();
        run_state(self, &OrgId::new(&org)).await.map(Response::new)
    }

    async fn list_orgs(
        &self,
        request: Request<ListOrgsRequest>,
    ) -> Result<Response<ListOrgsResponse>, Status> {
        let ListOrgsRequest {
            organization,
            creator,
        } = request.into_inner();
        run_list(self, &organization, &creator)
            .await
            .map(Response::new)
    }

    async fn create_org(
        &self,
        request: Request<CreateOrgRequest>,
    ) -> Result<Response<CreateOrgResponse>, Status> {
        // `creator` and `superadmin` are trusted only from the Table API (P13.7 ticket 12a).
        // The interceptor already refuses every other caller; this keeps the rule at the
        // handler that reads them.
        only(&request, CallerKind::TableApi)?;
        self.refuse_over_limit().await?;
        let deadline = request_deadline(request.metadata());
        let service = self.clone();
        self.running
            .spawn(run_create(service, request.into_inner(), deadline))
            .await
            .ok_or_else(|| Status::from(Unsettled))?
            .map(Response::new)
    }

    async fn set_org_app(
        &self,
        request: Request<SetOrgAppRequest>,
    ) -> Result<Response<SetOrgAppResponse>, Status> {
        self.refuse_over_limit().await?;
        run_set_app(self, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn get_org_document(
        &self,
        request: Request<GetOrgDocumentRequest>,
    ) -> Result<Response<GetOrgDocumentResponse>, Status> {
        let req = request.into_inner();
        let org = require_org_id(&req.org_id)?;
        match self
            .documents
            .org_document(&OrgId::new(org))
            .await
            .map_err(document_status)?
        {
            Some(stored) => Ok(Response::new(GetOrgDocumentResponse {
                document: stored.document,
                revision: stored.revision,
            })),
            None => Err(Status::not_found(format!(
                "org `{org}` has no stored document"
            ))),
        }
    }

    async fn drop_org(
        &self,
        request: Request<DropOrgRequest>,
    ) -> Result<Response<DropOrgResponse>, Status> {
        let req = request.into_inner();
        let org = require_org_id(&req.org_id)?.to_owned();
        let by = provenance(&req.by)?.to_owned();
        let service = self.clone();
        self.running
            .spawn(run_drop(service, org, by))
            .await
            .ok_or_else(|| Status::internal(TASK_ENDED))?
            .map(Response::new)
    }

    async fn retire_table(
        &self,
        request: Request<RetireTableRequest>,
    ) -> Result<Response<RetireTableResponse>, Status> {
        self.refuse_over_limit().await?;
        let deadline = request_deadline(request.metadata());
        let req = request.into_inner();
        let call = table_call(deadline, &req.org_id, &req.label, &req.table_id, &req.by)?;
        let service = self.clone();
        self.running
            .spawn(run_retire_table(service, call))
            .await
            .ok_or_else(|| Status::internal(TASK_ENDED))?
            .map(Response::new)
    }

    async fn purge_table(
        &self,
        request: Request<PurgeTableRequest>,
    ) -> Result<Response<PurgeTableResponse>, Status> {
        self.refuse_over_limit().await?;
        let deadline = request_deadline(request.metadata());
        let req = request.into_inner();
        let call = table_call(deadline, &req.org_id, &req.label, &req.table_id, &req.by)?;
        let service = self.clone();
        self.running
            .spawn(run_purge_table(service, call))
            .await
            .ok_or_else(|| Status::internal(TASK_ENDED))?
            .map(Response::new)
    }

    async fn purge_output(
        &self,
        request: Request<PurgeOutputRequest>,
    ) -> Result<Response<PurgeOutputResponse>, Status> {
        self.refuse_over_limit().await?;
        let req = request.into_inner();
        let org = require_org_id(&req.org_id)?.to_owned();
        let by = provenance(&req.by)?.to_owned();
        let name = req.name.trim();
        if name.is_empty() {
            return Err(Status::invalid_argument("name is required"));
        }
        let service = self.clone();
        self.running
            .spawn(run_purge_view(
                service,
                OrgId::new(&org),
                name.to_owned(),
                by,
            ))
            .await
            .ok_or_else(|| Status::internal(TASK_ENDED))?
            .map(Response::new)
    }

    async fn give_back(
        &self,
        request: Request<GiveBackRequest>,
    ) -> Result<Response<GiveBackResponse>, Status> {
        self.refuse_over_limit().await?;
        let deadline = request_deadline(request.metadata());
        let service = self.clone();
        self.running
            .spawn(run_give_back(service, request.into_inner(), deadline))
            .await
            .ok_or_else(|| Status::internal(TASK_ENDED))?
            .map(Response::new)
    }

    async fn get_database_login(
        &self,
        request: Request<DatabaseLoginRequest>,
    ) -> Result<Response<DatabaseLoginResponse>, Status> {
        let req = request.into_inner();
        let org = OrgId::new(require_org_id(&req.org_id)?);
        let by = provenance(&req.by)?.to_owned();
        let logins = self.database_logins()?;
        self.running
            .spawn(async move { logins.state(&org, &by).await })
            .await
            .ok_or_else(|| Status::internal(TASK_ENDED))?
            .map(login_reply)
            .map(Response::new)
            .map_err(login_status)
    }

    async fn change_database_password(
        &self,
        request: Request<DatabaseLoginRequest>,
    ) -> Result<Response<DatabaseLoginResponse>, Status> {
        self.refuse_over_limit().await?;
        let req = request.into_inner();
        let org = OrgId::new(require_org_id(&req.org_id)?);
        let by = provenance(&req.by)?.to_owned();
        let logins = self.database_logins()?;
        // A task of its own, so a caller that hangs up does not stop it. No org lock and no
        // session permit: an apply that hangs holds both (P13.13 E2).
        self.running
            .spawn(async move { logins.change_password(&org, &by).await })
            .await
            .ok_or_else(|| Status::internal(TASK_ENDED))?
            .map(login_reply)
            .map(Response::new)
            .map_err(login_status)
    }

    async fn destroy_org(
        &self,
        request: Request<DestroyOrgRequest>,
    ) -> Result<Response<DestroyOrgResponse>, Status> {
        let deadline = request_deadline(request.metadata());
        let req = request.into_inner();
        let org = require_org_id(&req.org_id)?.to_owned();
        let by = provenance(&req.by)?.to_owned();
        let deadline = deadline.ok_or_else(|| Status::invalid_argument(NO_DEADLINE))?;
        let service = self.clone();
        self.running
            .spawn(run_destroy(service, org, by, deadline))
            .await
            .ok_or_else(|| Status::internal(TASK_ENDED))?
            .map(Response::new)
    }
}

/// The database that the catalog is in, when it is in Postgres (P13.13 PD11).
pub(super) fn catalog_database(catalog: &CatalogStoreBackend) -> Option<String> {
    match catalog {
        CatalogStoreBackend::Sql { url } => url.postgres_database(),
        CatalogStoreBackend::Mem => None,
    }
}

/// The answer of both database-login calls. It holds a password: never logged.
fn login_reply(state: LoginState) -> DatabaseLoginResponse {
    match state {
        LoginState::Ready { url, read } => DatabaseLoginResponse {
            state: "ready".to_owned(),
            reason: String::new(),
            url: url.expose().clone(),
            lake: read.map_or_else(String::new, |read| lake_part_name(read.lake).to_owned()),
            waiting_rows: read.map(|read| read.waiting_rows),
            refused_rows: read.map(|read| read.refused_rows),
        },
        LoginState::None(why) => DatabaseLoginResponse {
            state: "none".to_owned(),
            reason: why.to_string(),
            url: String::new(),
            lake: String::new(),
            waiting_rows: None,
            refused_rows: None,
        },
    }
}

fn lake_part_name(lake: LakePart) -> &'static str {
    match lake {
        LakePart::Ready => "ready",
        LakePart::Missing(LakeMissing::Address) => "no_address",
        LakePart::Missing(LakeMissing::Extension) => "no_extension",
        LakePart::Missing(LakeMissing::Collation) => "no_collation",
    }
}

fn login_status(error: LoginError) -> Status {
    match error {
        refused @ LoginError::Refused(_) => Status::failed_precondition(refused.to_string()),
        LoginError::Failed(reason) => {
            tracing::warn!(reason, "database login call failed");
            Status::unavailable("database login step failed; retry")
        }
    }
}

impl StairOrgService {
    fn database_logins(&self) -> Result<Arc<DatabaseLogins>, Status> {
        self.lake
            .as_ref()
            .and_then(|lake| lake.logins.clone())
            .ok_or_else(|| Status::failed_precondition(NO_ORG_DATABASE))
    }

    /// E4 of P13.13: closes the project's login and forgets its password, before the project is
    /// dropped or destroyed.
    async fn retire_login(&self, org: &OrgId) -> Result<(), Status> {
        match self.lake.as_ref().and_then(|lake| lake.logins.as_ref()) {
            Some(logins) => logins.retire(org).await.map_err(login_status),
            None => Ok(()),
        }
    }

    /// The decode `ApplyOrgDocument` and `PlanOrgDocument` share: the strict document decode,
    /// and the org-database check.
    pub(super) fn decode_call(
        &self,
        org: &str,
        deadline: Instant,
        document: String,
        by: String,
        base_revision: Option<String>,
    ) -> Result<Call, Status> {
        let decoded = OrgDocument::from_authored(&document)
            .and_then(|decoded| decoded.require_org_encrypt_keys(org).map(|()| decoded))
            .map_err(|err| Status::invalid_argument(err.to_string()))?;
        let Some(lake) = &self.lake else {
            return Err(Status::failed_precondition(NO_ORG_DATABASE));
        };
        if lake.sinks.is_none()
            && let Some(sink) = decoded.sinks.keys().next()
        {
            let refusal = OrgError::SinkNotInThisEdition {
                sink: sink.as_str().to_owned(),
            };
            return Err(Status::invalid_argument(refusal.to_string()));
        }
        Ok(Call {
            org: org.to_owned(),
            deadline,
            document: decoded,
            authored: document,
            by,
            base_revision,
            first_admin: None,
            deploy: false,
            source_destination: false,
        })
    }
}

/// The checks the org document calls share before the document is read: a present base
/// revision is non-empty, and the call carries a gRPC deadline.
pub(super) fn request_frame(
    base_revision: Option<&str>,
    deadline: Option<Instant>,
) -> Result<Instant, Status> {
    if base_revision == Some("") {
        return Err(Status::invalid_argument("base_revision is empty"));
    }
    deadline.ok_or_else(|| Status::invalid_argument(NO_DEADLINE))
}

/// Step 5's view ids (PD19): the document's, the retired ones and those this apply retires, so
/// a retired view keeps its access rows.
fn install_view_ids(
    org: &OrgId,
    document: &OrgDocument,
    retired: &[RetiredView],
    left: &[View],
) -> Vec<[u8; 16]> {
    let declared = document.materialized_views.iter().map(|v| &v.name);
    let names = declared
        .chain(retired.iter().map(|v| &v.name))
        .chain(left.iter().map(|v| &v.name));
    let ids: BTreeSet<[u8; 16]> = names
        .map(|name| view::table_id(org, &view::fold(name)))
        .collect();
    ids.into_iter().collect()
}

/// The dropped-org evidence (Q-RW52 = A): the org's `Provision` pipeline holds no spec.
fn is_dropped(snapshot: &stair_catalog::DesiredState, org: &OrgId) -> bool {
    snapshot
        .namespace(&Namespace::Org(org.clone()))
        .is_some_and(|doc| {
            doc.pipelines
                .values()
                .filter(|p| p.kind == PipelineKind::Provision)
                .any(|p| doc.specs.values().all(|s| s.pipeline_id != p.pipeline_id))
        })
}

/// One `deferred` row per StreamQuery table (PD-RW21, Q-RW51 = A). A Parse table has no row:
/// its spec is the `parse` pipeline's, and its relation is the worker's to create (PD6).
fn deferred_rows(document: &OrgDocument) -> Vec<TableState> {
    document
        .stream
        .iter()
        .flat_map(|section| &section.workflows)
        .flat_map(|workflow| &workflow.tables)
        .filter_map(|table| match table {
            StreamTable::Query(query) => Some(TableState {
                name: query.name.clone(),
                state: "deferred".to_owned(),
                condition: STREAM_QUERY_DEFERRED.to_owned(),
                table_id: String::new(),
                warnings: Vec::new(),
            }),
            StreamTable::Parse(_) => None,
        })
        .collect()
}

/// The Parse tables the org's `parse` pipeline holds, decoded from each stored spec input
/// (PA-PSP2). An unreadable input is an internal error: the apply cannot prove the revision.
fn stored_parse_tables(
    snapshot: &stair_catalog::DesiredState,
    org: &OrgId,
) -> Result<Vec<ParseTable>, Status> {
    #[derive(serde::Deserialize)]
    struct StoredParse {
        table: ParseTable,
    }
    snapshot
        .namespace(&Namespace::Org(org.clone()))
        .into_iter()
        .flat_map(|doc| doc.specs.values())
        .filter(|spec| matches!(spec.body, TaskSpec::Parse { .. }))
        .map(|spec| {
            spec.input
                .as_deref()
                .and_then(|input| serde_json::from_str::<StoredParse>(input).ok())
                .map(|stored| stored.table)
                .ok_or_else(|| Status::internal("stored parse spec is unreadable"))
        })
        .collect()
}

/// PA-PS2: each Parse table of the new document against its stored declaration, by name. Runs
/// before the first write of the apply.
fn check_parse_revisions(
    snapshot: &stair_catalog::DesiredState,
    org: &OrgId,
    document: &OrgDocument,
) -> Result<(), Status> {
    let stored = stored_parse_tables(snapshot, org)?;
    let next_tables = document
        .stream
        .iter()
        .flat_map(|section| &section.workflows)
        .flat_map(|workflow| &workflow.tables)
        .filter_map(|table| match table {
            StreamTable::Parse(parse) => Some(parse),
            StreamTable::Query(_) => None,
        });
    for next in next_tables {
        let prev = stored
            .iter()
            .find(|prev| prev.name.eq_ignore_ascii_case(&next.name));
        if let Some(prev) = prev {
            check_parse_revision(prev, next)
                .map_err(|err| Status::failed_precondition(err.to_string()))?;
        }
    }
    Ok(())
}

fn run_of(service: &StairOrgService, org: &OrgId, chain: OrgChain) -> ApplyRun {
    ApplyRun {
        chain,
        service: service.clone(),
        org: org.clone(),
        ns: Namespace::Org(org.clone()),
        pg_user: service
            .lake
            .as_ref()
            .map(|lake| lake.pg_user.clone())
            .unwrap_or_default(),
        deployment: service
            .lake
            .as_ref()
            .map_or(Deployment::Cloud, |lake| lake.deployment),
        sinks: service.lake.as_ref().and_then(|lake| lake.sinks.clone()),
        states: Vec::new(),
        cause: None,
        cdc: None,
    }
}

/// What `prepare` decided before the first write. `execute` writes from it; `run_plan`
/// diffs from it. Both call `prepare`, so they cannot disagree (D-OC7).
pub(super) struct Prepared {
    pub(super) org_id: OrgId,
    /// The call's document with the full column list of each synced table (P12.48 PD5).
    pub(super) document: OrgDocument,
    /// What the pipelines do with each synced table.
    pub(super) synced: Vec<SyncedTable>,
    /// What was read of the org database's synced tables.
    pub(super) held: Held,
    pub(super) existing: Option<PipelineIds>,
    pub(super) stored: Option<StoredOrgDocument>,
    pub(super) lowered: Lowered,
    pub(super) admitted: Admitted,
    pub(super) functions: CheckedFunctions,
    /// A function calls `run_later`, so the org needs the Batch task (P12.46 SA9).
    pub(super) calls_run_later: bool,
    /// The org record's app fields, read on every plan and apply, whoever calls (PD15).
    pub(super) app: Option<AppRecord>,
    /// D8's refusals; empty unless the caller is a deploy principal (PD14).
    pub(super) deploy_refusals: Vec<Change>,
    /// The refused names and column changes of views; empty when apply may go on (SA7).
    pub(super) view_refusals: Vec<Change>,
    /// The views the applied Batch spec holds and the document leaves: apply retires them.
    pub(super) left: Vec<View>,
    /// The org's retired views, read on every call through `records` (PD19).
    pub(super) retired: Vec<RetiredView>,
}

/// Folded view name to the principals holding an access row on it, for each view `document` or
/// `stored` declares: a view that leaves can still be replaced by a table. One read of kind `table` through `LakeWave.grants` (PD17). A failed read refuses
/// the call.
async fn view_grantees(
    lake: &LakeWave,
    org: &OrgId,
    document: &OrgDocument,
    stored: Option<&OrgDocument>,
) -> Result<BTreeMap<String, Vec<String>>, Status> {
    let names: BTreeMap<String, String> = document
        .materialized_views
        .iter()
        .chain(stored.into_iter().flat_map(|old| &old.materialized_views))
        .map(|declared| {
            let folded = view::fold(&declared.name);
            let object = Uuid::from_bytes(view::table_id(org, &folded)).to_string();
            (object, folded)
        })
        .collect();
    let rows = (lake.grants)(org, "table", names.keys().cloned().collect())
        .await
        .map_err(|reason| {
            tracing::warn!(reason, org = org.as_str(), "view grants unreadable");
            Status::unavailable("org database did not answer for view grants")
        })?;
    let mut grantees: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (object, principal) in rows {
        if let Some(folded) = names.get(&object) {
            grantees.entry(folded.clone()).or_default().push(principal);
        }
    }
    Ok(grantees)
}

/// Apply refuses before it writes: view refusals as `InvalidArgument`, then deploy refusals as
/// `PermissionDenied` starting with `DEPLOY_REFUSED_PREFIX` (PD14).
fn refusal_status(view_refusals: &[Change], deploy_refusals: &[Change]) -> Option<Status> {
    let named = |rows: &[Change]| {
        rows.iter()
            .map(|row| format!("{} `{}`: {}", row.kind, row.name, row.detail))
            .collect::<Vec<_>>()
            .join("; ")
    };
    if !view_refusals.is_empty() {
        return Some(Status::invalid_argument(named(view_refusals)));
    }
    if deploy_refusals.is_empty() {
        return None;
    }
    Some(Status::permission_denied(format!(
        "{DEPLOY_REFUSED_PREFIX}{}",
        named(deploy_refusals)
    )))
}

/// The principal step 5 grants each new view to: the record's runtime when the record names an
/// app and a non-empty runtime. The caller does not matter (D9, PD16).
fn output_grant(app: Option<&AppRecord>) -> Option<String> {
    let app = app?;
    let runtime = app
        .runtime
        .as_ref()
        .map(|key| key.principal.as_str())
        .filter(|runtime| !runtime.is_empty())?;
    (!app.app.is_empty()).then(|| runtime.to_owned())
}

/// `apply_org_document` steps 3 to 9: the dropped-org check, the stored document, the base
/// revision, lowering, admission and the function check. Writes nothing. The caller holds the
/// org lock. A resumed deploy skips the refusals that compare with the previous document.
pub(super) async fn prepare(
    service: &StairOrgService,
    call: &Call,
    basis: Basis,
) -> Result<Prepared, Status> {
    let resumed = basis == Basis::Resumed;
    let org = call.org.as_str();
    let org_id = OrgId::new(org);
    let binding = service.binding.as_deref();
    service
        .tenancy
        .admit(binding, &org_id, Write::Check)
        .await?;
    let snapshot = service.jobs.snapshot().await;
    if is_dropped(&snapshot, &org_id) {
        return Err(Status::failed_precondition(format!(
            "org `{org}` was dropped; org ids are never reused"
        )));
    }
    let existing = resolve(org, &snapshot).map_err(id_status)?;
    let stored = service
        .documents
        .org_document(&org_id)
        .await
        .map_err(document_status)?;
    if !resumed {
        check_base(
            org,
            call.base_revision.as_deref(),
            stored.as_ref(),
            existing.is_some(),
        )?;
    }
    let previous = stored
        .as_ref()
        .map(|stored| OrgDocument::from_authored(&stored.document))
        .transpose()
        .map_err(|_| Status::internal(OPAQUE_BACKEND))?;
    if !resumed
        && !call.source_destination
        && let Some(label) = origin_change(&call.document, previous.as_ref())
    {
        return Err(Status::invalid_argument(format!(
            "origin_needs_source_route: table `{label}`: only the source routes write `origin`"
        )));
    }
    let lowering_ids = match existing {
        Some(ids) => ids,
        None => bind_run(PROVISIONAL).map_err(id_status)?,
    };
    let lake = service.lake.as_ref();
    // The function checks need the full column list of a synced table, as all below does.
    let (
        Resolved {
            document: resolved_document,
            synced,
        },
        held,
    ) = resolve_document(
        lake.map(AsRef::as_ref),
        &org_id,
        &call.document,
        previous.as_ref(),
        &snapshot,
        existing.is_some(),
    )
    .await?;
    let document = &resolved_document;
    // Before the checks below, whose own answer for these would be to turn CDC on.
    reader_refusals(document)?;
    if let Some(lake) = lake {
        lake_copy_refusal(lake, &org_id, document, &snapshot, &held).await?;
    }
    let pg_user = lake.map_or("", |lake| lake.pg_user.as_str());
    let lowered = lower(org, document, lowering_ids, pg_user).map_err(lower_status)?;
    check_parse_revisions(&snapshot, &org_id, document)?;
    if let Some(lake) = lake {
        admit_cdc(document, lake.pg_log).map_err(lower_status)?;
        if let Some(sinks) = &lake.sinks {
            sinks
                .admit(document, lake.integrations, &lake.egress)
                .map_err(|refusal| lower_status(LowerError::Egress(refusal)))?;
        }
    }
    let admitted = match lake {
        Some(lake) => admit(lake.catalog.as_ref(), &org_id, document).await?,
        None => Admitted::default(),
    };
    let not_live: BTreeSet<String> = admitted.not_live.keys().cloned().collect();
    let functions = check_functions(&ApplyTables {
        document,
        retiring: &not_live,
    })
    .map_err(|err| Status::invalid_argument(err.to_string()))?;
    check_schedules(document).map_err(|err| Status::invalid_argument(err.to_string()))?;
    check_batch_inputs(document).await?;
    if lake.is_some_and(|lake| !lake.lake_engine) && !document.materialized_views.is_empty() {
        return Err(Status::invalid_argument(NO_LAKE));
    }
    let calls_run_later = calls_run_later(document);
    if !resumed
        && let Some(label) =
            origin_added(document, previous.as_ref()).find(|label| functions.writes(label))
    {
        return Err(Status::invalid_argument(format!(
            "origin_on_written_table: table `{label}`: a function writes it; a source cannot own it"
        )));
    }
    let (app, retired) = match &service.records {
        Some(records) => (
            records.app(&org_id).await.map_err(document_status)?,
            records
                .retired_views(&org_id)
                .await
                .map_err(document_status)?,
        ),
        None => (None, Vec::new()),
    };
    let needs_runtime_key = calls_run_later || !document.schedules.is_empty();
    let enforced = lake.is_some_and(|lake| lake.auth_mode == AuthMode::Enforce);
    let has_runtime_key = app
        .as_ref()
        .and_then(|app| app.runtime.as_ref())
        .is_some_and(|runtime| runtime.key_id.is_some());
    if needs_runtime_key && enforced && !has_runtime_key {
        return Err(Status::invalid_argument(NO_RUNTIME_KEY));
    }
    let (deploy_refusals, refused_views, gone_views) = match lake {
        Some(_) if resumed => {
            let current = current_views(service, &org_id).await?;
            (Vec::new(), Vec::new(), left(document, current))
        }
        Some(lake) => {
            let current = current_views(service, &org_id).await?;
            let shapes = changed_shapes(lake, document, previous.as_ref(), &current).await?;
            let refused_views = view_refusals(document, &shapes, &retired);
            let deploy_refusals = if call.deploy {
                let grantees = view_grantees(lake, &org_id, document, previous.as_ref()).await?;
                deploy_refusals(
                    document,
                    &DeployFacts {
                        stored: previous.as_ref(),
                        app: app.as_ref(),
                        view_grantees: &grantees,
                    },
                )
            } else {
                Vec::new()
            };
            (deploy_refusals, refused_views, left(document, current))
        }
        None => (Vec::new(), Vec::new(), Vec::new()),
    };
    Ok(Prepared {
        org_id,
        document: resolved_document,
        synced,
        held,
        existing,
        stored,
        lowered,
        admitted,
        functions,
        calls_run_later,
        app,
        deploy_refusals,
        view_refusals: refused_views,
        left: gone_views,
        retired,
    })
}

/// P13.6 PD31: the text an apply stores. A document whose table entries name their dataset
/// with the old spelling `schema` comes back with `dataset` in its place and every object's
/// keys sorted; any other document comes back byte for byte.
fn with_dataset_spelling(authored: &str) -> String {
    let Ok(mut document) = serde_json::from_str::<Value>(authored) else {
        return authored.to_owned();
    };
    let mut renamed = false;
    if let Some(tables) = document.get_mut("tables").and_then(Value::as_object_mut) {
        for entry in tables.values_mut().filter_map(Value::as_object_mut) {
            if let Some(dataset) = entry.remove("schema") {
                entry.insert("dataset".to_owned(), dataset);
                renamed = true;
            }
        }
    }
    if !renamed {
        return authored.to_owned();
    }
    sort_keys(&mut document);
    document.to_string()
}

/// Sorts every object's keys, also when `serde_json` keeps insertion order.
fn sort_keys(value: &mut Value) {
    match value {
        Value::Object(object) => {
            let mut entries: Vec<_> = std::mem::take(object).into_iter().collect();
            entries.sort_by(|(a, _), (b, _)| a.cmp(b));
            for (key, mut child) in entries {
                sort_keys(&mut child);
                object.insert(key, child);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(sort_keys),
        _ => {}
    }
}

/// P14.6 D4: the first table whose `origin` this document creates, adds, changes or drops against
/// `previous`. Carrying it unchanged is no change.
fn origin_change<'a>(document: &'a OrgDocument, previous: Option<&OrgDocument>) -> Option<&'a str> {
    let before = |label: &str| {
        previous
            .and_then(|previous| previous.tables.get(label))
            .and_then(|entry| entry.origin.as_ref())
    };
    document
        .tables
        .iter()
        .find(|(label, entry)| entry.origin.as_ref() != before(label))
        .map(|(label, _)| label.as_str())
}

/// P14.6 program § import: the tables that gain `origin` in this document, new or existing.
fn origin_added<'a>(
    document: &'a OrgDocument,
    previous: Option<&'a OrgDocument>,
) -> impl Iterator<Item = &'a str> {
    document
        .tables
        .iter()
        .filter(move |(label, entry)| {
            entry.origin.is_some()
                && previous
                    .and_then(|previous| previous.tables.get(label.as_str()))
                    .is_none_or(|before| before.origin.is_none())
        })
        .map(|(label, _)| label.as_str())
}

/// P14.6 E7, PD5: the ids among `objects` (table ids) that a source writes: a `service:src-`
/// principal holds a grant on it or a `source_writer` row names it. One read of each. Without
/// source support in the install hook, nothing is read.
async fn source_written(
    lake: &LakeWave,
    org: &OrgId,
    objects: Vec<String>,
) -> Result<BTreeSet<String>, Status> {
    let Some(source_tables) = lake.source_tables.as_ref() else {
        return Ok(BTreeSet::new());
    };
    if objects.is_empty() {
        return Ok(BTreeSet::new());
    }
    let unreadable = |reason: String| {
        tracing::warn!(reason, org = org.as_str(), "source writers unreadable");
        Status::unavailable("org database did not answer for source writers")
    };
    let grants = (lake.grants)(org, "table", objects.clone())
        .await
        .map_err(unreadable)?;
    let records = source_tables(org, objects).await.map_err(unreadable)?;
    Ok(grants
        .into_iter()
        .filter(|(_, principal)| principal.starts_with("service:src-"))
        .map(|(object, _)| object)
        .chain(records)
        .collect())
}

/// P14.6 E7: retiring a table a source writes.
fn table_has_source(label: &str) -> Status {
    Status::failed_precondition(format!(
        "table_has_source: retire `{label}`: a source writes this table; delete the source first"
    ))
}

/// P14.6 E7, PD5, P14.5 D-OW5: a table a source writes is neither retired nor exported where the
/// edition's sinks say it would loop. One read of each source key for all such tables of this apply.
async fn source_refusal(
    lake: &LakeWave,
    org: &OrgId,
    document: &OrgDocument,
    retire: &[(String, TableId)],
) -> Result<(), Status> {
    if lake.source_tables.is_none() {
        return Ok(());
    }
    let exported = lake
        .sinks
        .as_ref()
        .map(|sinks| sinks.source_loops(document))
        .unwrap_or_default();
    let live: Vec<(String, TableId)> = if exported.is_empty() {
        Vec::new()
    } else {
        unreleased_tables(lake, org)
            .await?
            .into_iter()
            .filter(|(label, _)| exported.contains_key(label))
            .collect()
    };
    let objects: Vec<String> = retire
        .iter()
        .chain(&live)
        .map(|(_, id)| id.0.to_string())
        .collect();
    let written = source_written(lake, org, objects).await?;
    let writes = |id: &TableId| written.contains(&id.0.to_string());
    if let Some((label, _)) = retire.iter().find(|(_, id)| writes(id)) {
        return Err(table_has_source(label));
    }
    if let Some(refusal) = live
        .iter()
        .find(|(_, id)| writes(id))
        .and_then(|(label, _)| exported.get(label))
    {
        return Err(Status::failed_precondition(refusal.clone()));
    }
    Ok(())
}

/// After step 5 (P14.6 E3, PD3, review finding 8): the hook's sweep of expired unclaimed source
/// writers, then each swept id's `src-<id>` tokens revoked, and one warning per orphan member.
/// Best effort: a failure is logged, and the next apply sweeps again. Ids that stay unrevoked are
/// logged; a failed orphan read only drops the warnings.
async fn sweep_and_revoke(lake: &LakeWave, org: &OrgId) -> Vec<String> {
    let (swept, orphans) = match (lake.source_sweep)(org).await {
        Ok(found) => found,
        Err(reason) => {
            tracing::warn!(reason, org = org.as_str(), "source sweep failed");
            return Vec::new();
        }
    };
    if !swept.is_empty() {
        match lake.tokens.as_ref() {
            Some(store) => {
                if let Err(error) = revoke_source_tokens(store.as_ref(), org, &swept).await {
                    tracing::warn!(%error, org = org.as_str(), ?swept, "swept source tokens not revoked");
                }
            }
            None => {
                tracing::warn!(
                    org = org.as_str(),
                    ?swept,
                    "no token store; swept source tokens not revoked"
                );
            }
        }
    }
    match orphans {
        Ok(orphans) => orphans
            .into_iter()
            .map(|principal| format!("source principal with no record: {principal}"))
            .collect(),
        Err(reason) => {
            tracing::warn!(
                reason,
                org = org.as_str(),
                "source orphan members unreadable"
            );
            Vec::new()
        }
    }
}

/// Step 5, the function step, the rows of the schedules and pipelines, and what a table that
/// lost its `from` still has (P12.48 PD10, E1).
struct LockingSteps<'a> {
    lake: &'a LakeWave,
    plan: &'a OrgPlan,
    functions: &'a FunctionPlan,
    input: &'a BatchInput,
    deadline: Instant,
    run: &'a mut ApplyRun,
    /// The tables that E2 took down.
    taken: &'a mut BTreeSet<TableId>,
    /// What the sweep of the last round warned about.
    warnings: Vec<String>,
    /// Whether the last round got past step 5.
    past_step5: bool,
}

impl Part for LockingSteps<'_> {
    async fn run(&mut self) -> Result<(), OrgFailure> {
        let until = self.deadline.into_std();
        self.past_step5 = false;
        self.run.states.clear();
        (self.lake.provision)(self.plan, until, self.run).await?;
        self.past_step5 = true;
        self.warnings = sweep_and_revoke(self.lake, &self.plan.org).await;
        (self.lake.functions)(self.functions, until).await?;
        // SA4: the rows match the new document before the task that runs them is placed.
        (self.lake.schedules)(&self.plan.org, self.input, until).await?;
        // E2: after the document has changed, so no sync writes what comes down.
        (self.lake.settle)(self.plan, until, self.taken).await
    }
}

/// What must hold before the first write. The caller holds the org lock.
pub(super) async fn accept(
    service: &StairOrgService,
    call: &Call,
    basis: Basis,
) -> Result<Prepared, Status> {
    let prepared = prepare(service, call, basis).await?;
    if let Some(status) = refusal_status(&prepared.view_refusals, &prepared.deploy_refusals) {
        return Err(status);
    }
    if !prepared.left.is_empty() && service.records.is_none() {
        return Err(Status::failed_precondition(NO_RECORDS));
    }
    if let Some(lake) = service.lake.as_ref() {
        let retire = &prepared.admitted.retire;
        source_refusal(lake, &prepared.org_id, &prepared.document, retire).await?;
    }
    Ok(prepared)
}

/// Program § 10.4: the writes of an accepted apply, each step of which is safe to repeat. The
/// caller holds the org lock and a session permit, which is given back while a table is held
/// (P12.48 PD10).
pub(super) async fn execute(
    service: &StairOrgService,
    permit: &mut Option<OrgPermit>,
    call: Call,
    prepared: Prepared,
) -> Result<ApplyOrgDocumentResponse, Status> {
    let Prepared {
        org_id,
        document,
        synced,
        held,
        existing,
        stored,
        lowered,
        admitted,
        functions,
        calls_run_later,
        app,
        left,
        retired,
        ..
    } = prepared;
    let Call {
        org,
        deadline,
        authored,
        by,
        first_admin,
        ..
    } = call;
    let lake = service.lake.as_ref();

    // Bound before the first write, so of two first applies only one provisions (A4-D2).
    let binding = service.binding.as_deref();
    service.tenancy.admit(binding, &org_id, Write::Bind).await?;

    let mut run = run_of(
        service,
        &org_id,
        OrgChain::begin(service.jobs.as_ref(), &org_id, service.lost.clone()).await,
    );

    // A first apply proves the org database before it writes any catalog row, so a
    // refusal leaves nothing live. The steps are idempotent; the full run repeats them.
    if let Some(lake) = lake.filter(|_| existing.is_none()) {
        let probe = OrgPlan {
            org: org_id.clone(),
            tables: Vec::new(),
            cdc: None,
            egress: false,
            outputs: Vec::new(),
            first_admin: None,
            output_grant: None,
        };
        if let Err(failure) = (lake.provision)(&probe, deadline.into_std(), &mut run).await {
            return Err(provision_status(&mut run, failure, &[]).await);
        }
    }

    // Tables are declared from the authored text, so its old spelling still warns (PD30).
    let to_store = with_dataset_spelling(&authored);
    let revision = org_document_revision(&to_store);
    if stored.as_ref().map(|doc| doc.revision.as_str()) != Some(revision.as_str()) {
        let base = stored.as_ref().map(|doc| doc.revision.as_str());
        let won = service
            .documents
            .put_org_document(&org_id, base, &to_store, &by)
            .await
            .map_err(document_status)?;
        if !won {
            return Err(stale_status(service, &org_id).await);
        }
    }
    // The document that omits a view is stored, so the view is retired now, before any hop that
    // could fail (PD19). A resend writes the same records again.
    if let Some(records) = &service.records
        && !left.is_empty()
    {
        let retiring: Vec<RetiredView> = left
            .iter()
            .map(|gone| RetiredView {
                name: view::fold(&gone.name),
                authored: gone.name.clone(),
                table: gone.table.clone(),
            })
            .collect();
        records
            .retire_views(&org_id, &retiring)
            .await
            .map_err(document_status)?;
    }

    let outcome = async {
        let mut declared = match lake {
            Some(lake) => declare_tables(
                &lake.writer,
                lake.catalog.as_ref(),
                &org_id,
                authored.as_bytes(),
                &document.tables,
                &lake.topics,
            )
            .await
            .map_err(declare_status)?,
            None => Vec::new(),
        };

        let (ids, lowered) = match existing {
            Some(ids) => (ids, lowered),
            None => {
                let committed = run
                    .mutate(JobSpecMutation::ReservePipelineIds(Reserve::Run(RUN_WIDTH)))
                    .await?;
                let base = committed
                    .reserved
                    .ok_or_else(|| Status::internal(OPAQUE_BACKEND))?;
                let ids = bind_run(base.get()).map_err(id_status)?;
                (ids, rebase(lowered, &OrgId::new(&org), ids))
            }
        };

        if let Some(lake) = lake.filter(|_| lowered.parse.is_some() || lowered.sink.is_some())
            && let Some(output) = &lake.output
        {
            let stream = output_stream(&org_id, ids.provision);
            output(&stream).await.map_err(output_status)?;
        }

        let provision_rev = run
            .hop(ids.provision, Some(lowered.provision), false, deadline)
            .await
            .map_err(|err| hop_status(&org, "provision", &[], err))?
            .ok_or_else(|| Status::internal(OPAQUE_BACKEND))?;
        let mut applied = vec!["provision"];

        // PA-CDC1: the relay's config carries every new layout revision before step 5's DDL.
        let cdc_is_new = match lake.filter(|_| document.cdc()) {
            Some(_) => run
                .service
                .jobs
                .namespace(run.ns.clone())
                .await
                .as_deref()
                .and_then(cdc_of)
                .is_none(),
            None => false,
        };
        let mut left_out = left_out_of_cdc(&declared, &synced, &held);
        let cdc = match lake.filter(|_| document.cdc()) {
            Some(_) => {
                rebind_cdc(
                    &mut run, &org_id, ids.cdc, &declared, &left_out, deadline, &applied,
                )
                .await?
            }
            None => None,
        };

        run.chain.guard_deadline(deadline);
        let (warnings, batch) = match lake {
            Some(lake) => {
                let input = batch_input(
                    &org_id,
                    &document,
                    &synced,
                    &declared,
                    &lake.pg_user,
                    lake.deployment,
                )
                .map_err(lower_status)?;
                for table in &mut declared {
                    let DeclaredKind::Operational { synced: shape, .. } = &mut table.kind else {
                        continue;
                    };
                    let Some(entry) = synced
                        .iter()
                        .find(|entry| entry.table.eq_ignore_ascii_case(&table.name))
                    else {
                        continue;
                    };
                    let target = input.synced.get(&entry.table);
                    *shape = Some(
                        target
                            .and_then(|target| sync_shape(entry, target))
                            .ok_or_else(|| Status::internal("a synced table without a target"))?,
                    );
                }
                let mut plan = OrgPlan {
                    org: org_id.clone(),
                    tables: declared.clone(),
                    cdc,
                    egress: lake
                        .sinks
                        .as_ref()
                        .is_some_and(|sinks| sinks.needs_progress_role(&document)),
                    outputs: install_view_ids(&org_id, &document, &retired, &left),
                    first_admin,
                    output_grant: output_grant(app.as_ref()),
                };
                let roles = org_roles(&org_id, &lake.pg_user);
                let relations = operational_relations(&declared);
                let table_ids = declared
                    .iter()
                    .map(|table| (table.name.clone(), table.table_id))
                    .collect();
                let function_plan = FunctionPlan {
                    org: org_id.clone(),
                    functions: functions
                        .render(&relations, &table_ids, &roles.table_api)
                        .map_err(|err| Status::invalid_argument(err.to_string()))?,
                };

                let mut taken = BTreeSet::new();
                let (ran, warnings, past_step5) = loop {
                    let mut steps = LockingSteps {
                        lake,
                        plan: &plan,
                        functions: &function_plan,
                        input: &input,
                        deadline,
                        run: &mut run,
                        taken: &mut taken,
                        warnings: Vec::new(),
                        past_step5: false,
                    };
                    let ran = while_busy(service, permit, deadline, &mut steps).await;
                    let LockingSteps {
                        warnings,
                        past_step5,
                        ..
                    } = steps;
                    // A table that E2 took down is a plain one now. With CDC on it joins the
                    // relay's config and its publication here, as any plain table does.
                    if ran.is_err() || !document.cdc() || taken.is_empty() {
                        break (ran, warnings, past_step5);
                    }
                    left_out.retain(|table| !taken.contains(table));
                    taken.clear();
                    plan.cdc = rebind_cdc(
                        &mut run, &org_id, ids.cdc, &declared, &left_out, deadline, &applied,
                    )
                    .await?;
                };
                if let Err(failure) = ran {
                    // A relay config this apply introduced has no relay role to log in with yet.
                    if !past_step5 && cdc_is_new && plan.cdc.is_some() {
                        let undone = run.hop(ids.cdc, None, false, deadline).await;
                        if undone.is_err() {
                            tracing::warn!(org = org.as_str(), "cdc spec of a failed apply stays");
                        }
                    }
                    return Err(match failure {
                        OrgFailure::Busy { relation } => {
                            let refreshing = match label_of(&relation, &declared) {
                                Some(table) => (lake.refreshing)(&org_id, table.to_owned()).await,
                                None => None,
                            };
                            busy_status(&relation, &declared, refreshing.as_deref())
                        }
                        OrgFailure::NotReady { table, condition } => {
                            not_ready_status(&table, &condition)
                        }
                        failure if past_step5 => function_status(failure),
                        failure => provision_status(&mut run, failure, &declared).await,
                    });
                }
                let needs_task =
                    !input.work.is_empty() || calls_run_later || run.has_batch_task().await;
                let batch = needs_task
                    .then(|| batch_spec(&input, ids.batch))
                    .transpose()
                    .map_err(lower_status)?;
                (warnings, batch)
            }
            None => (Vec::new(), None),
        };
        if let Some(lake) = lake {
            for (_, table_id) in &admitted.retire {
                retire_table(&mut run, lake, *table_id, Some(deadline)).await?;
            }
        }
        let keep: BTreeSet<TableId> = declared.iter().map(|table| table.table_id).collect();
        run.retire_where(|table| !keep.contains(table)).await?;

        run.write_egress(&document, &declared, deadline, &applied)
            .await?;

        let batch_out = run
            .hop(ids.batch, batch, false, deadline)
            .await
            .map_err(|err| hop_status(&org, "batch", &applied, err))?;
        if batch_out.is_some() {
            applied.push("batch");
        }
        let sink_out = run
            .hop(ids.sink, lowered.sink, false, deadline)
            .await
            .map_err(|err| hop_status(&org, "sink", &applied, err))?;
        if sink_out.is_some() {
            applied.push("sink");
        }
        run.hop(ids.parse, lowered.parse, false, deadline)
            .await
            .map_err(|err| hop_status(&org, "parse", &applied, err))?;
        // After the last change of a table or a materialized view (P13.13 E6).
        let mut warnings = warnings;
        if let Some(lake) = lake {
            warnings.extend(login_objects(service, lake, &org_id).await?);
            // E1: the login is made and has its rights; it may sign in from here on.
            if let Some(logins) = &lake.logins
                && let Err(why) = logins.ensure(&org_id).await
            {
                warnings.push(why.warning());
            }
        }
        let mut tables = std::mem::take(&mut run.states);
        tables.extend(deferred_rows(&document));
        Ok(ApplyOrgDocumentResponse {
            provision: Some(
                service
                    .outcome(&org, "provision", ids.provision, provision_rev)
                    .await,
            ),
            batch: match batch_out {
                Some(rev) => Some(service.outcome(&org, "batch", ids.batch, rev).await),
                None => None,
            },
            sink: match sink_out {
                Some(rev) => Some(service.outcome(&org, "sink", ids.sink, rev).await),
                None => None,
            },
            declared_tables: declared.iter().map(|table| table.name.clone()).collect(),
            tables,
            revision: revision.clone(),
            warnings,
        })
    }
    .await;
    // The stored document is now ahead of the pipelines: name its token so the
    // caller re-sends the same document (D-RW27 rule 7).
    outcome.map_err(|status| {
        // Passed on unchanged, so it is still known to say nothing about the deploy.
        if says_nothing(&status) {
            return status;
        }
        Status::new(
            status.code(),
            format!("{}; stored revision={revision}", status.message()),
        )
    })
}

/// E6 of P13.13: brings what the database login sees up to date, and answers its warnings. A
/// project never fails because of its login (D1), so what does not work is a warning. Only a
/// view that stays held is an error, and the same document sent again makes it.
async fn login_objects(
    service: &StairOrgService,
    lake: &LakeWave,
    org: &OrgId,
) -> Result<Vec<String>, Status> {
    let Some(app_objects) = &lake.app_objects else {
        return Ok(Vec::new());
    };
    let not_up_to_date = |reason: &str| {
        tracing::warn!(org = org.as_str(), reason, "database login not up to date");
        vec![format!(
            "the database connection is not up to date: {reason}"
        )]
    };
    let (tables, mut warnings) = match login_tables(service, lake, org).await {
        Ok(found) => found,
        Err(status) => return Ok(not_up_to_date(status.message())),
    };
    let synced = match app_objects(org, tables).await {
        Ok(synced) => synced,
        Err(failure) => {
            return Ok(not_up_to_date(&match failure {
                OrgFailure::Permanent { object, reason } => format!("{reason}: {object}"),
                OrgFailure::Transient(err) => {
                    format!("org database step failed: {}", err.redacted_message())
                }
                _ => "org database step failed".to_owned(),
            }));
        }
    };
    if let Some(table) = synced.busy.first() {
        return Err(held_table(table, None));
    }
    warnings.extend(synced.skipped.iter().map(|table| {
        format!(
            "`{table}` is not in the database connection: its name is taken in schema `public`, \
             or Postgres refused its view"
        )
    }));
    if let LakePart::Missing(missing) = synced.lake
        && !synced.left_out.is_empty()
    {
        let reason = match missing {
            LakeMissing::Address => "STAIR_LAKE_FRONT_ADDRESS is not set".to_owned(),
            LakeMissing::Extension => format!(
                "an administrator runs `CREATE EXTENSION postgres_fdw` and \
                 `GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw TO \"{}\"` once in database \
                 `{}`",
                lake.pg_user,
                org_database(org)
            ),
            LakeMissing::Collation => {
                "the database server cannot make the collation C.UTF-8".to_owned()
            }
        };
        warnings.push(format!(
            "the database connection lacks `{}`: {reason}",
            synced.left_out.join("`, `")
        ));
    }
    Ok(warnings)
}

/// The tables that have a view for the database login (P13.13 D3): the published and retired
/// tables whose label is not released, and the materialized views. Never `files`, which has no
/// catalog row, or the execution log. The second value is the warnings.
async fn login_tables(
    service: &StairOrgService,
    lake: &LakeWave,
    org: &OrgId,
) -> Result<(Vec<AppTable>, Vec<String>), Status> {
    let log = run_log_id(org);
    let mut tables = Vec::new();
    for (label, table_id) in unreleased_tables(lake, org).await? {
        if table_id == log {
            continue;
        }
        let found = lake
            .catalog
            .table(org, table_id, TableSelection::Published)
            .await
            .map_err(|_| catalog_lost())?;
        tables.extend(match &found {
            TableLookup::Published(table) => AppTable::of_catalog(table_id, &label, table, false),
            TableLookup::Retired(table) => AppTable::of_catalog(table_id, &label, table, true),
            _ => None,
        });
    }
    // A retired view keeps its view until its purge.
    let mut views = current_views(service, org).await?;
    if let Some(records) = &service.records {
        let retired = records.retired_views(org).await.map_err(document_status)?;
        views.extend(retired.into_iter().map(|gone| View {
            name: gone.name,
            table: gone.table,
            read_only: true,
        }));
    }
    let mut warnings = Vec::new();
    for held in views {
        let name = view::fold(&held.name);
        let shape = (lake.view_shape)(&held.table)
            .await
            .unwrap_or_else(|reason| {
                tracing::warn!(reason, view = name, "view shape unreadable");
                warnings.push(format!(
                    "the database connection is not up to date: the columns of `{name}` are not \
                 readable"
                ));
                None
            });
        let id = TableId(Uuid::from_bytes(view::table_id(org, &name)));
        tables.push(AppTable::view(id, &name, shape.as_ref()));
    }
    Ok((tables, warnings))
}

/// The tables that stay out of CDC: one with `from`, and one with a row, which is not a plain
/// table until E2 has taken it down (P12.48 ST12).
fn left_out_of_cdc(
    declared: &[DeclaredTable],
    synced: &[SyncedTable],
    held: &Held,
) -> BTreeSet<TableId> {
    declared
        .iter()
        .filter(|table| {
            synced
                .iter()
                .any(|entry| entry.table.eq_ignore_ascii_case(&table.name))
                || held.rows.contains_key(&table.table_id)
        })
        .map(|table| table.table_id)
        .collect()
}

/// The `Cdc` pipeline of this apply (P12.38 PA-CDC1): the org's relay config with every table
/// of the document but those of `left_out`, written before any DDL. With no Operational table the
/// pipeline is dropped.
/// Returns what the provisioner adds for the relay, and leaves the config on `run` for the
/// table specs written after step 5.
async fn rebind_cdc(
    run: &mut ApplyRun,
    org: &OrgId,
    pipeline_id: u32,
    declared: &[DeclaredTable],
    left_out: &BTreeSet<TableId>,
    deadline: Instant,
    applied: &[&str],
) -> Result<Option<CdcPlan>, Status> {
    let doc = run.service.jobs.namespace(run.ns.clone()).await;
    let previous = doc.as_deref().and_then(cdc_of).map(|(_, config)| config);
    let declared: &[DeclaredTable] = &declared
        .iter()
        .filter(|table| !left_out.contains(&table.table_id))
        .cloned()
        .collect::<Vec<_>>();
    let operational = declared
        .iter()
        .any(|table| matches!(table.kind, DeclaredKind::Operational { .. }));
    if !operational {
        run.hop(pipeline_id, None, false, deadline)
            .await
            .map_err(|err| hop_status(org.as_str(), "cdc", applied, err))?;
        return Ok(None);
    }
    let existing: BTreeMap<TableId, Option<u32>> = declared
        .iter()
        .filter_map(|table| {
            let held = TablePipeline::of(doc.as_deref()?, table.table_id)?;
            Some((table.table_id, held.generations().last().copied()))
        })
        .collect();
    let config = build_config(org, previous.as_ref(), declared, &existing)
        .map_err(|refusal| Status::failed_precondition(refusal.to_string()))?;
    let spec = cdc_spec(org, &config, pipeline_id).map_err(lower_status)?;
    run.hop(pipeline_id, Some(spec), false, deadline)
        .await
        .map_err(|err| hop_status(org.as_str(), "cdc", applied, err))?;
    let plan = CdcPlan {
        relay: relay_role(org),
        main_publication: cdc_publication(org, PublicationKind::Main),
        insert_publication: cdc_publication(org, PublicationKind::Insert),
        streams: config
            .tables
            .iter()
            .map(|table| (table.catalog_id(), StreamId::new(table.stream.clone())))
            .collect(),
        max_message_bytes: super::declare::LAKE_MAX_MESSAGE_BYTES,
    };
    run.cdc = Some(config);
    Ok(Some(plan))
}

/// D-RW27 rule 4: the caller's `base_revision` against the stored row.
fn check_base(
    org: &str,
    base: Option<&str>,
    stored: Option<&StoredOrgDocument>,
    has_pipelines: bool,
) -> Result<(), Status> {
    match (base, stored) {
        (None, None) if has_pipelines => Err(Status::failed_precondition(format!(
            "org `{org}` has pipelines and no stored document"
        ))),
        (None, None) => Ok(()),
        (None, Some(stored)) => Err(Status::already_exists(format!(
            "org `{org}` already has a document; send base_revision={}",
            stored.revision
        ))),
        (Some(_), None) => Err(Status::not_found(format!(
            "org `{org}` has no stored document"
        ))),
        (Some(base), Some(stored)) if base != stored.revision => {
            Err(Status::aborted(stale_message(&stored.revision)))
        }
        (Some(_), Some(_)) => Ok(()),
    }
}

fn stale_message(current: &str) -> String {
    format!("base_revision is stale; current={current}")
}

/// A lost compare-and-set is the same refusal as a stale base.
async fn stale_status(service: &StairOrgService, org: &OrgId) -> Status {
    match service.documents.org_document(org).await {
        Ok(Some(stored)) => Status::aborted(stale_message(&stored.revision)),
        Ok(None) | Err(_) => Status::aborted(stale_message("unknown")),
    }
}

/// Every catalog error of a deploy (P13.11 D15): it says nothing about the deploy, so no
/// result is stored and the sender asks again.
pub(super) fn catalog_lost() -> Status {
    Status::unavailable(CATALOG_LOST)
}

pub(super) fn is_catalog_lost(status: &Status) -> bool {
    status.code() == tonic::Code::Unavailable && status.message() == CATALOG_LOST
}

pub(super) fn document_status(err: OrgDocumentError) -> Status {
    if let OrgDocumentError::Backend(err) = &err {
        tracing::error!(error = %error_chain(err), "org document store failure");
    }
    catalog_lost()
}

/// An error and its sources on one line, for the server log only.
fn error_chain(err: &dyn std::error::Error) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(next) = source {
        text.push_str(": ");
        text.push_str(&next.to_string());
        source = next.source();
    }
    text
}

struct TableCall {
    org: String,
    by: String,
    slot: LabelSlot,
    table_id: TableId,
    deadline: Instant,
}

fn table_call(
    deadline: Option<Instant>,
    org_id: &str,
    label: &str,
    table_id: &str,
    by: &str,
) -> Result<TableCall, Status> {
    let org = require_org_id(org_id)?.to_owned();
    let by = provenance(by)?.to_owned();
    let deadline = deadline.ok_or_else(|| Status::invalid_argument(NO_DEADLINE))?;
    let parsed =
        TableLabel::parse(label).map_err(|err| Status::invalid_argument(err.to_string()))?;
    let slot = label_slot(&LabelKey::relation(&SchemaLabel::public(), &parsed));
    let table_id = uuid::Uuid::parse_str(table_id)
        .map(TableId)
        .map_err(|_| Status::invalid_argument("table_id is not a UUID"))?;
    Ok(TableCall {
        org,
        by,
        slot,
        table_id,
        deadline,
    })
}

pub(super) fn past_deadline(deadline: Instant) -> Result<(), Status> {
    if Instant::now() >= deadline {
        Err(Status::deadline_exceeded(DEADLINE_EXPIRED))
    } else {
        Ok(())
    }
}

fn label_mismatch(label: &str, found: TableId, asked: TableId) -> Status {
    Status::failed_precondition(format!(
        "label `{label}` belongs to `{}`, not `{}`",
        found.0, asked.0
    ))
}

fn store_status(err: StoreError) -> Status {
    if !matches!(err, StoreError::Fenced) {
        tracing::error!(error = %err, "catalog store failure");
    }
    catalog_lost()
}

async fn run_retire_table(
    service: StairOrgService,
    call: TableCall,
) -> Result<RetireTableResponse, Status> {
    let _guard = service.gate.org_locks().acquire(&call.org).await;
    let _permit = service.org_session_permit().await?;
    let Some(lake) = service.lake.as_ref() else {
        return Err(Status::failed_precondition(NO_ORG_DATABASE));
    };
    let org_id = OrgId::new(&call.org);
    match lake
        .writer
        .label_hold(&org_id, &call.slot)
        .await
        .map_err(store_status)?
    {
        LabelHold::Unreleased(found) if found != call.table_id => {
            return Err(label_mismatch(&call.slot.label, found, call.table_id));
        }
        LabelHold::Unreleased(_) => {}
        LabelHold::Released(_) => {
            return Err(Status::not_found(format!(
                "label `{}` is not an unreleased table",
                call.slot.label
            )));
        }
    }
    let lookup = lake
        .catalog
        .table(&org_id, call.table_id, TableSelection::Published)
        .await
        .map_err(|_| catalog_lost())?;
    if matches!(lookup, TableLookup::Retired(_)) {
        tracing::info!(org = call.org, label = call.slot.label, table_id = %call.table_id.0, by = call.by, "retired table");
        return Ok(RetireTableResponse {});
    }
    if !matches!(
        lookup,
        TableLookup::Published(ref table)
            if table.identity.state == stair_catalog::TableState::Live
    ) {
        return Err(Status::failed_precondition(format!(
            "table `{}` is not live",
            call.slot.label
        )));
    }
    let id = call.table_id.0.to_string();
    if source_written(lake, &org_id, vec![id.clone()])
        .await?
        .contains(&id)
    {
        return Err(table_has_source(&call.slot.label));
    }
    let mut run = run_of(
        &service,
        &org_id,
        OrgChain::begin(service.jobs.as_ref(), &org_id, service.lost.clone()).await,
    );
    retire_table(&mut run, lake, call.table_id, Some(call.deadline)).await?;
    tracing::info!(org = call.org, label = call.slot.label, table_id = %call.table_id.0, by = call.by, "retired table");
    Ok(RetireTableResponse {})
}

async fn run_purge_table(
    service: StairOrgService,
    call: TableCall,
) -> Result<PurgeTableResponse, Status> {
    let _guard = service.gate.org_locks().acquire(&call.org).await;
    let _permit = service.org_session_permit().await?;
    let Some(lake) = service.lake.as_ref() else {
        return Err(Status::failed_precondition(NO_ORG_DATABASE));
    };
    let org_id = OrgId::new(&call.org);
    let hold = lake
        .writer
        .label_hold(&org_id, &call.slot)
        .await
        .map_err(store_status)?;
    let release = match hold {
        LabelHold::Unreleased(found) if found != call.table_id => {
            return Err(label_mismatch(&call.slot.label, found, call.table_id));
        }
        LabelHold::Unreleased(_) => true,
        LabelHold::Released(ids) => {
            if ids.contains(&call.table_id) {
                false
            } else if let Some(found) = ids.first().copied() {
                return Err(label_mismatch(&call.slot.label, found, call.table_id));
            } else {
                return Err(Status::not_found(format!(
                    "label `{}` is not an unreleased table",
                    call.slot.label
                )));
            }
        }
    };
    let lookup = lake
        .catalog
        .table(&org_id, call.table_id, TableSelection::Published)
        .await
        .map_err(|_| catalog_lost())?;
    match &lookup {
        TableLookup::Published(table)
            if table.identity.state == stair_catalog::TableState::Live =>
        {
            return Err(Status::failed_precondition(format!(
                "table `{}` is live; purge does not retire",
                call.slot.label
            )));
        }
        TableLookup::Retired(_) => {}
        _ => {
            return Err(Status::failed_precondition(format!(
                "table `{}` is not retired",
                call.slot.label
            )));
        }
    }
    if release {
        past_deadline(call.deadline)?;
        match lake
            .writer
            .release_labels(org_id.clone(), call.table_id)
            .await
            .map_err(store_status)?
        {
            Step::Written(()) | Step::Same(()) => {}
            Step::Conflict | Step::Retired(_) => {
                return Err(Status::failed_precondition(format!(
                    "table `{}`: label is not releasable",
                    call.table_id.0
                )));
            }
        }
    }
    past_deadline(call.deadline)?;
    (lake.purge)(&org_id, call.table_id)
        .await
        .map_err(cut_status)?;
    tracing::info!(org = call.org, label = call.slot.label, table_id = %call.table_id.0, by = call.by, "purged table");
    Ok(PurgeTableResponse {})
}

/// PD19: purges one retired view under the org lock: its access rows through the install hook,
/// then its Iceberg table, then its record. A failure keeps the record, so the purge can run
/// again. Table purge never reaches a view.
pub(super) async fn run_purge_view(
    service: StairOrgService,
    org: OrgId,
    name: String,
    by: String,
) -> Result<PurgeOutputResponse, Status> {
    let _guard = service.gate.org_locks().acquire(org.as_str()).await;
    let _permit = service.org_session_permit().await?;
    let Some(lake) = service.lake.as_ref() else {
        return Err(Status::failed_precondition(NO_ORG_DATABASE));
    };
    let Some(records) = &service.records else {
        return Err(Status::failed_precondition(
            "org records are not configured; no view is retired",
        ));
    };
    let folded = view::fold(&name);
    let retired = records.retired_views(&org).await.map_err(document_status)?;
    let Some(gone) = retired.into_iter().find(|gone| gone.name == folded) else {
        return Err(Status::not_found(format!("no retired view named `{name}`")));
    };
    let table_id = TableId(Uuid::from_bytes(view::table_id(&org, &folded)));
    (lake.purge_view)(&org, table_id)
        .await
        .map_err(cut_status)?;
    (lake.drop_view)(&gone.table).await.map_err(|reason| {
        tracing::warn!(
            reason,
            org = org.as_str(),
            view = name,
            "view table drop failed"
        );
        Status::unavailable(format!("Lakekeeper did not drop view `{name}`; retry"))
    })?;
    records
        .forget_view(&org, &folded)
        .await
        .map_err(document_status)?;
    tracing::info!(org = org.as_str(), view = name, by, "purged view");
    Ok(PurgeOutputResponse {})
}

async fn run_destroy(
    service: StairOrgService,
    org: String,
    by: String,
    deadline: Instant,
) -> Result<DestroyOrgResponse, Status> {
    let _guard = service.gate.org_locks().acquire(&org).await;
    let _permit = service.org_session_permit().await?;
    let org_id = OrgId::new(&org);
    fail_unfinished(&service, &org_id).await?;
    if let Some(lake) = service.lake.as_ref() {
        service.retire_login(&org_id).await?;
        let tables = unreleased_tables(lake, &org_id).await?;
        let mut run = run_of(
            &service,
            &org_id,
            OrgChain::begin(service.jobs.as_ref(), &org_id, service.lost.clone()).await,
        );
        for (_label, table_id) in tables {
            let lookup = lake
                .catalog
                .table(&org_id, table_id, TableSelection::Published)
                .await
                .map_err(|_| catalog_lost())?;
            match lookup {
                TableLookup::Published(table)
                    if table.identity.state == stair_catalog::TableState::Live =>
                {
                    retire_table(&mut run, lake, table_id, Some(deadline)).await?;
                    release_and_purge(lake, &org_id, table_id, deadline).await?;
                }
                TableLookup::Retired(_) => {
                    release_and_purge(lake, &org_id, table_id, deadline).await?;
                }
                TableLookup::Unpublished(identity)
                    if identity.state == stair_catalog::TableState::Pending =>
                {
                    abandon_table(lake, &org_id, table_id).await?;
                }
                _ => {}
            }
        }
        destroy_run_log(&mut run, lake, deadline).await?;
        (lake.drop_database)(&org_id).await.map_err(cut_status)?;
    }
    drop_pipelines(&service, &org, &by).await?;
    service
        .documents
        .delete_org_document(&org_id)
        .await
        .map_err(document_status)?;
    service.mark_dropped(&org_id).await?;
    // Last, so only a destroy that succeeded frees the installation (A4-D8).
    service.release(&org_id).await?;
    tracing::info!(org, by, "destroyed org");
    Ok(DestroyOrgResponse {})
}

/// D9: cuts the execution log, removes its pipeline, then drops its Iceberg table. The catalog
/// table loop never sees the log; the org database drop that follows takes an Operational one.
///
/// A Lake log is also dropped before its pipeline goes: that record is what tells a retry, with
/// the Lake flag off, that there is a table to drop. The drop after removes one that a restarting
/// task created again.
async fn destroy_run_log(
    run: &mut ApplyRun,
    lake: &LakeWave,
    deadline: Instant,
) -> Result<(), Status> {
    past_deadline(deadline)?;
    let log = run_log_id(&run.org);
    let doc = run.service.jobs.namespace(run.ns.clone()).await;
    let spec = doc.as_deref().and_then(|doc| run_log::published(doc, log));
    let is_lake = matches!(spec, Some(TaskSpec::Materialize { .. }));
    if spec.is_some() {
        (lake.cut)(&run.org, log).await.map_err(cut_status)?;
        if is_lake {
            drop_lake_log(lake, &run.org, log).await?;
        }
        run.unpublish_where(|table| *table == log).await?;
    }
    // A lost record leaves only the flag to say a Lake log may exist.
    if is_lake || lake.lake_engine {
        drop_lake_log(lake, &run.org, log).await?;
    }
    Ok(())
}

/// Missing is success.
async fn drop_lake_log(lake: &LakeWave, org: &OrgId, log: TableId) -> Result<(), Status> {
    (lake.drop_view)(&lake_table(org, log))
        .await
        .map_err(|reason| {
            tracing::warn!(
                reason,
                org = org.as_str(),
                "execution log table drop failed"
            );
            Status::unavailable("Lakekeeper did not drop the execution log; retry")
        })
}

pub(super) async fn unreleased_tables(
    lake: &LakeWave,
    org: &OrgId,
) -> Result<Vec<(String, TableId)>, Status> {
    let probe = TableLabel::parse("x").expect("a plain label");
    let public = label_slot(&LabelKey::relation(&SchemaLabel::public(), &probe)).namespace;
    let mut found = Vec::new();
    for row in lake
        .catalog
        .org_labels(org)
        .await
        .map_err(|_| catalog_lost())?
    {
        if row.slot.namespace != public {
            continue;
        }
        if let LabelState::Live {
            table_id,
            kind: LrKind::Table,
            ..
        } = row.state
        {
            found.push((row.slot.label, table_id));
        }
    }
    Ok(found)
}

async fn release_and_purge(
    lake: &LakeWave,
    org: &OrgId,
    table_id: TableId,
    deadline: Instant,
) -> Result<(), Status> {
    past_deadline(deadline)?;
    match lake
        .writer
        .release_labels(org.clone(), table_id)
        .await
        .map_err(store_status)?
    {
        Step::Written(()) | Step::Same(()) => {}
        Step::Conflict | Step::Retired(_) => {
            return Err(Status::failed_precondition(format!(
                "table `{}`: label is not releasable",
                table_id.0
            )));
        }
    }
    past_deadline(deadline)?;
    (lake.purge)(org, table_id).await.map_err(cut_status)
}

async fn abandon_table(lake: &LakeWave, org: &OrgId, table_id: TableId) -> Result<(), Status> {
    match lake
        .writer
        .abandon(Abandon {
            org: org.clone(),
            lr: table_id,
        })
        .await
    {
        Ok(Step::Written(()) | Step::Same(())) => Ok(()),
        Ok(Step::Conflict | Step::Retired(_)) => Err(Status::failed_precondition(format!(
            "table `{}`: inconsistent abandon record",
            table_id.0
        ))),
        Err(err) => Err(store_status(err)),
    }
}

/// Apply step 9 and the `DropOrg` per-table retirement: the org-database cut,
/// then the fenced catalog transition, then spec removal (PD-RW22). The deadline
/// is checked before each write; the cut commits first, so a deadline after it
/// starts no catalog transition and a replay finishes the rest.
async fn retire_table(
    run: &mut ApplyRun,
    lake: &LakeWave,
    table_id: TableId,
    deadline: Option<Instant>,
) -> Result<(), Status> {
    let expired = || deadline.is_some_and(|until| Instant::now() >= until);
    if expired() {
        return Err(Status::deadline_exceeded(DEADLINE_EXPIRED));
    }
    if table_kind(lake, &run.org, table_id).await?.is_some() {
        (lake.cut)(&run.org, table_id).await.map_err(cut_status)?;
    }
    if expired() {
        return Err(Status::deadline_exceeded(DEADLINE_EXPIRED));
    }
    let request = Retire {
        org: run.org.clone(),
        lr: table_id,
    };
    match lake.writer.retire(request).await {
        Ok(Step::Written(_) | Step::Same(_)) => {}
        Ok(Step::Conflict | Step::Retired(_)) => {
            return Err(Status::failed_precondition(format!(
                "table `{}`: inconsistent retirement record",
                table_id.0
            )));
        }
        Err(err) => return Err(store_status(err)),
    }
    run.retire_where(|table| *table == table_id).await
}

async fn table_kind(
    lake: &LakeWave,
    org: &OrgId,
    table_id: TableId,
) -> Result<Option<TableKind>, Status> {
    let found = lake
        .catalog
        .table(org, table_id, TableSelection::Published)
        .await
        .map_err(|_| catalog_lost())?;
    Ok(match found {
        TableLookup::Published(table) | TableLookup::Retired(table) => {
            TableKind::try_from(table.body.kind).ok()
        }
        _ => None,
    })
}

fn cut_status(failure: OrgFailure) -> Status {
    match failure {
        OrgFailure::Permanent { object, reason } => {
            Status::failed_precondition(format!("{reason}: {object}"))
        }
        OrgFailure::Deadline => Status::deadline_exceeded(DEADLINE_EXPIRED),
        OrgFailure::Transient(err) => {
            tracing::warn!(error = err.redacted_message(), "retirement cut failed");
            Status::unavailable("org database step failed; retry")
        }
        OrgFailure::Refused { reason } => Status::failed_precondition(reason),
        OrgFailure::Publish
        | OrgFailure::Cut(_)
        | OrgFailure::Function { .. }
        | OrgFailure::Busy { .. }
        | OrgFailure::NotReady { .. } => Status::internal(OPAQUE_BACKEND),
    }
}

/// The relation of each declared Operational table, by label.
fn operational_relations(declared: &[DeclaredTable]) -> BTreeMap<String, PgRelation> {
    declared
        .iter()
        .filter_map(|table| match &table.kind {
            DeclaredKind::Operational { relation, .. } => {
                Some((table.name.clone(), relation.clone()))
            }
            DeclaredKind::Lake { .. } => None,
        })
        .collect()
}

/// The status for a failed function step. No pipeline is retired: the document is
/// stored, the old functions keep serving, and the next apply repeats the step (D-SF4).
fn function_status(failure: OrgFailure) -> Status {
    match failure {
        OrgFailure::Function { name, message } => {
            Status::failed_precondition(format!("function `{name}`: {message}"))
        }
        OrgFailure::Transient(err) => {
            tracing::warn!(
                error = err.redacted_message(),
                "function or schedule step failed"
            );
            Status::unavailable("org database step failed; retry")
        }
        OrgFailure::Permanent { object, reason } => {
            Status::failed_precondition(format!("{reason}: {object}"))
        }
        OrgFailure::Deadline => Status::deadline_exceeded(DEADLINE_EXPIRED),
        OrgFailure::Refused { reason } => Status::failed_precondition(reason),
        OrgFailure::NotReady { table, condition } => not_ready_status(&table, &condition),
        OrgFailure::Publish | OrgFailure::Cut(_) | OrgFailure::Busy { .. } => {
            Status::internal(OPAQUE_BACKEND)
        }
    }
}

/// The status for a failed provisioner call. A permanent refusal first retires
/// every Materialize pipeline of the org (7a); a cut binding (PA-RC10) does not.
async fn provision_status(
    run: &mut ApplyRun,
    failure: OrgFailure,
    declared: &[DeclaredTable],
) -> Status {
    match failure {
        OrgFailure::Transient(err) => {
            tracing::warn!(error = err.redacted_message(), "org database step failed");
            Status::unavailable("org database step failed; retry")
        }
        OrgFailure::Permanent { object, reason } => match run.retire_where(|_| true).await {
            Ok(()) => Status::failed_precondition(format!("{reason}: {object}")),
            Err(status) => status,
        },
        OrgFailure::Refused { reason } => Status::failed_precondition(reason),
        OrgFailure::Cut(table_id) => {
            let label = declared
                .iter()
                .find(|table| table.table_id == table_id)
                .map_or("", |table| table.name.as_str());
            Status::failed_precondition(format!(
                "table `{label}` (table_id `{}`) holds a committed retirement cut; remove it \
                 from `tables` and submit `retire: [{{\"label\": \"{label}\", \"table_id\": \
                 \"{}\"}}]`",
                table_id.0, table_id.0
            ))
        }
        OrgFailure::Publish => run
            .cause
            .take()
            .unwrap_or_else(|| Status::internal(OPAQUE_BACKEND)),
        OrgFailure::Deadline => Status::deadline_exceeded(DEADLINE_EXPIRED),
        OrgFailure::Function { .. } => Status::internal(OPAQUE_BACKEND),
        OrgFailure::Busy { relation } => busy_status(&relation, declared, None),
        OrgFailure::NotReady { table, condition } => not_ready_status(&table, &condition),
    }
}

/// `ensure` the org's output stream once (P2.6b PD-S2). The log applies the one durable profile
/// of every Lake stream (PD-S1), so the record bound is the Lake one.
///
/// # Errors
///
/// [`ProvisionError`] as the log reports it: `Unavailable` is retryable, `NotDurable` and
/// `Refused` are not.
async fn ensure_output(
    provision: &dyn LogProvision,
    stream: &TopicName,
    partitions: NonZeroU32,
) -> Result<(), ProvisionError> {
    let max_record_bytes = u32::try_from(super::declare::LAKE_MAX_MESSAGE_BYTES)
        .ok()
        .and_then(NonZeroU32::new)
        .ok_or_else(|| ProvisionError::Refused("record bound".to_owned()))?;
    let spec = StreamSpec {
        partitions,
        max_record_bytes,
    };
    provision
        .ensure(&StreamId::new(stream.as_str()), &spec)
        .await
        .map(|_| ())
}

/// A refused `ensure` of the output stream, before any spec of the apply is written.
fn output_status(err: ProvisionError) -> Status {
    match err {
        ProvisionError::Unavailable(_) => Status::unavailable("output stream step failed; retry"),
        ProvisionError::NotDurable => {
            Status::failed_precondition("the output stream cannot be made durable")
        }
        ProvisionError::Refused(_) => Status::failed_precondition("the output stream was refused"),
    }
}

/// What `DropOrg` finds in the catalog for one table label.
enum Dropping {
    Live(TableId),
    Pending(TableId),
}

async fn tables_to_drop(lake: &LakeWave, org: &OrgId) -> Result<Vec<Dropping>, Status> {
    let unavailable = |_| catalog_lost();
    let mut found = Vec::new();
    for row in lake.catalog.org_labels(org).await.map_err(unavailable)? {
        let LabelState::Live {
            table_id,
            kind: LrKind::Table,
            ..
        } = row.state
        else {
            continue;
        };
        match lake
            .catalog
            .table(org, table_id, TableSelection::Published)
            .await
            .map_err(unavailable)?
        {
            TableLookup::Published(_) => found.push(Dropping::Live(table_id)),
            TableLookup::Unpublished(identity)
                if identity.state == stair_catalog::TableState::Pending =>
            {
                found.push(Dropping::Pending(table_id));
            }
            _ => {}
        }
    }
    Ok(found)
}

/// `DropOrg` (PD-RW23): retire `Live` tables and abandon `Pending` ones, then
/// delete the pipelines, `Materialize` first. The `Provision` pipeline stays with
/// no spec as the dropped-org evidence. `PipelineKind` is a closed enum, so a
/// kind this ranking does not name cannot compile (U-RW17).
async fn run_drop(
    service: StairOrgService,
    org: String,
    by: String,
) -> Result<DropOrgResponse, Status> {
    let _guard = service.gate.org_locks().acquire(&org).await;
    let _permit = service.org_session_permit().await?;
    let org_id = OrgId::new(&org);
    let ns = Namespace::Org(org_id.clone());
    let snapshot = service.jobs.snapshot().await;
    let has_tables = snapshot.namespace(&ns).is_some_and(|doc| {
        doc.pipelines
            .values()
            .any(|p| p.kind == PipelineKind::Materialize)
    });
    if has_tables && service.lake.is_none() {
        return Err(Status::failed_precondition(NO_ORG_DATABASE));
    }
    fail_unfinished(&service, &org_id).await?;
    let Some(lake) = service.lake.as_ref() else {
        return drop_and_mark(&service, &org, &by).await;
    };
    service.retire_login(&org_id).await?;
    let mut run = run_of(
        &service,
        &org_id,
        OrgChain::begin(service.jobs.as_ref(), &org_id, service.lost.clone()).await,
    );
    for table in tables_to_drop(lake, &org_id).await? {
        match table {
            Dropping::Live(id) => retire_table(&mut run, lake, id, None).await?,
            Dropping::Pending(id) => {
                let request = Abandon {
                    org: org_id.clone(),
                    lr: id,
                };
                match lake.writer.abandon(request).await {
                    Ok(Step::Written(()) | Step::Same(())) => {}
                    Ok(Step::Conflict | Step::Retired(_)) => {
                        return Err(Status::failed_precondition(format!(
                            "table `{}`: inconsistent abandon record",
                            id.0
                        )));
                    }
                    Err(err) => return Err(store_status(err)),
                }
            }
        }
    }
    run.retire_where(|_| true).await?;
    drop(run);
    drop_and_mark(&service, &org, &by).await
}

async fn drop_and_mark(
    service: &StairOrgService,
    org: &str,
    by: &str,
) -> Result<DropOrgResponse, Status> {
    let dropped = drop_pipelines(service, org, by).await?;
    let org_id = OrgId::new(org);
    service.mark_dropped(&org_id).await?;
    service.release(&org_id).await?;
    Ok(dropped)
}

async fn drop_pipelines(
    service: &StairOrgService,
    org: &str,
    by: &str,
) -> Result<DropOrgResponse, Status> {
    let org_id = OrgId::new(org);
    let ns = Namespace::Org(org_id.clone());
    let snapshot = service.jobs.snapshot().await;
    let mut pipelines: Vec<(u8, u64)> = snapshot
        .namespace(&ns)
        .map(|doc| {
            doc.pipelines
                .values()
                .filter(|p| p.kind != PipelineKind::Provision)
                .map(|p| (drop_rank(p.kind), u64::from(p.pipeline_id.get())))
                .collect()
        })
        .unwrap_or_default();
    pipelines.sort_unstable();

    let mut dropped = Vec::new();
    for (_, id) in pipelines {
        match service.drop_one(org, id).await {
            Ok(true) => dropped.push(id),
            Ok(false) => {}
            Err(err) => return Err(map_admission(org, "drop", err)),
        }
    }
    let provision = service
        .jobs
        .snapshot()
        .await
        .namespace(&ns)
        .and_then(|doc| {
            doc.pipelines
                .values()
                .find(|p| p.kind == PipelineKind::Provision)
                .map(|p| p.pipeline_id)
        });
    if let Some(pipeline_id) = provision {
        let mut run = run_of(
            service,
            &org_id,
            OrgChain::begin(service.jobs.as_ref(), &org_id, service.lost.clone()).await,
        );
        run.mutate(JobSpecMutation::ReplacePipelineSpecs {
            pipeline_id,
            specs: Vec::new(),
        })
        .await?;
    }
    tracing::info!(org, by, ?dropped, "dropped org pipelines");
    Ok(DropOrgResponse {
        dropped_pipeline_ids: dropped,
    })
}

const fn drop_rank(kind: PipelineKind) -> u8 {
    match kind {
        PipelineKind::Materialize | PipelineKind::Egress => 0,
        PipelineKind::Provision
        | PipelineKind::Batch
        | PipelineKind::Sink
        | PipelineKind::Parse
        | PipelineKind::Cdc => 1,
    }
}

pub(super) fn require_org_id(org_id: &str) -> Result<&str, Status> {
    if org_id.is_empty() {
        return Err(Status::invalid_argument("org_id is required"));
    }
    if org_id.len() > MAX_ORG_ID_BYTES {
        return Err(Status::invalid_argument("org_id is at most 255 bytes"));
    }
    check_org_scope(org_id).map_err(|refusal| Status::invalid_argument(refusal.to_string()))?;
    Ok(org_id)
}

/// `by` is provenance, never authorization.
pub(super) fn provenance(by: &str) -> Result<&str, Status> {
    let by = by.trim();
    if by.is_empty() {
        return Err(Status::invalid_argument("by is required"));
    }
    if by.chars().count() > MAX_BY_CHARS {
        return Err(Status::invalid_argument("by is at most 700 characters"));
    }
    if by.chars().any(char::is_control) {
        return Err(Status::invalid_argument(
            "by must not contain control characters",
        ));
    }
    Ok(by)
}

/// D10's mapping: every internal error becomes a gRPC status here.
fn lower_status(err: LowerError) -> Status {
    match err {
        LowerError::Id(err) => id_status(err),
        refused @ (LowerError::Unkeyed { .. }
        | LowerError::Unsupported { .. }
        | LowerError::UnknownSource { .. }
        | LowerError::Egress(_)) => Status::invalid_argument(refused.to_string()),
        LowerError::Input(_) => Status::internal("parse input is not serializable"),
    }
}

fn id_status(err: IdError) -> Status {
    match err {
        IdError::BlockFull { .. } | IdError::PipelineTooLarge(_) => {
            Status::resource_exhausted(err.to_string())
        }
        _ => Status::failed_precondition(err.to_string()),
    }
}

fn map_admission(org: &str, hop: &str, err: AdmissionError) -> Status {
    match &err {
        AdmissionError::Catalog(ApplyError::Backend(cause)) => {
            tracing::error!(org, hop, error = %error_chain(cause), "catalog store failure");
            catalog_lost()
        }
        AdmissionError::Catalog(ApplyError::Fenced) => catalog_lost(),
        AdmissionError::Catalog(ApplyError::RevisionConflict { .. }) => {
            Status::aborted(STALE_REVISION)
        }
        _ => Status::from(err),
    }
}

fn chain_status(org: &OrgId, err: ChainError) -> Status {
    match err {
        ChainError::Conflict => Status::aborted(STALE_REVISION),
        ChainError::PhaseDrift | ChainError::Lost => {
            Status::unavailable("the catalog is changing; retry")
        }
        ChainError::Deadline => Status::deadline_exceeded(DEADLINE_EXPIRED),
        ChainError::Store(err) => map_admission(org.as_str(), "write", err),
    }
}

/// A hop failure. Before the first hop it is the plain status; after one, the
/// P7.11 partial-apply status, except a deadline or an unavailable catalog.
fn hop_status(org: &str, hop: &str, applied: &[&str], err: ChainError) -> Status {
    let status = chain_status(&OrgId::new(org), err);
    match status.code() {
        _ if applied.is_empty() => status,
        tonic::Code::DeadlineExceeded | tonic::Code::Unavailable => status,
        _ => partial(applied, hop, status.message()),
    }
}

fn declare_status(err: DeclareError) -> Status {
    match err {
        DeclareError::Refused(reason) => Status::invalid_argument(reason),
        changed @ (DeclareError::Changed { .. } | DeclareError::Retired { .. }) => {
            Status::failed_precondition(changed.to_string())
        }
        DeclareError::Fenced => catalog_lost(),
        DeclareError::Store(_) | DeclareError::Read(_) => {
            tracing::error!(error = %err, "table declare failed");
            catalog_lost()
        }
        DeclareError::Defect(_) => {
            tracing::error!(error = %err, "table declare failed");
            Status::internal(OPAQUE_BACKEND)
        }
    }
}

fn partial(applied: &[&str], hop: &str, reason: &str) -> Status {
    Status::aborted(format!(
        "applied=[{}]; failed={hop}: {reason}",
        applied.join(",")
    ))
}

#[cfg(test)]
#[path = "service_tests.rs"]
mod tests;

#[cfg(test)]
mod running_tests {
    use std::time::Duration;

    use super::*;

    /// V25: with no limit a stop waits for the running deploy; with one it aborts it then,
    /// and its caller gets no result.
    #[tokio::test(start_paused = true)]
    async fn p1311_a_stop_aborts_a_running_deploy_only_at_its_limit() {
        let unlimited = Running::default();
        let long = unlimited.spawn(tokio::time::sleep(Duration::from_secs(600)));
        let started = Instant::now();
        unlimited.join_by(None).await;
        assert_eq!(started.elapsed(), Duration::from_secs(600));
        assert_eq!(long.await, Some(()));

        let limited = Running::default();
        let long = limited.spawn(std::future::pending::<()>());
        let started = Instant::now();
        limited
            .join_by(Some(started + Duration::from_secs(5)))
            .await;
        assert_eq!(started.elapsed(), Duration::from_secs(5));
        assert_eq!(long.await, None);
        // A call that arrives afterwards does not run.
        assert_eq!(limited.spawn(async {}).await, None);
    }
}

#[cfg(test)]
mod lead_tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use stair_bridge::LeadCheck;

    use super::*;
    use crate::lead::tests::{Switched, stub_catalog};

    /// V12: the purge of a view and of a Lake execution log go through this one drop.
    #[tokio::test]
    async fn p1311_a_leader_that_lost_the_lead_drops_no_view_table() {
        let requests = stub_catalog().await;
        let dropped = || {
            let requests = requests.lock().expect("lock");
            requests.iter().any(|line| line.starts_with("DELETE "))
        };
        let table = lake_table(&OrgId::new("acme"), TableId(Uuid::nil()));
        let gate = Arc::new(Switched(AtomicBool::new(false)));
        let lead = SessionLead {
            name: "stair-controller/0/1".to_owned(),
            check: Arc::clone(&gate) as Arc<dyn LeadCheck>,
        };

        let refused = drop_view_table(Some(&lead), &table).await;
        assert_eq!(refused, Err("controller lead not confirmed".to_owned()));
        assert!(!dropped());

        gate.0.store(true, Ordering::SeqCst);
        drop_view_table(Some(&lead), &table).await.expect("leads");
        assert!(dropped());
    }
}
