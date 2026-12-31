// SPDX-License-Identifier: Apache-2.0
//! The Lake materializer pump (P12.37 PD3, program § 4): one Lake stream into
//! one Iceberg table. One claim, one reader per partition, Parquet files per
//! commit interval, one `commit_batch` per batch, then the mirror and the
//! compaction results the committer drains.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream::select_all;
use futures::{FutureExt, StreamExt};
use iceberg::table::Table;
use serde::{Deserialize, Deserializer};
use stair_bridge::iceberg::size::{ManifestSizes, current_bytes};
use stair_bridge::{CatalogName, S3Keys, S3Storage, Secret};
use stair_bridge::{
    ClaimRequest, Commit, CommitError, IcebergAuth, IcebergCatalog, IcebergConfig, IcebergError,
    KeyIndexStore, LakeTableRef, PartitionProgress, PgConfig, PgSchema, PgStore, Progress,
    SecretRef, SecretSource, SslMode, Store, StoredPosition, TableCreated, TableCreation,
};
use stair_codec::{ColumnId, Identity, LakeLayout, SourcePosition, StreamKind};
use stair_control::CredentialClient;
use stair_log::{
    ConsumerId, LogAdmin, LogError, LogRead, Partition, ReadFrom, SavedRows, StreamId, read_checked,
};
use stair_metrics::Timer;
use stair_usage::{OrgId as UsageOrgId, OutputLabel, Subject, TableId as UsageTableId};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

pub(crate) mod commit;
pub(crate) mod compact;
mod deletes;
pub(crate) mod key_index;
pub(crate) mod maintain;
mod mover;
pub(crate) mod parquet;
mod rows;
pub(crate) mod shape;
pub(crate) mod stop;
pub(crate) mod upsert;
pub(crate) mod watermark;

#[cfg(test)]
mod commit_tests;
#[cfg(test)]
mod shape_tests;
#[cfg(test)]
mod shared_logs_tests;
#[cfg(test)]
mod stop_tests;
#[cfg(test)]
mod watermark_tests;

use self::commit::{
    DroppedRewrite, Outcome, apply_rewrite, apply_schema, commit_batch, commit_upsert,
    delete_dropped,
};
pub use self::compact::CompactionRuntime;
use self::compact::{Rewrite, run_compactor};
use self::key_index::KeyIndex;
use self::maintain::run_maintenance;
use self::mover::run_mover;
use self::parquet::{CommitPolicy, Pending};
use self::shape::{schema_change, table_shape};
use self::stop::lake_stop as stop_of;
use self::stop::{LakeCause, LakeStop, permanent, retryable};
use self::upsert::plan_upsert;
use self::watermark::{BatchRange, CatchUp, Watermark};
use super::serving::claim_to_task;
use super::{resolve_named, resolve_org_role, secret_name};
use crate::config::{ConfigError, env_optional};
use crate::metrics::{self, CommitEnd, CommitTrigger};
use crate::task::{
    BuiltTask, CompletionPolicy, InstanceDesc, RetryHint, ServingSignal, SpecBytes, SpecError,
    StopReason, StopReport, Task, TaskContext, TaskError, TaskFactory,
};
use crate::usage::Usage;

const ORG_PG_HOST_ENV: &str = "STAIR_ORG_PG_HOST";
const ORG_PG_PORT_ENV: &str = "STAIR_ORG_PG_PORT";
const ORG_PG_SSLMODE_ENV: &str = "STAIR_ORG_PG_SSLMODE";
const DEFAULT_ORG_PG_PORT: u16 = 5432;

const ICEBERG_URI_ENV: &str = "STAIR_ICEBERG_URI";
const ICEBERG_WAREHOUSE_ENV: &str = "STAIR_ICEBERG_WAREHOUSE";
const ICEBERG_CATALOG_NAME_ENV: &str = "STAIR_ICEBERG_CATALOG_NAME";
const ICEBERG_SCOPE_ENV: &str = "STAIR_ICEBERG_SCOPE";
const ICEBERG_OAUTH2_URI_ENV: &str = "STAIR_ICEBERG_OAUTH2_SERVER_URI";
const ICEBERG_S3_ENDPOINT_ENV: &str = "STAIR_ICEBERG_S3_ENDPOINT";
const ICEBERG_S3_REGION_ENV: &str = "STAIR_ICEBERG_S3_REGION";
const ICEBERG_S3_ACCESS_KEY_ENV: &str = "STAIR_ICEBERG_S3_ACCESS_KEY_ID";
const ICEBERG_S3_SECRET_KEY_ENV: &str = "STAIR_ICEBERG_S3_SECRET_ACCESS_KEY";
const DEFAULT_WAREHOUSE: &str = "stair-engine-warehouse";
const DEFAULT_CATALOG_NAME: &str = "stair-engine";

/// Results the compactor may have queued; the committer drains this many per commit.
const REWRITE_QUEUE: usize = 4;

/// What the controller writes for one Materialize task (program § 1).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterializeConfig {
    /// The table's layout.
    pub layout: LakeLayout,
    /// The Iceberg table in the org's namespace.
    pub table: LakeTableRef,
    /// The partition `ColumnId`, fixed at create (D-IC9).
    pub partition: Option<u32>,
    /// The org's Lakekeeper writer credential, when the controller sends one: only a named
    /// secret is accepted. `None` (null or missing) means an anonymous catalog.
    pub catalog_secret: Option<SecretRef>,
    /// The org's sink writer role; also the progress `writer`.
    pub user: String,
    /// The writer's secret name. Only a named secret is accepted.
    pub password: SecretRef,
    /// The org database (NAMES).
    pub database: String,
    /// The writer schema (NAMES).
    pub schema: PgSchema,
    /// The org the table's storage is billed to (P20.1 D9).
    #[serde(deserialize_with = "usage_org")]
    pub org: UsageOrgId,
    /// What the size samples name: `table:{table_id}`.
    #[serde(deserialize_with = "usage_subject")]
    pub subject: Subject,
}

pub(crate) fn usage_org<'de, D: Deserializer<'de>>(input: D) -> Result<UsageOrgId, D::Error> {
    String::deserialize(input).map(UsageOrgId::new)
}

pub(crate) fn usage_subject<'de, D: Deserializer<'de>>(input: D) -> Result<Subject, D::Error> {
    let text = String::deserialize(input)?;
    let subject = match text.split_once(':') {
        Some(("table", id)) => uuid::Uuid::parse_str(id)
            .ok()
            .map(|id| Subject::Table(UsageTableId(id))),
        Some(("output", label)) if !label.is_empty() => {
            Some(Subject::Output(OutputLabel(label.to_owned())))
        }
        _ => None,
    };
    subject.ok_or_else(|| serde::de::Error::custom("subject is not `table:` or `output:`"))
}

/// The wait to the next UTC hour, plus up to ten minutes so a fleet does not load the catalog
/// at once.
fn size_tick_delay(now: SystemTime) -> Duration {
    const HOUR: u64 = 3600;
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let into_hour = Duration::new(since_epoch.as_secs() % HOUR, since_epoch.subsec_nanos());
    Duration::from_secs(HOUR) - into_hour + Duration::from_secs(rand::random_range(0..600))
}

/// Samples one table's size every UTC hour (P20.1 D9, PD11) until the owner aborts it. A failed
/// sample is skipped: the controller fills a missing hour.
pub(crate) async fn run_size_tick(
    catalog: IcebergCatalog,
    table: LakeTableRef,
    org: UsageOrgId,
    subject: Subject,
    usage: Usage,
) {
    let mut sizes: ManifestSizes = ManifestSizes::default();
    loop {
        tokio::time::sleep(size_tick_delay(SystemTime::now())).await;
        let sampled = async {
            let loaded = catalog.load_table(&table.ident()?).await?;
            current_bytes(&loaded, &mut sizes).await
        };
        match sampled.await {
            Ok(bytes) => usage.storage_sampled(&org, &subject, bytes),
            Err(err) => tracing::warn!(error = %err, "lake.size_sample_failed"),
        }
    }
}

/// Host, port and TLS mode of the org-database endpoint. No user, no secret.
#[derive(Debug, Clone)]
pub struct OrgDbEndpoint {
    /// Endpoint host (the pooler in a Neon deployment).
    pub host: String,
    /// Endpoint port.
    pub port: u16,
    /// TLS mode.
    pub ssl_mode: SslMode,
}

impl OrgDbEndpoint {
    /// `None` when `STAIR_ORG_PG_HOST` is unset.
    ///
    /// # Errors
    ///
    /// A message naming the variable when the port or the TLS mode does not parse.
    pub fn from_env() -> Result<Option<Self>, String> {
        let Some(host) = std::env::var(ORG_PG_HOST_ENV)
            .ok()
            .filter(|h| !h.is_empty())
        else {
            return Ok(None);
        };
        let port = match std::env::var(ORG_PG_PORT_ENV) {
            Ok(raw) => raw
                .trim()
                .parse()
                .map_err(|_| format!("{ORG_PG_PORT_ENV} is not a port"))?,
            Err(_) => DEFAULT_ORG_PG_PORT,
        };
        let ssl_mode = match std::env::var(ORG_PG_SSLMODE_ENV) {
            Ok(raw) => serde_json::from_value(serde_json::Value::String(raw.trim().to_owned()))
                .map_err(|_| format!("{ORG_PG_SSLMODE_ENV} is not a known ssl mode"))?,
            Err(_) => SslMode::default(),
        };
        Ok(Some(Self {
            host,
            port,
            ssl_mode,
        }))
    }
}

/// One Materialize instance's inputs.
pub struct MaterializeTask {
    /// The Lake stream.
    pub stream: StreamId,
    /// Every partition of this instance.
    pub partitions: Vec<Partition>,
    /// The decoded `config_blob`.
    pub config: MaterializeConfig,
}

fn stop(message: &str) -> TaskError {
    TaskError::stop(message, RetryHint::Retryable)
}

pub(crate) fn log_stop(err: LogError, stream: &StreamId) -> TaskError {
    match err {
        // D-PG1: the stored position belongs to another backend or instance; a retry cannot fix it.
        LogError::ForeignPosition => {
            let mut error = TaskError::stop("stream instance changed", RetryHint::Permanent);
            error.object_name = stream.as_str().to_owned();
            error
        }
        // D-PG10: the object is gone for good; a retry meets the same loss.
        LogError::ObjectLost { first_seq, key } => {
            let mut error = TaskError::stop(
                format!("log object lost at seq {first_seq} key {key}"),
                RetryHint::Permanent,
            );
            error.object_name = stream.as_str().to_owned();
            error
        }
        LogError::Gap => stop("log gap: record position does not follow the previous boundary"),
        _ => stop("log read failed"),
    }
}

/// The catalog connection of one task: the deployment's URI, warehouse and
/// object store, and the writer credential when there is one (`None` is anonymous).
///
/// # Errors
///
/// A `Retryable` stop when a setting is missing or invalid.
pub fn catalog_config(
    secret: Option<&SecretRef>,
    lookup: impl Fn(&'static str) -> Result<Option<String>, ConfigError>,
) -> Result<IcebergConfig, TaskError> {
    let invalid = |err: ConfigError| TaskError::stop(err.to_string(), RetryHint::Retryable);
    let uri = lookup(ICEBERG_URI_ENV).map_err(invalid)?.ok_or_else(|| {
        invalid(ConfigError::Missing {
            key: ICEBERG_URI_ENV,
        })
    })?;
    let credentials = match (
        lookup(ICEBERG_S3_ACCESS_KEY_ENV).map_err(invalid)?,
        lookup(ICEBERG_S3_SECRET_KEY_ENV).map_err(invalid)?,
    ) {
        (Some(access), Some(secret)) => Some(S3Keys {
            access_key_id: SecretRef::Literal(Secret::new(access)),
            secret_access_key: SecretRef::Literal(Secret::new(secret)),
        }),
        _ => None,
    };
    let endpoint = lookup(ICEBERG_S3_ENDPOINT_ENV).map_err(invalid)?;
    let auth = match secret {
        None => IcebergAuth::Anonymous,
        Some(secret) => IcebergAuth::OAuth2 {
            credential: secret.clone(),
            scope: lookup(ICEBERG_SCOPE_ENV).map_err(invalid)?,
            server_uri: lookup(ICEBERG_OAUTH2_URI_ENV).map_err(invalid)?,
        },
    };
    IcebergConfig::new(
        uri,
        lookup(ICEBERG_WAREHOUSE_ENV)
            .map_err(invalid)?
            .unwrap_or_else(|| DEFAULT_WAREHOUSE.to_owned()),
        CatalogName::new(
            lookup(ICEBERG_CATALOG_NAME_ENV)
                .map_err(invalid)?
                .unwrap_or_else(|| DEFAULT_CATALOG_NAME.to_owned()),
        ),
        auth,
        S3Storage {
            region: lookup(ICEBERG_S3_REGION_ENV).map_err(invalid)?,
            path_style: endpoint.is_some(),
            endpoint,
            credentials,
        },
    )
    .map_err(|err| TaskError::stop(err.to_string(), RetryHint::Permanent))
}

/// Claims the stream on the org database and runs until `cancel` or a stop. `pg` is the writer
/// role on the org database, as [`org_pg_config`] builds it.
///
/// # Errors
///
/// A [`TaskError`] that stops the task. Every stop is `Retryable` except a foreign position,
/// a decode fault, a gap, an unparsable `W` and a malformed secret name.
#[allow(clippy::too_many_arguments)]
pub async fn run_materializer<L: LogRead + LogAdmin + SavedRows>(
    log: Arc<L>,
    task: MaterializeTask,
    pg: PgConfig,
    secrets: &SecretSource,
    rt: Arc<CompactionRuntime>,
    commit_interval: Duration,
    serving: ServingSignal,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    materialize(
        log,
        task,
        pg,
        secrets,
        rt,
        commit_interval,
        serving,
        cancel,
        None,
    )
    .await
}

/// [`run_materializer`] that also reports the table's size to `usage`.
#[allow(clippy::too_many_arguments)]
async fn materialize<L: LogRead + LogAdmin + SavedRows>(
    log: Arc<L>,
    task: MaterializeTask,
    pg: PgConfig,
    secrets: &SecretSource,
    rt: Arc<CompactionRuntime>,
    commit_interval: Duration,
    serving: ServingSignal,
    cancel: CancellationToken,
    usage: Option<Usage>,
) -> Result<(), TaskError> {
    let named = |secret: &SecretRef| {
        resolve_named(secret, secrets)
            .map_err(|err| TaskError::stop(err.to_string(), RetryHint::Permanent))
    };
    if let Some(secret) = &task.config.catalog_secret {
        named(secret)?;
    }
    let config = catalog_config(task.config.catalog_secret.as_ref(), env_optional)?;
    let catalog = IcebergCatalog::connect(&config, secrets)
        .await
        .map_err(|err| {
            let hint = match err.retry_hint() {
                stair_bridge::RetryHint::Retryable => RetryHint::Retryable,
                stair_bridge::RetryHint::Permanent => RetryHint::Permanent,
            };
            TaskError::stop(err.to_string(), hint)
        })?;
    // Dropping the set aborts the tick with the task.
    let mut size_tick = JoinSet::new();
    if let Some(usage) = usage {
        size_tick.spawn(run_size_tick(
            catalog.clone(),
            task.config.table.clone(),
            task.config.org.clone(),
            task.config.subject.clone(),
            usage,
        ));
    }
    pump(
        log,
        PgStore::provisioned(pg),
        catalog,
        rt,
        task,
        CommitPolicy::every(commit_interval),
        serving,
        cancel,
    )
    .await
}

/// The org database as the task's writer role sees it.
async fn org_pg_config(
    config: &MaterializeConfig,
    endpoint: &OrgDbEndpoint,
    credentials: &CredentialClient,
    secrets: &SecretSource,
) -> Result<PgConfig, TaskError> {
    let password = resolve_org_role(&config.password, credentials, secrets)
        .await
        .map_err(|err| err.into_task_error(TaskError::new))?;
    let mut pg = PgConfig::new(
        endpoint.host.as_str(),
        endpoint.port,
        config.user.as_str(),
        password,
        config.database.as_str(),
    );
    pg.schema = config.schema.clone();
    pg.ssl_mode = endpoint.ssl_mode;
    Ok(pg)
}

/// Loads the table, or creates it empty from the layout (D-IC3, D-IC8).
async fn open_table(
    catalog: &IcebergCatalog,
    config: &MaterializeConfig,
    partition: Option<ColumnId>,
) -> Result<Table, LakeStop> {
    let ident = config.table.ident().map_err(retryable)?;
    match catalog.load_table(&ident).await {
        Ok(table) => return Ok(table),
        Err(IcebergError::TableNotFound { .. }) => {}
        Err(err) => return Err(retryable(err)),
    }
    let shape = table_shape(&config.layout, partition).map_err(|err| {
        tracing::warn!(error = %err, "lake.shape_refused");
        permanent(LakeCause::Shape)
    })?;
    let creation = TableCreation::builder()
        .name(ident.name().to_owned())
        .schema(shape.schema)
        .partition_spec(shape.partition)
        .sort_order_opt(shape.sort_order)
        // D-IC3: a refused commit surfaces at once, so the committer owns every retry.
        .properties([("commit.retry.num-retries".to_owned(), "0".to_owned())])
        .build();
    // A lost create race loads the winner's table.
    let _: TableCreated = catalog
        .create_table(ident.namespace(), creation)
        .await
        .map_err(retryable)?;
    catalog.load_table(&ident).await.map_err(retryable)
}

/// The `writer_progress` mirror (D-IC4): progress only, fenced by incarnation.
struct Mirror {
    writer: String,
    stream: String,
    incarnations: BTreeMap<i32, i64>,
}

impl Mirror {
    /// The progress of `w`, for the partitions this task holds.
    fn progress(&self, w: &Watermark) -> Progress {
        let parts = w
            .iter()
            .filter_map(|(partition, position)| {
                let partition = index_of(partition);
                Some(PartitionProgress {
                    partition,
                    next: StoredPosition::from(position),
                    incarnation: *self.incarnations.get(&partition)?,
                })
            })
            .collect();
        Progress {
            writer: self.writer.clone(),
            stream: self.stream.clone(),
            parts,
        }
    }

    async fn write<S: Store>(
        &self,
        store: &mut S,
        table: &str,
        w: &Watermark,
    ) -> Result<(), TaskError> {
        let progress = self.progress(w);
        if progress.parts.is_empty() {
            return Ok(());
        }
        let commit = Commit {
            tables: &[],
            parked: &[],
            progress: Some(&progress),
            before_commit: None,
        };
        match store.commit(&commit).await {
            Ok(_) => Ok(()),
            Err(CommitError::Fenced) => Err(stop_of(LakeStop::Fenced {
                table: table.to_owned(),
            })),
            Err(other) => Err(stop(&format!("mirror commit failed: {other}"))),
        }
    }
}

/// Reports each `W` it is sent to the log as advisory progress, off the commit path: one report
/// at a time, the newest `W` wins, errors ignored. Ends with `cancel` or the sender.
async fn run_progress_reporter<L: LogRead>(
    log: Arc<L>,
    consumer: ConsumerId,
    stream: StreamId,
    mut committed: watch::Receiver<Watermark>,
    cancel: CancellationToken,
) {
    let reports = async {
        while committed.changed().await.is_ok() {
            let w = committed.borrow_and_update().clone();
            for (partition, position) in w.iter() {
                let _ = log
                    .report_progress(&consumer, &stream, partition, position)
                    .await;
            }
        }
    };
    tokio::select! {
        () = cancel.cancelled() => {}
        () = reports => {}
    }
}

/// Everything the committer owns while the task runs.
struct Committer<S> {
    store: S,
    catalog: IcebergCatalog,
    table: Table,
    w: Watermark,
    layout: LakeLayout,
    stream: StreamId,
    mirror: Mirror,
    rewrites: mpsc::Receiver<Rewrite>,
    dropped: Vec<DroppedRewrite>,
    /// `Some` only for a keyed table.
    index: Option<KeyIndex>,
    /// The highest source position read, committed or carried (CDC-L3); `None` on a Table API
    /// table.
    last_source: Option<SourcePosition>,
    /// The latest `W` whose mirror is written, for the advisory progress reporter.
    committed: watch::Sender<Watermark>,
}

impl<S: Store + KeyIndexStore> Committer<S> {
    fn pending(&self) -> Result<Pending, TaskError> {
        Pending::new(&self.table, &self.layout, &self.w, self.last_source).map_err(stop_of)
    }

    /// Closes `pending`, commits it, writes the mirror and hands `W` to the progress reporter,
    /// then applies the queued rewrites. The mirror and the report run only after the commit
    /// returns `Committed` or `Skipped`. A keyed batch with nothing to commit returns its range
    /// for the next `Pending` to carry (§ 10.3 step 4).
    async fn commit(&mut self, pending: Pending) -> Result<Option<BatchRange>, TaskError> {
        let (timer, opened, log_wait) = (Timer::start(), pending.opened_at(), pending.log_wait());
        let batch = pending.close().await.map_err(stop_of)?;
        self.last_source = batch.top.or(self.last_source);
        let files: Vec<(u64, u64)> = batch
            .files
            .iter()
            .map(|file| (file.record_count(), file.file_size_in_bytes()))
            .collect();
        let age = || opened.map(|at| at.elapsed());
        match self.index.take() {
            None => {
                let landed = commit_batch(&self.catalog, &mut self.table, &mut self.w, batch).await;
                let ended = CommitEnd::of(&landed, |outcome| *outcome == Outcome::Skipped);
                metrics::lake_committed(ended, timer, age(), log_wait, &files);
                landed.map_err(stop_of)?;
            }
            Some(mut index) => {
                let carried = self.commit_keyed(&mut index, batch).await;
                self.index = Some(index);
                // A keyed batch with nothing to commit carries its range: no commit to count.
                if !matches!(carried, Ok(Some(_))) {
                    let ended = CommitEnd::of(&carried, |_| false);
                    metrics::lake_committed(ended, timer, age(), log_wait, &files);
                }
                let carried = carried.map_err(stop_of)?;
                if carried.is_some() {
                    return Ok(carried);
                }
            }
        }
        delete_dropped(&self.table, &mut self.dropped).await;
        self.mirror
            .write(
                &mut self.store,
                &self.table.identifier().to_string(),
                &self.w,
            )
            .await?;
        // Advisory only: reported off the commit path, and a failure never stops the task.
        self.committed.send_replace(self.w.clone());
        for _ in 0..REWRITE_QUEUE {
            let Ok(rewrite) = self.rewrites.try_recv() else {
                break;
            };
            self.apply(rewrite).await?;
        }
        Ok(None)
    }

    /// Program § 10.3, keyed commit: lookup at the head, plan, commit, then the index follows.
    async fn commit_keyed(
        &mut self,
        index: &mut KeyIndex,
        batch: commit::Batch,
    ) -> Result<Option<BatchRange>, LakeStop> {
        let head = self.table.metadata().current_snapshot_id();
        let found = index.lookup(&mut self.store, head, &batch.keys).await?;
        let plan = plan_upsert(&self.table, &self.layout, &batch, &found).await?;
        if plan.is_empty() {
            return Ok(Some(batch.range));
        }
        let outcome = commit_upsert(
            &self.catalog,
            &mut self.table,
            &mut self.w,
            &batch.range,
            batch.top,
            &plan,
        )
        .await?;
        let progress = self.mirror.progress(&self.w);
        match (outcome, self.table.metadata().current_snapshot_id()) {
            (Outcome::Committed, Some(landed)) => {
                index
                    .apply(&mut self.store, &progress, plan.change, head, landed)
                    .await?;
            }
            // After `Skipped` the committer cannot know which change landed.
            _ => {
                index
                    .bring_to(&mut self.store, &progress, &self.table)
                    .await?;
            }
        }
        Ok(None)
    }

    /// One compaction result on the head, then its key index change.
    async fn apply(&mut self, rewrite: Rewrite) -> Result<(), TaskError> {
        let progress = self.mirror.progress(&self.w);
        let keyed = self
            .index
            .as_mut()
            .map(|index| (index, &mut self.store, &progress));
        apply_rewrite(
            &self.catalog,
            &mut self.table,
            rewrite,
            &mut self.dropped,
            keyed,
        )
        .await
        .map_err(stop_of)
    }
}

/// The key index of a task's table. A mirror generation is its own Iceberg table, and a rebuild
/// runs two generations of one table at once, so each keeps its own index (D-CDC5).
fn index_id(layout: &LakeLayout, table: &LakeTableRef) -> [u8; 16] {
    match layout.stream() {
        StreamKind::Cdc => table.key_index_id(),
        StreamKind::TableApi => layout.table().0,
    }
}

/// Tells the host once that the table has caught up with the log end captured at start.
struct Serve {
    catch_up: Option<CatchUp>,
    signal: ServingSignal,
}

impl Serve {
    fn check(&mut self, w: &Watermark) {
        if self.catch_up.as_ref().is_some_and(|end| end.reached(w)) {
            self.signal.notify();
            self.catch_up = None;
        }
    }
}

/// The log end of every owned partition that holds records. An empty partition has nothing to
/// commit, so an idle table still serves.
async fn log_end<L: LogRead>(
    log: &L,
    stream: &StreamId,
    partitions: &[Partition],
) -> Result<CatchUp, TaskError> {
    let start = log
        .start_positions(stream)
        .await
        .map_err(|err| log_stop(err, stream))?;
    let end = log
        .end_positions(stream)
        .await
        .map_err(|err| log_stop(err, stream))?;
    Ok(CatchUp::new(
        end.into_iter()
            .filter(|(partition, end)| {
                partitions.contains(partition)
                    && start.iter().any(|(p, from)| p == partition && from != end)
            })
            .collect(),
    ))
}

/// The pump over any store and log, so a unit test can substitute `FakeStore`
/// and `MemLog`.
#[allow(clippy::too_many_arguments)]
///
/// # Errors
///
/// The [`TaskError`] that stops the task.
pub async fn pump<L: LogRead + LogAdmin + SavedRows, S: Store + KeyIndexStore>(
    log: Arc<L>,
    mut store: S,
    catalog: IcebergCatalog,
    rt: Arc<CompactionRuntime>,
    task: MaterializeTask,
    policy: CommitPolicy,
    serving: ServingSignal,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    let MaterializeTask {
        stream,
        partitions,
        config,
    } = task;
    let writer = config.user.clone();
    let partition = config
        .partition
        .map(|id| ColumnId::new(id).ok_or_else(|| permanent(LakeCause::Shape)))
        .transpose()
        .map_err(stop_of)?;

    let request = ClaimRequest {
        writer: writer.clone(),
        stream: stream.as_str().to_owned(),
        partitions: partitions.iter().map(|p| (index_of(*p), None)).collect(),
    };
    let state = store
        .claim(&request)
        .await
        .map_err(|err| claim_to_task(&writer, err))?;
    let mirror = Mirror {
        writer: writer.clone(),
        stream: stream.as_str().to_owned(),
        incarnations: state
            .parts
            .iter()
            .map(|part| (part.partition, part.incarnation))
            .collect(),
    };

    let mut table = open_table(&catalog, &config, partition)
        .await
        .map_err(stop_of)?;
    let change = schema_change(&config.layout, table.metadata().current_schema(), partition)
        .map_err(|err| {
            tracing::warn!(error = %err, "lake.shape_refused");
            stop_of(permanent(LakeCause::Shape))
        })?;
    apply_schema(&catalog, &mut table, change, &[])
        .await
        .map_err(stop_of)?;
    let w = Watermark::from_head(&table).map_err(|_| stop_of(permanent(LakeCause::Watermark)))?;
    let w_source = w.source();
    // Claim order (§ 10.3): the index reaches the head before the mirror is written.
    let index = if config.layout.identity() == Identity::Key {
        let mut index = KeyIndex::open(
            &mut store,
            &config.layout,
            index_id(&config.layout, &config.table),
        )
        .await
        .map_err(stop_of)?;
        index
            .bring_to(&mut store, &mirror.progress(&w), &table)
            .await
            .map_err(stop_of)?;
        Some(index)
    } else {
        None
    };
    mirror
        .write(&mut store, &table.identifier().to_string(), &w)
        .await?;

    let mut readers = Vec::with_capacity(partitions.len());
    for partition in &partitions {
        let from = w
            .position(*partition)
            .map_or(ReadFrom::Start, |position| ReadFrom::At(position.clone()));
        readers.push(
            read_checked(&*log, &stream, *partition, from)
                .await
                .map_err(|err| log_stop(err, &stream))?,
        );
    }

    let mut serve = Serve {
        catch_up: Some(log_end(&*log, &stream, &partitions).await?),
        signal: serving,
    };
    let children = cancel.child_token();
    let (queue, rewrites) = mpsc::channel(REWRITE_QUEUE);
    let compactor = tokio::spawn(run_compactor(
        rt,
        catalog.clone(),
        config.table.clone(),
        config.layout.clone(),
        queue,
        children.clone(),
    ));
    let maintenance = tokio::spawn(run_maintenance(
        catalog.clone(),
        config.table.clone(),
        Arc::clone(&log),
        stream.clone(),
        children.clone(),
    ));

    let (committed, reported) = watch::channel(w.clone());
    let reporter = tokio::spawn(run_progress_reporter(
        Arc::clone(&log),
        ConsumerId::new(writer),
        stream.clone(),
        reported,
        children.clone(),
    ));
    // The mover ends the ingest loop when it stops. A lake copy has no saved rows, and neither has
    // the execution log (P13.13 PD3).
    let halt = cancel.child_token();
    let table_id = config.layout.table().0;
    let mover = (config.layout.stream() == StreamKind::TableApi
        && table_id != stair_runlog::table_id(config.org.as_str()))
    .then(|| {
        let ended = halt.clone().drop_guard();
        let moving = run_mover(
            Arc::clone(&log),
            table_id,
            stream.clone(),
            config.layout.clone(),
            children.clone(),
        );
        tokio::spawn(async move {
            let _ended = ended;
            moving.await
        })
    });
    let mut committer = Committer {
        store,
        catalog,
        table,
        w,
        layout: config.layout,
        stream,
        mirror,
        rewrites,
        dropped: Vec::new(),
        index,
        last_source: w_source,
        committed,
    };
    let outcome = ingest(
        &mut committer,
        select_all(readers),
        &partitions,
        policy,
        &mut serve,
        &halt,
    )
    .await;
    children.cancel();
    let _ = tokio::join!(compactor, maintenance, reporter);
    let moved = match mover {
        Some(mover) => mover.await.map_err(|_| stop("saved row mover failed")),
        None => Ok(Ok(())),
    };
    outcome?;
    moved?.map_err(stop_of)
}

/// What the ingest loop reads: the log records, the commit policy and the contiguity check.
struct Reader<'a, R> {
    records: R,
    policy: CommitPolicy,
    partitions: &'a [Partition],
    /// Partitions whose next record is the first after a commit and must start at `W` (V17).
    awaiting_first: BTreeSet<Partition>,
}

/// The select loop, in priority order: cancel, commit due, a log record, a
/// rewrite (only while nothing is pending).
async fn ingest<S: Store + KeyIndexStore>(
    committer: &mut Committer<S>,
    records: impl futures::Stream<Item = Result<stair_log::Record, LogError>> + Unpin,
    partitions: &[Partition],
    policy: CommitPolicy,
    serve: &mut Serve,
    cancel: &CancellationToken,
) -> Result<(), TaskError> {
    serve.check(&committer.w);
    let mut pending = committer.pending()?;
    let mut reader = Reader {
        records,
        policy,
        partitions,
        awaiting_first: partitions.iter().copied().collect(),
    };
    loop {
        let wake = pending
            .deadline(&reader.policy)
            .map_or_else(tokio::time::Instant::now, tokio::time::Instant::from_std);
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep_until(wake), if !pending.is_empty() => {
                // A CDC mirror closes at the end of its commit LSN: take a record that is
                // already ready, and commit only when none is (A-CDC3).
                let ready = if pending.is_cdc() { reader.records.next().now_or_never() } else { None };
                pending = match ready {
                    Some(next) => on_next(committer, pending, next, &mut reader, serve).await?,
                    None => {
                        let trigger = if pending.is_cdc() { CommitTrigger::LsnBoundary } else { CommitTrigger::Interval };
                        commit_next(committer, pending, trigger, &mut reader, serve).await?
                    }
                };
            }
            next = reader.records.next() => {
                pending = on_next(committer, pending, next, &mut reader, serve).await?;
            }
            Some(rewrite) = committer.rewrites.recv(), if pending.is_empty() => {
                committer.apply(rewrite).await?;
                pending = committer.pending()?.carry(pending.into_range());
            }
        }
    }
}

fn record_of(
    next: Option<Result<stair_log::Record, LogError>>,
    stream: &StreamId,
) -> Result<stair_log::Record, TaskError> {
    match next {
        Some(Ok(record)) => Ok(record),
        Some(Err(err)) => Err(log_stop(err, stream)),
        None => Err(stop("log stream ended")),
    }
}

async fn on_next<S: Store + KeyIndexStore>(
    committer: &mut Committer<S>,
    mut pending: Pending,
    next: Option<Result<stair_log::Record, LogError>>,
    reader: &mut Reader<
        '_,
        impl futures::Stream<Item = Result<stair_log::Record, LogError>> + Unpin,
    >,
    serve: &mut Serve,
) -> Result<Pending, TaskError> {
    let record = record_of(next, &committer.stream)?;
    if reader.awaiting_first.remove(&record.partition)
        && !committer.w.contiguous(record.partition, &record.position)
    {
        return Err(gap(record.partition));
    }
    if pending
        .cuts_before(&record, Instant::now(), &reader.policy)
        .map_err(stop_of)?
    {
        pending = commit_next(
            committer,
            pending,
            CommitTrigger::LsnBoundary,
            reader,
            serve,
        )
        .await?;
        // This record was checked above and follows the commit it closed.
        reader.awaiting_first.remove(&record.partition);
    }
    pending.push(&record).map_err(stop_of)?;
    if let Some(trigger) = due_trigger(&pending, &reader.policy) {
        pending = commit_next(committer, pending, trigger, reader, serve).await?;
    }
    Ok(pending)
}

/// What closes a Table API batch that is due now, if it is.
fn due_trigger(pending: &Pending, policy: &CommitPolicy) -> Option<CommitTrigger> {
    if !pending.due(Instant::now(), policy) {
        return None;
    }
    Some(if pending.size_reached(policy) {
        CommitTrigger::Size
    } else {
        CommitTrigger::Interval
    })
}

fn gap(partition: Partition) -> TaskError {
    stop_of(LakeStop::Permanent {
        partition: Some(partition),
        cause: LakeCause::Gap,
    })
}

/// Commits `pending` while reading the next batch (AW-3): one commit in flight. Records go into
/// the next `Pending`, whose range starts at the end of the batch in flight, until that batch
/// could close; a record that must start a new batch (A-CDC3) waits for the commit. The first
/// record of each partition read meanwhile is checked against the new `W` once it lands.
async fn commit_next<S: Store + KeyIndexStore>(
    committer: &mut Committer<S>,
    pending: Pending,
    trigger: CommitTrigger,
    reader: &mut Reader<
        '_,
        impl futures::Stream<Item = Result<stair_log::Record, LogError>> + Unpin,
    >,
    serve: &mut Serve,
) -> Result<Pending, TaskError> {
    let mut next = pending.after().map_err(stop_of)?;
    let stream = committer.stream.clone();
    let (mut held, mut first_read) = (None, BTreeMap::new());
    let committed = {
        let commit = committer.commit(pending);
        tokio::pin!(commit);
        loop {
            let reading = held.is_none() && !next.closable(Instant::now(), &reader.policy);
            tokio::select! {
                biased;
                committed = &mut commit => break committed?,
                record = reader.records.next(), if reading => {
                    let record = record_of(record, &stream)?;
                    if next.cuts_before(&record, Instant::now(), &reader.policy).map_err(stop_of)? {
                        held = Some(record);
                        continue;
                    }
                    first_read.entry(record.partition).or_insert_with(|| record.position.clone());
                    next.push(&record).map_err(stop_of)?;
                }
            }
        }
    };
    metrics::lake_commit_trigger(trigger);
    serve.check(&committer.w);
    let mut next = match committed {
        Some(range) => next.carry(range),
        None => {
            if let Some((partition, _)) = first_read
                .iter()
                .find(|(partition, position)| !committer.w.contiguous(**partition, position))
            {
                return Err(gap(*partition));
            }
            reader.awaiting_first = reader.partitions.iter().copied().collect();
            next
        }
    };
    for partition in first_read.keys() {
        reader.awaiting_first.remove(partition);
    }
    if let Some(record) = held {
        next = Box::pin(on_next(committer, next, Some(Ok(record)), reader, serve)).await?;
    } else if let Some(trigger) = due_trigger(&next, &reader.policy) {
        next = Box::pin(commit_next(committer, next, trigger, reader, serve)).await?;
    }
    Ok(next)
}

/// The stored index of `partition`.
///
/// # Panics
///
/// The index does not fit `i32`.
pub fn index_of(partition: Partition) -> i32 {
    i32::try_from(partition.index()).expect("a partition index fits i32")
}

#[derive(Deserialize)]
struct MaterializeEnvelope {
    #[serde(rename = "Materialize")]
    materialize: MaterializeSpecWire,
}

#[derive(Deserialize)]
struct MaterializeSpecWire {
    stream: String,
}

/// (host, port, database, user): the password is not part of the key (PD1).
type LogKey = (String, u16, String, String);

fn log_key(pg: &PgConfig) -> LogKey {
    (
        pg.host.clone(),
        pg.port,
        pg.database.clone(),
        pg.user.clone(),
    )
}

/// Why [`SharedLogs`]'s `open` failed, and whether the server refused the login (a stale password).
pub struct OpenError {
    error: TaskError,
    login_refused: bool,
}

impl OpenError {
    /// `login_refused` when the server rejected the password.
    pub fn new(error: TaskError, login_refused: bool) -> Self {
        Self {
            error,
            login_refused,
        }
    }
}

impl From<TaskError> for OpenError {
    fn from(error: TaskError) -> Self {
        Self::new(error, false)
    }
}

/// One live log per (host, port, database, user) (P12.44 § 1.1, PD1). Tasks hold the log; the
/// map holds a `Weak`, so the last task to drop it closes its sessions. A refused login drops the
/// role's cached password, so the next connect asks the controller again (PD7).
pub struct SharedLogs<R> {
    open: Box<dyn Fn(PgConfig) -> BoxFuture<'static, Result<R, OpenError>> + Send + Sync>,
    refused: Box<dyn Fn(&R) -> bool + Send + Sync>,
    credentials: CredentialClient,
    keys: Mutex<HashMap<LogKey, Arc<tokio::sync::Mutex<Weak<R>>>>>,
}

impl<R: Send + Sync + 'static> SharedLogs<R> {
    /// `open` connects a plain log; `refused` reports a login refusal the log saw.
    pub fn new(
        open: impl Fn(PgConfig) -> BoxFuture<'static, Result<R, OpenError>> + Send + Sync + 'static,
        refused: impl Fn(&R) -> bool + Send + Sync + 'static,
        credentials: CredentialClient,
    ) -> Arc<Self> {
        Arc::new(Self {
            open: Box::new(open),
            refused: Box::new(refused),
            credentials,
            keys: Mutex::default(),
        })
    }

    /// The key's lock. Drops every key whose log is gone and whose lock no caller holds, so the
    /// map does not grow with org churn.
    fn lock_of(&self, key: LogKey) -> Arc<tokio::sync::Mutex<Weak<R>>> {
        let mut keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        keys.retain(|_, lock| {
            Arc::strong_count(lock) > 1 || lock.try_lock().is_ok_and(|log| log.strong_count() > 0)
        });
        Arc::clone(keys.entry(key).or_default())
    }

    /// The live log for the key, or a new one. A dead log, or one that saw a login refusal, is
    /// replaced. A connect failure stores nothing; one the server refused for its login also
    /// drops the cached password of `secret`, the spec name `pg`'s password came from.
    ///
    /// # Errors
    ///
    /// The [`TaskError`] `open` failed with.
    pub async fn connect(&self, pg: PgConfig, secret: &str) -> Result<Arc<R>, TaskError> {
        let lock = self.lock_of(log_key(&pg));
        let mut held = lock.lock().await;
        if let Some(log) = held.upgrade()
            && !(self.refused)(&log)
        {
            return Ok(log);
        }
        let log = Arc::new((self.open)(pg).await.map_err(|failure| {
            if failure.login_refused {
                self.credentials.refused(secret);
            }
            failure.error
        })?);
        *held = Arc::downgrade(&log);
        Ok(log)
    }

    /// Removes the key. Holders keep their `Arc` until their task stops.
    pub(crate) fn evict(&self, pg: &PgConfig) {
        let mut keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        keys.remove(&log_key(pg));
    }

    /// When `log` saw a login refusal: drops the cached password of `secret` and evicts the key.
    /// Returns whether it did. The task then stops `Retryable`.
    pub fn settle(&self, pg: &PgConfig, log: &R, secret: &str) -> bool {
        if !(self.refused)(log) {
            return false;
        }
        self.credentials.refused(secret);
        self.evict(pg);
        true
    }
}

/// The process's log for a task: one handle for the process, or the shared org logs.
pub(crate) enum InjectedLog<R> {
    /// One log for the process.
    Shared(Arc<R>),
    /// Opens or reuses one log per org database.
    Open(Arc<SharedLogs<R>>),
}

impl<R> Clone for InjectedLog<R> {
    fn clone(&self) -> Self {
        match self {
            Self::Shared(log) => Self::Shared(Arc::clone(log)),
            Self::Open(logs) => Self::Open(Arc::clone(logs)),
        }
    }
}

/// Builds Materialize tasks. Decode is apply-time; the log comes from wiring.
pub(crate) struct MaterializeFactory<R> {
    secrets: SecretSource,
    credentials: CredentialClient,
    endpoint: OrgDbEndpoint,
    logs: Arc<SharedLogs<R>>,
    rt: Arc<CompactionRuntime>,
    commit_interval: Duration,
    usage: Option<Usage>,
}

impl<R> MaterializeFactory<R> {
    pub(crate) fn open(
        secrets: SecretSource,
        credentials: CredentialClient,
        endpoint: OrgDbEndpoint,
        logs: Arc<SharedLogs<R>>,
        rt: Arc<CompactionRuntime>,
        commit_interval: Duration,
    ) -> Self {
        Self {
            secrets,
            credentials,
            endpoint,
            logs,
            rt,
            commit_interval,
            usage: None,
        }
    }

    pub(crate) fn with_usage(mut self, usage: Option<Usage>) -> Self {
        self.usage = usage;
        self
    }
}

impl<R: LogRead + LogAdmin + SavedRows> TaskFactory for MaterializeFactory<R> {
    fn build(&self, spec: &SpecBytes, inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        let envelope: MaterializeEnvelope = serde_json::from_slice(spec)
            .map_err(|e| SpecError::new(format!("malformed spec blob: {e}")))?;
        if envelope.materialize.stream.trim().is_empty() {
            return Err(SpecError::new("materialize stream is blank"));
        }
        let config: MaterializeConfig = serde_json::from_slice(&inst.config_blob)
            .map_err(|e| SpecError::new(format!("malformed config blob: {e}")))?;
        Ok(BuiltTask {
            cancel_grace: crate::config::DEFAULT_CANCEL_GRACE,
            completion: CompletionPolicy::RunsUntilCancelled,
            task: Box::new(LiveMaterialize {
                secrets: self.secrets.clone(),
                credentials: self.credentials.clone(),
                endpoint: self.endpoint.clone(),
                logs: Arc::clone(&self.logs),
                rt: Arc::clone(&self.rt),
                commit_interval: self.commit_interval,
                usage: self.usage.clone(),
                stream: StreamId::new(envelope.materialize.stream),
                config: Some(config),
            }),
        })
    }
}

struct LiveMaterialize<R> {
    secrets: SecretSource,
    credentials: CredentialClient,
    endpoint: OrgDbEndpoint,
    logs: Arc<SharedLogs<R>>,
    rt: Arc<CompactionRuntime>,
    commit_interval: Duration,
    usage: Option<Usage>,
    stream: StreamId,
    config: Option<MaterializeConfig>,
}

#[async_trait]
impl<R: LogRead + LogAdmin + SavedRows> Task for LiveMaterialize<R> {
    async fn start(&mut self, _ctx: &TaskContext) -> Result<(), TaskError> {
        Ok(())
    }

    async fn run(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        let config = self
            .config
            .take()
            .ok_or_else(|| TaskError::new("materialize task already ran"))?;
        let partitions = ctx
            .partitions
            .iter()
            .map(|p| Partition::new(p.get()))
            .collect();
        let cancel = ctx.cancel.clone();
        let pg = org_pg_config(&config, &self.endpoint, &self.credentials, &self.secrets).await?;
        let secret = secret_name(&config.password).to_owned();
        let log = self.logs.connect(pg.clone(), &secret).await?;
        let task = MaterializeTask {
            stream: self.stream.clone(),
            partitions,
            config,
        };
        let result = materialize(
            Arc::clone(&log),
            task,
            pg.clone(),
            &self.secrets,
            Arc::clone(&self.rt),
            self.commit_interval,
            ctx.serving(),
            cancel,
            self.usage.clone(),
        )
        .await;
        if result.is_err() {
            self.logs.settle(&pg, &log, &secret);
        }
        result
    }

    async fn stop(&mut self, _reason: StopReason) -> Result<StopReport, TaskError> {
        Ok(StopReport::default())
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
