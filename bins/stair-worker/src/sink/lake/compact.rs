// SPDX-License-Identifier: Apache-2.0
//! The compactor (P12.37 D-IC6). It plans with nimtable, rewrites on a
//! process-wide runtime and sends each result to the committer. It never
//! commits.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use iceberg::spec::{DataContentType, DataFile, ManifestList};
use iceberg::table::Table;
use iceberg_compaction_core::CompactionExecutor;
use iceberg_compaction_core::compaction::CompactionBuilder;
use iceberg_compaction_core::config::{
    CompactionConfig, CompactionExecutionConfig, CompactionPlanningConfig,
    DEFAULT_SMALL_FILE_THRESHOLD, GroupFilters, SmallFilesConfig,
};
use iceberg_compaction_core::executor::datafusion::DataFusionExecutor;
use iceberg_compaction_core::executor::{RewriteFilesRequest, RewriteFilesResponse};
use iceberg_compaction_core::file_selection::FileGroup;
use stair_bridge::{IcebergCatalog, IcebergError, LakeTableRef};
use stair_codec::{CanonicalKey, Identity, LakeLayout};
use stair_metrics::Timer;
use tokio::sync::{Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

use super::key_index::FileKeys;
use super::rows::key_rows;
use crate::config::{ConfigError, env_parsed};
use crate::metrics::{self, RoundEnd};
use crate::task::{RetryHint, TaskError};

const THREADS_ENV: &str = "STAIR_COMPACT_THREADS";
const MEM_BYTES_ENV: &str = "STAIR_COMPACT_MEM_BYTES";
const GROUPS_ENV: &str = "STAIR_COMPACT_GROUPS";
/// Memory pool of the shared executor when `STAIR_COMPACT_MEM_BYTES` is unset
/// (**UNVERIFIED**).
const DEFAULT_MEM_BYTES: usize = 1024 * 1024 * 1024;
/// Concurrent groups when `STAIR_COMPACT_GROUPS` is unset (**UNVERIFIED**).
const DEFAULT_GROUPS: usize = 2;
/// Manifests the head may hold before the rest count as debt (**UNVERIFIED**). Every Lake read
/// plans over all of them, so a low target keeps a cold read short (LR3): at a 30 s commit
/// interval a table reaches it in about five minutes of writes.
const MANIFEST_TARGET: u64 = 10;
/// Pause between rounds.
const ROUND_PAUSE: Duration = Duration::from_secs(30);
/// Debt that raises the alarm, when it lasts for [`ALARM_AFTER`] (**UNVERIFIED**).
const ALARM_LEVEL: u64 = 100;
const ALARM_AFTER: Duration = Duration::from_secs(10 * 60);
/// Files a group needs before rewriting it lowers the debt.
const MIN_GROUP_FILES: usize = 2;
/// Rows a keyed group may rewrite at once, and the bytes its keys may take (**UNVERIFIED**,
/// B-IC9): the committer reads every output key into memory.
const KEYED_GROUP_ROWS: u64 = 1_000_000;
const KEYED_GROUP_KEY_BYTES: u64 = 64 * 1024 * 1024;

/// One planned rewrite. The compactor never commits it.
pub(crate) enum Rewrite {
    Files {
        added: Vec<DataFile>,
        removed: Vec<DataFile>,
        /// The output rows by file; empty for an append-only table.
        moved: Vec<FileKeys>,
        start: i64,
        start_sequence: i64,
    },
    Manifests {
        start: i64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Debt {
    pub small_files: u64,
    pub manifests: u64,
    pub delete_files: u64,
}

impl Debt {
    fn total(self) -> u64 {
        self.small_files + self.manifests + self.delete_files
    }
}

/// Small files beyond one per partition, position-delete files, and manifests beyond the target.
fn debt_of(files: &[DataFile], manifests: u64) -> Debt {
    let mut small: BTreeMap<String, u64> = BTreeMap::new();
    for file in files {
        if file.content_type() == DataContentType::Data
            && file.file_size_in_bytes() < DEFAULT_SMALL_FILE_THRESHOLD
        {
            *small.entry(format!("{:?}", file.partition())).or_default() += 1;
        }
    }
    Debt {
        small_files: small.values().map(|n| n.saturating_sub(1)).sum(),
        manifests: manifests.saturating_sub(MANIFEST_TARGET),
        delete_files: files
            .iter()
            .filter(|f| f.content_type() != DataContentType::Data)
            .count() as u64,
    }
}

/// The live data files of the head and how many manifests hold them.
pub(super) async fn live_files(table: &Table) -> Result<(Vec<DataFile>, u64), IcebergError> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok((Vec::new(), 0));
    };
    let bytes = table
        .file_io()
        .new_input(snapshot.manifest_list())?
        .read()
        .await?;
    let list = ManifestList::parse_with_version(&bytes, table.metadata().format_version())?;
    let mut files = Vec::new();
    for manifest_file in list.entries() {
        let manifest = manifest_file.load_manifest(table.file_io()).await?;
        files.extend(
            manifest
                .entries()
                .iter()
                .filter(|entry| entry.is_alive())
                .map(|entry| entry.data_file().clone()),
        );
    }
    Ok((files, list.entries().len() as u64))
}

/// Whether rewriting `group` lowers the debt: two or more files merge into fewer, or a keyed
/// group drops its delete files.
fn lowers_debt(group: &FileGroup, keyed: bool) -> bool {
    group.data_files.len() >= MIN_GROUP_FILES
        || (keyed && !group.data_files.is_empty() && !group.position_delete_files.is_empty())
}

/// `group` cut to the files that fit `cap` rows; always at least one file.
fn cut_to_rows(group: FileGroup, cap: u64) -> FileGroup {
    let total: u64 = group.data_files.iter().filter_map(|t| t.record_count).sum();
    if total <= cap {
        return group;
    }
    let mut rows = 0;
    let mut keep = Vec::new();
    for task in group.data_files {
        rows += task.record_count.unwrap_or(0);
        if !keep.is_empty() && rows > cap {
            break;
        }
        keep.push(task);
    }
    FileGroup::new(keep)
}

/// Debt above [`ALARM_LEVEL`] for [`ALARM_AFTER`] raises the alarm once.
#[derive(Default)]
struct Alarm {
    above_since: Option<Instant>,
    raised: bool,
}

impl Alarm {
    fn observe(&mut self, now: Instant, debt: Debt, level: u64, after: Duration) -> bool {
        if debt.total() <= level {
            *self = Self::default();
            return false;
        }
        let since = *self.above_since.get_or_insert(now);
        if self.raised || now.duration_since(since) < after {
            return false;
        }
        self.raised = true;
        true
    }
}

/// The executor every group shares, so its memory pool is process-wide.
struct SharedExecutor(Arc<DataFusionExecutor>);

#[async_trait]
impl CompactionExecutor for SharedExecutor {
    async fn rewrite_files(
        &self,
        request: RewriteFilesRequest,
    ) -> iceberg_compaction_core::Result<RewriteFilesResponse> {
        self.0.rewrite_files(request).await
    }
}

/// Built once at worker boot: its own threads, one shared executor and a
/// semaphore on concurrent groups.
pub struct CompactionRuntime {
    runtime: Option<tokio::runtime::Runtime>,
    executor: Arc<DataFusionExecutor>,
    groups: Arc<Semaphore>,
    mem_bytes: usize,
}

impl CompactionRuntime {
    /// A bad value is a [`ConfigError`], never a default.
    pub fn from_env() -> Result<Arc<Self>, ConfigError> {
        let cpus = std::thread::available_parallelism().map_or(1, usize::from);
        let threads = env_parsed::<usize>(THREADS_ENV)?.unwrap_or_else(|| (cpus / 4).max(1));
        let mem_bytes = env_parsed::<usize>(MEM_BYTES_ENV)?.unwrap_or(DEFAULT_MEM_BYTES);
        let groups = env_parsed::<usize>(GROUPS_ENV)?.unwrap_or(DEFAULT_GROUPS);
        Self::new(threads, mem_bytes, groups)
    }

    /// A runtime of `threads` threads, a `mem_bytes` pool and `groups` concurrent groups.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] for zero threads or zero groups.
    pub fn new(threads: usize, mem_bytes: usize, groups: usize) -> Result<Arc<Self>, ConfigError> {
        let invalid = |key, reason: &str| ConfigError::Invalid {
            key,
            reason: reason.to_owned(),
        };
        if threads == 0 {
            return Err(invalid(THREADS_ENV, "must be at least 1"));
        }
        if groups == 0 {
            return Err(invalid(GROUPS_ENV, "must be at least 1"));
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name("stair-compact")
            .enable_all()
            .build()
            .map_err(|err| invalid(THREADS_ENV, &err.to_string()))?;
        Ok(Arc::new(Self {
            runtime: Some(runtime),
            executor: Arc::new(DataFusionExecutor::default()),
            groups: Arc::new(Semaphore::new(groups)),
            mem_bytes,
        }))
    }

    #[cfg(test)]
    pub(crate) fn permits(&self) -> usize {
        self.groups.available_permits()
    }

    fn handle(&self) -> &tokio::runtime::Handle {
        self.runtime
            .as_ref()
            .expect("the runtime lives until drop")
            .handle()
    }
}

impl Drop for CompactionRuntime {
    /// Dropping a runtime inside an async context panics; hand it to a thread.
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// Rounds of: load, debt, plan, filter, rewrite, send. A failed round is logged
/// and retried after the pause; the task never stops for it.
pub(crate) async fn run_compactor(
    rt: Arc<CompactionRuntime>,
    catalog: IcebergCatalog,
    table: LakeTableRef,
    layout: LakeLayout,
    out: mpsc::Sender<Rewrite>,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    let ident = table
        .ident()
        .map_err(|err| TaskError::stop(err.to_string(), RetryHint::Retryable))?;
    let mut alarm = Alarm::default();
    loop {
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(ROUND_PAUSE) => {}
        }
        let timer = Timer::start();
        let ended = round(&rt, &catalog, &ident, &layout, &out, &mut alarm).await;
        let outcome = if ended.is_ok() {
            RoundEnd::Ok
        } else {
            RoundEnd::Failed
        };
        metrics::compaction_round(timer, outcome);
        if let Err(err) = ended {
            tracing::warn!(error = %err, table = %ident, "lake.compaction_round_failed");
        }
    }
}

async fn round(
    rt: &Arc<CompactionRuntime>,
    catalog: &IcebergCatalog,
    ident: &iceberg::TableIdent,
    layout: &LakeLayout,
    out: &mpsc::Sender<Rewrite>,
    alarm: &mut Alarm,
) -> Result<(), String> {
    let table = catalog
        .handle()
        .load_table(ident)
        .await
        .map_err(|e| e.to_string())?;
    let (files, manifests) = live_files(&table).await.map_err(|e| e.to_string())?;
    let owed = debt_of(&files, manifests);
    let behind = alarm.observe(Instant::now(), owed, ALARM_LEVEL, ALARM_AFTER);
    metrics::compaction_debt(owed.small_files, owed.manifests, owed.delete_files, behind);
    if behind {
        tracing::warn!(
            table = %ident,
            small_files = owed.small_files,
            manifests = owed.manifests,
            delete_files = owed.delete_files,
            "lake.compaction_behind"
        );
    }
    let Some(head) = table.metadata().current_snapshot() else {
        return Ok(());
    };
    if owed.manifests > owed.small_files + owed.delete_files {
        let start = head.snapshot_id();
        let _ = out.send(Rewrite::Manifests { start }).await;
        return Ok(());
    }
    if owed.small_files == 0 && owed.delete_files == 0 {
        return Ok(());
    }
    for rewrite in plan_files(rt, catalog, ident, layout, &table, &files).await? {
        if out.send(rewrite).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}

/// Plans with nimtable, keeps the groups that lower the debt and rewrites them
/// on the compaction runtime, at most `STAIR_COMPACT_GROUPS` at once.
pub(super) async fn plan_files(
    rt: &Arc<CompactionRuntime>,
    catalog: &IcebergCatalog,
    ident: &iceberg::TableIdent,
    layout: &LakeLayout,
    table: &Table,
    files: &[DataFile],
) -> Result<Vec<Rewrite>, String> {
    let keyed = layout.identity() == Identity::Key;
    // A keyed group may hold one file, when that file has delete files to drop.
    let planning = SmallFilesConfig {
        group_filters: Some(GroupFilters {
            min_group_size_bytes: None,
            min_group_file_count: Some(if keyed { 1 } else { MIN_GROUP_FILES }),
        }),
        ..SmallFilesConfig::default()
    };
    let execution = CompactionExecutionConfig {
        max_memory_bytes: Some(rt.mem_bytes),
        ..CompactionExecutionConfig::default()
    };
    let mut compaction = CompactionBuilder::new(catalog.handle(), ident.clone())
        .with_config(Arc::new(CompactionConfig::new(
            CompactionPlanningConfig::SmallFiles(planning),
            execution.clone(),
        )))
        .build();
    compaction.executor = Box::new(SharedExecutor(Arc::clone(&rt.executor)));
    let compaction = Arc::new(compaction);
    let plans = compaction
        .plan_compaction()
        .await
        .map_err(|e| e.to_string())?;
    let by_path: HashMap<&str, &DataFile> = files.iter().map(|f| (f.file_path(), f)).collect();

    let mut tasks = Vec::new();
    let row_cap =
        KEYED_GROUP_ROWS.min(KEYED_GROUP_KEY_BYTES / CanonicalKey::max_len(layout) as u64);
    for mut plan in plans {
        if keyed {
            plan.file_group = cut_to_rows(plan.file_group, row_cap);
        }
        if !lowers_debt(&plan.file_group, keyed) {
            continue;
        }
        let removed: Option<Vec<DataFile>> = plan
            .file_group
            .data_files
            .iter()
            .map(|task| {
                by_path
                    .get(task.data_file_path.as_str())
                    .map(|f| (*f).clone())
            })
            .collect();
        let (Some(removed), Some(snapshot)) =
            (removed, table.metadata().snapshot_by_id(plan.snapshot_id))
        else {
            continue;
        };
        let start_sequence = snapshot.sequence_number();
        let permit = Arc::clone(&rt.groups)
            .acquire_owned()
            .await
            .map_err(|e| e.to_string())?;
        let (compaction, table, execution) =
            (Arc::clone(&compaction), table.clone(), execution.clone());
        let start = plan.snapshot_id;
        let layout = keyed.then(|| layout.clone());
        tasks.push(rt.handle().spawn(async move {
            let _permit = permit;
            let result = compaction
                .rewrite_plan(plan, &execution, &table)
                .await
                .map_err(|e| e.to_string())?;
            let added = result.output_data_files;
            let moved = match &layout {
                Some(layout) => key_rows(&table, layout, &added)
                    .await
                    .map_err(|e| e.to_string())?,
                None => Vec::new(),
            };
            Ok::<_, String>(Rewrite::Files {
                added,
                removed,
                moved,
                start,
                start_sequence,
            })
        }));
    }
    let mut rewrites = Vec::new();
    for task in tasks {
        match task.await {
            Ok(Ok(rewrite)) => rewrites.push(rewrite),
            Ok(Err(err)) => tracing::warn!(error = %err, "lake.compaction_group_failed"),
            Err(err) => tracing::warn!(error = %err, "lake.compaction_group_failed"),
        }
    }
    Ok(rewrites)
}

#[cfg(test)]
#[path = "compact_tests.rs"]
mod tests;
