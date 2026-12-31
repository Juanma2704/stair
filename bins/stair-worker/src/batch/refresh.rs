// SPDX-License-Identifier: Apache-2.0
//! The refresh lane (P12.46 SA5, SA15, E5): one pipeline run at a time per org, and one view at
//! a time inside it, each view after the views it reads. A view that fills synced tables is
//! synced into them, one table at a time, before the next view (P12.48 ST7).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use stair_batch::{
    BatchError, BatchRuntime, BatchSession, QueryPlan, Reads, RunContext, TimestampUs, compile,
    order_pipelines, order_views, run_view,
};
use stair_bridge::WriteError;
use stair_bridge::schedule::{
    self, Attempt, AttemptEnd, ClaimedPipeline, PipelineClaim, RunError, RunErrorCode, SlotKey,
    SyncRun, ViewRun, ViewStatus,
};
use stair_org::MaterializedView;
use stair_rt::CancellationToken;
use stair_runlog::{Entry, EntryKind, ErrorCode, Name, Origin, Outcome, RunId, RunLog};
use stair_usage::view_refresh_id;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep, sleep_until};
use uuid::Uuid;

use super::org_db::{DbStop, Hold, OrgDb, RETRY_PAUSE};
use super::sources::{LoadedTable, SourceError, Sources};
use super::sync::{FedTable, SyncError, sync};
use super::view::{ViewError, ViewWriter, query_error};
use crate::task::TaskError;

/// How often the lane looks for due runs.
const POLL: Duration = Duration::from_secs(1);
/// The pause before another try of a view or a sync, and before a run that waits for a table
/// is asked about again (SA5).
const TRY_PAUSE: Duration = Duration::from_secs(60);
/// Counted tries of a view, and of a sync, in one attempt (SA11).
const MAX_TRIES: u32 = 3;
/// How long a sync asks for a table that stays busy, from the first try that did not get it
/// (P12.48 ST7).
const BUSY_LIMIT: Duration = Duration::from_secs(600);

/// One pipeline of the org's work.
pub(crate) struct PipelineWork {
    pub(crate) name: String,
    /// The tables of its `on_change`; empty for `every`.
    pub(crate) watches: Vec<String>,
    pub(crate) views: Vec<MaterializedView>,
    /// The synced tables that the views fill.
    pub(crate) fed: Vec<FedTable>,
}

/// One committed refresh, to bill by its run time and that of its syncs (SA14, P12.48 PD12).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Refreshed {
    /// The same for a view that refreshes again after an interrupted run.
    pub(crate) event_id: Uuid,
    pub(crate) took: Duration,
}

/// What the lane holds.
pub(crate) struct RefreshLane {
    /// The lane's one session (PD8). Shared because the commit check's future must own what it
    /// uses: one that borrows leaves the lane's future without a `Send` proof.
    pub(crate) db: Arc<Mutex<OrgDb>>,
    pub(crate) org: String,
    pub(crate) pipelines: Vec<PipelineWork>,
    pub(crate) sources: Arc<dyn Sources>,
    pub(crate) writer: Arc<ViewWriter>,
    pub(crate) runtime: Arc<BatchRuntime>,
    pub(crate) run_log: Option<RunLog>,
    pub(crate) billed: Box<dyn Fn(Refreshed) + Send + Sync>,
}

/// What the lane does next with a claimed run.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// One try of the view at this index.
    Refresh(usize),
    /// One try of the sync at `table` of the view at `view`, which succeeded.
    Sync { view: usize, table: usize },
    /// Every view and sync that could run is in its pause.
    WaitUntil(Instant),
    /// No view and no sync is left.
    Finish(AttemptEnd),
}

/// One view of a claimed run.
pub(crate) struct ViewState {
    run: ViewRun,
    /// Indices of the views of this run that it reads.
    inputs: Vec<usize>,
    /// When it may be tried.
    not_before: Instant,
    /// Beside the sync records of `run`, in their order.
    syncs: Vec<SyncState>,
    /// The time of the try that succeeded and of each try of a sync: what the view bills.
    took: Duration,
    billed: bool,
}

/// What the lane knows of one sync beside its record.
struct SyncState {
    fed: FedTable,
    not_before: Instant,
    /// The end of the first try that did not get the table's lock.
    busy_since: Option<Instant>,
}

/// Marks as skipped each view that reads a failed or a skipped one, and each sync of such a
/// view. Then picks the first sync of a view that succeeded, or else the first view whose inputs
/// succeeded, whose pause is over (SA-L8, P12.48 ST7). `views` are in refresh order.
pub(crate) fn next_step(views: &mut [ViewState], now: Instant) -> Step {
    // In refresh order, one pass carries a skip down a whole chain.
    for at in 0..views.len() {
        let blocked = views[at].inputs.iter().any(|&input| {
            matches!(
                views[input].run.status,
                ViewStatus::Failed | ViewStatus::Skipped
            )
        });
        if blocked && views[at].run.status == ViewStatus::Pending {
            views[at].run.status = ViewStatus::Skipped;
        }
        let run = &mut views[at].run;
        if matches!(run.status, ViewStatus::Failed | ViewStatus::Skipped) {
            for sync in &mut run.syncs {
                sync.status = ViewStatus::Skipped;
            }
        }
    }
    let mut wake: Option<Instant> = None;
    let mut wait = |until: Instant| wake = Some(wake.map_or(until, |wake| wake.min(until)));
    for (at, view) in views.iter().enumerate() {
        if view.run.status != ViewStatus::Success {
            continue;
        }
        for (table, (run, state)) in view.run.syncs.iter().zip(&view.syncs).enumerate() {
            if run.status != ViewStatus::Pending {
                continue;
            }
            if state.not_before <= now {
                return Step::Sync { view: at, table };
            }
            wait(state.not_before);
        }
    }
    for (at, view) in views.iter().enumerate() {
        let ready = view.run.status == ViewStatus::Pending
            && view
                .inputs
                .iter()
                .all(|&input| views[input].run.status == ViewStatus::Success);
        if !ready {
            continue;
        }
        if view.not_before <= now {
            return Step::Refresh(at);
        }
        wait(view.not_before);
    }
    if let Some(wake) = wake {
        return Step::WaitUntil(wake);
    }
    let failed_view = views
        .iter()
        .any(|view| view.run.status != ViewStatus::Success)
        .then_some(RunErrorCode::ViewFailed);
    // When every view succeeded, the run takes the code of its first failed sync.
    let failed_sync = views
        .iter()
        .flat_map(|view| &view.run.syncs)
        .find(|sync| sync.status != ViewStatus::Success)
        .map(|sync| {
            sync.error
                .as_ref()
                .map_or(RunErrorCode::ViewFailed, |error| error.code)
        });
    Step::Finish(match failed_view.or(failed_sync) {
        None => AttemptEnd::Success,
        Some(code) => AttemptEnd::Failed(RunError { code, detail: None }),
    })
}

/// Writes what a try of a sync leaves in its record, and when it is tried again (P12.48 E7).
/// `Err` ends the attempt.
fn settle_sync(
    run: &mut SyncRun,
    state: &mut SyncState,
    synced: Result<u64, SyncError>,
    now: Instant,
) -> Result<(), DbStop> {
    run.status = ViewStatus::Pending;
    state.not_before = now + TRY_PAUSE;
    match synced {
        Ok(rows) => {
            run.status = ViewStatus::Success;
            run.tries += 1;
            run.rows = Some(rows);
            run.error = None;
        }
        Err(SyncError::Refused(error) | SyncError::Failed(error)) => {
            tracing::warn!(table = %run.table, code = error.code.as_str(), "a sync failed");
            run.tries += 1;
            if run.tries >= MAX_TRIES {
                run.status = ViewStatus::Failed;
            }
            run.error = Some(error);
        }
        // Not counted, but not for ever: it would hold the lane (ST7).
        Err(SyncError::Busy) => {
            let since = *state.busy_since.get_or_insert(now);
            if now.duration_since(since) >= BUSY_LIMIT {
                run.status = ViewStatus::Failed;
                run.error = Some(RunError {
                    code: RunErrorCode::SyncLockBusy,
                    detail: None,
                });
            }
        }
        Err(SyncError::Unreachable(error)) => {
            tracing::warn!(table = %run.table, error = %error, "lake catalog unreachable");
        }
        Err(SyncError::Stopped(DbStop::Postgres(error))) => {
            tracing::warn!(table = %run.table, error = %error, "a sync lost the database");
            state.not_before = now + RETRY_PAUSE;
        }
        Err(SyncError::Stopped(stopped)) => return Err(stopped),
        // The run is finished already, so nothing of it is stored.
        Err(SyncError::Canceled) => {}
    }
    Ok(())
}

/// What one attempt reads of each table, fixed for the attempt (SA-L9). `None` is a view of
/// another pipeline that never refreshed.
type Pins = BTreeMap<String, Option<LoadedTable>>;

/// The claimed run in hand. The three lists are in refresh order.
struct Running {
    attempt: Attempt,
    ctx: RunContext,
    declared: Vec<MaterializedView>,
    /// `None` for a query that does not compile.
    plans: Vec<Option<QueryPlan>>,
    views: Vec<ViewState>,
    pins: Pins,
    /// When the current try started.
    tried_at: Instant,
}

impl Running {
    fn new(claimed: &ClaimedPipeline, pipeline: &PipelineWork, pins: Pins) -> Self {
        let ctx = RunContext {
            run_id: claimed.attempt.run_id,
            time: TimestampUs::new(claimed.time).unwrap_or(TimestampUs::EPOCH),
            previous_time: TimestampUs::EPOCH,
        };
        let mut plans = plans(&pipeline.views, &ctx);
        let reads = reads(&plans);
        let nodes = nodes(&pipeline.views, &reads);
        // Apply refuses a cycle. Here one would leave its views without a ready input.
        let order = order_views(&nodes).unwrap_or_else(|_| (0..nodes.len()).collect());
        let place: HashMap<&str, usize> = order
            .iter()
            .enumerate()
            .map(|(place, &at)| (pipeline.views[at].name.as_str(), place))
            .collect();
        let now = Instant::now();
        let views = order
            .iter()
            .map(|&at| {
                let view = &pipeline.views[at].name;
                let syncs: Vec<SyncState> = pipeline
                    .fed
                    .iter()
                    .filter(|fed| fed.view == *view)
                    .map(|fed| SyncState {
                        fed: fed.clone(),
                        not_before: now,
                        busy_since: None,
                    })
                    .collect();
                ViewState {
                    run: ViewRun {
                        view: view.clone(),
                        status: ViewStatus::Pending,
                        tries: 0,
                        rows: None,
                        error: None,
                        syncs: syncs
                            .iter()
                            .map(|state| SyncRun {
                                table: state.fed.label.clone(),
                                status: ViewStatus::Pending,
                                tries: 0,
                                rows: None,
                                error: None,
                            })
                            .collect(),
                    },
                    inputs: reads[at]
                        .iter()
                        .filter_map(|read| place.get(read.as_str()).copied())
                        .collect(),
                    not_before: now,
                    syncs,
                    took: Duration::ZERO,
                    billed: false,
                }
            })
            .collect();
        Self {
            attempt: claimed.attempt,
            ctx,
            declared: order.iter().map(|&at| pipeline.views[at].clone()).collect(),
            plans: order.iter().map(|&at| plans[at].take()).collect(),
            views,
            pins,
            tried_at: now,
        }
    }

    fn records(&self) -> Vec<ViewRun> {
        self.views.iter().map(|view| view.run.clone()).collect()
    }
}

fn plans(views: &[MaterializedView], ctx: &RunContext) -> Vec<Option<QueryPlan>> {
    views
        .iter()
        .map(|view| compile(&view.name, &view.query, ctx).ok())
        .collect()
}

/// The relations each plan reads. They do not depend on the run's values.
fn reads(plans: &[Option<QueryPlan>]) -> Vec<BTreeSet<String>> {
    plans
        .iter()
        .map(|plan| {
            plan.iter()
                .flat_map(|plan| plan.relations.iter().cloned())
                .collect()
        })
        .collect()
}

fn nodes<'a>(views: &'a [MaterializedView], reads: &'a [BTreeSet<String>]) -> Vec<Reads<'a>> {
    views
        .iter()
        .zip(reads)
        .map(|(view, reads)| Reads {
            name: &view.name,
            reads,
        })
        .collect()
}

/// The context that compiles a query to find what it reads.
fn any_run() -> RunContext {
    RunContext {
        run_id: Uuid::nil(),
        time: TimestampUs::EPOCH,
        previous_time: TimestampUs::EPOCH,
    }
}

/// Where each pipeline stands in the order of what reads what (SA15).
fn ranks(pipelines: &[PipelineWork]) -> HashMap<String, usize> {
    let reads: Vec<_> = pipelines
        .iter()
        .map(|p| reads(&plans(&p.views, &any_run())))
        .collect();
    let nodes: Vec<_> = pipelines
        .iter()
        .zip(&reads)
        .map(|(p, reads)| nodes(&p.views, reads))
        .collect();
    let named: Vec<(&str, &[Reads<'_>])> = pipelines
        .iter()
        .zip(&nodes)
        .map(|(p, nodes)| (p.name.as_str(), nodes.as_slice()))
        .collect();
    order_pipelines(&named)
        .into_iter()
        .enumerate()
        .map(|(rank, at)| (pipelines[at].name.clone(), rank))
        .collect()
}

/// The check of E6, just before a commit: the run, the document and the task's claim. It also
/// stores the view results.
fn check_commit(
    db: Arc<Mutex<OrgDb>>,
    attempt: Attempt,
    records: Arc<Vec<ViewRun>>,
) -> BoxFuture<'static, Result<bool, DbStop>> {
    Box::pin(async move {
        db.lock()
            .await
            .transaction(Hold::TaskAndDocument, async |session| {
                schedule::record_views(session, &attempt, &records).await
            })
            .await
    })
}

fn source_failure(code: RunErrorCode) -> ViewError {
    ViewError::Failed(RunError { code, detail: None })
}

/// A query that did not plan. The message can quote a row, so only the class is kept.
fn plan_failure(error: BatchError) -> ViewError {
    ViewError::Failed(match error {
        BatchError::Plan(error) | BatchError::Exec(error) => query_error(&error),
        _ => RunError {
            code: RunErrorCode::ViewFailed,
            detail: None,
        },
    })
}

/// The log code of a failed try.
fn log_code(error: &RunError) -> ErrorCode {
    match error.code {
        RunErrorCode::SourceEmpty | RunErrorCode::SnapshotExpired => ErrorCode::SourceFailed,
        // Only a refusal of the declared columns carries a text.
        RunErrorCode::ViewFailed if error.detail.is_some() => ErrorCode::InvalidDefinition,
        _ => ErrorCode::Internal,
    }
}

/// Works on due pipeline runs until `stop`. A run in hand is then given back.
pub(crate) async fn run_refresh_lane(
    mut lane: RefreshLane,
    stop: CancellationToken,
) -> Result<(), TaskError> {
    let ranks = ranks(&lane.pipelines);
    // Runs that wait for a table, and until when.
    let mut waiting = HashMap::new();
    while !stop.is_cancelled() {
        let pause = match lane.turn(&ranks, &mut waiting, &stop).await {
            Ok(true) => continue,
            Ok(false) => POLL,
            Err(stopped) => {
                let Some(error) = stopped.settle(&stop).await? else {
                    break;
                };
                tracing::warn!(error = %error, "refresh lane; trying again");
                RETRY_PAUSE
            }
        };
        tokio::select! {
            () = stop.cancelled() => {}
            () = sleep(pause) => {}
        }
    }
    Ok(())
}

impl RefreshLane {
    /// Takes the oldest due run whose tables can be read, and finishes it. `false`: none.
    async fn turn(
        &mut self,
        ranks: &HashMap<String, usize>,
        waiting: &mut HashMap<Uuid, Instant>,
        stop: &CancellationToken,
    ) -> Result<bool, DbStop> {
        let mut due = self
            .db
            .lock()
            .await
            .transaction(Hold::TaskAndDocument, async |session| {
                schedule::due_pipelines(session).await
            })
            .await?;
        due.sort_by_key(|run| (run.due_at, ranks.get(&run.name).copied()));
        waiting.retain(|_, until| *until > Instant::now());
        for run in due {
            let at = self.pipelines.iter().position(|p| p.name == run.name);
            let Some(at) = at.filter(|_| !waiting.contains_key(&run.run_id)) else {
                continue;
            };
            let loaded = tokio::select! {
                () = stop.cancelled() => return Ok(false),
                loaded = self.load(&self.pipelines[at]) => loaded,
            };
            match loaded {
                Ok(pins) => {
                    self.claim_and_refresh(run.run_id, at, pins, stop).await?;
                    return Ok(true);
                }
                // No attempt is used: the run stays `pending` (SA15).
                Err(table) => {
                    self.wait_for(&run.name, table).await?;
                    waiting.insert(run.run_id, Instant::now() + TRY_PAUSE);
                }
            }
        }
        Ok(false)
    }

    /// Loads every table the run pins or watches. `Err` names the first one that cannot be read
    /// yet.
    async fn load(&self, pipeline: &PipelineWork) -> Result<Pins, String> {
        let own: BTreeSet<&str> = pipeline.views.iter().map(|v| v.name.as_str()).collect();
        let mut labels: BTreeSet<String> = pipeline.watches.iter().cloned().collect();
        labels.extend(
            reads(&plans(&pipeline.views, &any_run()))
                .into_iter()
                .flatten()
                .filter(|read| !own.contains(read.as_str())),
        );
        let mut pins = Pins::new();
        for label in labels {
            let pin = match self.sources.load(&label).await {
                Ok(table) => Some(table),
                // Waiting could block two pipelines that read each other, so it fails instead.
                Err(SourceError::Empty) => None,
                Err(error) => {
                    tracing::debug!(table = %label, error = %error, "a run waits for a table");
                    return Err(label);
                }
            };
            pins.insert(label, pin);
        }
        Ok(pins)
    }

    /// Names the table in the slot, so the org state can show it.
    async fn wait_for(&mut self, pipeline: &str, table: String) -> Result<(), DbStop> {
        let key = SlotKey::Pipeline(pipeline.to_owned());
        self.db
            .lock()
            .await
            .transaction(Hold::TaskAndDocument, async |session| {
                let Some(mut slot) = schedule::lock_slot(session, &key).await? else {
                    return Ok(());
                };
                slot.waiting_for = Some(table);
                schedule::put_slot(session, &slot).await
            })
            .await
    }

    async fn claim_and_refresh(
        &mut self,
        run_id: Uuid,
        at: usize,
        pins: Pins,
        stop: &CancellationToken,
    ) -> Result<(), DbStop> {
        let positions: BTreeMap<String, String> = pins
            .iter()
            .filter_map(|(label, pin)| Some((label.clone(), pin.as_ref()?.position())))
            .collect();
        let claim = self
            .db
            .lock()
            .await
            .transaction(Hold::TaskAndDocument, async |session| {
                schedule::claim_pipeline(session, run_id, &positions).await
            })
            .await?;
        let PipelineClaim::Claimed(claimed) = claim else {
            return Ok(());
        };
        let mut run = Running::new(&claimed, &self.pipelines[at], pins);
        let refreshed = tokio::select! {
            biased;
            () = stop.cancelled() => None,
            refreshed = self.refresh(&mut run) => Some(refreshed),
        };
        match refreshed {
            Some(Ok(Some(end))) => self.finish(&run, end, stop).await,
            // Canceled: the row is finished already.
            Some(Ok(None)) => Ok(()),
            Some(Err(DbStop::DocumentMoved)) => {
                self.finish(&run, AttemptEnd::GivenBack, stop).await?;
                Err(DbStop::DocumentMoved)
            }
            Some(Err(stopped)) => Err(stopped),
            None => {
                // The try in hand was dropped. It gets its log entry, as every try does.
                for view in 0..run.views.len() {
                    if run.views[view].run.status == ViewStatus::Running {
                        run.views[view].run.status = ViewStatus::Pending;
                        self.log(&run, view, Outcome::Failed(ErrorCode::OutcomeUnknown));
                    }
                    for sync in &mut run.views[view].run.syncs {
                        if sync.status == ViewStatus::Running {
                            sync.status = ViewStatus::Pending;
                        }
                    }
                }
                self.finish(&run, AttemptEnd::GivenBack, stop).await
            }
        }
    }

    /// Follows [`next_step`] until no view and no sync is left. `None`: the run was canceled.
    async fn refresh(&mut self, run: &mut Running) -> Result<Option<AttemptEnd>, DbStop> {
        loop {
            let owned = match next_step(&mut run.views, Instant::now()) {
                Step::Finish(end) => return Ok(Some(end)),
                Step::WaitUntil(wake) => {
                    sleep_until(wake).await;
                    true
                }
                Step::Refresh(at) => self.try_view(run, at).await?,
                Step::Sync { view, table } => self.try_sync(run, view, table).await?,
            };
            if !owned {
                // No attempt follows, so a view that committed is billed now.
                for view in &mut run.views {
                    self.bill(run.attempt.run_id, view);
                }
                return Ok(None);
            }
        }
    }

    /// Sends the one billed event of a view that succeeded, once.
    fn bill(&self, run_id: Uuid, view: &mut ViewState) {
        if view.run.status == ViewStatus::Success && !std::mem::replace(&mut view.billed, true) {
            (self.billed)(Refreshed {
                event_id: view_refresh_id(run_id, &view.run.view),
                took: view.took,
            });
        }
    }

    /// Bills the view when no sync of it is left.
    fn bill_ended(&self, run_id: Uuid, view: &mut ViewState) {
        let left = |sync: &SyncRun| sync.status == ViewStatus::Pending;
        if !view.run.syncs.iter().any(left) {
            self.bill(run_id, view);
        }
    }

    /// Shows the results while the run goes on; the end of the run stores them again. `false`:
    /// the run is no longer this attempt's.
    async fn record(&mut self, run: &Running) -> Result<bool, DbStop> {
        let (attempt, records) = (run.attempt, run.records());
        let recorded = self
            .db
            .lock()
            .await
            .transaction(Hold::TaskAndDocument, async |session| {
                schedule::record_views(session, &attempt, &records).await
            })
            .await;
        match recorded {
            Err(DbStop::Postgres(error)) => {
                tracing::warn!(error = %error, "view results were not stored");
                Ok(true)
            }
            other => other,
        }
    }

    /// One try of the sync at `table` of the view at `at`, and what it leaves. `false`:
    /// canceled.
    async fn try_sync(
        &mut self,
        run: &mut Running,
        at: usize,
        table: usize,
    ) -> Result<bool, DbStop> {
        run.views[at].run.syncs[table].status = ViewStatus::Running;
        let recorded = self.record(run).await;
        if !matches!(recorded, Ok(true)) {
            run.views[at].run.syncs[table].status = ViewStatus::Pending;
            return recorded;
        }
        let started = Instant::now();
        let synced = self.sync_view(run, at, table).await;
        let view = &mut run.views[at];
        view.took += started.elapsed();
        if matches!(synced, Err(SyncError::Canceled)) {
            return Ok(false);
        }
        let record = &mut view.run.syncs[table];
        settle_sync(record, &mut view.syncs[table], synced, Instant::now())?;
        self.bill_ended(run.attempt.run_id, view);
        self.record(run).await
    }

    /// Syncs one table to the rows that this run committed to its view.
    async fn sync_view(
        &mut self,
        run: &Running,
        at: usize,
        table: usize,
    ) -> Result<u64, SyncError> {
        let fed = &run.views[at].syncs[table].fed;
        let view = self
            .sources
            .load(&fed.view)
            .await
            .map_err(|error| match error {
                SourceError::Unreachable(error) => SyncError::Unreachable(error),
                SourceError::NotReady | SourceError::Empty => SyncError::Failed(RunError {
                    code: RunErrorCode::SourceEmpty,
                    detail: None,
                }),
            })?;
        let mut db = self.db.lock().await;
        let pool = self.runtime.memory_pool();
        sync(&mut db, &view, &fed.shape, &run.attempt, pool).await
    }

    /// One try of the view at `at`, its log entry, and what it leaves. `false`: canceled.
    async fn try_view(&mut self, run: &mut Running, at: usize) -> Result<bool, DbStop> {
        run.views[at].run.status = ViewStatus::Running;
        run.tried_at = Instant::now();
        let refreshed = self.refresh_view(run, at).await;
        let took = run.tried_at.elapsed();
        let failure = match refreshed {
            Err(ViewError::Failed(mut error)) => {
                if self.snapshot_expired(run, at).await {
                    error.code = RunErrorCode::SnapshotExpired;
                }
                Err(ViewError::Failed(error))
            }
            other => other,
        };
        let mut pause = TRY_PAUSE;
        let mut stopped = None;
        let view = &mut run.views[at];
        view.run.status = ViewStatus::Pending;
        let outcome = match failure {
            Ok(rows) => {
                view.run.status = ViewStatus::Success;
                view.run.tries += 1;
                view.run.rows = Some(rows);
                view.run.error = None;
                view.took = took;
                self.bill_ended(run.attempt.run_id, view);
                Outcome::Ok
            }
            Err(ViewError::Canceled) => {
                self.log(run, at, Outcome::Failed(ErrorCode::Conflict));
                return Ok(false);
            }
            // Not counted, so an outage fails no view (SA5).
            Err(ViewError::Unreachable(error)) => {
                tracing::warn!(view = %view.run.view, error = %error, "lake catalog unreachable");
                Outcome::Failed(ErrorCode::Unavailable)
            }
            Err(ViewError::Failed(error)) => {
                tracing::warn!(view = %view.run.view, code = error.code.as_str(), "a view failed");
                view.run.tries += 1;
                if view.run.tries >= MAX_TRIES {
                    view.run.status = ViewStatus::Failed;
                }
                let code = log_code(&error);
                view.run.error = Some(error);
                Outcome::Failed(code)
            }
            Err(ViewError::Stopped(DbStop::Postgres(error))) => {
                tracing::warn!(error = %error, "a view's commit was not checked");
                pause = RETRY_PAUSE;
                Outcome::Failed(ErrorCode::Unavailable)
            }
            Err(ViewError::Stopped(other)) => {
                stopped = Some(other);
                Outcome::Failed(ErrorCode::Conflict)
            }
        };
        view.not_before = Instant::now() + pause;
        self.log(run, at, outcome);
        if let Some(stopped) = stopped {
            return Err(stopped);
        }
        self.record(run).await
    }

    /// Runs the view's query over the pinned tables and replaces its rows.
    async fn refresh_view(&mut self, run: &mut Running, at: usize) -> Result<u64, ViewError> {
        let records = run.records();
        let Some(plan) = &run.plans[at] else {
            return Err(source_failure(RunErrorCode::ViewFailed));
        };
        let session = BatchSession::build(&self.runtime, &run.ctx).map_err(plan_failure)?;
        for label in &plan.relations {
            if !run.pins.contains_key(label) {
                // A view of this pipeline, read at the snapshot that this run committed.
                let table = self
                    .sources
                    .load(label)
                    .await
                    .map_err(|error| match error {
                        SourceError::Unreachable(error) => ViewError::Unreachable(error),
                        SourceError::NotReady | SourceError::Empty => {
                            source_failure(RunErrorCode::SourceEmpty)
                        }
                    })?;
                run.pins.insert(label.clone(), Some(table));
            }
            let Some(Some(pinned)) = run.pins.get(label) else {
                return Err(source_failure(RunErrorCode::SourceEmpty));
            };
            session
                .register_lake(
                    label,
                    pinned.table.clone(),
                    pinned.snapshot_id,
                    &pinned.columns,
                )
                .map_err(plan_failure)?;
        }
        let rows = run_view(&session, plan).await.map_err(plan_failure)?;
        let (db, records, attempt) = (Arc::clone(&self.db), Arc::new(records), run.attempt);
        let may_commit = move || check_commit(Arc::clone(&db), attempt, Arc::clone(&records));
        self.writer
            .replace(&run.declared[at], attempt.run_id, rows, may_commit)
            .await
    }

    /// Whether a snapshot that the failed try read is gone: the run outlived it (A-SA8k).
    async fn snapshot_expired(&self, run: &Running, at: usize) -> bool {
        for label in run.plans[at].iter().flat_map(|plan| &plan.relations) {
            if let Some(Some(pinned)) = run.pins.get(label)
                && let Some(snapshot) = pinned.snapshot_id
                && let Ok(now) = self.sources.load(label).await
                && now.table.metadata().snapshot_by_id(snapshot).is_none()
            {
                return true;
            }
        }
        false
    }

    /// Stores the view results and ends the attempt in one transaction, and tries until Postgres
    /// takes it, so a lost connection uses no attempt.
    async fn finish(
        &mut self,
        run: &Running,
        end: AttemptEnd,
        stop: &CancellationToken,
    ) -> Result<(), DbStop> {
        let (attempt, records) = (run.attempt, run.records());
        loop {
            let ended: Result<(), DbStop> = self
                .db
                .lock()
                .await
                .transaction(Hold::Task, async |session| {
                    // A canceled run takes neither.
                    if schedule::record_views(session, &attempt, &records).await? {
                        schedule::end_attempt(session, &attempt, &end).await?;
                    }
                    Ok::<_, WriteError>(())
                })
                .await;
            match ended {
                Err(DbStop::Postgres(error)) if !stop.is_cancelled() => {
                    tracing::warn!(error = %error, "a run's end was not stored; trying again");
                }
                other => return other,
            }
            tokio::select! {
                () = stop.cancelled() => {}
                () = sleep(RETRY_PAUSE) => {}
            }
        }
    }

    fn log(&self, run: &Running, at: usize, outcome: Outcome) {
        let view = &run.views[at].run;
        let (Some(run_log), Some(name)) = (&self.run_log, Name::new(&view.view)) else {
            return;
        };
        run_log.record(
            &self.org,
            Entry {
                kind: EntryKind::View,
                name,
                step: None,
                outcome,
                duration: run.tried_at.elapsed(),
                rows: view.rows,
                run_id: RunId::new(&run.attempt.run_id.to_string()),
                caller: None,
                origin: Origin::default(),
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use async_trait::async_trait;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use stair_bridge::provision::{ColumnDdl, OrgRoles, render_meta, render_operational_relation};
    use stair_bridge::schedule::{NewRun, RunCause, RunKind, Slot};
    use stair_bridge::synced::{self, GiveBack, LockFor, Owner};
    use stair_bridge::{PgConfig, PgSchema, PgSession, SecretSource, SslMode};
    use stair_org::{ColumnType, IcebergName, OrgLogin, SourceTable, SyncTarget, SyncedTable};
    use stair_runlog::{Flusher, LogSink, Stamped, StoreError};
    use tokio::task::JoinHandle;

    use super::*;
    use crate::batch::org_db::{Login, TaskClaim};
    use crate::batch::sources::LakeSources;
    use crate::batch::triggers::{Trigger, When, check, fire, run_triggers};
    use crate::batch::view::testing::{Lake, NAMESPACE, stream, view};
    use crate::batch::{WRITER_SCHEMA, now_us};
    use crate::control_fake::FakeControl;
    use crate::membership::Controller;
    use crate::serve::catalog::namespace_of;
    use crate::sink::lake::OrgDbEndpoint;

    const DOCUMENT: &str = "doc-1";

    #[derive(Default)]
    struct Stored(Mutex<Vec<Stamped>>);

    #[async_trait]
    impl LogSink for Stored {
        async fn store(&self, _org: &str, batch: Vec<Stamped>) -> Result<(), StoreError> {
            self.0.lock().expect("entries").extend(batch);
            Ok(())
        }
    }

    /// A view of one `bigint` column `n`.
    fn query(name: &str, sql: &str) -> MaterializedView {
        view(name, &[("n", ColumnType::Bigint, true)], sql)
    }

    fn total() -> MaterializedView {
        query("total", "select sum(n) as n from clicks")
    }

    fn pipeline(name: &str, views: Vec<MaterializedView>) -> PipelineWork {
        PipelineWork {
            name: name.to_owned(),
            watches: Vec::new(),
            views,
            fed: Vec::new(),
        }
    }

    /// Passes the lane's pause before another try.
    async fn skip_a_minute() {
        tokio::time::pause();
        tokio::time::advance(TRY_PAUSE + Duration::from_secs(1)).await;
        tokio::time::resume();
    }

    /// An org database with the run and slot tables and the writer role, on the server of
    /// `SERVING_POSTGRES_URL`, and a lake on the local disk.
    struct Fixture {
        url: String,
        admin: PgSession,
        database: String,
        writer: String,
        api: String,
        endpoint: OrgDbEndpoint,
        fake: FakeControl,
        lake: Lake,
        stored: Arc<Stored>,
        run_log: RunLog,
        flusher: Flusher,
        billed: Arc<Mutex<Vec<Refreshed>>>,
    }

    impl Fixture {
        async fn new(label: &str) -> Self {
            static N: AtomicU64 = AtomicU64::new(0);
            let url = std::env::var("SERVING_POSTGRES_URL").expect("needs SERVING_POSTGRES_URL");
            let n = N.fetch_add(1, Ordering::SeqCst);
            let database = namespace_of(&format!("{label}_{}_{n}", std::process::id()));
            let (writer, api) = (
                format!("{database}_writer"),
                format!("{database}_table_api"),
            );
            let server_config = PgConfig::from_url(&url).expect("url");
            let owner = server_config.user.clone();
            let endpoint = OrgDbEndpoint {
                host: server_config.host.clone(),
                port: server_config.port,
                ssl_mode: server_config.ssl_mode,
            };
            let mut server = server_config.connect().await.expect("server");
            for sql in [
                format!("CREATE DATABASE {database}"),
                // The fake controller serves `pw-{role}` as a role's password.
                format!("CREATE ROLE {writer} LOGIN PASSWORD 'pw-{writer}'"),
                format!("CREATE ROLE {api} NOLOGIN"),
            ] {
                server.execute(&sql).await.expect(&sql);
            }
            server.close().await;
            let mut config = PgConfig::from_url(&url).expect("url");
            config.database.clone_from(&database);
            let mut admin = config.connect().await.expect("admin");
            admin
                .ensure_table_api_request()
                .await
                .expect("request table");
            let roles = OrgRoles {
                owner,
                writer: writer.clone(),
                table_api: api.clone(),
            };
            for statement in render_meta(&roles).expect("meta DDL") {
                admin.execute(statement.sql()).await.expect("DDL");
            }
            for sql in [
                format!("GRANT CONNECT ON DATABASE {database} TO {writer}"),
                format!("GRANT USAGE ON SCHEMA stair_meta TO {writer}"),
            ] {
                admin.execute(&sql).await.expect(&sql);
            }
            let stored = Arc::new(Stored::default());
            let (run_log, flusher) = RunLog::new(Arc::clone(&stored) as Arc<dyn LogSink>);
            let mut fixture = Self {
                url,
                admin,
                lake: Lake::new(&database).await,
                database,
                writer,
                api,
                endpoint,
                fake: FakeControl::default(),
                stored,
                run_log,
                flusher,
                billed: Arc::default(),
            };
            fixture.document(DOCUMENT).await;
            fixture
        }

        async fn login(&self) -> Login {
            self.login_at(self.endpoint.clone()).await
        }

        async fn login_at(&self, endpoint: OrgDbEndpoint) -> Login {
            let named = OrgLogin {
                user: self.writer.clone(),
                secret: format!("pg-{}", self.writer),
            };
            Login::new(
                &named,
                &self.database,
                PgSchema::new(WRITER_SCHEMA).expect("schema"),
                endpoint,
                self.fake.client().await,
                SecretSource::from_env(),
            )
            .expect("login")
        }

        async fn org_db(&self) -> OrgDb {
            let writer = self.login().await;
            let claim = TaskClaim::take(&writer).await.expect("claim");
            OrgDb::new(writer, Arc::new(claim), DOCUMENT.into())
        }

        /// `clicks` and `orders` are Lake tables; every other label is a view of its own name.
        fn sources(&self, views: &[&str]) -> Arc<LakeSources> {
            let name = |table: &str| IcebergName {
                namespace: NAMESPACE.to_owned(),
                table: table.to_owned(),
            };
            let mut sources: BTreeMap<String, SourceTable> = ["clicks", "orders"]
                .into_iter()
                .map(|label| {
                    let table = SourceTable::Analytical {
                        table: name(&format!("t_{label}")),
                        columns: vec![(1, "n".to_owned())],
                    };
                    (label.to_owned(), table)
                })
                .collect();
            for view in views {
                let table = SourceTable::View { table: name(view) };
                sources.insert((*view).to_owned(), table);
            }
            let sources = LakeSources::new(
                "acme".to_owned(),
                sources,
                SecretSource::from_env(),
                None::<Controller>,
            );
            Arc::new(sources.connected(self.lake.reader.clone()))
        }

        /// The lane over `pipelines`, with each pipeline's slot, started. Spawning it proves
        /// that the task's `run` can hold it.
        async fn start(
            &mut self,
            pipelines: Vec<PipelineWork>,
        ) -> (CancellationToken, JoinHandle<Result<(), TaskError>>) {
            for work in &pipelines {
                self.slot(&work.name).await;
            }
            let views: Vec<&str> = pipelines
                .iter()
                .flat_map(|p| p.views.iter().map(|v| v.name.as_str()))
                .chain(["elsewhere"])
                .collect();
            let billed = Arc::clone(&self.billed);
            let writer = self.lake.writer(&views);
            let sources = self.sources(&views);
            let lane = RefreshLane {
                db: Arc::new(tokio::sync::Mutex::new(self.org_db().await)),
                org: "acme".to_owned(),
                sources,
                writer: Arc::new(writer),
                runtime: Arc::new(BatchRuntime::new(64 << 20)),
                run_log: Some(self.run_log.clone()),
                billed: Box::new(move |refreshed| {
                    billed.lock().expect("billed").push(refreshed);
                }),
                pipelines,
            };
            let stop = CancellationToken::new();
            let running = tokio::spawn(run_refresh_lane(lane, stop.clone()));
            (stop, running)
        }

        async fn put_slot(&mut self, slot: Slot) {
            self.admin.begin().await.expect("begin");
            schedule::put_slot(&mut self.admin, &slot)
                .await
                .expect("slot");
            self.admin.commit().await.expect("commit");
        }

        async fn document(&mut self, fingerprint: &str) {
            let slot = empty_slot(SlotKey::Document, fingerprint);
            self.put_slot(slot).await;
        }

        async fn slot(&mut self, pipeline: &str) {
            let key = SlotKey::Pipeline(pipeline.to_owned());
            self.put_slot(empty_slot(key, "{}")).await;
        }

        /// A pending run of `pipeline`, as an apply leaves it.
        async fn pending(&mut self, pipeline: &str) {
            let run = NewRun {
                kind: RunKind::Pipeline,
                name: pipeline.to_owned(),
                args: None,
                cause: RunCause::Deploy,
                due_at: now_us(),
            };
            self.admin.begin().await.expect("begin");
            assert!(
                schedule::start_run(&mut self.admin, &run)
                    .await
                    .expect("run")
            );
            self.admin.commit().await.expect("commit");
        }

        async fn run_id(&mut self) -> Uuid {
            self.admin.begin().await.expect("begin");
            let runs = schedule::runs(
                &mut self.admin,
                &schedule::RunFilter {
                    limit: 1,
                    ..Default::default()
                },
            )
            .await
            .expect("runs");
            self.admin.commit().await.expect("commit");
            runs[0].run_id
        }

        async fn count(&mut self, from_where: &str) -> i64 {
            let sql = format!("SELECT count(*) FROM {from_where}");
            self.admin.query_i64(&sql).await.expect(&sql)
        }

        async fn wait_for(&mut self, from_where: &str, rows: i64) {
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            while self.count(from_where).await != rows {
                assert!(
                    std::time::Instant::now() < deadline,
                    "not {rows} rows of {from_where}"
                );
                sleep(Duration::from_millis(50)).await;
            }
        }

        /// The one run whose views hold all of `view`, a JSON object.
        async fn wait_for_view(&mut self, view: &str) {
            let run = format!("stair_meta.run WHERE views @> '[{view}]'");
            self.wait_for(&run, 1).await;
        }

        fn billed(&self) -> Vec<Uuid> {
            let billed = self.billed.lock().expect("billed");
            billed.iter().map(|refreshed| refreshed.event_id).collect()
        }

        /// Every log entry, as `(view, outcome, rows)`.
        async fn logged(&mut self) -> Vec<(String, Outcome, Option<u64>)> {
            let (run_log, flusher) = RunLog::new(Arc::clone(&self.stored) as Arc<dyn LogSink>);
            let flusher = std::mem::replace(&mut self.flusher, flusher);
            self.run_log = run_log;
            flusher.run(std::future::ready(())).await;
            let entries = self.stored.0.lock().expect("entries");
            entries
                .iter()
                .map(|stamped| {
                    let entry = &stamped.entry;
                    assert_eq!(entry.kind, EntryKind::View);
                    (entry.name.as_str().to_owned(), entry.outcome, entry.rows)
                })
                .collect()
        }

        /// The relation of `fed` and its store, `live`, as an apply leaves them.
        async fn synced_table(&mut self, fed: &FedTable) {
            let shape = &fed.shape;
            let owner = PgConfig::from_url(&self.url).expect("url").user;
            let roles = OrgRoles {
                owner,
                writer: self.writer.clone(),
                table_api: self.api.clone(),
            };
            let columns: Vec<ColumnDdl> = shape
                .columns
                .iter()
                .map(|column| ColumnDdl {
                    name: column.name.clone(),
                    ty: column.ty,
                    nullable: column.owner != Owner::Key,
                })
                .collect();
            let key: Vec<_> = shape
                .columns
                .iter()
                .filter(|column| column.owner == Owner::Key)
                .map(|column| column.name.clone())
                .collect();
            let relation = render_operational_relation(&shape.relation, &columns, &key, &roles)
                .expect("relation");
            for statement in relation {
                self.admin
                    .execute_statement(&statement)
                    .await
                    .expect("relation");
            }
            self.admin.begin().await.expect("begin");
            synced::prepare(&mut self.admin, shape, &roles)
                .await
                .expect("prepare");
            self.admin.commit().await.expect("commit");
            while synced::mark_batch(&mut self.admin, shape)
                .await
                .expect("mark")
            {}
            self.admin.begin().await.expect("begin");
            synced::go_live(&mut self.admin, shape).await.expect("live");
            self.admin.commit().await.expect("commit");
        }

        /// The rows of the synced table of [`scores`].
        async fn scores(&mut self) -> Vec<String> {
            let sql = "SELECT id, amount, label, note FROM public.scores ORDER BY id";
            let rows = self.admin.query_rows_text(sql).await.expect(sql);
            rows.into_iter()
                .map(|cells| {
                    let cells: Vec<_> = cells.into_iter().map(Option::unwrap_or_default).collect();
                    cells.join("|")
                })
                .collect()
        }

        /// A session beside `admin`, on the org database.
        async fn session(&self) -> PgSession {
            let mut config = PgConfig::from_url(&self.url).expect("url");
            config.database.clone_from(&self.database);
            config.connect().await.expect("session")
        }

        async fn finish(self) {
            let Self {
                url,
                admin,
                database,
                writer,
                api,
                ..
            } = self;
            admin.close().await;
            let mut server = PgConfig::from_url(&url)
                .expect("url")
                .connect()
                .await
                .expect("server");
            for sql in [
                format!("DROP DATABASE {database} WITH (FORCE)"),
                format!("DROP ROLE {writer}"),
                format!("DROP ROLE {api}"),
            ] {
                server.execute(&sql).await.expect(&sql);
            }
            server.close().await;
        }
    }

    fn empty_slot(key: SlotKey, declaration: &str) -> Slot {
        Slot {
            key,
            declaration: declaration.to_owned(),
            last_slot: None,
            skipped: 0,
            positions: BTreeMap::new(),
            waiting_for: None,
        }
    }

    async fn stop(token: CancellationToken, running: JoinHandle<Result<(), TaskError>>) {
        token.cancel();
        running.await.expect("join").expect("the lane ends cleanly");
    }

    /// `public.scores`: the key `id`, `amount` and `label` from the view `scores_view`, and the
    /// app's `note`.
    fn scores() -> FedTable {
        let names = |names: &[&str]| names.iter().map(|&name| name.to_owned()).collect();
        let synced = SyncedTable {
            table: "scores".to_owned(),
            view: "scores_view".to_owned(),
            key: names(&["id"]),
            refreshed: names(&["id", "amount", "label"]),
            stopped: Vec::new(),
            own: names(&["note"]),
            move_edits: BTreeMap::new(),
        };
        let column = |id, name: &str, ty| (id, name.to_owned(), ty);
        let target = SyncTarget {
            table_id: [7; 16],
            schema: "public".to_owned(),
            relation: "scores".to_owned(),
            columns: vec![
                column(1, "id", ColumnType::Bigint),
                column(2, "amount", ColumnType::Bigint),
                column(3, "label", ColumnType::Text),
                column(4, "note", ColumnType::Text),
            ],
        };
        FedTable::new(&synced, &target).expect("a fed table")
    }

    fn scores_view(query: &str) -> MaterializedView {
        let columns = [
            ("id", ColumnType::Bigint, true),
            ("amount", ColumnType::Bigint, true),
            ("label", ColumnType::Text, true),
        ];
        view("scores_view", &columns, query)
    }

    /// The pipeline whose view fills [`scores`], and `counted`, which reads the same table.
    fn scoring(query_of_the_view: &str) -> PipelineWork {
        let views = vec![
            scores_view(query_of_the_view),
            query("counted", "select count(*) as n from clicks"),
        ];
        PipelineWork {
            fed: vec![scores()],
            ..pipeline("stats", views)
        }
    }

    const SCORES: &str = "select n as id, n * 10 as amount, 'x' as label from clicks";

    /// One claimed run and the sync of [`scores`] by itself, without the lane.
    struct Sync {
        fx: Fixture,
        db: OrgDb,
        claim: Arc<TaskClaim>,
        attempt: Attempt,
        fed: FedTable,
        pool: Arc<dyn MemoryPool>,
    }

    impl Sync {
        async fn new(label: &str) -> Self {
            let mut fx = Fixture::new(label).await;
            let fed = scores();
            fx.synced_table(&fed).await;
            fx.slot("stats").await;
            fx.pending("stats").await;
            let run_id = fx.run_id().await;
            let writer = fx.login().await;
            let claim = Arc::new(TaskClaim::take(&writer).await.expect("claim"));
            let db = OrgDb::new(writer, Arc::clone(&claim), DOCUMENT.into());
            fx.admin.begin().await.expect("begin");
            let claimed = schedule::claim_pipeline(&mut fx.admin, run_id, &BTreeMap::new())
                .await
                .expect("claim");
            fx.admin.commit().await.expect("commit");
            let PipelineClaim::Claimed(claimed) = claimed else {
                panic!("{claimed:?}");
            };
            Self {
                fx,
                db,
                claim,
                attempt: claimed.attempt,
                fed,
                pool: Arc::new(GreedyMemoryPool::new(64 << 20)),
            }
        }

        /// Commits `rows` to the view, and pins the snapshot.
        async fn view(&self, rows: &[Scored]) -> LoadedTable {
            let arrays: Vec<ArrayRef> = vec![
                Arc::new(rows.iter().map(|row| row.0).collect::<Int64Array>()),
                Arc::new(rows.iter().map(|row| Some(row.1)).collect::<Int64Array>()),
                Arc::new(rows.iter().map(|row| Some(row.2)).collect::<StringArray>()),
            ];
            let fields: Vec<_> = ["id", "amount", "label"]
                .iter()
                .zip(&arrays)
                .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
                .collect();
            let batch =
                RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("a batch");
            self.fx
                .lake
                .writer(&["scores_view"])
                .replace(
                    &scores_view("select 1"),
                    Uuid::new_v4(),
                    stream(vec![batch]),
                    async || Ok(true),
                )
                .await
                .expect("commit");
            let sources = self.fx.sources(&["scores_view"]);
            sources.load("scores_view").await.expect("the view")
        }

        async fn sync(&mut self, view: &LoadedTable) -> Result<u64, SyncError> {
            sync(
                &mut self.db,
                view,
                &self.fed.shape,
                &self.attempt,
                &self.pool,
            )
            .await
        }

        async fn applied(&mut self) -> Option<i64> {
            synced::applied_snapshot(&mut self.fx.admin, self.fed.shape.table_id)
                .await
                .expect("applied")
        }

        /// Runs the sync of `view` up to the check of E3 step 5, where a transaction that holds
        /// the document row stops it; then `meanwhile` in that transaction.
        async fn sync_around(
            &mut self,
            view: &LoadedTable,
            meanwhile: impl AsyncFnOnce(&mut Fixture, &mut PgSession),
        ) -> Result<u64, SyncError> {
            let mut other = self.fx.session().await;
            other.begin().await.expect("begin");
            schedule::lock_document(&mut other).await.expect("lock");
            let waits = format!(
                "pg_stat_activity WHERE datname = current_database() \
                 AND usename = '{}' AND wait_event_type = 'Lock'",
                self.fx.writer
            );
            let Self {
                fx,
                db,
                attempt,
                fed,
                pool,
                ..
            } = self;
            let (synced, ()) = tokio::join!(sync(db, view, &fed.shape, attempt, pool), async {
                fx.wait_for(&waits, 1).await;
                meanwhile(fx, &mut other).await;
                other.commit().await.expect("commit");
            });
            other.close().await;
            synced
        }
    }

    /// One row of the view of [`scores`]: `id`, `amount` and `label`.
    type Scored = (Option<i64>, i64, &'static str);

    const FIRST: [Scored; 2] = [(Some(1), 10, "a"), (Some(2), 20, "b")];

    fn state(name: &str, inputs: &[usize], status: ViewStatus, not_before: Instant) -> ViewState {
        ViewState {
            run: ViewRun {
                view: name.to_owned(),
                status,
                tries: 0,
                rows: None,
                error: None,
                syncs: Vec::new(),
            },
            inputs: inputs.to_vec(),
            not_before,
            syncs: Vec::new(),
            took: Duration::ZERO,
            billed: false,
        }
    }

    /// `state` with one sync, of [`scores`], that may be tried at `not_before`.
    fn fed(mut state: ViewState, status: ViewStatus, not_before: Instant) -> ViewState {
        let fed = scores();
        state.run.syncs.push(SyncRun {
            table: fed.label.clone(),
            status,
            tries: 0,
            rows: None,
            error: None,
        });
        state.syncs.push(SyncState {
            fed,
            not_before,
            busy_since: None,
        });
        state
    }

    #[test]
    fn sync_step_comes_after_its_view_and_before_another_one() {
        let now = Instant::now();
        let later = now + TRY_PAUSE;
        let pending = ViewStatus::Pending;
        let success = ViewStatus::Success;
        let sync = Step::Sync { view: 0, table: 0 };

        let mut views = [
            fed(state("a", &[], pending, now), pending, now),
            state("b", &[], pending, now),
        ];
        assert_eq!(next_step(&mut views, now), Step::Refresh(0));
        views[0].run.status = success;
        assert_eq!(next_step(&mut views, now), sync);

        // In its pause the sync holds up no view, not even one that reads the source view.
        views[0].syncs[0].not_before = later;
        views[1].inputs = vec![0];
        assert_eq!(next_step(&mut views, now), Step::Refresh(1));
        views[1].run.status = success;
        assert_eq!(next_step(&mut views, now), Step::WaitUntil(later));
        assert_eq!(next_step(&mut views, later), sync);

        views[0].run.syncs[0].status = success;
        assert_eq!(
            next_step(&mut views, now),
            Step::Finish(AttemptEnd::Success)
        );
    }

    #[test]
    fn sync_step_is_skipped_with_its_view_and_fails_the_run_with_its_code() {
        let now = Instant::now();
        let failed = |code| Step::Finish(AttemptEnd::Failed(RunError { code, detail: None }));
        let pending = ViewStatus::Pending;

        let mut views = [
            fed(state("a", &[], ViewStatus::Failed, now), pending, now),
            fed(state("b", &[0], pending, now), pending, now),
        ];
        assert_eq!(next_step(&mut views, now), failed(RunErrorCode::ViewFailed));
        let syncs: Vec<_> = views.iter().map(|v| v.run.syncs[0].status).collect();
        assert_eq!(syncs, [ViewStatus::Skipped; 2]);

        // A failed sync skips no view, and its code is the run's when every view succeeded.
        let mut views = [
            fed(
                state("a", &[], ViewStatus::Success, now),
                ViewStatus::Failed,
                now,
            ),
            state("b", &[0], pending, now),
        ];
        views[0].run.syncs[0].error = Some(RunError {
            code: RunErrorCode::SyncLockBusy,
            detail: None,
        });
        assert_eq!(next_step(&mut views, now), Step::Refresh(1));
        views[1].run.status = ViewStatus::Success;
        assert_eq!(
            next_step(&mut views, now),
            failed(RunErrorCode::SyncLockBusy)
        );
    }

    /// Every row of E7's table.
    #[test]
    fn sync_step_counts_only_the_tries_that_e7_counts() {
        let now = Instant::now();
        let error = |code| RunError { code, detail: None };
        let try_of = |view: &mut ViewState, ended, at| {
            let settled = settle_sync(&mut view.run.syncs[0], &mut view.syncs[0], ended, at);
            let sync = &view.run.syncs[0];
            let code = sync.error.as_ref().map(|error| error.code);
            let pause = view.syncs[0].not_before.duration_since(at);
            (settled.is_ok(), sync.status, sync.tries, code, pause)
        };
        let new = || {
            let view = state("a", &[], ViewStatus::Success, now);
            fed(view, ViewStatus::Running, now)
        };
        let (pending, failed) = (ViewStatus::Pending, ViewStatus::Failed);

        let mut view = new();
        let merged = try_of(&mut view, Ok(4), now);
        assert_eq!(merged, (true, ViewStatus::Success, 1, None, TRY_PAUSE));
        assert_eq!(view.run.syncs[0].rows, Some(4));

        // A refused row and any other error are counted; the third one ends the sync.
        for code in [RunErrorCode::SyncRowRefused, RunErrorCode::ViewFailed] {
            let mut view = new();
            for (tries, status) in [(1, pending), (2, pending), (3, failed)] {
                let ended = match code {
                    RunErrorCode::SyncRowRefused => SyncError::Refused(error(code)),
                    _ => SyncError::Failed(error(code)),
                };
                let settled = try_of(&mut view, Err(ended), now);
                assert_eq!(settled, (true, status, tries, Some(code), TRY_PAUSE));
            }
        }

        // A busy table is not counted, for ten minutes from the first time.
        let mut view = new();
        for minute in [0, 1, 9] {
            let at = now + TRY_PAUSE * minute;
            let busy = try_of(&mut view, Err(SyncError::Busy), at);
            assert_eq!(busy, (true, pending, 0, None, TRY_PAUSE), "{minute}");
        }
        let given_up = try_of(&mut view, Err(SyncError::Busy), now + BUSY_LIMIT);
        let busy = Some(RunErrorCode::SyncLockBusy);
        assert_eq!(given_up, (true, failed, 0, busy, TRY_PAUSE));

        let mut view = new();
        let away = SyncError::Unreachable("down".to_owned());
        let away = try_of(&mut view, Err(away), now);
        assert_eq!(away, (true, pending, 0, None, TRY_PAUSE));
        let lost = DbStop::Postgres(WriteError::transient("connection_closed"));
        let lost = try_of(&mut view, Err(SyncError::Stopped(lost)), now);
        assert_eq!(lost, (true, pending, 0, None, RETRY_PAUSE));
        // A newer document or task ends the attempt.
        let moved = Err(SyncError::Stopped(DbStop::DocumentMoved));
        assert!(!try_of(&mut view, moved, now).0);
    }

    /// V10: a refresh that changes nothing takes no table lock, and one that changes a row takes
    /// it after the comparison.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_step_locks_the_table_only_for_a_change_and_after_the_comparison() {
        let mut t = Sync::new("sync_first").await;
        let first = t.view(&FIRST).await;
        assert_eq!(t.sync(&first).await.expect("first"), 2);
        assert_eq!(t.fx.scores().await, ["1|10|a|", "2|20|b|"]);
        assert_eq!(t.applied().await, first.snapshot_id);

        // The comparison is done when the check of step 5 is waiting, and no lock is held yet.
        let changed = t.view(&[FIRST[0], (Some(2), 21, "b")]).await;
        let relation = &t.fed.shape.relation;
        let exclusive = format!(
            "pg_locks WHERE relation = 'public.{}'::regclass AND mode = 'ExclusiveLock'",
            relation.table.as_str()
        );
        let synced = t
            .sync_around(&changed, async |fx, _| {
                assert_eq!(fx.count(&exclusive).await, 0);
            })
            .await;
        assert_eq!(synced.expect("change"), 1);
        assert_eq!(t.fx.scores().await, ["1|10|a|", "2|21|b|"]);

        // The same rows again. Asking for the lock here would end as busy.
        let same = t.view(&[FIRST[0], (Some(2), 21, "b")]).await;
        let mut app = t.fx.session().await;
        app.begin().await.expect("begin");
        synced::lock(&mut app, &t.fed.shape.relation, LockFor::Rows)
            .await
            .expect("lock");
        assert_eq!(t.sync(&same).await.expect("nothing"), 0);
        assert_eq!(t.applied().await, same.snapshot_id);
        // And a change meets the held table.
        let next = t.view(&[FIRST[0]]).await;
        let busy = t.sync(&next).await;
        assert!(matches!(busy, Err(SyncError::Busy)), "{busy:?}");
        assert_eq!(t.applied().await, same.snapshot_id);
        app.commit().await.expect("commit");
        app.close().await;
        assert_eq!(t.sync(&next).await.expect("gone"), 1);
        assert_eq!(t.fx.scores().await, ["1|10|a|"]);

        // With no memory to compare, and with a snapshot that expired, every row is sent.
        t.pool = Arc::new(GreedyMemoryPool::new(0));
        let back = t.view(&FIRST).await;
        assert_eq!(t.sync(&back).await.expect("too large"), 1);
        t.fx.admin
            .execute("UPDATE stair_sync.synced_table SET snapshot_id = 1")
            .await
            .expect("expired");
        let fewer = t.view(&[FIRST[1]]).await;
        assert_eq!(t.sync(&fewer).await.expect("expired"), 1);
        assert_eq!(t.fx.scores().await, ["2|20|b|"]);
        t.fx.finish().await;
    }

    /// C31.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_step_changes_nothing_when_the_document_was_replaced() {
        let mut t = Sync::new("sync_moved").await;
        let first = t.view(&FIRST).await;

        let synced = t
            .sync_around(&first, async |_, other| {
                let slot = empty_slot(SlotKey::Document, "doc-2");
                schedule::put_slot(other, &slot).await.expect("slot");
            })
            .await;

        assert!(
            matches!(synced, Err(SyncError::Stopped(DbStop::DocumentMoved))),
            "{synced:?}"
        );
        assert!(t.fx.scores().await.is_empty());
        assert_eq!(t.applied().await, None);
        t.fx.finish().await;
    }

    /// C41: an admin action clears the snapshot id while the sync compares.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_step_compares_everything_when_the_snapshot_id_was_cleared() {
        let mut t = Sync::new("sync_cleared").await;
        let first = t.view(&FIRST).await;
        t.sync(&first).await.expect("first");
        t.fx.admin
            .execute("UPDATE public.scores SET amount = 99 WHERE id = 1")
            .await
            .expect("edit");
        // Row 1 does not change, so only a full comparison sends it.
        let second = t.view(&[FIRST[0], (Some(2), 21, "b")]).await;
        let shape = t.fed.shape.clone();

        let synced = t
            .sync_around(&second, async |_, admin| {
                synced::lock(admin, &shape.relation, LockFor::Rows)
                    .await
                    .expect("lock");
                synced::give_back(admin, &shape, &GiveBack::Edits)
                    .await
                    .expect("give back");
            })
            .await;

        assert_eq!(synced.expect("sync"), 2);
        assert_eq!(t.fx.scores().await, ["1|10|a|", "2|21|b|"]);
        assert_eq!(t.applied().await, second.snapshot_id);
        t.fx.finish().await;
    }

    /// C19 and V33. A null key, a double key and a value that the table cannot hold.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_step_refuses_a_row_that_the_table_cannot_hold() {
        let mut t = Sync::new("sync_refused").await;
        let first = t.view(&FIRST).await;
        t.sync(&first).await.expect("first");

        let [one, two] = FIRST;
        let refused: [(&[Scored], &str); 4] = [
            (&[one, two, (None, 30, "c")], "a key is null"),
            (&[one, two, (Some(1), 11, "a")], "two rows have one key"),
            // Two new rows of one key meet the primary key of the temporary table.
            (&[one, two, (Some(3), 30, "c"), (Some(3), 31, "c")], "23505"),
            (&[one, (Some(2), 20, "b\0")], "22021"),
        ];
        for (rows, reason) in refused {
            let view = t.view(rows).await;
            let synced = t.sync(&view).await;
            assert!(
                matches!(&synced, Err(SyncError::Refused(error))
                    if error.code == RunErrorCode::SyncRowRefused
                        && error.detail.as_deref() == Some(reason)),
                "{reason}: {synced:?}"
            );
            assert_eq!(t.fx.scores().await, ["1|10|a|", "2|20|b|"], "{reason}");
            assert_eq!(t.applied().await, first.snapshot_id, "{reason}");
        }
        t.fx.finish().await;
    }

    /// Forwards one client to `server` and cuts both ends at the client's `at`-th statement:
    /// before the server has it, or right after, so its reply is lost.
    async fn cutting_proxy(server: (String, u16), at: usize, forwarded: bool) -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listen");
        let port = listener.local_addr().expect("address").port();
        tokio::spawn(async move {
            let (client, _) = listener.accept().await.expect("accept");
            let server = tokio::net::TcpStream::connect(server)
                .await
                .expect("server");
            client.set_nodelay(true).expect("nodelay");
            server.set_nodelay(true).expect("nodelay");
            let (mut from_client, mut to_client) = client.into_split();
            let (mut from_server, mut to_server) = server.into_split();
            let up = async {
                // The startup message has no type byte.
                let mut tag = None;
                let mut seen = 0;
                loop {
                    let Ok(length) = from_client.read_u32().await else {
                        return;
                    };
                    let mut body = vec![0; length as usize - 4];
                    if from_client.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let mut message: Vec<u8> = tag.into_iter().collect();
                    message.extend(length.to_be_bytes());
                    message.extend(body);
                    // A simple query, an execute, or the end of a copy.
                    seen += usize::from(matches!(tag, Some(b'Q' | b'E' | b'c')));
                    let cut = seen == at;
                    if (!cut || forwarded) && to_server.write_all(&message).await.is_err() {
                        return;
                    }
                    if cut {
                        return;
                    }
                    let Ok(next) = from_client.read_u8().await else {
                        return;
                    };
                    tag = Some(next);
                }
            };
            tokio::select! {
                () = up => {}
                _ = tokio::io::copy(&mut from_server, &mut to_client) => {}
            }
            drop((from_client, to_client));
            // The server gets an end of stream after what it has, not a reset that loses it.
            let _ = to_server.shutdown().await;
            let _ = tokio::io::copy(&mut from_server, &mut tokio::io::sink()).await;
        });
        port
    }

    /// V7 and ST-L3: the session closed before and after each statement of E3. Only the
    /// forwarded `COMMIT` changes anything, and the next try then finds its work done.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_step_cut_at_each_statement_changes_nothing_or_everything() {
        let mut t = Sync::new("sync_cut").await;
        let first = t.view(&FIRST).await;
        t.sync(&first).await.expect("first");
        let second = t.view(&[(Some(1), 11, "a"), (Some(3), 30, "c")]).await;
        let before = (vec!["1|10|a|", "2|20|b|"], first.snapshot_id);
        let after = (vec!["1|11|a|", "3|30|c|"], second.snapshot_id);
        let server = (t.fx.endpoint.host.clone(), t.fx.endpoint.port);
        let busy = format!(
            "pg_stat_activity WHERE datname = current_database() AND usename = '{}' \
             AND (state <> 'idle' OR xact_start IS NOT NULL)",
            t.fx.writer
        );

        let mut at = 1;
        'cuts: loop {
            for forwarded in [false, true] {
                let endpoint = OrgDbEndpoint {
                    host: "127.0.0.1".to_owned(),
                    port: cutting_proxy(server.clone(), at, forwarded).await,
                    ssl_mode: SslMode::Disabled,
                };
                let writer = t.fx.login_at(endpoint).await;
                let mut db = OrgDb::new(writer, Arc::clone(&t.claim), DOCUMENT.into());
                let cut = sync(&mut db, &second, &t.fed.shape, &t.attempt, &t.pool).await;
                assert!(
                    matches!(cut, Err(SyncError::Stopped(DbStop::Postgres(_)))),
                    "{at} {forwarded}: {cut:?}"
                );
                t.fx.wait_for(&busy, 0).await;
                let state = (t.fx.scores().await, t.applied().await);
                if forwarded && state.1 == after.1 {
                    break 'cuts;
                }
                assert_eq!(state.0, before.0, "{at} {forwarded}");
                assert_eq!(state.1, before.1, "{at} {forwarded}");
            }
            at += 1;
        }

        assert!(at > 15, "{at} statements");
        assert_eq!(t.sync(&second).await.expect("the next try"), 0);
        assert_eq!(t.fx.scores().await, after.0);
        t.fx.finish().await;
    }

    /// Whether the sync of the lane waits for the lock of `scores`.
    const LOCK_ASKED: &str = "pg_locks WHERE NOT granted AND mode = 'ExclusiveLock' \
                              AND relation = 'public.scores'::regclass";

    /// C40 and V13: a busy table is not a counted try and does not hold up a view; after ten
    /// minutes the sync fails. The one billed event has the time of the tries and no pause.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_step_of_a_busy_table_is_given_up_after_ten_minutes() {
        let mut fx = Fixture::new("sync_busy").await;
        fx.lake.source("t_clicks", &[1, 2]).await;
        fx.synced_table(&scores()).await;
        let mut app = fx.session().await;
        app.begin().await.expect("begin");
        app.execute("LOCK TABLE public.scores IN ROW EXCLUSIVE MODE")
            .await
            .expect("lock");
        let (token, running) = fx.start(vec![scoring(SCORES)]).await;
        fx.pending("stats").await;

        fx.wait_for(LOCK_ASKED, 1).await;
        fx.wait_for_view(
            r#"{"view":"scores_view","syncs":[{"status":"pending","tries":0,"error":null}]}"#,
        )
        .await;
        fx.wait_for_view(r#"{"view":"counted","status":"success"}"#)
            .await;
        // Only `counted` has no sync, so only it is billed.
        let run = fx.run_id().await;
        assert_eq!(fx.billed(), [view_refresh_id(run, "counted")]);

        tokio::time::pause();
        tokio::time::advance(BUSY_LIMIT).await;
        tokio::time::resume();
        fx.wait_for(
            "stair_meta.run WHERE status = 'failed' AND error_code = 'sync_lock_busy' \
             AND attempts = 1",
            1,
        )
        .await;
        stop(token, running).await;

        fx.wait_for_view(
            r#"{"view":"scores_view","status":"success","syncs":[{"table":"scores",
                "status":"failed","tries":0,"error":{"code":"sync_lock_busy"}}]}"#,
        )
        .await;
        assert_eq!(
            fx.billed(),
            ["counted", "scores_view"].map(|view| view_refresh_id(run, view))
        );
        // Two tries of 1.5 s each, and none of the ten minutes.
        let took = fx.billed.lock().expect("billed")[1].took;
        assert!(
            took > Duration::from_secs(2) && took < Duration::from_secs(60),
            "{took:?}"
        );
        app.commit().await.expect("commit");
        app.close().await;
        assert!(fx.scores().await.is_empty());
        fx.finish().await;
    }

    /// V13: a view is billed once, also when the attempt died between the view and its sync.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_step_bills_a_view_once_after_an_attempt_died_before_its_sync() {
        let mut fx = Fixture::new("sync_died").await;
        fx.lake.source("t_clicks", &[1, 2]).await;
        fx.synced_table(&scores()).await;
        let mut app = fx.session().await;
        app.begin().await.expect("begin");
        app.execute("LOCK TABLE public.scores IN ROW EXCLUSIVE MODE")
            .await
            .expect("lock");
        let work = || PipelineWork {
            views: vec![scores_view(SCORES)],
            ..scoring(SCORES)
        };
        let (_token, running) = fx.start(vec![work()]).await;
        fx.pending("stats").await;
        fx.wait_for(LOCK_ASKED, 1).await;

        running.abort();
        assert!(running.await.expect_err("aborted").is_cancelled());
        assert!(fx.billed().is_empty());
        app.commit().await.expect("commit");
        app.close().await;

        let (token, running) = fx.start(vec![work()]).await;
        fx.wait_for(
            "stair_meta.run WHERE status = 'success' AND attempts = 2",
            1,
        )
        .await;
        stop(token, running).await;

        let run = fx.run_id().await;
        assert_eq!(fx.billed(), [view_refresh_id(run, "scores_view")]);
        assert_eq!(fx.scores().await, ["1|10|x|", "2|20|x|"]);
        fx.wait_for_view(
            r#"{"view":"scores_view","syncs":[{"status":"success","tries":1,"rows":2}]}"#,
        )
        .await;
        fx.finish().await;
    }

    /// V13: three tries of a refused row and no fourth.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_step_of_a_refused_row_fails_after_three_tries() {
        let mut fx = Fixture::new("sync_thrice").await;
        fx.lake.source("t_clicks", &[1, 2]).await;
        fx.synced_table(&scores()).await;
        let twice = "select 1 as id, n as amount, 'x' as label from clicks";
        let (token, running) = fx.start(vec![scoring(twice)]).await;
        fx.pending("stats").await;

        for tries in 1..3 {
            fx.wait_for_view(&format!(
                r#"{{"view":"scores_view","syncs":[{{"status":"pending","tries":{tries}}}]}}"#
            ))
            .await;
            skip_a_minute().await;
        }
        fx.wait_for(
            "stair_meta.run WHERE status = 'failed' AND error_code = 'sync_row_refused' \
             AND attempts = 1",
            1,
        )
        .await;
        stop(token, running).await;

        fx.wait_for_view(
            r#"{"view":"scores_view","status":"success","syncs":[{"status":"failed","tries":3,
                "error":{"code":"sync_row_refused","detail":"23505"}}]}"#,
        )
        .await;
        assert!(fx.scores().await.is_empty());
        assert_eq!(fx.billed().len(), 2);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn sync_step_of_a_canceled_run_still_bills_its_view() {
        let mut fx = Fixture::new("sync_canceled").await;
        fx.lake.source("t_clicks", &[1]).await;
        fx.synced_table(&scores()).await;
        let mut app = fx.session().await;
        app.begin().await.expect("begin");
        app.execute("LOCK TABLE public.scores IN ROW EXCLUSIVE MODE")
            .await
            .expect("lock");
        let (token, running) = fx.start(vec![scoring(SCORES)]).await;
        fx.pending("stats").await;
        fx.wait_for_view(r#"{"view":"counted","status":"success"}"#)
            .await;

        let key = SlotKey::Pipeline("stats".to_owned());
        fx.admin.begin().await.expect("begin");
        schedule::cancel_open_runs(&mut fx.admin, &key)
            .await
            .expect("cancel");
        fx.admin.commit().await.expect("commit");
        skip_a_minute().await;
        let billed = Arc::clone(&fx.billed);
        while billed.lock().expect("billed").len() < 2 {
            sleep(Duration::from_millis(20)).await;
        }
        stop(token, running).await;

        let run = fx.run_id().await;
        assert_eq!(
            fx.billed(),
            ["counted", "scores_view"].map(|view| view_refresh_id(run, view))
        );
        app.commit().await.expect("commit");
        app.close().await;
        assert!(fx.scores().await.is_empty());
        fx.finish().await;
    }

    #[test]
    fn refresh_next_step_takes_a_view_after_the_views_it_reads() {
        let now = Instant::now();
        let later = now + TRY_PAUSE;
        let pending = ViewStatus::Pending;
        let success = ViewStatus::Success;

        let mut chain = [
            state("a", &[], pending, now),
            state("b", &[0], pending, now),
        ];
        assert_eq!(next_step(&mut chain, now), Step::Refresh(0));
        chain[0].run.status = success;
        assert_eq!(next_step(&mut chain, now), Step::Refresh(1));
        chain[1].run.status = success;
        assert_eq!(
            next_step(&mut chain, now),
            Step::Finish(AttemptEnd::Success)
        );

        // A view in its pause lets an unrelated one run, and its reader waits for it.
        let mut paused = [
            state("a", &[], pending, later),
            state("b", &[0], pending, now),
            state("c", &[], pending, now),
        ];
        assert_eq!(next_step(&mut paused, now), Step::Refresh(2));
        paused[2].run.status = success;
        assert_eq!(next_step(&mut paused, now), Step::WaitUntil(later));
        assert_eq!(next_step(&mut paused, later), Step::Refresh(0));
    }

    #[test]
    fn refresh_next_step_skips_every_view_down_from_a_failed_one() {
        let now = Instant::now();
        let mut views = [
            state("a", &[], ViewStatus::Failed, now),
            state("b", &[0], ViewStatus::Pending, now),
            state("c", &[1], ViewStatus::Pending, now),
            state("d", &[], ViewStatus::Pending, now),
        ];
        assert_eq!(next_step(&mut views, now), Step::Refresh(3));
        let statuses: Vec<_> = views.iter().map(|v| v.run.status).collect();
        assert_eq!(
            statuses,
            [
                ViewStatus::Failed,
                ViewStatus::Skipped,
                ViewStatus::Skipped,
                ViewStatus::Pending
            ]
        );
        views[3].run.status = ViewStatus::Success;
        let failed = RunError {
            code: RunErrorCode::ViewFailed,
            detail: None,
        };
        assert_eq!(
            next_step(&mut views, now),
            Step::Finish(AttemptEnd::Failed(failed))
        );
    }

    #[test]
    fn refresh_order_puts_a_read_view_and_a_read_pipeline_first() {
        let doubled = query("doubled", "select n * 2 as n from total");
        let one = pipeline("one", vec![doubled.clone(), total()]);
        let claimed = ClaimedPipeline {
            attempt: Attempt {
                run_id: Uuid::nil(),
                number: 1,
            },
            name: "one".to_owned(),
            time: 0,
        };
        let run = Running::new(&claimed, &one, BTreeMap::new());
        let order: Vec<_> = run.views.iter().map(|v| v.run.view.as_str()).collect();
        assert_eq!(order, ["total", "doubled"]);
        assert_eq!(run.views[1].inputs, [0]);

        let reader = pipeline("reader", vec![doubled]);
        let read = pipeline("read", vec![total()]);
        let ranks = ranks(&[reader, read]);
        assert!(ranks["read"] < ranks["reader"], "{ranks:?}");
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_a_run_replaces_its_views_in_order_and_bills_each() {
        let mut fx = Fixture::new("order").await;
        fx.lake.source("t_clicks", &[1, 2, 3]).await;
        fx.lake.watermark("t_clicks", "w1").await;
        let doubled = query("doubled", "select n * 2 as n from total");
        // Plain columns of a lake scan and of a view of this run.
        let copied = query("copied", "select n from clicks");
        let again = query("again", "select n from total");
        let (token, running) = fx
            .start(vec![pipeline(
                "stats",
                vec![doubled, total(), copied, again],
            )])
            .await;

        fx.pending("stats").await;
        fx.wait_for(
            "stair_meta.run WHERE status = 'success' AND attempts = 1",
            1,
        )
        .await;
        stop(token, running).await;

        assert_eq!(fx.lake.read("total", "n").await, [Some(6)]);
        assert_eq!(fx.lake.read("doubled", "n").await, [Some(12)]);
        assert_eq!(
            fx.lake.read("copied", "n").await,
            [Some(1), Some(2), Some(3)]
        );
        assert_eq!(fx.lake.read("again", "n").await, [Some(6)]);
        // `total` runs before its readers; the others keep the list's order.
        let order = [("total", 1), ("doubled", 1), ("copied", 3), ("again", 1)];
        let run = fx.run_id().await;
        assert_eq!(
            fx.billed(),
            order.map(|(view, _)| view_refresh_id(run, view))
        );
        assert_eq!(
            fx.logged().await,
            order.map(|(view, rows)| (view.to_owned(), Outcome::Ok, Some(rows)))
        );
        let seen = format!(
            "stair_meta.schedule_slot WHERE name = 'stats' \
             AND positions = '{{\"clicks\": \"{NAMESPACE}.t_clicks@w1\"}}'"
        );
        assert_eq!(fx.count(&seen).await, 1);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_a_failing_view_gets_three_tries_and_only_its_readers_are_skipped() {
        let mut fx = Fixture::new("failing").await;
        fx.lake.source("t_clicks", &[1, 2]).await;
        let views = vec![
            query("boom", "select n / 0 as n from clicks"),
            query("reader", "select n from boom"),
            query("counted", "select count(*) as n from clicks"),
        ];
        let (token, running) = fx.start(vec![pipeline("stats", views)]).await;

        fx.pending("stats").await;
        fx.wait_for_view(r#"{"view":"boom","tries":1,"status":"pending"}"#)
            .await;
        // The unrelated view does not wait for the failing one.
        fx.wait_for_view(r#"{"view":"counted","status":"success"}"#)
            .await;
        skip_a_minute().await;
        fx.wait_for_view(r#"{"view":"boom","tries":2,"status":"pending"}"#)
            .await;
        skip_a_minute().await;
        fx.wait_for(
            "stair_meta.run WHERE status = 'failed' AND error_code = 'view_failed' \
             AND attempts = 1",
            1,
        )
        .await;
        stop(token, running).await;

        fx.wait_for_view(r#"{"view":"boom","tries":3,"status":"failed"}"#)
            .await;
        fx.wait_for_view(r#"{"view":"reader","tries":0,"status":"skipped"}"#)
            .await;
        assert!(!fx.lake.exists("reader").await);
        assert_eq!(fx.lake.read("counted", "n").await, [Some(2)]);
        assert_eq!(fx.billed().len(), 1);
        let failed = (
            "boom".to_owned(),
            Outcome::Failed(ErrorCode::Internal),
            None,
        );
        assert_eq!(
            fx.logged().await,
            [
                failed.clone(),
                ("counted".to_owned(), Outcome::Ok, Some(1)),
                failed.clone(),
                failed
            ]
        );
        fx.finish().await;
    }

    /// An unreachable catalog counts no try. Both views then read the snapshot pinned before,
    /// though the table moved meanwhile, and the change check starts the next run for it.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_an_outage_counts_no_try_and_the_views_keep_one_pinned_snapshot() {
        let mut fx = Fixture::new("outage").await;
        fx.lake.source("t_clicks", &[1, 2, 3]).await;
        fx.lake.watermark("t_clicks", "w1").await;
        fx.lake.faults.set_down(true);
        let views = vec![
            total(),
            query("counted", "select count(*) as n from clicks"),
        ];
        let (token, running) = fx.start(vec![pipeline("stats", views)]).await;

        fx.pending("stats").await;
        fx.wait_for("stair_meta.run WHERE views IS NOT NULL", 1)
            .await;
        while fx.lake.faults.turned_away() < 2 {
            sleep(Duration::from_millis(20)).await;
        }
        fx.wait_for_view(r#"{"view":"total","tries":0,"status":"pending"}"#)
            .await;
        fx.wait_for(
            "stair_meta.run WHERE status = 'running' AND attempts = 1",
            1,
        )
        .await;

        fx.lake.source("t_clicks", &[100]).await;
        fx.lake.watermark("t_clicks", "w2").await;
        fx.lake.faults.set_down(false);
        skip_a_minute().await;
        fx.wait_for(
            "stair_meta.run WHERE status = 'success' AND attempts = 1",
            1,
        )
        .await;
        stop(token, running).await;

        assert_eq!(fx.lake.read("total", "n").await, [Some(6)]);
        assert_eq!(fx.lake.read("counted", "n").await, [Some(3)]);
        let away = Outcome::Failed(ErrorCode::Unavailable);
        assert_eq!(
            fx.logged().await,
            [
                ("total".to_owned(), away, None),
                ("counted".to_owned(), away, None),
                ("total".to_owned(), Outcome::Ok, Some(1)),
                ("counted".to_owned(), Outcome::Ok, Some(1))
            ]
        );

        // The commit that came during the run is run next.
        let key = SlotKey::Pipeline("stats".to_owned());
        let mut db = fx.org_db().await;
        let sources = fx.sources(&[]);
        check(&mut db, &*sources, &key, &["clicks".to_owned()], now_us())
            .await
            .expect("check");
        let changed = "stair_meta.run WHERE status = 'pending' AND cause = 'change' \
                       AND caused_by = 'clicks'";
        assert_eq!(fx.count(changed).await, 1);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_a_run_waits_for_its_table_and_another_runs_meanwhile() {
        let mut fx = Fixture::new("waits").await;
        fx.lake.source("t_orders", &[5]).await;
        let (token, running) = fx
            .start(vec![
                pipeline("clicks_stats", vec![total()]),
                pipeline(
                    "order_stats",
                    vec![query("orders_total", "select n from orders")],
                ),
            ])
            .await;

        fx.pending("clicks_stats").await;
        fx.pending("order_stats").await;
        fx.wait_for(
            "stair_meta.schedule_slot WHERE name = 'clicks_stats' AND waiting_for = 'clicks'",
            1,
        )
        .await;
        fx.wait_for(
            "stair_meta.run WHERE name = 'order_stats' AND status = 'success'",
            1,
        )
        .await;
        let untouched = "stair_meta.run WHERE name = 'clicks_stats' AND status = 'pending' \
                         AND attempts = 0 AND views IS NULL";
        assert_eq!(fx.count(untouched).await, 1);

        fx.lake.source("t_clicks", &[4]).await;
        skip_a_minute().await;
        fx.wait_for(
            "stair_meta.run WHERE status = 'success' AND attempts = 1",
            2,
        )
        .await;
        stop(token, running).await;

        assert_eq!(
            fx.count("stair_meta.schedule_slot WHERE waiting_for IS NOT NULL")
                .await,
            0
        );
        assert_eq!(fx.lake.read("total", "n").await, [Some(4)]);
        assert_eq!(fx.lake.read("orders_total", "n").await, [Some(5)]);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_a_view_that_never_refreshed_elsewhere_fails_its_readers() {
        let mut fx = Fixture::new("empty").await;
        let reader = query("reader", "select n from elsewhere");
        let (token, running) = fx.start(vec![pipeline("stats", vec![reader])]).await;

        fx.pending("stats").await;
        // It does not wait: the run is claimed.
        for tries in 1..3 {
            fx.wait_for_view(&format!(r#"{{"view":"reader","tries":{tries}}}"#))
                .await;
            skip_a_minute().await;
        }
        fx.wait_for("stair_meta.run WHERE status = 'failed' AND attempts = 1", 1)
            .await;
        stop(token, running).await;

        fx.wait_for_view(r#"{"view":"reader","status":"failed","error":{"code":"source_empty"}}"#)
            .await;
        let failed = Outcome::Failed(ErrorCode::SourceFailed);
        assert_eq!(
            fx.logged().await,
            vec![("reader".to_owned(), failed, None); 3]
        );
        assert!(fx.billed().is_empty());
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_a_pinned_snapshot_that_is_gone_is_snapshot_expired() {
        let mut fx = Fixture::new("expired").await;
        fx.lake.source("t_clicks", &[1]).await;
        let pinned = fx.lake.load("t_clicks").await;
        fx.lake.faults.set_down(true);
        let (token, running) = fx.start(vec![pipeline("stats", vec![total()])]).await;
        fx.pending("stats").await;
        fx.wait_for("stair_meta.run WHERE views IS NOT NULL", 1)
            .await;

        // The table moves on, and the pinned snapshot and its file go.
        let files = crate::sink::lake::maintain::head_files(&pinned)
            .await
            .expect("files");
        fx.lake.source("t_clicks", &[2]).await;
        let old = pinned.metadata().current_snapshot_id().expect("snapshot");
        fx.lake
            .reader
            .expire_snapshot_ids(&fx.lake.load("t_clicks").await, vec![old])
            .await
            .expect("expire");
        for file in &files {
            pinned
                .file_io()
                .delete(file.file_path())
                .await
                .expect("delete");
        }
        fx.lake.faults.set_down(false);
        skip_a_minute().await;
        fx.wait_for_view(r#"{"view":"total","error":{"code":"snapshot_expired"}}"#)
            .await;
        stop(token, running).await;
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_a_stop_gives_the_attempt_back() {
        let mut fx = Fixture::new("stopped").await;
        fx.lake.source("t_clicks", &[1]).await;
        fx.lake.faults.delay_commit(Duration::from_secs(30));
        let (token, running) = fx.start(vec![pipeline("stats", vec![total()])]).await;
        fx.pending("stats").await;
        fx.wait_for_view(r#"{"view":"total","status":"running"}"#)
            .await;

        stop(token, running).await;

        let back = "stair_meta.run WHERE status = 'pending' AND attempts = 0";
        assert_eq!(fx.count(back).await, 1);
        let cleared = "stair_meta.schedule_slot WHERE name = 'stats' AND positions = '{}'";
        assert_eq!(fx.count(cleared).await, 1);
        assert!(fx.billed().is_empty());
        let stopped = Outcome::Failed(ErrorCode::OutcomeUnknown);
        assert_eq!(fx.logged().await, [("total".to_owned(), stopped, None)]);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_a_canceled_run_commits_nothing() {
        let mut fx = Fixture::new("canceled").await;
        fx.lake.source("t_clicks", &[1]).await;
        fx.lake.faults.delay_create(Duration::from_secs(1));
        let (token, running) = fx.start(vec![pipeline("stats", vec![total()])]).await;
        fx.pending("stats").await;
        fx.wait_for("stair_meta.run WHERE status = 'running'", 1)
            .await;

        // An apply cancels the run before the view's commit is checked.
        let key = SlotKey::Pipeline("stats".to_owned());
        fx.admin.begin().await.expect("begin");
        schedule::cancel_open_runs(&mut fx.admin, &key)
            .await
            .expect("cancel");
        fx.admin.commit().await.expect("commit");
        sleep(Duration::from_secs(3)).await;
        stop(token, running).await;

        assert_eq!(
            fx.count("stair_meta.run WHERE status = 'canceled'").await,
            1
        );
        let table = fx.lake.load("total").await;
        assert_eq!(table.metadata().current_snapshot_id(), None);
        assert!(fx.billed().is_empty());
        let canceled = Outcome::Failed(ErrorCode::Conflict);
        assert_eq!(fx.logged().await, [("total".to_owned(), canceled, None)]);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_a_newer_document_gives_the_run_back() {
        let mut fx = Fixture::new("moved").await;
        fx.lake.source("t_clicks", &[1]).await;
        fx.lake.faults.delay_commit(Duration::from_secs(1));
        let doubled = query("doubled", "select n * 2 as n from total");
        let (token, running) = fx
            .start(vec![pipeline("stats", vec![total(), doubled])])
            .await;
        fx.pending("stats").await;
        fx.wait_for_view(r#"{"view":"total","status":"running"}"#)
            .await;

        fx.document("doc-2").await;
        fx.wait_for(
            "stair_meta.run WHERE status = 'pending' AND attempts = 0",
            1,
        )
        .await;
        sleep(POLL * 2).await;
        assert!(!running.is_finished(), "it waits to be stopped");
        stop(token, running).await;

        assert!(!fx.lake.exists("doubled").await);
        assert_eq!(
            fx.count("stair_meta.run WHERE status = 'pending' AND attempts = 0")
                .await,
            1
        );
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_a_replaced_task_ends_its_lane() {
        let mut fx = Fixture::new("replaced").await;
        let (_token, running) = fx.start(vec![pipeline("stats", vec![total()])]).await;
        sleep(Duration::from_millis(300)).await;
        let _newer = fx.org_db().await;

        let ended = tokio::time::timeout(Duration::from_secs(10), running).await;

        assert!(
            ended.expect("in time").expect("join").is_err(),
            "the task ends"
        );
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_check_of_an_unchanged_mirror_starts_nothing() {
        let mut fx = Fixture::new("quiet").await;
        let key = SlotKey::Pipeline("stats".to_owned());
        let watched = ["clicks".to_owned()];
        let work = PipelineWork {
            watches: watched.to_vec(),
            ..pipeline("stats", vec![total()])
        };
        let (token, running) = fx.start(vec![work]).await;
        let mut db = fx.org_db().await;
        let sources = fx.sources(&[]);

        // No Iceberg table yet: the table is left out.
        check(&mut db, &*sources, &key, &watched, now_us())
            .await
            .expect("check");
        assert_eq!(fx.count("stair_meta.run").await, 0);

        // The lane's task was replaced by `db`'s claim, so it ends; a new one runs the run.
        running.await.expect("join").expect_err("a newer claim");
        token.cancel();
        fx.lake.source("t_clicks", &[1]).await;
        check(&mut db, &*sources, &key, &watched, now_us())
            .await
            .expect("check");
        let first = "stair_meta.run WHERE cause = 'change' AND caused_by = 'clicks'";
        assert_eq!(fx.count(first).await, 1);
        let work = PipelineWork {
            watches: watched.to_vec(),
            ..pipeline("stats", vec![total()])
        };
        let (token, running) = fx.start(vec![work]).await;
        fx.wait_for("stair_meta.run WHERE status = 'success'", 1)
            .await;
        stop(token, running).await;

        // Nothing committed since the run's claim.
        let mut db = fx.org_db().await;
        for _ in 0..2 {
            check(&mut db, &*sources, &key, &watched, now_us())
                .await
                .expect("check");
        }
        assert_eq!(fx.count("stair_meta.run").await, 1);

        fx.lake.watermark("t_clicks", "w1").await;
        let token = CancellationToken::new();
        let trigger = Trigger {
            key,
            when: When::OnChange(watched.to_vec()),
        };
        let checks = tokio::spawn(run_triggers(db, sources, vec![trigger], token.clone()));
        fx.wait_for("stair_meta.run", 2).await;
        stop(token, checks).await;
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn refresh_every_slot_of_a_pipeline_starts_one_pipeline_run() {
        let mut fx = Fixture::new("every").await;
        fx.slot("stats").await;
        let trigger = Trigger {
            key: SlotKey::Pipeline("stats".to_owned()),
            when: When::Every(stair_batch::Cadence::parse("1m", None).expect("grid")),
        };
        let mut db = fx.org_db().await;
        let now = now_us();

        fire(&mut db, &trigger, now).await.expect("fired");
        fire(&mut db, &trigger, now).await.expect("fired again");

        let started = "stair_meta.run WHERE kind = 'pipeline' AND name = 'stats' \
                       AND cause = 'schedule' AND caused_by = 'stats' AND args IS NULL";
        assert_eq!(fx.count(started).await, 1);
        fx.finish().await;
    }
}
