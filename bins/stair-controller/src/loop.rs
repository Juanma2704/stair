// SPDX-License-Identifier: Apache-2.0
//! Single-owner reconcile loop (`PHASE1_P1.3_CONTROLLER.md` §3.3 / §7 / §11).
//!
//! [`ControllerLoop`] owns [`ControlStreamManager`] by value — the only task that
//! renders, pushes, or reads worker responses. Membership is read-only via
//! `Arc<WorkerRegistry>`. Catalog bell and tick both fall through to the same
//! reconcile pass. `ProvisionPhase` writes happen only here; boot is the recovery
//! bracket (block → mint term → re-dial → reopen).
//!
//! # Before editing this file
//!
//! Six deployment mechanisms share this one owner. `PHASE1_P1.3_CONTROLLER.md`
//! §3.4 maps every field to its concern and names the only two that cross a cut
//! (`retries` and `observed.last_assigned`, the latter owned by P2.17); §3.5 is
//! the rule for where a new concern goes. Read both before adding a `select!`
//! arm or a field.
//!
//! `impl/designs/APPLY_MAP.md` disambiguates "apply" repo-wide. Two of its
//! meanings are called from this file: `store.apply` (one catalog mutation);
//! the org apply, which runs in `org/service.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use rand::{Rng, SeedableRng, rngs::SmallRng};
use stair_catalog::{
    AppliedPlanStore, ApplyError, Committed, DesiredState, JobSpecMutation, JobSpecStore,
    Namespace, NamespaceDoc, OrgId, Pipeline, PipelineId, PipelineKind, ProvisionConfig,
    ProvisionPhase, Revision, SpecId, TaskSpec, TopicName as CatalogTopicName,
};
use stair_control::pb::worker::worker_control_response::Response as WireResponse;
use stair_control::{AssignmentVersion, ScopeId, TaskId, TermId, WorkerId, pb};
use stair_metrics::Timer;
use stair_rt::{CancellationToken, ServiceTask};
use stair_scheduler as sched;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, Interval, MissedTickBehavior};

use crate::admission::{AdmissionHandle, PhaseOutcome, RECOVERING, org_owned};
use crate::command::{CommandOutcome, CommandReceiver, ControllerCommand};
use crate::credentials::OrgSetWriter;
use crate::metrics::{self, PushKind, Wake};
use crate::planner::{PROBE_SCOPE, Plan, Planner, ScopeKey, ScopePlan};
use crate::registry::{WorkerEvent, WorkerRegistry, WorkerRow};
use crate::streams::{ControlStreamManager, StreamEvent};

const RECONCILE_LOOP_TASK: &str = "reconcile-loop";

/// Initial `config_epoch` on every `Init` (not enforced yet; bump-and-re-push is later).
const FIRST_CONFIG_EPOCH: u64 = 1;

/// `DEFAULT_CANCEL_GRACE` 30 s + 5 s margin. Never awaited inside a pass.
const HANDOFF_TIMEOUT: Duration = Duration::from_secs(35);

/// Live cross-worker handoff: `prev ∪ next` until `TaskStopped`, timeout, or Dead.
/// An unlisted `prev_worker` ignores the timeout while the cutover gate is set.
struct HandoffEntry {
    prev_task: TaskId,
    next_task: TaskId,
    prev_worker: WorkerId,
    deadline: Instant,
}

type PendingInstances = BTreeMap<sched::TaskId, sched::Placement>;

/// One Retryable incident: reconnect backoff until Permanent, Completed, or drop.
struct RetryIncident {
    delays: Box<dyn Iterator<Item = Duration> + Send>,
    /// `Some` while waiting to flip `Failed → Provisioning`; `None` while that retry is in flight.
    due: Option<Instant>,
}

/// What the fleet is actually running, as far as acks prove it.
///
/// The loop's only placement state, and the only place scheduler ids are spoken
/// — every method takes wire-side types and translates through [`ScopeKey`].
struct Observed {
    /// Acked placements only (A-2). `diff`'s `prev`; never a computed plan.
    applied: sched::AppliedPlan,
    /// Pushed sets still owed an `AssignmentAck`.
    pending: BTreeMap<(ScopeKey, AssignmentVersion), PendingInstances>,
    /// Last **Ready** [`ProvisionConfig`] per pipeline (P16). Survives unplace so
    /// the next apply can Recreate; re-seeded from SQL on recover (P2.17 A4),
    /// dropped on drop. The whole config is retained because a Kafka credential
    /// change is not in the plan.
    last_assigned: BTreeMap<PipelineId, ProvisionConfig>,
}

impl Observed {
    /// Nothing acked, nothing in flight — boot, and every recovery pass (§11).
    fn empty() -> Self {
        Self {
            applied: sched::AppliedPlan::empty(),
            pending: BTreeMap::new(),
            last_assigned: BTreeMap::new(),
        }
    }

    /// Scopes with at least one acked instance. Tests still assert this after
    /// unplace; Provision no longer freezes on it (P2.10 D2).
    #[cfg_attr(not(test), allow(dead_code))]
    fn placed_scopes(&self) -> BTreeSet<ScopeId> {
        self.applied
            .instances()
            .values()
            .map(|placement| ScopeId::new(placement.scope_id.get()))
            .collect()
    }

    /// Remember a pushed set until its ack arrives.
    fn pushed(&mut self, key: ScopeKey, version: AssignmentVersion, scheduled: &sched::Plan) {
        let (worker, scope) = key.sched();
        let instances: PendingInstances = scheduled
            .instances()
            .iter()
            .filter(|(_, placement)| placement.worker_id == worker && placement.scope_id == scope)
            .map(|(task_id, placement)| (*task_id, placement.clone()))
            .collect();
        self.pending.insert((key, version), instances);
    }

    /// An ack promotes its set to observed and retires every older push for the
    /// same scope — the worker's fence already dropped those (P1.1 rule 4).
    fn acked(&mut self, key: ScopeKey, version: AssignmentVersion) {
        if let Some(instances) = self.pending.remove(&(key, version)) {
            let (worker, scope) = key.sched();
            self.applied.merge_scope(worker, scope, instances);
        }
        self.pending
            .retain(|&(pushed, pushed_version), _| pushed != key || pushed_version > version);
    }

    /// Forget applied and pending placement for `scope` (P15).
    ///
    /// The worker slot is gone (`Completed`, `Deferred`, or a non-fenced `ScopeFailure`).
    /// Last-assigned plans are kept so Recreate still diffs (P16).
    fn unplace_scope(&mut self, scope: ScopeId) {
        self.pending.retain(|&(key, _), _| key.scope != scope);
        let workers: BTreeSet<sched::WorkerId> = self
            .applied
            .instances()
            .values()
            .filter(|placement| ScopeId::new(placement.scope_id.get()) == scope)
            .map(|placement| placement.worker_id)
            .collect();
        for worker in workers {
            self.applied
                .merge_scope(worker, sched::ScopeId::new(scope.get()), BTreeMap::new());
        }
    }

    /// A worker that reset (new session, expiry, graceful leave) runs nothing
    /// we can claim to observe.
    fn forget_worker(&mut self, worker_id: WorkerId) {
        let sched_w = sched::WorkerId::new(worker_id.get());
        self.applied.forget_worker(sched_w);
        self.pending.retain(|&(key, _), _| key.worker != worker_id);
    }
}

type DiscoverySpawn = Box<dyn FnOnce(&CancellationToken) -> ServiceTask + Send>;

/// The controller's one event loop.
pub struct ControllerLoop {
    store: Arc<dyn JobSpecStore>,
    registry: Arc<WorkerRegistry>,
    planner: Box<dyn Planner>,
    streams: ControlStreamManager,
    observed: Observed,
    transitional: BTreeMap<sched::TopicPartition, HandoffEntry>,
    last_scheduled: Option<sched::Plan>,
    retries: BTreeMap<PipelineId, RetryIncident>,
    /// A key means the pipeline has served since it was last placed or replaced.
    /// An empty set under a key means it is reopened and waiting for `Serving`.
    serving: BTreeMap<PipelineId, BTreeSet<(WorkerId, TaskId)>>,
    /// PD5 cutover gate. Empty means every registered version may run.
    fenced_worker_versions: Vec<String>,
    term: TermId,
    /// Fence epoch of this leader; 0 when the store has none (injected in tests).
    term_seq: u64,
    config_epoch: u64,
    commands: CommandReceiver,
    worker_events: mpsc::Receiver<WorkerEvent>,
    bell: watch::Receiver<()>,
    tick: Duration,
    admission: AdmissionHandle,
    topics_tx: Option<watch::Sender<Arc<BTreeMap<SpecId, CatalogTopicName>>>>,
    proposals_rx: Option<mpsc::Receiver<Vec<crate::discovery::BindingProposal>>>,
    discovery_spawn: Option<DiscoverySpawn>,
    /// Same handle discovery uses. `None` until [`Self::enable_discovery`].
    log_provision: Option<Arc<dyn stair_log::LogProvision>>,
    /// Durable mirror of `observed.last_assigned` (P2.17 A1). `None` keeps the
    /// pre-P2.17 behaviour: nothing is written and nothing is seeded.
    applied_plans: Option<Arc<dyn AppliedPlanStore>>,
    /// The orgs each worker runs, for the credential handlers (P12.44 PD10). `None` publishes
    /// nothing.
    org_sets: Option<OrgSetWriter>,
    /// No sink planning in this edition: `Egress` pipelines are left as stored and never
    /// scheduled (P13.7 egress E4).
    parks_egress: bool,
    /// The orgs already warned about their parked pipelines.
    parked_warned: BTreeSet<OrgId>,
}

impl ControllerLoop {
    /// Assemble the loop. Receivers are taken by value (one consumer each).
    /// The bell comes from `store` so it cannot be wired to a different catalog.
    pub fn new(
        store: Arc<dyn JobSpecStore>,
        registry: Arc<WorkerRegistry>,
        planner: Box<dyn Planner>,
        commands: CommandReceiver,
        worker_events: mpsc::Receiver<WorkerEvent>,
        tick: Duration,
        admission: AdmissionHandle,
    ) -> Self {
        let bell = store.watch();

        Self {
            store,
            registry,
            planner,
            streams: ControlStreamManager::new(),
            observed: Observed::empty(),
            transitional: BTreeMap::new(),
            last_scheduled: None,
            retries: BTreeMap::new(),
            serving: BTreeMap::new(),
            fenced_worker_versions: Vec::new(),
            term: mint_term_id(),
            term_seq: 0,
            config_epoch: FIRST_CONFIG_EPOCH,
            commands,
            worker_events,
            bell,
            tick,
            admission,
            topics_tx: None,
            proposals_rx: None,
            discovery_spawn: None,
            log_provision: None,
            applied_plans: None,
            org_sets: None,
            parks_egress: false,
            parked_warned: BTreeSet::new(),
        }
    }

    /// Leave every `Egress` pipeline as stored: this edition runs none of their tasks.
    pub(crate) fn park_egress(&mut self) {
        self.parks_egress = true;
    }

    fn warn_parked(&mut self, desired: &DesiredState) {
        if !self.parks_egress {
            return;
        }
        for (ns, doc) in desired.namespaces() {
            let Namespace::Org(org) = ns else { continue };
            let parked = doc
                .pipelines
                .values()
                .filter(|pipeline| pipeline.kind == PipelineKind::Egress)
                .count();
            if parked > 0 && self.parked_warned.insert(org.clone()) {
                tracing::warn!(
                    org = org.as_str(),
                    parked,
                    "sink exports are a Stair enterprise feature: their pipelines do not run here \
                     and resume under stair-enterprise-server"
                );
            }
        }
    }

    /// The fence epoch this leader holds, sent on every `Init` (P13.11 D6).
    pub(crate) fn set_term_seq(&mut self, term_seq: u64) {
        self.term_seq = term_seq;
    }

    /// Publish each worker's org set as assignments leave and are acknowledged (P12.44 PD10).
    pub(crate) fn enable_org_sets(&mut self, writer: OrgSetWriter) {
        self.org_sets = Some(writer);
    }

    /// Worker versions allowed to take tasks (PD5). Empty clears the gate.
    pub(crate) fn set_fenced_worker_versions(&mut self, versions: Vec<String>) {
        self.fenced_worker_versions = versions;
    }

    /// Write the last applied plan through to SQL and survive a restart (P2.17).
    pub(crate) fn enable_applied_plans(&mut self, store: Arc<dyn AppliedPlanStore>) {
        self.applied_plans = Some(store);
    }

    /// Spawn the off-loop metadata probe. Catalog writes stay on this loop.
    pub fn enable_discovery(
        &mut self,
        provision: Arc<dyn stair_log::LogProvision>,
        tick: Duration,
    ) {
        let (topics_tx, topics_rx) = watch::channel(Arc::new(BTreeMap::new()));
        let (proposals_tx, proposals_rx) = mpsc::channel(16);
        self.topics_tx = Some(topics_tx);
        self.proposals_rx = Some(proposals_rx);
        self.log_provision = Some(Arc::clone(&provision));
        self.discovery_spawn = Some(Box::new(move |shutdown| {
            crate::discovery::spawn_probe(provision, topics_rx, proposals_tx, tick, shutdown)
        }));
    }

    /// Run as a `stair-rt` task. Cancelling it drops every stream sender, which
    /// a worker experiences as a stream end — not a shutdown verb, and not a
    /// reason for it to stop its tasks (P1.1 rule 6).
    pub fn spawn(self, parent: &CancellationToken) -> ServiceTask {
        ServiceTask::spawn_child(RECONCILE_LOOP_TASK, parent, |shutdown| self.run(shutdown))
    }

    /// Drive the loop until `shutdown` is cancelled.
    pub async fn run(mut self, shutdown: CancellationToken) {
        let mut discovery = self.discovery_spawn.take().map(|spawn| spawn(&shutdown));
        self.recover().await;
        let mut ticker = jittered_interval(self.tick);

        loop {
            // Arm order mirrors `barrier/worker.rs:518-526`: shutdown first,
            // then the mailboxes, then periodic work. Every arm is
            // cancellation-safe, so losing the race loses no event.
            let source = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                Some(command) = self.commands.recv() => {
                    self.handle_command(command).await;
                    Wake::Command
                }
                Some(event) = self.worker_events.recv() => {
                    self.handle_worker_event(event).await;
                    Wake::WorkerEvent
                }
                event = self.streams.next_event() => {
                    self.handle_stream_event(event).await;
                    Wake::StreamEvent
                }
                // Both fall through to the same pass. The bell cannot go dead
                // and spin this arm: its sender lives inside the store this
                // loop holds an `Arc` to.
                _ = self.bell.changed() => Wake::StoreChange,
                Some(proposals) = async {
                    match self.proposals_rx.as_mut() {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.write_binding_proposals(proposals).await;
                    Wake::Proposals
                }
                _ = ticker.tick() => Wake::Tick,
            };
            metrics::woke(source);
            let timer = Timer::start();
            self.reconcile_pass().await;
            metrics::reconciled(timer, self.registry.snapshot().len());
        }
        if let Some(task) = discovery.take() {
            let _ = task.shutdown().await;
        }
    }

    /// The §11 bracket. Boot **is** recovery: mint a new term, drop
    /// [`sched::AppliedPlan`], re-dial, and let the first pass diff against
    /// empty. Full re-push is correct — workers reset on the new stream
    /// (P1.1 rule 2). AppliedPlan is not persisted.
    ///
    /// Membership stays up throughout — `Register` / `Activate` / `Heartbeat`
    /// are registry writes and are never gated on `QueueStatus`, because a
    /// recovering controller must still let the fleet join. Only `ApplyPipeline`
    /// is refused; `DropPipeline` buffers in the mailbox and runs below.
    async fn recover(&mut self) {
        self.admission.mark_blocked(RECOVERING);
        // Per recovery, not per process (D12): a worker that survives the pass
        // is fenced out by the new term until it is re-dialed.
        self.term = mint_term_id();
        self.observed = Observed::empty();
        if let Some(org_sets) = self.org_sets.as_mut() {
            org_sets.clear();
        }
        self.transitional.clear();
        self.last_scheduled = None;
        self.retries.clear();
        self.serving.clear();
        self.streams.clear();

        // A cordon withholds work, not the control stream, so this is the
        // `Running` set rather than the placement snapshot. Dial failures leave
        // the worker `Reconnecting`: recovery does not block on stragglers.
        let workers = self.registry.running();
        for row in &workers {
            self.streams
                .dial(row, &self.term, self.term_seq, self.config_epoch);
        }
        tracing::info!(
            term = %self.term,
            workers = workers.len(),
            "controller recovery pass",
        );

        // A4: acks re-prove placement, so `Observed::empty` is right for it.
        // Nothing re-proves the applied plan, so it is read back instead.
        self.seed_last_assigned().await;
        self.rearm_failed_materializers().await;
        self.reopen_ready_servers().await;

        self.reconcile_pass().await;
        self.admission.mark_ready();
    }

    /// PD-RW11: retries live in memory, so a restart loses them. One retry for
    /// every `Failed` Materialize or Egress pipeline that still holds its spec.
    async fn rearm_failed_materializers(&mut self) {
        let desired = self.store.snapshot().await;
        for (_, doc) in desired.namespaces() {
            for pipeline in doc.pipelines.values() {
                let holds_spec = doc
                    .specs
                    .values()
                    .any(|spec| spec.pipeline_id == pipeline.pipeline_id);
                if matches!(
                    pipeline.kind,
                    PipelineKind::Materialize | PipelineKind::Egress
                ) && !(self.parks_egress && pipeline.kind == PipelineKind::Egress)
                    && pipeline.phase == ProvisionPhase::Failed
                    && holds_spec
                {
                    self.schedule_retry(pipeline.pipeline_id);
                }
            }
        }
    }

    /// D4 boot rule. The serving set lives in memory and a new term resets every worker, so a
    /// `Ready` pipeline of a serving kind goes back to `Provisioning` until its task sends
    /// `Serving` again. Runs before admission opens.
    async fn reopen_ready_servers(&mut self) {
        let desired = self.store.snapshot().await;
        for (ns, doc) in desired.namespaces() {
            for pipeline in doc.pipelines.values() {
                if pipeline.phase != ProvisionPhase::Ready
                    || pipeline.kind == PipelineKind::Provision
                    || (self.parks_egress && pipeline.kind == PipelineKind::Egress)
                    || is_inert_only(pipeline, doc)
                {
                    continue;
                }
                match self
                    .set_phase(ns, pipeline.pipeline_id, ProvisionPhase::Provisioning)
                    .await
                {
                    Ok(_) => {
                        self.serving.insert(pipeline.pipeline_id, BTreeSet::new());
                    }
                    Err(err) => tracing::warn!(
                        pipeline_id = pipeline.pipeline_id.get(),
                        error = &err as &dyn std::error::Error,
                        "could not reopen a ready pipeline at recovery",
                    ),
                }
            }
        }
    }

    /// U-RW15: a pipeline holding only inert specs has nothing to run, so it
    /// reaches `Ready` without a job.
    async fn settle_org_store_pipelines(&mut self, desired: &DesiredState) {
        for (ns, doc) in desired.namespaces() {
            for pipeline in doc.pipelines.values() {
                if is_inert_only(pipeline, doc)
                    && pipeline.phase == ProvisionPhase::Provisioning
                    && self
                        .set_phase(ns, pipeline.pipeline_id, ProvisionPhase::Ready)
                        .await
                        .is_ok()
                {
                    self.admission
                        .resolve(pipeline.pipeline_id, PhaseOutcome::Ready);
                }
            }
        }
    }

    /// Replace `last_assigned` with the durable rows desired state still owns
    /// (P2.17 A4). Boot is recovery, so this runs on both paths.
    ///
    /// The intersection with desired state is what makes a best-effort `forget`
    /// safe: a row whose pipeline is gone is never read, so no sweeper deletes
    /// it (A5). A `load` failure leaves the map empty — this pipeline degrades
    /// to the pre-P2.17 behaviour until its next apply, and the pass completes.
    async fn seed_last_assigned(&mut self) {
        let Some(store) = &self.applied_plans else {
            return;
        };
        let mut rows = match store.load().await {
            Ok(rows) => rows,
            Err(err) => {
                tracing::warn!(
                    error = &err as &dyn std::error::Error,
                    "applied plans not loaded; this pass diffs against nothing",
                );
                return;
            }
        };
        let desired = self.store.snapshot().await;
        rows.retain(|&pipeline_id, _| find_pipeline(&desired, pipeline_id).is_some());
        tracing::info!(pipelines = rows.len(), "seeded last applied plans");
        self.observed.last_assigned = rows;
    }

    /// Render desired state onto the fleet and push what `sched::diff` changed.
    ///
    /// Exactly one snapshot of each input per pass, held for the whole pass: a
    /// plan must never be built from two different points in time. Unchanged
    /// `(worker, scope)` pairs are omitted; an included empty `desired_set` is
    /// the stop signal (A-3). Provision places nothing and is not frozen.
    async fn reconcile_pass(&mut self) {
        self.fire_due_retries().await;
        self.release_due_handoffs();
        let desired = self.store.snapshot().await;
        self.settle_org_store_pipelines(&desired).await;
        self.publish_consuming_topics(&desired);
        self.bind_pg_streams(&desired).await;
        let workers = self.registry.snapshot();
        self.warn_parked(&desired);
        let (mut renderable, frozen) = partition_for_render(&desired, &self.observed);
        if self.parks_egress {
            renderable = without_egress(&renderable);
        }
        let Plan {
            mut per_scope,
            scheduled,
        } = self
            .planner
            .plan_with_last(&renderable, &workers, &self.observed.last_assigned);

        // Probe path (§7.2): nothing was rendered, so there is nothing to diff
        // against and nothing to observe.
        let Some(scheduled) = scheduled else {
            for (key, plan) in per_scope {
                self.push(key, plan, None, None).await;
            }
            return;
        };

        let delta = sched::diff(&self.observed.applied, &scheduled);
        self.seed_handoffs(delta.handoffs());
        log_diff(&delta);
        self.last_scheduled = Some(scheduled.clone());

        for key in delta
            .per_scope()
            .keys()
            .map(|&(w, s)| ScopeKey::from_sched(w, s))
        {
            if frozen.contains(&key.scope) {
                continue;
            }
            // A key the diff names but the pass did not render is a scope that
            // vanished; the default plan is the empty desired set that stops it
            // (A-3), so this branch needs no second shape.
            let plan = per_scope.remove(&key).unwrap_or_default();
            if self.holds_dest(&plan) {
                continue;
            }
            let org = scope_org(&desired, key.scope);
            self.push(key, plan, Some(&scheduled), org).await;
        }
    }

    fn publish_consuming_topics(&self, desired: &DesiredState) {
        let Some(tx) = &self.topics_tx else {
            return;
        };
        let map = crate::discovery::consuming_topics(desired);
        tx.send_if_modified(|current| {
            if current.as_ref() == &map {
                false
            } else {
                *current = Arc::new(map);
                true
            }
        });
    }

    /// Bind consuming specs from `describe`. No-op until [`Self::enable_discovery`].
    async fn bind_pg_streams(&mut self, desired: &DesiredState) {
        let Some(provision) = self.log_provision.as_ref() else {
            return;
        };
        let topics = crate::discovery::consuming_topics(desired);
        let proposals = match crate::discovery::inspect_proposals(provision.as_ref(), &topics).await
        {
            Ok(proposals) => proposals,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "stream describe failed"
                );
                return;
            }
        };
        for proposal in proposals {
            let Some((ns, mutation)) = crate::discovery::binding_write(desired, &proposal) else {
                continue;
            };
            if let Err(err) = self.store.apply(ns, None, mutation).await {
                tracing::warn!(
                    spec_id = proposal.spec_id.get(),
                    error = &err as &dyn std::error::Error,
                    "source binding write failed"
                );
            }
        }
    }

    /// Off-loop discovery's proposals, validated against this loop's snapshot
    /// and written as `SetPartitionBinding` (P2.10 §3.1 step 6).
    async fn write_binding_proposals(&mut self, proposals: Vec<crate::discovery::BindingProposal>) {
        if proposals.is_empty() {
            return;
        }
        let desired = self.store.snapshot().await;
        for proposal in proposals {
            let Some((ns, mutation)) = crate::discovery::binding_write(&desired, &proposal) else {
                continue;
            };
            if let Err(err) = self.store.apply(ns, None, mutation).await {
                tracing::warn!(
                    spec_id = proposal.spec_id.get(),
                    error = &err as &dyn std::error::Error,
                    "source binding write failed"
                );
            }
        }
    }

    /// Send one scope's full desired set and remember the ack it owes us.
    ///
    /// `scheduled` is `None` only on the probe path, which places nothing.
    ///
    /// `org` is the org the scope's tasks belong to; it joins the worker's set before the send
    /// (PD10).
    async fn push(
        &mut self,
        key: ScopeKey,
        plan: ScopePlan,
        scheduled: Option<&sched::Plan>,
        org: Option<OrgId>,
    ) {
        let stops = plan.desired_set.is_empty();
        if let (Some(org_sets), Some(org), false) = (self.org_sets.as_mut(), org, stops) {
            org_sets.assign(key.worker, key.scope, org);
        }
        let Some(version) = self.streams.push_scope(key.worker, key.scope, plan) else {
            return;
        };
        metrics::pushed(if stops {
            PushKind::Stop
        } else {
            PushKind::Apply
        });
        if let (Some(org_sets), true) = (self.org_sets.as_mut(), stops) {
            org_sets.stopping(key.worker, key.scope, version);
        }
        tracing::info!(
            worker_id = key.worker.get(),
            scope = key.scope.get(),
            version = version.get(),
            "pushed desired set",
        );
        if let Some(scheduled) = scheduled {
            self.observed.pushed(key, version, scheduled);
        }
    }

    /// Resolve one admitted command (§10). Every arm ends in exactly one reply
    /// on the caller's oneshot; a dropped receiver is ignored, because commands
    /// are not cancellable in P1.3.
    async fn handle_command(&mut self, command: ControllerCommand) {
        match command {
            ControllerCommand::ApplyPipeline {
                ns,
                pipeline_id,
                permit,
                acked,
            } => {
                let outcome = self.accept_pipeline(ns, pipeline_id).await;
                // The permit spans register->acked and no longer (§10.2);
                // dropping it here rather than at the end of the arm keeps that
                // statement next to the reply it bounds.
                drop(permit);
                let _ = acked.send(outcome);
            }
            ControllerCommand::DropPipeline {
                ns,
                pipeline_id,
                expected,
                public,
                done,
            } => {
                // Catalog rows go away; the following reconcile_pass diffs
                // against AppliedPlan and pushes an empty desired_set for
                // vanished scopes (A-3).
                let outcome =
                    if public && org_owned(self.store.snapshot().await.as_ref(), pipeline_id) {
                        Err(ApplyError::Reserved { pipeline_id })
                    } else {
                        self.delete_pipeline(&ns, pipeline_id, expected).await
                    };
                let _ = done.send(outcome);
            }
        }
    }

    /// The **acked** leg (D11): the loop has seen the pipeline and advanced it
    /// out of `Pending`.
    ///
    /// The leg still resolves at plan time — it does not wait for
    /// `AssignmentAck` (§9). A failure here is the unwinding half of §10.2's
    /// asymmetry. (Once a pipeline is accepted, later failure sets `Failed` and
    /// deletes nothing; that is [`Self::report_outcome`].)
    ///
    /// A Replace against an already-accepted pipeline is already
    /// `Provisioning`; unplace any leftover worker slot so the next pass
    /// can re-assign Sink/Batch.
    async fn accept_pipeline(&mut self, ns: Namespace, pipeline_id: PipelineId) -> CommandOutcome {
        let desired = self.store.snapshot().await;
        if let Some(doc) = desired.namespace(&ns)
            && let Some(pipeline) = doc.pipelines.get(&pipeline_id)
        {
            match pipeline.phase {
                ProvisionPhase::Provisioning => {
                    self.forget_placement(pipeline_id);
                    return Ok(Committed {
                        revision: doc.revision,
                        reserved: None,
                    });
                }
                ProvisionPhase::Ready | ProvisionPhase::Failed => {
                    self.forget_placement(pipeline_id);
                    return self
                        .set_phase(&ns, pipeline_id, ProvisionPhase::Provisioning)
                        .await;
                }
                ProvisionPhase::Pending => {}
            }
        }

        match self
            .set_phase(&ns, pipeline_id, ProvisionPhase::Provisioning)
            .await
        {
            Ok(committed) => Ok(committed),
            Err(err) => {
                tracing::warn!(
                    pipeline_id = pipeline_id.get(),
                    error = &err as &dyn std::error::Error,
                    "unwinding a pipeline the loop could not accept",
                );
                let _ = self.delete_pipeline(&ns, pipeline_id, None).await;
                Err(err)
            }
        }
    }

    /// A worker's verdict on a scope: write the terminal phase, then wake that
    /// pipeline's waiters (§9). The two are adjacent on purpose — the loop is
    /// the only writer, so nothing can observe one without the other.
    async fn report_outcome(&mut self, scope_id: u32, outcome: PhaseOutcome) {
        if ScopeId::new(scope_id) == PROBE_SCOPE {
            return; // The bootstrap probe has no pipeline behind it (D8).
        }
        let pipeline_id = PipelineId::new(scope_id);

        let desired = self.store.snapshot().await;
        let Some((ns, pipeline)) = find_pipeline(&desired, pipeline_id) else {
            tracing::warn!(
                scope = scope_id,
                "a worker reported on a scope with no pipeline",
            );
            return;
        };

        let settled = if pipeline.phase == outcome.phase() {
            Some(outcome)
        } else {
            match self.set_phase(ns, pipeline_id, outcome.phase()).await {
                Ok(_) => Some(outcome),
                Err(err) => {
                    let settled = already_settled(&err);
                    if settled.is_none() {
                        tracing::warn!(
                            pipeline_id = pipeline_id.get(),
                            error = &err as &dyn std::error::Error,
                            "could not record a worker's verdict",
                        );
                    }
                    settled
                }
            }
        };

        if let Some(settled) = settled {
            self.admission.resolve(pipeline_id, settled);
        }
    }

    /// The one place `ProvisionPhase` moves (D4). Unconditional `expected: None`
    /// is safe precisely because this is the only writer (P1.2 §8.2).
    async fn set_phase(
        &mut self,
        ns: &Namespace,
        pipeline_id: PipelineId,
        phase: ProvisionPhase,
    ) -> CommandOutcome {
        self.store
            .apply(
                ns.clone(),
                None,
                JobSpecMutation::SetProvisionPhase { pipeline_id, phase },
            )
            .await
    }

    /// The loop's other catalog mutation: a user's drop, and the unwind that
    /// borrows it. `expected` is the caller's optimistic-concurrency check —
    /// `None` for the unwind, which is undoing a write it just made.
    ///
    /// A committed delete settles waiters as `Failed` (L10) — one helper for
    /// both call sites, because the rows are gone and `Ready` can never arrive.
    async fn delete_pipeline(
        &mut self,
        ns: &Namespace,
        pipeline_id: PipelineId,
        expected: Option<Revision>,
    ) -> CommandOutcome {
        let committed = self
            .store
            .apply(
                ns.clone(),
                expected,
                JobSpecMutation::DeletePipeline { pipeline_id },
            )
            .await;
        if committed.is_ok() {
            self.admission.resolve(pipeline_id, PhaseOutcome::Failed);
            self.forget_pipeline(pipeline_id).await;
        }
        committed
    }

    /// Slot gone; keep last-assigned plan for Recreate.
    fn forget_placement(&mut self, pipeline_id: PipelineId) {
        self.observed.unplace_scope(ScopeId::from(pipeline_id));
        self.retries.remove(&pipeline_id);
        self.serving.remove(&pipeline_id);
    }

    /// Pipeline rows are gone — drop retry state and last plan.
    ///
    /// Do not unplace AppliedPlan: the next pass diffs against the vanished
    /// row and pushes the empty `desired_set` stop (A-3).
    ///
    /// The SQL row goes best effort (P2.17 A5): a row left behind is inert,
    /// because the seed only keeps pipelines the desired snapshot still holds.
    async fn forget_pipeline(&mut self, pipeline_id: PipelineId) {
        self.retries.remove(&pipeline_id);
        self.serving.remove(&pipeline_id);
        self.observed.last_assigned.remove(&pipeline_id);
        if let Some(store) = &self.applied_plans
            && let Err(err) = store.forget(pipeline_id).await
        {
            tracing::warn!(
                pipeline_id = pipeline_id.get(),
                error = &err as &dyn std::error::Error,
                "applied plan row not deleted",
            );
        }
    }

    /// `Serving` adds the instance and moves the pipeline to `Ready`. A pipeline that is not
    /// `Provisioning` or `Ready` (gone, `Failed`, `Pending`) records nothing.
    async fn on_serving(&mut self, worker: WorkerId, progress: &pb::worker::TaskProgress) {
        let pipeline_id = PipelineId::new(progress.scope_id);
        let desired = self.store.snapshot().await;
        let phase = find_pipeline(&desired, pipeline_id).map(|(_, pipeline)| pipeline.phase);
        if !matches!(
            phase,
            Some(ProvisionPhase::Provisioning | ProvisionPhase::Ready)
        ) {
            tracing::warn!(scope = progress.scope_id, ?phase, "serving report ignored");
            return;
        }
        self.serving
            .entry(pipeline_id)
            .or_default()
            .insert((worker, TaskId::from_packed(progress.task_id)));
        self.report_outcome(progress.scope_id, PhaseOutcome::Ready)
            .await;
    }

    /// Remove the matching instances of one pipeline. When none is left and the pipeline is
    /// `Ready`, it goes back to `Provisioning`. Resolves no admission waiter.
    async fn drop_serving(
        &mut self,
        pipeline_id: PipelineId,
        gone: impl Fn(&(WorkerId, TaskId)) -> bool,
    ) {
        let Some(set) = self.serving.get_mut(&pipeline_id) else {
            return;
        };
        set.retain(|entry| !gone(entry));
        if !set.is_empty() {
            return;
        }
        let desired = self.store.snapshot().await;
        if let Some((ns, pipeline)) = find_pipeline(&desired, pipeline_id)
            && pipeline.phase == ProvisionPhase::Ready
            && let Err(err) = self
                .set_phase(ns, pipeline_id, ProvisionPhase::Provisioning)
                .await
        {
            tracing::warn!(
                pipeline_id = pipeline_id.get(),
                error = &err as &dyn std::error::Error,
                "could not reopen a pipeline that stopped serving",
            );
        }
    }

    /// A worker's stream reset, expiry or leave: every instance it served is gone. Never
    /// touches placement.
    async fn drop_worker_serving(&mut self, worker: WorkerId) {
        let pipelines: Vec<PipelineId> = self
            .serving
            .iter()
            .filter(|(_, set)| set.iter().any(|(w, _)| *w == worker))
            .map(|(id, _)| *id)
            .collect();
        for pipeline_id in pipelines {
            self.drop_serving(pipeline_id, |(w, _)| *w == worker).await;
        }
    }

    /// Arm or continue the reconnect backoff for a Retryable incident.
    fn schedule_retry(&mut self, pipeline_id: PipelineId) {
        let incident = self
            .retries
            .entry(pipeline_id)
            .or_insert_with(|| RetryIncident {
                delays: Box::new(stair_control::backoff::reconnect(SmallRng::seed_from_u64(
                    rand::rng().random(),
                ))),
                due: None,
            });
        let delay = incident
            .delays
            .next()
            .expect("reconnect backoff is unbounded");
        incident.due = Some(Instant::now() + delay);
    }

    /// Due Retryable incidents: `Failed → Provisioning` so this pass can spawn.
    /// A `Deferred` pipeline is already `Provisioning`; clearing `due` is the gate.
    /// A pipeline that has served keeps its placement until now: unplacing it here makes
    /// the next pass re-push, and the incident stays so the delay keeps growing (L-SR1).
    async fn fire_due_retries(&mut self) {
        let now = Instant::now();
        let due: Vec<PipelineId> = self
            .retries
            .iter()
            .filter(|(_, incident)| incident.due.is_some_and(|due| due <= now))
            .map(|(id, _)| *id)
            .collect();

        for pipeline_id in due {
            if let Some(incident) = self.retries.get_mut(&pipeline_id) {
                incident.due = None;
            }
            let desired = self.store.snapshot().await;
            let Some((ns, pipeline)) = find_pipeline(&desired, pipeline_id) else {
                self.retries.remove(&pipeline_id);
                continue;
            };
            match pipeline.phase {
                ProvisionPhase::Failed => {
                    if let Err(err) = self
                        .set_phase(ns, pipeline_id, ProvisionPhase::Provisioning)
                        .await
                    {
                        tracing::warn!(
                            pipeline_id = pipeline_id.get(),
                            error = &err as &dyn std::error::Error,
                            "could not reopen a retryable pipeline",
                        );
                    }
                }
                ProvisionPhase::Ready | ProvisionPhase::Provisioning
                    if self.serving.contains_key(&pipeline_id) =>
                {
                    self.observed.unplace_scope(ScopeId::from(pipeline_id));
                }
                ProvisionPhase::Provisioning => {}
                ProvisionPhase::Ready | ProvisionPhase::Pending => {
                    self.retries.remove(&pipeline_id);
                }
            }
        }
    }

    /// A worker that reset or left runs nothing: placements and its org set go.
    fn forget_worker(&mut self, worker_id: WorkerId) {
        self.observed.forget_worker(worker_id);
        if let Some(org_sets) = self.org_sets.as_mut() {
            org_sets.forget_worker(worker_id);
        }
    }

    async fn handle_worker_event(&mut self, event: WorkerEvent) {
        match event {
            // Dial here and nowhere else: a worker becomes dialable exactly when
            // membership says `Starting -> Running`.
            WorkerEvent::Activated(worker_id) => match self.registry.get(worker_id) {
                Some(row) => self
                    .streams
                    .dial(&row, &self.term, self.term_seq, self.config_epoch),
                None => tracing::debug!(
                    worker_id = worker_id.get(),
                    "activated worker was swept before it could be dialed",
                ),
            },
            // A membership fact, so the stream goes too — the inverse never
            // holds (§5.2).
            WorkerEvent::Expired(worker_id) => {
                self.streams.remove(worker_id);
                self.forget_worker(worker_id);
                self.drop_worker_serving(worker_id).await;
            }
        }
    }

    async fn handle_stream_event(&mut self, event: StreamEvent) {
        match event {
            // A new session re-pushes because the worker reset itself (P1.1
            // rule 2). Forgetting that worker's acked placements makes
            // `sched::diff` emit a full set for it on this pass.
            StreamEvent::Connected(worker_id) => {
                self.forget_worker(worker_id);
                self.drop_worker_serving(worker_id).await;
            }
            StreamEvent::Reconnecting(_) | StreamEvent::Unreachable(_) => {}
            StreamEvent::Response(worker_id, response) => {
                self.handle_response(worker_id, response).await;
            }
        }
    }

    /// One worker-initiated message. An ack is not a precondition for progress
    /// and never flips a phase: `TaskProgress` and `ScopeFailure` may arrive
    /// before, without, or after the ack for the same version (§9).
    async fn handle_response(
        &mut self,
        worker_id: WorkerId,
        response: pb::worker::WorkerControlResponse,
    ) {
        let worker = worker_id.get();
        let Some(response) = response.response else {
            tracing::warn!(worker_id = worker, "empty control-stream response");
            return;
        };
        let scope = |scope_id| ScopeKey::new(worker_id, ScopeId::new(scope_id));

        match response {
            WireResponse::AssignmentAck(ack) => {
                tracing::debug!(
                    worker_id = worker,
                    scope = ack.scope_id,
                    version = ack.assignment_version,
                    acked = ack.task_ids.len(),
                    "assignment acked",
                );
                let version = AssignmentVersion::new(ack.assignment_version);
                self.observed.acked(scope(ack.scope_id), version);
                if let Some(org_sets) = self.org_sets.as_mut() {
                    org_sets.acked(worker_id, ScopeId::new(ack.scope_id), version);
                }
            }
            WireResponse::ScopeFailure(failure) => {
                tracing::warn!(
                    worker_id = worker,
                    scope = failure.scope_id,
                    score = failure.score,
                    error = failure.error,
                    object_name = failure.object_name.as_str(),
                    sqlstate = failure.sqlstate.as_str(),
                    redacted_message = failure.redacted_message.as_str(),
                    "scope failed",
                );
                self.on_scope_failure(worker_id, &failure).await;
            }
            // `Ready` keys off `Completed` (run to completion) or `Serving` (long
            // running), never off an ack (D1). `metrics` is opaque in P1.1.
            WireResponse::Progress(progress) if is_completed(&progress) => {
                self.forget_placement(PipelineId::new(progress.scope_id));
                self.report_outcome(progress.scope_id, PhaseOutcome::Ready)
                    .await;
            }
            WireResponse::Progress(progress) if is_serving(&progress) => {
                self.on_serving(worker_id, &progress).await;
            }
            WireResponse::Progress(progress) if is_deferred(&progress) => {
                // Stay Provisioning. Provision is no longer placed (P2.10 D2);
                // this arm is leftover for any remaining producer of Deferred.
                self.forget_placement(PipelineId::new(progress.scope_id));
            }
            // A graceful leave, not a failure: remove rather than retry, and let
            // Kubernetes restart the pod into a fresh registration (§6).
            WireResponse::Shutdown(_) => {
                tracing::info!(worker_id = worker, "worker left gracefully");
                self.streams.remove(worker_id);
                self.registry.remove(worker_id);
                self.forget_worker(worker_id);
                self.drop_worker_serving(worker_id).await;
            }
            WireResponse::Progress(_) | WireResponse::ScopeResetAck(_) => {}
            WireResponse::TaskStopped(stopped) => {
                self.handle_task_stopped(worker_id, stopped).await;
            }
            // The handshake consumed the one legal `InitAck` (P1.1 rule 1).
            WireResponse::InitAck(_) => {
                tracing::warn!(worker_id = worker, "unexpected mid-stream InitAck");
            }
        }
    }

    fn seed_handoffs(&mut self, handoffs: &[sched::PartitionHandoff]) {
        let deadline = Instant::now() + HANDOFF_TIMEOUT;
        for handoff in handoffs {
            self.transitional
                .entry(handoff.tp.clone())
                .or_insert(HandoffEntry {
                    prev_task: TaskId::from_packed(handoff.from.0.get()),
                    next_task: TaskId::from_packed(handoff.to.0.get()),
                    prev_worker: WorkerId::new(handoff.from.1.get()),
                    deadline,
                });
        }
    }

    fn release_due_handoffs(&mut self) {
        let now = Instant::now();
        let versions = self.fenced_worker_versions.clone();
        self.transitional.retain(|_, entry| {
            self.registry
                .get(entry.prev_worker)
                .is_some_and(|row| now < entry.deadline || Self::unfenced(&versions, &row))
        });
    }

    /// Gate is set and this worker's version is not listed.
    fn unfenced(versions: &[String], row: &WorkerRow) -> bool {
        !versions.is_empty() && !versions.contains(&row.version)
    }

    fn holds_dest(&self, plan: &ScopePlan) -> bool {
        plan.desired_set.iter().any(|task_id| {
            let held = self
                .transitional
                .values()
                .any(|entry| entry.next_task == *task_id);
            held && !self
                .observed
                .applied
                .instances()
                .contains_key(&sched::TaskId::from_packed(task_id.get()))
        })
    }

    /// A failure on a scope. Which path it takes depends on whether the pipeline has served
    /// (D4): never, today's `Failed` and backoff; a `Permanent` stop, `Failed` for good; a
    /// `Retryable` stop, keep the placement and retry when the delay is due (PD3).
    async fn on_scope_failure(&mut self, worker_id: WorkerId, failure: &pb::worker::ScopeFailure) {
        let pipeline_id = PipelineId::new(failure.scope_id);
        let task = failure.task_id.map(TaskId::from_packed);
        // With no `task_id` every instance of this worker on the scope is gone.
        let gone = |(worker, instance): &(WorkerId, TaskId)| {
            *worker == worker_id && task.is_none_or(|task| task == *instance)
        };
        if !self.serving.contains_key(&pipeline_id) {
            self.observed.unplace_scope(ScopeId::new(failure.scope_id));
            self.report_outcome(failure.scope_id, PhaseOutcome::Failed)
                .await;
            if is_retryable(failure.retry_hint) {
                self.schedule_retry(pipeline_id);
            } else {
                self.retries.remove(&pipeline_id);
            }
        } else if is_retryable(failure.retry_hint) {
            self.drop_serving(pipeline_id, gone).await;
            self.schedule_retry(pipeline_id);
        } else {
            self.serving.remove(&pipeline_id);
            self.retries.remove(&pipeline_id);
            self.observed.unplace_scope(ScopeId::new(failure.scope_id));
            self.report_outcome(failure.scope_id, PhaseOutcome::Failed)
                .await;
        }
    }

    async fn handle_task_stopped(&mut self, worker_id: WorkerId, stopped: pb::worker::TaskStopped) {
        let task_id = TaskId::from_packed(stopped.task_id);
        self.transitional
            .retain(|_, entry| entry.prev_task != task_id);
        self.drop_serving(PipelineId::new(stopped.scope_id), |entry| {
            *entry == (worker_id, task_id)
        })
        .await;
    }
}

/// What a rejected phase write says about the pipeline's real state (L10).
///
/// A terminal `from` means the pipeline settled before this report and must
/// still resolve its waiters — with the phase it is actually in, not the one
/// the report claimed. Every other rejection leaves them to the Foreground
/// deadline.
fn already_settled(err: &ApplyError) -> Option<PhaseOutcome> {
    match err {
        ApplyError::IllegalTransition { from, .. } => PhaseOutcome::of(*from),
        _ => None,
    }
}

fn is_completed(progress: &pb::worker::TaskProgress) -> bool {
    matches!(
        progress.progress,
        Some(pb::worker::task_progress::Progress::Completed(_))
    )
}

fn is_serving(progress: &pb::worker::TaskProgress) -> bool {
    matches!(
        progress.progress,
        Some(pb::worker::task_progress::Progress::Serving(_))
    )
}

fn is_deferred(progress: &pb::worker::TaskProgress) -> bool {
    matches!(
        progress.progress,
        Some(pb::worker::task_progress::Progress::Deferred(_))
    )
}

fn is_retryable(hint: i32) -> bool {
    matches!(
        pb::worker::RetryHint::try_from(hint),
        Ok(pb::worker::RetryHint::Retryable)
    )
}

fn log_diff(delta: &sched::PlanDiff) {
    if !delta.handoffs().is_empty() {
        tracing::debug!(
            count = delta.handoffs().len(),
            "scheduler partition handoffs"
        );
    }
    for warning in delta.warnings() {
        tracing::warn!(?warning, "scheduler diff warning");
    }
}

/// Resolve `(namespace, pipeline)` from a scope/pipeline id (namespace is not on the wire).
fn find_pipeline(
    desired: &DesiredState,
    pipeline_id: PipelineId,
) -> Option<(&Namespace, &Pipeline)> {
    desired.namespaces().find_map(|(ns, doc)| {
        doc.pipelines
            .get(&pipeline_id)
            .map(|pipeline| (ns, pipeline))
    })
}

/// The org whose tasks a scope carries; `None` for a scope outside an org namespace.
fn scope_org(desired: &DesiredState, scope: ScopeId) -> Option<OrgId> {
    match find_pipeline(desired, PipelineId::new(scope.get()))?.0 {
        Namespace::Org(org) => Some(org.clone()),
        _ => None,
    }
}

/// Every spec of the pipeline is inert and there is at least one: `OrgStore` in a `Provision`
/// pipeline (PD-RW14), `Operational` in a table pipeline (PD-RW15).
fn is_inert_only(pipeline: &Pipeline, doc: &NamespaceDoc) -> bool {
    let mut specs = doc
        .specs
        .values()
        .filter(|spec| spec.pipeline_id == pipeline.pipeline_id)
        .peekable();
    specs.peek().is_some()
        && specs.all(|spec| match spec.body {
            TaskSpec::OrgStore { .. } => pipeline.kind == PipelineKind::Provision,
            TaskSpec::Operational { .. } => pipeline.kind == PipelineKind::Materialize,
            _ => false,
        })
}

/// `desired` minus its `Egress` pipelines and their specs: they are not placed, and a running
/// one gets the empty desired set that stops it.
fn without_egress(desired: &DesiredState) -> DesiredState {
    desired
        .namespaces()
        .fold(DesiredState::default(), |kept, (ns, doc)| {
            let mut doc = NamespaceDoc::clone(doc);
            doc.pipelines
                .retain(|_, pipeline| pipeline.kind != PipelineKind::Egress);
            doc.specs
                .retain(|_, spec| doc.pipelines.contains_key(&spec.pipeline_id));
            doc.partition_bindings
                .retain(|spec_id, _| doc.specs.contains_key(spec_id));
            kept.with_namespace(ns.clone(), doc)
        })
}

/// Split the pass snapshot into pipelines `render` may place and scopes to freeze.
///
/// `Provisioning` and `Ready` pipelines are placed. Provision is never frozen (P2.10
/// D2): APPLY is a disposable controller run, not a worker slot. Sink / Batch
/// stay in RenderInput while Provisioning or Ready so an inventory change can emit
/// `PlanDiff.handoffs` (P2.3 §8). `Failed` is omitted — Permanent stays Failed
/// until Replace; a never-ready Retryable failure re-enters via backoff flipping
/// Failed → Provisioning.
fn partition_for_render(
    desired: &DesiredState,
    _observed: &Observed,
) -> (DesiredState, BTreeSet<ScopeId>) {
    let frozen = BTreeSet::new();
    let renderable = desired
        .namespaces()
        .fold(DesiredState::default(), |renderable, (ns, doc)| {
            renderable.with_namespace(ns.clone(), renderable_doc(doc, &frozen))
        });
    (renderable, frozen)
}

/// One namespace minus frozen and terminal pipelines.
///
/// [`ProvisionPhase::Provisioning`] and [`ProvisionPhase::Ready`] are placed: a
/// `Ready` pipeline that left the plan would get an empty desired set and its
/// healthy task would stop (A-3, D3). `Failed` stays out until a Retryable
/// backoff flips it to Provisioning — re-rendering Failed on every `ScopeFailure`
/// would be a hot retry loop for Permanent. Drop still stops running tasks:
/// deleting the row makes the scope vanish and `diff` emits an empty desired set.
/// Provision, `OrgStore` and `Operational` specs are skipped by `project()`
/// (P2.10 D2), so a `Ready` one still places nothing.
fn renderable_doc(doc: &NamespaceDoc, frozen: &BTreeSet<ScopeId>) -> NamespaceDoc {
    let pipelines: BTreeMap<_, _> = doc
        .pipelines
        .iter()
        .filter(|&(&id, pipeline)| {
            matches!(
                pipeline.phase,
                ProvisionPhase::Provisioning | ProvisionPhase::Ready
            ) && !frozen.contains(&ScopeId::from(id))
        })
        .map(|(&id, pipeline)| (id, pipeline.clone()))
        .collect();
    let specs: BTreeMap<_, _> = doc
        .specs
        .iter()
        .filter(|(_, spec)| pipelines.contains_key(&spec.pipeline_id))
        .map(|(&id, spec)| (id, spec.clone()))
        .collect();
    let partition_bindings = doc
        .partition_bindings
        .iter()
        .filter(|(spec_id, _)| specs.contains_key(spec_id))
        .map(|(&id, parts)| (id, parts.clone()))
        .collect();

    NamespaceDoc {
        revision: doc.revision,
        pipelines,
        specs,
        partition_bindings,
    }
}

/// Reconcile tick with a jittered first fire (avoids a fleet-wide thundering herd).
fn jittered_interval(period: Duration) -> Interval {
    let first = period.mul_f64(rand::rng().random_range(0.0..1.0));
    let mut ticker = tokio::time::interval_at(Instant::now() + first, period);
    // Level-triggered: skip catch-up ticks after a slow pass.
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticker
}

/// Fresh UUIDv4 term for this recovery. Hand-rolled on `rand` to avoid a `uuid` dep.
fn mint_term_id() -> TermId {
    let mut bytes: [u8; 16] = rand::rng().random();
    bytes[6] = (bytes[6] & 0x0f) | 0x40; // version 4
    bytes[8] = (bytes[8] & 0x3f) | 0x80; // RFC 4122 variant

    let hex = format!("{:032x}", u128::from_be_bytes(bytes));
    TermId::new(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32],
    ))
}

#[cfg(test)]
#[path = "loop_tests.rs"]
mod tests;
