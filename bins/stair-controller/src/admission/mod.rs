// SPDX-License-Identifier: Apache-2.0
//! `ApplyPipeline` / `DropPipeline` admission (`PHASE1_P1.3_CONTROLLER.md` §10).
//!
//! Spine: check → parse → register → admit → enqueue → acked; Foreground then
//! waits for `ready`. [`AdmissionHandle`] is the loop's half (status + waiters only).

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use stair_catalog::{
    ApplyError, JobSpecMutation, JobSpecStore, Namespace, PipelineId, ProvisionPhase, Revision,
};
use stair_control::pb;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::time::Instant;
use tonic::metadata::MetadataMap;
use tonic::{Code, Status};

use crate::command::{CommandReply, CommandSender, ControllerCommand};

mod locks;
mod spec;

pub(crate) use locks::OrgLocks;
use spec::{ApplyRequest, DropRequest, incoming_source_topics};
pub use spec::{ApplySpec, CreateType, SpecEntry};

/// Closed before the first recovery pass finishes.
pub const BOOTING: &str = "controller is still booting";
/// Closed during a recovery bracket.
pub const RECOVERING: &str = "controller is recovering";

const STOPPING: &str = "controller is shutting down";
/// Never echo backend errors (may contain connection strings / SQL).
const OPAQUE_BACKEND: &str = "catalog store failure";
/// Honour deadlines slightly early so the client gets our status, not a transport cancel.
const DEADLINE_MARGIN: Duration = Duration::from_millis(50);
const GRPC_TIMEOUT: &str = "grpc-timeout";

/// The other end of a channel hung up — the controller is shutting down.
const fn stopping() -> AdmissionError {
    AdmissionError::Unavailable(STOPPING)
}

type WaiterMap = BTreeMap<PipelineId, Vec<oneshot::Sender<PhaseOutcome>>>;

/// Whether admission is serving.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueStatus {
    /// Apply refused with `UNAVAILABLE`; drops are exempt.
    Blocked(&'static str),
    /// Serving.
    Ready,
}

/// Terminal provisioning outcome for waiters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhaseOutcome {
    /// Every task reported `Completed`.
    Ready,
    /// The scope failed.
    Failed,
}

impl PhaseOutcome {
    /// Catalog phase written for this outcome.
    #[must_use]
    pub const fn phase(self) -> ProvisionPhase {
        match self {
            Self::Ready => ProvisionPhase::Ready,
            Self::Failed => ProvisionPhase::Failed,
        }
    }

    /// Inverse of [`Self::phase`]; `None` while still in flight.
    #[must_use]
    pub const fn of(phase: ProvisionPhase) -> Option<Self> {
        match phase {
            ProvisionPhase::Ready => Some(Self::Ready),
            ProvisionPhase::Failed => Some(Self::Failed),
            ProvisionPhase::Pending | ProvisionPhase::Provisioning => None,
        }
    }

    fn into_result(self, pipeline_id: PipelineId) -> Result<(), AdmissionError> {
        match self {
            Self::Ready => Ok(()),
            Self::Failed => Err(AdmissionError::Failed(pipeline_id)),
        }
    }
}

/// Waiters for a pipeline's terminal phase (shared by gate + loop).
#[derive(Debug, Clone, Default)]
pub struct ReadyWaiters {
    inner: Arc<Mutex<WaiterMap>>,
}

impl ReadyWaiters {
    /// Enrol before reading the store so the wait is race-free without a shared lock.
    fn register(&self, pipeline_id: PipelineId) -> oneshot::Receiver<PhaseOutcome> {
        let (tx, rx) = oneshot::channel();
        let mut waiters = self.lock();
        let slot = waiters.entry(pipeline_id).or_default();
        // Reap senders left by callers that already resolved or timed out.
        slot.retain(|waiter| !waiter.is_closed());
        slot.push(tx);
        rx
    }

    /// Wake waiters for `pipeline_id` (idempotent).
    fn resolve(&self, pipeline_id: PipelineId, outcome: PhaseOutcome) {
        if let Entry::Occupied(entry) = self.lock().entry(pipeline_id) {
            for waiter in entry.remove() {
                let _ = waiter.send(outcome);
            }
        }
    }

    // Ignore poison: one map edit; panic hook aborts on real bugs first.
    fn lock(&self) -> MutexGuard<'_, WaiterMap> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Loop half of [`AdmissionGate`]: availability + waiter wakes; cannot admit.
#[derive(Debug, Clone)]
pub struct AdmissionHandle {
    status: Arc<watch::Sender<QueueStatus>>,
    waiters: ReadyWaiters,
}

impl AdmissionHandle {
    /// Close admission for a recovery pass.
    pub fn mark_blocked(&self, reason: &'static str) {
        self.status.send_replace(QueueStatus::Blocked(reason));
    }

    /// Reopen after recovery has pushed a full desired set.
    pub fn mark_ready(&self) {
        self.status.send_replace(QueueStatus::Ready);
    }

    /// Wake the `ready` leg after the loop wrote the phase.
    pub fn resolve(&self, pipeline_id: PipelineId, outcome: PhaseOutcome) {
        self.waiters.resolve(pipeline_id, outcome);
    }

    /// Current availability.
    #[must_use]
    pub fn status(&self) -> QueueStatus {
        *self.status.borrow()
    }
}

/// Why a request was refused. Maps to gRPC via the `From` impl below.
#[derive(Debug, thiserror::Error)]
pub enum AdmissionError {
    /// Admission closed, or the controller is stopping.
    #[error("{0}")]
    Unavailable(&'static str),
    /// Parse / validation failure.
    #[error("{0}")]
    Invalid(String),
    /// Store rejected the write.
    #[error(transparent)]
    Catalog(#[from] ApplyError),
    /// Foreground timed out; rows survive (re-apply with `if_not_exists` rejoins).
    #[error("pipeline {} was not ready before the deadline", .0.get())]
    Deadline(PipelineId),
    /// Foreground settled as `Failed`; rows survive.
    #[error("pipeline {} failed to provision", .0.get())]
    Failed(PipelineId),
    /// The id belongs to an org apply, not to a public caller (D-RW25 rule 2).
    #[error("pipeline {} is owned by an org apply", .0.get())]
    Refused(PipelineId),
}

/// An id inside an org run or a table's own reservation, live or dropped.
pub(crate) fn org_owned(desired: &stair_catalog::DesiredState, id: PipelineId) -> bool {
    desired.reservations().any(|row| {
        (row.first..=row.last).contains(&id) && (row.first < row.last || row.table_id.is_some())
    })
}

impl From<AdmissionError> for Status {
    fn from(err: AdmissionError) -> Self {
        // Never echo a backend error verbatim (may contain connection strings / SQL).
        if let AdmissionError::Catalog(ApplyError::Backend(_)) = &err {
            return Self::new(Code::Internal, OPAQUE_BACKEND.to_owned());
        }
        let code = match &err {
            AdmissionError::Unavailable(_) => Code::Unavailable,
            AdmissionError::Invalid(_) => Code::InvalidArgument,
            AdmissionError::Deadline(_) => Code::DeadlineExceeded,
            AdmissionError::Failed(_) => Code::Aborted,
            AdmissionError::Refused(_) => Code::FailedPrecondition,
            AdmissionError::Catalog(err) => catalog_code(err),
        };
        Self::new(code, err.to_string())
    }
}

const fn catalog_code(err: &ApplyError) -> Code {
    match err {
        ApplyError::RevisionConflict { .. } => Code::Aborted,
        ApplyError::AlreadyExists { .. } => Code::AlreadyExists,
        ApplyError::NotFound { .. } => Code::NotFound,
        ApplyError::IllegalTransition { .. } => Code::FailedPrecondition,
        ApplyError::Reserved { .. } => Code::AlreadyExists,
        ApplyError::InvalidSpec { .. } => Code::InvalidArgument,
        ApplyError::IdsExhausted { .. } => Code::ResourceExhausted,
        ApplyError::Backend(_) => Code::Internal,
        ApplyError::Fenced => Code::Unavailable,
    }
}

/// Parse `grpc-timeout` into a controller deadline (`None` if absent/invalid).
#[must_use]
pub fn request_deadline(metadata: &MetadataMap) -> Option<Instant> {
    let raw = metadata.get(GRPC_TIMEOUT)?.to_str().ok()?;
    let (value, unit) = raw.split_at(raw.len().checked_sub(1)?);
    let value: u64 = value.parse().ok()?;
    let timeout = match unit {
        "H" => Duration::from_secs(value.checked_mul(3600)?),
        "M" => Duration::from_secs(value.checked_mul(60)?),
        "S" => Duration::from_secs(value),
        "m" => Duration::from_millis(value),
        "u" => Duration::from_micros(value),
        "n" => Duration::from_nanos(value),
        _ => return None,
    };
    Some(Instant::now() + timeout.saturating_sub(DEADLINE_MARGIN))
}

enum Registration {
    /// Continue to admit + enqueue.
    Created,
    /// `if_not_exists` join; skip admit/enqueue.
    Joined(Revision),
}

/// Admission above the store. Loop gets only [`AdmissionHandle`].
#[derive(Clone)]
pub struct AdmissionGate {
    store: Arc<dyn JobSpecStore>,
    commands: CommandSender,
    permits: Arc<Semaphore>,
    handle: AdmissionHandle,
    locks: Arc<OrgLocks>,
}

impl fmt::Debug for AdmissionGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdmissionGate")
            .field("status", &self.handle.status())
            .field("available_permits", &self.permits.available_permits())
            .finish_non_exhaustive()
    }
}

impl AdmissionGate {
    /// Starts `Blocked`; recovery reopens admission.
    #[must_use]
    pub fn new(store: Arc<dyn JobSpecStore>, commands: CommandSender, permits: usize) -> Self {
        let (status, _rx) = watch::channel(QueueStatus::Blocked(BOOTING));

        Self {
            store,
            commands,
            permits: Arc::new(Semaphore::new(permits)),
            handle: AdmissionHandle {
                status: Arc::new(status),
                waiters: ReadyWaiters::default(),
            },
            locks: Arc::default(),
        }
    }

    /// The one lock map of this gate: the org service and the public entries share it.
    pub(crate) fn org_locks(&self) -> &OrgLocks {
        &self.locks
    }

    /// Clone into the reconcile loop before spawning.
    #[must_use]
    pub fn handle(&self) -> AdmissionHandle {
        self.handle.clone()
    }

    /// Admit a create. `deadline` is mandatory for [`CreateType::Foreground`].
    ///
    /// # Errors
    ///
    /// [`AdmissionError`] — callers map via `From` → `Status`.
    pub async fn apply_pipeline(
        &self,
        req: pb::control::ApplyPipelineRequest,
        deadline: Option<Instant>,
    ) -> Result<Revision, AdmissionError> {
        self.check_open()?;
        let request = ApplyRequest::parse(req)?;
        let revision = self.register_and_dispatch(&request).await?;
        self.finish_apply(&request, revision, deadline).await
    }

    /// Renders a registered pipeline again from scratch, so its tasks start with the specs the
    /// catalog holds now: a changed spec `input` alone does not change a task's identity.
    ///
    /// # Errors
    ///
    /// [`AdmissionError`] — `Unavailable` while the gate is blocked.
    pub(crate) async fn restart_pipeline(
        &self,
        ns: Namespace,
        pipeline_id: PipelineId,
    ) -> Result<Revision, AdmissionError> {
        self.check_open()?;
        let permit = self.admit().await?;
        self.dispatch(|acked| ControllerCommand::ApplyPipeline {
            ns,
            pipeline_id,
            permit,
            acked,
        })
        .await
    }

    /// The `ApplyPipeline` RPC. Internal kinds and org-owned ids are refused
    /// (D-RW25 rule 2). The check and the registration run in one spawned task
    /// that owns the org lock, so a caller that leaves cannot split them.
    ///
    /// # Errors
    ///
    /// [`AdmissionError`] — `Invalid` for an internal spec, `Refused` for an org-owned id.
    pub async fn apply_pipeline_public(
        &self,
        req: pb::control::ApplyPipelineRequest,
        deadline: Option<Instant>,
    ) -> Result<Revision, AdmissionError> {
        self.check_open()?;
        let request = ApplyRequest::parse(req)?;
        if request.holds_internal_spec() {
            return Err(AdmissionError::Invalid(
                "OrgStore and Materialize specs are written only by an org apply".to_owned(),
            ));
        }
        let gate = self.clone();
        let guarded = tokio::spawn(async move {
            let _guard = gate.locks.acquire(request.org()).await;
            gate.refuse_org_owned(request.pipeline_id).await?;
            let revision = gate.register_and_dispatch(&request).await?;
            Ok::<_, AdmissionError>((request, revision))
        });
        let (request, revision) = guarded.await.map_err(|_| stopping())??;
        self.finish_apply(&request, revision, deadline).await
    }

    async fn register_and_dispatch(
        &self,
        request: &ApplyRequest,
    ) -> Result<Revision, AdmissionError> {
        match self.register(request).await? {
            Registration::Created => {
                let permit = self.admit().await?;
                self.dispatch(|acked| ControllerCommand::ApplyPipeline {
                    ns: request.ns.clone(),
                    pipeline_id: request.pipeline_id,
                    permit,
                    acked,
                })
                .await
            }
            Registration::Joined(revision) => Ok(revision),
        }
    }

    /// The lock is never held here: a Foreground wait outlasts any one write.
    async fn finish_apply(
        &self,
        request: &ApplyRequest,
        revision: Revision,
        deadline: Option<Instant>,
    ) -> Result<Revision, AdmissionError> {
        if request.create_type == CreateType::Foreground {
            self.await_ready(request, deadline).await?;
        }
        Ok(revision)
    }

    async fn refuse_org_owned(&self, pipeline_id: PipelineId) -> Result<(), AdmissionError> {
        if org_owned(self.store.snapshot().await.as_ref(), pipeline_id) {
            return Err(AdmissionError::Refused(pipeline_id));
        }
        Ok(())
    }

    /// Delete a pipeline. No permit; exempt from `Blocked` (buffers until the loop resumes).
    ///
    /// # Errors
    ///
    /// [`AdmissionError`] — typically `NotFound` / revision conflict.
    pub async fn drop_pipeline(
        &self,
        req: pb::control::DropPipelineRequest,
    ) -> Result<Revision, AdmissionError> {
        let request = DropRequest::parse(req)?;
        self.dispatch_drop(&request, false).await
    }

    /// The `DropPipeline` RPC: an org-owned id is refused, under the org lock, in
    /// a spawned task that holds it until the loop replies.
    ///
    /// # Errors
    ///
    /// [`AdmissionError::Refused`] for an org-owned id, else as [`Self::drop_pipeline`].
    pub async fn drop_pipeline_public(
        &self,
        req: pb::control::DropPipelineRequest,
    ) -> Result<Revision, AdmissionError> {
        let request = DropRequest::parse(req)?;
        let gate = self.clone();
        tokio::spawn(async move {
            let _guard = gate.locks.acquire(request.org()).await;
            gate.refuse_org_owned(request.pipeline_id).await?;
            gate.dispatch_drop(&request, true).await
        })
        .await
        .map_err(|_| stopping())?
    }

    async fn dispatch_drop(
        &self,
        request: &DropRequest,
        public: bool,
    ) -> Result<Revision, AdmissionError> {
        self.dispatch(|done| ControllerCommand::DropPipeline {
            ns: request.ns.clone(),
            pipeline_id: request.pipeline_id,
            expected: request.expected,
            public,
            done,
        })
        .await
    }

    fn check_open(&self) -> Result<(), AdmissionError> {
        match self.handle.status() {
            QueueStatus::Ready => Ok(()),
            QueueStatus::Blocked(reason) => Err(AdmissionError::Unavailable(reason)),
        }
    }

    async fn register(&self, request: &ApplyRequest) -> Result<Registration, AdmissionError> {
        reject_duplicate_source_topics(&*self.store, request).await?;
        let created = self
            .store
            .apply(request.ns.clone(), request.expected, request.create.clone())
            .await;

        match created {
            Ok(_) => Ok(Registration::Created),
            Err(ApplyError::AlreadyExists { .. }) if request.expected.is_some() => {
                let specs = match &request.create {
                    JobSpecMutation::CreatePipeline { specs, .. } => specs.clone(),
                    _ => {
                        return Err(AdmissionError::Invalid(
                            "internal: apply parse did not produce CreatePipeline".to_owned(),
                        ));
                    }
                };
                self.store
                    .apply(
                        request.ns.clone(),
                        request.expected,
                        JobSpecMutation::ReplacePipelineSpecs {
                            pipeline_id: request.pipeline_id,
                            specs,
                        },
                    )
                    .await?;
                Ok(Registration::Created)
            }
            Err(ApplyError::AlreadyExists { .. }) if request.if_not_exists => {
                // Join an in-flight / Ready create. A Failed pipeline must be
                // enqueued so accept_pipeline can flip it back to Provisioning.
                if matches!(
                    self.settled_outcome(request).await,
                    Some(PhaseOutcome::Failed)
                ) {
                    Ok(Registration::Created)
                } else {
                    Ok(Registration::Joined(self.revision_of(&request.ns).await))
                }
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn admit(&self) -> Result<OwnedSemaphorePermit, AdmissionError> {
        let timer = stair_metrics::Timer::start();
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| stopping());
        crate::metrics::admitted(timer);
        permit
    }

    /// Shared apply/drop enqueue: full mailbox parks; closed channel → stopping.
    async fn dispatch(
        &self,
        command: impl FnOnce(CommandReply) -> ControllerCommand,
    ) -> Result<Revision, AdmissionError> {
        let (reply, outcome) = oneshot::channel();

        self.commands
            .send(command(reply))
            .await
            .map_err(|_| stopping())?;

        outcome
            .await
            .map_err(|_| stopping())?
            .map(|committed| committed.revision)
            .map_err(AdmissionError::from)
    }

    async fn await_ready(
        &self,
        request: &ApplyRequest,
        deadline: Option<Instant>,
    ) -> Result<(), AdmissionError> {
        let deadline = deadline.ok_or_else(|| {
            AdmissionError::Invalid("a Foreground apply must carry a request deadline".to_owned())
        })?;

        // Register before snapshot so a flip between these lines still wakes us.
        let woken = self.handle.waiters.register(request.pipeline_id);
        if let Some(outcome) = self.settled_outcome(request).await {
            return outcome.into_result(request.pipeline_id);
        }

        match tokio::time::timeout_at(deadline, woken).await {
            Ok(Ok(outcome)) => outcome.into_result(request.pipeline_id),
            Ok(Err(_)) => Err(stopping()),
            // Rows stay; re-apply with if_not_exists rejoins.
            Err(_) => Err(AdmissionError::Deadline(request.pipeline_id)),
        }
    }

    async fn settled_outcome(&self, request: &ApplyRequest) -> Option<PhaseOutcome> {
        let phase = self
            .store
            .namespace(request.ns.clone())
            .await?
            .pipelines
            .get(&request.pipeline_id)?
            .phase;
        PhaseOutcome::of(phase)
    }

    async fn revision_of(&self, ns: &Namespace) -> Revision {
        self.store
            .namespace(ns.clone())
            .await
            .map_or_else(Revision::default, |doc| doc.revision)
    }
}

async fn reject_duplicate_source_topics(
    store: &dyn JobSpecStore,
    request: &ApplyRequest,
) -> Result<(), AdmissionError> {
    let incoming = incoming_source_topics(&request.create);
    if incoming.is_empty() {
        return Ok(());
    }
    let snapshot = store.snapshot().await;
    for (ns, doc) in snapshot.namespaces() {
        for spec in doc.specs.values() {
            if spec.pipeline_id == request.pipeline_id && *ns == request.ns {
                continue;
            }
            let Some(existing) = crate::discovery::source_topic(&spec.body) else {
                continue;
            };
            if incoming.iter().any(|t| t == existing) {
                return Err(AdmissionError::Invalid(format!(
                    "source topic {} is already consumed by another spec",
                    existing.as_str()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
