// SPDX-License-Identifier: Apache-2.0
//! In-memory worker membership (`PHASE1_P1.3_CONTROLLER.md` §5).
//!
//! # Surface
//!
//! - [`WorkerRegistry`] is `Arc`-shared; the `RwLock` is inside so callers use
//!   `&self` and never hold a guard across `.await`. Handlers/sweeper write;
//!   the loop only reads.
//! - Placement: [`WorkerRegistry::snapshot`] (`Running && schedulable`). Dial
//!   set: [`WorkerRegistry::running`] (cordon withholds work, not connectivity).
//! - [`WorkerEvents`] is the only producer half; the loop owns the receiver.
//!
//! Stream liveness is separate from TTL — a broken stream never mutates rows;
//! expiry removes a row regardless of stream state. Rows are not durable: after
//! controller restart, `Heartbeat` returns `NOT_FOUND` and workers re-register.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use stair_control::pb;
use stair_control::{ResourceGroup, WorkerId, ct_eq};
use stair_rt::{CancellationToken, ServiceTask};
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;

/// Membership → loop mailbox depth. Producers park when full; the loop drains first.
pub const WORKER_EVENT_MAILBOX_CAP: usize = 64;

const TTL_SWEEPER_TASK: &str = "ttl-sweeper";
/// Random bytes in a worker's secret.
const SECRET_BYTES: usize = 32;

/// Dial target for a worker's `StairWorker` service (`Ord` map key; validated port).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HostAddress {
    host: String,
    port: u16,
}

impl HostAddress {
    /// Build from already-validated parts.
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }

    /// Hostname or IP.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// `StairWorker` port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// `http://host:port` for control-stream dial.
    pub fn http_uri(&self) -> String {
        format!("http://{}:{}", self.host, self.port)
    }
}

impl fmt::Display for HostAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.host, self.port)
    }
}

/// Invalid `RegisterWorker` host.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidHost {
    /// Missing or empty hostname.
    #[error("host address is required")]
    Missing,
    /// Wire `uint32` port does not fit `u16`.
    #[error("port {0} is out of range")]
    PortOutOfRange(u32),
}

impl TryFrom<pb::common::HostAddress> for HostAddress {
    type Error = InvalidHost;

    fn try_from(host: pb::common::HostAddress) -> Result<Self, Self::Error> {
        if host.host.trim().is_empty() {
            return Err(InvalidHost::Missing);
        }
        let port = u16::try_from(host.port).map_err(|_| InvalidHost::PortOutOfRange(host.port))?;
        Ok(Self::new(host.host, port))
    }
}

/// Membership lifecycle: `Starting` until activate, then `Running`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerState {
    /// Registered, not yet activated.
    Starting,
    /// Activated; placeable when schedulable.
    Running,
}

/// One membership row.
#[derive(Debug, Clone)]
pub struct WorkerRow {
    /// Controller-minted id (not the host — pod IPs are reused).
    pub worker_id: WorkerId,
    /// Where to dial `StairWorker`.
    pub host: HostAddress,
    /// Advertised task slots.
    pub slots: u32,
    /// Placement / cordon group.
    pub resource_group: ResourceGroup,
    /// Worker build version (telemetry).
    pub version: String,
    /// Flight SQL port the worker reported at registration. `None` when it serves no queries.
    pub query_port: Option<u16>,
    /// `Starting` until `ActivateWorker`.
    pub state: WorkerState,
    /// Cordon flag; kept across same-host re-register (operator decision).
    pub schedulable: bool,
    /// Swept once this instant has passed.
    pub expire_at: Instant,
}

impl WorkerRow {
    /// Activated and not cordoned.
    pub fn is_placeable(&self) -> bool {
        self.state == WorkerState::Running && self.schedulable
    }
}

/// Result of `RegisterWorker`.
///
/// [`Registered::Reused`] keeps the id stable for rendezvous, but the old
/// stream is dead — caller must emit [`WorkerEvent::Expired`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "a reused registration must emit WorkerEvent::Expired for the dead stream"]
pub enum Registered {
    /// Newly minted id.
    Fresh(WorkerId),
    /// Existing host id, flipped back to `Starting`.
    Reused(WorkerId),
}

impl Registered {
    /// Id returned to the worker.
    pub fn worker_id(self) -> WorkerId {
        match self {
            Self::Fresh(worker_id) | Self::Reused(worker_id) => worker_id,
        }
    }
}

/// Result of `ActivateWorker` (idempotent; only a real transition emits an event).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "only a real transition may emit WorkerEvent::Activated"]
pub enum Activated {
    /// `Starting → Running`.
    Transitioned,
    /// Already `Running`.
    AlreadyRunning,
}

/// Unknown worker id — cue to re-register after controller restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("unknown worker {}", .0.get())]
pub struct UnknownWorker(pub WorkerId);

/// Membership facts for the reconcile loop (no cordon event — tick reads the flag).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerEvent {
    /// Dial this worker.
    Activated(WorkerId),
    /// Row gone (TTL or same-host restart): drop stream and re-render.
    Expired(WorkerId),
}

/// Producing half of the [`WorkerEvent`] channel (membership + sweeper).
#[derive(Debug, Clone)]
pub struct WorkerEvents {
    tx: mpsc::Sender<WorkerEvent>,
}

impl WorkerEvents {
    /// Both halves; the loop takes the receiver by value.
    pub fn channel() -> (Self, mpsc::Receiver<WorkerEvent>) {
        let (tx, rx) = mpsc::channel(WORKER_EVENT_MAILBOX_CAP);
        (Self { tx }, rx)
    }

    /// Send to the loop; drop quietly if the receiver is gone (shutdown).
    pub async fn emit(&self, event: WorkerEvent) {
        if self.tx.send(event).await.is_err() {
            tracing::debug!(
                ?event,
                "no reconcile loop is listening; worker event dropped"
            );
        }
    }
}

/// Membership rows + TTL. Lock is a field so mutations never `.await` under it.
#[derive(Debug)]
pub struct WorkerRegistry {
    ttl: Duration,
    inner: RwLock<Inner>,
}

#[derive(Debug, Default)]
struct Inner {
    last_id: u32,
    workers: BTreeMap<WorkerId, WorkerRow>,
    by_host: BTreeMap<HostAddress, WorkerId>,
    /// SHA-256 of the secret `RegisterWorker` returned (P12.44 D9). Never the secret.
    secret_hashes: BTreeMap<WorkerId, [u8; 32]>,
}

impl Inner {
    /// Remove a row from both maps, or neither.
    fn take(&mut self, worker_id: WorkerId) -> Option<WorkerRow> {
        let row = self.workers.remove(&worker_id)?;
        self.by_host.remove(&row.host);
        self.secret_hashes.remove(&worker_id);
        Some(row)
    }
}

impl WorkerRegistry {
    /// An empty registry whose rows expire `ttl` after their last heartbeat.
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            inner: RwLock::new(Inner::default()),
        }
    }

    /// Mint a `Starting` row, or reuse the one already registered for `host`.
    pub fn register(
        &self,
        host: HostAddress,
        slots: u32,
        resource_group: ResourceGroup,
        version: String,
    ) -> Registered {
        let expire_at = self.deadline();
        let mut inner = self.write();

        if let Some(worker_id) = inner.by_host.get(&host).copied() {
            let row = inner
                .workers
                .get_mut(&worker_id)
                .expect("BUG: by_host and workers are only ever written together");
            row.slots = slots;
            row.resource_group = resource_group;
            row.version = version;
            row.state = WorkerState::Starting;
            row.expire_at = expire_at;
            return Registered::Reused(worker_id);
        }

        // Ids are dense from 1: zero is never a valid worker, so an unset
        // `uint32 worker_id` on the wire cannot address a real row.
        inner.last_id += 1;
        let worker_id = WorkerId::new(inner.last_id);
        inner.by_host.insert(host.clone(), worker_id);
        inner.workers.insert(
            worker_id,
            WorkerRow {
                worker_id,
                host,
                slots,
                resource_group,
                version,
                query_port: None,
                state: WorkerState::Starting,
                schedulable: true,
                expire_at,
            },
        );
        Registered::Fresh(worker_id)
    }

    /// `Starting → Running`, idempotently.
    ///
    /// # Errors
    ///
    /// [`UnknownWorker`] if the row is gone.
    pub fn activate(&self, worker_id: WorkerId) -> Result<Activated, UnknownWorker> {
        self.with_row(worker_id, |row| match row.state {
            WorkerState::Running => Activated::AlreadyRunning,
            WorkerState::Starting => {
                row.state = WorkerState::Running;
                Activated::Transitioned
            }
        })
    }

    /// Bump the TTL and nothing else.
    ///
    /// # Errors
    ///
    /// [`UnknownWorker`] if the row is gone.
    pub fn heartbeat(&self, worker_id: WorkerId) -> Result<(), UnknownWorker> {
        let expire_at = self.deadline();
        self.with_row(worker_id, |row| row.expire_at = expire_at)
    }

    /// Flip the cordon flag (no event — the reconcile tick reads a fresh snapshot).
    ///
    /// # Errors
    ///
    /// [`UnknownWorker`] if the row is gone.
    pub fn set_schedulable(
        &self,
        worker_id: WorkerId,
        schedulable: bool,
    ) -> Result<(), UnknownWorker> {
        self.with_row(worker_id, |row| row.schedulable = schedulable)
    }

    /// Remove a row (graceful `Shutdown` — no reconnect).
    pub fn remove(&self, worker_id: WorkerId) -> Option<WorkerRow> {
        self.write().take(worker_id)
    }

    /// Drop rows with `expire_at <= now`. `now` is injected so tests need no real sleep.
    pub fn expire_before(&self, now: Instant) -> Vec<WorkerId> {
        let mut inner = self.write();
        let expired: Vec<WorkerId> = inner
            .workers
            .values()
            .filter(|row| row.expire_at <= now)
            .map(|row| row.worker_id)
            .collect();
        for worker_id in &expired {
            inner.take(*worker_id);
        }
        expired
    }

    /// Placement input: `Running && schedulable`.
    pub fn snapshot(&self) -> Vec<WorkerRow> {
        self.rows_where(WorkerRow::is_placeable)
    }

    /// Activated workers (including cordoned) — recovery dial set.
    pub fn running(&self) -> Vec<WorkerRow> {
        self.rows_where(|row| row.state == WorkerState::Running)
    }

    /// Record the Flight SQL port a worker reported; `None` clears it.
    pub fn set_query_port(
        &self,
        worker_id: WorkerId,
        port: Option<u16>,
    ) -> Result<(), UnknownWorker> {
        self.with_row(worker_id, |row| row.query_port = port)
    }

    /// `http://host:port` of the Flight SQL service of the lowest-id activated worker that
    /// serves one. One address only: the Table API holds one endpoint (P13.1 B-13).
    pub fn query_address(&self) -> Option<String> {
        // shortcut: the lowest id wins and there is no spreading, upgrade when the Table API
        // balances over several workers.
        self.running()
            .into_iter()
            .filter_map(|row| {
                row.query_port
                    .map(|port| (row.worker_id.get(), row.host, port))
            })
            .min_by_key(|(id, _, _)| *id)
            .map(|(_, host, port)| format!("http://{}:{port}", host.host()))
    }

    /// A new random secret for `worker_id`; the registry keeps its hash and the worker's earlier
    /// secret stops working.
    ///
    /// # Errors
    ///
    /// [`UnknownWorker`] if the row is gone.
    pub fn issue_secret(&self, worker_id: WorkerId) -> Result<String, UnknownWorker> {
        let secret = crate::credentials::random_hex(SECRET_BYTES);
        let hash = Sha256::digest(secret.as_bytes()).into();
        let mut inner = self.write();
        if !inner.workers.contains_key(&worker_id) {
            return Err(UnknownWorker(worker_id));
        }
        inner.secret_hashes.insert(worker_id, hash);
        Ok(secret)
    }

    /// Whether `presented` hashes to the secret issued to `worker_id`, in constant time.
    pub fn secret_matches(&self, worker_id: WorkerId, presented: &str) -> bool {
        let digest = Sha256::digest(presented.as_bytes());
        self.read()
            .secret_hashes
            .get(&worker_id)
            .is_some_and(|hash| ct_eq(hash, &digest))
    }

    /// Lookup one row.
    pub fn get(&self, worker_id: WorkerId) -> Option<WorkerRow> {
        self.read().workers.get(&worker_id).cloned()
    }

    fn deadline(&self) -> Instant {
        Instant::now() + self.ttl
    }

    fn with_row<T>(
        &self,
        worker_id: WorkerId,
        edit: impl FnOnce(&mut WorkerRow) -> T,
    ) -> Result<T, UnknownWorker> {
        let mut inner = self.write();
        let row = inner
            .workers
            .get_mut(&worker_id)
            .ok_or(UnknownWorker(worker_id))?;
        Ok(edit(row))
    }

    fn rows_where(&self, keep: impl Fn(&WorkerRow) -> bool) -> Vec<WorkerRow> {
        self.read()
            .workers
            .values()
            .filter(|row| keep(row))
            .cloned()
            .collect()
    }

    // Poisoning is ignored rather than propagated: every critical section here
    // is a single map edit that leaves no torn invariant, and the process-wide
    // panic hook aborts on real bugs before a poisoned lock could be observed.
    fn read(&self) -> RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Shared arrange helper for unit tests that need a placeable row.
#[cfg(test)]
pub(crate) fn test_row(worker_id: u32, host: HostAddress) -> WorkerRow {
    WorkerRow {
        worker_id: WorkerId::new(worker_id),
        host,
        slots: 4,
        resource_group: stair_control::ResourceGroup::new("default"),
        version: "0.1.0".to_owned(),
        query_port: None,
        state: WorkerState::Running,
        schedulable: true,
        expire_at: Instant::now() + Duration::from_secs(15),
    }
}

/// TTL sweeper: expire stale rows and emit [`WorkerEvent::Expired`].
pub fn spawn_ttl_sweeper(
    registry: Arc<WorkerRegistry>,
    events: WorkerEvents,
    period: Duration,
    parent: &CancellationToken,
) -> ServiceTask {
    ServiceTask::spawn_child(TTL_SWEEPER_TASK, parent, move |shutdown| async move {
        let mut ticker = tokio::time::interval(period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                _ = ticker.tick() => {
                    for worker_id in registry.expire_before(Instant::now()) {
                        tracing::warn!(worker_id = worker_id.get(), "worker TTL expired");
                        events.emit(WorkerEvent::Expired(worker_id)).await;
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_address_parses_from_the_wire() {
        let wire = pb::common::HostAddress {
            host: "worker-0.stair".to_owned(),
            port: 6700,
        };

        let host = HostAddress::try_from(wire).expect("valid host");

        assert_eq!(host.http_uri(), "http://worker-0.stair:6700");
        assert_eq!(host.to_string(), "worker-0.stair:6700");
    }

    #[test]
    fn host_address_rejects_empty_host_and_oversized_port() {
        let empty = pb::common::HostAddress {
            host: "  ".to_owned(),
            port: 6700,
        };
        let wide = pb::common::HostAddress {
            host: "worker-0".to_owned(),
            port: 70_000,
        };

        assert_eq!(HostAddress::try_from(empty), Err(InvalidHost::Missing));
        assert_eq!(
            HostAddress::try_from(wide),
            Err(InvalidHost::PortOutOfRange(70_000))
        );
    }
}
