// SPDX-License-Identifier: Apache-2.0
//! Role passwords, query tokens and service tokens the controller stores and delivers
//! (P12.44 D3, D8 to D10).

mod access;
mod identity;
mod seal;
mod service;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use rand::RngCore;
use stair_catalog::{CredentialStore, OrgId};
use stair_control::{AssignmentVersion, ScopeId, WorkerId};
use tokio::sync::watch;

pub(crate) use access::AccessTokenService;
pub(crate) use identity::{Caller, CallerKind, Identity, OrgIdentity, caller, only};
pub use seal::{SealError, Sealer, query_token_context, role_context};
pub(crate) use service::{CredentialService, revoke_source_tokens};

/// The store and the key every role reconciliation and credential handler uses.
#[derive(Clone)]
pub struct Credentials {
    /// Role rows, query-token rows and service-token rows.
    pub store: Arc<dyn CredentialStore>,
    /// The credential key that seals and opens the stored passwords and tokens.
    pub sealer: Arc<Sealer>,
}

impl Credentials {
    /// The store and the key.
    #[must_use]
    pub fn new(store: Arc<dyn CredentialStore>, sealer: Arc<Sealer>) -> Self {
        Self { store, sealer }
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("key_id", &self.sealer.id())
            .finish_non_exhaustive()
    }
}

impl PartialEq for Credentials {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.store, &other.store) && Arc::ptr_eq(&self.sealer, &other.sealer)
    }
}

impl Eq for Credentials {}

/// `bytes` random bytes as lowercase hex.
#[must_use]
pub fn random_hex(bytes: usize) -> String {
    let mut buffer = vec![0u8; bytes];
    rand::rng().fill_bytes(&mut buffer);
    buffer.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The orgs each worker runs tasks for (PD10).
pub(crate) type OrgSets = BTreeMap<WorkerId, BTreeSet<OrgId>>;

/// The loop's end of the org-set snapshot. An org joins a worker's set before the assignment
/// that names it leaves, and leaves it after the worker acknowledges the stop.
pub(crate) struct OrgSetWriter {
    snapshot: watch::Sender<OrgSets>,
    placed: BTreeMap<(WorkerId, ScopeId), OrgId>,
    stopping: BTreeMap<(WorkerId, ScopeId), AssignmentVersion>,
}

impl OrgSetWriter {
    /// An empty snapshot and the handlers' end of it.
    pub(crate) fn channel() -> (Self, watch::Receiver<OrgSets>) {
        let (snapshot, reader) = watch::channel(OrgSets::new());
        let writer = Self {
            snapshot,
            placed: BTreeMap::new(),
            stopping: BTreeMap::new(),
        };
        (writer, reader)
    }

    /// Call before the assignment of `scope` to `worker` is sent.
    pub(crate) fn assign(&mut self, worker: WorkerId, scope: ScopeId, org: OrgId) {
        self.stopping.remove(&(worker, scope));
        if self.placed.insert((worker, scope), org.clone()) != Some(org) {
            self.publish();
        }
    }

    /// Call after an empty assignment of `scope` to `worker` was sent as `version`.
    pub(crate) fn stopping(
        &mut self,
        worker: WorkerId,
        scope: ScopeId,
        version: AssignmentVersion,
    ) {
        if self.placed.contains_key(&(worker, scope)) {
            self.stopping.insert((worker, scope), version);
        }
    }

    /// The worker acknowledged `version` of `scope`.
    pub(crate) fn acked(&mut self, worker: WorkerId, scope: ScopeId, version: AssignmentVersion) {
        let key = (worker, scope);
        if self.stopping.get(&key).is_some_and(|stop| *stop <= version) {
            self.stopping.remove(&key);
            self.placed.remove(&key);
            self.publish();
        }
    }

    /// The worker reset or left: it runs nothing.
    pub(crate) fn forget_worker(&mut self, worker: WorkerId) {
        self.stopping.retain(|&(held, _), _| held != worker);
        let before = self.placed.len();
        self.placed.retain(|&(held, _), _| held != worker);
        if self.placed.len() != before {
            self.publish();
        }
    }

    /// Every worker reset (a recovery pass).
    pub(crate) fn clear(&mut self) {
        self.stopping.clear();
        if !self.placed.is_empty() {
            self.placed.clear();
            self.publish();
        }
    }

    fn publish(&self) {
        let mut sets = OrgSets::new();
        for ((worker, _), org) in &self.placed {
            sets.entry(*worker).or_default().insert(org.clone());
        }
        self.snapshot.send_replace(sets);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(version: u64) -> (WorkerId, ScopeId, AssignmentVersion) {
        (
            WorkerId::new(1),
            ScopeId::new(7),
            AssignmentVersion::new(version),
        )
    }

    fn set_of(reader: &watch::Receiver<OrgSets>, worker: WorkerId) -> Vec<String> {
        reader
            .borrow()
            .get(&worker)
            .map(|orgs| orgs.iter().map(|org| org.as_str().to_owned()).collect())
            .unwrap_or_default()
    }

    #[test]
    fn org_set_is_empty_until_the_first_assignment_and_has_the_org_before_the_send() {
        let (mut writer, reader) = OrgSetWriter::channel();
        let (worker, scope, _) = ids(1);
        assert!(reader.borrow().is_empty());

        writer.assign(worker, scope, OrgId::new("acme".to_owned()));

        assert_eq!(set_of(&reader, worker), ["acme"]);
    }

    #[test]
    fn org_set_keeps_the_org_until_the_worker_acks_the_stop() {
        let (mut writer, reader) = OrgSetWriter::channel();
        let (worker, scope, stop) = ids(2);
        writer.assign(worker, scope, OrgId::new("acme".to_owned()));
        writer.stopping(worker, scope, stop);

        writer.acked(worker, scope, AssignmentVersion::new(1));
        assert_eq!(
            set_of(&reader, worker),
            ["acme"],
            "an older ack does not release"
        );

        writer.acked(worker, scope, stop);
        assert!(set_of(&reader, worker).is_empty());
    }

    #[test]
    fn org_set_assignment_after_a_stop_cancels_the_release() {
        let (mut writer, reader) = OrgSetWriter::channel();
        let (worker, scope, stop) = ids(2);
        writer.assign(worker, scope, OrgId::new("acme".to_owned()));
        writer.stopping(worker, scope, stop);
        writer.assign(worker, scope, OrgId::new("acme".to_owned()));

        writer.acked(worker, scope, stop);

        assert_eq!(set_of(&reader, worker), ["acme"]);
    }

    #[test]
    fn org_set_forgets_a_worker_that_reset_and_every_worker_on_recovery() {
        let (mut writer, reader) = OrgSetWriter::channel();
        let (worker, scope, _) = ids(1);
        let other = WorkerId::new(2);
        writer.assign(worker, scope, OrgId::new("acme".to_owned()));
        writer.assign(other, scope, OrgId::new("beta".to_owned()));

        writer.forget_worker(worker);
        assert!(set_of(&reader, worker).is_empty());
        assert_eq!(set_of(&reader, other), ["beta"]);

        writer.clear();
        assert!(reader.borrow().is_empty());
    }
}
