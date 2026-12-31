// SPDX-License-Identifier: Apache-2.0
//! Which orgs each worker served lately (P20.1 PD10). Kept in memory only.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use stair_catalog::OrgId;
use stair_control::WorkerId;
use stair_usage::{Clock, Timestamp};
use tokio::sync::watch;

use crate::credentials::OrgSets;

/// How long after an org leaves a worker's set the worker may still report for it.
const GRACE: Duration = Duration::from_secs(2 * 60 * 60);

pub(crate) struct RecentAssignments {
    current: watch::Receiver<OrgSets>,
    /// When each pair was last seen in the worker's set.
    last_seen: Mutex<BTreeMap<(WorkerId, OrgId), Timestamp>>,
}

impl RecentAssignments {
    pub(crate) fn new(current: watch::Receiver<OrgSets>) -> Self {
        Self {
            current,
            last_seen: Mutex::default(),
        }
    }

    /// Records every change of the sets until their writer is gone.
    pub(crate) async fn follow(&self, mut sets: watch::Receiver<OrgSets>, clock: &dyn Clock) {
        let mut previous = sets.borrow_and_update().clone();
        loop {
            let changed = sets.changed().await;
            let next = sets.borrow_and_update().clone();
            self.record(&previous, &next, clock.now());
            if changed.is_err() {
                return;
            }
            previous = next;
        }
    }

    /// One change at `now`: a pair in `previous` was held until now, one in `next` still is.
    pub(crate) fn record(&self, previous: &OrgSets, next: &OrgSets, now: Timestamp) {
        let mut last_seen = self
            .last_seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (worker, orgs) in previous.iter().chain(next) {
            for org in orgs {
                last_seen.insert((*worker, org.clone()), now);
            }
        }
        last_seen.retain(|_, seen| *seen >= now - GRACE);
    }

    /// Whether `worker` holds `org` now, or did within two hours of `stop`.
    pub(crate) fn served(&self, worker: WorkerId, org: &OrgId, stop: Timestamp) -> bool {
        let held_now = self
            .current
            .borrow()
            .get(&worker)
            .is_some_and(|orgs| orgs.contains(org));
        held_now
            || self
                .last_seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&(worker, org.clone()))
                .is_some_and(|seen| *seen >= stop - GRACE)
    }
}
