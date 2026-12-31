// SPDX-License-Identifier: Apache-2.0
//! One lock per org, so an org apply and the public pipeline RPCs never interleave.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

/// D-RW25 rule 1: one entry per org id.
// shortcut: one entry per org id, never evicted; evict when the org count makes the map matter.
#[derive(Debug, Default)]
pub(crate) struct OrgLocks {
    orgs: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
}

impl OrgLocks {
    /// Waits for the org's lock. The guard owns it, so a spawned task can hold it.
    pub(crate) async fn acquire(&self, org: &str) -> OwnedMutexGuard<()> {
        let lock = {
            let mut orgs = self.orgs.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(orgs.entry(org.to_owned()).or_default())
        };
        lock.lock_owned().await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn one_org_waits_and_two_orgs_do_not() {
        let locks = OrgLocks::default();
        let held = locks.acquire("acme").await;

        let other = tokio::time::timeout(Duration::from_millis(50), locks.acquire("globex")).await;
        assert!(other.is_ok(), "another org must not wait");
        let same = tokio::time::timeout(Duration::from_millis(50), locks.acquire("acme")).await;
        assert!(same.is_err(), "the same org must wait");

        drop(held);
        let after = tokio::time::timeout(Duration::from_millis(50), locks.acquire("acme")).await;
        assert!(after.is_ok(), "release lets the next caller in");
    }
}
