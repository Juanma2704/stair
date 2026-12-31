// SPDX-License-Identifier: Apache-2.0
//! Per-org Flight statement permits (P12.43 PD6), in the shape of `OrgSessions`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::TableError;
use crate::model::OrgId;

pub(crate) struct FlightPermits {
    per_org: usize,
    wait: Duration,
    retry_after: Duration,
    orgs: Mutex<HashMap<OrgId, Arc<Semaphore>>>,
}

impl FlightPermits {
    pub(crate) fn new(per_org: usize, wait: Duration, retry_after: Duration) -> Self {
        Self {
            per_org,
            wait,
            retry_after,
            orgs: Mutex::new(HashMap::new()),
        }
    }

    /// Waits up to `wait` for one of the org's permits, in arrival order, then refuses with the
    /// retry hint (LR6). Another org's permits are its own, so it never waits behind this one.
    pub(crate) async fn acquire(&self, org: &OrgId) -> Result<OwnedSemaphorePermit, TableError> {
        let semaphore = {
            let mut orgs = self.orgs.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(
                orgs.entry(org.clone())
                    .or_insert_with(|| Arc::new(Semaphore::new(self.per_org))),
            )
        };
        let refused = TableError::Unavailable {
            retry_after: self.retry_after,
        };
        match tokio::time::timeout(self.wait, semaphore.acquire_owned()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_closed)) => {
                tracing::error!("flight permit semaphore closed");
                Err(refused)
            }
            Err(_elapsed) => Err(refused),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Duration = Duration::from_secs(10);
    const RETRY: Duration = Duration::from_secs(3);

    fn acme() -> OrgId {
        OrgId::new("acme")
    }

    #[tokio::test(start_paused = true)]
    async fn org_permits_a_statement_past_the_permits_waits_and_runs_when_one_frees() {
        let permits = Arc::new(FlightPermits::new(1, WAIT, RETRY));
        let held = permits.acquire(&acme()).await.expect("first");
        let waiting = {
            let permits = Arc::clone(&permits);
            tokio::spawn(async move { permits.acquire(&acme()).await })
        };

        tokio::time::sleep(WAIT - Duration::from_millis(1)).await;
        assert!(!waiting.is_finished(), "refused before the wait bound");
        drop(held);

        assert!(waiting.await.expect("join").is_ok(), "the freed permit");
    }

    #[tokio::test(start_paused = true)]
    async fn org_permits_a_statement_is_refused_once_the_wait_bound_passes() {
        let permits = FlightPermits::new(1, WAIT, RETRY);
        let _held = permits.acquire(&acme()).await.expect("first");
        let started = tokio::time::Instant::now();

        let refused = permits.acquire(&acme()).await;

        assert_eq!(
            refused.err(),
            Some(TableError::Unavailable { retry_after: RETRY })
        );
        assert_eq!(started.elapsed(), WAIT, "not queued past the bound");
    }

    #[tokio::test(start_paused = true)]
    async fn org_permits_another_org_never_waits_behind_a_busy_one() {
        let permits = FlightPermits::new(4, WAIT, RETRY);
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(permits.acquire(&acme()).await.expect("acme permit"));
        }
        let started = tokio::time::Instant::now();

        let other = permits.acquire(&OrgId::new("other")).await;

        assert!(other.is_ok());
        assert_eq!(
            started.elapsed(),
            Duration::ZERO,
            "the other org was slowed"
        );
    }

    #[test]
    fn org_permits_default_is_four_per_org_waiting_ten_seconds() {
        let bounds = crate::query::Bounds::default();
        assert_eq!(bounds.flight_statements_per_org, 4);
        assert_eq!(bounds.flight_permit_wait, Duration::from_secs(10));
    }
}
