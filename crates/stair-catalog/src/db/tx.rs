// SPDX-License-Identifier: Apache-2.0
//! Authority errors, the loss signal and the fence takeover statement (program PD1).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::watch;

use crate::BackendError;

/// Why an authority transition did not complete.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// A newer owner holds the fence (D2). Stop issuing transitions (D19).
    #[error("authority fenced by a newer owner")]
    Fenced,
    /// The transaction may have committed; re-run the same call (AUTH-15.7).
    #[error("authority transaction outcome unknown")]
    Unknown(#[source] BackendError),
    /// A keyed call named an absent or other-org attempt.
    #[error("no such attempt")]
    NoSuchAttempt,
    /// A publish named an absent change.
    #[error("no such change")]
    NoSuchChange,
    /// A publish named a record that is not publishable: a caller defect.
    #[error("change is not publishable")]
    NotPublishable,
    /// A stored row does not decode, or a caller broke a seam rule (lock order,
    /// write in a read, bad plan). A defect, not retried.
    #[error("authority defect: {0}")]
    Defect(&'static str),
    /// The owner kind is not supported yet (D22).
    #[error("owner kind not supported yet")]
    OwnerUnsupported,
}

impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        Self::Unknown(BackendError::from_source(
            "authority transaction failed",
            error,
        ))
    }
}

/// Why this process lost catalog ownership (D19).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LostReason {
    /// The Postgres advisory-lock session died.
    #[error("lock session died")]
    LockSession,
    /// A newer owner holds the fence epoch.
    #[error("fenced by a newer owner")]
    Fenced,
}

/// Resolves once ownership is lost: the lock session died or a transition
/// returned `Fenced`. Level-triggered, so late waiters resolve at once. The
/// first reason wins.
#[derive(Clone)]
pub(crate) struct Lost(Arc<watch::Sender<Option<LostReason>>>);

impl Lost {
    pub(crate) fn new() -> Self {
        Self(Arc::new(watch::channel(None).0))
    }

    pub(crate) fn raise(&self, reason: LostReason) {
        self.0.send_if_modified(|lost| {
            let first = lost.is_none();
            if first {
                *lost = Some(reason);
            }
            first
        });
    }

    pub(crate) async fn raised(&self) -> LostReason {
        // The sender lives in `self`, so `wait_for` cannot see a closed channel.
        let mut rx = self.0.subscribe();
        let lost = rx
            .wait_for(Option::is_some)
            .await
            .expect("sender lives in self");
        (*lost).expect("wait_for matched Some")
    }
}

/// A test body that runs after the fence compare: `true` commits, `false`
/// injects a SQL error.
pub type Hold = Pin<Box<dyn Future<Output = bool> + Send>>;

/// `UPDATE owner_fence` on connect: the new owner's epoch (CG4). `$1` becomes the
/// instance id if the catalog has none yet (D14).
pub(crate) const FENCE_TAKEOVER: &str = "UPDATE owner_fence \
     SET epoch = epoch + 1, instance = COALESCE(instance, $1) \
     WHERE id = 1 RETURNING epoch, instance";
