// SPDX-License-Identifier: Apache-2.0
//! [`CatalogStoreBackend`] selection and the [`JobSpecStore`] contract.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::watch;

use crate::{
    ApplyError, CatalogUrl, Committed, DesiredState, JobSpecMutation, Namespace, NamespaceDoc,
    Revision,
};

/// Which SQL database the store talks to. `Mem` is in-memory SQLite (tests);
/// `Sql` picks SQLite or Postgres from the URL scheme.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogStoreBackend {
    /// `sqlite::memory:` — single connection that is never reaped (recycling
    /// would wipe the database).
    Mem,
    /// `sqlite://...` or `postgres://...` / `postgresql://...`. In-memory
    /// SQLite URLs are rejected; use [`Self::Mem`].
    Sql { url: CatalogUrl },
}

/// Desired-state store. Reads are infallible (write-through cache);
/// [`Self::apply`] is the only mutating, fallible path.
#[async_trait]
pub trait JobSpecStore: Send + Sync + 'static {
    /// Whole-store snapshot for one reconcile pass.
    async fn snapshot(&self) -> Arc<DesiredState>;

    /// Single namespace, for apply's read-modify-write.
    async fn namespace(&self, ns: Namespace) -> Option<Arc<NamespaceDoc>>;

    /// Persist, bump revision, wake watchers — under one write lock.
    async fn apply(
        &self,
        ns: Namespace,
        expected: Option<Revision>,
        mutation: JobSpecMutation,
    ) -> Result<Committed, ApplyError>;

    /// Payload-free wake: "re-snapshot", never "here is what changed".
    fn watch(&self) -> watch::Receiver<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Compiles only if `JobSpecStore` is object-safe (`Arc<dyn JobSpecStore>`).
    struct NoopStore {
        watch_rx: watch::Receiver<()>,
    }

    #[async_trait]
    impl JobSpecStore for NoopStore {
        async fn snapshot(&self) -> Arc<DesiredState> {
            Arc::new(DesiredState::default())
        }

        async fn namespace(&self, _ns: Namespace) -> Option<Arc<NamespaceDoc>> {
            None
        }

        async fn apply(
            &self,
            _ns: Namespace,
            _expected: Option<Revision>,
            _mutation: JobSpecMutation,
        ) -> Result<Committed, ApplyError> {
            Err(ApplyError::Backend(crate::BackendError::new(
                "noop store never persists",
            )))
        }

        fn watch(&self) -> watch::Receiver<()> {
            self.watch_rx.clone()
        }
    }

    #[tokio::test]
    async fn job_spec_store_is_object_safe() {
        let (_tx, rx) = watch::channel(());
        let store: Arc<dyn JobSpecStore> = Arc::new(NoopStore { watch_rx: rx });

        let snapshot = store.snapshot().await;
        assert!(snapshot.namespaces().next().is_none());
    }
}
