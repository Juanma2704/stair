// SPDX-License-Identifier: Apache-2.0
//! [`AppliedPlanStore`]: sibling ledger holding the last [`ProvisionConfig`]
//! an apply run reported `Ready` for (P2.17 A1).
//!
//! Same database as [`crate::JobSpecStore`], own migration, own transaction.
//! Writes do not bump [`crate::Revision`] or ring
//! [`crate::JobSpecStore::watch`]: this is observed state, not a wish.

use std::collections::BTreeMap;

use async_trait::async_trait;

use crate::{BackendError, PipelineId, ProvisionConfig};

/// Store-level failure for an applied-plan row. Modelled on
/// [`crate::LogicalTableError`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AppliedPlanError {
    /// SQL (or other backend) failure. Never a codec failure.
    #[error(transparent)]
    Backend(#[from] BackendError),
    /// A stored column could not produce a legal [`ProvisionConfig`], or a
    /// [`ProvisionConfig`] could not be encoded into one — which is what a
    /// [`crate::SecretRef::Literal`] credential does, by construction (G4).
    #[error("failed to decode {column}")]
    Decode {
        /// SQL column name. Schema, not customer data.
        column: &'static str,
    },
    /// A newer owner holds the fence epoch (D1). Nothing was written.
    #[error("a newer controller leads")]
    Fenced,
}

/// Durable last-applied-plan ledger. Implemented by [`crate::SqlJobSpecStore`]
/// alongside [`crate::JobSpecStore`]; do not add these methods to that trait.
///
/// Reads go to SQL, not to the write-through [`crate::DesiredState`] cache.
#[async_trait]
pub trait AppliedPlanStore: Send + Sync + 'static {
    /// Every row. Total: no org filter, no paging — the one caller reconciles
    /// every namespace in one pass.
    ///
    /// # Errors
    ///
    /// [`AppliedPlanError::Backend`] on SQL failure.
    /// [`AppliedPlanError::Decode`] when a stored column cannot produce a
    /// legal [`ProvisionConfig`].
    async fn load(&self) -> Result<BTreeMap<PipelineId, ProvisionConfig>, AppliedPlanError>;

    /// Upsert one pipeline's plan.
    ///
    /// # Errors
    ///
    /// [`AppliedPlanError::Decode`] when `config` cannot be encoded, which
    /// includes a [`crate::SecretRef::Literal`] password; no row is written.
    /// [`AppliedPlanError::Fenced`] when a newer owner leads; no row is written.
    /// [`AppliedPlanError::Backend`] on SQL failure.
    async fn put(
        &self,
        pipeline_id: PipelineId,
        config: &ProvisionConfig,
    ) -> Result<(), AppliedPlanError>;

    /// Drop one pipeline's plan. An absent id is [`Ok`].
    ///
    /// # Errors
    ///
    /// [`AppliedPlanError::Fenced`] when a newer owner leads; the row stays.
    /// [`AppliedPlanError::Backend`] on SQL failure.
    async fn forget(&self, pipeline_id: PipelineId) -> Result<(), AppliedPlanError>;
}

/// JSON for one row's `config` column. A [`crate::SecretRef::Literal`]
/// password fails here, before any SQL (G4).
pub(crate) fn encode(config: &ProvisionConfig) -> Result<String, AppliedPlanError> {
    serde_json::to_string(config).map_err(|_| AppliedPlanError::Decode { column: "config" })
}

/// Typed rows from `(pipeline_id, config)` pairs.
pub(crate) fn decode(
    rows: Vec<(i64, String)>,
) -> Result<BTreeMap<PipelineId, ProvisionConfig>, AppliedPlanError> {
    rows.into_iter()
        .map(|(pipeline_id, config)| {
            let pipeline_id = u32::try_from(pipeline_id).map_err(|_| AppliedPlanError::Decode {
                column: "pipeline_id",
            })?;
            let config = serde_json::from_str(&config)
                .map_err(|_| AppliedPlanError::Decode { column: "config" })?;
            Ok((PipelineId::new(pipeline_id), config))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    /// Compiles only if `AppliedPlanStore` is object-safe.
    struct NoopStore;

    #[async_trait]
    impl AppliedPlanStore for NoopStore {
        async fn load(&self) -> Result<BTreeMap<PipelineId, ProvisionConfig>, AppliedPlanError> {
            Ok(BTreeMap::new())
        }

        async fn put(
            &self,
            _pipeline_id: PipelineId,
            _config: &ProvisionConfig,
        ) -> Result<(), AppliedPlanError> {
            Ok(())
        }

        async fn forget(&self, _pipeline_id: PipelineId) -> Result<(), AppliedPlanError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn applied_plan_store_is_object_safe() {
        let store: Arc<dyn AppliedPlanStore> = Arc::new(NoopStore);
        assert!(store.load().await.expect("noop store loads").is_empty());
    }

    #[test]
    fn a_negative_pipeline_id_decodes_as_decode_not_backend() {
        let err =
            decode(vec![(-1, "{}".to_owned())]).expect_err("negative ids are not PipelineIds");
        assert!(matches!(
            err,
            AppliedPlanError::Decode {
                column: "pipeline_id"
            }
        ));
    }
}
