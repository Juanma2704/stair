// SPDX-License-Identifier: Apache-2.0
//! Namespace apply verbs. Behind `feature = "iceberg"`.
//!
//! The bridge executes typed ops. It does not diff, plan, or decide. Create
//! and drop converge on race: already-exists / not-found are outcomes.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use iceberg::{ErrorKind, NamespaceIdent};

use super::catalog::IcebergCatalog;
use super::error::IcebergError;

/// Result of [`IcebergCatalog::create_namespace`].
///
/// [`NamespaceCreated::AlreadyExisted`] is a successful race, not an error:
/// the REST catalog is the serialization point and the desired state is
/// achieved either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum NamespaceCreated {
    /// The namespace was created by this call.
    Created,
    /// Another caller won the create race; the namespace already existed.
    AlreadyExisted,
}

/// Result of [`IcebergCatalog::drop_namespace`].
///
/// [`NamespaceDropped::AlreadyGone`] is a successful race, not an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum NamespaceDropped {
    /// The namespace was dropped by this call.
    Dropped,
    /// Another caller won the drop race; the namespace was already gone.
    AlreadyGone,
}

impl IcebergCatalog {
    /// Create `ns`. [`ErrorKind::NamespaceAlreadyExists`] is an outcome, not
    /// an error.
    ///
    /// # Errors
    ///
    /// Classified [`IcebergError`] for any failure other than already-exists.
    pub async fn create_namespace(
        &self,
        ns: &NamespaceIdent,
        properties: &BTreeMap<String, String>,
    ) -> Result<NamespaceCreated, IcebergError> {
        let properties: HashMap<String, String> = properties.clone().into_iter().collect();
        match self.inner.create_namespace(ns, properties).await {
            Ok(_) => Ok(NamespaceCreated::Created),
            Err(err) if err.kind() == ErrorKind::NamespaceAlreadyExists => {
                Ok(NamespaceCreated::AlreadyExisted)
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Drop `ns`. [`ErrorKind::NamespaceNotFound`] is an outcome, not an error.
    ///
    /// A non-empty namespace is not a distinct upstream kind: REST maps it
    /// through the generic error path as [`IcebergError::Catalog`] with
    /// [`crate::RetryHint::Permanent`].
    ///
    /// # Errors
    ///
    /// [`IcebergError::Catalog`] (permanent) if the namespace is not empty.
    /// Other classified [`IcebergError`] for remaining catalog failures.
    pub async fn drop_namespace(
        &self,
        ns: &NamespaceIdent,
    ) -> Result<NamespaceDropped, IcebergError> {
        match self.inner.drop_namespace(ns).await {
            Ok(()) => Ok(NamespaceDropped::Dropped),
            Err(err) if err.kind() == ErrorKind::NamespaceNotFound => {
                Ok(NamespaceDropped::AlreadyGone)
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Always a typed refusal: upstream REST `update_namespace` is
    /// `FeatureUnsupported` in iceberg 0.10. Do not hand-roll HTTP around it.
    ///
    /// # Errors
    ///
    /// Always [`IcebergError::Unsupported`] with `op` `"update_namespace"`.
    #[allow(clippy::unused_async)]
    pub async fn set_namespace_properties(
        &self,
        ns: &NamespaceIdent,
        updates: &BTreeMap<String, String>,
        removals: &BTreeSet<String>,
    ) -> Result<(), IcebergError> {
        let _ = (ns, updates, removals);
        Err(unsupported_update_namespace())
    }
}

fn unsupported_update_namespace() -> IcebergError {
    IcebergError::Unsupported {
        op: "update_namespace".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::retry::RetryHint;

    #[test]
    fn set_namespace_properties_returns_unsupported() {
        let err = unsupported_update_namespace();
        assert!(matches!(
            &err,
            IcebergError::Unsupported { op } if op == "update_namespace"
        ));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
        assert_eq!(
            err.to_string(),
            "unsupported iceberg operation: update_namespace"
        );
    }

    #[test]
    fn create_and_drop_outcomes_are_distinct() {
        assert_ne!(NamespaceCreated::Created, NamespaceCreated::AlreadyExisted);
        assert_ne!(NamespaceDropped::Dropped, NamespaceDropped::AlreadyGone);
    }
}
