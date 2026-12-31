// SPDX-License-Identifier: Apache-2.0
//! Iceberg REST catalog client (Lakekeeper).
//!
//! [`IcebergConfig`], identifiers, and [`IcebergError`] compile with default
//! features. Catalog, namespace, and table verbs arrive behind
//! `feature = "iceberg"`.

mod config;
mod error;
mod ids;

#[cfg(feature = "iceberg")]
mod catalog;
#[cfg(feature = "iceberg")]
mod commit;
#[cfg(feature = "iceberg")]
mod counted;
#[cfg(feature = "iceberg")]
mod maintain;
#[cfg(feature = "iceberg")]
mod namespace;
#[cfg(feature = "iceberg")]
mod pin;
#[cfg(feature = "iceberg")]
mod reset;
#[cfg(feature = "iceberg")]
pub mod size;
#[cfg(feature = "iceberg")]
mod table;

pub use config::{IcebergAuth, IcebergConfig};
pub use error::IcebergError;
pub use ids::{CatalogName, LakeTableRef};

#[cfg(feature = "iceberg")]
pub use ::iceberg::table::Table;
#[cfg(feature = "iceberg")]
pub use ::iceberg::transaction::AddColumn;
#[cfg(feature = "iceberg")]
pub use ::iceberg::{NamespaceIdent, TableCreation, TableIdent};
#[cfg(feature = "iceberg")]
pub use catalog::{IcebergCatalog, TableCreated};
#[cfg(feature = "iceberg")]
pub use ids::{parse_namespace, parse_table_ref};
#[cfg(feature = "iceberg")]
pub use maintain::{ORPHAN_AGE_FLOOR, PrincipalId};
#[cfg(feature = "iceberg")]
pub use namespace::{NamespaceCreated, NamespaceDropped};
#[cfg(feature = "iceberg")]
pub use pin::{PinPolicy, PinReason, SnapshotPin, select_pin};
#[cfg(feature = "iceberg")]
pub use reset::{ResetOutcome, stale_rebuild_tags};
#[cfg(feature = "iceberg")]
pub use table::{TableLayoutStats, layout_stats};
