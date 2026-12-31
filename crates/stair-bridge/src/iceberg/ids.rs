// SPDX-License-Identifier: Apache-2.0
//! Catalog label and the qualified-ref parse edge.

use std::fmt;

use serde::Deserialize;
use serde::Serialize;
use sha2::{Digest, Sha256};

#[cfg(any(test, feature = "iceberg"))]
use super::error::IcebergError;

#[cfg(feature = "iceberg")]
use ::iceberg::{NamespaceIdent, TableIdent};

#[cfg(any(test, feature = "iceberg"))]
const UNIT_SEPARATOR: char = '\u{1F}';

/// Crate-local catalog label. Descriptive: logs and `RestCatalogBuilder::load`.
/// Not part of identity comparison.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CatalogName(String);

impl CatalogName {
    /// Wrap `value`.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Borrow the inner string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for CatalogName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CatalogName").field(&self.0).finish()
    }
}

impl fmt::Display for CatalogName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for CatalogName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// A Lake table on the controller-to-worker wires. No Iceberg types, so the
/// controller's lowering and the worker's config decode compile without the
/// `iceberg` feature (P12.37 PD1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LakeTableRef {
    /// Org namespace in the catalog.
    pub namespace: String,
    /// Table name inside the namespace.
    pub table: String,
}

impl LakeTableRef {
    /// The key index id of a CDC mirror generation (P12.38 D-CDC5). The index describes one
    /// Iceberg table's files, and every generation is its own table, so it needs its own id.
    #[must_use]
    pub fn key_index_id(&self) -> [u8; 16] {
        let digest = Sha256::new()
            .chain_update(self.namespace.as_bytes())
            .chain_update([0])
            .chain_update(self.table.as_bytes())
            .finalize();
        let mut id = [0; 16];
        id.copy_from_slice(&digest[..16]);
        id
    }
}

#[cfg(feature = "iceberg")]
impl LakeTableRef {
    /// The catalog identifier.
    ///
    /// # Errors
    ///
    /// [`IcebergError::Config`] when a level is empty or holds `.` or `\x1F`.
    pub fn ident(&self) -> Result<TableIdent, IcebergError> {
        let namespace = parse_namespace(&[self.namespace.as_str()])?;
        validate_level(&self.table)?;
        Ok(TableIdent::new(namespace, self.table.clone()))
    }
}

/// Refuse empty levels, `.` inside a level, and the REST unit separator.
#[cfg(any(test, feature = "iceberg"))]
pub(crate) fn validate_level(level: &str) -> Result<(), IcebergError> {
    if level.is_empty() {
        return Err(IcebergError::config("namespace"));
    }
    if level.contains('.') {
        return Err(IcebergError::config("namespace"));
    }
    if level.contains(UNIT_SEPARATOR) {
        return Err(IcebergError::config("namespace"));
    }
    Ok(())
}

/// `"namespace.table"` or `"a.b.table"` → [`TableIdent`].
///
/// Refuses an unqualified name: this client has no default namespace.
///
/// # Errors
///
/// [`IcebergError::Config`] when the ref is unqualified, a level is empty, a
/// level contains `.`, or a level contains the REST unit separator `\x1F`.
#[cfg(feature = "iceberg")]
pub fn parse_table_ref(qualified: &str) -> Result<TableIdent, IcebergError> {
    let Some((namespace, name)) = qualified.rsplit_once('.') else {
        return Err(IcebergError::config("table_ref"));
    };
    let mut levels: Vec<String> = namespace.split('.').map(str::to_owned).collect();
    levels.push(name.to_owned());
    for level in &levels {
        validate_level(level)?;
    }
    TableIdent::from_strs(levels).map_err(|_| IcebergError::config("table_ref"))
}

/// Parse namespace levels. Refuses empty levels, `.`, and `\x1F`.
///
/// # Errors
///
/// [`IcebergError::Config`] when `levels` is empty or any level fails
/// validation.
#[cfg(feature = "iceberg")]
pub fn parse_namespace(levels: &[&str]) -> Result<NamespaceIdent, IcebergError> {
    if levels.is_empty() {
        return Err(IcebergError::config("namespace"));
    }
    for level in levels {
        validate_level(level)?;
    }
    NamespaceIdent::from_strs(levels.iter().copied()).map_err(|_| IcebergError::config("namespace"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_name_round_trips_as_str() {
        let name = CatalogName::new("stair-engine");
        assert_eq!(name.as_str(), "stair-engine");
        assert_eq!(name.to_string(), "stair-engine");
    }

    #[test]
    fn each_mirror_generation_has_its_own_key_index_id() {
        let table = |name: &str| LakeTableRef {
            namespace: "org".to_owned(),
            table: name.to_owned(),
        };
        let (g0, g1) = (table("t_a_g0"), table("t_a_g1"));
        assert_eq!(g0.key_index_id(), table("t_a_g0").key_index_id());
        assert_ne!(g0.key_index_id(), g1.key_index_id());
    }

    #[test]
    fn validate_level_refuses_empty_dot_and_unit_separator() {
        assert!(validate_level("").is_err());
        assert!(validate_level(".").is_err());
        assert!(validate_level("a.b").is_err());
        assert!(validate_level("ns\u{1F}t").is_err());
        assert!(validate_level("ns").is_ok());
    }

    #[cfg(feature = "iceberg")]
    #[test]
    fn lake_table_ref_ident_checks_levels() {
        let ok = LakeTableRef {
            namespace: "org".to_owned(),
            table: "t_1f".to_owned(),
        };
        assert_eq!(ok.ident().expect("ident").to_string(), "org.t_1f");
        let bad = LakeTableRef {
            namespace: "org".to_owned(),
            table: "a.b".to_owned(),
        };
        assert!(bad.ident().is_err());
    }

    #[cfg(feature = "iceberg")]
    #[test]
    fn parse_table_ref_qualified_and_refusals() {
        let ident = parse_table_ref("ns.t").expect("ns.t");
        assert_eq!(ident.namespace().as_ref(), &["ns".to_owned()]);
        assert_eq!(ident.name(), "t");

        let nested = parse_table_ref("a.b.t").expect("a.b.t");
        assert_eq!(
            nested.namespace().as_ref(),
            &["a".to_owned(), "b".to_owned()]
        );
        assert_eq!(nested.name(), "t");

        assert!(matches!(
            parse_table_ref("t"),
            Err(IcebergError::Config { field }) if field == "table_ref"
        ));
        assert!(parse_table_ref("ns..t").is_err());
        assert!(parse_table_ref("ns.\u{1F}").is_err());
        assert!(parse_table_ref("ns.t\u{1F}").is_err());
        assert!(parse_namespace(&[""]).is_err());
        assert!(parse_namespace(&["."]).is_err());
        assert!(parse_namespace(&["ok"]).is_ok());
    }
}
