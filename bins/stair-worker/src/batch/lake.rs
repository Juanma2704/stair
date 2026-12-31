// SPDX-License-Identifier: Apache-2.0
//! The per-org reader catalog and the pinned Lake table (P12.37 PD7, PD9, D-IC14).
//!
//! A read opens the catalog with the **reader** secret the controller names on its table
//! answer, or anonymously when it names none. The writer's secret is never used here.

use stair_bridge::{
    IcebergCatalog, IcebergConfig, LakeTableRef, PinPolicy, SecretName, SecretRef, SecretSource,
    Table, select_pin,
};

use crate::config::{ConfigError, env_optional};
use crate::sink::lake::catalog_config;

#[derive(Debug, thiserror::Error)]
pub(crate) enum LakeReadError {
    /// The catalog or the object store is not reachable, or the table is not there.
    #[error("lake read: {0}")]
    Unavailable(String),
}

/// The reader catalog connection: `reader` is the controller's answer, `None` is anonymous.
fn reader_config(
    reader: Option<&SecretName>,
    lookup: impl Fn(&'static str) -> Result<Option<String>, ConfigError>,
) -> Result<IcebergConfig, LakeReadError> {
    let secret = reader.map(|name| SecretRef::Named(name.clone()));
    catalog_config(secret.as_ref(), lookup)
        .map_err(|err| LakeReadError::Unavailable(err.to_string()))
}

/// A catalog connection with the reader credential the controller named, if any.
pub(crate) async fn connect_reader(
    reader: Option<&SecretName>,
    secrets: &SecretSource,
) -> Result<IcebergCatalog, LakeReadError> {
    let config = reader_config(reader, env_optional)?;
    IcebergCatalog::connect(&config, secrets)
        .await
        .map_err(|err| LakeReadError::Unavailable(err.to_string()))
}

/// One Lake table at the snapshot a read pins: the current one, taken once.
pub(crate) struct PinnedLake {
    pub(crate) table: Table,
    /// `None`: the table has no snapshot yet and reads as empty.
    pub(crate) snapshot_id: Option<i64>,
}

pub(crate) async fn pin_lake(
    catalog: &IcebergCatalog,
    lake: &LakeTableRef,
) -> Result<PinnedLake, LakeReadError> {
    let unavailable = |err: stair_bridge::IcebergError| LakeReadError::Unavailable(err.to_string());
    let ident = lake.ident().map_err(unavailable)?;
    let table = catalog.load_table(&ident).await.map_err(unavailable)?;
    let snapshot_id = select_pin(&table, PinPolicy::Current)
        .await
        .map_err(unavailable)?
        .map(|pin| pin.snapshot_id);
    Ok(PinnedLake { table, snapshot_id })
}

#[cfg(test)]
mod tests {
    use super::*;
    use stair_bridge::IcebergAuth;

    #[test]
    fn lake_auth_reader_none_is_anonymous_and_reads_no_variable() {
        let asked = std::cell::RefCell::new(Vec::new());
        let lookup = |key: &'static str| {
            asked.borrow_mut().push(key);
            Ok((key == "STAIR_ICEBERG_URI").then(|| "http://lakekeeper:8181/catalog".to_owned()))
        };

        let config = reader_config(None, lookup).expect("config");

        assert!(matches!(config.auth, IcebergAuth::Anonymous));
        assert!(asked.borrow().iter().all(|key| !key.contains("READ_TOKEN")));
    }

    #[test]
    fn lake_auth_reader_some_is_oauth2() {
        let name = SecretName::parse("lake-reader-acme").expect("name");
        let lookup = |key: &'static str| {
            Ok((key == "STAIR_ICEBERG_URI").then(|| "http://lakekeeper:8181/catalog".to_owned()))
        };

        let config = reader_config(Some(&name), lookup).expect("config");

        assert!(matches!(config.auth, IcebergAuth::OAuth2 { .. }));
    }
}
