// SPDX-License-Identifier: Apache-2.0
//! Commit once against the caller's base (P12.37 PD10). Behind `feature = "iceberg"`.
//!
//! The fork's `Transaction::commit` reloads the table and, when the metadata
//! moved, re-applies every action on the fresh head. A stale or zombie
//! committer would land with no check. [`PinnedBase`] hands the transaction
//! the caller's base as the reload, so the requirements are built from the
//! base and the catalog refuses a commit whose `main` moved.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent};
use stair_metrics::Timer;

use super::catalog::IcebergCatalog;
use super::error::IcebergError;
use crate::metrics::{self, CatalogCall};

type ForkResult<T> = iceberg::Result<T>;

/// Reloads of the base's own identifier answer the base; everything else delegates.
#[derive(Debug)]
struct PinnedBase {
    inner: Arc<dyn Catalog>,
    base: Table,
}

#[async_trait]
impl Catalog for PinnedBase {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> ForkResult<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> ForkResult<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> ForkResult<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> ForkResult<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> ForkResult<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> ForkResult<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> ForkResult<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> ForkResult<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> ForkResult<Table> {
        if table == self.base.identifier() {
            return Ok(self.base.clone());
        }
        self.inner.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> ForkResult<()> {
        self.inner.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> ForkResult<()> {
        self.inner.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> ForkResult<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> ForkResult<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> ForkResult<Table> {
        self.inner.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> ForkResult<Table> {
        self.inner.update_table(commit).await
    }
}

impl IcebergCatalog {
    /// Builds one transaction on `base` with `build` and commits it exactly
    /// once against `base`. Never rebases: a catalog whose `main` moved past
    /// `base` refuses the commit.
    ///
    /// Every failure, including a lost reply, is an `Err`. The caller reloads
    /// and decides; this verb never compares `W`, plans or retries.
    ///
    /// # Errors
    ///
    /// Whatever `build` returns, then the classified catalog error.
    pub async fn commit<F>(&self, base: &Table, build: F) -> Result<Table, IcebergError>
    where
        F: FnOnce(Transaction) -> Result<Transaction, IcebergError>,
    {
        let tx = build(Transaction::new(base))?;
        let pinned = PinnedBase {
            inner: self.handle(),
            base: base.clone(),
        };
        let timer = Timer::start();
        let committed = tx.commit(&pinned).await.map_err(IcebergError::from);
        metrics::catalog(CatalogCall::Commit, timer, &committed);
        committed
    }
}

impl IcebergCatalog {
    /// Expires snapshots older than `older_than`, never the head. One
    /// metadata commit through the fork's normal commit: expiry never moves
    /// `main`, so a rebase onto a newer head is correct for it.
    ///
    /// # Errors
    ///
    /// Classified [`IcebergError`]. A refusal is retried at the next round.
    pub async fn expire_snapshots(
        &self,
        table: &Table,
        older_than: SystemTime,
    ) -> Result<Table, IcebergError> {
        let older_than_ms = older_than
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        let tx = Transaction::new(table);
        let tx = tx
            .expire_snapshots()
            .expire_older_than_ms(older_than_ms)
            .apply(tx)?;
        let timer = Timer::start();
        let expired = tx
            .commit(self.inner.as_ref())
            .await
            .map_err(IcebergError::from);
        metrics::catalog(CatalogCall::ExpireSnapshots, timer, &expired);
        expired
    }

    /// Expires exactly the snapshots in `ids`. One metadata commit, like
    /// [`expire_snapshots`](Self::expire_snapshots). The fork refuses an id
    /// that is the head or absent, and the whole commit fails with it.
    ///
    /// # Errors
    ///
    /// Classified [`IcebergError`]. A refusal is retried at the next round.
    pub async fn expire_snapshot_ids(
        &self,
        table: &Table,
        ids: Vec<i64>,
    ) -> Result<Table, IcebergError> {
        let tx = Transaction::new(table);
        let tx = tx.expire_snapshots().expire_snapshot_ids(ids).apply(tx)?;
        let timer = Timer::start();
        let expired = tx
            .commit(self.inner.as_ref())
            .await
            .map_err(IcebergError::from);
        metrics::catalog(CatalogCall::ExpireSnapshots, timer, &expired);
        expired
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType,
        Schema, Struct, Type,
    };
    use iceberg::transaction::ApplyTransactionAction;
    use iceberg::{CatalogBuilder, TableCreation};

    use super::*;
    use crate::iceberg::config::{IcebergAuth, IcebergConfig};
    use crate::iceberg::ids::CatalogName;
    use crate::s3::S3Storage;
    use crate::secret::SecretSource;

    fn data_file(path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_owned())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .expect("data file")
    }

    async fn catalog_with_table() -> (IcebergCatalog, Table) {
        let memory = MemoryCatalogBuilder::default()
            .load(
                "memory",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    "memory://wh".to_owned(),
                )]),
            )
            .await
            .expect("memory catalog");
        let ns = NamespaceIdent::new("ns".to_owned());
        memory
            .create_namespace(&ns, HashMap::new())
            .await
            .expect("namespace");
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema");
        let creation = TableCreation::builder()
            .name("t".to_owned())
            .schema(schema)
            .build();
        let table = memory.create_table(&ns, creation).await.expect("table");
        let config = IcebergConfig::new(
            "http://127.0.0.1:1",
            "wh",
            CatalogName::new("test"),
            IcebergAuth::Anonymous,
            S3Storage {
                region: None,
                endpoint: None,
                path_style: false,
                credentials: None,
            },
        )
        .expect("config");
        let catalog =
            IcebergCatalog::from_catalog(Arc::new(memory), &config, &SecretSource::from_env())
                .expect("catalog");
        (catalog, table)
    }

    fn append(path: &'static str) -> impl FnOnce(Transaction) -> Result<Transaction, IcebergError> {
        move |tx| {
            let action = tx.fast_append().add_data_files(vec![data_file(path)]);
            Ok(action.apply(tx)?)
        }
    }

    fn head(table: &Table) -> Option<i64> {
        table.metadata().current_snapshot_id()
    }

    #[tokio::test]
    async fn iceberg_commit_lands_on_its_base_and_advances_the_head() {
        let (catalog, base) = catalog_with_table().await;
        let committed = catalog
            .commit(&base, append("memory://wh/a"))
            .await
            .expect("commit");
        assert!(head(&committed).is_some());
        let reloaded = catalog
            .handle()
            .load_table(base.identifier())
            .await
            .expect("load");
        assert_eq!(head(&reloaded), head(&committed));
    }

    #[tokio::test]
    async fn iceberg_commit_refuses_a_stale_base_and_keeps_the_other_head() {
        let (catalog, base) = catalog_with_table().await;
        let other = catalog
            .commit(&base, append("memory://wh/a"))
            .await
            .expect("other");

        let result = catalog.commit(&base, append("memory://wh/b")).await;

        assert!(result.is_err(), "stale commit must be refused");
        let reloaded = catalog
            .handle()
            .load_table(base.identifier())
            .await
            .expect("load");
        assert_eq!(head(&reloaded), head(&other));
    }

    /// Control row: the fork's plain commit rebases onto the new head. If it
    /// stops, the pin is untested and the design's premise changed.
    #[tokio::test]
    async fn iceberg_commit_control_plain_transaction_rebases_a_stale_base() {
        let (catalog, base) = catalog_with_table().await;
        let other = catalog
            .commit(&base, append("memory://wh/a"))
            .await
            .expect("other");

        let tx = Transaction::new(&base);
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file("memory://wh/b")])
            .apply(tx)
            .expect("apply");
        let landed = tx
            .commit(catalog.handle().as_ref())
            .await
            .expect("plain commit rebases");

        assert_ne!(head(&landed), head(&other));
        assert_eq!(landed.metadata().snapshots().count(), 2);
    }

    #[tokio::test]
    async fn expire_snapshot_ids_removes_only_the_named_ones() {
        let (catalog, base) = catalog_with_table().await;
        let mut table = base;
        for path in ["memory://wh/a", "memory://wh/b", "memory://wh/c"] {
            table = catalog.commit(&table, append(path)).await.expect("append");
        }
        let others: Vec<i64> = table
            .metadata()
            .snapshots()
            .map(|s| s.snapshot_id())
            .filter(|id| Some(*id) != head(&table))
            .collect();
        let (oldest, middle) = (others[0], others[1]);

        let expired = catalog
            .expire_snapshot_ids(&table, vec![oldest])
            .await
            .expect("expire");

        assert!(expired.metadata().snapshot_by_id(oldest).is_none());
        assert!(expired.metadata().snapshot_by_id(middle).is_some());
        assert_eq!(head(&expired), head(&table), "the head is never touched");
    }
}
