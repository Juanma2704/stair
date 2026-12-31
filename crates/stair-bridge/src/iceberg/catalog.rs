// SPDX-License-Identifier: Apache-2.0
//! REST catalog handle: connect, read, and metadata-apply verbs.
//! Behind `feature = "iceberg"`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

use super::counted::CountedFactory;

use super::config::{IcebergAuth, IcebergConfig};
use super::error::IcebergError;
use super::ids::CatalogName;
use super::reset::{self, CommitHttp, ResetOutcome};
use crate::secret::{Secret, SecretRef, SecretSource};

/// REST `list_namespaces` returns direct children only. Bound the walk so a
/// child equal to its parent cannot spin forever.
const MAX_NAMESPACE_DEPTH: usize = 8;

/// Long-lived Lakekeeper REST handle. [`Clone`] is an [`Arc`] bump.
///
/// There is no table map, no FileIO field, and no interior mutability: a
/// loaded [`Table`] is a credential for one unit of work.
#[derive(Clone)]
pub struct IcebergCatalog {
    /// Crate-visible so namespace apply verbs can call the catalog.
    pub(crate) inner: Arc<dyn Catalog>,
    catalog_name: CatalogName,
    /// Hand-written REST calls (`reset_main`, grants). iceberg-rust exposes no
    /// token getter.
    pub(crate) http: CommitHttp,
}

impl fmt::Debug for IcebergCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergCatalog")
            .field("catalog_name", &self.catalog_name)
            .finish_non_exhaustive()
    }
}

/// Attempts at the first request of a connect, and the pause between them.
const CONNECT_ATTEMPTS: u32 = 4;
const CONNECT_PAUSE: std::time::Duration = std::time::Duration::from_millis(300);

impl IcebergCatalog {
    /// Resolve secrets once, render builder props, and inject the OpenDAL
    /// resolving storage factory. The Tokio runtime handle is left unset —
    /// `stair-rt` owns the runtime.
    ///
    /// # Errors
    ///
    /// [`IcebergError::Secret`] if a [`SecretRef`] does not resolve.
    /// [`IcebergError::Catalog`] (or another classified variant) if the REST
    /// builder rejects the rendered props.
    pub async fn connect(
        config: &IcebergConfig,
        secrets: &SecretSource,
    ) -> Result<Self, IcebergError> {
        let auth_secret = resolve_auth_secret(config, secrets)?;
        let (s3_access, s3_secret) = match &config.storage.credentials {
            Some(keys) => (
                Some(resolve_secret(secrets, &keys.access_key_id)?),
                Some(resolve_secret(secrets, &keys.secret_access_key)?),
            ),
            None => (None, None),
        };
        let s3_pair = match (&s3_access, &s3_secret) {
            (Some(access), Some(secret)) => {
                Some((access.expose().as_str(), secret.expose().as_str()))
            }
            _ => None,
        };
        let props =
            config.catalog_props(auth_secret.as_ref().map(|s| s.expose().as_str()), s3_pair);

        // `load` is lazy: the first request is the config fetch inside the first verb.
        // Lakekeeper creates a principal on that request. Two first requests race (one 500,
        // `Unexpected`), in this process or another, so only that answer is tried again.
        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(CountedFactory::new(Arc::new(
                OpenDalResolvingStorageFactory::new(),
            ))))
            .load(config.catalog_name.as_str(), props)
            .await?;
        let mut attempt = 1;
        loop {
            match catalog.list_namespaces(None).await {
                Err(err) if err.kind() == ErrorKind::Unexpected && attempt < CONNECT_ATTEMPTS => {
                    tokio::time::sleep(CONNECT_PAUSE * attempt).await;
                    attempt += 1;
                }
                _ => break,
            }
        }
        let http = CommitHttp::from_config(config, secrets)?;

        Ok(Self {
            inner: Arc::new(catalog),
            catalog_name: config.catalog_name.clone(),
            http,
        })
    }

    /// Wrap another catalog (the fork's in-memory one in tests). `config` only
    /// feeds the hand-written REST calls.
    ///
    /// # Errors
    ///
    /// [`IcebergError::Secret`] if a [`SecretRef`] does not resolve.
    #[cfg(any(test, feature = "test-util"))]
    pub fn from_catalog(
        catalog: Arc<dyn Catalog>,
        config: &IcebergConfig,
        secrets: &SecretSource,
    ) -> Result<Self, IcebergError> {
        Ok(Self {
            inner: catalog,
            catalog_name: config.catalog_name.clone(),
            http: CommitHttp::from_config(config, secrets)?,
        })
    }

    /// The fork catalog the connection holds. nimtable takes it for read-only loads.
    pub fn handle(&self) -> Arc<dyn Catalog> {
        Arc::clone(&self.inner)
    }

    /// Crate-local catalog label passed to the REST builder.
    pub fn catalog_name(&self) -> &CatalogName {
        &self.catalog_name
    }

    /// Load `ident`. The returned [`Table`] is one unit of work — drop it;
    /// do not store it. This client never creates tables.
    ///
    /// # Errors
    ///
    /// [`IcebergError::TableNotFound`] if the table is missing.
    /// Other catalog failures are classified by [`IcebergError`].
    pub async fn load_table(&self, ident: &TableIdent) -> Result<Table, IcebergError> {
        let timer = stair_metrics::Timer::start();
        let loaded = match self.inner.load_table(ident).await {
            Ok(table) => Ok(table),
            Err(err) => Err(map_load_table_error(ident, err)),
        };
        crate::metrics::catalog(crate::metrics::CatalogCall::LoadTable, timer, &loaded);
        loaded
    }

    /// Drop `ident` from the catalog. A table that is already gone is success, so a purge
    /// that failed after this step can run again (P19.3 PD19).
    ///
    /// # Errors
    ///
    /// Classified [`IcebergError`] for any other catalog failure.
    pub async fn drop_table(&self, ident: &TableIdent) -> Result<(), IcebergError> {
        match self.inner.drop_table(ident).await {
            Ok(()) => Ok(()),
            Err(err) => match map_load_table_error(ident, err) {
                IcebergError::TableNotFound { .. } => Ok(()),
                other => Err(other),
            },
        }
    }

    /// Whether `ident` exists.
    ///
    /// # Errors
    ///
    /// Classified [`IcebergError`] from the REST catalog.
    pub async fn table_exists(&self, ident: &TableIdent) -> Result<bool, IcebergError> {
        Ok(self.inner.table_exists(ident).await?)
    }

    /// Tables in `ns`.
    ///
    /// # Errors
    ///
    /// [`IcebergError::NamespaceNotFound`] if `ns` is missing.
    /// Other catalog failures are classified by [`IcebergError`].
    pub async fn list_tables(&self, ns: &NamespaceIdent) -> Result<Vec<TableIdent>, IcebergError> {
        Ok(self.inner.list_tables(ns).await?)
    }

    /// Properties of `ns` (`get_namespace` projected to its map).
    ///
    /// # Errors
    ///
    /// [`IcebergError::NamespaceNotFound`] if `ns` is missing.
    /// Other catalog failures are classified by [`IcebergError`].
    pub async fn namespace_properties(
        &self,
        ns: &NamespaceIdent,
    ) -> Result<BTreeMap<String, String>, IcebergError> {
        let namespace = self.inner.get_namespace(ns).await?;
        Ok(namespace
            .properties()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    /// Every namespace at every depth. Breadth-first: the REST list returns
    /// direct children only, so nested namespaces need a walk. Depth is
    /// bounded at 8.
    ///
    /// # Errors
    ///
    /// Classified [`IcebergError`] from the REST catalog.
    pub async fn list_all_namespaces(&self) -> Result<Vec<NamespaceIdent>, IcebergError> {
        let mut discovered = self.inner.list_namespaces(None).await?;
        let mut queue: VecDeque<NamespaceIdent> = discovered
            .iter()
            .filter(|ns| ns.as_ref().len() < MAX_NAMESPACE_DEPTH)
            .cloned()
            .collect();

        while let Some(parent) = queue.pop_front() {
            let children = self.inner.list_namespaces(Some(&parent)).await?;
            for child in children {
                if child == parent {
                    continue;
                }
                let depth = child.as_ref().len();
                if depth > MAX_NAMESPACE_DEPTH {
                    continue;
                }
                if depth < MAX_NAMESPACE_DEPTH {
                    queue.push_back(child.clone());
                }
                discovered.push(child);
            }
        }
        Ok(discovered)
    }
}

/// Result of [`IcebergCatalog::create_table`].
///
/// [`TableCreated::AlreadyExisted`] is a successful race, not an error:
/// the REST catalog is the serialization point and the desired state is
/// achieved either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TableCreated {
    /// The table was created by this call.
    Created,
    /// Another caller won the create race; the table already existed.
    AlreadyExisted,
}

impl IcebergCatalog {
    /// Create `creation` in `ns`. [`ErrorKind::TableAlreadyExists`] is an
    /// outcome, not an error. A missing namespace is an error — this client
    /// never creates a namespace to make a table create succeed.
    ///
    /// The [`Table`] the catalog returns is dropped. Callers that need a
    /// handle load it for one unit of work.
    ///
    /// # Errors
    ///
    /// [`IcebergError::NamespaceNotFound`] if `ns` is missing.
    /// Other classified [`IcebergError`] for remaining catalog failures.
    pub async fn create_table(
        &self,
        ns: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<TableCreated, IcebergError> {
        match self.inner.create_table(ns, creation).await {
            Ok(_) => Ok(TableCreated::Created),
            Err(err) if err.kind() == ErrorKind::TableAlreadyExists => {
                Ok(TableCreated::AlreadyExisted)
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Add `columns` to `ident`. Empty `columns` returns the loaded table
    /// without a commit. Field ids are assigned at commit from
    /// `last_column_id`; this client never predicts one.
    ///
    /// A column whose name already exists is a successful no-op: the crate
    /// refuses the duplicate, and the loaded table already has the column.
    ///
    /// # Errors
    ///
    /// [`IcebergError::TableNotFound`] if `ident` is missing.
    /// [`IcebergError::CommitConflict`] if the crate's 409 retry is exhausted.
    /// Other classified [`IcebergError`] for remaining catalog failures.
    pub async fn add_columns(
        &self,
        ident: &TableIdent,
        columns: Vec<AddColumn>,
    ) -> Result<Table, IcebergError> {
        let table = self.load_table(ident).await?;
        if columns.is_empty() {
            return Ok(table);
        }
        let tx = Transaction::new(&table);
        let action = columns
            .into_iter()
            .fold(tx.update_schema(), |action, column| {
                action.add_column(column)
            });
        let tx = action.apply(tx)?;
        match tx.commit(self.inner.as_ref()).await {
            Ok(committed) => Ok(committed),
            Err(err) if column_already_exists(&err) => Ok(table),
            Err(err) => Err(err.into()),
        }
    }

    /// Set and/or remove properties on `ident`. Empty `updates` and
    /// `removals` returns the loaded table without a commit.
    ///
    /// # Errors
    ///
    /// [`IcebergError::TableNotFound`] if `ident` is missing.
    /// [`IcebergError::CommitConflict`] if the crate's 409 retry is exhausted.
    /// Other classified [`IcebergError`] for remaining catalog failures.
    pub async fn set_table_properties(
        &self,
        ident: &TableIdent,
        updates: BTreeMap<String, String>,
        removals: BTreeSet<String>,
    ) -> Result<Table, IcebergError> {
        let table = self.load_table(ident).await?;
        if updates.is_empty() && removals.is_empty() {
            return Ok(table);
        }
        let tx = Transaction::new(&table);
        let mut action = tx.update_table_properties();
        for (key, value) in updates {
            action = action.set(key, value);
        }
        for key in removals {
            action = action.remove(key);
        }
        let tx = action.apply(tx)?;
        Ok(tx.commit(self.inner.as_ref()).await?)
    }

    /// Tag `expected_snapshot` and remove `main` in one REST commit (P4.14 D6).
    ///
    /// A retry that finds the tag already pointing at `expected_snapshot` with
    /// `main` absent returns [`ResetOutcome::AlreadyReset`] and sends nothing.
    /// A failed `assert-ref-snapshot-id` is [`IcebergError::CommitConflict`].
    ///
    /// # Errors
    ///
    /// Classified like [`Self::load_table`]. [`IcebergError::CommitConflict`]
    /// is retryable.
    pub async fn reset_main(
        &self,
        ident: &TableIdent,
        expected_snapshot: i64,
        tag: &str,
    ) -> Result<ResetOutcome, IcebergError> {
        let table = self.load_table(ident).await?;
        let Some(body) = reset::reset_commit(&table, expected_snapshot, tag) else {
            return Ok(ResetOutcome::AlreadyReset);
        };
        self.http.post_commit(ident, &body).await?;
        Ok(ResetOutcome::Reset)
    }

    /// Drop snapshot refs. Empty `refs` does not send a commit.
    ///
    /// Only the rebuild path calls this, to keep the last N `stair-rebuild-*`
    /// tags (B13.1).
    ///
    /// # Errors
    ///
    /// Classified like [`Self::load_table`].
    pub async fn remove_snapshot_refs(
        &self,
        ident: &TableIdent,
        refs: &[String],
    ) -> Result<(), IcebergError> {
        if refs.is_empty() {
            return Ok(());
        }
        let table = self.load_table(ident).await?;
        let body = reset::remove_refs_body(&table, refs);
        self.http.post_commit(ident, &body).await
    }
}

fn column_already_exists(err: &iceberg::Error) -> bool {
    err.kind() == ErrorKind::PreconditionFailed && err.message().contains("name already exists")
}

fn map_load_table_error(ident: &TableIdent, err: iceberg::Error) -> IcebergError {
    match IcebergError::from(err) {
        IcebergError::TableNotFound { .. } => IcebergError::TableNotFound {
            ident: ident.to_string(),
        },
        other => other,
    }
}

fn resolve_secret(secrets: &SecretSource, r: &SecretRef) -> Result<Secret<String>, IcebergError> {
    match r {
        SecretRef::Named(name) => Ok(secrets.resolve(name)?),
        SecretRef::Literal(value) => Ok(value.clone()),
    }
}

fn resolve_auth_secret(
    config: &IcebergConfig,
    secrets: &SecretSource,
) -> Result<Option<Secret<String>>, IcebergError> {
    match &config.auth {
        IcebergAuth::Anonymous => Ok(None),
        IcebergAuth::Bearer(r) => Ok(Some(resolve_secret(secrets, r)?)),
        IcebergAuth::OAuth2 { credential, .. } => Ok(Some(resolve_secret(secrets, credential)?)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[test]
    fn iceberg_catalog_is_clone_send_sync() {
        fn assert<T: Clone + Send + Sync>() {}
        assert::<IcebergCatalog>();
    }

    #[test]
    fn max_namespace_depth_is_eight() {
        assert_eq!(MAX_NAMESPACE_DEPTH, 8);
    }

    /// A REST stub: `reply(n, path)` answers the n-th request; returns the request counter.
    async fn stub(reply: fn(usize, &str) -> (u16, &'static str)) -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let uri = format!("http://{}", listener.local_addr().expect("addr"));
        let seen = Arc::new(AtomicUsize::new(0));
        let count = seen.clone();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.expect("accept");
                let n = count.fetch_add(1, Ordering::SeqCst) + 1;
                let mut buf = vec![0u8; 4096];
                let read = sock.read(&mut buf).await.expect("read");
                let head = String::from_utf8_lossy(&buf[..read]).into_owned();
                let path = head
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_owned();
                let (status, body) = reply(n, &path);
                let out = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(out.as_bytes()).await.expect("write");
            }
        });
        (uri, seen)
    }

    async fn connect_to(uri: &str) -> Result<IcebergCatalog, IcebergError> {
        let storage = crate::s3::S3Storage {
            region: None,
            endpoint: None,
            path_style: false,
            credentials: None,
        };
        let config = IcebergConfig::new(
            uri,
            "wh",
            CatalogName::new("c"),
            IcebergAuth::Anonymous,
            storage,
        )
        .expect("config");
        IcebergCatalog::connect(&config, &SecretSource::from_env()).await
    }

    fn answer(n: usize, path: &str, fail: usize) -> (u16, &'static str) {
        match (n > fail, path.starts_with("/v1/config")) {
            (false, _) => (500, "{}"),
            (true, true) => (200, r#"{"defaults":{},"overrides":{}}"#),
            (true, false) => (200, r#"{"namespaces":[]}"#),
        }
    }

    #[tokio::test]
    async fn connect_retries_an_unexpected_first_answer_until_it_succeeds() {
        let (uri, seen) = stub(|n, path| answer(n, path, 2)).await;
        connect_to(&uri).await.expect("connects");
        // Two 500s, then the config fetch and the namespace list.
        assert_eq!(seen.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn connect_stops_after_four_attempts() {
        let (uri, seen) = stub(|n, path| answer(n, path, usize::MAX)).await;
        connect_to(&uri)
            .await
            .expect("a later verb reports the failure");
        assert_eq!(seen.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn connect_does_not_retry_a_good_first_answer() {
        let (uri, seen) = stub(|n, path| answer(n, path, 0)).await;
        connect_to(&uri).await.expect("connects");
        assert_eq!(seen.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn create_table_outcomes_are_distinct() {
        assert_ne!(TableCreated::Created, TableCreated::AlreadyExisted);
    }

    async fn memory_with_table() -> (IcebergCatalog, TableIdent) {
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
        use iceberg::{CatalogBuilder, TableCreation};

        let memory = MemoryCatalogBuilder::default()
            .load(
                "memory",
                std::collections::HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    "memory://wh".to_owned(),
                )]),
            )
            .await
            .expect("memory catalog");
        let memory: Arc<dyn Catalog> = Arc::new(memory);
        let ns = NamespaceIdent::new("ns".to_owned());
        memory
            .create_namespace(&ns, std::collections::HashMap::new())
            .await
            .expect("namespace");
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema");
        memory
            .create_table(
                &ns,
                TableCreation::builder()
                    .name("t".to_owned())
                    .schema(schema)
                    .build(),
            )
            .await
            .expect("table");
        let storage = crate::s3::S3Storage {
            region: None,
            endpoint: None,
            path_style: false,
            credentials: None,
        };
        let config = IcebergConfig::new(
            "http://127.0.0.1:1",
            "wh",
            CatalogName::new("c"),
            IcebergAuth::Anonymous,
            storage,
        )
        .expect("config");
        let catalog = IcebergCatalog::from_catalog(memory, &config, &SecretSource::from_env())
            .expect("catalog");
        (catalog, TableIdent::new(ns, "t".to_owned()))
    }

    #[tokio::test]
    async fn drop_table_removes_the_table_and_a_missing_one_is_success() {
        let (catalog, ident) = memory_with_table().await;
        assert!(catalog.table_exists(&ident).await.expect("exists"));

        catalog.drop_table(&ident).await.expect("dropped");
        catalog.drop_table(&ident).await.expect("already gone");

        assert!(!catalog.table_exists(&ident).await.expect("exists"));
    }
}
