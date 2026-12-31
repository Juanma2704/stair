// SPDX-License-Identifier: Apache-2.0
//! The tables of materialized views (P12.46 SA7, E6): created and evolved here, replaced whole
//! by one `overwrite` commit per refresh, and kept by their upkeep. A view has no key.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use datafusion::error::DataFusionError;
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{
    DataFile, DataFileFormat, NestedField, PrimitiveType, Schema, TableProperties, Type,
};
use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{TableCreation, TableIdent};
use serde::{Deserialize, Serialize};
use stair_batch::BatchType;
use stair_bridge::schedule::{RunError, RunErrorCode};
use stair_bridge::{
    IcebergCatalog, IcebergError, LakeTableRef, RetryHint, SecretName, SecretSource,
};
use stair_codec::ColumnId;
use stair_org::MaterializedView;
use stair_org::view_shape::{COLUMNS_PROPERTY, ViewChange, ViewShape, view_change};
use stair_rt::CancellationToken;
use stair_usage::{OrgId, OutputLabel, Subject};
use tokio::sync::OnceCell;
use tokio::task::JoinSet;
use uuid::Uuid;

use super::arrow::{ViewColumn, fit_batch, view_columns};
use super::lake::connect_reader;
use super::org_db::DbStop;
use crate::sink::lake::commit::COMMIT_BACKOFF;
use crate::sink::lake::maintain::{head_files, run_view_maintenance};
use crate::sink::lake::run_size_tick;
use crate::sink::lake::shape::column_of;
use crate::usage::Usage;

/// The size of one Parquet row group, which is what a refresh holds in memory (PD9).
const ROW_GROUP_BYTES: usize = 64 * 1024 * 1024;
/// Commit calls of one try, all with the same files and snapshot id (E6).
const COMMIT_TRIES: u32 = 3;
/// The snapshot property that names the run whose rows a snapshot holds.
const RUN_ID_PROPERTY: &str = "radian.run_id";
/// The pause before the upkeep asks an unreachable catalog again.
const CONNECT_PAUSE: Duration = Duration::from_secs(60);

/// One column of a view's table, as the table property lists them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredColumn {
    /// The column is the field `c{id}`.
    pub(crate) id: u32,
    pub(crate) name: String,
    /// The exact SQL type name.
    #[serde(rename = "type")]
    pub(crate) ty: String,
}

/// The stored columns of a view's table. `None` for a table this module did not write.
pub(crate) fn stored_columns(table: &Table) -> Option<Vec<StoredColumn>> {
    let listed = table.metadata().properties().get(COLUMNS_PROPERTY)?;
    serde_json::from_str(listed).ok()
}

/// Why a try of a view did not commit.
#[derive(Debug)]
pub(crate) enum ViewError {
    /// The catalog did not answer. The try is not counted (SA5).
    Unreachable(String),
    Failed(RunError),
    /// The run is no longer this attempt's.
    Canceled,
    /// The check before the commit could not be made.
    Stopped(DbStop),
}

/// A final failure. `detail` is our own text over declared names, never a value.
fn failed(detail: Option<String>) -> ViewError {
    ViewError::Failed(RunError {
        code: RunErrorCode::ViewFailed,
        detail,
    })
}

/// A transport failure and a server error reach us as `Unexpected`, which the driver calls
/// permanent. A refused commit is a failure of the try, not a lost catalog.
fn catalog_error(error: IcebergError) -> ViewError {
    let unreachable = match &error {
        IcebergError::CommitConflict => false,
        IcebergError::Catalog { kind, .. } if *kind == "Unexpected" => true,
        other => other.retry_hint() == RetryHint::Retryable,
    };
    if unreachable {
        ViewError::Unreachable(error.to_string())
    } else {
        tracing::warn!(error = %error, "the catalog refused a view refresh");
        failed(None)
    }
}

/// A Parquet file could not be written.
fn write_error(error: iceberg::Error) -> ViewError {
    tracing::warn!(kind = %error.kind(), "a view's files were not written");
    failed(None)
}

/// The query failed while it produced rows. Its message can quote a row, so only the class of
/// the error is kept.
pub(crate) fn query_error(error: &DataFusionError) -> RunError {
    let code = match error.find_root() {
        DataFusionError::ResourcesExhausted(_) => RunErrorCode::OutOfMemory,
        _ => RunErrorCode::ViewFailed,
    };
    RunError { code, detail: None }
}

fn iceberg_type(ty: BatchType) -> Type {
    Type::Primitive(match ty {
        BatchType::Integer => PrimitiveType::Int,
        BatchType::BigInt => PrimitiveType::Long,
        BatchType::DoublePrecision => PrimitiveType::Double,
        BatchType::Text | BatchType::Varchar => PrimitiveType::String,
        BatchType::Boolean => PrimitiveType::Boolean,
        BatchType::Bytea => PrimitiveType::Binary,
        BatchType::Timestamp => PrimitiveType::Timestamp,
        BatchType::Timestamptz => PrimitiveType::Timestamptz,
    })
}

fn field_name(id: u32) -> String {
    format!("c{id}")
}

fn columns_property(stored: &[StoredColumn]) -> Result<String, ViewError> {
    serde_json::to_string(stored).map_err(|_| failed(None))
}

/// The table's own properties with the row group of PD9.
fn view_properties(properties: &HashMap<String, String>) -> Result<TableProperties, ViewError> {
    let mut properties = TableProperties::try_from(properties).map_err(write_error)?;
    properties.parquet_row_group_size_bytes = ROW_GROUP_BYTES;
    Ok(properties)
}

/// Writes the view tables of one org with the lake's writer credential.
pub(crate) struct ViewWriter {
    catalog: OnceCell<IcebergCatalog>,
    writer_secret: Option<SecretName>,
    secrets: SecretSource,
    /// The controller's name of each view's table.
    tables: BTreeMap<String, LakeTableRef>,
}

impl ViewWriter {
    /// Opens no connection: the catalog is connected on first use (SA9).
    pub(crate) fn new(
        writer_secret: Option<SecretName>,
        secrets: SecretSource,
        tables: BTreeMap<String, LakeTableRef>,
    ) -> Self {
        Self {
            catalog: OnceCell::new(),
            writer_secret,
            secrets,
            tables,
        }
    }

    /// A writer whose catalog is already open: the in-memory one in tests.
    #[cfg(test)]
    pub(crate) fn connected(
        catalog: IcebergCatalog,
        tables: BTreeMap<String, LakeTableRef>,
    ) -> Self {
        Self {
            catalog: OnceCell::new_with(Some(catalog)),
            writer_secret: None,
            secrets: SecretSource::from_env(),
            tables,
        }
    }

    async fn catalog(&self) -> Result<&IcebergCatalog, ViewError> {
        self.catalog
            .get_or_try_init(|| connect_reader(self.writer_secret.as_ref(), &self.secrets))
            .await
            .map_err(|error| ViewError::Unreachable(error.to_string()))
    }

    /// One try of `view` (E6): creates its table, or adds and widens columns, writes `rows` as
    /// they arrive, and replaces every row of the table with them in one commit. Returns the row
    /// count. Zero rows commit too.
    ///
    /// `may_commit` is asked before each commit call. `false` deletes the written files.
    pub(crate) async fn replace(
        &self,
        view: &MaterializedView,
        run_id: Uuid,
        rows: SendableRecordBatchStream,
        may_commit: impl AsyncFnMut() -> Result<bool, DbStop>,
    ) -> Result<u64, ViewError> {
        let ident = self
            .tables
            .get(&view.name)
            .ok_or_else(|| failed(None))?
            .ident()
            .map_err(catalog_error)?;
        let columns = view_columns(view, &rows.schema()).map_err(|text| failed(Some(text)))?;
        let catalog = self.catalog().await?;
        let (table, stored) = prepare(catalog, &ident, &columns).await?;
        let (files, written) = write_files(&table, &stored, &columns, rows).await?;
        commit(catalog, &ident, run_id, files, may_commit).await?;
        Ok(written)
    }
}

/// The table as this result needs it, and its column list.
async fn prepare(
    catalog: &IcebergCatalog,
    ident: &TableIdent,
    columns: &[ViewColumn],
) -> Result<(Table, Vec<StoredColumn>), ViewError> {
    match catalog.load_table(ident).await {
        Ok(table) => evolve(catalog, table, columns).await,
        Err(IcebergError::TableNotFound { .. }) => create(catalog, ident, columns).await,
        Err(error) => Err(catalog_error(error)),
    }
}

async fn create(
    catalog: &IcebergCatalog,
    ident: &TableIdent,
    columns: &[ViewColumn],
) -> Result<(Table, Vec<StoredColumn>), ViewError> {
    let stored: Vec<StoredColumn> = columns
        .iter()
        .zip(1..)
        .map(|(column, id)| StoredColumn {
            id,
            name: column.name.clone(),
            ty: column.ty.to_string(),
        })
        .collect();
    // Provisional field ids: the catalog assigns its own at create.
    let fields = columns.iter().zip(1i32..).map(|(column, id)| {
        let name = field_name(id.unsigned_abs());
        NestedField::optional(id, name, iceberg_type(column.ty)).into()
    });
    let schema = Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(write_error)?;
    let creation = TableCreation::builder()
        .name(ident.name().to_owned())
        .schema(schema)
        // A refused commit surfaces at once, so this module owns every retry.
        .properties([
            ("commit.retry.num-retries".to_owned(), "0".to_owned()),
            (COLUMNS_PROPERTY.to_owned(), columns_property(&stored)?),
        ])
        .build();
    // A lost create race loads the winner's table, and the next try evolves it.
    catalog
        .create_table(ident.namespace(), creation)
        .await
        .map_err(catalog_error)?;
    let table = catalog.load_table(ident).await.map_err(catalog_error)?;
    Ok((table, stored))
}

/// Adds the columns the table lacks and widens `integer` to `bigint`. A column the view no
/// longer has stays, and reads as null.
async fn evolve(
    catalog: &IcebergCatalog,
    table: Table,
    columns: &[ViewColumn],
) -> Result<(Table, Vec<StoredColumn>), ViewError> {
    let mut stored = stored_columns(&table)
        .ok_or_else(|| failed(Some("the table holds no column list".to_owned())))?;
    let shape = |columns: Vec<(String, String)>| ViewShape { columns };
    view_change(
        &shape(
            stored
                .iter()
                .map(|c| (c.name.clone(), c.ty.clone()))
                .collect(),
        ),
        &shape(
            columns
                .iter()
                .map(|c| (c.name.clone(), c.ty.to_string()))
                .collect(),
        ),
    )
    .map_err(|ViewChange::TypeChanged { column, from, to }| {
        failed(Some(format!(
            "column `{column}` cannot change from {from} to {to}"
        )))
    })?;

    let mut next = table
        .metadata()
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .filter_map(|field| column_of(&field.name))
        .map(ColumnId::get)
        .max()
        .map_or(1, |highest| highest + 1);
    let mut added = Vec::new();
    let mut widened = Vec::new();
    for column in columns {
        let ty = column.ty.to_string();
        match stored.iter_mut().find(|c| c.name == column.name) {
            None => {
                added.push((field_name(next), iceberg_type(column.ty)));
                stored.push(StoredColumn {
                    id: next,
                    name: column.name.clone(),
                    ty,
                });
                next += 1;
            }
            // `view_change` let only `integer` to `bigint` through; a narrower result of an
            // inferred column fills the wider stored one.
            Some(found) if found.ty == "integer" && ty == "bigint" => {
                widened.push(field_name(found.id));
                found.ty = ty;
            }
            Some(_) => {}
        }
    }
    if added.is_empty() && widened.is_empty() {
        return Ok((table, stored));
    }
    let listed = columns_property(&stored)?;
    let table = catalog
        .commit(&table, |tx| {
            let mut action = tx.update_schema();
            for (name, ty) in added {
                action = action.add_column(AddColumn::optional(name, ty));
            }
            for name in widened {
                action = action.promote_column(name, Type::Primitive(PrimitiveType::Long));
            }
            let tx = action.apply(tx)?;
            let update = tx.update_table_properties();
            Ok(update.set(COLUMNS_PROPERTY.to_owned(), listed).apply(tx)?)
        })
        .await
        .map_err(catalog_error)?;
    Ok((table, stored))
}

/// Writes the stream to Parquet one batch at a time, so the result is never held whole (SA7).
async fn write_files(
    table: &Table,
    stored: &[StoredColumn],
    columns: &[ViewColumn],
    mut rows: SendableRecordBatchStream,
) -> Result<(Vec<DataFile>, u64), ViewError> {
    let metadata = table.metadata();
    let schema = metadata.current_schema().clone();
    let target = Arc::new(schema_to_arrow_schema(&schema).map_err(write_error)?);
    let sources: Vec<Option<&ViewColumn>> = schema
        .as_struct()
        .fields()
        .iter()
        .map(|field| {
            let held = stored.iter().find(|c| field_name(c.id) == field.name)?;
            columns.iter().find(|c| c.name == held.name)
        })
        .collect();
    let properties = view_properties(metadata.properties())?;
    let parquet =
        ParquetWriterBuilder::from_table_properties(&properties, schema).map_err(write_error)?;
    let rolling = RollingFileWriterBuilder::new(
        parquet,
        properties.write_target_file_size_bytes,
        table.file_io().clone(),
        DefaultLocationGenerator::new(metadata).map_err(write_error)?,
        DefaultFileNameGenerator::new(
            format!("{:032x}", rand::random::<u128>()),
            None,
            DataFileFormat::Parquet,
        ),
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .map_err(write_error)?;
    let mut written = 0;
    while let Some(batch) = rows
        .try_next()
        .await
        .map_err(|error| ViewError::Failed(query_error(&error)))?
    {
        if batch.num_rows() == 0 {
            continue;
        }
        let fitted = fit_batch(&batch, &target, &sources).map_err(|text| failed(Some(text)))?;
        written += u64::try_from(fitted.num_rows()).unwrap_or(u64::MAX);
        writer.write(fitted).await.map_err(write_error)?;
    }
    let files = writer.close().await.map_err(write_error)?;
    Ok((files, written))
}

/// The order of E6, up to [`COMMIT_TRIES`] commit calls with the same files and snapshot id:
/// load, ask `may_commit`, then one `overwrite` of the loaded head. A commit that landed though
/// its reply was lost is found by its id.
async fn commit(
    catalog: &IcebergCatalog,
    ident: &TableIdent,
    run_id: Uuid,
    files: Vec<DataFile>,
    mut may_commit: impl AsyncFnMut() -> Result<bool, DbStop>,
) -> Result<(), ViewError> {
    let snapshot_id =
        i64::from(rand::random::<u32>()) << 31 | i64::from(rand::random::<u32>() >> 1);
    let mut tried = 0;
    let mut refused = None;
    loop {
        let table = catalog.load_table(ident).await.map_err(catalog_error)?;
        if table.metadata().snapshot_by_id(snapshot_id).is_some() {
            return Ok(());
        }
        if tried == COMMIT_TRIES {
            return Err(refused.map_or_else(|| failed(None), catalog_error));
        }
        if !may_commit().await.map_err(ViewError::Stopped)? {
            delete_files(&table, &files).await;
            return Err(ViewError::Canceled);
        }
        let head = head_files(&table).await.map_err(catalog_error)?;
        let added = files.clone();
        let committed = catalog
            .commit(&table, |tx| {
                let mut action = tx
                    .overwrite_files()
                    .set_snapshot_id(snapshot_id)
                    .add_data_files(added)
                    .delete_files(head);
                // Also what makes a snapshot when nothing is added or removed.
                action.set_snapshot_properties(HashMap::from([(
                    RUN_ID_PROPERTY.to_owned(),
                    run_id.to_string(),
                )]));
                Ok(action.apply(tx)?)
            })
            .await;
        match committed {
            Ok(_) => return Ok(()),
            Err(error) => {
                tried += 1;
                refused = Some(error);
                tokio::time::sleep(COMMIT_BACKOFF * tried).await;
            }
        }
    }
}

/// A delete that fails leaves the file to the orphan sweep.
async fn delete_files(table: &Table, files: &[DataFile]) {
    for file in files {
        if let Err(error) = table.file_io().delete(file.file_path()).await {
            tracing::warn!(kind = %error.kind(), "a view's unused file was not deleted");
        }
    }
}

/// The upkeep of every view table of the org until `stop`: snapshot expiry, the orphan sweep,
/// and, with `meter`, the hourly size sample.
pub(crate) async fn run_view_upkeep(
    writer: Arc<ViewWriter>,
    meter: Option<(Usage, OrgId)>,
    stop: CancellationToken,
) {
    let catalog = loop {
        match writer.catalog().await {
            Ok(catalog) => break catalog.clone(),
            Err(error) => tracing::warn!(error = ?error, "no catalog for the view upkeep"),
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(CONNECT_PAUSE) => {}
        }
    };
    // Dropping the set aborts every loop.
    let mut loops = JoinSet::new();
    for (view, table) in &writer.tables {
        let (swept, name, token) = (catalog.clone(), table.clone(), stop.child_token());
        loops.spawn(async move {
            if let Err(error) = run_view_maintenance(swept, name, token).await {
                tracing::warn!(error = %error, "a view's upkeep ended");
            }
        });
        if let Some((usage, org)) = &meter {
            loops.spawn(run_size_tick(
                catalog.clone(),
                table.clone(),
                org.clone(),
                Subject::Output(OutputLabel(view.clone())),
                usage.clone(),
            ));
        }
    }
    stop.cancelled().await;
}

/// The in-memory catalog the refresh tests share, with the faults they need.
#[cfg(test)]
pub(crate) mod testing {
    use std::collections::VecDeque;
    use std::path::PathBuf;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use arrow::array::{Array, AsArray, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Int64Type, Schema as ArrowSchema};
    use async_trait::async_trait;
    use datafusion::physical_plan::memory::MemoryStream;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::{
        Catalog, CatalogBuilder, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit,
    };
    use stair_batch::{BatchRuntime, BatchSession, RunContext, TimestampUs};
    use stair_bridge::{CatalogName, IcebergAuth, IcebergConfig, S3Storage};
    use stair_org::{ColumnEntry, ColumnType};

    use super::*;

    pub(crate) const NAMESPACE: &str = "ns";

    pub(crate) enum Fault {
        /// The commit does not apply and the reply is a conflict.
        Refuse,
        /// The commit applies and the reply is lost.
        LoseReply,
    }

    #[derive(Default)]
    pub(crate) struct Faults {
        down: AtomicBool,
        turned_away: AtomicUsize,
        commits: AtomicUsize,
        script: Mutex<VecDeque<Fault>>,
        create_delay: Mutex<Duration>,
        commit_delay: Mutex<Duration>,
    }

    impl Faults {
        /// Every call fails as a transport failure does.
        pub(crate) fn set_down(&self, down: bool) {
            self.down.store(down, Ordering::SeqCst);
        }

        /// Calls refused while the catalog was down.
        pub(crate) fn turned_away(&self) -> usize {
            self.turned_away.load(Ordering::SeqCst)
        }

        /// Commit calls made.
        pub(crate) fn commits(&self) -> usize {
            self.commits.load(Ordering::SeqCst)
        }

        pub(crate) fn script(&self, faults: impl IntoIterator<Item = Fault>) {
            self.script.lock().expect("script").extend(faults);
        }

        pub(crate) fn delay_create(&self, delay: Duration) {
            *self.create_delay.lock().expect("delay") = delay;
        }

        pub(crate) fn delay_commit(&self, delay: Duration) {
            *self.commit_delay.lock().expect("delay") = delay;
        }

        fn reach(&self) -> iceberg::Result<()> {
            if !self.down.load(Ordering::SeqCst) {
                return Ok(());
            }
            self.turned_away.fetch_add(1, Ordering::SeqCst);
            Err(Error::new(ErrorKind::Unexpected, "connection refused"))
        }
    }

    struct Faulty {
        inner: Arc<dyn Catalog>,
        faults: Arc<Faults>,
    }

    impl std::fmt::Debug for Faulty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Faulty")
        }
    }

    #[async_trait]
    impl Catalog for Faulty {
        async fn list_namespaces(
            &self,
            parent: Option<&NamespaceIdent>,
        ) -> iceberg::Result<Vec<NamespaceIdent>> {
            self.inner.list_namespaces(parent).await
        }
        async fn create_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<Namespace> {
            self.inner.create_namespace(namespace, properties).await
        }
        async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
            self.inner.get_namespace(namespace).await
        }
        async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
            self.inner.namespace_exists(namespace).await
        }
        async fn update_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<()> {
            self.inner.update_namespace(namespace, properties).await
        }
        async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
            self.inner.drop_namespace(namespace).await
        }
        async fn list_tables(
            &self,
            namespace: &NamespaceIdent,
        ) -> iceberg::Result<Vec<TableIdent>> {
            self.inner.list_tables(namespace).await
        }
        async fn create_table(
            &self,
            namespace: &NamespaceIdent,
            creation: TableCreation,
        ) -> iceberg::Result<Table> {
            self.faults.reach()?;
            let delay = *self.faults.create_delay.lock().expect("delay");
            tokio::time::sleep(delay).await;
            self.inner.create_table(namespace, creation).await
        }
        async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
            self.faults.reach()?;
            self.inner.load_table(table).await
        }
        async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
            self.inner.drop_table(table).await
        }
        async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
            self.inner.purge_table(table).await
        }
        async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
            self.inner.table_exists(table).await
        }
        async fn rename_table(&self, from: &TableIdent, to: &TableIdent) -> iceberg::Result<()> {
            self.inner.rename_table(from, to).await
        }
        async fn register_table(
            &self,
            table: &TableIdent,
            location: String,
        ) -> iceberg::Result<Table> {
            self.inner.register_table(table, location).await
        }
        async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
            self.faults.reach()?;
            self.faults.commits.fetch_add(1, Ordering::SeqCst);
            let delay = *self.faults.commit_delay.lock().expect("delay");
            tokio::time::sleep(delay).await;
            let fault = self.faults.script.lock().expect("script").pop_front();
            match fault {
                None => self.inner.update_table(commit).await,
                Some(Fault::Refuse) => {
                    Err(Error::new(ErrorKind::CatalogCommitConflicts, "refused"))
                }
                Some(Fault::LoseReply) => {
                    self.inner.update_table(commit).await?;
                    Err(Error::new(ErrorKind::Unexpected, "reply lost"))
                }
            }
        }
    }

    fn wrap(inner: &Arc<dyn Catalog>, faults: &Arc<Faults>) -> IcebergCatalog {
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
        let faulty = Faulty {
            inner: Arc::clone(inner),
            faults: Arc::clone(faults),
        };
        IcebergCatalog::from_catalog(Arc::new(faulty), &config, &SecretSource::from_env())
            .expect("catalog")
    }

    /// A view of one `bigint` column `n`, whose query is never run here.
    pub(crate) fn numbers(name: &str) -> MaterializedView {
        view(name, &[("n", ColumnType::Bigint, true)], "select 1")
    }

    pub(crate) fn view(
        name: &str,
        columns: &[(&str, ColumnType, bool)],
        query: &str,
    ) -> MaterializedView {
        MaterializedView {
            name: name.to_owned(),
            columns: columns
                .iter()
                .map(|(name, ty, nullable)| ColumnEntry {
                    name: (*name).to_owned(),
                    ty: *ty,
                    nullable: *nullable,
                })
                .collect(),
            query: query.to_owned(),
        }
    }

    pub(crate) fn stream(batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        let schema = batches[0].schema();
        Box::pin(MemoryStream::try_new(batches, schema, None).expect("stream"))
    }

    /// One `bigint` column `n` holding `values`.
    pub(crate) fn rows(values: &[i64]) -> RecordBatch {
        let schema = ArrowSchema::new(vec![Field::new("n", DataType::Int64, true)]);
        let array: Arc<dyn Array> = Arc::new(Int64Array::from(values.to_vec()));
        RecordBatch::try_new(Arc::new(schema), vec![array]).expect("batch")
    }

    /// A warehouse on the local disk behind one in-memory catalog. `catalog` is the writer's,
    /// with `faults`; `reader` reads the same tables without them.
    pub(crate) struct Lake {
        inner: Arc<dyn Catalog>,
        pub(crate) faults: Arc<Faults>,
        pub(crate) catalog: IcebergCatalog,
        pub(crate) reader: IcebergCatalog,
        dir: PathBuf,
    }

    impl Lake {
        pub(crate) async fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("views_{}_{tag}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("warehouse dir");
            let memory = MemoryCatalogBuilder::default()
                .with_storage_factory(Arc::new(LocalFsStorageFactory))
                .load(
                    "memory",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_owned(),
                        format!("file://{}", dir.display()),
                    )]),
                )
                .await
                .expect("memory catalog");
            let inner: Arc<dyn Catalog> = Arc::new(memory);
            inner
                .create_namespace(&NamespaceIdent::new(NAMESPACE.to_owned()), HashMap::new())
                .await
                .expect("namespace");
            let faults = Arc::default();
            let catalog = wrap(&inner, &faults);
            let reader = wrap(&inner, &Arc::default());
            Self {
                inner,
                faults,
                catalog,
                reader,
                dir,
            }
        }

        pub(crate) fn table_ref(name: &str) -> LakeTableRef {
            LakeTableRef {
                namespace: NAMESPACE.to_owned(),
                table: name.to_owned(),
            }
        }

        /// A writer whose views are stored in the tables of their own names.
        pub(crate) fn writer(&self, views: &[&str]) -> ViewWriter {
            let tables = views
                .iter()
                .map(|name| ((*name).to_owned(), Self::table_ref(name)))
                .collect();
            ViewWriter::connected(self.catalog.clone(), tables)
        }

        /// One refresh of `view` with `values`, which every check lets commit.
        pub(crate) async fn replace(
            &self,
            view: &MaterializedView,
            values: &[i64],
        ) -> Result<u64, ViewError> {
            self.writer(&[&view.name])
                .replace(
                    view,
                    Uuid::new_v4(),
                    stream(vec![rows(values)]),
                    async || Ok(true),
                )
                .await
        }

        pub(crate) async fn load(&self, name: &str) -> Table {
            let ident = Self::table_ref(name).ident().expect("ident");
            self.inner.load_table(&ident).await.expect("load")
        }

        pub(crate) async fn exists(&self, name: &str) -> bool {
            let ident = Self::table_ref(name).ident().expect("ident");
            self.inner.table_exists(&ident).await.expect("exists")
        }

        /// The sorted values of column `column` at `snapshot`; `None` for a null.
        pub(crate) async fn read_at(
            &self,
            name: &str,
            column: &str,
            snapshot: Option<i64>,
        ) -> Vec<Option<i64>> {
            let table = self.load(name).await;
            let columns: Vec<(u32, String)> = stored_columns(&table)
                .expect("columns")
                .into_iter()
                .map(|c| (c.id, c.name))
                .collect();
            let run = RunContext {
                run_id: Uuid::nil(),
                time: TimestampUs::EPOCH,
                previous_time: TimestampUs::EPOCH,
            };
            let runtime = BatchRuntime::new(64 << 20);
            let session = BatchSession::build(&runtime, &run).expect("session");
            session
                .register_lake("t", table, snapshot, &columns)
                .expect("register");
            let sql = format!("select cast({column} as bigint) from t order by 1 nulls first");
            let batches = session.run(&sql).await.expect("query");
            batches
                .iter()
                .flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().iter())
                .collect()
        }

        /// The values of `column` at the head.
        pub(crate) async fn read(&self, name: &str, column: &str) -> Vec<Option<i64>> {
            let head = self.load(name).await.metadata().current_snapshot_id();
            self.read_at(name, column, head).await
        }

        /// Replaces the rows of a source table, past the writer's faults.
        pub(crate) async fn source(&self, name: &str, values: &[i64]) {
            let tables = BTreeMap::from([(name.to_owned(), Self::table_ref(name))]);
            ViewWriter::connected(self.reader.clone(), tables)
                .replace(
                    &numbers(name),
                    Uuid::new_v4(),
                    stream(vec![rows(values)]),
                    async || Ok(true),
                )
                .await
                .expect("source rows");
        }

        /// Sets the log position that `name` covers, as a lake commit does.
        pub(crate) async fn watermark(&self, name: &str, value: &str) {
            let table = self.load(name).await;
            self.reader
                .commit(&table, |tx| {
                    let update = tx.update_table_properties();
                    Ok(update
                        .set(
                            crate::sink::lake::watermark::WATERMARK_KEY.to_owned(),
                            value.to_owned(),
                        )
                        .apply(tx)?)
                })
                .await
                .expect("watermark");
        }

        /// Registers the table `name` under `namespace` too, as a mirror of an org's namespace.
        pub(crate) async fn copy_into(&self, namespace: &str, name: &str) {
            let namespace = NamespaceIdent::new(namespace.to_owned());
            self.inner
                .create_namespace(&namespace, HashMap::new())
                .await
                .expect("namespace");
            let location = self.load(name).await;
            let location = location.metadata_location().expect("location").to_owned();
            self.inner
                .register_table(&TableIdent::new(namespace, name.to_owned()), location)
                .await
                .expect("register");
        }
    }

    impl Drop for Lake {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use stair_org::ColumnType;

    use super::testing::{Fault, Lake, numbers, rows, stream, view};
    use super::*;

    fn head(table: &Table) -> i64 {
        table.metadata().current_snapshot_id().expect("a snapshot")
    }

    /// Parquet files under the table's location.
    fn data_files(table: &Table) -> usize {
        fn count(dir: &std::path::Path) -> usize {
            std::fs::read_dir(dir).map_or(0, |entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| {
                        let path = entry.path();
                        if path.is_dir() {
                            count(&path)
                        } else {
                            usize::from(path.extension().is_some_and(|e| e == "parquet"))
                        }
                    })
                    .sum()
            })
        }
        let location = table.metadata().location();
        count(std::path::Path::new(location.trim_start_matches("file://")))
    }

    #[tokio::test]
    async fn refresh_replaces_every_row_and_the_old_and_new_snapshot_read_whole() {
        let lake = Lake::new("whole").await;
        let daily = numbers("daily");

        assert_eq!(lake.replace(&daily, &[1, 2, 3]).await.expect("first"), 3);
        let first = head(&lake.load("daily").await);
        assert_eq!(lake.replace(&daily, &[3, 4]).await.expect("second"), 2);
        let table = lake.load("daily").await;

        assert_eq!(lake.read("daily", "n").await, [Some(3), Some(4)]);
        assert_eq!(
            lake.read_at("daily", "n", Some(first)).await,
            [Some(1), Some(2), Some(3)]
        );
        // One snapshot per try, each one `overwrite` that names its run.
        assert_eq!(table.metadata().snapshots().count(), 2);
        let summary = table.metadata().current_snapshot().expect("head").summary();
        assert_eq!(summary.operation, iceberg::spec::Operation::Overwrite);
        assert!(summary.additional_properties.contains_key(RUN_ID_PROPERTY));
    }

    #[tokio::test]
    async fn refresh_with_zero_rows_still_commits_a_snapshot() {
        let lake = Lake::new("zero").await;
        let daily = numbers("daily");

        assert_eq!(lake.replace(&daily, &[]).await.expect("first"), 0);
        let first = head(&lake.load("daily").await);
        assert_eq!(lake.read("daily", "n").await, Vec::<Option<i64>>::new());
        lake.replace(&daily, &[1]).await.expect("rows");
        assert_eq!(lake.replace(&daily, &[]).await.expect("emptied"), 0);
        let emptied = head(&lake.load("daily").await);
        assert_eq!(lake.read("daily", "n").await, Vec::<Option<i64>>::new());
        lake.replace(&daily, &[]).await.expect("still empty");

        assert_ne!(first, emptied);
        assert_ne!(emptied, head(&lake.load("daily").await));
    }

    #[tokio::test]
    async fn refresh_a_failed_try_changes_no_rows() {
        let lake = Lake::new("failed").await;
        let strict = view("daily", &[("n", ColumnType::Bigint, false)], "select 1");
        lake.replace(&strict, &[1]).await.expect("first");
        let before = head(&lake.load("daily").await);
        let writer = lake.writer(&["daily"]);
        let refresh = async |rows: SendableRecordBatchStream| {
            writer
                .replace(&strict, Uuid::new_v4(), rows, async || Ok(true))
                .await
        };

        // The query fails after it gave a first batch.
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "n",
            DataType::Int64,
            true,
        )]));
        let broken = futures::stream::iter([
            Ok(rows(&[7])),
            Err(DataFusionError::Execution("row 7 is wrong".to_owned())),
        ]);
        let broken = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), broken));
        let query = refresh(broken).await;
        assert!(
            matches!(&query, Err(ViewError::Failed(error))
                if error.code == RunErrorCode::ViewFailed && error.detail.is_none()),
            "{query:?}"
        );

        let out_of_memory =
            futures::stream::iter([Err(DataFusionError::ResourcesExhausted("pool".to_owned()))]);
        let out_of_memory = Box::pin(RecordBatchStreamAdapter::new(schema, out_of_memory));
        let exhausted = refresh(out_of_memory).await;
        assert!(
            matches!(&exhausted, Err(ViewError::Failed(error))
                if error.code == RunErrorCode::OutOfMemory),
            "{exhausted:?}"
        );

        let null = arrow::array::RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "n",
                DataType::Int64,
                true,
            )])),
            vec![Arc::new(arrow::array::Int64Array::from(vec![None::<i64>]))],
        )
        .expect("batch");
        let refused = refresh(stream(vec![null])).await;
        assert!(
            matches!(&refused, Err(ViewError::Failed(error))
                if error.detail.as_deref().is_some_and(|d| d.contains("`n`"))),
            "{refused:?}"
        );

        assert_eq!(head(&lake.load("daily").await), before);
        assert_eq!(lake.read("daily", "n").await, [Some(1)]);
    }

    #[tokio::test]
    async fn refresh_a_refused_commit_is_tried_three_times_with_one_snapshot_id() {
        let lake = Lake::new("refused").await;
        let daily = numbers("daily");
        lake.replace(&daily, &[1]).await.expect("first");

        lake.faults.script([Fault::Refuse, Fault::Refuse]);
        let before = lake.faults.commits();
        let asked = AtomicUsize::new(0);
        lake.writer(&["daily"])
            .replace(
                &daily,
                Uuid::new_v4(),
                stream(vec![rows(&[2])]),
                async || {
                    asked.fetch_add(1, Ordering::SeqCst);
                    Ok(true)
                },
            )
            .await
            .expect("the third call lands");
        assert_eq!(lake.faults.commits() - before, 3);
        assert_eq!(asked.load(Ordering::SeqCst), 3, "asked before each call");
        assert_eq!(lake.read("daily", "n").await, [Some(2)]);
        // The first write and the second refresh made one file each: nothing was written twice.
        assert_eq!(data_files(&lake.load("daily").await), 2);

        lake.faults
            .script([Fault::Refuse, Fault::Refuse, Fault::Refuse]);
        let refused = lake.replace(&daily, &[3]).await;
        assert!(matches!(refused, Err(ViewError::Failed(_))), "{refused:?}");
        assert_eq!(lake.read("daily", "n").await, [Some(2)]);
    }

    #[tokio::test]
    async fn refresh_a_lost_reply_lands_once() {
        let lake = Lake::new("lost").await;
        let daily = numbers("daily");
        lake.replace(&daily, &[1]).await.expect("first");
        let before = lake.faults.commits();

        lake.faults.script([Fault::LoseReply]);
        assert_eq!(lake.replace(&daily, &[2]).await.expect("landed"), 1);

        assert_eq!(lake.faults.commits() - before, 1);
        assert_eq!(lake.load("daily").await.metadata().snapshots().count(), 2);
        assert_eq!(lake.read("daily", "n").await, [Some(2)]);
    }

    #[tokio::test]
    async fn refresh_a_canceled_run_commits_nothing_and_deletes_its_files() {
        let lake = Lake::new("canceled").await;
        let daily = numbers("daily");
        lake.replace(&daily, &[1]).await.expect("first");
        let writer = lake.writer(&["daily"]);

        let canceled = writer
            .replace(
                &daily,
                Uuid::new_v4(),
                stream(vec![rows(&[2])]),
                async || Ok(false),
            )
            .await;
        assert!(matches!(canceled, Err(ViewError::Canceled)), "{canceled:?}");
        let moved = writer
            .replace(
                &daily,
                Uuid::new_v4(),
                stream(vec![rows(&[3])]),
                async || Err(DbStop::DocumentMoved),
            )
            .await;
        assert!(
            matches!(moved, Err(ViewError::Stopped(DbStop::DocumentMoved))),
            "{moved:?}"
        );

        assert_eq!(lake.read("daily", "n").await, [Some(1)]);
        // The first refresh's file, and the one of the try that could not be checked, which is
        // left to the orphan sweep.
        assert_eq!(data_files(&lake.load("daily").await), 2);
    }

    #[tokio::test]
    async fn refresh_an_unreachable_catalog_is_told_apart_from_a_failure() {
        let lake = Lake::new("unreachable").await;
        lake.faults.set_down(true);
        let down = lake.replace(&numbers("daily"), &[1]).await;
        assert!(matches!(down, Err(ViewError::Unreachable(_))), "{down:?}");
        lake.faults.set_down(false);
        assert!(!lake.exists("daily").await);
    }

    #[tokio::test]
    async fn refresh_adds_and_widens_columns_and_refuses_another_type_change() {
        let lake = Lake::new("evolve").await;
        let narrow = view("daily", &[("n", ColumnType::Integer, true)], "select 1");
        let small = |values: Vec<i32>| {
            arrow::array::RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![Field::new(
                    "n",
                    DataType::Int32,
                    true,
                )])),
                vec![Arc::new(arrow::array::Int32Array::from(values))],
            )
            .expect("batch")
        };
        let writer = lake.writer(&["daily"]);
        let refresh = async |view: &MaterializedView, batch| {
            writer
                .replace(view, Uuid::new_v4(), stream(vec![batch]), async || Ok(true))
                .await
        };
        refresh(&narrow, small(vec![1])).await.expect("first");

        // `integer` widens to `bigint`, and a new column is added.
        let wide = view(
            "daily",
            &[
                ("n", ColumnType::Bigint, true),
                ("m", ColumnType::Bigint, true),
            ],
            "select 1",
        );
        let both = arrow::array::RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("n", DataType::Int64, true),
                Field::new("m", DataType::Int64, true),
            ])),
            vec![
                Arc::new(arrow::array::Int64Array::from(vec![5_000_000_000])),
                Arc::new(arrow::array::Int64Array::from(vec![7])),
            ],
        )
        .expect("batch");
        refresh(&wide, both).await.expect("evolved");
        assert_eq!(lake.read("daily", "n").await, [Some(5_000_000_000)]);
        assert_eq!(lake.read("daily", "m").await, [Some(7)]);
        let stored = stored_columns(&lake.load("daily").await).expect("columns");
        let listed: Vec<_> = stored.iter().map(|c| (c.id, c.ty.as_str())).collect();
        assert_eq!(listed, [(1, "bigint"), (2, "bigint")]);

        // A column the view no longer has stays, and is null.
        let only = view("daily", &[("m", ColumnType::Bigint, true)], "select 1");
        let m = arrow::array::RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "m",
                DataType::Int64,
                true,
            )])),
            vec![Arc::new(arrow::array::Int64Array::from(vec![8]))],
        )
        .expect("batch");
        refresh(&only, m).await.expect("narrowed");
        assert_eq!(lake.read("daily", "n").await, [None]);

        let text = view("daily", &[("m", ColumnType::Text, true)], "select 1");
        let words = arrow::array::RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "m",
                DataType::Utf8,
                true,
            )])),
            vec![Arc::new(arrow::array::StringArray::from(vec!["x"]))],
        )
        .expect("batch");
        let refused = refresh(&text, words).await;
        assert!(
            matches!(&refused, Err(ViewError::Failed(error))
                if error.detail.as_deref().is_some_and(|d| d.contains("`m`"))),
            "{refused:?}"
        );
        assert_eq!(lake.read("daily", "m").await, [Some(8)]);
    }

    #[tokio::test]
    async fn refresh_writes_row_groups_of_64_mib() {
        let lake = Lake::new("groups").await;
        lake.replace(&numbers("daily"), &[1]).await.expect("first");
        let table = lake.load("daily").await;
        let properties = view_properties(table.metadata().properties()).expect("properties");
        assert_eq!(properties.parquet_row_group_size_bytes, 64 * 1024 * 1024);
    }

    #[tokio::test]
    async fn refresh_upkeep_runs_until_it_is_stopped() {
        let lake = Lake::new("upkeep").await;
        lake.replace(&numbers("daily"), &[1]).await.expect("first");
        let stop = CancellationToken::new();
        let writer = Arc::new(lake.writer(&["daily", "never_refreshed"]));
        let upkeep = tokio::spawn(run_view_upkeep(writer, None, stop.clone()));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!upkeep.is_finished());
        stop.cancel();
        upkeep.await.expect("join");
        assert_eq!(lake.read("daily", "n").await, [Some(1)]);
    }
}
