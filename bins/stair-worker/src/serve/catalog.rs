// SPDX-License-Identifier: Apache-2.0
//! Directory [`OrgCatalog`]: a listed org gets one schema, and each table label resolves
//! through the controller's `GetStairTable` when it is queried (R9-7, PD-RW27).
//!
//! The worker never derives a physical name: the Iceberg table comes from the controller's
//! answer, which must name the org's own namespace. The table is read through the org's
//! reader principal at its current snapshot (P12.37 PD5, PD9, D-IC14). Nothing is cached
//! across queries but the catalog connection and, bounded, the file IO of recent tables (LR5);
//! every statement still asks the controller and reloads the table.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, Session, TableProvider};
use datafusion::common::project_schema;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt;
use iceberg::io::FileIO;
use stair_batch::{
    ErrorClass, LakeReadStage, OrgCatalog, OrgSchemas, QueryError, ScanError, lake_read_stage,
    lake_table_provider,
};
use stair_bridge::provision::org_tag;
use stair_bridge::{
    IcebergCatalog, IcebergError, LakeTableRef, OrgId, PinPolicy, SecretName, SecretSource, Table,
    select_pin,
};
use stair_control::pb::control as pb;
use stair_metrics::Timer;
use tokio::sync::Mutex;
use tonic::{Code, Status};

use crate::batch::lake::{LakeReadError, PinnedLake, connect_reader, pin_lake};
use crate::batch::view::stored_columns;
use crate::membership::Controller;
use crate::sink::lake::watermark::SOURCE_KEY;

/// The session's default schema, where a rendered `FROM "label"` resolves.
const LAKE_SCHEMA: &str = "org";

/// The controller's table lookup. `StairControlClient` in production, a fake in tests.
pub(crate) trait ControllerTables: Send + Sync + 'static {
    /// `GetStairTable`.
    fn get(
        &self,
        request: pb::GetStairTableRequest,
    ) -> impl Future<Output = Result<pb::GetStairTableResponse, Status>> + Send;
}

impl ControllerTables for Controller {
    fn get(
        &self,
        request: pb::GetStairTableRequest,
    ) -> impl Future<Output = Result<pb::GetStairTableResponse, Status>> + Send {
        let mut client = self.clone();
        async move {
            client
                .get_stair_table(request)
                .await
                .map(tonic::Response::into_inner)
        }
    }
}

/// What a served label needs: its Iceberg table and the declared name of each column id.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Served {
    pub(crate) table: LakeTableRef,
    pub(crate) columns: Vec<(u32, String)>,
    /// The reader's catalog secret from the controller; `None` reads anonymously.
    pub(crate) reader: Option<SecretName>,
    /// A view: its columns are in the table's property, not in the answer (P12.42 D-BI7).
    pub(crate) is_view: bool,
    /// An Operational table's CDC mirror (P12.38 D-CDC11): its schema carries the source position.
    pub(crate) is_mirror: bool,
}

/// The field metadata key that holds a column's exact SQL type name.
const TYPE_METADATA: &str = "radian.type";

/// The schema metadata key of a mirror's source position, `lsn.class.ordinal` (P12.43 D-ST3).
/// The Table API reads it from `get_schema`.
const SOURCE_METADATA: &str = "radian.cdc.source";

fn transient(detail: String) -> ScanError {
    ScanError::Bridge {
        class: ErrorClass::Transient,
        detail,
    }
}

fn permanent(detail: &str) -> ScanError {
    ScanError::Bridge {
        class: ErrorClass::Permanent,
        detail: detail.to_owned(),
    }
}

/// The Lakekeeper namespace of `org`: its database name.
pub(crate) fn namespace_of(org: &str) -> String {
    format!("stair_{}", org_tag(org))
}

/// `None` is an unknown table: `NOT_FOUND`, an invalid label, a table Flight does not serve
/// (Operational with no mirror), or an answer naming a namespace that is not the org's. A retired Lake
/// table still answers, read-only. Any other failure is transient, so an unreachable
/// controller is `Unavailable` and never "unknown".
pub(crate) async fn served<C: ControllerTables>(
    controller: &C,
    org: &str,
    label: &str,
) -> Result<Option<Served>, ScanError> {
    let request = pb::GetStairTableRequest {
        org_id: org.to_owned(),
        table: label.to_owned(),
        known: None,
    };
    let timer = Timer::start();
    let answer = controller.get(request).await;
    lake_read_stage(LakeReadStage::GetTable, timer);
    let response = match answer {
        Ok(response) => response,
        Err(status) if matches!(status.code(), Code::NotFound | Code::InvalidArgument) => {
            return Ok(None);
        }
        Err(status) => return Err(transient(format!("controller {:?}", status.code()))),
    };
    let Some(pb::get_stair_table_response::Answer::Table(table)) = response.answer else {
        return Err(permanent("controller answered without a table"));
    };
    let (wire, is_view, is_mirror) = match table.shape {
        Some(pb::stair_table::Shape::Lake(lake)) => (
            lake.table
                .ok_or_else(|| permanent("controller answered without a lake table"))?,
            false,
            false,
        ),
        // An Operational table reads through its mirror (P12.38 D-CDC11); none yet is unknown.
        Some(pb::stair_table::Shape::Operational(operational)) => match operational.mirror {
            Some(mirror) => (mirror, false, true),
            None => return Ok(None),
        },
        Some(pb::stair_table::Shape::View(view)) => (
            view.table
                .ok_or_else(|| permanent("controller answered without a batch table"))?,
            true,
            false,
        ),
        None => return Ok(None),
    };
    if wire.namespace != namespace_of(org) {
        tracing::warn!(org, label, "lake.cross_org_refused");
        return Ok(None);
    }
    let reader = table
        .reader_secret
        .as_deref()
        .map(SecretName::parse)
        .transpose()
        .map_err(|_| permanent("the reader secret name is invalid"))?;
    Ok(Some(Served {
        table: LakeTableRef {
            namespace: wire.namespace,
            table: wire.table,
        },
        columns: table.columns.into_iter().map(|c| (c.id, c.name)).collect(),
        reader,
        is_view,
        is_mirror,
    }))
}

/// A batch output table with the stored type name of each column in its field metadata, so
/// `get_schema` can tell `varchar` from `text`. Scans pass straight to the inner provider.
#[derive(Debug)]
struct TypedProvider {
    inner: Arc<dyn TableProvider>,
    schema: SchemaRef,
}

#[async_trait]
impl TableProvider for TypedProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let plan = self.inner.scan(state, projection, filters, limit).await?;
        let schema = project_schema(&self.schema, projection)?;
        Ok(Arc::new(TypedExec::new(plan, schema)))
    }
}

/// `inner` under `schema`, which holds the same columns with more field metadata. DataFusion
/// requires a scan's schema to equal its provider's, metadata included, so the scan carries the
/// type names too. Rows pass through untouched.
#[derive(Debug)]
struct TypedExec {
    inner: Arc<dyn ExecutionPlan>,
    props: Arc<PlanProperties>,
}

impl TypedExec {
    fn new(inner: Arc<dyn ExecutionPlan>, schema: SchemaRef) -> Self {
        let below = inner.properties();
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            below.output_partitioning().clone(),
            below.emission_type,
            below.boundedness,
        ));
        Self { inner, props }
    }
}

impl DisplayAs for TypedExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TypedExec")
    }
}

impl ExecutionPlan for TypedExec {
    fn name(&self) -> &str {
        "TypedExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let only = children
            .pop()
            .ok_or_else(|| DataFusionError::Internal("TypedExec has one child".into()))?;
        Ok(Arc::new(Self::new(only, self.schema())))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        let schema = self.schema();
        let rows = self.inner.execute(partition, context)?;
        let typed = Arc::clone(&schema);
        let relabelled = rows.map(move |batch| {
            let batch = batch?;
            let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
            Ok(RecordBatch::try_new_with_options(
                Arc::clone(&typed),
                batch.columns().to_vec(),
                &options,
            )?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, relabelled)))
    }
}

/// `table` at `snapshot_id`, its columns and types from the `stair.batch.columns` property.
fn view_provider(
    table: Table,
    snapshot_id: Option<i64>,
) -> Result<Arc<dyn TableProvider>, ScanError> {
    let stored =
        stored_columns(&table).ok_or_else(|| permanent("the view holds no column list"))?;
    let named: Vec<(u32, String)> = stored.iter().map(|c| (c.id, c.name.clone())).collect();
    let inner = lake_table_provider(table, snapshot_id, &named)
        .map_err(|err| permanent(&err.to_string()))?;
    let fields: Vec<Arc<Field>> = inner
        .schema()
        .fields()
        .iter()
        .map(|field| {
            let Some(column) = stored.iter().find(|c| c.name == *field.name()) else {
                return Arc::clone(field);
            };
            let mut metadata = field.metadata().clone();
            metadata.insert(TYPE_METADATA.to_owned(), column.ty.clone());
            Arc::new(field.as_ref().clone().with_metadata(metadata))
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));
    Ok(Arc::new(TypedProvider { inner, schema }))
}

/// A view at its current snapshot. `None` is a table the first refresh has not created.
async fn pin_view(
    catalog: &IcebergCatalog,
    view: &LakeTableRef,
) -> Result<Option<PinnedLake>, ScanError> {
    let ident = view.ident().map_err(|err| transient(err.to_string()))?;
    let table = match catalog.load_table(&ident).await {
        Ok(table) => table,
        Err(IcebergError::TableNotFound { .. }) => return Ok(None),
        Err(err) => return Err(transient(err.to_string())),
    };
    let snapshot_id = select_pin(&table, PinPolicy::Current)
        .await
        .map_err(|err| transient(err.to_string()))?
        .map(|pin| pin.snapshot_id);
    Ok(Some(PinnedLake { table, snapshot_id }))
}

/// The Iceberg side of a read: the table of one served label at its current snapshot, as a
/// DataFusion provider. `None` is an org that has no reader, so its label is unknown.
pub(crate) trait LakeTables: Send + Sync + 'static {
    fn provider(
        &self,
        org: &OrgId,
        served: &Served,
    ) -> impl Future<Output = Result<Option<Arc<dyn TableProvider>>, ScanError>> + Send;
}

/// Tables whose file IO a reader keeps between statements, and how long one may sit unused
/// (LR5). Unmeasured.
pub(super) const KEPT_TABLES: usize = 256;
pub(super) const KEPT_IDLE: Duration = Duration::from_secs(10 * 60);

/// One reader catalog connection per org, opened on first use, and the file IO of the tables it
/// read lately.
pub(crate) struct ReaderCatalogs {
    secrets: SecretSource,
    open: Mutex<HashMap<OrgId, IcebergCatalog>>,
    pub(super) kept: KeptFileIo,
}

/// The last file IO of each table a reader loaded (LR5). The REST catalog hands a reloaded
/// table the credential provider of a table still alive, and the object store client is cached
/// by that provider, so holding the file IO lets the next statement reuse the client and its
/// connections instead of opening new ones. Bounded in entries and idle time; it holds no
/// table, no snapshot and no answer, only the storage side of the last load.
#[derive(Default)]
pub(super) struct KeptFileIo(std::sync::Mutex<HashMap<KeptKey, (FileIO, Instant)>>);

/// An org and its table's namespace and name.
type KeptKey = (OrgId, String, String);

impl KeptFileIo {
    pub(super) fn keep(&self, org: &OrgId, table: &LakeTableRef, file_io: &FileIO) {
        self.keep_at(Instant::now(), org, table, file_io);
    }

    pub(super) fn keep_at(
        &self,
        now: Instant,
        org: &OrgId,
        table: &LakeTableRef,
        file_io: &FileIO,
    ) {
        let mut kept = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        kept.retain(|_, (_, used)| now.duration_since(*used) < KEPT_IDLE);
        let key = (org.clone(), table.namespace.clone(), table.table.clone());
        if !kept.contains_key(&key)
            && kept.len() >= KEPT_TABLES
            && let Some(oldest) = kept
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(key, _)| key.clone())
        {
            kept.remove(&oldest);
        }
        kept.insert(key, (file_io.clone(), now));
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
}

impl ReaderCatalogs {
    pub(crate) fn new(secrets: SecretSource) -> Self {
        Self {
            secrets,
            open: Mutex::new(HashMap::new()),
            kept: KeptFileIo::default(),
        }
    }

    /// Readers whose catalog for `org` is already open: the in-memory catalog in tests.
    #[cfg(test)]
    pub(crate) fn seeded(org: OrgId, catalog: IcebergCatalog) -> Self {
        Self {
            secrets: SecretSource::from_env(),
            open: Mutex::new(HashMap::from([(org, catalog)])),
            kept: KeptFileIo::default(),
        }
    }

    async fn catalog(
        &self,
        org: &OrgId,
        reader: Option<&SecretName>,
    ) -> Result<IcebergCatalog, ScanError> {
        let mut open = self.open.lock().await;
        if let Some(catalog) = open.get(org) {
            return Ok(catalog.clone());
        }
        match connect_reader(reader, &self.secrets).await {
            Ok(catalog) => {
                open.insert(org.clone(), catalog.clone());
                Ok(catalog)
            }
            Err(LakeReadError::Unavailable(detail)) => Err(transient(detail)),
        }
    }
}

impl LakeTables for ReaderCatalogs {
    async fn provider(
        &self,
        org: &OrgId,
        served: &Served,
    ) -> Result<Option<Arc<dyn TableProvider>>, ScanError> {
        let catalog = self.catalog(org, served.reader.as_ref()).await?;
        let timer = Timer::start();
        let pinned = match served.is_view {
            true => pin_view(&catalog, &served.table).await,
            false => pin_lake(&catalog, &served.table)
                .await
                .map(Some)
                .map_err(|err| transient(err.to_string())),
        };
        lake_read_stage(LakeReadStage::LoadTable, timer);
        let Some(pinned) = pinned? else {
            return Ok(None);
        };
        self.kept.keep(org, &served.table, pinned.table.file_io());
        if served.is_view {
            return view_provider(pinned.table, pinned.snapshot_id).map(Some);
        }
        let source = served
            .is_mirror
            .then(|| source_of(&pinned.table, pinned.snapshot_id))
            .flatten();
        let provider = lake_table_provider(pinned.table, pinned.snapshot_id, &served.columns)
            .map_err(|err| permanent(&err.to_string()))?;
        Ok(Some(match source {
            Some(source) => with_source(provider, source),
            None => provider,
        }))
    }
}

/// The source position the mirror's pinned snapshot summary holds. `None`: no snapshot yet, or
/// the writer has not stamped one.
fn source_of(table: &Table, snapshot_id: Option<i64>) -> Option<String> {
    let snapshot = table.metadata().snapshot_by_id(snapshot_id?)?;
    snapshot
        .summary()
        .additional_properties
        .get(SOURCE_KEY)
        .cloned()
}

/// `inner` whose schema carries `source` as schema metadata, so `get_schema` reports how far the
/// mirror has applied the source (P12.43 D-ST3).
fn with_source(inner: Arc<dyn TableProvider>, source: String) -> Arc<dyn TableProvider> {
    let schema = Arc::new(
        inner
            .schema()
            .as_ref()
            .clone()
            .with_metadata([(SOURCE_METADATA.to_owned(), source)].into()),
    );
    Arc::new(TypedProvider { inner, schema })
}

/// Every table label is looked up when queried. Which orgs may query is the authorizer's
/// rule, not this catalog's (P13.1 D21).
pub(crate) struct DirectoryCatalog<C, L> {
    controller: Arc<C>,
    lake: Arc<L>,
}

impl<C: ControllerTables> DirectoryCatalog<C, ReaderCatalogs> {
    pub(crate) fn new(controller: C, secrets: SecretSource) -> Self {
        Self::with_lake(controller, ReaderCatalogs::new(secrets))
    }
}

impl<C: ControllerTables, L: LakeTables> DirectoryCatalog<C, L> {
    pub(crate) fn with_lake(controller: C, lake: L) -> Self {
        Self {
            controller: Arc::new(controller),
            lake: Arc::new(lake),
        }
    }
}

impl<C: ControllerTables, L: LakeTables> OrgCatalog for DirectoryCatalog<C, L> {
    fn schemas(&self, org: &str) -> Result<Option<OrgSchemas>, QueryError> {
        let schema = LakeSchema {
            org: OrgId::new(org),
            controller: Arc::clone(&self.controller),
            lake: Arc::clone(&self.lake),
        };
        Ok(Some(
            OrgSchemas::new().insert(LAKE_SCHEMA, Arc::new(schema)),
        ))
    }
}

/// [`SchemaProvider`] whose `table` resolves one label inside `org` only.
struct LakeSchema<C, L> {
    org: OrgId,
    controller: Arc<C>,
    lake: Arc<L>,
}

impl<C, L> std::fmt::Debug for LakeSchema<C, L> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LakeSchema")
            .field("org", &self.org)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<C: ControllerTables, L: LakeTables> SchemaProvider for LakeSchema<C, L> {
    fn table_names(&self) -> Vec<String> {
        Vec::new()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        let external = |err: ScanError| DataFusionError::External(Box::new(err));
        let Some(found) = served(&*self.controller, self.org.as_str(), name)
            .await
            .map_err(external)?
        else {
            return Ok(None);
        };
        self.lake
            .provider(&self.org, &found)
            .await
            .map_err(external)
    }

    fn table_exist(&self, _name: &str) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;
    use std::sync::Mutex as StdMutex;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::MemTable;
    use futures::TryStreamExt;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
    use stair_batch::{AdHocEngine, BatchRuntime, QueryEngine, QueryErrorKind};

    struct FakeController {
        answer: StdMutex<Result<pb::GetStairTableResponse, Status>>,
        asked: StdMutex<Vec<pb::GetStairTableRequest>>,
    }

    impl FakeController {
        fn answering(answer: Result<pb::GetStairTableResponse, Status>) -> Self {
            Self {
                answer: StdMutex::new(answer),
                asked: StdMutex::new(Vec::new()),
            }
        }

        fn table(shape: pb::stair_table::Shape, read_only: bool) -> Self {
            Self::answering(Ok(pb::GetStairTableResponse {
                answer: Some(pb::get_stair_table_response::Answer::Table(
                    pb::StairTable {
                        org_db_secret_ref: "pg-stair_acme_table_api".into(),
                        read_only,
                        shape: Some(shape),
                        columns: vec![pb::StairTableColumn {
                            id: 1,
                            name: "id".into(),
                            data_type: "bigint".into(),
                            nullable: false,
                        }],
                        ..Default::default()
                    },
                )),
            }))
        }

        /// A Lake answer naming `namespace`.
        fn lake_in(namespace: &str, read_only: bool) -> Self {
            Self::table(
                pb::stair_table::Shape::Lake(pb::LakeShape {
                    table: Some(pb::LakeTableRef {
                        namespace: namespace.to_owned(),
                        table: "t_00ff".into(),
                    }),
                    ..Default::default()
                }),
                read_only,
            )
        }

        fn lake(org: &str, read_only: bool) -> Self {
            Self::lake_in(&namespace_of(org), read_only)
        }
    }

    impl ControllerTables for FakeController {
        fn get(
            &self,
            request: pb::GetStairTableRequest,
        ) -> impl Future<Output = Result<pb::GetStairTableResponse, Status>> + Send {
            self.asked.lock().expect("asked").push(request);
            std::future::ready(self.answer.lock().expect("answer").clone())
        }
    }

    /// Tables by `(namespace, table)`, each holding one row `id = value`.
    struct MemLake(Vec<(LakeTableRef, i64)>);

    impl LakeTables for MemLake {
        fn provider(
            &self,
            _org: &OrgId,
            served: &Served,
        ) -> impl Future<Output = Result<Option<Arc<dyn TableProvider>>, ScanError>> + Send
        {
            let found = self.0.iter().find(|(table, _)| *table == served.table);
            let provider = found.map(|(_, value)| {
                let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![*value]))],
                )
                .expect("batch");
                Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("mem table"))
                    as Arc<dyn TableProvider>
            });
            std::future::ready(Ok(provider))
        }
    }

    fn two_orgs(controller: FakeController) -> DirectoryCatalog<FakeController, MemLake> {
        let lake = MemLake(vec![
            (
                LakeTableRef {
                    namespace: namespace_of("acme"),
                    table: "t_00ff".into(),
                },
                1,
            ),
            (
                LakeTableRef {
                    namespace: namespace_of("beta"),
                    table: "t_00ff".into(),
                },
                2,
            ),
        ]);
        DirectoryCatalog::with_lake(controller, lake)
    }

    fn engine(
        catalog: DirectoryCatalog<FakeController, MemLake>,
    ) -> AdHocEngine<DirectoryCatalog<FakeController, MemLake>> {
        AdHocEngine::new(
            Arc::new(BatchRuntime::new(64 * 1024 * 1024)),
            catalog,
            NonZeroUsize::MIN,
        )
    }

    async fn first_id(
        engine: &AdHocEngine<DirectoryCatalog<FakeController, MemLake>>,
        org: &str,
        sql: &str,
    ) -> Result<i64, QueryError> {
        let batches: Vec<RecordBatch> = engine
            .stream(org, sql)
            .await?
            .try_collect()
            .await
            .expect("collect");
        let column = batches[0].column(0);
        Ok(column
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64")
            .value(0))
    }

    #[test]
    fn q1_any_org_has_a_schema_the_authorizer_decides_who_may_ask() {
        assert!(matches!(
            two_orgs(FakeController::lake("acme", false)).schemas("other"),
            Ok(Some(_))
        ));
    }

    #[test]
    fn q1_listed_org_is_some() {
        assert!(matches!(
            two_orgs(FakeController::lake("acme", false)).schemas("acme"),
            Ok(Some(_))
        ));
    }

    #[tokio::test]
    async fn lake_cross_org_an_orgs_own_label_returns_its_rows() {
        let engine = engine(two_orgs(FakeController::lake("acme", false)));

        let id = first_id(&engine, "acme", "SELECT \"id\" FROM \"orders\"")
            .await
            .expect("rows");

        assert_eq!(id, 1);
    }

    #[tokio::test]
    async fn lake_cross_org_a_label_the_controller_does_not_know_in_the_org_is_unknown() {
        let engine = engine(two_orgs(FakeController::answering(Err(Status::not_found(
            "no table",
        )))));

        let err = engine
            .schema_of("acme", "SELECT \"id\" FROM \"only_in_beta\"")
            .await
            .expect_err("unknown");

        assert_eq!(err.kind(), QueryErrorKind::InvalidArgument);
    }

    #[tokio::test]
    async fn lake_cross_org_an_answer_naming_another_orgs_namespace_is_refused() {
        let controller = FakeController::lake_in(&namespace_of("beta"), false);

        let found = served(&controller, "acme", "orders").await.expect("served");

        assert_eq!(found, None);
        let engine = engine(two_orgs(FakeController::lake_in(
            &namespace_of("beta"),
            false,
        )));
        let err = engine
            .schema_of("acme", "SELECT \"id\" FROM \"orders\"")
            .await
            .expect_err("refused");
        assert_eq!(err.kind(), QueryErrorKind::InvalidArgument);
    }

    #[tokio::test]
    async fn lake_cross_org_a_label_resolves_to_the_controllers_table_and_columns() {
        let controller = FakeController::lake("acme", false);

        let found = served(&controller, "acme", "orders").await.expect("served");

        assert_eq!(
            found,
            Some(Served {
                table: LakeTableRef {
                    namespace: namespace_of("acme"),
                    table: "t_00ff".into()
                },
                columns: vec![(1, "id".into())],
                reader: None,
                is_view: false,
                is_mirror: false,
            })
        );
        let asked = controller.asked.lock().expect("asked");
        assert_eq!(
            (asked[0].org_id.as_str(), asked[0].table.as_str()),
            ("acme", "orders")
        );
        assert!(
            asked[0].known.is_none(),
            "no stamp: every query asks afresh"
        );
    }

    fn lake_with_reader(reader: &str) -> FakeController {
        let controller = FakeController::lake("acme", false);
        if let Ok(pb::GetStairTableResponse {
            answer: Some(pb::get_stair_table_response::Answer::Table(table)),
        }) = &mut *controller.answer.lock().expect("answer")
        {
            table.reader_secret = Some(reader.to_owned());
        }
        controller
    }

    #[tokio::test]
    async fn lake_auth_the_answers_reader_secret_becomes_served_reader() {
        let found = served(&lake_with_reader("lake-reader-acme"), "acme", "orders")
            .await
            .expect("served")
            .expect("some");

        assert_eq!(found.reader.expect("reader").as_str(), "lake-reader-acme");
    }

    #[tokio::test]
    async fn lake_auth_a_malformed_reader_name_is_a_permanent_scan_error() {
        let refused = served(&lake_with_reader("../x"), "acme", "orders").await;

        assert!(matches!(
            refused,
            Err(ScanError::Bridge {
                class: ErrorClass::Permanent,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn a_retired_label_still_resolves() {
        let found = served(&FakeController::lake("acme", true), "acme", "orders").await;

        assert!(matches!(found, Ok(Some(_))));
    }

    #[tokio::test]
    async fn not_found_and_a_non_lake_table_are_unknown() {
        let missing = FakeController::answering(Err(Status::not_found("no table")));
        assert!(matches!(served(&missing, "acme", "gone").await, Ok(None)));

        let operational = FakeController::table(
            pb::stair_table::Shape::Operational(pb::OperationalShape {
                relation: None,
                mirror: None,
                synced: false,
            }),
            false,
        );
        assert!(matches!(
            served(&operational, "acme", "ops").await,
            Ok(None)
        ));
    }

    fn operational_with_mirror(namespace: &str) -> FakeController {
        FakeController::table(
            pb::stair_table::Shape::Operational(pb::OperationalShape {
                relation: None,
                mirror: Some(pb::LakeTableRef {
                    namespace: namespace.to_owned(),
                    table: "t_ab_g1".to_owned(),
                }),
                synced: false,
            }),
            false,
        )
    }

    /// Serves one row, and marks a mirror with a source position.
    struct Positioned;

    impl LakeTables for Positioned {
        async fn provider(
            &self,
            org: &OrgId,
            served: &Served,
        ) -> Result<Option<Arc<dyn TableProvider>>, ScanError> {
            let lake = MemLake(vec![(served.table.clone(), 7)]);
            let provider = lake.provider(org, served).await?.expect("table");
            Ok(Some(if served.is_mirror {
                with_source(provider, "42.1.0".to_owned())
            } else {
                provider
            }))
        }
    }

    #[tokio::test]
    async fn a_mirror_reports_its_source_position_in_the_planned_schema_and_still_scans() {
        let namespace = namespace_of("acme");
        let engine = AdHocEngine::new(
            Arc::new(BatchRuntime::new(64 * 1024 * 1024)),
            DirectoryCatalog::with_lake(operational_with_mirror(&namespace), Positioned),
            NonZeroUsize::MIN,
        );

        let schema = engine
            .schema_of("acme", "SELECT * FROM \"ops\"")
            .await
            .expect("schema");
        let rows: Vec<RecordBatch> = engine
            .stream("acme", "SELECT id FROM \"ops\" WHERE id > 0")
            .await
            .expect("plans")
            .try_collect()
            .await
            .expect("runs");

        assert_eq!(
            schema.metadata().get(SOURCE_METADATA).map(String::as_str),
            Some("42.1.0")
        );
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    }

    #[tokio::test]
    async fn a_lake_table_reports_no_source_position() {
        let engine = AdHocEngine::new(
            Arc::new(BatchRuntime::new(64 * 1024 * 1024)),
            DirectoryCatalog::with_lake(FakeController::lake("acme", false), Positioned),
            NonZeroUsize::MIN,
        );

        let schema = engine
            .schema_of("acme", "SELECT * FROM \"orders\"")
            .await
            .expect("schema");

        assert!(!schema.metadata().contains_key(SOURCE_METADATA));
    }

    #[tokio::test]
    async fn an_operational_table_with_a_mirror_serves_the_mirror_in_its_own_namespace() {
        let found = served(
            &operational_with_mirror(&namespace_of("acme")),
            "acme",
            "ops",
        )
        .await
        .expect("answer")
        .expect("served");
        assert_eq!(found.table.table, "t_ab_g1");

        let foreign = served(
            &operational_with_mirror(&namespace_of("globex")),
            "acme",
            "ops",
        )
        .await;
        assert!(matches!(foreign, Ok(None)));
    }

    #[tokio::test]
    async fn an_unreachable_controller_is_transient_never_unknown() {
        for code in [Code::Unavailable, Code::DeadlineExceeded, Code::Internal] {
            let controller = FakeController::answering(Err(Status::new(code, "secret detail")));

            let err = served(&controller, "acme", "orders")
                .await
                .expect_err("down");

            match err {
                ScanError::Bridge { class, detail } => {
                    assert_eq!(class, ErrorClass::Transient, "{code:?}");
                    assert!(!detail.contains("secret detail"));
                }
                other => panic!("got {other}"),
            }
        }
    }

    // ---- P12.42 D-BI7: a view is served from its table property ----

    fn view_answer(namespace: &str) -> FakeController {
        FakeController::table(
            pb::stair_table::Shape::View(pb::ViewShape {
                table: Some(pb::LakeTableRef {
                    namespace: namespace.to_owned(),
                    table: "b_orders".into(),
                }),
            }),
            false,
        )
    }

    #[tokio::test]
    async fn view_describe_served_names_the_table_and_the_org_check_applies() {
        let found = served(&view_answer(&namespace_of("acme")), "acme", "orders")
            .await
            .expect("answer")
            .expect("served");
        assert!(found.is_view);
        assert_eq!(found.table.table, "b_orders");

        let foreign = served(&view_answer(&namespace_of("globex")), "acme", "orders").await;
        assert!(matches!(foreign, Ok(None)));
    }

    const COLUMNS: &str = r#"[{"id":1,"name":"id","type":"bigint"},{"id":2,"name":"short","type":"varchar"},{"id":3,"name":"long","type":"text"}]"#;

    /// An output table as the writer leaves it: columns `c<id>` and the column property.
    async fn output_table(tag: &str, property: Option<&str>) -> (Table, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("bo_describe_{}_{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("warehouse");
        let catalog = MemoryCatalogBuilder::default()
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
        let namespace = NamespaceIdent::new("ns".to_owned());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .expect("namespace");
        let field = |id: i32, name: &str, ty: PrimitiveType| {
            NestedField::optional(id, name, Type::Primitive(ty)).into()
        };
        let schema = IcebergSchema::builder()
            .with_fields(vec![
                field(1, "c1", PrimitiveType::Long),
                field(2, "c2", PrimitiveType::String),
                field(3, "c3", PrimitiveType::String),
            ])
            .build()
            .expect("schema");
        let properties = property
            .map(|columns| HashMap::from([("stair.batch.columns".to_owned(), columns.to_owned())]))
            .unwrap_or_default();
        let table = catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("b_orders".to_owned())
                    .schema(schema)
                    .properties(properties)
                    .build(),
            )
            .await
            .expect("table");
        (table, dir)
    }

    /// One table, served as the controller names it.
    struct OneTable(Option<Table>);

    impl LakeTables for OneTable {
        fn provider(
            &self,
            _org: &OrgId,
            _served: &Served,
        ) -> impl Future<Output = Result<Option<Arc<dyn TableProvider>>, ScanError>> + Send
        {
            let provider = self
                .0
                .clone()
                .map(|table| view_provider(table, None))
                .transpose();
            std::future::ready(provider)
        }
    }

    fn batch_engine(lake: OneTable) -> AdHocEngine<DirectoryCatalog<FakeController, OneTable>> {
        let catalog = DirectoryCatalog::with_lake(view_answer(&namespace_of("acme")), lake);
        AdHocEngine::new(
            Arc::new(BatchRuntime::new(64 * 1024 * 1024)),
            catalog,
            NonZeroUsize::MIN,
        )
    }

    #[tokio::test]
    async fn bo_describe_schema_carries_the_stored_type_names_and_scans_still_plan() {
        let (table, dir) = output_table("types", Some(COLUMNS)).await;
        let engine = batch_engine(OneTable(Some(table)));

        let schema = engine
            .schema_of("acme", "SELECT * FROM \"orders\"")
            .await
            .expect("schema");
        let typed: Vec<_> = schema
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), f.metadata().get(TYPE_METADATA).cloned()))
            .collect();
        // A scan over the typed provider plans and runs, with a filter, an order and an aggregate.
        let mut rows = 0;
        for sql in [
            "SELECT \"id\", \"short\" FROM \"orders\" WHERE \"id\" > 0 ORDER BY \"id\" LIMIT 5",
            "SELECT count(*), \"short\" FROM \"orders\" GROUP BY \"short\"",
        ] {
            let batches: Vec<RecordBatch> = engine
                .stream("acme", sql)
                .await
                .expect("plans")
                .try_collect()
                .await
                .expect("runs");
            rows += batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        }
        let _ = std::fs::remove_dir_all(dir);

        assert_eq!(
            typed,
            [
                ("id", Some("bigint".to_owned())),
                ("short", Some("varchar".to_owned())),
                ("long", Some("text".to_owned())),
            ]
        );
        assert_eq!(rows, 0, "no snapshot yet reads as empty");
    }

    #[tokio::test]
    async fn bo_describe_a_typed_scan_passes_its_rows_through() {
        let plain = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let typed = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false)
                .with_metadata([(TYPE_METADATA.to_owned(), "bigint".to_owned())].into()),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&plain),
            vec![Arc::new(Int64Array::from(vec![7, 8, 9]))],
        )
        .expect("batch");
        let inner = MemTable::try_new(plain, vec![vec![batch]]).expect("mem table");
        let provider = Arc::new(TypedProvider {
            inner: Arc::new(inner),
            schema: typed,
        });
        let schema = SessionSchema(provider);
        let orgs = OrgSchemas::new().insert("org", Arc::new(schema));
        let engine = AdHocEngine::new(
            Arc::new(BatchRuntime::new(64 * 1024 * 1024)),
            OneOrg(orgs),
            NonZeroUsize::MIN,
        );

        let batches: Vec<RecordBatch> = engine
            .stream(
                "acme",
                "SELECT sum(\"id\"), count(*) FROM \"orders\" WHERE \"id\" > 7",
            )
            .await
            .expect("plans")
            .try_collect()
            .await
            .expect("runs");

        let sum = batches[0].column(0).as_any().downcast_ref::<Int64Array>();
        assert_eq!(sum.expect("i64").value(0), 17);
    }

    #[tokio::test]
    async fn bo_describe_an_absent_table_is_unknown_and_a_table_without_columns_is_permanent() {
        let absent = batch_engine(OneTable(None))
            .schema_of("acme", "SELECT * FROM \"orders\"")
            .await
            .expect_err("unknown");
        assert_eq!(absent.kind(), QueryErrorKind::InvalidArgument);

        let (table, dir) = output_table("nocolumns", None).await;
        let broken = view_provider(table, None).expect_err("no property");
        let _ = std::fs::remove_dir_all(dir);
        assert!(matches!(
            broken,
            ScanError::Bridge {
                class: ErrorClass::Permanent,
                ..
            }
        ));
    }

    /// A schema holding one provider under any name.
    #[derive(Debug)]
    struct SessionSchema(Arc<dyn TableProvider>);

    #[async_trait]
    impl SchemaProvider for SessionSchema {
        fn table_names(&self) -> Vec<String> {
            Vec::new()
        }

        async fn table(&self, _: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
            Ok(Some(Arc::clone(&self.0)))
        }

        fn table_exist(&self, _: &str) -> bool {
            false
        }
    }

    struct OneOrg(OrgSchemas);

    impl OrgCatalog for OneOrg {
        fn schemas(&self, _: &str) -> Result<Option<OrgSchemas>, QueryError> {
            Ok(Some(self.0.clone()))
        }
    }
}
