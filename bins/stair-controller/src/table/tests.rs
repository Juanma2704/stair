// SPDX-License-Identifier: Apache-2.0
//! V28 to V30, V51, V53: the table RPCs over a fake catalog.

use std::collections::HashMap;
use std::num::NonZeroU32;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use stair_bridge::LakeTableRef;
use stair_catalog::TableMeta;
use stair_catalog::{
    ChangeId, ColdProjection, ColumnId, ColumnLabel, DeclarationKey, DefinitionRow,
    DefinitionVersion, Dependent, DerivationOrigin, DerivationRoute, Digest, FrozenColumn,
    FrozenSchema, FrozenType, LabelRow, LabelSlot, LabelState, LakeIsolation, LakeProducer, LrKind,
    OrgId, PgRelation, Physical, RowClass, SchemaVersion, StairTable, TableCatalog,
    TableDefinitionBody, TableId, TableIdentity, TableKind, TableLookup, TablePlacement,
    TableReadError, TableSelection, TableState, Version,
};
use stair_control::pb::control as pb;
use tonic::{Code, Status};
use uuid::Uuid;

use stair_codec::{LayoutError, LayoutSpec};

use super::layout::{LayoutRefusal, lake_layout};
use super::serving::Eligibility;
use super::{ServingFacts, TableReads, TableServing};

const PUBLIC: &str = r#"{"kind":"relations","schema":"public","v":1}"#;

fn lr(n: u128) -> TableId {
    TableId(Uuid::from_u128(n))
}

fn nz(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
}

fn label(name: &str, n: u128) -> LabelRow {
    LabelRow {
        slot: LabelSlot {
            namespace: PUBLIC.to_owned(),
            label: name.to_owned(),
        },
        state: LabelState::Live {
            table_id: lr(n),
            kind: LrKind::Table,
            key: DeclarationKey(vec![0]),
        },
    }
}

fn column(id: u32, name: &str, ty: FrozenType, dropped_in: Option<u32>) -> FrozenColumn {
    FrozenColumn {
        id: ColumnId(id),
        name: ColumnLabel(name.to_owned()),
        ty,
        nullable: false,
        parse_presence: None,
        position: None,
        added_in: SchemaVersion(nz(1)),
        dropped_in: dropped_in.map(|v| SchemaVersion(nz(v))),
        retyped_from: None,
        type_history: Vec::new(),
        cold: ColdProjection::Mapped,
    }
}

fn schema(n: u128, revision: u32, class: RowClass) -> FrozenSchema {
    FrozenSchema {
        table_id: lr(n),
        schema_version: SchemaVersion(nz(revision)),
        base_schema_version: None,
        max_column_id: ColumnId(3),
        columns: vec![
            column(1, "id", FrozenType::Bigint, None),
            column(2, "old", FrozenType::Varchar, Some(2)),
            column(3, "name", FrozenType::Varchar, None),
        ],
        table: TableMeta {
            class,
            placement: TablePlacement::HotOnly,
            key: if class == RowClass::Keyed {
                vec![ColumnId(1)]
            } else {
                Vec::new()
            },
            upsert: Vec::new(),
            record_id_inputs: Vec::new(),
            time_column: None,
            partition: None,
        },
        origin: DerivationOrigin {
            route: DerivationRoute::Fixed,
            engine: None,
            evidence: None,
            inputs: Vec::new(),
            temporal: None,
        },
    }
}

fn body(kind: TableKind) -> TableDefinitionBody {
    let lake = kind == TableKind::Lake;
    TableDefinitionBody {
        v: 1,
        kind: kind as i32,
        producer: if lake {
            LakeProducer::KafkaTopic as i32
        } else {
            0
        },
        isolation: if lake {
            LakeIsolation::Snapshot as i32
        } else {
            0
        },
        postgres_replica: false,
        partition: None,
        physical: Some(if lake {
            Physical::Stream("orders-stream".to_owned())
        } else {
            Physical::Relation(PgRelation {
                schema: "org_a".to_owned(),
                table: "orders_1".to_owned(),
            })
        }),
    }
}

/// A published, live table at definition version `definition` and version row `row`.
fn table(n: u128, kind: TableKind, definition: u32, row: u32, revision: Option<u32>) -> StairTable {
    let class = if kind == TableKind::Lake {
        RowClass::Append
    } else {
        RowClass::Keyed
    };
    StairTable {
        identity: TableIdentity {
            table_id: lr(n),
            org: OrgId::new("o"),
            label: None,
            state: TableState::Live,
            deprecated_by: None,
        },
        version: Version(nz(row)),
        is_latest: true,
        committed_by: ChangeId(Uuid::from_u128(0)),
        committed_at: DateTime::<Utc>::MIN_UTC,
        definition: DefinitionRow {
            table_id: lr(n),
            version: DefinitionVersion(nz(definition)),
            body: Vec::new(),
            body_digest: Digest([0; 32]),
            refs: Vec::new(),
            declaration: None,
        },
        body: body(kind),
        schema_version: revision.map(|r| SchemaVersion(nz(r))),
        schema: revision.map(|r| Ok(schema(n, r, class))),
    }
}

struct Fake {
    labels: Vec<LabelRow>,
    tables: HashMap<TableId, TableLookup>,
}

#[async_trait]
impl TableCatalog for Fake {
    async fn table(
        &self,
        _: &OrgId,
        lr: TableId,
        at: TableSelection,
    ) -> Result<TableLookup, TableReadError> {
        let mut found = self.tables.get(&lr).cloned().unwrap_or(TableLookup::Absent);
        if let (TableSelection::Version(wanted), TableLookup::Published(table)) = (at, &mut found) {
            table.version = wanted;
            table.definition.version = DefinitionVersion(wanted.0);
        }
        Ok(found)
    }
    async fn dependents(&self, _: &OrgId, _: TableId) -> Result<Vec<Dependent>, TableReadError> {
        unreachable!("the table RPCs do not read dependents")
    }
    async fn org_labels(&self, _: &OrgId) -> Result<Vec<LabelRow>, TableReadError> {
        Ok(self.labels.clone())
    }
}

struct Facts;

#[async_trait]
impl TableServing for Facts {
    async fn eligibility(&self, _: &OrgId, _: &StairTable) -> Result<Eligibility, Status> {
        Ok(Eligibility::Serve(ServingFacts {
            sink_writer: "postgres.org_db".to_owned(),
            org_db_secret_ref: "secret/org-a-db".to_owned(),
            barrier: None,
            synced: false,
            read_only: false,
            lake_table: Some(LakeTableRef {
                namespace: "org_a".to_owned(),
                table: "events".to_owned(),
            }),
            mirror: None,
        }))
    }

    async fn retired(&self, _: &OrgId, _: &StairTable) -> Result<Option<ServingFacts>, Status> {
        Ok(None)
    }

    async fn barrier(&self, _: &OrgId, _: TableId, _: DefinitionVersion) -> Option<i64> {
        None
    }

    async fn provisioned(&self, _: &OrgId) -> bool {
        false
    }

    async fn views(&self, _: &OrgId) -> Result<Vec<super::view::View>, Status> {
        Ok(Vec::new())
    }
}

fn reads(fake: Fake, serving: bool) -> TableReads {
    reads_as(fake, serving, crate::Deployment::Cloud)
}

fn reads_as(fake: Fake, serving: bool, deployment: crate::Deployment) -> TableReads {
    let serving = serving.then(|| std::sync::Arc::new(Facts) as std::sync::Arc<dyn TableServing>);
    TableReads::new(std::sync::Arc::new(fake), serving, deployment)
}

fn orders() -> Fake {
    Fake {
        labels: vec![label("orders", 1), label("events", 2)],
        tables: HashMap::from([
            (
                lr(1),
                TableLookup::Published(table(1, TableKind::Operational, 7, 4, Some(3))),
            ),
            (
                lr(2),
                TableLookup::Published(table(2, TableKind::Lake, 2, 2, Some(5))),
            ),
        ]),
    }
}

fn get(name: &str, known: Option<pb::StairTableStamp>) -> pb::GetStairTableRequest {
    pb::GetStairTableRequest {
        org_id: "o".to_owned(),
        table: name.to_owned(),
        known,
    }
}

fn table_of(response: pb::GetStairTableResponse) -> pb::StairTable {
    match response.answer {
        Some(pb::get_stair_table_response::Answer::Table(t)) => t,
        other => panic!("expected a table, got {other:?}"),
    }
}

#[tokio::test]
async fn get_returns_ids_versions_columns_and_secret_names_for_an_operational_table() {
    let reads = reads(orders(), true);

    let t = table_of(reads.get(get("orders", None)).await.unwrap());

    assert_eq!(t.table_id, lr(1).0.as_bytes().to_vec());
    assert_eq!(t.definition_version, 7);
    assert_eq!(t.schema_revision, 3);
    assert_eq!(t.catalog_revision, 4);
    assert_eq!(t.physical, "relation:org_a.orders_1");
    assert_eq!(t.write_mode, "upsert");
    assert_eq!(t.key, ["id"]);
    assert_eq!(
        t.columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "name"],
        "dropped columns are not live columns"
    );
    assert_eq!(t.org_db_secret_ref, "secret/org-a-db");
    assert!(matches!(
        t.shape,
        Some(pb::stair_table::Shape::Operational(_))
    ));
}

#[tokio::test]
async fn get_carries_a_layout_with_dropped_columns_for_a_lake_table() {
    let reads = reads(orders(), true);

    let t = table_of(reads.get(get("events", None)).await.unwrap());

    let Some(pb::stair_table::Shape::Lake(lake)) = t.shape else {
        panic!("expected a lake shape");
    };
    let layout = lake.layout.expect("layout");
    assert_eq!(lake.sink_writer, "postgres.org_db");
    assert_eq!(lake.stream, "orders-stream");
    assert_eq!(layout.revision, 5);
    assert_eq!(layout.columns.len(), 3);
    assert_eq!(layout.columns[1].dropped_in, Some(2));
    assert_eq!(t.write_mode, "append_only");
}

#[tokio::test]
async fn lake_auth_reader_secret_follows_the_deployment() {
    use crate::Deployment;
    for deployment in [Deployment::Dev, Deployment::Oss] {
        let reads = reads_as(orders(), true, deployment);
        let t = table_of(reads.get(get("events", None)).await.unwrap());
        assert_eq!(t.reader_secret, None, "{deployment:?}");
    }
    let t = table_of(
        reads(orders(), true)
            .get(get("events", None))
            .await
            .unwrap(),
    );
    let reader = t.reader_secret.expect("cloud names a reader secret");
    let (writer, _) = crate::names::storage::lake_principals(&OrgId::new("o"));
    let writer = crate::names::storage::catalog_secret_for(crate::Deployment::Cloud, &writer)
        .expect("writer name");
    assert!(reader.starts_with("lake-"));
    assert_ne!(reader, writer.as_str());
}

#[tokio::test]
async fn revalidate_answers_not_modified_only_when_every_stamp_part_matches() {
    let reads = reads(orders(), true);
    let stamp = pb::StairTableStamp {
        table_id: lr(1).0.as_bytes().to_vec(),
        definition_version: 7,
        catalog_revision: 4,
        synced: false,
        mirrored: false,
    };

    let same = reads.get(get("orders", Some(stamp.clone()))).await.unwrap();
    assert!(matches!(
        same.answer,
        Some(pb::get_stair_table_response::Answer::NotModified(_))
    ));

    for changed in [
        pb::StairTableStamp {
            definition_version: 6,
            ..stamp.clone()
        },
        pb::StairTableStamp {
            catalog_revision: 3,
            ..stamp.clone()
        },
        pb::StairTableStamp {
            table_id: lr(9).0.as_bytes().to_vec(),
            ..stamp.clone()
        },
        pb::StairTableStamp {
            synced: true,
            ..stamp.clone()
        },
        pb::StairTableStamp {
            mirrored: true,
            ..stamp.clone()
        },
    ] {
        let answer = reads.get(get("orders", Some(changed))).await.unwrap();
        assert!(matches!(
            answer.answer,
            Some(pb::get_stair_table_response::Answer::Table(_))
        ));
    }
}

#[tokio::test]
async fn get_of_an_unknown_reserved_unpublished_or_retired_table_is_not_found() {
    let mut fake = orders();
    fake.labels.push(label("pending", 3));
    fake.labels.push(label("gone", 4));
    fake.tables.insert(
        lr(3),
        TableLookup::Unpublished(table(3, TableKind::Lake, 1, 1, None).identity),
    );
    fake.tables.insert(
        lr(4),
        TableLookup::Retired(table(4, TableKind::Lake, 1, 1, Some(1))),
    );
    let reads = reads(fake, true);

    for name in ["nope", "pending", "gone"] {
        let err = reads.get(get(name, None)).await.unwrap_err();
        assert_eq!(err.code(), Code::NotFound, "{name}");
    }
}

#[tokio::test]
async fn get_without_a_serving_source_is_a_failed_precondition() {
    let reads = reads(orders(), false);

    let err = reads.get(get("orders", None)).await.unwrap_err();

    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn get_of_a_row_with_no_schema_version_is_internal_not_a_guess() {
    let mut fake = orders();
    fake.tables.insert(
        lr(1),
        TableLookup::Published(table(1, TableKind::Operational, 7, 4, None)),
    );
    let reads = reads(fake, true);

    let err = reads.get(get("orders", None)).await.unwrap_err();

    assert_eq!(err.code(), Code::Internal);
}

fn list(offset: u64, limit: u64) -> pb::ListStairTablesRequest {
    pb::ListStairTablesRequest {
        org_id: "o".to_owned(),
        offset,
        limit,
    }
}

#[tokio::test]
async fn list_is_name_kind_and_revision_only_and_includes_operational_tables() {
    let reads = reads(orders(), false);

    let tables = reads.list(list(0, 10)).await.unwrap().tables;

    assert_eq!(
        tables,
        [
            pb::StairTableSummary {
                name: "orders".to_owned(),
                kind: "operational".to_owned(),
                schema_revision: 3,
                table_id: lr(1).0.as_bytes().to_vec(),
                key_columns: 1,
            },
            pb::StairTableSummary {
                name: "events".to_owned(),
                kind: "lake".to_owned(),
                schema_revision: 5,
                table_id: lr(2).0.as_bytes().to_vec(),
                key_columns: 0,
            },
        ]
    );
}

#[tokio::test]
async fn keyless_list_reports_the_key_width_of_an_operational_table() {
    let mut fake = orders();
    let Some(TableLookup::Published(keyless)) = fake.tables.get_mut(&lr(1)) else {
        panic!("orders is published");
    };
    keyless
        .schema
        .as_mut()
        .unwrap()
        .as_mut()
        .unwrap()
        .table
        .key
        .clear();

    let tables = reads(fake, false).list(list(0, 10)).await.unwrap().tables;

    let widths: Vec<u32> = tables.iter().map(|t| t.key_columns).collect();
    assert_eq!(widths, [0, 0]);
    let keyed = reads(orders(), false)
        .list(list(0, 10))
        .await
        .unwrap()
        .tables;
    assert_eq!(keyed[0].key_columns, 1);
}

#[tokio::test]
async fn list_honours_limit_and_offset() {
    let reads = reads(orders(), false);

    let page = reads.list(list(1, 1)).await.unwrap().tables;

    assert_eq!(
        page.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        ["events"]
    );
}

#[tokio::test]
async fn list_of_an_org_with_no_pipeline_and_no_table_is_not_found() {
    let unseen = Fake {
        labels: Vec::new(),
        tables: HashMap::new(),
    };

    let err = reads(unseen, false).list(list(0, 10)).await.unwrap_err();

    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn org_exists_answers_as_the_list_does_without_listing() {
    let known = reads(orders(), false);
    let unseen = reads(
        Fake {
            labels: Vec::new(),
            tables: HashMap::new(),
        },
        false,
    );
    let ask = || pb::OrgExistsRequest {
        org_id: "acme".into(),
    };

    assert!(known.exists(ask()).await.unwrap().exists);
    assert!(known.list(list(0, 1)).await.is_ok());
    assert!(!unseen.exists(ask()).await.unwrap().exists);
    assert_eq!(
        unseen.list(list(0, 1)).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn org_exists_refuses_an_empty_org() {
    let err = reads(orders(), false)
        .exists(pb::OrgExistsRequest {
            org_id: String::new(),
        })
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn list_fails_on_a_published_row_with_no_schema_version_and_never_skips_it() {
    let mut fake = orders();
    fake.tables.insert(
        lr(1),
        TableLookup::Published(table(1, TableKind::Operational, 7, 4, None)),
    );
    let reads = reads(fake, false);

    let err = reads.list(list(0, 10)).await.unwrap_err();

    assert_eq!(err.code(), Code::Internal);
}

// V1 to V4: the Lake map (D-RW5). `ZeroRevision` has no row here: the catalog's
// `SchemaVersion` is `NonZeroU32`, so a zero revision cannot be built.

fn lid(n: u32) -> stair_codec::ColumnId {
    stair_codec::ColumnId::new(n).unwrap()
}

/// The passing fixture: keyed, revision 3, `id` key, `old` dropped at 2, `name`.
fn keyed() -> FrozenSchema {
    schema(9, 3, RowClass::Keyed)
}

fn refusal(f: impl FnOnce(&mut FrozenSchema)) -> LayoutRefusal {
    let mut s = keyed();
    f(&mut s);
    lake_layout(&s).unwrap_err()
}

fn named(name: &str) -> ColumnLabel {
    ColumnLabel(name.to_owned())
}

#[test]
fn a_schema_with_a_fault_is_refused_with_that_fault_and_the_fixture_passes() {
    use LayoutRefusal as R;
    let layout_err = |e| R::Layout(e);
    assert!(lake_layout(&keyed()).is_ok());

    assert_eq!(refusal(|s| s.columns[2].id = ColumnId(0)), R::ZeroColumnId);
    assert_eq!(refusal(|s| s.columns[1].id = ColumnId(0)), R::ZeroColumnId);
    assert_eq!(
        refusal(|s| s.table.key = vec![ColumnId(0)]),
        R::ZeroColumnId
    );
    assert_eq!(
        refusal(|s| s.table.upsert = vec![ColumnId(0)]),
        R::ZeroColumnId
    );
    assert_eq!(
        refusal(|s| s.table.record_id_inputs = vec![ColumnId(0)]),
        R::ZeroColumnId
    );
    assert_eq!(
        refusal(|s| s.columns[2].ty = FrozenType::Jsonb),
        R::TypeNotInFormat1 {
            column: named("name")
        }
    );
    assert_eq!(
        refusal(|s| s.columns[2].type_history = vec![(
            SchemaVersion(nz(2)),
            FrozenType::Varchar,
            FrozenType::Varchar
        )]),
        R::Widened {
            column: named("name")
        }
    );
    assert_eq!(
        refusal(|s| s.columns[2].retyped_from = Some(ColumnId(1))),
        R::Widened {
            column: named("name")
        }
    );
    assert_eq!(
        refusal(|s| s.columns[1].retyped_from = Some(ColumnId(1))),
        R::Widened {
            column: named("old")
        }
    );
    assert_eq!(
        refusal(|s| s.table.upsert = vec![ColumnId(3)]),
        R::DistinctUpsert
    );
    assert_eq!(
        refusal(|s| s.columns[2].added_in = SchemaVersion(nz(9))),
        layout_err(LayoutError::ColumnRevisions(lid(3)))
    );
    assert_eq!(
        refusal(|s| s.columns[0].nullable = true),
        layout_err(LayoutError::KeyColumn(lid(1)))
    );
    assert_eq!(
        refusal(|s| {
            s.table.class = RowClass::Append;
            s.table.key.clear();
            s.table.record_id_inputs = vec![ColumnId(8)];
        }),
        layout_err(LayoutError::RecordIdInput(lid(8)))
    );
}

#[test]
fn near_misses_pass_and_a_dropped_non_format_1_column_is_left_out() {
    let mut s = keyed();
    s.columns[1].ty = FrozenType::Jsonb;
    let layout = lake_layout(&s).unwrap();
    let ids: Vec<u32> = LayoutSpec::from(layout)
        .columns
        .iter()
        .map(|c| c.id.get())
        .collect();
    assert_eq!(ids, [1, 3]);

    let mut s = keyed();
    s.table.upsert = s.table.key.clone();
    assert!(lake_layout(&s).is_ok());
}

#[test]
fn the_first_failing_row_is_the_one_reported() {
    use LayoutRefusal as R;
    assert_eq!(
        refusal(|s| {
            s.columns[2].id = ColumnId(0);
            s.columns[0].ty = FrozenType::Jsonb;
        }),
        R::ZeroColumnId
    );
    assert_eq!(
        refusal(|s| {
            s.columns[0].ty = FrozenType::Jsonb;
            s.columns[2].retyped_from = Some(ColumnId(1));
        }),
        R::TypeNotInFormat1 {
            column: named("id")
        }
    );
    assert_eq!(
        refusal(|s| {
            s.columns[2].retyped_from = Some(ColumnId(1));
            s.table.upsert = vec![ColumnId(3)];
        }),
        R::Widened {
            column: named("name")
        }
    );
    assert_eq!(
        refusal(|s| {
            s.table.upsert = vec![ColumnId(3)];
            s.table.key.clear();
        }),
        R::DistinctUpsert
    );
}

#[tokio::test]
async fn describe_sends_the_layout_lake_layout_returns() {
    let reads = reads(orders(), true);

    let t = table_of(reads.get(get("events", None)).await.unwrap());

    let Some(pb::stair_table::Shape::Lake(lake)) = t.shape else {
        panic!("expected a lake shape");
    };
    let expected = super::layout_wire(lake_layout(&schema(2, 5, RowClass::Append)).unwrap());
    assert_eq!(lake.layout, Some(expected));
}

fn refused_fake(kind: TableKind) -> Fake {
    let mut t = table(2, kind, 2, 2, Some(5));
    let class = if kind == TableKind::Lake {
        RowClass::Append
    } else {
        RowClass::Keyed
    };
    let mut s = schema(2, 5, class);
    s.columns[2].ty = FrozenType::Jsonb;
    t.schema = Some(Ok(s));
    Fake {
        labels: vec![label("events", 2)],
        tables: HashMap::from([(lr(2), TableLookup::Published(t))]),
    }
}

#[tokio::test]
async fn a_refused_lake_table_is_unavailable_with_the_refusal_named() {
    let reads = reads(refused_fake(TableKind::Lake), true);

    let status = reads.get(get("events", None)).await.unwrap_err();

    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(
        status.message().starts_with("table unavailable:"),
        "{status:?}"
    );
    assert!(status.message().contains("name"), "{status:?}");
}

#[tokio::test]
async fn an_operational_table_with_a_non_format_1_column_is_described_as_before() {
    let reads = reads(refused_fake(TableKind::Operational), true);

    let t = table_of(reads.get(get("events", None)).await.unwrap());

    assert!(matches!(
        t.shape,
        Some(pb::stair_table::Shape::Operational(_))
    ));
}

// --- PlanServing: eligibility derived from the catalog snapshot (V33) ------

mod plan_serving {
    use stair_catalog::{
        CatalogStoreBackend, JobSpecMutation, JobSpecStore, Namespace, Parallelism, Pipeline,
        PipelineKind, ProvisionPhase, Reserve, SpecId, SpecRelation, SqlJobSpecStore, TaskSpec,
        TaskSpecRecord, TopicName,
    };

    use super::*;
    use crate::table::PlanServing;

    fn ns() -> Namespace {
        Namespace::Org(OrgId::new("o"))
    }

    struct Seeded {
        store: std::sync::Arc<SqlJobSpecStore>,
        pipeline: stair_catalog::PipelineId,
    }

    /// The org holds a Materialize pipeline for `lr(2)` at `definition_version`.
    async fn seeded(definition_version: i64) -> Seeded {
        let store = std::sync::Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("mem catalog"),
        );
        let pipeline = store
            .apply(
                ns(),
                None,
                JobSpecMutation::ReservePipelineIds(Reserve::Table(lr(2))),
            )
            .await
            .expect("reserve")
            .reserved
            .expect("id");
        store
            .apply(
                ns(),
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline: Pipeline {
                        pipeline_id: pipeline,
                        org_id: OrgId::new("o"),
                        kind: PipelineKind::Materialize,
                        phase: ProvisionPhase::Provisioning,
                        parallelism: Parallelism::Singleton,
                    },
                    specs: vec![TaskSpecRecord {
                        spec_id: SpecId::new(pipeline.get() * 100),
                        pipeline_id: pipeline,
                        spec_key: "materialize".to_owned(),
                        body: TaskSpec::Materialize {
                            stream: TopicName::new("orders-stream"),
                            table_id: lr(2),
                            definition_version,
                            relation: SpecRelation {
                                schema: "stair_lake".to_owned(),
                                table: "t_2".to_owned(),
                            },
                        },
                        parallelism: None,
                        input: None,
                    }],
                },
            )
            .await
            .expect("create");
        Seeded { store, pipeline }
    }

    /// The org holds a table pipeline whose `Operational` spec serves `lr(1)` at `definition_version`.
    async fn seeded_operational(definition_version: i64) -> Seeded {
        let store = std::sync::Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("mem catalog"),
        );
        let pipeline = store
            .apply(
                ns(),
                None,
                JobSpecMutation::ReservePipelineIds(Reserve::Table(lr(1))),
            )
            .await
            .expect("reserve")
            .reserved
            .expect("id");
        store
            .apply(
                ns(),
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline: Pipeline {
                        pipeline_id: pipeline,
                        org_id: OrgId::new("o"),
                        kind: PipelineKind::Materialize,
                        phase: ProvisionPhase::Provisioning,
                        parallelism: Parallelism::Singleton,
                    },
                    specs: vec![TaskSpecRecord {
                        spec_id: SpecId::new(pipeline.get() * 100),
                        pipeline_id: pipeline,
                        spec_key: "operational".to_owned(),
                        body: TaskSpec::Operational {
                            mirror: None,
                            synced: false,
                            table_id: lr(1),
                            definition_version,
                            relation: SpecRelation {
                                schema: "public".to_owned(),
                                table: "t_1".to_owned(),
                            },
                        },
                        parallelism: None,
                        input: None,
                    }],
                },
            )
            .await
            .expect("create");
        Seeded { store, pipeline }
    }

    fn reads_over(fake: Fake, store: &std::sync::Arc<SqlJobSpecStore>) -> TableReads {
        let jobs = std::sync::Arc::clone(store) as std::sync::Arc<dyn JobSpecStore>;
        TableReads::new(
            std::sync::Arc::new(fake),
            Some(std::sync::Arc::new(PlanServing::new(jobs, None))
                as std::sync::Arc<dyn TableServing>),
            crate::Deployment::Cloud,
        )
    }

    #[tokio::test]
    async fn a_lake_table_serves_the_spec_relation_while_its_spec_holds_the_published_version() {
        let seed = seeded(2).await;
        let reads = reads_over(orders(), &seed.store);

        let t = table_of(reads.get(get("events", None)).await.expect("serves"));

        let Some(pb::stair_table::Shape::Lake(lake)) = t.shape else {
            panic!("lake shape");
        };
        let table = lake.table.expect("lake table");
        assert_eq!(
            (table.namespace.as_str(), table.table.as_str()),
            (
                format!("stair_{}", stair_bridge::provision::org_tag("o")).as_str(),
                format!("t_{}", lr(2).0.simple()).as_str()
            )
        );
        assert!(
            lake.sink_writer.ends_with("_writer"),
            "{}",
            lake.sink_writer
        );
        assert!(
            t.org_db_secret_ref.starts_with("pg-"),
            "{}",
            t.org_db_secret_ref
        );
        assert!(!t.barrier_open);
    }

    #[tokio::test]
    async fn a_deferred_operational_table_and_a_retired_spec_are_not_yet_and_a_stale_version_is_a_barrier()
     {
        let stale = seeded(1).await;
        let reads = reads_over(orders(), &stale.store);
        // A spec behind the published version serves with the barrier open (D-RW28 rule 5).
        let behind = table_of(reads.get(get("events", None)).await.expect("serves"));
        assert!(behind.barrier_open);
        let operational = reads.get(get("orders", None)).await.unwrap_err();
        assert_eq!(operational.code(), Code::NotFound);

        let held = seeded(2).await;
        let reads = reads_over(orders(), &held.store);
        let stamp = table_of(reads.get(get("events", None)).await.unwrap());
        let known = pb::StairTableStamp {
            table_id: stamp.table_id,
            definition_version: stamp.definition_version,
            catalog_revision: stamp.catalog_revision,
            synced: false,
            mirrored: false,
        };
        held.store
            .apply(
                ns(),
                None,
                JobSpecMutation::ReplacePipelineSpecs {
                    pipeline_id: held.pipeline,
                    specs: Vec::new(),
                },
            )
            .await
            .expect("retire");

        let status = reads.get(get("events", Some(known))).await.unwrap_err();

        assert_eq!(
            status.code(),
            Code::NotFound,
            "never NotModified for a NotYet table"
        );
    }

    #[tokio::test]
    async fn an_operational_table_serves_while_its_spec_holds_the_published_version() {
        let seed = seeded_operational(7).await;
        let reads = reads_over(orders(), &seed.store);

        let t = table_of(reads.get(get("orders", None)).await.expect("serves"));

        assert!(matches!(
            t.shape,
            Some(pb::stair_table::Shape::Operational(_))
        ));
        assert!(!t.read_only && !t.barrier_open);
        assert!(
            t.org_db_secret_ref.starts_with("pg-"),
            "{}",
            t.org_db_secret_ref
        );
    }

    /// Moves the table pipeline of `seed` to read generation `read`, with a `mirror-g{read}` spec
    /// at `mirror_version` beside the `Operational` spec.
    async fn with_mirror(seed: &Seeded, read: u32, mirror_version: i64) {
        let operational = seed
            .store
            .namespace(ns())
            .await
            .expect("doc")
            .specs
            .values()
            .next()
            .expect("operational spec")
            .clone();
        let TaskSpec::Operational {
            table_id,
            definition_version,
            relation,
            ..
        } = operational.body.clone()
        else {
            panic!("an Operational spec");
        };
        // The mirror spec takes the lower id, so a lookup by spec order meets it first.
        let swapped = TaskSpecRecord {
            spec_id: SpecId::new(operational.spec_id.get() + 1),
            body: TaskSpec::Operational {
                table_id,
                definition_version,
                relation: relation.clone(),
                mirror: Some(read),
                synced: true,
            },
            ..operational.clone()
        };
        let mirror = TaskSpecRecord {
            spec_key: crate::names::storage::mirror_key(read),
            body: TaskSpec::Materialize {
                stream: TopicName::new("cdc-stream"),
                table_id,
                definition_version: mirror_version,
                relation,
            },
            ..operational
        };
        seed.store
            .apply(
                ns(),
                None,
                JobSpecMutation::ReplacePipelineSpecs {
                    pipeline_id: seed.pipeline,
                    specs: vec![swapped, mirror],
                },
            )
            .await
            .expect("swap");
    }

    #[tokio::test]
    async fn an_operational_table_names_its_mirror_and_never_takes_facts_from_the_mirror_spec() {
        let seed = seeded_operational(7).await;
        let reads = reads_over(orders(), &seed.store);
        let none = table_of(reads.get(get("orders", None)).await.expect("serves"));
        let Some(pb::stair_table::Shape::Operational(shape)) = none.shape else {
            panic!("operational shape");
        };
        assert!(shape.mirror.is_none(), "no mirror is readable yet");
        assert!(!shape.synced);

        // The mirror spec is behind the published version: only the Operational spec decides.
        with_mirror(&seed, 1, 5).await;
        let t = table_of(reads.get(get("orders", None)).await.expect("serves"));

        let Some(pb::stair_table::Shape::Operational(shape)) = t.shape else {
            panic!("operational shape");
        };
        assert!(shape.synced, "the answer says what the spec says");
        // Neither change moves the definition or the revision, so the client that holds the
        // earlier answer is told only because the stamp names both (P12.48 ST12, ST14).
        for (synced, mirrored, renewed) in [
            (false, false, true),
            (true, false, true),
            (false, true, true),
            (true, true, false),
        ] {
            let held = pb::StairTableStamp {
                table_id: none.table_id.clone(),
                definition_version: none.definition_version,
                catalog_revision: none.catalog_revision,
                synced,
                mirrored,
            };
            let answer = reads.get(get("orders", Some(held))).await.expect("answers");
            assert_eq!(
                matches!(
                    answer.answer,
                    Some(pb::get_stair_table_response::Answer::Table(_))
                ),
                renewed,
                "synced {synced}, mirrored {mirrored}"
            );
        }
        let mirror = shape.mirror.expect("the read generation's mirror");
        assert_eq!(mirror.table, format!("t_{}_g1", lr(1).0.simple()));
        assert_eq!(
            mirror.namespace,
            format!("stair_{}", stair_bridge::provision::org_tag("o"))
        );
        assert!(
            !t.barrier_open,
            "the mirror spec's version is not the table's barrier"
        );
        assert!(t.org_db_secret_ref.starts_with("pg-"));
    }

    #[tokio::test]
    async fn an_operational_table_at_a_stale_version_is_a_barrier_and_not_yet_once_its_spec_is_removed()
     {
        let stale = seeded_operational(6).await;
        let reads = reads_over(orders(), &stale.store);
        let behind = table_of(reads.get(get("orders", None)).await.expect("serves"));
        assert!(
            behind.barrier_open,
            "a spec behind the version is an open barrier"
        );

        let held = seeded_operational(7).await;
        let reads = reads_over(orders(), &held.store);
        assert!(reads.get(get("orders", None)).await.is_ok());
        held.store
            .apply(
                ns(),
                None,
                JobSpecMutation::ReplacePipelineSpecs {
                    pipeline_id: held.pipeline,
                    specs: Vec::new(),
                },
            )
            .await
            .expect("defer");

        let status = reads.get(get("orders", None)).await.unwrap_err();

        assert_eq!(status.code(), Code::NotFound);
    }

    #[tokio::test]
    async fn a_lake_table_whose_layout_is_refused_is_unavailable() {
        let seed = seeded(2).await;
        let reads = reads_over(refused_fake(TableKind::Lake), &seed.store);

        let status = reads.get(get("events", None)).await.unwrap_err();

        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(
            status.message().starts_with("table unavailable:"),
            "{status:?}"
        );
    }

    fn retired_fake(kind: TableKind) -> Fake {
        Fake {
            labels: vec![label("events", 2)],
            tables: HashMap::from([(lr(2), TableLookup::Retired(table(2, kind, 2, 2, Some(5))))]),
        }
    }

    #[tokio::test]
    async fn a_reserved_retired_lake_table_serves_read_only_and_never_not_modified() {
        let seed = seeded(2).await;
        let reads = reads_over(retired_fake(TableKind::Lake), &seed.store);
        let live = pb::StairTableStamp {
            table_id: lr(2).0.as_bytes().to_vec(),
            definition_version: 2,
            catalog_revision: 0,
            synced: false,
            mirrored: false,
        };

        let t = table_of(reads.get(get("events", Some(live))).await.expect("serves"));

        assert!(t.read_only);
        let Some(pb::stair_table::Shape::Lake(lake)) = t.shape else {
            panic!("lake shape");
        };
        let table = lake.table.expect("lake table");
        assert_eq!(table.table, format!("t_{}", lr(2).0.simple()));
    }

    #[tokio::test]
    async fn a_retired_lake_table_without_a_reservation_is_not_found() {
        let other = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .expect("mem catalog");
        let reads = reads_over(retired_fake(TableKind::Lake), &std::sync::Arc::new(other));

        let no_witness = reads.get(get("events", None)).await.unwrap_err();

        assert_eq!(no_witness.code(), Code::NotFound);
    }

    #[tokio::test]
    async fn a_retired_operational_table_serves_read_only_with_no_spec() {
        let empty = std::sync::Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("mem catalog"),
        );
        let reads = reads_over(retired_fake(TableKind::Operational), &empty);
        let live = pb::StairTableStamp {
            table_id: lr(2).0.as_bytes().to_vec(),
            definition_version: 2,
            catalog_revision: 0,
            synced: false,
            mirrored: false,
        };

        let t = table_of(reads.get(get("events", Some(live))).await.expect("serves"));

        assert!(t.read_only);
        assert!(matches!(
            t.shape,
            Some(pb::stair_table::Shape::Operational(_))
        ));
    }

    #[tokio::test]
    async fn the_list_omits_a_retired_table() {
        let seed = seeded(2).await;
        let reads = reads_over(retired_fake(TableKind::Lake), &seed.store);

        let listed = reads
            .list(pb::ListStairTablesRequest {
                org_id: "o".to_owned(),
                offset: 0,
                limit: 10,
            })
            .await
            .expect("list");

        assert!(listed.tables.is_empty());
    }

    #[tokio::test]
    async fn list_of_a_known_org_with_no_live_table_is_empty() {
        let seed = seeded(2).await;
        let reads = reads_over(retired_fake(TableKind::Lake), &seed.store);

        let listed = reads.list(pb::ListStairTablesRequest {
            org_id: "o".to_owned(),
            offset: 0,
            limit: 10,
        });

        assert!(listed.await.expect("seen org").tables.is_empty());
    }

    #[tokio::test]
    async fn list_of_a_dropped_org_is_empty_because_its_provision_pipeline_stays() {
        let store = std::sync::Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("mem catalog"),
        );
        let pipeline = store
            .apply(
                ns(),
                None,
                JobSpecMutation::ReservePipelineIds(Reserve::Run(
                    std::num::NonZeroU32::new(2).expect("non-zero"),
                )),
            )
            .await
            .expect("reserve")
            .reserved
            .expect("id");
        store
            .apply(
                ns(),
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline: Pipeline {
                        pipeline_id: pipeline,
                        org_id: OrgId::new("o"),
                        kind: PipelineKind::Provision,
                        phase: ProvisionPhase::Provisioning,
                        parallelism: Parallelism::Singleton,
                    },
                    specs: Vec::new(),
                },
            )
            .await
            .expect("create");
        let nothing = Fake {
            labels: Vec::new(),
            tables: HashMap::new(),
        };
        let reads = reads_over(nothing, &store);

        let listed = reads
            .list(pb::ListStairTablesRequest {
                org_id: "o".to_owned(),
                offset: 0,
                limit: 10,
            })
            .await
            .expect("dropped org is seen");

        assert!(listed.tables.is_empty());
    }

    /// The org holds one Batch spec whose output `Live` is table `b_live`.
    async fn with_live_output() -> std::sync::Arc<SqlJobSpecStore> {
        let store = std::sync::Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("mem catalog"),
        );
        let pipeline = store
            .apply(
                ns(),
                None,
                JobSpecMutation::ReservePipelineIds(Reserve::Run(
                    std::num::NonZeroU32::new(2).expect("non-zero"),
                )),
            )
            .await
            .expect("reserve")
            .reserved
            .expect("id");
        let input = serde_json::json!({
            "document": "d",
            "work": [{"kind": "pipeline", "name": "p", "refresh": {"every": "1h"},
                      "views": [{"name": "Live", "columns": [], "query": "select 1"}]}],
            "sources": {"Live": {"View": {"table": {"namespace": "stair_o", "table": "v_live"}}}},
            "writer": {"user": "w", "secret": "w"},
            "table_api": {"user": "a", "secret": "a"},
            "lake_writer_secret": null,
        });
        store
            .apply(
                ns(),
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline: Pipeline {
                        pipeline_id: pipeline,
                        org_id: OrgId::new("o"),
                        kind: PipelineKind::Batch,
                        phase: ProvisionPhase::Provisioning,
                        parallelism: Parallelism::Singleton,
                    },
                    specs: vec![TaskSpecRecord {
                        spec_id: SpecId::new(pipeline.get() * 100),
                        pipeline_id: pipeline,
                        spec_key: "batch".to_owned(),
                        body: TaskSpec::Batch,
                        parallelism: None,
                        input: Some(input.to_string()),
                    }],
                },
            )
            .await
            .expect("create");
        store
    }

    fn retired(name: &str, authored: &str, table: &str) -> stair_catalog::RetiredView {
        stair_catalog::RetiredView {
            name: name.to_owned(),
            authored: authored.to_owned(),
            table: LakeTableRef {
                namespace: "stair_o".to_owned(),
                table: table.to_owned(),
            },
        }
    }

    // V26
    #[tokio::test]
    async fn retired_view_is_served_read_only_and_a_live_one_of_the_same_name_wins() {
        let store = with_live_output().await;
        let org = OrgId::new("o");
        stair_catalog::OrgRecords::retire_views(
            store.as_ref(),
            &org,
            &[
                retired("live", "LIVE", "b_old"),
                retired("gone", "Gone", "b_gone"),
            ],
        )
        .await
        .expect("retire");
        let jobs = std::sync::Arc::clone(&store) as std::sync::Arc<dyn JobSpecStore>;
        let records =
            std::sync::Arc::clone(&store) as std::sync::Arc<dyn stair_catalog::OrgRecords>;
        let serving = PlanServing::new(jobs, Some(records));

        let outputs = serving.views(&org).await.expect("views");

        let seen: Vec<(&str, &str, bool)> = outputs
            .iter()
            .map(|o| (o.name.as_str(), o.table.table.as_str(), o.read_only))
            .collect();
        assert_eq!(seen, [("Gone", "b_gone", true), ("Live", "v_live", false)]);
        let reads = TableReads::new(
            std::sync::Arc::new(Fake {
                labels: Vec::new(),
                tables: HashMap::new(),
            }),
            Some(std::sync::Arc::new(serving) as std::sync::Arc<dyn TableServing>),
            crate::Deployment::Cloud,
        );
        let got = reads.get(get("gone", None)).await.expect("served");
        let Some(pb::get_stair_table_response::Answer::Table(table)) = got.answer else {
            panic!("a table answer");
        };
        assert!(table.read_only);
    }

    // V26
    #[tokio::test]
    async fn retired_view_is_not_served_without_records() {
        let store = with_live_output().await;
        let org = OrgId::new("o");
        stair_catalog::OrgRecords::retire_views(
            store.as_ref(),
            &org,
            &[retired("gone", "Gone", "b_gone")],
        )
        .await
        .expect("retire");
        let jobs = std::sync::Arc::clone(&store) as std::sync::Arc<dyn JobSpecStore>;

        let outputs = PlanServing::new(jobs, None)
            .views(&org)
            .await
            .expect("outputs");

        let names: Vec<&str> = outputs.iter().map(|o| o.name.as_str()).collect();
        assert_eq!(names, ["Live"]);
    }
}

mod served_views {
    use std::collections::HashMap;
    use std::sync::Arc;

    use async_trait::async_trait;
    use stair_catalog::{
        NamespaceDoc, OrgId, PipelineId, SpecId, StairTable, TaskSpec, TaskSpecRecord,
    };
    use stair_control::pb::control as pb;
    use tonic::{Code, Status};

    use super::super::serving::Eligibility;
    use super::super::view;
    use super::super::{TableReads, TableServing};
    use super::{Facts, Fake, get, list, orders, table_of};

    /// Serves views from a literal namespace per org; eligibility is the plain fake's.
    struct Outputs(HashMap<String, NamespaceDoc>);

    #[async_trait]
    impl TableServing for Outputs {
        async fn eligibility(&self, org: &OrgId, t: &StairTable) -> Result<Eligibility, Status> {
            Facts.eligibility(org, t).await
        }

        async fn retired(
            &self,
            _: &OrgId,
            _: &StairTable,
        ) -> Result<Option<super::ServingFacts>, Status> {
            Ok(None)
        }

        async fn barrier(
            &self,
            _: &OrgId,
            _: stair_catalog::TableId,
            _: stair_catalog::DefinitionVersion,
        ) -> Option<i64> {
            None
        }

        async fn provisioned(&self, _: &OrgId) -> bool {
            false
        }

        async fn views(&self, org: &OrgId) -> Result<Vec<view::View>, Status> {
            let Some(doc) = self.0.get(org.as_str()) else {
                return Ok(Vec::new());
            };
            view::views(doc).map_err(|_| Status::internal("batch spec is defective"))
        }
    }

    fn doc(input: &str) -> NamespaceDoc {
        let mut doc = NamespaceDoc::default();
        doc.specs.insert(
            SpecId::new(1),
            TaskSpecRecord {
                spec_id: SpecId::new(1),
                pipeline_id: PipelineId::new(1),
                spec_key: "batch".to_owned(),
                body: TaskSpec::Batch,
                parallelism: None,
                input: Some(input.to_owned()),
            },
        );
        doc
    }

    fn input(names: &[&str]) -> String {
        let views: Vec<_> = names
            .iter()
            .map(|name| serde_json::json!({"name": name, "columns": [], "query": "select 1"}))
            .collect();
        let mut sources: serde_json::Map<String, serde_json::Value> = names
            .iter()
            .map(|name| {
                let table =
                    serde_json::json!({"namespace": "stair_o", "table": format!("v_{name}")});
                (
                    (*name).to_owned(),
                    serde_json::json!({"View": {"table": table}}),
                )
            })
            .collect();
        sources.insert(
            "declared".into(),
            serde_json::json!({"Operational": {"label": "declared"}}),
        );
        serde_json::json!({
            "document": "d",
            "work": [{"kind": "pipeline", "name": "p", "refresh": {"every": "1h"}, "views": views}],
            "sources": sources,
            "writer": {"user": "w", "secret": "w"},
            "table_api": {"user": "a", "secret": "a"},
            "lake_writer_secret": null,
        })
        .to_string()
    }

    fn reads(fake: Fake, docs: &[(&str, NamespaceDoc)]) -> TableReads {
        let docs = docs
            .iter()
            .map(|(org, doc)| ((*org).to_owned(), doc.clone()))
            .collect();
        TableReads::new(
            Arc::new(fake),
            Some(Arc::new(Outputs(docs))),
            crate::Deployment::Cloud,
        )
    }

    fn empty_catalog() -> Fake {
        Fake {
            labels: vec![],
            tables: HashMap::new(),
        }
    }

    #[test]
    fn batch_input_lists_its_views_and_no_other_source() {
        let found = view::views(&doc(&input(&["x"]))).expect("views");

        let names: Vec<_> = found.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["x"]);
    }

    #[tokio::test]
    async fn view_get() {
        let reads = reads(orders(), &[("o", doc(&input(&["Orders2", "events"])))]);

        let t = table_of(reads.get(get("ORDERS2", None)).await.expect("view"));
        let none = reads.get(get("nothing", None)).await.expect_err("absent");
        let hit = table_of(reads.get(get("events", None)).await.expect("names hit"));

        let Some(pb::stair_table::Shape::View(shape)) = t.shape else {
            panic!("view shape");
        };
        assert_eq!(shape.table.expect("table").table, "v_Orders2");
        assert!(t.key.is_empty());
        assert!(t.columns.is_empty());
        assert_eq!(none.code(), Code::NotFound);
        assert!(matches!(
            hit.shape,
            Some(pb::stair_table::Shape::Lake(_) | pb::stair_table::Shape::Operational(_))
        ));
    }

    #[tokio::test]
    async fn view_stamp_is_answered_with_the_full_table() {
        let reads = reads(orders(), &[("o", doc(&input(&["x"])))]);
        let t = table_of(reads.get(get("x", None)).await.expect("first"));
        let stamp = pb::StairTableStamp {
            table_id: t.table_id.clone(),
            definition_version: t.definition_version,
            catalog_revision: t.catalog_revision,
            synced: false,
            mirrored: false,
        };

        let again = table_of(reads.get(get("x", Some(stamp))).await.expect("full answer"));

        assert_eq!(again, t);
    }

    #[tokio::test]
    async fn view_list_table_id_is_the_id_get_returns() {
        let reads = reads(empty_catalog(), &[("o", doc(&input(&["Orders2"])))]);

        let listed = reads.list(list(0, 10)).await.expect("list").tables;
        let got = table_of(reads.get(get("orders2", None)).await.expect("view"));

        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].table_id.len(), 16);
        assert_eq!(listed[0].table_id, got.table_id);
        assert_eq!(
            listed[0].table_id,
            view::table_id(&OrgId::new("o"), "orders2").to_vec()
        );
    }

    #[test]
    fn view_table_id() {
        let (a, b) = (OrgId::new("a"), OrgId::new("b"));

        assert_eq!(view::table_id(&a, "x"), view::table_id(&a, "x"));
        assert_ne!(view::table_id(&a, "x"), view::table_id(&a, "y"));
        assert_ne!(view::table_id(&a, "x"), view::table_id(&b, "x"));
    }

    #[tokio::test]
    async fn view_list() {
        let docs = [("o", doc(&input(&["y", "x"])))];
        let declared = reads(orders(), &docs)
            .list(list(0, 10))
            .await
            .unwrap()
            .tables;
        let n = declared.len();
        let names: Vec<_> = declared.iter().map(|t| t.name.as_str()).collect();
        let page = reads(orders(), &docs)
            .list(list(n as u64 - 3, 2))
            .await
            .unwrap()
            .tables;
        let only = reads(empty_catalog(), &docs)
            .list(list(0, 10))
            .await
            .unwrap()
            .tables;
        let unknown = reads(empty_catalog(), &docs)
            .list(pb::ListStairTablesRequest {
                org_id: "u".to_owned(),
                offset: 0,
                limit: 10,
            })
            .await
            .expect_err("unknown org");

        assert_eq!(&names[n - 2..], ["x", "y"]);
        assert_eq!(
            page.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
            [names[n - 3], "x"]
        );
        assert!(
            declared[n - 2..]
                .iter()
                .all(|t| t.kind == "lake" && t.schema_revision == 0)
        );
        assert_eq!(only.len(), 2);
        assert_eq!(unknown.code(), Code::NotFound);
    }

    #[tokio::test]
    async fn view_directory_get_answers_the_table_ref_the_reader_and_a_stable_identity() {
        let reads = reads(orders(), &[("o", doc(&input(&["x"])))]);

        let first = table_of(reads.get(get("x", None)).await.expect("first"));
        let again = table_of(reads.get(get("X", None)).await.expect("again"));

        let Some(pb::stair_table::Shape::View(shape)) = first.shape else {
            panic!("view shape");
        };
        let table = shape.table.expect("table");
        assert_eq!(
            (table.namespace.as_str(), table.table.as_str()),
            ("stair_o", "v_x")
        );
        assert_eq!(first.table_id, again.table_id, "stable across calls");
        assert_eq!(first.table_id.len(), 16);
        assert_eq!((first.catalog_revision, first.definition_version), (1, 1));
        let org = stair_catalog::OrgId::new("o");
        let reader = crate::names::storage::catalog_secret_for(
            crate::Deployment::Cloud,
            &crate::names::storage::lake_principals(&org).1,
        )
        .map(|name| name.as_str().to_owned());
        assert!(reader.is_some(), "the cloud deployment names a reader");
        assert_eq!(first.reader_secret, reader);
        assert_eq!(first.write_mode, "upsert");
    }

    #[tokio::test]
    async fn view_directory_a_source_and_a_removed_view_are_not_found() {
        let with = reads(orders(), &[("o", doc(&input(&["x"])))]);
        let without = reads(orders(), &[("o", doc(&input(&["y"])))]);

        let source = with.get(get("declared", None)).await.expect_err("source");
        let removed = without.get(get("x", None)).await.expect_err("removed");
        let listed: Vec<String> = with
            .list(list(0, 50))
            .await
            .unwrap()
            .tables
            .into_iter()
            .map(|t| t.name)
            .collect();

        assert_eq!(source.code(), Code::NotFound);
        assert_eq!(removed.code(), Code::NotFound);
        assert!(!listed.iter().any(|name| name == "declared"));
    }

    #[tokio::test]
    async fn view_directory_list_windows_declared_labels_then_views_across_the_boundary() {
        let docs = [("o", doc(&input(&["y", "x"])))];
        let all = reads(orders(), &docs)
            .list(list(0, 50))
            .await
            .unwrap()
            .tables;
        let n = all.len() - 2;
        let names: Vec<_> = all.iter().map(|t| t.name.clone()).collect();
        let window = |offset: usize, limit: usize| {
            let reads = reads(orders(), &docs);
            async move {
                reads
                    .list(list(offset as u64, limit as u64))
                    .await
                    .unwrap()
                    .tables
                    .into_iter()
                    .map(|t| t.name)
                    .collect::<Vec<_>>()
            }
        };

        assert_eq!(
            &names[n..],
            ["x", "y"],
            "views follow the declared labels, by name"
        );
        assert_eq!(window(n - 1, 2).await, names[n - 1..n + 1]);
        assert_eq!(window(n, 1).await, names[n..n + 1]);
        assert_eq!(window(n + 1, 5).await, names[n + 1..]);
        assert_eq!(window(0, n + 1).await, names[..n + 1]);
        assert!(window(n + 2, 5).await.is_empty());
    }

    #[tokio::test]
    async fn view_defect_and_isolation() {
        let broken = reads(orders(), &[("o", doc("not json"))]);
        let other_org = reads(orders(), &[("b", doc(&input(&["x"])))]);

        let defect = broken.get(get("x", None)).await.expect_err("defect");
        let hidden = other_org.get(get("x", None)).await.expect_err("isolated");

        assert_eq!(defect.code(), Code::Internal);
        assert_eq!(hidden.code(), Code::NotFound);
    }
}

/// Phase 15 PD4 and PD5: `files` is a synthetic entry, served only for an org in the ready set.
mod files_entry {
    use std::sync::Arc;

    use stair_catalog::OrgId;
    use tonic::Code;

    use super::*;
    use crate::provision::files::FilesReady;

    fn with_files(on: bool, ready: &[&str]) -> TableReads {
        let set = Arc::new(FilesReady::default());
        for org in ready {
            set.mark(&OrgId::new((*org).to_owned()), true);
        }
        let reads = reads(orders(), true);
        if on { reads.with_files(set) } else { reads }
    }

    /// The facts of [`Facts`], for an org `o` that has a `Provision` pipeline.
    struct Provisioned;

    #[async_trait::async_trait]
    impl TableServing for Provisioned {
        async fn eligibility(
            &self,
            org: &OrgId,
            table: &stair_catalog::StairTable,
        ) -> Result<Eligibility, Status> {
            Facts.eligibility(org, table).await
        }

        async fn retired(
            &self,
            org: &OrgId,
            table: &stair_catalog::StairTable,
        ) -> Result<Option<ServingFacts>, Status> {
            Facts.retired(org, table).await
        }

        async fn barrier(
            &self,
            _: &OrgId,
            _: stair_catalog::TableId,
            _: stair_catalog::DefinitionVersion,
        ) -> Option<i64> {
            None
        }

        async fn provisioned(&self, org: &OrgId) -> bool {
            org.as_str() == "o"
        }

        async fn views(&self, org: &OrgId) -> Result<Vec<super::super::view::View>, Status> {
            Facts.views(org).await
        }

        async fn view(
            &self,
            org: &OrgId,
            folded: &str,
        ) -> Result<Option<super::super::view::View>, Status> {
            Facts.view(org, folded).await
        }
    }

    /// V32: a new leader answers "unavailable" for files it has not checked, then what it found.
    #[tokio::test]
    async fn p1311_files_are_unavailable_until_the_org_is_checked() {
        let set = Arc::new(FilesReady::default());
        let org = OrgId::new("o".to_owned());
        let reads = TableReads::new(
            Arc::new(orders()),
            Some(Arc::new(Provisioned)),
            crate::Deployment::Cloud,
        )
        .with_files(Arc::clone(&set));
        let code = async || reads.get(get("files", None)).await.map_err(|e| e.code());

        assert_eq!(code().await, Err(Code::Unavailable));
        set.mark(&org, false);
        assert_eq!(code().await, Err(Code::NotFound));
        set.mark(&org, true);
        assert!(code().await.is_ok());

        let without_files = pb::GetStairTableRequest {
            org_id: "p".to_owned(),
            table: "files".to_owned(),
            known: None,
        };
        let answer = reads.get(without_files).await.expect_err("no files step");
        assert_eq!(answer.code(), Code::NotFound);
    }

    #[tokio::test]
    async fn a_ready_org_gets_the_engine_owned_entry_and_another_org_does_not() {
        let reads = with_files(true, &["o"]);

        let files = table_of(reads.get(get("files", None)).await.expect("ready"));

        assert!(files.engine_owned && !files.read_only);
        assert_eq!(files.physical, "relation:stair_files.files");
        let other = pb::GetStairTableRequest {
            org_id: "p".to_owned(),
            table: "files".to_owned(),
            known: None,
        };
        assert_eq!(
            reads.get(other).await.expect_err("not ready").code(),
            Code::NotFound
        );
    }

    #[tokio::test]
    async fn files_off_or_a_refused_org_answers_not_found() {
        for reads in [with_files(false, &["o"]), with_files(true, &[])] {
            assert_eq!(
                reads
                    .get(get("files", None))
                    .await
                    .expect_err("absent")
                    .code(),
                Code::NotFound
            );
        }
    }

    #[tokio::test]
    async fn the_list_appends_one_operational_files_summary_when_ready() {
        let ready = with_files(true, &["o"])
            .list(list(0, 100))
            .await
            .expect("list");
        let off = with_files(false, &["o"])
            .list(list(0, 100))
            .await
            .expect("list");

        let last = ready.tables.last().expect("a summary");
        assert_eq!(
            (last.name.as_str(), last.kind.as_str()),
            ("files", "operational")
        );
        assert_eq!(last.schema_revision, 0);
        assert_eq!(ready.tables.len(), off.tables.len() + 1);
    }

    #[tokio::test]
    async fn a_refused_org_is_removed_when_its_step_marks_it_not_ready() {
        let set = Arc::new(FilesReady::default());
        let org = OrgId::new("o".to_owned());
        let reads = reads(orders(), true).with_files(Arc::clone(&set));
        set.mark(&org, true);
        assert!(reads.get(get("files", None)).await.is_ok());

        set.mark(&org, false);

        assert!(reads.get(get("files", None)).await.is_err());
    }
}
