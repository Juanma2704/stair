// SPDX-License-Identifier: Apache-2.0
//! Every write operation of the catalog's public API, once (P13.11 V1). A new
//! write operation belongs here.

use stair_bridge::iceberg::LakeTableRef;
use stair_catalog::*;
use uuid::Uuid;

#[derive(Debug, PartialEq, Eq)]
pub enum Answer {
    Written,
    Fenced,
    Other(String),
}

/// Appends the answer of one write: `$written` is what a real write returns,
/// `$fenced` is how that operation refuses an old leader.
macro_rules! answer {
    ($out:ident, $name:literal, $call:expr, $written:pat, $fenced:pat) => {
        $out.push((
            $name,
            match $call.await {
                Ok($written) => Answer::Written,
                Err($fenced) => Answer::Fenced,
                other => Answer::Other(format!("{other:?}")),
            },
        ))
    };
}

/// Calls each write on rows of its own, named after `run`, so every call would
/// write if the store still led. Table ids come from the reserve before them.
pub async fn every_write(store: &SqlJobSpecStore, run: Uuid) -> Vec<(&'static str, Answer)> {
    let mut out = Vec::new();
    let name = run.simple().to_string();
    let org = OrgId::new(format!("o{name}"));
    let pipeline_id = PipelineId::new(u32::try_from(run.as_u128() % 40_000_000).expect("small"));

    answer!(
        out,
        "applied_plan_put",
        AppliedPlanStore::put(store, pipeline_id, &plan(&org)),
        (),
        AppliedPlanError::Fenced
    );
    answer!(
        out,
        "applied_plan_forget",
        AppliedPlanStore::forget(store, pipeline_id),
        (),
        AppliedPlanError::Fenced
    );
    let pipeline = Pipeline {
        pipeline_id,
        org_id: org.clone(),
        kind: PipelineKind::Provision,
        phase: ProvisionPhase::Pending,
        parallelism: Parallelism::Singleton,
    };
    answer!(
        out,
        "apply",
        store.apply(
            Namespace::Org(org.clone()),
            None,
            JobSpecMutation::CreatePipeline {
                pipeline,
                specs: Vec::new(),
            },
        ),
        _,
        ApplyError::Fenced
    );

    let record = OrgRecord {
        org: org.clone(),
        creator: name.clone(),
        name: name.clone(),
        organization: None,
        app: None,
    };
    let limits = Limits {
        per_creator: None,
        ceiling: None,
    };
    answer!(
        out,
        "reserve",
        store.reserve(&record, &limits, None),
        _,
        OrgDocumentError::Fenced
    );
    let app = AppRecord {
        app: name.clone(),
        production: false,
        runtime: None,
    };
    answer!(
        out,
        "set_app",
        store.set_app(&org, &app),
        (),
        OrgDocumentError::Fenced
    );
    let view = RetiredView {
        name: name.clone(),
        authored: "select 1".to_owned(),
        table: LakeTableRef {
            namespace: name.clone(),
            table: name.clone(),
        },
    };
    answer!(
        out,
        "retire_views",
        store.retire_views(&org, std::slice::from_ref(&view)),
        (),
        OrgDocumentError::Fenced
    );
    answer!(
        out,
        "forget_view",
        store.forget_view(&org, &name),
        (),
        OrgDocumentError::Fenced
    );
    answer!(
        out,
        "put_org_document",
        store.put_org_document(&org, None, "{}", "p1311"),
        true,
        OrgDocumentError::Fenced
    );
    answer!(
        out,
        "delete_org_document",
        store.delete_org_document(&org),
        (),
        OrgDocumentError::Fenced
    );
    answer!(
        out,
        "mark_dropped",
        store.mark_dropped(&org),
        (),
        OrgDocumentError::Fenced
    );
    answer!(
        out,
        "sweep_unprovisioned",
        store.sweep_unprovisioned(),
        _,
        OrgDocumentError::Fenced
    );

    let role = RoleRow {
        role: name.clone(),
        org: org.clone(),
        kind: RoleKind::Writer,
        sealed: vec![1],
        verifier: "verifier".to_owned(),
        key_id: "k".to_owned(),
    };
    answer!(
        out,
        "insert_role",
        store.insert_role(role.clone()),
        _,
        CredentialError::Fenced
    );
    answer!(
        out,
        "replace_role",
        store.replace_role(role),
        (),
        CredentialError::Fenced
    );
    answer!(
        out,
        "delete_role",
        store.delete_role(&name),
        (),
        CredentialError::Fenced
    );
    let query = QueryTokenRow {
        org: org.clone(),
        sealed: vec![1],
        key_id: "k".to_owned(),
        hash: hash(run),
    };
    answer!(
        out,
        "insert_query_token",
        store.insert_query_token(query.clone()),
        _,
        CredentialError::Fenced
    );
    answer!(
        out,
        "replace_query_token",
        store.replace_query_token(query),
        (),
        CredentialError::Fenced
    );
    let service = ServiceTokenRow {
        id: run,
        org: Some(org.clone()),
        name: name.clone(),
        hash: hash(run),
        role: Some("reader".to_owned()),
        kind: TokenKind::Service,
        key_id: None,
    };
    answer!(
        out,
        "insert_service_token",
        store.insert_service_token(service, None),
        true,
        CredentialError::Fenced
    );
    answer!(
        out,
        "delete_service_token",
        store.delete_service_token(run),
        true,
        CredentialError::Fenced
    );
    answer!(
        out,
        "delete_org",
        CredentialStore::delete_org(store, &org),
        (),
        CredentialError::Fenced
    );
    let access = AccessTokenRow {
        id: run,
        person: name.clone(),
        name: name.clone(),
        hash: hash(run),
        project: None,
        created_at: 0,
        expires_at: i64::MAX,
    };
    answer!(
        out,
        "insert_access_token",
        store.insert_access_token(access, 10),
        true,
        CredentialError::Fenced
    );
    answer!(
        out,
        "delete_access_token",
        store.delete_access_token(run, None),
        true,
        CredentialError::Fenced
    );

    let writer = TableWriter::of(store);
    let published = reserve(&mut out, "reserve_table", &writer, &org, &name, run).await;
    answer!(
        out,
        "define",
        writer.define(define(&org, published)),
        Step::Written(_),
        StoreError::Fenced
    );
    answer!(
        out,
        "publish",
        writer.publish(Publish {
            org: org.clone(),
            lr: published
        }),
        Step::Written(_),
        StoreError::Fenced
    );
    answer!(
        out,
        "alter",
        writer.alter(alter(&org, published)),
        Step::Written(_),
        StoreError::Fenced
    );
    answer!(
        out,
        "retire",
        writer.retire(Retire {
            org: org.clone(),
            lr: published
        }),
        Step::Written(_),
        StoreError::Fenced
    );
    answer!(
        out,
        "release_labels",
        writer.release_labels(org.clone(), published),
        Step::Written(_),
        StoreError::Fenced
    );
    let label = format!("{name}b");
    let pending = reserve(&mut out, "reserve_second", &writer, &org, &label, run).await;
    answer!(
        out,
        "abandon",
        writer.abandon(Abandon {
            org: org.clone(),
            lr: pending
        }),
        Step::Written(_),
        StoreError::Fenced
    );
    out
}

/// The new table's id, or a made-up one when the reserve was refused.
async fn reserve(
    out: &mut Vec<(&'static str, Answer)>,
    step: &'static str,
    writer: &TableWriter,
    org: &OrgId,
    label: &str,
    run: Uuid,
) -> TableId {
    let request = ReserveTable {
        org: org.clone(),
        slot: LabelSlot {
            namespace: r#"{"kind":"relations","schema":"public","v":1}"#.to_owned(),
            label: label.to_owned(),
        },
        kind: LrKind::Table,
        key: Digest(hash(Uuid::new_v5(&run, label.as_bytes()))),
    };
    let (answer, lr) = match writer.reserve(request).await {
        Ok(Step::Written(lr)) => (Answer::Written, lr),
        Err(StoreError::Fenced) => (Answer::Fenced, TableId(Uuid::new_v4())),
        other => (Answer::Other(format!("{other:?}")), TableId(Uuid::new_v4())),
    };
    out.push((step, answer));
    lr
}

fn hash(run: Uuid) -> [u8; 32] {
    let mut hash = [0; 32];
    hash[..16].copy_from_slice(run.as_bytes());
    hash
}

fn plan(org: &OrgId) -> ProvisionConfig {
    let step = ProvisionStep::new(
        RwObjectSpec::Schema {
            name: SchemaName::Staging,
        },
        ProvisionAction::Ensure,
        Vec::new(),
    );
    ProvisionConfig::new(ProvisionPlan::new(org.clone(), vec![step]), None, 3)
}

fn columns(count: u32) -> (DeclaredSchema, Vec<FrozenColumn>) {
    let declared = (1..=count)
        .map(|id| ColumnDecl {
            name: ColumnLabel(format!("c{id}")),
            ty: FrozenType::Bigint,
            nullable: id > 1,
        })
        .collect();
    let frozen = (1..=count)
        .map(|id| FrozenColumn {
            id: ColumnId(id),
            name: ColumnLabel(format!("c{id}")),
            ty: FrozenType::Bigint,
            nullable: id > 1,
            parse_presence: None,
            position: u16::try_from(id).ok(),
            added_in: schema_version(id),
            dropped_in: None,
            retyped_from: None,
            type_history: Vec::new(),
            cold: ColdProjection::Mapped,
        })
        .collect();
    (DeclaredSchema { columns: declared }, frozen)
}

fn schema_version(version: u32) -> SchemaVersion {
    SchemaVersion(std::num::NonZeroU32::new(version).expect("versions start at 1"))
}

fn schema(lr: TableId, version: u32, columns: Vec<FrozenColumn>) -> FrozenSchema {
    FrozenSchema {
        table_id: lr,
        schema_version: schema_version(version),
        base_schema_version: (version > 1).then(|| schema_version(version - 1)),
        max_column_id: ColumnId(version),
        columns,
        table: TableMeta {
            class: RowClass::Keyed,
            placement: TablePlacement::HotOnly,
            key: vec![ColumnId(1)],
            upsert: Vec::new(),
            record_id_inputs: Vec::new(),
            time_column: None,
            partition: None,
        },
        origin: DerivationOrigin {
            route: DerivationRoute::Declared,
            engine: None,
            evidence: None,
            inputs: Vec::new(),
            temporal: None,
        },
    }
}

fn define(org: &OrgId, lr: TableId) -> Define {
    let (declared, frozen) = columns(1);
    let body = TableDefinitionBody {
        v: BODY_VERSION,
        kind: TableKind::Lake as i32,
        producer: LakeProducer::Unspecified as i32,
        isolation: LakeIsolation::Snapshot as i32,
        postgres_replica: false,
        partition: None,
        physical: Some(Physical::Stream("s1".to_owned())),
    };
    Define {
        org: org.clone(),
        lr,
        body: body.encode(),
        refs: Vec::new(),
        declared: declared.encode(),
        schema: schema(lr, 1, frozen),
    }
}

/// Adds one nullable column to what [`define`] wrote.
fn alter(org: &OrgId, lr: TableId) -> Alter {
    let (declared, frozen) = columns(2);
    Alter {
        org: org.clone(),
        lr,
        base: Version(std::num::NonZeroU32::MIN),
        declared: declared.encode(),
        schema: schema(lr, 2, frozen),
    }
}
