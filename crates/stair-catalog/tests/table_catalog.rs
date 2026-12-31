// SPDX-License-Identifier: Apache-2.0
//! CG1 `table` on SQLite, example rows E1–E16 (P7.15B ticket 8). Each row
//! asserts one exact answer over hand-written fixtures; the generator and the
//! model come in ticket 10. Controls: V14, V15, V16, V20.

use std::path::PathBuf;
use std::time::Duration;

use sqlx::{Connection, PgConnection, SqliteConnection};
use stair_catalog::{
    CatalogStoreBackend, CatalogUrl, DeclarationKey, Digest, LabelSlot, LabelState, LrKind, OrgId,
    PgRelation, Physical, SchemaReadError, SqlJobSpecStore, StoreOptions, TableCatalog,
    TableDefinitionBody, TableId, TableKind, TableLookup, TableReadError, TableSelection,
    TableState, TypedRefKind, Version,
};
use std::num::NonZeroU32;

#[path = "support/pg.rs"]
mod pg;

#[path = "support/history.rs"]
mod history;

use history::{AUTHORITY_TABLES, History, ORG, uuid};

struct TempDb(PathBuf);

impl TempDb {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        Self(std::env::temp_dir().join(format!(
            "stair_table_{tag}_{}_{nanos}.db",
            std::process::id()
        )))
    }

    fn url(&self) -> String {
        format!("sqlite://{}", self.0.display())
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}

struct Env {
    store: SqlJobSpecStore,
    history: History,
    _db: Option<TempDb>,
}

async fn env(tag: &str) -> Env {
    let db = TempDb::new(tag);
    let backend = CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(&db.url()).expect("valid catalog url"),
    };
    let options = StoreOptions {
        lock_probe_interval: Duration::from_millis(100),
        ..StoreOptions::default()
    };
    let store = SqlJobSpecStore::connect_with(backend, options)
        .await
        .expect("connect sqlite store");
    let conn = SqliteConnection::connect(&db.url())
        .await
        .expect("raw sqlite");
    Env {
        store,
        history: History::new(conn),
        _db: Some(db),
    }
}

/// PostgreSQL store and fixture connection for the `#[ignore]` rows. Empties
/// the authority tables first, as `authority_freeze.rs` does. Run with
/// `--test-threads=1` (session advisory lock).
async fn pg_env() -> Env {
    let url = pg::require_pg_url();
    let options = || StoreOptions {
        lock_probe_interval: Duration::from_millis(100),
        ..StoreOptions::default()
    };
    let mut store = None;
    for _ in 0..50 {
        let backend = CatalogStoreBackend::Sql {
            url: CatalogUrl::parse(&url).expect("valid catalog url"),
        };
        if let Ok(connected) = SqlJobSpecStore::connect_with(backend, options()).await {
            store = Some(connected);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let mut conn = PgConnection::connect(&url).await.expect("raw postgres");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "TRUNCATE {AUTHORITY_TABLES} CASCADE"
    )))
    .execute(&mut conn)
    .await
    .expect("truncate authority tables");
    Env {
        store: store.expect("advisory lock never released"),
        history: History::pg(conn),
        _db: None,
    }
}

fn org() -> OrgId {
    OrgId::new(ORG)
}

async fn read(store: &SqlJobSpecStore, n: u128, at: TableSelection) -> TableLookup {
    store
        .table(&org(), TableId(uuid(n)), at)
        .await
        .expect("table read is not an error")
}

fn expect_published(lookup: TableLookup) -> stair_catalog::StairTable {
    match lookup {
        TableLookup::Published(table) => table,
        other => panic!("expected Published, got {other:?}"),
    }
}

fn expect_retired(lookup: TableLookup) -> stair_catalog::StairTable {
    match lookup {
        TableLookup::Retired(table) => table,
        other => panic!("expected Retired, got {other:?}"),
    }
}

fn version(n: u32) -> Version {
    Version(NonZeroU32::new(n).expect("non-zero"))
}

// E1
#[tokio::test]
async fn e01_no_lr_row_is_absent() {
    let env = env("e01").await;
    assert_eq!(
        read(&env.store, 1, TableSelection::Published).await,
        TableLookup::Absent
    );
}

// E2
#[tokio::test]
async fn e02_source_lr_is_wrong_kind() {
    let mut env = env("e02").await;
    env.history.lr(1, "Source", "Live", None).await;
    assert_eq!(
        read(&env.store, 1, TableSelection::Published).await,
        TableLookup::WrongKind(LrKind::Source)
    );
}

// E3
#[tokio::test]
async fn e03_pending_table_is_unpublished_pending() {
    let mut env = env("e03").await;
    env.history.lr(1, "Table", "Pending", None).await;
    match read(&env.store, 1, TableSelection::Published).await {
        TableLookup::Unpublished(identity) => assert_eq!(identity.state, TableState::Pending),
        other => panic!("expected Unpublished, got {other:?}"),
    }
}

// E4
#[tokio::test]
async fn e04_abandoned_table_is_unpublished_abandoned() {
    let mut env = env("e04").await;
    env.history.lr(1, "Table", "Abandoned", None).await;
    match read(&env.store, 1, TableSelection::Published).await {
        TableLookup::Unpublished(identity) => assert_eq!(identity.state, TableState::Abandoned),
        other => panic!("expected Unpublished, got {other:?}"),
    }
}

// E5
async fn e05_version_past_the_latest_row_is_no_such_version_body(mut env: Env) {
    env.history
        .table(1, "Live", &[(1, "Generation"), (2, "Generation")])
        .await;
    assert!(matches!(
        read(&env.store, 1, TableSelection::Version(version(3))).await,
        TableLookup::NoSuchVersion(_)
    ));
}

#[tokio::test]
async fn e05_version_past_the_latest_row_is_no_such_version() {
    e05_version_past_the_latest_row_is_no_such_version_body(env("e05").await).await;
}

#[ignore = "requires a real Postgres; see this file's module docs"]
#[tokio::test]
async fn e05_version_past_the_latest_row_is_no_such_version_postgres() {
    e05_version_past_the_latest_row_is_no_such_version_body(pg_env().await).await;
}

// E6
async fn e06_live_table_published_is_latest_row_body(mut env: Env) {
    env.history
        .table(1, "Live", &[(1, "Generation"), (2, "Generation")])
        .await;
    let table = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(table.version, version(2));
    assert!(table.is_latest);
}

#[tokio::test]
async fn e06_live_table_published_is_latest_row() {
    e06_live_table_published_is_latest_row_body(env("e06").await).await;
}

#[ignore = "requires a real Postgres; see this file's module docs"]
#[tokio::test]
async fn e06_live_table_published_is_latest_row_postgres() {
    e06_live_table_published_is_latest_row_body(pg_env().await).await;
}

// E7
async fn e07_retired_table_published_is_retired_and_latest_body(mut env: Env) {
    env.history.table(1, "Retired", &[(1, "Retired")]).await;
    let table = expect_retired(read(&env.store, 1, TableSelection::Published).await);
    assert!(table.is_latest);
    assert_eq!(table.identity.state, TableState::Retired);
}

#[tokio::test]
async fn e07_retired_table_published_is_retired_and_latest() {
    e07_retired_table_published_is_retired_and_latest_body(env("e07").await).await;
}

#[ignore = "requires a real Postgres; see this file's module docs"]
#[tokio::test]
async fn e07_retired_table_published_is_retired_and_latest_postgres() {
    e07_retired_table_published_is_retired_and_latest_body(pg_env().await).await;
}

// E8
async fn e08_restored_table_reads_history_then_latest_body(mut env: Env) {
    env.history
        .table(
            1,
            "Live",
            &[(1, "Generation"), (2, "Retired"), (3, "Generation")],
        )
        .await;
    let old = expect_retired(read(&env.store, 1, TableSelection::Version(version(2))).await);
    assert_eq!(old.identity.state, TableState::Live);
    let latest = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(latest.version, version(3));
}

#[tokio::test]
async fn e08_restored_table_reads_history_then_latest() {
    e08_restored_table_reads_history_then_latest_body(env("e08").await).await;
}

#[ignore = "requires a real Postgres; see this file's module docs"]
#[tokio::test]
async fn e08_restored_table_reads_history_then_latest_postgres() {
    e08_restored_table_reads_history_then_latest_body(pg_env().await).await;
}

// E9
async fn e09_tampered_schema_digest_is_in_band_refusal_body(mut env: Env) {
    let accepted = env.history.accepted().await;
    env.history.lr(1, "Table", "Live", None).await;
    env.history.definition(1, 1, &accepted.change).await;
    let (payload, _) = history::schema_payload(1, 1);
    env.history
        .schema_raw(
            1,
            1,
            &accepted.change,
            history::FORMAT,
            (&payload, &[0; 32]),
            1,
        )
        .await;
    env.history
        .version(1, 1, &accepted, "Generation", 1, Some(1))
        .await;
    let table = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(table.schema, Some(Err(SchemaReadError::DigestMismatch)));
}

#[tokio::test]
async fn e09_tampered_schema_digest_is_in_band_refusal() {
    e09_tampered_schema_digest_is_in_band_refusal_body(env("e09").await).await;
}

#[ignore = "requires a real Postgres; see this file's module docs"]
#[tokio::test]
async fn e09_tampered_schema_digest_is_in_band_refusal_postgres() {
    e09_tampered_schema_digest_is_in_band_refusal_body(pg_env().await).await;
}

// E10
#[tokio::test]
async fn e10_unknown_schema_format_is_in_band_refusal() {
    let mut env = env("e10").await;
    let accepted = env.history.accepted().await;
    env.history.lr(1, "Table", "Live", None).await;
    env.history.definition(1, 1, &accepted.change).await;
    let (payload, digest) = history::schema_payload(1, 1);
    env.history
        .schema_raw(1, 1, &accepted.change, 99, (&payload, &digest), 1)
        .await;
    env.history
        .version(1, 1, &accepted, "Generation", 1, Some(1))
        .await;
    let table = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(table.schema, Some(Err(SchemaReadError::UnknownFormat)));
}

// E11
#[tokio::test]
async fn e11_column_counter_disagreeing_with_payload_is_in_band_refusal() {
    let mut env = env("e11").await;
    let accepted = env.history.accepted().await;
    env.history.lr(1, "Table", "Live", None).await;
    env.history.definition(1, 1, &accepted.change).await;
    let (payload, digest) = history::schema_payload(1, 1);
    env.history
        .schema_raw(
            1,
            1,
            &accepted.change,
            history::FORMAT,
            (&payload, &digest),
            9,
        )
        .await;
    env.history
        .version(1, 1, &accepted, "Generation", 1, Some(1))
        .await;
    let table = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(table.schema, Some(Err(SchemaReadError::RowMismatch)));
}

// E12
#[tokio::test]
async fn e12_missing_schema_revision_is_missing_with_etag_kept() {
    let mut env = env("e12").await;
    let accepted = env.history.accepted().await;
    env.history.lr(1, "Table", "Live", None).await;
    env.history.definition(1, 1, &accepted.change).await;
    env.history
        .version(1, 1, &accepted, "Generation", 1, Some(5))
        .await;
    let table = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(table.schema, Some(Err(SchemaReadError::Missing)));
    assert!(table.schema_version.is_some());
    assert!(table.etag().is_some());
}

// E13
#[tokio::test]
async fn e13_version_without_schema_version_has_no_schema_and_no_etag() {
    let mut env = env("e13").await;
    let accepted = env.history.accepted().await;
    env.history.lr(1, "Table", "Live", None).await;
    env.history.definition(1, 1, &accepted.change).await;
    env.history
        .version(1, 1, &accepted, "Generation", 1, None)
        .await;
    let table = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(table.schema, None);
    assert_eq!(table.etag(), None);
}

// E14
#[tokio::test]
async fn e14_tampered_definition_body_is_decode_error() {
    let mut env = env("e14").await;
    let accepted = env.history.accepted().await;
    env.history.lr(1, "Table", "Live", None).await;
    env.history
        .definition_raw(1, 1, &accepted.change, b"body", &[0; 32])
        .await;
    env.history
        .version(1, 1, &accepted, "Generation", 1, None)
        .await;
    assert!(matches!(
        store_table(&env.store, 1, TableSelection::Published).await,
        Err(TableReadError::Decode(_))
    ));
}

async fn store_table(
    store: &SqlJobSpecStore,
    n: u128,
    at: TableSelection,
) -> Result<TableLookup, TableReadError> {
    store.table(&org(), TableId(uuid(n)), at).await
}

// E15: defects 1–6, one fixture each. Each must be `Decode` from `table`.
#[tokio::test]
async fn e15_defect_one_two_unreleased_labels() {
    let mut env = env("e15a").await;
    let owner = env.history.accepted().await;
    env.history.table(1, "Live", &[(1, "Generation")]).await;
    env.history.label(&owner, 1, "a", false).await;
    env.history.label(&owner, 1, "b", false).await;
    assert!(matches!(
        store_table(&env.store, 1, TableSelection::Published).await,
        Err(TableReadError::Decode(_))
    ));
}

#[tokio::test]
async fn e15_defect_two_pending_with_version_row() {
    let mut env = env("e15b").await;
    let accepted = env.history.accepted().await;
    env.history.lr(1, "Table", "Pending", None).await;
    env.history.definition(1, 1, &accepted.change).await;
    env.history
        .version(1, 1, &accepted, "Generation", 1, None)
        .await;
    assert!(matches!(
        store_table(&env.store, 1, TableSelection::Published).await,
        Err(TableReadError::Decode(_))
    ));
}

#[tokio::test]
async fn e15_defect_three_live_without_version_row() {
    let mut env = env("e15c").await;
    env.history.lr(1, "Table", "Live", None).await;
    assert!(matches!(
        store_table(&env.store, 1, TableSelection::Published).await,
        Err(TableReadError::Decode(_))
    ));
}

#[tokio::test]
async fn e15_defect_four_live_over_retirement_row() {
    let mut env = env("e15d").await;
    env.history.table(1, "Live", &[(1, "Retired")]).await;
    assert!(matches!(
        store_table(&env.store, 1, TableSelection::Published).await,
        Err(TableReadError::Decode(_))
    ));
}

#[tokio::test]
async fn e15_defect_five_execution_binding_on_table() {
    let mut env = env("e15e").await;
    let accepted = env.history.accepted().await;
    env.history.lr(1, "Table", "Live", None).await;
    env.history.definition(1, 1, &accepted.change).await;
    env.history
        .version(1, 1, &accepted, "Execution", 1, None)
        .await;
    assert!(matches!(
        store_table(&env.store, 1, TableSelection::Published).await,
        Err(TableReadError::Decode(_))
    ));
}

// E16
#[tokio::test]
async fn e16_released_label_reads_none_on_history_and_new_holder_reads_it() {
    let mut env = env("e16").await;
    let owner_a = env.history.accepted().await;
    let owner_b = env.history.accepted().await;
    env.history.table(1, "Live", &[(1, "Generation")]).await;
    env.history.label(&owner_a, 1, "t", true).await;
    env.history.table(2, "Live", &[(1, "Generation")]).await;
    env.history.label(&owner_b, 2, "t", false).await;
    let a = expect_published(read(&env.store, 1, TableSelection::Published).await);
    let b = expect_published(read(&env.store, 2, TableSelection::Published).await);
    assert_eq!(a.identity.label, None);
    assert_eq!(
        b.identity.label,
        Some(LabelSlot {
            namespace: "ns".to_owned(),
            label: "t".to_owned(),
        })
    );
    assert_ne!(a.identity.table_id, b.identity.table_id);
}

// V15 control: an untouched schema row reads Some(Ok).
#[tokio::test]
async fn v15_control_untouched_schema_reads_ok() {
    let mut env = env("v15").await;
    env.history.table(1, "Live", &[(1, "Generation")]).await;
    let table = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert!(
        matches!(table.schema, Some(Ok(_))),
        "got {:?}",
        table.schema
    );
}

// V16 control: an untouched definition reads Published.
#[tokio::test]
async fn v16_control_untouched_definition_is_published() {
    let mut env = env("v16").await;
    env.history.table(1, "Live", &[(1, "Generation")]).await;
    let table = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(table.definition.table_id, TableId(uuid(1)));
}

// V20: explicit versions and the published selection over three rows.
#[tokio::test]
async fn v20_version_rows_select_exactly_and_flag_latest() {
    let mut env = env("v20").await;
    env.history
        .table(
            1,
            "Live",
            &[(1, "Generation"), (2, "Generation"), (3, "Generation")],
        )
        .await;
    let first = expect_published(read(&env.store, 1, TableSelection::Version(version(1))).await);
    assert_eq!(first.version, version(1));
    assert!(!first.is_latest);
    assert!(matches!(
        read(&env.store, 1, TableSelection::Version(version(4))).await,
        TableLookup::NoSuchVersion(_)
    ));
    let latest = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(latest.version, version(3));
    assert!(latest.is_latest);
}

// V19 (ticket 9): `dependents` (CG3).

async fn move_to_other_org(env: &mut Env, n: u128) {
    env.history.set_lr_org(n, "other").await;
}

async fn add_ref(env: &mut Env, lr: u128, definition: i64, ord: i64, kind: &str, target: u128) {
    env.history
        .reference(lr, definition, ord, kind, target)
        .await;
}

async fn v19_dependents_list_only_live_same_org_refs_in_via_order_body(mut env: Env) {
    env.history.table(1, "Live", &[(1, "Generation")]).await;
    // Control: live same-org dependent.
    env.history.table(2, "Live", &[(1, "Generation")]).await;
    add_ref(&mut env, 2, 1, 0, "Edge", 1).await;
    // Three refs to the target, stored out of order.
    env.history.table(3, "Live", &[(1, "Generation")]).await;
    add_ref(&mut env, 3, 1, 0, "TemporalSelection", 1).await;
    add_ref(&mut env, 3, 1, 1, "StoredRef", 1).await;
    add_ref(&mut env, 3, 1, 2, "Edge", 1).await;
    // Superseded: the ref sits on definition 1; the highest row is version 2.
    env.history
        .table(4, "Live", &[(1, "Generation"), (2, "Generation")])
        .await;
    add_ref(&mut env, 4, 1, 0, "Edge", 1).await;
    // Retired dependent.
    env.history.table(5, "Retired", &[(1, "Retired")]).await;
    add_ref(&mut env, 5, 1, 0, "Edge", 1).await;
    // Another org's dependent.
    env.history.table(6, "Live", &[(1, "Generation")]).await;
    add_ref(&mut env, 6, 1, 0, "Edge", 1).await;
    move_to_other_org(&mut env, 6).await;
    // Adversarial cross-org: same-org dependent, other-org target.
    env.history.table(8, "Live", &[(1, "Generation")]).await;
    move_to_other_org(&mut env, 8).await;
    env.history.table(7, "Live", &[(1, "Generation")]).await;
    add_ref(&mut env, 7, 1, 0, "Edge", 8).await;

    let listed: Vec<(TableId, LrKind, TypedRefKind)> = env
        .store
        .dependents(&org(), TableId(uuid(1)))
        .await
        .expect("dependents read")
        .into_iter()
        .map(|d| (d.table_id, d.kind, d.via))
        .collect();
    assert_eq!(
        listed,
        vec![
            (TableId(uuid(2)), LrKind::Table, TypedRefKind::Edge),
            (TableId(uuid(3)), LrKind::Table, TypedRefKind::Edge),
            (TableId(uuid(3)), LrKind::Table, TypedRefKind::StoredRef),
            (
                TableId(uuid(3)),
                LrKind::Table,
                TypedRefKind::TemporalSelection
            ),
        ]
    );
    let other = OrgId::new("other");
    assert!(
        env.store
            .dependents(&other, TableId(uuid(1)))
            .await
            .expect("dependents read")
            .is_empty()
    );
    assert!(
        env.store
            .dependents(&org(), TableId(uuid(8)))
            .await
            .expect("dependents read")
            .is_empty()
    );
}

#[tokio::test]
async fn v19_dependents_list_only_live_same_org_refs_in_via_order() {
    v19_dependents_list_only_live_same_org_refs_in_via_order_body(env("v19").await).await;
}

#[ignore = "requires a real Postgres; see this file's module docs"]
#[tokio::test]
async fn v19_dependents_list_only_live_same_org_refs_in_via_order_postgres() {
    v19_dependents_list_only_live_same_org_refs_in_via_order_body(pg_env().await).await;
}

// V54: a published Table carries its decoded definition body.
#[tokio::test]
async fn v54_published_table_carries_decoded_body() {
    let mut env = env("v54").await;
    env.history.table(1, "Live", &[(1, "Generation")]).await;
    let table = expect_published(read(&env.store, 1, TableSelection::Published).await);
    assert_eq!(
        table.body,
        TableDefinitionBody {
            v: 1,
            kind: TableKind::Operational as i32,
            producer: 0,
            isolation: 0,
            postgres_replica: false,
            partition: None,
            physical: Some(Physical::Relation(PgRelation {
                schema: "public".into(),
                table: "t1v1".into(),
            })),
        }
    );
}

// V55: a body with an honest digest that does not decode is `Decode`, as E14.
#[tokio::test]
async fn v55_undecodable_or_unknown_version_body_is_decode_error() {
    let unknown_version = TableDefinitionBody {
        v: 2,
        ..TableDefinitionBody::default()
    }
    .encode();
    for (n, body) in [
        (1_u128, b"table body".to_vec()),
        (2, unknown_version),
        (3, Vec::new()),
    ] {
        let mut env = env(&format!("v55_{n}")).await;
        let accepted = env.history.accepted().await;
        env.history.lr(n, "Table", "Live", None).await;
        let digest = Digest::of(&body).0.to_vec();
        env.history
            .definition_raw(n, 1, &accepted.change, &body, &digest)
            .await;
        env.history
            .version(n, 1, &accepted, "Generation", 1, None)
            .await;
        assert!(matches!(
            store_table(&env.store, n, TableSelection::Published).await,
            Err(TableReadError::Decode(_))
        ));
    }
}

// V56: `org_labels` returns the org's unreleased rows in label order, no matching.
#[tokio::test]
async fn v56_org_labels_are_unreleased_rows_in_label_order() {
    let mut env = env("v56").await;
    let owner = env.history.accepted().await;
    env.history.table(1, "Live", &[(1, "Generation")]).await;
    env.history.label(&owner, 1, "live", false).await;
    env.history.reserved_label(&owner, "held").await;
    env.history.label(&owner, 1, "gone", true).await;
    env.history.in_org("other-org");
    let other_owner = env.history.accepted().await;
    env.history.lr(9, "Table", "Live", None).await;
    env.history.label(&other_owner, 9, "live", false).await;
    env.history.in_org(ORG);
    let rows = env.store.org_labels(&org()).await.expect("labels read");
    let seen: Vec<_> = rows.iter().map(|row| row.slot.label.as_str()).collect();
    assert_eq!(seen, ["held", "live"]);
    assert!(matches!(&rows[0].state, LabelState::Reserved { .. }));
    assert!(matches!(
        &rows[1].state,
        LabelState::Live {
            table_id,
            kind: LrKind::Table,
            key,
        } if *table_id == TableId(uuid(1)) && key == &DeclarationKey(vec![0])
    ));
    let other = env
        .store
        .org_labels(&OrgId::new("other-org"))
        .await
        .expect("labels read");
    assert_eq!(other.len(), 1);
    assert_eq!(other[0].slot.label, "live");
}
