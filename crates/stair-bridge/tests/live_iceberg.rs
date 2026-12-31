// SPDX-License-Identifier: Apache-2.0
//! Live Iceberg REST tests against compose Lakekeeper.
//!
//! Skips (returns Ok) with a printed reason when `STAIR_ICEBERG_URI` is unset.
//! Point them at the stack:
//!
//! ```text
//! STAIR_ICEBERG_URI=http://localhost:8181/catalog \
//!   STAIR_ICEBERG_NAMESPACE=staging \
//!   STAIR_ICEBERG_TABLE=<sink-populated-table> \
//!   cargo test -p stair-bridge --features iceberg --test live_iceberg
//! ```

#![cfg(feature = "iceberg")]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Once;
use std::time::{SystemTime, UNIX_EPOCH};

use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use stair_bridge::{
    AddColumn, CatalogName, IcebergAuth, IcebergCatalog, IcebergConfig, IcebergError,
    NamespaceCreated, NamespaceDropped, NamespaceIdent, PinPolicy, RetryHint, S3Keys, S3Storage,
    Secret, SecretRef, SecretSource, TableCreated, TableCreation, TableIdent, parse_namespace,
    parse_table_ref, select_pin,
};

const URI_ENV: &str = "STAIR_ICEBERG_URI";
const WAREHOUSE_ENV: &str = "STAIR_ICEBERG_WAREHOUSE";
const CATALOG_NAME_ENV: &str = "STAIR_ICEBERG_CATALOG_NAME";
const NAMESPACE_ENV: &str = "STAIR_ICEBERG_NAMESPACE";
const TABLE_ENV: &str = "STAIR_ICEBERG_TABLE";
const TOKEN_ENV: &str = "STAIR_ICEBERG_TOKEN";
const S3_ENDPOINT_ENV: &str = "STAIR_ICEBERG_S3_ENDPOINT";
const S3_REGION_ENV: &str = "STAIR_ICEBERG_S3_REGION";
const S3_ACCESS_KEY_ENV: &str = "STAIR_ICEBERG_S3_ACCESS_KEY_ID";
const S3_SECRET_KEY_ENV: &str = "STAIR_ICEBERG_S3_SECRET_ACCESS_KEY";

const DEFAULT_WAREHOUSE: &str = "stair-engine-warehouse";
const DEFAULT_CATALOG_NAME: &str = "stair-engine";
const DEFAULT_NAMESPACE: &str = "staging";

fn env_nonempty(key: &str) -> Option<String> {
    match std::env::var(key) {
        Ok(value) if !value.trim().is_empty() => Some(value),
        _ => None,
    }
}

fn prepare() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = dotenvy::dotenv();
    });
}

fn catalog_uri() -> Option<String> {
    prepare();
    env_nonempty(URI_ENV)
}

fn skip(reason: &str) {
    eprintln!("live_iceberg: skip ({reason})");
}

fn seeded_namespace() -> NamespaceIdent {
    let raw = env_nonempty(NAMESPACE_ENV).unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned());
    let levels: Vec<&str> = raw.split('.').collect();
    parse_namespace(&levels).expect("STAIR_ICEBERG_NAMESPACE")
}

fn config_from_env(uri: &str) -> IcebergConfig {
    let warehouse = env_nonempty(WAREHOUSE_ENV).unwrap_or_else(|| DEFAULT_WAREHOUSE.to_owned());
    let catalog_name =
        env_nonempty(CATALOG_NAME_ENV).unwrap_or_else(|| DEFAULT_CATALOG_NAME.to_owned());
    let auth = match env_nonempty(TOKEN_ENV) {
        Some(token) => IcebergAuth::Bearer(SecretRef::Literal(Secret::new(token))),
        None => IcebergAuth::Anonymous,
    };
    let credentials = match (
        env_nonempty(S3_ACCESS_KEY_ENV),
        env_nonempty(S3_SECRET_KEY_ENV),
    ) {
        (Some(access_key_id), Some(secret_access_key)) => Some(S3Keys {
            access_key_id: SecretRef::Literal(Secret::new(access_key_id)),
            secret_access_key: SecretRef::Literal(Secret::new(secret_access_key)),
        }),
        _ => None,
    };
    IcebergConfig::new(
        uri,
        warehouse,
        CatalogName::new(catalog_name),
        auth,
        S3Storage {
            region: env_nonempty(S3_REGION_ENV),
            endpoint: env_nonempty(S3_ENDPOINT_ENV),
            path_style: env_nonempty(S3_ENDPOINT_ENV).is_some(),
            credentials,
        },
    )
    .expect("IcebergConfig")
}

async fn connect_or_skip() -> Option<IcebergCatalog> {
    let Some(uri) = catalog_uri() else {
        skip("STAIR_ICEBERG_URI unset (no Lakekeeper stack reachable)");
        return None;
    };
    let config = config_from_env(&uri);
    Some(
        IcebergCatalog::connect(&config, &SecretSource::from_env())
            .await
            .expect("connect (is Lakekeeper up on STAIR_ICEBERG_URI?)"),
    )
}

async fn populated_table(catalog: &IcebergCatalog, ns: &NamespaceIdent) -> TableIdent {
    if let Some(raw) = env_nonempty(TABLE_ENV) {
        if raw.contains('.') {
            return parse_table_ref(&raw).expect("STAIR_ICEBERG_TABLE");
        }
        return TableIdent::new(ns.clone(), raw);
    }
    let tables = catalog
        .list_tables(ns)
        .await
        .expect("list_tables to pick a sink-populated table");
    tables
        .into_iter()
        .next()
        .expect("namespace the RW sink already populated is empty — set STAIR_ICEBERG_TABLE")
}

#[tokio::test]
async fn connect_lists_seeded_org_namespace() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let seeded = seeded_namespace();
    let namespaces = catalog
        .list_all_namespaces()
        .await
        .expect("list_all_namespaces");
    assert!(
        namespaces.iter().any(|ns| ns == &seeded),
        "seeded org namespace {seeded} not in {namespaces:?}"
    );
}

#[tokio::test]
async fn list_tables_on_populated_namespace() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = seeded_namespace();
    let tables = catalog.list_tables(&ns).await.expect("list_tables");
    assert!(
        !tables.is_empty(),
        "expected tables in {ns} (RW sink populated); got none"
    );
}

#[tokio::test]
async fn load_table_schema_nonempty_and_independent_second_load() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = seeded_namespace();
    let ident = populated_table(&catalog, &ns).await;

    let first = catalog.load_table(&ident).await.expect("first load_table");
    assert!(
        !first
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .is_empty(),
        "current schema of {ident} is empty"
    );
    drop(first);

    let second = catalog
        .load_table(&ident)
        .await
        .expect("second load_table (independent handle)");
    assert!(
        !second
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .is_empty(),
        "second load of {ident} has empty schema"
    );
}

#[tokio::test]
async fn load_table_missing_is_table_not_found() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = seeded_namespace();
    let ident = TableIdent::new(ns, "__stair_p41_missing".to_owned());
    let err = catalog.load_table(&ident).await.expect_err("missing table");
    let display = err.to_string();
    assert!(
        display.contains("this client never creates tables"),
        "TableNotFound must say this client never creates tables: {display}"
    );
    match err {
        IcebergError::TableNotFound { ident: found } => {
            assert!(
                found.contains("__stair_p41_missing"),
                "TableNotFound ident should name the missing table, got {found}"
            );
        }
        other => panic!("expected TableNotFound, got {other:?}"),
    }
}

fn scratch_namespace() -> NamespaceIdent {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let name = format!("stair_p41_scratch_{}_{nanos}", std::process::id());
    parse_namespace(&[&name]).expect("scratch namespace")
}

fn scratch_table_name() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("stair_p43_t_{}_{nanos}", std::process::id())
}

fn scratch_table_creation(name: &str) -> TableCreation {
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "ts", Type::Primitive(PrimitiveType::Timestamptz)).into(),
        ])
        .build()
        .expect("scratch schema");
    TableCreation::builder()
        .name(name.to_owned())
        .schema(schema)
        .build()
}

#[tokio::test]
async fn create_namespace_twice_is_created_then_already_existed() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = scratch_namespace();
    let properties = BTreeMap::new();

    let first = catalog
        .create_namespace(&ns, &properties)
        .await
        .expect("create_namespace");
    assert!(
        matches!(first, NamespaceCreated::Created),
        "first create should be Created, got {first:?}"
    );

    let second = catalog
        .create_namespace(&ns, &properties)
        .await
        .expect("create_namespace again");
    assert!(
        matches!(second, NamespaceCreated::AlreadyExisted),
        "second create should be AlreadyExisted, got {second:?}"
    );

    let cleaned = catalog
        .drop_namespace(&ns)
        .await
        .expect("cleanup drop of scratch");
    assert!(
        matches!(cleaned, NamespaceDropped::Dropped),
        "cleanup should drop the scratch namespace, got {cleaned:?}"
    );
}

#[tokio::test]
async fn set_namespace_properties_is_unsupported() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = scratch_namespace();
    let err = catalog
        .set_namespace_properties(&ns, &BTreeMap::new(), &BTreeSet::new())
        .await
        .expect_err("update_namespace is unsupported");
    assert!(
        matches!(&err, IcebergError::Unsupported { op } if op == "update_namespace"),
        "expected Unsupported {{ op: update_namespace }}, got {err:?}"
    );
    assert_eq!(err.retry_hint(), RetryHint::Permanent);
}

#[tokio::test]
async fn drop_namespace_empty_then_gone_populated_is_permanent() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = scratch_namespace();
    catalog
        .create_namespace(&ns, &BTreeMap::new())
        .await
        .expect("scratch create");

    let dropped = catalog
        .drop_namespace(&ns)
        .await
        .expect("drop empty scratch");
    assert!(
        matches!(dropped, NamespaceDropped::Dropped),
        "empty drop should be Dropped, got {dropped:?}"
    );

    let gone = catalog
        .drop_namespace(&ns)
        .await
        .expect("drop already-gone scratch");
    assert!(
        matches!(gone, NamespaceDropped::AlreadyGone),
        "second drop should be AlreadyGone, got {gone:?}"
    );

    let populated = seeded_namespace();
    let tables = catalog
        .list_tables(&populated)
        .await
        .expect("list_tables on populated namespace");
    assert!(
        !tables.is_empty(),
        "populated drop requires tables in {populated}; got none"
    );
    let err = catalog
        .drop_namespace(&populated)
        .await
        .expect_err("drop of populated namespace must fail");
    assert_eq!(err.retry_hint(), RetryHint::Permanent);
    match err {
        IcebergError::Catalog {
            retry_hint: RetryHint::Permanent,
            ..
        } => {}
        other => panic!("expected Catalog/Permanent, got {other:?}"),
    }
}

#[tokio::test]
async fn create_table_seeded_namespace_created_then_already_existed() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = seeded_namespace();
    let name = scratch_table_name();
    let ident = TableIdent::new(ns.clone(), name.clone());
    let creation = scratch_table_creation(&name);

    let first = catalog
        .create_table(&ns, creation)
        .await
        .expect("create_table into seeded namespace");
    assert!(
        matches!(first, TableCreated::Created),
        "first create should be Created, got {first:?}"
    );

    let second = catalog
        .create_table(&ns, scratch_table_creation(&name))
        .await
        .expect("create_table again");
    assert!(
        matches!(second, TableCreated::AlreadyExisted),
        "second create should be AlreadyExisted, got {second:?}"
    );
    assert!(
        catalog.table_exists(&ident).await.expect("table_exists"),
        "created table {ident} should exist"
    );
}

#[tokio::test]
async fn create_table_missing_namespace_is_err_and_namespace_stays_absent() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = scratch_namespace();
    let before = catalog
        .list_all_namespaces()
        .await
        .expect("list_all_namespaces before");
    assert!(
        !before.iter().any(|found| found == &ns),
        "scratch namespace {ns} must not exist before create_table"
    );

    let err = catalog
        .create_table(&ns, scratch_table_creation("orphan"))
        .await
        .expect_err("create_table into a missing namespace");
    match err {
        IcebergError::NamespaceNotFound { .. } => {}
        other => panic!("expected NamespaceNotFound, got {other:?}"),
    }

    let after = catalog
        .list_all_namespaces()
        .await
        .expect("list_all_namespaces after");
    assert!(
        !after.iter().any(|found| found == &ns),
        "create_table must not invent namespace {ns}; still in {after:?}"
    );
}

#[tokio::test]
async fn add_columns_optional_moves_schema_id_and_second_add_is_ok() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = seeded_namespace();
    let name = scratch_table_name();
    let ident = TableIdent::new(ns.clone(), name.clone());
    catalog
        .create_table(&ns, scratch_table_creation(&name))
        .await
        .expect("scratch table");

    let before = catalog.load_table(&ident).await.expect("load before add");
    let before_schema_id = before.metadata().current_schema_id();
    drop(before);

    let extra = AddColumn::optional("extra", Type::Primitive(PrimitiveType::String));
    let added = catalog
        .add_columns(&ident, vec![extra])
        .await
        .expect("add_columns");
    assert!(
        added
            .metadata()
            .current_schema()
            .field_by_name("extra")
            .is_some(),
        "added column extra missing from {ident}"
    );
    let after_schema_id = added.metadata().current_schema_id();
    assert_ne!(
        after_schema_id, before_schema_id,
        "schema id should move after add_columns"
    );
    drop(added);

    let loaded = catalog.load_table(&ident).await.expect("load after add");
    assert!(
        loaded
            .metadata()
            .current_schema()
            .field_by_name("extra")
            .is_some(),
        "load_table should show extra on {ident}"
    );
    drop(loaded);

    let again = catalog
        .add_columns(
            &ident,
            vec![AddColumn::optional(
                "extra",
                Type::Primitive(PrimitiveType::String),
            )],
        )
        .await
        .expect("second identical add_columns is not an error");
    assert!(
        again
            .metadata()
            .current_schema()
            .field_by_name("extra")
            .is_some(),
        "second add_columns should still show extra"
    );
}

#[tokio::test]
async fn set_table_properties_sets_then_removes_a_key() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = seeded_namespace();
    let name = scratch_table_name();
    let ident = TableIdent::new(ns.clone(), name.clone());
    catalog
        .create_table(&ns, scratch_table_creation(&name))
        .await
        .expect("scratch table");

    let key = "stair.p43.test";
    let mut updates = BTreeMap::new();
    updates.insert(key.to_owned(), "one".to_owned());
    catalog
        .set_table_properties(&ident, updates, BTreeSet::new())
        .await
        .expect("set property");

    let set = catalog.load_table(&ident).await.expect("load after set");
    assert_eq!(
        set.metadata().properties().get(key).map(String::as_str),
        Some("one"),
        "property {key} should be set"
    );
    drop(set);

    let mut removals = BTreeSet::new();
    removals.insert(key.to_owned());
    catalog
        .set_table_properties(&ident, BTreeMap::new(), removals)
        .await
        .expect("remove property");

    let removed = catalog.load_table(&ident).await.expect("load after remove");
    assert!(
        !removed.metadata().properties().contains_key(key),
        "property {key} should be gone, got {:?}",
        removed.metadata().properties()
    );
}

#[tokio::test]
async fn select_pin_current_is_known_snapshot_and_commits_nothing() {
    let Some(catalog) = connect_or_skip().await else {
        return;
    };
    let ns = seeded_namespace();
    let ident = populated_table(&catalog, &ns).await;
    let table = catalog.load_table(&ident).await.expect("load populated");
    let before_count = table.metadata().snapshots().len();
    let before_current = table.metadata().current_snapshot_id();
    assert!(
        before_current.is_some(),
        "populated table {ident} has no current snapshot"
    );

    let pin = select_pin(&table, PinPolicy::Current)
        .await
        .expect("select_pin Current");
    let pin = pin.unwrap_or_else(|| panic!("expected Some pin for populated {ident}"));
    assert!(
        table.metadata().snapshot_by_id(pin.snapshot_id).is_some(),
        "pin {} is not a snapshot of {ident}",
        pin.snapshot_id
    );
    assert_eq!(
        pin.snapshot_id,
        before_current.expect("current snapshot id"),
        "Current must pin the current snapshot"
    );
    assert_eq!(
        table.metadata().snapshots().len(),
        before_count,
        "select_pin must not add snapshots on the loaded table"
    );
    assert_eq!(
        table.metadata().current_snapshot_id(),
        before_current,
        "select_pin must not move current snapshot on the loaded table"
    );
    drop(table);

    let after = catalog
        .load_table(&ident)
        .await
        .expect("reload after select_pin");
    assert_eq!(
        after.metadata().snapshots().len(),
        before_count,
        "select_pin must not commit a snapshot"
    );
    assert_eq!(
        after.metadata().current_snapshot_id(),
        before_current,
        "select_pin must not commit a current-snapshot change"
    );
}
