// SPDX-License-Identifier: Apache-2.0
//! `declare_tables` (spec D-CT58, program § 2.11): the org document's `tables`
//! section becomes published Stair Tables through three fenced steps per
//! entry. Nothing here touches the authority workflow; the writer owns the rows.

use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroU32};

use serde_json::Value;
use stair_bridge::provision::{IndexDdl, IndexValue};
use stair_catalog::{
    Alter, ColdProjection, ColumnDecl, ColumnId, ColumnLabel, DeclaredSchema, Define,
    DerivationOrigin, DerivationRoute, FrozenColumn, FrozenSchema, InitialSchema, LakeIsolation,
    LakeProducer, LrKind, OrgId, Physical, Publish, ReserveTable, RowClass, SchemaVersion,
    StairTable, Step, StoreError, TableCatalog, TableDefinitionBody, TableId,
    TableKind as BodyKind, TableLookup, TableMeta, TablePlacement, TableReadError, TableSelection,
    TableWriter, TemporalSchemaRef, TopicName,
};
use stair_org::names::SchemaLabel;
use stair_org::{IndexEntry, TableEntry, TableEntryKind, TableWrite};

use crate::names::storage::{lake_stream, operational_relation};
use crate::names::{
    LabelKey, TableEntryDecl, decode_tables, label_slot, table_definition_body, table_entry_key,
};
use crate::provision::{DeclaredKind, DeclaredTable};
use stair_bridge::{LakeKafkaProfile, LakeLogKind};

/// `MAX_RECORD_BYTES` plus framing (spec D-CT59).
pub(crate) const LAKE_MAX_MESSAGE_BYTES: i32 = 524_288 + 65_536;

/// Deployment values read once at boot (`STAIR_LAKE_PARTITIONS`, default 6;
/// always 1 on a `pg` deployment).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LakeTopicConfig {
    /// Partitions of every Lake table's stream.
    pub partitions: NonZeroU16,
    /// Lake topic durability profile, read once at boot (PD-RW33). Never serialized.
    pub kafka_profile: LakeKafkaProfile,
    /// Deployment log backend, read once at boot (PD3). Never serialized.
    pub log: LakeLogKind,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum DeclareError {
    #[error("document refused: {0}")]
    Refused(String),
    #[error("table `{name}` changed after it was declared: {why}")]
    Changed { name: String, why: String },
    #[error("label `{name}` belongs to retired `{}`. Use a new label or purge it.", .table_id.0)]
    Retired { name: String, table_id: TableId },
    #[error("catalog owner fenced")]
    Fenced,
    #[error("catalog write failed: {0}")]
    Store(StoreError),
    #[error("declared table unreadable: {0}")]
    Read(TableReadError),
    #[error("declare defect: {0}")]
    Defect(&'static str),
}

impl From<StoreError> for DeclareError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Fenced => Self::Fenced,
            other => Self::Store(other),
        }
    }
}

/// Declares every `tables` entry of `document`, in label order, and returns one
/// [`DeclaredTable`] each. An unchanged entry writes nothing and returns its row.
///
/// `resolved` is the `tables` of the resolved document, which gives each synced table its full
/// column list (P12.48 PD5). `document` is the authored text, whose labels are checked here.
pub(crate) async fn declare_tables(
    writer: &TableWriter,
    catalog: &dyn TableCatalog,
    org: &OrgId,
    document: &[u8],
    resolved: &BTreeMap<String, TableEntry>,
    config: &LakeTopicConfig,
) -> Result<Vec<DeclaredTable>, DeclareError> {
    let text = std::str::from_utf8(document)
        .map_err(|_| DeclareError::Refused("document is not UTF-8".to_owned()))?;
    let mut tables = decode_tables(org.as_str(), text)
        .map_err(|error| DeclareError::Refused(error.to_string()))?;
    for table in &mut tables {
        // The label is folded; `resolved` has it as written.
        let entry = resolved
            .iter()
            .find(|(written, _)| written.eq_ignore_ascii_case(table.name.as_str()));
        if let Some((_, entry)) = entry {
            table.entry.columns.clone_from(&entry.columns);
        }
    }
    let mut declared = Vec::with_capacity(tables.len());
    for table in &tables {
        declared.push(declare_one(writer, catalog, org, table, config).await?);
    }
    Ok(declared)
}

async fn declare_one(
    writer: &TableWriter,
    catalog: &dyn TableCatalog,
    org: &OrgId,
    table: &TableEntryDecl,
    config: &LakeTopicConfig,
) -> Result<DeclaredTable, DeclareError> {
    let lr = match writer.reserve(reserve_request(org, table)).await? {
        Step::Written(lr) | Step::Same(lr) => lr,
        Step::Conflict => return Err(changed(table, KEY_CHANGED)),
        Step::Retired(table_id) => {
            return Err(DeclareError::Retired {
                name: table.name.as_str().to_owned(),
                table_id,
            });
        }
    };
    if writer.define(define_request(org, lr, table)?).await? == Step::Conflict {
        return Err(changed(table, KEY_CHANGED));
    }
    let publish = Publish {
        org: org.clone(),
        lr,
    };
    if writer.publish(publish).await? == Step::Conflict {
        return Err(DeclareError::Defect("publish conflict"));
    }
    let TableLookup::Published(found) = published(catalog, org, lr).await? else {
        return Err(DeclareError::Defect("declared table is not published"));
    };
    if let Some(Ok(schema)) = &found.schema
        && check_partition(&table.entry, &found.body, schema).is_err()
    {
        return Err(changed(
            table,
            "the partition column cannot change after creation",
        ));
    }
    let Some(next) = additive_revision(table, &found, lr)? else {
        return declared_table(table, found, config);
    };
    let alter = Alter {
        org: org.clone(),
        lr,
        base: found.version,
        declared: declared_schema(&table.entry).encode(),
        schema: next,
    };
    writer.alter(alter).await?;
    match published(catalog, org, lr).await? {
        TableLookup::Published(found) => declared_table(table, found, config),
        _ => Err(DeclareError::Defect("declared table is not published")),
    }
}

async fn published(
    catalog: &dyn TableCatalog,
    org: &OrgId,
    lr: TableId,
) -> Result<TableLookup, DeclareError> {
    catalog
        .table(org, lr, TableSelection::Published)
        .await
        .map_err(DeclareError::Read)
}

const KEY_CHANGED: &str =
    "kind, write mode or key differs from the declared table. Retire it, then declare it again";

fn changed(table: &TableEntryDecl, why: impl Into<String>) -> DeclareError {
    DeclareError::Changed {
        name: table.name.as_str().to_owned(),
        why: why.into(),
    }
}

/// D-RW28: the next revision when `entry` only appends nullable columns to the
/// stored schema, `None` when it equals it, `Changed` for any other difference.
fn additive_revision(
    table: &TableEntryDecl,
    found: &StairTable,
    lr: TableId,
) -> Result<Option<FrozenSchema>, DeclareError> {
    let changed = |why: &str| changed(table, why);
    let stored = found
        .schema
        .as_ref()
        .and_then(|schema| schema.as_ref().ok())
        .ok_or(DeclareError::Defect("declared table has no schema"))?;
    let mut live: Vec<&FrozenColumn> = stored
        .columns
        .iter()
        .filter(|column| column.position.is_some())
        .collect();
    live.sort_by_key(|column| column.position);
    let columns = &table.entry.columns;
    if columns.len() < live.len() {
        return Err(changed(
            "columns were removed. Only appending columns is allowed",
        ));
    }
    let moved = live.iter().zip(columns).find(|(have, want)| {
        have.name.0 != want.name
            || have.ty != crate::column_types::frozen(want.ty)
            || have.nullable != want.nullable
    });
    if let Some((have, want)) = moved {
        return Err(changed(&format!(
            "column `{}` does not match the declared `{}`. Existing columns keep their order, type and nullability; new columns go at the end",
            want.name, have.name.0
        )));
    }
    let appended = &columns[live.len()..];
    if let Some(column) = appended.iter().find(|column| !column.nullable) {
        return Err(changed(&format!(
            "new column `{}` must be nullable",
            column.name
        )));
    }
    if appended.is_empty() {
        return Ok(None);
    }
    let version = stored
        .schema_version
        .0
        .checked_add(1)
        .ok_or(DeclareError::Defect("schema version"))?;
    let version = SchemaVersion(version);
    let mut next = stored.clone();
    next.schema_version = version;
    next.base_schema_version = Some(stored.schema_version);
    next.origin = DerivationOrigin {
        route: DerivationRoute::Declared,
        engine: None,
        evidence: None,
        inputs: Vec::new(),
        temporal: Some(TemporalSchemaRef::Previous {
            schema_version: stored.schema_version,
        }),
    };
    let mut id = stored.max_column_id.0;
    let mut position = u16::try_from(live.len()).map_err(|_| changed("too many columns"))?;
    for column in appended {
        id += 1;
        position = position
            .checked_add(1)
            .ok_or_else(|| changed("too many columns"))?;
        next.columns.push(FrozenColumn {
            id: ColumnId(id),
            name: ColumnLabel(column.name.clone()),
            ty: crate::column_types::frozen(column.ty),
            nullable: true,
            parse_presence: None,
            position: Some(position),
            added_in: version,
            dropped_in: None,
            retyped_from: None,
            type_history: Vec::new(),
            cold: ColdProjection::Mapped,
        });
    }
    next.max_column_id = ColumnId(id);
    next.table_id = lr;
    Ok(Some(next))
}

fn reserve_request(org: &OrgId, table: &TableEntryDecl) -> ReserveTable {
    ReserveTable {
        org: org.clone(),
        slot: label_slot(&LabelKey::relation(&SchemaLabel::public(), &table.name)),
        kind: LrKind::Table,
        key: table_entry_key(&table.entry),
    }
}

/// T1 input. The body names the stream or relation after `lr`, which T0 minted.
fn define_request(
    org: &OrgId,
    lr: TableId,
    table: &TableEntryDecl,
) -> Result<Define, DeclareError> {
    let entry = &table.entry;
    let body = match entry.kind {
        TableEntryKind::Lake => table_definition_body(
            BodyKind::Lake,
            Some(LakeProducer::Unspecified),
            Some(LakeIsolation::Snapshot),
            false,
            Physical::Stream(lake_stream(org, lr).to_string()),
            partition_id(entry),
        ),
        TableEntryKind::Operational => table_definition_body(
            BodyKind::Operational,
            None,
            None,
            false,
            Physical::Relation(operational_relation(lr)),
            None,
        ),
    };
    let declared = declared_schema(entry);
    Ok(Define {
        org: org.clone(),
        lr,
        body,
        refs: Vec::new(),
        declared: declared.encode(),
        schema: frozen_schema(lr, entry)?,
    })
}

/// The `ColumnId` of the entry's partition column in revision 1: ids follow the declared
/// order from 1 (see [`frozen_schema`]).
fn partition_id(entry: &TableEntry) -> Option<u32> {
    let name = entry.partition.as_ref()?;
    let at = entry
        .columns
        .iter()
        .position(|column| column.name == *name)?;
    u32::try_from(at + 1).ok()
}

/// P12.37 PD8: a table's partition column is fixed when it is created. The document's
/// partition column, found in the stored schema by name, must be the column id the stored
/// body holds. Comparing ids lets a renamed column pass; naming another column, dropping the
/// partition or adding one to an old table is a change.
fn check_partition(
    entry: &TableEntry,
    stored: &TableDefinitionBody,
    schema: &FrozenSchema,
) -> Result<(), ()> {
    let wanted = match &entry.partition {
        None => None,
        Some(name) => Some(
            schema
                .columns
                .iter()
                .find(|column| column.position.is_some() && column.name.0 == *name)
                .map(|column| column.id.0)
                .ok_or(())?,
        ),
    };
    if wanted == stored.partition {
        Ok(())
    } else {
        Err(())
    }
}

fn declared_schema(entry: &TableEntry) -> DeclaredSchema {
    DeclaredSchema {
        columns: entry
            .columns
            .iter()
            .map(|column| ColumnDecl {
                name: ColumnLabel(column.name.clone()),
                ty: crate::column_types::frozen(column.ty),
                nullable: column.nullable,
            })
            .collect(),
    }
}

/// Revision 1: column ids follow the declared order from 1.
fn frozen_schema(lr: TableId, entry: &TableEntry) -> Result<FrozenSchema, DeclareError> {
    let count = u16::try_from(entry.columns.len())
        .map_err(|_| DeclareError::Refused("more than 65535 columns".to_owned()))?;
    let one = SchemaVersion(NonZeroU32::MIN);
    let ids: Vec<ColumnId> = (1_u32..).map(ColumnId).take(entry.columns.len()).collect();
    let columns = ids
        .iter()
        .zip(&entry.columns)
        .map(|(id, column)| FrozenColumn {
            id: *id,
            name: ColumnLabel(column.name.clone()),
            ty: crate::column_types::frozen(column.ty),
            nullable: column.nullable,
            parse_presence: None,
            position: u16::try_from(id.0).ok(),
            added_in: one,
            dropped_in: None,
            retyped_from: None,
            type_history: Vec::new(),
            cold: ColdProjection::Mapped,
        })
        .collect();
    let key = entry
        .key
        .iter()
        .map(|name| {
            let at = entry.columns.iter().position(|column| column.name == *name);
            at.map(|at| ids[at])
                .ok_or(DeclareError::Defect("key column is not declared"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(FrozenSchema {
        table_id: lr,
        schema_version: one,
        base_schema_version: None,
        max_column_id: ColumnId(u32::from(count)),
        columns,
        table: TableMeta {
            class: match entry.effective_write() {
                TableWrite::Upsert => RowClass::Keyed,
                TableWrite::AppendOnly => RowClass::Append,
            },
            placement: TablePlacement::HotOnly,
            upsert: key.clone(),
            key,
            record_id_inputs: Vec::new(),
            time_column: None,
            partition: None,
        },
        origin: DerivationOrigin {
            route: DerivationRoute::Declared,
            engine: None,
            evidence: None,
            inputs: Vec::new(),
            temporal: Some(TemporalSchemaRef::InitialEmpty {
                initial: InitialSchema::Declared {
                    definition_version: stair_catalog::DefinitionVersion(NonZeroU32::MIN),
                },
            }),
        },
    })
}

/// The reply row, taken from what the catalog stored (the stream name is read, not rebuilt).
fn declared_table(
    table: &TableEntryDecl,
    found: StairTable,
    config: &LakeTopicConfig,
) -> Result<DeclaredTable, DeclareError> {
    let schema = found
        .schema
        .and_then(Result::ok)
        .ok_or(DeclareError::Defect("declared table has no schema"))?;
    let partition = found.body.partition;
    let kind = match (table.entry.kind, found.body.physical) {
        (TableEntryKind::Operational, Some(Physical::Relation(relation))) => {
            DeclaredKind::Operational {
                schema,
                relation,
                synced: None,
            }
        }
        (TableEntryKind::Lake, Some(Physical::Stream(stream))) => DeclaredKind::Lake {
            stream: TopicName::new(stream),
            schema,
            partitions: config.partitions,
            max_message_bytes: LAKE_MAX_MESSAGE_BYTES,
            log: config.log,
            partition,
        },
        (TableEntryKind::Operational, _) => {
            return Err(DeclareError::Defect("operational table has no relation"));
        }
        (TableEntryKind::Lake, _) => return Err(DeclareError::Defect("lake table has no stream")),
    };
    Ok(DeclaredTable {
        name: table.name.as_str().to_owned(),
        table_id: found.identity.table_id,
        definition_version: i64::from(found.definition.version.0.get()),
        kind,
        indexes: table
            .entry
            .indexes
            .iter()
            .map(index_ddl)
            .collect::<Result<_, _>>()?,
        dataset: table.entry.dataset_or_default(),
        old_spelling: table.entry.schema.is_some(),
    })
}

/// `stair-org` already refused any `where` value but a string, integer or boolean.
fn index_ddl(entry: &IndexEntry) -> Result<IndexDdl, DeclareError> {
    let predicate = entry
        .r#where
        .iter()
        .map(|(column, value)| {
            let value = match value {
                Value::String(text) => IndexValue::Text(text.clone()),
                Value::Bool(flag) => IndexValue::Boolean(*flag),
                Value::Number(number) => IndexValue::Integer(
                    number
                        .as_i64()
                        .ok_or(DeclareError::Defect("index value is not an integer"))?,
                ),
                _ => return Err(DeclareError::Defect("index value is not a scalar")),
            };
            Ok((column.clone(), value))
        })
        .collect::<Result<_, _>>()?;
    Ok(IndexDdl {
        columns: entry.columns.clone(),
        predicate,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::time::Duration;

    use serde_json::{Value, json};
    use sqlx::{Connection, SqliteConnection};
    use stair_catalog::{CatalogStoreBackend, CatalogUrl, SqlJobSpecStore, StoreOptions};

    use super::*;

    const ORG: &str = "acme";

    struct TempDb(PathBuf);

    impl TempDb {
        fn new(tag: &str) -> Self {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos();
            Self(std::env::temp_dir().join(format!(
                "stair_controller_declare_{tag}_{}_{nanos}.db",
                std::process::id()
            )))
        }

        fn url(&self) -> String {
            format!("sqlite://{}", self.0.display())
        }

        async fn connect(&self) -> SqlJobSpecStore {
            let backend = CatalogStoreBackend::Sql {
                url: CatalogUrl::parse(&self.url()).expect("sqlite url"),
            };
            let options = StoreOptions {
                sqlite_busy_timeout: Duration::from_secs(30),
                ..StoreOptions::default()
            };
            SqlJobSpecStore::connect_with(backend, options)
                .await
                .expect("connect sqlite store")
        }

        async fn count(&self, table: &str) -> i64 {
            let mut raw = SqliteConnection::connect(&self.url()).await.expect("raw");
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
                .fetch_one(&mut raw)
                .await
                .expect("count")
        }
    }

    impl Drop for TempDb {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
            }
        }
    }

    fn config() -> LakeTopicConfig {
        LakeTopicConfig {
            partitions: NonZeroU16::new(12).expect("non-zero"),
            kafka_profile: LakeKafkaProfile::Standard,
            log: LakeLogKind::Kafka,
        }
    }

    fn orders() -> Value {
        json!({
            "kind": "lake",
            "write": "append_only",
            "columns": [
                {"name": "order_id", "type": "bigint", "nullable": false},
                {"name": "total", "type": "double precision"}
            ]
        })
    }

    fn ledger() -> Value {
        json!({
            "kind": "operational",
            "key": ["id"],
            "columns": [
                {"name": "id", "type": "bigint", "nullable": false},
                {"name": "note", "type": "varchar"}
            ]
        })
    }

    fn document(orders: Value) -> Vec<u8> {
        json!({
            "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
            "tables": {"orders": orders, "ledger": ledger()}
        })
        .to_string()
        .into_bytes()
    }

    async fn declare(
        store: &SqlJobSpecStore,
        document: &[u8],
    ) -> Result<Vec<DeclaredTable>, DeclareError> {
        let resolved = std::str::from_utf8(document)
            .ok()
            .and_then(|text| stair_org::OrgDocument::parse_authored(text).ok())
            .map(|parsed| parsed.tables)
            .unwrap_or_default();
        declare_tables(
            &TableWriter::of(store),
            store,
            &OrgId::new(ORG),
            document,
            &resolved,
            &config(),
        )
        .await
    }

    fn entry_decl(document: &[u8], name: &str) -> TableEntryDecl {
        decode_tables(ORG, std::str::from_utf8(document).expect("utf8"))
            .expect("decode")
            .into_iter()
            .find(|table| table.name.as_str() == name)
            .expect("entry")
    }

    #[tokio::test]
    async fn each_entry_is_declared_with_a_stream_or_relation_named_after_its_lr() {
        let db = TempDb::new("each");
        let store = db.connect().await;

        let declared = declare(&store, &document(orders())).await.expect("declare");

        let names: Vec<_> = declared.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, ["ledger", "orders"]);
        let [ledger, orders] = declared.as_slice() else {
            panic!("two tables");
        };
        assert_ne!(ledger.table_id, orders.table_id);
        assert_eq!(orders.definition_version, 1);
        let DeclaredKind::Lake {
            stream,
            schema,
            partitions,
            max_message_bytes,
            log,
            ..
        } = &orders.kind
        else {
            panic!("orders is a Lake table");
        };
        assert_eq!(stream, &lake_stream(&OrgId::new(ORG), orders.table_id));
        assert_eq!(partitions.get(), 12);
        assert_eq!(*max_message_bytes, 589_824);
        assert_eq!(*log, LakeLogKind::Kafka);
        assert_eq!(schema.columns.len(), 2);
        assert_eq!(schema.origin.route, DerivationRoute::Declared);
        assert_eq!(schema.table.class, RowClass::Append);
        assert!(schema.table.key.is_empty());
        let DeclaredKind::Operational {
            schema, relation, ..
        } = &ledger.kind
        else {
            panic!("ledger is an Operational table");
        };
        assert_eq!(*relation, operational_relation(ledger.table_id));
        assert_eq!(schema.table.key, [ColumnId(1)]);
        let TableLookup::Published(stored) = store
            .table(&OrgId::new(ORG), ledger.table_id, TableSelection::Published)
            .await
            .expect("read")
        else {
            panic!("ledger is published");
        };
        assert_eq!(
            stored.body.physical,
            Some(Physical::Relation(operational_relation(ledger.table_id)))
        );
    }

    // V69 (was V22)
    #[tokio::test]
    async fn dataset_rows_hold_every_document_table_and_no_output() {
        use crate::provision::OrgPlan;
        use crate::provision::steps::install_plan;
        let db = TempDb::new("authz-datasets");
        let store = db.connect().await;
        let mut sales = orders();
        sales["dataset"] = json!("sales");
        let mut legacy = orders();
        legacy["schema"] = json!("hr");
        let document = json!({
            "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
            "tables": {"orders": sales, "audit_log": ledger(), "legacy": legacy}
        })
        .to_string()
        .into_bytes();

        let declared = declare(&store, &document).await.expect("declare");

        let [audit_log, legacy, orders] = declared.as_slice() else {
            panic!("three tables");
        };
        let rows: Vec<_> = declared
            .iter()
            .map(|t| (t.name.as_str(), t.dataset.as_str(), t.old_spelling))
            .collect();
        assert_eq!(
            rows,
            [
                ("audit_log", "default", false),
                ("legacy", "hr", true),
                ("orders", "sales", false),
            ]
        );
        let output = [9; 16];
        let plan = OrgPlan {
            org: OrgId::new(ORG),
            tables: declared.clone(),
            cdc: None,
            egress: false,
            outputs: vec![output],
            first_admin: None,
            output_grant: None,
        };
        let roles = stair_bridge::provision::OrgRoles {
            owner: "owner".to_owned(),
            writer: "writer".to_owned(),
            table_api: "api".to_owned(),
        };
        let install = install_plan(&plan, &roles);
        assert_eq!(
            install.table_datasets,
            [
                (*audit_log.table_id.0.as_bytes(), "default".to_owned()),
                (*legacy.table_id.0.as_bytes(), "hr".to_owned()),
                (*orders.table_id.0.as_bytes(), "sales".to_owned()),
            ]
        );
        assert_eq!(install.outputs, [output]);
    }

    #[tokio::test]
    async fn operational_indexes_ride_the_declared_table_and_stay_across_a_reapply() {
        let db = TempDb::new("indexes");
        let store = db.connect().await;
        let mut indexed = ledger();
        indexed["columns"] = json!([
            {"name": "id", "type": "bigint", "nullable": false},
            {"name": "open", "type": "boolean"},
            {"name": "status", "type": "text"},
            {"name": "n", "type": "integer"}
        ]);
        indexed["indexes"] = json!([
            {"columns": ["id"]},
            {"columns": ["id", "n"], "where": {"open": true, "status": "received", "n": 3}}
        ]);
        let document = |ledger: &Value| {
            json!({
                "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
                "tables": {"orders": orders(), "ledger": ledger}
            })
            .to_string()
            .into_bytes()
        };

        let first = declare(&store, &document(&indexed)).await.expect("first");
        let again = declare(&store, &document(&indexed)).await.expect("again");

        let [ledger, orders] = first.as_slice() else {
            panic!("two tables");
        };
        assert_eq!(again, first);
        assert!(orders.indexes.is_empty());
        let expected = [
            IndexDdl {
                columns: vec!["id".to_owned()],
                predicate: BTreeMap::new(),
            },
            IndexDdl {
                columns: vec!["id".to_owned(), "n".to_owned()],
                predicate: BTreeMap::from([
                    ("n".to_owned(), IndexValue::Integer(3)),
                    ("open".to_owned(), IndexValue::Boolean(true)),
                    ("status".to_owned(), IndexValue::Text("received".to_owned())),
                ]),
            },
        ];
        assert_eq!(ledger.indexes, expected);
    }

    #[tokio::test]
    async fn an_unchanged_document_returns_the_same_tables_and_writes_nothing() {
        let db = TempDb::new("again");
        let store = db.connect().await;
        let first = declare(&store, &document(orders())).await.expect("first");
        let rows = (db.count("attempt").await, db.count("table_version").await);

        let second = declare(&store, &document(orders())).await.expect("second");

        assert_eq!(second, first);
        assert_eq!(
            rows,
            (db.count("attempt").await, db.count("table_version").await)
        );
    }

    #[tokio::test]
    async fn a_run_stopped_after_t0_or_t1_is_finished_with_one_row_per_table() {
        let db = TempDb::new("resume");
        let store = db.connect().await;
        let writer = TableWriter::of(&store);
        let org = OrgId::new(ORG);
        let bytes = document(orders());
        let ledger = entry_decl(&bytes, "ledger");
        let orders = entry_decl(&bytes, "orders");
        writer
            .reserve(reserve_request(&org, &ledger))
            .await
            .expect("T0 only");
        let Step::Written(lr) = writer
            .reserve(reserve_request(&org, &orders))
            .await
            .expect("T0")
        else {
            panic!("fresh label");
        };
        writer
            .define(define_request(&org, lr, &orders).expect("body"))
            .await
            .expect("T1");

        let declared = declare(&store, &bytes).await.expect("finish");

        assert_eq!(declared.len(), 2);
        assert_eq!(declared[1].table_id, lr);
        for table in ["stair_table", "attempt", "table_version"] {
            assert_eq!(db.count(table).await, 2, "{table}");
        }
        assert_eq!(db.count("definition_version").await, 2);
    }

    #[tokio::test]
    async fn a_changed_entry_is_changed_and_names_the_table() {
        let db = TempDb::new("changed");
        let store = db.connect().await;
        declare(&store, &document(orders())).await.expect("first");
        let mut other = orders();
        other["columns"][1]["type"] = json!("text");

        let error = declare(&store, &document(other))
            .await
            .expect_err("changed");

        assert!(
            matches!(error, DeclareError::Changed { ref name, .. } if name == "orders"),
            "{error}"
        );
    }

    fn with_column(mut entry: Value, column: Value) -> Value {
        entry["columns"]
            .as_array_mut()
            .expect("columns")
            .push(column);
        entry
    }

    #[tokio::test]
    async fn an_appended_nullable_column_is_a_new_schema_revision_of_the_same_table() {
        let db = TempDb::new("additive");
        let store = db.connect().await;
        let first = declare(&store, &document(orders())).await.expect("first");
        let wider = with_column(orders(), json!({"name": "note", "type": "text"}));

        let second = declare(&store, &document(wider.clone()))
            .await
            .expect("additive");
        let again = declare(&store, &document(wider)).await.expect("repeat");

        let before = first.iter().find(|t| t.name == "orders").expect("orders");
        let after = second.iter().find(|t| t.name == "orders").expect("orders");
        assert_eq!(after.table_id, before.table_id);
        assert_eq!(after.definition_version, 2);
        let DeclaredKind::Lake { schema, .. } = &after.kind else {
            panic!("lake");
        };
        assert_eq!(schema.schema_version.0.get(), 2);
        assert_eq!(schema.base_schema_version.map(|v| v.0.get()), Some(1));
        assert_eq!(schema.max_column_id, ColumnId(3));
        let note = schema.columns.last().expect("note");
        assert_eq!(
            (note.name.0.as_str(), note.position, note.added_in.0.get()),
            ("note", Some(3), 2)
        );
        assert_eq!(again, second);
        assert_eq!(db.count("definition_version").await, 3);
        assert_eq!(db.count("schema_revision").await, 3);
    }

    #[tokio::test]
    async fn an_appended_not_null_column_is_changed() {
        let db = TempDb::new("additive_not_null");
        let store = db.connect().await;
        declare(&store, &document(orders())).await.expect("first");
        let wider = with_column(
            orders(),
            json!({"name": "note", "type": "text", "nullable": false}),
        );

        let error = declare(&store, &document(wider))
            .await
            .expect_err("changed");

        assert!(matches!(error, DeclareError::Changed { ref name, .. } if name == "orders"));
        assert_eq!(db.count("schema_revision").await, 2);
    }

    #[tokio::test]
    async fn a_removed_or_changed_key_is_changed() {
        let db = TempDb::new("additive_other");
        let store = db.connect().await;
        // A key only exists on an Operational table: a Lake table is append-only (D-IC1).
        let mut keyed = orders();
        keyed["kind"] = json!("operational");
        keyed.as_object_mut().expect("object").remove("write");
        keyed["key"] = json!(["order_id"]);
        declare(&store, &document(keyed.clone()))
            .await
            .expect("first");
        let mut fewer = keyed.clone();
        fewer["columns"].as_array_mut().expect("columns").pop();
        let mut rekeyed = keyed;
        rekeyed["key"] = json!(["order_id", "total"]);
        rekeyed["columns"][1]["nullable"] = json!(false);

        for entry in [fewer, rekeyed] {
            let error = declare(&store, &document(entry))
                .await
                .expect_err("changed");
            assert!(
                matches!(error, DeclareError::Changed { ref name, .. } if name == "orders"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn a_names_refusal_is_refused_before_any_write() {
        let db = TempDb::new("refused");
        let store = db.connect().await;
        let bytes = json!({
            "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
            "tables": {"bad name": orders()}
        })
        .to_string()
        .into_bytes();

        let error = declare(&store, &bytes).await.expect_err("refused");

        assert!(matches!(error, DeclareError::Refused(_)), "{error}");
        assert_eq!(db.count("attempt").await, 0);
    }

    #[tokio::test]
    async fn a_fenced_writer_is_fenced() {
        let db = TempDb::new("fenced");
        let stale = db.connect().await;
        let _new = db.connect().await;

        let error = declare(&stale, &document(orders()))
            .await
            .expect_err("fenced");

        assert!(matches!(error, DeclareError::Fenced), "{error}");
        assert_eq!(db.count("attempt").await, 0);
    }

    // ---- P12.37 PD8: the partition column is fixed against the stored body ----

    fn entry(partition: Option<&str>) -> TableEntry {
        let mut entry = json!({
            "kind": "lake",
            "write": "append_only",
            "columns": [
                {"name": "id", "type": "bigint"},
                {"name": "n", "type": "integer"},
                {"name": "ts", "type": "timestamptz"}
            ]
        });
        if let Some(name) = partition {
            entry["partition"] = json!(name);
        }
        serde_json::from_value(entry).expect("entry")
    }

    fn stored(partition: Option<u32>) -> TableDefinitionBody {
        let bytes = table_definition_body(
            BodyKind::Lake,
            Some(LakeProducer::Unspecified),
            Some(LakeIsolation::Snapshot),
            false,
            Physical::Stream("s".to_owned()),
            partition,
        );
        TableDefinitionBody::decode(&bytes).expect("body")
    }

    #[test]
    fn keyless_operational_ddl_has_an_empty_key_and_keyed_names_its_columns() {
        use stair_org::TableEntry;
        let entry = |key: serde_json::Value| -> TableEntry {
            serde_json::from_value(serde_json::json!({
                "kind": "operational", "key": key,
                "columns": [{"name": "id", "type": "bigint", "nullable": false}]
            }))
            .expect("entry")
        };
        let ddl = |entry: &TableEntry| {
            let schema = frozen_schema(TableId(uuid::Uuid::from_u128(1)), entry).expect("schema");
            crate::provision::steps::operational_ddl(&schema).expect("ddl")
        };

        let (columns, keyless) = ddl(&entry(serde_json::json!([])));
        let (_, keyed) = ddl(&entry(serde_json::json!(["id"])));

        assert_eq!(columns.len(), 1);
        assert!(keyless.is_empty());
        assert_eq!(keyed, [stair_bridge::ColumnName::new("id")]);
    }

    fn schema_of(entry: &TableEntry) -> FrozenSchema {
        frozen_schema(TableId(uuid::Uuid::from_u128(1)), entry).expect("schema")
    }

    #[test]
    fn lake_admit_the_partition_is_the_column_id_of_the_declared_column() {
        assert_eq!(partition_id(&entry(Some("ts"))), Some(3));
        assert_eq!(partition_id(&entry(None)), None);
    }

    #[test]
    fn lake_admit_an_unchanged_document_passes_and_another_column_fails() {
        let entry_ts = entry(Some("ts"));
        let schema = schema_of(&entry_ts);

        assert!(check_partition(&entry_ts, &stored(Some(3)), &schema).is_ok());
        assert!(check_partition(&entry(Some("n")), &stored(Some(3)), &schema).is_err());
    }

    #[test]
    fn lake_admit_renaming_the_partition_column_passes_by_column_id() {
        let mut schema = schema_of(&entry(Some("ts")));
        let column = schema
            .columns
            .iter_mut()
            .find(|column| column.id.0 == 3)
            .expect("column 3");
        column.name = ColumnLabel("happened_at".to_owned());

        assert!(check_partition(&entry(Some("happened_at")), &stored(Some(3)), &schema).is_ok());
        assert!(
            check_partition(&entry(Some("ts")), &stored(Some(3)), &schema).is_err(),
            "the old name no longer names the column"
        );
    }

    #[test]
    fn lake_admit_dropping_or_adding_the_partition_is_a_change() {
        let schema = schema_of(&entry(Some("ts")));

        assert!(check_partition(&entry(None), &stored(Some(3)), &schema).is_err());
        assert!(check_partition(&entry(Some("ts")), &stored(None), &schema).is_err());
        assert!(check_partition(&entry(Some("gone")), &stored(Some(3)), &schema).is_err());
    }

    #[test]
    fn lake_admit_a_body_written_before_the_field_still_passes_without_a_partition() {
        let schema = schema_of(&entry(None));

        assert!(check_partition(&entry(None), &stored(None), &schema).is_ok());
    }
}
