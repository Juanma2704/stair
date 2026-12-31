// SPDX-License-Identifier: Apache-2.0
//! Retire admission (P12.24 § 10.4 step 4).
//!
//! It only reads, and runs before the call's first write.

use std::collections::{BTreeMap, BTreeSet};

use stair_batch::{
    CheckKind, CheckedView, DeclaredColumn, InputColumn, InputSchema, check_view_queries,
    input_schema,
};
use stair_catalog::{
    DeclarationKey, LabelState, LrKind, OrgId, TableCatalog, TableId, TableLookup, TableReadError,
    TableSelection,
};
use stair_org::names::{SchemaLabel, TableLabel};
use stair_org::{ColumnEntry, OrgDocument, StreamTable, TableEntryKind};
use tonic::Status;
use uuid::Uuid;

use super::service::catalog_lost;
use crate::column_types;
use crate::names::{LabelKey, label_slot, table_entry_key};

/// Longest view query, in bytes.
const MAX_VIEW_QUERY_BYTES: usize = 1_048_576;

/// What admission leaves for the rest of the call.
#[derive(Debug, Default)]
pub(crate) struct Admitted {
    /// This document's admitted retire set, in document order.
    pub retire: Vec<(String, TableId)>,
    /// Held `Retired` labels plus the retire set: no function may name one.
    pub not_live: BTreeMap<String, TableId>,
}

enum Held {
    /// The stored declaration key.
    Live(DeclarationKey),
    Retired,
    NotPublished,
}

/// The org's public table labels with what each holds.
async fn held_labels(
    catalog: &dyn TableCatalog,
    org: &OrgId,
) -> Result<BTreeMap<String, (TableId, Held)>, Status> {
    let probe = TableLabel::parse("x").expect("a plain label");
    let public = label_slot(&LabelKey::relation(&SchemaLabel::public(), &probe)).namespace;
    let mut held = BTreeMap::new();
    for row in catalog.org_labels(org).await.map_err(read_status)? {
        if row.slot.namespace != public {
            continue;
        }
        let LabelState::Live {
            table_id,
            kind: LrKind::Table,
            key,
        } = row.state
        else {
            continue;
        };
        let state = match catalog
            .table(org, table_id, TableSelection::Published)
            .await
            .map_err(read_status)?
        {
            TableLookup::Published(_) => Held::Live(key),
            TableLookup::Retired(_) => Held::Retired,
            TableLookup::Unpublished(_) | TableLookup::NoSuchVersion(_) => Held::NotPublished,
            TableLookup::Absent | TableLookup::WrongKind(_) => continue,
        };
        held.insert(row.slot.label, (table_id, state));
    }
    Ok(held)
}

fn read_status(err: TableReadError) -> Status {
    match err {
        TableReadError::Decode(_) => Status::internal("catalog row does not decode"),
        TableReadError::Fenced | TableReadError::Unknown(_) => catalog_lost(),
    }
}

/// Refuses, in § 10.4 step 4's order, before any write.
///
/// # Errors
///
/// A [`Status`] carrying the step-4 message.
pub(crate) async fn admit(
    catalog: &dyn TableCatalog,
    org: &OrgId,
    doc: &OrgDocument,
) -> Result<Admitted, Status> {
    let mut given = Vec::with_capacity(doc.retire.len());
    for entry in &doc.retire {
        let id = Uuid::parse_str(&entry.table_id).map(TableId).map_err(|_| {
            Status::invalid_argument(format!("retire `{}`: table_id is not a UUID", entry.label))
        })?;
        given.push((entry.label.clone(), id));
    }
    for (label, _) in &given {
        if doc.tables.contains_key(label) {
            return Err(Status::invalid_argument(format!(
                "table `{label}` is under both `tables` and `retire`"
            )));
        }
    }
    let held = held_labels(catalog, org).await?;
    for (label, id) in &given {
        match held.get(label) {
            None => {
                return Err(Status::failed_precondition(format!(
                    "retire `{label}`: no table holds this label"
                )));
            }
            Some((found, _)) if found != id => {
                return Err(Status::failed_precondition(format!(
                    "retire `{label}`: label belongs to `{}`, not `{}`",
                    found.0, id.0
                )));
            }
            Some((_, Held::NotPublished)) => {
                return Err(Status::failed_precondition(format!(
                    "retire `{label}`: table is not published"
                )));
            }
            Some(_) => {}
        }
    }
    let retiring: BTreeSet<&str> = given.iter().map(|(label, _)| label.as_str()).collect();
    for (label, (id, state)) in &held {
        if matches!(state, Held::Live(_))
            && !doc.tables.contains_key(label)
            && !retiring.contains(label.as_str())
        {
            return Err(Status::failed_precondition(format!(
                "table `{label}` (table_id `{}`) is live; list it under `tables` or `retire`",
                id.0
            )));
        }
    }
    for (label, entry) in &doc.tables {
        match held.get(label) {
            Some((id, Held::Retired)) => {
                return Err(Status::failed_precondition(format!(
                    "label `{label}` belongs to retired `{}`. Use a new label or purge it.",
                    id.0
                )));
            }
            Some((_, Held::Live(key))) if key.0 != table_entry_key(entry).0 => {
                return Err(Status::failed_precondition(format!(
                    "table `{label}` changed after it was declared"
                )));
            }
            _ => {}
        }
    }
    // A view takes its name in the directory, which a retired table holds until purge.
    for view in &doc.materialized_views {
        if let Some((id, _)) = held.get(&view.name.to_ascii_lowercase()) {
            return Err(Status::failed_precondition(format!(
                "materialized view `{}`: the label belongs to table `{}`. Use a new name or \
                 purge the table.",
                view.name, id.0
            )));
        }
    }
    let mut not_live: BTreeMap<String, TableId> = held
        .iter()
        .filter(|(_, (_, state))| matches!(state, Held::Retired))
        .map(|(label, (id, _))| (label.clone(), *id))
        .collect();
    not_live.extend(given.iter().cloned());
    Ok(Admitted {
        retire: given,
        not_live,
    })
}

/// Plans every view of `doc` against the tables a view may read (P12.46 SA7, SA15): each
/// Lake table, each Operational table with CDC on, and the other views. A parse table is a
/// Postgres table that no view reads (SA1).
///
/// # Errors
///
/// `InvalidArgument` for the first refused query.
pub(crate) async fn check_batch_inputs(doc: &OrgDocument) -> Result<(), Status> {
    if doc.materialized_views.is_empty() {
        return Ok(());
    }
    let mut inputs = BTreeMap::new();
    for (label, entry) in &doc.tables {
        let input = if entry.kind == TableEntryKind::Lake || doc.cdc() {
            let columns: Vec<InputColumn> = declared_columns(&entry.columns)?
                .into_iter()
                .map(|column| InputColumn {
                    name: column.name,
                    ty: column.ty,
                })
                .collect();
            InputSchema::Known(input_schema(&columns))
        } else {
            InputSchema::operational(None)
        };
        inputs.insert(label.clone(), input);
    }
    for table in doc
        .stream
        .iter()
        .flat_map(|section| &section.workflows)
        .flat_map(|workflow| &workflow.tables)
    {
        if let StreamTable::Parse(parse) = table {
            inputs.insert(parse.name.clone(), InputSchema::NoRelation("Parse"));
        }
    }
    let views = doc
        .materialized_views
        .iter()
        .map(|view| {
            if view.query.len() > MAX_VIEW_QUERY_BYTES {
                return Err(Status::invalid_argument(format!(
                    "materialized view `{}`: query is longer than {MAX_VIEW_QUERY_BYTES} bytes",
                    view.name
                )));
            }
            Ok(CheckedView {
                name: view.name.clone(),
                sql: view.query.clone(),
                columns: declared_columns(&view.columns)?,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    check_view_queries(&views, &inputs).await.map_err(|err| {
        Status::invalid_argument(match err.kind {
            CheckKind::Unknown => format!(
                "materialized view `{}` reads unknown table `{}`",
                err.table, err.detail
            ),
            CheckKind::NoRelation => format!(
                "materialized view `{}` cannot read `{}`: it is a parse table, or an \
                 operational table with `settings.cdc` off",
                err.table, err.detail
            ),
            CheckKind::Invalid | CheckKind::OutputMismatch | CheckKind::Shape => err.to_string(),
        })
    })
}

/// Declared columns as the planner compares them (D-CY3).
fn declared_columns(columns: &[ColumnEntry]) -> Result<Vec<DeclaredColumn>, Status> {
    columns
        .iter()
        .map(|column| {
            let ty = column_types::batch(column_types::frozen(column.ty)).ok_or_else(|| {
                Status::invalid_argument(format!(
                    "column `{}`: type `{}` is not supported",
                    column.name,
                    column.ty.token()
                ))
            })?;
            Ok(DeclaredColumn {
                name: column.name.clone(),
                ty,
                nullable: column.nullable,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::NonZeroU32;

    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use stair_catalog::{
        ChangeId, ColdProjection, ColumnId, ColumnLabel, DeclarationKey, DefinitionRow,
        DefinitionVersion, Dependent, DerivationOrigin, DerivationRoute, Digest, FrozenColumn,
        FrozenSchema, FrozenType, LabelRow, LabelSlot, RowClass, SchemaVersion, StairTable,
        TableDefinitionBody, TableIdentity, TableMeta, TablePlacement, TableState, Version,
    };
    use tonic::Code;

    use super::*;

    const PUBLIC: &str = r#"{"kind":"relations","schema":"public","v":1}"#;
    const ORDERS: u128 = 1;
    const OLD: u128 = 2;
    const NEW: u128 = 3;

    fn id(n: u128) -> TableId {
        TableId(Uuid::from_u128(n))
    }

    fn row(label: &str, n: u128) -> LabelRow {
        keyed_row(label, n, vec![0])
    }

    fn keyed_row(label: &str, n: u128, key: Vec<u8>) -> LabelRow {
        LabelRow {
            slot: LabelSlot {
                namespace: PUBLIC.to_owned(),
                label: label.to_owned(),
            },
            state: LabelState::Live {
                table_id: id(n),
                kind: LrKind::Table,
                key: DeclarationKey(key),
            },
        }
    }

    fn identity(n: u128, state: TableState) -> TableIdentity {
        TableIdentity {
            table_id: id(n),
            org: OrgId::new("o"),
            label: None,
            state,
            deprecated_by: None,
        }
    }

    /// Revision 1 with ids from 1 in the given order; `None` is a dropped column.
    fn schema(n: u128, columns: &[(&str, FrozenType, Option<u16>)]) -> FrozenSchema {
        let one = SchemaVersion(NonZeroU32::MIN);
        FrozenSchema {
            table_id: id(n),
            schema_version: one,
            base_schema_version: None,
            max_column_id: ColumnId(u32::try_from(columns.len()).unwrap()),
            columns: (1_u32..)
                .zip(columns)
                .map(|(at, (name, ty, position))| FrozenColumn {
                    id: ColumnId(at),
                    name: ColumnLabel((*name).to_owned()),
                    ty: *ty,
                    nullable: true,
                    parse_presence: None,
                    position: *position,
                    added_in: one,
                    dropped_in: None,
                    retyped_from: None,
                    type_history: Vec::new(),
                    cold: ColdProjection::Mapped,
                })
                .collect(),
            table: TableMeta {
                class: RowClass::Append,
                placement: TablePlacement::HotOnly,
                key: Vec::new(),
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

    fn default_schema(n: u128) -> FrozenSchema {
        schema(
            n,
            &[
                ("ts", FrozenType::Timestamptz, Some(1)),
                ("n", FrozenType::Bigint, Some(2)),
            ],
        )
    }

    fn table(n: u128, state: TableState) -> StairTable {
        StairTable {
            identity: identity(n, state),
            version: Version(NonZeroU32::new(1).unwrap()),
            is_latest: true,
            committed_by: ChangeId(Uuid::from_u128(0)),
            committed_at: DateTime::<Utc>::MIN_UTC,
            definition: DefinitionRow {
                table_id: id(n),
                version: DefinitionVersion(NonZeroU32::new(1).unwrap()),
                body: Vec::new(),
                body_digest: Digest([0; 32]),
                refs: Vec::new(),
                declaration: None,
            },
            body: TableDefinitionBody {
                v: 1,
                kind: 0,
                producer: 0,
                isolation: 0,
                postgres_replica: false,
                partition: None,
                physical: None,
            },
            schema_version: Some(SchemaVersion(NonZeroU32::MIN)),
            schema: Some(Ok(default_schema(n))),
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
            table: TableId,
            _: TableSelection,
        ) -> Result<TableLookup, TableReadError> {
            Ok(self
                .tables
                .get(&table)
                .cloned()
                .unwrap_or(TableLookup::Absent))
        }
        async fn dependents(
            &self,
            _: &OrgId,
            _: TableId,
        ) -> Result<Vec<Dependent>, TableReadError> {
            unreachable!("admission does not read dependents")
        }
        async fn org_labels(&self, _: &OrgId) -> Result<Vec<LabelRow>, TableReadError> {
            Ok(self.labels.clone())
        }
    }

    /// `orders` Live, `old` Retired, `draft` Pending.
    fn catalog() -> Fake {
        Fake {
            labels: vec![row("orders", ORDERS), row("old", OLD), row("draft", NEW)],
            tables: HashMap::from([
                (
                    id(ORDERS),
                    TableLookup::Published(table(ORDERS, TableState::Live)),
                ),
                (
                    id(OLD),
                    TableLookup::Retired(table(OLD, TableState::Retired)),
                ),
                (
                    id(NEW),
                    TableLookup::Unpublished(identity(NEW, TableState::Pending)),
                ),
            ]),
        }
    }

    fn doc(json: &str) -> OrgDocument {
        OrgDocument::from_authored(json).expect("document")
    }

    fn lake(columns: &str) -> String {
        format!(r#"{{"kind":"lake","write":"append_only","columns":[{columns}]}}"#)
    }

    fn retire(label: &str, n: u128) -> String {
        format!(r#"{{"label":"{label}","table_id":"{}"}}"#, id(n).0)
    }

    async fn refused(json: &str) -> Status {
        admit(&catalog(), &OrgId::new("o"), &doc(json))
            .await
            .expect_err("refuse")
    }

    #[tokio::test]
    async fn admit_refuses_each_step_4_case_with_its_message() {
        let orders = lake(r#"{"name":"a","type":"text"}"#);
        let cases = [
            (
                r#"{"retire":[{"label":"orders","table_id":"nope"}]}"#.to_owned(),
                Code::InvalidArgument,
                "retire `orders`: table_id is not a UUID".to_owned(),
            ),
            (
                format!(
                    r#"{{"tables":{{"orders":{orders}}},"retire":[{}]}}"#,
                    retire("orders", ORDERS)
                ),
                Code::InvalidArgument,
                "table `orders` is under both `tables` and `retire`".to_owned(),
            ),
            (
                format!(r#"{{"retire":[{}]}}"#, retire("ghost", 9)),
                Code::FailedPrecondition,
                "retire `ghost`: no table holds this label".to_owned(),
            ),
            (
                format!(r#"{{"retire":[{}]}}"#, retire("orders", 9)),
                Code::FailedPrecondition,
                format!(
                    "retire `orders`: label belongs to `{}`, not `{}`",
                    id(ORDERS).0,
                    id(9).0
                ),
            ),
            (
                format!(r#"{{"retire":[{}]}}"#, retire("draft", NEW)),
                Code::FailedPrecondition,
                "retire `draft`: table is not published".to_owned(),
            ),
            (
                format!(r#"{{"retire":[{}]}}"#, retire("old", OLD)),
                Code::FailedPrecondition,
                format!(
                    "table `orders` (table_id `{}`) is live; list it under `tables` or `retire`",
                    id(ORDERS).0
                ),
            ),
            (
                format!(r#"{{"tables":{{"old":{orders},"orders":{orders}}}}}"#),
                Code::FailedPrecondition,
                format!(
                    "label `old` belongs to retired `{}`. Use a new label or purge it.",
                    id(OLD).0
                ),
            ),
        ];
        for (json, code, message) in cases {
            let status = refused(&json).await;

            assert_eq!((status.code(), status.message()), (code, message.as_str()));
        }
    }

    #[tokio::test]
    async fn admit_returns_the_retire_set_and_the_held_retired_labels() {
        let json = format!(r#"{{"retire":[{}]}}"#, retire("orders", ORDERS));

        let admitted = admit(&catalog(), &OrgId::new("o"), &doc(&json))
            .await
            .expect("admit");

        assert_eq!(admitted.retire, vec![("orders".to_owned(), id(ORDERS))]);
        assert_eq!(
            admitted.not_live,
            BTreeMap::from([
                ("orders".to_owned(), id(ORDERS)),
                ("old".to_owned(), id(OLD))
            ])
        );
    }

    #[test]
    fn decode_refuses_date_interval_and_jsonb() {
        for ty in ["date", "interval", "jsonb"] {
            let columns = format!(r#"{{"name":"d","type":"{ty}"}}"#);
            let json = format!(r#"{{"tables":{{"orders":{}}}}}"#, lake(&columns));

            let error = OrgDocument::from_authored(&json).expect_err(ty);

            assert!(error.to_string().contains(ty), "{error}");
        }
    }

    #[tokio::test]
    async fn a_changed_entry_under_a_live_label_is_refused_and_a_pending_one_is_accepted() {
        let entry = lake(r#"{"name":"a","type":"text"}"#);
        let live = format!(r#"{{"tables":{{"orders":{entry}}}}}"#);
        let pending = format!(r#"{{"tables":{{"draft":{entry},"orders":{entry}}}}}"#);
        let mut fake = catalog();
        fake.labels[0] = keyed_row("orders", ORDERS, vec![9; 32]);

        let changed = admit(&fake, &OrgId::new("o"), &doc(&live))
            .await
            .unwrap_err();
        let key = table_entry_key(&doc(&pending).tables["orders"]).0.to_vec();
        fake.labels[0] = keyed_row("orders", ORDERS, key);
        let admitted = admit(&fake, &OrgId::new("o"), &doc(&pending)).await;

        assert_eq!(changed.code(), Code::FailedPrecondition);
        assert_eq!(
            changed.message(),
            "table `orders` changed after it was declared"
        );
        assert!(admitted.is_ok());
    }
}
