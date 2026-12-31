// SPDX-License-Identifier: Apache-2.0
//! Label registry names for the Stair Table writer and reader (P7.15 L2, kept
//! slice): the `public` relation label, its stored slot, and the repeat key.

use std::sync::Arc;

use serde_json::{Value, json};
use stair_catalog::{
    BODY_VERSION, Digest, LabelSlot, LabelState, LakeIsolation, LakeProducer,
    LrKind as StoredLrKind, OrgId, Physical, TableCatalog, TableDefinitionBody, TableId,
    TableKind as BodyKind, TableReadError,
};
use stair_org::TableEntry;
use stair_org::names::{SchemaLabel, TableLabel};

const STORED_VERSION: u32 = 1;

/// One namespace of the label registry (PD7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Namespace {
    /// Tables of one schema (NAMES-I1.1).
    Relations {
        /// Schema of the relation namespace.
        schema: SchemaLabel,
    },
}

/// One key of the label registry (PD7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LabelKey {
    namespace: Namespace,
    label: String,
}

impl LabelKey {
    #[must_use]
    pub(crate) fn relation(schema: &SchemaLabel, name: &TableLabel) -> Self {
        Self {
            namespace: Namespace::Relations {
                schema: schema.clone(),
            },
            label: name.as_str().to_owned(),
        }
    }

    fn namespace(&self) -> &Namespace {
        &self.namespace
    }

    fn label(&self) -> &str {
        &self.label
    }
}

/// Canonical text: keys sorted at every depth, arrays in given order.
fn canonical(value: &Value) -> String {
    serde_json::to_string(&sorted(value)).expect("serde_json::Value always serializes")
}

fn sorted(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().map(|(k, v)| (k.clone(), sorted(v))).collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Object(entries.into_iter().collect())
        }
        Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
        other => other.clone(),
    }
}

/// Stored form of a [`LabelKey`]'s namespace and label (PA-1, program T3).
#[must_use]
pub(crate) fn label_slot(k: &LabelKey) -> LabelSlot {
    LabelSlot {
        namespace: canonical(&namespace_value(k.namespace())),
        label: k.label().to_owned(),
    }
}

fn namespace_value(ns: &Namespace) -> Value {
    match ns {
        Namespace::Relations { schema } => {
            json!({"v": STORED_VERSION, "kind": "relations", "schema": schema.as_str()})
        }
    }
}

/// T0's claim key for a `tables` entry (program § 2.11, D-RW28): the digest of
/// its kind, write mode and key. The columns are not part of the identity, so
/// appended columns repeat the key and any other of the three changes conflicts.
#[must_use]
pub(crate) fn table_entry_key(entry: &TableEntry) -> Digest {
    let identity = json!({
        "kind": serde_json::to_value(entry.kind).expect("kind serializes"),
        "write": serde_json::to_value(entry.effective_write()).expect("write serializes"),
        "key": entry.key,
    });
    Digest::of(canonical(&json!({"v": STORED_VERSION, "entry": identity})).as_bytes())
}

/// Encoded `TableDefinitionBody` for an `LrKind::Table` definition (PA-T9).
/// `producer` and `isolation` are `None` for Operational. `physical` is the
/// allocated name, written once. No production caller until L2b's Deriver.
#[must_use]
pub(crate) fn table_definition_body(
    kind: BodyKind,
    producer: Option<LakeProducer>,
    isolation: Option<LakeIsolation>,
    postgres_replica: bool,
    physical: Physical,
    partition: Option<u32>,
) -> Vec<u8> {
    TableDefinitionBody {
        v: BODY_VERSION,
        kind: kind as i32,
        producer: producer.map_or(0, |kind| kind as i32),
        isolation: isolation.map_or(0, |isolation| isolation as i32),
        postgres_replica,
        physical: Some(physical),
        partition,
    }
    .encode()
}

/// Request-time `label -> table_id` over the catalog's unreleased label rows
/// (PD16: the catalog returns rows, NAMES matches). L2b absorbs or replaces it.
pub(crate) struct LabelResolver {
    catalog: Arc<dyn TableCatalog>,
}

impl LabelResolver {
    /// Resolver over `catalog`'s org label rows.
    #[must_use]
    pub(crate) fn new(catalog: Arc<dyn TableCatalog>) -> Self {
        Self { catalog }
    }

    /// The live LR the public-schema relation `label` names in `org`.
    /// `Reserved`, unknown and non-public labels are `None` (PD9).
    pub(crate) async fn lr_of(
        &self,
        org: &OrgId,
        label: &LabelKey,
    ) -> Result<Option<(TableId, StoredLrKind)>, TableReadError> {
        let rows = self.catalog.org_labels(org).await?;
        let is_public_relation = matches!(
            label.namespace(),
            Namespace::Relations { schema } if *schema == SchemaLabel::public()
        );
        if !is_public_relation {
            return Ok(None);
        }
        let wanted = label_slot(label);
        Ok(rows
            .into_iter()
            .find(|row| row.slot == wanted)
            .and_then(|row| match row.state {
                LabelState::Live { table_id, kind, .. } => Some((table_id, kind)),
                LabelState::Reserved { .. } => None,
            }))
    }
}

#[cfg(test)]
mod tests {
    use stair_catalog::PgRelation;

    use super::*;

    const ORG: &str = "acme";

    fn schema(name: &str) -> SchemaLabel {
        SchemaLabel::parse(name).expect("schema")
    }

    fn table(name: &str) -> TableLabel {
        TableLabel::parse(name).expect("table")
    }

    fn lr(n: u128) -> TableId {
        TableId(uuid::Uuid::from_u128(n))
    }

    // Golden: stored `table_label` slot bytes and the writer's repeat key (RW-4b rows).
    #[test]
    fn golden_label_slot_and_table_entry_key() {
        let slot = label_slot(&LabelKey::relation(&schema("public"), &table("orders")));
        assert_eq!(
            slot.namespace,
            r#"{"kind":"relations","schema":"public","v":1}"#
        );
        assert_eq!(slot.label, "orders");
        let entry: TableEntry = serde_json::from_value(json!({
            "kind": "lake", "write": "upsert", "key": ["id"],
            "columns": [{"name": "id", "type": "bigint", "nullable": false}]
        }))
        .expect("entry");
        let golden = Digest([
            107, 48, 105, 155, 108, 120, 146, 81, 170, 221, 205, 66, 183, 216, 129, 244, 33, 21,
            53, 157, 163, 55, 115, 108, 198, 212, 177, 1, 228, 47, 94, 181,
        ]);
        assert_eq!(table_entry_key(&entry), golden);
    }

    // D-RW29 rule 3: the key decides, so a Lake entry hashes the same with or without its
    // explicit `write`, and an Operational entry hashes by its key alone.
    #[test]
    fn keyless_entry_key_ignores_an_explicit_lake_write() {
        let entry = |value: serde_json::Value| -> Digest {
            table_entry_key(&serde_json::from_value::<TableEntry>(value).expect("entry"))
        };
        let columns = json!([{"name": "id", "type": "bigint", "nullable": false}]);
        let lake = |write: Option<&str>, key: serde_json::Value| {
            let mut value = json!({"kind": "lake", "key": key, "columns": columns});
            if let Some(write) = write {
                value["write"] = json!(write);
            }
            entry(value)
        };

        assert_eq!(
            lake(Some("upsert"), json!(["id"])),
            lake(None, json!(["id"]))
        );
        assert_eq!(lake(Some("append_only"), json!([])), lake(None, json!([])));
        let operational = |key: serde_json::Value| {
            entry(json!({"kind": "operational", "key": key, "columns": columns}))
        };
        assert_ne!(operational(json!([])), operational(json!(["id"])));
    }

    // V54: the NAMES encoder's bytes decode to the same body.
    #[test]
    fn table_definition_body_round_trips_through_the_catalog_decode() {
        let lake_physical = Physical::Stream("s1".into());
        let lake = table_definition_body(
            BodyKind::Lake,
            Some(LakeProducer::KafkaTopic),
            Some(LakeIsolation::Snapshot),
            true,
            lake_physical.clone(),
            None,
        );
        assert_eq!(
            TableDefinitionBody::decode(&lake).expect("lake body decodes"),
            TableDefinitionBody {
                v: BODY_VERSION,
                kind: BodyKind::Lake as i32,
                producer: LakeProducer::KafkaTopic as i32,
                isolation: LakeIsolation::Snapshot as i32,
                postgres_replica: true,
                partition: None,
                physical: Some(lake_physical),
            }
        );

        let relation = Physical::Relation(PgRelation {
            schema: "public".into(),
            table: "orders".into(),
        });
        let operational = table_definition_body(
            BodyKind::Operational,
            None,
            None,
            false,
            relation.clone(),
            None,
        );
        assert_eq!(
            TableDefinitionBody::decode(&operational).expect("operational body decodes"),
            TableDefinitionBody {
                v: BODY_VERSION,
                kind: BodyKind::Operational as i32,
                producer: 0,
                isolation: 0,
                postgres_replica: false,
                partition: None,
                physical: Some(relation),
            }
        );
    }

    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use stair_catalog::{
        AttemptId, DeclarationKey, Dependent, LabelRow, TableLookup, TableSelection,
    };

    struct CountingLabels {
        org: OrgId,
        rows: Vec<LabelRow>,
        org_labels: AtomicUsize,
    }

    #[async_trait]
    impl TableCatalog for CountingLabels {
        async fn table(
            &self,
            _: &OrgId,
            _: TableId,
            _: TableSelection,
        ) -> Result<TableLookup, TableReadError> {
            unreachable!("lr_of reads only org_labels")
        }

        async fn dependents(
            &self,
            _: &OrgId,
            _: TableId,
        ) -> Result<Vec<Dependent>, TableReadError> {
            unreachable!("lr_of reads only org_labels")
        }

        async fn org_labels(&self, org: &OrgId) -> Result<Vec<LabelRow>, TableReadError> {
            self.org_labels.fetch_add(1, Ordering::SeqCst);
            if org == &self.org {
                Ok(self.rows.clone())
            } else {
                Ok(Vec::new())
            }
        }
    }

    fn key(schema: &str, name: &str) -> LabelKey {
        LabelKey::relation(
            &SchemaLabel::parse(schema).expect("schema"),
            &TableLabel::parse(name).expect("table"),
        )
    }

    fn live(label: &LabelKey, n: u128) -> LabelRow {
        LabelRow {
            slot: label_slot(label),
            state: LabelState::Live {
                table_id: lr(n),
                kind: StoredLrKind::Table,
                key: DeclarationKey(Vec::new()),
            },
        }
    }

    fn reserved(label: &LabelKey) -> LabelRow {
        LabelRow {
            slot: label_slot(label),
            state: LabelState::Reserved {
                attempt: AttemptId(uuid::Uuid::from_u128(9)),
                key: DeclarationKey(Vec::new()),
            },
        }
    }

    async fn lr_of(
        rows: Vec<LabelRow>,
        org: &str,
        label: &LabelKey,
    ) -> (Option<(TableId, StoredLrKind)>, usize) {
        let fake = Arc::new(CountingLabels {
            org: OrgId::new(ORG),
            rows,
            org_labels: AtomicUsize::new(0),
        });
        let got = LabelResolver::new(fake.clone())
            .lr_of(&OrgId::new(org), label)
            .await
            .expect("read succeeds");
        (got, fake.org_labels.load(Ordering::SeqCst))
    }

    // V57
    #[tokio::test]
    async fn live_public_label_resolves() {
        let orders = key("public", "orders");
        let rows = vec![live(&key("public", "other"), 1), live(&orders, 2)];
        let (got, calls) = lr_of(rows, ORG, &orders).await;
        assert_eq!(got, Some((lr(2), StoredLrKind::Table)));
        assert_eq!(calls, 1);
    }

    #[tokio::test]
    async fn reserved_and_unknown_labels_are_none() {
        let orders = key("public", "orders");
        let (reserved_got, reserved_calls) = lr_of(vec![reserved(&orders)], ORG, &orders).await;
        assert_eq!(reserved_got, None);
        assert_eq!(reserved_calls, 1);
        let (unknown_got, unknown_calls) = lr_of(Vec::new(), ORG, &orders).await;
        assert_eq!(unknown_got, None);
        assert_eq!(unknown_calls, 1);
    }

    #[tokio::test]
    async fn other_schema_and_other_org_are_none() {
        let other_schema = key("archive", "orders");
        let (other_schema_got, other_schema_calls) =
            lr_of(vec![live(&other_schema, 3)], ORG, &other_schema).await;
        assert_eq!(other_schema_got, None);
        assert_eq!(other_schema_calls, 1);
        let orders = key("public", "orders");
        let (other_got, other_calls) = lr_of(vec![live(&orders, 2)], "org-b", &orders).await;
        assert_eq!(other_got, None);
        assert_eq!(other_calls, 1);
    }
}
