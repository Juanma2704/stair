// SPDX-License-Identifier: Apache-2.0
//! Table read model over the P7.16a records (P7.15B T3). Read-only: no write
//! method, and no authority type is named here.

mod body;
mod declare;
pub(crate) mod declare_sql;
pub(crate) mod decode;
mod error;
pub(crate) mod records;
pub(crate) mod sql;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

pub use body::{
    BODY_VERSION, LakeIsolation, LakeProducer, PgRelation, Physical, TableDefinitionBody, TableKind,
};
pub use declare::{
    Abandon, Alter, Define, LabelHold, Publish, ReserveTable, Retire, Step, TableWriter,
};
pub use error::TableReadError;

use crate::{
    ChangeId, DefinitionRow, DefinitionVersion, FrozenSchema, LabelRow, LabelSlot, LabelState,
    LrKind, OrgId, SchemaReadError, SchemaVersion, TableId, TypedRefKind, Version,
};

/// `limit` and `offset` over the label order of [`TableCatalog::list`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListPage {
    pub offset: usize,
    pub limit: usize,
}

/// One listed Table: name, kind and versions only (program § 2.6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableListing {
    pub label: String,
    pub table_id: TableId,
    pub kind: TableKind,
    pub schema_version: SchemaVersion,
    pub definition_version: DefinitionVersion,
}

/// Stage 1 names public-schema relations only (P7.15 L2 PD9, program § 2.10 answer 4).
fn is_public_relation(slot: &LabelSlot) -> bool {
    serde_json::from_str::<serde_json::Value>(&slot.namespace)
        .is_ok_and(|ns| ns["kind"] == "relations" && ns["schema"] == "public")
}

/// Which version row a read selects (NAMES-T6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableSelection {
    /// The highest committed version row (AUTH-8): the published selection.
    Published,
    /// Exactly this version row; never "the latest".
    Version(Version),
}

/// Every answer a table read can give. Each state has one variant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableLookup {
    /// No LR with this id in this org. Another org's id reads `Absent`, never a denial.
    Absent,
    /// The LR exists in this org and is not a Table.
    WrongKind(LrKind),
    /// Minted but never published: `Pending` or `Abandoned`. Inspectable, not a data-read target.
    Unpublished(TableIdentity),
    /// `TableSelection::Version` names no row of this LR.
    NoSuchVersion(TableIdentity),
    /// The selected version row binds a generation.
    Published(StairTable),
    /// The selected version row is a retirement (binding `Retired`).
    Retired(StairTable),
}

/// AUTH-2 lifecycle state, as stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableState {
    Pending,
    Live,
    Retired,
    Abandoned,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableIdentity {
    pub table_id: TableId,
    pub org: OrgId,
    /// The one unreleased `table_label` row naming this `table_id`, if any. Labels
    /// are names, not identity (NAMES-T1). Two such rows are a `Decode` defect.
    pub label: Option<LabelSlot>,
    /// The LR's current state, whatever version the read selects.
    pub state: TableState,
    /// The change that admitted retirement (AUTH-2.4).
    pub deprecated_by: Option<ChangeId>,
}

/// One Table at one exact version row, read in one snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StairTable {
    pub identity: TableIdentity,
    pub version: Version,
    /// True when `version` is the highest row, so this is the published selection.
    pub is_latest: bool,
    pub committed_by: ChangeId,
    pub committed_at: DateTime<Utc>,
    /// The exact `(table_id, definition_version)` row, with refs and declaration (AUTH-3).
    pub definition: DefinitionRow,
    /// `definition.body`, decoded once at the read (E14: a bad body is `Decode`).
    pub body: TableDefinitionBody,
    /// The row's `schema_version`, read from the version row, not the payload.
    pub schema_version: Option<SchemaVersion>,
    /// The payload of that revision. `None` exactly when `schema_version` is `None`.
    /// `Some(Err)` is the payload's refusal (AUTH-18.3), including `Missing`;
    /// it is never mapped to `Decode`, `None` or a default.
    pub schema: Option<Result<FrozenSchema, SchemaReadError>>,
}

impl StairTable {
    /// AUTH-4.4 metadata etag: `(table_id, schema_version)` of this row, so it
    /// exists even when the payload is refused.
    #[must_use]
    pub fn etag(&self) -> Option<(TableId, SchemaVersion)> {
        self.schema_version
            .map(|schema_version| (self.identity.table_id, schema_version))
    }
}

/// One LR whose published, non-retired definition references the Table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dependent {
    pub table_id: TableId,
    pub kind: LrKind,
    pub version: Version,
    pub definition: DefinitionVersion,
    pub via: TypedRefKind,
}

#[async_trait]
pub trait TableCatalog: Send + Sync + 'static {
    /// Table metadata composition (P7.15B domain operations, row 1).
    async fn table(
        &self,
        org: &OrgId,
        lr: TableId,
        at: TableSelection,
    ) -> Result<TableLookup, TableReadError>;

    /// Incoming dependencies from published definitions only (NAMES-T4, CT-G3).
    /// Both the target and every dependent are in `org`; another org's target
    /// returns empty. Ordered by `table_id` (UUID text), then by the stored
    /// `via` text: `Edge`, `StoredRef`, `TemporalSelection`.
    async fn dependents(&self, org: &OrgId, lr: TableId) -> Result<Vec<Dependent>, TableReadError>;

    /// The org's unreleased `table_label` rows, ordered by `(namespace, label)`.
    /// Rows only: matching a name is NAMES's job (PD16).
    async fn org_labels(&self, org: &OrgId) -> Result<Vec<LabelRow>, TableReadError>;

    /// Published Tables of `org` (state `Live`, latest version, `Generation`
    /// binding) that carry a live public-relation label, in label order
    /// (program § 2.6). `Pending`, `Abandoned`, `Retired` and unlabeled tables
    /// are absent. A published row with no `schema_version` is `Err(Decode)`
    /// (PA-T3): the list fails and never skips it. Reads only `org_labels` and
    /// `table`, so it adds no label lookup (PD16).
    async fn list(&self, org: &OrgId, page: ListPage) -> Result<Vec<TableListing>, TableReadError> {
        let end = page.offset.saturating_add(page.limit);
        let mut listed = Vec::new();
        for row in self.org_labels(org).await? {
            if listed.len() >= end {
                break;
            }
            let LabelState::Live {
                table_id,
                kind: LrKind::Table,
                ..
            } = row.state
            else {
                continue;
            };
            if !is_public_relation(&row.slot) {
                continue;
            }
            let TableLookup::Published(table) =
                self.table(org, table_id, TableSelection::Published).await?
            else {
                continue;
            };
            if table.identity.state != TableState::Live {
                continue;
            }
            let schema_version = table
                .schema_version
                .ok_or(TableReadError::Decode("table schema version"))?;
            let kind = TableKind::try_from(table.body.kind)
                .map_err(|_| TableReadError::Decode("table body kind"))?;
            listed.push(TableListing {
                label: row.slot.label,
                table_id,
                kind,
                schema_version,
                definition_version: table.definition.version,
            });
        }
        Ok(listed.into_iter().skip(page.offset).collect())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::NonZeroU32;

    use uuid::Uuid;

    use super::*;
    use crate::{DeclarationKey, Digest};

    const RELATIONS_PUBLIC: &str = r#"{"kind":"relations","schema":"public","v":1}"#;
    const RELATIONS_STAGING: &str = r#"{"kind":"relations","schema":"staging","v":1}"#;
    const WORKFLOWS: &str = r#"{"kind":"workflows","v":1}"#;

    fn lr(n: u128) -> TableId {
        TableId(Uuid::from_u128(n))
    }

    fn live(namespace: &str, label: &str, n: u128, kind: LrKind) -> LabelRow {
        LabelRow {
            slot: LabelSlot {
                namespace: namespace.to_owned(),
                label: label.to_owned(),
            },
            state: LabelState::Live {
                table_id: lr(n),
                kind,
                key: DeclarationKey(vec![0]),
            },
        }
    }

    fn body(kind: TableKind) -> TableDefinitionBody {
        let physical = match kind {
            TableKind::Lake => Physical::Stream("s".to_owned()),
            _ => Physical::Relation(PgRelation {
                schema: "s".to_owned(),
                table: "t".to_owned(),
            }),
        };
        TableDefinitionBody {
            v: BODY_VERSION,
            kind: kind as i32,
            producer: if kind == TableKind::Lake {
                LakeProducer::KafkaTopic as i32
            } else {
                0
            },
            isolation: if kind == TableKind::Lake {
                LakeIsolation::Snapshot as i32
            } else {
                0
            },
            postgres_replica: false,
            partition: None,
            physical: Some(physical),
        }
    }

    fn table(n: u128, state: TableState, kind: TableKind, revision: Option<u32>) -> StairTable {
        let one = NonZeroU32::MIN;
        StairTable {
            identity: TableIdentity {
                table_id: lr(n),
                org: OrgId::new("o"),
                label: None,
                state,
                deprecated_by: None,
            },
            version: Version(one),
            is_latest: true,
            committed_by: ChangeId(Uuid::from_u128(0)),
            committed_at: DateTime::<Utc>::MIN_UTC,
            definition: DefinitionRow {
                table_id: lr(n),
                version: DefinitionVersion(one),
                body: Vec::new(),
                body_digest: Digest([0; 32]),
                refs: Vec::new(),
                declaration: None,
            },
            body: body(kind),
            schema_version: revision.map(|r| SchemaVersion(NonZeroU32::new(r).unwrap())),
            schema: None,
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
            _: TableSelection,
        ) -> Result<TableLookup, TableReadError> {
            Ok(self.tables.get(&lr).cloned().unwrap_or(TableLookup::Absent))
        }
        async fn dependents(
            &self,
            _: &OrgId,
            _: TableId,
        ) -> Result<Vec<Dependent>, TableReadError> {
            unreachable!("list does not read dependents")
        }
        async fn org_labels(&self, _: &OrgId) -> Result<Vec<LabelRow>, TableReadError> {
            Ok(self.labels.clone())
        }
    }

    fn page(offset: usize, limit: usize) -> ListPage {
        ListPage { offset, limit }
    }

    fn published(n: u128, kind: TableKind) -> (TableId, TableLookup) {
        let t = table(n, TableState::Live, kind, Some(3));
        (lr(n), TableLookup::Published(t))
    }

    async fn names(fake: &Fake, page: ListPage) -> Vec<String> {
        let rows = fake.list(&OrgId::new("o"), page).await.expect("list");
        rows.into_iter().map(|r| r.label).collect()
    }

    #[tokio::test]
    async fn list_has_only_published_live_public_tables_in_label_order() {
        let fake = Fake {
            labels: vec![
                live(RELATIONS_PUBLIC, "a", 1, LrKind::Table),
                live(RELATIONS_PUBLIC, "b", 2, LrKind::Table),
                live(RELATIONS_PUBLIC, "c", 3, LrKind::Table),
                live(RELATIONS_PUBLIC, "d", 4, LrKind::Table),
                live(RELATIONS_PUBLIC, "e", 5, LrKind::Table),
                live(RELATIONS_PUBLIC, "f", 6, LrKind::Source),
                live(RELATIONS_STAGING, "g", 7, LrKind::Table),
                live(WORKFLOWS, "h", 8, LrKind::Table),
                LabelRow {
                    slot: LabelSlot {
                        namespace: RELATIONS_PUBLIC.to_owned(),
                        label: "i".to_owned(),
                    },
                    state: LabelState::Reserved {
                        attempt: crate::AttemptId(Uuid::from_u128(9)),
                        key: DeclarationKey(vec![0]),
                    },
                },
            ],
            tables: HashMap::from([
                published(1, TableKind::Operational),
                published(2, TableKind::Lake),
                (
                    lr(3),
                    TableLookup::Unpublished(
                        table(3, TableState::Pending, TableKind::Lake, None).identity,
                    ),
                ),
                (
                    lr(4),
                    TableLookup::Retired(table(4, TableState::Retired, TableKind::Lake, Some(1))),
                ),
                (lr(5), TableLookup::Absent),
                published(6, TableKind::Lake),
                published(7, TableKind::Lake),
                published(8, TableKind::Lake),
            ]),
        };

        let rows = fake
            .list(&OrgId::new("o"), page(0, 10))
            .await
            .expect("list");

        assert_eq!(
            rows.iter()
                .map(|r| (r.label.as_str(), r.kind))
                .collect::<Vec<_>>(),
            [("a", TableKind::Operational), ("b", TableKind::Lake)]
        );
        assert!(rows.iter().all(|r| r.schema_version.0.get() == 3));
    }

    #[tokio::test]
    async fn list_honours_offset_and_limit_over_published_rows_only() {
        let fake = Fake {
            labels: vec![
                live(RELATIONS_PUBLIC, "a", 1, LrKind::Table),
                live(RELATIONS_PUBLIC, "b", 2, LrKind::Table),
                live(RELATIONS_PUBLIC, "c", 3, LrKind::Table),
                live(RELATIONS_PUBLIC, "d", 4, LrKind::Table),
            ],
            tables: HashMap::from([
                published(1, TableKind::Lake),
                (lr(2), TableLookup::Absent),
                published(3, TableKind::Lake),
                published(4, TableKind::Lake),
            ]),
        };

        assert_eq!(names(&fake, page(1, 1)).await, ["c"]);
        assert_eq!(names(&fake, page(0, 2)).await, ["a", "c"]);
        assert_eq!(names(&fake, page(5, 2)).await, Vec::<String>::new());
    }

    #[tokio::test]
    async fn list_fails_on_a_published_row_without_schema_version_and_never_skips_it() {
        let defective = table(1, TableState::Live, TableKind::Lake, None);
        let fake = Fake {
            labels: vec![
                live(RELATIONS_PUBLIC, "a", 1, LrKind::Table),
                live(RELATIONS_PUBLIC, "b", 2, LrKind::Table),
            ],
            tables: HashMap::from([
                (lr(1), TableLookup::Published(defective)),
                published(2, TableKind::Lake),
            ]),
        };

        let err = fake.list(&OrgId::new("o"), page(0, 10)).await.unwrap_err();

        assert!(matches!(err, TableReadError::Decode(_)));
    }
}
