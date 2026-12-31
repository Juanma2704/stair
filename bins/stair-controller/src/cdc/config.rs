// SPDX-License-Identifier: Apache-2.0
//! The relay's config as the controller writes it (P12.38 § 1.3, PD7). The worker's `CdcConfig`
//! decodes this JSON with `deny_unknown_fields`, so the two shapes must stay equal.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use stair_bridge::SecretRef;
use stair_catalog::{OrgId, SpecRelation, TableId as CatalogTableId};
use stair_codec::{ColumnId, LakeLayout, TableId};

use crate::names::storage::{
    PublicationKind, cdc_publication, cdc_slot, cdc_stream, relay_role, role_secret,
};
use crate::provision::{DeclaredKind, DeclaredTable};
use crate::table::layout::{LayoutRefusal, cdc_layout};

/// The first `slot_epoch`. The controller bumps it on every slot rebuild (§ 4.4).
const FIRST_EPOCH: u32 = 1;

/// Whether a table generation needs a copy before streaming.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum CopyState {
    /// The generation started empty and needs no copy.
    Done,
    /// The relay copies the table before it streams.
    Pending,
}

/// A catalog column and its Postgres name. A layout names no column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CdcColumn {
    pub id: ColumnId,
    pub name: String,
}

/// One Operational table and its CDC generation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CdcTable {
    pub table_id: TableId,
    pub relation: SpecRelation,
    pub columns: Vec<CdcColumn>,
    pub layouts: Vec<LakeLayout>,
    pub generation: u32,
    pub stream: String,
    pub copy: CopyState,
}

impl CdcTable {
    /// The catalog's id of this table.
    pub(crate) fn catalog_id(&self) -> CatalogTableId {
        CatalogTableId(uuid::Uuid::from_bytes(self.table_id.0))
    }

    /// The layout the mirror decodes with: the newest revision.
    pub(crate) fn newest(&self) -> Option<&LakeLayout> {
        self.layouts.last()
    }
}

/// The two publications the relay's slot streams (D-CDC15): the worker reads the same pair.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Publications {
    pub main: String,
    pub insert: String,
}

/// What the controller writes for the org's one `Cdc` task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CdcConfig {
    pub org: String,
    pub database: String,
    pub role: String,
    pub password: SecretRef,
    pub slot: String,
    pub publications: Publications,
    pub slot_epoch: u32,
    pub tables: Vec<CdcTable>,
}

impl CdcConfig {
    pub(crate) fn table_mut(&mut self, table: CatalogTableId) -> Option<&mut CdcTable> {
        self.tables
            .iter_mut()
            .find(|candidate| candidate.catalog_id() == table)
    }

    pub(crate) fn table(&self, table: CatalogTableId) -> Option<&CdcTable> {
        self.tables
            .iter()
            .find(|candidate| candidate.catalog_id() == table)
    }
}

/// Why a document's tables cannot be a CDC config: the table, then the layout refusal.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("table `{table}` cannot be replicated: {refusal}")]
pub(crate) struct CdcRefusal {
    pub table: String,
    pub refusal: LayoutRefusal,
}

/// The org's config for this apply. A table already in `previous` keeps its generation, stream
/// and copy state and gains the new layout revision, keeping the two newest (the relay only ever
/// sees the revision before a DDL and the one after). A table not in `previous` starts at
/// generation 0, `Done` when it is new (§ 4.5). One whose relation already existed is `Pending`
/// (§ 4.6): `existing` maps it to its newest mirror generation, if any, so a table CDC was
/// switched off for restarts one generation above its frozen mirror. Tables the document no
/// longer declares leave the config.
///
/// # Errors
///
/// [`CdcRefusal`] for the first Operational table whose schema has no CDC layout.
pub(crate) fn build(
    org: &OrgId,
    previous: Option<&CdcConfig>,
    declared: &[DeclaredTable],
    existing: &BTreeMap<CatalogTableId, Option<u32>>,
) -> Result<CdcConfig, CdcRefusal> {
    let mut tables = Vec::new();
    for table in declared {
        let DeclaredKind::Operational {
            schema, relation, ..
        } = &table.kind
        else {
            continue;
        };
        let layout = cdc_layout(schema).map_err(|refusal| CdcRefusal {
            table: table.name.clone(),
            refusal,
        })?;
        let columns = schema
            .columns
            .iter()
            .filter_map(|column| {
                Some(CdcColumn {
                    id: ColumnId::new(column.id.0)?,
                    name: column.name.0.clone(),
                })
            })
            .collect();
        let relation = SpecRelation {
            schema: relation.schema.clone(),
            table: relation.table.clone(),
        };
        let table_id = TableId(*table.table_id.0.as_bytes());
        let kept = previous.and_then(|config| config.table(table.table_id));
        tables.push(match kept {
            Some(kept) => CdcTable {
                relation,
                columns,
                layouts: with_revision(&kept.layouts, layout),
                ..kept.clone()
            },
            None => {
                let (generation, copy) = match existing.get(&table.table_id) {
                    Some(Some(newest)) => (newest + 1, CopyState::Pending),
                    Some(None) => (0, CopyState::Pending),
                    None => (0, CopyState::Done),
                };
                CdcTable {
                    table_id,
                    relation,
                    columns,
                    layouts: vec![layout],
                    generation,
                    stream: cdc_stream(org, table.table_id, generation)
                        .as_str()
                        .to_owned(),
                    copy,
                }
            }
        });
    }
    let role = relay_role(org);
    Ok(CdcConfig {
        org: org.as_str().to_owned(),
        database: crate::names::storage::org_database(org),
        password: SecretRef::Named(role_secret(&role)),
        role,
        slot: cdc_slot(org),
        publications: Publications {
            main: cdc_publication(org, PublicationKind::Main),
            insert: cdc_publication(org, PublicationKind::Insert),
        },
        slot_epoch: previous.map_or(FIRST_EPOCH, |config| config.slot_epoch),
        tables,
    })
}

/// `known` with `layout` appended when it is newer, keeping the two newest. An equal or older
/// revision replaces nothing: the stored layouts stand.
fn with_revision(known: &[LakeLayout], layout: LakeLayout) -> Vec<LakeLayout> {
    let newest = known.last().map(LakeLayout::revision);
    if newest.is_some_and(|newest| layout.revision() <= newest) {
        return known.to_vec();
    }
    let mut kept: Vec<LakeLayout> = known.iter().rev().take(1).cloned().collect();
    kept.push(layout);
    kept
}

#[cfg(test)]
pub(super) mod tests {
    use std::num::NonZeroU32;

    use stair_catalog::{
        ColdProjection, ColumnId as CatalogColumn, ColumnLabel, DefinitionVersion,
        DerivationOrigin, DerivationRoute, FrozenColumn, FrozenSchema, FrozenType, InitialSchema,
        PgRelation, RowClass, SchemaVersion, TableMeta, TablePlacement, TemporalSchemaRef,
    };
    use stair_codec::Identity;
    use uuid::Uuid;

    use super::*;

    fn nz(n: u32) -> NonZeroU32 {
        NonZeroU32::new(n).expect("nonzero")
    }

    pub(crate) fn declared(n: u128, version: u32) -> DeclaredTable {
        let table_id = CatalogTableId(Uuid::from_u128(n));
        DeclaredTable {
            name: format!("t{n}"),
            table_id,
            definition_version: 1,
            kind: DeclaredKind::Operational {
                schema: schema(table_id, version),
                relation: PgRelation {
                    schema: "public".to_owned(),
                    table: format!("t_{n}"),
                },
                synced: None,
            },
            indexes: Vec::new(),
            dataset: stair_org::names::Dataset::default_dataset(),
            old_spelling: false,
        }
    }

    fn column(id: u32, name: &str, added_in: u32) -> FrozenColumn {
        FrozenColumn {
            id: CatalogColumn(id),
            name: ColumnLabel(name.to_owned()),
            ty: FrozenType::Varchar,
            nullable: id != 1,
            parse_presence: None,
            position: None,
            added_in: SchemaVersion(nz(added_in)),
            dropped_in: None,
            retyped_from: None,
            type_history: Vec::new(),
            cold: ColdProjection::Mapped,
        }
    }

    fn schema(table_id: CatalogTableId, version: u32) -> FrozenSchema {
        let mut columns = vec![column(1, "id", 1), column(2, "name", 1)];
        if version > 1 {
            columns.push(column(3, "note", version));
        }
        FrozenSchema {
            table_id,
            schema_version: SchemaVersion(nz(version)),
            base_schema_version: None,
            max_column_id: CatalogColumn(columns.len() as u32),
            columns,
            table: TableMeta {
                class: RowClass::Keyed,
                placement: TablePlacement::HotOnly,
                upsert: Vec::new(),
                key: vec![CatalogColumn(1)],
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
                        definition_version: DefinitionVersion(NonZeroU32::MIN),
                    },
                }),
            },
        }
    }

    /// An Operational table declared with no key, as `declare` lowers it (`RowClass::Append`).
    fn declared_keyless(n: u128) -> DeclaredTable {
        let mut table = declared(n, 1);
        let DeclaredKind::Operational { schema, .. } = &mut table.kind else {
            unreachable!("declared builds an Operational table");
        };
        schema.table.class = RowClass::Append;
        schema.table.key = Vec::new();
        table
    }

    #[test]
    fn keyless_config_names_both_publications_and_gives_the_table_a_position_layout() {
        let org = OrgId::new("acme");
        let config = build(
            &org,
            None,
            &[declared(1, 1), declared_keyless(2)],
            &BTreeMap::new(),
        )
        .expect("config");

        assert_eq!(
            config.publications.main,
            cdc_publication(&org, PublicationKind::Main)
        );
        assert_eq!(
            config.publications.insert,
            cdc_publication(&org, PublicationKind::Insert)
        );
        let identities: Vec<_> = config
            .tables
            .iter()
            .map(|t| t.newest().expect("layout").identity())
            .collect();
        assert_eq!(identities, [Identity::Key, Identity::Position]);

        let json = serde_json::to_string(&config).expect("json");
        let seen =
            serde_json::from_str::<stair_worker::CdcConfig>(&json).expect("the worker's config");
        assert_eq!(seen.publications.insert, config.publications.insert);
        assert_eq!(seen.tables.len(), 2);
    }

    #[test]
    fn a_new_table_starts_at_generation_zero_done_and_an_existing_one_pending() {
        let org = OrgId::new("acme");
        let existing = BTreeMap::from([(declared(2, 1).table_id, None)]);

        let config =
            build(&org, None, &[declared(1, 1), declared(2, 1)], &existing).expect("config");

        let copies: Vec<_> = config
            .tables
            .iter()
            .map(|t| (t.generation, t.copy))
            .collect();
        assert_eq!(copies, [(0, CopyState::Done), (0, CopyState::Pending)]);
        assert_eq!(config.slot_epoch, FIRST_EPOCH);
        assert!(config.tables[0].stream.starts_with("acme.cdc."));
    }

    #[test]
    fn a_table_with_a_frozen_mirror_restarts_one_generation_above_it() {
        let org = OrgId::new("acme");
        let existing = BTreeMap::from([(declared(1, 1).table_id, Some(4))]);

        let config = build(&org, None, &[declared(1, 1)], &existing).expect("config");

        assert_eq!(
            (config.tables[0].generation, config.tables[0].copy),
            (5, CopyState::Pending)
        );
        assert!(config.tables[0].stream.ends_with(".g5"));
    }

    #[test]
    fn a_known_table_keeps_its_generation_and_gains_the_new_revision_beside_the_old() {
        let org = OrgId::new("acme");
        let mut first = build(&org, None, &[declared(1, 1)], &BTreeMap::new()).expect("first");
        first.tables[0].generation = 3;
        first.slot_epoch = 4;

        let second =
            build(&org, Some(&first), &[declared(1, 2)], &BTreeMap::new()).expect("second");
        let third = build(&org, Some(&second), &[declared(1, 3)], &BTreeMap::new()).expect("third");

        let revisions = |config: &CdcConfig| -> Vec<u32> {
            config.tables[0]
                .layouts
                .iter()
                .map(|l| l.revision().get())
                .collect()
        };
        assert_eq!(revisions(&second), [1, 2]);
        assert_eq!(revisions(&third), [2, 3]);
        assert_eq!((third.tables[0].generation, third.slot_epoch), (3, 4));
        assert_eq!(third.tables[0].columns.len(), 3);
    }

    #[test]
    fn a_table_the_document_dropped_leaves_the_config() {
        let org = OrgId::new("acme");
        let first = build(
            &org,
            None,
            &[declared(1, 1), declared(2, 1)],
            &BTreeMap::new(),
        )
        .expect("first");

        let second =
            build(&org, Some(&first), &[declared(2, 1)], &BTreeMap::new()).expect("second");

        assert_eq!(second.tables.len(), 1);
        assert_eq!(second.tables[0].catalog_id(), declared(2, 1).table_id);
    }

    #[test]
    fn the_worker_decodes_exactly_what_the_controller_writes() {
        let org = OrgId::new("acme");
        let existing = BTreeMap::from([(declared(2, 1).table_id, Some(3))]);
        let config =
            build(&org, None, &[declared(1, 1), declared(2, 2)], &existing).expect("config");

        let json = serde_json::to_string(&config).expect("json");
        let seen =
            serde_json::from_str::<stair_worker::CdcConfig>(&json).expect("the worker's config");

        assert_eq!(
            (seen.org.as_str(), seen.slot.as_str()),
            ("acme", config.slot.as_str())
        );
        assert_eq!(seen.tables.len(), 2);
        assert_eq!(seen.tables[1].generation, 4);
        assert_eq!(seen.tables[1].copy, stair_worker::CopyState::Pending);
        assert_eq!(seen.tables[1].layouts.len(), 1);
        assert_eq!(seen.tables[1].columns.len(), 3);
    }

    #[test]
    fn the_config_round_trips_through_json() {
        let config = build(
            &OrgId::new("acme"),
            None,
            &[declared(1, 1)],
            &BTreeMap::new(),
        )
        .expect("config");

        let json = serde_json::to_string(&config).expect("json");

        assert_eq!(
            serde_json::from_str::<CdcConfig>(&json).expect("back"),
            config
        );
    }
}
