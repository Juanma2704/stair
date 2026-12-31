// SPDX-License-Identifier: Apache-2.0
//! Materialized views as directory entries (P12.42 D-BI8, D-BI9, BI-L2; P12.46 SA7).
//!
//! A view has no catalog row. A declared one is read from the org's `TaskSpec::Batch` input:
//! the views of its pipelines, each with the Iceberg table that `sources` names for it.

use std::collections::BTreeMap;

use stair_bridge::LakeTableRef;
use stair_catalog::{NamespaceDoc, OrgId, TaskSpec};
use stair_control::pb::control as pb;
use stair_org::{BatchInput, BatchWork, SourceTable};
use uuid::Uuid;

use super::ServingFacts;

/// Fixed namespace of the derived `table_id`s, so every controller derives the same id.
const TABLE_ID_NAMESPACE: Uuid = Uuid::from_u128(0x6261_7463_686f_7574_7075_7472_6561_6473);

/// Both stamp fields stay fixed: the directory stamp moves only when a view appears or
/// vanishes (D-BO12).
const FIXED_VERSION: u64 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct View {
    /// The name as the document wrote it.
    pub name: String,
    pub table: LakeTableRef,
    /// A retired view, served by name until an admin purges it (P19.3 AM-8, PD19).
    pub read_only: bool,
}

/// The name a lookup matches: the fold `TableLabel::parse` applies.
pub(crate) fn fold(name: &str) -> String {
    name.to_ascii_lowercase()
}

/// Every view of the org's Batch specs, deduplicated by folded name and sorted by it.
///
/// # Errors
///
/// A defect when a Batch input does not decode or names no table for one of its views.
pub(crate) fn views(doc: &NamespaceDoc) -> Result<Vec<View>, &'static str> {
    let mut found: BTreeMap<String, View> = BTreeMap::new();
    for spec in doc.specs.values() {
        let (TaskSpec::Batch, Some(input)) = (&spec.body, &spec.input) else {
            continue;
        };
        let input: BatchInput =
            serde_json::from_str(input).map_err(|_| "batch input does not decode")?;
        for work in &input.work {
            let BatchWork::Pipeline { views, .. } = work else {
                continue;
            };
            for view in views {
                let Some(SourceTable::View { table }) = input.sources.get(&view.name) else {
                    return Err("batch view has no table");
                };
                found.entry(fold(&view.name)).or_insert_with(|| View {
                    name: view.name.clone(),
                    table: LakeTableRef {
                        namespace: table.namespace.clone(),
                        table: table.table.clone(),
                    },
                    read_only: false,
                });
            }
        }
    }
    Ok(found.into_values().collect())
}

/// Stable across restarts: derived from the org and the folded name (D-BO12).
pub(crate) fn table_id(org: &OrgId, folded: &str) -> [u8; 16] {
    *Uuid::new_v5(
        &TABLE_ID_NAMESPACE,
        format!("{}:{folded}", org.as_str()).as_bytes(),
    )
    .as_bytes()
}

/// Identity only: the table and the `view` shape. A view has no key (SA7), and the Table API
/// discovers columns through the worker engine.
pub(crate) fn wire(
    org: &OrgId,
    view: &View,
    facts: ServingFacts,
    reader_secret: Option<String>,
) -> pb::StairTable {
    pb::StairTable {
        table_id: table_id(org, &fold(&view.name)).to_vec(),
        physical: format!("view:{}.{}", view.table.namespace, view.table.table),
        definition_version: FIXED_VERSION,
        schema_revision: 0,
        columns: Vec::new(),
        key: Vec::new(),
        write_mode: "upsert".to_owned(),
        barrier_open: false,
        catalog_revision: FIXED_VERSION,
        org_db_secret_ref: facts.org_db_secret_ref,
        shape: Some(pb::stair_table::Shape::View(pb::ViewShape {
            table: Some(pb::LakeTableRef {
                namespace: view.table.namespace.clone(),
                table: view.table.table.clone(),
            }),
        })),
        read_only: view.read_only,
        reader_secret,
        engine_owned: false,
        traces: false,
    }
}
