// SPDX-License-Identifier: Apache-2.0
//! `files` as a synthetic directory entry (Phase 15 PD4).
//!
//! The file table has no catalog row. Its identity and stamp are fixed, its shape is Operational on
//! `stair_files.files`, and `engine_owned` makes the generic write routes refuse it.

use stair_bridge::provision::org_db_secret;
use stair_catalog::OrgId;
use stair_control::pb::control as pb;
use uuid::Uuid;

/// The reserved table label the entry answers to (D1). Equals `stair_files::FILES_TABLE`.
pub(crate) const FILES_LABEL: &str = "files";

/// Fixed namespace of the derived `table_id`, so every controller derives the same id.
const TABLE_ID_NAMESPACE: Uuid = Uuid::from_u128(0x6669_6c65_7370_6861_7365_3135_6669_6c65);

/// The stamp never moves: the entry has one definition.
const FIXED_VERSION: u64 = 1;

/// Columns in id order: name, type, nullable. The stored S3 `key` is not served: only the
/// engine reads it, and a reader of `GET /tables/files` must not learn bucket layout.
const COLUMNS: [(&str, &str, bool); 8] = [
    ("path", "text", false),
    ("version", "text", false),
    ("size", "bigint", true),
    ("sha256", "text", true),
    ("content_type", "text", true),
    ("is_delete_marker", "boolean", false),
    ("created_at", "timestamptz", false),
    ("archived_at", "timestamptz", true),
];

/// Stable across restarts: derived from the org alone.
pub(crate) fn table_id(org: &OrgId) -> [u8; 16] {
    *Uuid::new_v5(&TABLE_ID_NAMESPACE, org.as_str().as_bytes()).as_bytes()
}

pub(crate) fn wire(org: &OrgId) -> pb::StairTable {
    pb::StairTable {
        table_id: table_id(org).to_vec(),
        physical: "relation:stair_files.files".to_owned(),
        definition_version: FIXED_VERSION,
        schema_revision: FIXED_VERSION,
        columns: COLUMNS
            .iter()
            .zip(1_u32..)
            .map(|((name, data_type, nullable), id)| pb::StairTableColumn {
                id,
                name: (*name).to_owned(),
                data_type: (*data_type).to_owned(),
                nullable: *nullable,
            })
            .collect(),
        key: vec!["version".to_owned()],
        write_mode: "upsert".to_owned(),
        barrier_open: false,
        catalog_revision: FIXED_VERSION,
        org_db_secret_ref: org_db_secret(org.as_str()).as_str().to_owned(),
        shape: Some(pb::stair_table::Shape::Operational(pb::OperationalShape {
            relation: Some(pb::PgRelationRef {
                schema: "stair_files".to_owned(),
                table: "files".to_owned(),
            }),
            mirror: None,
            synced: false,
        })),
        read_only: false,
        reader_secret: None,
        engine_owned: true,
        traces: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wire_entry_is_fixed_and_engine_owned() {
        let org = OrgId::new("acme".to_owned());
        let wire = wire(&org);
        assert_eq!(wire.table_id, table_id(&org).to_vec());
        assert_ne!(table_id(&org), table_id(&OrgId::new("other".to_owned())));
        assert!(wire.engine_owned);
        assert!(!wire.read_only);
        assert_eq!(wire.key, ["version"]);
        let names: Vec<_> = wire.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "path",
                "version",
                "size",
                "sha256",
                "content_type",
                "is_delete_marker",
                "created_at",
                "archived_at"
            ]
        );
        assert_eq!(wire.columns[0].id, 1);
        assert_eq!(wire.org_db_secret_ref, org_db_secret("acme").as_str());
    }
}
