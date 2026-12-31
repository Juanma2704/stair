// SPDX-License-Identifier: Apache-2.0
//! Physical names of declared Stair Tables (P12.24 § 1.5; NAMES owns every
//! physical name, D-RW9).

use stair_bridge::provision::{OrgRoles, org_tag};
use stair_bridge::{LakeTableRef, PgSchema, PrincipalId};
use stair_catalog::{OrgId, PgRelation, SecretName, TableId, TopicName};
use stair_log::StreamId;

use crate::deployment::Deployment;

/// `stair_{org_tag}`: the org's database.
pub(crate) fn org_database(org: &OrgId) -> String {
    format!("stair_{}", org_tag(org.as_str()))
}

/// `stair-org:{org}`: the database comment step 1 reads back (PD-RW12).
pub(crate) fn org_marker(org: &OrgId) -> String {
    format!("stair-org:{}", org.as_str())
}

/// `stair_lake`: the schema the sink writer owns Lake relations in.
pub(crate) fn writer_schema() -> PgSchema {
    PgSchema::new("stair_lake").expect("stair_lake is a plain identifier")
}

/// `{org database}.t_{table_id hex}`: the Iceberg table of one Lake table, in the org's
/// Lakekeeper namespace (P12.37 PD3).
pub(crate) fn lake_table(org: &OrgId, lr: TableId) -> LakeTableRef {
    LakeTableRef {
        namespace: org_database(org),
        table: format!("t_{}", lr.0.simple()),
    }
}

/// `{org database}.v_{folded name}`: the Iceberg table of one materialized view (P12.46 SA7).
pub(crate) fn view_table(org: &OrgId, view: &str) -> LakeTableRef {
    LakeTableRef {
        namespace: org_database(org),
        table: format!("v_{}", view.to_ascii_lowercase()),
    }
}

/// Fixed namespace of the principal ids, so every controller derives the same id for an org.
const PRINCIPAL_NAMESPACE: uuid::Uuid =
    uuid::Uuid::from_u128(0x6c61_6b65_6b65_6570_6572_636f_736d_6f73);

/// The org's Lakekeeper writer and reader principals (P12.37 PD9). The identity provider
/// creates them out of band with these ids as the token subject; Lakekeeper prefixes the
/// provider (`oidc~`). An id is a UUID derived from the role and the org.
pub(crate) fn lake_principals(org: &OrgId) -> (PrincipalId, PrincipalId) {
    let principal = |role: &str| {
        let id = uuid::Uuid::new_v5(
            &PRINCIPAL_NAMESPACE,
            format!("{role}:{}", org.as_str()).as_bytes(),
        );
        PrincipalId::new(format!("oidc~{id}"))
    };
    (principal("lake-writer"), principal("lake-reader"))
}

/// `lake-{principal}`: the secret that holds a Lakekeeper principal's client credential.
fn lake_catalog_secret(principal: &PrincipalId) -> SecretName {
    let safe: String = principal
        .as_str()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect();
    SecretName::parse(&format!("lake-{safe}")).expect("a principal id maps to a valid secret name")
}

/// The secret a catalog client logs in with: `None` when the deployment's catalog is
/// anonymous. The writer path passes the writer principal, the reader path the reader's.
pub(crate) fn catalog_secret_for(d: Deployment, principal: &PrincipalId) -> Option<SecretName> {
    (!d.anonymous_catalog()).then(|| lake_catalog_secret(principal))
}

/// The org's two operator-created login roles: `stair_{tag}_writer` and
/// `stair_{tag}_table_api`. The longest is 58 bytes.
pub(crate) fn org_roles(org: &OrgId, owner: &str) -> OrgRoles {
    let tag = org_tag(org.as_str());
    OrgRoles {
        owner: owner.to_owned(),
        writer: format!("stair_{tag}_writer"),
        table_api: format!("stair_{tag}_table_api"),
    }
}

/// `pg-{role}`: the secret that holds a role's password.
pub(crate) fn role_secret(role: &str) -> SecretName {
    SecretName::parse(&format!("pg-{role}")).expect("a role name is a valid secret name")
}

/// First segment of a Lake stream name.
pub(crate) const LAKE_SEGMENT: &str = "stair";
/// First segment of an output stream name.
pub(crate) const OUTPUT_SEGMENT: &str = "stream";

/// Why an org id cannot scope a stream name (D-LT7).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum OrgScopeError {
    #[error("org id must not contain `.`")]
    Dot,
    #[error("org id must not be `{LAKE_SEGMENT}` or `{OUTPUT_SEGMENT}`")]
    Reserved,
}

/// Refuses an org id that contains `.` or equals a first segment above, so that two orgs never
/// derive the same stream name and an org never derives a Lake or output name.
pub(crate) fn check_org_scope(org_id: &str) -> Result<(), OrgScopeError> {
    if org_id.contains('.') {
        return Err(OrgScopeError::Dot);
    }
    if org_id == LAKE_SEGMENT || org_id == OUTPUT_SEGMENT {
        return Err(OrgScopeError::Reserved);
    }
    Ok(())
}

/// `{org}.{source}.{name}`: the only place a source topic is derived. A source id and a stream
/// name are plain identifiers, so with the org id checked the name has exactly three segments.
pub(crate) fn source_topic(org: &OrgId, source: &str, stream: &str) -> TopicName {
    TopicName::new(format!("{}.{source}.{stream}", org.as_str()))
}

/// `stream.output.{org}.{provision}`, where `provision` is the org's reserved provision pipeline id.
pub(crate) fn output_stream(org: &OrgId, provision: u32) -> TopicName {
    TopicName::new(format!(
        "{OUTPUT_SEGMENT}.output.{}.{provision}",
        org.as_str()
    ))
}

/// `stair.{org_tag}.lake.{table_id hex}`: one stream per Lake table.
pub(crate) fn lake_stream(org: &OrgId, lr: TableId) -> TopicName {
    TopicName::new(format!(
        "{LAKE_SEGMENT}.{}.lake.{}",
        org_tag(org.as_str()),
        lr.0.simple()
    ))
}

/// The execution log's fixed table id in `org` (P21.1).
pub(crate) fn run_log_id(org: &OrgId) -> TableId {
    TableId(uuid::Uuid::from_bytes(stair_runlog::table_id(org.as_str())))
}

/// The log's one definition never changes: its `definition_version`.
pub(crate) const RUN_LOG_VERSION: u32 = 1;

/// The Lake log's stream: named as the stream of any other Lake table.
pub(crate) fn run_log_stream(org: &OrgId) -> TopicName {
    lake_stream(org, run_log_id(org))
}

/// `public."t_{table_id hex}"`: one relation per Operational table.
pub(crate) fn operational_relation(lr: TableId) -> PgRelation {
    PgRelation {
        schema: "public".to_owned(),
        table: format!("t_{}", lr.0.simple()),
    }
}

/// `{org}.cdc.{table_id hex}.g{generation}`: one CDC log stream per table generation (P12.38).
pub(crate) fn cdc_stream(org: &OrgId, lr: TableId, generation: u32) -> StreamId {
    StreamId::new(format!(
        "{}.cdc.{}.g{generation}",
        org.as_str(),
        lr.0.simple()
    ))
}

/// `{org database}.t_{table_id hex}_g{generation}`: the Iceberg mirror of one table generation.
pub(crate) fn mirror_table(org: &OrgId, lr: TableId, generation: u32) -> LakeTableRef {
    LakeTableRef {
        namespace: org_database(org),
        table: format!("t_{}_g{generation}", lr.0.simple()),
    }
}

/// `stair_{tag}_relay`: the org's CDC relay login role with replication (D-RW9, D-RW13).
pub(crate) fn relay_role(org: &OrgId) -> String {
    format!("stair_{}_relay", org_tag(org.as_str()))
}

/// `stair_{tag}_egress`: the org's egress progress login role, present when it has an integration layer
/// export (P12.36 PD7, D-RW9).
pub(crate) fn egress_role(org: &OrgId) -> String {
    format!("stair_{}_egress", org_tag(org.as_str()))
}

/// The org's one logical replication slot.
pub(crate) fn cdc_slot(org: &OrgId) -> String {
    format!("stair_{}_cdc_slot", org_tag(org.as_str()))
}

/// Which of the org's two explicit publications (CDC-L5, D-CDC15).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PublicationKind {
    /// Keyed tables: insert, update, delete and truncate.
    Main,
    /// Keyless tables: insert and truncate.
    Insert,
}

/// `stair_{tag}_cdc` for `Main`, `stair_{tag}_cdc_ins` for `Insert`.
pub(crate) fn cdc_publication(org: &OrgId, kind: PublicationKind) -> String {
    let tag = org_tag(org.as_str());
    match kind {
        PublicationKind::Main => format!("stair_{tag}_cdc"),
        PublicationKind::Insert => format!("stair_{tag}_cdc_ins"),
    }
}

/// The spec key of one generation's mirror `Materialize` spec; serving skips every such key.
pub(crate) const MIRROR_KEY_PREFIX: &str = "mirror-";

/// `mirror-g{generation}`.
pub(crate) fn mirror_key(generation: u32) -> String {
    format!("{MIRROR_KEY_PREFIX}g{generation}")
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    fn lr(n: u128) -> TableId {
        TableId(Uuid::from_u128(n))
    }

    #[test]
    fn an_org_id_with_a_dot_or_a_reserved_first_segment_is_refused() {
        for dotted in ["a.b", ".a", "a.", "acme.stream"] {
            assert_eq!(check_org_scope(dotted), Err(OrgScopeError::Dot), "{dotted}");
        }
        for reserved in ["stream", "stair"] {
            assert_eq!(
                check_org_scope(reserved),
                Err(OrgScopeError::Reserved),
                "{reserved}"
            );
        }
        for fine in ["acme", "streams", "stair2", "Acme-1"] {
            assert_eq!(check_org_scope(fine), Ok(()), "{fine}");
        }
    }

    #[test]
    fn source_topic_and_output_stream_have_their_exact_shapes() {
        let acme = OrgId::new("acme");

        assert_eq!(
            source_topic(&acme, "cnc", "state").as_str(),
            "acme.cnc.state"
        );
        assert_eq!(output_stream(&acme, 7).as_str(), "stream.output.acme.7");
    }

    #[test]
    fn cdc_names_have_their_exact_shapes_and_fit_postgres() {
        let acme = OrgId::new("acme");
        let lr = lr(0xab);

        assert_eq!(
            cdc_stream(&acme, lr, 2).as_str(),
            "acme.cdc.000000000000000000000000000000ab.g2"
        );
        assert_eq!(
            mirror_table(&acme, lr, 2).table,
            "t_000000000000000000000000000000ab_g2"
        );
        assert_eq!(mirror_key(2), "mirror-g2");
        let long = OrgId::new("x".repeat(255));
        for name in [
            relay_role(&long),
            cdc_slot(&long),
            cdc_publication(&long, PublicationKind::Main),
            cdc_publication(&long, PublicationKind::Insert),
        ] {
            assert!(name.len() <= 63, "{name}");
        }
        let main = cdc_publication(&acme, PublicationKind::Main);
        let insert = cdc_publication(&acme, PublicationKind::Insert);
        assert_eq!(insert, format!("{main}_ins"));
        assert!(
            main.starts_with("stair_acme_") && main.ends_with("_cdc"),
            "{main}"
        );
        assert_ne!(relay_role(&acme), org_roles(&acme, "owner").writer);
    }

    #[test]
    fn two_orgs_with_one_source_and_stream_derive_different_topics() {
        let one = source_topic(&OrgId::new("acme"), "cnc", "state");
        let other = source_topic(&OrgId::new("globex"), "cnc", "state");

        assert_ne!(one, other);
        assert_ne!(
            output_stream(&OrgId::new("acme"), 1),
            output_stream(&OrgId::new("acme"), 2)
        );
    }

    #[test]
    fn lake_ns_table_is_in_the_org_namespace_and_named_after_the_table_id() {
        let table = lake_table(&OrgId::new("acme"), lr(0xab));

        assert_eq!(table.namespace, org_database(&OrgId::new("acme")));
        assert_eq!(table.table, format!("t_{}", lr(0xab).0.simple()));
    }

    #[test]
    fn lake_ns_principals_are_distinct_per_role_and_per_org() {
        let (writer_a, reader_a) = lake_principals(&OrgId::new("acme"));
        let (writer_b, reader_b) = lake_principals(&OrgId::new("globex"));

        let ids = [&writer_a, &reader_a, &writer_b, &reader_b];
        for (i, one) in ids.iter().enumerate() {
            for other in &ids[i + 1..] {
                assert_ne!(one.as_str(), other.as_str());
            }
        }
    }

    /// `cloud` OAuth2 principals use these subjects; a change here needs a matching change in
    /// the identity provider.
    #[test]
    fn lake_ns_principal_ids_are_stable() {
        let (writer, reader) = lake_principals(&OrgId::new("org-a"));

        assert_eq!(writer.as_str(), "oidc~6dc642d0-68f7-5816-8726-5c0c1c3fda66");
        assert_eq!(reader.as_str(), "oidc~ba362bdf-14d7-5f2d-b195-a9b4ff01c287");
    }

    #[test]
    fn lake_stream_is_the_org_tag_and_the_lr_hex() {
        let stream = lake_stream(&OrgId::new("acme"), lr(0xab));

        assert_eq!(
            stream.as_str(),
            format!("stair.{}.lake.{:032x}", org_tag("acme"), 0xab_u128)
        );
        assert!(stream.as_str().starts_with("stair.acme_"));
    }

    #[test]
    fn two_tables_and_two_orgs_get_distinct_streams() {
        let acme = OrgId::new("acme");

        assert_ne!(lake_stream(&acme, lr(1)), lake_stream(&acme, lr(2)));
        assert_ne!(
            lake_stream(&acme, lr(1)),
            lake_stream(&OrgId::new("globex"), lr(1))
        );
    }

    fn long_org() -> OrgId {
        OrgId::new("x".repeat(200))
    }

    #[test]
    fn every_storage_name_is_plain_secret_safe_and_fits_63_bytes() {
        let orgs = [
            OrgId::new("north-west"),
            long_org(),
            OrgId::new(format!("{}a", "y".repeat(24))),
            OrgId::new(format!("{}b", "y".repeat(24))),
        ];

        for org in &orgs {
            let roles = org_roles(org, "owner");
            let names = [
                org_database(org),
                roles.writer.clone(),
                roles.table_api.clone(),
            ];
            for name in names {
                assert!(name.len() <= 63, "{name}");
                assert!(stair_bridge::is_plain_identifier(&name), "{name}");
                let secret = role_secret(&name);
                assert_eq!(secret.as_str(), format!("pg-{name}"));
            }
        }
    }

    #[test]
    fn two_orgs_sharing_a_prefix_get_distinct_database_and_role_names() {
        let first = OrgId::new(format!("{}a", "y".repeat(24)));
        let second = OrgId::new(format!("{}b", "y".repeat(24)));

        assert_ne!(org_database(&first), org_database(&second));
        assert_ne!(
            org_roles(&first, "o").writer,
            org_roles(&second, "o").writer
        );
        assert_ne!(
            org_roles(&first, "o").table_api,
            org_roles(&second, "o").table_api
        );
        assert_ne!(
            role_secret(&org_roles(&first, "o").writer),
            role_secret(&org_roles(&second, "o").writer)
        );
    }

    #[test]
    fn names_carry_no_legacy_prefix() {
        let acme = OrgId::new("acme");
        let roles = org_roles(&acme, "owner");
        for name in [
            org_database(&acme),
            roles.writer,
            roles.table_api,
            relay_role(&acme),
        ] {
            assert!(name.starts_with("stair_"), "{name}");
        }
    }

    #[test]
    fn marker_and_schema_follow_the_program_names() {
        assert_eq!(org_marker(&OrgId::new("acme")), "stair-org:acme");
        assert_eq!(writer_schema().as_str(), "stair_lake");
        assert_eq!(org_roles(&OrgId::new("acme"), "owner").owner, "owner");
    }

    #[test]
    fn operational_relation_is_public_t_and_the_lr_hex() {
        let relation = operational_relation(lr(0xab));

        assert_eq!(relation.schema, "public");
        assert_eq!(relation.table, format!("t_{:032x}", 0xab_u128));
    }
}
