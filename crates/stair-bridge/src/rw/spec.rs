// SPDX-License-Identifier: Apache-2.0
//! Provision and Sink desired-state types. Fingerprint-stable: `BTreeMap` / ordered `Vec` only.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::ids::{ColumnName, ObjectName, OrgId, TopicName};
use crate::secret::SecretRef;
use crate::write::WriteMode;

/// RisingWave `KEY ENCODE` clause. Only `TEXT` is emitted today.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum KeyEncode {
    /// `KEY ENCODE TEXT` — single-column upsert key.
    Text,
}

impl KeyEncode {
    /// SQL token after `KEY ENCODE`.
    pub const fn as_sql(self) -> &'static str {
        match self {
            Self::Text => "TEXT",
        }
    }
}

/// Graph-B Kafka WITH credentials. Topic lives on [`RwObjectSpec::KafkaSink`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct KafkaConnect {
    /// `properties.bootstrap.server`
    pub bootstrap_servers: String,
    /// `properties.security.protocol`
    pub security_protocol: Option<String>,
    /// `properties.sasl.mechanism`
    pub sasl_mechanism: Option<String>,
    /// `properties.sasl.username`
    pub sasl_username: Option<String>,
    /// `properties.sasl.password` — [`SecretRef::Named`] on the wire.
    /// `None` means no password WITH option (empty names cannot be a [`crate::SecretName`]).
    #[serde(default)]
    pub sasl_password: Option<SecretRef>,
}

impl KafkaConnect {
    /// Field-wise constructor. `sasl_password` must be [`SecretRef::Named`]
    /// in any value that will be serialized.
    pub fn new(
        bootstrap_servers: impl Into<String>,
        security_protocol: Option<String>,
        sasl_mechanism: Option<String>,
        sasl_username: Option<String>,
        sasl_password: Option<SecretRef>,
    ) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.into(),
            security_protocol,
            sasl_mechanism,
            sasl_username,
            sasl_password,
        }
    }
}

/// Connector identity for Iceberg SOURCE/SINK DDL. Sibling of [`KafkaConnect`]:
/// a struct beside its renderer, not a Provision payload.
///
/// Three non-secret strings. No [`SecretRef`], no `s3.*`, no token. Not added
/// to [`RwObjectSpec`]. `catalog_uri` is used as given — P4.1 already stripped
/// the trailing slash on `IcebergConfig`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergConnect {
    /// `warehouse.path`
    pub warehouse: String,
    /// `catalog.name`
    pub catalog_name: String,
    /// `catalog.uri`. Used as given; do not strip a trailing slash here.
    pub catalog_uri: String,
}

impl IcebergConnect {
    /// Field-wise constructor. All three values are non-secret.
    pub fn new(
        warehouse: impl Into<String>,
        catalog_name: impl Into<String>,
        catalog_uri: impl Into<String>,
    ) -> Self {
        Self {
            warehouse: warehouse.into(),
            catalog_name: catalog_name.into(),
            catalog_uri: catalog_uri.into(),
        }
    }
}

impl fmt::Display for IcebergConnect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "warehouse={} catalog_name={} catalog_uri={}",
            self.warehouse, self.catalog_name, self.catalog_uri
        )
    }
}

/// Inputs for Iceberg sink WITH options that are not connector identity.
/// File-size and expiry numbers are borrowed from the cold policy by the
/// caller; this module does not compute them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IcebergSinkRender<'a> {
    /// Selects `type` / `force_append_only` / `primary_key`.
    pub write: &'a WriteMode,
    /// RW `commit_checkpoint_interval`.
    pub commit_checkpoint_interval: u32,
    /// RW `compaction_interval_sec`.
    pub compaction_interval_secs: u64,
    /// RW `compaction.delete_files_count_threshold`. Upsert only, when `Some`.
    pub delete_files_threshold: Option<u32>,
    /// RW `compaction.target_file_size_mb`. Borrowed from the cold policy.
    pub target_file_size_mb: u64,
    /// RW `snapshot_expiration_max_age_millis`. Borrowed from the cold policy.
    pub snapshot_max_age_ms: u64,
    /// RW `snapshot_expiration_retain_last`. Borrowed from the cold policy.
    pub snapshot_retain_last: u32,
}

/// Closed parse-model scalar. Nested JSON paths are not a renderer concern.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ParseType {
    /// `"payload" ->> 'p'` → VARCHAR.
    Str,
    /// `("payload" -> 'p')::BIGINT`.
    Int,
    /// `("payload" -> 'p')::DOUBLE PRECISION`.
    Float,
    /// `("payload" -> 'p')::BOOLEAN`.
    Bool,
    /// `"payload" -> 'p'` → JSONB. No `jsonb_typeof` guard.
    Json,
    /// `to_timestamp((… ->> 'p')::DOUBLE PRECISION / 1000.0)` → TIMESTAMPTZ.
    UnixMs,
    /// `to_timestamp((… ->> 'p')::DOUBLE PRECISION)` → TIMESTAMPTZ.
    UnixS,
    /// `("payload" ->> 'p')::TIMESTAMPTZ`.
    TimestampTz,
}

/// One projected column of a [`RwObjectSpec::ParseTable`] / [`RwObjectSpec::ParseSink`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ParseField {
    /// Result column name.
    pub name: ColumnName,
    /// One top-level JSON object key. Rendered as a SQL literal.
    pub path: String,
    /// Projection and `jsonb_typeof` kind.
    pub ty: ParseType,
    /// `true` → `jsonb_exists` (and typeof, except [`ParseType::Json`]).
    pub required: bool,
    /// When set, `path` is subtracted from the `_record_id` payload pre-image (D8).
    pub encrypt_key: Option<String>,
}

impl ParseField {
    /// Field-wise constructor. This crate does not infer types or paths.
    pub fn new(
        name: ColumnName,
        path: impl Into<String>,
        ty: ParseType,
        required: bool,
        encrypt_key: Option<String>,
    ) -> Self {
        Self {
            name,
            path: path.into(),
            ty,
            required,
            encrypt_key,
        }
    }
}

/// One RisingWave object Stair may create.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RwObjectSpec {
    /// Org database `{org}`.
    Database {
        /// Organisation; also the database name.
        org: OrgId,
    },
    /// `staging` / `public`.
    Schema {
        /// Schema to ensure.
        name: super::ids::SchemaName,
    },
    /// Kafka key–payload connector TABLE in `public` (D2). No relational columns.
    SourceStreamTable {
        /// Bare object name (schema `public`).
        name: ObjectName,
        /// Kafka topic the connector reads (`{source}.{stream}`).
        topic: TopicName,
    },
    /// Parse TABLE (D3 / P2.12 D1). Binding.hot. Not `APPEND ONLY`.
    ParseTable {
        /// Bare object name (schema `public`).
        name: ObjectName,
        /// Project the Kafka key under this column name, when present.
        key: Option<ColumnName>,
        /// Ordered parse fields. Not a map: fingerprint-stable (P1.2 §4.2).
        fields: Vec<ParseField>,
    },
    /// Internal `SINK INTO` filling a [`Self::ParseTable`] (D3 / P2.12 D1).
    ParseSink {
        /// Stair-authored sink name (`{into}__sink_into`).
        name: ObjectName,
        /// Must equal the parse TABLE `name`.
        into: ObjectName,
        /// Must name a [`Self::SourceStreamTable`] in the same plan.
        from: ObjectName,
        /// Project the Kafka key under this column name, when present.
        key: Option<ColumnName>,
        /// Must equal the paired parse TABLE `fields` (plan `SpecError`).
        fields: Vec<ParseField>,
    },
    /// Org-authored stream workflow MV. `select_sql` is opaque (tokens already expanded).
    StreamWorkflowMv {
        /// Bare object name (schema `public`).
        name: ObjectName,
        /// `SELECT …` body, wrapped by the renderer.
        select_sql: String,
    },
    /// Kafka sink. Credentials are on [`KafkaConnect`], not here.
    KafkaSink {
        /// Sink name (schema `public`).
        name: ObjectName,
        /// Source MV.
        from: ObjectName,
        /// Destination topic.
        topic: TopicName,
        /// SELECT-list fragments (`*`, expressions). Not identifiers.
        columns: Vec<String>,
        /// Upsert key columns (`primary_key` WITH option).
        upsert: Vec<String>,
        /// Optional `KEY ENCODE` clause.
        key_encode: Option<KeyEncode>,
    },
}

/// Relation kind for `rw_catalog` probes and `DROP`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RwObjectKind {
    /// `rw_catalog.rw_tables` / `DROP TABLE`.
    Table,
    /// `rw_catalog.rw_materialized_views` / `DROP MATERIALIZED VIEW`.
    MaterializedView,
    /// `rw_catalog.rw_sinks` / `DROP SINK`.
    Sink,
    /// `rw_catalog.rw_views` / `DROP VIEW`.
    View,
    /// `rw_catalog.rw_sources` / `DROP SOURCE`.
    Source,
}

/// What the worker does with one plan step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ProvisionAction {
    /// `CREATE … IF NOT EXISTS`.
    Ensure,
    /// `DROP … CASCADE` then create (`stream_workflow_mv` only).
    Recreate,
}

/// One ordered step of a [`ProvisionPlan`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ProvisionStep {
    /// Object to ensure or recreate.
    pub target: RwObjectSpec,
    /// Controller-decided action.
    pub action: ProvisionAction,
    /// Stream-workflow MV dependencies that must exist first.
    pub depends_on: Vec<ObjectName>,
}

impl ProvisionStep {
    /// Build a step.
    pub fn new(target: RwObjectSpec, action: ProvisionAction, depends_on: Vec<ObjectName>) -> Self {
        Self {
            target,
            action,
            depends_on,
        }
    }
}

/// Topologically ordered provision work for one org.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ProvisionPlan {
    /// Organisation this plan belongs to.
    pub org: OrgId,
    /// Steps in execution order.
    pub steps: Vec<ProvisionStep>,
}

impl ProvisionPlan {
    /// Build a plan.
    pub fn new(org: OrgId, steps: Vec<ProvisionStep>) -> Self {
        Self { org, steps }
    }
}

const fn default_output_topic_partitions() -> u32 {
    1
}

/// `config_blob` payload for a Provision task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ProvisionConfig {
    /// Ordered DDL plan.
    pub plan: ProvisionPlan,
    /// Kafka WITH credentials, or `None` when no Kafka sink is in the plan.
    pub kafka: Option<KafkaConnect>,
    /// `CREATE` partition count for Kafka sink topics this plan names.
    /// Omitted on the wire → `1` so existing blobs still decode.
    #[serde(default = "default_output_topic_partitions")]
    pub output_topic_partitions: u32,
}

impl ProvisionConfig {
    /// Build a config blob payload.
    pub fn new(
        plan: ProvisionPlan,
        kafka: Option<KafkaConnect>,
        output_topic_partitions: u32,
    ) -> Self {
        Self {
            plan,
            kafka,
            output_topic_partitions,
        }
    }
}

/// Cold-mirror readability for one table. Cutoff does not travel (P4.14 D8).
///
/// Snake_case on the wire. Unknown values are a decode error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ColdReadState {
    /// No rebuild in progress.
    Clean,
    /// Rebuild in progress. The worker treats this as `NotReady`.
    Rebuilding,
}

/// Iceberg identity plus [`ColdReadState`] for one mirrored table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ColdTable {
    /// Iceberg namespace path. The producer fills this from `NamespaceLayout::table`.
    pub namespace: Vec<String>,
    /// Iceberg table name inside [`Self::namespace`].
    pub name: String,
    /// Rebuild mark. No cutoff.
    pub state: ColdReadState,
}

impl ColdTable {
    /// Field-wise constructor.
    pub fn new(namespace: Vec<String>, name: impl Into<String>, state: ColdReadState) -> Self {
        Self {
            namespace,
            name: name.into(),
            state,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rw::ids::SchemaName;

    fn sample_config() -> ProvisionConfig {
        ProvisionConfig::new(
            ProvisionPlan::new(
                OrgId::new("acme"),
                vec![
                    ProvisionStep::new(
                        RwObjectSpec::Database {
                            org: OrgId::new("acme"),
                        },
                        ProvisionAction::Ensure,
                        vec![],
                    ),
                    ProvisionStep::new(
                        RwObjectSpec::Schema {
                            name: SchemaName::Staging,
                        },
                        ProvisionAction::Ensure,
                        vec![],
                    ),
                    ProvisionStep::new(
                        RwObjectSpec::SourceStreamTable {
                            name: ObjectName::new("fanuc_execution"),
                            topic: TopicName::new("fanuc.execution"),
                        },
                        ProvisionAction::Ensure,
                        vec![],
                    ),
                    ProvisionStep::new(
                        RwObjectSpec::ParseTable {
                            name: ObjectName::new("execution"),
                            key: Some(ColumnName::new("machine_id")),
                            fields: vec![ParseField::new(
                                ColumnName::new("mode"),
                                "mode",
                                ParseType::Str,
                                true,
                                None,
                            )],
                        },
                        ProvisionAction::Ensure,
                        vec![],
                    ),
                    ProvisionStep::new(
                        RwObjectSpec::ParseSink {
                            name: ObjectName::new("execution__sink_into"),
                            into: ObjectName::new("execution"),
                            from: ObjectName::new("fanuc_execution"),
                            key: Some(ColumnName::new("machine_id")),
                            fields: vec![ParseField::new(
                                ColumnName::new("mode"),
                                "mode",
                                ParseType::Str,
                                true,
                                None,
                            )],
                        },
                        ProvisionAction::Ensure,
                        vec![ObjectName::new("fanuc_execution")],
                    ),
                    ProvisionStep::new(
                        RwObjectSpec::StreamWorkflowMv {
                            name: ObjectName::new("orders_view"),
                            select_sql: "SELECT * FROM public.execution".to_string(),
                        },
                        ProvisionAction::Ensure,
                        vec![ObjectName::new("execution")],
                    ),
                    ProvisionStep::new(
                        RwObjectSpec::KafkaSink {
                            name: ObjectName::new("orders_view_sink_kafka"),
                            from: ObjectName::new("orders_view"),
                            topic: TopicName::new("stream.workflow.acme"),
                            columns: vec!["*".to_string()],
                            upsert: vec!["id".to_string()],
                            key_encode: Some(KeyEncode::Text),
                        },
                        ProvisionAction::Ensure,
                        vec![],
                    ),
                ],
            ),
            Some(KafkaConnect::new(
                "broker:9092",
                Some("SASL_SSL".to_string()),
                Some("PLAIN".to_string()),
                Some("user".to_string()),
                Some(SecretRef::named("kafka-sasl")),
            )),
            1,
        )
    }

    #[test]
    fn spec_encoding_is_canonical() {
        let config = sample_config();
        let first = serde_json::to_vec(&config).expect("encode");
        let decoded: ProvisionConfig = serde_json::from_slice(&first).expect("decode");
        let second = serde_json::to_vec(&decoded).expect("re-encode");
        assert_eq!(first, second, "re-encode must be byte-identical");

        let spec = RwObjectSpec::StreamWorkflowMv {
            name: ObjectName::new("v"),
            select_sql: "SELECT 1".to_string(),
        };
        let a = serde_json::to_vec(&spec).expect("spec");
        let b: RwObjectSpec = serde_json::from_slice(&a).expect("spec decode");
        assert_eq!(serde_json::to_vec(&b).expect("spec re"), a);

        let raw = RwObjectSpec::SourceStreamTable {
            name: ObjectName::new("fanuc_execution"),
            topic: TopicName::new("fanuc.execution"),
        };
        let ca = serde_json::to_vec(&raw).expect("source stream");
        let cb: RwObjectSpec = serde_json::from_slice(&ca).expect("source stream decode");
        assert_eq!(serde_json::to_vec(&cb).expect("source stream re"), ca);
        let raw_json = serde_json::to_string(&raw).expect("source stream json");
        assert!(
            raw_json.contains("SourceStreamTable"),
            "serde tag must be SourceStreamTable, got {raw_json}"
        );
        assert!(
            !raw_json.contains("ConnectorTable"),
            "must not serialize as ConnectorTable: {raw_json}"
        );
        assert!(
            !raw_json.contains("SourceTable"),
            "must not serialize as SourceTable: {raw_json}"
        );
        assert!(
            !raw_json.contains("columns"),
            "SourceStreamTable must not carry columns: {raw_json}"
        );

        let parse_table = RwObjectSpec::ParseTable {
            name: ObjectName::new("execution"),
            key: None,
            fields: vec![ParseField::new(
                ColumnName::new("mode"),
                "mode",
                ParseType::Str,
                true,
                None,
            )],
        };
        let pa = serde_json::to_vec(&parse_table).expect("parse table");
        let pb: RwObjectSpec = serde_json::from_slice(&pa).expect("parse table decode");
        assert_eq!(serde_json::to_vec(&pb).expect("parse table re"), pa);
        let table_json = serde_json::to_string(&parse_table).expect("parse table json");
        assert!(
            table_json.contains("ParseTable"),
            "serde tag must be ParseTable, got {table_json}"
        );
        assert!(
            !table_json.contains("ParseMv"),
            "must not serialize as ParseMv: {table_json}"
        );

        let parse_sink = RwObjectSpec::ParseSink {
            name: ObjectName::new("execution__sink_into"),
            into: ObjectName::new("execution"),
            from: ObjectName::new("fanuc_execution"),
            key: None,
            fields: vec![ParseField::new(
                ColumnName::new("mode"),
                "mode",
                ParseType::Str,
                true,
                None,
            )],
        };
        let sa = serde_json::to_vec(&parse_sink).expect("parse sink");
        let sb: RwObjectSpec = serde_json::from_slice(&sa).expect("parse sink decode");
        assert_eq!(serde_json::to_vec(&sb).expect("parse sink re"), sa);
        let sink_json = serde_json::to_string(&parse_sink).expect("parse sink json");
        assert!(
            sink_json.contains("ParseSink"),
            "serde tag must be ParseSink, got {sink_json}"
        );

        let plan = config.plan.clone();
        let pa = serde_json::to_vec(&plan).expect("plan");
        let pb: ProvisionPlan = serde_json::from_slice(&pa).expect("plan decode");
        assert_eq!(serde_json::to_vec(&pb).expect("plan re"), pa);
    }

    #[test]
    fn stored_join_mv_history_table_sink_into_tags_are_not_decoded() {
        for json in [
            r#"{"JoinMv":{"name":"v","select_sql":"SELECT 1"}}"#,
            r#"{"HistoryTable":{"name":"v"}}"#,
            r#"{"SinkInto":{"name":"s","from":"v","into":"v"}}"#,
            r#"{"SourceTable":{"name":"orders","topic":"acme.orders","columns":[]}}"#,
            r#"{"ConnectorTable":{"name":"orders","topic":"acme.orders","columns":[]}}"#,
            r#"{"ParseMv":{"name":"execution","from":"fanuc_execution","key":null,"fields":[]}}"#,
        ] {
            let err = serde_json::from_str::<RwObjectSpec>(json).expect_err("old tag");
            let msg = err.to_string();
            assert!(
                msg.contains("unknown variant"),
                "expected unknown-variant for {json}, got {msg}"
            );
        }
    }

    #[test]
    fn named_secret_survives_config_blob() {
        let json = serde_json::to_string(&sample_config()).expect("json");
        assert!(!json.contains("Literal"));
        assert!(json.contains("kafka-sasl"));
    }

    #[test]
    fn provision_config_omitted_output_partitions_defaults_to_one() {
        let raw = serde_json::json!({
            "plan": {"org": "acme", "steps": []},
            "kafka": null
        });
        let decoded: ProvisionConfig = serde_json::from_value(raw).expect("decode");
        assert_eq!(decoded.output_topic_partitions, 1);
    }

    fn sample_iceberg() -> IcebergConnect {
        IcebergConnect::new(
            "stair-engine-warehouse",
            "lakekeeper",
            "http://lakekeeper:8181/catalog",
        )
    }

    #[test]
    fn iceberg_connect_encoding_is_canonical() {
        let connect = sample_iceberg();
        let first = serde_json::to_vec(&connect).expect("encode");
        let decoded: IcebergConnect = serde_json::from_slice(&first).expect("decode");
        let second = serde_json::to_vec(&decoded).expect("re-encode");
        assert_eq!(first, second);
        let json = serde_json::to_string(&connect).expect("json");
        assert!(!json.contains("SecretRef"));
        assert!(!json.contains("token"));
        assert!(!json.contains("s3."));
    }
}
