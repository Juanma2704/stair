// SPDX-License-Identifier: Apache-2.0
//! Outbound connections. One module per external system; RisingWave is first.
//!
//! Default features are driverless: ids, secrets, column types, provision
//! specs, SQL rendering, [`RwExecutor`], and the [`Ddl`] / [`Store`] writer traits. The `client`
//! feature opens a pgwire session. `kafka-admin` / `kafka` open the Stair
//! Kafka client. `postgres` opens a serving-Postgres session. `iceberg` opens
//! the Lakekeeper REST catalog client.
//!
//! `lib.rs` is a manifest. Public names are re-exported flat.

#![warn(missing_docs)]

#[cfg(feature = "s3")]
mod files_s3;
pub mod iceberg;
mod ids;
mod lake_log;
mod retry;
mod rw;
mod s3;
mod secret;
mod task;
mod types;
mod write;

#[cfg(any(test, feature = "test-util"))]
mod test_util;

#[cfg(any(feature = "client", feature = "postgres"))]
mod ssl;

#[cfg(feature = "kafka-admin")]
mod kafka;

#[cfg(any(feature = "kafka", feature = "postgres"))]
mod stored_position;

#[cfg(feature = "postgres")]
mod postgres;

#[cfg(feature = "postgres")]
pub mod egress_policy;

#[cfg(feature = "postgres")]
pub mod tls;

/// P12.38 CDC relay: replication session, `pgoutput` messages, the relay role's progress record.
/// A module, not flat re-exports: `Progress` and `Position` already name the writer's types.
#[cfg(feature = "cdc")]
pub mod cdc;

#[cfg(feature = "pglog")]
mod pglog;

#[cfg(feature = "metrics")]
mod metrics;
#[cfg(feature = "metrics")]
pub use metrics::init as init_metrics;

pub use iceberg::{CatalogName, IcebergAuth, IcebergConfig, IcebergError, LakeTableRef};
pub use ids::{ColumnName, ObjectName, OrgId, TopicName, is_plain_identifier};
pub use lake_log::{LakeKafkaProfile, LakeLogKind, LakeLogKindError};
pub use retry::RetryHint;
pub use rw::{
    ColdIdentity, ColdReadState, ColdTable, DbName, IcebergConnect, IcebergSinkRender,
    KafkaConnect, KeyEncode, MAX_ROWS_PER_INSERT, ObservedColumn, ParseField, ParseType,
    ProvisionAction, ProvisionConfig, ProvisionPlan, ProvisionStep, Row, RwError, RwExecutor,
    RwObject, RwObjectKind, RwObjectSpec, RwRowWriter, SchemaName, Statement, columns_of,
    object_exists, relation_columns, render_add_column, render_alter_column_type,
    render_columns_of, render_completeness, render_create_database, render_create_schema,
    render_create_table, render_drop, render_drop_legacy_stream1, render_flush,
    render_iceberg_compaction_schedule, render_iceberg_compactor_count, render_iceberg_sink,
    render_iceberg_source, render_insert, render_insert_select, render_kafka_sink,
    render_max_rw_timestamp, render_object_exists, render_object_exists_legacy_stream1,
    render_parse_sink, render_parse_table, render_relation_columns, render_rename_table,
    render_row_exists, render_source_stream_table, render_stream_workflow_mv,
};
pub use s3::{S3Keys, S3Storage};
pub use secret::{
    CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER, OrgSecretError, OrgSecrets, Secret, SecretError,
    SecretName, SecretRef, SecretSource,
};
pub use task::{
    BatchConfig, LoopCadence, LoopColdStart, SINK_FLUSH_BUDGET_CEILING, SINK_ROW_BUDGET,
    SinkConfig, TableRead, cadence_fits,
};
pub use types::{Column, ColumnType, Value};

#[cfg(feature = "crypto")]
pub use secret::{KeyError, SecretKey, scram_verifier};
pub use write::{
    ApplyMode, BeforeCommit, ClaimError, ClaimRequest, Commit, CommitError, Committed, Ddl,
    DiscoveredColumn, EgressClaim, EgressCommit, EgressStore, EgressTable, KEY_INDEX_CONFLICT,
    KeyColumns, KeyEntry, KeyIndexStore, KeyIndexWrite, LogicalColumn, LogicalType, Op, Parked,
    PartitionProgress, PartitionState, PlannedOp, Position, Progress, ProgressStore, Reason,
    SeedError, SeedStart, State, Store, StoredPayload, StoredPosition, TableOps, WriteError,
    WriteMode, batch_upserts,
};

#[cfg(any(feature = "client", feature = "postgres"))]
pub use ssl::SslMode;

#[cfg(feature = "client")]
pub use rw::{LazyRw, RwAdmin, RwConfig, RwSession};

#[cfg(feature = "postgres")]
pub use postgres::{
    BIND_VERSION, Cell, KeyId, LeadCheck, MAX_PRINCIPAL_ID_BYTES, MetaMode, PgConfig, PgProvision,
    PgSchema, PgSession, PgStore, PgWriter, RelationColumn, SessionBinding, SessionLead,
    SessionMode, decode_stored_payload,
};

#[cfg(feature = "postgres")]
pub use egress_policy::{EgressPolicy, EgressRefusal, endpoint_host};

#[cfg(feature = "postgres")]
pub use postgres::table_sql;

#[cfg(feature = "postgres")]
pub use postgres::dml;

#[cfg(feature = "postgres")]
pub use postgres::probe;

#[cfg(feature = "postgres")]
pub use postgres::app_login;

#[cfg(feature = "postgres")]
pub use postgres::provision;

#[cfg(feature = "postgres")]
pub use postgres::schedule;

#[cfg(feature = "postgres")]
pub use postgres::synced;

#[cfg(feature = "kafka-admin")]
pub use kafka::{GroupId, KafkaConfig, KafkaError, KafkaProvision, RawBytes, TopicConfig};

#[cfg(all(feature = "kafka", feature = "test-util"))]
pub use kafka::unique_stream_name;

#[cfg(feature = "kafka")]
pub use kafka::{
    Codec, ConsumedMessage, KafkaConsumer, KafkaLog, KafkaProducer, Partition, Payload, RawMessage,
    SerializedMessage, StartOffset, Topic, TopicRegistry, boundary_offset, stored_boundary,
    to_log_record, topic_instance,
};

#[cfg(all(feature = "pglog", any(test, feature = "test-util")))]
pub use pglog::PgLogFaults;
#[cfg(feature = "pglog")]
pub use pglog::{PgLog, PgLogConfig, PgLogError};

#[cfg(feature = "s3")]
pub use files_s3::{FilesS3Config, Presigned, S3Blobs, S3ConfigError, S3Fault};
#[cfg(feature = "iceberg")]
pub use iceberg::{
    AddColumn, IcebergCatalog, NamespaceCreated, NamespaceDropped, NamespaceIdent,
    ORPHAN_AGE_FLOOR, PinPolicy, PinReason, PrincipalId, ResetOutcome, SnapshotPin, Table,
    TableCreated, TableCreation, TableIdent, TableLayoutStats, layout_stats, parse_namespace,
    parse_table_ref, select_pin, stale_rebuild_tags,
};

#[cfg(any(test, feature = "test-util"))]
pub use rw::Recorder;

#[cfg(any(test, feature = "test-util"))]
pub use test_util::{FakeStore, InjectedFault, StoredFence, stored_position};
#[cfg(any(test, feature = "test-util"))]
pub use write::{RecordedWrite, RecordingWriter};
