// SPDX-License-Identifier: Apache-2.0
//! RisingWave module: types, render, session, write, errors.
//!
//! Public names are re-exported from the crate root.

mod error;
mod exec;
mod ids;
mod render;
mod spec;
mod write;

#[cfg(feature = "client")]
mod session;

pub use error::RwError;
pub use exec::{ObservedColumn, Row, RwExecutor, columns_of, object_exists, relation_columns};
pub use ids::{DbName, RwObject, SchemaName};
pub use render::{
    ColdIdentity, MAX_ROWS_PER_INSERT, Statement, render_add_column, render_alter_column_type,
    render_columns_of, render_completeness, render_create_database, render_create_schema,
    render_create_table, render_drop, render_drop_legacy_stream1, render_flush,
    render_iceberg_compaction_schedule, render_iceberg_compactor_count, render_iceberg_sink,
    render_iceberg_source, render_insert, render_insert_select, render_kafka_sink,
    render_max_rw_timestamp, render_object_exists, render_object_exists_legacy_stream1,
    render_parse_sink, render_parse_table, render_relation_columns, render_rename_table,
    render_row_exists, render_source_stream_table, render_stream_workflow_mv,
};
pub use spec::{
    ColdReadState, ColdTable, IcebergConnect, IcebergSinkRender, KafkaConnect, KeyEncode,
    ParseField, ParseType, ProvisionAction, ProvisionConfig, ProvisionPlan, ProvisionStep,
    RwObjectKind, RwObjectSpec,
};
pub use write::RwRowWriter;

#[cfg(feature = "client")]
pub use write::LazyRw;

#[cfg(feature = "client")]
pub use session::{RwAdmin, RwConfig, RwSession};

#[cfg(any(test, feature = "test-util"))]
pub use exec::Recorder;
