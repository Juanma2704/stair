// SPDX-License-Identifier: Apache-2.0
//! One lowering from an org document to three [`ApplySpec`]s (P7.6 D6, D10–D13;
//! P12.24 PD-RW20). Pure: no store, no RPC, no clock.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::ops::ControlFlow;

use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use sqlparser::ast::{Expr, visit_expressions};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use stair_batch::{RunContext, TimestampUs, compile};
use stair_bridge::LakeTableRef;
use stair_catalog::{OrgId, Parallelism, SinkRef, TaskSpec, TopicName};
use stair_org::{
    BatchInput, BatchWork, IcebergName, MaterializedView, OrgDocument, OrgLogin, ParseTable,
    PostgresParams, Refresh, Sink, SinkKind, SinkParams, SourceTable, SslMode, StreamTable,
    SyncTarget, SyncedTable,
};

use super::function::is_run_later_call;
use super::ids::{IdError, PipelineIds, sequential_spec_ids};
use super::synced::column_type;
use crate::deployment::Deployment;
use crate::names::storage::{
    catalog_secret_for, lake_principals, lake_table, org_roles, output_stream, role_secret,
    source_topic, view_table,
};
use crate::provision::{DeclaredKind, DeclaredTable, live_columns};
use crate::{ApplySpec, CreateType, SpecEntry};
use stair_usage::{Subject, TableId as UsageTableId};
use uuid::Uuid;

/// Three pipelines. Sink and parse are `None` when the document produces no such
/// pipeline. Provision is always present and holds the one `OrgStore` spec.
#[derive(Debug, Clone, PartialEq)]
pub struct Lowered {
    /// Provision `ApplySpec`: the one inert `OrgStore` spec.
    pub provision: ApplySpec,
    /// Sink `ApplySpec` when a `KafkaSink` is derived.
    pub sink: Option<ApplySpec>,
    /// Parse `ApplySpec`: one `Parse` spec per Parse table (P12.2 PD10).
    pub parse: Option<ApplySpec>,
}

/// Why [`lower`] refused. Decode errors stay with the caller.
#[derive(Debug, thiserror::Error)]
pub enum LowerError {
    /// Spec-id block overflow.
    #[error(transparent)]
    Id(#[from] IdError),
    /// A table the sink serves has no declared key and is not a keyless Parse table.
    #[error("table `{name}` has no derivable key")]
    Unkeyed {
        /// Table name.
        name: String,
    },
    /// A Parse table reads a source label no `sources` stream carries.
    #[error("parse table `{table}` reads unknown source stream `{from}`")]
    UnknownSource {
        /// Parse table name.
        table: String,
        /// The `from` label.
        from: String,
    },
    /// A Parse or Batch spec input did not serialize.
    #[error("task input is not serializable")]
    Input(#[from] serde_json::Error),
    /// Query or republish tables are not sink bindings in Stage 1.
    #[error("table `{name}` is not supported by the sink")]
    Unsupported {
        /// Table name.
        name: String,
    },
    /// An export of a Lake or Operational table that no egress can serve (P12.36 D-EG1, D-EG9).
    #[error("{0}")]
    Egress(String),
}

/// One table's key on the `sink_config` wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BindingWire {
    key: BindingKeyWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
enum BindingKeyWire {
    Columns(Vec<String>),
    RecordId(String),
}

impl BindingWire {
    fn columns(columns: Vec<String>) -> Self {
        Self {
            key: BindingKeyWire::Columns(columns),
        }
    }

    fn record_id() -> Self {
        Self {
            key: BindingKeyWire::RecordId("record_id".to_owned()),
        }
    }
}

/// Lower one decoded document against already-resolved pipeline ids. Every
/// document gets the one `OrgStore` spec and no RisingWave target (PD-RW20). `pg_user` is the
/// owning role the Parse specs name the org's writer role from.
pub fn lower(
    org_id: &str,
    document: &OrgDocument,
    ids: PipelineIds,
    pg_user: &str,
) -> Result<Lowered, LowerError> {
    let provision = org_store_spec(org_id, u64::from(ids.provision))?;
    let output = output_stream(&OrgId::new(org_id), ids.provision);
    let sink = match sink_config(org_id, document)? {
        Some(input) => Some(sink_spec(&output, &input, u64::from(ids.sink))?),
        None => None,
    };
    let parse = parse_spec(org_id, document, ids.parse, &output, pg_user)?;
    Ok(Lowered {
        provision,
        sink,
        parse,
    })
}

/// Move a lowering made at [`PROVISIONAL`](super::PROVISIONAL) to the run `to`:
/// every spec id shifts by whole blocks, so each block keeps its order, and the output stream
/// name, which holds the provision id, follows it.
pub(crate) fn rebase(mut lowered: Lowered, org: &OrgId, to: PipelineIds) -> Lowered {
    let shift = (to.provision - super::PROVISIONAL) * 100;
    let output = output_stream(org, to.provision);
    let specs = std::iter::once(&mut lowered.provision)
        .chain(&mut lowered.sink)
        .chain(&mut lowered.parse)
        .flat_map(|apply| apply.specs.iter_mut());
    for entry in specs {
        entry.spec_id += shift;
        match &mut entry.body {
            TaskSpec::Sink { stream, .. } => stream.clone_from(&output),
            TaskSpec::Parse { .. } => {
                entry.input = entry.input.take().map(|input| with_output(input, &output));
            }
            _ => {}
        }
    }
    lowered
}

/// A Parse `input` with its `output` set to `output`. A blob that is not a JSON object is
/// returned as it came.
fn with_output(input: String, output: &TopicName) -> String {
    let Ok(Value::Object(mut fields)) = serde_json::from_str(&input) else {
        return input;
    };
    fields.insert(
        "output".to_owned(),
        Value::String(output.as_str().to_owned()),
    );
    Value::Object(fields).to_string()
}

/// The Provision pipeline of every org: one inert spec that anchors its id
/// block. Written in the background; the loop settles it without a job.
fn org_store_spec(org: &str, pipeline_id: u64) -> Result<ApplySpec, IdError> {
    Ok(ApplySpec {
        create_type: CreateType::Background,
        if_not_exists: true,
        parallelism: Parallelism::Singleton,
        specs: vec![SpecEntry {
            spec_id: sequential_spec_ids(pipeline_id, 1)?[0],
            body: TaskSpec::OrgStore {
                org: OrgId::new(org),
            },
            parallelism: None,
            input: None,
        }],
    })
}

/// The Materialize spec's `input`: the worker's `MaterializeConfig` as it decodes
/// (`deny_unknown_fields`), so it carries no cadence and no binding. It names the Iceberg
/// table, the partition `ColumnId` and the writer's catalog secret; the org database
/// password only as a secret name (P12.37 PD3, PD9).
pub(crate) fn materialize_input(
    org: &OrgId,
    provisioned: &crate::provision::Provisioned,
    pg_user: &str,
    deployment: Deployment,
) -> Result<String, serde_json::Error> {
    use crate::names::storage::{org_database, writer_schema};
    let roles = org_roles(org, pg_user);
    let (catalog_writer, _) = lake_principals(org);
    serde_json::to_string(&json!({
        "layout": serde_json::to_value(&provisioned.layout)?,
        "table": provisioned.table,
        "partition": provisioned.partition,
        "catalog_secret": catalog_secret_for(deployment, &catalog_writer)
            .map(stair_bridge::SecretRef::Named),
        "user": roles.writer,
        "password": stair_bridge::SecretRef::Named(role_secret(&roles.writer)),
        "database": org_database(org),
        "schema": writer_schema(),
        "org": org.as_str(),
        "subject": Subject::Table(UsageTableId(Uuid::from_bytes(provisioned.layout.table().0)))
            .to_string(),
    }))
}

/// The Parse pipeline: one `Parse` spec per Parse table, `None` with no Parse table. Spec ids
/// follow the lowercased table name, not document order. The `input` is the worker's
/// `ParseConfig` without its cadence, which projection adds (program § Worker); the password is
/// only a secret name.
fn parse_spec(
    org_id: &str,
    document: &OrgDocument,
    pipeline_id: u32,
    output: &TopicName,
    pg_user: &str,
) -> Result<Option<ApplySpec>, LowerError> {
    use crate::names::storage::{org_database, writer_schema};
    let mut tables: Vec<&ParseTable> = document
        .stream
        .iter()
        .flat_map(|section| &section.workflows)
        .flat_map(|workflow| &workflow.tables)
        .filter_map(|table| match table {
            StreamTable::Parse(parse) => Some(parse),
            StreamTable::Query(_) => None,
        })
        .collect();
    if tables.is_empty() {
        return Ok(None);
    }
    tables.sort_by_key(|table| table.name.to_ascii_lowercase());
    let spec_ids = sequential_spec_ids(u64::from(pipeline_id), tables.len())?;
    let org = OrgId::new(org_id);
    let writer = org_roles(&org, pg_user).writer;
    let republished = document.republished();
    let mut specs = Vec::with_capacity(tables.len());
    for (table, spec_id) in tables.into_iter().zip(spec_ids) {
        let source =
            document
                .source_stream(&table.from)
                .ok_or_else(|| LowerError::UnknownSource {
                    table: table.name.clone(),
                    from: table.from.clone(),
                })?;
        let input = serde_json::to_string(&json!({
            "table": serde_json::to_value(table)?,
            "relation": table.name.to_ascii_lowercase(),
            "republish": republished.contains(table.name.as_str()),
            "output": output.as_str(),
            "org": org_id,
            "user": writer,
            "password": stair_bridge::SecretRef::Named(role_secret(&writer)),
            "database": org_database(&org),
            "schema": writer_schema(),
        }))?;
        specs.push(SpecEntry {
            spec_id,
            body: TaskSpec::Parse {
                stream: source_topic(&org, source.source, source.name),
            },
            parallelism: None,
            input: Some(input),
        });
    }
    Ok(Some(ApplySpec {
        create_type: CreateType::Background,
        if_not_exists: true,
        parallelism: Parallelism::Singleton,
        specs,
    }))
}

/// The org's CDC pipeline: one `Cdc` spec whose `input` is the relay's whole config, so a layout
/// or generation change is a config change and a re-placement (P12.38 § 1.4).
pub(crate) fn cdc_spec(
    org: &OrgId,
    config: &crate::cdc::CdcConfig,
    pipeline_id: u32,
) -> Result<ApplySpec, LowerError> {
    let input = serde_json::to_string(config)?;
    Ok(background_spec(
        u64::from(pipeline_id),
        Parallelism::Singleton,
        TaskSpec::Cdc { org: org.clone() },
        &input,
    )?)
}

/// The Batch task's input (P12.46 PD2): the declared work, its fingerprint, where each table
/// is and the logins by secret name. `synced` comes from `resolve`: each pipeline gets those
/// of its views (P12.48 PD4).
pub(crate) fn batch_input(
    org: &OrgId,
    document: &OrgDocument,
    synced: &[SyncedTable],
    declared: &[DeclaredTable],
    pg_user: &str,
    deployment: Deployment,
) -> Result<BatchInput, LowerError> {
    let mut work = document.batch_work();
    for item in &mut work {
        if let BatchWork::Pipeline {
            views,
            synced: filled,
            ..
        } = item
        {
            *filled = synced
                .iter()
                .filter(|table| views.iter().any(|view| view.name == table.view))
                .cloned()
                .collect();
        }
    }
    let fingerprint = format!("{:x}", Sha256::digest(serde_json::to_string(&work)?));
    let roles = org_roles(org, pg_user);
    let login = |user: String| OrgLogin {
        secret: role_secret(&user).as_str().to_owned(),
        user,
    };
    let (catalog_writer, _) = lake_principals(org);
    let sources = sources(org, &work, declared, document.cdc());
    Ok(BatchInput {
        document: fingerprint,
        work,
        sources,
        synced: sync_targets(synced, declared),
        writer: login(roles.writer),
        table_api: login(roles.table_api),
        lake_writer_secret: catalog_secret_for(deployment, &catalog_writer)
            .map(|name| name.as_str().to_owned()),
    })
}

/// Where the worker writes each synced table, by the label as the document writes it.
fn sync_targets(
    synced: &[SyncedTable],
    declared: &[DeclaredTable],
) -> BTreeMap<String, SyncTarget> {
    synced
        .iter()
        .filter_map(|synced| {
            let table = declared
                .iter()
                .find(|table| table.name.eq_ignore_ascii_case(&synced.table))?;
            let DeclaredKind::Operational {
                schema, relation, ..
            } = &table.kind
            else {
                return None;
            };
            let target = SyncTarget {
                table_id: table.table_id.0.into_bytes(),
                schema: relation.schema.clone(),
                relation: relation.table.clone(),
                columns: live_columns(schema)
                    .into_iter()
                    .map(|column| (column.id.0, column.name.0.clone(), column_type(column.ty)))
                    .collect(),
            };
            Some((synced.table.clone(), target))
        })
        .collect()
}

/// Every view, which the worker writes, and every table that a view reads or a pipeline
/// watches. An Operational table is read through its mirror, so only with CDC on.
fn sources(
    org: &OrgId,
    work: &[BatchWork],
    declared: &[DeclaredTable],
    cdc: bool,
) -> BTreeMap<String, SourceTable> {
    let mut sources = BTreeMap::new();
    let mut read = BTreeSet::new();
    for item in work {
        let BatchWork::Pipeline { refresh, views, .. } = item else {
            continue;
        };
        if let Refresh::OnChange { on_change } = refresh {
            read.extend(on_change.iter().cloned());
        }
        for view in views {
            read.extend(reads_of(view));
            let table = iceberg_name(view_table(org, &view.name));
            sources.insert(view.name.clone(), SourceTable::View { table });
        }
    }
    for table in declared.iter().filter(|table| read.contains(&table.name)) {
        let source = match &table.kind {
            DeclaredKind::Lake { schema, .. } => SourceTable::Analytical {
                table: iceberg_name(lake_table(org, table.table_id)),
                columns: live_columns(schema)
                    .into_iter()
                    .map(|column| (column.id.0, column.name.0.clone()))
                    .collect(),
            },
            DeclaredKind::Operational { .. } if cdc => SourceTable::Operational {
                label: table.name.clone(),
            },
            DeclaredKind::Operational { .. } => continue,
        };
        sources.insert(table.name.clone(), source);
    }
    sources
}

fn iceberg_name(table: LakeTableRef) -> IcebergName {
    IcebergName {
        namespace: table.namespace,
        table: table.table,
    }
}

/// The names the view's query reads, spelled as the worker compiles them. A query that does
/// not compile never reaches here: apply refused it.
fn reads_of(view: &MaterializedView) -> Vec<String> {
    let ctx = RunContext {
        run_id: Uuid::nil(),
        time: TimestampUs::EPOCH,
        previous_time: TimestampUs::EPOCH,
    };
    compile(&view.name, &view.query, &ctx).map_or_else(|_| Vec::new(), |plan| plan.relations)
}

/// The org's one Batch pipeline (P12.46 SA9).
pub(crate) fn batch_spec(input: &BatchInput, pipeline_id: u32) -> Result<ApplySpec, LowerError> {
    Ok(background_spec(
        u64::from(pipeline_id),
        Parallelism::Singleton,
        TaskSpec::Batch,
        &serde_json::to_string(input)?,
    )?)
}

/// Whether any function body calls `stair_util.run_later`, so the org needs the Batch task
/// and a runtime key (P12.46 SA8, SA9). Bodies reach here after `check_functions` accepted
/// them.
pub(crate) fn calls_run_later(document: &OrgDocument) -> bool {
    document.functions.iter().any(|entry| {
        Parser::parse_sql(&PostgreSqlDialect {}, &entry.sql).is_ok_and(|statements| {
            visit_expressions(&statements, |expr| {
                if matches!(expr, Expr::Function(call) if is_run_later_call(call)) {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            })
            .is_break()
        })
    })
}

/// Sink `ApplySpec` for the org's output stream / destination `output`.
pub fn sink_spec(output: &TopicName, input: &str, pipeline_id: u64) -> Result<ApplySpec, IdError> {
    background_spec(
        pipeline_id,
        Parallelism::Partitioned(NonZeroU32::MIN),
        TaskSpec::Sink {
            stream: output.clone(),
            destination: SinkRef::new("output"),
        },
        input,
    )
}

fn background_spec(
    pipeline_id: u64,
    parallelism: Parallelism,
    body: TaskSpec,
    input: &str,
) -> Result<ApplySpec, IdError> {
    Ok(ApplySpec {
        create_type: CreateType::Background,
        if_not_exists: true,
        parallelism,
        specs: vec![SpecEntry {
            spec_id: sequential_spec_ids(pipeline_id, 1)?[0],
            body,
            parallelism: None,
            input: Some(input.to_owned()),
        }],
    })
}

fn kafka_sink_columns(org_id: &str, org: &OrgDocument, name: &str) -> Option<Vec<String>> {
    let ids = [
        format!("'{org_id}' AS organization_id"),
        format!("'{name}' AS event_id"),
    ];
    if org.source_stream(name).is_some() {
        let mut columns = vec![
            "payload::text AS payload".to_owned(),
            "arrived_time AS ts".to_owned(),
        ];
        columns.extend(ids);
        return Some(columns);
    }
    if stream_table_names(org).any(|n| n == name) {
        let mut columns = vec!["*".to_owned()];
        columns.extend(ids);
        return Some(columns);
    }
    None
}

fn stream_table_names(org: &OrgDocument) -> impl Iterator<Item = &str> {
    org.stream.iter().flat_map(|section| {
        section.workflows.iter().flat_map(|workflow| {
            workflow.tables.iter().map(|table| match table {
                StreamTable::Parse(parse) => parse.name.as_str(),
                StreamTable::Query(query) => query.name.as_str(),
            })
        })
    })
}

/// Bindings for tables the sink topic carries.
///
/// Parse with `upsert_constraints` → `key: [columns]`. Parse with none →
/// `"record_id"`. A query table or a republished source stream is
/// [`LowerError::Unsupported`]. Anything else the sink is asked to carry,
/// other than a Stair table (an egress, P12.36), is [`LowerError::Unkeyed`].
pub fn sink_bindings(org: &OrgDocument) -> Result<BTreeMap<String, BindingWire>, LowerError> {
    let mut bindings = BTreeMap::new();
    for name in org.republished() {
        if let Some(parse) = parse_table(org, name) {
            let binding = if parse.upsert_constraints.is_empty() {
                BindingWire::record_id()
            } else {
                BindingWire::columns(parse.upsert_constraints.clone())
            };
            bindings.insert(name.to_owned(), binding);
            continue;
        }
        if is_query(org, name) || org.source_stream(name).is_some() {
            return Err(LowerError::Unsupported {
                name: name.to_owned(),
            });
        }
        // A Stair table's export is an egress (P12.36), not a sink binding.
        if org.tables.contains_key(name) {
            continue;
        }
        return Err(LowerError::Unkeyed {
            name: name.to_owned(),
        });
    }
    Ok(bindings)
}

fn parse_table<'a>(org: &'a OrgDocument, name: &str) -> Option<&'a ParseTable> {
    org.stream
        .iter()
        .flat_map(|section| &section.workflows)
        .flat_map(|workflow| &workflow.tables)
        .find_map(|table| match table {
            StreamTable::Parse(parse) if parse.name == name => Some(parse),
            _ => None,
        })
}

fn is_query(org: &OrgDocument, name: &str) -> bool {
    org.stream
        .iter()
        .flat_map(|section| &section.workflows)
        .flat_map(|workflow| &workflow.tables)
        .any(|table| matches!(table, StreamTable::Query(query) if query.name == name))
}

/// Derived `sink_config` JSON, or `None` when no `KafkaSink` is derived.
pub fn sink_config(org_id: &str, org: &OrgDocument) -> Result<Option<String>, LowerError> {
    let has_kafka = org
        .republished()
        .iter()
        .any(|name| kafka_sink_columns(org_id, org, name).is_some());
    if !has_kafka {
        return Ok(None);
    }
    let bindings = sink_bindings(org)?;
    let serving: Vec<Value> = org
        .sinks
        .iter()
        .filter(|(_, sink)| sink.kind != SinkKind::Webhook)
        .map(|(id, sink)| {
            let mut row = sink_serving_body(id.as_str(), sink);
            if let Some(obj) = row.as_object_mut() {
                obj.insert(
                    "tables".into(),
                    Value::Array(
                        stream_export_tables(org, sink)
                            .into_iter()
                            .map(Value::from)
                            .collect(),
                    ),
                );
            }
            row
        })
        .collect();
    Ok(Some(
        json!({
            "serving": serving,
            "keys": { "none": null },
            "bindings": bindings,
            "schema_policy": {
                "auto_add_columns": true,
                "hold_on_breaking": true
            }
        })
        .to_string(),
    ))
}

fn stream_export_tables(org: &OrgDocument, sink: &Sink) -> Vec<String> {
    sink.exports
        .iter()
        .filter(|name| {
            org.source_stream(name).is_some() || stream_table_names(org).any(|n| n == *name)
        })
        .cloned()
        .collect()
}

fn sink_serving_body(id: &str, sink: &Sink) -> Value {
    match &sink.params {
        SinkParams::Postgres(params) => postgres_serving(id, sink.kind, params),
        SinkParams::Influx(body) => {
            let mut row = Value::Object(body.clone());
            if let Some(obj) = row.as_object_mut() {
                obj.insert("id".into(), Value::from(id));
                obj.insert("bridge".into(), Value::from(sink_kind_wire(sink.kind)));
            }
            row
        }
        // An webhook entry is egress only; `sink_config` never lists it (P12.36 D-EG10).
        SinkParams::Webhook { .. } => json!({ "id": id, "bridge": sink_kind_wire(sink.kind) }),
    }
}

fn postgres_serving(id: &str, kind: SinkKind, params: &PostgresParams) -> Value {
    json!({
        "id": id,
        "bridge": sink_kind_wire(kind),
        "host": params.host,
        "port": params.port,
        "user": params.user,
        "password": { "Named": params.password.as_str() },
        "database": params.database,
        "schema": params.schema,
        "ssl_mode": ssl_mode_wire(params.ssl_mode),
    })
}

fn sink_kind_wire(kind: SinkKind) -> &'static str {
    match kind {
        SinkKind::Postgresql => "postgresql",
        SinkKind::Timescaledb => "timescaledb",
        SinkKind::Supabase => "supabase",
        SinkKind::Influxdb => "influxdb",
        SinkKind::Webhook => "webhook",
    }
}

/// The `ssl_mode` of a task input.
pub fn ssl_mode_wire(mode: SslMode) -> &'static str {
    match mode {
        SslMode::Disabled => "disabled",
        SslMode::Preferred => "preferred",
        SslMode::Required => "required",
        SslMode::VerifyCa => "verify-ca",
        SslMode::VerifyFull => "verify-full",
    }
}

#[cfg(test)]
mod relations_tests {
    use serde_json::json;
    use stair_catalog::TableId;

    use super::*;

    const ORG: &str = "acme";

    fn lake_auth_fixture() -> (crate::provision::Provisioned, TableId) {
        let table_id = TableId(Uuid::from_u128(0xab));
        let provisioned = crate::provision::Provisioned {
            relation: stair_catalog::PgRelation {
                schema: "stair_lake".to_owned(),
                table: "t_ab".to_owned(),
            },
            layout: {
                use stair_codec::{LakeColumn, LakeType, LayoutSpec, Revision, StreamKind};
                let rev = Revision::new(1).expect("revision");
                stair_codec::LakeLayout::new(LayoutSpec {
                    table: stair_codec::TableId(*table_id.0.as_bytes()),
                    revision: rev,
                    stream: StreamKind::TableApi,
                    columns: vec![LakeColumn {
                        id: stair_codec::ColumnId::new(1).expect("id"),
                        ty: LakeType::Bigint,
                        nullable: true,
                        added_in: rev,
                        dropped_in: None,
                    }],
                    key: Vec::new(),
                    record_id_inputs: Vec::new(),
                })
                .expect("layout")
            },
            partitions: Vec::new(),
            table: crate::names::storage::lake_table(&OrgId::new(ORG), table_id),
            partition: Some(3),
        };
        (provisioned, table_id)
    }

    /// P12.37 PD3: the Materialize `input` decodes as the worker's own config, names the
    /// org's namespace table, the partition id and the writer's catalog secret, and carries
    /// neither `binding` nor `cadence`.
    #[test]
    fn lake_lower_materialize_input_is_the_workers_config_with_no_binding_or_cadence() {
        let (provisioned, table_id) = lake_auth_fixture();
        let provisioned_table = provisioned.layout.table().0;

        let input = materialize_input(&OrgId::new(ORG), &provisioned, "owner", Deployment::Cloud)
            .expect("input");

        let value: serde_json::Value = serde_json::from_str(&input).expect("json");
        assert_eq!(
            value["table"],
            json!({
                "namespace": crate::names::storage::org_database(&OrgId::new(ORG)),
                "table": format!("t_{}", table_id.0.simple()),
            })
        );
        assert_eq!(value["partition"], 3);
        assert_eq!(value["org"], ORG);
        assert_eq!(
            value["subject"],
            format!("table:{}", Uuid::from_bytes(provisioned_table))
        );
        assert!(
            value["catalog_secret"]["Named"]
                .as_str()
                .unwrap()
                .starts_with("lake-")
        );
        assert!(value.get("binding").is_none() && value.get("cadence").is_none());
        serde_json::from_str::<stair_worker::MaterializeConfig>(&input)
            .expect("the worker decodes what the controller wrote");
    }

    #[test]
    fn lake_auth_dev_and_oss_write_a_null_catalog_secret() {
        let (provisioned, _) = lake_auth_fixture();
        for deployment in [Deployment::Dev, Deployment::Oss] {
            let input = materialize_input(&OrgId::new(ORG), &provisioned, "owner", deployment)
                .expect("input");
            let value: serde_json::Value = serde_json::from_str(&input).expect("json");
            assert!(value["catalog_secret"].is_null(), "{deployment:?}");
            serde_json::from_str::<stair_worker::MaterializeConfig>(&input).expect("decodes");
        }
    }
}
