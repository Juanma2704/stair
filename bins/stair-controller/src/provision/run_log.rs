// SPDX-License-Identifier: Apache-2.0
//! The execution log's table (P21.1 D2): a platform table with no catalog row, created by the
//! org apply. Its `table_binding` row fixes its kind for the life of the project.

use std::num::{NonZeroU16, NonZeroU32};
use std::time::Instant;

use stair_bridge::LakeLogKind;
use stair_bridge::provision::{
    BindingRow, OrgRoles, PgRelation as RelationName, observe_binding, render_binding_insert,
};
use stair_bridge::{ObjectName, PgSchema, PgSession};
use stair_catalog::{
    ColdProjection, ColumnId, ColumnLabel, DerivationOrigin, DerivationRoute, FrozenColumn,
    FrozenSchema, FrozenType, OrgId, PartitionId, PgRelation, RowClass, SchemaVersion, TableId,
    TableMeta, TablePlacement,
};
use stair_codec::LakeType;
use stair_log::LogProvision;
use stair_org::names::Dataset;

use super::steps::{self, LakeTable, OrgReady};
use super::{DeclaredKind, DeclaredTable, OrgFailure, Provisioned, TableOutcome};
use crate::config::OrgDbAdmin;
use crate::names::storage::{
    RUN_LOG_VERSION, lake_table, run_log_id, run_log_stream, writer_schema,
};

/// The stream record bound of every Lake stream (`org::declare::LAKE_MAX_MESSAGE_BYTES`, which a
/// test ties to this: the live test targets compile this module without `org`).
pub(crate) const MAX_MESSAGE_BYTES: i32 = 524_288 + 65_536;
/// The column id of `time`, which partitions a Lake log by day.
const TIME_COLUMN: u32 = 2;
// Ids count from 1, and `time` is the log's one `timestamptz` column.
const _: () = assert!(matches!(
    stair_runlog::COLUMNS[TIME_COLUMN as usize - 1].1,
    LakeType::Timestamptz
));
const OBJECT: &str = "stair_meta.run_log";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunLogKind {
    Operational,
    Lake,
}

/// Creates the org's log after its table steps: the Operational relation, the binding row that
/// fixes the kind, and for a Lake log its stream.
///
/// # Errors
///
/// [`OrgFailure`] when a step fails. The apply warns and the next one retries.
pub(super) async fn run_log(
    org: &OrgReady,
    pg: &OrgDbAdmin,
    provision: &dyn LogProvision,
    lake_engine: bool,
    until: Instant,
) -> Result<RunLogKind, OrgFailure> {
    steps::past(until)?;
    let table_id = run_log_id(&org.org);
    let mut session = steps::open(pg, &org.password, &org.names.database).await?;
    let kind = bind(&mut session, &org.names.roles, table_id, lake_engine).await;
    session.close().await;
    let kind = kind?;
    if kind == RunLogKind::Operational {
        return Ok(kind);
    }
    let (stream, schema) = (run_log_stream(&org.org), schema(table_id));
    let table = LakeTable {
        table_id,
        definition_version: RUN_LOG_VERSION.into(),
        stream: &stream,
        schema: &schema,
        partitions: NonZeroU16::MIN,
        max_message_bytes: MAX_MESSAGE_BYTES,
        partition: Some(TIME_COLUMN),
    };
    match steps::lake_table(org, pg, provision, &table, until).await? {
        TableOutcome::Ready(_) => Ok(kind),
        TableOutcome::Deferred { condition } => Err(steps::permanent(OBJECT, condition)),
        TableOutcome::NotReached | TableOutcome::OperationalReady { .. } => {
            Err(steps::permanent(OBJECT, "log stream step not reached"))
        }
    }
}

/// Creates `run_log` and its grants, then reads or writes the binding row. A Lake row is written
/// by step 6.
async fn bind(
    session: &mut PgSession,
    roles: &OrgRoles,
    table_id: TableId,
    lake_engine: bool,
) -> Result<RunLogKind, OrgFailure> {
    let fail = |err| steps::fail(OBJECT, err);
    let statements = stair_runlog::org_statements(roles).map_err(fail)?;
    steps::in_transaction(session, OBJECT, &statements).await?;
    let id = *table_id.0.as_bytes();
    let observed = steps::cell(session, &observe_binding(&id))
        .await
        .map_err(fail)?;
    let kind = kind_of(&observed, lake_engine)?;
    if observed.is_empty() && kind == RunLogKind::Operational {
        let row = BindingRow {
            relation: RelationName {
                schema: PgSchema::new("stair_meta").map_err(fail)?,
                table: ObjectName::new(stair_runlog::RELATION),
            },
            table_id: id,
            definition_version: RUN_LOG_VERSION.into(),
            stream: None,
        };
        let insert = render_binding_insert(&row).map_err(fail)?;
        session.execute_statement(&insert).await.map_err(fail)?;
    }
    Ok(kind)
}

/// A binding row's kind stands (D2): a stream means Lake. Without a row the flag decides.
fn kind_of(observed: &str, lake_engine: bool) -> Result<RunLogKind, OrgFailure> {
    if observed.is_empty() {
        return Ok(if lake_engine {
            RunLogKind::Lake
        } else {
            RunLogKind::Operational
        });
    }
    match steps::parse_binding(observed) {
        Some((.., "")) => Ok(RunLogKind::Operational),
        Some(_) => Ok(RunLogKind::Lake),
        None => Err(steps::permanent(OBJECT, "binding unreadable")),
    }
}

/// The log as a declared table with its ready outcome, so the apply publishes it as it publishes
/// any table. Everything follows from the org, so it names what [`run_log`] created.
#[cfg_attr(test, allow(dead_code))]
pub(crate) fn as_declared(org: &OrgId, kind: RunLogKind) -> (DeclaredTable, TableOutcome) {
    let table_id = run_log_id(org);
    let schema = schema(table_id);
    let (kind, outcome) = match kind {
        RunLogKind::Operational => {
            let relation = PgRelation {
                schema: "stair_meta".to_owned(),
                table: stair_runlog::RELATION.to_owned(),
            };
            let outcome = TableOutcome::OperationalReady {
                relation: relation.clone(),
                synced: false,
            };
            let kind = DeclaredKind::Operational {
                schema,
                relation,
                synced: None,
            };
            (kind, outcome)
        }
        RunLogKind::Lake => {
            let table = lake_table(org, table_id);
            let outcome = TableOutcome::Ready(Provisioned {
                relation: PgRelation {
                    schema: writer_schema().as_str().to_owned(),
                    table: table.table.clone(),
                },
                layout: stair_runlog::layout(*table_id.0.as_bytes()),
                partitions: vec![PartitionId::new(0)],
                table,
                partition: Some(TIME_COLUMN),
            });
            let kind = DeclaredKind::Lake {
                stream: run_log_stream(org),
                schema,
                partitions: NonZeroU16::MIN,
                max_message_bytes: MAX_MESSAGE_BYTES,
                // Not read when publishing: the apply's own log backend carries the stream.
                log: LakeLogKind::Pg,
                partition: Some(TIME_COLUMN),
            };
            (kind, outcome)
        }
    };
    let table = DeclaredTable {
        name: stair_runlog::LABEL.to_owned(),
        table_id,
        definition_version: RUN_LOG_VERSION.into(),
        kind,
        indexes: Vec::new(),
        dataset: Dataset::default_dataset(),
        old_spelling: false,
    };
    (table, outcome)
}

/// The log's columns as the catalog schema step 6 takes. Its layout is
/// [`stair_runlog::layout`].
fn schema(table_id: TableId) -> FrozenSchema {
    let first = SchemaVersion(NonZeroU32::MIN);
    let columns: Vec<FrozenColumn> = (1..)
        .zip(stair_runlog::COLUMNS)
        .map(|(id, (name, ty, nullable))| FrozenColumn {
            id: ColumnId(id),
            name: ColumnLabel(name.to_owned()),
            ty: frozen(ty),
            nullable,
            parse_presence: None,
            position: None,
            added_in: first,
            dropped_in: None,
            retyped_from: None,
            type_history: Vec::new(),
            cold: ColdProjection::Mapped,
        })
        .collect();
    FrozenSchema {
        table_id,
        schema_version: first,
        base_schema_version: None,
        max_column_id: columns.last().map_or(ColumnId(0), |column| column.id),
        columns,
        table: TableMeta {
            class: RowClass::Append,
            placement: TablePlacement::HotOnly,
            key: Vec::new(),
            upsert: Vec::new(),
            record_id_inputs: Vec::new(),
            time_column: Some(ColumnId(TIME_COLUMN)),
            partition: None,
        },
        origin: DerivationOrigin {
            route: DerivationRoute::Fixed,
            engine: None,
            evidence: None,
            inputs: Vec::new(),
            temporal: None,
        },
    }
}

fn frozen(ty: LakeType) -> FrozenType {
    match ty {
        LakeType::Integer => FrozenType::Integer,
        LakeType::Bigint => FrozenType::Bigint,
        LakeType::DoublePrecision => FrozenType::DoublePrecision,
        LakeType::Boolean => FrozenType::Boolean,
        LakeType::Timestamp => FrozenType::Timestamp,
        LakeType::Timestamptz => FrozenType::Timestamptz,
        LakeType::Varchar => FrozenType::Varchar,
        LakeType::Text => FrozenType::Text,
        LakeType::Bytea => FrozenType::Bytea,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::layout::lake_layout;

    #[test]
    fn runlog_the_binding_row_fixes_the_kind_whatever_the_flag_says_now() {
        let kind = |observed, lake_engine| kind_of(observed, lake_engine).expect("kind");
        assert_eq!(kind("", false), RunLogKind::Operational);
        assert_eq!(kind("", true), RunLogKind::Lake);
        for flag in [false, true] {
            assert_eq!(kind("stair_meta.run_log|", flag), RunLogKind::Operational);
            assert_eq!(
                kind("stair_lake.t_1|stair.o.lake.1", flag),
                RunLogKind::Lake
            );
        }
        assert!(kind_of("unreadable", true).is_err());
    }

    #[test]
    fn runlog_step_6_builds_the_layout_the_crate_writes_with() {
        let id = run_log_id(&OrgId::new("acme".to_owned()));
        assert_eq!(
            lake_layout(&schema(id)).expect("layout"),
            stair_runlog::layout(*id.0.as_bytes())
        );
    }
}
