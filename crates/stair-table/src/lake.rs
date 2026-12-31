// SPDX-License-Identifier: Apache-2.0
//! Lake write route (D-CT33, PA-27, D-CT38).
//!
//! Every row is encoded before the first append. One bad row refuses the
//! request. Append faults stay per row. The reply token is not raised.

use std::time::{SystemTime, UNIX_EPOCH};

use stair_codec::{
    Cell, ColumnId, EncodeError, LakeLayout, LakeType, LayoutSpec, Value, WriteMode, canonical_key,
    encode_put,
};
use stair_log::{AppendError, Appended, LogRecord, RefusedReason, StreamId};

use crate::directory::TableDirectory;
use crate::error::{NotReadyReason, RecordFault, RetryClass, TableError, excluded, invalid_record};
use crate::instant::parse_instant;
use crate::logs::ChangeLogs;
use crate::model::{
    LakeProducer, OnDuplicate, ResolvedTable, Row, Scalar, TableShape, WriteOp, WriteRequest,
};
use crate::query::{Bounds, CmpKind, Expr, NonEmptyFilter, Op};

/// One Lake row in a write reply. `retryable` is `None` only for `appended`,
/// which the wire writes as JSON null. Any other row carries `hint`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LakeRowOutcome {
    pub index: usize,
    pub status: String,
    pub retryable: Option<RetryClass>,
    pub hint: Option<String>,
}

pub(crate) struct LakeWrite {
    pub outcomes: Vec<LakeRowOutcome>,
    pub schema_revision: u64,
}

pub(crate) async fn write_lake(
    directory: &dyn TableDirectory,
    change_logs: &dyn ChangeLogs,
    bounds: &Bounds,
    resolved: &ResolvedTable,
    request: &WriteRequest,
) -> Result<LakeWrite, TableError> {
    if request.idempotency_key.is_some() {
        return Err(excluded());
    }
    let mut table = resolved.clone();
    let mut attempt = 0;
    loop {
        let confirmed = directory.confirm(&table).await?;
        // A new table id under the same label was never gated: refuse, never append to it.
        if confirmed.table_id != resolved.table_id {
            return Err(TableError::StaleSchema {
                current_revision: confirmed.schema_revision,
            });
        }
        if binding_changed(&table, &confirmed) {
            if attempt == 1 {
                return Err(TableError::StaleSchema {
                    current_revision: confirmed.schema_revision,
                });
            }
            table = confirmed;
            attempt = 1;
            continue;
        }
        table = confirmed;
        if table.barrier_open {
            return Err(TableError::NotReady {
                reason: NotReadyReason::InPlaceChange,
            });
        }
        if table.read_only {
            return Err(TableError::Retired);
        }
        let records = records_of(&table, &request.op)?;
        let stream = lake_stream(&table)?.clone();
        let log = change_logs.log_for(&table).await.map_err(|error| {
            tracing::error!(org = table.org.as_str(), %error, "lake change log");
            bounds.unavailable()
        })?;
        let results = log.append(&stream, &records).await;
        let outcomes = outcomes_of(&table, bounds, results);
        return Ok(LakeWrite {
            outcomes,
            schema_revision: table.schema_revision,
        });
    }
}

fn binding_changed(held: &ResolvedTable, confirmed: &ResolvedTable) -> bool {
    held.table_id != confirmed.table_id
        || held.definition_version != confirmed.definition_version
        || stream_name(held) != stream_name(confirmed)
}

fn stream_name(table: &ResolvedTable) -> Option<String> {
    match &table.shape {
        TableShape::Lake { stream, .. } => Some(stream.as_str().to_owned()),
        TableShape::Operational { .. } | TableShape::View { .. } => None,
    }
}

fn records_of(table: &ResolvedTable, op: &WriteOp) -> Result<Vec<LogRecord>, TableError> {
    match (&table.write_mode, op) {
        (WriteMode::Upsert, WriteOp::Delete { filter }) => Ok(vec![tombstone(table, filter)?]),
        _ => encode_rows(table, accepted_rows(table, op)?),
    }
}

/// A delete names one row: `eq` on every key column and nothing else. The tombstone is the
/// canonical key with no value (the worker's keyed Lake path turns it into a delete).
fn tombstone(table: &ResolvedTable, filter: &NonEmptyFilter) -> Result<LogRecord, TableError> {
    let mut named = Vec::new();
    for expr in filter.exprs() {
        let Expr::Leaf {
            column,
            negated: false,
            op: Op::Cmp(CmpKind::Eq, value),
        } = expr
        else {
            return Err(excluded());
        };
        named.push((column.clone(), Scalar::Text(value.clone())));
    }
    let names_each_key_once = named.len() == table.key.len()
        && table.key.iter().all(|key| {
            named
                .iter()
                .filter(|(name, _)| name == key.as_str())
                .count()
                == 1
        });
    if !names_each_key_once {
        return Err(excluded());
    }
    let layout = lake_layout(table)?;
    let cells = cells_of(table, layout, &Row::new(named), 0)?;
    let key =
        canonical_key(layout, &cells).map_err(|_| invalid_record(Some(0), RecordFault::BadKey))?;
    Ok(LogRecord {
        key: key.into(),
        value: None,
    })
}

fn accepted_rows<'a>(table: &ResolvedTable, op: &'a WriteOp) -> Result<&'a [Row], TableError> {
    match (&table.write_mode, op) {
        (
            WriteMode::AppendOnly,
            WriteOp::Insert {
                rows,
                on_duplicate: OnDuplicate::Fail,
                on_conflict: None,
            },
        ) => Ok(rows),
        (
            WriteMode::Upsert,
            WriteOp::Insert {
                rows,
                on_duplicate: OnDuplicate::Merge,
                on_conflict: Some(columns),
            },
        ) if on_conflict_is_key(table, columns) => Ok(rows),
        (
            WriteMode::AppendOnly,
            WriteOp::Insert { .. } | WriteOp::Update { .. } | WriteOp::Delete { .. },
        )
        | (
            WriteMode::Upsert,
            WriteOp::Insert { .. } | WriteOp::Update { .. } | WriteOp::Delete { .. },
        ) => Err(excluded()),
    }
}

fn on_conflict_is_key(table: &ResolvedTable, columns: &[String]) -> bool {
    columns.len() == table.key.len()
        && columns
            .iter()
            .all(|name| table.key.iter().any(|key| key.as_str() == name))
}

fn encode_rows(table: &ResolvedTable, rows: &[Row]) -> Result<Vec<LogRecord>, TableError> {
    if rows.is_empty() {
        return Err(invalid_record(None, RecordFault::BodyShape));
    }
    let layout = lake_layout(table)?;
    let arrived = arrived_at_us();
    let mut records = Vec::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        let cells = cells_of(table, layout, row, index)?;
        let put = encode_put(layout, arrived, cells)
            .map_err(|error| encode_fault(table, index, error))?;
        records.push(LogRecord {
            key: put.key,
            value: Some(put.value),
        });
    }
    Ok(records)
}

fn cells_of(
    table: &ResolvedTable,
    layout: &LakeLayout,
    row: &Row,
    index: usize,
) -> Result<Vec<Cell>, TableError> {
    let spec = LayoutSpec::from(layout.clone());
    let unknown = || {
        invalid_record(
            Some(index),
            RecordFault::UnknownColumn {
                declared: table.declared_hint(),
            },
        )
    };
    let mut cells = Vec::new();
    for (name, scalar) in row.cells() {
        let decl = table
            .columns
            .iter()
            .find(|decl| decl.name.as_str() == name)
            .ok_or_else(unknown)?;
        let id = ColumnId::new(decl.column_id).ok_or_else(unknown)?;
        let column = spec
            .columns
            .iter()
            .find(|column| column.id == id)
            .ok_or_else(unknown)?;
        if let Some(value) = scalar_value(column.ty, scalar).map_err(|_| {
            let reason = if matches!(column.ty, LakeType::Timestamp | LakeType::Timestamptz) {
                RecordFault::BadTimestamp {
                    column: name.clone(),
                }
            } else {
                RecordFault::BadType
            };
            invalid_record(Some(index), reason)
        })? {
            cells.push(Cell { column: id, value });
        }
    }
    Ok(cells)
}

fn scalar_value(ty: LakeType, scalar: &Scalar) -> Result<Option<Value>, ()> {
    if matches!(scalar, Scalar::Null) {
        return Ok(None);
    }
    match ty {
        LakeType::Integer => integer_value(scalar),
        LakeType::Bigint => bigint_value(scalar),
        LakeType::DoublePrecision => double_value(scalar),
        LakeType::Boolean => bool_value(scalar),
        LakeType::Varchar => varchar_value(scalar),
        LakeType::Text => varchar_value(scalar).map(|value| match value {
            Value::Varchar(text) => Value::Text(text),
            other => other,
        }),
        LakeType::Bytea => Err(()),
        LakeType::Timestamp => timestamp_value(scalar).map(Value::Timestamp),
        LakeType::Timestamptz => timestamp_value(scalar).map(Value::Timestamptz),
    }
    .map(Some)
}

fn integer_value(scalar: &Scalar) -> Result<Value, ()> {
    match scalar {
        Scalar::Number(text) | Scalar::Text(text) => {
            text.parse().map(Value::Integer).map_err(|_| ())
        }
        Scalar::Null | Scalar::Bool(_) => Err(()),
    }
}

fn bigint_value(scalar: &Scalar) -> Result<Value, ()> {
    match scalar {
        Scalar::Number(text) | Scalar::Text(text) => {
            text.parse().map(Value::Bigint).map_err(|_| ())
        }
        Scalar::Null | Scalar::Bool(_) => Err(()),
    }
}

fn double_value(scalar: &Scalar) -> Result<Value, ()> {
    match scalar {
        Scalar::Number(text) | Scalar::Text(text) => {
            text.parse().map(Value::DoublePrecision).map_err(|_| ())
        }
        Scalar::Null | Scalar::Bool(_) => Err(()),
    }
}

fn bool_value(scalar: &Scalar) -> Result<Value, ()> {
    match scalar {
        Scalar::Bool(flag) => Ok(Value::Boolean(*flag)),
        Scalar::Text(text) if text == "true" => Ok(Value::Boolean(true)),
        Scalar::Text(text) if text == "false" => Ok(Value::Boolean(false)),
        Scalar::Text(_) | Scalar::Number(_) | Scalar::Null => Err(()),
    }
}

fn varchar_value(scalar: &Scalar) -> Result<Value, ()> {
    match scalar {
        Scalar::Text(text) | Scalar::Number(text) => Ok(Value::Varchar(text.clone())),
        Scalar::Bool(flag) => Ok(Value::Varchar(flag.to_string())),
        Scalar::Null => Err(()),
    }
}

/// Timestamp input D-TS1: the one parser every write and filter shares.
fn timestamp_value(scalar: &Scalar) -> Result<i64, ()> {
    match scalar {
        Scalar::Text(text) | Scalar::Number(text) => parse_instant(text).map_err(|_| ()),
        Scalar::Bool(_) | Scalar::Null => Err(()),
    }
}

fn encode_fault(table: &ResolvedTable, index: usize, error: EncodeError) -> TableError {
    let reason = match error {
        EncodeError::ArrivalNotPositive
        | EncodeError::TypeMismatch(_)
        | EncodeError::NulInText(_)
        | EncodeError::TimestampOutOfRange(_) => RecordFault::BadType,
        EncodeError::RepeatedCell(_)
        | EncodeError::MissingRequired(_)
        | EncodeError::NullKey(_)
        | EncodeError::RecordTooLarge
        | EncodeError::StreamKind
        | EncodeError::KeylessDelete
        | EncodeError::NotKeyColumn(_) => RecordFault::BodyShape,
        EncodeError::ColumnNotLive(_) => RecordFault::UnknownColumn {
            declared: table.declared_hint(),
        },
        EncodeError::EmptyKey(_) | EncodeError::KeyTooLong => RecordFault::BadKey,
    };
    invalid_record(Some(index), reason)
}

fn outcomes_of(
    table: &ResolvedTable,
    bounds: &Bounds,
    results: Vec<Result<Appended, AppendError>>,
) -> Vec<LakeRowOutcome> {
    results
        .into_iter()
        .enumerate()
        .map(|(index, result)| row_outcome(table.write_mode, bounds, index, result))
        .collect()
}

fn row_outcome(
    mode: WriteMode,
    bounds: &Bounds,
    index: usize,
    result: Result<Appended, AppendError>,
) -> LakeRowOutcome {
    match result {
        Ok(_) => LakeRowOutcome {
            index,
            status: "appended".to_owned(),
            retryable: None,
            hint: None,
        },
        Err(error) => {
            let mapped = append_error(index, bounds, error);
            LakeRowOutcome {
                index,
                status: mapped.code().to_owned(),
                retryable: Some(mapped.retry()),
                hint: Some(row_hint(mode, &mapped)),
            }
        }
    }
}

fn append_error(index: usize, bounds: &Bounds, error: AppendError) -> TableError {
    match error {
        AppendError::Refused(RefusedReason::NotDurable) => TableError::NotEnoughReplicas,
        AppendError::Refused(RefusedReason::RecordTooLarge) => {
            invalid_record(Some(index), RecordFault::BodyShape)
        }
        AppendError::Refused(RefusedReason::InvalidRecord) => {
            invalid_record(Some(index), RecordFault::BadType)
        }
        AppendError::Unavailable => bounds.unavailable(),
        AppendError::OutcomeUnknown => TableError::OutcomeUnknown,
    }
}

fn row_hint(mode: WriteMode, error: &TableError) -> String {
    match (mode, error) {
        (WriteMode::AppendOnly, TableError::OutcomeUnknown) => {
            "The row may be stored. Send the same row again; an identical row is stored once."
        }
        (WriteMode::Upsert, TableError::OutcomeUnknown) => {
            "The row may be stored. Send it again if nobody else writes this key; otherwise read the key with GET first."
        }
        (_, TableError::NotEnoughReplicas | TableError::Unavailable { .. }) => {
            "Temporary failure. Send the same row again after a short delay."
        }
        (_, TableError::InvalidRecord { .. }) => {
            "A value does not fit its column type. describe lists the types; details names the row."
        }
        (
            WriteMode::AppendOnly | WriteMode::Upsert,
            TableError::Backpressure { .. }
            | TableError::TailLost { .. }
            | TableError::ReadTooLong
            | TableError::TxnConflict
            | TableError::StaleSchema { .. }
            | TableError::InvalidQuery { .. }
            | TableError::NotSingular { .. }
            | TableError::KeyExists
            | TableError::Conflict
            | TableError::IdempotencyKeyReused
            | TableError::CrossOwnerRefused
            | TableError::NotLakeTable
            | TableError::StaleToken
            | TableError::TokenAhead
            | TableError::VersionConflict { .. }
            | TableError::ImmutableField { .. }
            | TableError::NotReady { .. }
            | TableError::Retired
            | TableError::ReadOnlyTable
            | TableError::NotSupported { .. }
            | TableError::NotFound
            | TableError::Unauthorized
            | TableError::Unauthenticated
            | TableError::McpOff
            | TableError::FunctionNotFound
            | TableError::ReadOnlyViolation
            | TableError::SourceIdTaken
            | TableError::NotInThisEdition { .. }
            | TableError::InstanceOverLimit
            | TableError::FunctionFailed { .. },
        ) => "Not supported for this request. describe lists what this table accepts.",
    }
    .to_owned()
}

fn lake_stream(table: &ResolvedTable) -> Result<&StreamId, TableError> {
    match &table.shape {
        TableShape::Lake {
            producer: LakeProducer::KafkaTopic,
            stream,
            ..
        } => Ok(stream),
        TableShape::Operational { .. } | TableShape::View { .. } => Err(TableError::NotLakeTable),
    }
}

fn lake_layout(table: &ResolvedTable) -> Result<&LakeLayout, TableError> {
    match &table.shape {
        TableShape::Lake {
            producer: LakeProducer::KafkaTopic,
            layout,
            ..
        } => Ok(layout),
        TableShape::Operational { .. } | TableShape::View { .. } => Err(TableError::NotLakeTable),
    }
}

fn arrived_at_us() -> i64 {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_micros())
        .unwrap_or(1);
    i64::try_from(micros).unwrap_or(i64::MAX).max(1)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use stair_codec::{ColumnId, LakeColumn, LakeType, Revision, TableId};
    use stair_log::{LogAppend, LogError};

    use super::*;
    use crate::logs::FixedLog;
    use crate::model::{
        ColumnDecl, ColumnName, OrgId, PhysicalTableId, Principal, SecretRef, TableName, WriterId,
    };
    use crate::query::Page;
    use crate::token::LogFormat;

    struct Held(ResolvedTable);

    #[async_trait]
    impl TableDirectory for Held {
        async fn resolve(&self, _: &OrgId, _: &TableName) -> Result<ResolvedTable, TableError> {
            Ok(self.0.clone())
        }

        async fn list(
            &self,
            _: &OrgId,
            _: Page,
        ) -> Result<Vec<crate::directory::TableSummary>, TableError> {
            unreachable!("write_lake never lists")
        }
    }

    #[derive(Default)]
    struct CountingLog(AtomicUsize);

    #[async_trait]
    impl LogAppend for CountingLog {
        async fn append(
            &self,
            _: &StreamId,
            records: &[LogRecord],
        ) -> Vec<Result<Appended, AppendError>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            records
                .iter()
                .map(|_| Err(AppendError::Unavailable))
                .collect()
        }

        fn boundary_at(&self, _: &StreamId, _: i64) -> Result<stair_log::Position, LogError> {
            unreachable!("write_lake never asks for a boundary")
        }
    }

    pub(crate) fn lake_table(read_only: bool) -> ResolvedTable {
        let revision = Revision::new(1).unwrap();
        let layout = LakeLayout::new(LayoutSpec {
            table: TableId([9; 16]),
            revision,
            stream: Default::default(),
            columns: vec![LakeColumn {
                id: ColumnId::new(1).unwrap(),
                ty: LakeType::Varchar,
                nullable: true,
                added_in: revision,
                dropped_in: None,
            }],
            key: vec![],
            record_id_inputs: vec![],
        })
        .unwrap();
        ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new("orders"),
            physical: PhysicalTableId::new("phys"),
            table_id: [9; 16],
            definition_version: 1,
            schema_revision: 1,
            columns: vec![ColumnDecl {
                name: ColumnName::new("note"),
                data_type: "varchar".into(),
                nullable: true,
                column_id: 1,
            }],
            key: vec![],
            write_mode: WriteMode::AppendOnly,
            barrier_open: false,
            read_only,
            shape: TableShape::Lake {
                producer: LakeProducer::KafkaTopic,
                stream: StreamId::new("s"),
                sink_writer: WriterId::new("w"),
                layout,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new("unused"),
            kafka_secret_ref: None,
        }
    }

    fn timed_table() -> ResolvedTable {
        let mut table = lake_table(false);
        let TableShape::Lake { layout, .. } = &mut table.shape else {
            unreachable!("lake table");
        };
        let mut spec = LayoutSpec::from(layout.clone());
        spec.columns[0].ty = LakeType::Timestamptz;
        *layout = LakeLayout::new(spec).unwrap();
        table.columns[0] = ColumnDecl {
            name: ColumnName::new("at"),
            data_type: "timestamptz".into(),
            nullable: true,
            column_id: 1,
        };
        table
    }

    /// Timestamp input D-TS2, D-TS5: ISO text and integer microseconds encode the same
    /// instant; anything else names its row and column.
    #[test]
    fn timestamp_cells_take_iso_or_micros_and_name_the_column() {
        let table = timed_table();
        let layout = lake_layout(&table).unwrap();
        let cell = |scalar: Scalar| {
            cells_of(&table, layout, &Row::new(vec![("at".into(), scalar)]), 3)
                .map(|cells| cells[0].value.clone())
        };
        let at = Value::Timestamptz(1_797_888_590_123_000);
        for scalar in [
            Scalar::Text("2026-12-21T21:29:50.123Z".into()),
            Scalar::Text("2026-12-21T18:29:50.123-03:00".into()),
            Scalar::Text("1797888590123000".into()),
            Scalar::Number("1797888590123000".into()),
        ] {
            assert_eq!(cell(scalar.clone()), Ok(at.clone()), "{scalar:?}");
        }
        assert_eq!(
            cell(Scalar::Text("21/12/2026".into())),
            Err(invalid_record(
                Some(3),
                RecordFault::BadTimestamp {
                    column: "at".into()
                }
            ))
        );
    }

    fn request(table: &ResolvedTable) -> WriteRequest {
        WriteRequest {
            org: table.org.clone(),
            principal: Principal::org(&table.org),
            table: table.name.clone(),
            op: WriteOp::Insert {
                rows: vec![],
                on_duplicate: OnDuplicate::Fail,
                on_conflict: None,
            },
            returning: None,
            count: false,
            expect_one: false,
            idempotency_key: None,
            token: None,
            schema_revision: None,
        }
    }

    #[tokio::test]
    async fn a_confirmed_read_only_table_is_refused_before_any_append() {
        let table = lake_table(true);
        let log = Arc::new(CountingLog::default());

        let err = write_lake(
            &Held(table.clone()),
            &FixedLog(log.clone(), LogFormat::MEM_1),
            &Bounds::default(),
            &table,
            &request(&table),
        )
        .await
        .err();

        assert_eq!(err, Some(TableError::Retired));
        assert_eq!(log.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_confirmed_table_with_a_new_id_is_stale_and_never_appended() {
        let held = lake_table(false);
        let mut replaced = held.clone();
        replaced.table_id = [8; 16];
        let log = Arc::new(CountingLog::default());

        let err = write_lake(
            &Held(replaced),
            &FixedLog(log.clone(), LogFormat::MEM_1),
            &Bounds::default(),
            &held,
            &request(&held),
        )
        .await
        .err();

        assert_eq!(
            err,
            Some(TableError::StaleSchema {
                current_revision: held.schema_revision
            })
        );
        assert_eq!(log.0.load(Ordering::SeqCst), 0);
    }
}
