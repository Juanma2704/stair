// SPDX-License-Identifier: Apache-2.0
//! The pending writer (P12.37 D-IC5): decoded records become Arrow rows, and
//! `close` writes them as Parquet files through the fork's fanout writer.
//!
//! `push` is synchronous, so rows wait in Arrow builders until `close`. The
//! 128 MiB bound therefore counts the bytes of pending rows, not file size.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    ArrayBuilder, ArrayRef, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder,
    LargeBinaryBuilder, RecordBatch, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, SchemaRef as ArrowSchemaRef, TimeUnit};
use iceberg::arrow::{RecordBatchPartitionSplitter, schema_to_arrow_schema};
use iceberg::spec::{DataFileFormat, TableProperties};
use iceberg::table::Table;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::task_writer::TaskWriter;
use stair_bridge::Reason;
use stair_codec::{
    CanonicalKey, Cell, ColumnId, DecodeError, Decoded, Fault, Identity, LakeLayout, PositionClass,
    Skew, SourcePosition, StreamKind, Value, decode,
};
use stair_log::Record;

use super::commit::Batch;
use super::shape::column_of;
use super::stop::{LakeCause, LakeStop, permanent, retryable};
use super::watermark::{BatchRange, Watermark};

/// Rows an Arrow builder holds before it is cut into a `RecordBatch`.
const ROWS_PER_BATCH: usize = 8192;
/// Bytes counted for a null cell and for the fixed part of a value.
const NULL_BYTES: u64 = 1;

/// When the committer closes the pending files (D-IC5): `interval` after the first pending
/// record, or once the pending rows reach `max_bytes`. Production builds it from the worker's
/// `STAIR_LAKE_COMMIT_INTERVAL_MS`; tests pass a short one.
#[derive(Debug, Clone, Copy)]
pub struct CommitPolicy {
    /// Commits this long after the first pending record.
    pub interval: Duration,
    /// Or once the pending rows reach this size.
    pub max_bytes: u64,
}

impl CommitPolicy {
    /// The size bound is 128 MiB (**UNVERIFIED**: no reference load exists).
    /// Commits `interval` after the first pending record.
    pub fn every(interval: Duration) -> Self {
        Self {
            interval,
            max_bytes: 128 * 1024 * 1024,
        }
    }
}

/// Time since a record's writer stamped it, or `None` if that stamp is ahead of this clock.
fn log_wait_since(arrived_us: i64) -> Option<Duration> {
    let arrived = std::time::UNIX_EPOCH + Duration::from_micros(u64::try_from(arrived_us).ok()?);
    std::time::SystemTime::now().duration_since(arrived).ok()
}

pub(crate) struct Pending {
    layout: LakeLayout,
    table: Table,
    arrow: ArrowSchemaRef,
    /// The catalog column of each Arrow field, by its `c<id>` name (D-IC13).
    columns: Vec<ColumnId>,
    builders: Vec<Box<dyn ArrayBuilder>>,
    rows_in_builders: usize,
    batches: Vec<RecordBatch>,
    bytes: u64,
    first_at: Option<Instant>,
    /// How long the first record sat in the log before this worker took it: the worker's clock
    /// minus the record's `arrived_at_us`. `None` for a tombstone, or when the clocks disagree.
    log_wait: Option<Duration>,
    range: BatchRange,
    committed: Watermark,
    /// A keyed table holds its rows by key until `close`, so the last record of a key wins and
    /// the file is written in key order. `None` for an append-only table.
    changes: Option<BTreeMap<CanonicalKey, Change>>,
    /// A CDC mirror: the size threshold waits for the end of a commit LSN (P12.38 A-CDC3).
    cdc: bool,
    /// The highest source position pushed or carried; every new one must be above it (CDC-L3).
    last: Option<SourcePosition>,
}

enum Change {
    Put(Vec<Cell>),
    Delete,
}

fn reason_of(fault: Fault) -> Reason {
    match fault {
        Fault::BadEncoding => Reason::BadEncoding,
        Fault::UnboundTable => Reason::UnboundTable,
        Fault::RowShape => Reason::RowShape,
        Fault::NullKey => Reason::NullKey,
        Fault::MissingRequiredField => Reason::MissingRequiredField,
        Fault::BadKey => Reason::BadKey,
        Fault::TombstoneNotDelete => Reason::TombstoneNotDelete,
    }
}

fn cause_of(err: DecodeError) -> LakeCause {
    match err {
        DecodeError::Invalid(fault) => LakeCause::Fault(reason_of(fault)),
        DecodeError::Unsupported(Skew::NewerFormat) => LakeCause::NewerFormat,
        DecodeError::Unsupported(Skew::NewerRevision) => LakeCause::NewerRevision,
    }
}

fn shape_stop(err: impl std::fmt::Display) -> LakeStop {
    tracing::warn!(error = %err, "lake.pending_shape");
    permanent(LakeCause::Shape)
}

fn builder_for(ty: &DataType) -> Result<Box<dyn ArrayBuilder>, LakeStop> {
    Ok(match ty {
        DataType::Int32 => Box::new(Int32Builder::new()),
        DataType::Int64 => Box::new(Int64Builder::new()),
        DataType::Float64 => Box::new(Float64Builder::new()),
        DataType::Boolean => Box::new(BooleanBuilder::new()),
        DataType::Utf8 => Box::new(StringBuilder::new()),
        DataType::LargeBinary => Box::new(LargeBinaryBuilder::new()),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let builder = TimestampMicrosecondBuilder::new();
            Box::new(match zone {
                Some(zone) => builder.with_timezone(zone.clone()),
                None => builder,
            })
        }
        other => return Err(shape_stop(format!("no builder for {other}"))),
    })
}

fn size_of(value: Option<&Value>) -> u64 {
    match value {
        None => NULL_BYTES,
        Some(Value::Integer(_)) => 4,
        Some(
            Value::Bigint(_)
            | Value::DoublePrecision(_)
            | Value::Timestamp(_)
            | Value::Timestamptz(_),
        ) => 8,
        Some(Value::Boolean(_)) => 1,
        Some(Value::Varchar(text) | Value::Text(text)) => text.len() as u64,
        Some(Value::Bytea(bytes)) => bytes.len() as u64,
    }
}

fn append(builder: &mut dyn ArrayBuilder, value: Option<&Value>) -> Result<(), LakeStop> {
    fn typed<T: ArrayBuilder>(builder: &mut dyn ArrayBuilder) -> Result<&mut T, LakeStop> {
        builder
            .as_any_mut()
            .downcast_mut::<T>()
            .ok_or_else(|| shape_stop("a cell does not match its column"))
    }
    let Some(value) = value else {
        return append_null(builder);
    };
    match value {
        Value::Integer(n) => typed::<Int32Builder>(builder)?.append_value(*n),
        Value::Bigint(n) => typed::<Int64Builder>(builder)?.append_value(*n),
        Value::DoublePrecision(n) => typed::<Float64Builder>(builder)?.append_value(*n),
        Value::Boolean(flag) => typed::<BooleanBuilder>(builder)?.append_value(*flag),
        Value::Timestamp(micros) | Value::Timestamptz(micros) => {
            typed::<TimestampMicrosecondBuilder>(builder)?.append_value(*micros);
        }
        Value::Varchar(text) | Value::Text(text) => {
            typed::<StringBuilder>(builder)?.append_value(text);
        }
        Value::Bytea(bytes) => typed::<LargeBinaryBuilder>(builder)?.append_value(bytes),
    }
    Ok(())
}

fn append_null(builder: &mut dyn ArrayBuilder) -> Result<(), LakeStop> {
    macro_rules! null {
        ($($ty:ty),*) => {
            $(if let Some(b) = builder.as_any_mut().downcast_mut::<$ty>() {
                b.append_null();
                return Ok(());
            })*
        };
    }
    null!(
        Int32Builder,
        Int64Builder,
        Float64Builder,
        BooleanBuilder,
        StringBuilder,
        LargeBinaryBuilder,
        TimestampMicrosecondBuilder
    );
    Err(shape_stop("a null does not match its column"))
}

fn cell_of(cells: &[Cell], column: ColumnId) -> Option<&Value> {
    cells
        .iter()
        .find(|cell| cell.column == column)
        .map(|cell| &cell.value)
}

impl Pending {
    /// Built from the loaded table's current schema and partition spec. `layout`
    /// only decodes records. `last` is the highest source position already read.
    pub(crate) fn new(
        table: &Table,
        layout: &LakeLayout,
        committed: &Watermark,
        last: Option<SourcePosition>,
    ) -> Result<Self, LakeStop> {
        let arrow = Arc::new(
            schema_to_arrow_schema(table.metadata().current_schema()).map_err(shape_stop)?,
        );
        let columns = arrow
            .fields()
            .iter()
            .map(|field| column_of(field.name()).ok_or_else(|| shape_stop("a field has no column")))
            .collect::<Result<Vec<_>, _>>()?;
        let builders = arrow
            .fields()
            .iter()
            .map(|field| builder_for(field.data_type()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            layout: layout.clone(),
            table: table.clone(),
            arrow,
            columns,
            builders,
            rows_in_builders: 0,
            batches: Vec::new(),
            bytes: 0,
            first_at: None,
            log_wait: None,
            range: BatchRange {
                start: BTreeMap::new(),
                end: BTreeMap::new(),
            },
            committed: committed.clone(),
            changes: (layout.identity() == Identity::Key).then(BTreeMap::new),
            cdc: layout.stream() == StreamKind::Cdc,
            last,
        })
    }

    /// The batch read while this one commits (AW-3): same table and layout, its range starting
    /// at this batch's end, its source order after this batch's last record.
    pub(crate) fn after(&self) -> Result<Self, LakeStop> {
        Self::new(
            &self.table,
            &self.layout,
            &self.committed.advanced(&self.range),
            self.last,
        )
    }

    /// The next `Pending` starts from `range`, so a batch that committed nothing (only
    /// tombstones for absent keys) is covered by the next commit's range. Records already
    /// pushed keep their ends.
    pub(crate) fn carry(mut self, range: BatchRange) -> Self {
        self.range.start.extend(range.start);
        for (partition, end) in range.end {
            self.range.end.entry(partition).or_insert(end);
        }
        self
    }

    pub(crate) fn into_range(self) -> BatchRange {
        self.range
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.first_at.is_none()
    }

    /// When the batch took its first record; its freshness clock (P13.9 ticket 7).
    pub(crate) fn opened_at(&self) -> Option<Instant> {
        self.first_at
    }

    pub(crate) fn log_wait(&self) -> Option<Duration> {
        self.log_wait
    }

    /// Decodes `record` and appends its row. A decode fault is `Permanent`
    /// except a newer revision, which `lake_stop` maps to `Retryable`.
    pub(crate) fn push(&mut self, record: &Record) -> Result<(), LakeStop> {
        let partition = record.partition;
        let stop = |cause| LakeStop::Permanent {
            partition: Some(partition),
            cause,
        };
        let decoded = decode(&self.layout, &record.key, record.value.as_deref())
            .map_err(|err| stop(cause_of(err)))?;
        let key_of = |cells: &[Cell]| {
            CanonicalKey::of(&self.layout, cells)
                .map_err(|_| stop(LakeCause::Fault(Reason::BadKey)))
        };
        let source = match &decoded {
            Decoded::Put { source, .. } | Decoded::Delete { source, .. } => *source,
        };
        let arrived_us = match &decoded {
            Decoded::Put { arrived_at_us, .. } => Some(*arrived_at_us),
            Decoded::Delete { .. } => None,
        };
        if let Some(source) = source {
            if self.last.is_some_and(|last| source <= last) {
                return Err(stop(LakeCause::SourceOrder));
            }
            self.last = Some(source);
        }
        let row_bytes = match (decoded, self.changes.is_some()) {
            (Decoded::Put { cells, .. }, false) => self.append_row(&cells)?,
            (Decoded::Put { cells, .. }, true) => {
                let key = key_of(&cells)?;
                let bytes = cells.iter().map(|c| size_of(Some(&c.value))).sum();
                self.changes
                    .get_or_insert_default()
                    .insert(key, Change::Put(cells));
                bytes
            }
            (Decoded::Delete { key, .. }, true) => {
                let key = key_of(&key)?;
                self.changes
                    .get_or_insert_default()
                    .insert(key, Change::Delete);
                0
            }
            (Decoded::Delete { .. }, false) => {
                return Err(stop(LakeCause::Fault(Reason::RowShape)));
            }
        };
        self.bytes += row_bytes;
        if self.first_at.is_none() {
            self.first_at = Some(Instant::now());
            self.log_wait = arrived_us.and_then(log_wait_since);
        }
        self.range
            .start
            .entry(partition)
            .or_insert_with(|| self.committed.position(partition).cloned());
        self.range.end.insert(partition, record.next.clone());
        Ok(())
    }

    /// Appends one row to the builders and returns its bytes; cuts a Arrow batch when full.
    fn append_row(&mut self, cells: &[Cell]) -> Result<u64, LakeStop> {
        let mut row_bytes = 0;
        for (column, builder) in self.columns.iter().zip(&mut self.builders) {
            let value = cell_of(cells, *column);
            row_bytes += size_of(value);
            append(builder.as_mut(), value)?;
        }
        self.rows_in_builders += 1;
        if self.rows_in_builders >= ROWS_PER_BATCH {
            self.cut()?;
        }
        Ok(row_bytes)
    }

    fn cut(&mut self) -> Result<(), LakeStop> {
        if self.rows_in_builders == 0 {
            return Ok(());
        }
        let columns: Vec<ArrayRef> = self.builders.iter_mut().map(|b| b.finish()).collect();
        let batch = RecordBatch::try_new(Arc::clone(&self.arrow), columns).map_err(shape_stop)?;
        self.batches.push(batch);
        self.rows_in_builders = 0;
        Ok(())
    }

    /// When the time path is due: `interval` after the first pending record.
    pub(crate) fn deadline(&self, policy: &CommitPolicy) -> Option<Instant> {
        self.first_at.map(|first| first + policy.interval)
    }

    /// Whether a Table API table must commit now: the time path or the size path. A CDC mirror
    /// never closes here; it closes at the end of a commit LSN ([`Self::cuts_before`], or the
    /// ingest loop when no record is ready).
    pub(crate) fn due(&self, now: Instant, policy: &CommitPolicy) -> bool {
        !self.cdc && self.closable(now, policy)
    }

    pub(crate) fn is_cdc(&self) -> bool {
        self.cdc
    }

    fn timed_out(&self, now: Instant, policy: &CommitPolicy) -> bool {
        self.deadline(policy).is_some_and(|at| now >= at)
    }

    /// Whether the batch could close now: by size or time, CDC included.
    pub(crate) fn closable(&self, now: Instant, policy: &CommitPolicy) -> bool {
        self.size_reached(policy) || self.timed_out(now, policy)
    }

    pub(crate) fn size_reached(&self, policy: &CommitPolicy) -> bool {
        self.bytes >= policy.max_bytes && !self.is_empty()
    }

    /// Whether the batch is due (by size or time) and `record` starts a new commit LSN (or is a
    /// copy row), so the batch can close without cutting inside one LSN (A-CDC3). Only a CDC
    /// mirror ever answers `true`.
    pub(crate) fn cuts_before(
        &self,
        record: &Record,
        now: Instant,
        policy: &CommitPolicy,
    ) -> Result<bool, LakeStop> {
        if !self.cdc || !self.closable(now, policy) {
            return Ok(false);
        }
        let decoded =
            decode(&self.layout, &record.key, record.value.as_deref()).map_err(|err| {
                LakeStop::Permanent {
                    partition: Some(record.partition),
                    cause: cause_of(err),
                }
            })?;
        let (Decoded::Put { source, .. } | Decoded::Delete { source, .. }) = decoded;
        Ok(source.is_none_or(|next| {
            next.class == PositionClass::Copy
                || self
                    .last
                    .is_none_or(|last| last.class == PositionClass::Copy || last.lsn != next.lsn)
        }))
    }

    /// Writes the pending rows as Parquet and returns the files with the log
    /// range they cover.
    pub(crate) async fn close(mut self) -> Result<Batch, LakeStop> {
        let mut keys = Vec::new();
        for (key, change) in std::mem::take(&mut self.changes).unwrap_or_default() {
            if let Change::Put(cells) = change {
                self.append_row(&cells)?;
            }
            keys.push(key);
        }
        self.cut()?;
        let metadata = self.table.metadata();
        let schema = metadata.current_schema().clone();
        let spec = metadata.default_partition_spec().clone();
        let props = TableProperties::try_from(metadata.properties()).map_err(retryable)?;
        let parquet = ParquetWriterBuilder::from_table_properties(&props, schema.clone())
            .map_err(retryable)?;
        let rolling = RollingFileWriterBuilder::new(
            parquet,
            props.write_target_file_size_bytes,
            self.table.file_io().clone(),
            DefaultLocationGenerator::new(metadata).map_err(retryable)?,
            DefaultFileNameGenerator::new(
                format!("{:032x}", rand::random::<u128>()),
                None,
                DataFileFormat::Parquet,
            ),
        );
        let splitter = if spec.is_unpartitioned() {
            None
        } else {
            Some(
                RecordBatchPartitionSplitter::try_new_with_computed_values(
                    schema.clone(),
                    spec.clone(),
                )
                .map_err(retryable)?,
            )
        };
        let mut writer = TaskWriter::new_with_partition_splitter(
            DataFileWriterBuilder::new(rolling),
            true,
            schema,
            spec,
            splitter,
        );
        for batch in self.batches {
            writer.write(batch).await.map_err(retryable)?;
        }
        let files = writer.close().await.map_err(retryable)?;
        Ok(Batch {
            files,
            range: self.range,
            keys,
            top: self.last,
        })
    }
}
