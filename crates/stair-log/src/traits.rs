// SPDX-License-Identifier: Apache-2.0
use async_trait::async_trait;
use futures::stream::BoxStream;

use crate::{
    AppendError, Appended, ConsumerId, LogError, LogRecord, Partition, Position, ProvisionError,
    ReadFrom, Record, StreamId, StreamInfo, StreamSpec,
};

pub type RecordStream = BoxStream<'static, Result<Record, LogError>>;

#[async_trait]
pub trait LogAppend: Send + Sync + 'static {
    /// Returns exactly `records.len()` results in input order. An empty slice does no I/O.
    async fn append(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
    ) -> Vec<Result<Appended, AppendError>>;

    /// Log boundary for an integer next offset. No I/O. A negative `next` is `InvalidPosition`.
    fn boundary_at(&self, stream: &StreamId, next: i64) -> Result<Position, LogError>;
}

#[async_trait]
pub trait LogRead: Send + Sync + 'static {
    /// One partition per call. The stream stays pending at the end until a record is visible.
    async fn read(
        &self,
        stream: &StreamId,
        partition: Partition,
        from: ReadFrom,
    ) -> Result<RecordStream, LogError>;

    async fn start_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError>;

    async fn end_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError>;

    /// Advisory label only; trim never reads it.
    async fn report_progress(
        &self,
        consumer: &ConsumerId,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<(), LogError>;

    /// True when positions have no gaps: each record's position equals the previous `next`.
    fn chained(&self) -> bool;
}

#[async_trait]
pub trait LogAdmin: Send + Sync + 'static {
    /// Drops records below `boundary`, returns the new start.
    async fn trim_before(
        &self,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<Position, LogError>;
}

/// Rows [`SavedRows::saved_rows`] answers at most.
pub const SAVED_PORTION_ROWS: usize = 1_000;
/// Bytes of cells one portion of saved rows holds at most, unless one row alone is larger.
pub const SAVED_PORTION_BYTES: usize = 1024 * 1024;

/// A new row of a Lake table that the app's transaction saved and no stream holds yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SavedRow {
    pub id: i64,
    /// Text, in the order of the table's columns; `None` is null.
    pub cells: Vec<Option<String>>,
}

/// The saved rows of a log's database (P13.13 D4, DL-7).
#[async_trait]
pub trait SavedRows: Send + Sync + 'static {
    /// The oldest rows of `table` that were not refused, up to [`SAVED_PORTION_ROWS`] rows or
    /// [`SAVED_PORTION_BYTES`], and always at least one while one waits. A missing table is an
    /// empty one.
    async fn saved_rows(&self, table: [u8; 16]) -> Result<Vec<SavedRow>, LogError>;

    /// Adds `records` and deletes the rows `ids`, in one transaction, and answers the boundary
    /// after the last record. When a row of `ids` is gone, another task has moved it: nothing is
    /// stored and the answer is `Unavailable`. A stream that is gone deletes nothing. Empty
    /// `records` do nothing and are `Refused(InvalidRecord)`.
    async fn append_saved(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
        ids: &[i64],
    ) -> Result<Position, AppendError>;

    /// Keeps the row, with the reason it cannot be moved. `reason` holds no cell value.
    async fn refuse_saved(&self, id: i64, reason: &str) -> Result<(), LogError>;
}

/// Held only by the controller. A task never creates a stream.
#[async_trait]
pub trait LogProvision: Send + Sync + 'static {
    /// Creates `stream` when absent. A second call returns an equal `StreamInfo` and alters
    /// nothing, whatever `spec` says. `NotDurable` when the stream cannot meet the profile.
    async fn ensure(
        &self,
        stream: &StreamId,
        spec: &StreamSpec,
    ) -> Result<StreamInfo, ProvisionError>;

    /// `None` for an absent stream. No side effect.
    async fn describe(&self, stream: &StreamId) -> Result<Option<StreamInfo>, ProvisionError>;
}
