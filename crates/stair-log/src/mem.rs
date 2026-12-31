// SPDX-License-Identifier: Apache-2.0
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream;
use tokio::sync::Notify;

use crate::{
    AppendError, Appended, ConsumerId, LogAdmin, LogAppend, LogError, LogProvision, LogRead,
    LogRecord, Partition, Position, ProvisionError, ReadFrom, Record, RecordStream, RefusedReason,
    SAVED_PORTION_BYTES, SAVED_PORTION_ROWS, SavedRow, SavedRows, StreamId, StreamInfo, StreamSpec,
};

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
const NUMBER_BYTES: usize = 8;
const FRAME_VERSION_BYTES: usize = 1;
const PART_LEN_PREFIX_BYTES: usize = 2;
const REFILL_VALUE: &[u8] = b"refill";

/// One-shot fault applied to the next `append` call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    LoseAck,
    RetryDuplicate,
    Unavailable,
    Refuse(RefusedReason),
}

/// One `LogProvision` call, in the order the log saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProvisionCall {
    Ensure(StreamId),
    Describe(StreamId),
}

/// In-memory log with test hooks for the conformance suite.
pub struct MemLog {
    inner: Arc<Inner>,
}

struct Inner {
    state: Mutex<State>,
    new_records: Notify,
}

struct State {
    partition_count: u32,
    next_instance: u64,
    session: u64,
    next_sequence: u64,
    fault: Option<Fault>,
    durable: bool,
    fail_provision: bool,
    provision_calls: Vec<ProvisionCall>,
    streams: HashMap<StreamId, StreamLog>,
    next_saved: i64,
    saved: BTreeMap<i64, Saved>,
}

/// One row of [`SavedRows`].
struct Saved {
    table: [u8; 16],
    cells: Vec<Option<String>>,
    refused: Option<String>,
}

struct StreamLog {
    instance: u64,
    partitions: Vec<PartitionLog>,
}

#[derive(Default)]
struct PartitionLog {
    /// Ordinal of `entries[0]`.
    start: u64,
    entries: Vec<Entry>,
    /// Bumped by every `truncate_and_refill`.
    epoch: u64,
    /// `(ordinal, epoch after)` of each truncation.
    rewrites: Vec<(u64, u64)>,
    /// `(session, sequence)` pairs already stored.
    delivered: HashSet<(u64, u64)>,
}

struct Entry {
    key: Bytes,
    value: Option<Bytes>,
    epoch: u64,
    /// Set by `inject_gap`: reads skip this ordinal without yielding it.
    hidden: bool,
}

/// A decoded boundary: the gap before `ordinal`, as of `epoch`.
#[derive(Clone, Copy)]
struct Cursor {
    ordinal: u64,
    epoch: u64,
}

impl MemLog {
    pub fn new(partitions: u32) -> Self {
        assert!(partitions > 0, "a log needs at least one partition");
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State {
                    partition_count: partitions,
                    next_instance: 0,
                    session: 0,
                    next_sequence: 0,
                    fault: None,
                    durable: true,
                    fail_provision: false,
                    provision_calls: Vec::new(),
                    streams: HashMap::new(),
                    next_saved: 0,
                    saved: BTreeMap::new(),
                }),
                new_records: Notify::new(),
            }),
        }
    }

    /// `ensure` with the constructor's partitions: creates `name` when absent, else leaves it.
    pub fn create_stream(&self, name: &str) -> StreamId {
        let stream = StreamId::new(name);
        let mut state = self.state();
        let count = state.partition_count;
        state.ensure_stream(&stream, count);
        stream
    }

    /// `false`: `ensure` returns `NotDurable`.
    pub fn set_durable(&self, durable: bool) {
        self.state().durable = durable;
    }

    /// The next `ensure` or `describe` is `Unavailable`.
    pub fn fail_next_provision(&self) {
        self.state().fail_provision = true;
    }

    /// Every `LogProvision` call, in order.
    pub fn provision_calls(&self) -> Vec<ProvisionCall> {
        self.state().provision_calls.clone()
    }

    /// Replaces the stream with an empty one of a new instance; old positions become foreign.
    pub fn recreate(&self, stream: &StreamId) {
        let mut state = self.state();
        if state.streams.contains_key(stream) {
            let fresh = state.fresh_stream_log();
            state.streams.insert(stream.clone(), fresh);
        }
        drop(state);
        self.inner.new_records.notify_waiters();
    }

    /// Drops records from boundary `at` on and refills `refilled` new ones at the same ordinals.
    /// A position that was past `at` before the call now reads `Truncated`.
    pub fn truncate_and_refill(
        &self,
        stream: &StreamId,
        partition: Partition,
        at: &Position,
        refilled: usize,
    ) {
        let mut state = self.state();
        let Some(log) = state.streams.get_mut(stream) else {
            return;
        };
        let Ok(cursor) = cursor_of(log, at) else {
            return;
        };
        let Some(part) = log.partitions.get_mut(partition.index() as usize) else {
            return;
        };
        if cursor.ordinal < part.start || cursor.ordinal > part.end() {
            return;
        }
        part.entries
            .truncate((cursor.ordinal - part.start) as usize);
        part.epoch += 1;
        part.rewrites.push((cursor.ordinal, part.epoch));
        for _ in 0..refilled {
            part.entries.push(Entry {
                key: Bytes::new(),
                value: Some(Bytes::from_static(REFILL_VALUE)),
                epoch: part.epoch,
                hidden: false,
            });
        }
        drop(state);
        self.inner.new_records.notify_waiters();
    }

    /// Hides the second stored record of `partition`, so reads skip its ordinal. `false` when the
    /// partition holds fewer than three records, so a record would not sit on each side.
    pub fn inject_gap(&self, stream: &StreamId, partition: Partition) -> bool {
        let mut state = self.state();
        let hidden = state
            .streams
            .get_mut(stream)
            .and_then(|log| log.partitions.get_mut(partition.index() as usize))
            .filter(|part| part.entries.len() >= 3)
            .map(|part| part.entries[1].hidden = true)
            .is_some();
        drop(state);
        self.inner.new_records.notify_waiters();
        hidden
    }

    /// The next append starts a new producer session.
    pub fn new_session(&self) {
        let mut state = self.state();
        state.session += 1;
        state.next_sequence = 0;
    }

    /// Saves one row of `table`, as the app's insert does; answers its id.
    pub fn save_row(&self, table: [u8; 16], cells: Vec<Option<String>>) -> i64 {
        let mut state = self.state();
        state.next_saved += 1;
        let id = state.next_saved;
        let row = Saved {
            table,
            cells,
            refused: None,
        };
        state.saved.insert(id, row);
        id
    }

    /// Every saved row that is left, by id, with the reason when it was refused.
    pub fn saved_left(&self) -> Vec<(i64, Option<String>)> {
        self.state()
            .saved
            .iter()
            .map(|(&id, row)| (id, row.refused.clone()))
            .collect()
    }

    /// Applies to the next `append` or `append_saved` call only.
    pub fn inject(&self, fault: Fault) {
        self.state().fault = Some(fault);
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn fresh_stream_log(&mut self) -> StreamLog {
        self.fresh_stream_log_of(self.partition_count)
    }

    fn fresh_stream_log_of(&mut self, partitions: u32) -> StreamLog {
        self.next_instance += 1;
        StreamLog {
            instance: self.next_instance,
            partitions: (0..partitions).map(|_| PartitionLog::default()).collect(),
        }
    }

    fn ensure_stream(&mut self, stream: &StreamId, partitions: u32) -> StreamInfo {
        if !self.streams.contains_key(stream) {
            let fresh = self.fresh_stream_log_of(partitions);
            self.streams.insert(stream.clone(), fresh);
        }
        info_of(&self.streams[stream])
    }

    /// Records the call, then applies the one-shot provision failure.
    fn begin_provision(&mut self, call: ProvisionCall) -> Result<(), ProvisionError> {
        self.provision_calls.push(call);
        if std::mem::take(&mut self.fail_provision) {
            return Err(ProvisionError::Unavailable("injected".to_owned()));
        }
        Ok(())
    }

    fn stream(&self, stream: &StreamId) -> Result<&StreamLog, LogError> {
        self.streams.get(stream).ok_or(LogError::UnknownStream)
    }

    fn append_batch(
        &mut self,
        stream: &StreamId,
        records: &[LogRecord],
        fault: Option<Fault>,
    ) -> Vec<Result<Appended, AppendError>> {
        match fault {
            Some(Fault::Unavailable) => return vec![Err(AppendError::Unavailable); records.len()],
            Some(Fault::Refuse(reason)) => {
                return vec![Err(AppendError::Refused(reason)); records.len()];
            }
            _ => {}
        }
        let Some(log) = self.streams.get_mut(stream) else {
            return vec![Err(AppendError::Unavailable); records.len()];
        };
        let deliveries = if fault == Some(Fault::RetryDuplicate) {
            2
        } else {
            1
        };
        let mut results = Vec::with_capacity(records.len());
        for record in records {
            let index = partition_for(&record.key, self.partition_count);
            let part = &mut log.partitions[index as usize];
            let delivery_id = (self.session, self.next_sequence);
            self.next_sequence += 1;
            let ordinal = part.end();
            for _ in 0..deliveries {
                if part.delivered.insert(delivery_id) {
                    part.entries.push(Entry {
                        key: record.key.clone(),
                        value: record.value.clone(),
                        epoch: part.epoch,
                        hidden: false,
                    });
                }
            }
            results.push(if fault == Some(Fault::LoseAck) {
                Err(AppendError::OutcomeUnknown)
            } else {
                Ok(Appended {
                    partition: Partition::new(index),
                    position: position(log.instance, ordinal, part.epoch),
                    next: position(log.instance, ordinal + 1, part.epoch),
                })
            });
        }
        results
    }

    /// `Ok(None)` when the cursor sits at the end and a reader must wait.
    fn next_record(
        &self,
        stream: &StreamId,
        partition: Partition,
        instance: u64,
        cursor: Cursor,
    ) -> Result<Option<(Record, Cursor)>, LogError> {
        let log = self.stream(stream)?;
        if log.instance != instance {
            return Err(LogError::ForeignPosition);
        }
        let part = log.partition(partition)?;
        part.check(cursor)?;
        let mut ordinal = cursor.ordinal;
        let entry = loop {
            match part.entry(ordinal) {
                None => return Ok(None),
                Some(entry) if entry.hidden => ordinal += 1,
                Some(entry) => break entry,
            }
        };
        let next_cursor = Cursor {
            ordinal: ordinal + 1,
            epoch: entry.epoch,
        };
        let record = Record {
            partition,
            position: position(instance, ordinal, entry.epoch),
            next: position(instance, next_cursor.ordinal, entry.epoch),
            key: entry.key.clone(),
            value: entry.value.clone(),
        };
        Ok(Some((record, next_cursor)))
    }

    fn boundaries(
        &self,
        stream: &StreamId,
        pick: fn(&PartitionLog) -> u64,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        let log = self.stream(stream)?;
        Ok((0u32..)
            .zip(&log.partitions)
            .map(|(index, part)| {
                (
                    Partition::new(index),
                    position(log.instance, pick(part), part.epoch),
                )
            })
            .collect())
    }
}

impl StreamLog {
    fn partition(&self, partition: Partition) -> Result<&PartitionLog, LogError> {
        self.partitions
            .get(partition.index() as usize)
            .ok_or(LogError::UnknownPartition)
    }
}

impl PartitionLog {
    fn end(&self) -> u64 {
        self.start + self.entries.len() as u64
    }

    fn entry(&self, ordinal: u64) -> Option<&Entry> {
        let offset = ordinal.checked_sub(self.start)?;
        self.entries.get(offset as usize)
    }

    fn is_rewritten_below(&self, cursor: Cursor) -> bool {
        self.rewrites
            .iter()
            .any(|&(at, epoch_after)| epoch_after > cursor.epoch && at < cursor.ordinal)
    }

    /// Read-side checks, in the order of the lost-history rules.
    fn check(&self, cursor: Cursor) -> Result<(), LogError> {
        if self.is_rewritten_below(cursor) {
            return Err(LogError::Truncated);
        }
        if cursor.ordinal < self.start {
            return Err(LogError::TailLost);
        }
        if cursor.ordinal > self.end() {
            return Err(LogError::PositionAhead);
        }
        Ok(())
    }
}

fn info_of(log: &StreamLog) -> StreamInfo {
    StreamInfo {
        partitions: (0u32..)
            .zip(&log.partitions)
            .map(|(index, _)| Partition::new(index))
            .collect(),
    }
}

fn partition_for(key: &[u8], partition_count: u32) -> u32 {
    let hash = key.iter().fold(FNV_OFFSET_BASIS, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(FNV_PRIME)
    });
    (hash % u64::from(partition_count)) as u32
}

fn position(instance: u64, ordinal: u64, epoch: u64) -> Position {
    Position::new(
        Bytes::copy_from_slice(&instance.to_be_bytes()),
        Bytes::copy_from_slice(&ordinal.to_be_bytes()),
        Bytes::copy_from_slice(&epoch.to_be_bytes()),
    )
    .expect("8-byte parts are within the part length bound")
}

/// The three parts of `position`, read back from its frame (`Position` exposes no accessor).
fn position_parts(position: &Position) -> Result<[Bytes; 3], LogError> {
    let frame = position.to_bytes();
    let mut offset = FRAME_VERSION_BYTES;
    let mut parts = [Bytes::new(), Bytes::new(), Bytes::new()];
    for part in &mut parts {
        let prefix = frame
            .get(offset..offset + PART_LEN_PREFIX_BYTES)
            .and_then(|prefix| <[u8; PART_LEN_PREFIX_BYTES]>::try_from(prefix).ok())
            .ok_or(LogError::InvalidPosition)?;
        offset += PART_LEN_PREFIX_BYTES;
        let end = offset + usize::from(u16::from_be_bytes(prefix));
        if end > frame.len() {
            return Err(LogError::InvalidPosition);
        }
        *part = frame.slice(offset..end);
        offset = end;
    }
    Ok(parts)
}

fn number(part: &Bytes) -> Result<u64, LogError> {
    <[u8; NUMBER_BYTES]>::try_from(&part[..])
        .map(u64::from_be_bytes)
        .map_err(|_| LogError::InvalidPosition)
}

/// Refuses another instance's position before reading its ordinal and lineage.
fn cursor_of(log: &StreamLog, boundary: &Position) -> Result<Cursor, LogError> {
    let [instance, ordinal, lineage] = position_parts(boundary)?;
    if number(&instance)? != log.instance {
        return Err(LogError::ForeignPosition);
    }
    Ok(Cursor {
        ordinal: number(&ordinal)?,
        epoch: number(&lineage)?,
    })
}

struct Reader {
    inner: Arc<Inner>,
    stream: StreamId,
    partition: Partition,
    instance: u64,
    cursor: Cursor,
}

impl Reader {
    /// `Ok(None)` when the reader must wait.
    fn step(&mut self) -> Result<Option<Record>, LogError> {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let step = state.next_record(&self.stream, self.partition, self.instance, self.cursor)?;
        Ok(step.map(|(record, next_cursor)| {
            self.cursor = next_cursor;
            record
        }))
    }

    /// Yields records as they become visible; one error ends the stream.
    fn into_stream(self) -> RecordStream {
        stream::unfold(Some(self), |reader| async move {
            let mut reader = reader?;
            let inner = Arc::clone(&reader.inner);
            loop {
                let wake = inner.new_records.notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                match reader.step() {
                    Ok(Some(record)) => return Some((Ok(record), Some(reader))),
                    Ok(None) => wake.await,
                    Err(error) => return Some((Err(error), None)),
                }
            }
        })
        .boxed()
    }
}

#[async_trait]
impl SavedRows for MemLog {
    async fn saved_rows(&self, table: [u8; 16]) -> Result<Vec<SavedRow>, LogError> {
        let state = self.state();
        let waiting = state
            .saved
            .iter()
            .filter(|(_, row)| row.table == table && row.refused.is_none())
            .take(SAVED_PORTION_ROWS);
        let mut bytes = 0;
        let mut portion = Vec::new();
        for (&id, row) in waiting {
            bytes += row.cells.iter().flatten().map(String::len).sum::<usize>();
            if bytes > SAVED_PORTION_BYTES && !portion.is_empty() {
                break;
            }
            portion.push(SavedRow {
                id,
                cells: row.cells.clone(),
            });
        }
        Ok(portion)
    }

    async fn append_saved(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
        ids: &[i64],
    ) -> Result<Position, AppendError> {
        let mut state = self.state();
        let fault = state.fault.take();
        if !ids.iter().all(|id| state.saved.contains_key(id)) {
            return Err(AppendError::Unavailable);
        }
        let outcome = match state.append_batch(stream, records, fault).pop() {
            Some(last) => last.map(|appended| appended.next),
            None => Err(AppendError::Refused(RefusedReason::InvalidRecord)),
        };
        // A lost acknowledgement stored the records, so the rows went with them.
        if matches!(outcome, Ok(_) | Err(AppendError::OutcomeUnknown)) {
            state.saved.retain(|id, _| !ids.contains(id));
        }
        drop(state);
        self.inner.new_records.notify_waiters();
        outcome
    }

    async fn refuse_saved(&self, id: i64, reason: &str) -> Result<(), LogError> {
        if let Some(row) = self.state().saved.get_mut(&id) {
            row.refused = Some(reason.to_owned());
        }
        Ok(())
    }
}

#[async_trait]
impl LogProvision for MemLog {
    async fn ensure(
        &self,
        stream: &StreamId,
        spec: &StreamSpec,
    ) -> Result<StreamInfo, ProvisionError> {
        let mut state = self.state();
        state.begin_provision(ProvisionCall::Ensure(stream.clone()))?;
        if !state.durable {
            return Err(ProvisionError::NotDurable);
        }
        let partitions = spec.partitions.get().min(state.partition_count);
        Ok(state.ensure_stream(stream, partitions))
    }

    async fn describe(&self, stream: &StreamId) -> Result<Option<StreamInfo>, ProvisionError> {
        let mut state = self.state();
        state.begin_provision(ProvisionCall::Describe(stream.clone()))?;
        Ok(state.streams.get(stream).map(info_of))
    }
}

#[async_trait]
impl LogAppend for MemLog {
    async fn append(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
    ) -> Vec<Result<Appended, AppendError>> {
        if records.is_empty() {
            return Vec::new();
        }
        let mut state = self.state();
        let fault = state.fault.take();
        let results = state.append_batch(stream, records, fault);
        drop(state);
        self.inner.new_records.notify_waiters();
        results
    }

    fn boundary_at(&self, stream: &StreamId, next: i64) -> Result<Position, LogError> {
        let ordinal = u64::try_from(next).map_err(|_| LogError::InvalidPosition)?;
        let state = self.state();
        let log = state.stream(stream)?;
        Ok(position(log.instance, ordinal, 0))
    }
}

#[async_trait]
impl LogRead for MemLog {
    async fn read(
        &self,
        stream: &StreamId,
        partition: Partition,
        from: ReadFrom,
    ) -> Result<RecordStream, LogError> {
        let state = self.state();
        let log = state.stream(stream)?;
        let part = log.partition(partition)?;
        let cursor = match from {
            ReadFrom::Start => Cursor {
                ordinal: part.start,
                epoch: part.epoch,
            },
            ReadFrom::End => Cursor {
                ordinal: part.end(),
                epoch: part.epoch,
            },
            ReadFrom::At(boundary) => cursor_of(log, &boundary)?,
        };
        // A rewritten history is reported by the stream, once, not by `read`.
        match part.check(cursor) {
            Ok(()) | Err(LogError::Truncated) => {}
            Err(error) => return Err(error),
        }
        let reader = Reader {
            inner: Arc::clone(&self.inner),
            stream: stream.clone(),
            partition,
            instance: log.instance,
            cursor,
        };
        Ok(reader.into_stream())
    }

    async fn start_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.state().boundaries(stream, |part| part.start)
    }

    async fn end_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.state().boundaries(stream, PartitionLog::end)
    }

    async fn report_progress(
        &self,
        _consumer: &ConsumerId,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<(), LogError> {
        let state = self.state();
        let log = state.stream(stream)?;
        log.partition(partition)?;
        cursor_of(log, boundary).map(drop)
    }

    fn chained(&self) -> bool {
        true
    }
}

#[async_trait]
impl LogAdmin for MemLog {
    async fn trim_before(
        &self,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<Position, LogError> {
        let mut state = self.state();
        let log = state
            .streams
            .get_mut(stream)
            .ok_or(LogError::UnknownStream)?;
        let cursor = cursor_of(log, boundary)?;
        let instance = log.instance;
        let part = log
            .partitions
            .get_mut(partition.index() as usize)
            .ok_or(LogError::UnknownPartition)?;
        if part.is_rewritten_below(cursor) {
            return Err(LogError::Truncated);
        }
        // Exclusive floor: the record at the boundary stays. Above the end trims nothing.
        if cursor.ordinal <= part.end() {
            let dropped = cursor.ordinal.saturating_sub(part.start);
            part.entries.drain(..dropped as usize);
            part.start += dropped;
        }
        Ok(position(instance, part.start, part.epoch))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    const PENDING_WAIT: Duration = Duration::from_millis(50);
    const SERVED_WAIT: Duration = Duration::from_secs(2);

    fn first() -> Partition {
        Partition::new(0)
    }

    fn record(test_id: &str) -> LogRecord {
        LogRecord {
            key: Bytes::from_static(b"key"),
            value: Some(Bytes::copy_from_slice(test_id.as_bytes())),
        }
    }

    async fn append_ok(log: &MemLog, stream: &StreamId, test_id: &str) -> Appended {
        log.append(stream, &[record(test_id)])
            .await
            .remove(0)
            .expect("append succeeds")
    }

    fn stored_values(log: &MemLog, stream: &StreamId) -> Vec<Bytes> {
        let state = log.state();
        let part = state.stream(stream).unwrap().partition(first()).unwrap();
        part.entries
            .iter()
            .filter_map(|entry| entry.value.clone())
            .collect()
    }

    fn copies_of(log: &MemLog, stream: &StreamId, test_id: &str) -> usize {
        stored_values(log, stream)
            .iter()
            .filter(|value| value[..] == *test_id.as_bytes())
            .count()
    }

    async fn end_of(log: &MemLog, stream: &StreamId) -> Position {
        log.end_positions(stream).await.unwrap().remove(0).1
    }

    #[tokio::test]
    async fn lose_ack_stores_once_and_reports_outcome_unknown() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        log.inject(Fault::LoseAck);

        let results = log.append(&stream, &[record("t1")]).await;

        assert_eq!(results.len(), 1);
        assert!(matches!(results[0], Err(AppendError::OutcomeUnknown)));
        assert_eq!(copies_of(&log, &stream, "t1"), 1);
        append_ok(&log, &stream, "t2").await;
        assert_eq!(copies_of(&log, &stream, "t1"), 1, "fault applies once");
    }

    #[tokio::test]
    async fn refuse_and_unavailable_store_nothing_and_keep_their_kind() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");

        log.inject(Fault::Refuse(RefusedReason::NotDurable));
        let refused = log.append(&stream, &[record("t1")]).await;
        log.inject(Fault::Unavailable);
        let unavailable = log.append(&stream, &[record("t1")]).await;

        assert!(matches!(
            refused[0],
            Err(AppendError::Refused(RefusedReason::NotDurable))
        ));
        assert!(matches!(unavailable[0], Err(AppendError::Unavailable)));
        assert!(stored_values(&log, &stream).is_empty());
    }

    #[tokio::test]
    async fn unknown_stream_is_unavailable_for_every_record() {
        let log = MemLog::new(1);
        let results = log
            .append(&StreamId::new("nope"), &[record("a"), record("b")])
            .await;
        assert_eq!(results.len(), 2);
        assert!(
            results
                .iter()
                .all(|result| matches!(result, Err(AppendError::Unavailable)))
        );
    }

    #[tokio::test]
    async fn retry_duplicate_stores_one_copy_and_new_session_resend_is_new() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        log.inject(Fault::RetryDuplicate);

        let results = log.append(&stream, &[record("t1")]).await;

        assert!(results[0].is_ok());
        assert_eq!(copies_of(&log, &stream, "t1"), 1);
        log.new_session();
        append_ok(&log, &stream, "t1").await;
        assert_eq!(copies_of(&log, &stream, "t1"), 2);
    }

    #[tokio::test]
    async fn same_key_lands_on_same_partition() {
        let log = MemLog::new(4);
        let stream = log.create_stream("s");
        let appended = log
            .append(&stream, &[record("a"), record("b"), record("c")])
            .await;
        let partitions: Vec<_> = appended
            .iter()
            .map(|r| r.as_ref().unwrap().partition)
            .collect();
        assert!(partitions.iter().all(|p| *p == partitions[0]));
    }

    #[tokio::test]
    async fn read_serves_in_order_and_waits_at_the_end() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        let appended = append_ok(&log, &stream, "t1").await;

        let mut records = log
            .read(&stream, first(), ReadFrom::At(appended.position.clone()))
            .await
            .unwrap();
        let served = records.next().await.unwrap().unwrap();
        assert_eq!(served.position, appended.position);
        assert_eq!(served.next, appended.next);

        assert!(
            tokio::time::timeout(PENDING_WAIT, records.next())
                .await
                .is_err(),
            "reader waits at the end"
        );
        append_ok(&log, &stream, "t2").await;
        let late = tokio::time::timeout(SERVED_WAIT, records.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(late.value, Some(Bytes::from_static(b"t2")));
    }

    #[tokio::test]
    async fn position_past_the_end_is_ahead() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        let instance = log.state().stream(&stream).unwrap().instance;
        let ahead = position(instance, 5, 0);
        assert!(matches!(
            log.read(&stream, first(), ReadFrom::At(ahead)).await,
            Err(LogError::PositionAhead)
        ));
    }

    #[tokio::test]
    async fn recreate_makes_every_old_position_foreign() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        let old = append_ok(&log, &stream, "t1").await.next;
        // Baseline: before recreate the old boundary is accepted everywhere.
        assert!(
            log.report_progress(&ConsumerId::new("c"), &stream, first(), &old)
                .await
                .is_ok()
        );

        log.recreate(&stream);

        let consumer = ConsumerId::new("c");
        assert!(matches!(
            log.read(&stream, first(), ReadFrom::At(old.clone())).await,
            Err(LogError::ForeignPosition)
        ));
        assert_eq!(
            log.report_progress(&consumer, &stream, first(), &old).await,
            Err(LogError::ForeignPosition)
        );
        assert_eq!(
            log.trim_before(&stream, first(), &old).await,
            Err(LogError::ForeignPosition)
        );
        let fresh = end_of(&log, &stream).await;
        assert_eq!(old.compare(&fresh), Err(LogError::ForeignPosition));
        assert!(
            log.read(&stream, first(), ReadFrom::At(fresh))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn read_across_a_refill_yields_one_truncated_then_ends() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        let kept = append_ok(&log, &stream, "t0").await;
        let cut = append_ok(&log, &stream, "t1").await;
        let old_next = append_ok(&log, &stream, "t2").await.next;

        // Baseline: untouched history streams records.
        let mut baseline = log
            .read(&stream, first(), ReadFrom::At(kept.position.clone()))
            .await
            .unwrap();
        assert!(baseline.next().await.unwrap().is_ok());

        log.truncate_and_refill(&stream, first(), &cut.position, 3);

        let mut stale = log
            .read(&stream, first(), ReadFrom::At(old_next))
            .await
            .unwrap();
        assert_eq!(
            stale.next().await.unwrap().unwrap_err(),
            LogError::Truncated
        );
        assert!(stale.next().await.is_none());
        // A boundary below the cut stays valid and serves the refilled records.
        let mut below = log
            .read(&stream, first(), ReadFrom::At(cut.position))
            .await
            .unwrap();
        let refilled = below.next().await.unwrap().unwrap();
        assert_eq!(refilled.value, Some(Bytes::from_static(REFILL_VALUE)));
    }

    #[tokio::test]
    async fn trim_is_exclusive_idempotent_monotonic_and_never_reuses_ordinals() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        let mut appended = Vec::new();
        for id in ["t0", "t1", "t2", "t3"] {
            appended.push(append_ok(&log, &stream, id).await);
        }
        let floor = appended[2].position.clone();

        let start = log.trim_before(&stream, first(), &floor).await.unwrap();

        assert_eq!(start, floor);
        assert_eq!(stored_values(&log, &stream).len(), 2);
        assert_eq!(copies_of(&log, &stream, "t2"), 1, "floor record stays");
        assert_eq!(
            log.trim_before(&stream, first(), &floor).await.unwrap(),
            start
        );
        let lower = appended[0].position.clone();
        assert_eq!(
            log.trim_before(&stream, first(), &lower).await.unwrap(),
            start
        );
        assert!(matches!(
            log.read(&stream, first(), ReadFrom::At(lower)).await,
            Err(LogError::TailLost)
        ));

        let instance = log.state().stream(&stream).unwrap().instance;
        let above = position(instance, 99, 0);
        assert_eq!(
            log.trim_before(&stream, first(), &above).await.unwrap(),
            start
        );
        assert_eq!(
            stored_values(&log, &stream).len(),
            2,
            "above the end trims nothing"
        );

        let end = end_of(&log, &stream).await;
        let consumer = ConsumerId::new("c");
        log.report_progress(&consumer, &stream, first(), &end)
            .await
            .unwrap();
        let emptied = log.trim_before(&stream, first(), &end).await.unwrap();
        assert_eq!(emptied, end);
        assert_eq!(log.start_positions(&stream).await.unwrap()[0].1, end);
        let after = append_ok(&log, &stream, "t4").await;
        assert_eq!(after.position.compare(&end), Ok(std::cmp::Ordering::Equal));
    }

    #[tokio::test]
    async fn errors_carry_no_record_bytes() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        let secret = LogRecord {
            key: Bytes::from_static(b"k"),
            value: Some(Bytes::from_static(b"SECRET-VALUE-0042")),
        };
        for fault in [
            Fault::LoseAck,
            Fault::Unavailable,
            Fault::Refuse(RefusedReason::InvalidRecord),
        ] {
            log.inject(fault);
            let error = log
                .append(&stream, std::slice::from_ref(&secret))
                .await
                .remove(0)
                .unwrap_err();
            assert!(!format!("{error:?}{error}").contains("SECRET-VALUE-0042"));
        }
    }

    #[tokio::test]
    async fn boundary_at_matches_appended_next_and_refuses_a_negative() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        let appended = append_ok(&log, &stream, "t1").await;
        assert_eq!(log.boundary_at(&stream, -1), Err(LogError::InvalidPosition));
        assert_eq!(
            log.boundary_at(&StreamId::new("missing"), 0),
            Err(LogError::UnknownStream)
        );
        let next = i64::from_be_bytes(appended.next.ordinal().try_into().expect("8 bytes"));
        assert_eq!(
            log.boundary_at(&stream, next).expect("boundary"),
            appended.next
        );
        log.recreate(&stream);
        let other = log.boundary_at(&stream, next).expect("new instance");
        assert_eq!(
            appended.next.compare(&other),
            Err(LogError::ForeignPosition)
        );
    }

    fn spec(partitions: u32) -> StreamSpec {
        StreamSpec {
            partitions: std::num::NonZeroU32::new(partitions).unwrap(),
            max_record_bytes: std::num::NonZeroU32::new(1_000_000).unwrap(),
        }
    }

    #[tokio::test]
    async fn ensure_caps_partitions_and_is_idempotent_whatever_the_second_spec() {
        let log = MemLog::new(3);
        let stream = StreamId::new("p");

        let first = log.ensure(&stream, &spec(8)).await.unwrap();
        let second = log.ensure(&stream, &spec(1)).await.unwrap();

        assert_eq!(first.partitions.len(), 3);
        assert_eq!(first, second);
        assert_eq!(
            log.ensure(&StreamId::new("q"), &spec(2))
                .await
                .unwrap()
                .partitions
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn describe_of_an_absent_name_is_none_and_creates_nothing() {
        let log = MemLog::new(2);
        let stream = StreamId::new("absent");

        assert_eq!(log.describe(&stream).await, Ok(None));
        assert_eq!(log.describe(&stream).await, Ok(None));
        assert!(log.read(&stream, first(), ReadFrom::Start).await.is_err());
    }

    #[tokio::test]
    async fn set_durable_false_refuses_ensure_and_creates_nothing() {
        let log = MemLog::new(2);
        let stream = StreamId::new("p");
        log.set_durable(false);

        assert_eq!(
            log.ensure(&stream, &spec(2)).await,
            Err(ProvisionError::NotDurable)
        );
        assert_eq!(log.describe(&stream).await, Ok(None));
    }

    #[tokio::test]
    async fn fail_next_provision_fails_one_call_then_recovers_and_calls_are_recorded() {
        let log = MemLog::new(2);
        let stream = StreamId::new("p");
        log.fail_next_provision();

        assert!(matches!(
            log.ensure(&stream, &spec(2)).await,
            Err(ProvisionError::Unavailable(_))
        ));
        assert_eq!(log.describe(&stream).await, Ok(None));
        log.ensure(&stream, &spec(2)).await.unwrap();

        assert_eq!(
            log.provision_calls(),
            [
                ProvisionCall::Ensure(stream.clone()),
                ProvisionCall::Describe(stream.clone()),
                ProvisionCall::Ensure(stream),
            ]
        );
    }

    fn one(value: &str) -> [LogRecord; 1] {
        [LogRecord {
            key: Bytes::from_static(b"k"),
            value: Some(Bytes::copy_from_slice(value.as_bytes())),
        }]
    }

    #[tokio::test]
    async fn p1313_saved_rows_come_in_order_by_table_and_in_portions() {
        let log = MemLog::new(1);
        let table = [1; 16];
        let big = |bytes: usize| vec![Some("x".repeat(bytes)), None];
        let first = log.save_row(table, big(SAVED_PORTION_BYTES + 1));
        let second = log.save_row(table, big(SAVED_PORTION_BYTES));
        log.save_row([2; 16], big(1));
        let ids = |rows: Vec<SavedRow>| rows.into_iter().map(|row| row.id).collect::<Vec<_>>();

        // A row above the bytes comes alone, and one of exactly the bytes too.
        assert_eq!(ids(log.saved_rows(table).await.unwrap()), [first]);
        log.refuse_saved(first, "too large").await.unwrap();
        log.save_row(table, big(1));
        assert_eq!(ids(log.saved_rows(table).await.unwrap()), [second]);
        for _ in 0..SAVED_PORTION_ROWS {
            log.save_row([3; 16], big(0));
        }
        log.save_row([3; 16], big(0));
        assert_eq!(
            log.saved_rows([3; 16]).await.unwrap().len(),
            SAVED_PORTION_ROWS
        );
        assert!(log.saved_rows([4; 16]).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn p1313_append_saved_stores_and_deletes_together_or_neither() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        let end = async || log.end_positions(&stream).await.unwrap()[0].1.clone();
        let id = log.save_row([1; 16], vec![None]);
        let empty = end().await;

        for fault in [Fault::Unavailable, Fault::Refuse(RefusedReason::NotDurable)] {
            log.inject(fault);
            assert!(log.append_saved(&stream, &one("a"), &[id]).await.is_err());
        }
        let gone = StreamId::new("gone");
        assert_eq!(
            log.append_saved(&gone, &one("a"), &[id]).await,
            Err(AppendError::Unavailable)
        );
        assert_eq!(
            log.append_saved(&stream, &one("a"), &[id, id + 1]).await,
            Err(AppendError::Unavailable)
        );
        assert_eq!(
            log.append_saved(&stream, &[], &[id]).await,
            Err(AppendError::Refused(RefusedReason::InvalidRecord))
        );
        assert_eq!((end().await, log.saved_left().len()), (empty, 1));

        let next = log.append_saved(&stream, &one("a"), &[id]).await.unwrap();
        assert_eq!((end().await, log.saved_left().len()), (next, 0));
        // Another task has moved the row: nothing is stored again.
        let full = end().await;
        assert_eq!(
            log.append_saved(&stream, &one("a"), &[id]).await,
            Err(AppendError::Unavailable)
        );
        assert_eq!(end().await, full);

        let lost = log.save_row([1; 16], vec![None]);
        log.inject(Fault::LoseAck);
        assert_eq!(
            log.append_saved(&stream, &one("b"), &[lost]).await,
            Err(AppendError::OutcomeUnknown)
        );
        assert!(log.saved_left().is_empty());
        assert_ne!(end().await, full);
    }
}
