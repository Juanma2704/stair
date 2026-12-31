// SPDX-License-Identifier: Apache-2.0
//! Conformance suite: one set of rows, run against any log through a [`Harness`].

mod boundaries;
mod chained;
mod durable;
mod idempotence;
mod identity;
mod lost;
mod ordering;
mod origin;
mod outcome;
mod provision;
mod trim;
mod visibility;

use std::cmp::Ordering;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::{
    Appended, Fault, LogAdmin, LogAppend, LogError, LogProvision, LogRead, LogRecord, Partition,
    Position, ReadFrom, Record, RecordStream, StreamId, StreamSpec,
};

const READ_TIMEOUT: Duration = Duration::from_secs(10);
const PENDING_WINDOW: Duration = Duration::from_millis(200);
const KEY: &str = "key";
const VERSION_BYTES: usize = 1;
const LEN_PREFIX_BYTES: usize = 2;
const SUITE_PARTITIONS: NonZeroU32 = NonZeroU32::new(4).unwrap();
const SUITE_RECORD_BYTES: NonZeroU32 = NonZeroU32::new(1_000_000).unwrap();
/// The spec every suite stream is ensured with.
const SUITE_SPEC: StreamSpec = StreamSpec {
    partitions: SUITE_PARTITIONS,
    max_record_bytes: SUITE_RECORD_BYTES,
};

/// Backend under test: the log plus the hooks that provoke a fault or a new origin.
#[async_trait]
pub trait Harness: Send + Sync {
    type Log: LogAppend + LogRead;

    fn log(&self) -> Arc<Self::Log>;
    fn provision(&self) -> Arc<dyn LogProvision>;
    /// A name no other run uses. The harness owns uniqueness; no log mints.
    fn unique_name(&self) -> StreamId;
    /// `ensure(unique_name())`.
    async fn fresh_stream(&self) -> StreamId {
        let stream = self.unique_name();
        self.provision()
            .ensure(&stream, &SUITE_SPEC)
            .await
            .expect("ensure a fresh stream");
        stream
    }
    /// Makes the next `ensure` unable to meet the durable profile. `Ok(false)` when the backend
    /// has no such hook. The row that uses it runs last: the backend may stay broken after it.
    async fn break_durable_profile(&self) -> Result<bool, String>;
    /// `Ok(false)` when the backend cannot inject this fault; the rows that need it are `NotMet`.
    async fn inject(&self, fault: Fault) -> Result<bool, String>;
    async fn new_session(&self) -> Result<bool, String>;
    async fn recreate(&self, stream: &StreamId) -> Result<bool, String>;
    async fn truncate_and_refill(
        &self,
        stream: &StreamId,
        partition: Partition,
        at: &Position,
    ) -> Result<bool, String>;
    /// Makes reads skip one stored ordinal of the partition, which holds at least three records.
    async fn inject_gap(&self, stream: &StreamId, partition: Partition) -> Result<bool, String>;
    /// Deletes the stored payload object the first committed entry of the partition points to.
    /// `Ok(false)` when the backend has no separate payload object.
    async fn delete_object(&self, stream: &StreamId, partition: Partition) -> Result<bool, String>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Pass,
    /// A rule was violated.
    Fail(String),
    /// The backend cannot provoke the case; never a silent skip.
    NotMet(&'static str),
}

/// One outcome per row id, in run order.
#[derive(Debug)]
pub struct Report {
    pub rows: Vec<(&'static str, Outcome)>,
}

/// Ordering, boundaries, visibility, durable ack, idempotence, outcome unknown, origin,
/// provisioning, retry class, identity.
pub async fn run_stage1<H: Harness>(h: &H) -> Report {
    Report {
        rows: vec![
            ("ordering", verdict(ordering::check(h).await)),
            ("boundaries", verdict(boundaries::check(h).await)),
            ("visibility", verdict(visibility::check(h).await)),
            ("durable.happy", verdict(durable::happy(h).await)),
            ("durable.fault", verdict(durable::fault(h).await)),
            ("idempotence.retry", verdict(idempotence::retry(h).await)),
            (
                "idempotence.new_session",
                verdict(idempotence::new_session(h).await),
            ),
            ("outcome.lose_ack", verdict(outcome::lose_ack(h).await)),
            ("origin.foreign", verdict(origin::foreign(h).await)),
            ("origin.ahead", verdict(origin::ahead(h).await)),
            ("origin.refill", verdict(origin::refill(h).await)),
            (
                "origin.oob_recreate",
                verdict(origin::oob_recreate(h).await),
            ),
            ("provision.create", verdict(provision::create(h).await)),
            (
                "provision.idempotent",
                verdict(provision::idempotent(h).await),
            ),
            (
                "provision.other_spec",
                verdict(provision::other_spec(h).await),
            ),
            (
                "provision.describe_absent",
                verdict(provision::describe_absent(h).await),
            ),
            (
                "provision.fresh_empty",
                verdict(provision::fresh_empty(h).await),
            ),
            ("retry.log", verdict(provision::retry_log())),
            ("retry.provision", verdict(provision::retry_provision())),
            ("identity.lineage", verdict(identity::lineage())),
            ("identity.parts", verdict(identity::parts())),
            (
                "provision.not_durable",
                verdict(provision::not_durable(h).await),
            ),
        ],
    }
}

/// Chained reads, for logs whose `chained()` is true; any other log is `NotMet`.
pub async fn run_chained<H: Harness>(h: &H) -> Report {
    Report {
        rows: vec![
            ("chained.contiguous", verdict(chained::contiguous(h).await)),
            ("chained.gap", verdict(chained::gap(h).await)),
        ],
    }
}

/// A lost payload object ends the read with `ObjectLost`, for logs with out-of-line payloads.
pub async fn run_lost_object<H: Harness>(h: &H) -> Report
where
    H::Log: LogAdmin,
{
    Report {
        rows: vec![
            ("lost.object", verdict(lost::object(h).await)),
            ("lost.trimmed", verdict(lost::trimmed(h).await)),
        ],
    }
}

/// Trim safety, for logs that implement `LogAdmin`.
pub async fn run_trim<H: Harness>(h: &H) -> Report
where
    H::Log: LogAdmin,
{
    Report {
        rows: vec![
            ("trim.exclusive", verdict(trim::exclusive(h).await)),
            ("trim.tail_lost", verdict(trim::tail_lost(h).await)),
            (
                "trim.idempotent_monotonic",
                verdict(trim::idempotent_monotonic(h).await),
            ),
            ("trim.above_end", verdict(trim::above_end(h).await)),
            ("trim.foreign", verdict(trim::foreign(h).await)),
            ("trim.recreate", verdict(trim::recreate(h).await)),
            ("trim.full", verdict(trim::full(h).await)),
            (
                "trim.progress_independent",
                verdict(trim::progress_independent(h).await),
            ),
            (
                "trim.concurrent_read",
                verdict(trim::concurrent_read(h).await),
            ),
        ],
    }
}

/// Why a row stopped before its last check.
enum Stop {
    Fail(String),
    NotMet(&'static str),
}

impl From<String> for Stop {
    fn from(failure: String) -> Self {
        Self::Fail(failure)
    }
}

type Check = Result<(), Stop>;

fn verdict(check: Check) -> Outcome {
    match check {
        Ok(()) => Outcome::Pass,
        Err(Stop::Fail(failure)) => Outcome::Fail(failure),
        Err(Stop::NotMet(reason)) => Outcome::NotMet(reason),
    }
}

/// `Ok(false)` from a harness hook means the backend cannot do it.
fn hook(answer: Result<bool, String>, unsupported: &'static str) -> Check {
    if answer? {
        Ok(())
    } else {
        Err(Stop::NotMet(unsupported))
    }
}

fn ensure(holds: bool, rule: &str) -> Result<(), String> {
    if holds { Ok(()) } else { Err(rule.to_owned()) }
}

fn test_record(key: &str, test_id: &str) -> LogRecord {
    LogRecord {
        key: Bytes::copy_from_slice(key.as_bytes()),
        value: Some(Bytes::copy_from_slice(test_id.as_bytes())),
    }
}

fn is_copy_of(record: &Record, test_id: &str) -> bool {
    record.value.as_deref() == Some(test_id.as_bytes())
}

/// Equal ordinals within one instance. Lineage may differ between a record and its boundary.
fn same(left: &Position, right: &Position) -> bool {
    left.compare(right) == Ok(Ordering::Equal)
}

/// A boundary one ordinal above `end`.
fn above(end: &Position) -> Result<Position, String> {
    let mut frame = end.to_bytes().to_vec();
    let ordinal_prefix = VERSION_BYTES + LEN_PREFIX_BYTES + part_len(&frame, VERSION_BYTES);
    let ordinal_start = ordinal_prefix + LEN_PREFIX_BYTES;
    let ordinal_end = ordinal_start + part_len(&frame, ordinal_prefix);
    // Big-endian increment: carry on while a byte wraps to zero.
    let bumped = frame[ordinal_start..ordinal_end]
        .iter_mut()
        .rev()
        .any(|byte| {
            *byte = byte.wrapping_add(1);
            *byte != 0
        });
    ensure(bumped, "the ordinal is at its maximum")?;
    Position::from_bytes(&frame).map_err(|error| format!("rebuilding a position failed: {error}"))
}

fn part_len(frame: &[u8], prefix_at: usize) -> usize {
    usize::from(u16::from_be_bytes([frame[prefix_at], frame[prefix_at + 1]]))
}

async fn append_all<L: LogAppend>(
    log: &L,
    stream: &StreamId,
    records: &[LogRecord],
) -> Result<Vec<Appended>, String> {
    let results = log.append(stream, records).await;
    if results.len() != records.len() {
        return Err(format!(
            "append returned {} results for {} records",
            results.len(),
            records.len()
        ));
    }
    results
        .into_iter()
        .map(|result| result.map_err(|error| format!("append failed: {error}")))
        .collect()
}

async fn append_one<L: LogAppend>(
    log: &L,
    stream: &StreamId,
    key: &str,
    test_id: &str,
) -> Result<Appended, String> {
    let mut appended = append_all(log, stream, &[test_record(key, test_id)]).await?;
    Ok(appended.remove(0))
}

/// One batch of `count` records with `KEY` and test ids `<label>-<index>`.
async fn append_numbered<L: LogAppend>(
    log: &L,
    stream: &StreamId,
    label: &str,
    count: usize,
) -> Result<Vec<Appended>, String> {
    let records: Vec<_> = (0..count)
        .map(|index| test_record(KEY, &format!("{label}-{index}")))
        .collect();
    append_all(log, stream, &records).await
}

fn pick(boundaries: Vec<(Partition, Position)>, partition: Partition) -> Result<Position, String> {
    boundaries
        .into_iter()
        .find(|(listed, _)| *listed == partition)
        .map(|(_, boundary)| boundary)
        .ok_or_else(|| format!("no boundary for partition {}", partition.index()))
}

async fn starts_of<L: LogRead>(
    log: &L,
    stream: &StreamId,
) -> Result<Vec<(Partition, Position)>, String> {
    log.start_positions(stream)
        .await
        .map_err(|error| format!("start_positions failed: {error}"))
}

async fn ends_of<L: LogRead>(
    log: &L,
    stream: &StreamId,
) -> Result<Vec<(Partition, Position)>, String> {
    log.end_positions(stream)
        .await
        .map_err(|error| format!("end_positions failed: {error}"))
}

async fn start_of<L: LogRead>(
    log: &L,
    stream: &StreamId,
    partition: Partition,
) -> Result<Position, String> {
    pick(starts_of(log, stream).await?, partition)
}

async fn end_of<L: LogRead>(
    log: &L,
    stream: &StreamId,
    partition: Partition,
) -> Result<Position, String> {
    pick(ends_of(log, stream).await?, partition)
}

async fn open<L: LogRead>(
    log: &L,
    stream: &StreamId,
    partition: Partition,
    from: ReadFrom,
) -> Result<RecordStream, String> {
    log.read(stream, partition, from)
        .await
        .map_err(|error| format!("read refused: {error}"))
}

/// The next stream item, or a failure when none arrives within `READ_TIMEOUT`.
async fn next_item(records: &mut RecordStream) -> Result<Option<Result<Record, LogError>>, String> {
    timeout(READ_TIMEOUT, records.next())
        .await
        .map_err(|_| "no item arrived in time".to_owned())
}

async fn take_records(records: &mut RecordStream, count: usize) -> Result<Vec<Record>, String> {
    let mut taken = Vec::with_capacity(count);
    while taken.len() < count {
        match next_item(records).await? {
            Some(Ok(record)) => taken.push(record),
            Some(Err(error)) => return Err(format!("read failed: {error}")),
            None => return Err("read ended early".to_owned()),
        }
    }
    Ok(taken)
}

async fn read_records<L: LogRead>(
    log: &L,
    stream: &StreamId,
    partition: Partition,
    from: ReadFrom,
    count: usize,
) -> Result<Vec<Record>, String> {
    let mut records = open(log, stream, partition, from).await?;
    take_records(&mut records, count).await
}

async fn stays_pending(records: &mut RecordStream) -> Result<(), String> {
    match timeout(PENDING_WINDOW, records.next()).await {
        Err(_) => Ok(()),
        Ok(_) => Err("a reader at the end must wait, but it was served".to_owned()),
    }
}

/// Every record of `partition`, start to end, as of the end boundary at call time.
async fn scan<L: LogRead>(
    log: &L,
    stream: &StreamId,
    partition: Partition,
) -> Result<Vec<Record>, String> {
    let end = end_of(log, stream, partition).await?;
    if same(&start_of(log, stream, partition).await?, &end) {
        return Ok(Vec::new());
    }
    let mut records = open(log, stream, partition, ReadFrom::Start).await?;
    let mut stored = Vec::new();
    loop {
        match next_item(&mut records).await? {
            Some(Ok(record)) => {
                let before_end = record.next.compare(&end) == Ok(Ordering::Less);
                stored.push(record);
                if !before_end {
                    return Ok(stored);
                }
            }
            Some(Err(error)) => return Err(format!("scan failed: {error}")),
            None => return Err("scan ended before the end boundary".to_owned()),
        }
    }
}

/// Copies of `test_id` in the whole stream. Counted by test id, never by key.
async fn copies_of<L: LogRead>(log: &L, stream: &StreamId, test_id: &str) -> Result<usize, String> {
    let mut copies = 0;
    for (partition, _) in ends_of(log, stream).await? {
        let stored = scan(log, stream, partition).await?;
        copies += stored
            .iter()
            .filter(|record| is_copy_of(record, test_id))
            .count();
    }
    Ok(copies)
}

/// The refusal a read gives, from `read` itself or as the only item of its stream.
/// A refusal stream must end after its error.
async fn read_refusal<L: LogRead>(
    log: &L,
    stream: &StreamId,
    partition: Partition,
    from: ReadFrom,
) -> Result<LogError, String> {
    let mut records = match log.read(stream, partition, from).await {
        Err(error) => return Ok(error),
        Ok(records) => records,
    };
    match next_item(&mut records).await? {
        Some(Err(error)) => {
            ensure(
                next_item(&mut records).await?.is_none(),
                "a stream must end after a lost-history error",
            )?;
            Ok(error)
        }
        Some(Ok(_)) => Err("the position was accepted and a record served".to_owned()),
        None => Err("the stream ended without an error".to_owned()),
    }
}

async fn expect_refusal<L: LogRead>(
    log: &L,
    stream: &StreamId,
    partition: Partition,
    from: ReadFrom,
    expected: LogError,
    what: &str,
) -> Result<(), String> {
    let refusal = read_refusal(log, stream, partition, from)
        .await
        .map_err(|failure| format!("{what}: {failure}"))?;
    if refusal == expected {
        Ok(())
    } else {
        Err(format!("{what}: expected {expected:?}, got {refusal:?}"))
    }
}

type Acked = Vec<(LogRecord, Appended)>;
type Appender = JoinHandle<Result<Acked, String>>;

/// One task per batch, each appending its batch as a single call.
fn spawn_appenders<L: LogAppend>(
    log: &Arc<L>,
    stream: &StreamId,
    batches: Vec<Vec<LogRecord>>,
) -> Vec<Appender> {
    batches
        .into_iter()
        .map(|batch| {
            let log = Arc::clone(log);
            let stream = stream.clone();
            tokio::spawn(async move {
                let appended = append_all(&*log, &stream, &batch).await?;
                Ok::<Acked, String>(batch.into_iter().zip(appended).collect())
            })
        })
        .collect()
}

/// Acked records per appender, each in input order.
async fn join_appenders(tasks: Vec<Appender>) -> Result<Vec<Acked>, String> {
    let mut acked = Vec::with_capacity(tasks.len());
    for task in tasks {
        acked.push(
            task.await
                .map_err(|error| format!("an appender task failed: {error}"))??,
        );
    }
    Ok(acked)
}
