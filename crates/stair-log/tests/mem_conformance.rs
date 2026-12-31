// SPDX-License-Identifier: Apache-2.0
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use stair_log::conformance::{
    Harness, Outcome, Report, run_chained, run_lost_object, run_stage1, run_trim,
};
use stair_log::{
    AppendError, Appended, ConsumerId, Fault, LogAdmin, LogAppend, LogError, LogProvision, LogRead,
    LogRecord, MemLog, Partition, Position, ProvisionCall, ProvisionError, ReadFrom, RecordStream,
    StreamId, StreamInfo, StreamSpec, read_checked,
};

const PARTITIONS: u32 = 4;
const REFILLED: usize = 3;
const STAGE1_ROWS: [&str; 22] = [
    "ordering",
    "boundaries",
    "visibility",
    "durable.happy",
    "durable.fault",
    "idempotence.retry",
    "idempotence.new_session",
    "outcome.lose_ack",
    "origin.foreign",
    "origin.ahead",
    "origin.refill",
    "origin.oob_recreate",
    "provision.create",
    "provision.idempotent",
    "provision.other_spec",
    "provision.describe_absent",
    "provision.fresh_empty",
    "retry.log",
    "retry.provision",
    "identity.lineage",
    "identity.parts",
    "provision.not_durable",
];

struct MemHarness {
    log: Arc<MemLog>,
    streams_made: AtomicU32,
}

impl MemHarness {
    fn new() -> Self {
        Self {
            log: Arc::new(MemLog::new(PARTITIONS)),
            streams_made: AtomicU32::new(0),
        }
    }
}

#[async_trait]
impl Harness for MemHarness {
    type Log = MemLog;

    fn log(&self) -> Arc<MemLog> {
        Arc::clone(&self.log)
    }

    fn provision(&self) -> Arc<dyn LogProvision> {
        self.log.clone()
    }

    fn unique_name(&self) -> StreamId {
        let made = self.streams_made.fetch_add(1, Ordering::Relaxed);
        StreamId::new(format!("stream-{made}"))
    }

    async fn break_durable_profile(&self) -> Result<bool, String> {
        self.log.set_durable(false);
        Ok(true)
    }

    async fn inject(&self, fault: Fault) -> Result<bool, String> {
        self.log.inject(fault);
        Ok(true)
    }

    async fn new_session(&self) -> Result<bool, String> {
        self.log.new_session();
        Ok(true)
    }

    async fn recreate(&self, stream: &StreamId) -> Result<bool, String> {
        self.log.recreate(stream);
        Ok(true)
    }

    async fn truncate_and_refill(
        &self,
        stream: &StreamId,
        partition: Partition,
        at: &Position,
    ) -> Result<bool, String> {
        self.log
            .truncate_and_refill(stream, partition, at, REFILLED);
        Ok(true)
    }

    async fn inject_gap(&self, stream: &StreamId, partition: Partition) -> Result<bool, String> {
        Ok(self.log.inject_gap(stream, partition))
    }

    async fn delete_object(&self, _: &StreamId, _: Partition) -> Result<bool, String> {
        Ok(false)
    }
}

fn row<'a>(report: &'a Report, id: &str) -> &'a Outcome {
    &report
        .rows
        .iter()
        .find(|(row_id, _)| *row_id == id)
        .unwrap_or_else(|| panic!("report has no row {id}"))
        .1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memlog_passes_every_stage1_row_with_none_not_met() {
    let report = run_stage1(&MemHarness::new()).await;

    let ids: Vec<_> = report.rows.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, STAGE1_ROWS);
    for (id, outcome) in &report.rows {
        assert_eq!(outcome, &Outcome::Pass, "row {id}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memlog_passes_every_trim_row() {
    let report = run_trim(&MemHarness::new()).await;

    assert_eq!(report.rows.len(), 9);
    for (id, outcome) in &report.rows {
        assert_eq!(outcome, &Outcome::Pass, "row {id}");
    }
}

/// A backend without the hooks reports the rows that need them `NotMet`, and only those.
struct NoHooks(MemHarness);

#[async_trait]
impl Harness for NoHooks {
    type Log = MemLog;

    fn log(&self) -> Arc<MemLog> {
        self.0.log()
    }

    fn provision(&self) -> Arc<dyn LogProvision> {
        self.0.provision()
    }

    fn unique_name(&self) -> StreamId {
        self.0.unique_name()
    }

    async fn break_durable_profile(&self) -> Result<bool, String> {
        Ok(false)
    }

    async fn inject(&self, _: Fault) -> Result<bool, String> {
        Ok(false)
    }

    async fn new_session(&self) -> Result<bool, String> {
        Ok(false)
    }

    async fn recreate(&self, _: &StreamId) -> Result<bool, String> {
        Ok(false)
    }

    async fn truncate_and_refill(
        &self,
        _: &StreamId,
        _: Partition,
        _: &Position,
    ) -> Result<bool, String> {
        Ok(false)
    }

    async fn inject_gap(&self, _: &StreamId, _: Partition) -> Result<bool, String> {
        Ok(false)
    }

    async fn delete_object(&self, _: &StreamId, _: Partition) -> Result<bool, String> {
        Ok(false)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_hooks_make_only_their_rows_not_met() {
    let report = run_stage1(&NoHooks(MemHarness::new())).await;

    let not_met = [
        "durable.fault",
        "idempotence.retry",
        "idempotence.new_session",
        "outcome.lose_ack",
        "origin.refill",
        "origin.oob_recreate",
        "provision.not_durable",
    ];
    for (id, outcome) in &report.rows {
        match (not_met.contains(id), outcome) {
            (true, Outcome::NotMet(_)) | (false, Outcome::Pass) => {}
            _ => panic!("row {id}: {outcome:?}"),
        }
    }
}

/// Mutation probes. A broken log wrapped around `MemLog` stays inside this file; the suite must
/// fail the row the break violates. Each probe passes only when the suite reports `Fail`.
#[derive(Clone, Copy)]
enum Mutation {
    /// V5: acks with a position from a shadow stream and stores nothing in the real one.
    AckBeforeStoring,
    /// V7: drops the dedupe, so an internal retry stores two copies.
    NoDedupe,
    /// V2: reports `chained() == false`.
    Unchained,
    /// V2: reports `chained() == true` and skips one ordinal of every batch it stores.
    SkipsOrdinal,
}

struct MutantLog {
    inner: Arc<MemLog>,
    mutation: Mutation,
    shadow: StreamId,
    duplicate_next: AtomicBool,
}

#[async_trait]
impl LogAppend for MutantLog {
    async fn append(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
    ) -> Vec<Result<Appended, AppendError>> {
        match self.mutation {
            Mutation::AckBeforeStoring => self.inner.append(&self.shadow, records).await,
            Mutation::NoDedupe => {
                if self.duplicate_next.swap(false, Ordering::SeqCst) {
                    self.inner.append(stream, records).await;
                }
                self.inner.append(stream, records).await
            }
            Mutation::Unchained => self.inner.append(stream, records).await,
            Mutation::SkipsOrdinal => {
                let appended = self.inner.append(stream, records).await;
                for index in 0..PARTITIONS {
                    self.inner.inject_gap(stream, Partition::new(index));
                }
                appended
            }
        }
    }

    fn boundary_at(&self, stream: &StreamId, next: i64) -> Result<Position, LogError> {
        self.inner.boundary_at(stream, next)
    }
}

#[async_trait]
impl LogRead for MutantLog {
    async fn read(
        &self,
        stream: &StreamId,
        partition: Partition,
        from: ReadFrom,
    ) -> Result<RecordStream, LogError> {
        self.inner.read(stream, partition, from).await
    }

    async fn start_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.inner.start_positions(stream).await
    }

    async fn end_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.inner.end_positions(stream).await
    }

    async fn report_progress(
        &self,
        consumer: &ConsumerId,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<(), LogError> {
        self.inner
            .report_progress(consumer, stream, partition, boundary)
            .await
    }

    fn chained(&self) -> bool {
        !matches!(self.mutation, Mutation::Unchained)
    }
}

struct MutantHarness {
    log: Arc<MutantLog>,
    streams_made: AtomicU32,
}

impl MutantHarness {
    fn new(mutation: Mutation) -> Self {
        let inner = Arc::new(MemLog::new(PARTITIONS));
        let shadow = inner.create_stream("shadow");
        Self {
            log: Arc::new(MutantLog {
                inner,
                mutation,
                shadow,
                duplicate_next: AtomicBool::new(false),
            }),
            streams_made: AtomicU32::new(0),
        }
    }
}

#[async_trait]
impl Harness for MutantHarness {
    type Log = MutantLog;

    fn log(&self) -> Arc<MutantLog> {
        Arc::clone(&self.log)
    }

    fn provision(&self) -> Arc<dyn LogProvision> {
        self.log.inner.clone()
    }

    fn unique_name(&self) -> StreamId {
        let made = self.streams_made.fetch_add(1, Ordering::Relaxed);
        StreamId::new(format!("stream-{made}"))
    }

    async fn break_durable_profile(&self) -> Result<bool, String> {
        self.log.inner.set_durable(false);
        Ok(true)
    }

    async fn inject(&self, fault: Fault) -> Result<bool, String> {
        match (fault, self.log.mutation) {
            (Fault::RetryDuplicate, Mutation::NoDedupe) => {
                self.log.duplicate_next.store(true, Ordering::SeqCst);
            }
            _ => self.log.inner.inject(fault),
        }
        Ok(true)
    }

    async fn new_session(&self) -> Result<bool, String> {
        self.log.inner.new_session();
        Ok(true)
    }

    async fn recreate(&self, stream: &StreamId) -> Result<bool, String> {
        self.log.inner.recreate(stream);
        Ok(true)
    }

    async fn truncate_and_refill(
        &self,
        stream: &StreamId,
        partition: Partition,
        at: &Position,
    ) -> Result<bool, String> {
        self.log
            .inner
            .truncate_and_refill(stream, partition, at, REFILLED);
        Ok(true)
    }

    async fn inject_gap(&self, stream: &StreamId, partition: Partition) -> Result<bool, String> {
        Ok(self.log.inner.inject_gap(stream, partition))
    }

    async fn delete_object(&self, _: &StreamId, _: Partition) -> Result<bool, String> {
        Ok(false)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probe_ack_before_storing_fails_durable_happy() {
    let report = run_stage1(&MutantHarness::new(Mutation::AckBeforeStoring)).await;

    assert!(
        matches!(row(&report, "durable.happy"), Outcome::Fail(_)),
        "{:?}",
        row(&report, "durable.happy")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probe_missing_dedupe_fails_only_idempotence_retry() {
    let report = run_stage1(&MutantHarness::new(Mutation::NoDedupe)).await;

    for (id, outcome) in &report.rows {
        match (*id, outcome) {
            ("idempotence.retry", Outcome::Fail(_)) => {}
            ("idempotence.retry", other) => panic!("the duplicate went unnoticed: {other:?}"),
            (id, outcome) => assert_eq!(outcome, &Outcome::Pass, "row {id}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chained_memlog_passes_every_chained_row() {
    let report = run_chained(&MemHarness::new()).await;

    let ids: Vec<_> = report.rows.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, ["chained.contiguous", "chained.gap"]);
    for (id, outcome) in &report.rows {
        assert_eq!(outcome, &Outcome::Pass, "row {id}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chained_log_reporting_false_is_not_met() {
    let report = run_chained(&MutantHarness::new(Mutation::Unchained)).await;

    for (id, outcome) in &report.rows {
        assert!(
            matches!(outcome, Outcome::NotMet(_)),
            "row {id}: {outcome:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chained_log_that_skips_an_ordinal_fails_contiguous() {
    let report = run_chained(&MutantHarness::new(Mutation::SkipsOrdinal)).await;

    assert!(
        matches!(row(&report, "chained.contiguous"), Outcome::Fail(_)),
        "{:?}",
        row(&report, "chained.contiguous")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chained_missing_gap_hook_makes_only_the_gap_row_not_met() {
    let report = run_chained(&NoHooks(MemHarness::new())).await;

    assert_eq!(row(&report, "chained.contiguous"), &Outcome::Pass);
    assert!(matches!(row(&report, "chained.gap"), Outcome::NotMet(_)));
}

/// V1: no record is yielded after the gap; the stream ends with `Gap`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chained_read_checked_ends_at_the_gap_and_yields_nothing_after() {
    let harness = MemHarness::new();
    let stream = harness.fresh_stream().await;
    let appended = harness
        .log
        .append(
            &stream,
            &[record("a"), record("b"), record("c"), record("d")],
        )
        .await;
    let partition = appended[0].as_ref().map(|one| one.partition).unwrap();
    let ends = harness.log.end_positions(&stream).await.unwrap();
    let end = ends
        .iter()
        .find(|(p, _)| *p == partition)
        .unwrap()
        .1
        .clone();

    let whole = |from| read_checked(&*harness.log, &stream, partition, from);
    let before: Vec<_> = whole(ReadFrom::Start)
        .await
        .unwrap()
        .take(4)
        .collect()
        .await;
    assert_eq!(before.len(), 4);
    assert!(before.iter().all(Result::is_ok));
    let mut from_end = whole(ReadFrom::End).await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), from_end.next())
            .await
            .is_err()
    );
    assert!(whole(ReadFrom::At(end)).await.is_ok());

    assert!(harness.log.inject_gap(&stream, partition));
    let items: Vec<_> = whole(ReadFrom::Start).await.unwrap().collect().await;
    assert_eq!(items.len(), 2);
    assert!(items[0].is_ok());
    assert_eq!(items[1], Err(LogError::Gap));
}

/// An unchained log reads through `read_checked` unchanged, gap and all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chained_read_checked_passes_an_unchained_log_through() {
    let harness = MutantHarness::new(Mutation::Unchained);
    let stream = harness.fresh_stream().await;
    let appended = harness
        .log
        .append(&stream, &[record("a"), record("b"), record("c")])
        .await;
    let partition = appended[0].as_ref().map(|one| one.partition).unwrap();
    assert!(harness.log.inner.inject_gap(&stream, partition));

    let items: Vec<_> = read_checked(&*harness.log, &stream, partition, ReadFrom::Start)
        .await
        .unwrap()
        .take(2)
        .collect()
        .await;
    assert!(items.iter().all(Result::is_ok), "{items:?}");
}

fn record(test_id: &str) -> LogRecord {
    LogRecord {
        key: bytes::Bytes::from_static(b"key"),
        value: Some(bytes::Bytes::copy_from_slice(test_id.as_bytes())),
    }
}

/// V1: how a log answers a read after its payload object is gone.
#[derive(Clone, Copy)]
enum LostMode {
    Honest,
    /// Serves what follows the lost entry.
    Skips,
    /// Calls the loss transient.
    Retryable,
}

struct LostLog {
    inner: Arc<MemLog>,
    mode: LostMode,
    lost: Mutex<HashSet<String>>,
}

#[async_trait]
impl LogAppend for LostLog {
    async fn append(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
    ) -> Vec<Result<Appended, AppendError>> {
        self.inner.append(stream, records).await
    }

    fn boundary_at(&self, stream: &StreamId, next: i64) -> Result<Position, LogError> {
        self.inner.boundary_at(stream, next)
    }
}

#[async_trait]
impl LogRead for LostLog {
    async fn read(
        &self,
        stream: &StreamId,
        partition: Partition,
        from: ReadFrom,
    ) -> Result<RecordStream, LogError> {
        let inner = self.inner.read(stream, partition, from).await?;
        if !self.lost.lock().unwrap().contains(stream.as_str()) {
            return Ok(inner);
        }
        Ok(match self.mode {
            LostMode::Honest => futures::stream::iter([Err(LogError::ObjectLost {
                first_seq: 0,
                key: "k".to_owned(),
            })])
            .boxed(),
            LostMode::Skips => inner.skip(1).boxed(),
            LostMode::Retryable => {
                futures::stream::iter([Err(LogError::Unavailable("object store".to_owned()))])
                    .boxed()
            }
        })
    }

    async fn start_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.inner.start_positions(stream).await
    }

    async fn end_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.inner.end_positions(stream).await
    }

    async fn report_progress(
        &self,
        consumer: &ConsumerId,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<(), LogError> {
        self.inner
            .report_progress(consumer, stream, partition, boundary)
            .await
    }

    fn chained(&self) -> bool {
        true
    }
}

#[async_trait]
impl LogAdmin for LostLog {
    async fn trim_before(
        &self,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<Position, LogError> {
        let start = self.inner.trim_before(stream, partition, boundary).await?;
        self.lost.lock().unwrap().remove(stream.as_str());
        Ok(start)
    }
}

struct LostHarness {
    mem: MemHarness,
    log: Arc<LostLog>,
}

impl LostHarness {
    fn new(mode: LostMode) -> Self {
        let mem = MemHarness::new();
        let log = Arc::new(LostLog {
            inner: Arc::clone(&mem.log),
            mode,
            lost: Mutex::default(),
        });
        Self { mem, log }
    }
}

#[async_trait]
impl Harness for LostHarness {
    type Log = LostLog;

    fn log(&self) -> Arc<LostLog> {
        Arc::clone(&self.log)
    }

    fn provision(&self) -> Arc<dyn LogProvision> {
        self.mem.provision()
    }

    fn unique_name(&self) -> StreamId {
        self.mem.unique_name()
    }

    async fn break_durable_profile(&self) -> Result<bool, String> {
        self.mem.break_durable_profile().await
    }

    async fn inject(&self, fault: Fault) -> Result<bool, String> {
        self.mem.inject(fault).await
    }

    async fn new_session(&self) -> Result<bool, String> {
        self.mem.new_session().await
    }

    async fn recreate(&self, stream: &StreamId) -> Result<bool, String> {
        self.mem.recreate(stream).await
    }

    async fn truncate_and_refill(
        &self,
        stream: &StreamId,
        partition: Partition,
        at: &Position,
    ) -> Result<bool, String> {
        self.mem.truncate_and_refill(stream, partition, at).await
    }

    async fn inject_gap(&self, stream: &StreamId, partition: Partition) -> Result<bool, String> {
        self.mem.inject_gap(stream, partition).await
    }

    async fn delete_object(&self, stream: &StreamId, _: Partition) -> Result<bool, String> {
        self.log
            .lost
            .lock()
            .unwrap()
            .insert(stream.as_str().to_owned());
        Ok(true)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_honest_reader_passes_both_rows() {
    let report = run_lost_object(&LostHarness::new(LostMode::Honest)).await;

    assert_eq!(row(&report, "lost.object"), &Outcome::Pass);
    assert_eq!(row(&report, "lost.trimmed"), &Outcome::Pass);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_reader_that_skips_fails_object() {
    let report = run_lost_object(&LostHarness::new(LostMode::Skips)).await;

    assert!(matches!(row(&report, "lost.object"), Outcome::Fail(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_reader_that_retries_fails_object() {
    let report = run_lost_object(&LostHarness::new(LostMode::Retryable)).await;

    assert!(matches!(row(&report, "lost.object"), Outcome::Fail(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_missing_hook_makes_both_rows_not_met() {
    let report = run_lost_object(&NoHooks(MemHarness::new())).await;

    assert!(matches!(row(&report, "lost.object"), Outcome::NotMet(_)));
    assert!(matches!(row(&report, "lost.trimmed"), Outcome::NotMet(_)));
}

#[test]
fn lost_error_shape() {
    let lost = |first_seq, key: &str| LogError::ObjectLost {
        first_seq,
        key: key.to_owned(),
    };

    assert_eq!(lost(7, "k"), lost(7, "k"));
    assert_ne!(lost(7, "k"), lost(8, "k"));
    assert_ne!(lost(7, "k"), lost(7, "j"));
    assert_ne!(
        lost(7, "k"),
        LogError::Unavailable("object store".to_owned())
    );
}

/// A provisioner that forgets its first answer: `ensure` must be idempotent.
struct ForgetfulProvision {
    inner: Arc<MemLog>,
}

#[async_trait]
impl LogProvision for ForgetfulProvision {
    async fn ensure(
        &self,
        stream: &StreamId,
        spec: &StreamSpec,
    ) -> Result<StreamInfo, ProvisionError> {
        let seen = ProvisionCall::Ensure(stream.clone());
        let ensured_before = self.inner.provision_calls().contains(&seen);
        let mut info = self.inner.ensure(stream, spec).await?;
        if ensured_before {
            info.partitions.pop();
        }
        Ok(info)
    }

    async fn describe(&self, stream: &StreamId) -> Result<Option<StreamInfo>, ProvisionError> {
        self.inner.describe(stream).await
    }
}

struct ForgetfulHarness {
    base: MemHarness,
    provision: Arc<ForgetfulProvision>,
}

#[async_trait]
impl Harness for ForgetfulHarness {
    type Log = MemLog;

    fn log(&self) -> Arc<MemLog> {
        self.base.log()
    }

    fn provision(&self) -> Arc<dyn LogProvision> {
        self.provision.clone()
    }

    fn unique_name(&self) -> StreamId {
        self.base.unique_name()
    }

    async fn break_durable_profile(&self) -> Result<bool, String> {
        self.base.break_durable_profile().await
    }

    async fn inject(&self, fault: Fault) -> Result<bool, String> {
        self.base.inject(fault).await
    }

    async fn new_session(&self) -> Result<bool, String> {
        self.base.new_session().await
    }

    async fn recreate(&self, stream: &StreamId) -> Result<bool, String> {
        self.base.recreate(stream).await
    }

    async fn truncate_and_refill(
        &self,
        stream: &StreamId,
        partition: Partition,
        at: &Position,
    ) -> Result<bool, String> {
        self.base.truncate_and_refill(stream, partition, at).await
    }

    async fn inject_gap(&self, stream: &StreamId, partition: Partition) -> Result<bool, String> {
        self.base.inject_gap(stream, partition).await
    }

    async fn delete_object(&self, _: &StreamId, _: Partition) -> Result<bool, String> {
        Ok(false)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probe_non_idempotent_ensure_fails_provision_idempotent() {
    let base = MemHarness::new();
    let provision = Arc::new(ForgetfulProvision {
        inner: Arc::clone(&base.log),
    });
    let report = run_stage1(&ForgetfulHarness { base, provision }).await;

    assert!(
        matches!(row(&report, "provision.idempotent"), Outcome::Fail(_)),
        "{:?}",
        row(&report, "provision.idempotent")
    );
}
