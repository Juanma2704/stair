// SPDX-License-Identifier: Apache-2.0
//! The in-memory buffer and its flusher (D1, PD8).

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval_at, timeout};
use uuid::Uuid;

use crate::entry::{Entry, EntryKind, Name, Origin, Outcome};

const FLUSH_EVERY: Duration = Duration::from_secs(5);
/// Most entries in one `store`; an org holding this many is flushed at once.
const BATCH_ENTRIES: usize = 1_000;
const ORG_ENTRIES: usize = 5_000;
const PROCESS_ENTRIES: usize = 10_000;
/// Longest `store`, and longest final flush.
const STORE_TIMEOUT: Duration = Duration::from_secs(10);
const MINUTE_US: i64 = 60_000_000;

const BUFFER_FULL: &str = "buffer_full";
const NO_TABLE: &str = "no_table";
const LAKE_OFF: &str = "lake_off";
const STORE_FAILED: &str = "store_failed";

#[derive(Debug, Clone, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DroppedLabels {
    reason: &'static str,
    buffer: &'static str,
}

static DROPPED: LazyLock<Family<DroppedLabels, Counter>> = LazyLock::new(|| {
    let dropped = Family::default();
    stair_metrics::registry().register(
        "run_log_dropped",
        "Execution log entries dropped, by reason and buffer",
        dropped.clone(),
    );
    dropped
});

/// The two buffers (PD1). Each has the same limits, so a loop of refusals, reads or writes
/// cannot push out executions.
#[derive(Debug, Clone, Copy)]
enum BufferKind {
    Executions,
    Access,
}

impl BufferKind {
    const ALL: [Self; 2] = [Self::Executions, Self::Access];

    fn of(kind: EntryKind) -> Self {
        match kind {
            EntryKind::Function
            | EntryKind::View
            | EntryKind::Source
            | EntryKind::Webhook
            | EntryKind::Sink => Self::Executions,
            EntryKind::Refused | EntryKind::Read | EntryKind::Write => Self::Access,
        }
    }

    /// The `buffer` label of the drop counter.
    fn as_str(self) -> &'static str {
        match self {
            Self::Executions => "executions",
            Self::Access => "access",
        }
    }
}

fn count_dropped(reason: &'static str, buffer: BufferKind, entries: usize) {
    DROPPED
        .get_or_create(&DroppedLabels {
            reason,
            buffer: buffer.as_str(),
        })
        .inc_by(entries as u64);
}

/// An entry with the id and time `record` gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stamped {
    pub id: Uuid,
    /// End of the execution, UTC microseconds.
    pub time_us: i64,
    pub entry: Entry,
}

/// Why a batch was not stored. The buffer drops it in every case.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("no log table")]
    NoTable,
    #[error("the Lake engine is off")]
    LakeOff,
    #[error("the log store failed")]
    Failed(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Where a process stores its entries.
#[async_trait]
pub trait LogSink: Send + Sync + 'static {
    /// Stores one org's batch. The buffer drops the batch on any error.
    /// The future may be dropped; the sink then discards that org's session.
    async fn store(&self, org: &str, batch: Vec<Stamped>) -> Result<(), StoreError>;
}

/// What producers write to.
#[derive(Clone)]
pub struct RunLog {
    shared: Arc<Shared>,
}

struct Shared {
    buffers: Mutex<Buffers>,
    /// An org reached a full batch.
    batch_ready: Notify,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Buffers> {
        self.buffers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, buffers: &mut Buffers, org: &str, time_us: i64, entry: Entry) {
        let kind = BufferKind::of(entry.kind);
        let buffer = buffers.of(kind);
        let org_held = buffer.orgs.get(org).map_or(0, OrgEntries::held);
        if buffer.held >= PROCESS_ENTRIES || org_held >= ORG_ENTRIES {
            count_dropped(BUFFER_FULL, kind, 1);
            return;
        }
        let entries = buffer.orgs.entry(org.to_owned()).or_default();
        entries.queued.push_back(Stamped {
            id: Uuid::new_v4(),
            time_us,
            entry,
        });
        if entries.queued.len() == BATCH_ENTRIES {
            self.batch_ready.notify_one();
        }
        buffer.held += 1;
    }

    /// Turns every sink summary of a minute before `minute` into its entry.
    fn close_minutes(&self, minute: i64) {
        let mut buffers = self.lock();
        let ended: Vec<_> = buffers
            .summaries
            .extract_if(|_, summary| summary.minute < minute)
            .collect();
        for (key, summary) in ended {
            self.push_summary(&mut buffers, key, summary);
        }
    }

    fn push_summary(&self, buffers: &mut Buffers, key: SummaryKey, summary: Summary) {
        let entry = Entry {
            kind: EntryKind::Sink,
            name: key.sink,
            step: Some(key.table),
            outcome: Outcome::Ok,
            duration: summary.took,
            rows: Some(summary.rows),
            run_id: None,
            caller: None,
            origin: Origin::default(),
        };
        self.push(buffers, &key.org, summary.last_write_us, entry);
    }
}

#[derive(Default)]
struct Buffers {
    executions: Buffer,
    access: Buffer,
    summaries: HashMap<SummaryKey, Summary>,
}

impl Buffers {
    fn of(&mut self, kind: BufferKind) -> &mut Buffer {
        match kind {
            BufferKind::Executions => &mut self.executions,
            BufferKind::Access => &mut self.access,
        }
    }
}

#[derive(Default)]
struct Buffer {
    orgs: HashMap<String, OrgEntries>,
    /// Entries queued or in a `store`, over all orgs.
    held: usize,
}

#[derive(Default)]
struct OrgEntries {
    queued: VecDeque<Stamped>,
    /// Entries in the `store` in flight for this org and buffer; 0 when it has none.
    storing: usize,
}

impl OrgEntries {
    fn held(&self) -> usize {
        self.queued.len() + self.storing
    }
}

#[derive(PartialEq, Eq, Hash)]
struct SummaryKey {
    org: String,
    sink: Name,
    table: Name,
}

/// What one database sink wrote to one table in one minute.
struct Summary {
    minute: i64,
    last_write_us: i64,
    rows: u64,
    took: Duration,
}

impl RunLog {
    pub fn new(sink: Arc<dyn LogSink>) -> (RunLog, Flusher) {
        LazyLock::force(&DROPPED);
        let shared = Arc::new(Shared {
            buffers: Mutex::default(),
            batch_ready: Notify::new(),
        });
        let flusher = Flusher {
            shared: Arc::clone(&shared),
            sink,
        };
        (RunLog { shared }, flusher)
    }

    /// Never blocks on I/O and never fails.
    pub fn record(&self, org: &str, entry: Entry) {
        let mut buffers = self.shared.lock();
        self.shared.push(&mut buffers, org, now_us(), entry);
    }

    /// Adds to the database sink's summary of the current minute.
    pub fn wrote(&self, org: &str, sink: &Name, table: &Name, rows: u64, took: Duration) {
        self.wrote_at(now_us(), org, sink, table, rows, took);
    }

    fn wrote_at(
        &self,
        time_us: i64,
        org: &str,
        sink: &Name,
        table: &Name,
        rows: u64,
        took: Duration,
    ) {
        let key = SummaryKey {
            org: org.to_owned(),
            sink: sink.clone(),
            table: table.clone(),
        };
        let minute = time_us / MINUTE_US;
        let mut buffers = self.shared.lock();
        // The flusher may not have closed an earlier minute yet.
        if buffers
            .summaries
            .get(&key)
            .is_some_and(|summary| summary.minute < minute)
            && let Some((key, ended)) = buffers.summaries.remove_entry(&key)
        {
            self.shared.push_summary(&mut buffers, key, ended);
        }
        let summary = buffers.summaries.entry(key).or_insert(Summary {
            minute,
            last_write_us: time_us,
            rows: 0,
            took: Duration::ZERO,
        });
        summary.last_write_us = time_us;
        summary.rows = summary.rows.saturating_add(rows);
        summary.took = summary.took.saturating_add(took);
    }
}

/// Stores what [`RunLog`] buffers. One per process.
pub struct Flusher {
    shared: Arc<Shared>,
    sink: Arc<dyn LogSink>,
}

impl Flusher {
    /// Flushes until `stop` resolves. Then closes the open summaries and flushes once more
    /// within 10 s.
    pub async fn run(self, stop: impl Future<Output = ()> + Send) {
        let mut stores = JoinSet::new();
        let mut every = interval_at(Instant::now() + FLUSH_EVERY, FLUSH_EVERY);
        every.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut stop = pin!(stop);
        loop {
            tokio::select! {
                () = &mut stop => break,
                _ = every.tick() => {
                    self.shared.close_minutes(now_us() / MINUTE_US);
                    self.start_stores(&mut stores, 1);
                }
                () = self.shared.batch_ready.notified() => {
                    self.start_stores(&mut stores, BATCH_ENTRIES);
                }
                Some(_) = stores.join_next() => self.start_stores(&mut stores, BATCH_ENTRIES),
            }
        }
        self.shared.close_minutes(i64::MAX);
        let drain = async {
            loop {
                self.start_stores(&mut stores, 1);
                if stores.join_next().await.is_none() {
                    break;
                }
            }
        };
        if timeout(STORE_TIMEOUT, drain).await.is_err() {
            stores.shutdown().await;
            let mut buffers = self.shared.lock();
            for kind in BufferKind::ALL {
                let buffer = buffers.of(kind);
                count_dropped(STORE_FAILED, kind, buffer.held);
                buffer.orgs.clear();
                buffer.held = 0;
            }
        }
    }

    /// Starts a `store` for every org and buffer that has none in flight and queues at least
    /// `at_least`.
    fn start_stores(&self, stores: &mut JoinSet<()>, at_least: usize) {
        let mut buffers = self.shared.lock();
        for kind in BufferKind::ALL {
            for (org, entries) in &mut buffers.of(kind).orgs {
                if entries.storing > 0 || entries.queued.len() < at_least {
                    continue;
                }
                entries.storing = entries.queued.len().min(BATCH_ENTRIES);
                let batch: Vec<Stamped> = entries.queued.drain(..entries.storing).collect();
                let mut flight = Flight {
                    shared: Arc::clone(&self.shared),
                    org: org.clone(),
                    buffer: kind,
                    entries: batch.len(),
                    lost: Some(STORE_FAILED),
                };
                let sink = Arc::clone(&self.sink);
                stores.spawn(async move {
                    let stored = timeout(STORE_TIMEOUT, sink.store(&flight.org, batch)).await;
                    let error = match stored {
                        Ok(Ok(())) => {
                            flight.lost.take();
                            return;
                        }
                        Ok(Err(error)) => error,
                        Err(elapsed) => StoreError::Failed(Box::new(elapsed)),
                    };
                    flight.lost = Some(match error {
                        StoreError::NoTable => NO_TABLE,
                        StoreError::LakeOff => LAKE_OFF,
                        StoreError::Failed(_) => STORE_FAILED,
                    });
                    // The source is not logged: a database message can quote entry contents.
                    tracing::warn!(
                        org = %flight.org,
                        entries = flight.entries,
                        %error,
                        "execution log batch dropped"
                    );
                });
            }
        }
    }
}

/// One `store` in flight. Dropping it releases the batch, also after a panic or an abort.
struct Flight {
    shared: Arc<Shared>,
    org: String,
    buffer: BufferKind,
    entries: usize,
    /// The drop reason; `None` once stored.
    lost: Option<&'static str>,
}

impl Drop for Flight {
    fn drop(&mut self) {
        if let Some(reason) = self.lost {
            count_dropped(reason, self.buffer, self.entries);
        }
        let mut buffers = self.shared.lock();
        let buffer = buffers.of(self.buffer);
        buffer.held -= self.entries;
        if let Some(entries) = buffer.orgs.get_mut(&self.org) {
            entries.storing = 0;
            if entries.queued.is_empty() {
                buffer.orgs.remove(&self.org);
            }
        }
    }
}

pub(crate) fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;
    use tokio::time::sleep;

    use super::*;
    use crate::entry::ErrorCode;

    /// The drop counter is one per process: tests that move it take turns.
    static COUNTER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    const TICK: Duration = Duration::from_millis(1);

    #[derive(Default)]
    struct FakeSink {
        /// Org and batch size of every `store` call.
        calls: Mutex<Vec<(String, usize)>>,
        stored: Mutex<Vec<Stamped>>,
        hung_org: Option<&'static str>,
        error: Option<fn() -> StoreError>,
    }

    impl FakeSink {
        fn calls(&self) -> Vec<(String, usize)> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl LogSink for FakeSink {
        async fn store(&self, org: &str, batch: Vec<Stamped>) -> Result<(), StoreError> {
            self.calls
                .lock()
                .unwrap()
                .push((org.to_owned(), batch.len()));
            if self.hung_org == Some(org) {
                pending::<()>().await;
            }
            if let Some(error) = self.error {
                return Err(error());
            }
            self.stored.lock().unwrap().extend(batch);
            Ok(())
        }
    }

    fn start(sink: FakeSink) -> (RunLog, Arc<FakeSink>, oneshot::Sender<()>, JoinHandle<()>) {
        let sink = Arc::new(sink);
        let (log, flusher) = RunLog::new(Arc::clone(&sink) as Arc<dyn LogSink>);
        let (stop, stopped) = oneshot::channel();
        let run = tokio::spawn(flusher.run(async move {
            let _ = stopped.await;
        }));
        (log, sink, stop, run)
    }

    fn entry() -> Entry {
        Entry {
            kind: EntryKind::Function,
            name: Name::new("place_order").unwrap(),
            step: None,
            outcome: Outcome::Failed(ErrorCode::Constraint),
            duration: Duration::from_millis(40),
            rows: None,
            run_id: None,
            caller: None,
            origin: Origin::default(),
        }
    }

    fn refusal() -> Entry {
        Entry {
            kind: EntryKind::Refused,
            ..entry()
        }
    }

    fn record(log: &RunLog, org: &str, entries: usize) {
        for _ in 0..entries {
            log.record(org, entry());
        }
    }

    fn dropped(reason: &'static str) -> u64 {
        dropped_from(BufferKind::Executions, reason)
    }

    fn dropped_from(buffer: BufferKind, reason: &'static str) -> u64 {
        let labels = DroppedLabels {
            reason,
            buffer: buffer.as_str(),
        };
        DROPPED.get_or_create(&labels).get()
    }

    fn call(org: &str, entries: usize) -> (String, usize) {
        (org.to_owned(), entries)
    }

    #[tokio::test(start_paused = true)]
    async fn runlog_flushes_after_five_seconds() {
        let (log, sink, _stop, _run) = start(FakeSink::default());
        record(&log, "a", 2);
        sleep(FLUSH_EVERY - TICK).await;
        assert_eq!(sink.calls(), []);
        sleep(TICK * 2).await;
        assert_eq!(sink.calls(), [call("a", 2)]);
        assert_eq!(log.shared.lock().executions.held, 0);
        assert!(log.shared.lock().executions.orgs.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn runlog_a_full_batch_does_not_wait_for_the_tick() {
        let (log, sink, _stop, _run) = start(FakeSink::default());
        record(&log, "a", BATCH_ENTRIES + 1);
        sleep(TICK).await;
        assert_eq!(sink.calls(), [call("a", BATCH_ENTRIES)]);
        sleep(FLUSH_EVERY).await;
        assert_eq!(sink.calls(), [call("a", BATCH_ENTRIES), call("a", 1)]);
    }

    #[tokio::test]
    async fn runlog_both_bounds_drop_and_count_the_newest_entry() {
        let _turn = COUNTER.lock().await;
        let (log, _flusher) = RunLog::new(Arc::new(FakeSink::default()));
        let before = dropped(BUFFER_FULL);
        record(&log, "a", ORG_ENTRIES + 1);
        assert_eq!(dropped(BUFFER_FULL) - before, 1);
        record(&log, "b", PROCESS_ENTRIES - ORG_ENTRIES);
        record(&log, "c", 1);
        assert_eq!(dropped(BUFFER_FULL) - before, 2);
        assert_eq!(log.shared.lock().executions.held, PROCESS_ENTRIES);
        assert!(!log.shared.lock().executions.orgs.contains_key("c"));
    }

    #[tokio::test]
    async fn runlog_trace_a_full_refusal_buffer_takes_no_room_from_executions() {
        let _turn = COUNTER.lock().await;
        let sink = Arc::new(FakeSink::default());
        let (log, flusher) = RunLog::new(Arc::clone(&sink) as Arc<dyn LogSink>);
        let executions = dropped(BUFFER_FULL);
        let access = dropped_from(BufferKind::Access, BUFFER_FULL);
        // Both limits: the org `a`, then the whole process.
        for (org, refusals) in [("a", ORG_ENTRIES + 1), ("b", ORG_ENTRIES), ("c", 1)] {
            for _ in 0..refusals {
                log.record(org, refusal());
            }
        }
        assert_eq!(dropped_from(BufferKind::Access, BUFFER_FULL) - access, 2);

        record(&log, "a", 1);
        record(&log, "c", 1);

        assert_eq!(dropped(BUFFER_FULL), executions);
        flusher.run(std::future::ready(())).await;
        let stored = sink.stored.lock().unwrap();
        let functions = stored
            .iter()
            .filter(|stamped| stamped.entry.kind == EntryKind::Function)
            .count();
        assert_eq!((functions, stored.len()), (2, PROCESS_ENTRIES + 2));
    }

    #[tokio::test]
    async fn traced_entry_reads_and_writes_use_the_second_buffer() {
        let (log, _flusher) = RunLog::new(Arc::new(FakeSink::default()));
        for kind in [EntryKind::Read, EntryKind::Write] {
            log.record("a", Entry { kind, ..entry() });
        }
        let buffers = log.shared.lock();
        assert_eq!((buffers.executions.held, buffers.access.held), (0, 2));
    }

    #[tokio::test(start_paused = true)]
    async fn runlog_entries_in_a_store_count_toward_the_org_bound() {
        let _turn = COUNTER.lock().await;
        let (log, _sink, _stop, _run) = start(FakeSink {
            hung_org: Some("a"),
            ..FakeSink::default()
        });
        record(&log, "a", BATCH_ENTRIES);
        sleep(TICK).await;
        let before = dropped(BUFFER_FULL);
        record(&log, "a", ORG_ENTRIES - BATCH_ENTRIES + 1);
        assert_eq!(dropped(BUFFER_FULL) - before, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn runlog_a_hung_org_does_not_delay_another_and_times_out() {
        let _turn = COUNTER.lock().await;
        let (log, sink, _stop, _run) = start(FakeSink {
            hung_org: Some("a"),
            ..FakeSink::default()
        });
        let before = dropped(STORE_FAILED);
        record(&log, "a", 1);
        record(&log, "b", 1);
        sleep(FLUSH_EVERY + TICK).await;
        record(&log, "a", 1);
        record(&log, "b", 1);
        sleep(FLUSH_EVERY).await;
        // `b` stored twice; `a` still has one `store` in flight.
        assert_eq!(sink.stored.lock().unwrap().len(), 2);
        assert_eq!(sink.calls().iter().filter(|(org, _)| org == "a").count(), 1);
        assert_eq!(dropped(STORE_FAILED), before);
        // The first `store` began at 5 s and is dropped at 15 s.
        sleep(FLUSH_EVERY).await;
        assert_eq!(dropped(STORE_FAILED) - before, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn runlog_a_refused_batch_is_dropped_under_its_reason() {
        let _turn = COUNTER.lock().await;
        type Refusal = fn() -> StoreError;
        let cases: [(Refusal, &str); 3] = [
            (|| StoreError::NoTable, NO_TABLE),
            (|| StoreError::LakeOff, LAKE_OFF),
            (|| StoreError::Failed("down".into()), STORE_FAILED),
        ];
        for (error, reason) in cases {
            let (log, sink, _stop, _run) = start(FakeSink {
                error: Some(error),
                ..FakeSink::default()
            });
            let before = dropped(reason);
            record(&log, "a", 3);
            sleep(FLUSH_EVERY + TICK).await;
            assert_eq!(dropped(reason) - before, 3, "{reason}");
            assert_eq!(log.shared.lock().executions.held, 0, "{reason}");
            sleep(FLUSH_EVERY).await;
            assert_eq!(sink.calls().len(), 1, "{reason}: not retried");
        }
    }

    #[tokio::test]
    async fn runlog_a_sink_minute_becomes_one_entry() {
        let (log, _flusher) = RunLog::new(Arc::new(FakeSink::default()));
        let sink = Name::new("to_warehouse").unwrap();
        let table = Name::new("orders").unwrap();
        let took = Duration::from_millis(5);
        log.wrote_at(MINUTE_US, "a", &sink, &table, 2, took);
        log.wrote_at(MINUTE_US + 1, "a", &sink, &table, 3, took);
        assert_eq!(
            log.shared.lock().executions.held,
            0,
            "the minute is still open"
        );
        // A write in the next minute closes the one before it.
        log.wrote_at(2 * MINUTE_US, "a", &sink, &table, 7, took);
        let buffers = log.shared.lock();
        let queued: Vec<_> = buffers.executions.orgs["a"].queued.iter().collect();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].time_us, MINUTE_US + 1);
        assert_eq!(
            queued[0].entry,
            Entry {
                kind: EntryKind::Sink,
                name: sink,
                step: Some(table),
                outcome: Outcome::Ok,
                duration: took * 2,
                rows: Some(5),
                run_id: None,
                caller: None,
                origin: Origin::default(),
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn runlog_the_tick_closes_an_ended_minute() {
        let (log, sink, _stop, _run) = start(FakeSink::default());
        let name = Name::new("orders").unwrap();
        log.wrote_at(MINUTE_US, "a", &name, &name, 1, TICK);
        sleep(FLUSH_EVERY + TICK).await;
        assert_eq!(sink.calls(), [call("a", 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn runlog_stop_emits_the_open_summaries() {
        let (log, sink, stop, run) = start(FakeSink::default());
        let name = Name::new("orders").unwrap();
        log.wrote("a", &name, &name, 4, TICK);
        record(&log, "b", BATCH_ENTRIES * 2);
        stop.send(()).unwrap();
        run.await.unwrap();
        let stored = sink.stored.lock().unwrap();
        assert_eq!(stored.len(), BATCH_ENTRIES * 2 + 1);
        assert!(stored.iter().any(|s| s.entry.rows == Some(4)));
    }

    #[tokio::test(start_paused = true)]
    async fn runlog_stop_gives_up_after_ten_seconds_and_counts_the_rest() {
        let _turn = COUNTER.lock().await;
        let (log, _sink, stop, run) = start(FakeSink {
            hung_org: Some("a"),
            ..FakeSink::default()
        });
        let before = dropped(STORE_FAILED);
        record(&log, "a", BATCH_ENTRIES + 500);
        let stopped_at = Instant::now();
        stop.send(()).unwrap();
        run.await.unwrap();
        assert!(stopped_at.elapsed() <= STORE_TIMEOUT + TICK);
        assert_eq!(dropped(STORE_FAILED) - before, 1_500);
        assert_eq!(log.shared.lock().executions.held, 0);
    }
}
