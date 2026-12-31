// SPDX-License-Identifier: Apache-2.0
//! One serving pump: parse, buffer, write exactly one destination (P2.8 D2/D9/D11).

use bytes::Bytes;
use futures::future::join_all;
use rand::{Rng, SeedableRng};
use stair_bridge::{
    ApplyMode, ClaimError, ClaimRequest, LogicalColumn, ObjectName, OrgId as RwOrgId, PgWriter,
    ProgressStore, State, StoredPosition,
};
use stair_consumer::{Assignment, ConsumerLoop, LoopConfig, LoopError, MessageHandler};
use stair_control::ids::{ScopeId, TaskId};
use stair_log::{LogError, LogRead, Partition, Position, Record, StreamId};
use stair_runlog::{ErrorCode, RunLog};
use stair_sink::{Bindings, Buffer, Flusher, Intent, SinkError, Work, plan_records};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::run_log::{SinkLog, sink_entry, sink_sqlstate};
use crate::task::{OrgId, RetryHint, TaskError, TaskTelemetry};

use super::PreparedSink;
use super::lake::index_of;
use super::parse::parse_record;

/// One destination's consumer loop.
pub(crate) struct ServingPump<R, D> {
    dest: String,
    loop_: ConsumerLoop<R, ServingHandler<D>>,
}

impl<R: LogRead, D: ProgressStore> ServingPump<R, D> {
    pub(crate) fn new(
        dest: String,
        log: Arc<R>,
        handler: ServingHandler<D>,
        config: LoopConfig,
        rng: &mut impl Rng,
    ) -> Self {
        Self {
            dest,
            loop_: ConsumerLoop::new(log, handler, config, rng),
        }
    }

    /// Open the stream at the claimed boundaries.
    ///
    /// # Errors
    ///
    /// A [`TaskError`] stop: retryable when the stream is absent, the instance changed or the log
    /// is unavailable; permanent for every other refusal.
    pub(crate) async fn assign(&mut self, assignment: &Assignment) -> Result<(), TaskError> {
        self.loop_.assign(assignment).await.map_err(loop_to_task)
    }
}

/// Decode, buffer, and fence-commit one serving destination.
pub(crate) struct ServingHandler<S> {
    dest_name: String,
    org: OrgId,
    bindings: Bindings,
    flusher: Flusher<S>,
    buffer: Buffer<stair_sink::Record>,
    telemetry: mpsc::Sender<TaskTelemetry>,
    task_id: TaskId,
    scope_id: ScopeId,
    /// `None` writes every table. `Some` is the allow-set (empty = pause).
    tables: Option<BTreeSet<String>>,
    /// Where flushes are recorded; `None` records nothing.
    export: Option<SinkLog>,
}

impl<S: ProgressStore> ServingHandler<S> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        dest_name: String,
        org: RwOrgId,
        bindings: Bindings,
        flusher: Flusher<S>,
        telemetry: mpsc::Sender<TaskTelemetry>,
        task_id: TaskId,
        scope_id: ScopeId,
        tables: Option<BTreeSet<String>>,
    ) -> Self {
        Self {
            dest_name,
            org: OrgId::new(org.as_str()),
            bindings,
            flusher,
            buffer: Buffer::new(),
            telemetry,
            task_id,
            scope_id,
            tables,
            export: None,
        }
    }

    /// Where each flush's execution log entries go.
    pub(crate) fn with_run_log(mut self, run_log: Option<&RunLog>) -> Self {
        self.export = run_log.and_then(|run_log| {
            SinkLog::new(run_log, self.org.as_str(), sink_entry(&self.dest_name))
        });
        self
    }

    /// Records a failed flush, then maps it to the stop. A fenced flush records nothing.
    fn flush_failed(
        &self,
        err: stair_sink::FlushError,
        table: Option<&str>,
        started: Instant,
    ) -> TaskError {
        if let Some(export) = &self.export
            && err != stair_sink::FlushError::Fenced
        {
            let (table, sqlstate) = match &err {
                stair_sink::FlushError::Fatal(error @ SinkError::SchemaBreaking { table, .. }) => {
                    (Some(table.as_str()), sink_sqlstate(error))
                }
                stair_sink::FlushError::Fatal(error) => (table, sink_sqlstate(error)),
                _ => (table, ""),
            };
            export.failed(table, sqlstate, ErrorCode::WriteFailed, started.elapsed());
        }
        flush_to_task(err)
    }

    /// Records buffered since the last successful flush.
    #[cfg(test)]
    pub(crate) fn buffer_len(&self) -> usize {
        self.buffer.len()
    }

    fn count(&self, reason: &'static str) {
        let _ = self.telemetry.try_send(TaskTelemetry {
            task_id: self.task_id,
            scope_id: self.scope_id,
            metrics: Bytes::from_static(reason.as_bytes()),
        });
    }
}

impl<S: ProgressStore> MessageHandler for ServingHandler<S> {
    type Error = TaskError;

    /// Buffers; never writes. A bad row is an `Intent::Bad` record, not an error.
    async fn handle(&mut self, record: Record) -> Result<(), TaskError> {
        let record = parse_record(&record, &self.org, &self.bindings);
        if !self.outside_allow_set(&record) {
            self.buffer.push(record);
        }
        Ok(())
    }

    async fn flush(&mut self, next: &[(Partition, Position)]) -> Result<(), TaskError> {
        let records = self.buffer.take();
        if records.is_empty() && next.is_empty() {
            return Ok(());
        }
        let started = Instant::now();
        let columns = match self.delete_columns().await {
            Ok(columns) => columns,
            Err(err) => return Err(self.flush_failed(err, None, started)),
        };
        let work = plan_records(records, &self.bindings, &columns);
        let health = txn_health_of(&work);
        let boundaries: Vec<(i32, StoredPosition)> = next
            .iter()
            .map(|(partition, position)| (index_of(*partition), StoredPosition::from(position)))
            .collect();
        let flushed = match self.flusher.flush(work, &boundaries, None).await {
            Ok(flushed) => flushed,
            Err(err) => {
                // A failure of a flush over several tables names no table of its own.
                let table = match health.tables.as_slice() {
                    [(table, ..)] => Some(table.as_str()),
                    _ => None,
                };
                return Err(self.flush_failed(err, table, started));
            }
        };
        if let Some(export) = &self.export {
            for (table, rows, _) in health.tables.iter().filter(|(_, rows, _)| *rows > 0) {
                export.wrote(table, *rows, started.elapsed());
            }
        }
        self.note_txn_health(&health, flushed.rows);
        Ok(())
    }
}

impl<S: ProgressStore> ServingHandler<S> {
    async fn delete_columns(
        &mut self,
    ) -> Result<BTreeMap<ObjectName, Vec<LogicalColumn>>, stair_sink::FlushError> {
        let mut columns = BTreeMap::new();
        let Some(target) = self.bindings.delete_target().cloned() else {
            return Ok(columns);
        };
        if let Some(found) = self.flusher.table_columns(&target).await? {
            columns.insert(target, found);
        }
        Ok(columns)
    }

    fn outside_allow_set(&self, record: &stair_sink::Record) -> bool {
        let Some(allowed) = &self.tables else {
            return false;
        };
        let Intent::Row { event } = &record.intent else {
            return false;
        };
        !allowed.contains(&event.event_id)
    }

    fn note_txn_health(&self, health: &TxnHealth, rows_affected: u64) {
        let mismatch = if health.strict == 0 {
            rows_affected > health.lenient
        } else if health.lenient == 0 {
            rows_affected != health.strict
        } else {
            rows_affected > health.strict.saturating_add(health.lenient)
                || rows_affected < health.strict
        };
        if !mismatch {
            return;
        }
        self.count("txn_health");
        let destination = self.dest_name.as_str();
        if health.tables.is_empty() {
            tracing::warn!(
                destination,
                rows_expected = 0u64,
                rows_affected,
                "txn_health"
            );
            return;
        }
        for (table, rows_expected, strict_mode) in &health.tables {
            if !strict_mode && health.strict > 0 {
                continue;
            }
            tracing::warn!(
                destination,
                table = table.as_str(),
                rows_expected,
                rows_affected,
                "txn_health"
            );
        }
    }
}

struct TxnHealth {
    strict: u64,
    lenient: u64,
    tables: Vec<(String, u64, bool)>,
}

fn txn_health_of(work: &Work) -> TxnHealth {
    let mut strict = 0u64;
    let mut lenient = 0u64;
    let mut tables = Vec::with_capacity(work.tables.len());
    for ops in &work.tables {
        let rows = u64::try_from(ops.ops.len()).unwrap_or(u64::MAX);
        let strict_mode = !matches!(ops.mode, ApplyMode::DoNothing);
        if strict_mode {
            strict = strict.saturating_add(rows);
        } else {
            lenient = lenient.saturating_add(rows);
        }
        tables.push((ops.table.as_str().to_owned(), rows, strict_mode));
    }
    TxnHealth {
        strict,
        lenient,
        tables,
    }
}

pub(crate) fn flush_to_task(err: stair_sink::FlushError) -> TaskError {
    match err {
        stair_sink::FlushError::Fenced => TaskError::stop("fenced", RetryHint::Retryable),
        stair_sink::FlushError::Transient => TaskError::stop("transient", RetryHint::Retryable),
        stair_sink::FlushError::Fatal(SinkError::Permanent {
            destination,
            sqlstate,
            redacted_message,
        }) => TaskError::ddl(
            destination.as_str(),
            sqlstate,
            redacted_message,
            RetryHint::Retryable,
        )
        .into_stop(),
        stair_sink::FlushError::Fatal(SinkError::SchemaBreaking { table, .. }) => {
            TaskError::ddl(table.as_str(), "", "schema breaking", RetryHint::Retryable).into_stop()
        }
        stair_sink::FlushError::Fatal(SinkError::Transient {
            redacted_message, ..
        }) => TaskError::stop(redacted_message, RetryHint::Retryable),
        stair_sink::FlushError::BadRowLimit { .. } => {
            TaskError::stop("bad-row limit", RetryHint::Permanent)
        }
    }
}

/// A refused log call as a task stop (P2.4b § 16). An absent stream, another stream instance and
/// a transient fault retry; every other refusal is permanent.
fn log_to_task(err: &LogError) -> TaskError {
    match err {
        LogError::UnknownStream => TaskError::stop("stream not found", RetryHint::Retryable),
        LogError::ForeignPosition => {
            TaskError::stop("stream instance changed", RetryHint::Retryable)
        }
        err if err.is_transient() => TaskError::stop("log unavailable", RetryHint::Retryable),
        err => TaskError::stop(format!("log read refused: {err}"), RetryHint::Permanent),
    }
}

fn loop_to_task(err: LoopError<TaskError>) -> TaskError {
    match err {
        LoopError::Handler(err) => err,
        LoopError::Log(err) => log_to_task(&err),
    }
}

/// Claim inputs for one destination: every partition, no seed. A fresh row has no boundary and
/// the loop starts at the cold start.
pub(crate) fn partition_claim(
    writer: &str,
    stream: &StreamId,
    partitions: &[Partition],
) -> ClaimRequest {
    ClaimRequest {
        writer: writer.to_owned(),
        stream: stream.as_str().to_owned(),
        partitions: partitions
            .iter()
            .map(|partition| (index_of(*partition), None))
            .collect(),
    }
}

/// Loop assignment from the claimed progress row. A boundary of another stream instance is
/// refused by the log on `assign` as `ForeignPosition`.
///
/// # Errors
///
/// A retryable stop when a stored boundary does not decode.
pub(crate) fn assignment_from_progress(
    stream: StreamId,
    partitions: Vec<Partition>,
    state: &State,
) -> Result<Assignment, TaskError> {
    let mut resume = BTreeMap::new();
    for partition in &partitions {
        let stored = state
            .parts
            .iter()
            .find(|part| part.partition == index_of(*partition))
            .and_then(|part| part.position.as_ref());
        if let Some(stored) = stored {
            let boundary = Position::try_from(stored)
                .map_err(|_| TaskError::stop("invalid stored position", RetryHint::Retryable))?;
            resume.insert(*partition, boundary);
        }
    }
    Ok(Assignment {
        stream,
        partitions,
        resume,
    })
}

pub(crate) fn claim_to_task(dest: &str, err: ClaimError) -> TaskError {
    match err {
        ClaimError::Transient(err) => TaskError::stop(err.redacted_message(), RetryHint::Retryable),
        ClaimError::Permanent(err) => TaskError::ddl(
            dest,
            err.sqlstate(),
            err.redacted_message(),
            RetryHint::Retryable,
        )
        .into_stop(),
    }
}

pub(crate) async fn start_live_pumps<R: LogRead>(
    log: &Arc<R>,
    prepared: &mut PreparedSink,
    ctx: &crate::task::TaskContext,
) -> Result<Vec<ServingPump<R, PgWriter>>, TaskError> {
    let stores = std::mem::take(&mut prepared.serving);
    let mut rng = rand::rngs::SmallRng::from_os_rng();
    let mut pumps = Vec::with_capacity(stores.len());
    let partitions = super::ctx_partitions(ctx);

    for (cfg, mut store) in prepared.org.serving.iter().zip(stores) {
        let dest_name = cfg.qualified_name();
        for (table, binding) in prepared.org.bindings.iter() {
            if cfg
                .tables
                .as_ref()
                .is_some_and(|names| !names.iter().any(|name| name == table.as_str()))
            {
                continue;
            }
            let key = binding.key_columns();
            store.verify_export_key(table, &key).await.map_err(|err| {
                let hint = match err.retry_hint() {
                    stair_bridge::RetryHint::Permanent => RetryHint::Permanent,
                    stair_bridge::RetryHint::Retryable => RetryHint::Retryable,
                };
                TaskError::stop(err.redacted_message(), hint)
            })?;
        }
        let request = partition_claim(&dest_name, &prepared.stream, &partitions);
        let (flusher, claimed) = Flusher::claim(store, prepared.org.schema_policy, request)
            .await
            .map_err(|err| claim_to_task(&dest_name, err))?;
        // shortcut: re-reads the env; SinkFactory has no Config. Thread the field when that caller is in the fence.
        let limit = crate::config::load_sink_bad_row_limit()
            .map_err(|_| TaskError::stop("bad-row limit", RetryHint::Permanent))?;
        let flusher = flusher.with_bad_row_limit(limit);
        let assignment =
            assignment_from_progress(prepared.stream.clone(), partitions.clone(), &claimed)?;
        let handler = ServingHandler::new(
            dest_name.clone(),
            prepared.config.org.clone(),
            prepared.org.bindings.clone(),
            flusher,
            ctx.telemetry.clone(),
            ctx.task_id,
            ctx.scope_id,
            cfg.tables
                .as_ref()
                .map(|names| names.iter().cloned().collect()),
        )
        .with_run_log(prepared.run_log.as_ref());
        let mut pump = ServingPump::new(
            dest_name,
            Arc::clone(log),
            handler,
            prepared.loop_config.clone(),
            &mut rng,
        );
        pump.assign(&assignment).await?;
        pumps.push(pump);
    }
    Ok(pumps)
}

/// Run every pump until cancel. A pump whose handler stops the task ends the run with that
/// error; any other failure parks that destination and the rest keep going. With no
/// destination the task waits for cancel.
pub(crate) async fn run_joined<R: LogRead, D: ProgressStore>(
    pumps: &mut [ServingPump<R, D>],
    cancel: &CancellationToken,
    telemetry: &mpsc::Sender<TaskTelemetry>,
    task_id: TaskId,
    scope_id: ScopeId,
) -> Result<(), TaskError> {
    if pumps.is_empty() {
        cancel.cancelled().await;
        return Ok(());
    }
    let futs = pumps.iter_mut().map(|pump| {
        let dest = pump.dest.clone();
        let telemetry = telemetry.clone();
        let cancel = cancel.clone();
        async move {
            match pump.loop_.run(&cancel).await {
                Ok(()) => Ok(()),
                Err(err) => {
                    if let LoopError::Handler(task_err) = &err
                        && task_err.stops_task()
                    {
                        cancel.cancel();
                        return Err(task_err.clone());
                    }
                    park_serving(&dest, &err, &telemetry, task_id, scope_id);
                    Ok(())
                }
            }
        }
    });
    join_all(futs)
        .await
        .into_iter()
        .find_map(Result::err)
        .map_or(Ok(()), Err)
}

pub(crate) async fn drain_pumps<R: LogRead, D: ProgressStore>(pumps: Vec<ServingPump<R, D>>) {
    join_all(pumps.into_iter().map(|mut pump| async move {
        if let Err(err) = pump.loop_.drain().await {
            tracing::warn!(
                destination = pump.dest.as_str(),
                error = %err,
                "serving pump drain failed"
            );
        }
    }))
    .await;
}

fn park_serving(
    dest: &str,
    err: &LoopError<TaskError>,
    telemetry: &mpsc::Sender<TaskTelemetry>,
    task_id: TaskId,
    scope_id: ScopeId,
) {
    tracing::warn!(destination = dest, error = %err, "serving pump parked");
    let _ = telemetry.try_send(TaskTelemetry {
        task_id,
        scope_id,
        metrics: Bytes::from_static(b"serving_parked"),
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run_log::testing::Kept;
    use crate::sink::probe::ProbeFactory;
    use crate::task::RetryHint as WorkerHint;
    use bytes::Bytes;
    use serde_json::json;
    use stair_bridge::{
        ColumnName, Commit, CommitError, Committed, Ddl, DiscoveredColumn, FakeStore,
        InjectedFault, PartitionState, RetryHint, Store, StoredFence, WriteError,
    };
    use stair_log::{LogAppend, LogRecord, MemLog};
    use stair_runlog::{EntryKind, Name, Outcome};
    use stair_sink::{Binding, DestinationId, Key, SchemaDiff, SchemaPolicy};
    use std::future::Future;
    use std::sync::Mutex;
    use std::task::{Context, Poll};

    type ProbeDest = ProbeFactory;

    fn tel() -> (mpsc::Sender<TaskTelemetry>, mpsc::Receiver<TaskTelemetry>) {
        mpsc::channel(crate::config::TELEMETRY_CAPACITY)
    }

    fn reasons(rx: &mut mpsc::Receiver<TaskTelemetry>) -> Vec<String> {
        let mut out = Vec::new();
        while let Ok(t) = rx.try_recv() {
            out.push(String::from_utf8(t.metrics.to_vec()).expect("utf8"));
        }
        out
    }

    const WRITER: &str = "postgresql.warehouse";
    const STREAM: &str = "stream.output.acme";
    const INSTANCE: &[u8] = b"cluster\0stream.output.acme";

    fn p0() -> Partition {
        Partition::new(0)
    }

    /// The boundary at ordinal `n` of the test stream's one instance.
    fn boundary(n: u64) -> Position {
        Position::new(
            Bytes::from_static(INSTANCE),
            Bytes::copy_from_slice(&n.to_be_bytes()),
            Bytes::new(),
        )
        .expect("position")
    }

    fn ordinal_of(stored: &StoredPosition) -> u64 {
        let position = Position::try_from(stored).expect("stored position");
        u64::from_be_bytes(position.ordinal().try_into().expect("eight bytes"))
    }

    fn stored(n: u64) -> StoredPosition {
        StoredPosition::from(&boundary(n))
    }

    fn poll_now<F: Future>(fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        match fut
            .as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()))
        {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("store future pending"),
        }
    }

    fn claim_of(writer: &str) -> ClaimRequest {
        ClaimRequest {
            writer: writer.to_owned(),
            stream: STREAM.to_owned(),
            partitions: vec![(0, None)],
        }
    }

    fn claim_flusher<S: ProgressStore>(store: S, writer: &str) -> Flusher<S> {
        let (flusher, _) = poll_now(Flusher::claim(
            store,
            SchemaPolicy::default(),
            claim_of(writer),
        ))
        .expect("claim");
        flusher
    }

    fn handler(
        factory: ProbeFactory,
        tel: mpsc::Sender<TaskTelemetry>,
    ) -> ServingHandler<ProbeDest> {
        handler_tables(factory, tel, None)
    }

    fn handler_tables(
        factory: ProbeFactory,
        tel: mpsc::Sender<TaskTelemetry>,
        tables: Option<BTreeSet<String>>,
    ) -> ServingHandler<ProbeDest> {
        opened(factory, WRITER, Bindings::default(), tel, tables)
    }

    fn opened<S: ProgressStore>(
        store: S,
        writer: &str,
        bindings: Bindings,
        tel: mpsc::Sender<TaskTelemetry>,
        tables: Option<BTreeSet<String>>,
    ) -> ServingHandler<S> {
        ServingHandler::new(
            writer.to_owned(),
            RwOrgId::new("acme"),
            bindings,
            claim_flusher(store, writer),
            tel,
            TaskId::from_packed(1),
            ScopeId::new(1),
            tables,
        )
    }

    fn bind_record(table: &str) -> Bindings {
        Bindings::new([(
            ObjectName::new(table),
            Binding {
                key: Key::RecordId,
                on_tombstone: stair_sink::OnTombstone::DeadLetter,
            },
        )])
    }

    fn bind_upsert(table: &str) -> Bindings {
        Bindings::new([(
            ObjectName::new(table),
            Binding {
                key: Key::Columns(vec![ColumnName::new("_record_id")]),
                on_tombstone: stair_sink::OnTombstone::DeadLetter,
            },
        )])
    }

    fn row_text(event_id: &str) -> String {
        json!({"event_id": event_id, "organization_id": "acme", "value": 1}).to_string()
    }

    /// A record at ordinal `n`; its `next` is `n + 1`.
    fn record_with(n: u64, text: &str) -> Record {
        Record {
            partition: p0(),
            position: boundary(n),
            next: boundary(n + 1),
            key: Bytes::new(),
            value: Some(Bytes::copy_from_slice(text.as_bytes())),
        }
    }

    fn msg_named(n: u64, event_id: &str) -> Record {
        record_with(n, &row_text(event_id))
    }

    fn msg_at(n: u64) -> Record {
        msg_named(n, "orders")
    }

    fn bad_at(n: u64) -> Record {
        record_with(n, "\"not-a-row\"")
    }

    #[tokio::test]
    async fn handle_never_errors_and_buffers_each_record_including_a_bad_row() {
        let seq = Arc::new(Mutex::new(Vec::new()));
        let (tx, _rx) = tel();
        let mut h = handler(ProbeFactory::new("serving", seq), tx);
        h.handle(msg_at(0)).await.expect("row");
        assert_eq!(h.buffer_len(), 1);
        h.handle(bad_at(1))
            .await
            .expect("a bad row is a record, not an error");
        assert_eq!(
            h.buffer_len(),
            2,
            "the bad row is buffered as an Intent::Bad record"
        );
    }

    #[tokio::test]
    async fn a_failed_flush_returns_a_stopping_task_error_for_a_transient_and_a_permanent_fault() {
        for (sqlstate, hint) in [
            ("08006", RetryHint::Retryable),
            ("42501", RetryHint::Permanent),
        ] {
            let seq = Arc::new(Mutex::new(Vec::new()));
            let factory = ProbeFactory::new("serving", seq);
            factory.fail_write(WriteError::test_driver(sqlstate, hint, "fault"));
            let (tx, _rx) = tel();
            let mut h = handler(factory, tx);
            h.handle(msg_at(0)).await.expect("handle");
            let err = h
                .flush(&[(p0(), boundary(1))])
                .await
                .expect_err("the write fails");
            assert!(err.stops_task(), "{sqlstate}");
            assert_eq!(err.retry_hint, WorkerHint::Retryable, "{sqlstate}");
        }
    }

    #[tokio::test]
    async fn tables_set_writes_piece_drops_execution_without_skip() {
        let seq = Arc::new(Mutex::new(Vec::new()));
        let (tx, mut rx) = tel();
        let mut h = handler_tables(
            ProbeFactory::new("serving", seq.clone()),
            tx,
            Some(BTreeSet::from(["piece".into()])),
        );
        h.handle(msg_named(0, "piece")).await.expect("piece");
        h.handle(msg_named(1, "execution")).await.expect("drop");
        assert_eq!(
            h.buffer_len(),
            1,
            "the dropped table never enters the buffer"
        );
        h.flush(&[(p0(), boundary(2))]).await.expect("flush");
        assert!(reasons(&mut rx).is_empty());
        assert_eq!(seq.lock().expect("seq").len(), 1);
    }

    #[tokio::test]
    async fn empty_tables_writes_nothing_and_handle_ok() {
        let seq = Arc::new(Mutex::new(Vec::new()));
        let (tx, mut rx) = tel();
        let mut h = handler_tables(
            ProbeFactory::new("serving", seq.clone()),
            tx,
            Some(BTreeSet::new()),
        );
        h.handle(msg_named(0, "piece")).await.expect("handle");
        h.flush(&[]).await.expect("flush");
        assert!(reasons(&mut rx).is_empty());
        assert!(seq.lock().expect("seq").is_empty());
    }

    #[tokio::test]
    async fn absent_tables_writes_every_table() {
        let seq = Arc::new(Mutex::new(Vec::new()));
        let (tx, _rx) = tel();
        let mut h = handler(ProbeFactory::new("serving", seq.clone()), tx);
        h.handle(msg_named(0, "piece")).await.expect("piece");
        h.handle(msg_named(1, "execution"))
            .await
            .expect("execution");
        h.flush(&[(p0(), boundary(2))]).await.expect("flush");
        assert_eq!(seq.lock().expect("seq").len(), 1);
    }

    #[test]
    fn stoprule_flush_and_claim_are_retryable_stops() {
        let permanent = flush_to_task(stair_sink::FlushError::Fatal(SinkError::Permanent {
            destination: DestinationId::new("warehouse"),
            sqlstate: "42501".into(),
            redacted_message: "permission",
        }));
        let schema = flush_to_task(stair_sink::FlushError::Fatal(SinkError::SchemaBreaking {
            destination: DestinationId::new("warehouse"),
            table: ObjectName::new("orders"),
            diff: SchemaDiff::default(),
        }));
        let cases = [
            flush_to_task(stair_sink::FlushError::Fenced),
            flush_to_task(stair_sink::FlushError::Transient),
            permanent.clone(),
            schema.clone(),
            claim_to_task(
                "warehouse",
                ClaimError::Transient(WriteError::test_driver(
                    "55P03",
                    RetryHint::Retryable,
                    "lock",
                )),
            ),
            claim_to_task(
                "warehouse",
                ClaimError::Permanent(WriteError::test_driver(
                    "42501",
                    RetryHint::Permanent,
                    "permission",
                )),
            ),
        ];
        for err in &cases {
            assert!(err.stops_task(), "{err}");
            assert_eq!(err.retry_hint, WorkerHint::Retryable, "{err}");
        }
        assert_eq!(permanent.object_name, "warehouse");
        assert_eq!(permanent.sqlstate, "42501");
        assert_eq!(schema.object_name, "orders");
        let text = schema.to_string();
        assert!(!text.contains("INSERT"));
        assert!(!text.contains("row-secret-xyz"));
    }

    #[test]
    fn badrow_limit_stops_permanent() {
        let err = flush_to_task(stair_sink::FlushError::BadRowLimit {
            partition: 0,
            limit: stair_sink::DEFAULT_BAD_ROW_LIMIT,
        });
        assert!(err.stops_task());
        assert_eq!(err.retry_hint, WorkerHint::Permanent);
        assert_eq!(err.to_string(), "bad-row limit");
    }

    #[test]
    fn a_refused_log_call_is_retryable_unless_the_log_says_it_never_will_work() {
        for (err, hint, text) in [
            (
                LogError::UnknownStream,
                WorkerHint::Retryable,
                "stream not found",
            ),
            (
                LogError::ForeignPosition,
                WorkerHint::Retryable,
                "stream instance changed",
            ),
            (
                LogError::Unavailable("secret-host".into()),
                WorkerHint::Retryable,
                "log unavailable",
            ),
            (
                LogError::TailLost,
                WorkerHint::Permanent,
                "log read refused",
            ),
        ] {
            let task = log_to_task(&err);
            assert!(task.stops_task(), "{err}");
            assert_eq!(task.retry_hint, hint, "{err}");
            assert!(task.to_string().contains(text), "{task}");
            assert!(!task.to_string().contains("secret-host"));
        }
    }

    #[derive(Clone)]
    struct SharedStore {
        inner: Arc<Mutex<FakeStore>>,
    }

    impl SharedStore {
        fn new() -> Self {
            Self {
                inner: Arc::new(Mutex::new(FakeStore::new())),
            }
        }

        fn lock(&self) -> std::sync::MutexGuard<'_, FakeStore> {
            self.inner.lock().expect("store")
        }

        fn inject(&self, fault: InjectedFault) {
            self.lock().inject(fault);
        }

        fn letter_count(&self) -> usize {
            self.lock().letter_count()
        }

        fn rows(&self, table: &str) -> usize {
            self.lock().table_rows(&ObjectName::new(table)).len()
        }

        fn position(&self, writer: &str) -> Option<u64> {
            self.lock()
                .fence(writer, STREAM, 0)
                .and_then(|fence| fence.position)
                .as_ref()
                .map(ordinal_of)
        }

        fn fence(&self, writer: &str) -> Option<StoredFence> {
            self.lock().fence(writer, STREAM, 0)
        }
    }

    impl Ddl for SharedStore {
        fn discover(
            &mut self,
            table: &ObjectName,
        ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send
        {
            let mut guard = self.lock();
            let result = poll_now(Ddl::discover(&mut *guard, table));
            std::future::ready(result)
        }

        fn create_table(
            &mut self,
            table: &ObjectName,
            columns: &[stair_bridge::LogicalColumn],
            key: &[ColumnName],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            let mut guard = self.lock();
            let result = poll_now(Ddl::create_table(&mut *guard, table, columns, key));
            std::future::ready(result)
        }

        fn apply_columns(
            &mut self,
            table: &ObjectName,
            added: &[stair_bridge::LogicalColumn],
            widened: &[stair_bridge::LogicalColumn],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            let mut guard = self.lock();
            let result = poll_now(Ddl::apply_columns(&mut *guard, table, added, widened));
            std::future::ready(result)
        }
    }

    impl Store for SharedStore {
        fn commit(
            &mut self,
            commit: &Commit<'_>,
        ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
            if commit.before_commit.is_some() {
                return std::future::ready(Err(CommitError::Permanent {
                    table: None,
                    sqlstate: String::new(),
                    redacted_message: "before_commit",
                }));
            }
            let mut guard = self.lock();
            let result = poll_now(Store::commit(&mut *guard, commit));
            std::future::ready(result)
        }
    }

    impl ProgressStore for SharedStore {
        fn claim(
            &mut self,
            req: &ClaimRequest,
        ) -> impl Future<Output = Result<State, ClaimError>> + Send {
            let mut guard = self.lock();
            let result = poll_now(ProgressStore::claim(&mut *guard, req));
            std::future::ready(result)
        }

        async fn claim_detector(
            &mut self,
            _writer: &str,
            requests: Vec<stair_bridge::ClaimRequest>,
        ) -> Result<Vec<stair_bridge::State>, stair_bridge::ClaimError> {
            let mut states = Vec::with_capacity(requests.len());
            for request in &requests {
                states.push(self.claim(request).await?);
            }
            Ok(states)
        }
    }

    /// Commit reports zero affected rows. One upsert then disagrees with the plan.
    struct ShortUpsert;

    impl Ddl for ShortUpsert {
        fn discover(
            &mut self,
            _table: &ObjectName,
        ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send
        {
            std::future::ready(Ok(None))
        }

        fn create_table(
            &mut self,
            _table: &ObjectName,
            _columns: &[stair_bridge::LogicalColumn],
            _key: &[ColumnName],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            std::future::ready(Ok(()))
        }

        fn apply_columns(
            &mut self,
            _table: &ObjectName,
            _added: &[stair_bridge::LogicalColumn],
            _widened: &[stair_bridge::LogicalColumn],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            std::future::ready(Ok(()))
        }
    }

    impl Store for ShortUpsert {
        fn commit(
            &mut self,
            commit: &Commit<'_>,
        ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
            if commit.before_commit.is_some() {
                return std::future::ready(Err(CommitError::Permanent {
                    table: None,
                    sqlstate: String::new(),
                    redacted_message: "before_commit",
                }));
            }
            let rows_expected = commit
                .tables
                .iter()
                .map(|ops| u64::try_from(ops.ops.len()).unwrap_or(u64::MAX))
                .fold(0, u64::saturating_add);
            std::future::ready(Ok(Committed {
                rows_expected,
                rows_affected: 0,
            }))
        }
    }

    impl ProgressStore for ShortUpsert {
        fn claim(
            &mut self,
            req: &ClaimRequest,
        ) -> impl Future<Output = Result<State, ClaimError>> + Send {
            std::future::ready(Ok(claimed_state(req)))
        }

        async fn claim_detector(
            &mut self,
            _writer: &str,
            requests: Vec<stair_bridge::ClaimRequest>,
        ) -> Result<Vec<stair_bridge::State>, stair_bridge::ClaimError> {
            let mut states = Vec::with_capacity(requests.len());
            for request in &requests {
                states.push(self.claim(request).await?);
            }
            Ok(states)
        }
    }

    fn claimed_state(req: &ClaimRequest) -> State {
        State {
            parts: req
                .partitions
                .iter()
                .map(|(partition, seed)| PartitionState {
                    partition: *partition,
                    position: seed.clone(),
                    incarnation: 1,
                })
                .collect(),
        }
    }

    #[test]
    fn partition_claim_names_every_partition_and_seeds_none() {
        let request = partition_claim(WRITER, &StreamId::new(STREAM), &[p0(), Partition::new(3)]);
        assert_eq!(request.writer, WRITER);
        assert_eq!(request.stream, STREAM);
        assert_eq!(request.partitions, vec![(0, None), (3, None)]);
    }

    fn progress_row(position: Option<StoredPosition>) -> State {
        State {
            parts: vec![PartitionState {
                partition: 0,
                position,
                incarnation: 1,
            }],
        }
    }

    #[test]
    fn assignment_resumes_from_a_stored_boundary_and_a_fresh_row_has_none() {
        let assignment = assignment_from_progress(
            StreamId::new(STREAM),
            vec![p0()],
            &progress_row(Some(stored(12))),
        )
        .expect("assignment");
        assert_eq!(assignment.resume, BTreeMap::from([(p0(), boundary(12))]));
        let cold = assignment_from_progress(StreamId::new(STREAM), vec![p0()], &progress_row(None))
            .expect("cold start");
        assert!(cold.resume.is_empty());
    }

    #[test]
    fn assignment_refuses_a_stored_boundary_that_does_not_decode() {
        let mut garbage = stored(1);
        garbage.frame = vec![0xff];
        let err = assignment_from_progress(
            StreamId::new(STREAM),
            vec![p0()],
            &progress_row(Some(garbage)),
        )
        .expect_err("garbage boundary");
        assert!(err.stops_task());
        assert_eq!(err.retry_hint, WorkerHint::Retryable);
    }

    #[tokio::test]
    async fn bound_allow_set_miss_advances_without_write_or_letter() {
        let store = SharedStore::new();
        let seen = store.clone();
        let (tx, mut rx) = tel();
        let mut h = opened(
            store,
            WRITER,
            bind_record("orders"),
            tx,
            Some(BTreeSet::from(["other".into()])),
        );
        h.handle(msg_named(0, "orders")).await.expect("miss");
        h.flush(&[(p0(), boundary(1))]).await.expect("advance");
        assert_eq!(seen.rows("orders"), 0);
        assert_eq!(seen.letter_count(), 0);
        assert_eq!(seen.position(WRITER), Some(1));
        assert!(!reasons(&mut rx).iter().any(|r| r.contains("orders")));
    }

    #[tokio::test]
    async fn bound_bad_intent_is_parked_not_skipped() {
        let store = SharedStore::new();
        let seen = store.clone();
        let (tx, _rx) = tel();
        let mut h = opened(store, WRITER, bind_record("orders"), tx, None);
        h.handle(bad_at(0)).await.expect("bad stays a record");
        h.flush(&[(p0(), boundary(1))]).await.expect("park");
        assert_eq!(seen.rows("orders"), 0);
        assert_eq!(seen.letter_count(), 1);
        assert_eq!(seen.position(WRITER), Some(1));
    }

    #[tokio::test]
    async fn bound_good_record_is_written() {
        let store = SharedStore::new();
        let seen = store.clone();
        let (tx, _rx) = tel();
        let mut h = opened(
            store,
            WRITER,
            bind_record("orders"),
            tx,
            Some(BTreeSet::from(["orders".into()])),
        );
        h.handle(msg_named(0, "orders")).await.expect("row");
        h.flush(&[(p0(), boundary(1))]).await.expect("write");
        assert_eq!(seen.rows("orders"), 1);
        assert_eq!(seen.letter_count(), 0);
    }

    #[tokio::test]
    async fn two_republished_copies_of_one_keyless_row_write_two_rows() {
        let store = SharedStore::new();
        let seen = store.clone();
        let (tx, _rx) = tel();
        let mut h = opened(store, WRITER, bind_record("orders"), tx, None);
        h.handle(msg_at(0)).await.expect("first copy");
        h.handle(msg_at(1)).await.expect("second copy");
        h.flush(&[(p0(), boundary(2))]).await.expect("write");
        assert_eq!(seen.rows("orders"), 2, "two positions, two _record_ids");
    }

    #[tokio::test]
    async fn a_redelivered_record_keeps_its_record_id_and_lands_once() {
        let store = SharedStore::new();
        let seen = store.clone();
        let (tx, _rx) = tel();
        let mut h = opened(store, WRITER, bind_record("orders"), tx, None);
        h.handle(msg_at(0)).await.expect("first delivery");
        h.flush(&[(p0(), boundary(1))]).await.expect("write");
        h.handle(msg_at(0)).await.expect("redelivery");
        h.flush(&[(p0(), boundary(1))]).await.expect("replay");
        assert_eq!(seen.rows("orders"), 1);
    }

    #[tokio::test]
    async fn crashonly_commit_landed_and_missed() {
        crashonly_run(InjectedFault::CommitLanded, Some(2), 1, 1).await;
        crashonly_run(InjectedFault::CommitMissed, None, 0, 0).await;
    }

    async fn crashonly_run(
        fault: InjectedFault,
        position: Option<u64>,
        rows: usize,
        letters: usize,
    ) {
        let store = SharedStore::new();
        let seen = store.clone();
        store.inject(fault);
        let (tx, _rx) = tel();
        let mut h = opened(store, WRITER, bind_record("orders"), tx, None);
        h.handle(msg_named(0, "orders")).await.expect("row");
        h.handle(bad_at(1)).await.expect("bad");
        let err = h.flush(&[(p0(), boundary(2))]).await.expect_err("commit");
        assert!(err.stops_task());
        assert_eq!(err.retry_hint, WorkerHint::Retryable);
        assert_eq!(seen.position(WRITER), position);
        assert_eq!(seen.rows("orders"), rows);
        assert_eq!(seen.letter_count(), letters);

        let (flusher, state) =
            Flusher::claim(seen.clone(), SchemaPolicy::default(), claim_of(WRITER))
                .await
                .expect("reclaim");
        assert_eq!(state.parts[0].position.as_ref().map(ordinal_of), position);

        let (tx, _rx) = tel();
        let mut again = ServingHandler::new(
            WRITER.to_owned(),
            RwOrgId::new("acme"),
            bind_record("orders"),
            flusher,
            tx,
            TaskId::from_packed(1),
            ScopeId::new(1),
            None,
        );
        again.handle(msg_named(0, "orders")).await.expect("row");
        again.handle(bad_at(1)).await.expect("bad");
        again.flush(&[(p0(), boundary(2))]).await.expect("replay");
        assert_eq!(seen.rows("orders"), 1);
        assert_eq!(seen.letter_count(), 1);
    }

    #[tokio::test]
    async fn txn_health_equal_upsert_is_quiet() {
        let (tx, mut rx) = tel();
        let mut h = opened(FakeStore::new(), WRITER, bind_upsert("orders"), tx, None);
        h.handle(msg_named(0, "orders")).await.expect("row");
        h.flush(&[(p0(), boundary(1))]).await.expect("commit");
        assert!(!reasons(&mut rx).iter().any(|r| r == "txn_health"));
    }

    #[tokio::test]
    async fn txn_health_short_upsert_counts_and_commits() {
        let (tx, mut rx) = tel();
        let mut h = opened(ShortUpsert, WRITER, bind_upsert("orders"), tx, None);
        h.handle(msg_named(0, "orders")).await.expect("row");
        h.flush(&[(p0(), boundary(1))]).await.expect("commit");
        assert!(reasons(&mut rx).contains(&"txn_health".to_owned()));
    }

    #[tokio::test]
    async fn txn_health_do_nothing_under_expected_is_quiet() {
        let (tx, mut rx) = tel();
        let mut h = opened(FakeStore::new(), WRITER, bind_record("orders"), tx, None);
        h.handle(msg_named(0, "orders")).await.expect("first");
        h.handle(msg_named(1, "orders")).await.expect("replay");
        h.flush(&[(p0(), boundary(2))]).await.expect("commit");
        assert!(!reasons(&mut rx).iter().any(|r| r == "txn_health"));
    }

    #[tokio::test]
    async fn export_claim_and_commit_stay_on_the_customer_store() {
        let org_seen = SharedStore::new();
        let export = SharedStore::new();
        let export_seen = export.clone();
        let writer = "supabase.out";
        let (tx, _rx) = tel();
        let mut h = opened(export, writer, bind_record("orders"), tx, None);
        h.handle(msg_named(0, "orders")).await.expect("row");
        h.flush(&[(p0(), boundary(1))]).await.expect("export");
        assert!(org_seen.fence(writer).is_none());
        assert_eq!(org_seen.letter_count(), 0);
        assert_eq!(org_seen.rows("orders"), 0);
        assert!(export_seen.fence(writer).is_some());
        assert_eq!(export_seen.rows("orders"), 1);
        assert_eq!(export_seen.letter_count(), 0);
    }

    /// The pump over a real log: rows and the boundary land together, and the boundary is the
    /// log's own `next`.
    #[tokio::test(start_paused = true)]
    async fn a_pump_over_a_real_log_commits_rows_and_the_boundary_together() {
        let log = Arc::new(MemLog::new(1));
        let stream = log.create_stream(STREAM);
        let appended = log
            .append(
                &stream,
                &[LogRecord {
                    key: Bytes::new(),
                    value: Some(Bytes::from(row_text("orders"))),
                }],
            )
            .await
            .remove(0)
            .expect("append");
        let store = SharedStore::new();
        let seen = store.clone();
        let (tx, _rx) = tel();
        let request = partition_claim(WRITER, &stream, &[p0()]);
        let (flusher, claimed) =
            poll_now(Flusher::claim(store, SchemaPolicy::default(), request)).expect("claim");
        let handler = ServingHandler::new(
            WRITER.to_owned(),
            RwOrgId::new("acme"),
            bind_record("orders"),
            flusher,
            tx.clone(),
            TaskId::from_packed(1),
            ScopeId::new(1),
            None,
        );
        let config = LoopConfig {
            commit_every: 1,
            ..LoopConfig::default()
        };
        let mut pump = ServingPump::new(
            WRITER.to_owned(),
            log,
            handler,
            config,
            &mut rand::rngs::SmallRng::seed_from_u64(1),
        );
        let assignment =
            assignment_from_progress(stream, vec![p0()], &claimed).expect("assignment");
        pump.assign(&assignment).await.expect("assign");
        let cancel = CancellationToken::new();
        let stopper = async {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            cancel.cancel();
        };
        let mut pumps = [pump];
        let (result, ()) = tokio::join!(
            run_joined(
                &mut pumps,
                &cancel,
                &tx,
                TaskId::from_packed(1),
                ScopeId::new(1)
            ),
            stopper
        );
        result.expect("run");
        assert_eq!(seen.rows("orders"), 1);
        assert_eq!(
            seen.lock()
                .fence(WRITER, STREAM, 0)
                .and_then(|f| f.position),
            Some(StoredPosition::from(&appended.next))
        );
    }

    #[tokio::test]
    async fn runlog_two_flushes_in_one_minute_make_one_summary() {
        let kept = Kept::new();
        let (tx, _rx) = tel();
        let mut h = opened(
            SharedStore::new(),
            "postgresql.warehouse",
            bind_record("orders"),
            tx,
            None,
        )
        .with_run_log(Some(&kept.log));
        let minute = || {
            std::time::SystemTime::UNIX_EPOCH
                .elapsed()
                .map_or(0, |since| since.as_secs() / 60)
        };
        let began = minute();
        h.handle(msg_at(0)).await.expect("first");
        h.handle(msg_at(1)).await.expect("second");
        h.flush(&[(p0(), boundary(2))]).await.expect("write");
        h.handle(msg_at(2)).await.expect("third");
        h.flush(&[(p0(), boundary(3))]).await.expect("write again");
        // Only the boundary moves: nothing was written.
        h.flush(&[(p0(), boundary(4))]).await.expect("advance");
        let one_minute = minute() == began;

        let entries = kept.entries().await;
        // A minute that ended between the flushes rightly makes two.
        assert!(!one_minute || entries.len() == 1, "{entries:?}");
        for entry in &entries {
            assert_eq!(entry.kind, EntryKind::Sink);
            assert_eq!(entry.name.as_str(), "warehouse");
            assert_eq!(entry.step.as_ref().map(Name::as_str), Some("orders"));
            assert_eq!(entry.outcome, Outcome::Ok);
        }
        assert_eq!(
            entries.iter().filter_map(|entry| entry.rows).sum::<u64>(),
            3
        );
    }

    #[tokio::test]
    async fn runlog_a_failed_flush_records_one_entry_with_its_code() {
        for (sqlstate, hint, code) in [
            ("08006", RetryHint::Retryable, ErrorCode::WriteFailed),
            ("42501", RetryHint::Permanent, ErrorCode::WriteFailed),
            ("28P01", RetryHint::Permanent, ErrorCode::Auth),
        ] {
            let factory = ProbeFactory::new("serving", Arc::new(Mutex::new(Vec::new())));
            factory.fail_write(WriteError::test_driver(sqlstate, hint, "fault"));
            let kept = Kept::new();
            let (tx, _rx) = tel();
            let mut h = opened(
                factory,
                "postgresql.warehouse",
                Bindings::default(),
                tx,
                None,
            )
            .with_run_log(Some(&kept.log));
            h.handle(msg_at(0)).await.expect("handle");
            h.flush(&[(p0(), boundary(1))]).await.expect_err(sqlstate);

            let entries = kept.entries().await;
            assert_eq!(entries.len(), 1, "{sqlstate}: {entries:?}");
            assert_eq!(entries[0].outcome, Outcome::Failed(code), "{sqlstate}");
            assert_eq!(entries[0].name.as_str(), "warehouse");
        }
    }

    #[tokio::test]
    async fn runlog_a_fenced_flush_records_nothing() {
        let store = SharedStore::new();
        let kept = Kept::new();
        let (tx, _rx) = tel();
        let mut h = opened(
            store.clone(),
            "postgresql.warehouse",
            bind_record("orders"),
            tx,
            None,
        )
        .with_run_log(Some(&kept.log));
        // Another claim takes the writer.
        let _newer = claim_flusher(store, "postgresql.warehouse");
        h.handle(msg_at(0)).await.expect("handle");
        let stop = h.flush(&[(p0(), boundary(1))]).await.expect_err("fenced");
        assert_eq!(stop.message, "fenced");

        let entries = kept.entries().await;
        assert!(entries.is_empty(), "{entries:?}");
    }
}
