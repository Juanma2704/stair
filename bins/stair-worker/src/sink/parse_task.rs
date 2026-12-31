// SPDX-License-Identifier: Apache-2.0
//! The Parse pump (P12.2 D-PS4, D-PS6, D-PS7; program PD3, PD5 to PD7, PD9, PD11): one Parse
//! table over one source stream into one org-database relation. It mirrors the Lake
//! materializer: one claim, one read per partition, and a tick that plans the buffer and
//! commits it in one fenced flush. `sink/parse.rs` is the RisingWave row parser and stays.

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::select_all;
use serde::Deserialize;
use stair_bridge::{
    BeforeCommit, ClaimRequest, ColumnName, ObjectName, PgConfig, PgSchema, PgStore, ProgressStore,
    RetryHint as BridgeRetryHint, RwError, SecretKey, SecretName, SecretRef, SecretSource, Store,
    StoredPosition, WriteError,
};
use stair_codec::{FieldType, ProjectedField, Projection};
use stair_control::CredentialClient;
use stair_log::{
    ConsumerId, LogAppend, LogRead, LogRecord, Partition, Position, ReadFrom, Record, StreamId,
};
use stair_org::{ParseTable, ParseType};
use stair_sink::Flusher;
use stair_sink::Key;
use stair_sink::parse::{
    ParseBinding, ParseStop, SourceRecord, parse_policy, plan, republish_rows,
};
use stair_stream::FieldCipher;
use tokio_util::sync::CancellationToken;

use super::lake::OrgDbEndpoint;
use super::resolve_org_role;
use super::serving::{claim_to_task, flush_to_task};
use crate::task::{
    BuiltTask, CompletionPolicy, InstanceDesc, RetryHint, ServingSignal, SpecBytes, SpecError,
    StopReason, StopReport, Task, TaskContext, TaskError, TaskFactory,
};

/// The republish wait never drops below this, whatever the cadence (PD7).
const MIN_REPUBLISH_WAIT: Duration = Duration::from_secs(5);

/// What the controller writes for one Parse task: the authored table, the relation it
/// creates, and the org database it writes (program § Worker).
#[derive(Deserialize)]
pub struct ParseConfig {
    /// The authored Parse table: fields, key column, upsert constraints and source label.
    pub table: ParseTable,
    /// The relation in the writer schema.
    pub relation: String,
    /// `OrgDocument::republished()` contains the table.
    pub republish: bool,
    /// The org's output stream, named by the controller and taken as given (PD-S3).
    pub output: String,
    /// The org id.
    pub org: String,
    /// The org's sink writer role. The progress writer is per table, never this.
    pub user: String,
    /// The writer's secret name. Only a named secret is accepted.
    pub password: SecretRef,
    /// The org database (NAMES).
    pub database: String,
    /// The writer schema (NAMES).
    pub schema: PgSchema,
    /// Flush cadence, added by the controller at projection.
    pub cadence: stair_bridge::LoopCadence,
}

impl ParseConfig {
    /// The one `encrypt_key` the table names (P6.1 PA-P61-2). More than one is refused.
    fn encrypt_key(&self) -> Result<Option<SecretName>, SpecError> {
        let mut names = self
            .table
            .parse_model
            .fields
            .iter()
            .filter_map(|field| field.encrypt_key.as_deref());
        let Some(first) = names.next() else {
            return Ok(None);
        };
        if names.any(|name| name != first) {
            return Err(SpecError::new(
                "parse table names more than one encrypt key",
            ));
        }
        SecretName::parse(first)
            .map(Some)
            .map_err(|_| SpecError::new("parse encrypt key is not a secret name"))
    }

    /// Progress writer: unique per table in the org database (PD9).
    fn writer(&self) -> String {
        format!("parse.{}", self.table.name.to_ascii_lowercase())
    }

    fn binding(&self, cipher: Option<FieldCipher>) -> ParseBinding {
        let model = &self.table.parse_model;
        let fields = model
            .fields
            .iter()
            .map(|field| ProjectedField {
                column: field.name.clone(),
                path: field.path.clone(),
                ty: field_type(field.ty),
                required: field.required,
                encrypted: field.encrypt_key.is_some(),
            })
            .collect();
        let key = if self.table.upsert_constraints.is_empty() {
            Key::RecordId
        } else {
            Key::Columns(
                self.table
                    .upsert_constraints
                    .iter()
                    .map(|column| ColumnName::new(column.clone()))
                    .collect(),
            )
        };
        ParseBinding {
            projection: Projection {
                label: self.table.from.clone(),
                key_column: model.key.clone(),
                fields,
            },
            relation: ObjectName::new(self.relation.clone()),
            key,
            cipher,
            org: self.org.to_ascii_lowercase(),
        }
    }
}

/// One arm per [`ParseType`], so a new type cannot compile unmapped (PD4).
fn field_type(ty: ParseType) -> FieldType {
    match ty {
        ParseType::Str => FieldType::Str,
        ParseType::Int => FieldType::Int,
        ParseType::Float => FieldType::Float,
        ParseType::Bool => FieldType::Bool,
        ParseType::Json => FieldType::Json,
        ParseType::UnixMs => FieldType::UnixMs,
        ParseType::UnixS => FieldType::UnixS,
        ParseType::TimestampTz => FieldType::TimestampTz,
    }
}

/// One Parse instance's inputs.
pub struct ParseTask {
    /// The source stream.
    pub stream: StreamId,
    /// Every partition of this instance.
    pub partitions: Vec<Partition>,
    /// The decoded `config_blob`.
    pub config: ParseConfig,
}

fn stop(message: &str) -> TaskError {
    TaskError::stop(message, RetryHint::Retryable)
}

fn log_stop(err: stair_log::LogError) -> TaskError {
    match err {
        stair_log::LogError::ForeignPosition => stop("stream instance changed"),
        _ => stop("log read failed"),
    }
}

/// The message names the column, never a value or a key.
fn encrypt_stop(stopped: ParseStop) -> TaskError {
    TaskError::stop(
        format!("parse encrypt: column {}", stopped.column),
        RetryHint::Retryable,
    )
}

fn index_of(partition: Partition) -> i32 {
    i32::try_from(partition.index()).expect("a partition index fits i32")
}

/// Produces the written rows inside the open flush transaction and waits for every ack (PD7).
struct Republish<'a, L> {
    log: &'a L,
    topic: &'a StreamId,
    rows: Vec<LogRecord>,
    wait: Duration,
}

impl<L: LogAppend> BeforeCommit for Republish<'_, L> {
    fn before_commit(&self) -> Pin<Box<dyn Future<Output = Result<(), WriteError>> + Send + '_>> {
        Box::pin(async move {
            let sent =
                tokio::time::timeout(self.wait, self.log.append(self.topic, &self.rows)).await;
            match sent {
                Ok(acks) if acks.iter().all(Result::is_ok) => Ok(()),
                _ => Err(WriteError::from(RwError::Driver {
                    sqlstate: String::new(),
                    retry_hint: BridgeRetryHint::Retryable,
                    redacted_message: "republish",
                    source: None,
                })),
            }
        })
    }
}

/// Resolves the table's key, then claims and runs until `cancel` or a stop. Calls `serving`
/// once the claim holds and the readers are open.
///
/// # Errors
///
/// A [`TaskError`] that stops the task; every one is `Retryable` except the bad-row limit.
#[allow(clippy::too_many_arguments)]
pub async fn run_parse<L: LogRead + LogAppend>(
    log: &L,
    task: ParseTask,
    endpoint: &OrgDbEndpoint,
    credentials: &CredentialClient,
    secrets: &SecretSource,
    limits: Limits,
    serving: ServingSignal,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    let password = resolve_org_role(&task.config.password, credentials, secrets)
        .await
        .map_err(|err| err.into_task_error(TaskError::new))?;
    let cipher = match task
        .config
        .encrypt_key()
        .map_err(|err| TaskError::new(err.to_string()))?
    {
        None => None,
        Some(name) => {
            let key = secrets
                .resolve(&name)
                .ok()
                .and_then(|secret| SecretKey::from_secret(secret).ok())
                .ok_or_else(|| stop(&format!("parse key {name} is unavailable")))?;
            Some(FieldCipher::new(
                key,
                name.as_str().to_owned(),
                limits.encrypt_max_per_key,
            ))
        }
    };
    let mut pg = PgConfig::new(
        endpoint.host.as_str(),
        endpoint.port,
        task.config.user.as_str(),
        password,
        task.config.database.as_str(),
    );
    pg.schema = task.config.schema.clone();
    pg.ssl_mode = endpoint.ssl_mode;
    pump(
        log,
        PgStore::provisioned(pg),
        task,
        cipher,
        limits.bad_row_limit,
        serving,
        cancel,
    )
    .await
}

/// Worker-wide limits a Parse task reads from the process config.
#[derive(Clone, Copy)]
pub struct Limits {
    /// Consecutive bad rows on one partition before the task stops.
    pub bad_row_limit: NonZeroU32,
    /// Encryptions one task may spend under its key.
    pub encrypt_max_per_key: u64,
}

/// The pump over any store, so a unit test can substitute `FakeStore`.
pub(crate) async fn pump<L: LogRead + LogAppend, S: Store + ProgressStore>(
    log: &L,
    store: S,
    task: ParseTask,
    cipher: Option<FieldCipher>,
    bad_row_limit: NonZeroU32,
    serving: ServingSignal,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    let ParseTask {
        stream,
        partitions,
        config,
    } = task;
    let writer = config.writer();
    let mut binding = config.binding(cipher);
    let republish_topic = StreamId::new(config.output.clone());
    let request = ClaimRequest {
        writer: writer.clone(),
        stream: stream.as_str().to_owned(),
        partitions: partitions.iter().map(|p| (index_of(*p), None)).collect(),
    };
    let (flusher, state) = Flusher::claim(store, parse_policy(), request)
        .await
        .map_err(|err| claim_to_task(&writer, err))?;
    let mut flusher = flusher.with_bad_row_limit(bad_row_limit);

    let mut readers = Vec::with_capacity(partitions.len());
    for partition in &partitions {
        let stored = state
            .parts
            .iter()
            .find(|part| part.partition == index_of(*partition))
            .and_then(|part| part.position.as_ref());
        let from = match stored {
            None => ReadFrom::Start,
            Some(stored) => ReadFrom::At(
                Position::try_from(stored).map_err(|_| stop("invalid stored position"))?,
            ),
        };
        readers.push(
            log.read(&stream, *partition, from)
                .await
                .map_err(log_stop)?,
        );
    }

    serving.notify();
    let consumer = ConsumerId::new(writer);
    let cadence = &config.cadence;
    let every = usize::try_from(cadence.commit_every).unwrap_or(usize::MAX);
    let wait = cadence.commit_interval.max(MIN_REPUBLISH_WAIT);
    let mut tick = tokio::time::interval(cadence.commit_interval.max(Duration::from_millis(1)));
    let tick_ctx = Tick {
        log,
        stream: &stream,
        consumer: &consumer,
        republish: config.republish.then_some((&republish_topic, wait)),
        org: &config.org,
        table: &config.table.name,
    };
    let mut records = select_all(readers);
    let mut buffer: Vec<Record> = Vec::new();
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(()),
            _ = tick.tick() => {
                flush_buffer(&mut flusher, &tick_ctx, &mut binding, &mut buffer).await?;
            }
            next = records.next() => match next {
                Some(Ok(record)) => {
                    buffer.push(record);
                    if every > 0 && buffer.len() >= every {
                        flush_buffer(&mut flusher, &tick_ctx, &mut binding, &mut buffer).await?;
                    }
                }
                Some(Err(err)) => return Err(log_stop(err)),
                None => return Err(stop("log stream ended")),
            },
        }
    }
}

/// What one flush needs besides the flusher and the buffer.
struct Tick<'a, L> {
    log: &'a L,
    stream: &'a StreamId,
    consumer: &'a ConsumerId,
    /// The topic and wait of the republish, when the table is exported or triggers.
    republish: Option<(&'a StreamId, Duration)>,
    org: &'a str,
    table: &'a str,
}

fn source_of(record: &Record) -> SourceRecord {
    SourceRecord {
        at: stair_bridge::Position {
            partition: index_of(record.partition),
            at: StoredPosition::from(&record.position),
        },
        key: (!record.key.is_empty()).then(|| record.key.to_vec()),
        value: record.value.as_ref().map(|value| value.to_vec()),
    }
}

/// One flush: plan the whole buffer, and only if that returns `Work` commit it with each
/// partition's last `next`. A [`ParseStop`] sends nothing and leaves the buffer as it was.
async fn flush_buffer<L: LogRead + LogAppend, S: Store + ProgressStore>(
    flusher: &mut Flusher<S>,
    tick: &Tick<'_, L>,
    binding: &mut ParseBinding,
    buffer: &mut Vec<Record>,
) -> Result<(), TaskError> {
    if buffer.is_empty() {
        return Ok(());
    }
    let mut next: BTreeMap<Partition, stair_log::Position> = BTreeMap::new();
    for record in buffer.iter() {
        next.insert(record.partition, record.next.clone());
    }
    let work = plan(buffer.iter().map(source_of).collect(), binding).map_err(encrypt_stop)?;
    let stored: Vec<(i32, StoredPosition)> = next
        .iter()
        .map(|(partition, position)| (index_of(*partition), StoredPosition::from(position)))
        .collect();
    let hook = tick.republish.and_then(|(topic, wait)| {
        let rows: Vec<LogRecord> = republish_rows(&work, tick.org, tick.table)
            .into_iter()
            .map(|row| LogRecord {
                key: row.key.map(Bytes::from).unwrap_or_default(),
                value: Some(Bytes::from(row.value)),
            })
            .collect();
        (!rows.is_empty()).then_some(Republish {
            log: tick.log,
            topic,
            rows,
            wait,
        })
    });
    flusher
        .flush(
            work,
            &stored,
            hook.as_ref().map(|hook| hook as &dyn BeforeCommit),
        )
        .await
        .map_err(flush_to_task)?;
    buffer.clear();
    for (partition, position) in &next {
        // Advisory only: a failure here never stops the task.
        let _ = tick
            .log
            .report_progress(tick.consumer, tick.stream, *partition, position)
            .await;
    }
    Ok(())
}

#[derive(Deserialize)]
struct ParseEnvelope {
    #[serde(rename = "Parse")]
    parse: ParseSpecWire,
}

#[derive(Deserialize)]
struct ParseSpecWire {
    stream: String,
}

/// Builds Parse tasks. Decode is apply-time; the log handle comes from wiring.
pub(crate) struct ParseFactory<R> {
    log: Arc<R>,
    secrets: SecretSource,
    credentials: CredentialClient,
    endpoint: OrgDbEndpoint,
    limits: Limits,
}

impl<R> ParseFactory<R> {
    pub(crate) fn new(
        log: Arc<R>,
        secrets: SecretSource,
        credentials: CredentialClient,
        endpoint: OrgDbEndpoint,
        limits: Limits,
    ) -> Self {
        Self {
            log,
            secrets,
            credentials,
            endpoint,
            limits,
        }
    }
}

impl<R: LogRead + LogAppend + 'static> TaskFactory for ParseFactory<R> {
    fn build(&self, spec: &SpecBytes, inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        let envelope: ParseEnvelope = serde_json::from_slice(spec)
            .map_err(|e| SpecError::new(format!("malformed spec blob: {e}")))?;
        if envelope.parse.stream.trim().is_empty() {
            return Err(SpecError::new("parse stream is blank"));
        }
        let config: ParseConfig = serde_json::from_slice(&inst.config_blob)
            .map_err(|e| SpecError::new(format!("malformed config blob: {e}")))?;
        config.encrypt_key()?;
        Ok(BuiltTask {
            cancel_grace: crate::config::DEFAULT_CANCEL_GRACE,
            completion: CompletionPolicy::RunsUntilCancelled,
            task: Box::new(LiveParse {
                log: Arc::clone(&self.log),
                secrets: self.secrets.clone(),
                credentials: self.credentials.clone(),
                endpoint: self.endpoint.clone(),
                limits: self.limits,
                stream: StreamId::new(envelope.parse.stream),
                config: Some(config),
            }),
        })
    }
}

struct LiveParse<R> {
    log: Arc<R>,
    secrets: SecretSource,
    credentials: CredentialClient,
    endpoint: OrgDbEndpoint,
    limits: Limits,
    stream: StreamId,
    config: Option<ParseConfig>,
}

#[async_trait]
impl<R: LogRead + LogAppend + 'static> Task for LiveParse<R> {
    async fn start(&mut self, _ctx: &TaskContext) -> Result<(), TaskError> {
        Ok(())
    }

    async fn run(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        let config = self
            .config
            .take()
            .ok_or_else(|| TaskError::new("parse task already ran"))?;
        let partitions = ctx
            .partitions
            .iter()
            .map(|p| Partition::new(p.get()))
            .collect();
        let task = ParseTask {
            stream: self.stream.clone(),
            partitions,
            config,
        };
        run_parse(
            &*self.log,
            task,
            &self.endpoint,
            &self.credentials,
            &self.secrets,
            self.limits,
            ctx.serving(),
            ctx.cancel.clone(),
        )
        .await
    }

    async fn stop(&mut self, _reason: StopReason) -> Result<StopReport, TaskError> {
        Ok(StopReport::default())
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::Arc;

    use serde_json::json;
    use stair_bridge::{
        ClaimError, Commit, CommitError, Committed, Ddl, DiscoveredColumn, FakeStore,
        LogicalColumn, Secret, State, Value,
    };
    use stair_log::{AppendError, Appended, LogError, MemLog, RecordStream};

    use super::*;

    const KEY_B64: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";
    const KEY_NAME: &str = "acme.field-key-1";
    const PLAINTEXT_NOTE: &str = "hunter2-plaintext";
    const SHORT_WAIT: Duration = Duration::from_millis(50);

    /// A `FakeStore` several flushers and the test share. Hooks reach the inner store.
    #[derive(Clone)]
    struct Shared(Arc<tokio::sync::Mutex<FakeStore>>);

    impl Shared {
        fn new() -> Self {
            Self(Arc::new(tokio::sync::Mutex::new(FakeStore::new())))
        }
    }

    impl Ddl for Shared {
        fn discover(
            &mut self,
            table: &ObjectName,
        ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send
        {
            let (inner, table) = (Arc::clone(&self.0), table.clone());
            async move { inner.lock().await.discover(&table).await }
        }

        fn create_table(
            &mut self,
            table: &ObjectName,
            columns: &[LogicalColumn],
            key: &[ColumnName],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            let inner = Arc::clone(&self.0);
            async move { inner.lock().await.create_table(table, columns, key).await }
        }

        fn apply_columns(
            &mut self,
            table: &ObjectName,
            added: &[LogicalColumn],
            widened: &[LogicalColumn],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            let inner = Arc::clone(&self.0);
            async move {
                inner
                    .lock()
                    .await
                    .apply_columns(table, added, widened)
                    .await
            }
        }
    }

    impl Store for Shared {
        fn commit(
            &mut self,
            commit: &Commit<'_>,
        ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
            let inner = Arc::clone(&self.0);
            async move { inner.lock().await.commit(commit).await }
        }
    }

    impl ProgressStore for Shared {
        fn claim(
            &mut self,
            req: &ClaimRequest,
        ) -> impl Future<Output = Result<State, ClaimError>> + Send {
            let inner = Arc::clone(&self.0);
            async move { inner.lock().await.claim(req).await }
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

    #[derive(Clone, Copy)]
    enum Acks {
        Stored,
        Unavailable,
        NeverAnswers,
    }

    /// A `MemLog` whose append acknowledgments the test scripts.
    struct Scripted {
        log: MemLog,
        acks: std::sync::Mutex<Acks>,
    }

    impl Scripted {
        fn new() -> Self {
            Self {
                log: MemLog::new(1),
                acks: std::sync::Mutex::new(Acks::Stored),
            }
        }

        fn script(&self, acks: Acks) {
            *self.acks.lock().expect("script") = acks;
        }
    }

    #[async_trait]
    impl LogAppend for Scripted {
        async fn append(
            &self,
            stream: &StreamId,
            records: &[LogRecord],
        ) -> Vec<Result<Appended, AppendError>> {
            let acks = *self.acks.lock().expect("script");
            match acks {
                Acks::Stored => self.log.append(stream, records).await,
                Acks::Unavailable => records
                    .iter()
                    .map(|_| Err(AppendError::Unavailable))
                    .collect(),
                Acks::NeverAnswers => std::future::pending().await,
            }
        }

        fn boundary_at(&self, stream: &StreamId, next: i64) -> Result<Position, LogError> {
            self.log.boundary_at(stream, next)
        }
    }

    #[async_trait]
    impl LogRead for Scripted {
        async fn read(
            &self,
            stream: &StreamId,
            partition: Partition,
            from: ReadFrom,
        ) -> Result<RecordStream, LogError> {
            self.log.read(stream, partition, from).await
        }

        async fn start_positions(
            &self,
            stream: &StreamId,
        ) -> Result<Vec<(Partition, Position)>, LogError> {
            self.log.start_positions(stream).await
        }

        async fn end_positions(
            &self,
            stream: &StreamId,
        ) -> Result<Vec<(Partition, Position)>, LogError> {
            self.log.end_positions(stream).await
        }

        async fn report_progress(
            &self,
            consumer: &ConsumerId,
            stream: &StreamId,
            partition: Partition,
            boundary: &Position,
        ) -> Result<(), LogError> {
            self.log
                .report_progress(consumer, stream, partition, boundary)
                .await
        }

        fn chained(&self) -> bool {
            self.log.chained()
        }
    }

    fn config(
        name: &str,
        fields: serde_json::Value,
        upsert: &[&str],
        republish: bool,
    ) -> ParseConfig {
        serde_json::from_value(json!({
            "table": {
                "name": name,
                "operation": "parse",
                "from": "Plant_Line",
                "parse_model": {"key": "k", "fields": fields},
                "upsert_constraints": upsert,
            },
            "relation": name.to_ascii_lowercase(),
            "republish": republish,
            "output": "stream.output.acme",
            "org": "acme",
            "user": "org_writer",
            "password": {"Named": "acme.writer"},
            "database": "acme_db",
            "schema": "writer",
            "cadence": {"commit_interval": 1, "commit_every": 1},
        }))
        .expect("parse config")
    }

    fn plain_fields() -> serde_json::Value {
        json!([
            {"name": "temp", "path": "temp", "ty": "Float"},
            {"name": "note", "path": "note", "ty": "Str", "required": false},
        ])
    }

    fn secret_fields() -> serde_json::Value {
        json!([
            {"name": "temp", "path": "temp", "ty": "Float"},
            {"name": "note", "path": "note", "ty": "Str", "required": false, "encrypt_key": KEY_NAME},
        ])
    }

    fn cipher(budget: u64) -> FieldCipher {
        let key = SecretKey::from_secret(Secret::new(KEY_B64.to_owned())).expect("key");
        FieldCipher::new(key, KEY_NAME.to_owned(), budget)
    }

    fn message(key: Option<&str>, value: Option<&str>) -> LogRecord {
        LogRecord {
            key: Bytes::from(key.unwrap_or_default().to_owned()),
            value: value.map(|value| Bytes::from(value.to_owned())),
        }
    }

    /// One Parse table's flusher over a shared log and store.
    struct Fixture {
        log: Arc<Scripted>,
        source: StreamId,
        output: StreamId,
        store: Shared,
        flusher: Flusher<Shared>,
        binding: ParseBinding,
        config: ParseConfig,
        consumer: ConsumerId,
    }

    async fn fixture_on(
        log: &Arc<Scripted>,
        store: &Shared,
        config: ParseConfig,
        cipher: Option<FieldCipher>,
    ) -> Fixture {
        let source = StreamId::new("plant.line");
        let request = ClaimRequest {
            writer: config.writer(),
            stream: source.as_str().to_owned(),
            partitions: vec![(0, None)],
        };
        let (flusher, _) = Flusher::claim(store.clone(), parse_policy(), request)
            .await
            .expect("claim");
        Fixture {
            consumer: ConsumerId::new(config.writer()),
            flusher: flusher.with_bad_row_limit(NonZeroU32::new(100).expect("limit")),
            log: Arc::clone(log),
            source,
            output: StreamId::new("stream.output.acme"),
            store: store.clone(),
            binding: config.binding(cipher),
            config,
        }
    }

    fn shared_log() -> Arc<Scripted> {
        let log = Arc::new(Scripted::new());
        log.log.create_stream("plant.line");
        log.log.create_stream("stream.output.acme");
        log
    }

    async fn fixture(config: ParseConfig, cipher: Option<FieldCipher>) -> Fixture {
        fixture_on(&shared_log(), &Shared::new(), config, cipher).await
    }

    impl Fixture {
        async fn append(&self, stream: &StreamId, records: &[LogRecord]) {
            for result in self.log.log.append(stream, records).await {
                result.expect("append");
            }
        }

        async fn read_from(&self, stream: &StreamId, count: usize) -> Vec<Record> {
            let records = self
                .log
                .log
                .read(stream, Partition::new(0), ReadFrom::Start)
                .await
                .expect("read");
            records
                .take(count)
                .map(|record| record.expect("record"))
                .collect()
                .await
        }

        /// Flushes source records `from..to` as one tick.
        async fn flush_range(&mut self, from: usize, to: usize) -> Result<(), TaskError> {
            let mut buffer = self.read_from(&self.source, to).await.split_off(from);
            let context = Tick {
                log: &*self.log,
                stream: &self.source,
                consumer: &self.consumer,
                republish: self.config.republish.then_some((&self.output, SHORT_WAIT)),
                org: &self.config.org,
                table: &self.config.table.name,
            };
            flush_buffer(&mut self.flusher, &context, &mut self.binding, &mut buffer).await
        }

        /// Appends `records` after the `already` ones and flushes them as one tick.
        async fn tick(&mut self, already: usize, records: &[LogRecord]) -> Result<(), TaskError> {
            self.append(&self.source, records).await;
            self.flush_range(already, already + records.len()).await
        }

        fn relation(&self) -> ObjectName {
            ObjectName::new(self.config.relation.clone())
        }

        async fn rows(&self) -> Vec<Vec<Value>> {
            self.store.0.lock().await.table_rows(&self.relation())
        }

        async fn committed(&self) -> bool {
            self.store
                .0
                .lock()
                .await
                .fence(&self.config.writer(), self.source.as_str(), 0)
                .is_some_and(|fence| fence.position.is_some())
        }

        /// Every row on the output topic; the read ends when the topic is idle.
        async fn republished(&self) -> Vec<serde_json::Value> {
            let mut records = self
                .log
                .log
                .read(&self.output, Partition::new(0), ReadFrom::Start)
                .await
                .expect("read");
            let mut rows = Vec::new();
            while let Ok(Some(record)) =
                tokio::time::timeout(Duration::from_millis(200), records.next()).await
            {
                let record = record.expect("record");
                rows.push(
                    serde_json::from_slice(record.value.as_ref().expect("value")).expect("row"),
                );
            }
            rows
        }
    }

    // V68
    #[tokio::test]
    async fn written_rows_are_republished_before_commit_and_dead_letters_are_not() {
        let mut fx = fixture(config("Readings", plain_fields(), &[], true), None).await;
        fx.tick(
            0,
            &[
                message(Some("m1"), Some(r#"{"temp":1.5,"note":"a"}"#)),
                message(Some("m1"), Some(r#"{"temp":"bad"}"#)),
                message(Some("m2"), Some(r#"{"temp":2.5}"#)),
            ],
        )
        .await
        .expect("tick");

        assert_eq!(fx.rows().await.len(), 2);
        assert_eq!(fx.store.0.lock().await.letter_count(), 1);
        let rows = fx.republished().await;
        assert_eq!(
            rows.len(),
            2,
            "only the two written rows are on the output topic"
        );
        for row in &rows {
            assert_eq!(row["organization_id"], "acme");
            assert_eq!(row["event_id"], "Readings");
            assert!(row["_record_id"].is_string());
        }
        assert_eq!(rows[0]["temp"], 1.5);
        assert_eq!(rows[1]["k"], "m2");
    }

    // V68
    #[tokio::test]
    async fn a_failed_append_commits_nothing_and_stops_retryable() {
        let mut fx = fixture(config("Readings", plain_fields(), &[], true), None).await;
        fx.log.script(Acks::Unavailable);
        let err = fx
            .tick(0, &[message(None, Some(r#"{"temp":1}"#))])
            .await
            .expect_err("no ack, no commit");
        assert!(err.stops_task());
        assert_eq!(err.retry_hint, RetryHint::Retryable);
        assert!(fx.rows().await.is_empty());
        assert!(!fx.committed().await);
    }

    // V68
    #[tokio::test]
    async fn a_timed_out_append_commits_nothing_and_stops_retryable() {
        let mut fx = fixture(config("Readings", plain_fields(), &[], true), None).await;
        fx.log.script(Acks::NeverAnswers);
        let err = fx
            .tick(0, &[message(None, Some(r#"{"temp":1}"#))])
            .await
            .expect_err("the wait is bounded");
        assert_eq!(err.retry_hint, RetryHint::Retryable);
        assert!(fx.rows().await.is_empty());
        assert!(!fx.committed().await);
    }

    // V68: the export consumer accepts the republished row, and its `_record_id` keys one row.
    #[tokio::test]
    async fn the_same_republished_row_produced_twice_is_written_once_by_the_export_planner() {
        use stair_sink::{Binding, Bindings, Intent, OnTombstone, SchemaPolicy, plan_records};

        let mut fx = fixture(config("Readings", plain_fields(), &[], true), None).await;
        fx.tick(0, &[message(None, Some(r#"{"temp":1.5}"#))])
            .await
            .expect("tick");
        let row = fx.republished().await.remove(0);
        let parsed = super::super::parse::parse_rw_row(
            row.as_object().expect("object"),
            &crate::task::OrgId::new("acme"),
        )
        .expect("the export consumer accepts the row");
        assert_eq!(parsed.tags["_record_id"], row["_record_id"]);

        let bindings = Bindings::new([(
            ObjectName::new("readings"),
            Binding {
                key: Key::RecordId,
                on_tombstone: OnTombstone::DeadLetter,
            },
        )]);
        let at = |offset: u8| stair_bridge::Position {
            partition: 0,
            at: StoredPosition {
                frame: vec![offset],
                instance: vec![1],
                ordinal: vec![offset],
            },
        };
        let produced = |offset: u8| stair_sink::Record {
            at: at(offset),
            timestamp_ms: 0,
            key: None,
            value: None,
            intent: Intent::Row {
                event: Box::new(parsed.clone()),
            },
        };
        let work = plan_records(vec![produced(1), produced(2)], &bindings, &BTreeMap::new());
        let export = Shared::new();
        let mut flusher = Flusher::new(
            export.clone(),
            SchemaPolicy {
                auto_add_columns: true,
                hold_on_breaking: false,
                provisioned: false,
            },
        );
        let written = flusher.write(work.tables).await.expect("export write");
        assert!(written.table_errors.is_empty() && written.plan_errors.is_empty());
        let stored = export
            .0
            .lock()
            .await
            .table_rows(&ObjectName::new("readings"));
        assert_eq!(stored.len(), 1);
    }

    // V67, V73: an encrypted cell is an envelope; the republished row carries it, never the plaintext.
    #[tokio::test]
    async fn an_encrypted_field_is_stored_and_republished_as_an_envelope() {
        let mut fx = fixture(
            config("Readings", secret_fields(), &[], true),
            Some(cipher(10)),
        )
        .await;
        fx.tick(
            0,
            &[
                message(
                    None,
                    Some(&format!(r#"{{"temp":1,"note":"{PLAINTEXT_NOTE}"}}"#)),
                ),
                message(Some("secret-key"), Some(r#"{"temp":"bad"}"#)),
            ],
        )
        .await
        .expect("tick");

        let rows = fx.rows().await;
        let Value::Text(envelope) = &rows[0][1] else {
            panic!("encrypted cell is text");
        };
        assert!(envelope.starts_with("cosmos-enc:1:"));
        let republished = fx.republished().await;
        assert_eq!(republished.len(), 1);
        assert_eq!(republished[0]["note"], json!(envelope));
        assert!(!republished[0].to_string().contains(PLAINTEXT_NOTE));
        let letter_at = StoredPosition::from(&fx.read_from(&fx.source, 2).await[1].position);
        let store = fx.store.0.lock().await;
        let letter = store
            .dead_letter(
                "parse.readings",
                "plant.line",
                0,
                &letter_at,
                Some(&ObjectName::new("readings")),
            )
            .expect("letter");
        assert_eq!((&letter.key, &letter.value), (&None, &None));
    }

    // V67
    #[tokio::test]
    async fn a_spent_budget_stops_the_task_and_commits_nothing() {
        let mut fx = fixture(
            config("Readings", secret_fields(), &[], false),
            Some(cipher(1)),
        )
        .await;
        let err = fx
            .tick(
                0,
                &[
                    message(
                        None,
                        Some(&format!(r#"{{"temp":1,"note":"{PLAINTEXT_NOTE}"}}"#)),
                    ),
                    message(
                        None,
                        Some(&format!(r#"{{"temp":2,"note":"{PLAINTEXT_NOTE}"}}"#)),
                    ),
                ],
            )
            .await
            .expect_err("budget");
        assert!(err.stops_task());
        assert_eq!(err.retry_hint, RetryHint::Retryable);
        assert_eq!(err.message, "parse encrypt: column note");
        assert!(fx.rows().await.is_empty());
        assert!(!fx.committed().await);
    }

    // V69
    #[tokio::test]
    async fn two_parse_tables_on_one_source_stream_commit_without_fencing_each_other() {
        let log = shared_log();
        let store = Shared::new();
        let mut first = fixture_on(
            &log,
            &store,
            config("First", plain_fields(), &[], false),
            None,
        )
        .await;
        let mut second = fixture_on(
            &log,
            &store,
            config("Second", plain_fields(), &[], false),
            None,
        )
        .await;
        for round in 0..3_usize {
            let record = message(None, Some(&format!(r#"{{"temp":{round}}}"#)));
            first.append(&first.source, &[record]).await;
            first.flush_range(round, round + 1).await.expect("first");
            second.flush_range(round, round + 1).await.expect("second");
        }
        assert_eq!(first.rows().await.len(), 3);
        assert_eq!(second.rows().await.len(), 3);
        assert!(first.committed().await && second.committed().await);
    }

    // V69
    #[tokio::test]
    async fn the_first_flush_creates_the_relation_and_an_added_optional_field_adds_a_column() {
        let mut fx = fixture(config("Readings", plain_fields(), &[], false), None).await;
        fx.tick(0, &[message(None, Some(r#"{"temp":1}"#))])
            .await
            .expect("first");
        assert_eq!(fx.store.0.lock().await.ddl_count(), 1, "one create");

        fx.binding.projection.fields.push(ProjectedField {
            column: "unit".into(),
            path: "unit".into(),
            ty: FieldType::Str,
            required: false,
            encrypted: false,
        });
        fx.tick(1, &[message(None, Some(r#"{"temp":2,"unit":"C"}"#))])
            .await
            .expect("add");
        assert_eq!(fx.store.0.lock().await.ddl_count(), 2, "one added column");
    }

    // V67: the limit is the configured one, and a run past it stops PERMANENT.
    #[tokio::test]
    async fn the_pump_applies_the_configured_bad_row_limit_and_stops_permanent_past_it() {
        let log = Scripted::new();
        let source = log.log.create_stream("plant.line");
        let bad: Vec<LogRecord> = (0..5).map(|_| message(None, Some("not json"))).collect();
        for result in log.log.append(&source, &bad).await {
            result.expect("append");
        }
        let store = Shared::new();
        let task = ParseTask {
            stream: source.clone(),
            partitions: vec![Partition::new(0)],
            config: config("Readings", plain_fields(), &[], false),
        };
        let err = tokio::time::timeout(
            Duration::from_secs(10),
            pump(
                &log,
                store.clone(),
                task,
                None,
                NonZeroU32::new(2).expect("two"),
                ServingSignal::detached(),
                CancellationToken::new(),
            ),
        )
        .await
        .expect("the limit stops the pump")
        .expect_err("past the limit");
        assert!(err.stops_task());
        assert_eq!(err.retry_hint, RetryHint::Permanent);
        assert_eq!(err.message, "bad-row limit");
        let fence = store
            .0
            .lock()
            .await
            .fence("parse.readings", source.as_str(), 0);
        assert!(fence.is_some(), "the progress writer is parse.{{table}}");
    }

    #[tokio::test]
    async fn serving_parse_after_readers() {
        let log = Scripted::new();
        let source = log.log.create_stream("plant.line");
        let rows: Vec<LogRecord> = (0..3)
            .map(|_| message(None, Some(r#"{"temp":1}"#)))
            .collect();
        for result in log.log.append(&source, &rows).await {
            result.expect("append");
        }
        let task = || ParseTask {
            stream: source.clone(),
            partitions: vec![Partition::new(0)],
            config: config("Readings", plain_fields(), &[], false),
        };
        let (signal, mut heard) = ServingSignal::listening();
        let cancel = CancellationToken::new();
        let run = pump(
            &log,
            Shared::new(),
            task(),
            None,
            NonZeroU32::new(5).expect("five"),
            signal,
            cancel.clone(),
        );
        let watch = async {
            let event = tokio::time::timeout(Duration::from_secs(5), heard.recv()).await;
            cancel.cancel();
            event
        };
        let (result, event) = tokio::join!(run, watch);
        assert!(matches!(
            event,
            Ok(Some(crate::task::TaskEvent::Serving { .. }))
        ));
        result.expect("clean stop");

        let store = Shared::new();
        store.0.lock().await.block_partition(0);
        let (signal, mut heard) = ServingSignal::listening();
        let err = pump(
            &log,
            store,
            task(),
            None,
            NonZeroU32::new(5).expect("five"),
            signal,
            CancellationToken::new(),
        )
        .await
        .expect_err("the claim fails");
        assert!(err.stops_task());
        assert!(heard.try_recv().is_err(), "no signal on a failed claim");
    }

    #[test]
    fn more_than_one_encrypt_key_or_a_bad_key_name_is_a_spec_error() {
        let two = json!([
            {"name": "a", "path": "a", "ty": "Str", "encrypt_key": "acme.one"},
            {"name": "b", "path": "b", "ty": "Str", "encrypt_key": "acme.two"},
        ]);
        assert!(config("T", two, &[], false).encrypt_key().is_err());
        let bad = json!([{"name": "a", "path": "a", "ty": "Str", "encrypt_key": "../etc"}]);
        assert!(config("T", bad, &[], false).encrypt_key().is_err());
        let same = json!([
            {"name": "a", "path": "a", "ty": "Str", "encrypt_key": "acme.one"},
            {"name": "b", "path": "b", "ty": "Str", "encrypt_key": "acme.one"},
        ]);
        let name = config("T", same, &[], false)
            .encrypt_key()
            .expect("one key");
        assert_eq!(name.expect("named").as_str(), "acme.one");
    }

    #[test]
    fn the_progress_writer_is_per_table_and_upsert_constraints_pick_the_key() {
        let upsert = config("Readings", plain_fields(), &["k"], false);
        assert_eq!(upsert.writer(), "parse.readings");
        assert!(matches!(upsert.binding(None).key, Key::Columns(_)));
        let insert_once = config("Readings", plain_fields(), &[], false).binding(None);
        assert!(matches!(insert_once.key, Key::RecordId));
        assert_eq!(insert_once.org, "acme");
    }
}
