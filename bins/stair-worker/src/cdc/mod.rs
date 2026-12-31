// SPDX-License-Identifier: Apache-2.0
//! The CDC relay (P12.38): one task per org database. It reads `pgoutput` from the org's slot,
//! turns each committed change into a U-1 record on the table's CDC stream, records its progress
//! and only then acks the slot (CDC-L1). The relay never reads the catalog: everything comes from
//! [`CdcConfig`].

mod append;
mod buffer;
mod copy;
mod health;
mod map;
mod progress;
mod stop;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use stair_bridge::cdc::{
    CdcMeta, ChangeStream, CopyDone, DirectEndpoint, Message, Progress, RebuildRequest,
    RelationMsg, ReplicationSession, SlotHealth, SourcePoint, SystemId, TableProgress,
};
use stair_bridge::{PgConfig, Secret, SecretError, SecretRef, SecretSource, is_plain_identifier};
use stair_codec::{ColumnId, LakeLayout, PositionClass, SourcePosition, StreamKind, TableId};
use stair_control::CredentialClient;
use stair_log::{LogAppend, LogRead, Position, ReadFrom, StreamId};
use tokio_util::sync::CancellationToken;

use self::append::share;
use self::buffer::TxBuffer;
use self::copy::copy_table;
use self::health::{SlotVerdict, check_slot, wal_at_risk};
use self::map::{Change, Shape, match_revision, pg_to_unix_us, to_record};
use self::progress::{Restart, tail_source};
use self::stop::{CdcStop, MISMATCH_REASON, RebuildReason};
use crate::config::ConfigError;
use crate::sink::lake::{OrgDbEndpoint, SharedLogs};
use crate::sink::{OrgRoleError, resolve_org_role, secret_name};
use crate::task::{
    BuiltTask, CompletionPolicy, InstanceDesc, RetryHint, ServingSignal, SpecBytes, SpecError,
    StopReason, StopReport, Task, TaskContext, TaskError, TaskFactory,
};

const SHARE_MAX_ENV: &str = "STAIR_CDC_SHARE_MAX_BYTES";
const WAL_RISK_ENV: &str = "STAIR_CDC_WAL_RISK_BYTES";
const TXN_MAX_ENV: &str = "STAIR_CDC_TXN_MAX_BYTES";
const BUFFER_ENV: &str = "STAIR_CDC_BUFFER_BYTES";
const SPILL_DIR_ENV: &str = "STAIR_CDC_SPILL_DIR";
const DIRECT_HOST_ENV: &str = "STAIR_ORG_PG_DIRECT_HOST";
const DIRECT_PORT_ENV: &str = "STAIR_ORG_PG_DIRECT_PORT";
const DEFAULT_SHARE_MAX: u64 = 8 * 1024 * 1024;
const DEFAULT_WAL_RISK: u64 = 1024 * 1024 * 1024;
/// The streaming loop reads slot health at most this often for the WAL-risk alarm (D-CDC13).
const WAL_RISK_EVERY: Duration = Duration::from_secs(60);
const DEFAULT_BUFFER: u64 = 64 * 1024 * 1024;
/// PgLog's append deadline (`stair-bridge` `pglog::APPEND_DEADLINE`, LT-L4): after it, no
/// append of a replaced relay can still land.
const APPEND_DEADLINE: Duration = Duration::from_secs(10);
/// First server version whose slots can fail over (D-CDC12).
const FAILOVER_VERSION: i64 = 170_000;

/// What the controller writes for the org's one `Cdc` task (program § 1.3).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CdcConfig {
    /// The org the relay serves.
    pub org: String,
    /// The org database.
    pub database: String,
    /// The relay role (D-RW13).
    pub role: String,
    /// Only a named secret is accepted.
    pub password: SecretRef,
    /// The org's one logical replication slot.
    pub slot: String,
    /// The org's two explicit publications (CDC-L5, D-CDC15).
    pub publications: Publications,
    /// Bumped by the controller on every slot rebuild (§ 4.4).
    pub slot_epoch: u32,
    /// Every Operational table of the org, at its current generation.
    pub tables: Vec<CdcTable>,
}

/// The two publications one slot streams: keyed tables in `main`, keyless ones in `insert`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publications {
    /// Every change kind, for keyed tables.
    pub main: String,
    /// Inserts and truncates only, for keyless tables (CDC-L6).
    pub insert: String,
}

/// One Operational table and its CDC generation.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CdcTable {
    /// The table's `table_id`.
    pub table_id: TableId,
    /// The Postgres relation.
    pub relation: CdcRelation,
    /// Postgres column name of each catalog column, live or dropped. A layout names no column.
    pub columns: Vec<CdcColumn>,
    /// Every live revision, ascending (PD7). Every layout is on a `Cdc` stream.
    pub layouts: Vec<LakeLayout>,
    /// The generation this binding writes (D-CDC5).
    pub generation: u32,
    /// The generation's CDC log stream.
    pub stream: String,
    /// Whether the generation needs a table copy.
    pub copy: CopyState,
}

/// Same shape as the catalog's `SpecRelation`; the worker does not depend on the catalog.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CdcRelation {
    /// Schema name.
    pub schema: String,
    /// Table name.
    pub table: String,
}

/// A table's column: the catalog id and the Postgres name.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CdcColumn {
    /// The catalog column id the layout uses.
    pub id: ColumnId,
    /// The Postgres column name.
    pub name: String,
}

/// Whether a table generation needs a copy before streaming.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum CopyState {
    /// The generation started empty and needs no copy.
    Done,
    /// The relay copies the table before it streams.
    Pending,
}

/// Limits read once at task build (D-CDC13).
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub share_max: u64,
    /// `safe_wal_size` below this many bytes raises the early WAL-risk alarm.
    pub wal_risk_bytes: u64,
    pub txn_max: Option<u64>,
    pub buffer_bytes: u64,
    pub spill_dir: PathBuf,
    pub direct_host: Option<String>,
    pub direct_port: Option<u16>,
}

impl Settings {
    pub(crate) fn from_lookup(
        lookup: impl Fn(&'static str) -> Result<Option<String>, ConfigError>,
    ) -> Result<Self, String> {
        let number = |key: &'static str| -> Result<Option<u64>, String> {
            lookup(key)
                .map_err(|err| err.to_string())?
                .map(|raw| {
                    raw.trim()
                        .parse()
                        .map_err(|_| format!("{key} is not a number"))
                })
                .transpose()
        };
        let direct_port = number(DIRECT_PORT_ENV)?
            .map(|port| u16::try_from(port).map_err(|_| format!("{DIRECT_PORT_ENV} is not a port")))
            .transpose()?;
        Ok(Self {
            share_max: number(SHARE_MAX_ENV)?.unwrap_or(DEFAULT_SHARE_MAX),
            wal_risk_bytes: number(WAL_RISK_ENV)?.unwrap_or(DEFAULT_WAL_RISK),
            txn_max: number(TXN_MAX_ENV)?,
            buffer_bytes: number(BUFFER_ENV)?.unwrap_or(DEFAULT_BUFFER),
            spill_dir: lookup(SPILL_DIR_ENV)
                .map_err(|err| err.to_string())?
                .map_or_else(std::env::temp_dir, PathBuf::from),
            direct_host: lookup(DIRECT_HOST_ENV).map_err(|err| err.to_string())?,
            direct_port,
        })
    }

    /// The direct endpoint: the override, else the org endpoint, which is direct on local
    /// Postgres (the relay never uses a pooler).
    pub(crate) fn direct(&self, org: &OrgDbEndpoint) -> DirectEndpoint {
        DirectEndpoint {
            host: self.direct_host.clone().unwrap_or_else(|| org.host.clone()),
            port: self.direct_port.unwrap_or(org.port),
            ssl_mode: org.ssl_mode,
        }
    }
}

/// Everything a running relay shares.
pub(crate) struct Env<L> {
    pub cfg: CdcConfig,
    pub settings: Settings,
    pub endpoint: DirectEndpoint,
    pub log: Arc<L>,
    pub secrets: SecretSource,
    pub credentials: CredentialClient,
    pub serving: ServingSignal,
}

impl<L> Env<L> {
    pub(crate) async fn password(&self) -> Result<Secret<String>, CdcStop> {
        password(&self.cfg, &self.credentials, &self.secrets).await
    }
}

/// A controller that does not answer, or a secret file that has not landed yet in the apply's
/// provisioning (after the `Cdc` spec), is a start-order race, so it retries; any other failure
/// is a fault.
async fn password(
    cfg: &CdcConfig,
    credentials: &CredentialClient,
    secrets: &SecretSource,
) -> Result<Secret<String>, CdcStop> {
    resolve_org_role(&cfg.password, credentials, secrets)
        .await
        .map_err(|err| match err {
            OrgRoleError::Fetch(_) | OrgRoleError::Secret(SecretError::NotFound { .. }) => {
                CdcStop::Retryable(err.to_string())
            }
            _ => CdcStop::fault(err.to_string()),
        })
}

/// The org database as the relay role sees it, through the direct endpoint.
async fn relay_pg(
    cfg: &CdcConfig,
    endpoint: &DirectEndpoint,
    credentials: &CredentialClient,
    secrets: &SecretSource,
) -> Result<PgConfig, CdcStop> {
    let mut pg = PgConfig::new(
        endpoint.host.as_str(),
        endpoint.port,
        cfg.role.as_str(),
        password(cfg, credentials, secrets).await?,
        cfg.database.as_str(),
    );
    pg.ssl_mode = endpoint.ssl_mode;
    Ok(pg)
}

pub(crate) fn point(source: SourcePosition) -> SourcePoint {
    SourcePoint {
        lsn: source.lsn,
        class: match source.class {
            PositionClass::Copy => 0,
            PositionClass::Change => 1,
        },
        ordinal: source.ordinal,
    }
}

/// The org row of a record, before its table rows.
pub(crate) struct Header {
    slot_epoch: u32,
    slot: String,
    system: SystemId,
    processed_through: u64,
}

impl Header {
    pub(crate) fn with_tables(self, tables: Vec<TableProgress>) -> Progress {
        Progress {
            slot_epoch: self.slot_epoch,
            slot: self.slot,
            system: self.system,
            processed_through: self.processed_through,
            tables,
        }
    }
}

/// One table's running state.
pub(crate) struct TableRun {
    pub table: CdcTable,
    pub stream: StreamId,
    rel_oid: Option<u32>,
    boundary: Vec<u8>,
    last_source: Option<SourcePoint>,
    copy: Option<CopyDone>,
}

impl TableRun {
    fn new(table: &CdcTable, row: Option<&TableProgress>) -> Self {
        Self {
            table: table.clone(),
            stream: StreamId::new(table.stream.clone()),
            rel_oid: row.map(|r| r.relation_oid).filter(|oid| *oid != 0),
            boundary: row.map(|r| r.boundary.clone()).unwrap_or_default(),
            last_source: row.and_then(|r| r.last_source),
            copy: row.and_then(|r| r.copy),
        }
    }

    /// The table's progress row. `copy` is `None` for a change commit, which keeps the stored copy.
    pub(crate) fn row(&self, copy: Option<CopyDone>) -> TableProgress {
        TableProgress {
            table_id: self.table.table_id.0,
            generation: self.table.generation,
            relation_oid: self.rel_oid.unwrap_or(0),
            boundary: self.boundary.clone(),
            last_source: self.last_source,
            copy,
        }
    }

    fn read_from(&self) -> Result<ReadFrom, CdcStop> {
        if self.boundary.is_empty() {
            return Ok(ReadFrom::Start);
        }
        Position::from_bytes(&self.boundary)
            .map(ReadFrom::At)
            .map_err(|_| CdcStop::fault("stored boundary does not parse"))
    }

    fn newest(&self) -> Result<&LakeLayout, CdcStop> {
        self.table
            .layouts
            .last()
            .ok_or_else(|| CdcStop::fault("table has no layout"))
    }
}

/// A transaction between `Begin` and `Commit`.
struct Tx {
    lsn: u64,
    commit_us: i64,
    ordinals: Vec<u64>,
    last: Vec<Option<SourcePosition>>,
}

struct Bound {
    table: usize,
    shape: Shape,
}

/// One table's records of a committed transaction.
pub(crate) struct TableBatch {
    table: usize,
    recs: Vec<stair_log::LogRecord>,
    last: SourcePosition,
}

/// A transaction ready to append, record and ack.
pub(crate) struct Commit {
    end_lsn: u64,
    /// The source commit time, the start of the CDC lag (P13.9 ticket 7).
    commit_us: i64,
    batches: Vec<TableBatch>,
}

pub(crate) enum Step {
    Nothing,
    Commit(Commit),
    /// Nothing in flight: the processed-through LSN may move to this WAL end.
    Idle(u64),
}

/// The relay's state machine. It does no I/O: [`Core::on_message`] turns a message into a [`Step`]
/// and the driver appends, records and acks (CDC-L1).
pub(crate) struct Core {
    cfg: CdcConfig,
    system: SystemId,
    pub(crate) runs: Vec<TableRun>,
    bound: BTreeMap<u32, Bound>,
    restart: Restart,
    buffer: TxBuffer,
    txn_max: Option<u64>,
    tx: Option<Tx>,
    pub(crate) processed_through: u64,
}

impl Core {
    fn new(
        cfg: CdcConfig,
        system: SystemId,
        runs: Vec<TableRun>,
        restart: Restart,
        settings: &Settings,
    ) -> Self {
        let processed_through = restart.processed_through;
        Self {
            cfg,
            system,
            runs,
            bound: BTreeMap::new(),
            restart,
            buffer: TxBuffer::new(settings.buffer_bytes, &settings.spill_dir),
            txn_max: settings.txn_max,
            tx: None,
            processed_through,
        }
    }

    pub(crate) fn header(&self, processed_through: u64) -> Header {
        Header {
            slot_epoch: self.cfg.slot_epoch,
            slot: self.cfg.slot.clone(),
            system: self.system,
            processed_through,
        }
    }

    fn bind(&mut self, rel: RelationMsg) -> Result<(), CdcStop> {
        let Some(index) = self
            .cfg
            .tables
            .iter()
            .position(|t| t.relation.schema == rel.schema && t.relation.table == rel.name)
        else {
            return Err(CdcStop::Retryable(
                "a published relation is not in the binding".into(),
            ));
        };
        let table = &self.runs[index].table;
        let revision = match_revision(table, self.runs[index].rel_oid, &rel)?;
        let shape = Shape::of_relation(table, revision, &rel).ok_or_else(|| CdcStop::Mismatch {
            table: table.table_id,
            relation: rel.clone(),
        })?;
        self.runs[index].rel_oid = Some(rel.oid);
        self.bound.insert(
            rel.oid,
            Bound {
                table: index,
                shape,
            },
        );
        Ok(())
    }

    fn change(&mut self, rel: u32, change: Change) -> Result<(), CdcStop> {
        let tx = self
            .tx
            .as_mut()
            .ok_or_else(|| CdcStop::fault("change outside a transaction"))?;
        let bound = self
            .bound
            .get(&rel)
            .ok_or_else(|| CdcStop::fault("change before its relation"))?;
        let run = &self.runs[bound.table];
        // D-CDC6 step 5: the copy already holds every commit up to `C_t`.
        if run.copy.is_some_and(|copy| copy.lsn >= tx.lsn) {
            return Ok(());
        }
        let ordinal = tx.ordinals[bound.table];
        let source = SourcePosition {
            lsn: tx.lsn,
            class: PositionClass::Change,
            ordinal,
        };
        let records = to_record(&bound.shape, change, source, tx.commit_us)?;
        tx.ordinals[bound.table] += records.len() as u64;
        for (n, rec) in records.into_iter().enumerate() {
            let at = SourcePosition {
                ordinal: ordinal + n as u64,
                ..source
            };
            if self.restart.skip_record(run.table.table_id, at) {
                continue;
            }
            self.buffer
                .push(run.table.table_id, rec)
                .map_err(|_| CdcStop::Retryable("transaction buffer failed".into()))?;
            tx.last[bound.table] = Some(at);
        }
        Ok(())
    }

    /// Tables whose truncate the copy does not already cover (D-CDC6).
    fn truncate(&mut self, rels: &[u32]) -> Result<(), CdcStop> {
        let tx = self
            .tx
            .as_ref()
            .ok_or_else(|| CdcStop::fault("truncate outside a transaction"))?;
        let mut tables = Vec::new();
        for rel in rels {
            let bound = self
                .bound
                .get(rel)
                .ok_or_else(|| CdcStop::fault("truncate before its relation"))?;
            let run = &self.runs[bound.table];
            if !run.copy.is_some_and(|copy| copy.lsn >= tx.lsn) {
                tables.push(run.table.table_id);
            }
        }
        if tables.is_empty() {
            return Ok(());
        }
        Err(CdcStop::Rebuild {
            reason: RebuildReason::Truncate,
            tables,
        })
    }

    fn commit(&mut self, end_lsn: u64) -> Result<Step, CdcStop> {
        let tx = self
            .tx
            .take()
            .ok_or_else(|| CdcStop::fault("commit outside a transaction"))?;
        if self.restart.skip_tx(end_lsn) {
            self.buffer.discard();
            return Ok(Step::Nothing);
        }
        if self.txn_max.is_some_and(|max| self.buffer.bytes() > max) {
            let tables = tx
                .last
                .iter()
                .enumerate()
                .filter(|(_, last)| last.is_some())
                .map(|(index, _)| self.runs[index].table.table_id)
                .collect();
            self.buffer.discard();
            return Err(CdcStop::Rebuild {
                reason: RebuildReason::TransactionTooLarge,
                tables,
            });
        }
        let drained = self
            .buffer
            .drain()
            .map_err(|_| CdcStop::Retryable("transaction buffer failed".into()))?;
        let mut batches = Vec::new();
        for (id, recs) in drained {
            let Some(table) = self.runs.iter().position(|r| r.table.table_id == id) else {
                return Err(CdcStop::fault("buffered records of an unknown table"));
            };
            let Some(last) = tx.last[table] else {
                continue;
            };
            batches.push(TableBatch { table, recs, last });
        }
        Ok(Step::Commit(Commit {
            end_lsn,
            commit_us: tx.commit_us,
            batches,
        }))
    }

    pub(crate) fn on_message(&mut self, message: Message) -> Result<Step, CdcStop> {
        match message {
            Message::Begin {
                final_lsn,
                commit_us,
                ..
            } => {
                if self.tx.is_some() {
                    return Err(CdcStop::fault("begin inside a transaction"));
                }
                self.tx = Some(Tx {
                    lsn: final_lsn,
                    commit_us: pg_to_unix_us(commit_us),
                    ordinals: vec![0; self.runs.len()],
                    last: vec![None; self.runs.len()],
                });
            }
            Message::Relation(rel) => self.bind(rel)?,
            Message::Insert { rel, new } => self.change(rel, Change::Insert(new))?,
            Message::Update { rel, old, new } => self.change(rel, Change::Update { old, new })?,
            Message::Delete { rel, old } => self.change(rel, Change::Delete(old))?,
            Message::Truncate { rels } => self.truncate(&rels)?,
            Message::Commit { end_lsn, .. } => return self.commit(end_lsn),
            Message::Keepalive { wal_end } => {
                if self.tx.is_none() && wal_end > self.processed_through {
                    return Ok(Step::Idle(wal_end));
                }
            }
        }
        Ok(Step::Nothing)
    }
}

/// Drops a leftover slot of this name, and tells whether the server can fail slots over.
async fn prepare_first_start(pg: &PgConfig, slot: &str) -> Result<bool, CdcStop> {
    if !is_plain_identifier(slot) {
        return Err(CdcStop::fault("slot name"));
    }
    let io = |err: stair_bridge::WriteError| match err.retry_hint() {
        stair_bridge::RetryHint::Retryable => CdcStop::Retryable("org database".into()),
        stair_bridge::RetryHint::Permanent => CdcStop::fault("org database refused"),
    };
    let mut session = pg.connect_provisioned().await.map_err(io)?;
    session
        .execute(&format!(
            "SELECT pg_catalog.pg_drop_replication_slot(slot_name) \
             FROM pg_catalog.pg_replication_slots WHERE slot_name = '{slot}'"
        ))
        .await
        .map_err(io)?;
    let version = session
        .query_i64("SELECT current_setting('server_version_num')::int8")
        .await
        .map_err(io)?;
    Ok(version >= FAILOVER_VERSION)
}

/// Section 4.1 and 4.2: start, copy, then stream until a stop.
async fn relay<L: LogAppend + LogRead>(env: &Env<L>, meta: &mut CdcMeta) -> Result<(), CdcStop> {
    let cfg = &env.cfg;
    let pg = relay_pg(cfg, &env.endpoint, &env.credentials, &env.secrets).await?;
    meta.end_other_sessions(&cfg.slot).await?;
    tokio::time::sleep(APPEND_DEADLINE).await;

    let row = meta.progress().await?;
    let mut session = ReplicationSession::connect(
        &env.endpoint,
        &cfg.role,
        &env.password().await?,
        &cfg.database,
    )
    .await?;
    let system = session.identify_system().await?;
    let health = meta.slot_health(&cfg.slot).await?;
    warn_if_wal_at_risk(cfg, health.as_ref(), env.settings.wal_risk_bytes);
    let verdict = check_slot(cfg, row.as_ref(), health.as_ref(), &system);
    let first_start = verdict == SlotVerdict::FirstStart;
    let (rows, from) = match verdict {
        SlotVerdict::FirstStart => {
            let failover = prepare_first_start(&pg, &cfg.slot).await?;
            let created = session.create_slot(&cfg.slot, false, failover).await?;
            let first = Header {
                slot_epoch: cfg.slot_epoch,
                slot: cfg.slot.clone(),
                system,
                processed_through: created.consistent_lsn,
            };
            meta.record(&first.with_tables(Vec::new())).await?;
            (Vec::new(), created.consistent_lsn)
        }
        SlotVerdict::Stream { from } => (row.map(|r| r.tables).unwrap_or_default(), from),
        SlotVerdict::Rebuild(reason) => {
            return Err(CdcStop::Rebuild {
                reason,
                tables: Vec::new(),
            });
        }
        SlotVerdict::Stale => return Err(CdcStop::Retryable("the binding is stale".into())),
    };

    let mut runs: Vec<TableRun> = cfg
        .tables
        .iter()
        .map(|t| {
            let row = rows
                .iter()
                .find(|r| r.table_id == t.table_id.0 && r.generation == t.generation);
            TableRun::new(t, row)
        })
        .collect();
    let mut tails = BTreeMap::new();
    let mut partial = Vec::new();
    for run in &mut runs {
        let tail = tail_source(&*env.log, &run.stream, run.newest()?, run.read_from()?).await?;
        // Rows committed before the slot existed reach neither the stream nor a `Done` generation
        // that started empty, so the first slot copies every table whose stream is still empty.
        if first_start && tail.is_none() {
            run.table.copy = CopyState::Pending;
        }
        // A pending copy that left records behind crashed mid-copy (D-CDC6).
        if run.table.copy == CopyState::Pending && run.copy.is_none() && tail.is_some() {
            partial.push(run.table.table_id);
        }
        tails.insert(run.table.table_id.0, tail);
    }
    if !partial.is_empty() {
        return Err(CdcStop::Rebuild {
            reason: RebuildReason::CopyFailed,
            tables: partial,
        });
    }

    let restart = Restart {
        processed_through: from,
        tails,
    };
    for run in &mut runs {
        if run.table.copy == CopyState::Pending && run.copy.is_none() {
            let header = Header {
                slot_epoch: cfg.slot_epoch,
                slot: cfg.slot.clone(),
                system,
                processed_through: from,
            };
            copy_table(env, meta, header, run).await?;
        }
    }

    let mut core = Core::new(cfg.clone(), system, runs, restart, &env.settings);
    let publications = [
        cfg.publications.main.as_str(),
        cfg.publications.insert.as_str(),
    ];
    let mut stream = session.start(&cfg.slot, &publications, from).await?;
    env.serving.notify();
    let mut first = true;
    let mut last_risk_read = tokio::time::Instant::now();
    loop {
        let message = stream.next().await?;
        if first {
            first = false;
            recheck_slot(cfg, meta, &system, env.settings.wal_risk_bytes).await?;
        }
        let step = core.on_message(message)?;
        let recorded = !matches!(step, Step::Nothing);
        match step {
            Step::Nothing => {}
            Step::Idle(wal_end) => {
                meta.record(&core.header(wal_end).with_tables(Vec::new()))
                    .await?;
                stream.ack(wal_end).await?;
                core.processed_through = wal_end;
            }
            Step::Commit(commit) => finish(env, meta, &mut core, &mut stream, commit).await?,
        }
        if recorded && last_risk_read.elapsed() >= WAL_RISK_EVERY {
            last_risk_read = tokio::time::Instant::now();
            let health = meta.slot_health(&cfg.slot).await?;
            warn_if_wal_at_risk(cfg, health.as_ref(), env.settings.wal_risk_bytes);
        }
    }
}

/// The early WAL-risk alarm (D-CDC13). It never stops the relay or changes the CDC-L2 verdict.
fn warn_if_wal_at_risk(cfg: &CdcConfig, health: Option<&SlotHealth>, threshold: u64) {
    if let Some(health) = health
        && wal_at_risk(health, threshold)
    {
        crate::metrics::cdc_wal_at_risk();
        tracing::warn!(
            event = "cdc.wal_at_risk",
            slot = %cfg.slot,
            wal_status = %health.wal_status,
            safe_wal_size = ?health.safe_wal_size,
            "slot is close to losing WAL"
        );
    }
}

/// CDC-L2, after the first message: the slot is still the one the progress record describes.
async fn recheck_slot(
    cfg: &CdcConfig,
    meta: &mut CdcMeta,
    system: &SystemId,
    wal_risk_bytes: u64,
) -> Result<(), CdcStop> {
    let row = meta.progress().await?;
    let health = meta.slot_health(&cfg.slot).await?;
    warn_if_wal_at_risk(cfg, health.as_ref(), wal_risk_bytes);
    match check_slot(cfg, row.as_ref(), health.as_ref(), system) {
        SlotVerdict::Stream { .. } => Ok(()),
        SlotVerdict::Rebuild(reason) => Err(CdcStop::Rebuild {
            reason,
            tables: Vec::new(),
        }),
        SlotVerdict::FirstStart | SlotVerdict::Stale => Err(CdcStop::Retryable(
            "the progress record changed under the relay".into(),
        )),
    }
}

/// Append each table's share, then record, then ack: never in another order (CDC-L1).
async fn finish<L: LogAppend>(
    env: &Env<L>,
    meta: &mut CdcMeta,
    core: &mut Core,
    stream: &mut ChangeStream,
    commit: Commit,
) -> Result<(), CdcStop> {
    let mut rows = Vec::with_capacity(commit.batches.len());
    let records = commit.batches.iter().map(|batch| batch.recs.len()).sum();
    for batch in commit.batches {
        let run = &mut core.runs[batch.table];
        let boundary = share(&*env.log, &run.stream, batch.recs, env.settings.share_max).await?;
        run.boundary = boundary.to_bytes().to_vec();
        run.last_source = Some(point(batch.last));
        rows.push(run.row(None));
    }
    meta.record(&core.header(commit.end_lsn).with_tables(rows))
        .await?;
    stream.ack(commit.end_lsn).await?;
    core.processed_through = commit.end_lsn;
    crate::metrics::cdc_acked(records, commit.commit_us);
    Ok(())
}

/// Writes the request row first (PD8), then returns the task error.
async fn settle(stop: CdcStop, meta: &mut CdcMeta) -> TaskError {
    let request = match &stop {
        CdcStop::Rebuild { reason, tables } => Some(RebuildRequest {
            reason: reason.as_str().to_owned(),
            tables: tables.iter().map(|t| t.0).collect(),
            detail: match reason {
                RebuildReason::CopyFailed => meta.copy_error(),
                _ => None,
            },
        }),
        CdcStop::Mismatch { table, .. } => Some(RebuildRequest {
            reason: MISMATCH_REASON.to_owned(),
            tables: vec![table.0],
            detail: None,
        }),
        CdcStop::Retryable(_) | CdcStop::Fault(_) => None,
    };
    if let Some(request) = request
        && let Err(err) = meta.request_rebuild(&request).await
    {
        return CdcStop::from(err).into_task_error();
    }
    stop.into_task_error()
}

#[derive(Deserialize)]
struct CdcEnvelope {
    #[serde(rename = "Cdc")]
    _cdc: CdcSpecWire,
}

#[derive(Deserialize)]
struct CdcSpecWire {
    #[serde(rename = "org")]
    _org: String,
}

/// Builds the org's relay task. Decode is apply-time; the log comes from wiring.
pub(crate) struct CdcFactory<R> {
    secrets: SecretSource,
    credentials: CredentialClient,
    endpoint: OrgDbEndpoint,
    logs: Arc<SharedLogs<R>>,
}

impl<R> CdcFactory<R> {
    pub(crate) fn open(
        secrets: SecretSource,
        credentials: CredentialClient,
        endpoint: OrgDbEndpoint,
        logs: Arc<SharedLogs<R>>,
    ) -> Self {
        Self {
            secrets,
            credentials,
            endpoint,
            logs,
        }
    }
}

impl<R: LogAppend + LogRead + Send + Sync + 'static> TaskFactory for CdcFactory<R> {
    fn build(&self, spec: &SpecBytes, inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        serde_json::from_slice::<CdcEnvelope>(spec)
            .map_err(|e| SpecError::new(format!("malformed spec blob: {e}")))?;
        let config: CdcConfig = serde_json::from_slice(&inst.config_blob)
            .map_err(|e| SpecError::new(format!("malformed config blob: {e}")))?;
        if config.tables.iter().any(|t| {
            t.layouts.is_empty() || t.layouts.iter().any(|l| l.stream() != StreamKind::Cdc)
        }) {
            return Err(SpecError::new("a cdc table needs cdc layouts"));
        }
        let settings =
            Settings::from_lookup(crate::config::env_optional).map_err(SpecError::new)?;
        Ok(BuiltTask {
            cancel_grace: crate::config::DEFAULT_CANCEL_GRACE,
            completion: CompletionPolicy::RunsUntilCancelled,
            task: Box::new(LiveCdc {
                secrets: self.secrets.clone(),
                credentials: self.credentials.clone(),
                endpoint: self.endpoint.clone(),
                logs: Arc::clone(&self.logs),
                settings,
                config: Some(config),
            }),
        })
    }
}

struct LiveCdc<R> {
    secrets: SecretSource,
    credentials: CredentialClient,
    endpoint: OrgDbEndpoint,
    logs: Arc<SharedLogs<R>>,
    settings: Settings,
    config: Option<CdcConfig>,
}

/// Runs the relay until `cancel` or a stop, with the limits of the worker environment. A stop
/// that needs the controller writes its request row first.
///
/// # Errors
///
/// A [`TaskError`]: `Retryable` for a transient failure, `Permanent` for a rebuild request, a
/// mismatch or a fault.
pub async fn run_cdc<L: LogAppend + LogRead>(
    log: Arc<L>,
    config: CdcConfig,
    endpoint: &OrgDbEndpoint,
    credentials: &CredentialClient,
    secrets: &SecretSource,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    let settings = Settings::from_lookup(crate::config::env_optional)
        .map_err(|message| TaskError::stop(message, RetryHint::Permanent))?;
    run_with(
        log,
        config,
        settings,
        endpoint,
        credentials,
        secrets,
        ServingSignal::detached(),
        cancel,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_with<L: LogAppend + LogRead>(
    log: Arc<L>,
    cfg: CdcConfig,
    settings: Settings,
    endpoint: &OrgDbEndpoint,
    credentials: &CredentialClient,
    secrets: &SecretSource,
    serving: ServingSignal,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    let env = Env {
        endpoint: settings.direct(endpoint),
        cfg,
        settings,
        log,
        secrets: secrets.clone(),
        credentials: credentials.clone(),
        serving,
    };
    let pg = relay_pg(&env.cfg, &env.endpoint, &env.credentials, &env.secrets)
        .await
        .map_err(CdcStop::into_task_error)?;
    let mut meta = CdcMeta::connect(&pg)
        .await
        .map_err(|err| CdcStop::from(err).into_task_error())?;
    let outcome = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(()),
        outcome = relay(&env, &mut meta) => outcome,
    };
    match outcome {
        Ok(()) => Ok(()),
        Err(stop) => Err(settle(stop, &mut meta).await),
    }
}

#[async_trait]
impl<R: LogAppend + LogRead + Send + Sync + 'static> Task for LiveCdc<R> {
    async fn start(&mut self, _ctx: &TaskContext) -> Result<(), TaskError> {
        Ok(())
    }

    async fn run(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        let cfg = self
            .config
            .take()
            .ok_or_else(|| TaskError::new("cdc task already ran"))?;
        let direct = self.settings.direct(&self.endpoint);
        let pg = relay_pg(&cfg, &direct, &self.credentials, &self.secrets)
            .await
            .map_err(CdcStop::into_task_error)?;
        let secret = secret_name(&cfg.password).to_owned();
        let log = self.logs.connect(pg.clone(), &secret).await?;
        let result = run_with(
            Arc::clone(&log),
            cfg,
            self.settings.clone(),
            &self.endpoint,
            &self.credentials,
            &self.secrets,
            ctx.serving(),
            ctx.cancel.clone(),
        )
        .await;
        if result.is_err() {
            self.logs.settle(&pg, &log, &secret);
        }
        result
    }

    async fn stop(&mut self, _reason: StopReason) -> Result<StopReport, TaskError> {
        Ok(StopReport::default())
    }
}

#[cfg(test)]
pub(crate) mod tests;
