// SPDX-License-Identifier: Apache-2.0
//! The gRPC `TableDirectory` with its resolve cache (program § 2.1, § 2.6, PD4).
//!
//! An entry binds the `table_id` it resolved and its fetch time. It is replaced,
//! never edited. One older than the TTL is re-fetched with the stamp it holds;
//! `NotModified` renews it, another `table_id` evicts it (name reuse after drop),
//! and an unreachable controller serves the entry until it is `stale` old
//! (D-CT71, `resolve` only). `confirm` and `list` never serve stale.
//!
//! `resolve` re-fetches in one task for each table and waits for it at most
//! [`REFRESH_LIMIT`] when it holds a usable entry (P13.11 D4).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use stair_bridge::LakeTableRef;
use stair_codec::{
    ColumnId, LakeColumn, LakeLayout, LakeType, LayoutSpec, Revision, StreamKind, TableId,
    WriteMode,
};
use stair_control::pb::control as pb;
use stair_log::StreamId;
use stair_table::{
    ColumnDecl, ColumnName, LakeProducer, OrgId, Page, PgRelation, PhysicalTableId, ResolvedTable,
    SecretRef, TableDirectory, TableError, TableKind, TableName, TableShape, TableSummary,
    WriterId,
};
use tokio::sync::watch;
use tonic::{Code, Status};

use crate::Controller;

const RETRY_AFTER: Duration = Duration::from_secs(1);
/// How long a request with a usable entry waits for its refresh.
const REFRESH_LIMIT: Duration = Duration::from_secs(1);

/// The two controller calls the directory makes. [`Controller`] is the
/// one production implementation; tests count calls through a fake.
#[async_trait]
pub trait Upstream: Send + Sync + 'static {
    /// `GetStairTable`.
    async fn get(
        &self,
        request: pb::GetStairTableRequest,
    ) -> Result<pb::GetStairTableResponse, Status>;
    /// `ListStairTables`.
    async fn list(
        &self,
        request: pb::ListStairTablesRequest,
    ) -> Result<pb::ListStairTablesResponse, Status>;
}

#[async_trait]
impl Upstream for Controller {
    async fn get(
        &self,
        request: pb::GetStairTableRequest,
    ) -> Result<pb::GetStairTableResponse, Status> {
        self.clone()
            .get_stair_table(request)
            .await
            .map(tonic::Response::into_inner)
    }

    async fn list(
        &self,
        request: pb::ListStairTablesRequest,
    ) -> Result<pb::ListStairTablesResponse, Status> {
        self.clone()
            .list_stair_tables(request)
            .await
            .map(tonic::Response::into_inner)
    }
}

/// Where an org's execution log is (P21.1 PD2).
#[derive(Debug)]
#[expect(clippy::large_enum_variant, reason = "returned once and never stored")]
pub(crate) enum LogTable {
    Ready {
        table: ResolvedTable,
        /// Whether the project's `read` and `write` entries are kept (P21.3 D4).
        traces: bool,
    },
    /// No log is published yet.
    Missing,
    /// A Lake log with the Lake engine off.
    LakeOff,
}

struct Entry {
    table: ResolvedTable,
    /// The answer's flag; only the log's answer sets it.
    traces: bool,
    fetched: Instant,
}

type Key = (OrgId, TableName);

/// The table and its `traces` flag. `None` is the log label's alone: the controller has the
/// log and refuses its shape, because it is a Lake log and the Lake engine is off.
type Found = Option<(ResolvedTable, bool)>;

/// What one `GetStairTable` came to.
#[derive(Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "one for each refresh, in its channel"
)]
enum Refreshed {
    Answered(Result<Found, TableError>),
    /// No answer, so a usable entry still holds.
    Unreachable,
}

type PendingRefresh = watch::Receiver<Option<Refreshed>>;

/// What a refresh task holds after its request is gone.
struct Shared<U> {
    upstream: U,
    /// True while the controller is failing or slow: no usable entry waits, and the outage
    /// logs once.
    down: AtomicBool,
    cache: Mutex<HashMap<Key, Entry>>,
    in_flight: Mutex<HashMap<Key, PendingRefresh>>,
}

/// `directory_cache_ttl` is the bound on how long an entry is served unchecked.
pub struct GrpcDirectory<U> {
    shared: Arc<Shared<U>>,
    ttl: Duration,
    stale: Duration,
}

impl<U: Upstream> GrpcDirectory<U> {
    /// A directory over `upstream` whose entries are re-checked after `ttl` and
    /// served through an outage until they are `stale` old.
    pub fn new(upstream: U, ttl: Duration, stale: Duration) -> Self {
        Self {
            shared: Arc::new(Shared {
                upstream,
                down: AtomicBool::new(false),
                cache: Mutex::new(HashMap::new()),
                in_flight: Mutex::new(HashMap::new()),
            }),
            ttl,
            stale,
        }
    }

    /// The execution log's table, cached as any other. For the log sink and route only:
    /// [`TableDirectory::resolve`] refuses the label.
    pub(crate) async fn log_table(&self, org: &OrgId) -> Result<LogTable, TableError> {
        let name = TableName::new(stair_runlog::LABEL);
        match self.cached_or_fetched(org, &name).await {
            Ok(Some((table, traces))) => Ok(LogTable::Ready { table, traces }),
            Ok(None) => Ok(LogTable::LakeOff),
            Err(TableError::NotFound) => Ok(LogTable::Missing),
            Err(error) => Err(error),
        }
    }

    /// The cache entry while it is fresh, else what its refresh answers. An entry younger
    /// than `stale` stands in for a refresh that fails or takes too long.
    async fn cached_or_fetched(&self, org: &OrgId, name: &TableName) -> Result<Found, TableError> {
        let key = (org.clone(), name.clone());
        let (known, usable) = match self.shared.cache().get(&key) {
            Some(entry) => {
                let age = entry.fetched.elapsed();
                if age < self.ttl {
                    return Ok(Some((entry.table.clone(), entry.traces)));
                }
                (Some(stamp_of(&entry.table)), age < self.stale)
            }
            None => (None, false),
        };
        let pending = self.refresh(&key, known);
        let refreshed = if !usable {
            answer_of(pending).await
        } else if self.shared.down.load(Ordering::Relaxed) {
            None
        } else {
            let waited = tokio::time::timeout(REFRESH_LIMIT, answer_of(pending)).await;
            waited.unwrap_or_else(|_| {
                self.shared.failed(Code::DeadlineExceeded);
                None
            })
        };
        match refreshed {
            Some(Refreshed::Answered(found)) => found,
            // Read again: the entry may have been replaced or evicted meanwhile.
            _ if usable => match self.shared.cache().get(&key) {
                Some(entry) => Ok(Some((entry.table.clone(), entry.traces))),
                None => Err(unavailable()),
            },
            _ => Err(unavailable()),
        }
    }

    /// The refresh of `key` that runs now, else a new one. It runs in its own task, so it
    /// reaches the cache also when no request waits for it.
    fn refresh(&self, key: &Key, known: Option<pb::StairTableStamp>) -> PendingRefresh {
        let mut in_flight = self.shared.in_flight();
        if let Some(pending) = in_flight.get(key) {
            return pending.clone();
        }
        let (answered, pending) = watch::channel(None);
        in_flight.insert(key.clone(), pending.clone());
        let (shared, key) = (Arc::clone(&self.shared), key.clone());
        tokio::spawn(async move {
            let refreshed = shared.fetch(&key, known).await;
            shared.in_flight().remove(&key);
            // No receiver left: no request waits any more.
            let _ = answered.send(Some(refreshed));
        });
        pending
    }
}

/// `None` when the refresh task ended with no answer.
async fn answer_of(mut pending: PendingRefresh) -> Option<Refreshed> {
    pending
        .wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|answer| answer.clone())
}

impl<U: Upstream> Shared<U> {
    /// One `GetStairTable` carrying `known`; the answer replaces the cache entry.
    async fn fetch(&self, key: &Key, known: Option<pb::StairTableStamp>) -> Refreshed {
        let (org, name) = key;
        let request = pb::GetStairTableRequest {
            org_id: org.as_str().to_owned(),
            table: name.as_str().to_owned(),
            known: known.clone(),
        };
        let answer = match self.upstream.get(request).await {
            Ok(response) => response.answer,
            Err(status) if status.code() == Code::NotFound => {
                self.recovered();
                self.cache().remove(key);
                return Refreshed::Answered(Err(TableError::NotFound));
            }
            Err(status) if status.code() == Code::FailedPrecondition && is_run_log(name) => {
                self.recovered();
                self.cache().remove(key);
                return Refreshed::Answered(Ok(None));
            }
            Err(status) => {
                self.failed(status.code());
                return Refreshed::Unreachable;
            }
        };
        self.recovered();
        Refreshed::Answered(self.cache_answer(key, known.is_some(), answer).map(Some))
    }

    /// Parses an answered table, or renews the entry the request was `known` from.
    fn cache_answer(
        &self,
        key: &Key,
        known: bool,
        answer: Option<pb::get_stair_table_response::Answer>,
    ) -> Result<(ResolvedTable, bool), TableError> {
        let (org, name) = key;
        let (table, traces) = match answer {
            Some(pb::get_stair_table_response::Answer::Table(wire)) => {
                let traces = wire.traces;
                let table = resolved(org, name, wire).map_err(|defect| {
                    tracing::error!(defect, "controller sent a defective table");
                    unavailable()
                })?;
                (table, traces)
            }
            Some(pb::get_stair_table_response::Answer::NotModified(_)) if known => {
                // Read, never take: concurrent confirms of one table share this entry.
                match self.cache().get(key) {
                    Some(entry) => (entry.table.clone(), entry.traces),
                    None => return Err(unavailable()),
                }
            }
            _ => return Err(unavailable()),
        };
        self.cache().insert(
            key.clone(),
            Entry {
                table: table.clone(),
                traces,
                fetched: Instant::now(),
            },
        );
        Ok((table, traces))
    }

    fn failed(&self, code: Code) {
        if !self.down.swap(true, Ordering::Relaxed) {
            tracing::warn!(?code, "controller unreachable");
        }
    }

    fn recovered(&self) {
        if self.down.swap(false, Ordering::Relaxed) {
            tracing::info!("controller reachable again");
        }
    }

    fn cache(&self) -> MutexGuard<'_, HashMap<Key, Entry>> {
        // A poisoned lock only means another request panicked; entries are whole values.
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn in_flight(&self) -> MutexGuard<'_, HashMap<Key, PendingRefresh>> {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Table routes and SQL never see the execution log (P21.1 D2). The controller folds case, so
/// this does too.
fn is_run_log(name: &TableName) -> bool {
    name.as_str().eq_ignore_ascii_case(stair_runlog::LABEL)
}

fn unavailable() -> TableError {
    TableError::Unavailable {
        retry_after: RETRY_AFTER,
    }
}

fn from_status(status: &Status) -> TableError {
    if status.code() == Code::NotFound {
        return TableError::NotFound;
    }
    tracing::warn!(code = ?status.code(), "table directory call failed");
    unavailable()
}

fn stamp_of(table: &ResolvedTable) -> pb::StairTableStamp {
    let (synced, mirrored) = match table.shape {
        TableShape::Operational {
            synced, mirrored, ..
        } => (synced, mirrored),
        _ => (false, false),
    };
    pb::StairTableStamp {
        table_id: table.table_id.to_vec(),
        definition_version: table.definition_version,
        catalog_revision: table.catalog_revision,
        synced,
        mirrored,
    }
}

#[async_trait]
impl<U: Upstream> TableDirectory for GrpcDirectory<U> {
    async fn resolve(&self, org: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError> {
        if is_run_log(name) {
            return Err(TableError::NotFound);
        }
        self.cached_or_fetched(org, name)
            .await?
            .map(|(table, _)| table)
            .ok_or_else(unavailable)
    }

    async fn confirm(&self, held: &ResolvedTable) -> Result<ResolvedTable, TableError> {
        if is_run_log(&held.name) {
            return Err(TableError::NotFound);
        }
        let key = (held.org.clone(), held.name.clone());
        match self.shared.fetch(&key, Some(stamp_of(held))).await {
            Refreshed::Answered(found) => found?.map(|(table, _)| table).ok_or_else(unavailable),
            Refreshed::Unreachable => Err(unavailable()),
        }
    }

    async fn list(&self, org: &OrgId, page: Page) -> Result<Vec<TableSummary>, TableError> {
        let request = pb::ListStairTablesRequest {
            org_id: org.as_str().to_owned(),
            offset: page.offset,
            limit: page.limit.unwrap_or(u64::MAX),
        };
        let response = self
            .shared
            .upstream
            .list(request)
            .await
            .map_err(|s| from_status(&s))?;
        response
            .tables
            .into_iter()
            .map(|t| {
                let kind = match t.kind.as_str() {
                    "operational" => TableKind::Operational,
                    "lake" => TableKind::Lake,
                    _ => return Err(unavailable()),
                };
                let table_id =
                    <[u8; 16]>::try_from(t.table_id.as_slice()).map_err(|_| unavailable())?;
                Ok(TableSummary {
                    name: TableName::new(t.name),
                    kind,
                    schema_revision: t.schema_revision,
                    table_id,
                    key_columns: t.key_columns as usize,
                })
            })
            .collect()
    }
}

fn write_mode(wire: &str) -> Result<WriteMode, &'static str> {
    match wire {
        "upsert" => Ok(WriteMode::Upsert),
        "append_only" => Ok(WriteMode::AppendOnly),
        _ => Err("unknown write mode"),
    }
}

fn relation(wire: Option<pb::PgRelationRef>) -> Result<PgRelation, &'static str> {
    let r = wire.ok_or("no relation")?;
    Ok(PgRelation {
        schema: r.schema,
        table: r.table,
    })
}

fn lake_type(wire: &str) -> Result<LakeType, &'static str> {
    match wire {
        "integer" => Ok(LakeType::Integer),
        "bigint" => Ok(LakeType::Bigint),
        "double precision" => Ok(LakeType::DoublePrecision),
        "boolean" => Ok(LakeType::Boolean),
        "timestamp" => Ok(LakeType::Timestamp),
        "timestamptz" => Ok(LakeType::Timestamptz),
        "varchar" => Ok(LakeType::Varchar),
        "text" => Ok(LakeType::Text),
        "bytea" => Ok(LakeType::Bytea),
        _ => Err("type has no lake codec"),
    }
}

fn revision(n: u32) -> Result<Revision, &'static str> {
    Revision::new(n).ok_or("zero revision")
}

fn column_id(n: u32) -> Result<ColumnId, &'static str> {
    ColumnId::new(n).ok_or("zero column id")
}

/// A malformed layout is a defect, never a write (program § 2.1).
fn layout_of(table_id: [u8; 16], wire: pb::LakeLayoutWire) -> Result<LakeLayout, &'static str> {
    let ids = |ids: Vec<u32>| {
        ids.into_iter()
            .map(column_id)
            .collect::<Result<Vec<_>, _>>()
    };
    let columns = wire
        .columns
        .into_iter()
        .map(|c| {
            Ok(LakeColumn {
                id: column_id(c.id)?,
                ty: lake_type(&c.ty)?,
                nullable: c.nullable,
                added_in: revision(c.added_in)?,
                dropped_in: c.dropped_in.map(revision).transpose()?,
            })
        })
        .collect::<Result<Vec<_>, &'static str>>()?;
    LakeLayout::new(LayoutSpec {
        table: TableId(table_id),
        revision: revision(wire.revision)?,
        stream: StreamKind::TableApi,
        columns,
        key: ids(wire.key)?,
        record_id_inputs: ids(wire.record_id_inputs)?,
    })
    .map_err(|_| "layout is invalid")
}

fn resolved(
    org: &OrgId,
    name: &TableName,
    wire: pb::StairTable,
) -> Result<ResolvedTable, &'static str> {
    let table_id: [u8; 16] = wire
        .table_id
        .as_slice()
        .try_into()
        .map_err(|_| "table_id is not 16 bytes")?;
    let mode = write_mode(&wire.write_mode)?;
    let shape = match wire.shape.ok_or("no shape")? {
        pb::stair_table::Shape::Operational(o) => TableShape::Operational {
            mirrored: o.mirror.is_some(),
            synced: o.synced,
            relation: relation(o.relation)?,
        },
        pb::stair_table::Shape::View(b) => {
            let table = b.table.ok_or("no table")?;
            TableShape::View {
                table: LakeTableRef {
                    namespace: table.namespace,
                    table: table.table,
                },
            }
        }
        pb::stair_table::Shape::Lake(l) => {
            // The declaring section decides the writer; a `tables` Lake entry has no producer (D-RW7).
            TableShape::Lake {
                producer: LakeProducer::KafkaTopic,
                stream: StreamId::new(l.stream),
                sink_writer: WriterId::new(l.sink_writer),
                layout: layout_of(table_id, l.layout.ok_or("no layout")?)?,
            }
        }
    };
    Ok(ResolvedTable {
        engine_owned: wire.engine_owned,
        org: org.clone(),
        name: name.clone(),
        physical: PhysicalTableId::new(wire.physical),
        table_id,
        definition_version: wire.definition_version,
        schema_revision: wire.schema_revision,
        columns: wire
            .columns
            .into_iter()
            .map(|c| ColumnDecl {
                name: ColumnName::new(c.name),
                data_type: c.data_type,
                nullable: c.nullable,
                column_id: c.id,
            })
            .collect(),
        key: wire.key.into_iter().map(ColumnName::new).collect(),
        write_mode: mode,
        barrier_open: wire.barrier_open,
        read_only: wire.read_only,
        shape,
        catalog_revision: wire.catalog_revision,
        org_db_secret_ref: SecretRef::new(wire.org_db_secret_ref),
        kafka_secret_ref: None,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;

    use super::*;

    #[derive(Default)]
    struct Script {
        gets: Mutex<VecDeque<Result<pb::GetStairTableResponse, Status>>>,
        lists: Mutex<VecDeque<Result<pb::ListStairTablesResponse, Status>>>,
        seen: Mutex<Vec<pb::GetStairTableRequest>>,
        list_calls: Mutex<u32>,
    }

    #[async_trait]
    impl Upstream for Arc<Script> {
        async fn get(
            &self,
            request: pb::GetStairTableRequest,
        ) -> Result<pb::GetStairTableResponse, Status> {
            self.seen.lock().unwrap().push(request);
            self.gets.lock().unwrap().pop_front().expect("scripted get")
        }

        async fn list(
            &self,
            _: pb::ListStairTablesRequest,
        ) -> Result<pb::ListStairTablesResponse, Status> {
            *self.list_calls.lock().unwrap() += 1;
            self.lists
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted list")
        }
    }

    fn wire(lr: u8, definition: u64, physical: &str) -> pb::StairTable {
        pb::StairTable {
            engine_owned: false,
            traces: false,
            table_id: vec![lr; 16],
            physical: physical.to_owned(),
            definition_version: definition,
            schema_revision: 3,
            columns: vec![pb::StairTableColumn {
                id: 1,
                name: "id".to_owned(),
                data_type: "bigint".to_owned(),
                nullable: false,
            }],
            key: vec!["id".to_owned()],
            write_mode: "upsert".to_owned(),
            barrier_open: false,
            read_only: false,
            catalog_revision: 4,
            org_db_secret_ref: "secret/org-a".to_owned(),
            reader_secret: None,
            shape: Some(pb::stair_table::Shape::Operational(pb::OperationalShape {
                relation: Some(pb::PgRelationRef {
                    schema: "s".to_owned(),
                    table: "t".to_owned(),
                }),
                mirror: None,
                synced: false,
            })),
        }
    }

    fn table(t: pb::StairTable) -> Result<pb::GetStairTableResponse, Status> {
        Ok(pb::GetStairTableResponse {
            answer: Some(pb::get_stair_table_response::Answer::Table(t)),
        })
    }

    fn not_modified() -> Result<pb::GetStairTableResponse, Status> {
        Ok(pb::GetStairTableResponse {
            answer: Some(pb::get_stair_table_response::Answer::NotModified(
                pb::NotModified {},
            )),
        })
    }

    fn directory(
        ttl: Duration,
        gets: Vec<Result<pb::GetStairTableResponse, Status>>,
    ) -> (GrpcDirectory<Arc<Script>>, Arc<Script>) {
        let script = Arc::new(Script {
            gets: Mutex::new(gets.into()),
            ..Script::default()
        });
        (GrpcDirectory::new(Arc::clone(&script), ttl, STALE), script)
    }

    fn org() -> OrgId {
        OrgId::new("o")
    }

    fn name() -> TableName {
        TableName::new("orders")
    }

    const FRESH: Duration = Duration::from_secs(3600);
    const STALE: Duration = Duration::from_secs(7200);

    #[tokio::test]
    async fn runlog_the_log_label_is_not_found_in_any_case_and_never_asked_for() {
        let (dir, script) = directory(FRESH, vec![table(wire(1, 1, "relation:s.t"))]);
        let held = dir.resolve(&org(), &name()).await.unwrap();

        for label in [stair_runlog::LABEL, "Stair_Run_LOG"] {
            let name = TableName::new(label);
            let resolved = dir.resolve(&org(), &name).await.unwrap_err();
            assert_eq!(resolved, TableError::NotFound, "{label}");
            let held = ResolvedTable {
                name,
                ..held.clone()
            };
            let confirmed = dir.confirm(&held).await.unwrap_err();
            assert_eq!(confirmed, TableError::NotFound, "{label}");
        }
        assert_eq!(script.seen.lock().unwrap().len(), 1, "only `orders`");
    }

    #[tokio::test]
    async fn runlog_log_table_tells_ready_missing_and_lake_off_apart() {
        let (dir, script) = directory(
            FRESH,
            vec![
                Err(Status::not_found("no log")),
                Err(Status::failed_precondition("the Lake engine is off")),
                table(wire(1, 1, "relation:stair_meta.run_log")),
            ],
        );

        assert!(matches!(dir.log_table(&org()).await, Ok(LogTable::Missing)));
        assert!(matches!(dir.log_table(&org()).await, Ok(LogTable::LakeOff)));
        for _ in 0..2 {
            assert!(matches!(
                dir.log_table(&org()).await,
                Ok(LogTable::Ready { .. })
            ));
        }

        let seen = script.seen.lock().unwrap();
        assert_eq!(seen.len(), 3, "a ready log is cached");
        assert!(seen.iter().all(|r| r.table == stair_runlog::LABEL));
    }

    /// `FailedPrecondition` means Lake off for the log label only.
    #[tokio::test]
    async fn runlog_a_refused_precondition_of_a_table_is_unavailable() {
        let (dir, _) = directory(FRESH, vec![Err(Status::failed_precondition("no"))]);

        let error = dir.resolve(&org(), &name()).await.unwrap_err();

        assert_eq!(error, unavailable());
    }

    #[tokio::test]
    async fn a_fresh_entry_is_served_without_a_controller_call() {
        let (dir, script) = directory(FRESH, vec![table(wire(1, 7, "p"))]);

        let first = dir.resolve(&org(), &name()).await.unwrap();
        let second = dir.resolve(&org(), &name()).await.unwrap();

        assert_eq!(first, second);
        assert_eq!(script.seen.lock().unwrap().len(), 1);
        assert_eq!(first.table_id, [1; 16]);
        assert_eq!(first.org_db_secret_ref.as_str(), "secret/org-a");
    }

    #[tokio::test]
    async fn the_engine_owned_flag_reaches_the_resolved_table() {
        let mut owned = wire(1, 7, "p");
        owned.engine_owned = true;
        let (dir, _) = directory(FRESH, vec![table(owned)]);
        assert!(dir.resolve(&org(), &name()).await.unwrap().engine_owned);
        let (dir, _) = directory(FRESH, vec![table(wire(1, 7, "p"))]);
        assert!(!dir.resolve(&org(), &name()).await.unwrap().engine_owned);
    }

    #[tokio::test]
    async fn an_operational_table_is_mirrored_only_when_the_controller_names_a_mirror() {
        let mut with_mirror = wire(1, 7, "p");
        if let Some(pb::stair_table::Shape::Operational(shape)) = with_mirror.shape.as_mut() {
            shape.mirror = Some(pb::LakeTableRef {
                namespace: "ns".to_owned(),
                table: "t_m".to_owned(),
            });
        }
        let mirrored = |table: ResolvedTable| {
            matches!(table.shape, TableShape::Operational { mirrored: true, .. })
        };
        let (dir, _) = directory(FRESH, vec![table(with_mirror)]);
        assert!(mirrored(dir.resolve(&org(), &name()).await.unwrap()));
        let (dir, _) = directory(FRESH, vec![table(wire(1, 7, "p"))]);
        assert!(!mirrored(dir.resolve(&org(), &name()).await.unwrap()));
    }

    #[tokio::test]
    async fn an_entry_past_the_ttl_is_revalidated_with_its_stamp_and_renewed_on_not_modified() {
        let mut held = wire(1, 7, "p");
        if let Some(pb::stair_table::Shape::Operational(shape)) = &mut held.shape {
            shape.synced = true;
        }
        let (dir, script) = directory(Duration::ZERO, vec![table(held), not_modified()]);

        let first = dir.resolve(&org(), &name()).await.unwrap();
        let second = dir.resolve(&org(), &name()).await.unwrap();

        assert_eq!(first, second);
        let seen = script.seen.lock().unwrap();
        assert_eq!(seen[0].known, None);
        assert_eq!(
            seen[1].known,
            Some(pb::StairTableStamp {
                table_id: vec![1; 16],
                definition_version: 7,
                catalog_revision: 4,
                synced: true,
                mirrored: false,
            })
        );
    }

    #[tokio::test]
    async fn a_changed_definition_version_or_physical_replaces_the_entry() {
        let (dir, _) = directory(
            Duration::ZERO,
            vec![
                table(wire(1, 7, "p")),
                table(wire(1, 8, "p")),
                table(wire(1, 8, "q")),
            ],
        );

        let a = dir.resolve(&org(), &name()).await.unwrap();
        let b = dir.resolve(&org(), &name()).await.unwrap();
        let c = dir.resolve(&org(), &name()).await.unwrap();

        assert_eq!((a.definition_version, b.definition_version), (7, 8));
        assert_eq!(c.physical.as_str(), "q");
    }

    #[tokio::test]
    async fn another_table_id_for_the_same_name_replaces_the_entry_and_never_aliases() {
        let (dir, _) = directory(
            Duration::ZERO,
            vec![table(wire(1, 7, "p")), table(wire(2, 1, "z"))],
        );

        let old = dir.resolve(&org(), &name()).await.unwrap();
        let reused = dir.resolve(&org(), &name()).await.unwrap();

        assert_eq!(old.table_id, [1; 16]);
        assert_eq!(reused.table_id, [2; 16]);
        assert_eq!(reused.physical.as_str(), "z");
    }

    #[tokio::test]
    async fn confirm_inside_the_ttl_reaches_the_controller_and_surfaces_retirement() {
        let mut retired = wire(1, 7, "p");
        retired.read_only = true;
        retired.catalog_revision = 5;
        let (dir, script) = directory(FRESH, vec![table(wire(1, 7, "p")), table(retired)]);
        let held = dir.resolve(&org(), &name()).await.unwrap();

        let confirmed = dir.confirm(&held).await.unwrap();

        assert!(!held.read_only);
        assert!(confirmed.read_only);
        let seen = script.seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[1].known, Some(stamp_of(&held)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_confirms_of_one_table_all_succeed_on_not_modified() {
        const TASKS: usize = 8;
        const CONFIRMS: usize = 500;
        let mut gets = vec![table(wire(1, 7, "p"))];
        gets.extend((0..TASKS * CONFIRMS).map(|_| not_modified()));
        let (dir, _) = directory(FRESH, gets);
        let dir = Arc::new(dir);
        let held = dir.resolve(&org(), &name()).await.unwrap();

        let tasks: Vec<_> = (0..TASKS)
            .map(|_| {
                let (dir, held) = (Arc::clone(&dir), held.clone());
                tokio::spawn(async move {
                    for _ in 0..CONFIRMS {
                        dir.confirm(&held).await.unwrap();
                    }
                })
            })
            .collect();

        for task in tasks {
            task.await.unwrap();
        }
    }

    fn down() -> Result<pb::GetStairTableResponse, Status> {
        Err(Status::unavailable("down"))
    }

    #[tokio::test]
    async fn an_unreachable_controller_serves_the_entry_inside_the_stale_bound() {
        let (dir, _) = directory(Duration::ZERO, vec![table(wire(1, 7, "p")), down(), down()]);

        let first = dir.resolve(&org(), &name()).await.unwrap();

        assert_eq!(dir.resolve(&org(), &name()).await.unwrap(), first);
        assert_eq!(dir.resolve(&org(), &name()).await.unwrap(), first);
    }

    #[tokio::test]
    async fn an_unreachable_controller_past_the_stale_bound_is_unavailable() {
        let script = Arc::new(Script::default());
        script
            .gets
            .lock()
            .unwrap()
            .extend([table(wire(1, 7, "p")), down()]);
        let dir = GrpcDirectory::new(script, Duration::ZERO, Duration::ZERO);

        dir.resolve(&org(), &name()).await.unwrap();
        let err = dir.resolve(&org(), &name()).await.unwrap_err();

        assert!(matches!(err, TableError::Unavailable { .. }));
    }

    #[tokio::test]
    async fn an_unseen_table_is_unavailable_while_the_controller_is_down() {
        let (dir, _) = directory(Duration::ZERO, vec![down()]);

        let err = dir.resolve(&org(), &name()).await.unwrap_err();

        assert!(matches!(err, TableError::Unavailable { .. }));
    }

    #[tokio::test]
    async fn confirm_never_serves_stale_and_recovery_renews_the_entry() {
        let (dir, _) = directory(
            Duration::ZERO,
            vec![table(wire(1, 7, "p")), down(), not_modified()],
        );
        let held = dir.resolve(&org(), &name()).await.unwrap();

        let err = dir.confirm(&held).await.unwrap_err();
        assert!(matches!(err, TableError::Unavailable { .. }));
        assert!(dir.shared.down.load(Ordering::Relaxed));

        dir.confirm(&held).await.unwrap();
        assert!(!dir.shared.down.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn list_never_serves_stale_while_the_controller_is_down() {
        let script = Arc::new(Script::default());
        script
            .lists
            .lock()
            .unwrap()
            .push_back(Err(Status::unavailable("down")));
        let dir = GrpcDirectory::new(script, FRESH, STALE);

        let err = dir
            .list(
                &org(),
                Page {
                    offset: 0,
                    limit: Some(1),
                },
            )
            .await
            .unwrap_err();

        assert!(matches!(err, TableError::Unavailable { .. }));
    }

    #[tokio::test]
    async fn not_found_evicts_the_entry_and_is_not_found() {
        let (dir, script) = directory(
            Duration::ZERO,
            vec![
                table(wire(1, 7, "p")),
                Err(Status::not_found("gone")),
                table(wire(2, 1, "z")),
            ],
        );

        dir.resolve(&org(), &name()).await.unwrap();
        assert_eq!(
            dir.resolve(&org(), &name()).await.unwrap_err(),
            TableError::NotFound
        );
        dir.resolve(&org(), &name()).await.unwrap();

        assert_eq!(
            script.seen.lock().unwrap()[2].known,
            None,
            "evicted: no stamp is sent"
        );
    }

    /// A controller that answers once, and then never again: nobody leads.
    struct Silent(Mutex<Option<pb::GetStairTableResponse>>);

    #[async_trait]
    impl Upstream for Silent {
        async fn get(
            &self,
            _: pb::GetStairTableRequest,
        ) -> Result<pb::GetStairTableResponse, Status> {
            let first = self.0.lock().unwrap().take();
            match first {
                Some(answer) => Ok(answer),
                None => std::future::pending().await,
            }
        }

        async fn list(
            &self,
            _: pb::ListStairTablesRequest,
        ) -> Result<pb::ListStairTablesResponse, Status> {
            std::future::pending().await
        }
    }

    fn silent() -> GrpcDirectory<Silent> {
        let first = table(wire(1, 7, "p")).unwrap();
        GrpcDirectory::new(Silent(Mutex::new(Some(first))), Duration::ZERO, STALE)
    }

    /// Makes the held entry `seconds` old.
    fn age(dir: &GrpcDirectory<Silent>, seconds: u64) {
        let past = Instant::now() - Duration::from_secs(seconds);
        dir.shared
            .cache()
            .values_mut()
            .for_each(|entry| entry.fetched = past);
    }

    /// V30: with no leader, a usable entry costs one short wait and then none.
    #[tokio::test(start_paused = true)]
    async fn p1311_a_usable_entry_waits_one_second_once_while_nobody_leads() {
        let mut dir = silent();
        dir.stale = Duration::from_secs(300);
        let held = dir.resolve(&org(), &name()).await.unwrap();
        age(&dir, 299);

        let asked = tokio::time::Instant::now();
        assert_eq!(dir.resolve(&org(), &name()).await.unwrap(), held);
        assert_eq!(asked.elapsed(), REFRESH_LIMIT);

        let asked = tokio::time::Instant::now();
        assert_eq!(dir.resolve(&org(), &name()).await.unwrap(), held);
        assert_eq!(asked.elapsed(), Duration::ZERO);
    }

    /// V30: an entry past the limit, and a table never seen, are not answered.
    #[tokio::test(start_paused = true)]
    async fn p1311_an_entry_too_old_or_absent_waits_for_the_refresh() {
        let mut dir = silent();
        dir.stale = Duration::from_secs(300);
        dir.resolve(&org(), &name()).await.unwrap();
        age(&dir, 301);

        for name in [name(), TableName::new("unseen")] {
            let limit = Duration::from_secs(60);
            let answer = tokio::time::timeout(limit, dir.resolve(&org(), &name)).await;
            assert!(answer.is_err(), "{name:?} waits for the refresh");
        }
    }

    /// The one refresh of a table ends after its request did, and clears `down`.
    #[tokio::test(start_paused = true)]
    async fn p1311_a_refresh_that_ends_late_renews_the_entry_and_clears_down() {
        let (dir, script) = directory(
            Duration::ZERO,
            vec![table(wire(1, 7, "p")), down(), table(wire(1, 8, "p"))],
        );
        dir.resolve(&org(), &name()).await.unwrap();
        dir.resolve(&org(), &name()).await.unwrap();
        assert!(dir.shared.down.load(Ordering::Relaxed));

        let held = dir.resolve(&org(), &name()).await.unwrap();
        assert_eq!(held.definition_version, 7, "no wait while down");
        tokio::time::sleep(Duration::from_millis(1)).await;

        assert_eq!(script.seen.lock().unwrap().len(), 3);
        assert!(!dir.shared.down.load(Ordering::Relaxed));
        let entry = dir.shared.cache()[&(org(), name())]
            .table
            .definition_version;
        assert_eq!(entry, 8);
    }

    #[tokio::test]
    async fn a_malformed_table_is_unavailable_never_served() {
        let mut bad = wire(1, 7, "p");
        bad.table_id = vec![1; 3];
        let (dir, _) = directory(FRESH, vec![table(bad)]);

        let err = dir.resolve(&org(), &name()).await.unwrap_err();

        assert!(matches!(err, TableError::Unavailable { .. }));
    }

    #[tokio::test]
    async fn list_goes_to_the_controller_every_time_and_failure_is_unavailable() {
        let script = Arc::new(Script::default());
        let summary = |name: &str| pb::StairTableSummary {
            name: name.to_owned(),
            kind: "lake".to_owned(),
            schema_revision: 5,
            table_id: vec![7; 16],
            key_columns: 0,
        };
        script.lists.lock().unwrap().extend([
            Ok(pb::ListStairTablesResponse {
                tables: vec![summary("a")],
            }),
            Ok(pb::ListStairTablesResponse {
                tables: vec![summary("a")],
            }),
            Err(Status::internal("defect")),
        ]);
        let dir = GrpcDirectory::new(Arc::clone(&script), FRESH, FRESH);
        let page = || Page {
            offset: 0,
            limit: Some(10),
        };

        let first = dir.list(&org(), page()).await.unwrap();
        dir.list(&org(), page()).await.unwrap();
        let failed = dir.list(&org(), page()).await.unwrap_err();

        assert_eq!(first[0].kind, TableKind::Lake);
        assert_eq!(first[0].table_id, [7; 16]);
        assert_eq!(*script.list_calls.lock().unwrap(), 3);
        assert!(matches!(failed, TableError::Unavailable { .. }));
    }

    #[tokio::test]
    async fn bo_directory_maps_wire() {
        let mut batch = wire(1, 7, "p");
        batch.columns.clear();
        batch.shape = Some(pb::stair_table::Shape::View(pb::ViewShape {
            table: Some(pb::LakeTableRef {
                namespace: "stair_acme".to_owned(),
                table: "b_orders".to_owned(),
            }),
        }));
        let mut shapeless = wire(2, 7, "p");
        shapeless.shape = None;
        let (dir, _) = directory(Duration::ZERO, vec![table(batch), table(shapeless)]);

        let mapped = dir.resolve(&org(), &name()).await.unwrap();
        let refused = dir
            .resolve(&org(), &TableName::new("other"))
            .await
            .unwrap_err();

        assert_eq!(
            mapped.shape,
            TableShape::View {
                table: LakeTableRef {
                    namespace: "stair_acme".to_owned(),
                    table: "b_orders".to_owned()
                }
            }
        );
        assert_eq!(mapped.key, vec![ColumnName::new("id")]);
        assert_eq!(mapped.write_mode, WriteMode::Upsert);
        assert!(mapped.columns.is_empty());
        assert!(matches!(refused, TableError::Unavailable { .. }));
    }

    #[tokio::test]
    async fn bo_directory_list_kind() {
        let script = Arc::new(Script::default());
        let summary = |kind: &str| pb::StairTableSummary {
            name: "x".to_owned(),
            kind: kind.to_owned(),
            schema_revision: 0,
            table_id: vec![7; 16],
            key_columns: 0,
        };
        script.lists.lock().unwrap().extend([
            Ok(pb::ListStairTablesResponse {
                tables: vec![summary("lake")],
            }),
            Ok(pb::ListStairTablesResponse {
                tables: vec![summary("bogus")],
            }),
        ]);
        let dir = GrpcDirectory::new(Arc::clone(&script), FRESH, FRESH);
        let page = || Page {
            offset: 0,
            limit: Some(10),
        };

        let lake = dir.list(&org(), page()).await.unwrap();
        let bogus = dir.list(&org(), page()).await.unwrap_err();

        assert_eq!(lake[0].kind, TableKind::Lake);
        assert!(matches!(bogus, TableError::Unavailable { .. }));
    }

    #[tokio::test]
    async fn list_table_id_of_the_wrong_length_is_unavailable_never_a_zero_id() {
        let script = Arc::new(Script::default());
        let summary = |table_id: Vec<u8>| pb::StairTableSummary {
            name: "x".to_owned(),
            kind: "lake".to_owned(),
            schema_revision: 0,
            table_id,
            key_columns: 0,
        };
        script.lists.lock().unwrap().extend([
            Ok(pb::ListStairTablesResponse {
                tables: vec![summary(Vec::new())],
            }),
            Ok(pb::ListStairTablesResponse {
                tables: vec![summary(vec![1; 17])],
            }),
        ]);
        let dir = GrpcDirectory::new(Arc::clone(&script), FRESH, FRESH);
        let page = || Page {
            offset: 0,
            limit: Some(10),
        };

        let empty = dir.list(&org(), page()).await.unwrap_err();
        let long = dir.list(&org(), page()).await.unwrap_err();

        assert!(matches!(empty, TableError::Unavailable { .. }));
        assert!(matches!(long, TableError::Unavailable { .. }));
    }

    fn lake_wire(layout_key: Vec<u32>) -> pb::StairTable {
        let mut t = wire(1, 7, "p");
        t.write_mode = "upsert".to_owned();
        t.shape = Some(pb::stair_table::Shape::Lake(pb::LakeShape {
            producer: "unspecified".to_owned(),
            table: Some(pb::LakeTableRef {
                namespace: "stair_acme".to_owned(),
                table: "t".to_owned(),
            }),
            stream: "stream".to_owned(),
            sink_writer: "postgres.org".to_owned(),
            layout: Some(pb::LakeLayoutWire {
                revision: 3,
                columns: vec![
                    pb::LakeColumnWire {
                        id: 1,
                        ty: "bigint".to_owned(),
                        nullable: false,
                        added_in: 1,
                        dropped_in: None,
                    },
                    pb::LakeColumnWire {
                        id: 2,
                        ty: "varchar".to_owned(),
                        nullable: true,
                        added_in: 1,
                        dropped_in: Some(2),
                    },
                ],
                key: layout_key,
                record_id_inputs: Vec::new(),
            }),
        }));
        t
    }

    #[tokio::test]
    async fn a_lake_layout_passes_the_codec_and_a_malformed_one_is_unavailable() {
        let (dir, _) = directory(
            Duration::ZERO,
            vec![table(lake_wire(vec![1])), table(lake_wire(vec![9]))],
        );

        let ok = dir.resolve(&org(), &name()).await.unwrap();
        let bad = dir
            .resolve(&org(), &TableName::new("other"))
            .await
            .unwrap_err();

        let TableShape::Lake {
            layout,
            sink_writer,
            ..
        } = ok.shape
        else {
            panic!("lake")
        };
        assert_eq!(layout.revision().get(), 3);
        assert_eq!(sink_writer.as_str(), "postgres.org");
        assert!(
            matches!(bad, TableError::Unavailable { .. }),
            "an upsert layout with no key"
        );
    }
}
