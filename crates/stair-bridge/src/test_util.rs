// SPDX-License-Identifier: Apache-2.0
//! In-memory [`ProgressStore`](crate::ProgressStore). Reference for `PgStore`.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;

use crate::ids::{ColumnName, ObjectName};
use crate::retry::RetryHint;
use crate::types::Value;
use crate::write::{
    ApplyMode, ClaimError, ClaimRequest, Commit, CommitError, Committed, Ddl, DiscoveredColumn,
    KEY_INDEX_CONFLICT, KeyEntry, KeyIndexStore, KeyIndexWrite, LogicalColumn, Op, Parked,
    PartitionState, Progress, ProgressStore, State, Store, StoredPosition, TableOps, WriteError,
    rows_expected,
};

const SQLSTATE_SERIALIZATION: &str = "40001";
const SQLSTATE_LOCK_TIMEOUT: &str = "55P03";
const SQLSTATE_UNIQUE: &str = "23505";
const SQLSTATE_FOREIGN_KEY: &str = "23503";

/// A stored position on a synthetic stream instance: the ordinal is the
/// offset as 8 big-endian bytes and the frame is the instance then the ordinal.
/// Tests use it where no log adapter is linked; the store treats it as opaque.
#[must_use]
pub fn stored_position(instance: &[u8], offset: i64) -> StoredPosition {
    let ordinal = offset.to_be_bytes().to_vec();
    StoredPosition {
        frame: [instance, ordinal.as_slice()].concat(),
        instance: instance.to_vec(),
        ordinal,
    }
}

/// One progress row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredFence {
    /// Next boundary. `None` means no commit yet.
    pub position: Option<StoredPosition>,
    /// Stored incarnation.
    pub incarnation: i64,
}

/// One-shot [`Store::commit`] fault.
#[derive(Debug, Clone)]
pub enum InjectedFault {
    /// Retryable error before any statement is durable.
    BeforeCommit,
    /// The progress update fails and the commit rolls back.
    ProgressStatement,
    /// `COMMIT` fails after the rows are durable.
    CommitLanded,
    /// `COMMIT` fails and the rows are not durable.
    CommitMissed,
    /// Permanent error naming `table`. Nothing is durable.
    Permanent {
        /// Table whose statement failed.
        table: ObjectName,
    },
    /// The next [`KeyIndexStore::commit_key_index`] fails after the fence passed and writes
    /// nothing, as a lost connection does.
    KeyIndexWrite,
}

/// One table's key index: interned data files, live entries and the stamped snapshot.
#[derive(Clone, Default)]
struct KeyTable {
    files: std::collections::BTreeSet<String>,
    entries: HashMap<Vec<u8>, (String, i64)>,
    head: Option<i64>,
}

impl KeyTable {
    fn apply(&mut self, write: &KeyIndexWrite<'_>) -> Result<(), CommitError> {
        let conflict = |sqlstate: &str| permanent(None, sqlstate.to_owned(), KEY_INDEX_CONFLICT);
        if write.reset {
            *self = Self::default();
        }
        for (file, pos) in write.clear_rows {
            self.entries
                .retain(|_, (held, at)| !(held == file && at == pos));
        }
        for key in write.clear_keys {
            self.entries.remove(*key);
        }
        for entry in write.set {
            self.files.insert(entry.file.clone());
            self.entries
                .insert(entry.key.clone(), (entry.file.clone(), entry.pos));
        }
        let mut seen = std::collections::HashSet::new();
        if self.entries.values().any(|slot| !seen.insert(slot)) {
            return Err(conflict(SQLSTATE_UNIQUE));
        }
        for file in write.drop_files {
            if self.entries.values().any(|(held, _)| held == file) {
                return Err(conflict(SQLSTATE_FOREIGN_KEY));
            }
            self.files.remove(*file);
        }
        if let Some(snapshot) = write.snapshot_id {
            self.head = Some(snapshot);
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct ProgressKey {
    writer: String,
    stream: String,
    partition: i32,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct LetterKey {
    writer: String,
    stream: String,
    partition: i32,
    position: Vec<u8>,
    table: Option<ObjectName>,
}

#[derive(Clone)]
struct StoredRow {
    columns: Vec<ColumnName>,
    cells: Vec<Value>,
}

struct Staged {
    tables: HashMap<ObjectName, Vec<StoredRow>>,
    letters: HashMap<LetterKey, Parked>,
    progress: HashMap<ProgressKey, StoredFence>,
}

/// In-memory [`Ddl`], [`Store`], and [`ProgressStore`].
pub struct FakeStore {
    progress: HashMap<ProgressKey, StoredFence>,
    tables: HashMap<ObjectName, Vec<StoredRow>>,
    letters: HashMap<LetterKey, Parked>,
    fault: Option<InjectedFault>,
    blocked: HashSet<i32>,
    relations: HashMap<ObjectName, Vec<DiscoveredColumn>>,
    discovers: usize,
    ddl_calls: usize,
    key_index: HashMap<[u8; 16], KeyTable>,
}

impl fmt::Debug for FakeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeStore")
            .field("progress", &self.progress.len())
            .field("tables", &self.tables.len())
            .field("letters", &self.letters.len())
            .finish()
    }
}

impl Default for FakeStore {
    fn default() -> Self {
        Self::new()
    }
}

impl FakeStore {
    /// Empty store.
    pub fn new() -> Self {
        Self {
            progress: HashMap::new(),
            tables: HashMap::new(),
            letters: HashMap::new(),
            fault: None,
            blocked: HashSet::new(),
            relations: HashMap::new(),
            discovers: 0,
            ddl_calls: 0,
            key_index: HashMap::new(),
        }
    }

    /// `table` exists with `columns`, as if the controller had created it.
    /// [`Ddl::discover`] reports it; any other table is missing.
    pub fn provision(&mut self, table: ObjectName, columns: Vec<DiscoveredColumn>) {
        self.relations.insert(table, columns);
    }

    /// How many times [`Ddl::discover`] ran.
    pub fn discover_count(&self) -> usize {
        self.discovers
    }

    /// How many times [`Ddl::create_table`] or [`Ddl::apply_columns`] ran.
    pub fn ddl_count(&self) -> usize {
        self.ddl_calls
    }

    /// The next [`Store::commit`] takes `fault` once.
    pub fn inject(&mut self, fault: InjectedFault) {
        self.fault = Some(fault);
    }

    /// Every stored key index entry of `table`, sorted by key.
    pub fn key_entries(&self, table: [u8; 16]) -> Vec<KeyEntry> {
        let mut entries: Vec<KeyEntry> = self.key_index.get(&table).map_or_else(Vec::new, |t| {
            t.entries
                .iter()
                .map(|(key, (file, pos))| KeyEntry {
                    key: key.clone(),
                    file: file.clone(),
                    pos: *pos,
                })
                .collect()
        });
        entries.sort_by(|a, b| a.key.cmp(&b.key));
        entries
    }

    /// Claims that include `partition` return [`ClaimError::Transient`] and write nothing.
    pub fn block_partition(&mut self, partition: i32) {
        self.blocked.insert(partition);
    }

    /// Progress row, when the partition has been claimed.
    pub fn fence(&self, writer: &str, stream: &str, partition: i32) -> Option<StoredFence> {
        self.progress
            .get(&progress_key(writer, stream, partition))
            .cloned()
    }

    /// Stored cells for `table`, in write order.
    pub fn table_rows(&self, table: &ObjectName) -> Vec<Vec<Value>> {
        self.tables
            .get(table)
            .map(|rows| rows.iter().map(|row| row.cells.clone()).collect())
            .unwrap_or_default()
    }

    /// Dead letter at this identity, if one was committed.
    pub fn dead_letter(
        &self,
        writer: &str,
        stream: &str,
        partition: i32,
        position: &StoredPosition,
        table: Option<&ObjectName>,
    ) -> Option<&Parked> {
        self.letters.get(&LetterKey {
            writer: writer.to_owned(),
            stream: stream.to_owned(),
            partition,
            position: position.frame.clone(),
            table: table.cloned(),
        })
    }

    /// How many dead letters are durable.
    pub fn letter_count(&self) -> usize {
        self.letters.len()
    }

    fn claim_now(&mut self, req: &ClaimRequest) -> Result<State, ClaimError> {
        if req
            .partitions
            .iter()
            .any(|(partition, _)| self.blocked.contains(partition))
        {
            return Err(ClaimError::Transient(driver(
                SQLSTATE_LOCK_TIMEOUT,
                RetryHint::Retryable,
                "lock_timeout",
            )));
        }

        let mut parts = Vec::with_capacity(req.partitions.len());
        for (partition, seed) in &req.partitions {
            let key = progress_key(&req.writer, &req.stream, *partition);
            let row = if let Some(existing) = self.progress.get_mut(&key) {
                existing.incarnation += 1;
                existing.clone()
            } else {
                let created = StoredFence {
                    position: seed.clone(),
                    incarnation: 1,
                };
                self.progress.insert(key, created.clone());
                created
            };
            parts.push(PartitionState {
                partition: *partition,
                position: row.position,
                incarnation: row.incarnation,
            });
        }
        Ok(State { parts })
    }

    /// The claim, then the delete of `writer`'s rows for unnamed streams, as one step.
    fn claim_detector_now(
        &mut self,
        writer: &str,
        requests: &[ClaimRequest],
    ) -> Result<Vec<State>, ClaimError> {
        if !writer.ends_with(".detector") || requests.iter().any(|req| req.writer != writer) {
            return Err(ClaimError::Permanent(driver(
                "",
                RetryHint::Permanent,
                "claim_detector_writer",
            )));
        }
        let mut states = Vec::with_capacity(requests.len());
        for request in requests {
            states.push(self.claim_now(request)?);
        }
        self.progress.retain(|key, _| {
            key.writer != writer || requests.iter().any(|request| request.stream == key.stream)
        });
        Ok(states)
    }

    async fn commit_now(&mut self, commit: &Commit<'_>) -> Result<Committed, CommitError> {
        self.take_early_fault()?;
        if commit.progress.is_none()
            && (!commit.parked.is_empty() || commit.before_commit.is_some())
        {
            return Err(permanent(None, String::new(), "internal"));
        }

        let mut staged = Staged {
            tables: self.tables.clone(),
            letters: self.letters.clone(),
            progress: self.progress.clone(),
        };
        let mut affected = 0u64;
        for ops in commit.tables {
            apply_ops(&mut staged.tables, ops, &mut affected)?;
        }
        if let Some(progress) = commit.progress {
            for parked in commit.parked {
                let key = LetterKey {
                    writer: progress.writer.clone(),
                    stream: progress.stream.clone(),
                    partition: parked.at.partition,
                    position: parked.at.at.frame.clone(),
                    table: parked.table.clone(),
                };
                staged.letters.entry(key).or_insert_with(|| parked.clone());
            }
            for part in &progress.parts {
                let key = progress_key(&progress.writer, &progress.stream, part.partition);
                let Some(row) = staged.progress.get_mut(&key) else {
                    return Err(CommitError::Fenced);
                };
                if row.incarnation != part.incarnation {
                    return Err(CommitError::Fenced);
                }
                row.position = Some(part.next.clone());
            }
        }

        if matches!(self.fault, Some(InjectedFault::ProgressStatement)) {
            self.fault = None;
            return Err(CommitError::Transient(driver(
                SQLSTATE_SERIALIZATION,
                RetryHint::Retryable,
                "transient",
            )));
        }
        if let Some(hook) = commit.before_commit {
            hook.before_commit()
                .await
                .map_err(CommitError::before_commit)?;
        }
        match self.fault.take() {
            Some(InjectedFault::CommitLanded) => {
                self.publish(staged);
                return Err(commit_lost());
            }
            Some(InjectedFault::CommitMissed) => return Err(commit_lost()),
            other => self.fault = other,
        }

        let rows_expected = rows_expected(commit.tables);
        self.publish(staged);
        Ok(Committed {
            rows_expected,
            rows_affected: affected,
        })
    }

    fn take_early_fault(&mut self) -> Result<(), CommitError> {
        match self.fault.clone() {
            Some(InjectedFault::BeforeCommit) => {
                self.fault = None;
                Err(CommitError::Transient(driver(
                    SQLSTATE_SERIALIZATION,
                    RetryHint::Retryable,
                    "transient",
                )))
            }
            Some(InjectedFault::Permanent { table }) => {
                self.fault = None;
                Err(permanent(
                    Some(table),
                    SQLSTATE_UNIQUE.to_owned(),
                    "permanent",
                ))
            }
            _ => Ok(()),
        }
    }

    fn publish(&mut self, staged: Staged) {
        self.tables = staged.tables;
        self.letters = staged.letters;
        self.progress = staged.progress;
    }
}

impl Ddl for FakeStore {
    fn discover(
        &mut self,
        table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send {
        self.discovers += 1;
        std::future::ready(Ok(self.relations.get(table).cloned()))
    }

    fn create_table(
        &mut self,
        _table: &ObjectName,
        _columns: &[LogicalColumn],
        _key: &[ColumnName],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        self.ddl_calls += 1;
        std::future::ready(Ok(()))
    }

    fn apply_columns(
        &mut self,
        _table: &ObjectName,
        _added: &[LogicalColumn],
        _widened: &[LogicalColumn],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        self.ddl_calls += 1;
        std::future::ready(Ok(()))
    }
}

impl Store for FakeStore {
    fn commit(
        &mut self,
        commit: &Commit<'_>,
    ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
        self.commit_now(commit)
    }
}

impl ProgressStore for FakeStore {
    fn claim(
        &mut self,
        req: &ClaimRequest,
    ) -> impl Future<Output = Result<State, ClaimError>> + Send {
        std::future::ready(self.claim_now(req))
    }

    fn claim_detector(
        &mut self,
        writer: &str,
        requests: Vec<ClaimRequest>,
    ) -> impl Future<Output = Result<Vec<State>, ClaimError>> + Send {
        std::future::ready(self.claim_detector_now(writer, &requests))
    }
}

impl FakeStore {
    /// The progress fence of [`Self::commit_key_index_now`]: every part's incarnation must match.
    fn check_fence(&self, progress: &Progress) -> Result<(), CommitError> {
        for part in &progress.parts {
            let key = progress_key(&progress.writer, &progress.stream, part.partition);
            match self.progress.get(&key) {
                Some(row) if row.incarnation == part.incarnation => {}
                _ => return Err(CommitError::Fenced),
            }
        }
        Ok(())
    }

    fn commit_key_index_now(
        &mut self,
        progress: &Progress,
        write: &KeyIndexWrite<'_>,
    ) -> Result<(), CommitError> {
        self.check_fence(progress)?;
        if matches!(self.fault, Some(InjectedFault::KeyIndexWrite)) {
            self.fault = None;
            return Err(commit_lost());
        }
        let mut staged = self
            .key_index
            .get(&write.table)
            .cloned()
            .unwrap_or_default();
        staged.apply(write)?;
        for part in &progress.parts {
            let key = progress_key(&progress.writer, &progress.stream, part.partition);
            if let Some(row) = self.progress.get_mut(&key) {
                row.position = Some(part.next.clone());
            }
        }
        self.key_index.insert(write.table, staged);
        Ok(())
    }
}

impl KeyIndexStore for FakeStore {
    fn key_head(
        &mut self,
        table: [u8; 16],
    ) -> impl Future<Output = Result<Option<i64>, WriteError>> + Send {
        std::future::ready(Ok(self.key_index.get(&table).and_then(|t| t.head)))
    }

    fn key_lookup(
        &mut self,
        table: [u8; 16],
        keys: &[&[u8]],
    ) -> impl Future<Output = Result<Vec<KeyEntry>, WriteError>> + Send {
        let found = self.key_index.get(&table).map_or_else(Vec::new, |t| {
            keys.iter()
                .filter_map(|key| {
                    t.entries.get(*key).map(|(file, pos)| KeyEntry {
                        key: key.to_vec(),
                        file: file.clone(),
                        pos: *pos,
                    })
                })
                .collect()
        });
        std::future::ready(Ok(found))
    }

    fn commit_key_index(
        &mut self,
        progress: &Progress,
        write: &KeyIndexWrite<'_>,
    ) -> impl Future<Output = Result<(), CommitError>> + Send {
        std::future::ready(self.commit_key_index_now(progress, write))
    }
}

fn driver(sqlstate: &str, retry_hint: RetryHint, redacted_message: &'static str) -> WriteError {
    WriteError::test_driver(sqlstate, retry_hint, redacted_message)
}

fn commit_lost() -> CommitError {
    CommitError::Transient(driver("", RetryHint::Retryable, "commit"))
}

fn permanent(
    table: Option<ObjectName>,
    sqlstate: String,
    redacted_message: &'static str,
) -> CommitError {
    CommitError::Permanent {
        table,
        sqlstate,
        redacted_message,
    }
}

fn progress_key(writer: &str, stream: &str, partition: i32) -> ProgressKey {
    ProgressKey {
        writer: writer.to_owned(),
        stream: stream.to_owned(),
        partition,
    }
}

fn apply_ops(
    tables: &mut HashMap<ObjectName, Vec<StoredRow>>,
    ops: &TableOps,
    affected: &mut u64,
) -> Result<(), CommitError> {
    let body = tables.entry(ops.table.clone()).or_default();
    for planned in &ops.ops {
        match &planned.op {
            Op::Upsert(row) => apply_upsert(body, ops, row, affected)?,
            Op::Delete(key) => {
                if ops.mode != ApplyMode::Upsert || key.len() != ops.key.len() {
                    return Err(permanent(
                        Some(ops.table.clone()),
                        String::new(),
                        "internal",
                    ));
                }
                if let Some(index) = find_row(body, &ops.key, key) {
                    body.remove(index);
                    *affected = affected.saturating_add(1);
                }
            }
        }
    }
    Ok(())
}

fn apply_upsert(
    body: &mut Vec<StoredRow>,
    ops: &TableOps,
    row: &[Value],
    affected: &mut u64,
) -> Result<(), CommitError> {
    if row.len() != ops.columns.len() {
        return Err(permanent(
            Some(ops.table.clone()),
            String::new(),
            "internal",
        ));
    }
    match ops.mode {
        ApplyMode::Insert => {
            body.push(StoredRow::new(ops, row));
            *affected = affected.saturating_add(1);
        }
        ApplyMode::Upsert => {
            let key = project_ops(ops, row)
                .ok_or_else(|| permanent(Some(ops.table.clone()), String::new(), "internal"))?;
            let stored = StoredRow::new(ops, row);
            if let Some(index) = find_row(body, &ops.key, &key) {
                body[index] = stored;
            } else {
                body.push(stored);
            }
            *affected = affected.saturating_add(1);
        }
        ApplyMode::DoNothing => {
            let key = project_ops(ops, row)
                .ok_or_else(|| permanent(Some(ops.table.clone()), String::new(), "internal"))?;
            if find_row(body, &ops.key, &key).is_none() {
                body.push(StoredRow::new(ops, row));
                *affected = affected.saturating_add(1);
            }
        }
    }
    Ok(())
}

impl StoredRow {
    fn new(ops: &TableOps, row: &[Value]) -> Self {
        Self {
            columns: ops
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            cells: row.to_vec(),
        }
    }
}

fn project_ops(ops: &TableOps, row: &[Value]) -> Option<Vec<Value>> {
    if ops.key.is_empty() {
        return None;
    }
    let mut cells = Vec::with_capacity(ops.key.len());
    for name in &ops.key {
        let index = ops.columns.iter().position(|column| &column.name == name)?;
        cells.push(row.get(index)?.clone());
    }
    Some(cells)
}

fn project(columns: &[ColumnName], cells: &[Value], key: &[ColumnName]) -> Option<Vec<Value>> {
    if key.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(key.len());
    for name in key {
        let index = columns.iter().position(|column| column == name)?;
        out.push(cells.get(index)?.clone());
    }
    Some(out)
}

fn find_row(body: &[StoredRow], key: &[ColumnName], want: &[Value]) -> Option<usize> {
    body.iter()
        .position(|stored| project(&stored.columns, &stored.cells, key).as_deref() == Some(want))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::write::{
        ApplyMode, LogicalColumn, LogicalType, Op, PartitionProgress, PlannedOp, Position,
        Progress, Reason, StoredPayload, batch_upserts,
    };

    fn detector_request(stream: &str, seed: Option<i64>) -> ClaimRequest {
        ClaimRequest {
            writer: "acme.detector".to_owned(),
            stream: stream.to_owned(),
            partitions: vec![(0, seed.map(|offset| stored_position(b"i", offset)))],
        }
    }

    #[tokio::test]
    async fn claim_detector_seeds_a_new_row_keeps_a_stored_one_and_deletes_unnamed_streams() {
        let mut store = FakeStore::new();
        let first = store
            .claim_detector(
                "acme.detector",
                vec![
                    detector_request("lake_a", Some(5)),
                    detector_request("lake_b", Some(9)),
                ],
            )
            .await
            .expect("first claim");
        assert_eq!(first[0].parts[0].position, Some(stored_position(b"i", 5)));
        assert_eq!(first[0].parts[0].incarnation, 1);

        let second = store
            .claim_detector("acme.detector", vec![detector_request("lake_a", Some(99))])
            .await
            .expect("second claim");
        assert_eq!(second[0].parts[0].position, Some(stored_position(b"i", 5)));
        assert_eq!(second[0].parts[0].incarnation, 2);

        // `lake_b` was not named: its row is gone, so a re-add starts at incarnation 1.
        let re_added = store
            .claim_detector("acme.detector", vec![detector_request("lake_b", Some(7))])
            .await
            .expect("re-add");
        assert_eq!(
            re_added[0].parts[0].position,
            Some(stored_position(b"i", 7))
        );
        assert_eq!(re_added[0].parts[0].incarnation, 1);
    }

    #[tokio::test]
    async fn claim_detector_with_no_requests_deletes_every_row_of_that_writer_only() {
        let mut store = FakeStore::new();
        store
            .claim_detector("acme.detector", vec![detector_request("lake_a", Some(5))])
            .await
            .expect("claim");
        let materializer = ClaimRequest {
            writer: "acme".to_owned(),
            stream: "lake_a".to_owned(),
            partitions: vec![(0, Some(stored_position(b"i", 1)))],
        };
        store
            .claim(&materializer)
            .await
            .expect("materializer claim");

        store
            .claim_detector("acme.detector", Vec::new())
            .await
            .expect("empty claim");

        let after = store
            .claim(&materializer)
            .await
            .expect("materializer again");
        assert_eq!(
            after.parts[0].incarnation, 2,
            "the materializer row survived"
        );
        let detector = store
            .claim_detector("acme.detector", vec![detector_request("lake_a", Some(3))])
            .await
            .expect("detector again");
        assert_eq!(
            detector[0].parts[0].incarnation, 1,
            "the detector row was deleted"
        );
    }

    #[tokio::test]
    async fn claim_detector_refuses_a_writer_without_the_suffix_or_a_request_for_another_writer() {
        let mut store = FakeStore::new();
        let plain = ClaimRequest {
            writer: "acme".to_owned(),
            ..detector_request("lake_a", None)
        };

        let wrong_writer = store.claim_detector("acme", vec![plain.clone()]).await;
        let foreign_request = store.claim_detector("acme.detector", vec![plain]).await;

        assert!(matches!(wrong_writer, Err(ClaimError::Permanent(_))));
        assert!(matches!(foreign_request, Err(ClaimError::Permanent(_))));
    }

    struct Hook {
        calls: std::sync::atomic::AtomicUsize,
        failure: Option<RetryHint>,
    }

    impl Hook {
        fn new(failure: Option<RetryHint>) -> Self {
            Self {
                calls: std::sync::atomic::AtomicUsize::new(0),
                failure,
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl crate::BeforeCommit for Hook {
        fn before_commit(
            &self,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), WriteError>> + Send + '_>> {
            Box::pin(async move {
                tokio::task::yield_now().await;
                self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                match self.failure {
                    None => Ok(()),
                    Some(hint) => Err(WriteError::test_driver("", hint, "private_payload")),
                }
            })
        }
    }

    #[tokio::test]
    async fn hook_runs_once_and_keeps_letters() {
        let mut store = FakeStore::new();
        let state = store.claim(&one(Some(SEED))).await.expect("claim");
        let progress = progress_at(&state, 10);
        let tables = [keyed("t", vec![row("id", "body")])];
        let mut parked = letter(4, Reason::WrongType, "bad value");
        parked.field = Some("temp".into());
        let hook = Hook::new(None);
        let commit = Commit {
            tables: &tables,
            parked: &[parked],
            progress: Some(&progress),
            before_commit: Some(&hook),
        };
        let written = store.commit(&commit).await.expect("commit");
        assert_eq!(hook.calls(), 1);
        assert_eq!(written.rows_affected, 1);
        assert_eq!(store.table_rows(&name("t")), vec![row("id", "body")]);
        assert_eq!(
            store
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(10))
        );
        assert_eq!(
            store
                .dead_letter(WRITER, STREAM, PARTITION, &at(4), Some(&name("t")))
                .expect("letter")
                .field
                .as_deref(),
            Some("temp")
        );
    }

    #[tokio::test]
    async fn hook_errors_keep_rows_letters_and_progress() {
        for hint in [RetryHint::Retryable, RetryHint::Permanent] {
            let mut store = FakeStore::new();
            let state = store.claim(&one(Some(SEED))).await.expect("claim");
            commit_sample(&mut store, &state, 10, "original", Reason::ParseFailure)
                .await
                .expect("baseline");
            let tables = [keyed("t1", vec![row("a", "changed")])];
            let parked = [letter(5, Reason::WrongType, "new letter")];
            let progress = progress_at(&state, 20);
            let hook = Hook::new(Some(hint));
            let err = store
                .commit(&Commit {
                    tables: &tables,
                    parked: &parked,
                    progress: Some(&progress),
                    before_commit: Some(&hook),
                })
                .await
                .expect_err("hook refused");
            match (hint, &err) {
                (RetryHint::Retryable, CommitError::Transient(err)) => {
                    assert_eq!(err.redacted_message(), "before_commit")
                }
                (
                    RetryHint::Permanent,
                    CommitError::Permanent {
                        table: None,
                        redacted_message: "before_commit",
                        ..
                    },
                ) => {}
                _ => panic!("wrong hook classification: {err:?}"),
            }
            assert!(!format!("{err:?}").contains("private_payload"));
            assert_eq!(hook.calls(), 1);
            assert_eq!(store.table_rows(&name("t1")), vec![row("a", "1")]);
            assert_eq!(store.letter_count(), 1);
            assert_eq!(
                store
                    .dead_letter(WRITER, STREAM, PARTITION, &at(4), Some(&name("t")))
                    .expect("original letter")
                    .reason,
                Reason::ParseFailure
            );
            assert_eq!(
                store
                    .fence(WRITER, STREAM, PARTITION)
                    .expect("fence")
                    .position,
                Some(at(10))
            );
        }
    }

    #[tokio::test]
    async fn hook_requires_successful_writes_and_fence() {
        let mut store = FakeStore::new();
        let state = store.claim(&one(Some(SEED))).await.expect("claim");
        let progress = progress_at(&state, 10);
        let hook = Hook::new(None);
        let mut commit = Commit {
            tables: &[],
            parked: &[],
            progress: None,
            before_commit: Some(&hook),
        };
        assert!(matches!(
            store.commit(&commit).await,
            Err(CommitError::Permanent { .. })
        ));
        let mut stale = progress.clone();
        stale.parts[0].incarnation = 0;
        commit.progress = Some(&stale);
        assert!(matches!(
            store.commit(&commit).await,
            Err(CommitError::Fenced)
        ));
        commit.progress = Some(&progress);
        store.inject(InjectedFault::ProgressStatement);
        assert!(matches!(
            store.commit(&commit).await,
            Err(CommitError::Transient(_))
        ));
        let broken = keyed("t", vec![vec![text("short row")]]);
        commit.tables = std::slice::from_ref(&broken);
        assert!(matches!(
            store.commit(&commit).await,
            Err(CommitError::Permanent { .. })
        ));
        assert_eq!(hook.calls(), 0);
        assert_eq!(store.letter_count(), 0);
        assert!(store.table_rows(&name("t")).is_empty());
        assert_eq!(
            store
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(SEED))
        );
        // A commit response can be lost after the hook has already run.
        let valid = keyed("t", vec![row("a", "body")]);
        commit.tables = std::slice::from_ref(&valid);
        store.inject(InjectedFault::CommitMissed);
        assert!(matches!(
            store.commit(&commit).await,
            Err(CommitError::Transient(_))
        ));
        assert_eq!(hook.calls(), 1);
        assert!(store.table_rows(&name("t")).is_empty());
    }

    fn at(offset: i64) -> StoredPosition {
        stored_position(b"i", offset)
    }

    const WRITER: &str = "sys.dest";
    const STREAM: &str = "topic";
    const PARTITION: i32 = 0;
    const SEED: i64 = 1;

    fn name(value: &str) -> ObjectName {
        ObjectName::new(value)
    }

    fn col(value: &str) -> ColumnName {
        ColumnName::new(value)
    }

    fn text(value: &str) -> Value {
        Value::Text(value.to_owned())
    }

    fn request(partitions: Vec<(i32, Option<i64>)>) -> ClaimRequest {
        ClaimRequest {
            writer: WRITER.to_owned(),
            stream: STREAM.to_owned(),
            partitions: partitions
                .into_iter()
                .map(|(partition, seed)| (partition, seed.map(at)))
                .collect(),
        }
    }

    fn one(seed: Option<i64>) -> ClaimRequest {
        request(vec![(PARTITION, seed)])
    }

    fn upsert(
        table: &str,
        key: &[&str],
        columns: &[(&str, LogicalType)],
        rows: Vec<Vec<Value>>,
    ) -> TableOps {
        TableOps {
            table: name(table),
            columns: columns
                .iter()
                .map(|(column, ty)| LogicalColumn::new(col(column), *ty))
                .collect(),
            key: key.iter().copied().map(col).collect(),
            mode: ApplyMode::Upsert,
            ops: batch_upserts(rows),
        }
    }

    fn row(id: &str, body: &str) -> Vec<Value> {
        vec![text(id), text(body)]
    }

    fn keyed(table: &str, rows: Vec<Vec<Value>>) -> TableOps {
        upsert(
            table,
            &["id"],
            &[("id", LogicalType::Varchar), ("body", LogicalType::Varchar)],
            rows,
        )
    }

    fn letter(offset: i64, reason: Reason, value: &str) -> Parked {
        Parked {
            field: None,
            at: Position {
                partition: PARTITION,
                at: at(offset),
            },
            timestamp_ms: Some(0),
            table: Some(name("t")),
            reason,
            key: None,
            value: Some(StoredPayload::Str(value.to_owned())),
        }
    }

    fn progress_at(state: &State, next: i64) -> Progress {
        Progress {
            writer: WRITER.to_owned(),
            stream: STREAM.to_owned(),
            parts: state
                .parts
                .iter()
                .map(|part| PartitionProgress {
                    partition: part.partition,
                    next: at(next),
                    incarnation: part.incarnation,
                })
                .collect(),
        }
    }

    async fn commit_sample(
        store: &mut FakeStore,
        state: &State,
        next: i64,
        parked_value: &str,
        reason: Reason,
    ) -> Result<Committed, CommitError> {
        let tables = vec![
            keyed("t1", vec![row("a", "1")]),
            keyed("t2", vec![row("b", "2")]),
        ];
        let parked = vec![letter(4, reason, parked_value)];
        let progress = progress_at(state, next);
        store
            .commit(&Commit {
                before_commit: None,
                tables: &tables,
                parked: &parked,
                progress: Some(&progress),
            })
            .await
    }

    #[tokio::test]
    async fn store_atomic_keeps_rows_letter_and_position() {
        let mut store = FakeStore::new();
        let state = store.claim(&one(Some(SEED))).await.expect("claim");
        let committed = commit_sample(&mut store, &state, 10, "one", Reason::ParseFailure)
            .await
            .expect("baseline");
        assert_eq!(
            committed,
            Committed {
                rows_expected: 2,
                rows_affected: 2,
            }
        );
        assert_eq!(store.table_rows(&name("t1")), vec![row("a", "1")]);
        assert_eq!(store.table_rows(&name("t2")), vec![row("b", "2")]);
        assert_eq!(store.letter_count(), 1);
        let parked = store
            .dead_letter(WRITER, STREAM, PARTITION, &at(4), Some(&name("t")))
            .expect("letter");
        assert_eq!(parked.reason, Reason::ParseFailure);
        assert_eq!(parked.value, Some(StoredPayload::Str("one".into())));
        assert_eq!(
            store
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(10))
        );

        commit_sample(&mut store, &state, 11, "two", Reason::NullKey)
            .await
            .expect("second");
        assert_eq!(store.letter_count(), 1);
        let parked = store
            .dead_letter(WRITER, STREAM, PARTITION, &at(4), Some(&name("t")))
            .expect("letter");
        assert_eq!(parked.reason, Reason::ParseFailure);
        assert_eq!(parked.value, Some(StoredPayload::Str("one".into())));
        assert_eq!(
            store
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(11))
        );
    }

    #[tokio::test]
    async fn store_atomic_progress_fault_keeps_nothing() {
        let mut store = FakeStore::new();
        let state = store.claim(&one(Some(SEED))).await.expect("claim");
        store.inject(InjectedFault::ProgressStatement);
        let err = commit_sample(&mut store, &state, 10, "one", Reason::ParseFailure)
            .await
            .expect_err("fault");
        assert!(matches!(err, CommitError::Transient(_)), "{err:?}");
        assert!(store.table_rows(&name("t1")).is_empty());
        assert!(store.table_rows(&name("t2")).is_empty());
        assert_eq!(store.letter_count(), 0);
        assert!(
            store
                .dead_letter(WRITER, STREAM, PARTITION, &at(4), Some(&name("t")))
                .is_none()
        );
        let fence = store.fence(WRITER, STREAM, PARTITION).expect("fence");
        assert_eq!(fence.position, Some(at(SEED)));
        assert_eq!(fence.incarnation, 1);
    }

    #[tokio::test]
    async fn store_atomic_before_commit_keeps_nothing() {
        let mut store = FakeStore::new();
        let state = store.claim(&one(Some(SEED))).await.expect("claim");
        store.inject(InjectedFault::BeforeCommit);
        let err = commit_sample(&mut store, &state, 10, "one", Reason::ParseFailure)
            .await
            .expect_err("before");
        assert!(matches!(err, CommitError::Transient(_)), "{err:?}");
        assert!(store.table_rows(&name("t1")).is_empty());
        assert_eq!(store.letter_count(), 0);
        assert_eq!(
            store
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(SEED))
        );
    }

    #[tokio::test]
    async fn store_claim_existing_row_bumps_incarnation_and_inserts_missing() {
        let mut store = FakeStore::new();
        store.claim(&one(Some(SEED))).await.expect("first");
        let again = store.claim(&one(Some(99))).await.expect("existing row");
        assert_eq!(again.parts[0].incarnation, 2);
        assert_eq!(again.parts[0].position, Some(at(SEED)));
        assert_eq!(
            store.fence(WRITER, STREAM, PARTITION),
            Some(StoredFence {
                position: Some(at(SEED)),
                incarnation: 2,
            })
        );

        let state = store
            .claim(&request(vec![(1, Some(3)), (PARTITION, Some(8))]))
            .await
            .expect("mixed");
        assert_eq!(state.parts[0].partition, 1);
        assert_eq!(state.parts[0].incarnation, 1);
        assert_eq!(state.parts[0].position, Some(at(3)));
        assert_eq!(state.parts[1].incarnation, 3);
        assert_eq!(state.parts[1].position, Some(at(SEED)));
    }

    #[tokio::test]
    async fn store_claim_blocked_partition_is_transient_and_others_claim() {
        let mut store = FakeStore::new();
        store.block_partition(PARTITION);
        let err = store.claim(&one(Some(SEED))).await.expect_err("blocked");
        assert!(
            matches!(err, ClaimError::Transient(ref inner) if inner.sqlstate() == SQLSTATE_LOCK_TIMEOUT),
            "{err:?}"
        );
        assert!(store.fence(WRITER, STREAM, PARTITION).is_none());

        let other = store
            .claim(&request(vec![(1, Some(7))]))
            .await
            .expect("other partition");
        assert_eq!(other.parts[0].partition, 1);
        assert_eq!(other.parts[0].incarnation, 1);
        assert_eq!(other.parts[0].position, Some(at(7)));
        assert!(store.fence(WRITER, STREAM, PARTITION).is_none());
    }

    #[tokio::test]
    async fn store_fence_later_claim_commits_and_earlier_rolls_back() {
        let mut store = FakeStore::new();
        let first = store.claim(&one(Some(SEED))).await.expect("A");
        let second = store.claim(&one(Some(99))).await.expect("B");
        assert_eq!(first.parts[0].incarnation, 1);
        assert_eq!(second.parts[0].incarnation, 2);
        assert_eq!(
            store
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(SEED))
        );

        let err = commit_sample(&mut store, &first, 10, "lost", Reason::ParseFailure)
            .await
            .expect_err("A fenced");
        assert!(matches!(err, CommitError::Fenced), "{err:?}");
        assert!(store.table_rows(&name("t1")).is_empty());
        assert_eq!(store.letter_count(), 0);
        assert_eq!(
            store
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(SEED))
        );

        commit_sample(&mut store, &second, 10, "kept", Reason::ParseFailure)
            .await
            .expect("B commits");
        assert_eq!(store.table_rows(&name("t1")), vec![row("a", "1")]);
        assert_eq!(store.letter_count(), 1);
        assert_eq!(
            store
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(10))
        );
    }

    #[tokio::test]
    async fn store_fence_one_mismatch_rolls_back_every_partition() {
        let mut store = FakeStore::new();
        let state = store
            .claim(&request(vec![(0, Some(SEED)), (1, Some(2))]))
            .await
            .expect("both");
        let tables = vec![keyed("t1", vec![row("a", "1")])];
        let progress = Progress {
            writer: WRITER.to_owned(),
            stream: STREAM.to_owned(),
            parts: vec![
                PartitionProgress {
                    partition: 0,
                    next: at(10),
                    incarnation: state.parts[0].incarnation,
                },
                PartitionProgress {
                    partition: 1,
                    next: at(10),
                    incarnation: 0,
                },
            ],
        };
        let err = store
            .commit(&Commit {
                before_commit: None,
                tables: &tables,
                parked: &[],
                progress: Some(&progress),
            })
            .await
            .expect_err("mismatch");
        assert!(matches!(err, CommitError::Fenced), "{err:?}");
        assert!(store.table_rows(&name("t1")).is_empty());
        assert_eq!(
            store.fence(WRITER, STREAM, 0).expect("p0").position,
            Some(at(SEED))
        );
        assert_eq!(
            store.fence(WRITER, STREAM, 1).expect("p1").position,
            Some(at(2))
        );
    }

    #[tokio::test]
    async fn store_order_later_offset_wins_without_a_version_guard() {
        let mut store = FakeStore::new();
        let state = store.claim(&one(Some(SEED))).await.expect("claim");
        let columns = [
            ("id", LogicalType::Varchar),
            ("body", LogicalType::Varchar),
            ("n", LogicalType::BigInt),
        ];
        let tables = vec![upsert(
            "t",
            &["id"],
            &columns,
            vec![
                vec![text("a"), text("old"), Value::BigInt(9)],
                vec![text("a"), text("new"), Value::BigInt(1)],
                vec![text("b"), text("stay"), Value::BigInt(0)],
            ],
        )];
        let progress = progress_at(&state, 10);
        store
            .commit(&Commit {
                before_commit: None,
                tables: &tables,
                parked: &[],
                progress: Some(&progress),
            })
            .await
            .expect("one flush");
        assert_eq!(
            store.table_rows(&name("t")),
            vec![
                vec![text("a"), text("new"), Value::BigInt(1)],
                vec![text("b"), text("stay"), Value::BigInt(0)],
            ]
        );

        let tables = vec![upsert(
            "t",
            &["id"],
            &columns,
            vec![vec![text("a"), text("later"), Value::BigInt(0)]],
        )];
        let progress = progress_at(&state, 11);
        store
            .commit(&Commit {
                before_commit: None,
                tables: &tables,
                parked: &[],
                progress: Some(&progress),
            })
            .await
            .expect("second flush");
        assert_eq!(
            store.table_rows(&name("t")),
            vec![
                vec![text("a"), text("later"), Value::BigInt(0)],
                vec![text("b"), text("stay"), Value::BigInt(0)],
            ]
        );
    }

    #[tokio::test]
    async fn store_order_do_nothing_keeps_the_first_row() {
        let mut store = FakeStore::new();
        let state = store.claim(&one(Some(SEED))).await.expect("claim");
        let mut ops = keyed("t", vec![row("a", "first"), row("a", "second")]);
        ops.mode = ApplyMode::DoNothing;
        let progress = progress_at(&state, 10);
        let committed = store
            .commit(&Commit {
                before_commit: None,
                tables: &[ops],
                parked: &[],
                progress: Some(&progress),
            })
            .await
            .expect("do nothing");
        assert_eq!(committed.rows_expected, 2);
        assert_eq!(committed.rows_affected, 1);
        assert_eq!(store.table_rows(&name("t")), vec![row("a", "first")]);

        let mut again = keyed("t", vec![row("a", "third")]);
        again.mode = ApplyMode::DoNothing;
        let progress = progress_at(&state, 11);
        store
            .commit(&Commit {
                before_commit: None,
                tables: &[again],
                parked: &[],
                progress: Some(&progress),
            })
            .await
            .expect("second");
        assert_eq!(store.table_rows(&name("t")), vec![row("a", "first")]);
    }

    #[tokio::test]
    async fn store_commit_lost_after_rows_and_before_rows() {
        let mut missed = FakeStore::new();
        let state = missed.claim(&one(None)).await.expect("claim");
        assert_eq!(
            missed
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            None
        );
        missed.inject(InjectedFault::CommitMissed);
        let err = commit_sample(&mut missed, &state, 8, "x", Reason::ParseFailure)
            .await
            .expect_err("not landed");
        assert!(matches!(err, CommitError::Transient(_)), "{err:?}");
        assert!(missed.table_rows(&name("t1")).is_empty());
        assert_eq!(missed.letter_count(), 0);
        assert_eq!(
            missed
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            None
        );

        let mut landed = FakeStore::new();
        let state = landed.claim(&one(None)).await.expect("claim");
        landed.inject(InjectedFault::CommitLanded);
        let err = commit_sample(&mut landed, &state, 8, "x", Reason::ParseFailure)
            .await
            .expect_err("landed");
        assert!(matches!(err, CommitError::Transient(_)), "{err:?}");
        assert_eq!(landed.table_rows(&name("t1")), vec![row("a", "1")]);
        assert_eq!(landed.letter_count(), 1);
        assert_eq!(
            landed
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(8))
        );
    }

    #[tokio::test]
    async fn store_permanent_names_the_table_and_keeps_nothing() {
        let mut store = FakeStore::new();
        let state = store.claim(&one(Some(SEED))).await.expect("claim");
        store.inject(InjectedFault::Permanent { table: name("t1") });
        let err = commit_sample(&mut store, &state, 10, "x", Reason::ParseFailure)
            .await
            .expect_err("permanent");
        match err {
            CommitError::Permanent { table, .. } => assert_eq!(table, Some(name("t1"))),
            other => panic!("{other:?}"),
        }
        assert!(store.table_rows(&name("t1")).is_empty());
        assert_eq!(store.letter_count(), 0);
        assert_eq!(
            store
                .fence(WRITER, STREAM, PARTITION)
                .expect("fence")
                .position,
            Some(at(SEED))
        );
    }

    fn delete_op(key: Vec<Value>) -> PlannedOp {
        PlannedOp {
            at: Position {
                partition: PARTITION,
                at: at(0),
            },
            timestamp_ms: 0,
            op: Op::Delete(key),
            key: None,
            value: None,
        }
    }

    async fn commit_tables(
        store: &mut FakeStore,
        tables: &[TableOps],
    ) -> Result<Committed, CommitError> {
        store
            .commit(&Commit {
                before_commit: None,
                tables,
                parked: &[],
                progress: None,
            })
            .await
    }

    #[tokio::test]
    async fn ops_upsert_then_delete_removes_the_key() {
        let mut store = FakeStore::new();
        let mut table = keyed("orders", vec![]);
        table.ops = batch_upserts([row("k", "v")]);
        table.ops.push(delete_op(vec![text("k")]));
        commit_tables(&mut store, &[table]).await.expect("commit");
        assert!(store.table_rows(&name("orders")).is_empty());
    }

    #[tokio::test]
    async fn ops_delete_then_upsert_keeps_the_key() {
        let mut store = FakeStore::new();
        let mut table = keyed("orders", vec![]);
        table.ops = vec![delete_op(vec![text("k")])];
        table.ops.extend(batch_upserts([row("k", "v")]));
        commit_tables(&mut store, &[table]).await.expect("commit");
        assert_eq!(store.table_rows(&name("orders")), vec![row("k", "v")]);
    }

    #[tokio::test]
    async fn ops_delete_on_insert_writes_nothing() {
        let mut store = FakeStore::new();
        commit_tables(&mut store, &[keyed("orders", vec![row("k", "old")])])
            .await
            .expect("seed");
        let mut table = keyed("orders", vec![]);
        table.mode = ApplyMode::Insert;
        table.ops = batch_upserts([row("n", "new")]);
        table.ops.push(delete_op(vec![text("k")]));
        let err = commit_tables(&mut store, &[table])
            .await
            .expect_err("insert delete");
        assert!(
            matches!(err, CommitError::Permanent { table: Some(ref name), .. } if name.as_str() == "orders"),
            "{err:?}"
        );
        assert_eq!(store.table_rows(&name("orders")), vec![row("k", "old")]);
    }
}

#[cfg(test)]
mod key_index_tests {
    use super::*;
    use crate::write::PartitionProgress;

    const TABLE: [u8; 16] = [1; 16];

    fn entry(key: &[u8], file: &str, pos: i64) -> KeyEntry {
        KeyEntry {
            key: key.to_vec(),
            file: file.to_owned(),
            pos,
        }
    }

    fn write(table: [u8; 16]) -> KeyIndexWrite<'static> {
        KeyIndexWrite {
            table,
            reset: false,
            clear_rows: &[],
            clear_keys: &[],
            set: &[],
            drop_files: &[],
            snapshot_id: None,
        }
    }

    async fn claimed(store: &mut FakeStore) -> Progress {
        let state = store
            .claim(&ClaimRequest {
                writer: "w".to_owned(),
                stream: "s".to_owned(),
                partitions: vec![(0, Some(stored_position(b"i", 0)))],
            })
            .await
            .expect("claim");
        Progress {
            writer: "w".to_owned(),
            stream: "s".to_owned(),
            parts: vec![PartitionProgress {
                partition: 0,
                next: stored_position(b"i", 1),
                incarnation: state.parts[0].incarnation,
            }],
        }
    }

    #[tokio::test]
    async fn a_fenced_write_changes_nothing_and_a_fault_after_the_fence_writes_nothing() {
        let mut store = FakeStore::new();
        let stale = claimed(&mut store).await;
        let live = claimed(&mut store).await;
        let set = [entry(b"a", "f1", 0)];
        let put = KeyIndexWrite {
            set: &set,
            snapshot_id: Some(1),
            ..write(TABLE)
        };

        let fenced = store.commit_key_index(&stale, &put).await;
        assert!(matches!(fenced, Err(CommitError::Fenced)), "{fenced:?}");
        assert!(store.key_entries(TABLE).is_empty());

        store.inject(InjectedFault::KeyIndexWrite);
        assert!(store.commit_key_index(&live, &put).await.is_err());
        assert!(store.key_entries(TABLE).is_empty());
        assert_eq!(store.key_head(TABLE).await.expect("head"), None);

        store.commit_key_index(&live, &put).await.expect("retry");
        assert_eq!(store.key_entries(TABLE), set);
        assert_eq!(store.key_head(TABLE).await.expect("head"), Some(1));
    }

    #[tokio::test]
    async fn steps_run_in_order_and_conflicts_are_permanent_and_leave_the_index_intact() {
        let mut store = FakeStore::new();
        let progress = claimed(&mut store).await;
        let seed = [entry(b"a", "f1", 0), entry(b"b", "f1", 1)];
        let put = |set: &'static [KeyEntry]| KeyIndexWrite {
            set,
            ..write(TABLE)
        };
        let seed: &'static [KeyEntry] = Box::leak(Box::new(seed));
        store
            .commit_key_index(&progress, &put(seed))
            .await
            .expect("seed");

        let clash: &'static [KeyEntry] = Box::leak(Box::new([entry(b"z", "f1", 0)]));
        let err = store.commit_key_index(&progress, &put(clash)).await;
        assert!(
            matches!(
                err,
                Err(CommitError::Permanent {
                    redacted_message: KEY_INDEX_CONFLICT,
                    ..
                })
            ),
            "{err:?}"
        );
        let live_file = KeyIndexWrite {
            drop_files: &["f1"],
            ..write(TABLE)
        };
        let err = store.commit_key_index(&progress, &live_file).await;
        assert!(matches!(err, Err(CommitError::Permanent { .. })), "{err:?}");
        assert_eq!(
            store.key_entries(TABLE),
            seed,
            "a refused write changes nothing"
        );

        let found = store
            .key_lookup(TABLE, &[b"b", b"absent"])
            .await
            .expect("lookup");
        assert_eq!(found, [entry(b"b", "f1", 1)]);

        let reset = KeyIndexWrite {
            reset: true,
            ..write(TABLE)
        };
        store
            .commit_key_index(&progress, &reset)
            .await
            .expect("reset");
        assert!(store.key_entries(TABLE).is_empty());
    }
}
