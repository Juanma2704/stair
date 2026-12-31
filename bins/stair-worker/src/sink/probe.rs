// SPDX-License-Identifier: Apache-2.0
//! A recording progress store for the Sink tests: shared fences, an order log and one injected failure.

use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;

use std::collections::BTreeMap;

use stair_bridge::{
    ClaimError, ClaimRequest, ColumnName, Commit, CommitError, Committed, Ddl, DiscoveredColumn,
    LogicalColumn, ObjectName, PartitionState, ProgressStore, State, Store, StoredPosition,
    WriteError,
};

/// `(incarnation, position)`.
type ProbeFence = (i64, Option<StoredPosition>);

struct ProbeState {
    order: Arc<Mutex<Vec<&'static str>>>,
    label: &'static str,
    fail_write: Mutex<Option<WriteError>>,
    fences: Mutex<BTreeMap<(String, String, i32), ProbeFence>>,
}

impl ProbeState {
    fn take_fail(&self) -> Option<WriteError> {
        self.fail_write.lock().expect("fail_write").take()
    }
}

#[derive(Clone)]
pub(crate) struct ProbeFactory {
    state: Arc<ProbeState>,
}

impl ProbeFactory {
    pub(crate) fn new(label: &'static str, order: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self {
            state: Arc::new(ProbeState {
                order,
                label,
                fail_write: Mutex::new(None),
                fences: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    pub(crate) fn fail_write(&self, err: WriteError) {
        *self.state.fail_write.lock().expect("fail_write") = Some(err);
    }
}

impl Ddl for ProbeFactory {
    fn discover(
        &mut self,
        _table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send {
        if let Some(err) = self.state.take_fail() {
            return std::future::ready(Err(err));
        }
        std::future::ready(Ok(None))
    }

    fn create_table(
        &mut self,
        _table: &ObjectName,
        _columns: &[LogicalColumn],
        _key: &[ColumnName],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        if let Some(err) = self.state.take_fail() {
            return std::future::ready(Err(err));
        }
        std::future::ready(Ok(()))
    }

    fn apply_columns(
        &mut self,
        _table: &ObjectName,
        _added: &[LogicalColumn],
        _widened: &[LogicalColumn],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        if let Some(err) = self.state.take_fail() {
            return std::future::ready(Err(err));
        }
        std::future::ready(Ok(()))
    }
}

impl Store for ProbeFactory {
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
        if let Some(err) = self.state.take_fail() {
            return std::future::ready(Err(CommitError::from(err)));
        }
        let rows = commit
            .tables
            .iter()
            .map(|ops| u64::try_from(ops.ops.len()).unwrap_or(u64::MAX))
            .fold(0u64, u64::saturating_add);
        self.state
            .order
            .lock()
            .expect("order")
            .push(self.state.label);
        std::future::ready(Ok(Committed {
            rows_expected: rows,
            rows_affected: rows,
        }))
    }
}

impl ProgressStore for ProbeFactory {
    fn claim(
        &mut self,
        req: &ClaimRequest,
    ) -> impl Future<Output = Result<State, ClaimError>> + Send {
        let mut fences = self.state.fences.lock().expect("fences");
        let mut parts = Vec::with_capacity(req.partitions.len());
        for (partition, seed) in &req.partitions {
            let key = (req.writer.clone(), req.stream.clone(), *partition);
            let row = if let Some(existing) = fences.get_mut(&key) {
                existing.0 = existing.0.saturating_add(1);
                existing.clone()
            } else {
                let created = (1, seed.clone());
                fences.insert(key, created.clone());
                created
            };
            parts.push(PartitionState {
                partition: *partition,
                position: row.1,
                incarnation: row.0,
            });
        }
        std::future::ready(Ok(State { parts }))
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
