// SPDX-License-Identifier: Apache-2.0
//! Test doubles: a scripted handler and a scripted log. Behind `test-util`.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream;
use stair_log::{
    ConsumerId, LogError, LogRead, Partition, Position, ReadFrom, Record, RecordStream, StreamId,
};

use crate::handler::MessageHandler;

/// The failure a [`FakeHandler`] returns.
#[derive(Debug, thiserror::Error)]
#[error("fake handler failure")]
pub struct FakeError;

/// What one scripted `handle` or `flush` returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FakeOutcome {
    /// `Ok(())`.
    Ok,
    /// `Err(FakeError)`.
    Fail,
}

/// A [`MessageHandler`] that answers from a script and records every call.
#[derive(Debug, Default)]
pub struct FakeHandler {
    handles: VecDeque<FakeOutcome>,
    flushes: VecDeque<FakeOutcome>,
    handled: Vec<Record>,
    flushed: Vec<Vec<(Partition, Position)>>,
}

impl FakeHandler {
    /// Answers `Ok` to everything.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Queue the answers of the next `handle` calls. Later calls answer `Ok`.
    #[must_use]
    pub fn on_handle(mut self, outcomes: impl IntoIterator<Item = FakeOutcome>) -> Self {
        self.handles.extend(outcomes);
        self
    }

    /// Queue the answers of the next `flush` calls. Later calls answer `Ok`.
    #[must_use]
    pub fn on_flush(mut self, outcomes: impl IntoIterator<Item = FakeOutcome>) -> Self {
        self.flushes.extend(outcomes);
        self
    }

    /// Every record passed to `handle`, in order, failed calls included.
    #[must_use]
    pub fn handled(&self) -> &[Record] {
        &self.handled
    }

    /// The boundaries of every `flush`, in order, failed calls included.
    #[must_use]
    pub fn flushed(&self) -> &[Vec<(Partition, Position)>] {
        &self.flushed
    }
}

impl MessageHandler for FakeHandler {
    type Error = FakeError;

    fn handle(&mut self, record: Record) -> impl Future<Output = Result<(), FakeError>> + Send {
        self.handled.push(record);
        let outcome = self.handles.pop_front().unwrap_or(FakeOutcome::Ok);
        std::future::ready(match outcome {
            FakeOutcome::Ok => Ok(()),
            FakeOutcome::Fail => Err(FakeError),
        })
    }

    fn flush(
        &mut self,
        next: &[(Partition, Position)],
    ) -> impl Future<Output = Result<(), FakeError>> + Send {
        self.flushed.push(next.to_vec());
        let outcome = self.flushes.pop_front().unwrap_or(FakeOutcome::Ok);
        std::future::ready(match outcome {
            FakeOutcome::Ok => Ok(()),
            FakeOutcome::Fail => Err(FakeError),
        })
    }
}

/// A record at ordinal `n` on `partition`; its `next` is ordinal `n + 1`.
///
/// # Panics
///
/// Never in practice: the parts are far below the position part limit.
#[must_use]
pub fn scripted_record(partition: Partition, n: u8) -> Record {
    let at = |ordinal: u8| {
        Position::new(
            Bytes::from_static(b"scripted"),
            Bytes::from(vec![ordinal]),
            Bytes::new(),
        )
        .expect("a short position")
    };
    Record {
        partition,
        position: at(n),
        next: at(n + 1),
        key: Bytes::new(),
        value: Some(Bytes::from_static(b"v")),
    }
}

/// One step of a stream script.
#[derive(Debug, Clone)]
pub enum ScriptStep {
    /// Yield these records, in order.
    Records(Vec<Record>),
    /// As the first step of a script: the open fails with this error. After other steps: the
    /// stream yields this error and yields nothing more.
    Err(LogError),
    /// Yield nothing more and stay pending.
    Stall,
}

#[derive(Default)]
struct Script {
    streams: BTreeMap<Partition, VecDeque<Vec<ScriptStep>>>,
    reads: Vec<(Partition, ReadFrom)>,
    end_calls: usize,
}

/// A [`LogRead`] that answers each `read` from the next script queued for its partition.
///
/// `MemLog` faults apply to the next `append` only and cannot fail a read (P2.4b B-C3). A `read`
/// with no script stalls.
pub struct ScriptedLog {
    state: Mutex<Script>,
    end: Vec<(Partition, Position)>,
}

impl ScriptedLog {
    /// A log whose `end_positions` is `end`.
    #[must_use]
    pub fn new(end: Vec<(Partition, Position)>) -> Self {
        Self {
            state: Mutex::default(),
            end,
        }
    }

    /// Queue the script of the next `read` of `partition`.
    pub fn script(&self, partition: Partition, steps: Vec<ScriptStep>) {
        self.lock()
            .streams
            .entry(partition)
            .or_default()
            .push_back(steps);
    }

    /// Every `read` call, in order.
    #[must_use]
    pub fn reads(&self) -> Vec<(Partition, ReadFrom)> {
        self.lock().reads.clone()
    }

    /// How often `end_positions` was called.
    #[must_use]
    pub fn end_calls(&self) -> usize {
        self.lock().end_calls
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Script> {
        self.state.lock().expect("script lock")
    }
}

#[async_trait]
impl LogRead for ScriptedLog {
    async fn read(
        &self,
        _stream: &StreamId,
        partition: Partition,
        from: ReadFrom,
    ) -> Result<RecordStream, LogError> {
        let steps = {
            let mut state = self.lock();
            state.reads.push((partition, from));
            state
                .streams
                .get_mut(&partition)
                .and_then(VecDeque::pop_front)
                .unwrap_or_else(|| vec![ScriptStep::Stall])
        };
        if let Some(ScriptStep::Err(err)) = steps.first() {
            return Err(err.clone());
        }
        let mut items = Vec::new();
        for step in steps {
            match step {
                ScriptStep::Records(records) => items.extend(records.into_iter().map(Ok)),
                ScriptStep::Err(err) => {
                    items.push(Err(err));
                    break;
                }
                ScriptStep::Stall => break,
            }
        }
        Ok(stream::iter(items).chain(stream::pending()).boxed())
    }

    async fn start_positions(
        &self,
        _stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        Ok(Vec::new())
    }

    async fn end_positions(
        &self,
        _stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.lock().end_calls += 1;
        Ok(self.end.clone())
    }

    async fn report_progress(
        &self,
        _consumer: &ConsumerId,
        _stream: &StreamId,
        _partition: Partition,
        _boundary: &Position,
    ) -> Result<(), LogError> {
        Ok(())
    }

    fn chained(&self) -> bool {
        false
    }
}
