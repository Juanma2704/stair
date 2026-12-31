// SPDX-License-Identifier: Apache-2.0
//! Five-minute windows, a bounded buffer and at-least-once sends (architecture D4, PD4).

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::mem;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use uuid::Uuid;

use crate::counter::Counters;
use crate::event::{Kind, Producer, Timestamp, UsageEvent};
use crate::id::requests_id;
use crate::metrics;
use crate::unit::Unit;

const WINDOW_SECONDS: i64 = 300;
const MAX_BUFFERED_WINDOWS: usize = 12;
const MAX_EVENTS_PER_REPORT: usize = 1_000;
const CLOSE_BUDGET: Duration = Duration::from_secs(10);

pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        SystemTime::now().into()
    }
}

/// Why the controller will never accept an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RefusalReason {
    UnitNotForCaller,
    OrgNotServed,
    OrgUnknown,
    ValueOverCeiling,
    Malformed,
}

/// One refused event, by its position in the reported slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub index: usize,
    pub reason: RefusalReason,
}

/// The report did not reach the store; the same events are sent again later.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinkError(pub String);

impl fmt::Display for SinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "usage report failed: {}", self.0)
    }
}

impl std::error::Error for SinkError {}

#[async_trait]
pub trait UsageSink: Send + Sync {
    /// Stores `events` and answers the ones refused. Every other event is stored.
    async fn report(&self, events: &[UsageEvent]) -> Result<Vec<Refusal>, SinkError>;
}

/// What one flush did.
#[derive(Debug, Default)]
pub struct FlushReport {
    /// Events the sink stored.
    pub sent: usize,
    /// Events the sink refused; they are not sent again.
    pub refused: Vec<(Uuid, RefusalReason)>,
    /// Events lost because the buffer was full, by unit.
    pub dropped: BTreeMap<Unit, u64>,
    /// The failure that stopped the send, if one did.
    pub error: Option<SinkError>,
}

impl FlushReport {
    /// Warns when the flush lost, refused or could not send events.
    pub fn warn_on_loss(&self) {
        let dropped: u64 = self.dropped.values().sum();
        if dropped == 0 && self.refused.is_empty() && self.error.is_none() {
            return;
        }
        tracing::warn!(
            dropped,
            refused = self.refused.len(),
            error = self.error.as_ref().map(tracing::field::display),
            "usage report was not fully stored"
        );
    }
}

struct Buffer {
    window_start: Timestamp,
    /// Sealed windows, oldest first.
    windows: VecDeque<Vec<UsageEvent>>,
}

pub struct Flusher {
    counters: Arc<Counters>,
    producer: Producer,
    sink: Arc<dyn UsageSink>,
    clock: Arc<dyn Clock>,
    /// Events pushed since the last seal. Separate from `buffer` so `push` never waits on a send.
    pushed: Mutex<Vec<UsageEvent>>,
    buffer: tokio::sync::Mutex<Buffer>,
}

impl Flusher {
    #[must_use]
    pub fn new(
        counters: Arc<Counters>,
        producer: Producer,
        sink: Arc<dyn UsageSink>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        // A producer builds its flusher at boot, so the families are on the first scrape.
        metrics::init();
        let window_start = window_floor(clock.now());
        Self {
            counters,
            producer,
            sink,
            clock,
            pushed: Mutex::new(Vec::new()),
            buffer: tokio::sync::Mutex::new(Buffer {
                window_start,
                windows: VecDeque::new(),
            }),
        }
    }

    /// Queues a run or storage event for the next window.
    pub fn push(&self, event: UsageEvent) {
        self.pushed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
    }

    /// Seals the window if a five-minute mark has passed, then sends what is buffered.
    pub async fn tick(&self) -> FlushReport {
        let mut buffer = self.buffer.lock().await;
        let mut report = FlushReport::default();
        let stop = window_floor(self.clock.now());
        if stop > buffer.window_start {
            self.seal(&mut buffer, stop, &mut report);
        }
        self.send(&mut buffer, &mut report).await;
        report
    }

    /// Seals the open window and sends, giving up after 10 seconds.
    pub async fn close(self) -> FlushReport {
        let mut buffer = self.buffer.lock().await;
        let mut report = FlushReport::default();
        let stop = self.clock.now().max(buffer.window_start);
        self.seal(&mut buffer, stop, &mut report);
        let sent_in_time = tokio::time::timeout(CLOSE_BUDGET, self.send(&mut buffer, &mut report));
        if sent_in_time.await.is_err() {
            report.error = Some(SinkError("close budget elapsed".to_owned()));
        }
        report
    }

    fn seal(&self, buffer: &mut Buffer, stop: Timestamp, report: &mut FlushReport) {
        let start = mem::replace(&mut buffer.window_start, stop);
        let mut window =
            mem::take(&mut *self.pushed.lock().unwrap_or_else(PoisonError::into_inner));
        window.extend(
            self.counters
                .take()
                .into_iter()
                .map(|(org, classes)| UsageEvent {
                    event_id: requests_id(&self.producer.instance, &org, start),
                    org,
                    unit: Unit::Requests,
                    kind: Kind::Incremental { start, stop },
                    value: classes.values().sum(),
                    classes: Some(classes),
                    subject: None,
                    producer: self.producer,
                }),
        );
        if window.is_empty() {
            return;
        }
        buffer.windows.push_back(window);
        while buffer.windows.len() > MAX_BUFFERED_WINDOWS {
            for event in buffer.windows.pop_front().into_iter().flatten() {
                *report.dropped.entry(event.unit).or_default() += 1;
                metrics::dropped(event.unit);
            }
        }
    }

    async fn send(&self, buffer: &mut Buffer, report: &mut FlushReport) {
        while let Some(window) = buffer.windows.front_mut() {
            let count = window.len().min(MAX_EVENTS_PER_REPORT);
            // Events leave the buffer only after the answer, so a cancelled send loses nothing.
            let refusals = match self.sink.report(&window[..count]).await {
                Ok(refusals) => refusals,
                Err(error) => {
                    report.error = Some(error);
                    return;
                }
            };
            let refused: BTreeMap<usize, RefusalReason> = refusals
                .into_iter()
                .filter(|refusal| refusal.index < count)
                .map(|refusal| (refusal.index, refusal.reason))
                .collect();
            report.sent += count - refused.len();
            for (index, event) in window[..count].iter().enumerate() {
                match refused.get(&index) {
                    Some(&reason) => metrics::refused(event.unit, reason),
                    None => metrics::flushed(event.unit),
                }
            }
            report.refused.extend(
                refused
                    .into_iter()
                    .map(|(index, reason)| (window[index].event_id, reason)),
            );
            window.drain(..count);
            if window.is_empty() {
                buffer.windows.pop_front();
            }
        }
    }
}

/// How long until the next five-minute clock mark, where a window seals.
#[must_use]
pub fn until_next_window(now: SystemTime) -> Duration {
    let window = Duration::from_secs(WINDOW_SECONDS.unsigned_abs());
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let into_window = since_epoch.as_nanos() % window.as_nanos();
    // The remainder is below one window, which fits `u64` nanoseconds.
    window - Duration::from_nanos(u64::try_from(into_window).unwrap_or_default())
}

/// The five-minute clock mark at or before `time`.
fn window_floor(time: Timestamp) -> Timestamp {
    let seconds = time.timestamp();
    Timestamp::from_timestamp(seconds - seconds.rem_euclid(WINDOW_SECONDS), 0).unwrap_or(time)
}

#[cfg(test)]
mod tests;
