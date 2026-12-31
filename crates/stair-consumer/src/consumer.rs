// SPDX-License-Identifier: Apache-2.0
//! The poll loop: one `select!` over cancel, the reopen timer, the flush timer and the streams.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::{SelectAll, select_all};
use rand::Rng;
use stair_log::{LogError, LogRead, Partition, ReadFrom, Record, RecordStream, StreamId};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

use crate::config::{Assignment, ColdStart, LoopConfig};
use crate::handler::MessageHandler;
use crate::pending::Pending;

/// Why the loop ended.
#[derive(Debug, thiserror::Error)]
pub enum LoopError<E: std::error::Error + 'static> {
    /// The handler failed: a `handle`, or a `flush` the loop could not make durable.
    #[error("handler failed")]
    Handler(#[source] E),
    /// The log refused a read or an open, and the refusal is not transient.
    #[error("log failed")]
    Log(#[source] LogError),
}

struct Assigned {
    stream: StreamId,
    partitions: Vec<Partition>,
}

struct Reopen {
    /// The wait that was armed; the next failed reopen doubles it.
    delay: Duration,
    at: Instant,
}

/// One stream, one handler, one set of partitions.
pub struct ConsumerLoop<R, H> {
    log: Arc<R>,
    handler: H,
    config: LoopConfig,
    assigned: Option<Assigned>,
    pending: Pending,
    /// The `ReadFrom` each partition was first opened at: where a reopen starts when no record
    /// was handled since.
    opened: BTreeMap<Partition, ReadFrom>,
    streams: SelectAll<RecordStream>,
    reopen: Option<Reopen>,
    next_flush: Instant,
}

impl<R: LogRead, H: MessageHandler> ConsumerLoop<R, H> {
    /// Draws the first flush deadline once, uniform in `[0, commit_interval)`. Opens nothing.
    pub fn new(log: Arc<R>, handler: H, config: LoopConfig, rng: &mut impl Rng) -> Self {
        let jitter = config.commit_interval.mul_f64(rng.random_range(0.0..1.0));
        Self {
            log,
            handler,
            config,
            assigned: None,
            pending: Pending::new(),
            opened: BTreeMap::new(),
            streams: select_all(Vec::new()),
            reopen: None,
            next_flush: Instant::now() + jitter,
        }
    }

    /// Open each assigned partition: at its resume boundary, else at the cold start. A resume
    /// key outside the partitions is ignored. `end_positions` is called here and nowhere else.
    ///
    /// # Errors
    ///
    /// [`LoopError::Log`] for any refused open, `Unavailable` and `UnknownStream` included.
    pub async fn assign(&mut self, assignment: &Assignment) -> Result<(), LoopError<H::Error>> {
        for partition in assignment.resume.keys() {
            if !assignment.partitions.contains(partition) {
                tracing::warn!(
                    partition = partition.index(),
                    "resume boundary for an unassigned partition ignored"
                );
            }
        }
        let needs_end = self.config.cold_start == ColdStart::End
            && assignment
                .partitions
                .iter()
                .any(|partition| !assignment.resume.contains_key(partition));
        let end = if needs_end {
            self.log
                .end_positions(&assignment.stream)
                .await
                .map_err(LoopError::Log)?
        } else {
            Vec::new()
        };
        let mut opened = BTreeMap::new();
        for partition in &assignment.partitions {
            let from = match assignment.resume.get(partition) {
                Some(boundary) => ReadFrom::At(boundary.clone()),
                None if needs_end => {
                    let (_, boundary) = end
                        .iter()
                        .find(|(listed, _)| listed == partition)
                        .ok_or(LoopError::Log(LogError::UnknownPartition))?;
                    ReadFrom::At(boundary.clone())
                }
                None => ReadFrom::Start,
            };
            opened.insert(*partition, from);
        }
        let streams = Self::open(&self.log, &assignment.stream, &opened).await?;
        self.opened = opened;
        self.streams = streams;
        self.assigned = Some(Assigned {
            stream: assignment.stream.clone(),
            partitions: assignment.partitions.clone(),
        });
        Ok(())
    }

    /// Run until cancel (`Ok`) or the first error. Cancel is never observed inside `handle` or
    /// `flush`.
    ///
    /// # Errors
    ///
    /// [`LoopError::Handler`] for a failed `handle` or `flush`, [`LoopError::Log`] for a log
    /// error that is not transient.
    pub async fn run(&mut self, cancel: &CancellationToken) -> Result<(), LoopError<H::Error>> {
        loop {
            let reopen_at = self.reopen.as_ref().map(|reopen| reopen.at);
            let reading = reopen_at.is_none() && !self.streams.is_empty();
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(()),
                () = sleep_until(reopen_at.unwrap_or(self.next_flush)), if reopen_at.is_some() => {
                    self.reopen_all().await?;
                }
                () = sleep_until(self.next_flush) => self.flush_tick().await?,
                item = self.streams.next(), if reading => self.on_item(item).await?,
            }
        }
    }

    /// One last `flush` of what moved, with no timeout. Call it from `stop()`.
    ///
    /// # Errors
    ///
    /// [`LoopError::Handler`] when the flush fails.
    pub async fn drain(&mut self) -> Result<(), LoopError<H::Error>> {
        self.flush_now().await
    }

    /// The pending set.
    #[must_use]
    pub fn pending(&self) -> &Pending {
        &self.pending
    }

    /// The handler.
    #[must_use]
    pub fn handler(&self) -> &H {
        &self.handler
    }

    /// An associated function, so no `&self` is held across the await: the streams are `Send`
    /// but not `Sync`.
    async fn open(
        log: &R,
        stream: &StreamId,
        from: &BTreeMap<Partition, ReadFrom>,
    ) -> Result<SelectAll<RecordStream>, LoopError<H::Error>> {
        let mut readers = Vec::with_capacity(from.len());
        for (partition, at) in from {
            let reader = stair_log::read_checked(log, stream, *partition, at.clone())
                .await
                .map_err(LoopError::Log)?;
            readers.push(reader);
        }
        Ok(select_all(readers))
    }

    async fn on_item(
        &mut self,
        item: Option<Result<Record, LogError>>,
    ) -> Result<(), LoopError<H::Error>> {
        match item {
            Some(Ok(record)) => self.on_record(record).await,
            Some(Err(err)) if err.is_transient() => {
                self.close_and_arm();
                Ok(())
            }
            Some(Err(err)) => Err(LoopError::Log(err)),
            // A log stream stays pending at the end: one that ends was closed under us.
            None => {
                self.close_and_arm();
                Ok(())
            }
        }
    }

    async fn on_record(&mut self, record: Record) -> Result<(), LoopError<H::Error>> {
        let (partition, next) = (record.partition, record.next.clone());
        if let Err(err) = self.handler.handle(record).await {
            // The failed record is not stored, so the best-effort flush covers only what
            // earlier records already buffered.
            if self.flush_now().await.is_err() {
                tracing::warn!("flush after a failed handle failed too");
            }
            return Err(LoopError::Handler(err));
        }
        self.pending.store(partition, next);
        let every = self.config.commit_every;
        if every > 0 && self.pending.stored_since_flush() >= every {
            self.flush_tick().await?;
        }
        Ok(())
    }

    async fn flush_tick(&mut self) -> Result<(), LoopError<H::Error>> {
        self.flush_now().await?;
        self.next_flush = Instant::now() + self.config.commit_interval;
        Ok(())
    }

    async fn flush_now(&mut self) -> Result<(), LoopError<H::Error>> {
        let touched = self.pending.touched_next();
        self.handler
            .flush(&touched)
            .await
            .map_err(LoopError::Handler)?;
        self.pending.clear_touched();
        Ok(())
    }

    /// Close every stream and wait `reopen_base`, doubling on each failed reopen up to
    /// `commit_interval`.
    fn close_and_arm(&mut self) {
        self.streams = select_all(Vec::new());
        self.arm(self.config.reopen_base);
    }

    fn arm(&mut self, delay: Duration) {
        let delay = delay.min(self.config.commit_interval);
        self.reopen = Some(Reopen {
            delay,
            at: Instant::now() + delay,
        });
    }

    /// Reopen every partition at the boundary after its last handled record, or where it was
    /// first opened. Never calls `end_positions`.
    async fn reopen_all(&mut self) -> Result<(), LoopError<H::Error>> {
        let (Some(assigned), Some(reopen)) = (&self.assigned, &self.reopen) else {
            return Ok(());
        };
        let delay = reopen.delay;
        let mut from = BTreeMap::new();
        for partition in &assigned.partitions {
            let at = match self.pending.next_of(*partition) {
                Some(next) => ReadFrom::At(next.clone()),
                None => self
                    .opened
                    .get(partition)
                    .cloned()
                    .unwrap_or(ReadFrom::Start),
            };
            from.insert(*partition, at);
        }
        match Self::open(&self.log, &assigned.stream, &from).await {
            Ok(streams) => {
                self.streams = streams;
                self.reopen = None;
                Ok(())
            }
            Err(LoopError::Log(err)) if err.is_transient() => {
                self.arm(delay.saturating_mul(2));
                Ok(())
            }
            Err(err) => Err(err),
        }
    }
}
