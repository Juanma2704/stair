// SPDX-License-Identifier: Apache-2.0
//! One table's share of a transaction, appended in ordered calls (D-CDC2).

use stair_log::{AppendError, LogAppend, LogRecord, Position, RefusedReason, StreamId};

use super::stop::CdcStop;

fn encoded(rec: &LogRecord) -> u64 {
    (rec.key.len() + rec.value.as_ref().map_or(0, |value| value.len())) as u64
}

fn stop_of(err: AppendError) -> CdcStop {
    match err {
        AppendError::Unavailable | AppendError::OutcomeUnknown => {
            CdcStop::Retryable(err.to_string())
        }
        // A record the log refuses is a record no retry fixes (D-CDC9 backstop).
        AppendError::Refused(RefusedReason::RecordTooLarge) => CdcStop::fault("record too large"),
        AppendError::Refused(_) => CdcStop::fault("record refused"),
    }
}

/// Appends `recs` in calls of at most `max` encoded bytes, in order, and returns the boundary
/// after the last record. A single record above `max` goes alone. A failed call returns before
/// the next one, and the caller records nothing.
pub(crate) async fn share(
    log: &dyn LogAppend,
    stream: &StreamId,
    recs: Vec<LogRecord>,
    max: u64,
) -> Result<Position, CdcStop> {
    let mut boundary = None;
    let mut call: Vec<LogRecord> = Vec::new();
    let mut bytes = 0;
    let mut calls = Vec::new();
    for rec in recs {
        let size = encoded(&rec);
        if !call.is_empty() && bytes + size > max {
            calls.push(std::mem::take(&mut call));
            bytes = 0;
        }
        bytes += size;
        call.push(rec);
    }
    calls.push(call);
    for call in calls.iter().filter(|call| !call.is_empty()) {
        for result in log.append(stream, call).await {
            boundary = Some(result.map_err(stop_of)?.next);
        }
    }
    boundary.ok_or_else(|| CdcStop::fault("empty share"))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use bytes::Bytes;
    use stair_log::{Appended, LogError, LogRead, MemLog};

    use super::*;

    /// Fails every call from the `fail_from`-th (zero-based) on; delegates the rest.
    pub(crate) struct Flaky {
        pub inner: MemLog,
        pub calls: AtomicUsize,
        pub fail_from: usize,
        pub sizes: Mutex<Vec<usize>>,
    }

    #[async_trait]
    impl LogAppend for Flaky {
        async fn append(
            &self,
            stream: &StreamId,
            records: &[LogRecord],
        ) -> Vec<Result<Appended, AppendError>> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            self.sizes.lock().unwrap().push(records.len());
            if n >= self.fail_from {
                return records
                    .iter()
                    .map(|_| Err(AppendError::Unavailable))
                    .collect();
            }
            self.inner.append(stream, records).await
        }

        fn boundary_at(&self, stream: &StreamId, next: i64) -> Result<Position, LogError> {
            self.inner.boundary_at(stream, next)
        }
    }

    fn rec(n: u8, len: usize) -> LogRecord {
        LogRecord {
            key: Bytes::from(vec![n]),
            value: Some(Bytes::from(vec![n; len])),
        }
    }

    #[tokio::test]
    async fn a_share_above_the_max_splits_in_order_and_one_at_the_max_is_one_call() {
        let inner = MemLog::new(1);
        let stream = inner.create_stream("s");
        let log = Flaky {
            inner,
            calls: AtomicUsize::new(0),
            fail_from: usize::MAX,
            sizes: Mutex::new(Vec::new()),
        };
        // Each record is 1 + 9 bytes; two fit exactly in 20.
        let exact = vec![rec(1, 9), rec(2, 9)];
        share(&log, &stream, exact, 20).await.expect("one call");
        assert_eq!(*log.sizes.lock().unwrap(), vec![2]);
        let over = vec![rec(1, 9), rec(2, 9), rec(3, 9)];
        share(&log, &stream, over, 20).await.expect("two calls");
        assert_eq!(*log.sizes.lock().unwrap(), vec![2, 2, 1]);
    }

    #[tokio::test]
    async fn a_failed_second_call_is_retryable_and_leaves_the_first_call_in_the_log() {
        let inner = MemLog::new(1);
        let stream = inner.create_stream("s");
        let log = Flaky {
            inner,
            calls: AtomicUsize::new(0),
            fail_from: 1,
            sizes: Mutex::new(Vec::new()),
        };
        let recs = vec![rec(1, 9), rec(2, 9), rec(3, 9)];
        let err = share(&log, &stream, recs, 20)
            .await
            .expect_err("second call fails");
        assert!(matches!(err, CdcStop::Retryable(_)));
        let end = log.inner.end_positions(&stream).await.expect("end");
        let start = log.inner.start_positions(&stream).await.expect("start");
        assert_ne!(
            end[0].1.identity(),
            start[0].1.identity(),
            "the first call's records are in the log"
        );
    }

    #[tokio::test]
    async fn a_failed_second_call_leaves_a_tail_the_restart_skips_by_source_position() {
        use stair_codec::{Cell, PositionClass, SourcePosition, TableId, Value, encode_cdc_put};

        use crate::cdc::progress::{Restart, tail_source};
        use crate::cdc::tests::table;

        let t = table();
        let layout = &t.layouts[0];
        let at = |ordinal| SourcePosition {
            lsn: 5,
            class: PositionClass::Change,
            ordinal,
        };
        let record = |ordinal: u64| {
            let cells = vec![Cell {
                column: t.columns[0].id,
                value: Value::Bigint(i64::try_from(ordinal).unwrap() + 1),
            }];
            let put = encode_cdc_put(layout, 1, at(ordinal), cells).expect("encodes");
            LogRecord {
                key: put.key,
                value: Some(put.value),
            }
        };
        let recs = vec![record(0), record(1), record(2)];
        let max = recs[..2].iter().map(encoded).sum::<u64>();
        let inner = MemLog::new(1);
        let stream = inner.create_stream("s");
        let log = Flaky {
            inner,
            calls: AtomicUsize::new(0),
            fail_from: 1,
            sizes: Mutex::new(Vec::new()),
        };
        // One byte above what fits in a call: the share is split in two.
        share(&log, &stream, recs, max)
            .await
            .expect_err("second call fails");
        assert_eq!(*log.sizes.lock().unwrap(), vec![2, 1]);

        let tail = tail_source(&log.inner, &stream, layout, stair_log::ReadFrom::Start)
            .await
            .expect("tail");
        assert_eq!(tail, Some(at(1)), "the first call's records are in the log");
        let restart = Restart {
            processed_through: 0,
            tails: std::collections::BTreeMap::from([(TableId([7; 16]).0, tail)]),
        };
        let id = TableId([7; 16]);
        assert!(restart.skip_record(id, at(0)) && restart.skip_record(id, at(1)));
        assert!(!restart.skip_record(id, at(2)), "the failed call replays");
    }
}
