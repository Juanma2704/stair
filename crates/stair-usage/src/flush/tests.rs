// SPDX-License-Identifier: Apache-2.0
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use super::*;
use crate::event::{InstanceId, OrgId, ProducerKind, RequestClass};

struct FakeClock(Mutex<i64>);

impl FakeClock {
    fn set(&self, seconds: i64) {
        *self.0.lock().unwrap() = seconds;
    }
}

impl Clock for FakeClock {
    fn now(&self) -> Timestamp {
        at(*self.0.lock().unwrap())
    }
}

#[derive(Default)]
struct FakeSink {
    batches: Mutex<Vec<Vec<UsageEvent>>>,
    failing: AtomicBool,
    hanging: AtomicBool,
    refusals: Mutex<Vec<Refusal>>,
}

impl FakeSink {
    fn stored(&self) -> Vec<UsageEvent> {
        self.batches.lock().unwrap().concat()
    }
}

#[async_trait]
impl UsageSink for FakeSink {
    async fn report(&self, events: &[UsageEvent]) -> Result<Vec<Refusal>, SinkError> {
        if self.hanging.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.failing.load(Ordering::SeqCst) {
            return Err(SinkError("down".to_owned()));
        }
        self.batches.lock().unwrap().push(events.to_vec());
        Ok(mem::take(&mut *self.refusals.lock().unwrap()))
    }
}

fn at(seconds: i64) -> Timestamp {
    Timestamp::from_timestamp(seconds, 0).expect("test time")
}

fn flusher(start: i64) -> (Arc<Counters>, Arc<FakeSink>, Arc<FakeClock>, Flusher) {
    let counters = Arc::new(Counters::default());
    let sink = Arc::new(FakeSink::default());
    let clock = Arc::new(FakeClock(Mutex::new(start)));
    let producer = Producer {
        kind: ProducerKind::TableApi,
        instance: InstanceId::random(),
    };
    let flusher = Flusher::new(counters.clone(), producer, sink.clone(), clock.clone());
    (counters, sink, clock, flusher)
}

fn window(event: &UsageEvent) -> (Timestamp, Timestamp) {
    match event.kind {
        Kind::Incremental { start, stop } => (start, stop),
        Kind::Absolute { .. } => panic!("a requests event is incremental"),
    }
}

#[tokio::test]
async fn flush_windows_align_to_five_minutes_and_chain() {
    let (counters, sink, clock, flusher) = flusher(437);
    let org = OrgId::new("acme");

    counters.add(&org, RequestClass::Read, 2);
    counters.add(&org, RequestClass::Write, 3);
    clock.set(599);
    flusher.tick().await;
    assert!(sink.stored().is_empty(), "no five-minute mark has passed");

    clock.set(601);
    flusher.tick().await;
    counters.add(&org, RequestClass::Read, 1);
    clock.set(907);
    flusher.tick().await;

    let stored = sink.stored();
    assert_eq!(
        stored.iter().map(window).collect::<Vec<_>>(),
        [(at(300), at(600)), (at(600), at(900))]
    );
    assert_eq!(stored[0].value, 5);
    assert_eq!(
        stored[0].classes,
        Some(BTreeMap::from([
            (RequestClass::Read, 2),
            (RequestClass::Write, 3)
        ]))
    );
    assert_ne!(stored[0].event_id, stored[1].event_id);
}

#[tokio::test]
async fn flush_keeps_every_concurrent_count() {
    let (counters, sink, clock, flusher) = flusher(0);
    let org = OrgId::new("acme");
    let adders: Vec<_> = (0..8)
        .map(|_| {
            let (counters, org) = (counters.clone(), org.clone());
            thread::spawn(move || {
                for _ in 0..10_000 {
                    counters.add(&org, RequestClass::Read, 1);
                }
            })
        })
        .collect();
    for mark in 1..=5 {
        clock.set(mark * 300);
        flusher.tick().await;
    }
    for adder in adders {
        adder.join().unwrap();
    }
    flusher.close().await;

    assert_eq!(sink.stored().iter().map(|e| e.value).sum::<u64>(), 80_000);
}

#[tokio::test]
async fn flush_failing_sink_keeps_the_buffer_and_the_13th_window_drops_the_oldest() {
    let (counters, sink, clock, flusher) = flusher(0);
    let org = OrgId::new("acme");
    sink.failing.store(true, Ordering::SeqCst);

    for mark in 1..=13_u32 {
        counters.add(&org, RequestClass::Read, u64::from(mark));
        clock.set(i64::from(mark) * 300);
        let report = flusher.tick().await;
        assert!(report.error.is_some());
        let dropped = (mark == 13).then_some((Unit::Requests, 1));
        assert_eq!(report.dropped, dropped.into_iter().collect());
    }

    sink.failing.store(false, Ordering::SeqCst);
    let report = flusher.tick().await;
    assert_eq!(report.sent, 12);
    let values: Vec<u64> = sink.stored().iter().map(|e| e.value).collect();
    assert_eq!(values, (2..=13).collect::<Vec<_>>());
}

#[tokio::test]
async fn flush_close_sends_the_open_window() {
    let (counters, sink, clock, flusher) = flusher(300);
    counters.add(&OrgId::new("acme"), RequestClass::File, 1);
    clock.set(342);

    let report = flusher.close().await;

    assert_eq!(report.sent, 1);
    assert_eq!(window(&sink.stored()[0]), (at(300), at(342)));
}

#[tokio::test(start_paused = true)]
async fn flush_close_gives_up_after_its_budget() {
    let (counters, sink, _clock, flusher) = flusher(0);
    counters.add(&OrgId::new("acme"), RequestClass::Read, 1);
    sink.hanging.store(true, Ordering::SeqCst);

    let report = flusher.close().await;

    assert_eq!(report.sent, 0);
    assert!(report.error.is_some());
}

#[tokio::test]
async fn flush_drops_only_refused_events_and_batches_by_a_thousand() {
    let (counters, sink, clock, flusher) = flusher(0);
    for org in 0..1_001 {
        counters.add(&OrgId::new(format!("org{org:04}")), RequestClass::Read, 1);
    }
    let refusal = Refusal {
        index: 1,
        reason: RefusalReason::OrgUnknown,
    };
    sink.refusals.lock().unwrap().push(refusal);
    clock.set(300);

    let report = flusher.tick().await;

    let batches = sink.batches.lock().unwrap().clone();
    assert_eq!(batches.iter().map(Vec::len).collect::<Vec<_>>(), [1_000, 1]);
    assert_eq!(report.sent, 1_000);
    assert_eq!(
        report.refused,
        [(batches[0][1].event_id, RefusalReason::OrgUnknown)]
    );
    assert_eq!(flusher.tick().await.sent, 0, "nothing is sent twice");
}

/// A unit no other test of this binary sends, so the process counters are this test's own.
#[tokio::test]
async fn flush_counts_what_it_sent_lost_and_had_refused() {
    let unit = Unit::StorageFilesBytes;
    let (_counters, sink, clock, flusher) = flusher(0);
    let sample = || UsageEvent {
        event_id: InstanceId::random().as_uuid(),
        org: OrgId::new("acme"),
        unit,
        kind: Kind::Absolute { time: at(0) },
        value: 1,
        classes: None,
        subject: None,
        producer: Producer {
            kind: ProducerKind::Controller,
            instance: InstanceId::random(),
        },
    };
    let (flushed, dropped, refused) = metrics::event_counts(unit, RefusalReason::Malformed);

    sink.refusals.lock().unwrap().push(Refusal {
        index: 1,
        reason: RefusalReason::Malformed,
    });
    flusher.push(sample());
    flusher.push(sample());
    clock.set(300);
    flusher.tick().await;
    sink.failing.store(true, Ordering::SeqCst);
    for mark in 2..=14 {
        flusher.push(sample());
        clock.set(mark * 300);
        flusher.tick().await;
    }

    assert_eq!(
        metrics::event_counts(unit, RefusalReason::Malformed),
        (flushed + 1, dropped + 1, refused + 1)
    );
}

#[test]
fn usage_tick_waits_for_the_next_five_minute_mark() {
    let at = |seconds| UNIX_EPOCH + Duration::from_secs(seconds);
    assert_eq!(until_next_window(at(600)), Duration::from_secs(300));
    assert_eq!(until_next_window(at(899)), Duration::from_secs(1));
}
