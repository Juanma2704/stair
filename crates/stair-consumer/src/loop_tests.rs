// SPDX-License-Identifier: Apache-2.0
//! The § 5 layers of the consumer program, over `MemLog` and `ScriptedLog`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use stair_log::{LogAppend, LogError, LogRecord, MemLog, Partition, Position, ReadFrom, StreamId};
use tokio_util::sync::CancellationToken;

use crate::fake::{FakeError, FakeHandler, FakeOutcome, ScriptStep, ScriptedLog, scripted_record};
use crate::{Assignment, ColdStart, ConsumerLoop, LoopConfig, LoopError};

const SECOND: Duration = Duration::from_secs(1);

fn config(commit_every: u32) -> LoopConfig {
    LoopConfig {
        commit_interval: Duration::from_secs(5),
        commit_every,
        reopen_base: Duration::from_millis(100),
        cold_start: ColdStart::Start,
    }
}

fn p(n: u32) -> Partition {
    Partition::new(n)
}

/// The boundary after the scripted record `n`.
fn after(partition: Partition, n: u8) -> Position {
    scripted_record(partition, n).next
}

fn assignment(partitions: &[u32], resume: &[(u32, Position)]) -> Assignment {
    Assignment {
        stream: StreamId::new("s"),
        partitions: partitions.iter().map(|n| p(*n)).collect(),
        resume: resume
            .iter()
            .map(|(n, position)| (p(*n), position.clone()))
            .collect(),
    }
}

type Scripted = ConsumerLoop<ScriptedLog, FakeHandler>;

fn scripted(log: &Arc<ScriptedLog>, handler: FakeHandler, config: LoopConfig) -> Scripted {
    ConsumerLoop::new(
        Arc::clone(log),
        handler,
        config,
        &mut SmallRng::seed_from_u64(7),
    )
}

fn empty_log() -> Arc<ScriptedLog> {
    Arc::new(ScriptedLog::new(Vec::new()))
}

/// Run for `span`, then cancel.
async fn run_for<R, H>(
    lp: &mut ConsumerLoop<R, H>,
    span: Duration,
) -> Result<(), LoopError<H::Error>>
where
    R: stair_log::LogRead,
    H: crate::MessageHandler,
{
    let cancel = CancellationToken::new();
    let stopper = async {
        tokio::time::sleep(span).await;
        cancel.cancel();
    };
    let (result, ()) = tokio::join!(lp.run(&cancel), stopper);
    result
}

fn unavailable() -> LogError {
    LogError::Unavailable("down".into())
}

// ---- Assign ---------------------------------------------------------------------------------

#[tokio::test]
async fn assign_opens_at_the_resume_boundary_else_the_cold_start_and_ignores_a_stray_key() {
    let log = empty_log();
    let mut lp = scripted(&log, FakeHandler::new(), config(0));
    let resume = [(0, after(p(0), 2)), (7, after(p(0), 9))];
    lp.assign(&assignment(&[0, 1], &resume)).await.unwrap();
    assert_eq!(
        log.reads(),
        vec![
            (p(0), ReadFrom::At(after(p(0), 2))),
            (p(1), ReadFrom::Start)
        ]
    );
    assert_eq!(
        log.end_calls(),
        0,
        "cold start Start asks nothing of the end"
    );
}

#[tokio::test(start_paused = true)]
async fn cold_start_end_asks_for_the_end_once_and_a_reopen_never_asks_again() {
    let log = Arc::new(ScriptedLog::new(vec![(p(0), after(p(0), 8))]));
    log.script(
        p(0),
        vec![
            ScriptStep::Records(vec![scripted_record(p(0), 9)]),
            ScriptStep::Err(unavailable()),
        ],
    );
    log.script(
        p(0),
        vec![ScriptStep::Records(vec![scripted_record(p(0), 10)])],
    );
    let mut lp = scripted(
        &log,
        FakeHandler::new(),
        LoopConfig {
            cold_start: ColdStart::End,
            ..config(0)
        },
    );
    lp.assign(&assignment(&[0], &[])).await.unwrap();
    run_for(&mut lp, SECOND).await.unwrap();
    let ordinals: Vec<_> = lp
        .handler()
        .handled()
        .iter()
        .map(|record| record.position.clone())
        .collect();
    assert_eq!(ordinals, vec![after(p(0), 8), after(p(0), 9)]);
    assert_eq!(
        log.reads(),
        vec![
            (p(0), ReadFrom::At(after(p(0), 8))),
            (p(0), ReadFrom::At(after(p(0), 9)))
        ],
        "the reopen starts after the last handled record"
    );
    assert_eq!(log.end_calls(), 1);
}

#[tokio::test]
async fn assign_maps_any_refused_open_to_a_log_error() {
    for err in [
        unavailable(),
        LogError::UnknownStream,
        LogError::ForeignPosition,
    ] {
        let log = empty_log();
        log.script(p(0), vec![ScriptStep::Err(err.clone())]);
        let mut lp = scripted(&log, FakeHandler::new(), config(0));
        let got = lp.assign(&assignment(&[0], &[])).await.unwrap_err();
        assert!(matches!(&got, LoopError::Log(e) if *e == err), "{got:?}");
    }
}

// ---- Boundary, order ------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn records_are_handled_in_order_and_only_a_handled_record_is_stored() {
    let log = empty_log();
    log.script(
        p(0),
        vec![ScriptStep::Records(vec![
            scripted_record(p(0), 0),
            scripted_record(p(0), 1),
            scripted_record(p(0), 2),
        ])],
    );
    let handler =
        FakeHandler::new().on_handle([FakeOutcome::Ok, FakeOutcome::Ok, FakeOutcome::Fail]);
    let mut lp = scripted(&log, handler, config(0));
    lp.assign(&assignment(&[0], &[])).await.unwrap();
    let err = run_for(&mut lp, SECOND).await.unwrap_err();
    assert!(matches!(err, LoopError::Handler(FakeError)));
    assert_eq!(lp.handler().handled().len(), 3);
    assert_eq!(
        lp.pending().next_of(p(0)),
        Some(&after(p(0), 1)),
        "the failed record is not stored"
    );
    assert_eq!(
        lp.handler().flushed(),
        &[vec![(p(0), after(p(0), 1))]],
        "a best-effort flush covers what earlier records buffered"
    );
}

#[tokio::test(start_paused = true)]
async fn a_flush_carries_each_touched_partitions_last_boundary_in_partition_order() {
    let log = empty_log();
    log.script(
        p(1),
        vec![ScriptStep::Records(vec![scripted_record(p(1), 4)])],
    );
    log.script(
        p(0),
        vec![ScriptStep::Records(vec![
            scripted_record(p(0), 0),
            scripted_record(p(0), 1),
        ])],
    );
    let mut lp = scripted(&log, FakeHandler::new(), config(0));
    lp.assign(&assignment(&[0, 1], &[])).await.unwrap();
    run_for(&mut lp, SECOND).await.unwrap();
    lp.drain().await.unwrap();
    assert_eq!(
        lp.handler().flushed()[0],
        vec![(p(0), after(p(0), 1)), (p(1), after(p(1), 4))],
        "the first flush, tick or drain, carries both partitions"
    );
}

// ---- Cadence --------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn the_flush_tick_fires_within_one_interval_even_with_nothing_touched() {
    let log = empty_log();
    let mut lp = scripted(&log, FakeHandler::new(), config(0));
    lp.assign(&assignment(&[0], &[])).await.unwrap();
    run_for(&mut lp, Duration::from_secs(6)).await.unwrap();
    let flushed = lp.handler().flushed();
    assert!(
        !flushed.is_empty(),
        "the jittered first deadline is inside one interval"
    );
    assert!(flushed[0].is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_count_trigger_flushes_after_n_stores_and_clears_the_touched_set() {
    let log = empty_log();
    log.script(
        p(0),
        vec![ScriptStep::Records(vec![
            scripted_record(p(0), 0),
            scripted_record(p(0), 1),
            scripted_record(p(0), 2),
        ])],
    );
    let mut lp = scripted(&log, FakeHandler::new(), config(2));
    lp.assign(&assignment(&[0], &[])).await.unwrap();
    run_for(&mut lp, SECOND).await.unwrap();
    assert_eq!(lp.handler().flushed()[0], vec![(p(0), after(p(0), 1))]);
    assert_eq!(lp.pending().touched_next(), vec![(p(0), after(p(0), 2))]);
    assert_eq!(lp.pending().stored_since_flush(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_failed_flush_ends_the_loop_and_keeps_the_touched_set() {
    let log = empty_log();
    log.script(
        p(0),
        vec![ScriptStep::Records(vec![scripted_record(p(0), 0)])],
    );
    let handler = FakeHandler::new().on_flush([FakeOutcome::Fail]);
    let mut lp = scripted(&log, handler, config(1));
    lp.assign(&assignment(&[0], &[])).await.unwrap();
    let err = run_for(&mut lp, SECOND).await.unwrap_err();
    assert!(matches!(err, LoopError::Handler(FakeError)));
    assert_eq!(lp.pending().touched_next(), vec![(p(0), after(p(0), 0))]);
}

// ---- Reopen, source errors ------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_reopen_with_no_handled_record_starts_where_the_partition_was_first_opened() {
    let log = empty_log();
    log.script(
        p(0),
        vec![
            ScriptStep::Records(Vec::new()),
            ScriptStep::Err(unavailable()),
        ],
    );
    let mut lp = scripted(&log, FakeHandler::new(), config(0));
    lp.assign(&assignment(&[0], &[(0, after(p(0), 5))]))
        .await
        .unwrap();
    run_for(&mut lp, SECOND).await.unwrap();
    assert_eq!(
        log.reads(),
        vec![
            (p(0), ReadFrom::At(after(p(0), 5))),
            (p(0), ReadFrom::At(after(p(0), 5)))
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_reopen_doubles_the_wait_up_to_the_flush_interval() {
    let log = empty_log();
    log.script(
        p(0),
        vec![
            ScriptStep::Records(Vec::new()),
            ScriptStep::Err(unavailable()),
        ],
    );
    for _ in 0..3 {
        log.script(p(0), vec![ScriptStep::Err(unavailable())]);
    }
    let mut lp = scripted(
        &log,
        FakeHandler::new(),
        LoopConfig {
            commit_interval: Duration::from_millis(500),
            ..config(0)
        },
    );
    lp.assign(&assignment(&[0], &[])).await.unwrap();
    // The stream fails at once; reopens fall at 100, 300 (+200), 700 (+400), 1200 (+500, capped).
    run_for(&mut lp, Duration::from_millis(650)).await.unwrap();
    assert_eq!(
        log.reads().len(),
        3,
        "the open at 0, the reopens at 100 and 300"
    );
    run_for(&mut lp, Duration::from_millis(600)).await.unwrap();
    assert_eq!(log.reads().len(), 5, "the reopens at 700 and 1200");
}

#[tokio::test(start_paused = true)]
async fn a_log_error_that_is_not_transient_ends_the_loop_and_never_reopens() {
    for err in [
        LogError::TailLost,
        LogError::UnknownStream,
        LogError::ForeignPosition,
        LogError::Gap,
    ] {
        let log = empty_log();
        log.script(
            p(0),
            vec![
                ScriptStep::Records(vec![scripted_record(p(0), 0)]),
                ScriptStep::Err(err.clone()),
            ],
        );
        let mut lp = scripted(&log, FakeHandler::new(), config(0));
        lp.assign(&assignment(&[0], &[])).await.unwrap();
        let got = run_for(&mut lp, SECOND).await.unwrap_err();
        assert!(matches!(&got, LoopError::Log(e) if *e == err), "{got:?}");
        assert_eq!(log.reads().len(), 1, "{err}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_open_that_is_not_transient_ends_the_loop_from_the_reopen() {
    let log = empty_log();
    log.script(
        p(0),
        vec![
            ScriptStep::Records(Vec::new()),
            ScriptStep::Err(unavailable()),
        ],
    );
    log.script(p(0), vec![ScriptStep::Err(LogError::TailLost)]);
    let mut lp = scripted(&log, FakeHandler::new(), config(0));
    lp.assign(&assignment(&[0], &[])).await.unwrap();
    let got = run_for(&mut lp, SECOND).await.unwrap_err();
    assert!(matches!(got, LoopError::Log(LogError::TailLost)));
}

// ---- Cancellation, drain --------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn cancel_returns_ok_and_handles_nothing() {
    let log = empty_log();
    log.script(
        p(0),
        vec![ScriptStep::Records(vec![scripted_record(p(0), 0)])],
    );
    let mut lp = scripted(&log, FakeHandler::new(), config(0));
    lp.assign(&assignment(&[0], &[])).await.unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    lp.run(&cancel).await.unwrap();
    assert!(lp.handler().handled().is_empty());
}

#[tokio::test(start_paused = true)]
async fn drain_flushes_once_what_moved_and_returns_a_failed_flush() {
    let log = empty_log();
    log.script(
        p(0),
        vec![ScriptStep::Records(vec![scripted_record(p(0), 0)])],
    );
    let mut lp = scripted(&log, FakeHandler::new(), config(0));
    lp.assign(&assignment(&[0], &[])).await.unwrap();
    run_for(&mut lp, Duration::from_millis(10)).await.unwrap();
    lp.drain().await.unwrap();
    assert_eq!(lp.handler().flushed(), &[vec![(p(0), after(p(0), 0))]]);

    let failing = scripted(
        &log,
        FakeHandler::new().on_flush([FakeOutcome::Fail]),
        config(0),
    );
    let mut failing = failing;
    let err = failing.drain().await.unwrap_err();
    assert!(matches!(err, LoopError::Handler(FakeError)));
}

// ---- MemLog ---------------------------------------------------------------------------------

fn record(n: u8) -> LogRecord {
    LogRecord {
        key: Bytes::from(vec![n]),
        value: Some(Bytes::from(vec![n])),
    }
}

async fn appended(log: &MemLog, stream: &StreamId, count: u8) -> Vec<stair_log::Appended> {
    let records: Vec<_> = (0..count).map(record).collect();
    log.append(stream, &records)
        .await
        .into_iter()
        .map(|result| result.expect("append"))
        .collect()
}

fn mem_loop(log: &Arc<MemLog>) -> ConsumerLoop<MemLog, FakeHandler> {
    ConsumerLoop::new(
        Arc::clone(log),
        FakeHandler::new(),
        config(0),
        &mut SmallRng::seed_from_u64(7),
    )
}

fn mem_assignment(stream: &StreamId, resume: BTreeMap<Partition, Position>) -> Assignment {
    Assignment {
        stream: stream.clone(),
        partitions: vec![p(0)],
        resume,
    }
}

#[tokio::test(start_paused = true)]
async fn a_real_log_delivers_every_record_in_order_and_resumes_after_the_last_boundary() {
    let log = Arc::new(MemLog::new(1));
    let stream = log.create_stream("s");
    let sent = appended(&log, &stream, 3).await;
    let mut lp = mem_loop(&log);
    lp.assign(&mem_assignment(&stream, BTreeMap::new()))
        .await
        .unwrap();
    run_for(&mut lp, SECOND).await.unwrap();
    let got: Vec<_> = lp
        .handler()
        .handled()
        .iter()
        .map(|r| r.position.clone())
        .collect();
    assert_eq!(
        got,
        sent.iter().map(|a| a.position.clone()).collect::<Vec<_>>()
    );

    let resume = BTreeMap::from([(p(0), sent[1].next.clone())]);
    let mut again = mem_loop(&log);
    again
        .assign(&mem_assignment(&stream, resume))
        .await
        .unwrap();
    run_for(&mut again, SECOND).await.unwrap();
    assert_eq!(again.handler().handled().len(), 1);
    assert_eq!(again.handler().handled()[0].position, sent[2].position);
}

#[tokio::test(start_paused = true)]
async fn a_hole_in_a_chained_log_is_a_gap_and_a_recreated_stream_refuses_the_old_boundary() {
    let log = Arc::new(MemLog::new(1));
    let stream = log.create_stream("s");
    let sent = appended(&log, &stream, 3).await;
    assert!(log.inject_gap(&stream, p(0)), "MemLog is chained");
    let mut lp = mem_loop(&log);
    lp.assign(&mem_assignment(&stream, BTreeMap::new()))
        .await
        .unwrap();
    let err = run_for(&mut lp, SECOND).await.unwrap_err();
    assert!(matches!(err, LoopError::Log(LogError::Gap)), "{err:?}");

    log.recreate(&stream);
    let mut stale = mem_loop(&log);
    let resume = BTreeMap::from([(p(0), sent[1].next.clone())]);
    let err = stale
        .assign(&mem_assignment(&stream, resume))
        .await
        .unwrap_err();
    assert!(
        matches!(err, LoopError::Log(LogError::ForeignPosition)),
        "{err:?}"
    );
}
