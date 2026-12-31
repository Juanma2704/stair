// SPDX-License-Identifier: Apache-2.0
//! The worker's pipelines (P13.9 ticket 7): Lake commits and their freshness, compaction debt
//! and rewrites, and the CDC relay's transactions and lag. No label names an org, a table, a
//! stream or a slot (architecture D5): a per-table view belongs to tracing, not to labels.

use std::sync::LazyLock;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use stair_metrics::{
    BATCH_ROWS, BYTES, Counter, EncodeLabelSet, Family, Gauge, Histogram, SLOW_LATENCY, Timer,
    Unit, histogram, label_values, slow_latency,
};

use crate::sink::lake::stop::LakeStop;

label_values! {
    /// How a Lake batch commit ended.
    pub(crate) enum CommitEnd {
        Committed => "committed",
        Skipped => "skipped",
        Fenced => "fenced",
        Retryable => "retryable",
        Permanent => "permanent",
    }
}

impl CommitEnd {
    pub(crate) fn of<T>(result: &Result<T, LakeStop>, skipped: impl Fn(&T) -> bool) -> Self {
        match result {
            Ok(value) if skipped(value) => CommitEnd::Skipped,
            Ok(_) => CommitEnd::Committed,
            Err(LakeStop::Fenced { .. }) => CommitEnd::Fenced,
            Err(LakeStop::Retryable(_)) => CommitEnd::Retryable,
            Err(_) => CommitEnd::Permanent,
        }
    }
}

label_values! {
    /// Why a Lake ingest commit closed.
    pub(crate) enum CommitTrigger {
        Interval => "interval",
        Size => "size",
        LsnBoundary => "lsn_boundary",
    }
}

label_values! {
    /// A leg of a Lake write's way to a snapshot.
    pub(crate) enum Stage {
        LogWait => "log_wait",
        Pending => "pending",
        Commit => "commit",
    }
}

label_values! {
    /// The part of compaction debt.
    pub(crate) enum DebtKind {
        SmallFiles => "small_files",
        Manifests => "manifests",
        DeleteFiles => "delete_files",
    }
}

label_values! {
    /// A rewrite the compactor sends the committer.
    pub(crate) enum RewriteKind {
        Files => "files",
        Manifests => "manifests",
    }
}

label_values! {
    /// Whether a rewrite landed or was dropped (stale, or its commit refused).
    pub(crate) enum RewriteEnd {
        Landed => "landed",
        Dropped => "dropped",
    }
}

label_values! {
    /// How a compaction round ended.
    pub(crate) enum RoundEnd {
        Ok => "ok",
        Failed => "failed",
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CommitLabels {
    outcome: CommitEnd,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TriggerLabels {
    trigger: CommitTrigger,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct StageLabels {
    stage: Stage,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DebtLabels {
    kind: DebtKind,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RewriteLabels {
    kind: RewriteKind,
    outcome: RewriteEnd,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RoundLabels {
    outcome: RoundEnd,
}

type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

fn files() -> Histogram {
    histogram(BATCH_ROWS)
}

struct WorkerMetrics {
    commits: Family<CommitLabels, Counter>,
    commit_duration: Histograms<CommitLabels>,
    commit_retries: Counter,
    commit_interval: Gauge<f64, AtomicU64>,
    commit_triggers: Family<TriggerLabels, Counter>,
    rows: Counter,
    bytes: Counter,
    files: Counter,
    file_bytes: Histogram,
    batch_age: Histogram,
    stage: Histograms<StageLabels>,
    snapshots_kept: Histogram,
    rounds: Family<RoundLabels, Counter>,
    round_duration: Histogram,
    debt: Histograms<DebtLabels>,
    behind: Counter,
    rewrites: Family<RewriteLabels, Counter>,
    cdc_transactions: Counter,
    cdc_records: Counter,
    cdc_lag: Histogram,
    cdc_wal_at_risk: Counter,
    saved_rows_refused: Counter,
}

static WORKER: LazyLock<WorkerMetrics> = LazyLock::new(|| {
    let metrics = WorkerMetrics {
        commits: Family::default(),
        commit_duration: Family::new_with_constructor(slow_latency),
        commit_retries: Counter::default(),
        commit_interval: Gauge::default(),
        commit_triggers: Family::default(),
        rows: Counter::default(),
        bytes: Counter::default(),
        files: Counter::default(),
        file_bytes: histogram(BYTES),
        batch_age: histogram(SLOW_LATENCY),
        stage: Family::new_with_constructor(slow_latency),
        snapshots_kept: files(),
        rounds: Family::default(),
        round_duration: histogram(SLOW_LATENCY),
        debt: Family::new_with_constructor(files),
        behind: Counter::default(),
        rewrites: Family::default(),
        cdc_transactions: Counter::default(),
        cdc_records: Counter::default(),
        cdc_lag: histogram(SLOW_LATENCY),
        cdc_wal_at_risk: Counter::default(),
        saved_rows_refused: Counter::default(),
    };
    let mut registry = stair_metrics::registry();
    let r = &mut *registry;
    r.register(
        "lake_commits",
        "Lake batch commits by outcome",
        metrics.commits.clone(),
    );
    r.register_with_unit(
        "lake_commit_duration",
        "Lake batch commit latency: close the files, commit, mirror the watermark",
        Unit::Seconds,
        metrics.commit_duration.clone(),
    );
    r.register(
        "lake_commit_retries",
        "Catalog commit attempts after the first, across Lake batches",
        metrics.commit_retries.clone(),
    );
    r.register_with_unit(
        "lake_commit_interval",
        "The configured Lake commit interval",
        Unit::Seconds,
        metrics.commit_interval.clone(),
    );
    r.register(
        "lake_commit_triggers",
        "Lake ingest commits by why they closed: the interval, the size bound or a CDC LSN boundary",
        metrics.commit_triggers.clone(),
    );
    r.register(
        "lake_rows",
        "Rows committed to Lake tables",
        metrics.rows.clone(),
    );
    r.register_with_unit(
        "lake",
        "Data file bytes committed to Lake tables",
        Unit::Bytes,
        metrics.bytes.clone(),
    );
    r.register(
        "lake_files",
        "Data files committed to Lake tables",
        metrics.files.clone(),
    );
    r.register_with_unit(
        "lake_file_size",
        "Size of one committed data file; small files are compaction debt",
        Unit::Bytes,
        metrics.file_bytes.clone(),
    );
    r.register_with_unit(
        "lake_batch_age",
        "Freshness: time from a batch's first buffered record to its commit",
        Unit::Seconds,
        metrics.batch_age.clone(),
    );
    r.register_with_unit(
        "lake_stage",
        "Where a committed Lake batch's first record spent its time: in the log, pending, committing",
        Unit::Seconds,
        metrics.stage.clone(),
    );
    r.register(
        "lake_snapshots_kept",
        "Snapshots a Lake table keeps after one maintenance round",
        metrics.snapshots_kept.clone(),
    );
    r.register(
        "compaction_rounds",
        "Compaction rounds by outcome",
        metrics.rounds.clone(),
    );
    r.register_with_unit(
        "compaction_round_duration",
        "Compaction round latency: load, measure the debt, plan and rewrite",
        Unit::Seconds,
        metrics.round_duration.clone(),
    );
    r.register(
        "compaction_debt_files",
        "Compaction debt one round found on its table, by kind",
        metrics.debt.clone(),
    );
    r.register(
        "compaction_behind",
        "Rounds that found a table over its debt alarm for too long",
        metrics.behind.clone(),
    );
    r.register(
        "compaction_rewrites",
        "Compaction rewrites by kind and whether they landed",
        metrics.rewrites.clone(),
    );
    r.register(
        "cdc_transactions",
        "Source transactions the CDC relay appended, recorded and acknowledged",
        metrics.cdc_transactions.clone(),
    );
    r.register(
        "cdc_records",
        "Change records the CDC relay appended",
        metrics.cdc_records.clone(),
    );
    r.register_with_unit(
        "cdc_lag",
        "Time from a source transaction's commit to its acknowledgement",
        Unit::Seconds,
        metrics.cdc_lag.clone(),
    );
    r.register(
        "cdc_wal_at_risk",
        "Slot health reads that found the slot close to losing WAL",
        metrics.cdc_wal_at_risk.clone(),
    );
    r.register(
        "lake_saved_rows_refused",
        "Rows that apps inserted and that could not be moved into the change log",
        metrics.saved_rows_refused.clone(),
    );
    drop(registry);
    metrics
});

/// Registers the families and primes the failure series at zero.
pub(crate) fn init() {
    stair_batch::init_read_metrics();
    drop(WORKER.commits.get_or_create(&CommitLabels {
        outcome: CommitEnd::Retryable,
    }));
    drop(WORKER.rounds.get_or_create(&RoundLabels {
        outcome: RoundEnd::Failed,
    }));
}

/// Records one Lake batch commit: its outcome, latency and, when it landed, its files.
pub(crate) fn lake_committed(
    outcome: CommitEnd,
    timer: Timer,
    age: Option<Duration>,
    log_wait: Option<Duration>,
    files: &[(u64, u64)],
) {
    let labels = CommitLabels { outcome };
    let commit_seconds = timer.seconds();
    timer.observe(&WORKER.commit_duration.get_or_create(&labels));
    WORKER.commits.get_or_create(&labels).inc();
    if outcome != CommitEnd::Committed {
        return;
    }
    if let Some(age) = age {
        WORKER.batch_age.observe(age.as_secs_f64());
        let commit = commit_seconds;
        let stages = [
            (Stage::LogWait, log_wait.map(|wait| wait.as_secs_f64())),
            (Stage::Pending, Some((age.as_secs_f64() - commit).max(0.0))),
            (Stage::Commit, Some(commit)),
        ];
        for (stage, seconds) in stages {
            if let Some(seconds) = seconds {
                WORKER
                    .stage
                    .get_or_create(&StageLabels { stage })
                    .observe(seconds);
            }
        }
    }
    for &(rows, bytes) in files {
        WORKER.rows.inc_by(rows);
        WORKER.bytes.inc_by(bytes);
        WORKER.files.inc();
        WORKER.file_bytes.observe(bytes as f64);
    }
}

/// Exports the Lake commit interval the worker runs with.
pub(crate) fn lake_commit_interval(interval: Duration) {
    WORKER.commit_interval.set(interval.as_secs_f64());
}

/// Counts one ingest commit by the reason it closed.
pub(crate) fn lake_commit_trigger(trigger: CommitTrigger) {
    WORKER
        .commit_triggers
        .get_or_create(&TriggerLabels { trigger })
        .inc();
}

/// Forgets the trigger and stage series so a test reads only its own commits.
#[cfg(test)]
pub(crate) fn clear_lake_commit_series() {
    WORKER.commit_triggers.clear();
    WORKER.stage.clear();
}

/// Counts the catalog attempts after the first.
pub(crate) fn lake_retried() {
    WORKER.commit_retries.inc();
}

pub(crate) fn snapshots_kept(count: usize) {
    WORKER.snapshots_kept.observe(count as f64);
}

/// Counts one saved row that stays in the project's database with its reason.
pub(crate) fn saved_row_refused() {
    WORKER.saved_rows_refused.inc();
}

pub(crate) fn compaction_round(timer: Timer, outcome: RoundEnd) {
    timer.observe(&WORKER.round_duration);
    WORKER.rounds.get_or_create(&RoundLabels { outcome }).inc();
}

pub(crate) fn compaction_debt(small_files: u64, manifests: u64, delete_files: u64, behind: bool) {
    for (kind, owed) in [
        (DebtKind::SmallFiles, small_files),
        (DebtKind::Manifests, manifests),
        (DebtKind::DeleteFiles, delete_files),
    ] {
        WORKER
            .debt
            .get_or_create(&DebtLabels { kind })
            .observe(owed as f64);
    }
    if behind {
        WORKER.behind.inc();
    }
}

pub(crate) fn rewrite(kind: RewriteKind, outcome: RewriteEnd) {
    WORKER
        .rewrites
        .get_or_create(&RewriteLabels { kind, outcome })
        .inc();
}

/// One acknowledged source transaction; `commit_us` is its source commit time.
#[cfg(feature = "cdc")]
pub(crate) fn cdc_acked(records: usize, commit_us: i64) {
    WORKER.cdc_transactions.inc();
    WORKER.cdc_records.inc_by(records as u64);
    let now_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
    let lag = (now_us - commit_us).max(0);
    WORKER.cdc_lag.observe(lag as f64 / 1_000_000.0);
}

#[cfg(feature = "cdc")]
pub(crate) fn cdc_wal_at_risk() {
    WORKER.cdc_wal_at_risk.inc();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_metrics_count_files_only_when_committed() {
        init();
        let rows = WORKER.rows.get();
        lake_committed(CommitEnd::Skipped, Timer::start(), None, None, &[(5, 100)]);
        assert_eq!(WORKER.rows.get(), rows);
        lake_committed(
            CommitEnd::Committed,
            Timer::start(),
            Some(Duration::from_millis(1500)),
            None,
            &[(5, 100), (2, 50)],
        );
        assert_eq!(WORKER.rows.get(), rows + 7);
        let page = stair_metrics::encode();
        assert!(page.contains("stair_lake_bytes_total"), "{page}");
        assert!(
            page.contains("stair_lake_commits_total{outcome=\"retryable\"}"),
            "{page}"
        );
    }

    #[test]
    fn worker_metrics_classify_commit_stops() {
        let fenced: Result<(), LakeStop> = Err(LakeStop::Fenced { table: "t".into() });
        assert_eq!(CommitEnd::of(&fenced, |_| false), CommitEnd::Fenced);
        assert_eq!(
            CommitEnd::of(&Ok(true), |skipped| *skipped),
            CommitEnd::Skipped
        );
    }

    #[test]
    fn worker_metrics_follow_the_naming_rules() {
        stair_metrics::init_process("worker", stair_metrics::Edition::Open);
        stair_bridge::init_metrics();
        stair_flight::init_metrics();
        init();
        lake_committed(
            CommitEnd::Committed,
            Timer::start(),
            Some(Duration::from_secs(1)),
            Some(Duration::from_millis(10)),
            &[(1, 10)],
        );
        lake_retried();
        lake_commit_interval(Duration::from_secs(1));
        lake_commit_trigger(CommitTrigger::Interval);
        compaction_round(Timer::start(), RoundEnd::Failed);
        compaction_debt(1, 1, 1, true);
        rewrite(RewriteKind::Files, RewriteEnd::Landed);
        #[cfg(feature = "cdc")]
        {
            cdc_acked(1, 0);
            cdc_wal_at_risk();
        }
        stair_metrics::assert_clean();
    }
}
