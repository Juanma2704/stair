// SPDX-License-Identifier: Apache-2.0
//! Maintenance (P12.37 D-IC7, IC-L5): hourly snapshot expiry then a log trim
//! below the oldest kept snapshot's `W`, and a daily orphan sweep. It never
//! commits to `main`, and a failed round never stops the materializer. A materialized view's
//! table (P12.46 SA7) keeps no hourly history and has no log.
//!
//! `trim_before` already runs PgLog's inline drain and orphan sweeps
//! (`pglog/admin.rs`), so no separate call is needed (U-PIC3).

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use iceberg::spec::DataFile;
use iceberg::table::Table;
use stair_bridge::{IcebergCatalog, IcebergError, LakeTableRef};
use stair_log::{LogAdmin, StreamId};
use tokio_util::sync::CancellationToken;

use super::watermark::{Watermark, WatermarkError};
use crate::metrics;
use crate::task::{RetryHint, TaskError};

/// Pause between rounds (**UNVERIFIED**).
const ROUND_EVERY: Duration = Duration::from_secs(60 * 60);
/// A Lake table's hourly history: snapshots older than this expire, except the head and one
/// replaced within [`KEEP_REPLACED_FOR`] (**UNVERIFIED**). A view's table has no history: each
/// replaced snapshot is a full copy.
pub const KEEP_SNAPSHOTS: Duration = Duration::from_secs(5 * 24 * 60 * 60);
/// A replaced snapshot is kept at least this long after the commit that
/// replaced it (A-SA8k), so a reader of it can finish.
const KEEP_REPLACED_FOR: Duration = Duration::from_secs(60 * 60);
const HOUR_MS: i64 = 60 * 60 * 1000;
/// Orphan sweep period and the age a file needs to be swept (**UNVERIFIED**).
const ORPHAN_EVERY: Duration = Duration::from_secs(24 * 60 * 60);
const ORPHAN_MIN_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The `W` of the oldest kept snapshot whose summary has one. A snapshot with
/// none is skipped; an unparsable one is an error.
fn oldest_kept_w(table: &Table) -> Result<Option<Watermark>, WatermarkError> {
    let mut snapshots: Vec<_> = table.metadata().snapshots().collect();
    snapshots.sort_by_key(|s| (s.timestamp_ms(), s.sequence_number()));
    for snapshot in snapshots {
        if let Some(w) = Watermark::from_snapshot(snapshot)? {
            return Ok(Some(w));
        }
    }
    Ok(None)
}

/// Ids of the snapshots to expire. `snapshots` is `(id, timestamp_ms)`, oldest
/// first, so the next entry is the commit that replaced a snapshot. Kept: the
/// head; every snapshot replaced within [`KEEP_REPLACED_FOR`]; for each UTC
/// wall-clock hour within `history`, its newest.
fn thinned(
    snapshots: &[(i64, i64)],
    head: Option<i64>,
    now_ms: i64,
    history: Duration,
) -> Vec<i64> {
    let ms = |d: Duration| i64::try_from(d.as_millis()).unwrap_or(i64::MAX);
    let recent = now_ms.saturating_sub(ms(KEEP_REPLACED_FOR));
    let oldest = now_ms.saturating_sub(ms(history));
    let hour = |ts: i64| ts.div_euclid(HOUR_MS);
    let mut expire = Vec::new();
    for (i, &(id, ts)) in snapshots.iter().enumerate() {
        let replaced_at = snapshots.get(i + 1).map(|&(_, next_ts)| next_ts);
        // The last entry has no replacement: its own commit starts the hour.
        let replaced_recently = replaced_at.unwrap_or(ts) >= recent;
        let newest_of_hour = replaced_at.is_none_or(|at| hour(at) != hour(ts));
        let keep = Some(id) == head || replaced_recently || (ts >= oldest && newest_of_hour);
        if !keep {
            expire.push(id);
        }
    }
    expire
}

/// Trims every partition of `w`. Returns the first log error.
async fn trim<A: LogAdmin + ?Sized>(
    log: &A,
    stream: &StreamId,
    w: &Watermark,
) -> Result<(), String> {
    for (partition, position) in w.iter() {
        log.trim_before(stream, partition, position)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// One round. `log` is `None` for a view's table, which may not exist yet.
async fn round<A: LogAdmin + ?Sized>(
    catalog: &IcebergCatalog,
    ident: &iceberg::TableIdent,
    log: Option<(&A, &StreamId)>,
    orphans_due: bool,
    now_ms: i64,
) -> Result<(), String> {
    let loaded = match catalog.load_table(ident).await {
        Ok(table) => table,
        Err(IcebergError::TableNotFound { .. }) if log.is_none() => return Ok(()),
        Err(e) => return Err(e.to_string()),
    };
    let mut snapshots: Vec<_> = loaded.metadata().snapshots().collect();
    snapshots.sort_by_key(|s| (s.timestamp_ms(), s.sequence_number()));
    let timed: Vec<_> = snapshots
        .iter()
        .map(|s| (s.snapshot_id(), s.timestamp_ms()))
        .collect();
    let history = if log.is_some() {
        KEEP_SNAPSHOTS
    } else {
        Duration::ZERO
    };
    let expire = thinned(
        &timed,
        loaded.metadata().current_snapshot_id(),
        now_ms,
        history,
    );
    // An expiry failure skips the trim: the kept set is unknown.
    if !expire.is_empty() {
        catalog
            .expire_snapshot_ids(&loaded, expire)
            .await
            .map_err(|e| e.to_string())?;
    }
    let table = catalog.load_table(ident).await.map_err(|e| e.to_string())?;
    metrics::snapshots_kept(table.metadata().snapshots().count());
    if let Some((log, stream)) = log
        && let Some(w) = oldest_kept_w(&table).map_err(|e| e.to_string())?
    {
        trim(log, stream, &w).await?;
    }
    if orphans_due {
        catalog
            .remove_orphan_files(&table, ORPHAN_MIN_AGE)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// A round every [`ROUND_EVERY`] until `cancel`.
async fn every_round<A: LogAdmin + ?Sized>(
    catalog: IcebergCatalog,
    table: LakeTableRef,
    log: Option<(&A, &StreamId)>,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    let ident = table
        .ident()
        .map_err(|e| TaskError::stop(e.to_string(), RetryHint::Permanent))?;
    let mut last_orphans: Option<std::time::Instant> = None;
    loop {
        let orphans_due = last_orphans.is_none_or(|at| at.elapsed() >= ORPHAN_EVERY);
        match round(&catalog, &ident, log, orphans_due, now_ms()).await {
            Ok(()) if orphans_due => last_orphans = Some(std::time::Instant::now()),
            Ok(()) => {}
            Err(err) => tracing::warn!(error = %err, table = %ident, "lake.maintenance_failed"),
        }
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(ROUND_EVERY) => {}
        }
    }
}

pub(crate) async fn run_maintenance<A: LogAdmin>(
    catalog: IcebergCatalog,
    table: LakeTableRef,
    log: Arc<A>,
    stream: StreamId,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    every_round(catalog, table, Some((&*log, &stream)), cancel).await
}

/// The upkeep of one view's table (P12.46 SA7): a replaced snapshot expires an hour after the
/// commit that replaced it, and orphan files are swept daily.
pub(crate) async fn run_view_maintenance(
    catalog: IcebergCatalog,
    table: LakeTableRef,
    cancel: CancellationToken,
) -> Result<(), TaskError> {
    every_round(catalog, table, None::<(&dyn LogAdmin, &StreamId)>, cancel).await
}

/// Every data and delete file of the current snapshot.
pub(crate) async fn head_files(table: &Table) -> Result<Vec<DataFile>, IcebergError> {
    super::compact::live_files(table)
        .await
        .map(|(files, _manifests)| files)
}

#[cfg(test)]
#[path = "maintain_tests.rs"]
mod tests;
