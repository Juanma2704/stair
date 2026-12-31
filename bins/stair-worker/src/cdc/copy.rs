// SPDX-License-Identifier: Apache-2.0
//! The table copy (D-CDC6): a temporary slot exports a snapshot and its consistent LSN `C_t`;
//! every row at that snapshot becomes a `copy` record; the copy is recorded and the temporary
//! slot dies with its session. The main stream has not started, so it is paused.

use std::time::{SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use stair_bridge::cdc::{CdcMeta, CopyDone, Relation, ReplicationSession, SourcePoint};
use stair_codec::{LayoutSpec, PositionClass, SourcePosition};
use stair_log::{LogAppend, LogRecord};

use super::append::share;
use super::map::{Change, Shape, to_record};
use super::stop::{CdcStop, RebuildReason};
use super::{Env, Header, TableRun, point};

/// Longest slot name Postgres accepts.
const SLOT_NAME_MAX: usize = 63;
const TEMP_SLOT_SUFFIX: &str = "_tmp";

fn temp_slot(slot: &str) -> String {
    let keep = SLOT_NAME_MAX - TEMP_SLOT_SUFFIX.len();
    format!("{}{TEMP_SLOT_SUFFIX}", &slot[..slot.len().min(keep)])
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| i64::try_from(since.as_micros()).ok())
        .unwrap_or(1)
        .max(1)
}

/// Copies `run`'s table and records it. Every failure before the record commits is
/// `Rebuild { CopyFailed, this table }` (program § 4.3 step 5).
pub(crate) async fn copy_table<L: LogAppend>(
    env: &Env<L>,
    meta: &mut CdcMeta,
    recorded: Header,
    run: &mut TableRun,
) -> Result<(), CdcStop> {
    let failed = CdcStop::Rebuild {
        reason: RebuildReason::CopyFailed,
        tables: vec![run.table.table_id],
    };
    match copy(env, meta, recorded, run).await {
        Ok(()) => Ok(()),
        Err(err) => {
            tracing::warn!(error = ?err, "cdc.copy_failed");
            meta.abandon_copy().await;
            Err(failed)
        }
    }
}

async fn copy<L: LogAppend>(
    env: &Env<L>,
    meta: &mut CdcMeta,
    recorded: Header,
    run: &mut TableRun,
) -> Result<(), CdcStop> {
    let table = &run.table;
    let newest = table
        .layouts
        .last()
        .ok_or_else(|| CdcStop::fault("table has no layout"))?;
    let spec = LayoutSpec::from(newest.clone());
    let names: Vec<&str> = spec
        .columns
        .iter()
        .filter(|c| c.added_in <= spec.revision && c.dropped_in.is_none_or(|d| d > spec.revision))
        .filter_map(|c| table.columns.iter().find(|n| n.id == c.id))
        .map(|n| n.name.as_str())
        .collect();
    let shape = Shape::new(table, newest, &names)
        .ok_or_else(|| CdcStop::fault("copy columns do not match the layout"))?;
    let relation = Relation {
        schema: table.relation.schema.clone(),
        table: table.relation.table.clone(),
    };
    let columns: Vec<String> = names.iter().map(|n| (*n).to_owned()).collect();

    let mut second = ReplicationSession::connect(
        &env.endpoint,
        &env.cfg.role,
        &env.password().await?,
        &env.cfg.database,
    )
    .await?;
    let created = second
        .create_slot(&temp_slot(&env.cfg.slot), true, false)
        .await?;
    let snapshot = created
        .snapshot
        .ok_or_else(|| CdcStop::fault("temporary slot exported no snapshot"))?;
    let lsn = created.consistent_lsn;

    let (n, boundary) = {
        let rows = meta.copy_rows(&snapshot, &relation, &columns).await?;
        let mut rows = std::pin::pin!(rows);
        let (mut n, mut pending, mut bytes) = (0u64, Vec::<LogRecord>::new(), 0u64);
        let mut boundary = None;
        while let Some(row) = rows.next().await {
            let source = SourcePosition {
                lsn,
                class: PositionClass::Copy,
                ordinal: n,
            };
            for rec in to_record(&shape, Change::Copy(row?), source, now_us())? {
                bytes += (rec.key.len() + rec.value.as_ref().map_or(0, |v| v.len())) as u64;
                pending.push(rec);
            }
            n += 1;
            if bytes >= env.settings.share_max {
                let call = std::mem::take(&mut pending);
                boundary = Some(share(&*env.log, &run.stream, call, env.settings.share_max).await?);
                bytes = 0;
            }
        }
        if !pending.is_empty() {
            boundary = Some(share(&*env.log, &run.stream, pending, env.settings.share_max).await?);
        }
        (n, boundary)
    };

    let last: Option<SourcePoint> = n.checked_sub(1).map(|ordinal| {
        point(SourcePosition {
            lsn,
            class: PositionClass::Copy,
            ordinal,
        })
    });
    let done = CopyDone { lsn, rows: n };
    let boundary = boundary.map_or_else(Vec::new, |b| b.to_bytes().to_vec());
    let mut row = run.row(Some(done));
    row.boundary.clone_from(&boundary);
    row.last_source = last;
    meta.record(&recorded.with_tables(vec![row])).await?;
    run.boundary = boundary;
    run.last_source = last;
    run.copy = Some(done);
    drop(second);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_temporary_slot_name_fits_postgres() {
        assert_eq!(temp_slot("stair_cdc_acme"), "stair_cdc_acme_tmp");
        assert_eq!(temp_slot(&"a".repeat(63)).len(), 63);
    }
}
