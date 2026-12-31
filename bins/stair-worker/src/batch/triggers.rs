// SPDX-License-Identifier: Apache-2.0
//! What starts runs (P12.46 E2, E4): each due slot of a schedule or of a pipeline's `every`, and
//! each change of a watched table, adds at most one pending run. The two kinds run as two loops,
//! so a slow Iceberg catalog delays no clock (PD7).

use std::sync::Arc;
use std::time::Duration;

use stair_batch::Cadence;
use stair_bridge::WriteError;
use stair_bridge::schedule::{self, NewRun, RunCause, RunKind, SlotKey};
use stair_org::BatchWork;
use stair_rt::CancellationToken;

use super::now_us;
use super::org_db::{DbStop, Hold, OrgDb, RETRY_PAUSE};
use super::sources::Sources;
use crate::task::TaskError;

/// How often the watched tables are looked at (SA6), in microseconds.
const CHECK_EVERY_US: i64 = 60_000_000;

/// One thing that starts runs, and the slot row it belongs to.
pub(crate) struct Trigger {
    pub(crate) key: SlotKey,
    pub(crate) when: When,
}

pub(crate) enum When {
    /// At each slot of the grid.
    Every(Cadence),
    /// When one of these tables changed.
    OnChange(Vec<String>),
}

/// Fires every trigger when it is due until `stop`.
pub(crate) async fn run_triggers(
    mut db: OrgDb,
    sources: Arc<dyn Sources>,
    triggers: Vec<Trigger>,
    stop: CancellationToken,
) -> Result<(), TaskError> {
    // Each is due at once: a slot missed while no task ran starts its newest run now (SA5).
    let mut due = vec![i64::MIN; triggers.len()];
    while !stop.is_cancelled() {
        let Some(at) = (0..due.len()).min_by_key(|&at| due[at]) else {
            stop.cancelled().await;
            break;
        };
        let now = now_us();
        if due[at] > now {
            tokio::select! {
                () = stop.cancelled() => {}
                () = tokio::time::sleep(Duration::from_micros(due[at].abs_diff(now))) => {}
            }
            continue;
        }
        let trigger = &triggers[at];
        // A load of a watched table can hang, and a dropped transaction rolls back.
        let fired = tokio::select! {
            () = stop.cancelled() => break,
            fired = async {
                match &trigger.when {
                    When::Every(_) => fire(&mut db, trigger, now).await,
                    When::OnChange(watched) => {
                        check(&mut db, &*sources, &trigger.key, watched, now).await
                    }
                }
            } => fired,
        };
        match fired {
            Ok(()) => {
                due[at] = match &trigger.when {
                    When::Every(cadence) => cadence.next_slot_after(now),
                    When::OnChange(_) => now.saturating_add(CHECK_EVERY_US),
                };
            }
            Err(stopped) => {
                let Some(error) = stopped.settle(&stop).await? else {
                    break;
                };
                tracing::warn!(error = %error, "a trigger was not fired; trying again");
                // Only this trigger waits, so one unreadable slot stops no other (SA-L5).
                due[at] =
                    now.saturating_add(i64::try_from(RETRY_PAUSE.as_micros()).unwrap_or(i64::MAX));
            }
        }
    }
    Ok(())
}

/// One due slot: lock the slot, add a run for the newest slot of the grid, move the slot.
pub(super) async fn fire(db: &mut OrgDb, trigger: &Trigger, now: i64) -> Result<(), DbStop> {
    let When::Every(cadence) = &trigger.when else {
        return Ok(());
    };
    let newest = cadence.latest_slot_at_or_before(now);
    let every_us = i64::try_from(cadence.every_ms())
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000);
    db.transaction(Hold::TaskAndDocument, async |session| {
        let Some(mut slot) = schedule::lock_slot(session, &trigger.key).await? else {
            return Ok(());
        };
        if slot.last_slot.is_some_and(|last| last >= newest) {
            return Ok(());
        }
        // Slots between the stored one and the newest were missed: only the newest runs (SA5).
        let missed = slot.last_slot.map_or(0, |last| {
            u64::try_from(newest.saturating_sub(last) / every_us - 1).unwrap_or(0)
        });
        let run = match &trigger.key {
            SlotKey::Pipeline(name) => pipeline_run(name, RunCause::Schedule(name.clone()), newest),
            SlotKey::Schedule(_) | SlotKey::Document => {
                // The held document is the one the controller wrote the declaration from.
                let Ok(BatchWork::Schedule(declared)) = serde_json::from_str(&slot.declaration)
                else {
                    return Err(WriteError::refused("schedule declaration"));
                };
                NewRun {
                    kind: RunKind::Function,
                    name: declared.call.function,
                    args: Some(serde_json::Value::Object(
                        declared.call.args.into_iter().collect(),
                    )),
                    cause: RunCause::Schedule(declared.name),
                    due_at: newest,
                }
            }
        };
        let started = schedule::start_run(session, &run).await?;
        slot.skipped += missed + u64::from(!started);
        slot.last_slot = Some(newest);
        schedule::put_slot(session, &slot).await
    })
    .await
}

fn pipeline_run(name: &str, cause: RunCause, due_at: i64) -> NewRun {
    NewRun {
        kind: RunKind::Pipeline,
        name: name.to_owned(),
        args: None,
        cause,
        due_at,
    }
}

/// One change check of a pipeline (E4): load the watched tables, lock the slot, and add a run
/// when a position differs from the one the last started run saw. The claim stores positions,
/// not this check. A table that cannot be read is left out until the next one.
pub(super) async fn check(
    db: &mut OrgDb,
    sources: &dyn Sources,
    key: &SlotKey,
    watched: &[String],
    now: i64,
) -> Result<(), DbStop> {
    let SlotKey::Pipeline(name) = key else {
        return Ok(());
    };
    let mut positions = Vec::with_capacity(watched.len());
    for label in watched {
        match sources.load(label).await {
            Ok(table) => positions.push((label, table.position())),
            Err(error) => {
                tracing::debug!(table = %label, error = %error, "a watched table was not checked");
            }
        }
    }
    db.transaction(Hold::TaskAndDocument, async |session| {
        let Some(slot) = schedule::lock_slot(session, key).await? else {
            return Ok(());
        };
        let changed = positions
            .iter()
            .find(|(label, position)| slot.positions.get(*label) != Some(position));
        if let Some((label, _)) = changed {
            let run = pipeline_run(name, RunCause::Change((*label).clone()), now);
            // One pending run per pipeline is enough: it reads the newest rows.
            schedule::start_run(session, &run).await?;
        }
        Ok(())
    })
    .await
}
