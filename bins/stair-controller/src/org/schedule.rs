// SPDX-License-Identifier: Apache-2.0
//! Schedules and pipelines of an org apply (P12.46 SA2, SA4, SA15, E1): what `prepare`
//! refuses, and the one transaction that makes the org database's rows match the new document,
//! its synced tables included (P12.48 E1).

use std::collections::BTreeMap;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use stair_batch::{Cadence, ScheduleError};
use stair_bridge::schedule::{self, NewRun, RunCause, RunKind, Slot, SlotKey};
use stair_bridge::{PgSession, WriteError};
use stair_catalog::OrgId;
use stair_org::{
    BatchInput, BatchWork, ColumnType, DefaultEntry, MaterializedView, OrgDocument, ParamEntry,
    Refresh, SyncedTable, Volatility,
};

use super::service::org_pg_config;
use super::synced::{Changed, changed_tables, stop_and_go_live};
use crate::config::OrgDbAdmin;
use crate::names::storage::org_database;
use crate::provision::OrgFailure;

/// Why a schedule is refused. Never quotes an argument value.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ScheduleRefusal {
    #[error("schedule `{schedule}`: `{function}` is not a declared volatile function")]
    Target { schedule: String, function: String },
    #[error("schedule `{schedule}`: the arguments do not fit the parameters of `{function}`")]
    Args { schedule: String, function: String },
    #[error("schedule `{schedule}`: {error}")]
    Grid {
        schedule: String,
        error: ScheduleError,
    },
    #[error("pipeline `{pipeline}`: {error}")]
    PipelineGrid {
        pipeline: String,
        error: ScheduleError,
    },
}

/// First refusal over every schedule, in document order. Pure.
pub(crate) fn check_schedules(document: &OrgDocument) -> Result<(), ScheduleRefusal> {
    for pipeline in &document.pipelines {
        if let Refresh::Every(every) = &pipeline.refresh {
            Cadence::parse(&every.every, every.offset.as_deref()).map_err(|error| {
                ScheduleRefusal::PipelineGrid {
                    pipeline: pipeline.name.clone(),
                    error,
                }
            })?;
        }
    }
    for schedule in &document.schedules {
        let name = || schedule.name.clone();
        let function = || schedule.call.function.clone();
        Cadence::parse(&schedule.every.every, schedule.every.offset.as_deref()).map_err(
            |error| ScheduleRefusal::Grid {
                schedule: name(),
                error,
            },
        )?;
        let target = document
            .functions
            .iter()
            .find(|f| f.name == schedule.call.function && f.volatility == Volatility::Volatile)
            .ok_or_else(|| ScheduleRefusal::Target {
                schedule: name(),
                function: function(),
            })?;
        if !args_fit(&target.params, &schedule.call.args) {
            return Err(ScheduleRefusal::Args {
                schedule: name(),
                function: function(),
            });
        }
    }
    Ok(())
}

/// Every argument names a parameter and fits its type, and every required parameter has one.
fn args_fit(params: &[ParamEntry], args: &BTreeMap<String, Value>) -> bool {
    let each_fits = args.iter().all(|(name, value)| {
        params
            .iter()
            .any(|param| param.name == *name && value_fits(value, param.ty))
    });
    each_fits
        && params
            .iter()
            .all(|param| param.default != DefaultEntry::Absent || args.contains_key(&param.name))
}

/// The rule a run applies to a JSON argument (`stair-table` `decode_args`, a crate the
/// controller does not link). Text with a NUL byte is refused: Postgres cannot hold it.
fn value_fits(value: &Value, ty: ColumnType) -> bool {
    use ColumnType as T;
    match (ty, value) {
        (_, Value::Null) => true,
        (T::Integer, Value::Number(n)) => n.as_i64().is_some_and(|n| i32::try_from(n).is_ok()),
        (T::Bigint, Value::Number(n)) => n.as_i64().is_some(),
        (T::DoublePrecision, Value::Number(n)) => n.as_f64().is_some_and(f64::is_finite),
        (T::DoublePrecision, Value::String(text)) => {
            matches!(text.as_str(), "NaN" | "Infinity" | "-Infinity")
        }
        (T::Boolean, Value::Bool(_)) => true,
        (T::Text | T::Varchar | T::Timestamp | T::Timestamptz, Value::String(text)) => {
            !text.contains('\0')
        }
        _ => false,
    }
}

/// Reconciles the org database of `org` with `input`, through the provisioning login.
pub(crate) async fn apply_schedules(
    pg: &OrgDbAdmin,
    org: &OrgId,
    input: &BatchInput,
    until: Instant,
) -> Result<(), OrgFailure> {
    if Instant::now() >= until {
        return Err(OrgFailure::Deadline);
    }
    let database = org_database(org);
    let failed = |err| OrgFailure::of_locking(&database, err);
    let mut session = org_pg_config(pg, org)?
        .connect_provisioned()
        .await
        .map_err(failed)?;
    let ran = reconcile(&mut session, input, unix_micros()).await;
    session.close().await;
    ran
}

/// The object a failure on the document, slot and run rows names.
pub(super) const ROWS_OF_SCHEDULES: &str = "stair_meta";

pub(super) fn rows_failed(err: WriteError) -> OrgFailure {
    OrgFailure::of_locking(ROWS_OF_SCHEDULES, err)
}

/// Now, in Unix microseconds, as a run's `due_at` holds it.
pub(super) fn unix_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
        })
}

/// Makes the rows match `input` in one transaction (SA4 "What an apply does to the rows").
/// `now` is in Unix microseconds. No run that `run_later` made is touched: it belongs to no
/// slot. Safe to repeat. A document that the rows already match locks nothing, so it does not
/// wait for a task that holds the document (P12.48 ST14).
pub(crate) async fn reconcile(
    db: &mut PgSession,
    input: &BatchInput,
    now: i64,
) -> Result<(), OrgFailure> {
    let stored = schedule::document_fingerprint(db)
        .await
        .map_err(rows_failed)?;
    if stored.as_deref() == Some(input.document.as_str()) {
        return Ok(());
    }
    db.begin().await.map_err(rows_failed)?;
    if let Err(err) = match_rows(db, input, now).await {
        // The first error is the answer; a failed rollback ends with the session.
        let _ = db.rollback().await;
        return Err(err);
    }
    db.commit().await.map(drop).map_err(rows_failed)
}

async fn match_rows(db: &mut PgSession, input: &BatchInput, now: i64) -> Result<(), OrgFailure> {
    // First, so a task of an older document has finished its write before the rows change.
    schedule::lock_document(db).await.map_err(rows_failed)?;
    let mut stored = schedule::slots(db).await.map_err(rows_failed)?;
    stored.retain(|slot| slot.key != SlotKey::Document);
    let changed = changed_tables(db, input, &stored).await?;
    put_slots(db, input, stored, &changed, now)
        .await
        .map_err(rows_failed)?;
    // After the run rows, because everyone locks in that order (ST6).
    stop_and_go_live(db, input, &changed).await?;
    let document = Slot {
        key: SlotKey::Document,
        declaration: input.document.clone(),
        last_slot: None,
        skipped: 0,
        positions: BTreeMap::new(),
        waiting_for: None,
    };
    schedule::put_slot(db, &document).await.map_err(rows_failed)
}

/// The slot of each schedule and pipeline, and the run that a new or edited one leaves due.
async fn put_slots(
    db: &mut PgSession,
    input: &BatchInput,
    mut stored: Vec<Slot>,
    changed: &[Changed],
    now: i64,
) -> Result<(), WriteError> {
    for work in &input.work {
        let key = match work {
            BatchWork::Schedule(wanted) => SlotKey::Schedule(wanted.name.clone()),
            BatchWork::Pipeline { name, .. } => SlotKey::Pipeline(name.clone()),
        };
        let old = stored
            .iter()
            .position(|slot| slot.key == key)
            .map(|at| stored.swap_remove(at));
        // A declaration that does not decode counts as absent.
        let old = old.and_then(|slot| {
            let declared = serde_json::from_str::<BatchWork>(&slot.declaration).ok()?;
            Some((declared, slot))
        });
        // Edits that a `moveEdits` line moves count as an edit of the table's view (ST14).
        let moves = match work {
            BatchWork::Pipeline { synced, .. } => changed
                .iter()
                .filter(|changed| changed.moves_edits())
                .any(|changed| synced.iter().any(|table| table.table == changed.table)),
            BatchWork::Schedule(_) => false,
        };
        if !moves && old.as_ref().is_some_and(|(declared, _)| declared == work) {
            continue;
        }
        let declaration =
            serde_json::to_string(work).map_err(|_| WriteError::refused("batch declaration"))?;
        match (work, old) {
            (BatchWork::Schedule(wanted), old) => {
                schedule::cancel_open_runs(db, &key).await?;
                let cadence = grid(&wanted.every.every, wanted.every.offset.as_deref())?;
                let slot = Slot {
                    key,
                    declaration,
                    last_slot: Some(cadence.latest_slot_at_or_before(now)),
                    skipped: old.map_or(0, |(_, slot)| slot.skipped),
                    positions: BTreeMap::new(),
                    waiting_for: None,
                };
                schedule::put_slot(db, &slot).await?;
            }
            // A new pipeline: a slot, and one run due now.
            (BatchWork::Pipeline { name, refresh, .. }, None) => {
                schedule::cancel_open_runs(db, &key).await?;
                let slot = Slot {
                    key,
                    declaration,
                    last_slot: newest_slot(refresh, now)?,
                    skipped: 0,
                    positions: BTreeMap::new(),
                    waiting_for: None,
                };
                schedule::put_slot(db, &slot).await?;
                start_deploy_run(db, name, now).await?;
            }
            (
                BatchWork::Pipeline {
                    name,
                    refresh,
                    views,
                    synced,
                },
                Some((declared, mut slot)),
            ) => {
                // The key is a pipeline's, so a stored schedule under it cannot happen.
                let BatchWork::Pipeline {
                    refresh: old_refresh,
                    views: old_views,
                    synced: old_synced,
                    ..
                } = declared
                else {
                    return Err(WriteError::refused("batch declaration"));
                };
                slot.declaration = declaration;
                // The open runs stay: only the trigger starts again.
                if old_refresh != *refresh {
                    slot.last_slot = newest_slot(refresh, now)?;
                    slot.positions = BTreeMap::new();
                    slot.waiting_for = None;
                }
                let change = if moves {
                    ViewsChange::AddedOrEdited
                } else {
                    views_change(&old_views, views, &old_synced, synced)
                };
                let restarts = match change {
                    ViewsChange::None => false,
                    ViewsChange::OnlyRemoved => schedule::cancel_open_runs(db, &key).await? > 0,
                    ViewsChange::AddedOrEdited => {
                        schedule::cancel_open_runs(db, &key).await?;
                        true
                    }
                };
                if restarts {
                    slot.waiting_for = None;
                }
                schedule::put_slot(db, &slot).await?;
                if restarts {
                    start_deploy_run(db, name, now).await?;
                }
            }
        }
    }
    for gone in stored {
        schedule::cancel_open_runs(db, &gone.key).await?;
        schedule::delete_slot(db, &gone.key).await?;
    }
    Ok(())
}

fn grid(every: &str, offset: Option<&str>) -> Result<Cadence, WriteError> {
    Cadence::parse(every, offset).map_err(|_| WriteError::refused("schedule grid"))
}

/// The slot a new or changed trigger starts from. A change trigger has none.
fn newest_slot(refresh: &Refresh, now: i64) -> Result<Option<i64>, WriteError> {
    match refresh {
        Refresh::Every(every) => Ok(Some(
            grid(&every.every, every.offset.as_deref())?.latest_slot_at_or_before(now),
        )),
        Refresh::OnChange { .. } => Ok(None),
    }
}

async fn start_deploy_run(db: &mut PgSession, pipeline: &str, now: i64) -> Result<(), WriteError> {
    let run = NewRun {
        kind: RunKind::Pipeline,
        name: pipeline.to_owned(),
        args: None,
        cause: RunCause::Deploy,
        due_at: now,
    };
    schedule::start_run(db, &run).await.map(drop)
}

/// How the views of one pipeline differ between two declarations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ViewsChange {
    None,
    OnlyRemoved,
    AddedOrEdited,
}

/// A synced table counts as part of its view (P12.48 ST14), so adding, changing or removing
/// one is an edit.
fn views_change(
    old: &[MaterializedView],
    new: &[MaterializedView],
    old_synced: &[SyncedTable],
    new_synced: &[SyncedTable],
) -> ViewsChange {
    if old_synced != new_synced || new.iter().any(|view| !old.contains(view)) {
        ViewsChange::AddedOrEdited
    } else if new.len() < old.len() {
        ViewsChange::OnlyRemoved
    } else {
        ViewsChange::None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use serde_json::json;
    use stair_bridge::PgConfig;
    use stair_bridge::provision::{OrgRoles, render_meta};
    use stair_bridge::schedule::{NewRun, Run, RunCause, RunFilter, RunKind, RunStatus};

    use super::*;

    const HOUR: i64 = 3_600_000_000;
    /// A whole day since the epoch, so 00:00 UTC, plus 90 minutes.
    const NOW: i64 = 20_000 * 24 * HOUR + HOUR + HOUR / 2;

    /// A fresh database holding `stair_meta`, on the disposable server.
    struct Db {
        admin: PgSession,
        db: PgSession,
        name: String,
    }

    impl Db {
        async fn open() -> Db {
            static N: AtomicU32 = AtomicU32::new(0);
            let url = std::env::var("SERVING_POSTGRES_URL")
                .expect("reconcile tests require SERVING_POSTGRES_URL");
            let base = PgConfig::from_url(&url).expect("url");
            let mut admin = base.connect().await.expect("admin");
            let name = format!(
                "reconcile_{}_{}",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            );
            let roles = OrgRoles {
                owner: base.user.clone(),
                writer: format!("{name}_w"),
                table_api: format!("{name}_a"),
            };
            for sql in [
                format!("CREATE DATABASE {name}"),
                format!("CREATE ROLE {}", roles.writer),
                format!("CREATE ROLE {}", roles.table_api),
            ] {
                admin.execute(&sql).await.expect("fixture");
            }
            let mut owner = base.clone();
            owner.database.clone_from(&name);
            let mut db = owner.connect().await.expect("org database");
            for statement in render_meta(&roles).expect("meta DDL") {
                db.execute(statement.sql()).await.expect("provision meta");
            }
            Db { admin, db, name }
        }

        async fn drop_database(mut self) {
            self.db.close().await;
            let name = self.name;
            for sql in [
                format!("DROP DATABASE {name} WITH (FORCE)"),
                format!("DROP ROLE {name}_w, {name}_a"),
            ] {
                self.admin.execute(&sql).await.expect("drop fixture");
            }
        }

        async fn apply(&mut self, document: Value, now: i64) {
            let input = input(document);
            reconcile(&mut self.db, &input, now)
                .await
                .expect("reconcile");
        }

        async fn start(&mut self, name: &str, cause: RunCause) {
            let run = NewRun {
                kind: RunKind::Function,
                name: name.to_owned(),
                args: Some(json!({})),
                cause,
                due_at: NOW,
            };
            self.db.begin().await.expect("begin");
            assert!(
                schedule::start_run(&mut self.db, &run)
                    .await
                    .expect("start")
            );
            self.db.commit().await.expect("commit");
        }

        async fn rows(&mut self) -> (Vec<Slot>, Vec<Run>) {
            let filter = RunFilter {
                limit: 100,
                ..RunFilter::default()
            };
            self.db.begin().await.expect("begin");
            let slots = schedule::slots(&mut self.db).await.expect("slots");
            let runs = schedule::runs(&mut self.db, &filter).await.expect("runs");
            self.db.commit().await.expect("commit");
            (slots, runs)
        }

        async fn slot(&mut self, name: &str) -> Option<Slot> {
            let key = SlotKey::Schedule(name.to_owned());
            self.rows().await.0.into_iter().find(|slot| slot.key == key)
        }

        /// The status of the one run that `cause` made.
        async fn status(&mut self, cause: &RunCause) -> RunStatus {
            let runs = self.rows().await.1;
            let mut made = runs.iter().filter(|run| run.cause == *cause);
            let status = made.next().expect("a run").status;
            assert!(made.next().is_none(), "one run per cause");
            status
        }
    }

    /// The input the controller would write; the fingerprint only has to differ with the work.
    fn input(document: Value) -> BatchInput {
        let document: OrgDocument = serde_json::from_value(document).expect("document");
        let work = document.batch_work();
        let login = || stair_org::OrgLogin {
            user: "u".to_owned(),
            secret: "s".to_owned(),
        };
        BatchInput {
            document: serde_json::to_string(&work).expect("work"),
            work,
            sources: BTreeMap::new(),
            synced: BTreeMap::new(),
            writer: login(),
            table_api: login(),
            lake_writer_secret: None,
        }
    }

    fn every(name: &str, grid: &str) -> Value {
        json!({"name": name, "every": grid, "call": {"function": "sweep", "args": {"days": 1}}})
    }

    fn doc(schedules: &[Value]) -> Value {
        json!({ "schedules": schedules })
    }

    fn by(name: &str) -> RunCause {
        RunCause::Schedule(name.to_owned())
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn reconcile_an_added_schedule_gets_a_slot_at_the_newest_slot_and_no_run() {
        let mut db = Db::open().await;

        db.apply(doc(&[every("hourly", "1h")]), NOW).await;

        let slot = db.slot("hourly").await.expect("slot");
        assert_eq!(slot.last_slot, Some(NOW - HOUR / 2));
        assert_eq!(
            serde_json::from_str::<BatchWork>(&slot.declaration).expect("declaration"),
            input(doc(&[every("hourly", "1h")])).work[0]
        );
        let (slots, runs) = db.rows().await;
        assert_eq!(slots.len(), 2, "the schedule and the document");
        assert!(runs.is_empty(), "no backfill");
        db.drop_database().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn reconcile_a_changed_cadence_function_or_args_cancels_and_moves_the_slot() {
        let mut db = Db::open().await;
        let kept = every("kept", "1h");
        for (field, value, moved_to) in [
            ("every", json!("2h"), NOW + HOUR / 2),
            (
                "call",
                json!({"function": "other", "args": {"days": 1}}),
                NOW + HOUR / 2,
            ),
            (
                "call",
                json!({"function": "sweep", "args": {"days": 2}}),
                NOW + HOUR / 2,
            ),
        ] {
            let before = every("edited", "1h");
            db.apply(doc(&[kept.clone(), before.clone()]), NOW).await;
            db.start("sweep", by("edited")).await;
            let mut after = before;
            after[field] = value;

            db.apply(doc(&[kept.clone(), after]), NOW + HOUR).await;

            assert_eq!(
                db.status(&by("edited")).await,
                RunStatus::Canceled,
                "{field}"
            );
            let slot = db.slot("edited").await.expect("slot");
            assert_eq!(slot.last_slot, Some(moved_to), "{field}");
            let untouched = db.slot("kept").await.expect("kept");
            assert_eq!(untouched.last_slot, Some(NOW - HOUR / 2), "{field}");
            // The next round starts from a schedule that was never there, and no old run.
            db.apply(doc(std::slice::from_ref(&kept)), NOW).await;
            db.db
                .execute("DELETE FROM stair_meta.run")
                .await
                .expect("clear runs");
        }
        db.drop_database().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn reconcile_a_removed_schedule_cancels_its_run_and_deletes_its_slot() {
        let mut db = Db::open().await;
        db.apply(doc(&[every("gone", "1h"), every("kept", "1h")]), NOW)
            .await;
        db.start("sweep", by("gone")).await;
        db.start("sweep", by("kept")).await;

        db.apply(doc(&[every("kept", "1h")]), NOW + HOUR).await;

        assert!(db.slot("gone").await.is_none());
        assert_eq!(db.status(&by("gone")).await, RunStatus::Canceled);
        assert_eq!(db.status(&by("kept")).await, RunStatus::Pending);

        // A document with no schedule at all still reconciles.
        db.apply(json!({}), NOW + HOUR).await;

        assert_eq!(db.status(&by("kept")).await, RunStatus::Canceled);
        let slots = db.rows().await.0;
        assert_eq!(slots.len(), 1);
        assert_eq!(slots[0].key, SlotKey::Document);
        assert_eq!(slots[0].declaration, "[]");
        db.drop_database().await;
    }

    // V25: a task holds the document row while it writes. An equal document does not wait for
    // it, and a changed one does not queue behind it.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn lock_wait_reconcile_asks_for_the_document_only_when_it_changed() {
        let mut db = Db::open().await;
        let first = doc(&[every("hourly", "1h")]);
        db.apply(first.clone(), NOW).await;
        let url = std::env::var("SERVING_POSTGRES_URL").expect("checked by Db::open");
        let mut config = PgConfig::from_url(&url).expect("url");
        config.database.clone_from(&db.name);
        let mut task = config.connect().await.expect("task session");
        task.begin().await.expect("begin");
        assert!(
            schedule::hold_document(&mut task, &input(first.clone()).document)
                .await
                .expect("hold")
        );

        db.apply(first, NOW).await;
        let held = reconcile(&mut db.db, &input(doc(&[every("hourly", "2h")])), NOW)
            .await
            .expect_err("the document row is held");

        assert!(matches!(held, OrgFailure::Busy { .. }), "{held:?}");
        task.close().await;
        db.apply(doc(&[every("hourly", "2h")]), NOW).await;
        db.drop_database().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn reconcile_a_second_time_changes_nothing() {
        let mut db = Db::open().await;
        let document = doc(&[every("hourly", "1h"), every("daily", "1d")]);
        db.apply(document.clone(), NOW).await;
        db.start("sweep", by("hourly")).await;
        let first = db.rows().await;

        db.apply(document, NOW + 48 * HOUR).await;

        assert_eq!(db.rows().await, first);
        db.drop_database().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn reconcile_an_undecodable_stored_declaration_counts_as_absent() {
        let mut db = Db::open().await;
        db.apply(doc(&[every("kept", "1h"), every("gone", "1h")]), NOW)
            .await;
        db.start("sweep", by("kept")).await;
        db.start("sweep", by("gone")).await;
        db.db
            .execute(
                "UPDATE stair_meta.schedule_slot SET declaration = 'not json', skipped = 7 \
                 WHERE kind = 'schedule'",
            )
            .await
            .expect("break");

        db.apply(doc(&[every("kept", "1h")]), NOW + HOUR).await;

        assert_eq!(db.status(&by("kept")).await, RunStatus::Canceled);
        assert_eq!(db.status(&by("gone")).await, RunStatus::Canceled);
        assert!(db.slot("gone").await.is_none());
        let slot = db.slot("kept").await.expect("rewritten");
        assert_eq!(slot.skipped, 0);
        assert_eq!(slot.last_slot, Some(NOW + HOUR / 2));
        assert!(serde_json::from_str::<BatchWork>(&slot.declaration).is_ok());
        db.drop_database().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn reconcile_leaves_run_later_rows_untouched() {
        let mut db = Db::open().await;
        // The calling function has the schedule's name, so only the cause tells them apart.
        let later = RunCause::Function("sweep".to_owned());
        db.apply(doc(&[every("sweep", "1h")]), NOW).await;
        db.start("sweep", later.clone()).await;

        db.apply(doc(&[every("sweep", "2h")]), NOW).await;
        db.apply(json!({}), NOW).await;

        assert_eq!(db.status(&later).await, RunStatus::Pending);
        db.drop_database().await;
    }

    #[test]
    fn pipeline_views_change_tells_an_edit_from_a_removal() {
        let view = |name: &str, query: &str| MaterializedView {
            name: name.to_owned(),
            columns: Vec::new(),
            query: query.to_owned(),
        };
        let both = [view("a", "1"), view("b", "2")];

        assert_eq!(views_change(&both, &both, &[], &[]), ViewsChange::None);
        assert_eq!(
            views_change(&both, &both[..1], &[], &[]),
            ViewsChange::OnlyRemoved
        );
        for changed in [
            vec![view("a", "9"), view("b", "2")],
            vec![view("a", "1"), view("c", "2")],
            vec![view("a", "1"), view("b", "2"), view("c", "3")],
            vec![view("a", "9")],
        ] {
            assert_eq!(
                views_change(&both, &changed, &[], &[]),
                ViewsChange::AddedOrEdited
            );
        }
    }

    /// A pipeline's name, its trigger and its views as `(name, query)`.
    type Declared<'a> = (&'a str, Value, &'a [(&'a str, &'a str)]);

    fn piped(pipelines: &[Declared<'_>]) -> Value {
        let views: Vec<Value> = pipelines
            .iter()
            .flat_map(|(_, _, views)| views.iter())
            .map(|(name, query)| {
                json!({"name": name, "columns": [{"name": "n", "type": "bigint"}], "query": query})
            })
            .collect();
        let pipelines: Vec<Value> = pipelines
            .iter()
            .map(|(name, refresh, views)| {
                let names: Vec<&str> = views.iter().map(|(name, _)| *name).collect();
                json!({"name": name, "views": names, "refresh": refresh})
            })
            .collect();
        json!({"materialized_views": views, "pipelines": pipelines})
    }

    impl Db {
        async fn pipeline(&mut self, name: &str) -> Option<Slot> {
            let key = SlotKey::Pipeline(name.to_owned());
            self.rows().await.0.into_iter().find(|slot| slot.key == key)
        }

        /// The status of each run of one pipeline, oldest first.
        async fn runs_of(&mut self, name: &str) -> Vec<RunStatus> {
            let mut runs = self.rows().await.1;
            runs.retain(|run| run.name == name);
            runs.sort_by_key(|run| run.due_at);
            runs.iter().map(|run| run.status).collect()
        }
    }

    const ONE: (&str, &str) = ("one", "select 1 as n");
    const TWO: (&str, &str) = ("two", "select 2 as n");

    fn hourly() -> Value {
        json!({"every": "1h"})
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn pipeline_reconcile_adds_one_due_run_and_removes_slot_and_runs() {
        let mut db = Db::open().await;
        let both = piped(&[
            ("clocked", hourly(), &[ONE]),
            ("watched", json!({"on_change": ["t"]}), &[TWO]),
        ]);

        db.apply(both.clone(), NOW).await;

        let clocked = db.pipeline("clocked").await.expect("slot");
        assert_eq!(clocked.last_slot, Some(NOW - HOUR / 2));
        assert_eq!(db.pipeline("watched").await.expect("slot").last_slot, None);
        assert_eq!(db.runs_of("clocked").await, [RunStatus::Pending]);
        assert_eq!(db.runs_of("watched").await, [RunStatus::Pending]);
        assert!(
            db.rows()
                .await
                .1
                .iter()
                .all(|run| run.cause == RunCause::Deploy)
        );

        // The same document again starts nothing.
        let first = db.rows().await;
        db.apply(both, NOW + HOUR).await;
        assert_eq!(db.rows().await, first);

        db.apply(piped(&[("clocked", hourly(), &[ONE])]), NOW + HOUR)
            .await;

        assert!(db.pipeline("watched").await.is_none());
        assert_eq!(db.runs_of("watched").await, [RunStatus::Canceled]);
        assert_eq!(db.runs_of("clocked").await, [RunStatus::Pending]);
        db.drop_database().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn pipeline_reconcile_a_new_trigger_alone_keeps_the_open_run() {
        let mut db = Db::open().await;
        db.apply(piped(&[("p", hourly(), &[ONE])]), NOW).await;

        db.apply(piped(&[("p", json!({"every": "2h"}), &[ONE])]), NOW)
            .await;

        let slot = db.pipeline("p").await.expect("slot");
        assert_eq!(slot.last_slot, Some(NOW - HOUR - HOUR / 2));
        assert_eq!(db.runs_of("p").await, [RunStatus::Pending]);

        db.apply(piped(&[("p", json!({"on_change": ["t"]}), &[ONE])]), NOW)
            .await;

        assert_eq!(db.pipeline("p").await.expect("slot").last_slot, None);
        assert_eq!(db.runs_of("p").await, [RunStatus::Pending]);
        db.drop_database().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn pipeline_reconcile_an_edited_or_added_view_cancels_and_starts_again() {
        let mut db = Db::open().await;
        db.apply(piped(&[("p", hourly(), &[ONE])]), NOW).await;
        let edited = ("one", "select 3 as n");

        db.apply(piped(&[("p", hourly(), &[edited])]), NOW + 1)
            .await;

        assert_eq!(
            db.runs_of("p").await,
            [RunStatus::Canceled, RunStatus::Pending]
        );
        let slot = db.pipeline("p").await.expect("slot");
        assert_eq!(
            slot.last_slot,
            Some(NOW - HOUR / 2),
            "the grid does not move"
        );

        db.apply(piped(&[("p", hourly(), &[edited, TWO])]), NOW + 2)
            .await;

        assert_eq!(
            db.runs_of("p").await,
            [RunStatus::Canceled, RunStatus::Canceled, RunStatus::Pending]
        );
        db.drop_database().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn pipeline_reconcile_a_removed_view_starts_a_run_only_when_it_canceled_one() {
        let mut db = Db::open().await;
        db.apply(
            piped(&[
                ("busy", hourly(), &[ONE, TWO]),
                (
                    "idle",
                    hourly(),
                    &[("x", "select 4 as n"), ("y", "select 5 as n")],
                ),
            ]),
            NOW,
        )
        .await;
        db.db
            .execute("DELETE FROM stair_meta.run WHERE name = 'idle'")
            .await
            .expect("no open run");

        db.apply(
            piped(&[
                ("busy", hourly(), &[ONE]),
                ("idle", hourly(), &[("x", "select 4 as n")]),
            ]),
            NOW + 1,
        )
        .await;

        assert_eq!(
            db.runs_of("busy").await,
            [RunStatus::Canceled, RunStatus::Pending]
        );
        assert!(db.runs_of("idle").await.is_empty());

        // A view that moves is removed from one pipeline and added to the other.
        db.apply(
            piped(&[("idle", hourly(), &[("x", "select 4 as n"), ONE])]),
            NOW + 2,
        )
        .await;

        assert!(db.pipeline("busy").await.is_none());
        assert_eq!(
            db.runs_of("busy").await,
            [RunStatus::Canceled, RunStatus::Canceled]
        );
        assert_eq!(db.runs_of("idle").await, [RunStatus::Pending]);
        db.drop_database().await;
    }
}
