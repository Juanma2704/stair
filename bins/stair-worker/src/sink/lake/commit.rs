// SPDX-License-Identifier: Apache-2.0
//! The committer (P12.37 D-IC4): one ingest commit against the table the
//! caller last saw, then the compaction results it drains. It never builds a
//! `Transaction` itself; `IcebergCatalog::commit` pins the base (V4).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use iceberg::spec::{DataContentType, DataFile, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use stair_bridge::{IcebergCatalog, KeyIndexStore, Progress};
use stair_codec::{CanonicalKey, SourcePosition};

use super::compact::{Rewrite, live_files};
use super::key_index::{IndexChange, KeyIndex};
use super::rows::delete_files_by_target;
use super::shape::SchemaChange;
use super::stop::{LakeCause, LakeStop, permanent, retryable};
use super::upsert::{KeyedRewrite, UpsertPlan, plan_keyed_rewrite};
use super::watermark::{
    BatchRange, Landing, SOURCE_KEY, WATERMARK_KEY, WRITER_FORMAT_KEY, Watermark,
};
use crate::metrics::{self, RewriteEnd, RewriteKind};

/// Commit calls per batch before the task stops `Retryable`.
pub(crate) const MAX_COMMIT_ATTEMPTS: u32 = 3;
/// Pause after an attempt that did not land; doubles each attempt.
pub(crate) const COMMIT_BACKOFF: Duration = Duration::from_millis(200);

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Committed,
    Skipped,
}

/// Closed data files and the log range they cover. The committer owns its input.
pub(crate) struct Batch {
    pub files: Vec<DataFile>,
    pub range: BatchRange,
    /// Every key the batch puts or deletes, in key order; empty for an append-only table.
    pub keys: Vec<CanonicalKey>,
    /// The highest source position of a CDC batch; `None` for a Table API batch.
    pub top: Option<SourcePosition>,
}

/// A failed file rewrite whose files may still be deleted once the next ingest
/// commit makes a late landing impossible (PD12).
pub(crate) struct DroppedRewrite {
    pub snapshot_id: i64,
    pub files: Vec<String>,
}

pub(crate) async fn reload(c: &IcebergCatalog, table: &Table) -> Result<Table, LakeStop> {
    c.handle()
        .load_table(table.identifier())
        .await
        .map_err(retryable)
}

/// Appends `batch` and moves `W`, in the snapshot summary and the table
/// property of one commit (IC-L2). On a failed commit it reloads and classifies
/// the stored `W` against the batch: landed, not landed, or foreign.
pub(crate) async fn commit_batch(
    c: &IcebergCatalog,
    table: &mut Table,
    w: &mut Watermark,
    batch: Batch,
) -> Result<Outcome, LakeStop> {
    commit_range(c, table, w, &batch.range, batch.top, false, |tx, pairs| {
        // File names are random and the `W` landing check catches a repeated batch, so the
        // fork's duplicate check (one read per manifest at the head) can never fire.
        tx.fast_append()
            .with_check_duplicate(false)
            .add_data_files(batch.files.clone())
            .set_snapshot_properties(pairs.clone())
            .apply(tx)
    })
    .await
}

/// Commits one keyed batch as an `overwrite`: its data files, the merged delete files and the
/// removal of the delete files they replace. A refused commit is retried only while the head
/// is the one the deletes were planned on (D-IC12). Precondition: `!plan.is_empty()`.
pub(crate) async fn commit_upsert(
    c: &IcebergCatalog,
    table: &mut Table,
    w: &mut Watermark,
    range: &BatchRange,
    top: Option<SourcePosition>,
    plan: &UpsertPlan,
) -> Result<Outcome, LakeStop> {
    commit_range(c, table, w, range, top, true, |tx, pairs| {
        overwrite_action(tx, plan, pairs)
    })
    .await
}

/// The `overwrite` of one keyed plan, carrying `pairs` as snapshot properties.
fn overwrite_action(
    tx: Transaction,
    plan: &UpsertPlan,
    pairs: &HashMap<String, String>,
) -> iceberg::Result<Transaction> {
    let mut action = tx
        .overwrite_files()
        .add_data_files(plan.add.clone())
        .delete_files(plan.remove_deletes.clone());
    action.set_snapshot_properties(pairs.clone());
    action.apply(tx)
}

/// The commit loop both ingest paths share. `same_head` stops the retry once the head moved.
async fn commit_range(
    c: &IcebergCatalog,
    table: &mut Table,
    w: &mut Watermark,
    range: &BatchRange,
    top: Option<SourcePosition>,
    same_head: bool,
    action: impl Fn(Transaction, &HashMap<String, String>) -> iceberg::Result<Transaction>,
) -> Result<Outcome, LakeStop> {
    let next = w.advanced(range).with_source(top);
    let pairs = next.summary();
    let planned_on = table.metadata().current_snapshot_id();
    for attempt in 1..=MAX_COMMIT_ATTEMPTS {
        if attempt > 1 {
            crate::metrics::lake_retried();
        }
        let landed = c
            .commit(table, |tx| {
                let tx = action(tx, &pairs)?;
                let mut props = tx.update_table_properties();
                for (key, value) in &pairs {
                    props = props.set(key.clone(), value.clone());
                }
                Ok(props.apply(tx)?)
            })
            .await;
        if let Ok(committed) = landed {
            *table = committed;
            *w = next;
            return Ok(Outcome::Committed);
        }
        let reloaded = reload(c, table).await?;
        let stored =
            Watermark::from_head(&reloaded).map_err(|_| permanent(LakeCause::Watermark))?;
        match stored.landing(range) {
            Landing::Landed => {
                *table = reloaded;
                *w = stored;
                return Ok(Outcome::Skipped);
            }
            Landing::Foreign => {
                return Err(LakeStop::Fenced {
                    table: table.identifier().to_string(),
                });
            }
            Landing::NotLanded => {
                let moved = same_head && reloaded.metadata().current_snapshot_id() != planned_on;
                *table = reloaded;
                if moved {
                    return Err(LakeStop::Retryable(
                        "the head moved under a keyed plan".to_owned(),
                    ));
                }
            }
        }
        if attempt < MAX_COMMIT_ATTEMPTS {
            tokio::time::sleep(COMMIT_BACKOFF * attempt).await;
        }
    }
    Err(LakeStop::Retryable(format!(
        "commit to {} did not land in {MAX_COMMIT_ATTEMPTS} attempts",
        table.identifier()
    )))
}

fn paths(files: &[DataFile]) -> Vec<String> {
    files.iter().map(|f| f.file_path().to_owned()).collect()
}

fn fresh_snapshot_id(table: &Table) -> i64 {
    loop {
        let id = rand::random::<i64>() & i64::MAX;
        if id != 0 && table.metadata().snapshot_by_id(id).is_none() {
            return id;
        }
    }
}

/// What a keyed table adds to a rewrite: its key index, the store behind it and the progress
/// the index write is fenced by.
pub(crate) type Keyed<'a, S> = Option<(&'a mut KeyIndex, &'a mut S, &'a Progress)>;

/// Commits one compaction result on `table`, the head the committer just committed. A failed
/// commit never stops the task: the group is dropped. Only a key index step can return `Err`.
pub(crate) async fn apply_rewrite<S: KeyIndexStore>(
    c: &IcebergCatalog,
    table: &mut Table,
    rewrite: Rewrite,
    dropped: &mut Vec<DroppedRewrite>,
    mut keyed: Keyed<'_, S>,
) -> Result<(), LakeStop> {
    let parent = table.metadata().current_snapshot_id();
    let kind = match &rewrite {
        Rewrite::Files { .. } => RewriteKind::Files,
        Rewrite::Manifests { .. } => RewriteKind::Manifests,
    };
    let change = match rewrite {
        Rewrite::Files {
            added,
            removed,
            moved,
            start,
            start_sequence,
        } => {
            let id = fresh_snapshot_id(table);
            let files = paths(&added);
            // The fork does not refuse a rewrite whose removed file is already gone, so a
            // stale group would land and duplicate its rows. Check the head first.
            let live = live_files(table).await.ok().map(|(live, _)| live);
            let Some(live) = live.filter(|live| all_live(live, &removed)) else {
                metrics::rewrite(kind, RewriteEnd::Dropped);
                dropped.push(DroppedRewrite {
                    snapshot_id: id,
                    files,
                });
                return Ok(());
            };
            let group = Group {
                id,
                added,
                removed,
                start,
                start_sequence,
            };
            let prepared = match &mut keyed {
                Some((index, store, _)) => {
                    prepare_keyed(table, &live, group, &moved, index, &mut **store).await?
                }
                None => Prepared::Replace(group, IndexChange::default()),
            };
            land_files(c, table, prepared, files, dropped).await
        }
        Rewrite::Manifests { start } => {
            tracing::debug!(start, "lake.manifest_rewrite");
            land_manifests(c, table).await.then(IndexChange::default)
        }
    };
    let ended = if change.is_some() {
        RewriteEnd::Landed
    } else {
        RewriteEnd::Dropped
    };
    metrics::rewrite(kind, ended);
    let Some((index, store, progress)) = keyed else {
        return Ok(());
    };
    match change {
        Some(change) => match table.metadata().current_snapshot_id() {
            Some(head) => index.apply(store, progress, change, parent, head).await,
            None => Ok(()),
        },
        None => index.bring_to(store, progress, table).await.map(drop),
    }
}

/// One compaction result, with the id it will commit under.
struct Group {
    id: i64,
    added: Vec<DataFile>,
    removed: Vec<DataFile>,
    start: i64,
    start_sequence: i64,
}

/// The way a result lands: as a `replace`, or as an `overwrite` that also deletes stale rows.
enum Prepared {
    Replace(Group, IndexChange),
    /// The stale-row deletes, and `W` to set by hand.
    Overwrite(Group, Vec<DataFile>, HashMap<String, String>, IndexChange),
}

fn all_live(live: &[DataFile], removed: &[DataFile]) -> bool {
    let live: HashSet<&str> = live.iter().map(DataFile::file_path).collect();
    removed.iter().all(|f| live.contains(f.file_path()))
}

/// Looks up the moved keys at the head, then splits the result into moves and stale rows. The
/// delete files of the removed data files leave with them, so none dangles.
async fn prepare_keyed<S: KeyIndexStore>(
    table: &Table,
    live: &[DataFile],
    mut group: Group,
    moved: &[super::key_index::FileKeys],
    index: &mut KeyIndex,
    store: &mut S,
) -> Result<Prepared, LakeStop> {
    let keys: Vec<CanonicalKey> = moved
        .iter()
        .flat_map(|file| file.rows.iter().map(|(key, _)| key.clone()))
        .collect();
    let found = index
        .lookup(store, table.metadata().current_snapshot_id(), &keys)
        .await?;
    let plan = plan_keyed_rewrite(table, &group.removed, &group.added, moved, &found).await?;
    let deletes = delete_files_by_target(live)?;
    let own_deletes: Vec<DataFile> = group
        .removed
        .iter()
        .filter(|f| f.content_type() == DataContentType::Data)
        .filter_map(|f| deletes.get(f.file_path()).cloned())
        .collect();
    group.removed.extend(own_deletes);
    Ok(match plan {
        KeyedRewrite::Replace { moved } => Prepared::Replace(group, moved),
        KeyedRewrite::Overwrite {
            stale_deletes,
            moved,
        } => {
            let w = Watermark::from_head(table).map_err(|_| permanent(LakeCause::Watermark))?;
            Prepared::Overwrite(group, stale_deletes, w.summary(), moved)
        }
    })
}

/// Commits `prepared`. `Some(change)` when it landed and the index must apply `change`; `None`
/// when the outcome is unknown or it did not land, so the index is brought to the reloaded head.
async fn land_files(
    c: &IcebergCatalog,
    table: &mut Table,
    prepared: Prepared,
    files: Vec<String>,
    dropped: &mut Vec<DroppedRewrite>,
) -> Option<IndexChange> {
    let (group, stale, change) = match prepared {
        Prepared::Replace(group, change) => (group, None, change),
        Prepared::Overwrite(group, stale, w, change) => (group, Some((stale, w)), change),
    };
    let id = group.id;
    let result = c
        .commit(table, |tx| {
            let Group {
                added,
                removed,
                start,
                start_sequence,
                ..
            } = group;
            match stale {
                None => {
                    let action = tx
                        .rewrite_files()
                        .set_snapshot_id(id)
                        .delete_files(removed)
                        .add_data_files(added)
                        .validate_from_snapshot_id(start)
                        .set_new_data_file_sequence_number(start_sequence)
                        .set_inherit_parent_snapshot_properties(true);
                    Ok(action.apply(tx)?)
                }
                // The fork's overwrite action cannot inherit the parent's properties, so `W`
                // is set by hand (D-IC16); it never validates from the plan's snapshot.
                Some((stale, w)) => {
                    let mut action = tx
                        .overwrite_files()
                        .set_snapshot_id(id)
                        .delete_files(removed)
                        .add_data_files(added.into_iter().chain(stale))
                        .set_new_data_file_sequence_number(start_sequence);
                    action.set_snapshot_properties(w);
                    Ok(action.apply(tx)?)
                }
            }
        })
        .await;
    match result {
        Ok(committed) => {
            *table = committed;
            Some(change)
        }
        // A lost reply is told from a refusal by the reloaded head.
        Err(_) => {
            if let Ok(reloaded) = reload(c, table).await {
                let landed = reloaded.metadata().snapshot_by_id(id).is_some();
                *table = reloaded;
                if landed {
                    return None;
                }
            }
            dropped.push(DroppedRewrite {
                snapshot_id: id,
                files,
            });
            None
        }
    }
}

/// Commits the manifest rewrite. `true` when it landed.
async fn land_manifests(c: &IcebergCatalog, table: &mut Table) -> bool {
    let inherited = table
        .metadata()
        .current_snapshot()
        .map(|s| {
            [WATERMARK_KEY, WRITER_FORMAT_KEY, SOURCE_KEY]
                .into_iter()
                .filter_map(|key| {
                    let value = s.summary().additional_properties.get(key)?;
                    Some((key.to_owned(), value.clone()))
                })
                .collect()
        })
        .unwrap_or_default();
    let result = c
        .commit(table, |tx| {
            let action = tx
                .rewrite_manifests()
                .cluster_by(Box::new(|f: &DataFile| f.partition_spec_id().to_string()))
                .set_snapshot_properties(inherited);
            Ok(action.apply(tx)?)
        })
        .await;
    match result {
        Ok(committed) => {
            *table = committed;
            true
        }
        Err(_) => {
            if let Ok(reloaded) = reload(c, table).await {
                *table = reloaded;
            }
            false
        }
    }
}

/// Runs after an ingest commit returns `Committed` or `Skipped`. That commit
/// moved `main` past every dropped rewrite's base, so a delayed copy of the
/// request now fails its `RefSnapshotIdMatch` and can never land. An entry
/// whose snapshot id is absent has its files deleted; a delete failure leaves
/// them to the orphan loop.
pub(crate) async fn delete_dropped(table: &Table, dropped: &mut Vec<DroppedRewrite>) {
    for entry in dropped.drain(..) {
        if table.metadata().snapshot_by_id(entry.snapshot_id).is_some() {
            continue;
        }
        for path in &entry.files {
            if let Err(err) = table.file_io().delete(path).await {
                tracing::warn!(error = %err, "lake.dropped_rewrite_delete_failed");
            }
        }
    }
}

fn schema_landed(
    schema: &Schema,
    add: &[(String, Type)],
    drop: &[String],
    widen: &[String],
    props: &[(String, String)],
    properties: &HashMap<String, String>,
) -> bool {
    let have: HashSet<&str> = schema
        .as_struct()
        .fields()
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    let widened = |name: &String| {
        schema
            .field_by_name(name)
            .is_some_and(|f| *f.field_type == Type::Primitive(PrimitiveType::Long))
    };
    add.iter().all(|(name, _)| have.contains(name.as_str()))
        && drop.iter().all(|n| !have.contains(n.as_str()))
        && widen.iter().all(widened)
        && props.iter().all(|(k, v)| properties.get(k) == Some(v))
}

/// Commits `update_schema` on `table`, with `props` set in the same transaction. A lost reply is
/// told from a refusal by reloading: the added names are present, the dropped names are gone
/// and the properties hold.
pub(crate) async fn apply_schema(
    c: &IcebergCatalog,
    table: &mut Table,
    change: SchemaChange,
    props: &[(String, String)],
) -> Result<(), LakeStop> {
    commit_schema(c, table, change, &[], props).await
}

/// [`apply_schema`] that also widens the named `integer` fields to `bigint` in place (D-BI4).
pub(crate) async fn commit_schema(
    c: &IcebergCatalog,
    table: &mut Table,
    change: SchemaChange,
    widen: &[String],
    props: &[(String, String)],
) -> Result<(), LakeStop> {
    let (add, drop) = match change {
        SchemaChange::None => (Vec::new(), Vec::new()),
        SchemaChange::Update { add, drop } => (add, drop),
    };
    if add.is_empty() && drop.is_empty() && widen.is_empty() && props.is_empty() {
        return Ok(());
    }
    let result = c
        .commit(table, |tx| {
            let mut action = tx.update_schema();
            for (name, ty) in &add {
                action = action.add_column(AddColumn::optional(name.clone(), ty.clone()));
            }
            for name in &drop {
                action = action.delete_column(name.clone());
            }
            for name in widen {
                action = action.promote_column(name.clone(), Type::Primitive(PrimitiveType::Long));
            }
            let mut tx = action.apply(tx)?;
            if !props.is_empty() {
                let mut update = tx.update_table_properties();
                for (key, value) in props {
                    update = update.set(key.clone(), value.clone());
                }
                tx = update.apply(tx)?;
            }
            Ok(tx)
        })
        .await;
    match result {
        Ok(committed) => {
            *table = committed;
            Ok(())
        }
        Err(_) => {
            let reloaded = reload(c, table).await?;
            let landed = schema_landed(
                reloaded.metadata().current_schema(),
                &add,
                &drop,
                widen,
                props,
                reloaded.metadata().properties(),
            );
            *table = reloaded;
            if landed {
                Ok(())
            } else {
                Err(LakeStop::Retryable("schema update did not land".to_owned()))
            }
        }
    }
}
