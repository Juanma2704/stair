// SPDX-License-Identifier: Apache-2.0
//! Keyed planning (P12.37 D-IC12, D-IC16): what one ingest batch or one compaction result
//! adds, removes and changes in the key index. Nothing here is visible until a commit lands.

use std::collections::{BTreeMap, HashMap, HashSet};

use iceberg::spec::{DataContentType, DataFile};
use iceberg::table::Table;
use stair_codec::{CanonicalKey, LakeLayout};

use super::commit::Batch;
use super::compact::live_files;
use super::deletes::merged_delete_file;
use super::key_index::{FileKeys, FileRow, IndexChange, KeyRow};
use super::rows::{delete_files_by_target, key_rows};
use super::stop::{LakeCause, LakeStop, permanent, retryable};

pub(crate) struct UpsertPlan {
    pub add: Vec<DataFile>,
    pub remove_deletes: Vec<DataFile>,
    pub change: IndexChange,
}

impl UpsertPlan {
    /// No file to add or remove: a batch of tombstones for keys the index lacks.
    pub(crate) fn is_empty(&self) -> bool {
        self.add.is_empty() && self.remove_deletes.is_empty()
    }
}

/// The old rows of `found`, one merged delete file per data file they sit in.
async fn delete_old_rows(
    table: &Table,
    found: &HashMap<CanonicalKey, FileRow>,
) -> Result<(Vec<DataFile>, Vec<DataFile>), LakeStop> {
    let mut by_file: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
    for row in found.values() {
        by_file.entry(row.file.as_str()).or_default().push(row.pos);
    }
    if by_file.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let (live, _) = live_files(table).await.map_err(retryable)?;
    let deletes = delete_files_by_target(&live)?;
    let data: HashMap<&str, &DataFile> = live
        .iter()
        .filter(|f| f.content_type() == DataContentType::Data)
        .map(|f| (f.file_path(), f))
        .collect();
    let (mut merged, mut replaced) = (Vec::new(), Vec::new());
    for (path, positions) in by_file {
        // The index is at the head, so a file it names that the head lacks is a corrupt index.
        let target = data
            .get(path)
            .ok_or_else(|| permanent(LakeCause::KeyIndex))?;
        let existing = deletes.get(path);
        merged.push(merged_delete_file(table, target, existing, &positions).await?);
        replaced.extend(existing.cloned());
    }
    Ok((merged, replaced))
}

fn set_of(files: Vec<FileKeys>) -> Vec<KeyRow> {
    files
        .into_iter()
        .flat_map(|file| {
            let path = file.file;
            file.rows.into_iter().map(move |(key, pos)| KeyRow {
                key,
                file: path.clone(),
                pos,
            })
        })
        .collect()
}

/// The commit of one ingest batch: its data files, a merged delete file for every old row a
/// key replaces, and the index change. `found` is the index lookup of `batch.keys` at the head
/// `table` holds.
pub(crate) async fn plan_upsert(
    table: &Table,
    layout: &LakeLayout,
    batch: &Batch,
    found: &HashMap<CanonicalKey, FileRow>,
) -> Result<UpsertPlan, LakeStop> {
    let fresh = key_rows(table, layout, &batch.files).await?;
    let put: HashSet<&CanonicalKey> = fresh
        .iter()
        .flat_map(|file| file.rows.iter().map(|(key, _)| key))
        .collect();
    let clear_keys = batch
        .keys
        .iter()
        .filter(|key| !put.contains(key) && found.contains_key(*key))
        .cloned()
        .collect();
    let (merged, remove_deletes) = delete_old_rows(table, found).await?;
    let mut add = batch.files.clone();
    add.extend(merged);
    Ok(UpsertPlan {
        add,
        remove_deletes,
        change: IndexChange {
            clear_rows: Vec::new(),
            clear_keys,
            set: set_of(fresh),
            drop_files: Vec::new(),
        },
    })
}

pub(crate) enum KeyedRewrite {
    /// Every moved key is still live in a removed file: the result lands as a `replace`.
    Replace { moved: IndexChange },
    /// Some moved keys were updated or tombstoned after the plan: their output rows are deleted.
    Overwrite {
        stale_deletes: Vec<DataFile>,
        moved: IndexChange,
    },
}

/// Splits the output rows `moved` of a compaction into keys that move to their output row and
/// stale rows. A `moved` key whose `found` entry names a removed file moves; any other is stale.
pub(crate) async fn plan_keyed_rewrite(
    table: &Table,
    removed: &[DataFile],
    added: &[DataFile],
    moved: &[FileKeys],
    found: &HashMap<CanonicalKey, FileRow>,
) -> Result<KeyedRewrite, LakeStop> {
    let gone: HashSet<&str> = removed
        .iter()
        .filter(|f| f.content_type() == DataContentType::Data)
        .map(|f| f.file_path())
        .collect();
    let mut set = Vec::new();
    let mut stale: Vec<(&str, Vec<i64>)> = Vec::new();
    for file in moved {
        let mut positions = Vec::new();
        for (key, pos) in &file.rows {
            match found.get(key) {
                Some(row) if gone.contains(row.file.as_str()) => set.push(KeyRow {
                    key: key.clone(),
                    file: file.file.clone(),
                    pos: *pos,
                }),
                _ => positions.push(*pos),
            }
        }
        if !positions.is_empty() {
            stale.push((file.file.as_str(), positions));
        }
    }
    let change = IndexChange {
        clear_rows: Vec::new(),
        clear_keys: Vec::new(),
        set,
        drop_files: gone.iter().map(|p| (*p).to_owned()).collect(),
    };
    if stale.is_empty() {
        return Ok(KeyedRewrite::Replace { moved: change });
    }
    let mut stale_deletes = Vec::with_capacity(stale.len());
    for (path, positions) in stale {
        let target = added
            .iter()
            .find(|f| f.file_path() == path)
            .ok_or_else(|| permanent(LakeCause::Shape))?;
        stale_deletes.push(merged_delete_file(table, target, None, &positions).await?);
    }
    Ok(KeyedRewrite::Overwrite {
        stale_deletes,
        moved: change,
    })
}
