// SPDX-License-Identifier: Apache-2.0
//! The key index (P12.37 D-IC15, IC-L7, PD13): the live `(file, position)` of every key of a
//! keyed Lake table. Its four operations, catch-up, rebuild and the repair alarm live here;
//! the SQL lives in the bridge behind [`KeyIndexStore`].

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use futures::StreamExt;
use iceberg::table::Table;
use stair_bridge::{
    CommitError, KEY_INDEX_CONFLICT, KeyEntry, KeyIndexStore, KeyIndexWrite, Progress,
};
use stair_codec::{CanonicalKey, LakeLayout};

use super::rows::{self, INDEX_CHUNK_ROWS};
use super::stop::{LakeCause, LakeStop, permanent, retryable};

pub(crate) struct FileRow {
    pub file: String,
    pub pos: i64,
}

pub(crate) struct KeyRow {
    pub key: CanonicalKey,
    pub file: String,
    pub pos: i64,
}

/// Output rows of one file: the path once, then each key and position.
pub(crate) struct FileKeys {
    pub file: String,
    pub rows: Vec<(CanonicalKey, i64)>,
}

#[derive(Default)]
pub(crate) struct IndexChange {
    pub clear_rows: Vec<FileRow>,
    pub clear_keys: Vec<CanonicalKey>,
    pub set: Vec<KeyRow>,
    pub drop_files: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Repair {
    None,
    CaughtUp { snapshots: usize },
    Rebuilt,
}

pub(crate) struct KeyIndex {
    table: [u8; 16],
    layout: LakeLayout,
    stamp: Option<i64>,
    chunk_rows: usize,
}

fn behind() -> LakeStop {
    LakeStop::Retryable("key index behind head".to_owned())
}

/// A fence miss stops the task; a conflict is permanent; anything else restarts, and the
/// restart's `bring_to` repairs a missing write.
fn commit_stop(err: CommitError, stream: &str) -> LakeStop {
    match err {
        CommitError::Fenced => LakeStop::Fenced {
            table: stream.to_owned(),
        },
        CommitError::Permanent {
            redacted_message: KEY_INDEX_CONFLICT,
            ..
        } => permanent(LakeCause::KeyIndex),
        other => retryable(other),
    }
}

impl KeyIndex {
    /// Reads the stamp the index `table` holds.
    pub(crate) async fn open<S: KeyIndexStore>(
        store: &mut S,
        layout: &LakeLayout,
        table: [u8; 16],
    ) -> Result<Self, LakeStop> {
        let stamp = store.key_head(table).await.map_err(retryable)?;
        Ok(Self {
            table,
            layout: layout.clone(),
            stamp,
            chunk_rows: INDEX_CHUNK_ROWS,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_chunk_rows(mut self, chunk_rows: usize) -> Self {
        self.chunk_rows = chunk_rows;
        self
    }

    /// Operation 1: the live row of each key that has one. Refuses unless the stamp equals `head`.
    pub(crate) async fn lookup<S: KeyIndexStore>(
        &self,
        store: &mut S,
        head: Option<i64>,
        keys: &[CanonicalKey],
    ) -> Result<HashMap<CanonicalKey, FileRow>, LakeStop> {
        if self.stamp != head {
            return Err(behind());
        }
        let mut found = HashMap::new();
        for chunk in keys.chunks(self.chunk_rows) {
            let wanted: Vec<&[u8]> = chunk.iter().map(CanonicalKey::as_bytes).collect();
            let by_bytes: HashMap<&[u8], &CanonicalKey> =
                chunk.iter().map(|k| (k.as_bytes(), k)).collect();
            for entry in store
                .key_lookup(self.table, &wanted)
                .await
                .map_err(retryable)?
            {
                let Some(key) = by_bytes.get(entry.key.as_slice()) else {
                    return Err(permanent(LakeCause::KeyIndex));
                };
                found.insert(
                    (*key).clone(),
                    FileRow {
                        file: entry.file,
                        pos: entry.pos,
                    },
                );
            }
        }
        Ok(found)
    }

    /// Operation 2: the change of the commit from `parent` to `snapshot`, with the mirror of
    /// `progress`, fenced. Refuses unless the stamp equals `parent`.
    pub(crate) async fn apply<S: KeyIndexStore>(
        &mut self,
        store: &mut S,
        progress: &Progress,
        change: IndexChange,
        parent: Option<i64>,
        snapshot: i64,
    ) -> Result<(), LakeStop> {
        if self.stamp != parent {
            return Err(behind());
        }
        let clear_rows: Vec<(&str, i64)> = change
            .clear_rows
            .iter()
            .map(|r| (r.file.as_str(), r.pos))
            .collect();
        let clear_keys: Vec<&[u8]> = change
            .clear_keys
            .iter()
            .map(CanonicalKey::as_bytes)
            .collect();
        let set: Vec<KeyEntry> = change
            .set
            .iter()
            .map(|r| KeyEntry {
                key: r.key.as_bytes().to_vec(),
                file: r.file.clone(),
                pos: r.pos,
            })
            .collect();
        let drop_files: Vec<&str> = change.drop_files.iter().map(String::as_str).collect();
        let base = KeyIndexWrite {
            table: self.table,
            reset: false,
            clear_rows: &[],
            clear_keys: &[],
            set: &[],
            drop_files: &[],
            snapshot_id: None,
        };
        let mut writes = Vec::new();
        writes.extend(clear_rows.chunks(self.chunk_rows).map(|c| KeyIndexWrite {
            clear_rows: c,
            ..base
        }));
        writes.extend(clear_keys.chunks(self.chunk_rows).map(|c| KeyIndexWrite {
            clear_keys: c,
            ..base
        }));
        writes.extend(
            set.chunks(self.chunk_rows)
                .map(|c| KeyIndexWrite { set: c, ..base }),
        );
        // Only the last call drops files and stamps, so a crash between chunks leaves the
        // stamp at `parent` and the restart redoes the snapshot.
        writes.push(KeyIndexWrite {
            drop_files: &drop_files,
            snapshot_id: Some(snapshot),
            ..base
        });
        for write in &writes {
            store
                .commit_key_index(progress, write)
                .await
                .map_err(|err| commit_stop(err, &progress.stream))?;
        }
        self.stamp = Some(snapshot);
        Ok(())
    }

    /// Operation 3: catch-up or rebuild to `table`'s head; `Repair::None` when already there.
    pub(crate) async fn bring_to<S: KeyIndexStore>(
        &mut self,
        store: &mut S,
        progress: &Progress,
        table: &Table,
    ) -> Result<Repair, LakeStop> {
        let head = table.metadata().current_snapshot_id();
        if self.stamp == head {
            return Ok(Repair::None);
        }
        let started = Instant::now();
        let Some(path) = self.path_from_stamp(table) else {
            tracing::warn!("lake.key_index_rebuild");
            let rows = self.rebuild(store, progress, table).await?;
            tracing::info!(
                rows,
                millis = started.elapsed().as_millis(),
                "lake.key_index_rebuild"
            );
            return Ok(Repair::Rebuilt);
        };
        if path.len() > 1 {
            tracing::warn!(snapshots = path.len(), "lake.key_index_rebuild");
        }
        for snapshot in &path {
            self.catch_up(store, progress, table, *snapshot).await?;
        }
        if path.len() > 1 {
            tracing::info!(
                snapshots = path.len(),
                millis = started.elapsed().as_millis(),
                "lake.key_index_rebuild"
            );
        }
        Ok(Repair::CaughtUp {
            snapshots: path.len(),
        })
    }

    /// The snapshots after the stamp up to the head, oldest first; `None` when the stamp is
    /// absent or not an ancestor of the head.
    fn path_from_stamp(&self, table: &Table) -> Option<Vec<(i64, Option<i64>)>> {
        let stamp = self.stamp?;
        let mut path = Vec::new();
        let mut at = table.metadata().current_snapshot()?;
        while at.snapshot_id() != stamp {
            path.push((at.snapshot_id(), at.parent_snapshot_id()));
            at = table.metadata().snapshot_by_id(at.parent_snapshot_id()?)?;
        }
        path.reverse();
        Some(path)
    }

    async fn catch_up<S: KeyIndexStore>(
        &mut self,
        store: &mut S,
        progress: &Progress,
        table: &Table,
        (snapshot, parent): (i64, Option<i64>),
    ) -> Result<(), LakeStop> {
        let files = rows::snapshot_files(table, snapshot).await?;
        let added: HashSet<&str> = files.added_data.iter().map(|f| f.file_path()).collect();
        let mut clear_rows = Vec::new();
        let mut own_deleted: HashSet<(String, i64)> = HashSet::new();
        for delete in &files.added_deletes {
            for row in rows::delete_rows(table, delete).await? {
                if added.contains(row.file.as_str()) {
                    own_deleted.insert((row.file, row.pos));
                } else {
                    clear_rows.push(row);
                }
            }
        }
        let set = rows::key_rows(table, &self.layout, &files.added_data)
            .await?
            .into_iter()
            .flat_map(|file| {
                let path = file.file;
                file.rows.into_iter().map(move |(key, pos)| KeyRow {
                    key,
                    file: path.clone(),
                    pos,
                })
            })
            .filter(|row| !own_deleted.contains(&(row.file.clone(), row.pos)))
            .collect();
        let change = IndexChange {
            clear_rows,
            clear_keys: Vec::new(),
            set,
            drop_files: files.removed_data,
        };
        self.apply(store, progress, change, parent, snapshot).await
    }

    /// Resets the table's rows, streams the head's live keys in chunks, then stamps the head.
    /// Until the stamp lands `lookup` refuses, so ingest stays paused.
    async fn rebuild<S: KeyIndexStore>(
        &mut self,
        store: &mut S,
        progress: &Progress,
        table: &Table,
    ) -> Result<usize, LakeStop> {
        let base = KeyIndexWrite {
            table: self.table,
            reset: false,
            clear_rows: &[],
            clear_keys: &[],
            set: &[],
            drop_files: &[],
            snapshot_id: None,
        };
        store
            .commit_key_index(
                progress,
                &KeyIndexWrite {
                    reset: true,
                    ..base
                },
            )
            .await
            .map_err(|err| commit_stop(err, &progress.stream))?;
        self.stamp = None;
        let mut total = 0;
        let mut chunks = rows::head_key_rows(table, &self.layout, self.chunk_rows);
        while let Some(chunk) = chunks.next().await {
            let set: Vec<KeyEntry> = chunk?
                .into_iter()
                .map(|r| KeyEntry {
                    key: r.key.as_bytes().to_vec(),
                    file: r.file,
                    pos: r.pos,
                })
                .collect();
            total += set.len();
            store
                .commit_key_index(progress, &KeyIndexWrite { set: &set, ..base })
                .await
                .map_err(|err| commit_stop(err, &progress.stream))?;
        }
        let head = table.metadata().current_snapshot_id();
        let stamp = KeyIndexWrite {
            snapshot_id: head,
            ..base
        };
        store
            .commit_key_index(progress, &stamp)
            .await
            .map_err(|err| commit_stop(err, &progress.stream))?;
        self.stamp = head;
        Ok(total)
    }
}
