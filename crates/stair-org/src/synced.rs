// SPDX-License-Identifier: Apache-2.0
//! Synced tables (P12.48 ST1, ST11): a table that shows a materialized view. [`resolve`] gives
//! each one its full column list and says what the pipeline does with each column. Pure.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{ColumnEntry, ColumnType, MaterializedView, OrgDocument, OrgError, TableEntry};

/// Who fills a column of a synced table. A column gets its owner with the column and keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnOwner {
    /// The view. The column stays the pipeline's when the view stops returning it.
    Pipeline,
    /// The author, who lists it in the table. The pipeline never fills it.
    Own,
}

/// What exists of one table before this apply.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoredTable {
    /// The catalog's columns, in stored order.
    pub columns: Vec<ColumnEntry>,
    /// The columns that the relation has now.
    pub relation: BTreeSet<String>,
    /// The owners that the table's row holds when it is `live`, else empty.
    pub owners: BTreeMap<String, ColumnOwner>,
}

/// The document with the full column list of each synced table, and what the pipeline does
/// with each.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    /// The authored document, with the columns of each synced table replaced.
    pub document: OrgDocument,
    /// One entry for each synced table, in name order.
    pub synced: Vec<SyncedTable>,
}

/// One synced table as the pipeline of its view sees it. Every list is in stored order.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncedTable {
    /// The table's label.
    pub table: String,
    /// The view that fills it.
    pub view: String,
    /// Key columns.
    pub key: Vec<String>,
    /// Pipeline columns that the view returns, the key's included.
    pub refreshed: Vec<String>,
    /// Pipeline columns that it does not.
    pub stopped: Vec<String>,
    /// The author's columns.
    pub own: Vec<String>,
    /// Stopped column → refreshed column that takes its edits.
    pub move_edits: BTreeMap<String, String>,
}

/// Where the worker writes one synced table. It follows from the table, so it stays outside the
/// document and its fingerprint.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncTarget {
    /// The table's id, which names its store.
    pub table_id: [u8; 16],
    /// The relation's schema.
    pub schema: String,
    /// The relation's name.
    pub relation: String,
    /// `(column id, name, type)`, in stored order.
    pub columns: Vec<(u32, String, ColumnType)>,
}

/// Why [`resolve`] refused a synced table.
#[derive(Debug, thiserror::Error)]
pub enum SyncedRefusal {
    /// `from` names no view of the document.
    #[error(
        "synced table `{table}`: `from` names `{view}`, which is not under `materialized_views`"
    )]
    UnknownView {
        /// Table label.
        table: String,
        /// The named view.
        view: String,
    },
    /// The table has no key.
    #[error("synced table `{table}`: needs a key")]
    NoKey {
        /// Table label.
        table: String,
    },
    /// A key column is not a column of the view.
    #[error("synced table `{table}`: key column `{column}` is not a column of view `{view}`")]
    KeyNotInView {
        /// Table label.
        table: String,
        /// The key column.
        column: String,
        /// The view.
        view: String,
    },
    /// The view does not return the column and the table does not list it.
    #[error(
        "synced table `{table}`: column `{column}` has no owner; list it in the table or return it \
         from view `{view}`"
    )]
    NoOwner {
        /// Table label.
        table: String,
        /// The column.
        column: String,
        /// The view.
        view: String,
    },
    /// The view returns the column and the table lists it.
    #[error(
        "synced table `{table}`: column `{column}` has two owners; view `{view}` returns it and \
         the table lists it"
    )]
    TwoOwners {
        /// Table label.
        table: String,
        /// The column.
        column: String,
        /// The view.
        view: String,
    },
    /// The document gives a column another owner than it has.
    #[error("synced table `{table}`: column `{column}` is {owner} column and stays one")]
    OwnerChanged {
        /// Table label.
        table: String,
        /// The column.
        column: String,
        /// The owner it has, with its article.
        owner: &'static str,
    },
    /// The view or the table gives a column another type than it has.
    #[error(
        "synced table `{table}`: column `{column}` cannot change type from {stored} to {declared}; \
         give the new type a new column name"
    )]
    ChangedType {
        /// Table label.
        table: String,
        /// The column.
        column: String,
        /// The stored type.
        stored: &'static str,
        /// The type in the document.
        declared: &'static str,
    },
    /// A column outside the key is not nullable.
    #[error(
        "synced table `{table}`: column `{column}` cannot be notNull(); only a key column can, \
         because a new row may have no value for it"
    )]
    NotNull {
        /// Table label.
        table: String,
        /// The column.
        column: String,
    },
    /// `moveEdits` takes edits from a column that did not stop refreshing.
    #[error("synced table `{table}`: moveEdits: `{column}` did not stop refreshing")]
    MoveSource {
        /// Table label.
        table: String,
        /// The old column of the line.
        column: String,
    },
    /// `moveEdits` gives edits to a column that does not refresh, or to a key column.
    #[error(
        "synced table `{table}`: moveEdits: `{column}` is not a column outside the key that the \
         view returns"
    )]
    MoveTarget {
        /// Table label.
        table: String,
        /// The new column of the line.
        column: String,
    },
    /// The two columns of a `moveEdits` line differ in type.
    #[error("synced table `{table}`: moveEdits: `{from}` and `{to}` differ in type")]
    MoveType {
        /// Table label.
        table: String,
        /// The old column of the line.
        from: String,
        /// The new column of the line.
        to: String,
    },
    /// A check of the key or of the indexes refused the full column list.
    #[error(transparent)]
    Entry(#[from] OrgError),
}

/// Resolves the column list of each table that has `from`, against what `stored` says exists.
/// A table with no entry in `stored` is new.
///
/// # Errors
///
/// The first refusal of ST1 and ST11, in table and column order.
pub fn resolve(
    authored: &OrgDocument,
    stored: &BTreeMap<String, StoredTable>,
) -> Result<Resolved, SyncedRefusal> {
    let new_table = StoredTable::default();
    let mut document = authored.clone();
    let mut synced = Vec::new();
    for (table, entry) in &mut document.tables {
        let Some(from) = &entry.from else {
            continue;
        };
        let view = authored
            .materialized_views
            .iter()
            .find(|view| view.name == *from)
            .ok_or_else(|| SyncedRefusal::UnknownView {
                table: table.clone(),
                view: from.clone(),
            })?;
        let facts = TableFacts {
            table,
            entry,
            view,
            stored: stored.get(table).unwrap_or(&new_table),
        };
        let columns = facts.columns()?;
        let synced_table = facts.synced_table(&columns)?;
        entry.columns = columns
            .into_iter()
            .map(|resolved| resolved.column)
            .collect();
        entry.validate_column_uses(table)?;
        synced.push(synced_table);
    }
    Ok(Resolved { document, synced })
}

/// One column of a resolved list.
struct ResolvedColumn {
    column: ColumnEntry,
    owner: ColumnOwner,
    /// The view returns it now.
    returned: bool,
}

/// One synced table: what the author wrote, its view, and what exists of it.
struct TableFacts<'a> {
    table: &'a str,
    entry: &'a TableEntry,
    view: &'a MaterializedView,
    stored: &'a StoredTable,
}

impl TableFacts<'_> {
    /// The stored columns in stored order, then the view's new columns, then the author's.
    fn columns(&self) -> Result<Vec<ResolvedColumn>, SyncedRefusal> {
        self.require_key()?;
        let mut seen = BTreeSet::new();
        self.stored
            .columns
            .iter()
            .chain(&self.view.columns)
            .chain(&self.entry.columns)
            .filter(|column| seen.insert(column.name.as_str()))
            .map(|column| self.column(&column.name))
            .collect()
    }

    fn require_key(&self) -> Result<(), SyncedRefusal> {
        if self.entry.key.is_empty() {
            return Err(SyncedRefusal::NoKey {
                table: self.table.to_owned(),
            });
        }
        let missing = self
            .entry
            .key
            .iter()
            .find(|key| named(&self.view.columns, key).is_none());
        match missing {
            Some(column) => Err(SyncedRefusal::KeyNotInView {
                table: self.table.to_owned(),
                column: column.clone(),
                view: self.view.name.clone(),
            }),
            None => Ok(()),
        }
    }

    /// The column `name`, which the stored table, the view or the entry holds.
    fn column(&self, name: &str) -> Result<ResolvedColumn, SyncedRefusal> {
        let stored = named(&self.stored.columns, name);
        let returned = named(&self.view.columns, name);
        let listed = named(&self.entry.columns, name);
        let owner = self.owner(name, returned.is_some(), listed.is_some())?;

        let declared = match owner {
            ColumnOwner::Pipeline => returned,
            ColumnOwner::Own => listed,
        };
        if let (Some(stored), Some(declared)) = (stored, declared)
            && stored.ty != declared.ty
        {
            return Err(SyncedRefusal::ChangedType {
                table: self.table.to_owned(),
                column: name.to_owned(),
                stored: stored.ty.token(),
                declared: declared.ty.token(),
            });
        }

        let is_key = self.entry.key.iter().any(|key| key == name);
        let column = match (owner, stored, listed, returned) {
            // As the author writes it, so the schema rules see a changed nullability.
            (ColumnOwner::Own, _, Some(listed), _) => listed.clone(),
            (_, Some(stored), _, _) => stored.clone(),
            // A new view column: a new row may have no value for it outside the key.
            (_, None, _, Some(returned)) => ColumnEntry {
                nullable: !is_key,
                ..returned.clone()
            },
            // Every name comes from one of the three lists.
            (_, None, _, None) => return Err(self.no_owner(name)),
        };
        if !column.nullable && !is_key {
            return Err(SyncedRefusal::NotNull {
                table: self.table.to_owned(),
                column: name.to_owned(),
            });
        }

        Ok(ResolvedColumn {
            column,
            owner,
            returned: returned.is_some(),
        })
    }

    /// The owner table of the program's section 1: the row's owner stays, and without one the
    /// document says it.
    fn owner(
        &self,
        name: &str,
        returned: bool,
        listed: bool,
    ) -> Result<ColumnOwner, SyncedRefusal> {
        let changed = |owner| SyncedRefusal::OwnerChanged {
            table: self.table.to_owned(),
            column: name.to_owned(),
            owner,
        };
        match self.stored.owners.get(name) {
            Some(ColumnOwner::Pipeline) if listed => Err(changed("a pipeline")),
            Some(ColumnOwner::Own) if returned => Err(changed("an own")),
            Some(ColumnOwner::Own) if !listed => Err(self.no_owner(name)),
            Some(&owner) => Ok(owner),
            None if returned && listed => Err(SyncedRefusal::TwoOwners {
                table: self.table.to_owned(),
                column: name.to_owned(),
                view: self.view.name.clone(),
            }),
            None if returned => Ok(ColumnOwner::Pipeline),
            None if listed => Ok(ColumnOwner::Own),
            // Only the catalog has it, because an earlier apply stopped: it holds no value yet.
            None if !self.stored.relation.contains(name) => Ok(ColumnOwner::Pipeline),
            None => Err(self.no_owner(name)),
        }
    }

    fn no_owner(&self, name: &str) -> SyncedRefusal {
        SyncedRefusal::NoOwner {
            table: self.table.to_owned(),
            column: name.to_owned(),
            view: self.view.name.clone(),
        }
    }

    fn synced_table(&self, columns: &[ResolvedColumn]) -> Result<SyncedTable, SyncedRefusal> {
        let names = |owner, returned| {
            columns
                .iter()
                .filter(|resolved| resolved.owner == owner && resolved.returned == returned)
                .map(|resolved| resolved.column.name.clone())
                .collect()
        };
        Ok(SyncedTable {
            table: self.table.to_owned(),
            view: self.view.name.clone(),
            key: self.entry.key.clone(),
            refreshed: names(ColumnOwner::Pipeline, true),
            stopped: names(ColumnOwner::Pipeline, false),
            own: names(ColumnOwner::Own, false),
            move_edits: self.move_edits(columns)?,
        })
    }

    /// The `moveEdits` lines that name a column of the table (ST11).
    fn move_edits(
        &self,
        columns: &[ResolvedColumn],
    ) -> Result<BTreeMap<String, String>, SyncedRefusal> {
        let find = |name: &str| columns.iter().find(|resolved| resolved.column.name == name);
        let mut moves = BTreeMap::new();
        for (from, to) in &self.entry.move_edits {
            // A table that never had the old name, as in a new environment, has no edit to move.
            let Some(source) = find(from) else {
                continue;
            };
            if source.owner != ColumnOwner::Pipeline || source.returned {
                return Err(SyncedRefusal::MoveSource {
                    table: self.table.to_owned(),
                    column: from.clone(),
                });
            }
            let target = find(to)
                .filter(|resolved| {
                    resolved.owner == ColumnOwner::Pipeline
                        && resolved.returned
                        && !self.entry.key.contains(to)
                })
                .ok_or_else(|| SyncedRefusal::MoveTarget {
                    table: self.table.to_owned(),
                    column: to.clone(),
                })?;
            if source.column.ty != target.column.ty {
                return Err(SyncedRefusal::MoveType {
                    table: self.table.to_owned(),
                    from: from.clone(),
                    to: to.clone(),
                });
            }
            moves.insert(from.clone(), to.clone());
        }
        Ok(moves)
    }
}

fn named<'a>(columns: &'a [ColumnEntry], name: &str) -> Option<&'a ColumnEntry> {
    columns.iter().find(|column| column.name == name)
}
