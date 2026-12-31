// SPDX-License-Identifier: Apache-2.0
//! The relay's rebuild requests and progress facts, read from `stair_meta` over the owning-role
//! session (P12.38 PD8, § 4.4 steps 1 to 3). The relay writes a `cdc_request` row and then fails;
//! the controller answers it on its next tick. The owning role is the only one that sets
//! `answered_at`.

use std::collections::BTreeSet;

use stair_bridge::{PgSession, WriteError, is_plain_identifier};
use stair_catalog::{SpecRelation, TableId};
use stair_codec::LayoutSpec;
use uuid::Uuid;

use crate::cdc::config::{CdcColumn, CdcTable};
use crate::cdc::generation::Copied;
use crate::provision::OrgFailure;

/// Why the relay asked for a rebuild: the words ticket 3's `cdc_request.reason` carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reason {
    SlotLost,
    IdentityChanged,
    CopyFailed,
    Truncate,
    TransactionTooLarge,
    Mismatch,
    OutOfBandDdl,
}

impl Reason {
    /// An unknown word is rebuilt like an out-of-band DDL: the safe answer.
    pub(super) fn parse(raw: &str) -> Self {
        match raw {
            "SlotLost" => Self::SlotLost,
            "IdentityChanged" => Self::IdentityChanged,
            "CopyFailed" => Self::CopyFailed,
            "Truncate" => Self::Truncate,
            "TransactionTooLarge" => Self::TransactionTooLarge,
            "Mismatch" => Self::Mismatch,
            _ => Self::OutOfBandDdl,
        }
    }

    /// The slot itself is gone or foreign: the next relay starts a new one (CDC-L2).
    pub(super) fn loses_slot(self) -> bool {
        matches!(self, Self::SlotLost | Self::IdentityChanged)
    }
}

/// One unanswered `cdc_request` row. `tables` empty means the whole org.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredRequest {
    pub id: i64,
    pub reason: Reason,
    pub tables: Vec<TableId>,
    /// The server's wording behind the relay's request, when it had one (a failed copy).
    pub detail: Option<String>,
}

/// What the relay recorded for one table generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TableCopy {
    pub table: TableId,
    pub generation: u32,
    pub copied: Option<Copied>,
}

const POLL: &str = "\
SELECT request_id::text, reason, \
  coalesce((SELECT string_agg(encode(t, 'hex'), ',') FROM unnest(tables) AS t), ''), detail \
FROM stair_meta.cdc_request WHERE answered_at IS NULL ORDER BY request_id";

const COPIES: &str = "\
SELECT encode(table_id, 'hex'), generation::text, \
  coalesce((copy_lsn - '0/0'::pg_lsn)::text, ''), coalesce(copy_rows::text, '') \
FROM stair_meta.cdc_table_progress";

/// Unanswered requests, oldest first. A row that does not parse is skipped, never guessed.
pub(super) async fn poll(admin: &mut PgSession) -> Result<Vec<StoredRequest>, WriteError> {
    let rows = admin.query_rows_text(POLL).await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let [Some(id), Some(reason), Some(tables), detail] = <[_; 4]>::try_from(row).ok()?
            else {
                return None;
            };
            let tables = tables
                .split(',')
                .filter(|hex| !hex.is_empty())
                .map(|hex| Uuid::parse_str(hex).ok().map(TableId))
                .collect::<Option<Vec<_>>>()?;
            Some(StoredRequest {
                id: id.parse().ok()?,
                reason: Reason::parse(&reason),
                tables,
                detail,
            })
        })
        .collect())
}

/// Marks one request answered. A repeat changes nothing.
pub(super) async fn answer(admin: &mut PgSession, id: i64) -> Result<(), WriteError> {
    admin
        .execute(&format!(
            "UPDATE stair_meta.cdc_request SET answered_at = now() \
             WHERE request_id = {id} AND answered_at IS NULL"
        ))
        .await
        .map(drop)
}

/// Every table generation's recorded copy.
pub(super) async fn copies(admin: &mut PgSession) -> Result<Vec<TableCopy>, WriteError> {
    let rows = admin.query_rows_text(COPIES).await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let [Some(table), Some(generation), Some(lsn), Some(rows)] =
                <[_; 4]>::try_from(row).ok()?
            else {
                return None;
            };
            Some(TableCopy {
                table: TableId(Uuid::parse_str(&table).ok()?),
                generation: generation.parse().ok()?,
                copied: match (lsn.parse(), rows.parse()) {
                    (Ok(lsn), Ok(rows)) => Some(Copied { lsn, rows }),
                    _ => None,
                },
            })
        })
        .collect())
}

/// After a lost slot: the org row and every table row go, so the re-placed relay takes the
/// first-start path (§ 4.1). One transaction.
pub(super) async fn reset(admin: &mut PgSession) -> Result<(), WriteError> {
    admin.begin().await?;
    for sql in [
        "DELETE FROM stair_meta.cdc_table_progress",
        "DELETE FROM stair_meta.cdc_progress",
    ] {
        if let Err(err) = admin.execute(sql).await {
            let _ = admin.rollback().await;
            return Err(err);
        }
    }
    admin.commit().await.map(drop)
}

/// [`reset`] when the org row holds an epoch above `epoch`.
pub(super) async fn reset_stale(admin: &mut PgSession, epoch: u32) -> Result<(), WriteError> {
    let stale = admin
        .query_rows_text(&format!(
            "SELECT 1 FROM stair_meta.cdc_progress WHERE slot_epoch > {epoch}"
        ))
        .await?;
    if stale.is_empty() {
        return Ok(());
    }
    reset(admin).await
}

/// The live column names of `relation`, from the server's own catalog.
pub(super) async fn live_columns(
    admin: &mut PgSession,
    relation: &SpecRelation,
) -> Result<Vec<String>, OrgFailure> {
    // Both names are controller-derived and checked as plain identifiers before they are quoted.
    if !is_plain_identifier(&relation.schema) || !is_plain_identifier(&relation.table) {
        return Err(OrgFailure::Permanent {
            object: relation.table.clone(),
            reason: "relation name",
        });
    }
    let sql = format!(
        "SELECT column_name FROM information_schema.columns \
         WHERE table_schema = '{}' AND table_name = '{}' ORDER BY ordinal_position",
        relation.schema, relation.table
    );
    let rows = admin
        .query_rows_text(&sql)
        .await
        .map_err(|err| crate::cdc::unavailable(&relation.table, err))?;
    Ok(rows
        .into_iter()
        .filter_map(|mut row| row.pop().flatten())
        .collect())
}

/// Whether any revision the config holds describes exactly the `live` columns. A match means the
/// catalog already knew the change: the relay raced the apply and only needs re-placing. No match
/// is a change nobody declared (D-CDC4).
pub(super) fn matches_known_revision(table: &CdcTable, live: &[String]) -> bool {
    let live: BTreeSet<&str> = live.iter().map(String::as_str).collect();
    table.layouts.iter().any(|layout| {
        let revision = layout.revision();
        let spec = LayoutSpec::from(layout.clone());
        let named: BTreeSet<&str> = spec
            .columns
            .iter()
            .filter(|column| {
                column.added_in <= revision && column.dropped_in.is_none_or(|gone| gone > revision)
            })
            .filter_map(|column| name_of(&table.columns, column.id))
            .collect();
        named == live
    })
}

fn name_of(columns: &[CdcColumn], id: stair_codec::ColumnId) -> Option<&str> {
    columns
        .iter()
        .find(|column| column.id == id)
        .map(|column| column.name.as_str())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use stair_catalog::OrgId;

    use super::*;
    use crate::cdc::config::{build, tests::declared};

    #[test]
    fn a_reason_word_parses_and_an_unknown_one_is_an_out_of_band_change() {
        assert_eq!(Reason::parse("SlotLost"), Reason::SlotLost);
        assert_eq!(Reason::parse("Mismatch"), Reason::Mismatch);
        assert_eq!(Reason::parse("something new"), Reason::OutOfBandDdl);
        assert!(Reason::SlotLost.loses_slot() && Reason::IdentityChanged.loses_slot());
        assert!(!Reason::Truncate.loses_slot());
    }

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|name| (*name).to_owned()).collect()
    }

    #[test]
    fn a_live_relation_equal_to_a_known_revision_is_not_an_out_of_band_change() {
        let org = OrgId::new("acme");
        let first = build(&org, None, &[declared(1, 1)], &BTreeMap::new()).expect("first");
        let second =
            build(&org, Some(&first), &[declared(1, 2)], &BTreeMap::new()).expect("second");
        let table = &second.tables[0];

        assert!(
            matches_known_revision(table, &names(&["id", "name"])),
            "old revision"
        );
        assert!(
            matches_known_revision(table, &names(&["name", "note", "id"])),
            "new revision"
        );
        assert!(
            !matches_known_revision(table, &names(&["id"])),
            "undeclared drop"
        );
        assert!(!matches_known_revision(
            table,
            &names(&["id", "name", "other"])
        ));
    }
}
