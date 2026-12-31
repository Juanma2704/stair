// SPDX-License-Identifier: Apache-2.0
//! `finish`: the row cap, the byte cap and the sources (P12.43 D-ST6, D-ST7).

use super::{StatementReply, StatementSource};
use crate::lake_read::StatementRows;

/// The statement read one row past `row_limit`, so a longer result sets `truncated`. The byte
/// cap ends the result at a row boundary.
pub(super) fn finish(
    result: StatementRows,
    row_limit: u64,
    max_result_bytes: usize,
    sources: Vec<StatementSource>,
) -> StatementReply {
    let StatementRows { columns, rows } = result;
    let mut truncated = rows.len() as u64 > row_limit;
    let mut kept = Vec::new();
    let mut bytes = 0usize;
    for row in rows
        .into_iter()
        .take(usize::try_from(row_limit).unwrap_or(usize::MAX))
    {
        let size: usize = row.iter().map(|cell| cell.to_string().len()).sum();
        if bytes.saturating_add(size) > max_result_bytes {
            truncated = true;
            break;
        }
        bytes += size;
        kept.push(row);
    }
    StatementReply {
        columns,
        rows: kept,
        truncated,
        sources,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn rows(n: usize) -> StatementRows {
        StatementRows {
            columns: Vec::new(),
            rows: (0..n).map(|i| vec![json!(i)]).collect(),
        }
    }

    #[test]
    fn one_row_past_the_limit_is_dropped_and_sets_truncated() {
        let reply = finish(rows(4), 3, usize::MAX, Vec::new());
        assert_eq!((reply.rows.len(), reply.truncated), (3, true));
    }

    #[test]
    fn exactly_the_limit_is_not_truncated() {
        let reply = finish(rows(3), 3, usize::MAX, Vec::new());
        assert_eq!((reply.rows.len(), reply.truncated), (3, false));
    }

    #[test]
    fn the_byte_cap_cuts_on_a_row_boundary() {
        let reply = finish(rows(3), 3, 2, Vec::new());
        assert_eq!((reply.rows.len(), reply.truncated), (2, true));
    }
}
