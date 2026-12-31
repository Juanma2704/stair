// SPDX-License-Identifier: Apache-2.0
//! Restart skip (D-CDC2): after a crash the slot replays whole transactions, so the relay skips
//! what the log already holds, first by the processed-through LSN and then by the stream tail.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use futures::StreamExt;
use stair_codec::{Decoded, LakeLayout, SourcePosition, TableId, decode};
use stair_log::{LogRead, Partition, ReadFrom, StreamId};

use super::stop::CdcStop;

/// The only partition of a CDC stream (program § 4.4 step 3).
fn cdc_partition() -> Partition {
    Partition::new(0)
}

/// The highest source position in `stream` from `from` to the end it has now. Run after the
/// append deadline (CDC-L4), so no other writer adds a record behind the read.
pub(crate) async fn tail_source(
    log: &dyn LogRead,
    stream: &StreamId,
    layout: &LakeLayout,
    from: ReadFrom,
) -> Result<Option<SourcePosition>, CdcStop> {
    let log_stop = |err: stair_log::LogError| CdcStop::Retryable(err.to_string());
    let ends = log.end_positions(stream).await.map_err(log_stop)?;
    let Some((_, end)) = ends.into_iter().find(|(p, _)| *p == cdc_partition()) else {
        return Err(CdcStop::fault("cdc stream has no partition 0"));
    };
    // A stream with nothing after `from` stays pending, so detect it before the read waits.
    let begin = match &from {
        ReadFrom::At(position) => Some(position.clone()),
        ReadFrom::Start => log
            .start_positions(stream)
            .await
            .map_err(log_stop)?
            .into_iter()
            .find(|(p, _)| *p == cdc_partition())
            .map(|(_, position)| position),
        ReadFrom::End => None,
    };
    let empty = match &begin {
        Some(begin) => begin.compare(&end).map_err(log_stop)? != Ordering::Less,
        None => true,
    };
    if empty {
        return Ok(None);
    }
    let mut records = log
        .read(stream, cdc_partition(), from)
        .await
        .map_err(log_stop)?;
    let mut top: Option<SourcePosition> = None;
    loop {
        let Some(record) = records.next().await else {
            return Ok(top);
        };
        let record = record.map_err(log_stop)?;
        let source = match decode(layout, &record.key, record.value.as_deref()) {
            Ok(Decoded::Put { source, .. } | Decoded::Delete { source, .. }) => source,
            Err(err) => return Err(CdcStop::fault(err.to_string())),
        };
        top = top.max(source);
        if record.next.compare(&end).map_err(log_stop)? != Ordering::Less {
            return Ok(top);
        }
    }
}

/// What a restart knows: the org's processed-through LSN and each table's stream tail.
pub(crate) struct Restart {
    pub processed_through: u64,
    pub tails: BTreeMap<[u8; 16], Option<SourcePosition>>,
}

impl Restart {
    /// A transaction whose end LSN is at or below the processed-through LSN is in the log. A
    /// commit LSN equal to it is not: the server resends a transaction whose commit record starts
    /// at the previous end LSN.
    pub(crate) fn skip_tx(&self, end_lsn: u64) -> bool {
        end_lsn <= self.processed_through
    }

    pub(crate) fn skip_record(&self, table: TableId, source: SourcePosition) -> bool {
        self.tails
            .get(&table.0)
            .copied()
            .flatten()
            .is_some_and(|tail| source <= tail)
    }
}

#[cfg(test)]
mod tests {
    use stair_codec::PositionClass;

    use super::*;

    fn at(lsn: u64, class: PositionClass, ordinal: u64) -> SourcePosition {
        SourcePosition {
            lsn,
            class,
            ordinal,
        }
    }

    #[test]
    fn a_transaction_is_skipped_by_end_lsn_never_by_commit_lsn() {
        let restart = Restart {
            processed_through: 100,
            tails: BTreeMap::new(),
        };
        assert!(restart.skip_tx(100), "end_lsn = P is in the log");
        assert!(restart.skip_tx(90));
        assert!(
            !restart.skip_tx(101),
            "a commit at P ends above P and is appended"
        );
    }

    #[test]
    fn a_record_is_skipped_up_to_and_including_the_tail() {
        let table = TableId([1; 16]);
        let restart = Restart {
            processed_through: 0,
            tails: BTreeMap::from([(table.0, Some(at(5, PositionClass::Change, 2)))]),
        };
        assert!(restart.skip_record(table, at(5, PositionClass::Change, 2)));
        assert!(restart.skip_record(table, at(5, PositionClass::Copy, 9)));
        assert!(!restart.skip_record(table, at(5, PositionClass::Change, 3)));
        assert!(!restart.skip_record(TableId([2; 16]), at(1, PositionClass::Copy, 0)));
    }
}
