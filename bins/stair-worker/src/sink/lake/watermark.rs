// SPDX-License-Identifier: Apache-2.0
//! `W`, the Lake table's committed log position per partition (P12.37 IC-L1,
//! IC-L2). Positions are opaque and unordered, so every comparison is equality.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use iceberg::spec::Snapshot;
use iceberg::table::Table;
use stair_codec::{PositionClass, SourcePosition};
use stair_log::{Partition, Position};

pub(crate) const WATERMARK_KEY: &str = "stair.sink.watermark";
pub(crate) const WRITER_FORMAT_KEY: &str = "stair.writer.format-version";
/// The highest source position a CDC mirror applied (P12.38 D-CDC2), as `lsn.class.ordinal`
/// with class `0` for a copy row and `1` for a change row. Absent on a Table API table.
pub(crate) const SOURCE_KEY: &str = "radian.cdc.source";
/// Format of the `W` encoding this writer produces.
const WRITER_FORMAT: &str = "1";

/// A snapshot's watermark property does not parse.
#[derive(Debug, thiserror::Error)]
#[error("the stored watermark does not parse")]
pub struct WatermarkError;

/// Per partition, the position of the next record not yet committed. An absent
/// partition has nothing committed and reads from `ReadFrom::Start`. A CDC mirror also holds the
/// highest source position applied; it rides beside `W` in every summary (IC-L2).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Watermark(BTreeMap<Partition, Position>, Option<SourcePosition>);

/// The partitions one batch touched: the stored position each started from,
/// and its end.
pub struct BatchRange {
    /// Where each partition started.
    pub start: BTreeMap<Partition, Option<Position>>,
    /// Where each partition ended.
    pub end: BTreeMap<Partition, Position>,
}

/// The log end a Materialize task must reach before it serves (D6). `end` is, per partition
/// holding records, the next free position `LogRead::end_positions` gave at start. `W` holds the
/// next record not yet committed, so `W` has reached the end when its position there is at or
/// past it on the same stream instance. A partition missing from `end` has nothing to commit.
pub(crate) struct CatchUp {
    end: BTreeMap<Partition, Position>,
}

impl CatchUp {
    pub(crate) fn new(end: Vec<(Partition, Position)>) -> Self {
        Self {
            end: end.into_iter().collect(),
        }
    }

    /// An absent `W` entry, or one from another stream instance, has not reached the end.
    pub(crate) fn reached(&self, w: &Watermark) -> bool {
        self.end.iter().all(|(partition, end)| {
            w.position(*partition)
                .and_then(|position| position.compare(end).ok())
                .is_some_and(Ordering::is_ge)
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Landing {
    Landed,
    NotLanded,
    Foreign,
}

fn parse(raw: &str) -> Result<Watermark, WatermarkError> {
    let encoded: BTreeMap<String, String> =
        serde_json::from_str(raw).map_err(|_| WatermarkError)?;
    encoded
        .into_iter()
        .map(|(index, position)| {
            let index = index.parse::<u32>().map_err(|_| WatermarkError)?;
            let bytes = STANDARD.decode(position).map_err(|_| WatermarkError)?;
            let position = Position::from_bytes(&bytes).map_err(|_| WatermarkError)?;
            Ok((Partition::new(index), position))
        })
        .collect::<Result<_, _>>()
        .map(|positions| Watermark(positions, None))
}

fn source_text(source: SourcePosition) -> String {
    let class = match source.class {
        PositionClass::Copy => 0,
        PositionClass::Change => 1,
    };
    format!("{}.{class}.{}", source.lsn, source.ordinal)
}

fn parse_source(raw: &str) -> Result<SourcePosition, WatermarkError> {
    let mut parts = raw.split('.');
    let (Some(lsn), Some(class), Some(ordinal), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(WatermarkError);
    };
    Ok(SourcePosition {
        lsn: lsn.parse().map_err(|_| WatermarkError)?,
        class: match class {
            "0" => PositionClass::Copy,
            "1" => PositionClass::Change,
            _ => return Err(WatermarkError),
        },
        ordinal: ordinal.parse().map_err(|_| WatermarkError)?,
    })
}

impl Watermark {
    /// The head snapshot's summary first, the table property second; the
    /// summary wins (IC-L2). A table with no ingest commit gives the empty `W`.
    ///
    /// # Errors
    ///
    /// The stored property does not parse.
    pub fn from_head(table: &Table) -> Result<Self, WatermarkError> {
        let metadata = table.metadata();
        let from_summary = metadata
            .current_snapshot()
            .and_then(|s| s.summary().additional_properties.get(WATERMARK_KEY));
        let mut w = match from_summary.or_else(|| metadata.properties().get(WATERMARK_KEY)) {
            Some(raw) => parse(raw)?,
            None => Self::default(),
        };
        let source = metadata
            .current_snapshot()
            .and_then(|s| s.summary().additional_properties.get(SOURCE_KEY))
            .or_else(|| metadata.properties().get(SOURCE_KEY));
        w.1 = source.map(|raw| parse_source(raw)).transpose()?;
        Ok(w)
    }

    /// The `W` one snapshot's summary holds; `None` when the snapshot has none.
    pub(crate) fn from_snapshot(snapshot: &Snapshot) -> Result<Option<Self>, WatermarkError> {
        let summary = &snapshot.summary().additional_properties;
        let Some(mut w) = summary
            .get(WATERMARK_KEY)
            .map(|raw| parse(raw))
            .transpose()?
        else {
            return Ok(None);
        };
        w.1 = summary
            .get(SOURCE_KEY)
            .map(|raw| parse_source(raw))
            .transpose()?;
        Ok(Some(w))
    }

    /// The highest source position applied; `None` on a Table API table.
    pub(crate) fn source(&self) -> Option<SourcePosition> {
        self.1
    }

    /// `self` with `source` as the highest applied; `None` keeps the current one.
    pub(crate) fn with_source(mut self, source: Option<SourcePosition>) -> Self {
        self.1 = source.or(self.1);
        self
    }

    /// Every partition with a committed position.
    pub fn iter(&self) -> impl Iterator<Item = (Partition, &Position)> {
        self.0
            .iter()
            .map(|(partition, position)| (*partition, position))
    }

    /// The stored position of `partition`; `None` when nothing of it is committed.
    pub(crate) fn position(&self, partition: Partition) -> Option<&Position> {
        self.0.get(&partition)
    }

    /// Whether `first` is the next record `W` expects on `partition`. An absent
    /// partition accepts any first record.
    pub(crate) fn contiguous(&self, partition: Partition, first: &Position) -> bool {
        self.0
            .get(&partition)
            .is_none_or(|stored| stored.identity() == first.identity())
    }

    /// `self` with each partition in `range.end` moved to its end. A partition
    /// the batch did not touch stays.
    pub fn advanced(&self, range: &BatchRange) -> Self {
        let mut next = self.0.clone();
        next.extend(range.end.iter().map(|(p, end)| (*p, end.clone())));
        Self(next, self.1)
    }

    /// Where the stored `W` stands against `range`: every partition at its end
    /// is `Landed`, every one at its start `NotLanded`, anything else (a mix)
    /// was written by another committer.
    pub(crate) fn landing(&self, range: &BatchRange) -> Landing {
        let at = |partition: &Partition, want: Option<&Position>| {
            self.0.get(partition).map(Position::identity) == want.map(Position::identity)
        };
        let at_end = range.end.iter().all(|(p, end)| at(p, Some(end)));
        let at_start = range
            .end
            .keys()
            .all(|p| at(p, range.start.get(p).and_then(Option::as_ref)));
        match (at_end, at_start) {
            (true, _) => Landing::Landed,
            (false, true) => Landing::NotLanded,
            (false, false) => Landing::Foreign,
        }
    }

    /// The snapshot summary and table property pairs: `W` as a JSON object from
    /// partition index to base64 `Position::to_bytes`, and the writer format.
    pub(crate) fn summary(&self) -> HashMap<String, String> {
        let encoded: BTreeMap<String, String> = self
            .0
            .iter()
            .map(|(p, position)| (p.index().to_string(), STANDARD.encode(position.to_bytes())))
            .collect();
        let mut pairs = HashMap::from([
            (
                WATERMARK_KEY.to_owned(),
                serde_json::to_string(&encoded).unwrap_or_default(),
            ),
            (WRITER_FORMAT_KEY.to_owned(), WRITER_FORMAT.to_owned()),
        ]);
        if let Some(source) = self.1 {
            pairs.insert(SOURCE_KEY.to_owned(), source_text(source));
        }
        pairs
    }
}
