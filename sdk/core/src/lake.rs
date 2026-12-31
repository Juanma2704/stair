// SPDX-License-Identifier: Apache-2.0
//! Lake row outcomes (D1, D3): a Lake write's 200 carries one outcome per row of the request.
//! Rows whose retry class is `yes` go again, alone, as a new request on the chunk's budget.

use std::ops::Range;

use stair_wire::{APPENDED, LakeRowOutcome, RetryClass};

use crate::errors::{LakeRow, RowEnd};

/// The Lake state of one write: the rows in flight and each input row's last outcome.
pub(crate) struct LakeRows {
    /// The input rows the request in flight carries, in body order.
    sent: Vec<usize>,
    /// Each input row's last outcome; its `index` is the row's place in the request that got it.
    outcomes: Vec<Option<LakeRowOutcome>>,
}

impl LakeRows {
    pub(crate) fn new(rows: usize) -> LakeRows {
        LakeRows {
            sent: Vec::new(),
            outcomes: vec![None; rows],
        }
    }

    pub(crate) fn sent(&self) -> &[usize] {
        &self.sent
    }

    /// The next request carries `rows`.
    pub(crate) fn send(&mut self, rows: Vec<usize>) {
        self.sent = rows;
    }

    /// Stores a 200's outcomes against input rows. `false`, storing nothing, when the body is not
    /// one outcome per row of the request.
    pub(crate) fn record(&mut self, body: &[u8]) -> bool {
        let Ok(outcomes) = serde_json::from_slice::<Vec<LakeRowOutcome>>(body) else {
            return false;
        };
        if outcomes.len() != self.sent.len() {
            return false;
        }
        let mut by_place: Vec<Option<LakeRowOutcome>> = vec![None; self.sent.len()];
        for outcome in outcomes {
            let Some(slot) = usize::try_from(outcome.index)
                .ok()
                .and_then(|place| by_place.get_mut(place))
            else {
                return false;
            };
            if slot.replace(outcome).is_some() {
                return false;
            }
        }
        for (&row, outcome) in self.sent.iter().zip(by_place) {
            self.outcomes[row] = outcome;
        }
        true
    }

    /// The rows of the last 200 to send again: those whose retry class is `yes`.
    pub(crate) fn retry_rows(&self) -> Vec<usize> {
        self.sent
            .iter()
            .copied()
            .filter(|&row| {
                self.outcomes[row]
                    .as_ref()
                    .is_some_and(|outcome| outcome.retryable == Some(RetryClass::Yes))
            })
            .collect()
    }

    /// The request in flight got its answer; no row is in flight.
    pub(crate) fn answered(&mut self) {
        self.sent.clear();
    }

    /// Whether any row of `chunk` got an outcome.
    pub(crate) fn any_outcome(&self, chunk: Range<usize>) -> bool {
        self.outcomes[chunk].iter().any(Option::is_some)
    }

    /// The first row of `chunk` that was not appended, with its outcome.
    pub(crate) fn first_not_appended(&self, chunk: Range<usize>) -> Option<&LakeRowOutcome> {
        self.outcomes[chunk]
            .iter()
            .flatten()
            .find(|outcome| outcome.status != APPENDED)
    }

    /// How each row of `chunk` ended: rows in flight on `in_flight`, the request's last answer;
    /// the others on their last outcome.
    pub(crate) fn ends(&self, chunk: Range<usize>, in_flight: RowEnd<'static>) -> Vec<RowEnd<'_>> {
        chunk
            .map(|row| match &self.outcomes[row] {
                Some(outcome) if !self.sent.contains(&row) => RowEnd::Lake(outcome),
                _ => in_flight,
            })
            .collect()
    }

    /// Every row that got an outcome, by input index, with its last status and retry class.
    pub(crate) fn rows(&self) -> Vec<LakeRow> {
        self.outcomes
            .iter()
            .enumerate()
            .filter_map(|(index, outcome)| {
                outcome.as_ref().map(|outcome| LakeRow {
                    index,
                    status: outcome.status.clone(),
                    retryable: outcome.retryable,
                })
            })
            .collect()
    }
}
