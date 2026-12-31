// SPDX-License-Identifier: Apache-2.0
//! Fixed UTC slot grid for scheduled Batch workflows (P12.31 D-BS2, D-BS7, D-BS8).
//! Instants are Unix microseconds (D-BS9); `every` and `offset` stay millisecond durations.

use crate::duration::{DurationError, parse_duration_ms};

/// Smallest accepted `every`: one minute (D-BS7).
pub const MIN_EVERY_MS: u64 = 60_000;
const MICROS_PER_MS: i128 = 1_000;

/// A slot grid: slots fall at `offset + k × every` since the Unix epoch, UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Cadence {
    every_ms: u64,
    offset_ms: u64,
}

/// A schedule that does not form a valid [`Cadence`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ScheduleError {
    /// `every` or `offset` is not a valid duration.
    #[error("invalid schedule duration: {0}")]
    Duration(#[from] DurationError),
    /// `every` is below [`MIN_EVERY_MS`].
    #[error("schedule `every` is below the 1m floor")]
    BelowFloor,
    /// `offset` is not below `every`.
    #[error("schedule `offset` must be below `every`")]
    OffsetNotBelowEvery,
}

impl Cadence {
    /// Parse `every` and an optional `offset` (`ms|s|m|h|d` durations).
    ///
    /// # Errors
    ///
    /// [`ScheduleError`] when a duration is invalid, `every` is below the floor, or
    /// `offset` is not below `every`.
    pub fn parse(every: &str, offset: Option<&str>) -> Result<Self, ScheduleError> {
        let every_ms = parse_duration_ms(every)?;
        let offset_ms = offset.map(parse_duration_ms).transpose()?.unwrap_or(0);
        if every_ms < MIN_EVERY_MS {
            return Err(ScheduleError::BelowFloor);
        }
        if offset_ms >= every_ms {
            return Err(ScheduleError::OffsetNotBelowEvery);
        }
        Ok(Self {
            every_ms,
            offset_ms,
        })
    }

    /// Slot spacing in milliseconds.
    #[must_use]
    pub fn every_ms(&self) -> u64 {
        self.every_ms
    }

    /// Latest slot `≤ now`, in microseconds.
    #[must_use]
    pub fn latest_slot_at_or_before(&self, now: i64) -> i64 {
        saturate(self.floor_slot(i128::from(now)))
    }

    /// Earliest slot `> t`, in microseconds.
    #[must_use]
    pub fn next_slot_after(&self, t: i64) -> i64 {
        saturate(self.floor_slot(i128::from(t)) + self.every_us())
    }

    /// Latest slot `≤ t`, in `i128` so no input overflows.
    fn floor_slot(&self, t: i128) -> i128 {
        let (every, offset) = (self.every_us(), i128::from(self.offset_ms) * MICROS_PER_MS);
        offset + (t - offset).div_euclid(every) * every
    }

    fn every_us(&self) -> i128 {
        i128::from(self.every_ms) * MICROS_PER_MS
    }
}

fn saturate(value: i128) -> i64 {
    i64::try_from(value).unwrap_or(if value < 0 { i64::MIN } else { i64::MAX })
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: i64 = 60_000_000;
    const HOUR: i64 = 3_600_000_000;
    const DAY: i64 = 86_400_000_000;
    /// A whole day since the epoch, so 00:00 UTC.
    const MIDNIGHT: i64 = 20_000 * DAY;

    fn cadence(every: &str, offset: Option<&str>) -> Cadence {
        Cadence::parse(every, offset).expect("valid cadence")
    }

    #[test]
    fn schedule_grid_offset_puts_slot_at_0530_utc() {
        let c = cadence("24h", Some("330m"));
        let slot = c.latest_slot_at_or_before(MIDNIGHT + 12 * HOUR);
        assert_eq!(slot, MIDNIGHT + 330 * MIN);
        assert_eq!(
            c.latest_slot_at_or_before(MIDNIGHT + 5 * HOUR),
            MIDNIGHT - DAY + 330 * MIN
        );
        assert_eq!(c.next_slot_after(slot), slot + DAY);
    }

    #[test]
    fn schedule_grid_weekly_slots_fall_on_thursday() {
        let c = cadence("168h", None);
        let slot = c.latest_slot_at_or_before(MIDNIGHT);
        assert_eq!(slot.rem_euclid(7 * DAY), 0);
        assert_eq!(slot / DAY % 7, 0, "epoch day 0 is a Thursday");
    }

    #[test]
    fn schedule_grid_offset_zero_and_slot_is_inclusive() {
        let c = cadence("1h", None);
        assert_eq!(c.latest_slot_at_or_before(10 * HOUR), 10 * HOUR);
        assert_eq!(c.next_slot_after(10 * HOUR), 11 * HOUR);
    }

    #[test]
    fn schedule_grid_offset_not_below_every_refused() {
        assert_eq!(
            Cadence::parse("24h", Some("1440m")),
            Err(ScheduleError::OffsetNotBelowEvery)
        );
        assert_eq!(
            Cadence::parse("24h", Some("25h")),
            Err(ScheduleError::OffsetNotBelowEvery)
        );
        assert!(Cadence::parse("24h", Some("1439m")).is_ok());
    }

    #[test]
    fn day_duration_takes_an_hour_offset() {
        let c = cadence("1d", Some("3h"));
        assert_eq!(c, cadence("24h", Some("3h")));
        assert_eq!(
            c.latest_slot_at_or_before(MIDNIGHT + 12 * HOUR),
            MIDNIGHT + 3 * HOUR
        );
    }

    #[test]
    fn schedule_floor_boundary() {
        assert!(Cadence::parse("1m", None).is_ok());
        assert!(Cadence::parse("60s", None).is_ok());
        for below in ["59s", "30s", "1ms", "0s"] {
            assert_eq!(
                Cadence::parse(below, None),
                Err(ScheduleError::BelowFloor),
                "{below}"
            );
        }
    }

    #[test]
    fn schedule_total_overflow_and_extremes_never_panic() {
        assert_eq!(
            Cadence::parse("18446744073709551615h", None),
            Err(ScheduleError::Duration(DurationError::DurationOverflow))
        );
        let c = cadence("1h", Some("30m"));
        for t in [i64::MAX, i64::MIN, 0] {
            let _ = c.latest_slot_at_or_before(t);
            let _ = c.next_slot_after(t);
        }
    }
}
