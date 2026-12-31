// SPDX-License-Identifier: Apache-2.0
//! Run identity and the per-run bindings (D-BS9, D-BS13).

use uuid::Uuid;

/// Failures building a [`TimestampUs`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RunError {
    /// The instant is not a renderable UTC time.
    #[error("timestamp out of range")]
    OutOfRange,
}

/// An instant in Unix microseconds that chrono can render.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimestampUs(i64);

impl TimestampUs {
    /// 1970-01-01 00:00:00 UTC.
    pub const EPOCH: Self = Self(0);

    /// Wrap `micros` since the epoch.
    ///
    /// # Errors
    ///
    /// [`RunError::OutOfRange`] when chrono cannot render the instant.
    pub fn new(micros: i64) -> Result<Self, RunError> {
        chrono::DateTime::<chrono::Utc>::from_timestamp_micros(micros)
            .map(|_| Self(micros))
            .ok_or(RunError::OutOfRange)
    }

    /// Microseconds since the epoch.
    #[must_use]
    pub const fn micros(self) -> i64 {
        self.0
    }
}

/// Compile/execute view of one run. Its SQL binds `$run.*` from it.
#[derive(Clone, Debug)]
pub struct RunContext {
    /// Identity of this run.
    pub run_id: Uuid,
    /// T: the slot, or the detector's clock.
    pub time: TimestampUs,
    /// The previous run's `time`, else the epoch.
    pub previous_time: TimestampUs,
}

/// A run for tests: `time` and `previous_time` in microseconds.
#[cfg(test)]
pub(crate) fn test_ctx(previous_us: i64, time_us: i64) -> RunContext {
    RunContext {
        run_id: Uuid::from_u128(0x5eed),
        time: TimestampUs::new(time_us).expect("test time"),
        previous_time: TimestampUs::new(previous_us).expect("test previous time"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_us_refuses_an_unrenderable_instant() {
        assert_eq!(TimestampUs::new(i64::MAX), Err(RunError::OutOfRange));
        assert_eq!(TimestampUs::new(0), Ok(TimestampUs::EPOCH));
    }
}
