// SPDX-License-Identifier: Apache-2.0
//! The duration grammar of schedule `every` and `offset` (D-BS2, D-BS7).

/// Failures parsing a duration.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DurationError {
    /// Not `ms|s|m|h|d` with an unsigned integer prefix.
    #[error("invalid duration format")]
    InvalidDuration,
    /// The product does not fit `u64` milliseconds.
    #[error("duration overflow")]
    DurationOverflow,
}

/// Parse `ms|s|m|h|d`. `m` is minutes, `d` is 24 hours. Suffix is matched longest-first (`ms` before `s`).
///
/// # Errors
///
/// Returns [`DurationError::InvalidDuration`] when the spec is not one of those
/// units with an unsigned integer prefix.
/// Returns [`DurationError::DurationOverflow`] when the product overflows `u64`.
pub fn parse_duration_ms(spec: &str) -> Result<u64, DurationError> {
    let (digits, factor) = if let Some(digits) = spec.strip_suffix("ms") {
        (digits, 1_u64)
    } else if let Some(digits) = spec.strip_suffix('s') {
        (digits, 1_000)
    } else if let Some(digits) = spec.strip_suffix('m') {
        (digits, 60_000)
    } else if let Some(digits) = spec.strip_suffix('h') {
        (digits, 3_600_000)
    } else if let Some(digits) = spec.strip_suffix('d') {
        (digits, 86_400_000)
    } else {
        return Err(DurationError::InvalidDuration);
    };
    let n: u64 = digits
        .trim()
        .parse()
        .map_err(|_| DurationError::InvalidDuration)?;
    n.checked_mul(factor).ok_or(DurationError::DurationOverflow)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ms_s_m_h_and_m_is_minutes() {
        assert_eq!(parse_duration_ms("1ms").unwrap(), 1);
        assert_eq!(parse_duration_ms("1000ms").unwrap(), 1000);
        assert_eq!(parse_duration_ms("1s").unwrap(), 1000);
        assert_eq!(parse_duration_ms("30m").unwrap(), 1_800_000);
        assert_eq!(parse_duration_ms("1h").unwrap(), 3_600_000);
        assert_eq!(parse_duration_ms("1m").unwrap(), 60_000);
        assert_ne!(parse_duration_ms("1m").unwrap(), 1);
    }

    #[test]
    fn parse_rejects_unknown_unit() {
        assert_eq!(
            parse_duration_ms("1w").unwrap_err(),
            DurationError::InvalidDuration
        );
        assert_eq!(
            parse_duration_ms("5").unwrap_err(),
            DurationError::InvalidDuration
        );
    }

    #[test]
    fn day_duration_is_24_hours() {
        assert_eq!(parse_duration_ms("1d"), parse_duration_ms("24h"));
    }

    #[test]
    fn day_duration_leaves_other_units_refused() {
        for spec in ["1w", "1D", "1days", "d"] {
            assert_eq!(
                parse_duration_ms(spec),
                Err(DurationError::InvalidDuration),
                "{spec}"
            );
        }
    }

    #[test]
    fn parse_overflow_is_reported() {
        assert_eq!(
            parse_duration_ms("18446744073709551615h").unwrap_err(),
            DurationError::DurationOverflow
        );
    }
}
