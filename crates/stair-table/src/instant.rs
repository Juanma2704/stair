// SPDX-License-Identifier: Apache-2.0
//! Timestamp input (P12 timestamp input D-TS1 to D-TS4): the one rule for every Table API
//! write and filter on a `timestamp` or `timestamptz` column, Lake and Operational alike.
//!
//! Two forms are accepted: an ISO 8601 date-time (`YYYY-MM-DD`, then `T`, `t` or a space,
//! `HH:MM:SS`, an optional 1 to 9 digit fraction and an optional offset `Z`, `z`, `±HH`,
//! `±HHMM` or `±HH:MM`; a date alone is midnight), or integer microseconds since 1970. A string
//! with an offset is converted to UTC; one without is taken as written (UTC on `timestamptz`).

use chrono::{DateTime, NaiveDate};
use stair_bridge::LogicalType;
use stair_codec::{TS_MAX_US, TS_MIN_US};

/// The value does not fit D-TS2, or lies outside years 0001 to 9999.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BadInstant;

/// Microseconds since 1970-01-01T00:00:00: UTC for `timestamptz`, the wall clock for
/// `timestamp` (D-TS3). A fraction finer than a microsecond rounds half to even (D-TS4).
pub(crate) fn parse_instant(text: &str) -> Result<i64, BadInstant> {
    let micros = if is_integer(text) {
        text.parse::<i64>().map_err(|_| BadInstant)?
    } else {
        iso_micros(text.as_bytes()).ok_or(BadInstant)?
    };
    if (TS_MIN_US..=TS_MAX_US).contains(&micros) {
        Ok(micros)
    } else {
        Err(BadInstant)
    }
}

/// The value as Postgres and the engines read it, with six fraction digits: `+00:00` on
/// `timestamptz`, no offset on `timestamp`.
pub(crate) fn instant_text(micros: i64, ty: LogicalType) -> String {
    let Some(at) = DateTime::from_timestamp_micros(micros) else {
        // `parse_instant` keeps every value in years 0001 to 9999.
        return String::new();
    };
    match ty {
        LogicalType::Timestamptz => at.format("%Y-%m-%dT%H:%M:%S%.6f+00:00").to_string(),
        _ => at.format("%Y-%m-%dT%H:%M:%S%.6f").to_string(),
    }
}

/// A timestamp value in its canonical text, or `None` for a column of another type.
pub(crate) fn canonical(ty: LogicalType, text: &str) -> Option<Result<String, BadInstant>> {
    matches!(ty, LogicalType::Timestamp | LogicalType::Timestamptz)
        .then(|| parse_instant(text).map(|micros| instant_text(micros, ty)))
}

fn is_integer(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

fn iso_micros(s: &[u8]) -> Option<i64> {
    let year = number(s.get(0..4)?)?;
    if s.get(4) != Some(&b'-') || s.get(7) != Some(&b'-') {
        return None;
    }
    let month = number(s.get(5..7)?)?;
    let day = number(s.get(8..10)?)?;
    let date = NaiveDate::from_ymd_opt(i32::try_from(year).ok()?, month, day)?;
    let (mut hour, mut minute, mut second, mut nanos, mut offset) = (0, 0, 0, 0u32, 0i64);
    let mut rest = &s[10..];
    if !rest.is_empty() {
        if !matches!(rest[0], b'T' | b't' | b' ') {
            return None;
        }
        hour = number(rest.get(1..3)?)?;
        if rest.get(3) != Some(&b':') || rest.get(6) != Some(&b':') {
            return None;
        }
        minute = number(rest.get(4..6)?)?;
        second = number(rest.get(7..9)?)?;
        rest = &rest[9..];
        if rest.first() == Some(&b'.') {
            let digits = rest[1..].iter().take_while(|b| b.is_ascii_digit()).count();
            if !(1..=9).contains(&digits) {
                return None;
            }
            let fraction = number(&rest[1..=digits])?;
            nanos = fraction * 10u32.pow(9 - digits as u32);
            rest = &rest[1 + digits..];
        }
        offset = offset_seconds(rest)?;
    }
    let wall = date
        .and_hms_opt(hour, minute, second)?
        .and_utc()
        .timestamp();
    let whole = wall.checked_sub(offset)?.checked_mul(1_000_000)?;
    whole.checked_add(round_half_even(nanos))
}

/// Seconds east of UTC, or `None` for anything but nothing, `Z`, `±HH`, `±HHMM`, `±HH:MM`.
fn offset_seconds(s: &[u8]) -> Option<i64> {
    let sign = match s.first() {
        None => return Some(0),
        Some(b'Z' | b'z') if s.len() == 1 => return Some(0),
        Some(b'+') => 1,
        Some(b'-') => -1,
        Some(_) => return None,
    };
    let hours = number(s.get(1..3)?)?;
    let minutes = match &s[3..] {
        [] => 0,
        [b':', m @ ..] | m if m.len() == 2 => number(m)?,
        _ => return None,
    };
    if hours > 23 || minutes > 59 {
        return None;
    }
    Some(sign * i64::from(hours * 3600 + minutes * 60))
}

fn round_half_even(nanos: u32) -> i64 {
    let (micros, rest) = (i64::from(nanos / 1000), nanos % 1000);
    if rest > 500 || (rest == 500 && micros % 2 == 1) {
        micros + 1
    } else {
        micros
    }
}

fn number(digits: &[u8]) -> Option<u32> {
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(digits).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const AT: i64 = 1_797_888_590_123_000; // 2026-12-21T21:29:50.123Z

    #[test]
    fn both_forms_name_the_same_instant() {
        for text in [
            "2026-12-21T21:29:50.123Z",
            "2026-12-21t21:29:50.123z",
            "2026-12-21 21:29:50.123+00:00",
            "2026-12-21T21:29:50.123+00",
            "2026-12-21T18:29:50.123-03:00",
            "2026-12-21T18:29:50.123-0300",
            "2026-12-21T21:29:50.123",
            "2026-12-21T21:29:50.123000000Z",
            "1797888590123000",
        ] {
            assert_eq!(parse_instant(text), Ok(AT), "{text}");
        }
        assert_eq!(parse_instant("1970-01-01"), Ok(0));
        assert_eq!(parse_instant("-1"), Ok(-1));
    }

    #[test]
    fn a_fraction_finer_than_a_microsecond_rounds_half_to_even() {
        let base = parse_instant("2026-12-21T21:29:50Z").unwrap();
        for (fraction, micros) in [
            ("0000004", 0),
            ("0000005", 0),
            ("0000015", 2),
            ("0000016", 2),
            ("0000025", 2),
            ("9999996", 1_000_000),
        ] {
            let text = format!("2026-12-21T21:29:50.{fraction}Z");
            assert_eq!(parse_instant(&text), Ok(base + micros), "{text}");
        }
    }

    #[test]
    fn other_spellings_and_out_of_range_values_are_refused() {
        for text in [
            "",
            "now",
            "today",
            "epoch",
            "infinity",
            "21/12/2026",
            "2026-12-21T21:29",
            "2026-12-21T21:29:50.Z",
            "2026-12-21T21:29:50.1234567890Z",
            "2026-13-01T00:00:00Z",
            "2026-02-30",
            "2026-12-21T24:00:00Z",
            "2026-12-21T21:29:60Z",
            "2026-12-21T21:29:50+24:00",
            "2026-12-21T21:29:50+05:60",
            "2026-12-21T21:29:50 UTC",
            "2026-12-21T21:29:50+5",
            "2026-12-21Z",
            "1.7978885901e15",
            "+1797888590123000",
            "0000-12-31T00:00:00Z",
            "99999999999999999999",
            "-62135596800000001",
        ] {
            assert_eq!(parse_instant(text), Err(BadInstant), "{text:?}");
        }
    }

    #[test]
    fn canonical_text_carries_six_digits_and_the_offset_of_its_type() {
        assert_eq!(
            canonical(LogicalType::Timestamptz, "2026-12-21T18:29:50.123-03:00"),
            Some(Ok("2026-12-21T21:29:50.123000+00:00".to_owned()))
        );
        assert_eq!(
            canonical(LogicalType::Timestamp, "2026-12-21T18:29:50.123-03:00"),
            Some(Ok("2026-12-21T21:29:50.123000".to_owned()))
        );
        assert_eq!(canonical(LogicalType::Text, "now"), None);
        assert_eq!(
            canonical(LogicalType::Timestamptz, "now"),
            Some(Err(BadInstant))
        );
    }

    proptest! {
        /// TS-L2: the text a read returns, and integer microseconds, both parse back.
        #[test]
        fn read_text_and_micros_round_trip(micros in TS_MIN_US..=TS_MAX_US) {
            prop_assert_eq!(parse_instant(&micros.to_string()), Ok(micros));
            for ty in [LogicalType::Timestamp, LogicalType::Timestamptz] {
                prop_assert_eq!(parse_instant(&instant_text(micros, ty)), Ok(micros));
            }
        }
    }
}
