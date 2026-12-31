// SPDX-License-Identifier: Apache-2.0
//! A Lake value from its Postgres text: pgoutput's rows and the saved rows of an app's inserts.

use chrono::{DateTime, NaiveDateTime};
use stair_codec::{LakeType, Value};

/// `None` when `text` is no value of `ty`.
pub(crate) fn parse_value(ty: LakeType, text: &[u8]) -> Option<Value> {
    let s = std::str::from_utf8(text).ok()?;
    Some(match ty {
        LakeType::Integer => Value::Integer(s.parse().ok()?),
        LakeType::Bigint => Value::Bigint(s.parse().ok()?),
        LakeType::DoublePrecision => Value::DoublePrecision(s.parse().ok()?),
        LakeType::Boolean => Value::Boolean(match s {
            "t" => true,
            "f" => false,
            _ => return None,
        }),
        LakeType::Timestamp => Value::Timestamp(
            NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
                .ok()?
                .and_utc()
                .timestamp_micros(),
        ),
        LakeType::Timestamptz => Value::Timestamptz(
            DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z")
                .ok()?
                .timestamp_micros(),
        ),
        LakeType::Varchar => Value::Varchar(s.to_owned()),
        LakeType::Text => Value::Text(s.to_owned()),
        LakeType::Bytea => Value::Bytea(hex_decode(s.strip_prefix("\\x")?)?),
    })
}

fn hex_decode(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    hex.as_bytes()
        .chunks(2)
        .map(|pair| {
            let digit = |b: u8| char::from(b).to_digit(16);
            u8::try_from(digit(pair[0])? * 16 + digit(pair[1])?).ok()
        })
        .collect()
}
