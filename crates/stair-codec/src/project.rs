// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;
use std::str;

use chrono::{DateTime, NaiveDateTime};
use md5::{Digest, Md5};
use serde::Serialize;
use serde_json::value::RawValue;

use crate::{TS_MAX_US, TS_MIN_US};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldType {
    Str,
    Int,
    Float,
    Bool,
    Json,
    UnixMs,
    UnixS,
    TimestampTz,
}

pub struct ProjectedField {
    pub column: String,
    pub path: String,
    pub ty: FieldType,
    pub required: bool,
    pub encrypted: bool,
}

pub struct Projection {
    pub label: String,
    pub key_column: Option<String>,
    pub fields: Vec<ProjectedField>,
}

#[cfg_attr(test, derive(Debug, PartialEq))]
pub enum ParseValue {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Json(String),
    TimestampUs(i64),
}

#[cfg_attr(test, derive(Debug, PartialEq))]
pub struct ParseCell {
    pub column: String,
    pub value: Option<ParseValue>,
    pub encrypt: bool,
}

#[cfg_attr(test, derive(Debug))]
pub struct Projected {
    pub record_id: String,
    pub key: Option<String>,
    pub cells: Vec<ParseCell>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusalReason {
    MissingRequired,
    WrongType,
    InvalidJson,
    InvalidKeyUtf8,
    CastError,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Refusal {
    pub reason: RefusalReason,
    pub field: Option<String>,
}

impl Refusal {
    fn invalid_json() -> Self {
        Self {
            reason: RefusalReason::InvalidJson,
            field: None,
        }
    }

    fn at(reason: RefusalReason, path: &str) -> Self {
        Self {
            reason,
            field: Some(path.to_owned()),
        }
    }
}

/// Projects a JSON object. Cells marked for encryption still hold plaintext.
pub fn project(p: &Projection, key: Option<&[u8]>, value: &[u8]) -> Result<Projected, Refusal> {
    // Serde's normal parser checks number range and nesting even in overwritten members.
    serde_json::from_slice::<serde_json::Value>(value).map_err(|_| Refusal::invalid_json())?;
    let raw = serde_json::from_slice(value).map_err(|_| Refusal::invalid_json())?;
    let Json::Object(mut object) = Json::parse(raw).map_err(|_| Refusal::invalid_json())? else {
        return Err(Refusal::invalid_json());
    };

    let mut cells = Vec::with_capacity(p.fields.len() + usize::from(p.key_column.is_some()));
    for field in &p.fields {
        let value = match object.get(&field.path) {
            None | Some(Json::Null) if field.required => {
                return Err(Refusal::at(RefusalReason::MissingRequired, &field.path));
            }
            None | Some(Json::Null) => None,
            Some(value) => {
                let cast =
                    cast(field.ty, value).map_err(|reason| Refusal::at(reason, &field.path))?;
                if field.encrypted {
                    // The sink encrypts the source value as sent, not the cast one (PA-P61-1).
                    Some(ParseValue::Json(
                        canonical_json(value).map_err(|_| Refusal::invalid_json())?,
                    ))
                } else {
                    Some(cast)
                }
            }
        };
        cells.push(ParseCell {
            column: field.column.clone(),
            value,
            encrypt: field.encrypted,
        });
    }

    let mut projected_key = None;
    if let Some(column) = &p.key_column {
        projected_key = key
            .map(|bytes| {
                let text = str::from_utf8(bytes)
                    .map_err(|_| Refusal::at(RefusalReason::InvalidKeyUtf8, column))?;
                stored_text(text).ok_or_else(|| Refusal::at(RefusalReason::CastError, column))
            })
            .transpose()?;
        cells.push(ParseCell {
            column: column.clone(),
            value: projected_key.clone().map(ParseValue::Str),
            encrypt: false,
        });
    }

    for field in p.fields.iter().filter(|field| field.encrypted) {
        object.remove(&field.path);
    }
    let canonical = canonical_json(&Json::Object(object)).map_err(|_| Refusal::invalid_json())?;
    let mut digest = Md5::new();
    digest.update(p.label.as_bytes());
    digest.update(b":");
    digest.update(canonical);

    const HEX: &[u8; 16] = b"0123456789abcdef";
    let record_id = digest
        .finalize()
        .iter()
        .flat_map(|byte| {
            [
                char::from(HEX[usize::from(byte >> 4)]),
                char::from(HEX[usize::from(byte & 0x0f)]),
            ]
        })
        .collect();
    Ok(Projected {
        record_id,
        key: projected_key,
        cells,
    })
}

fn cast(ty: FieldType, value: &Json<'_>) -> Result<ParseValue, RefusalReason> {
    use FieldType as Ty;
    let cast_value = match (ty, value) {
        (Ty::Str, Json::Str(text)) => stored_text(text).map(ParseValue::Str),
        (Ty::Int, Json::Number(number)) => Decimal::parse(number.get())
            .to_i64(false)
            .map(ParseValue::Int),
        (Ty::Float, Json::Number(number)) => exact_float(number.get()).map(ParseValue::Float),
        (Ty::Bool, Json::Bool(value)) => Some(ParseValue::Bool(*value)),
        (Ty::Json, value) => stored_json(value).map(ParseValue::Json),
        (Ty::UnixMs | Ty::UnixS, Json::Number(number)) => {
            let mut decimal = Decimal::parse(number.get());
            decimal.point = decimal
                .point
                .saturating_add(if ty == Ty::UnixMs { 3 } else { 6 });
            decimal.to_i64(true).and_then(timestamp_cell)
        }
        (Ty::TimestampTz, Json::Str(text)) => parse_timestamp(text).and_then(timestamp_cell),
        _ => return Err(RefusalReason::WrongType),
    };
    cast_value.ok_or(RefusalReason::CastError)
}

fn stored_text(text: &str) -> Option<String> {
    (!text.contains('\0')).then(|| text.to_owned())
}

fn stored_json(value: &Json<'_>) -> Option<String> {
    if value.contains_nul() {
        return None;
    }
    canonical_json(value).ok()
}

fn timestamp_cell(micros: i64) -> Option<ParseValue> {
    (TS_MIN_US..=TS_MAX_US)
        .contains(&micros)
        .then_some(ParseValue::TimestampUs(micros))
}

fn parse_timestamp(text: &str) -> Option<i64> {
    let separator = match text.as_bytes().get(10)? {
        b'T' => 'T',
        b' ' => ' ',
        _ => return None,
    };
    if !text.as_bytes()[..10]
        .iter()
        .enumerate()
        .all(|(index, byte)| {
            if matches!(index, 4 | 7) {
                *byte == b'-'
            } else {
                byte.is_ascii_digit()
            }
        })
    {
        return None;
    }
    // Chrono truncates excess fractional digits while parsing.
    if text.split_once('.').is_some_and(|(_, fraction)| {
        fraction
            .bytes()
            .take_while(u8::is_ascii_digit)
            .skip(6)
            .any(|digit| digit != b'0')
    }) {
        return None;
    }
    let with_offset = text[11..].contains(['+', '-']);
    let text = if with_offset {
        text
    } else {
        text.strip_suffix('Z').unwrap_or(text)
    };
    let formats = if separator == 'T' {
        ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M"]
    } else {
        ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M"]
    };
    let timestamp = formats.iter().find_map(|format| {
        if with_offset {
            DateTime::parse_from_str(text, &format!("{format}%#z"))
                .ok()
                .map(|timestamp| timestamp.to_utc())
        } else {
            NaiveDateTime::parse_from_str(text, format)
                .ok()
                .map(|timestamp| timestamp.and_utc())
        }
    })?;
    let nanos = timestamp.timestamp_subsec_nanos();
    (nanos < 1_000_000_000 && nanos.is_multiple_of(1_000)).then(|| timestamp.timestamp_micros())
}

/// Significant digits and decimal point position relative to their start.
#[derive(PartialEq, Eq)]
struct Decimal {
    negative: bool,
    digits: Vec<u8>,
    point: i64,
}

impl Decimal {
    fn parse(number: &str) -> Self {
        let negative = number.starts_with('-');
        let unsigned = number.strip_prefix('-').unwrap_or(number);
        let (mantissa, exponent) =
            unsigned
                .split_once(['e', 'E'])
                .map_or((unsigned, 0), |(m, e)| {
                    // Exponents outside i64 cannot approach any supported numeric range.
                    (
                        m,
                        e.parse().unwrap_or_else(|_| {
                            if e.starts_with('-') {
                                i64::MIN
                            } else {
                                i64::MAX
                            }
                        }),
                    )
                });
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let mut digits = whole.bytes().chain(fraction.bytes()).peekable();
        let mut leading_zeroes = 0;
        while digits.next_if_eq(&b'0').is_some() {
            leading_zeroes += 1;
        }
        let mut digits: Vec<_> = digits.collect();
        while digits.last() == Some(&b'0') {
            digits.pop();
        }
        if digits.is_empty() {
            return Self {
                negative: false,
                digits,
                point: 0,
            };
        }
        Self {
            negative,
            digits,
            point: exponent
                .saturating_add(whole.len() as i64)
                .saturating_sub(leading_zeroes),
        }
    }

    fn to_i64(&self, round: bool) -> Option<i64> {
        let point = self.point;
        if point > 19 || (!round && point < self.digits.len() as i64) {
            return None;
        }
        let whole_digits = point.max(0) as usize;
        let mut magnitude = 0_u64;
        for index in 0..whole_digits {
            let digit = self.digits.get(index).copied().unwrap_or(b'0') - b'0';
            magnitude = magnitude * 10 + u64::from(digit);
        }
        if round
            && point >= 0
            && let Some(first_decimal) = self.digits.get(whole_digits)
            && (*first_decimal > b'5'
                || (*first_decimal == b'5'
                    && (self.digits.len() > whole_digits + 1 || magnitude % 2 == 1)))
        {
            magnitude += 1;
        }
        if self.negative {
            i64::try_from(-i128::from(magnitude)).ok()
        } else {
            i64::try_from(magnitude).ok()
        }
    }
}

fn exact_float(number: &str) -> Option<f64> {
    let float: f64 = number.parse().ok()?;
    if !float.is_finite() {
        return None;
    }
    let decimal = Decimal::parse(number);
    // Shortest float formatting can hide rounding of an integer (e.g. 10^18 + 100).
    let is_integer = decimal.point >= decimal.digits.len() as i64;
    let fits_integer_digits = decimal.point <= i64::from(u64::MAX.ilog10() + 1);
    if is_integer && (fits_integer_digits || !number.contains(['.', 'e', 'E'])) {
        return (decimal == Decimal::parse(&format!("{float:.0}"))).then_some(float);
    }

    // Keep round-trippable decimal floats such as 1e308. Every finite f64 also has
    // an exact decimal expansion of at most 1074 fractional digits.
    (decimal == Decimal::parse(&float.to_string())
        || decimal == Decimal::parse(&format!("{float:.1074}")))
    .then_some(float)
}

#[derive(Serialize)]
#[serde(untagged)]
enum Json<'a> {
    Null,
    Bool(bool),
    Str(String),
    Number(&'a RawValue),
    Array(Vec<Self>),
    Object(BTreeMap<String, Self>),
}

impl<'a> Json<'a> {
    fn parse(raw: &'a RawValue) -> serde_json::Result<Self> {
        let text = raw.get();
        match text.as_bytes().first() {
            Some(b'{') => {
                let members: BTreeMap<String, &RawValue> = serde_json::from_str(text)?;
                members
                    .into_iter()
                    .map(|(key, value)| Ok((key, Self::parse(value)?)))
                    .collect::<serde_json::Result<_>>()
                    .map(Self::Object)
            }
            Some(b'[') => {
                let elements: Vec<&RawValue> = serde_json::from_str(text)?;
                elements
                    .into_iter()
                    .map(Self::parse)
                    .collect::<serde_json::Result<_>>()
                    .map(Self::Array)
            }
            Some(b'"') => serde_json::from_str(text).map(Self::Str),
            Some(b't' | b'f') => serde_json::from_str(text).map(Self::Bool),
            Some(b'n') => Ok(Self::Null),
            _ => Ok(Self::Number(raw)),
        }
    }

    fn contains_nul(&self) -> bool {
        match self {
            Self::Str(text) => text.contains('\0'),
            Self::Array(elements) => elements.iter().any(Self::contains_nul),
            Self::Object(members) => members
                .iter()
                .any(|(key, value)| key.contains('\0') || value.contains_nul()),
            Self::Null | Self::Bool(_) | Self::Number(_) => false,
        }
    }
}

fn canonical_json(value: &Json<'_>) -> serde_json::Result<String> {
    // BTreeMap orders decoded keys; RawValue writes number tokens verbatim.
    serde_json::to_string(value)
}
