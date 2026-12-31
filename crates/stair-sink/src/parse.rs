// SPDX-License-Identifier: Apache-2.0
//! Parse planner (P12.2 D-PS4, D-PS6, D-PS7, L-PS1, L-PS2).
//!
//! [`plan`] is the only code that decides a source record's fate: written row,
//! one dead letter, or a [`ParseStop`] with nothing committed. It encrypts
//! before any I/O, reads no clock and holds no log type (PA-PSP3).

use std::collections::BTreeMap;

use chrono::{DateTime, SecondsFormat};
use serde_json::Value as Json;
use stair_bridge::{
    ApplyMode, ColumnName, LogicalColumn, LogicalType, ObjectName, Op, Parked, PlannedOp, Position,
    Reason, StoredPayload, TableOps, Value,
};
use stair_codec::{FieldType, ParseCell, ParseValue, Projection, Refusal, RefusalReason, project};
use stair_stream::{Aad, FieldCipher};

use crate::bind::{Key, RECORD_ID};
use crate::plan::Work;
use crate::schema::SchemaPolicy;

/// One source-topic message, as the worker hands it over. An absent Kafka key is `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceRecord {
    /// Partition and offset.
    pub at: Position,
    /// Raw Kafka key.
    pub key: Option<Vec<u8>>,
    /// Raw value. `None` is a tombstone.
    pub value: Option<Vec<u8>>,
}

/// One Parse table's binding.
pub struct ParseBinding {
    /// The declaration, as the codec reads it. `label` is the source-stream label.
    pub projection: Projection,
    /// The stored relation in the writer schema.
    pub relation: ObjectName,
    /// Upsert columns, or insert once on `_record_id`.
    pub key: Key,
    /// The one cipher of the table (P6.1 PA-P61-2); `None` when nothing is encrypted.
    pub cipher: Option<FieldCipher>,
    /// Org id, lowercase. The AAD's first part.
    pub org: String,
}

/// An infrastructure fault: the task stops `RETRYABLE` and nothing commits.
/// It names a column, never a value or a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseStop {
    /// Column whose cell could not be encrypted.
    pub column: String,
}

/// Parse relations are created by the writer, which adds optional columns and refuses the rest (PD6).
#[must_use]
pub const fn parse_policy() -> SchemaPolicy {
    SchemaPolicy {
        auto_add_columns: true,
        hold_on_breaking: false,
        provisioned: false,
    }
}

/// Plan `records` in order into one [`TableOps`] and the dead letters.
///
/// # Errors
///
/// [`ParseStop`] for the first cell that cannot be encrypted; no work is returned.
pub fn plan(records: Vec<SourceRecord>, binding: &mut ParseBinding) -> Result<Work, ParseStop> {
    if records.is_empty() {
        return Ok(Work {
            tables: Vec::new(),
            parked: Vec::new(),
        });
    }
    let redact = binding
        .projection
        .fields
        .iter()
        .any(|field| field.encrypted);
    let aad_org = binding.org.to_ascii_lowercase();
    let aad_stream = binding.projection.label.to_ascii_lowercase();
    let mut ops = Vec::with_capacity(records.len());
    let mut parked = Vec::new();
    for record in records {
        let SourceRecord { at, key, value } = record;
        let Some(value) = value else {
            parked.push(letter(
                binding,
                redact,
                at,
                key,
                None,
                Reason::TombstoneNotDelete,
                None,
            ));
            continue;
        };
        match project(&binding.projection, key.as_deref(), &value) {
            Ok(projected) => {
                let mut row = Vec::with_capacity(projected.cells.len() + 1);
                for cell in projected.cells {
                    row.push(cell_value(
                        cell,
                        binding.cipher.as_mut(),
                        &aad_org,
                        &aad_stream,
                    )?);
                }
                row.push(Value::Text(projected.record_id));
                ops.push(PlannedOp {
                    at,
                    timestamp_ms: 0,
                    op: Op::Upsert(row),
                    key: None,
                    value: None,
                });
            }
            Err(Refusal { reason, field }) => {
                parked.push(letter(
                    binding,
                    redact,
                    at,
                    key,
                    Some(value),
                    reason_of(reason),
                    field,
                ));
            }
        }
    }
    let (key, mode) = match &binding.key {
        Key::Columns(columns) => (columns.clone(), ApplyMode::Upsert),
        Key::RecordId => (vec![ColumnName::new(RECORD_ID)], ApplyMode::DoNothing),
    };
    Ok(Work {
        tables: vec![TableOps {
            table: binding.relation.clone(),
            columns: columns_of(&binding.projection),
            key,
            mode,
            ops,
        }],
        parked,
    })
}

/// One arm per [`RefusalReason`], so a new reason cannot compile unmapped.
fn reason_of(reason: RefusalReason) -> Reason {
    match reason {
        RefusalReason::MissingRequired => Reason::MissingRequired,
        RefusalReason::WrongType => Reason::WrongType,
        RefusalReason::InvalidJson => Reason::InvalidJson,
        RefusalReason::InvalidKeyUtf8 => Reason::InvalidKeyUtf8,
        RefusalReason::CastError => Reason::CastError,
    }
}

/// A letter from a table with any encrypted field holds no key and no value (D-PS6, L-PS1).
fn letter(
    binding: &ParseBinding,
    redact: bool,
    at: Position,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    reason: Reason,
    field: Option<String>,
) -> Parked {
    Parked {
        at,
        timestamp_ms: None,
        table: Some(binding.relation.clone()),
        reason,
        field,
        key: key.filter(|_| !redact).map(StoredPayload::Bytes),
        value: value.filter(|_| !redact).map(StoredPayload::Bytes),
    }
}

/// Declared columns in order, the key column, then `_record_id`.
fn columns_of(projection: &Projection) -> Vec<LogicalColumn> {
    let declared = projection
        .fields
        .iter()
        .map(|field| (&field.column, logical_type(field.ty, field.encrypted)));
    let key = projection
        .key_column
        .iter()
        .map(|column| (column, LogicalType::Varchar));
    declared
        .chain(key)
        .map(|(name, ty)| LogicalColumn::new(ColumnName::new(name.clone()), ty))
        .chain([LogicalColumn::new(
            ColumnName::new(RECORD_ID),
            LogicalType::Varchar,
        )])
        .collect()
}

/// An encrypted column is `Varchar` holding the envelope, whatever type it declares.
fn logical_type(ty: FieldType, encrypted: bool) -> LogicalType {
    if encrypted {
        return LogicalType::Varchar;
    }
    match ty {
        FieldType::Str => LogicalType::Varchar,
        FieldType::Int => LogicalType::BigInt,
        FieldType::Float => LogicalType::DoublePrecision,
        FieldType::Bool => LogicalType::Boolean,
        FieldType::Json => LogicalType::Jsonb,
        FieldType::UnixMs | FieldType::UnixS | FieldType::TimestampTz => LogicalType::Timestamptz,
    }
}

fn cell_value(
    cell: ParseCell,
    cipher: Option<&mut FieldCipher>,
    org: &str,
    stream: &str,
) -> Result<Value, ParseStop> {
    let ParseCell {
        column,
        value,
        encrypt,
    } = cell;
    let Some(value) = value else {
        return Ok(Value::Null);
    };
    if !encrypt {
        return Ok(match value {
            ParseValue::Str(text) => Value::Text(text),
            ParseValue::Int(number) => Value::BigInt(number),
            ParseValue::Float(number) => Value::Float(number),
            ParseValue::Bool(flag) => Value::Bool(flag),
            ParseValue::Json(text) => Value::Json(text),
            ParseValue::TimestampUs(micros) => Value::TimestampMicros(micros),
        });
    }
    let stop = || ParseStop {
        column: column.clone(),
    };
    // The codec carries an encrypted cell as the source value's canonical text (PA-P61-1).
    let (ParseValue::Json(text), Some(cipher)) = (value, cipher) else {
        return Err(stop());
    };
    let source: Json = serde_json::from_str(&text).map_err(|_| stop())?;
    let envelope = cipher
        .encrypt_field(&source, Aad::new(org, stream))
        .map_err(|_| stop())?;
    if cipher.should_warn() {
        tracing::warn!(
            key_name = cipher.key_name(),
            used = cipher.used(),
            "encryption reached 80% of per-key budget"
        );
    }
    Ok(Value::Text(envelope))
}

/// One row for `stream.output.{org}`: neutral bytes, no log type (PA-PSP3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepublishRow {
    /// Kafka key (PD11): canonical JSON of the upsert-key values, or `_record_id`.
    pub key: Option<Vec<u8>>,
    /// JSON object of every written column plus `organization_id` and `event_id`.
    pub value: Vec<u8>,
}

/// The written rows of `work` in the P2.13 D2 shape. A dead letter is never republished (D-PS7).
#[must_use]
pub fn republish_rows(work: &Work, org: &str, table: &str) -> Vec<RepublishRow> {
    let mut rows = Vec::new();
    for ops in &work.tables {
        let record_id = ops.key.len() == 1 && ops.key[0].as_str() == RECORD_ID;
        let position =
            |name: &ColumnName| ops.columns.iter().position(|column| column.name == *name);
        for op in &ops.ops {
            let Op::Upsert(cells) = &op.op else {
                continue;
            };
            let mut object = serde_json::Map::with_capacity(cells.len() + 2);
            for (column, cell) in ops.columns.iter().zip(cells) {
                object.insert(column.name.as_str().to_owned(), wire(cell));
            }
            object.insert("organization_id".to_owned(), Json::String(org.to_owned()));
            object.insert("event_id".to_owned(), Json::String(table.to_owned()));
            let key = if record_id {
                position(&ops.key[0])
                    .and_then(|index| cells.get(index))
                    .and_then(|cell| match cell {
                        Value::Text(id) => Some(id.clone().into_bytes()),
                        _ => None,
                    })
            } else {
                let key: BTreeMap<&str, Json> = ops
                    .key
                    .iter()
                    .filter_map(|name| {
                        let cell = cells.get(position(name)?)?;
                        Some((name.as_str(), wire(cell)))
                    })
                    .collect();
                serde_json::to_vec(&key).ok()
            };
            rows.push(RepublishRow {
                key,
                value: serde_json::to_vec(&object).unwrap_or_default(),
            });
        }
    }
    rows
}

/// PD11: timestamps are RFC 3339 UTC with `Z` and microseconds, Json cells nest.
fn wire(value: &Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Text(text) => Json::String(text.clone()),
        Value::Json(text) => serde_json::from_str(text).unwrap_or(Json::Null),
        Value::Int(number) => Json::from(*number),
        Value::BigInt(number) => Json::from(*number),
        Value::Float(number) => {
            serde_json::Number::from_f64(*number).map_or(Json::Null, Json::Number)
        }
        Value::Bool(flag) => Json::Bool(*flag),
        Value::Timestamptz(millis) => {
            micros_text(millis.saturating_mul(1_000)).map_or(Json::Null, Json::String)
        }
        Value::TimestampMicros(micros) => micros_text(*micros).map_or(Json::Null, Json::String),
        // `Value` is non-exhaustive; the planner builds only the variants above.
        _ => Json::Null,
    }
}

fn micros_text(micros: i64) -> Option<String> {
    DateTime::from_timestamp_micros(micros)
        .map(|at| at.to_rfc3339_opts(SecondsFormat::Micros, true))
}

#[cfg(test)]
#[path = "parse_tests.rs"]
mod tests;
