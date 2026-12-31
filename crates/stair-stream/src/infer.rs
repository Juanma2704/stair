// SPDX-License-Identifier: Apache-2.0
//! Declared-type → RisingWave column mapping. Behind `sql-types`.
//!
//! Ports `map_type` (`python-engine/core/types.py`) in Python's order. Inference
//! is illegal in `stair-bridge` (P2.1 D3).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use stair_bridge::{Column, ColumnName, ColumnType};

use crate::point::DataPoint;

/// YAML storage field type (`STR` / `FLOAT` / `INT` / `BOOL`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FieldType {
    /// YAML `STR`.
    #[serde(rename = "STR")]
    Str,
    /// YAML `FLOAT`.
    #[serde(rename = "FLOAT")]
    Float,
    /// YAML `INT`.
    #[serde(rename = "INT")]
    Int,
    /// YAML `BOOL`.
    #[serde(rename = "BOOL")]
    Bool,
}

/// Why [`columns_for`] could not map a cell.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InferError {
    /// JSON `null` with no declared type.
    #[error("unmapped column {column}")]
    Unmapped {
        /// Column that could not be typed.
        column: String,
    },
}

const BIGINT_COLUMN_NAMES: &[&str] = &[
    "started_at",
    "completed_at",
    "created_at",
    "updated_at",
    "expired_at",
    "window_size",
    "window_step",
];

const INTEGER_MAX: u64 = 2_147_483_647;

/// RisingWave columns for one [`DataPoint`] row, walking [`DataPoint::columns`].
///
/// Declared types are not applied first: a cell named `timestamp` /
/// `s_time` / `e_time` is [`ColumnType::Timestamptz`] even when declared
/// [`FieldType::Int`]. A cell named `ts` does not use that heuristic.
///
/// # Errors
///
/// Returns [`InferError::Unmapped`] when a JSON `null` has no declared type.
pub fn columns_for(
    point: &DataPoint<'_>,
    declared: &BTreeMap<String, FieldType>,
) -> Result<Vec<Column>, InferError> {
    point
        .columns()
        .map(|(name, value)| {
            let ty = infer_json(name, value, declared)?;
            Ok(Column::new(ColumnName::new(name), ty))
        })
        .collect()
}

fn infer_json(
    name: &str,
    value: &Value,
    declared: &BTreeMap<String, FieldType>,
) -> Result<ColumnType, InferError> {
    // Name heuristic before declared type.
    if matches!(name, "timestamp" | "s_time" | "e_time") {
        return Ok(ColumnType::Timestamptz);
    }

    let declared = declared.get(name).copied();
    if value.is_null() {
        let Some(ft) = declared else {
            return Err(InferError::Unmapped {
                column: name.to_owned(),
            });
        };
        return Ok(sql_for_target(name, ft, None));
    }

    let target = declared.unwrap_or_else(|| target_from_json(value));
    Ok(sql_for_target(name, target, Some(value)))
}

fn target_from_json(value: &Value) -> FieldType {
    match value {
        Value::Bool(_) => FieldType::Bool,
        Value::Number(n) if is_non_integral_float(n) => FieldType::Float,
        Value::Number(_) => FieldType::Int,
        Value::String(_) | Value::Array(_) | Value::Object(_) | Value::Null => FieldType::Str,
    }
}

fn sql_for_target(name: &str, target: FieldType, value: Option<&Value>) -> ColumnType {
    match target {
        FieldType::Str => ColumnType::Text,
        FieldType::Float => ColumnType::DoublePrecision,
        FieldType::Bool => ColumnType::Boolean,
        FieldType::Int => integer_width(name, value),
    }
}

fn integer_width(name: &str, value: Option<&Value>) -> ColumnType {
    if BIGINT_COLUMN_NAMES.contains(&name) {
        return ColumnType::BigInt;
    }
    if let Some(abs) = value.and_then(integral_abs)
        && abs > INTEGER_MAX
    {
        return ColumnType::BigInt;
    }
    ColumnType::Integer
}

fn is_non_integral_float(n: &serde_json::Number) -> bool {
    n.as_f64().is_some() && n.as_i64().is_none() && n.as_u64().is_none()
}

fn integral_abs(value: &Value) -> Option<u64> {
    match value {
        Value::Number(n) => n.as_i64().map(|i| i.unsigned_abs()).or_else(|| n.as_u64()),
        _ => None,
    }
}

#[cfg(test)]
#[path = "infer_tests.rs"]
mod tests;
