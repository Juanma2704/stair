// SPDX-License-Identifier: Apache-2.0
//! Kafka key to typed delete values. No SQL cast.

use stair_bridge::{ColumnName, LogicalColumn, LogicalType, Reason, StoredPayload, Value};

/// Decode `key` into one [`Value`] per `key_cols`, in key order.
///
/// One column accepts `Str`, `Int`, or a JSON scalar. Several columns accept a
/// JSON object keyed by column name. Any other shape is [`Reason::BadKey`].
///
/// # Errors
///
/// [`Reason::BadKey`] when the payload, a field, or a type does not match.
pub fn decode_key(
    key: &StoredPayload,
    columns: &[LogicalColumn],
    key_cols: &[ColumnName],
) -> Result<Vec<Value>, Reason> {
    if key_cols.is_empty() {
        return Err(Reason::BadKey);
    }
    if key_cols.len() == 1 {
        return decode_one(key, columns, &key_cols[0]);
    }
    let StoredPayload::Json(text) = key else {
        return Err(Reason::BadKey);
    };
    decode_object(text, columns, key_cols)
}

fn decode_one(
    key: &StoredPayload,
    columns: &[LogicalColumn],
    key_col: &ColumnName,
) -> Result<Vec<Value>, Reason> {
    let Some(column) = columns.iter().find(|column| &column.name == key_col) else {
        return Err(Reason::BadKey);
    };
    let value = match key {
        StoredPayload::Str(text) => match column.ty {
            LogicalType::Varchar | LogicalType::Text => Value::Text(text.to_owned()),
            _ => return Err(Reason::BadKey),
        },
        StoredPayload::Int(n) => match column.ty {
            LogicalType::BigInt | LogicalType::Integer => Value::Int(*n),
            _ => return Err(Reason::BadKey),
        },
        StoredPayload::Json(text) => {
            let parsed: serde_json::Value =
                serde_json::from_str(text).map_err(|_| Reason::BadKey)?;
            scalar_value(&parsed, column.ty)?
        }
        StoredPayload::Bytes(_) | StoredPayload::Double(_) => return Err(Reason::BadKey),
    };
    Ok(vec![value])
}

fn decode_object(
    text: &str,
    columns: &[LogicalColumn],
    key_cols: &[ColumnName],
) -> Result<Vec<Value>, Reason> {
    let parsed: serde_json::Value = serde_json::from_str(text).map_err(|_| Reason::BadKey)?;
    let Some(object) = parsed.as_object() else {
        return Err(Reason::BadKey);
    };
    let mut values = Vec::with_capacity(key_cols.len());
    for key_col in key_cols {
        let Some(column) = columns.iter().find(|column| &column.name == key_col) else {
            return Err(Reason::BadKey);
        };
        let Some(field) = object.get(key_col.as_str()) else {
            return Err(Reason::BadKey);
        };
        values.push(scalar_value(field, column.ty)?);
    }
    Ok(values)
}

fn scalar_value(value: &serde_json::Value, ty: LogicalType) -> Result<Value, Reason> {
    if !value.is_boolean() && !value.is_number() && !value.is_string() {
        return Err(Reason::BadKey);
    }
    match ty {
        LogicalType::BigInt | LogicalType::Integer => int_value(value),
        LogicalType::Varchar | LogicalType::Text => match value.as_str() {
            Some(text) => Ok(Value::Text(text.to_owned())),
            None => Err(Reason::BadKey),
        },
        LogicalType::DoublePrecision => float_value(value),
        LogicalType::Boolean => match value.as_bool() {
            Some(flag) => Ok(Value::Bool(flag)),
            None => Err(Reason::BadKey),
        },
        LogicalType::Timestamp
        | LogicalType::Timestamptz
        | LogicalType::Bytea
        | LogicalType::Jsonb => Err(Reason::BadKey),
    }
}

fn int_value(value: &serde_json::Value) -> Result<Value, Reason> {
    let Some(n) = value.as_i64() else {
        return Err(Reason::BadKey);
    };
    Ok(i32::try_from(n).map_or(Value::BigInt(n), Value::Int))
}

fn float_value(value: &serde_json::Value) -> Result<Value, Reason> {
    match value.as_f64() {
        Some(n) if n.is_finite() => Ok(Value::Float(n)),
        _ => Err(Reason::BadKey),
    }
}
