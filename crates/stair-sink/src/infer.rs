// SPDX-License-Identifier: Apache-2.0
//! JSON cell → [`stair_bridge::Value`] and group-wide [`LogicalType`] inference.

use serde_json::Value as Json;
use stair_bridge::{LogicalType, Value};

/// Infer one [`LogicalType`] from the first non-null cell in `cells`.
///
/// Bool → Boolean, integral number → BigInt, finite fractional number →
/// DoublePrecision, everything else → Varchar. All-null → Varchar.
/// Neither [`LogicalType::Timestamp`] nor [`LogicalType::Timestamptz`] is
/// produced: a row has no time.
pub(crate) fn infer_column_type<'a, I>(cells: I) -> LogicalType
where
    I: IntoIterator<Item = Option<&'a Json>>,
{
    for cell in cells.into_iter().flatten() {
        match cell {
            Json::Null => continue,
            Json::Number(n) if !number_is_finite(n) => continue,
            value => return infer_from_json(value),
        }
    }
    LogicalType::Varchar
}

fn infer_from_json(value: &Json) -> LogicalType {
    match value {
        Json::Bool(_) => LogicalType::Boolean,
        Json::Number(n) if n.is_i64() || n.is_u64() => LogicalType::BigInt,
        Json::Number(n) if number_is_finite(n) => LogicalType::DoublePrecision,
        Json::Null | Json::Number(_) => LogicalType::Varchar,
        Json::String(_) | Json::Array(_) | Json::Object(_) => LogicalType::Varchar,
    }
}

fn number_is_finite(n: &serde_json::Number) -> bool {
    n.as_f64().is_some_and(f64::is_finite)
}

/// Convert a cell to a bridge [`Value`]. Absent/null cells are [`Value::Null`].
pub(crate) fn cell_to_value(cell: Option<&Json>) -> Value {
    cell.map_or(Value::Null, json_to_value)
}

pub(crate) fn json_to_value(value: &Json) -> Value {
    match value {
        Json::Null => Value::Null,
        Json::String(s) => Value::Text(s.clone()),
        Json::Bool(b) => Value::Bool(*b),
        Json::Number(n) => number_to_value(n),
        Json::Array(_) | Json::Object(_) => {
            let text = serde_json::to_string(value).expect("serde_json::Value always serializes");
            Value::Text(text)
        }
    }
}

fn number_to_value(n: &serde_json::Number) -> Value {
    if let Some(i) = n.as_i64() {
        return Value::BigInt(i);
    }
    if let Some(u) = n.as_u64() {
        return i64::try_from(u).map_or_else(|_| Value::Text(n.to_string()), Value::BigInt);
    }
    match n.as_f64() {
        Some(f) if f.is_finite() => Value::Float(f),
        Some(_) | None => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, json};
    use stair_stream::Event;

    fn event(event_id: &str, value: Json, tags: &[(&str, Json)]) -> Event {
        let mut map = Map::new();
        for (k, v) in tags {
            map.insert((*k).to_owned(), v.clone());
        }
        Event {
            event_id: event_id.into(),
            value,
            tags: map,
            header: Map::new(),
            key: None,
            result: "RAW EVENT".into(),
        }
    }

    fn cells_named<'a>(
        points: &'a [stair_stream::DataPoint<'a>],
        column: &'a str,
    ) -> Vec<Option<&'a Json>> {
        points
            .iter()
            .map(|dp| dp.columns().find(|(n, _)| *n == column).map(|(_, c)| c))
            .collect()
    }

    #[test]
    fn first_non_null_bool_infers_boolean() {
        let a = event("orders", Json::Null, &[("flag", Json::Null)]);
        let b = event("orders", Json::Null, &[("flag", json!(true))]);
        let pa = stair_stream::DataPoint::from_event(&a);
        let pb = stair_stream::DataPoint::from_event(&b);
        let points = [pa, pb];
        assert_eq!(
            infer_column_type(cells_named(&points, "flag")),
            LogicalType::Boolean
        );
    }

    #[test]
    fn first_non_null_integral_infers_bigint() {
        let e = event("orders", json!(42), &[]);
        let dp = stair_stream::DataPoint::from_event(&e);
        let points = [dp];
        assert_eq!(
            infer_column_type(cells_named(&points, "orders")),
            LogicalType::BigInt
        );
    }

    #[test]
    fn first_non_null_fractional_infers_double_precision() {
        let e = event("orders", json!(1.5), &[]);
        let dp = stair_stream::DataPoint::from_event(&e);
        let points = [dp];
        assert_eq!(
            infer_column_type(cells_named(&points, "orders")),
            LogicalType::DoublePrecision
        );
    }

    #[test]
    fn all_null_column_infers_varchar() {
        let e = event("orders", Json::Null, &[]);
        let dp = stair_stream::DataPoint::from_event(&e);
        let points = [dp];
        assert_eq!(
            infer_column_type(cells_named(&points, "orders")),
            LogicalType::Varchar
        );
    }

    #[test]
    fn string_array_and_object_infer_varchar() {
        assert_eq!(infer_from_json(&json!("x")), LogicalType::Varchar);
        assert_eq!(infer_from_json(&json!([1, 2])), LogicalType::Varchar);
        assert_eq!(infer_from_json(&json!({"a": 1})), LogicalType::Varchar);
    }

    #[test]
    fn json_null_converts_to_value_null() {
        assert_eq!(json_to_value(&Json::Null), Value::Null);
    }

    #[test]
    fn nan_json_macro_is_null_so_writes_as_null() {
        let v = json!(f64::NAN);
        match &v {
            Json::Null => assert_eq!(json_to_value(&v), Value::Null),
            other => assert_eq!(json_to_value(other), Value::Null),
        }
        let inf = json!(f64::INFINITY);
        match &inf {
            Json::Null => assert_eq!(json_to_value(&inf), Value::Null),
            other => assert_eq!(json_to_value(other), Value::Null),
        }
    }

    #[test]
    fn array_and_object_convert_to_json_text() {
        assert_eq!(json_to_value(&json!([1, 2])), Value::Text("[1,2]".into()));
        assert_eq!(
            json_to_value(&json!({"a": 1})),
            Value::Text("{\"a\":1}".into())
        );
    }

    #[test]
    fn integral_and_fractional_numbers_convert() {
        assert_eq!(json_to_value(&json!(7)), Value::BigInt(7));
        assert_eq!(json_to_value(&json!(1.25)), Value::Float(1.25));
        assert_eq!(json_to_value(&json!(true)), Value::Bool(true));
        assert_eq!(json_to_value(&json!("hi")), Value::Text("hi".into()));
    }
}
