// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::event::Event;
use serde_json::{Map, json};

fn event_with(tags: Map<String, Value>, value: Value) -> Event {
    Event {
        event_id: "temp".into(),
        value,
        tags,
        header: Map::new(),
        key: None,
        result: String::new(),
    }
}

fn event_named(event_id: &str, tags: Map<String, Value>, value: Value) -> Event {
    Event {
        event_id: event_id.into(),
        value,
        tags,
        header: Map::new(),
        key: None,
        result: String::new(),
    }
}

fn column_ty(event: &Event, declared: &BTreeMap<String, FieldType>, name: &str) -> ColumnType {
    let point = DataPoint::from_event(event);
    columns_for(&point, declared)
        .expect("infer")
        .into_iter()
        .find(|c| c.name.as_str() == name)
        .unwrap_or_else(|| panic!("missing column {name}"))
        .ty
}

#[test]
fn json_tag_named_ts_is_not_timestamptz() {
    let mut tags = Map::new();
    tags.insert("ts".into(), json!("not-a-time"));
    let event = event_with(tags, json!(1));
    assert_eq!(column_ty(&event, &BTreeMap::new(), "ts"), ColumnType::Text);
}

#[test]
fn json_tag_named_ts_with_declared_int_is_integer() {
    let mut tags = Map::new();
    tags.insert("ts".into(), json!(1));
    let event = event_with(tags, json!(1));
    let mut declared = BTreeMap::new();
    declared.insert("ts".into(), FieldType::Int);
    assert_eq!(column_ty(&event, &declared, "ts"), ColumnType::Integer);
}

#[test]
fn timestamp_declared_integer_is_timestamptz() {
    let mut tags = Map::new();
    tags.insert("timestamp".into(), json!(1));
    let event = event_with(tags, json!(1));
    let mut declared = BTreeMap::new();
    declared.insert("timestamp".into(), FieldType::Int);
    assert_eq!(
        column_ty(&event, &declared, "timestamp"),
        ColumnType::Timestamptz
    );
}

#[test]
fn s_time_is_timestamptz_before_declared_type() {
    let mut tags = Map::new();
    tags.insert("s_time".into(), json!(1));
    let event = event_with(tags, json!(1));
    let mut declared = BTreeMap::new();
    declared.insert("s_time".into(), FieldType::Int);
    assert_eq!(
        column_ty(&event, &declared, "s_time"),
        ColumnType::Timestamptz
    );
}

#[test]
fn e_time_is_timestamptz_before_declared_type() {
    let mut tags = Map::new();
    tags.insert("e_time".into(), json!(1));
    let event = event_with(tags, json!(1));
    let mut declared = BTreeMap::new();
    declared.insert("e_time".into(), FieldType::Int);
    assert_eq!(
        column_ty(&event, &declared, "e_time"),
        ColumnType::Timestamptz
    );
}

#[test]
fn declared_str_float_int_bool_set_target_types() {
    let mut tags = Map::new();
    tags.insert("machine".into(), json!("m1"));
    tags.insert("count".into(), json!(3));
    tags.insert("ok".into(), json!(true));
    let event = event_with(tags, json!(1.5));
    let mut declared = BTreeMap::new();
    declared.insert("machine".into(), FieldType::Str);
    declared.insert("temp".into(), FieldType::Float);
    declared.insert("count".into(), FieldType::Int);
    declared.insert("ok".into(), FieldType::Bool);
    assert_eq!(column_ty(&event, &declared, "machine"), ColumnType::Text);
    assert_eq!(
        column_ty(&event, &declared, "temp"),
        ColumnType::DoublePrecision
    );
    assert_eq!(column_ty(&event, &declared, "count"), ColumnType::Integer);
    assert_eq!(column_ty(&event, &declared, "ok"), ColumnType::Boolean);
}

#[test]
fn undeclared_json_maps_by_value() {
    let mut tags = Map::new();
    tags.insert("machine".into(), json!("m1"));
    tags.insert("count".into(), json!(3));
    tags.insert("ok".into(), json!(true));
    tags.insert("ratio".into(), json!(1.5));
    let event = event_with(tags, json!(1));
    let empty = BTreeMap::new();
    assert_eq!(column_ty(&event, &empty, "machine"), ColumnType::Text);
    assert_eq!(column_ty(&event, &empty, "count"), ColumnType::Integer);
    assert_eq!(column_ty(&event, &empty, "ok"), ColumnType::Boolean);
    assert_eq!(
        column_ty(&event, &empty, "ratio"),
        ColumnType::DoublePrecision
    );
    assert_eq!(column_ty(&event, &empty, "temp"), ColumnType::Integer);
}

#[test]
fn array_and_object_map_to_text() {
    let mut tags = Map::new();
    tags.insert("arr".into(), json!([1, 2]));
    tags.insert("obj".into(), json!({"a": 1}));
    let event = event_with(tags, json!(1));
    let empty = BTreeMap::new();
    assert_eq!(column_ty(&event, &empty, "arr"), ColumnType::Text);
    assert_eq!(column_ty(&event, &empty, "obj"), ColumnType::Text);
}

#[test]
fn bigint_column_name_with_int_target_is_bigint() {
    let mut tags = Map::new();
    tags.insert("created_at".into(), json!(1));
    let event = event_with(tags, json!(1));
    let mut declared = BTreeMap::new();
    declared.insert("created_at".into(), FieldType::Int);
    assert_eq!(
        column_ty(&event, &declared, "created_at"),
        ColumnType::BigInt
    );
}

#[test]
fn bigint_name_does_not_override_declared_str() {
    let mut tags = Map::new();
    tags.insert("created_at".into(), json!("epoch"));
    let event = event_with(tags, json!(1));
    let mut declared = BTreeMap::new();
    declared.insert("created_at".into(), FieldType::Str);
    assert_eq!(column_ty(&event, &declared, "created_at"), ColumnType::Text);
}

#[test]
fn integral_magnitude_above_integer_max_is_bigint() {
    let mut tags = Map::new();
    tags.insert("count".into(), json!(2_147_483_648_i64));
    let event = event_with(tags, json!(1));
    let mut declared = BTreeMap::new();
    declared.insert("count".into(), FieldType::Int);
    assert_eq!(column_ty(&event, &declared, "count"), ColumnType::BigInt);
}

#[test]
fn integer_max_stays_integer() {
    let mut tags = Map::new();
    tags.insert("count".into(), json!(2_147_483_647_i64));
    let event = event_with(tags, json!(1));
    let mut declared = BTreeMap::new();
    declared.insert("count".into(), FieldType::Int);
    assert_eq!(column_ty(&event, &declared, "count"), ColumnType::Integer);
}

#[test]
fn negative_magnitude_above_integer_max_is_bigint() {
    let mut tags = Map::new();
    tags.insert("count".into(), json!(-2_147_483_648_i64));
    let event = event_with(tags, json!(1));
    let mut declared = BTreeMap::new();
    declared.insert("count".into(), FieldType::Int);
    assert_eq!(column_ty(&event, &declared, "count"), ColumnType::BigInt);
}

#[test]
fn null_measurement_with_declared_type_succeeds() {
    let event = event_with(Map::new(), Value::Null);
    let mut declared = BTreeMap::new();
    declared.insert("temp".into(), FieldType::Float);
    assert_eq!(
        column_ty(&event, &declared, "temp"),
        ColumnType::DoublePrecision
    );
}

#[test]
fn null_measurement_with_declared_int_on_bigint_name_is_bigint() {
    let event = event_named("created_at", Map::new(), Value::Null);
    let mut declared = BTreeMap::new();
    declared.insert("created_at".into(), FieldType::Int);
    assert_eq!(
        column_ty(&event, &declared, "created_at"),
        ColumnType::BigInt
    );
}

#[test]
fn null_measurement_without_declared_type_is_unmapped() {
    let event = event_with(Map::new(), Value::Null);
    let point = DataPoint::from_event(&event);
    let err = columns_for(&point, &BTreeMap::new()).expect_err("null");
    assert!(matches!(err, InferError::Unmapped { column } if column == "temp"));
}

#[test]
fn timestamp_name_heuristic_applies_to_null_json() {
    let event = event_named("timestamp", Map::new(), Value::Null);
    assert_eq!(
        column_ty(&event, &BTreeMap::new(), "timestamp"),
        ColumnType::Timestamptz
    );
}
