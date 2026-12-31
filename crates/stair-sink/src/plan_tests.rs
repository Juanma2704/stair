// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;

use serde_json::{Map, json};
use stair_bridge::{
    ColumnName, LogicalColumn, LogicalType, ObjectName, StoredPayload, StoredPosition, Value,
    stored_position,
};

use super::*;
use crate::bind::{Binding, OnTombstone};

fn offset_of(position: &StoredPosition) -> i64 {
    i64::from_be_bytes(
        position
            .ordinal
            .as_slice()
            .try_into()
            .expect("8-byte ordinal"),
    )
}

fn event(event_id: &str, value: serde_json::Value, tags: &[(&str, serde_json::Value)]) -> Event {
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

fn upsert_cell(ops: &stair_bridge::TableOps, index: usize, column: usize) -> Value {
    match &ops.ops[index].op {
        stair_bridge::Op::Upsert(row) => row[column].clone(),
        stair_bridge::Op::Delete(_) => panic!("expected upsert"),
    }
}

fn col_names(schema: &TableSchema) -> Vec<&str> {
    schema.columns.iter().map(|c| c.name.as_str()).collect()
}

fn ty(schema: &TableSchema, name: &str) -> LogicalType {
    schema
        .columns
        .iter()
        .find(|c| c.name.as_str() == name)
        .expect("column")
        .ty
}

#[test]
fn groups_by_datapoint_name_preserving_first_seen_table_order() {
    let events = [
        event("items", json!(1), &[]),
        event("orders", json!(2), &[]),
        event("items", json!(3), &[]),
    ];
    let plan = plan_events(&events, &KeySpec::None);
    assert!(plan.errors.is_empty());
    let names: Vec<_> = plan.writes.iter().map(|w| w.table.as_str()).collect();
    assert_eq!(names, vec!["items", "orders"]);
    assert_eq!(plan.writes[0].rows.len(), 2);
    assert_eq!(plan.writes[1].rows.len(), 1);
}

#[test]
fn column_union_is_first_seen_order() {
    let events = [
        event("orders", json!(1), &[("b", json!(1))]),
        event("orders", json!(2), &[("a", json!(2))]),
    ];
    let plan = plan_events(&events, &KeySpec::None);
    assert_eq!(col_names(&plan.writes[0].schema), vec!["orders", "b", "a"]);
}

#[test]
fn first_non_null_across_group_types_the_column() {
    let events = [
        event("orders", json!(1), &[("amount", serde_json::Value::Null)]),
        event("orders", json!(2), &[("amount", json!(1.5))]),
    ];
    let plan = plan_events(&events, &KeySpec::None);
    let schema = &plan.writes[0].schema;
    assert_eq!(ty(schema, "amount"), LogicalType::DoublePrecision);
    assert_eq!(ty(schema, "orders"), LogicalType::BigInt);
}

#[test]
fn all_null_column_is_varchar() {
    let events = [event("orders", serde_json::Value::Null, &[])];
    let plan = plan_events(&events, &KeySpec::None);
    assert_eq!(ty(&plan.writes[0].schema, "orders"), LogicalType::Varchar);
}

#[test]
fn row_without_a_ts_column_writes_no_time_and_no_1970() {
    let events = [event("orders", json!(1), &[])];
    let plan = plan_events(&events, &KeySpec::None);
    let schema = &plan.writes[0].schema;
    assert_eq!(col_names(schema), vec!["orders"]);
    assert_eq!(plan.writes[0].rows[0], vec![Value::BigInt(1)]);
    assert!(!format!("{:?}", plan.writes[0].rows).contains("1970"));
}

#[test]
fn missing_cell_materialises_as_null() {
    let events = [
        event("orders", json!(1), &[("b", json!(1))]),
        event("orders", json!(2), &[("a", json!(2))]),
    ];
    let plan = plan_events(&events, &KeySpec::None);
    let cols = col_names(&plan.writes[0].schema);
    let idx_a = cols.iter().position(|n| *n == "a").unwrap();
    let idx_b = cols.iter().position(|n| *n == "b").unwrap();
    assert_eq!(plan.writes[0].rows[0][idx_a], Value::Null);
    assert_eq!(plan.writes[0].rows[1][idx_b], Value::Null);
    assert_eq!(plan.writes[0].rows[0][idx_b], Value::BigInt(1));
    assert_eq!(plan.writes[0].rows[1][idx_a], Value::BigInt(2));
}

#[test]
fn json_null_tag_is_skipped_then_missing_cell_is_null() {
    let events = [event(
        "orders",
        json!(1),
        &[("note", serde_json::Value::Null)],
    )];
    let plan = plan_events(&events, &KeySpec::None);
    assert!(!col_names(&plan.writes[0].schema).contains(&"note"));
}

#[test]
fn nan_json_macro_writes_as_null() {
    let events = [event("orders", json!(f64::NAN), &[])];
    let plan = plan_events(&events, &KeySpec::None);
    let cols = col_names(&plan.writes[0].schema);
    let idx = cols.iter().position(|n| *n == "orders").unwrap();
    assert_eq!(plan.writes[0].rows[0][idx], Value::Null);
}

#[test]
fn array_and_object_materialise_as_json_text() {
    let events = [event("orders", json!({"n": 1}), &[("ids", json!([1, 2]))])];
    let plan = plan_events(&events, &KeySpec::None);
    let cols = col_names(&plan.writes[0].schema);
    let meas = cols.iter().position(|n| *n == "orders").unwrap();
    let ids = cols.iter().position(|n| *n == "ids").unwrap();
    assert_eq!(
        plan.writes[0].rows[0][meas],
        Value::Text("{\"n\":1}".into())
    );
    assert_eq!(plan.writes[0].rows[0][ids], Value::Text("[1,2]".into()));
    assert_eq!(ty(&plan.writes[0].schema, "orders"), LogicalType::Varchar);
    assert_eq!(ty(&plan.writes[0].schema, "ids"), LogicalType::Varchar);
}

#[test]
fn invalid_table_is_plan_error_other_tables_still_planned() {
    let events = [
        event("stream1.piece", json!(1), &[]),
        event("orders", json!(2), &[]),
    ];
    let plan = plan_events(&events, &KeySpec::None);
    assert_eq!(
        plan.errors,
        vec![PlanError::InvalidTableName {
            table: "stream1.piece".into(),
        }]
    );
    assert_eq!(plan.writes.len(), 1);
    assert_eq!(plan.writes[0].table.as_str(), "orders");
    let joined = plan.errors[0].to_string();
    assert!(!joined.contains("2"));
}

#[test]
fn invalid_column_is_plan_error_other_tables_still_planned() {
    let events = [
        event("orders", json!(1), &[("foo-bar", json!(1))]),
        event("items", json!(2), &[]),
    ];
    let plan = plan_events(&events, &KeySpec::None);
    assert_eq!(
        plan.errors,
        vec![PlanError::InvalidColumnName {
            table: "orders".into(),
            column: "foo-bar".into(),
        }]
    );
    assert_eq!(plan.writes.len(), 1);
    assert_eq!(plan.writes[0].table.as_str(), "items");
}

#[test]
fn invalid_key_column_does_not_narrow_and_other_tables_still_planned() {
    let events = [
        event("orders", json!(1), &[]),
        event("items", json!(2), &[("id", json!(9))]),
    ];
    let keys = KeySpec::Columns(vec![ColumnName::new("id")]);
    let plan = plan_events(&events, &keys);
    assert_eq!(
        plan.errors,
        vec![PlanError::InvalidKeyColumn {
            table: "orders".into(),
            column: "id".into(),
        }]
    );
    assert_eq!(plan.writes.len(), 1);
    assert_eq!(plan.writes[0].table.as_str(), "items");
    assert_eq!(
        plan.writes[0].schema.key,
        UpsertKey::Columns(vec![ColumnName::new("id")])
    );
}

#[test]
fn key_spec_none_is_append_only_with_no_time_column() {
    let events = [event(
        "orders",
        json!(1),
        &[("machine_id", json!("m1")), ("org_id", json!("acme"))],
    )];
    let plan = plan_events(&events, &KeySpec::None);
    assert_eq!(plan.writes[0].schema.key, UpsertKey::None);
    assert!(!col_names(&plan.writes[0].schema).contains(&"ts"));
}

#[test]
fn tag_named_ts_is_an_ordinary_tag_cell() {
    let events = [event("orders", json!(1), &[("ts", json!("not-a-ts"))])];
    let plan = plan_events(&events, &KeySpec::None);
    let cols = col_names(&plan.writes[0].schema);
    let at = cols.iter().position(|n| *n == "ts").unwrap();
    assert_eq!(ty(&plan.writes[0].schema, "ts"), LogicalType::Varchar);
    assert_eq!(plan.writes[0].rows[0][at], Value::Text("not-a-ts".into()));
}

#[test]
fn plan_error_display_is_names_only() {
    let err = PlanError::InvalidColumnName {
        table: "orders".into(),
        column: "foo-bar".into(),
    };
    let text = err.to_string();
    assert!(text.starts_with("invalid"));
    assert!(text.contains("orders"));
    assert!(text.contains("foo-bar"));
    assert!(!text.contains("payload"));
}

fn record(offset: i64, intent: Intent) -> Record {
    Record {
        at: stair_bridge::Position {
            partition: 0,
            at: stored_position(b"cluster\0topic", offset),
        },
        timestamp_ms: 7,
        key: None,
        value: Some(stair_bridge::StoredPayload::Int(1)),
        intent,
    }
}

fn row(offset: i64, table: &str, tags: &[(&str, serde_json::Value)]) -> Record {
    record(
        offset,
        Intent::Row {
            event: Box::new(event(table, json!(1), tags)),
        },
    )
}

fn bindings() -> Bindings {
    Bindings::new([
        (
            ObjectName::new("orders"),
            Binding {
                key: Key::Columns(vec![ColumnName::new("id")]),
                on_tombstone: OnTombstone::DeadLetter,
            },
        ),
        (
            ObjectName::new("events"),
            Binding {
                key: Key::RecordId,
                on_tombstone: OnTombstone::DeadLetter,
            },
        ),
    ])
}

fn plan(records: Vec<Record>, bindings: &Bindings) -> Work {
    plan_records(records, bindings, &BTreeMap::new())
}

#[test]
fn plan_records_keys_each_table_from_its_binding() {
    let work = plan(
        vec![
            row(1, "orders", &[("id", json!(1))]),
            row(2, "events", &[("_record_id", json!("a"))]),
            row(3, "orders", &[("id", json!(2))]),
        ],
        &bindings(),
    );
    assert!(work.parked.is_empty());
    assert_eq!(work.tables.len(), 2);
    assert_eq!(work.tables[0].table.as_str(), "orders");
    assert_eq!(work.tables[0].mode, stair_bridge::ApplyMode::Upsert);
    assert_eq!(work.tables[0].key, vec![ColumnName::new("id")]);
    assert_eq!(work.tables[0].ops.len(), 2);
    assert_eq!(offset_of(&work.tables[0].ops[0].at.at), 1);
    assert_eq!(work.tables[0].ops[0].timestamp_ms, 7);
    assert!(work.tables[0].ops[0].key.is_none());
    assert!(work.tables[0].ops[0].value.is_some());
    assert_eq!(work.tables[1].mode, stair_bridge::ApplyMode::DoNothing);
    assert_eq!(work.tables[1].key, vec![ColumnName::new("_record_id")]);
}

#[test]
fn plan_records_parks_every_rejection_with_its_position() {
    use stair_bridge::Reason;
    let work = plan(
        vec![
            row(1, "nobinding", &[("id", json!(1))]),
            row(2, "orders", &[("other", json!(1))]),
            row(3, "orders", &[("id", json!(null))]),
            row(4, "bad name", &[]),
            record(
                5,
                Intent::Bad {
                    reason: Reason::BadEncoding,
                },
            ),
            row(6, "orders", &[("id", json!(9))]),
            record(
                7,
                Intent::Bad {
                    reason: Reason::RowShape,
                },
            ),
        ],
        &bindings(),
    );
    let parked: Vec<_> = work
        .parked
        .iter()
        .map(|p| (offset_of(&p.at.at), p.reason))
        .collect();
    assert_eq!(
        parked,
        vec![
            (1, Reason::UnboundTable),
            (2, Reason::MissingRequiredField),
            (3, Reason::NullKey),
            (4, Reason::InvalidIdentifier),
            (5, Reason::BadEncoding),
            (7, Reason::RowShape),
        ]
    );
    assert!(work.parked.iter().all(|p| p.value.is_some()));
    assert_eq!(work.tables.len(), 1);
    assert_eq!(work.tables[0].ops.len(), 1);
}

#[test]
fn plan_records_fills_an_absent_optional_column_with_null() {
    let work = plan(
        vec![
            row(1, "orders", &[("id", json!(1)), ("note", json!("a"))]),
            row(2, "orders", &[("id", json!(2)), ("note", json!(null))]),
            row(3, "orders", &[("id", json!(3))]),
        ],
        &bindings(),
    );
    assert!(work.parked.is_empty());
    let note = work.tables[0]
        .columns
        .iter()
        .position(|column| column.name.as_str() == "note")
        .expect("note");
    assert_eq!(
        upsert_cell(&work.tables[0], 0, note),
        Value::Text("a".into())
    );
    assert_eq!(upsert_cell(&work.tables[0], 1, note), Value::Null);
    assert_eq!(upsert_cell(&work.tables[0], 2, note), Value::Null);
}

#[test]
fn plan_records_parks_a_short_row_as_row_shape() {
    use stair_bridge::Reason;
    assert!(super::is_row_width_mismatch(1, 2));
    assert!(!super::is_row_width_mismatch(2, 2));
    assert!(super::is_row_width_mismatch(3, 2));
    let work = plan(
        vec![record(
            4,
            Intent::Bad {
                reason: Reason::RowShape,
            },
        )],
        &bindings(),
    );
    assert!(work.tables.is_empty());
    assert_eq!(work.parked.len(), 1);
    assert_eq!(work.parked[0].reason, Reason::RowShape);
    assert_eq!(offset_of(&work.parked[0].at.at), 4);
}

fn tombstone(offset: i64, key: Option<StoredPayload>) -> Record {
    Record {
        at: stair_bridge::Position {
            partition: 0,
            at: stored_position(b"cluster\0topic", offset),
        },
        timestamp_ms: 7,
        key,
        value: None,
        intent: Intent::Tombstone,
    }
}

fn delete_binding(
    table: &str,
    columns: &[&str],
    on_tombstone: OnTombstone,
) -> (ObjectName, Binding) {
    (
        ObjectName::new(table),
        Binding {
            key: Key::Columns(columns.iter().copied().map(ColumnName::new).collect()),
            on_tombstone,
        },
    )
}

fn id_columns() -> BTreeMap<ObjectName, Vec<LogicalColumn>> {
    BTreeMap::from([(
        ObjectName::new("orders"),
        vec![LogicalColumn::new(
            ColumnName::new("id"),
            LogicalType::BigInt,
        )],
    )])
}

fn delete_values(work: &Work) -> Vec<Value> {
    match &work.tables[0].ops[0].op {
        stair_bridge::Op::Delete(key) => key.clone(),
        stair_bridge::Op::Upsert(_) => panic!("expected delete"),
    }
}

#[test]
fn tombstone_delete_when_one_target_has_columns() {
    let bindings = Bindings::new([
        delete_binding("orders", &["id"], OnTombstone::Delete),
        delete_binding("events", &["_record_id"], OnTombstone::DeadLetter),
    ]);
    assert_eq!(
        bindings.delete_target().map(ObjectName::as_str),
        Some("orders")
    );
    let work = plan_records(
        vec![tombstone(2, Some(StoredPayload::Int(12)))],
        &bindings,
        &id_columns(),
    );
    assert!(work.parked.is_empty());
    assert_eq!(work.tables.len(), 1);
    assert_eq!(work.tables[0].table.as_str(), "orders");
    assert_eq!(delete_values(&work), vec![Value::Int(12)]);
    assert_eq!(offset_of(&work.tables[0].ops[0].at.at), 2);
    assert_eq!(work.tables[0].ops[0].timestamp_ms, 7);
    assert!(matches!(
        work.tables[0].ops[0].key,
        Some(StoredPayload::Int(12))
    ));
    assert!(work.tables[0].ops[0].value.is_none());
}

#[test]
fn tombstone_parks_without_one_delete_target_or_columns() {
    use stair_bridge::Reason;
    let none = Bindings::new([delete_binding("orders", &["id"], OnTombstone::DeadLetter)]);
    assert!(none.delete_target().is_none());
    let parked = plan_records(
        vec![tombstone(4, Some(StoredPayload::Int(12)))],
        &none,
        &id_columns(),
    );
    assert!(parked.tables.is_empty());
    assert_eq!(parked.parked[0].reason, Reason::TombstoneNotDelete);
    assert_eq!(offset_of(&parked.parked[0].at.at), 4);

    let two = Bindings::new([
        delete_binding("orders", &["id"], OnTombstone::Delete),
        delete_binding("events", &["id"], OnTombstone::Delete),
    ]);
    assert!(two.delete_target().is_none());
    let both = plan_records(
        vec![tombstone(5, Some(StoredPayload::Int(12)))],
        &two,
        &BTreeMap::new(),
    );
    assert!(both.tables.is_empty());
    assert_eq!(both.parked[0].reason, Reason::TombstoneNotDelete);

    let known = Bindings::new([delete_binding("orders", &["id"], OnTombstone::Delete)]);
    let missing = plan_records(
        vec![tombstone(6, Some(StoredPayload::Int(12)))],
        &known,
        &BTreeMap::new(),
    );
    assert!(missing.tables.is_empty());
    assert_eq!(missing.parked[0].reason, Reason::TombstoneNotDelete);
    assert_eq!(
        missing.parked[0].table.as_ref().map(ObjectName::as_str),
        Some("orders")
    );
}

#[test]
fn tombstone_keeps_offset_order() {
    let bindings = Bindings::new([delete_binding("orders", &["id"], OnTombstone::Delete)]);
    let work = plan_records(
        vec![
            row(1, "orders", &[("id", json!(1))]),
            tombstone(2, Some(StoredPayload::Int(12))),
            row(3, "orders", &[("id", json!(3))]),
        ],
        &bindings,
        &id_columns(),
    );
    assert!(work.parked.is_empty());
    let offsets: Vec<_> = work.tables[0]
        .ops
        .iter()
        .map(|op| offset_of(&op.at.at))
        .collect();
    assert_eq!(offsets, vec![1, 2, 3]);
    assert!(matches!(
        work.tables[0].ops[1].op,
        stair_bridge::Op::Delete(ref key) if key == &vec![Value::Int(12)]
    ));
}

#[test]
fn tombstone_badkey_rejects_undecodable_keys() {
    use stair_bridge::Reason;
    let bindings = Bindings::new([delete_binding("orders", &["id"], OnTombstone::Delete)]);
    let cases = [
        StoredPayload::Bytes(b"12".to_vec()),
        StoredPayload::Str("abc".into()),
        StoredPayload::Double(1.5),
        StoredPayload::Json("\"abc\"".into()),
    ];
    for key in cases {
        let work = plan_records(vec![tombstone(8, Some(key))], &bindings, &id_columns());
        assert!(work.tables.is_empty());
        assert_eq!(work.parked.len(), 1);
        assert_eq!(work.parked[0].reason, Reason::BadKey);
        assert_eq!(offset_of(&work.parked[0].at.at), 8);
    }

    let pair = Bindings::new([delete_binding(
        "orders",
        &["id", "sku"],
        OnTombstone::Delete,
    )]);
    let columns = BTreeMap::from([(
        ObjectName::new("orders"),
        vec![
            LogicalColumn::new(ColumnName::new("id"), LogicalType::BigInt),
            LogicalColumn::new(ColumnName::new("sku"), LogicalType::Varchar),
        ],
    )]);
    let missing_field = plan_records(
        vec![tombstone(
            9,
            Some(StoredPayload::Json(r#"{"id":12}"#.into())),
        )],
        &pair,
        &columns,
    );
    assert!(missing_field.tables.is_empty());
    assert_eq!(missing_field.parked[0].reason, Reason::BadKey);
    assert_eq!(offset_of(&missing_field.parked[0].at.at), 9);

    let wrong_field = plan_records(
        vec![tombstone(
            10,
            Some(StoredPayload::Json(r#"{"id":"abc","sku":"a"}"#.into())),
        )],
        &pair,
        &columns,
    );
    assert!(wrong_field.tables.is_empty());
    assert_eq!(wrong_field.parked[0].reason, Reason::BadKey);
}

#[test]
fn tombstone_badkey_accepts_typed_baselines() {
    let int_col = Bindings::new([delete_binding("orders", &["id"], OnTombstone::Delete)]);
    let from_json = plan_records(
        vec![tombstone(1, Some(StoredPayload::Json("12".into())))],
        &int_col,
        &id_columns(),
    );
    assert_eq!(delete_values(&from_json), vec![Value::Int(12)]);

    let text = Bindings::new([delete_binding("orders", &["sku"], OnTombstone::Delete)]);
    let text_columns = BTreeMap::from([(
        ObjectName::new("orders"),
        vec![LogicalColumn::new(
            ColumnName::new("sku"),
            LogicalType::Varchar,
        )],
    )]);
    let from_str = plan_records(
        vec![tombstone(2, Some(StoredPayload::Str("abc".into())))],
        &text,
        &text_columns,
    );
    assert_eq!(delete_values(&from_str), vec![Value::Text("abc".into())]);

    let pair = Bindings::new([delete_binding(
        "orders",
        &["id", "sku"],
        OnTombstone::Delete,
    )]);
    let columns = BTreeMap::from([(
        ObjectName::new("orders"),
        vec![
            LogicalColumn::new(ColumnName::new("id"), LogicalType::BigInt),
            LogicalColumn::new(ColumnName::new("sku"), LogicalType::Varchar),
        ],
    )]);
    let from_object = plan_records(
        vec![tombstone(
            3,
            Some(StoredPayload::Json(r#"{"sku":"a","id":12}"#.into())),
        )],
        &pair,
        &columns,
    );
    assert_eq!(
        delete_values(&from_object),
        vec![Value::Int(12), Value::Text("a".into())]
    );
}
