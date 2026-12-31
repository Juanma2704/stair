// SPDX-License-Identifier: Apache-2.0
//! Byte-pinned Event / DataPoint fixtures (`PHASE2_P2.4C_STREAM.md` §14).

use serde_json::{Map, Value, json};
use stair_stream::{DataPoint, Event};

fn fixture_bytes(name: &str) -> Vec<u8> {
    let mut raw = std::fs::read(format!("tests/fixtures/{name}")).unwrap_or_else(|e| {
        panic!("read tests/fixtures/{name}: {e}");
    });
    while matches!(raw.last(), Some(b'\n' | b'\r')) {
        raw.pop();
    }
    raw
}

fn fixture_value(name: &str) -> Value {
    serde_json::from_slice(&fixture_bytes(name)).expect(name)
}

fn event(
    event_id: &str,
    value: Value,
    tags: Map<String, Value>,
    header: Map<String, Value>,
    key: Option<&str>,
) -> Event {
    Event {
        event_id: event_id.into(),
        value,
        tags,
        header,
        key: key.map(str::to_owned),
        result: "RAW EVENT".into(),
    }
}

#[test]
fn nested_tags_and_header_encode_matches_fixture() {
    let mut env = Map::new();
    env.insert("region".into(), json!("eu"));
    env.insert("zone".into(), json!("a"));
    let mut tags = Map::new();
    tags.insert("env".into(), Value::Object(env));
    let mut header = Map::new();
    header.insert("organization_id".into(), json!("acme"));
    header.insert("request_id".into(), json!("r1"));
    let e = event("reading", json!({"n": 1}), tags, header, Some("k1"));
    assert_eq!(
        serde_json::to_vec(&e).unwrap(),
        fixture_bytes("event_nested.json")
    );
}

#[test]
fn nested_round_trips_by_parsed_value() {
    let v = fixture_value("event_nested.json");
    let e = Event::from_msg(v.clone()).unwrap();
    let again: Value = serde_json::from_slice(&serde_json::to_vec(&e).unwrap()).unwrap();
    assert_eq!(again, v);
    assert_eq!(e.tags["env"]["region"], json!("eu"));
    assert_eq!(e.header["organization_id"], json!("acme"));
}

#[test]
fn null_value_encode_matches_fixture() {
    let e = event("reading", Value::Null, Map::new(), Map::new(), None);
    assert_eq!(
        serde_json::to_vec(&e).unwrap(),
        fixture_bytes("event_null_value.json")
    );
    let decoded = Event::from_msg(fixture_value("event_null_value.json")).unwrap();
    assert_eq!(decoded.value, Value::Null);
}

#[test]
fn unicode_tag_names_and_values_encode_matches_fixture() {
    let mut tags = Map::new();
    tags.insert("机器".into(), json!("α-1"));
    let e = event("温度", json!(1), tags, Map::new(), None);
    assert_eq!(
        serde_json::to_vec(&e).unwrap(),
        fixture_bytes("event_unicode.json")
    );
    let decoded = Event::from_msg(fixture_value("event_unicode.json")).unwrap();
    assert_eq!(decoded.event_id, "温度");
    assert_eq!(decoded.tags.get("机器"), Some(&json!("α-1")));
}

#[test]
fn unknown_top_level_keys_demote_and_explicit_tags_win() {
    let e = Event::from_msg(fixture_value("event_unknown_keys.json")).unwrap();
    assert_eq!(e.tags.get("extra"), Some(&json!("from-tags")));
    assert_eq!(e.tags.get("machine_id"), Some(&json!("m1")));
    assert_eq!(e.tags.get("nested_unknown"), Some(&json!({"a": 1})));
    assert_eq!(e.event_id, "reading");
}

#[test]
fn timestamp_key_decodes_to_a_tag_not_a_time() {
    let e = Event::from_msg(fixture_value("event_timestamp_key.json")).unwrap();
    assert_eq!(e.tags.get("timestamp"), Some(&json!(1_700_000_000)));
}

#[test]
fn no_key_encode_matches_fixture() {
    let e = event("reading", json!(1), Map::new(), Map::new(), None);
    assert_eq!(
        serde_json::to_vec(&e).unwrap(),
        fixture_bytes("event_no_key.json")
    );
    let decoded = Event::from_msg(fixture_value("event_no_key.json")).unwrap();
    assert_eq!(decoded.key, None);
}

#[test]
fn reserved_tag_value_replaces_value_on_the_wire() {
    let mut tags = Map::new();
    tags.insert("value".into(), json!(99));
    tags.insert("machine_id".into(), json!("m"));
    let e = event("reading", json!(1), tags, Map::new(), None);
    let bytes = serde_json::to_vec(&e).unwrap();
    assert_eq!(bytes, fixture_bytes("event_reserved_tag_value.json"));
    let parsed: Map<String, Value> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed.len(), 5);
    assert_eq!(parsed.get("value"), Some(&json!(99)));
}

#[test]
fn reserved_tag_header_and_tags_are_dropped() {
    let mut tags = Map::new();
    tags.insert("header".into(), json!("nope"));
    tags.insert("tags".into(), json!("nope"));
    tags.insert("machine_id".into(), json!("m"));
    let e = event("reading", json!(1), tags, Map::new(), None);
    let bytes = serde_json::to_vec(&e).unwrap();
    assert_eq!(bytes, fixture_bytes("event_reserved_tag_header.json"));
    let as_str = std::str::from_utf8(&bytes).unwrap();
    assert_eq!(as_str.matches("\"header\"").count(), 1);
    assert!(!as_str.contains("\"tags\""));
    assert!(!as_str.contains("nope"));
}

#[test]
fn datapoint_has_no_time_cell_and_matches_fixture() {
    let mut tags = Map::new();
    tags.insert("machine_id".into(), json!("m1"));
    let e = event("temperature", json!(1.5), tags, Map::new(), None);
    let point = DataPoint::from_event(&e);
    assert_eq!(
        serde_json::to_vec(&point).unwrap(),
        fixture_bytes("datapoint_whole_second.json")
    );
}
