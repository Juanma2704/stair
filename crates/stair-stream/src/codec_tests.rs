// SPDX-License-Identifier: Apache-2.0
use super::*;
use serde_json::json;

fn decode(v: Value) -> Event {
    Event::from_msg(v).expect("decode")
}

#[test]
fn not_an_object_errors() {
    assert_eq!(
        Event::from_msg(json!([])).unwrap_err(),
        DecodeError::NotAnObject
    );
    assert_eq!(
        Event::from_msg(json!("x")).unwrap_err(),
        DecodeError::NotAnObject
    );
    assert_eq!(
        Event::from_msg(json!(1)).unwrap_err(),
        DecodeError::NotAnObject
    );
}

#[test]
fn missing_event_id_and_value_error() {
    assert_eq!(
        Event::from_msg(json!({"value": 1})).unwrap_err(),
        DecodeError::MissingField { field: "event_id" }
    );
    assert_eq!(
        Event::from_msg(json!({"event_id": "t"})).unwrap_err(),
        DecodeError::MissingField { field: "value" }
    );
}

#[test]
fn empty_or_non_string_event_id_errors() {
    assert_eq!(
        Event::from_msg(json!({"event_id": "", "value": 1})).unwrap_err(),
        DecodeError::EmptyEventId
    );
    assert_eq!(
        Event::from_msg(json!({"event_id": 1, "value": 1})).unwrap_err(),
        DecodeError::WrongType {
            field: "event_id",
            expected: "string"
        }
    );
}

#[test]
fn value_null_is_accepted() {
    let e = decode(json!({"event_id": "t", "value": null}));
    assert_eq!(e.value, Value::Null);
}

#[test]
fn key_absent_or_null_is_none_non_string_errors() {
    let e = decode(json!({"event_id": "t", "value": 1}));
    assert_eq!(e.key, None);
    let e = decode(json!({"event_id": "t", "value": 1, "key": null}));
    assert_eq!(e.key, None);
    let e = decode(json!({"event_id": "t", "value": 1, "key": ""}));
    assert_eq!(e.key.as_deref(), Some(""));
    assert_eq!(
        Event::from_msg(json!({"event_id": "t", "value": 1, "key": 1})).unwrap_err(),
        DecodeError::WrongType {
            field: "key",
            expected: "string"
        }
    );
}

#[test]
fn result_missing_null_empty_becomes_raw_event() {
    for v in [
        json!({"event_id": "t", "value": 1}),
        json!({"event_id": "t", "value": 1, "result": null}),
        json!({"event_id": "t", "value": 1, "result": ""}),
    ] {
        assert_eq!(decode(v).result, RAW_EVENT);
    }
    let e = decode(json!({"event_id": "t", "value": 1, "result": "parsed"}));
    assert_eq!(e.result, "parsed");
    assert_eq!(
        Event::from_msg(json!({"event_id": "t", "value": 1, "result": 1})).unwrap_err(),
        DecodeError::WrongType {
            field: "result",
            expected: "string"
        }
    );
}

#[test]
fn non_object_tags_and_header_are_dropped() {
    let e = decode(json!({
        "event_id": "t",
        "value": 1,
        "tags": "nope",
        "header": ["x"]
    }));
    assert!(e.tags.is_empty());
    assert!(e.header.is_empty());
}

#[test]
fn unknown_keys_demote_explicit_tags_win() {
    let e = decode(json!({
        "event_id": "t",
        "value": 1,
        "extra": "from-top",
        "other": 2,
        "tags": {"extra": "from-tags", "machine_id": "m1"}
    }));
    assert_eq!(e.tags.get("extra"), Some(&json!("from-tags")));
    assert_eq!(e.tags.get("other"), Some(&json!(2)));
    assert_eq!(e.tags.get("machine_id"), Some(&json!("m1")));
    assert!(e.tags.get("event_id").is_none());
}

#[test]
fn timestamp_key_is_an_ordinary_tag_and_not_a_time() {
    let e = decode(json!({"event_id": "t", "value": 1, "timestamp": 1_700_000_000}));
    assert_eq!(e.tags.get("timestamp"), Some(&json!(1_700_000_000)));
    let encoded = serde_json::to_vec(&e).unwrap();
    assert_eq!(
        encoded,
        br#"{"event_id":"t","value":1,"result":"RAW EVENT","timestamp":1700000000,"header":{}}"#
    );
}

#[test]
fn encode_omits_key_when_none_emits_result_and_empty_header() {
    let e = Event {
        event_id: "t".into(),
        value: json!(1),
        tags: Map::new(),
        header: Map::new(),
        key: None,
        result: RAW_EVENT.into(),
    };
    let bytes = serde_json::to_vec(&e).unwrap();
    assert_eq!(
        bytes,
        br#"{"event_id":"t","value":1,"result":"RAW EVENT","header":{}}"#
    );
}

#[test]
fn encode_flattens_tags_and_nests_header() {
    let mut tags = Map::new();
    tags.insert("machine_id".into(), json!("m1"));
    let mut header = Map::new();
    header.insert("organization_id".into(), json!("acme"));
    let e = Event {
        event_id: "t".into(),
        value: json!(1),
        tags,
        header,
        key: Some("k".into()),
        result: RAW_EVENT.into(),
    };
    let bytes = serde_json::to_vec(&e).unwrap();
    assert_eq!(
        bytes,
        br#"{"event_id":"t","value":1,"result":"RAW EVENT","key":"k","machine_id":"m1","header":{"organization_id":"acme"}}"#
    );
}

#[test]
fn reserved_tag_value_replaces_known_field() {
    let mut tags = Map::new();
    tags.insert("value".into(), json!(99));
    tags.insert("machine_id".into(), json!("m"));
    let e = Event {
        event_id: "reading".into(),
        value: json!(1),
        tags,
        header: Map::new(),
        key: None,
        result: RAW_EVENT.into(),
    };
    let bytes = serde_json::to_vec(&e).unwrap();
    assert_eq!(
        bytes,
        br#"{"event_id":"reading","value":99,"result":"RAW EVENT","machine_id":"m","header":{}}"#
    );
    let parsed: Map<String, Value> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed.get("value"), Some(&json!(99)));
}

#[test]
fn reserved_tag_header_and_tags_are_dropped() {
    let mut tags = Map::new();
    tags.insert("header".into(), json!("nope"));
    tags.insert("tags".into(), json!("nope"));
    tags.insert("machine_id".into(), json!("m"));
    let e = Event {
        event_id: "reading".into(),
        value: json!(1),
        tags,
        header: Map::new(),
        key: None,
        result: RAW_EVENT.into(),
    };
    let bytes = serde_json::to_vec(&e).unwrap();
    assert_eq!(
        bytes,
        br#"{"event_id":"reading","value":1,"result":"RAW EVENT","machine_id":"m","header":{}}"#
    );
    let as_str = std::str::from_utf8(&bytes).unwrap();
    assert_eq!(as_str.matches("\"header\"").count(), 1);
    assert!(!as_str.contains("nope"));
    assert!(!as_str.contains("\"tags\""));
}

#[test]
fn errors_do_not_embed_payload_values() {
    let huge = "secret-customer-body";
    let err = Event::from_msg(json!({"event_id": "t", "value": huge, "key": true})).unwrap_err();
    assert!(!err.to_string().contains(huge));
    assert!(!format!("{err:?}").contains(huge));
}
