// SPDX-License-Identifier: Apache-2.0
//! Round-trip property: `from_msg(to_json(e), t) == e` (law 5).

use proptest::prelude::*;
use serde_json::{Map, Value, json};
use stair_stream::Event;

const WIRE_KEYS: &[&str] = &["event_id", "value", "tags", "header", "result", "key"];

fn leaf_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i32>().prop_map(Value::from),
        "[a-zA-Z0-9._-]{0,24}".prop_map(Value::from),
    ]
}

fn json_map() -> impl Strategy<Value = Map<String, Value>> {
    prop::collection::btree_map("[a-z][a-z0-9_]{0,8}", leaf_value(), 0..4)
        .prop_map(|m| m.into_iter().collect())
}

fn tag_map() -> impl Strategy<Value = Map<String, Value>> {
    prop::collection::btree_map("[a-z][a-z0-9_]{0,8}", leaf_value(), 0..4).prop_map(|m| {
        m.into_iter()
            .filter(|(k, _)| !WIRE_KEYS.contains(&k.as_str()))
            .collect()
    })
}

fn event_strategy() -> impl Strategy<Value = Event> {
    (
        "[a-z][a-z0-9_]{0,16}",
        leaf_value(),
        tag_map(),
        json_map(),
        prop::option::of("[a-zA-Z0-9]{0,16}"),
        "[A-Za-z0-9 ]{1,24}",
    )
        .prop_map(|(event_id, value, tags, header, key, result)| Event {
            event_id,
            value,
            tags,
            header,
            key,
            result,
        })
}

proptest! {
    #[test]
    fn from_msg_to_json_round_trips(event in event_strategy()) {
        let bytes = serde_json::to_vec(&event).expect("serialize");
        let value: Value = serde_json::from_slice(&bytes).expect("parse");
        let decoded = Event::from_msg(value).expect("from_msg");
        prop_assert_eq!(decoded, event);
    }
}

#[test]
fn round_trip_rejects_empty_event_id_on_decode() {
    let event = Event {
        event_id: String::new(),
        value: json!(1),
        tags: Map::new(),
        header: Map::new(),
        key: None,
        result: "RAW EVENT".into(),
    };
    let value: Value = serde_json::from_slice(&serde_json::to_vec(&event).unwrap()).unwrap();
    assert!(Event::from_msg(value).is_err());
}
