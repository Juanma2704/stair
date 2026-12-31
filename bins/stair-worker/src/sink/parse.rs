// SPDX-License-Identifier: Apache-2.0
//! RisingWave republish-row parser (T3). Builds [`Event`] by struct literal. A row has no time.

use serde_json::{Map, Value};
use uuid::Uuid;

use stair_bridge::{Position, Reason, StoredPayload, StoredPosition};
use stair_sink::{Bindings, Intent, Record};
use stair_stream::Event;

use crate::task::OrgId;

const RAW_EVENT: &str = "RAW EVENT";
const RECORD_ID: &str = "_record_id";

/// Why a republish object was not turned into an [`Event`].
///
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum RowSkip {
    #[error("missing event_id")]
    MissingEventId,
    #[error("missing organization_id")]
    MissingOrg,
    #[error("foreign organization_id")]
    ForeignOrg,
}

/// Where a record sits in its stream: the second and third parts of its `_record_id`.
#[derive(Clone, Copy)]
struct Origin<'a> {
    partition: u32,
    /// `Position::identity()`: instance and ordinal, never lineage.
    identity: &'a [u8],
}

/// `_record_id` of a republished row that carries none: UUIDv5 over the org, the `event_id`, the
/// partition and the position identity. A redelivery, even one whose lineage changed, gets the
/// same id; two copies of one keyless row at two positions get two.
pub(crate) fn record_id(org: &OrgId, event_id: &str, partition: u32, identity: &[u8]) -> String {
    let mut preimage = format!("{}:{event_id}:{partition}:", org.as_str()).into_bytes();
    preimage.extend_from_slice(identity);
    Uuid::new_v5(&Uuid::NAMESPACE_DNS, &preimage).to_string()
}

/// Convert one RisingWave flat row into an [`Event`]. Reads no clock; a `ts` or `timestamp` column
/// is an ordinary tag.
///
/// # Errors
///
/// Returns [`RowSkip`] when `event_id` or `organization_id` is missing or
/// empty, or when `organization_id` is not `org`.
pub(crate) fn parse_rw_row(row: &Map<String, Value>, org: &OrgId) -> Result<Event, RowSkip> {
    let event_id = match row.get("event_id") {
        Some(Value::String(s)) if !s.is_empty() => s.clone(),
        _ => return Err(RowSkip::MissingEventId),
    };
    match row.get("organization_id") {
        Some(Value::String(s)) if !s.is_empty() => {
            if s != org.as_str() {
                return Err(RowSkip::ForeignOrg);
            }
        }
        _ => return Err(RowSkip::MissingOrg),
    }

    let value = match row.get("value") {
        Some(Value::Null) | None => row.get(&event_id).cloned().unwrap_or(Value::Null),
        Some(v) => v.clone(),
    };

    let mut tags = Map::new();
    for (key, val) in row {
        if is_known_rw_top_level(key) || key == &event_id {
            continue;
        }
        tags.insert(key.clone(), val.clone());
    }

    let mut header = Map::new();
    header.insert(
        "organization_id".into(),
        Value::String(org.as_str().to_owned()),
    );

    Ok(Event {
        event_id,
        value,
        tags,
        header,
        key: None,
        result: RAW_EVENT.into(),
    })
}

fn is_known_rw_top_level(key: &str) -> bool {
    matches!(key, "event_id" | "organization_id" | "value" | "count")
}

/// One log record as a sink record. `bindings` is key policy for planning; parsing does not read
/// it. The record carries no log append time.
pub(crate) fn parse_record(record: &stair_log::Record, org: &OrgId, bindings: &Bindings) -> Record {
    let _ = bindings;
    let identity = record.position.identity();
    let origin = Origin {
        partition: record.partition.index(),
        identity: &identity,
    };
    let key = (!record.key.is_empty()).then(|| stored_payload(&record.key));
    let value = record.value.as_deref().map(stored_payload);
    let intent = intent_of(&value, org, origin);
    Record {
        // The dead-letter key is this frame (`write.rs`): identity, never lineage, so a redelivery
        // whose lineage changed keeps its dead letter (P2.6b U-S2).
        at: Position {
            partition: i32::try_from(record.partition.index()).unwrap_or(i32::MAX),
            at: StoredPosition {
                frame: identity.to_vec(),
                ..StoredPosition::from(&record.position)
            },
        },
        timestamp_ms: 0,
        key,
        value,
        intent,
    }
}

/// UTF-8 bytes are JSON text for the parser to judge; anything else stays raw bytes.
fn stored_payload(bytes: &[u8]) -> StoredPayload {
    match std::str::from_utf8(bytes) {
        Ok(text) => StoredPayload::Json(text.to_owned()),
        Err(_) => StoredPayload::Bytes(bytes.to_vec()),
    }
}

enum MessageShape {
    Tombstone,
    NotObject,
    Object(Map<String, Value>),
    Unparsed,
}

fn message_shape(value: &Option<StoredPayload>) -> MessageShape {
    match value {
        None => MessageShape::Tombstone,
        Some(StoredPayload::Json(text)) => match serde_json::from_str::<Value>(text) {
            Ok(Value::Object(map)) => MessageShape::Object(map),
            Ok(_) => MessageShape::NotObject,
            Err(_) => MessageShape::Unparsed,
        },
        Some(_) => MessageShape::NotObject,
    }
}

fn intent_of(value: &Option<StoredPayload>, org: &OrgId, origin: Origin<'_>) -> Intent {
    match message_shape(value) {
        MessageShape::Tombstone => Intent::Tombstone,
        MessageShape::NotObject => Intent::Bad {
            reason: Reason::BadEncoding,
        },
        MessageShape::Unparsed => Intent::Bad {
            reason: Reason::ParseFailure,
        },
        MessageShape::Object(map) => match parse_rw_row(&map, org) {
            Ok(mut event) => {
                if !map.contains_key(RECORD_ID) {
                    let id = record_id(org, &event.event_id, origin.partition, origin.identity);
                    event.tags.insert(RECORD_ID.into(), Value::String(id));
                }
                Intent::Row {
                    event: Box::new(event),
                }
            }
            Err(RowSkip::MissingEventId | RowSkip::MissingOrg) => Intent::Bad {
                reason: Reason::MissingRequiredField,
            },
            Err(RowSkip::ForeignOrg) => Intent::Bad {
                reason: Reason::ForeignOrg,
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use serde_json::json;
    use stair_sink::Bindings;

    fn org() -> OrgId {
        OrgId::new("acme")
    }

    fn obj(v: Value) -> Map<String, Value> {
        match v {
            Value::Object(map) => map,
            _ => panic!("fixture must be an object"),
        }
    }

    fn parse(v: Value) -> Result<Event, RowSkip> {
        parse_rw_row(&obj(v), &org())
    }

    fn parse_ok(v: Value) -> Event {
        parse(v).expect("row should parse")
    }

    fn base() -> Value {
        json!({
            "event_id": "temp",
            "organization_id": "acme",
            "value": 21.5,
        })
    }

    #[test]
    fn missing_event_id_is_skip_and_counter_key() {
        let err = parse(json!({
            "organization_id": "acme",
            "value": 1,
        }))
        .expect_err("missing event_id");
        assert_eq!(err, RowSkip::MissingEventId);
        assert!(!err.to_string().contains("acme"));
    }

    #[test]
    fn empty_event_id_is_missing_event_id() {
        let err = parse(json!({
            "event_id": "",
            "organization_id": "acme",
            "value": 1,
        }))
        .expect_err("empty event_id");
        assert_eq!(err, RowSkip::MissingEventId);
    }

    #[test]
    fn non_string_event_id_is_missing_event_id() {
        let err = parse(json!({
            "event_id": 12,
            "organization_id": "acme",
            "value": 1,
        }))
        .expect_err("non-string event_id");
        assert_eq!(err, RowSkip::MissingEventId);
    }

    #[test]
    fn missing_org_is_skip_and_counter_key() {
        let err = parse(json!({
            "event_id": "temp",
            "value": 1,
        }))
        .expect_err("missing org");
        assert_eq!(err, RowSkip::MissingOrg);
    }

    #[test]
    fn empty_org_is_missing_org() {
        let err = parse(json!({
            "event_id": "temp",
            "organization_id": "",
            "value": 1,
        }))
        .expect_err("empty org");
        assert_eq!(err, RowSkip::MissingOrg);
    }

    #[test]
    fn foreign_org_is_skip_and_counter_key() {
        let err = parse(json!({
            "event_id": "temp",
            "organization_id": "other",
            "value": 1,
        }))
        .expect_err("foreign org");
        assert_eq!(err, RowSkip::ForeignOrg);
        assert!(!err.to_string().contains("other"));
    }

    #[test]
    fn count_is_dropped_not_a_tag() {
        let event = parse_ok(json!({
            "event_id": "temp",
            "organization_id": "acme",
            "value": 21.5,
            "count": 3,
        }));
        assert!(!event.tags.contains_key("count"));
    }

    #[test]
    fn unknown_columns_demote_to_tags() {
        let event = parse_ok(json!({
            "event_id": "temp",
            "organization_id": "acme",
            "value": 21.5,
            "machine_id": "m1",
            "line": "A",
        }));
        assert_eq!(event.tags.get("machine_id"), Some(&json!("m1")));
        assert_eq!(event.tags.get("line"), Some(&json!("A")));
    }

    #[test]
    fn value_falls_back_to_event_id_column() {
        let event = parse_ok(json!({
            "event_id": "temp",
            "organization_id": "acme",
            "temp": 21.5,
        }));
        assert_eq!(event.value, json!(21.5));
        assert!(!event.tags.contains_key("temp"));
    }

    #[test]
    fn json_null_value_falls_back_to_event_id_column() {
        let event = parse_ok(json!({
            "event_id": "temp",
            "organization_id": "acme",
            "value": null,
            "temp": 21.5,
        }));
        assert_eq!(event.value, json!(21.5));
    }

    #[test]
    fn missing_value_and_event_id_column_is_null() {
        let event = parse_ok(json!({
            "event_id": "temp",
            "organization_id": "acme",
        }));
        assert_eq!(event.value, Value::Null);
    }

    #[test]
    fn a_row_without_ts_gets_no_time_and_a_ts_column_rides_as_a_tag() {
        let without = parse_ok(base());
        assert!(!without.tags.contains_key("ts"));

        let with = parse_ok(json!({
            "event_id": "temp",
            "organization_id": "acme",
            "ts": "2023-11-14T22:13:20.123Z",
            "timestamp": 7,
            "value": 21.5,
        }));
        assert_eq!(
            with.tags.get("ts"),
            Some(&json!("2023-11-14T22:13:20.123Z"))
        );
        assert_eq!(with.tags.get("timestamp"), Some(&json!(7)));
    }

    #[test]
    fn parse_rw_row_stamps_no_record_id() {
        assert!(!parse_ok(base()).tags.contains_key(RECORD_ID));
    }

    #[test]
    fn header_is_organization_id_only_key_none_result_raw_event() {
        let event = parse_ok(base());
        assert_eq!(event.header.len(), 1);
        assert_eq!(event.header.get("organization_id"), Some(&json!("acme")));
        assert!(!event.header.contains_key("materialize"));
        assert!(!event.header.contains_key("risingwave"));
        assert!(!event.header.contains_key("workflow"));
        assert_eq!(event.key, None);
        assert_eq!(event.result, RAW_EVENT);
        assert_eq!(event.event_id, "temp");
        assert_eq!(event.value, json!(21.5));
    }

    #[test]
    fn skip_display_does_not_embed_payload() {
        for err in [
            RowSkip::MissingEventId,
            RowSkip::MissingOrg,
            RowSkip::ForeignOrg,
        ] {
            let text = err.to_string();
            assert!(!text.contains("temp"));
            assert!(!text.contains("acme"));
            assert!(!text.contains("21.5"));
            assert!(!text.ends_with('.'));
        }
    }

    fn reason_of(intent: &stair_sink::Intent) -> Option<stair_bridge::Reason> {
        match intent {
            stair_sink::Intent::Row { .. } | stair_sink::Intent::Tombstone => None,
            stair_sink::Intent::Bad { reason } => Some(*reason),
        }
    }

    #[test]
    fn unparsed_json_text_is_parse_failure() {
        let value = Some(stair_bridge::StoredPayload::Json("not-json".into()));
        let origin = Origin {
            partition: 0,
            identity: b"",
        };
        let intent = intent_of(&value, &org(), origin);
        assert_eq!(reason_of(&intent), Some(stair_bridge::Reason::ParseFailure));
    }

    fn log_position(ordinal: u64, lineage: &[u8]) -> stair_log::Position {
        stair_log::Position::new(
            Bytes::from_static(b"cluster\0stream.output.acme"),
            Bytes::copy_from_slice(&ordinal.to_be_bytes()),
            Bytes::copy_from_slice(lineage),
        )
        .expect("position")
    }

    fn log_record(
        partition: u32,
        position: stair_log::Position,
        value: Option<&str>,
    ) -> stair_log::Record {
        stair_log::Record {
            partition: stair_log::Partition::new(partition),
            next: position.clone(),
            position,
            key: Bytes::new(),
            value: value.map(|text| Bytes::copy_from_slice(text.as_bytes())),
        }
    }

    fn stamped(record: &stair_log::Record) -> String {
        match parse_record(record, &org(), &Bindings::default()).intent {
            Intent::Row { event } => event.tags[RECORD_ID].as_str().expect("text").to_owned(),
            Intent::Tombstone | Intent::Bad { .. } => panic!("not a row"),
        }
    }

    const ROW: &str = r#"{"event_id":"temp","organization_id":"acme","value":1}"#;

    #[test]
    fn lineage_only_difference_gives_one_record_id_and_another_ordinal_gives_another() {
        let first = log_record(0, log_position(7, b"lineage-a"), Some(ROW));
        let relined = log_record(0, log_position(7, b"lineage-b"), Some(ROW));
        let next = log_record(0, log_position(8, b"lineage-a"), Some(ROW));
        let other_partition = log_record(1, log_position(7, b"lineage-a"), Some(ROW));

        assert_eq!(stamped(&first), stamped(&relined));
        assert_ne!(stamped(&first), stamped(&next));
        assert_ne!(stamped(&first), stamped(&other_partition));
    }

    #[test]
    fn two_republished_copies_of_one_keyless_row_get_two_record_ids() {
        let one = log_record(0, log_position(1, b""), Some(ROW));
        let two = log_record(0, log_position(2, b""), Some(ROW));

        assert_ne!(stamped(&one), stamped(&two));
    }

    #[test]
    fn a_stamped_record_id_is_kept_over_the_derived_one() {
        let row =
            r#"{"event_id":"temp","organization_id":"acme","_record_id":"already","value":1}"#;
        let record = log_record(0, log_position(1, b""), Some(row));

        assert_eq!(stamped(&record), "already");
    }

    #[test]
    fn parse_record_keeps_the_position_and_reads_no_time() {
        let record = log_record(3, log_position(9, b""), Some(ROW));
        let parsed = parse_record(&record, &org(), &Bindings::default());

        assert_eq!(parsed.at.partition, 3);
        assert_eq!(parsed.at.at.instance, record.position.instance());
        assert_eq!(parsed.at.at.ordinal, record.position.ordinal());
        assert_eq!(parsed.timestamp_ms, 0);
        assert!(parsed.key.is_none());
    }

    #[test]
    fn the_dead_letter_frame_is_the_identity_so_a_lineage_change_keeps_one_key() {
        let frame_of = |record: &stair_log::Record| {
            parse_record(record, &org(), &Bindings::default())
                .at
                .at
                .frame
        };
        let one = frame_of(&log_record(0, log_position(9, b"lineage-a"), Some(ROW)));
        let again = frame_of(&log_record(0, log_position(9, b"lineage-b"), Some(ROW)));
        let next = frame_of(&log_record(0, log_position(10, b"lineage-a"), Some(ROW)));
        assert_eq!(one, again, "lineage never keys a dead letter");
        assert_ne!(one, next, "another ordinal does");
        assert_eq!(one, log_position(9, b"").identity().to_vec());
    }

    #[test]
    fn parse_record_maps_each_bad_input() {
        let cases = [
            (None, None),
            (Some("[1]"), Some(Reason::BadEncoding)),
            (Some("not-json"), Some(Reason::ParseFailure)),
            (
                Some(r#"{"event_id":"temp","value":1}"#),
                Some(Reason::MissingRequiredField),
            ),
            (
                Some(r#"{"event_id":"temp","organization_id":"other","value":1}"#),
                Some(Reason::ForeignOrg),
            ),
        ];
        for (value, expected) in cases {
            let record = log_record(0, log_position(1, b""), value);
            let parsed = parse_record(&record, &org(), &Bindings::default());
            match (parsed.intent, expected) {
                (Intent::Tombstone, None) => assert!(value.is_none()),
                (Intent::Bad { reason }, Some(want)) => assert_eq!(reason, want, "{value:?}"),
                (other, _) => panic!("{value:?} became {}", reason_dump(&other)),
            }
        }
    }

    fn reason_dump(intent: &Intent) -> &'static str {
        match intent {
            Intent::Row { .. } => "a row",
            Intent::Tombstone => "a tombstone",
            Intent::Bad { .. } => "a bad row",
        }
    }
}
