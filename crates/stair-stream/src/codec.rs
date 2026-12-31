// SPDX-License-Identifier: Apache-2.0
//! Lenient Event decode and the `to_json` encode shape.

use serde::ser::{Serialize, SerializeMap, Serializer};
use serde_json::{Map, Value};

use crate::event::{Event, RAW_EVENT};

/// Failures decoding an untrusted payload into [`Event`].
///
/// Variants name fields, never payload values.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// Top-level JSON was not an object.
    #[error("event payload is not a JSON object")]
    NotAnObject,
    /// A required key was absent.
    #[error("missing field {field}")]
    MissingField {
        /// Wire key that was missing.
        field: &'static str,
    },
    /// A key was present but not the type this crate accepts.
    #[error("field {field} has wrong type, expected {expected}")]
    WrongType {
        /// Wire key that failed.
        field: &'static str,
        /// Expected JSON type name.
        expected: &'static str,
    },
    /// `event_id` was present as a string but empty.
    #[error("empty event_id")]
    EmptyEventId,
}

/// Known top-level keys. Everything else demotes into tags.
const KNOWN_MSG_KEYS: [&str; 6] = ["event_id", "value", "tags", "header", "result", "key"];

fn is_wire_key(name: &str) -> bool {
    KNOWN_MSG_KEYS.contains(&name)
}

impl Event {
    /// Lenient decode. Consumes an already-parsed JSON value.
    ///
    /// Tombstones, bytes, and `serde_json::from_slice` belong to the handler.
    /// An event has no time: a `timestamp` key is an ordinary tag, and this
    /// function never reads the wall clock.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::NotAnObject`] when `msg` is not a JSON object.
    /// Returns [`DecodeError::MissingField`] when `event_id` or `value` is absent.
    /// Returns [`DecodeError::EmptyEventId`] when `event_id` is `""`.
    /// Returns [`DecodeError::WrongType`] when `event_id`, `key`, or `result`
    /// is present as a non-string (and, for `key` / `result`, not JSON null).
    pub fn from_msg(msg: Value) -> Result<Event, DecodeError> {
        let Value::Object(mut map) = msg else {
            return Err(DecodeError::NotAnObject);
        };

        let event_id = match map.remove("event_id") {
            None => {
                return Err(DecodeError::MissingField { field: "event_id" });
            }
            Some(Value::String(s)) if s.is_empty() => return Err(DecodeError::EmptyEventId),
            Some(Value::String(s)) => s,
            Some(_) => {
                return Err(DecodeError::WrongType {
                    field: "event_id",
                    expected: "string",
                });
            }
        };

        let value = match map.remove("value") {
            None => {
                return Err(DecodeError::MissingField { field: "value" });
            }
            Some(v) => v,
        };

        let key = match map.remove("key") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s),
            Some(_) => {
                return Err(DecodeError::WrongType {
                    field: "key",
                    expected: "string",
                });
            }
        };

        let result = match map.remove("result") {
            None | Some(Value::Null) => RAW_EVENT.to_owned(),
            Some(Value::String(s)) if s.is_empty() => RAW_EVENT.to_owned(),
            Some(Value::String(s)) => s,
            Some(_) => {
                return Err(DecodeError::WrongType {
                    field: "result",
                    expected: "string",
                });
            }
        };

        let mut tags = match map.remove("tags") {
            Some(Value::Object(t)) => t,
            Some(_) | None => Map::new(),
        };
        let header = match map.remove("header") {
            Some(Value::Object(h)) => h,
            Some(_) | None => Map::new(),
        };

        for (k, v) in map {
            tags.entry(k).or_insert(v);
        }

        Ok(Event {
            event_id,
            value,
            tags,
            header,
            key,
            result,
        })
    }
}

impl Serialize for Event {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let extra_tags = self.tags.keys().filter(|k| !is_wire_key(k)).count();
        let emit_key = self.key.is_some() || self.tags.contains_key("key");
        let n = 3 + usize::from(emit_key) + extra_tags + 1;
        let mut map = serializer.serialize_map(Some(n))?;

        serialize_overridable(
            &mut map,
            "event_id",
            self.tags.get("event_id"),
            &self.event_id,
        )?;
        serialize_overridable(&mut map, "value", self.tags.get("value"), &self.value)?;
        serialize_overridable(&mut map, "result", self.tags.get("result"), &self.result)?;
        if let Some(over) = self.tags.get("key") {
            map.serialize_entry("key", over)?;
        } else if let Some(key) = &self.key {
            map.serialize_entry("key", key)?;
        }

        for (k, v) in &self.tags {
            if is_wire_key(k) {
                continue;
            }
            map.serialize_entry(k, v)?;
        }
        map.serialize_entry("header", &self.header)?;
        map.end()
    }
}

fn serialize_overridable<S, T>(
    map: &mut S,
    key: &'static str,
    override_val: Option<&Value>,
    fallback: &T,
) -> Result<(), S::Error>
where
    S: SerializeMap,
    T: Serialize,
{
    match override_val {
        Some(v) => map.serialize_entry(key, v),
        None => map.serialize_entry(key, fallback),
    }
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
