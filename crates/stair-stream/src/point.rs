// SPDX-License-Identifier: Apache-2.0
//! Borrowed `{org}.{event_id}` row view of an [`Event`].

use std::borrow::Cow;

use serde::ser::{Serialize, SerializeMap, Serializer};
use serde_json::Value;

use crate::event::Event;

/// One named cell in a [`DataPoint`] row, borrowing the event's JSON.
#[derive(Clone, Debug, PartialEq)]
pub struct Field<'a> {
    /// Lowercased column name. Owned when the source name was not lowercase.
    pub name: Cow<'a, str>,
    /// JSON value borrowed from the [`Event`] this row views; not copied.
    pub value: &'a Value,
}

/// Borrowed row view of an [`Event`]. Not `'static`; do not store past the event.
#[derive(Clone, Debug, PartialEq)]
pub struct DataPoint<'a> {
    name: Cow<'a, str>,
    measurement: Field<'a>,
    tags: Vec<Field<'a>>,
}

impl<'a> DataPoint<'a> {
    /// Build a row view. Infallible.
    #[must_use]
    pub fn from_event(event: &'a Event) -> DataPoint<'a> {
        let name = table_name_for(event);
        let measurement = Field {
            name: name.clone(),
            value: &event.value,
        };
        let mut tags = Vec::with_capacity(event.tags.len());
        for (k, v) in &event.tags {
            if v.is_null() {
                continue;
            }
            tags.push(Field {
                name: lowercase_cow(k),
                value: v,
            });
        }
        DataPoint {
            name,
            measurement,
            tags,
        }
    }

    /// Logical table name (`event_id` lowercased).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Deduplicated columns. Precedence: tags > measurement.
    ///
    /// Order is the measurement, then tags in `Map` order, with colliding
    /// names keeping the earlier position. A row has no time column; a tag
    /// named `ts` is an ordinary tag.
    pub fn columns(&self) -> impl Iterator<Item = (&str, &'a Value)> + '_ {
        self.collect_columns().into_iter()
    }

    // Dedup once. `columns` and `Serialize` each call this; if a later
    // slice walks both on one row, cache then rather than adding a second
    // policy.
    fn collect_columns(&self) -> Vec<(&str, &'a Value)> {
        let mut cols = Vec::with_capacity(1 + self.tags.len());
        cols.push((self.measurement.name.as_ref(), self.measurement.value));
        for tag in &self.tags {
            let name = tag.name.as_ref();
            if let Some(slot) = cols.iter_mut().find(|(n, _)| *n == name) {
                slot.1 = tag.value;
            } else {
                cols.push((name, tag.value));
            }
        }
        cols
    }
}

impl Serialize for DataPoint<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let cols = self.collect_columns();
        let mut map = serializer.serialize_map(Some(cols.len()))?;
        for (name, value) in cols {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }
}

/// Logical table name for an event without building a [`DataPoint`].
///
/// Borrows when `event_id` is already lowercase. Unicode lowercasing matches
/// Python `str.lower()`.
#[must_use]
pub fn table_name_for(event: &Event) -> Cow<'_, str> {
    lowercase_cow(&event.event_id)
}

fn lowercase_cow(s: &str) -> Cow<'_, str> {
    if s.chars().any(char::is_uppercase) {
        Cow::Owned(s.to_lowercase())
    } else {
        Cow::Borrowed(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, json};

    use crate::event::RAW_EVENT;

    fn event(event_id: &str, value: Value, tags: Map<String, Value>) -> Event {
        Event {
            event_id: event_id.into(),
            value,
            tags,
            header: Map::new(),
            key: None,
            result: RAW_EVENT.into(),
        }
    }

    #[test]
    fn table_name_for_mixed_case_returns_owned_lowercase() {
        let e = event("Temperature", json!(1), Map::new());
        match table_name_for(&e) {
            Cow::Owned(s) => assert_eq!(s, "temperature"),
            Cow::Borrowed(_) => panic!("mixed-case event_id must allocate"),
        }
        let e = event("temperature", json!(1), Map::new());
        match table_name_for(&e) {
            Cow::Borrowed(s) => assert_eq!(s, "temperature"),
            Cow::Owned(_) => panic!("already-lowercase event_id must borrow"),
        }
    }

    #[test]
    fn null_tags_are_skipped() {
        let mut tags = Map::new();
        tags.insert("machine_id".into(), json!("m1"));
        tags.insert("loc".into(), Value::Null);
        let e = event("temp", json!(1.5), tags);
        let point = DataPoint::from_event(&e);
        let names: Vec<_> = point.columns().map(|(n, _)| n).collect();
        assert_eq!(names, ["temp", "machine_id"]);
    }

    #[test]
    fn names_are_lowercased() {
        let mut tags = Map::new();
        tags.insert("Machine_ID".into(), json!("m1"));
        let e = event("Temp", json!(1), tags);
        let point = DataPoint::from_event(&e);
        assert_eq!(point.name(), "temp");
        let names: Vec<_> = point.columns().map(|(n, _)| n.to_owned()).collect();
        assert_eq!(names, ["temp", "machine_id"]);
    }

    #[test]
    fn row_without_a_ts_column_has_no_time_cell() {
        let mut tags = Map::new();
        tags.insert("machine_id".into(), json!("m1"));
        let e = event("temp", json!(1), tags);
        let point = DataPoint::from_event(&e);
        assert!(point.columns().all(|(name, _)| name != "ts"));
        let rendered = String::from_utf8(serde_json::to_vec(&point).unwrap()).unwrap();
        assert!(!rendered.contains("1970"), "{rendered}");
    }

    #[test]
    fn tag_named_ts_is_an_ordinary_tag_cell() {
        let mut tags = Map::new();
        tags.insert("ts".into(), json!("not-a-timestamp"));
        let e = event("temp", json!(1), tags);
        let point = DataPoint::from_event(&e);
        let cols: Vec<_> = point.columns().collect();
        assert_eq!(cols[1], ("ts", &json!("not-a-timestamp")));
    }

    #[test]
    fn tag_named_after_event_id_wins_over_measurement() {
        let mut tags = Map::new();
        tags.insert("temp".into(), json!("tag-wins"));
        let e = event("temp", json!(1), tags);
        let point = DataPoint::from_event(&e);
        let cols: Vec<_> = point.columns().collect();
        assert_eq!(cols, [("temp", &json!("tag-wins"))]);
    }

    #[test]
    fn measurement_named_ts_is_the_ts_column() {
        let e = event("ts", json!(1), Map::new());
        let point = DataPoint::from_event(&e);
        let cols: Vec<_> = point.columns().collect();
        assert_eq!(cols, [("ts", &json!(1))]);
    }

    #[test]
    fn duplicate_mixed_case_tag_names_last_wins() {
        let mut tags = Map::new();
        tags.insert("Foo".into(), json!(1));
        tags.insert("foo".into(), json!(2));
        let e = event("temp", json!(0), tags);
        let point = DataPoint::from_event(&e);
        let foos: Vec<_> = point.columns().filter(|(n, _)| *n == "foo").collect();
        assert_eq!(foos, [("foo", &json!(2))]);
    }

    #[test]
    fn columns_and_serialize_agree() {
        let mut tags = Map::new();
        tags.insert("machine_id".into(), json!("m1"));
        let e = event("temp", json!(1.5), tags);
        let point = DataPoint::from_event(&e);
        let via_columns: Value = Value::Object(
            point
                .columns()
                .map(|(name, value)| (name.to_owned(), value.clone()))
                .collect(),
        );
        let via_serde: Value =
            serde_json::from_slice(&serde_json::to_vec(&point).unwrap()).unwrap();
        assert_eq!(via_columns, via_serde);
    }

    #[test]
    fn row_fixture_bytes() {
        let mut tags = Map::new();
        tags.insert("machine_id".into(), json!("m1"));
        let e = event("temperature", json!(1.5), tags);
        let point = DataPoint::from_event(&e);
        assert_eq!(
            serde_json::to_vec(&point).unwrap(),
            br#"{"temperature":1.5,"machine_id":"m1"}"#
        );
    }
}
