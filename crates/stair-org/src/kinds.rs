// SPDX-License-Identifier: Apache-2.0
//! Where each kind of entry lives in the org document (P12.34 D-OC10, PD10).
//!
//! Pure over `serde_json::Value`: no I/O, no serialization derive, no field validation.
//! The CLI places entries with it; the controller diffs and lists them with it.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

/// One kind of named entry in the org document.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Kind {
    /// `sources.<name>`.
    Source,
    /// `sinks.<name>`.
    Sink,
    /// `functions[]`, matched by `name`.
    Function,
    /// `stream.workflows[]`, matched by `name`.
    StreamWorkflow,
    /// `tables.<name>`.
    Table,
    /// `schedules[]`, matched by `name`.
    Schedule,
    /// `materialized_views[]`, matched by `name`.
    MaterializedView,
    /// `pipelines[]`, matched by `name`.
    Pipeline,
}

/// How a kind is stored in its parent object.
#[derive(Clone, Copy)]
enum Shape {
    /// A JSON object keyed by name.
    Map,
    /// A JSON array of objects, each carrying a `name`.
    List,
}

impl Kind {
    /// Every kind, in the order `entries` reports them.
    pub const ALL: [Kind; 8] = [
        Kind::Source,
        Kind::Sink,
        Kind::Function,
        Kind::StreamWorkflow,
        Kind::Table,
        Kind::Schedule,
        Kind::MaterializedView,
        Kind::Pipeline,
    ];

    /// The kind named by its CLI word, if any.
    pub fn parse(word: &str) -> Option<Kind> {
        Self::ALL.into_iter().find(|kind| kind.word() == word)
    }

    /// The CLI word of this kind.
    pub fn word(self) -> &'static str {
        match self {
            Kind::Source => "source",
            Kind::Sink => "sink",
            Kind::Function => "function",
            Kind::StreamWorkflow => "stream-workflow",
            Kind::Table => "table",
            Kind::Schedule => "schedule",
            Kind::MaterializedView => "materialized-view",
            Kind::Pipeline => "pipeline",
        }
    }

    /// Parent object path, the key holding the entries, and their shape.
    fn place(self) -> (&'static [&'static str], &'static str, Shape) {
        match self {
            Kind::Source => (&[], "sources", Shape::Map),
            Kind::Sink => (&[], "sinks", Shape::Map),
            Kind::Table => (&[], "tables", Shape::Map),
            Kind::Function => (&[], "functions", Shape::List),
            Kind::Schedule => (&[], "schedules", Shape::List),
            Kind::MaterializedView => (&[], "materialized_views", Shape::List),
            Kind::Pipeline => (&[], "pipelines", Shape::List),
            Kind::StreamWorkflow => (&["stream"], "workflows", Shape::List),
        }
    }
}

/// Why an edit to the document was refused.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum KindError {
    /// An entry with this name already exists in its kind.
    #[error("an entry with this name already exists")]
    Exists,
    /// No entry with this name exists in its kind.
    #[error("no entry with this name")]
    Missing,
    /// A part of the document that must hold the entries has another shape.
    #[error("the document part for this kind is not the expected shape")]
    NotAnObject,
    /// A table is removed with `retire` and `purge`, never by editing the document.
    #[error("a table is removed with `stair tables retire` then `stair tables purge`")]
    TableRemoval,
}

/// Every named entry of `doc`. Map kinds are named by their key, list kinds by their `name`.
/// A part of the document with an unexpected shape yields no entries.
pub fn entries(doc: &Value) -> BTreeMap<(Kind, String), &Value> {
    let mut found = BTreeMap::new();
    for kind in Kind::ALL {
        let (parent, key, shape) = kind.place();
        let Some(container) = descend(doc, parent).and_then(|node| node.get(key)) else {
            continue;
        };
        match (shape, container) {
            (Shape::Map, Value::Object(map)) => {
                for (name, value) in map {
                    found.insert((kind, name.clone()), value);
                }
            }
            (Shape::List, Value::Array(items)) => {
                for item in items {
                    if let Some(name) = item_name(item) {
                        found.insert((kind, name.to_owned()), item);
                    }
                }
            }
            _ => {}
        }
    }
    found
}

/// Insert `entry` under `name`. A list kind gets its `name` set from `name`. A missing parent
/// object or list is created. Entry fields are not validated.
pub fn add(doc: &mut Value, kind: Kind, name: &str, entry: Value) -> Result<(), KindError> {
    let (parent, key, shape) = kind.place();
    let entry = match shape {
        Shape::Map => entry,
        Shape::List => with_name(entry, name)?,
    };
    let container = parent_mut(doc, parent)?
        .entry(key)
        .or_insert_with(|| match shape {
            Shape::Map => Value::Object(Map::new()),
            Shape::List => Value::Array(Vec::new()),
        });
    match shape {
        Shape::Map => {
            let map = container.as_object_mut().ok_or(KindError::NotAnObject)?;
            if map.contains_key(name) {
                return Err(KindError::Exists);
            }
            map.insert(name.to_owned(), entry);
        }
        Shape::List => {
            let items = container.as_array_mut().ok_or(KindError::NotAnObject)?;
            if items.iter().any(|item| item_name(item) == Some(name)) {
                return Err(KindError::Exists);
            }
            items.push(entry);
        }
    }
    Ok(())
}

/// Like [`add`], but an existing entry of that name is overwritten in place.
pub fn replace(doc: &mut Value, kind: Kind, name: &str, entry: Value) -> Result<(), KindError> {
    match add(doc, kind, name, entry.clone()) {
        Err(KindError::Exists) => {}
        done => return done,
    }
    let (parent, key, shape) = kind.place();
    let container = descend_mut(doc, parent)
        .and_then(|node| node.get_mut(key))
        .ok_or(KindError::Missing)?;
    match shape {
        Shape::Map => {
            let map = container.as_object_mut().ok_or(KindError::NotAnObject)?;
            map.insert(name.to_owned(), entry);
        }
        Shape::List => {
            let entry = with_name(entry, name)?;
            let items = container.as_array_mut().ok_or(KindError::NotAnObject)?;
            let at = items
                .iter()
                .position(|item| item_name(item) == Some(name))
                .ok_or(KindError::Missing)?;
            items[at] = entry;
        }
    }
    Ok(())
}

/// The list entry with its `name` set to `name`. Refuses a value that is not an object.
fn with_name(mut entry: Value, name: &str) -> Result<Value, KindError> {
    let fields = entry.as_object_mut().ok_or(KindError::NotAnObject)?;
    fields.insert("name".to_owned(), Value::String(name.to_owned()));
    Ok(entry)
}

/// Remove and return the entry `name` of `kind`. `Kind::Table` is always refused.
pub fn remove(doc: &mut Value, kind: Kind, name: &str) -> Result<Value, KindError> {
    if kind == Kind::Table {
        return Err(KindError::TableRemoval);
    }
    let (parent, key, shape) = kind.place();
    let container = descend_mut(doc, parent)
        .and_then(|node| node.get_mut(key))
        .ok_or(KindError::Missing)?;
    match shape {
        Shape::Map => container
            .as_object_mut()
            .and_then(|map| map.remove(name))
            .ok_or(KindError::Missing),
        Shape::List => {
            let items = container.as_array_mut().ok_or(KindError::Missing)?;
            let index = items
                .iter()
                .position(|item| item_name(item) == Some(name))
                .ok_or(KindError::Missing)?;
            Ok(items.remove(index))
        }
    }
}

fn item_name(item: &Value) -> Option<&str> {
    item.get("name").and_then(Value::as_str)
}

/// The object at `path` below `doc`, if every step exists and is an object.
fn descend<'a>(doc: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter()
        .try_fold(doc, |node, segment| node.get(*segment))
}

/// The object at `path` below `doc`, created as empty objects where missing.
fn parent_mut<'a>(
    doc: &'a mut Value,
    path: &[&str],
) -> Result<&'a mut Map<String, Value>, KindError> {
    let mut node = doc;
    for segment in path {
        node = node
            .as_object_mut()
            .ok_or(KindError::NotAnObject)?
            .entry(*segment)
            .or_insert_with(|| Value::Object(Map::new()));
    }
    node.as_object_mut().ok_or(KindError::NotAnObject)
}

/// The value at `path` below `doc`, without creating anything.
fn descend_mut<'a>(doc: &'a mut Value, path: &[&str]) -> Option<&'a mut Value> {
    path.iter()
        .try_fold(doc, |node, segment| node.get_mut(*segment))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample() -> Value {
        json!({
            "sources": {"cnc": {"type": "kafka", "streams": []}},
            "sinks": {"main": {"type": "postgresql"}},
            "tables": {"orders": {"kind": "operational"}},
            "functions": [{"name": "total", "sql": "SELECT 1"}],
            "stream": {"workflows": [{"name": "wf", "tables": []}]},
            "schedules": [{"name": "nightly"}],
            "materialized_views": [{"name": "daily"}],
            "pipelines": [{"name": "stats"}],
        })
    }

    #[test]
    fn replace_overwrites_an_existing_entry_and_adds_a_missing_one() {
        let mut doc = sample();
        replace(
            &mut doc,
            Kind::Table,
            "orders",
            json!({"kind": "analytical"}),
        )
        .unwrap();
        replace(
            &mut doc,
            Kind::Function,
            "total",
            json!({"sql": "SELECT 2"}),
        )
        .unwrap();
        replace(&mut doc, Kind::Sink, "extra", json!({})).unwrap();
        assert_eq!(doc["tables"]["orders"], json!({"kind": "analytical"}));
        assert_eq!(
            doc["functions"],
            json!([{"name": "total", "sql": "SELECT 2"}])
        );
        assert!(doc["sinks"]["extra"].is_object());
    }

    #[test]
    fn kind_words_round_trip() {
        for kind in Kind::ALL {
            assert_eq!(Kind::parse(kind.word()), Some(kind));
        }
        assert_eq!(Kind::parse("workflow"), None);
    }

    #[test]
    fn entries_name_every_kind() {
        let doc = sample();
        let found = entries(&doc);
        let keys: Vec<(Kind, &str)> = found.keys().map(|(k, n)| (*k, n.as_str())).collect();
        assert_eq!(
            keys,
            vec![
                (Kind::Source, "cnc"),
                (Kind::Sink, "main"),
                (Kind::Function, "total"),
                (Kind::StreamWorkflow, "wf"),
                (Kind::Table, "orders"),
                (Kind::Schedule, "nightly"),
                (Kind::MaterializedView, "daily"),
                (Kind::Pipeline, "stats"),
            ]
        );
    }

    #[test]
    fn entries_of_odd_shapes_are_empty() {
        let doc = json!({"sources": [1, 2], "functions": {"a": 1}, "stream": 3});
        assert!(entries(&doc).is_empty());
        assert!(entries(&json!([])).is_empty());
    }

    #[test]
    fn add_sets_list_name_and_creates_parents() {
        let mut doc = json!({});
        add(
            &mut doc,
            Kind::StreamWorkflow,
            "nightly",
            json!({"tables": []}),
        )
        .expect("add");
        assert_eq!(
            doc,
            json!({"stream": {"workflows": [{"name": "nightly", "tables": []}]}})
        );
    }

    #[test]
    fn add_map_entry_keeps_value_as_given() {
        let mut doc = json!({"tables": {}});
        add(
            &mut doc,
            Kind::Table,
            "orders",
            json!({"kind": "operational"}),
        )
        .expect("add");
        assert_eq!(doc, json!({"tables": {"orders": {"kind": "operational"}}}));
    }

    #[test]
    fn add_refuses_existing_name() {
        let mut doc = sample();
        assert_eq!(
            add(&mut doc, Kind::Source, "cnc", json!({})),
            Err(KindError::Exists)
        );
        assert_eq!(
            add(&mut doc, Kind::Function, "total", json!({})),
            Err(KindError::Exists)
        );
        assert_eq!(doc, sample());
    }

    #[test]
    fn add_list_entry_must_be_an_object() {
        let mut doc = json!({});
        assert_eq!(
            add(&mut doc, Kind::Function, "total", json!("SELECT 1")),
            Err(KindError::NotAnObject)
        );
    }

    #[test]
    fn add_refuses_wrong_part_shape() {
        let mut doc = json!({"functions": {}});
        assert_eq!(
            add(&mut doc, Kind::Function, "total", json!({})),
            Err(KindError::NotAnObject)
        );
        let mut doc = json!({"stream": []});
        assert_eq!(
            add(&mut doc, Kind::StreamWorkflow, "wf", json!({})),
            Err(KindError::NotAnObject)
        );
    }

    #[test]
    fn remove_returns_the_entry() {
        let mut doc = sample();
        let removed = remove(&mut doc, Kind::Function, "total").expect("remove");
        assert_eq!(removed, json!({"name": "total", "sql": "SELECT 1"}));
        assert_eq!(entries(&doc).len(), 7);
        let removed = remove(&mut doc, Kind::Sink, "main").expect("remove");
        assert_eq!(removed, json!({"type": "postgresql"}));
    }

    #[test]
    fn remove_missing_name_fails() {
        let mut doc = sample();
        assert_eq!(
            remove(&mut doc, Kind::Source, "absent"),
            Err(KindError::Missing)
        );
        assert_eq!(
            remove(&mut json!({}), Kind::StreamWorkflow, "nightly"),
            Err(KindError::Missing)
        );
    }

    #[test]
    fn remove_table_is_always_refused() {
        let mut doc = sample();
        assert_eq!(
            remove(&mut doc, Kind::Table, "orders"),
            Err(KindError::TableRemoval)
        );
        assert_eq!(
            remove(&mut doc, Kind::Table, "absent"),
            Err(KindError::TableRemoval)
        );
        assert_eq!(doc, sample());
    }
}
