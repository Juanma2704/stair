// SPDX-License-Identifier: Apache-2.0
//! [`Event`] and identity accessors. The wire codec lives in [`crate::codec`].

use std::borrow::Cow;

use serde_json::{Map, Value};

/// Observability annotation written when the payload has nothing else to say.
pub(crate) const RAW_EVENT: &str = "RAW EVENT";

/// Machine-agnostic event. Six fields, one per known wire key. It carries no time.
///
/// Struct literal is the trusted door (tests; Sink after it has validated).
/// Untrusted payloads go through [`Event::from_msg`].
///
/// There is no `target_topic`, `field_types`, `machine_id`, `entity`, or
/// `series_id` field. `Clone` is a deep copy of `value` / tags / header.
#[derive(Clone, Debug, PartialEq)]
pub struct Event {
    /// Event type / measurement name. Empty is representable via struct literal.
    pub event_id: String,
    /// Main payload. JSON `null` is valid.
    pub value: Value,
    /// Extensible metadata. Unknown top-level decode keys land here.
    pub tags: Map<String, Value>,
    /// System metadata. Organization identity is `header["organization_id"]`.
    pub header: Map<String, Value>,
    /// Explicit partition / identity key. `None` when the source has none.
    pub key: Option<String>,
    /// Write-only observability annotation. Never enum-ified.
    pub result: String,
}

/// How a tag value stringifies for [`entity_key`] / series identity.
pub(crate) enum TagAtom<'a> {
    Text(Cow<'a, str>),
    Null,
    Unusable,
}

/// JSON string borrows; numbers use `Number`'s canonical `to_string()`.
pub(crate) fn tag_atom(value: &Value) -> TagAtom<'_> {
    match value {
        Value::Null => TagAtom::Null,
        Value::String(s) => TagAtom::Text(Cow::Borrowed(s)),
        Value::Number(n) => TagAtom::Text(Cow::Owned(n.to_string())),
        Value::Bool(_) | Value::Array(_) | Value::Object(_) => TagAtom::Unusable,
    }
}

impl Event {
    /// Organization identity from `header["organization_id"]`.
    ///
    /// A missing key, JSON null, or non-string is absent. Non-strings are not
    /// coerced — Python `str()` produced values that can never be an org name.
    #[must_use]
    pub fn org_id(&self) -> Option<&str> {
        match self.header.get("organization_id") {
            Some(Value::String(s)) => Some(s.as_str()),
            Some(_) | None => None,
        }
    }
}

/// Grouping key for stateful work: configured tags joined with `:`, else `event.key`.
///
/// Empty `group_by` is no `group_by` (Python `if group_by:`). Missing tags
/// contribute `""`. Infallible; does not surface [`crate::SeriesError`].
#[must_use]
pub fn entity_key<'a>(event: &'a Event, group_by: &[String]) -> Cow<'a, str> {
    if group_by.is_empty() {
        return Cow::Borrowed(event.key.as_deref().unwrap_or(""));
    }
    let mut out = String::new();
    for (i, name) in group_by.iter().enumerate() {
        if i > 0 {
            out.push(':');
        }
        if let Some(value) = event.tags.get(name)
            && let TagAtom::Text(text) = tag_atom(value)
        {
            out.push_str(&text);
        }
    }
    Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event_with(
        key: Option<&str>,
        tags: Map<String, Value>,
        header: Map<String, Value>,
    ) -> Event {
        Event {
            event_id: "temp".into(),
            value: json!(1),
            tags,
            header,
            key: key.map(str::to_owned),
            result: RAW_EVENT.into(),
        }
    }

    #[test]
    fn org_id_absent_or_non_string_is_none() {
        let e = event_with(None, Map::new(), Map::new());
        assert_eq!(e.org_id(), None);

        let mut header = Map::new();
        header.insert("organization_id".into(), Value::Null);
        assert_eq!(event_with(None, Map::new(), header).org_id(), None);

        let mut header = Map::new();
        header.insert("organization_id".into(), json!(12));
        assert_eq!(event_with(None, Map::new(), header).org_id(), None);

        let mut header = Map::new();
        header.insert("organization_id".into(), json!(true));
        assert_eq!(event_with(None, Map::new(), header).org_id(), None);
    }

    #[test]
    fn org_id_string_borrows() {
        let mut header = Map::new();
        header.insert("organization_id".into(), json!("acme"));
        let e = event_with(None, Map::new(), header);
        assert_eq!(e.org_id(), Some("acme"));
    }

    #[test]
    fn entity_key_without_group_by_uses_event_key() {
        let e = event_with(Some("k"), Map::new(), Map::new());
        assert_eq!(entity_key(&e, &[]).as_ref(), "k");
        let e = event_with(None, Map::new(), Map::new());
        assert_eq!(entity_key(&e, &[]).as_ref(), "");
    }

    #[test]
    fn entity_key_empty_group_by_is_no_group_by() {
        let e = event_with(Some("k"), Map::new(), Map::new());
        let empty: &[String] = &[];
        assert_eq!(entity_key(&e, empty).as_ref(), "k");
    }

    #[test]
    fn entity_key_joins_tags_and_missing_is_empty() {
        let mut tags = Map::new();
        tags.insert("machine_id".into(), json!("m1"));
        tags.insert("count".into(), json!(7));
        let e = event_with(Some("ignored"), tags, Map::new());
        let group_by = vec!["machine_id".into(), "missing".into(), "count".into()];
        assert_eq!(entity_key(&e, &group_by).as_ref(), "m1::7");
    }

    #[test]
    fn entity_key_null_bool_array_object_contribute_empty() {
        let mut tags = Map::new();
        tags.insert("a".into(), Value::Null);
        tags.insert("b".into(), json!(true));
        tags.insert("c".into(), json!([]));
        tags.insert("d".into(), json!({"x": 1}));
        let e = event_with(None, tags, Map::new());
        let group_by = vec!["a".into(), "b".into(), "c".into(), "d".into()];
        assert_eq!(entity_key(&e, &group_by).as_ref(), ":::");
    }
}
