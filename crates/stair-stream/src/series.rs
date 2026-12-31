// SPDX-License-Identifier: Apache-2.0
//! Series identity. Derived at call sites; never a field on [`crate::Event`].

use std::fmt;

use serde_json::{Map, Value};

use crate::event::{TagAtom, tag_atom};

/// Catalog grain: `{organization_id}:{event_id}:{tag_values…}`.
///
/// Construct only via [`resolve_series_id`]. No `From<String>`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SeriesId(String);

impl SeriesId {
    /// Borrow the composed identity.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SeriesId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<SeriesId> for String {
    fn from(id: SeriesId) -> String {
        id.0
    }
}

/// Failures composing a [`SeriesId`]. Variants name the tag, never its value.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SeriesError {
    /// Required tag missing, JSON null, or empty string.
    #[error("series key tag {tag} missing or empty")]
    MissingTag {
        /// Tag name that was required.
        tag: String,
    },
    /// Tag is a bool, array, or object — not a usable scalar.
    #[error("series key tag {tag} is not a usable scalar")]
    UnusableTag {
        /// Tag name that was unusable.
        tag: String,
    },
}

/// Compose `{organization_id}:{event_id}:{tag_values…}` in `series_key_tags` order.
///
/// Empty `organization_id` / `event_id` are not validated here; the caller
/// supplies catalog identifiers.
///
/// # Errors
///
/// Returns [`SeriesError::MissingTag`] when a required tag is absent, JSON
/// null, or an empty string.
/// Returns [`SeriesError::UnusableTag`] when a required tag is a bool, array,
/// or object.
pub fn resolve_series_id(
    organization_id: &str,
    event_id: &str,
    tags: &Map<String, Value>,
    series_key_tags: &[&str],
) -> Result<SeriesId, SeriesError> {
    let mut out = String::with_capacity(organization_id.len() + event_id.len() + 2);
    out.push_str(organization_id);
    out.push(':');
    out.push_str(event_id);
    for tag in series_key_tags {
        out.push(':');
        match tags.get(*tag).map(tag_atom) {
            None | Some(TagAtom::Null) => {
                return Err(SeriesError::MissingTag {
                    tag: (*tag).to_owned(),
                });
            }
            Some(TagAtom::Unusable) => {
                return Err(SeriesError::UnusableTag {
                    tag: (*tag).to_owned(),
                });
            }
            Some(TagAtom::Text(s)) if s.is_empty() => {
                return Err(SeriesError::MissingTag {
                    tag: (*tag).to_owned(),
                });
            }
            Some(TagAtom::Text(s)) => out.push_str(&s),
        }
    }
    Ok(SeriesId(out))
}

/// Fallback chain: `series_key_tags` → `group_by` → `[partition_key]` → empty.
///
/// `None` and empty are the same step. A Rust `Some(&[])` falls through.
#[must_use]
pub fn series_key_tags_for<'a>(
    series_key_tags: Option<&'a [String]>,
    group_by: Option<&'a [String]>,
    partition_key: Option<&'a str>,
) -> Vec<&'a str> {
    if let Some(tags) = series_key_tags.filter(|t| !t.is_empty()) {
        return tags.iter().map(String::as_str).collect();
    }
    if let Some(gb) = group_by.filter(|t| !t.is_empty()) {
        return gb.iter().map(String::as_str).collect();
    }
    if let Some(pk) = partition_key.filter(|s| !s.is_empty()) {
        return vec![pk];
    }
    Vec::new()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resolve_follows_series_key_tags_order() {
        let mut tags = Map::new();
        tags.insert("b".into(), json!("2"));
        tags.insert("a".into(), json!("1"));
        let id = resolve_series_id("org", "temp", &tags, &["b", "a"]).unwrap();
        assert_eq!(id.as_str(), "org:temp:2:1");
        assert_eq!(id.to_string(), "org:temp:2:1");
        let owned: String = id.into();
        assert_eq!(owned, "org:temp:2:1");
    }

    #[test]
    fn number_tag_uses_canonical_to_string() {
        let mut tags = Map::new();
        tags.insert("n".into(), json!(7));
        let id = resolve_series_id("org", "e", &tags, &["n"]).unwrap();
        assert_eq!(id.as_str(), "org:e:7");
    }

    #[test]
    fn missing_null_empty_tag_errors() {
        let mut tags = Map::new();
        tags.insert("empty".into(), json!(""));
        tags.insert("nil".into(), Value::Null);
        assert!(matches!(
            resolve_series_id("o", "e", &tags, &["missing"]),
            Err(SeriesError::MissingTag { tag }) if tag == "missing"
        ));
        assert!(matches!(
            resolve_series_id("o", "e", &tags, &["nil"]),
            Err(SeriesError::MissingTag { tag }) if tag == "nil"
        ));
        assert!(matches!(
            resolve_series_id("o", "e", &tags, &["empty"]),
            Err(SeriesError::MissingTag { tag }) if tag == "empty"
        ));
    }

    #[test]
    fn bool_array_object_are_unusable() {
        let mut tags = Map::new();
        tags.insert("b".into(), json!(true));
        tags.insert("a".into(), json!([1]));
        tags.insert("o".into(), json!({"x": 1}));
        for name in ["b", "a", "o"] {
            assert!(
                matches!(
                    resolve_series_id("org", "e", &tags, &[name]),
                    Err(SeriesError::UnusableTag { tag }) if tag == name
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn series_error_does_not_embed_tag_value() {
        let mut tags = Map::new();
        tags.insert("machine_id".into(), json!("secret-id"));
        let err = resolve_series_id("o", "e", &tags, &["machine_id", "missing"]).unwrap_err();
        assert!(!err.to_string().contains("secret-id"));
    }

    #[test]
    fn series_key_tags_for_fallback_chain() {
        let skt = vec!["a".into(), "b".into()];
        let gb = vec!["g".into()];
        assert_eq!(
            series_key_tags_for(Some(&skt), Some(&gb), Some("pk")),
            ["a", "b"]
        );
        assert_eq!(series_key_tags_for(Some(&[]), Some(&gb), Some("pk")), ["g"]);
        assert_eq!(series_key_tags_for(None, Some(&[]), Some("pk")), ["pk"]);
        assert_eq!(series_key_tags_for(None, None, Some("")), [] as [&str; 0]);
        assert!(series_key_tags_for(None, None, None).is_empty());
        assert_eq!(
            series_key_tags_for(Some(&[]), Some(&[]), None),
            [] as [&str; 0]
        );
    }
}
