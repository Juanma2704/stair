// SPDX-License-Identifier: Apache-2.0
//! The column rule of a materialized view (P19.3 D16, P12.46 SA7).
//!
//! A view's column types are fixed once stored; the only type change is `integer` to `bigint`.
//! The worker applies this rule at write time and the controller at plan, so both read the one
//! definition here. Pure: reads no Iceberg.

use serde::Deserialize;

/// Iceberg table property holding the ordered `(id, name, type)` list of one view's table.
pub const COLUMNS_PROPERTY: &str = "stair.batch.columns";

/// The column types of one view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewShape {
    /// `(name, type token)` pairs, in declared order.
    pub columns: Vec<(String, String)>,
}

#[derive(Deserialize)]
struct StoredColumn {
    name: String,
    #[serde(rename = "type")]
    ty: String,
}

impl ViewShape {
    /// The shape the worker stored in the table property. `None` when the value is not the
    /// JSON the worker writes.
    pub fn from_properties(columns_json: &str) -> Option<ViewShape> {
        let columns: Vec<StoredColumn> = serde_json::from_str(columns_json).ok()?;
        Some(ViewShape {
            columns: columns.into_iter().map(|c| (c.name, c.ty)).collect(),
        })
    }
}

/// Why a next shape cannot replace a stored one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ViewChange {
    /// A column in both shapes changes type other than `integer` to `bigint`.
    TypeChanged {
        /// Column name.
        column: String,
        /// Stored type token.
        from: String,
        /// Next type token.
        to: String,
    },
}

/// Whether `next` may replace `stored`. A column in both shapes whose type changes other than
/// `integer` to `bigint` is refused. Added and missing columns pass.
pub fn view_change(stored: &ViewShape, next: &ViewShape) -> Result<(), ViewChange> {
    for (column, to) in &next.columns {
        let Some((_, from)) = stored.columns.iter().find(|(name, _)| name == column) else {
            continue;
        };
        if from != to && !(from == "integer" && to == "bigint") {
            return Err(ViewChange::TypeChanged {
                column: column.clone(),
                from: from.clone(),
                to: to.clone(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(columns: &[(&str, &str)]) -> ViewShape {
        ViewShape {
            columns: columns
                .iter()
                .map(|(n, t)| ((*n).to_owned(), (*t).to_owned()))
                .collect(),
        }
    }

    #[test]
    fn view_equal_added_missing_and_widened_columns_pass() {
        let stored = shape(&[("id", "integer"), ("v", "text")]);
        for next in [
            stored.clone(),
            shape(&[("id", "integer"), ("v", "text"), ("w", "boolean")]),
            shape(&[("id", "integer")]),
            shape(&[("id", "bigint")]),
        ] {
            assert_eq!(view_change(&stored, &next), Ok(()), "{next:?}");
        }
    }

    #[test]
    fn view_narrowing_and_other_type_changes_are_refused() {
        for (from, to) in [("bigint", "integer"), ("text", "varchar")] {
            assert_eq!(
                view_change(&shape(&[("c", from)]), &shape(&[("c", to)])),
                Err(ViewChange::TypeChanged {
                    column: "c".to_owned(),
                    from: from.to_owned(),
                    to: to.to_owned(),
                }),
                "{from} to {to}"
            );
        }
    }

    #[test]
    fn view_from_properties_reads_what_the_worker_writes() {
        let columns =
            r#"[{"id":1,"name":"id","type":"bigint"},{"id":2,"name":"v","type":"varchar"}]"#;
        assert_eq!(
            ViewShape::from_properties(columns),
            Some(shape(&[("id", "bigint"), ("v", "varchar")]))
        );
        assert_eq!(ViewShape::from_properties("not json"), None);
        assert_eq!(ViewShape::from_properties("{}"), None);
    }
}
