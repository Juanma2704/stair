// SPDX-License-Identifier: Apache-2.0
//! The materialized views an apply changes (P12.46 SA7): the ones that leave, which retire,
//! and the two that apply refuses. A name stays held until an admin purges its retired view,
//! and a stored column changes type only from `integer` to `bigint` (P19.3 D16). The column
//! rule loads from Lakekeeper only the views whose declared columns changed.

use std::collections::{BTreeMap, BTreeSet};

use stair_catalog::{Namespace, OrgId, RetiredView};
use stair_control::pb::org::Change;
use stair_org::kinds::Kind;
use stair_org::view_shape::{ViewChange, ViewShape, view_change};
use stair_org::{MaterializedView, OrgDocument};
use tonic::Status;

use super::service::{LakeWave, StairOrgService};
use crate::table::view::{self, View};

/// The views the org's Batch spec holds now, by folded name.
pub(super) async fn current_views(
    service: &StairOrgService,
    org: &OrgId,
) -> Result<Vec<View>, Status> {
    let snapshot = service.jobs.snapshot().await;
    let Some(doc) = snapshot.namespace(&Namespace::Org(org.clone())) else {
        return Ok(Vec::new());
    };
    view::views(doc).map_err(|defect| {
        tracing::error!(defect, "batch spec does not describe its views");
        Status::internal("batch spec is defective")
    })
}

/// Each current view `next` no longer declares, by folded name: it retires.
pub(super) fn left(next: &OrgDocument, current: Vec<View>) -> Vec<View> {
    let declared: BTreeSet<String> = next
        .materialized_views
        .iter()
        .map(|declared| view::fold(&declared.name))
        .collect();
    current
        .into_iter()
        .filter(|held| !declared.contains(&view::fold(&held.name)))
        .collect()
}

/// The stored shape of each current view whose declared columns differ from the stored
/// document's, by folded name, one Lakekeeper load each. A view that never refreshed has no
/// table and nothing to compare. A failed load is `Unavailable`.
pub(super) async fn changed_shapes(
    lake: &LakeWave,
    next: &OrgDocument,
    stored: Option<&OrgDocument>,
    current: &[View],
) -> Result<BTreeMap<String, ViewShape>, Status> {
    let before = stored.map(by_name).unwrap_or_default();
    let after = by_name(next);
    let mut shapes = BTreeMap::new();
    for held in current {
        let folded = view::fold(&held.name);
        let changed = matches!(
            (before.get(&folded), after.get(&folded)),
            (Some(old), Some(new)) if old.columns != new.columns
        );
        if !changed {
            continue;
        }
        let loaded = (lake.view_shape)(&held.table).await.map_err(|reason| {
            tracing::warn!(reason, view = held.name, "view shape unreadable");
            Status::unavailable(format!(
                "Lakekeeper did not answer for view `{}`",
                held.name
            ))
        })?;
        if let Some(shape) = loaded {
            shapes.insert(folded, shape);
        }
    }
    Ok(shapes)
}

/// One `refused` row per declared view whose name a retired view holds, or whose column type
/// changes other than `integer` to `bigint`. Applies to every caller.
pub(super) fn view_refusals(
    next: &OrgDocument,
    stored: &BTreeMap<String, ViewShape>,
    retired: &[RetiredView],
) -> Vec<Change> {
    let refusal = |declared: &MaterializedView| {
        let name = &declared.name;
        let folded = view::fold(name);
        if retired.iter().any(|gone| gone.name == folded) {
            return Some(format!(
                "name `{name}` is held by a retired view; an org admin purges it first"
            ));
        }
        let ViewChange::TypeChanged { column, from, to } =
            view_change(stored.get(&folded)?, &shape_of(declared)).err()?;
        Some(format!(
            "view `{name}` changes column `{column}` from `{from}` to `{to}`; declare a new view \
             name and retire the old one by removing it"
        ))
    };
    next.materialized_views
        .iter()
        .filter_map(|declared| {
            refusal(declared).map(|detail| Change {
                kind: Kind::MaterializedView.word().to_owned(),
                name: declared.name.clone(),
                action: "refused".to_owned(),
                detail,
            })
        })
        .collect()
}

fn by_name(document: &OrgDocument) -> BTreeMap<String, &MaterializedView> {
    document
        .materialized_views
        .iter()
        .map(|declared| (view::fold(&declared.name), declared))
        .collect()
}

fn shape_of(declared: &MaterializedView) -> ViewShape {
    ViewShape {
        columns: declared
            .columns
            .iter()
            .map(|column| (column.name.clone(), column.ty.token().to_owned()))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use stair_bridge::LakeTableRef;

    use super::*;

    fn doc(views: &[(&str, &str)]) -> OrgDocument {
        let declared: Vec<Value> = views
            .iter()
            .map(|(name, ty)| {
                json!({"name": name, "columns": [{"name": "k", "type": ty}], "query": "select 1"})
            })
            .collect();
        serde_json::from_value(json!({ "materialized_views": declared })).expect("document")
    }

    fn gone(name: &str) -> RetiredView {
        RetiredView {
            name: name.to_owned(),
            authored: name.to_owned(),
            table: LakeTableRef {
                namespace: "org".to_owned(),
                table: name.to_owned(),
            },
        }
    }

    fn shapes(name: &str, ty: &str) -> BTreeMap<String, ViewShape> {
        let columns = vec![("k".to_owned(), ty.to_owned())];
        BTreeMap::from([(name.to_owned(), ViewShape { columns })])
    }

    #[test]
    fn retired_view_name_is_refused_in_any_spelling() {
        let next = doc(&[("Totals", "bigint")]);

        let rows = view_refusals(&next, &BTreeMap::new(), &[gone("totals")]);

        let named: Vec<(&str, &str, &str)> = rows
            .iter()
            .map(|row| (row.kind.as_str(), row.name.as_str(), row.action.as_str()))
            .collect();
        assert_eq!(named, [("materialized-view", "Totals", "refused")]);
        assert!(rows[0].detail.contains("held by a retired view"));
        assert!(view_refusals(&next, &BTreeMap::new(), &[gone("other")]).is_empty());
    }

    #[test]
    fn retired_view_column_rule_refuses_a_narrowing_and_takes_a_widening() {
        let stored = shapes("totals", "bigint");

        let rows = view_refusals(&doc(&[("totals", "integer")]), &stored, &[]);

        assert_eq!(rows.len(), 1);
        assert!(
            rows[0]
                .detail
                .contains("column `k` from `bigint` to `integer`"),
            "{}",
            rows[0].detail
        );
        let widened = view_refusals(
            &doc(&[("totals", "bigint")]),
            &shapes("totals", "integer"),
            &[],
        );
        assert!(widened.is_empty());
    }

    #[test]
    fn retired_view_is_each_current_one_the_document_leaves_out() {
        let current = ["Kept", "gone"].map(|name| View {
            name: name.to_owned(),
            table: gone(name).table,
            read_only: false,
        });

        let left = left(&doc(&[("kept", "bigint")]), current.to_vec());

        let names: Vec<&str> = left.iter().map(|view| view.name.as_str()).collect();
        assert_eq!(names, ["gone"]);
    }
}
