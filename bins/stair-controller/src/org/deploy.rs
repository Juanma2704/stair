// SPDX-License-Identifier: Apache-2.0
//! What a deploy key may not change (P19.3 D8, DD-1, PD14): the refusals `prepare` computes when
//! the Table API marks a call as a deploy principal's. Pure: no I/O.

use std::collections::{BTreeMap, BTreeSet};

use stair_batch::{RunContext, TimestampUs, compile};
use stair_catalog::AppRecord;
use stair_control::pb::org::Change;
use stair_org::kinds::Kind;
use stair_org::{MaterializedView, OrgDocument};
use uuid::Uuid;

use super::synced::deploy_rows;
use crate::table::view::fold;

/// The end of every refusal's detail: the change is an admin's to apply.
const ADMIN_APPLIES: &str = "an org admin applies this change";

/// What `deploy_refusals` compares the next document with.
pub(super) struct DeployFacts<'a> {
    /// The stored document the base revision pins; `None` before the first apply.
    pub stored: Option<&'a OrgDocument>,
    /// The org record's app fields.
    pub app: Option<&'a AppRecord>,
    /// Folded view name to the principals holding an access row on it.
    pub view_grantees: &'a BTreeMap<String, Vec<String>>,
}

/// One `refused` row per object a deploy key may not change, in this order: each changed
/// `sinks`, `sources`, `stream` or `settings` key (kind `document`), each existing table whose
/// dataset moved (kind `table`), then each view whose query changed and that a grant beyond the
/// app's runtime principal reaches, or that such a view reads (kind `materialized-view`), then
/// what changes what fills a synced table ([`deploy_rows`]). No row covers a production
/// retirement: table admission refuses it first for every caller.
pub(super) fn deploy_refusals(next: &OrgDocument, facts: &DeployFacts<'_>) -> Vec<Change> {
    let mut rows = document_rows(next, facts.stored);
    rows.extend(dataset_rows(next, facts.stored));
    rows.extend(view_rows(next, facts));
    rows.extend(deploy_rows(next, facts.stored));
    rows
}

pub(super) fn refused(kind: &str, name: &str, detail: String) -> Change {
    Change {
        kind: kind.to_owned(),
        name: name.to_owned(),
        action: "refused".to_owned(),
        detail: format!("{detail}; {ADMIN_APPLIES}"),
    }
}

/// A key the stored document lacks compares with its empty value.
fn document_rows(next: &OrgDocument, stored: Option<&OrgDocument>) -> Vec<Change> {
    let changed = [
        (
            "sinks",
            stored.map_or(!next.sinks.is_empty(), |old| old.sinks != next.sinks),
        ),
        (
            "sources",
            stored.map_or(!next.sources.is_empty(), |old| old.sources != next.sources),
        ),
        (
            "stream",
            stored.map_or(next.stream.is_some(), |old| old.stream != next.stream),
        ),
        (
            "settings",
            stored.map_or(next.settings != Default::default(), |old| {
                old.settings != next.settings
            }),
        ),
    ];
    changed
        .into_iter()
        .filter(|(_, changed)| *changed)
        .map(|(key, _)| {
            refused(
                "document",
                key,
                format!("a deploy key cannot change `{key}`"),
            )
        })
        .collect()
}

/// A table the stored document declares whose dataset moved. A new table may name any dataset.
fn dataset_rows(next: &OrgDocument, stored: Option<&OrgDocument>) -> Vec<Change> {
    let Some(stored) = stored else {
        return Vec::new();
    };
    next.tables
        .iter()
        .filter_map(|(label, entry)| {
            let old = stored.tables.get(label)?;
            let (from, to) = (old.dataset_or_default(), entry.dataset_or_default());
            (from != to).then(|| {
                refused(
                    "table",
                    label,
                    format!(
                        "table `{label}` moves from dataset `{}` to `{}`",
                        from.as_str(),
                        to.as_str()
                    ),
                )
            })
        })
        .collect()
}

/// Each declared view by folded name.
pub(super) fn views_by_name(views: &[MaterializedView]) -> BTreeMap<String, &MaterializedView> {
    views.iter().map(|view| (fold(&view.name), view)).collect()
}

/// The names `view`'s query reads, as the refresh compiles it: the worker gives a query no other
/// relation. `None` when it does not compile.
pub(super) fn reads_of(view: &MaterializedView) -> Option<Vec<String>> {
    let ctx = RunContext {
        run_id: Uuid::nil(),
        time: TimestampUs::EPOCH,
        previous_time: TimestampUs::EPOCH,
    };
    compile(&view.name, &view.query, &ctx)
        .ok()
        .map(|plan| plan.relations)
}

/// Why a view is held to its query.
enum Reach<'a> {
    /// A principal other than the runtime holds an access row on it.
    Grant(&'a str),
    /// A granted view, by folded name, reads it.
    Read(String),
}

/// The views granted beyond the runtime, then every view they read, directly or through other
/// views. Reads are those of the stored and of the next queries together, so one apply cannot
/// change what a view reads and hide the view it read before. A view the document leaves out
/// retires and refreshes no more, so nothing is held for what it read; its own name is still
/// held against a table.
fn reached<'a>(
    facts: &DeployFacts<'a>,
    before: &BTreeMap<String, &MaterializedView>,
    after: &BTreeMap<String, &MaterializedView>,
) -> BTreeMap<String, Reach<'a>> {
    let runtime = facts
        .app
        .and_then(|app| app.runtime.as_ref())
        .map(|key| key.principal.as_str())
        .filter(|runtime| !runtime.is_empty());
    let mut reached: BTreeMap<String, Reach<'a>> = facts
        .view_grantees
        .iter()
        .filter_map(|(name, principals)| {
            let other = principals
                .iter()
                .find(|principal| Some(principal.as_str()) != runtime)?;
            Some((name.clone(), Reach::Grant(other)))
        })
        .collect();
    let mut queue: Vec<(String, String)> = reached
        .keys()
        .filter(|name| after.contains_key(*name))
        .map(|name| (name.clone(), name.clone()))
        .collect();
    while let Some((name, root)) = queue.pop() {
        let mut reads = BTreeSet::new();
        for view in [before.get(&name), after.get(&name)].into_iter().flatten() {
            match reads_of(view) {
                Some(found) => reads.extend(found),
                // Unknown reads: fail closed, it may read any view.
                None => reads.extend(before.keys().chain(after.keys()).cloned()),
            }
        }
        for read in reads {
            let is_view = before.contains_key(&read) || after.contains_key(&read);
            if is_view && !reached.contains_key(&read) {
                reached.insert(read.clone(), Reach::Read(root.clone()));
                queue.push((read, root.clone()));
            }
        }
    }
    reached
}

/// Each reached view whose query differs from the stored one, then each reached view that a
/// table of the same name replaces: its readers would read other rows under an unchanged query.
fn view_rows(next: &OrgDocument, facts: &DeployFacts<'_>) -> Vec<Change> {
    let Some(stored) = facts.stored else {
        return Vec::new();
    };
    let (before, after) = (
        views_by_name(&stored.materialized_views),
        views_by_name(&next.materialized_views),
    );
    let reached = reached(facts, &before, &after);
    let why = |reach: &Reach<'_>| match reach {
        Reach::Grant(principal) => format!("`{principal}` holds a grant on it"),
        Reach::Read(root) => {
            let root = after.get(root).map_or(root.as_str(), |view| &view.name);
            format!(
                "materialized view `{root}`, granted beyond the app's runtime principal, reads it"
            )
        }
    };
    let kind = Kind::MaterializedView.word();
    let changed = after.iter().filter_map(|(folded, view)| {
        let reach = reached.get(folded)?;
        let old = before.get(folded)?;
        (old.query != view.query).then(|| {
            let name = &view.name;
            let detail = format!(
                "materialized view `{name}` changes its query and {}",
                why(reach)
            );
            refused(kind, name, detail)
        })
    });
    let replaced = before.iter().filter_map(|(folded, old)| {
        let reach = reached.get(folded)?;
        let taken =
            !after.contains_key(folded) && next.tables.keys().any(|label| fold(label) == *folded);
        taken.then(|| {
            let name = &old.name;
            let detail = format!(
                "a table replaces materialized view `{name}` and {}",
                why(reach)
            );
            refused(kind, name, detail)
        })
    });
    changed.chain(replaced).collect()
}

#[cfg(test)]
mod tests {
    use stair_catalog::RuntimeKey;

    use super::*;

    fn doc(json: &str) -> OrgDocument {
        OrgDocument::from_authored(json).expect("document")
    }

    static NO_GRANTS: BTreeMap<String, Vec<String>> = BTreeMap::new();

    fn facts(stored: &OrgDocument) -> DeployFacts<'_> {
        DeployFacts {
            stored: Some(stored),
            app: None,
            view_grantees: &NO_GRANTS,
        }
    }

    fn app(runtime: &str) -> AppRecord {
        AppRecord {
            app: "web".to_owned(),
            production: true,
            runtime: Some(RuntimeKey {
                principal: runtime.to_owned(),
                key_id: None,
            }),
        }
    }

    fn views(views: &[(&str, &str)]) -> OrgDocument {
        let declared: Vec<_> = views
            .iter()
            .map(|(name, query)| {
                serde_json::json!(
                    {"name": name, "columns": [{"name": "k", "type": "bigint"}], "query": query}
                )
            })
            .collect();
        serde_json::from_value(serde_json::json!({ "materialized_views": declared }))
            .expect("document")
    }

    fn granted(rows_of: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
        rows_of
            .iter()
            .map(|(name, principals)| {
                let principals = principals.iter().map(|p| (*p).to_owned()).collect();
                ((*name).to_owned(), principals)
            })
            .collect()
    }

    fn names(
        stored: &OrgDocument,
        next: &OrgDocument,
        grantees: &BTreeMap<String, Vec<String>>,
    ) -> Vec<String> {
        let runtime = app("service:web-runtime");
        let facts = DeployFacts {
            stored: Some(stored),
            app: Some(&runtime),
            view_grantees: grantees,
        };
        deploy_refusals(next, &facts)
            .into_iter()
            .map(|row| row.name)
            .collect()
    }

    #[test]
    fn deploy_refusals_a_changed_query_of_a_view_granted_beyond_the_runtime_is_refused() {
        let stored = views(&[("Totals", "SELECT 1 AS k")]);
        let next = views(&[("totals", "SELECT 2 AS k")]);
        let readers = granted(&[("totals", &["service:web-runtime", "group:readers"])]);
        let runtime = app("service:web-runtime");
        let facts = DeployFacts {
            stored: Some(&stored),
            app: Some(&runtime),
            view_grantees: &readers,
        };

        assert_eq!(
            rows(&next, &facts),
            [
                "materialized-view:totals:refused:materialized view `totals` changes its query and `group:readers` holds a grant on it; an org admin applies this change"
            ]
        );
        let only_runtime = granted(&[("totals", &["service:web-runtime"])]);
        assert!(names(&stored, &next, &only_runtime).is_empty());
        assert!(names(&stored, &stored, &readers).is_empty());
    }

    #[test]
    fn deploy_refusals_without_a_runtime_every_grantee_counts() {
        let stored = views(&[("totals", "SELECT 1 AS k")]);
        let next = views(&[("totals", "SELECT 2 AS k")]);
        let grantees = granted(&[("totals", &["service:web-runtime"])]);
        let facts = DeployFacts {
            stored: Some(&stored),
            app: None,
            view_grantees: &grantees,
        };

        assert_eq!(deploy_refusals(&next, &facts).len(), 1);
    }

    #[test]
    fn deploy_refusals_a_changed_view_read_through_another_view_is_refused() {
        let chain = |first: &str| {
            views(&[
                ("a", first),
                ("b", "SELECT k FROM a"),
                ("c", "SELECT k FROM B"),
            ])
        };
        let (stored, next) = (chain("SELECT 1 AS k"), chain("SELECT 2 AS k"));
        let grantees = granted(&[("c", &["group:readers"])]);

        assert_eq!(names(&stored, &next, &grantees), ["a"]);
    }

    #[test]
    fn deploy_refusals_cover_the_stored_and_the_next_reads() {
        let stored = views(&[
            ("old", "SELECT 1 AS k"),
            ("new", "SELECT 1 AS k"),
            ("top", "SELECT k FROM old"),
        ]);
        let next = views(&[
            ("old", "SELECT 2 AS k"),
            ("new", "SELECT 2 AS k"),
            ("top", "SELECT k FROM new"),
        ]);
        let grantees = granted(&[("top", &["group:readers"])]);

        assert_eq!(names(&stored, &next, &grantees), ["new", "old", "top"]);
    }

    #[test]
    fn deploy_refusals_a_table_that_replaces_a_read_view_is_refused() {
        let stored = views(&[("a", "SELECT 1 AS k"), ("b", "SELECT k FROM a")]);
        let mut next = views(&[("b", "SELECT k FROM a")]);
        next.tables = doc(
            r#"{"tables":{"a":{"kind":"lake","write":"append_only","columns":[{"name":"k","nullable":false,"type":"bigint"}]}}}"#,
        )
        .tables;
        let grantees = granted(&[("b", &["group:readers"])]);

        assert_eq!(names(&stored, &next, &grantees), ["a"]);
    }

    #[test]
    fn deploy_refusals_a_table_that_replaces_a_granted_view_is_refused() {
        let stored = views(&[("up", "SELECT 1 AS k"), ("a", "SELECT k FROM up")]);
        let mut next = views(&[("up", "SELECT 2 AS k")]);
        next.tables = doc(
            r#"{"tables":{"a":{"kind":"lake","write":"append_only","columns":[{"name":"k","nullable":false,"type":"bigint"}]}}}"#,
        )
        .tables;
        let grantees = granted(&[("a", &["group:readers"])]);

        assert_eq!(names(&stored, &next, &grantees), ["a"]);
    }

    #[test]
    fn deploy_refusals_a_removed_view_retires() {
        let stored = views(&[("a", "SELECT 1 AS k"), ("b", "SELECT k FROM a")]);
        let grantees = granted(&[("b", &["group:readers"])]);

        assert!(names(&stored, &views(&[]), &grantees).is_empty());
    }

    fn rows(next: &OrgDocument, facts: &DeployFacts<'_>) -> Vec<String> {
        deploy_refusals(next, facts)
            .into_iter()
            .map(|c| format!("{}:{}:{}:{}", c.kind, c.name, c.action, c.detail))
            .collect()
    }

    #[test]
    fn deploy_refusals_name_each_changed_document_key() {
        let stored = doc(
            r#"{"tables":{"orders":{"kind":"lake","write":"append_only","columns":[{"name":"id","nullable":false,"type":"bigint"}]}}}"#,
        );
        let next = doc(
            r#"{"tables":{"orders":{"kind":"lake","write":"append_only","columns":[{"name":"id","nullable":false,"type":"bigint"}]}},
                "settings":{"cdc":true},
                "sinks":{"notify":{"type":"webhook","exports":["orders"]}}}"#,
        );

        assert_eq!(
            rows(&next, &facts(&stored)),
            [
                "document:sinks:refused:a deploy key cannot change `sinks`; an org admin applies this change",
                "document:settings:refused:a deploy key cannot change `settings`; an org admin applies this change",
            ]
        );
        assert!(rows(&stored, &facts(&stored)).is_empty());
    }

    #[test]
    fn deploy_refusals_a_changed_sources_key_is_refused() {
        let stored = doc(r#"{"sources":{"cnc":{"type":"kafka","streams":[{"name":"s"}]}}}"#);
        let next = doc(r#"{"sources":{"cnc":{"type":"kafka","streams":[{"name":"t"}]}}}"#);

        assert_eq!(
            rows(&next, &facts(&stored)),
            [
                "document:sources:refused:a deploy key cannot change `sources`; an org admin applies this change"
            ]
        );
    }

    #[test]
    fn deploy_refusals_a_moved_dataset_is_refused_and_a_new_table_in_any_dataset_is_not() {
        let stored = doc(
            r#"{"tables":{"orders":{"kind":"lake","write":"append_only","columns":[{"name":"id","nullable":false,"type":"bigint"}]}}}"#,
        );
        let next = doc(
            r#"{"tables":{"orders":{"kind":"lake","dataset":"sales","write":"append_only","columns":[{"name":"id","nullable":false,"type":"bigint"}]},
                "items":{"kind":"lake","dataset":"vault","write":"append_only","columns":[{"name":"id","nullable":false,"type":"bigint"}]}}}"#,
        );

        assert_eq!(
            rows(&next, &facts(&stored)),
            [
                "table:orders:refused:table `orders` moves from dataset `default` to `sales`; an org admin applies this change"
            ]
        );
    }
}
