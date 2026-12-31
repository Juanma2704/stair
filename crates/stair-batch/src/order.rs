// SPDX-License-Identifier: Apache-2.0
//! Refresh order of views and of pipelines, from what their queries read (P12.46 SA15).

use std::collections::{BTreeSet, HashMap};

use crate::dag::Dag;

/// One view and the names its query reads.
#[derive(Clone, Copy, Debug)]
pub struct Reads<'a> {
    /// View name.
    pub name: &'a str,
    /// Relations its query reads. A name no view answers orders nothing.
    pub reads: &'a BTreeSet<String>,
}

/// Views on a closed walk, each reading the next. Identifiers only, first name repeated last.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("view cycle {}", .views.join(" "))]
pub struct ViewCycle {
    /// View names on the cycle, in walk order.
    pub views: Vec<String>,
}

/// The indices of `views`, each after the views it reads. Views are otherwise in input order.
///
/// # Errors
///
/// [`ViewCycle`] for a view that reads itself, and for views that read each other in a cycle.
pub fn order_views(views: &[Reads<'_>]) -> Result<Vec<usize>, ViewCycle> {
    let by_name: HashMap<&str, usize> = views
        .iter()
        .enumerate()
        .map(|(index, view)| (view.name, index))
        .collect();
    let mut dag = Dag::new(views.len());
    for (index, view) in views.iter().enumerate() {
        for &read in view.reads.iter().filter_map(|r| by_name.get(r.as_str())) {
            dag.add_edge(index, read).map_err(|cycle| ViewCycle {
                views: cycle
                    .nodes()
                    .iter()
                    .map(|&i| views[i].name.to_owned())
                    .collect(),
            })?;
        }
    }
    Ok(dag.order())
}

/// The indices of `pipelines`, each after those whose views its views read. Two pipelines may
/// read each other, so a read that would close a loop orders nothing: the earlier one in the
/// input keeps its edge.
#[must_use]
pub fn order_pipelines(pipelines: &[(&str, &[Reads<'_>])]) -> Vec<usize> {
    let by_view: HashMap<&str, usize> = pipelines
        .iter()
        .enumerate()
        .flat_map(|(index, (_, views))| views.iter().map(move |view| (view.name, index)))
        .collect();
    let mut dag = Dag::new(pipelines.len());
    for (index, (_, views)) in pipelines.iter().enumerate() {
        let reads = views.iter().flat_map(|view| view.reads);
        for &other in reads.filter_map(|r| by_view.get(r.as_str())) {
            if other != index {
                // The only error is an edge that would close a loop, which is left out.
                let _ = dag.add_edge(index, other);
            }
        }
    }
    dag.order()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|n| (*n).to_owned()).collect()
    }

    #[test]
    fn view_chain_orders_the_read_view_first_and_refuses_a_self_read_and_a_cycle() {
        let (top, days, source) = (set(&["days"]), set(&["clicks"]), set(&["clicks"]));
        let chain = [
            Reads {
                name: "top",
                reads: &top,
            },
            Reads {
                name: "days",
                reads: &days,
            },
            Reads {
                name: "other",
                reads: &source,
            },
        ];
        assert_eq!(order_views(&chain), Ok(vec![1, 0, 2]));

        let own = set(&["a"]);
        let cycle = order_views(&[Reads {
            name: "a",
            reads: &own,
        }])
        .expect_err("self-read");
        assert_eq!(cycle.views, ["a", "a"]);

        let (a, b, c) = (set(&["b"]), set(&["c"]), set(&["a"]));
        let cycle = order_views(&[
            Reads {
                name: "a",
                reads: &a,
            },
            Reads {
                name: "b",
                reads: &b,
            },
            Reads {
                name: "c",
                reads: &c,
            },
        ])
        .expect_err("cycle");
        assert_eq!(cycle.to_string(), "view cycle c a b c");
    }

    #[test]
    fn view_pipelines_that_read_each_other_still_order() {
        // `first` and `second` read each other; `reader` reads `second` and is listed first.
        let (top, one, two) = (set(&["two"]), set(&["two"]), set(&["one"]));
        let reader = [Reads {
            name: "top",
            reads: &top,
        }];
        let first = [Reads {
            name: "one",
            reads: &one,
        }];
        let second = [Reads {
            name: "two",
            reads: &two,
        }];

        let order = order_pipelines(&[("reader", &reader), ("first", &first), ("second", &second)]);

        assert_eq!(order, vec![2, 0, 1]);
    }
}
