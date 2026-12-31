// SPDX-License-Identifier: Apache-2.0
//! Index-only DAG. Nodes are `0..n` into the caller's slice; payloads never enter
//! the graph (`core/dag.py:1-12`). Both workflow levels and table order use this
//! type (D7).

use std::collections::BTreeSet;
use std::fmt;

/// Directed acyclic graph of `0..n` node indices.
///
/// `n` is a table or workflow count, so the quadratic cycle check at insert is
/// cheaper than the bookkeeping to avoid it.
#[derive(Clone, Debug)]
pub struct Dag {
    predecessors: Vec<Vec<usize>>,
}

/// Closed walk, first node repeated last.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cycle(Vec<usize>);

impl Cycle {
    /// Indices on the closed walk.
    #[must_use]
    pub fn nodes(&self) -> &[usize] {
        &self.0
    }
}

impl fmt::Display for Cycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("cycle")
    }
}

impl std::error::Error for Cycle {}

impl Dag {
    /// `n` isolated nodes.
    #[must_use]
    pub fn new(nodes: usize) -> Self {
        Self {
            predecessors: vec![Vec::new(); nodes],
        }
    }

    /// Declare that `predecessor` must be ordered before `node` (`core/dag.py:52`).
    ///
    /// Idempotent. `node == predecessor` and any closing edge are [`Cycle`].
    /// Checked here, never deferred to [`Self::order`].
    ///
    /// # Errors
    ///
    /// [`Cycle`] when the edge would close a walk. The walk starts and ends at
    /// `node`.
    pub fn add_edge(&mut self, node: usize, predecessor: usize) -> Result<(), Cycle> {
        if self.predecessors[node].contains(&predecessor) {
            return Ok(());
        }
        if node == predecessor {
            return Err(Cycle(vec![node, node]));
        }
        if let Some(path) = self.path_from_via_predecessors(predecessor, node) {
            let mut walk = Vec::with_capacity(path.len() + 1);
            walk.push(node);
            walk.extend(path);
            return Err(Cycle(walk));
        }
        self.predecessors[node].push(predecessor);
        Ok(())
    }

    /// Total topological order. Ready nodes are emitted in index order.
    #[must_use]
    pub fn order(&self) -> Vec<usize> {
        let n = self.predecessors.len();
        let mut indeg = vec![0usize; n];
        let mut successors: Vec<Vec<usize>> = vec![Vec::new(); n];
        for (node, preds) in self.predecessors.iter().enumerate() {
            indeg[node] = preds.len();
            for &pred in preds {
                successors[pred].push(node);
            }
        }
        let mut ready: BTreeSet<usize> = (0..n).filter(|&i| indeg[i] == 0).collect();
        let mut out = Vec::with_capacity(n);
        while let Some(i) = ready.pop_first() {
            out.push(i);
            for &succ in &successors[i] {
                indeg[succ] -= 1;
                if indeg[succ] == 0 {
                    ready.insert(succ);
                }
            }
        }
        out
    }

    /// `level(n) = 0 | 1 + max(level(preds))`, each level in index order.
    #[must_use]
    pub fn levels(&self) -> Vec<Vec<usize>> {
        let ordered = self.order();
        if ordered.is_empty() {
            return Vec::new();
        }
        let mut level_of = vec![0usize; self.predecessors.len()];
        for &node in &ordered {
            let preds = &self.predecessors[node];
            level_of[node] = if preds.is_empty() {
                0
            } else {
                1 + preds.iter().map(|&p| level_of[p]).max().unwrap_or(0)
            };
        }
        let max_level = level_of.iter().copied().max().unwrap_or(0);
        let mut buckets = vec![Vec::new(); max_level + 1];
        for &node in &ordered {
            buckets[level_of[node]].push(node);
        }
        buckets
            .into_iter()
            .filter(|level| !level.is_empty())
            .collect()
    }

    fn path_from_via_predecessors(&self, start: usize, target: usize) -> Option<Vec<usize>> {
        let mut stack = vec![(start, vec![start])];
        let mut seen = vec![false; self.predecessors.len()];
        while let Some((current, path)) = stack.pop() {
            if current == target {
                return Some(path);
            }
            if seen[current] {
                continue;
            }
            seen[current] = true;
            for &pred in &self.predecessors[current] {
                if !seen[pred] {
                    let mut next = path.clone();
                    next.push(pred);
                    stack.push((pred, next));
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolated_nodes_order_is_index_order() {
        let dag = Dag::new(3);
        assert_eq!(dag.order(), vec![0, 1, 2]);
        assert_eq!(dag.levels(), vec![vec![0, 1, 2]]);
    }

    #[test]
    fn empty_graph() {
        let dag = Dag::new(0);
        assert!(dag.order().is_empty());
        assert!(dag.levels().is_empty());
    }

    #[test]
    fn chain_orders_predecessor_first() {
        let mut dag = Dag::new(3);
        dag.add_edge(1, 0).unwrap();
        dag.add_edge(2, 1).unwrap();
        assert_eq!(dag.order(), vec![0, 1, 2]);
        assert_eq!(dag.levels(), vec![vec![0], vec![1], vec![2]]);
    }

    #[test]
    fn ready_tie_breaks_by_index_not_insertion() {
        let mut dag = Dag::new(3);
        // 2 depends on 0; 1 is free. Ready at start: 0 and 1, index order 0 then 1.
        dag.add_edge(2, 0).unwrap();
        assert_eq!(dag.order(), vec![0, 1, 2]);
        assert_eq!(dag.levels(), vec![vec![0, 1], vec![2]]);
    }

    #[test]
    fn later_index_as_predecessor_still_precedes() {
        let mut dag = Dag::new(2);
        dag.add_edge(0, 1).unwrap();
        assert_eq!(dag.order(), vec![1, 0]);
        assert_eq!(dag.levels(), vec![vec![1], vec![0]]);
    }

    #[test]
    fn diamond_levels() {
        let mut dag = Dag::new(4);
        dag.add_edge(1, 0).unwrap();
        dag.add_edge(2, 0).unwrap();
        dag.add_edge(3, 1).unwrap();
        dag.add_edge(3, 2).unwrap();
        assert_eq!(dag.order(), vec![0, 1, 2, 3]);
        assert_eq!(dag.levels(), vec![vec![0], vec![1, 2], vec![3]]);
    }

    #[test]
    fn duplicate_edge_is_idempotent() {
        let mut dag = Dag::new(2);
        dag.add_edge(1, 0).unwrap();
        dag.add_edge(1, 0).unwrap();
        assert_eq!(dag.order(), vec![0, 1]);
        assert_eq!(dag.levels(), vec![vec![0], vec![1]]);
    }

    #[test]
    fn self_loop_is_cycle() {
        let mut dag = Dag::new(1);
        let err = dag.add_edge(0, 0).unwrap_err();
        assert_eq!(err.nodes(), &[0, 0]);
    }

    #[test]
    fn closing_edge_is_cycle_at_insert() {
        let mut dag = Dag::new(3);
        dag.add_edge(1, 0).unwrap();
        dag.add_edge(2, 1).unwrap();
        let err = dag.add_edge(0, 2).unwrap_err();
        assert_eq!(err.nodes(), &[0, 2, 1, 0]);
        assert_eq!(err.to_string(), "cycle");
        // order still sees the graph before the refused edge.
        assert_eq!(dag.order(), vec![0, 1, 2]);
    }

    #[test]
    fn two_node_cycle() {
        let mut dag = Dag::new(2);
        dag.add_edge(1, 0).unwrap();
        let err = dag.add_edge(0, 1).unwrap_err();
        assert_eq!(err.nodes(), &[0, 1, 0]);
    }
}
