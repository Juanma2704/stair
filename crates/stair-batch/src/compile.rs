// SPDX-License-Identifier: Apache-2.0
//! Compile front: `$run.*` substitute, two function rewrites, parse check.

use std::collections::HashMap;
use std::fmt;

use std::ops::ControlFlow;
use uuid::Uuid;

use datafusion::sql::parser::{DFParser, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{
    Ident, ObjectName, ObjectNamePart, Query, Statement as SqlStatement, Visit, Visitor,
};

use crate::dag::{Cycle, Dag};
use crate::env::{EnvError, run_env, substitute};
use crate::functions::pivot::{PivotSpec, parse_pivot};
use crate::functions::state_duration::rewrite_state_duration;
use crate::limit::{on_query_stack, over_query_limit};
use crate::run::{RunContext, TimestampUs};

/// One table's compiled SQL plus the FROM/JOIN names from the same parse.
pub struct QueryPlan {
    /// Staging table this statement writes. Errors name this, never the SQL.
    pub table: String,
    /// Rewritten statement. For a pivot table this is the inner SELECT.
    pub sql: String,
    /// Present when the org SQL was a Stair `PIVOT` wrapper.
    pub pivot: Option<PivotSpec>,
    /// Bare FROM/JOIN names, first-seen, normalized. CTE aliases excluded. Ordering edges.
    pub relations: Vec<String>,
    /// `WITH` aliases defined anywhere in the statement, first-seen, normalized.
    pub cte_aliases: Vec<String>,
}

impl fmt::Debug for QueryPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryPlan")
            .field("table", &self.table)
            .field("pivot", &self.pivot.is_some())
            .field("relations", &self.relations)
            .field("cte_aliases", &self.cte_aliases)
            .finish()
    }
}

/// Compile-stage failure. Identifiers only: never a row value or rendered SQL.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CompileError {
    /// Unbound `$run.*` or `$group.*` placeholder (no `$group.*` name is bound).
    #[error("{table}: {source}")]
    Env {
        /// Table being compiled.
        table: String,
        /// Lookup failure.
        source: EnvError,
    },
    /// `STATE_DURATION` was not exactly `(ts, entity_col)`.
    #[error("STATE_DURATION on {table} requires timestamp and entity column arguments")]
    StateDurationArity {
        /// Table being compiled.
        table: String,
    },
    /// `FROM t` / `FROM public.t` — any two-part reference.
    #[error("{table} uses a two-part table reference")]
    QualifiedTable {
        /// Table being compiled.
        table: String,
    },
    /// Three-part (catalog-qualified) reference.
    #[error("{table} uses a catalog-qualified table reference")]
    CatalogQualified {
        /// Table being compiled.
        table: String,
    },
    /// Table name is not a lowercase plain identifier.
    #[error("{table} references a name that is not a lowercase plain identifier")]
    InvalidTableName {
        /// Table being compiled.
        table: String,
    },
    /// More tokens or operators than a query may hold. Refused before any parse.
    #[error("{table}: {detail}")]
    TooLong {
        /// Table being compiled.
        table: String,
        /// Which count and its limit.
        detail: String,
    },
    /// DataFusion could not parse the rewritten statement.
    #[error("SQL for {table} does not parse")]
    Parse {
        /// Table being compiled.
        table: String,
    },
}

/// Opaque scope id, unique within one query.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ScopeId(u32);

impl ScopeId {
    /// Wrap a raw id. Unique within one query; no other meaning.
    #[must_use]
    pub fn new(n: u32) -> Self {
        Self(n)
    }
}

/// One `WITH` alias, before any filtering.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CteAlias {
    /// Authored lexical spelling, quotes included.
    pub written: String,
    /// ASCII-folded alias (D23).
    pub folded: String,
    /// Query that declared this alias.
    pub scope: ScopeId,
}

/// One FROM/JOIN (or other) relation occurrence, in source order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationOccurrence {
    /// Authored lexical spelling, quotes included.
    pub written: String,
    /// One entry per identifier part, ASCII-folded whether quoted or not (D23).
    pub parts: Vec<String>,
    /// `Some` when lexical scope binds the occurrence to a visible CTE.
    pub bound_to_cte: Option<ScopeId>,
    /// Query whose FROM/JOIN (or other factor) this occurrence sits in.
    pub scope: ScopeId,
}

/// Admission front: every nested CTE alias and every relation occurrence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedRelations {
    /// Every CTE alias of every nested `WITH`, before any filtering.
    pub cte_aliases: Vec<CteAlias>,
    /// Every relation occurrence, in source order.
    pub occurrences: Vec<RelationOccurrence>,
}

/// Substitute `$run.*`, fold pivot -> state_duration, parse.
///
/// # Errors
///
/// Returns a [`CompileError`] naming `table` for unbound placeholders, a
/// one-argument `STATE_DURATION`, a two-part table reference, a query with too many
/// tokens or operators, or a parse failure. Optional-table skip is the caller's decision (D7).
pub fn compile(table: &str, sql: &str, ctx: &RunContext) -> Result<QueryPlan, CompileError> {
    // The parsed tree is walked and dropped on the query stack; only strings leave it.
    on_query_stack(|| -> Result<QueryPlan, CompileError> {
        let prepared = rewrite_parse(table, sql, ctx)?;
        let (relations, cte_aliases) = collect_relations(table, &prepared.stmt)?;

        Ok(QueryPlan {
            table: table.to_owned(),
            sql: prepared.sql,
            pivot: prepared.pivot,
            relations,
            cte_aliases,
        })
    })
    .unwrap_or_else(|| Err(parse_failed(table)))
}

fn parse_failed(table: &str) -> CompileError {
    CompileError::Parse {
        table: table.to_owned(),
    }
}

/// Admission front: same rewrite/parse as [`compile`], placeholders bound to lineage.
///
/// Name and qualification checks from the legacy collector are not run here.
///
/// # Errors
///
/// [`CompileError::Parse`], [`CompileError::Env`], [`CompileError::TooLong`] or
/// [`CompileError::StateDurationArity`] from the same front as [`compile`]. Never [`CompileError::QualifiedTable`],
/// [`CompileError::InvalidTableName`], or [`CompileError::CatalogQualified`].
pub fn scoped_relations(sql: &str) -> Result<ScopedRelations, CompileError> {
    on_query_stack(|| -> Result<ScopedRelations, CompileError> {
        let prepared = rewrite_parse(LINEAGE_TABLE, sql, &lineage_ctx())?;
        Ok(scoped_from_walk(walk_scopes(
            LINEAGE_TABLE,
            &prepared.stmt,
        )?))
    })
    .unwrap_or_else(|| Err(parse_failed(LINEAGE_TABLE)))
}

const LINEAGE_TABLE: &str = "lineage";

fn lineage_ctx() -> RunContext {
    let time = TimestampUs::EPOCH;
    RunContext {
        run_id: Uuid::nil(),
        time,
        previous_time: time,
    }
}

struct PreparedSql {
    sql: String,
    pivot: Option<PivotSpec>,
    stmt: SqlStatement,
}

fn rewrite_parse(table: &str, sql: &str, ctx: &RunContext) -> Result<PreparedSql, CompileError> {
    let sql = substitute(sql, &run_env(ctx)).map_err(|source| CompileError::Env {
        table: table.to_owned(),
        source,
    })?;
    let (sql, pivot) = match parse_pivot(&sql) {
        Some((inner, spec)) => (inner, Some(spec)),
        None => (sql, None),
    };

    let sql = rewrite_state_duration(&sql, table)?;
    // Counted on the text the parser reads: a rewrite can move text out of a comment.
    if let Some(detail) = over_query_limit(&sql) {
        return Err(CompileError::TooLong {
            table: table.to_owned(),
            detail,
        });
    }
    let stmt = parse_statement(table, &sql)?;

    Ok(PreparedSql { sql, pivot, stmt })
}

fn parse_statement(table: &str, sql: &str) -> Result<SqlStatement, CompileError> {
    let mut stmts = DFParser::parse_sql(sql).map_err(|_| CompileError::Parse {
        table: table.to_owned(),
    })?;
    if stmts.len() != 1 {
        return Err(CompileError::Parse {
            table: table.to_owned(),
        });
    }
    match stmts.pop_front() {
        Some(DfStatement::Statement(stmt)) => Ok(*stmt),
        _ => Err(CompileError::Parse {
            table: table.to_owned(),
        }),
    }
}

struct WalkedCte {
    ident: Ident,
    scope: ScopeId,
}

struct WalkedOcc {
    name: ObjectName,
    bound_to_cte: Option<ScopeId>,
    scope: ScopeId,
}

struct Walked {
    ctes: Vec<WalkedCte>,
    occs: Vec<WalkedOcc>,
}

struct ScopeFrame {
    id: ScopeId,
    ctes: Vec<(String, ScopeId)>,
}

struct ScopeVisitor {
    table: String,
    next: u32,
    stack: Vec<ScopeFrame>,
    walked: Walked,
    error: Option<CompileError>,
}

impl ScopeVisitor {
    fn lookup_cte(&self, folded: &str) -> Option<ScopeId> {
        for frame in self.stack.iter().rev() {
            if let Some((_, scope)) = frame.ctes.iter().rev().find(|(name, _)| name == folded) {
                return Some(*scope);
            }
        }
        None
    }
}

impl Visitor for ScopeVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let id = ScopeId::new(self.next);
        self.next += 1;
        let mut ctes = Vec::new();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                let ident = cte.alias.name.clone();
                let folded = ident.value.to_ascii_lowercase();
                self.walked.ctes.push(WalkedCte {
                    ident: ident.clone(),
                    scope: id,
                });
                ctes.push((folded, id));
            }
        }
        self.stack.push(ScopeFrame { id, ctes });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.stack.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, name: &ObjectName) -> ControlFlow<Self::Break> {
        let idents: Vec<&Ident> = name.0.iter().filter_map(ObjectNamePart::as_ident).collect();
        if idents.len() != name.0.len() {
            self.error = Some(CompileError::Parse {
                table: self.table.clone(),
            });
            return ControlFlow::Break(());
        }
        let scope = self
            .stack
            .last()
            .map(|frame| frame.id)
            .unwrap_or(ScopeId::new(0));
        let bound_to_cte = match idents.as_slice() {
            [ident] => self.lookup_cte(&ident.value.to_ascii_lowercase()),
            _ => None,
        };
        self.walked.occs.push(WalkedOcc {
            name: name.clone(),
            bound_to_cte,
            scope,
        });
        ControlFlow::Continue(())
    }
}

fn walk_scopes(table: &str, stmt: &SqlStatement) -> Result<Walked, CompileError> {
    let mut visitor = ScopeVisitor {
        table: table.to_owned(),
        next: 0,
        stack: Vec::new(),
        walked: Walked {
            ctes: Vec::new(),
            occs: Vec::new(),
        },
        error: None,
    };
    let _ = stmt.visit(&mut visitor);
    if let Some(error) = visitor.error {
        return Err(error);
    }
    Ok(visitor.walked)
}

fn ident_written(ident: &Ident) -> String {
    match ident.quote_style {
        Some(quote) => format!("{quote}{}{quote}", ident.value),
        None => ident.value.clone(),
    }
}

fn object_written(name: &ObjectName) -> String {
    name.0
        .iter()
        .filter_map(ObjectNamePart::as_ident)
        .map(ident_written)
        .collect::<Vec<_>>()
        .join(".")
}

fn object_parts(name: &ObjectName) -> Vec<String> {
    name.0
        .iter()
        .filter_map(ObjectNamePart::as_ident)
        .map(|ident| ident.value.to_ascii_lowercase())
        .collect()
}

fn scoped_from_walk(walked: Walked) -> ScopedRelations {
    let cte_aliases = walked
        .ctes
        .iter()
        .map(|cte| CteAlias {
            written: ident_written(&cte.ident),
            folded: cte.ident.value.to_ascii_lowercase(),
            scope: cte.scope,
        })
        .collect();
    let occurrences = walked
        .occs
        .iter()
        .map(|occ| RelationOccurrence {
            written: object_written(&occ.name),
            parts: object_parts(&occ.name),
            bound_to_cte: occ.bound_to_cte,
            scope: occ.scope,
        })
        .collect();
    ScopedRelations {
        cte_aliases,
        occurrences,
    }
}

fn collect_relations(
    table: &str,
    stmt: &SqlStatement,
) -> Result<(Vec<String>, Vec<String>), CompileError> {
    let walked = walk_scopes(table, stmt)?;
    let mut cte_aliases = Vec::new();
    for cte in &walked.ctes {
        let normalized = normalize_ident(&cte.ident);
        if !cte_aliases.iter().any(|existing| existing == &normalized) {
            cte_aliases.push(normalized);
        }
    }
    let mut relations = Vec::new();
    for occ in &walked.occs {
        let normalized = classify_relation(table, &occ.name)?;
        if cte_aliases.iter().any(|alias| alias == &normalized) {
            continue;
        }
        if !relations.iter().any(|existing| existing == &normalized) {
            relations.push(normalized);
        }
    }
    Ok((relations, cte_aliases))
}

fn normalize_ident(ident: &Ident) -> String {
    if ident.quote_style.is_none() {
        ident.value.to_ascii_lowercase()
    } else {
        ident.value.clone()
    }
}

fn classify_relation(table: &str, name: &ObjectName) -> Result<String, CompileError> {
    let idents: Vec<&Ident> = name.0.iter().filter_map(ObjectNamePart::as_ident).collect();
    if idents.len() != name.0.len() {
        return Err(CompileError::Parse {
            table: table.to_owned(),
        });
    }
    match idents.as_slice() {
        [tbl] => {
            let normalized = normalize_ident(tbl);
            if !is_plain_identifier(&normalized) {
                return Err(CompileError::InvalidTableName {
                    table: table.to_owned(),
                });
            }
            Ok(normalized)
        }
        [_, _] => Err(CompileError::QualifiedTable {
            table: table.to_owned(),
        }),
        _ => Err(CompileError::CatalogQualified {
            table: table.to_owned(),
        }),
    }
}

/// Same gate as the write path: ASCII lowercase letters, digits, `_`, not leading-digit.
pub(crate) fn is_plain_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if first.is_ascii_digit() {
        return false;
    }
    is_plain_ident_char(first) && chars.all(is_plain_ident_char)
}

fn is_plain_ident_char(c: char) -> bool {
    c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'
}

/// Tables on a closed walk. Identifiers only, first node repeated last.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("dataflow cycle {}", .tables.join(" "))]
pub struct DataflowCycle {
    /// Table names on the cycle, in walk order.
    pub tables: Vec<String>,
}

/// One workflow as [`workflow_dag`] sees it. Names are compared as given.
#[derive(Clone, Debug)]
pub struct WorkflowNode<'a> {
    /// Workflow name, as `needs` spells it.
    pub name: &'a str,
    /// Workflows its author says run first.
    pub needs: &'a [String],
    /// Tables it writes.
    pub writes: Vec<String>,
    /// Relations its queries read.
    pub reads: Vec<String>,
}

/// Which workflows run before which, by index into `nodes`: a workflow runs after those it
/// `needs` and after those that write a table it reads. A name no node answers adds no edge.
///
/// `needs` edges are added first. A read that would close a cycle adds no edge, and the first
/// such cycle is returned beside the graph, for the caller to refuse or to ignore.
///
/// # Errors
///
/// The [`Cycle`] when `needs` alone has one.
pub fn workflow_dag(nodes: &[WorkflowNode<'_>]) -> Result<(Dag, Option<Cycle>), Cycle> {
    let mut by_name = HashMap::with_capacity(nodes.len());
    let mut by_table = HashMap::new();
    for (index, node) in nodes.iter().enumerate() {
        by_name.insert(node.name, index);
        for table in &node.writes {
            by_table.insert(table.as_str(), index);
        }
    }

    let mut dag = Dag::new(nodes.len());
    for (index, node) in nodes.iter().enumerate() {
        for &parent in node.needs.iter().filter_map(|n| by_name.get(n.as_str())) {
            dag.add_edge(index, parent)?;
        }
    }
    let mut read_cycle = None;
    for (index, node) in nodes.iter().enumerate() {
        for &writer in node.reads.iter().filter_map(|r| by_table.get(r.as_str())) {
            // A workflow reading its own table is ordered by `order_by_dataflow`.
            if writer != index
                && let Err(cycle) = dag.add_edge(index, writer)
            {
                read_cycle.get_or_insert(cycle);
            }
        }
    }
    Ok((dag, read_cycle))
}

/// Total execution order for one workflow's compiled tables.
///
/// Nodes are `plans` in the given order. An edge is added when a name in
/// `relations` equals another plan's `table`. A self-reference adds no
/// edge (the table is reading previous batches). A name that is not a sibling
/// (`piece`, `batches`, another workflow's table) adds no
/// edge. Indices are into `plans`, never into the config.
///
/// # Errors
///
/// [`DataflowCycle`] naming the tables. A cycle fails the trigger regardless
/// of any member's `optional` flag.
pub fn order_by_dataflow(plans: &[QueryPlan]) -> Result<Vec<usize>, DataflowCycle> {
    let mut by_table: HashMap<&str, usize> = HashMap::with_capacity(plans.len());
    for (index, plan) in plans.iter().enumerate() {
        by_table.insert(plan.table.as_str(), index);
    }

    let mut dag = Dag::new(plans.len());
    for (node, plan) in plans.iter().enumerate() {
        for name in &plan.relations {
            if name == &plan.table {
                continue;
            }
            let Some(&predecessor) = by_table.get(name.as_str()) else {
                continue;
            };
            dag.add_edge(node, predecessor)
                .map_err(|cycle| DataflowCycle {
                    tables: cycle
                        .nodes()
                        .iter()
                        .map(|&index| plans[index].table.clone())
                        .collect(),
                })?;
        }
    }
    Ok(dag.order())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::timestamp_literal;
    use chrono::{TimeZone, Utc};

    fn us(year: i32, month: u32, day: u32, hour: u32, min: u32, sec: u32) -> i64 {
        Utc.with_ymd_and_hms(year, month, day, hour, min, sec)
            .unwrap()
            .timestamp_micros()
    }

    /// 2026-08-16 10:00 to 11:00 UTC.
    fn d5_ctx() -> RunContext {
        crate::run::test_ctx(us(2026, 8, 16, 10, 0, 0), us(2026, 8, 16, 11, 0, 0))
    }

    fn squash(s: &str) -> String {
        s.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn fold_order_is_pivot_then_state_duration() {
        let sql = "PIVOT (\n  SELECT ts, x, STATE_DURATION(ts, machine_id) FROM foo WHERE ts >= $run.previous_time AND ts < $run.time\n) ON x USING SUM(y) GROUP BY ts\n";
        let plan = compile("foo", sql, &d5_ctx()).unwrap();
        assert!(plan.pivot.is_some());
        assert!(!plan.sql.contains("PIVOT"));
        assert!(
            !squash(&plan.sql)
                .to_ascii_lowercase()
                .contains("state_duration(ts,")
        );
        assert!(
            squash(&plan.sql).contains(
                "state_duration(ts) OVER (PARTITION BY machine_id ORDER BY ts) AS duration"
            )
        );
        let start = timestamp_literal(d5_ctx().previous_time)
            .as_str()
            .to_owned();
        let stop = timestamp_literal(d5_ctx().time).as_str().to_owned();
        assert!(plan.sql.contains(&format!("ts >= {start} AND ts < {stop}")));
    }

    #[test]
    fn one_arg_state_duration_is_a_loud_error_naming_the_table() {
        let sql = "SELECT STATE_DURATION(ts) FROM execution";
        let err = compile("execution_duration", sql, &d5_ctx()).unwrap_err();
        assert_eq!(
            err,
            CompileError::StateDurationArity {
                table: "execution_duration".into()
            }
        );
        assert!(err.to_string().contains("execution_duration"));
        assert!(!err.to_string().contains("SELECT"));
    }

    #[test]
    fn org_supplied_alias_wins_over_duration() {
        let sql = "SELECT STATE_DURATION(ts, machine_id) AS dwell FROM execution";
        let plan = compile("execution_duration", sql, &d5_ctx()).unwrap();
        assert!(plan.sql.contains("AS dwell"));
        assert!(!plan.sql.contains("AS duration"));
    }

    #[test]
    fn two_part_table_reference_is_a_loud_error() {
        let err = compile("t", "SELECT 1 FROM staging.x", &d5_ctx()).unwrap_err();
        assert_eq!(err, CompileError::QualifiedTable { table: "t".into() });
        assert!(!format!("{err:?}").contains("SELECT"));
    }

    #[test]
    fn public_schema_is_qualified_table() {
        let err = compile("t", "SELECT 1 FROM public.foo", &d5_ctx()).unwrap_err();
        assert_eq!(err, CompileError::QualifiedTable { table: "t".into() });
    }

    #[test]
    fn cold_schema_is_qualified_table() {
        let err = compile("t", "SELECT 1 FROM cold.x", &d5_ctx()).unwrap_err();
        assert_eq!(err, CompileError::QualifiedTable { table: "t".into() });
    }

    #[test]
    fn bare_names_are_collected_first_seen_and_normalized() {
        let sql = "SELECT 1 FROM Foo JOIN Y JOIN foo JOIN y JOIN z";
        let plan = compile("t", sql, &d5_ctx()).unwrap();
        assert_eq!(plan.relations, vec!["foo", "y", "z"]);
        assert!(plan.cte_aliases.is_empty());
    }

    #[test]
    fn cte_alias_is_dropped_from_relations() {
        let sql = "WITH x AS (SELECT 1 AS a) SELECT * FROM x JOIN piece ON true";
        let plan = compile("t", sql, &d5_ctx()).unwrap();
        assert_eq!(plan.relations, vec!["piece"]);
        assert_eq!(plan.cte_aliases, vec!["x"]);
    }

    #[test]
    fn compile_returns_shadowing_cte_alias() {
        let sql = "WITH execution AS (SELECT 1) SELECT * FROM execution";
        let plan = compile("t", sql, &d5_ctx()).unwrap();
        assert!(plan.relations.is_empty());
        assert_eq!(plan.cte_aliases, vec!["execution"]);
    }

    #[test]
    fn three_part_table_reference_is_a_loud_error() {
        let err = compile("t", "SELECT 1 FROM cat.staging.foo", &d5_ctx()).unwrap_err();
        assert_eq!(err, CompileError::CatalogQualified { table: "t".into() });
    }

    #[test]
    fn quoted_non_lowercase_staging_name_is_a_loud_error() {
        let err = compile("t", r#"SELECT 1 FROM "Execution""#, &d5_ctx()).unwrap_err();
        assert_eq!(err, CompileError::InvalidTableName { table: "t".into() });
    }

    #[test]
    fn unquoted_mixed_case_name_normalizes() {
        let plan = compile("t", "SELECT 1 FROM Execution", &d5_ctx()).unwrap();
        assert_eq!(plan.relations, vec!["execution"]);
    }

    #[test]
    fn a_dollar_quoted_string_survives_beside_run_time() {
        let sql = "SELECT $$it costs $run.nope? no$$ AS note, $run.time AS t FROM execution";
        let err = compile("t", sql, &d5_ctx()).unwrap_err();
        assert!(
            matches!(err, CompileError::Env { .. }),
            "text inside the quote is still scanned"
        );
        let sql = "SELECT $$plain$$ AS note, $run.time AS t FROM execution";
        let plan = compile("t", sql, &d5_ctx()).unwrap();
        assert!(plan.sql.contains("$$plain$$"));
        assert!(plan.sql.contains("TIMESTAMP '2026-08-16 11:00:00.000000'"));
    }

    #[test]
    fn unparseable_sql_is_a_loud_error() {
        let err = compile("t", "SELLECT 1 FROM foo", &d5_ctx()).unwrap_err();
        assert_eq!(err, CompileError::Parse { table: "t".into() });
        assert!(!err.to_string().contains("SELLECT"));
    }

    #[test]
    fn debug_omits_rendered_sql() {
        let sql = "SELECT ts FROM execution WHERE machine_id = 'machine-1'";
        let plan = compile("execution", sql, &d5_ctx()).unwrap();
        let text = format!("{plan:?}");
        assert!(!text.contains("SELECT"));
        assert!(!text.contains("machine-1"));
        assert!(!text.contains(&d5_ctx().run_id.to_string()));
    }

    #[test]
    fn live_workflow_statements_compile() {
        let ctx = d5_ctx();
        for (name, sql) in live_oee_tables() {
            let plan = compile(name, sql, &ctx).unwrap_or_else(|err| panic!("{name}: {err}"));
            assert_eq!(plan.table, name);
            assert!(
                !plan.sql.to_ascii_uppercase().contains("PIVOT ("),
                "{name} leaked PIVOT"
            );
            if name == "execution_duration" || name == "state_duration" {
                assert!(plan.sql.contains("AS duration"));
            }
            if name == "pivot_execution" || name == "pivot_state" {
                let spec = plan
                    .pivot
                    .as_ref()
                    .unwrap_or_else(|| panic!("{name} pivot"));
                assert_eq!(spec.agg_func, "SUM");
                assert!(plan.relations.contains(&match name {
                    "pivot_execution" => "execution_duration".to_owned(),
                    _ => "state_duration".to_owned(),
                }));
            }
        }
    }

    #[test]
    fn default_build_does_not_depend_on_iceberg() {
        let output = std::process::Command::new(env!("CARGO"))
            // `no-dev`: the tests turn `iceberg` on for themselves.
            .args(["tree", "-p", "stair-batch", "-e", "no-dev", "-i", "iceberg"])
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .output()
            .expect("cargo tree");
        let tree = String::from_utf8_lossy(&output.stdout);
        let said = String::from_utf8_lossy(&output.stderr);
        // Cargo has two ways to say that there is no path to it.
        assert!(
            tree.trim().is_empty()
                && (said.contains("nothing to print")
                    || said.contains("did not match any packages")),
            "default stair-batch must not depend on iceberg: {tree}{said}"
        );
    }

    #[test]
    fn join_edges_are_staging_table_names() {
        let sql =
            "SELECT 1 FROM cycle LEFT JOIN pivot_execution ON true LEFT JOIN pivot_state ON true";
        let plan = compile("cycle_time_corrected", sql, &d5_ctx()).unwrap();
        assert_eq!(
            plan.relations,
            vec!["cycle", "pivot_execution", "pivot_state"]
        );
    }

    fn compile_named(ctx: &RunContext, tables: &[(&str, &str)]) -> Vec<QueryPlan> {
        tables
            .iter()
            .map(|(name, sql)| {
                compile(name, sql, ctx).unwrap_or_else(|err| panic!("{name}: {err}"))
            })
            .collect()
    }

    fn names_in_order<'a>(plans: &'a [QueryPlan], order: &[usize]) -> Vec<&'a str> {
        order.iter().map(|&i| plans[i].table.as_str()).collect()
    }

    fn pos(names: &[&str], table: &str) -> usize {
        names
            .iter()
            .position(|name| *name == table)
            .unwrap_or_else(|| panic!("missing {table} in {names:?}"))
    }

    fn sample_shaped_tables() -> Vec<(&'static str, &'static str)> {
        vec![
            (
                "cycle",
                "SELECT batches.batch_id FROM batches LEFT JOIN piece p ON true WHERE batches.batch_id = $run.id",
            ),
            ("lot_cycle", "SELECT * FROM cycle WHERE batch_id = $run.id"),
            (
                "execution_duration",
                "SELECT ts, machine_id, execution, $run.id as batch_id, STATE_DURATION(ts, machine_id) FROM execution WHERE ts >= $run.previous_time AND ts < $run.time AND machine_id = 'machine-1'",
            ),
            (
                "pivot_execution",
                "PIVOT (\n    SELECT batch_id, machine_id, execution, duration\n    FROM execution_duration\n    WHERE machine_id = 'machine-1'\n    AND batch_id = $run.id\n)\nON execution\nUSING SUM(duration)\nGROUP BY batch_id, machine_id\n",
            ),
            (
                "cycle_time_corrected",
                "SELECT cycle.batch_id FROM cycle LEFT JOIN pivot_execution ON true LEFT JOIN pivot_state ON true WHERE cycle.batch_id = $run.id",
            ),
        ]
    }

    #[test]
    fn order_by_dataflow_is_not_config_order_on_sample_shaped_fixture() {
        let shuffled: Vec<(&str, &str)> = {
            let tables = sample_shaped_tables();
            vec![tables[1], tables[0], tables[4], tables[3], tables[2]]
        };
        let plans = compile_named(&d5_ctx(), &shuffled);
        assert_eq!(
            plans.iter().map(|p| p.table.as_str()).collect::<Vec<_>>(),
            [
                "lot_cycle",
                "cycle",
                "cycle_time_corrected",
                "pivot_execution",
                "execution_duration"
            ]
        );
        let order = order_by_dataflow(&plans).expect("order");
        let names = names_in_order(&plans, &order);
        let cycle = names.iter().position(|n| *n == "cycle").expect("cycle");
        let lot_cycle = names
            .iter()
            .position(|n| *n == "lot_cycle")
            .expect("lot_cycle");
        let execution_duration = names
            .iter()
            .position(|n| *n == "execution_duration")
            .expect("execution_duration");
        let pivot_execution = names
            .iter()
            .position(|n| *n == "pivot_execution")
            .expect("pivot_execution");
        let cycle_time_corrected = names
            .iter()
            .position(|n| *n == "cycle_time_corrected")
            .expect("cycle_time_corrected");
        assert!(cycle < lot_cycle, "cycle before lot_cycle: {names:?}");
        assert!(
            execution_duration < pivot_execution && pivot_execution < cycle_time_corrected,
            "execution_duration before pivot_execution before cycle_time_corrected: {names:?}"
        );
        assert_ne!(
            names,
            plans.iter().map(|p| p.table.as_str()).collect::<Vec<_>>(),
            "must not be the input (config) order"
        );
    }

    #[test]
    fn two_batch_contexts_yield_identical_order() {
        let other = crate::run::test_ctx(us(2026, 8, 17, 10, 0, 0), us(2026, 8, 17, 11, 0, 0));
        let tables = sample_shaped_tables();
        let a = compile_named(&d5_ctx(), &tables);
        let b = compile_named(&other, &tables);
        assert_eq!(
            names_in_order(&a, &order_by_dataflow(&a).unwrap()),
            names_in_order(&b, &order_by_dataflow(&b).unwrap())
        );
    }

    #[test]
    fn two_table_cycle_is_dataflow_cycle() {
        let ctx = d5_ctx();
        let plans = compile_named(&ctx, &[("a", "SELECT 1 FROM b"), ("b", "SELECT 1 FROM a")]);
        let err = order_by_dataflow(&plans).expect_err("cycle");
        assert!(err.tables.contains(&"a".to_owned()));
        assert!(err.tables.contains(&"b".to_owned()));
        assert!(err.to_string().contains("dataflow cycle"));
        assert!(!format!("{err:?}").contains("SELECT"));
    }

    #[test]
    fn self_reference_and_non_sibling_add_no_edge() {
        let ctx = d5_ctx();
        let plans = compile_named(
            &ctx,
            &[
                ("cycle", "SELECT 1 FROM cycle JOIN piece JOIN batches"),
                ("sap_operation_plan", "SELECT 1 FROM cycle"),
            ],
        );
        assert_eq!(order_by_dataflow(&plans).unwrap(), vec![0, 1]);
    }

    #[test]
    fn dropping_an_optional_removes_its_node_not_a_ghost() {
        let tables = sample_shaped_tables();
        let full = compile_named(&d5_ctx(), &tables);
        let full_names = names_in_order(&full, &order_by_dataflow(&full).unwrap());
        let without: Vec<_> = tables
            .iter()
            .copied()
            .filter(|(name, _)| *name != "execution_duration")
            .collect();
        let dropped = compile_named(&d5_ctx(), &without);
        let dropped_names = names_in_order(&dropped, &order_by_dataflow(&dropped).unwrap());
        assert!(
            !dropped_names.contains(&"execution_duration"),
            "dropped table is not a node: {dropped_names:?}"
        );
        assert_eq!(dropped_names.len(), full_names.len() - 1);
        let cycle = pos(&dropped_names, "cycle");
        let lot_cycle = pos(&dropped_names, "lot_cycle");
        let pivot_execution = pos(&dropped_names, "pivot_execution");
        let cycle_time_corrected = pos(&dropped_names, "cycle_time_corrected");
        assert!(cycle < lot_cycle, "{dropped_names:?}");
        assert!(
            pivot_execution < cycle_time_corrected,
            "dependent keeps its place after remaining predecessors: {dropped_names:?}"
        );
        let pivot = dropped
            .iter()
            .find(|p| p.table == "pivot_execution")
            .expect("pivot");
        assert!(pivot.relations.contains(&"execution_duration".to_owned()));
        assert!(
            !dropped.iter().any(|p| p.table == "execution_duration"),
            "dropped table is not a node"
        );
    }

    fn live_oee_tables() -> Vec<(&'static str, &'static str)> {
        vec![
            (
                "cycle",
                r#"SELECT
    batches.batch_id,
    batches.entity_id AS machine_id,
    p.piece,
    p.work_id,
    p.operation_id,
    p.work_id || '_' || p.operation_id || '_' || p.machine_id as lot_id,
    batches.s_time,
    batches.e_time,
    batches.window_size as cycle_time
FROM batches
LEFT JOIN (
    SELECT DISTINCT ON (machine_id)
        machine_id,
        piece,
        work_id,
        operation_id
    FROM piece
    WHERE machine_id = 'machine-1'
        AND ts >= $run.previous_time
        AND ts <= $run.time
    ORDER BY machine_id, ts DESC
) p ON batches.entity_id = p.machine_id
WHERE batches.batch_id = $run.id
"#,
            ),
            (
                "lot",
                "SELECT machine_id, lot_id, MIN(s_time) as s_time, MAX(e_time) as e_time, SUM(cycle_time) as lot_time\nFROM cycle\nGROUP BY machine_id, lot_id\n",
            ),
            (
                "lot_cycle",
                r#"SELECT * FROM (
    SELECT
        machine_id,
        lot_id,
        batch_id,
        ROW_NUMBER() OVER (PARTITION BY machine_id, lot_id ORDER BY e_time ASC) as sequence_id
    FROM cycle
) ranked
WHERE batch_id = $run.id
"#,
            ),
            (
                "lot_size",
                "SELECT lot_id, machine_id, COUNT(*) as lot_size\nFROM cycle\nWHERE lot_id = (SELECT lot_id FROM cycle WHERE batch_id = $run.id LIMIT 1)\nGROUP BY lot_id, machine_id\n",
            ),
            (
                "execution_duration",
                "SELECT ts, machine_id, execution, $run.id as batch_id, STATE_DURATION(ts, machine_id)\nFROM execution\nWHERE ts >= $run.previous_time AND ts < $run.time\nAND machine_id = 'machine-1'\nORDER BY ts ASC\n",
            ),
            (
                "pivot_execution",
                "PIVOT (\n    SELECT batch_id, machine_id, execution, duration\n    FROM execution_duration\n    WHERE machine_id = 'machine-1'\n    AND batch_id = $run.id\n)\nON execution\nUSING SUM(duration)\nGROUP BY batch_id, machine_id\n",
            ),
            (
                "cycle_time_corrected",
                r#"SELECT
    cycle.batch_id,
    cycle.machine_id,
    cycle.lot_id,
    cycle.cycle_time - COALESCE(
        pivot_state.DISCONNECTED_0,
        0
    ) as cycle_time_corrected
FROM cycle
LEFT JOIN pivot_execution ON cycle.batch_id = pivot_execution.batch_id
LEFT JOIN pivot_state ON cycle.batch_id = pivot_state.batch_id
WHERE cycle.batch_id = $run.id
"#,
            ),
            (
                "state_duration",
                r#"SELECT ts, machine_id, state,
  CASE
    WHEN state_number IS NULL OR (state_number::double precision <> state_number::double precision) THEN '0'
    ELSE state_number::varchar
  END AS state_number,
  state || '_' || CASE
    WHEN state_number IS NULL OR (state_number::double precision <> state_number::double precision) THEN '0'
    ELSE state_number::varchar
  END AS state_label,
  $run.id as batch_id, STATE_DURATION(ts, machine_id)
FROM state
WHERE ts >= $run.previous_time AND ts < $run.time
AND machine_id = 'machine-1'
ORDER BY ts ASC
"#,
            ),
            (
                "pivot_state",
                "PIVOT (\n    SELECT batch_id, machine_id, state_label, duration\n    FROM state_duration\n    WHERE machine_id = 'machine-1'\n    AND batch_id = $run.id\n)\nON state_label\nUSING SUM(duration)\nGROUP BY batch_id, machine_id\n",
            ),
            (
                "cycle_utilization",
                r#"SELECT
    cycle.batch_id,
    cycle.machine_id,
    cycle.lot_id,
    COALESCE(SUM(pivot_execution.ACTIVE) / NULLIF(SUM(cycle.cycle_time), 0), 0) as utilization
FROM cycle
LEFT JOIN pivot_execution ON cycle.batch_id = pivot_execution.batch_id
WHERE cycle.batch_id = $run.id
GROUP BY cycle.batch_id, cycle.lot_id, cycle.machine_id
"#,
            ),
            (
                "cycle_state_utilization",
                r#"SELECT
    cycle.lot_id,
    cycle.batch_id,
    cycle.machine_id,
    COALESCE(SUM(sd.duration) / NULLIF(SUM(cycle.cycle_time), 0), 0) as state_utilization
FROM cycle
LEFT JOIN state_duration sd ON cycle.batch_id = sd.batch_id AND sd.state = 'PR'
WHERE cycle.batch_id = $run.id
GROUP BY cycle.batch_id, cycle.lot_id, cycle.machine_id
"#,
            ),
            (
                "lot_utilization",
                "SELECT cu.lot_id, cu.machine_id, AVG((CU.UTILIZATION)::double precision) AS UTILIZATION\nFROM cycle_utilization cu\nJOIN cycle c ON cu.lot_id = c.lot_id\nWHERE c.batch_id = $run.id\nGROUP BY cu.lot_id, cu.machine_id\n",
            ),
            (
                "lot_state_utilization",
                "SELECT cu.lot_id, cu.machine_id, AVG((CU.STATE_UTILIZATION)::double precision) AS STATE_UTILIZATION\nFROM cycle_state_utilization cu\nJOIN cycle c ON cu.lot_id = c.lot_id\nWHERE c.batch_id = $run.id\nGROUP BY cu.lot_id, cu.machine_id\n",
            ),
            (
                "lot_standard_time",
                r#"SELECT
    c.lot_id,
    c.machine_id,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY c.cycle_time) as standard_time
FROM cycle c
WHERE c.lot_id = (SELECT lot_id FROM cycle WHERE batch_id = $run.id LIMIT 1)
GROUP BY c.lot_id, c.machine_id
"#,
            ),
            (
                "lot_prep_time",
                "SELECT lc.lot_id, c.cycle_time as prep_cycle_time\nFROM lot_cycle lc\nJOIN cycle c ON lc.batch_id = c.batch_id\nWHERE lc.sequence_id = 1\nAND c.batch_id = $run.id\n",
            ),
        ]
    }

    #[test]
    fn scoped_relations_keeps_aliases_parts_and_lexical_binds() {
        let sql = r#"WITH a AS (SELECT 1) SELECT * FROM a JOIN public.t ON true JOIN "Orders" ON true JOIN x.y.z ON true"#;
        let scoped = scoped_relations(sql).unwrap();
        assert_eq!(
            scoped
                .cte_aliases
                .iter()
                .map(|cte| (cte.written.as_str(), cte.folded.as_str()))
                .collect::<Vec<_>>(),
            vec![("a", "a")]
        );
        assert_eq!(
            scoped
                .occurrences
                .iter()
                .map(|occ| occ.written.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "public.t", "\"Orders\"", "x.y.z"]
        );
        assert_eq!(
            scoped
                .occurrences
                .iter()
                .map(|occ| occ.parts.clone())
                .collect::<Vec<_>>(),
            vec![
                vec!["a".to_owned()],
                vec!["public".to_owned(), "t".to_owned()],
                vec!["orders".to_owned()],
                vec!["x".to_owned(), "y".to_owned(), "z".to_owned()],
            ]
        );
        assert_eq!(
            scoped
                .occurrences
                .iter()
                .map(|occ| occ.bound_to_cte.is_some())
                .collect::<Vec<_>>(),
            vec![true, false, false, false]
        );
        assert_eq!(
            scoped.occurrences[0].bound_to_cte,
            Some(scoped.cte_aliases[0].scope)
        );
        assert_eq!(
            compile("t", sql, &d5_ctx()).unwrap_err(),
            CompileError::QualifiedTable { table: "t".into() }
        );
    }

    #[test]
    fn inner_cte_does_not_bind_outer_occurrence() {
        let sql = "WITH a AS (SELECT 1) SELECT * FROM orders JOIN (WITH orders AS (SELECT 1) SELECT * FROM orders) s ON true";
        let scoped = scoped_relations(sql).unwrap();
        let aliases: Vec<_> = scoped
            .cte_aliases
            .iter()
            .map(|cte| cte.folded.as_str())
            .collect();
        assert_eq!(aliases, vec!["a", "orders"]);
        let orders: Vec<_> = scoped
            .occurrences
            .iter()
            .filter(|occ| occ.parts == ["orders"])
            .collect();
        assert_eq!(orders.len(), 2);
        assert!(orders[0].bound_to_cte.is_none());
        assert_eq!(
            orders[1].bound_to_cte,
            Some(
                scoped
                    .cte_aliases
                    .iter()
                    .find(|cte| cte.folded == "orders")
                    .unwrap()
                    .scope
            )
        );
    }

    #[test]
    fn compile_holds_a_query_to_the_operator_limit() {
        let sql = format!("SELECT b{} FROM t", " is true".repeat(501));

        let err = compile("t", &sql, &d5_ctx()).unwrap_err();

        assert!(
            matches!(&err, CompileError::TooLong { detail, .. } if detail.contains("501 operators")),
            "{err}"
        );
    }

    #[test]
    fn scoped_relations_passes_compile_sql_errors() {
        assert_eq!(
            scoped_relations("SELEC 1").unwrap_err(),
            CompileError::Parse {
                table: "lineage".into()
            }
        );
        assert!(matches!(
            scoped_relations("SELECT $run.nonesuch FROM t").unwrap_err(),
            CompileError::Env { table, .. } if table == "lineage"
        ));
        assert_eq!(
            scoped_relations("SELECT STATE_DURATION(ts) FROM t").unwrap_err(),
            CompileError::StateDurationArity {
                table: "lineage".into()
            }
        );
        assert!(scoped_relations("SELECT 1 FROM t").is_ok());
        let spaced = scoped_relations(r#"SELECT 1 FROM "Bad Name""#).unwrap();
        assert_eq!(spaced.occurrences[0].parts, vec!["bad name"]);
        assert_eq!(spaced.occurrences[0].written, "\"Bad Name\"");
        let catalog = scoped_relations("SELECT 1 FROM a.b.c").unwrap();
        assert_eq!(catalog.occurrences[0].parts, vec!["a", "b", "c"]);
        assert_eq!(
            compile("t", r#"SELECT 1 FROM "Bad Name""#, &d5_ctx()).unwrap_err(),
            CompileError::InvalidTableName { table: "t".into() }
        );
        assert_eq!(
            compile("t", "SELECT 1 FROM a.b.c", &d5_ctx()).unwrap_err(),
            CompileError::CatalogQualified { table: "t".into() }
        );
    }
}
