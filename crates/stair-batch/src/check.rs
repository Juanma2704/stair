// SPDX-License-Identifier: Apache-2.0
//! Admission layer 2 (PA-M9): plan every batch and view query over empty tables.
//!
//! Nothing executes. Each query is compiled under one fixed validation
//! [`RunContext`] and planned by DataFusion against the declared input
//! schemas, so a bad relation or column is refused before the first write.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::SchemaProvider;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::MemTable;
use datafusion::execution::context::SQLOptions;
use datafusion::logical_expr::{Expr, LogicalPlan, Volatility};
use uuid::Uuid;

use crate::compile::{QueryPlan, WorkflowNode, compile, order_by_dataflow, workflow_dag};
use crate::env::{EnvError, run_env, substitute};
use crate::fit::{BatchType, DeclaredColumn, fits};
use crate::functions::find_calls;
use crate::limit::{on_query_thread, over_query_limit};
use crate::order::{Reads, order_views};
use crate::run::{RunContext, TimestampUs};
use crate::session::{BatchRuntime, BatchSession};

const VALIDATION_POOL_BYTES: usize = 64 * 1024 * 1024;
const VALIDATION_TIME_US: i64 = 60_000_000;

/// What a batch query may read under one name.
#[derive(Clone, Debug)]
pub enum InputSchema {
    /// The relation exists; these are its columns.
    Known(SchemaRef),
    /// Declared, but with no Stage 1 relation (a StreamQuery or Operational table).
    NoRelation(&'static str),
}

impl InputSchema {
    /// An Operational table reads through its Iceberg mirror like a Lake input (P12.38
    /// D-CDC11). `None`: no mirror is readable yet, so the table has no relation.
    #[must_use]
    pub fn operational(mirror: Option<SchemaRef>) -> Self {
        mirror.map_or(Self::NoRelation("Operational"), Self::Known)
    }
}

/// Why a query was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckKind {
    /// `detail` names a relation that is not an input.
    Unknown,
    /// `detail` names an input with no Stage 1 relation.
    NoRelation,
    /// `detail` is the compile or planner message.
    Invalid,
    /// `detail` names the declared column the planned output does not match.
    OutputMismatch,
    /// `detail` is a shape refusal: a name, an upsert key, a self-read or a construct that
    /// is not allowed.
    Shape,
}

/// The platform's own relation for batch runs; no batch table may take the name.
const RESERVED_TABLE: &str = "runs";

/// The first refused query. `table` is the batch table or view; `detail` per [`CheckKind`].
#[derive(Debug, thiserror::Error)]
#[error("table `{table}`: {detail}")]
pub struct CheckError {
    /// Table or view whose query was refused.
    pub table: String,
    /// Relation name or message, per `kind`.
    pub detail: String,
    /// Refusal class.
    pub kind: CheckKind,
}

/// One batch table's authored query.
#[derive(Clone, Debug)]
pub struct CheckedTable {
    /// Batch output label.
    pub name: String,
    /// Authored SQL.
    pub sql: String,
    /// Declared output columns, when the author gave them.
    pub columns: Option<Vec<DeclaredColumn>>,
    /// Upsert key columns; each must be an output column.
    pub upsert: Vec<String>,
}

/// One batch workflow's tables.
#[derive(Clone, Debug)]
pub struct CheckedWorkflow {
    /// Workflow name.
    pub name: String,
    /// Workflows its author says run first (`needs`).
    pub needs: Vec<String>,
    /// Tables in authored order.
    pub tables: Vec<CheckedTable>,
}

/// One materialized view's authored query.
#[derive(Clone, Debug)]
pub struct CheckedView {
    /// View name, which is its table's name.
    pub name: String,
    /// Authored SQL.
    pub sql: String,
    /// Declared columns.
    pub columns: Vec<DeclaredColumn>,
}

/// One column of a checked input.
#[derive(Clone, Debug)]
pub struct InputColumn {
    /// Column name.
    pub name: String,
    /// Column type.
    pub ty: BatchType,
}

/// Arrow schema of an input, every field nullable.
#[must_use]
pub fn input_schema(columns: &[InputColumn]) -> SchemaRef {
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Field::new(&c.name, c.ty.arrow(), true))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Refuse, before any planning, a reserved or repeated table name within a
/// workflow, an empty upsert key and a query with more than 500 operators or 5,000 tokens.
///
/// # Errors
///
/// The first [`CheckError`], kind [`CheckKind::Shape`].
pub fn check_shapes(workflows: &[CheckedWorkflow]) -> Result<(), CheckError> {
    for workflow in workflows {
        let mut seen = BTreeSet::new();
        for table in &workflow.tables {
            let refuse = |why: &str| shape(&workflow.name, &table.name, why);
            if table.name == RESERVED_TABLE {
                return Err(refuse("name is reserved for the platform's own table"));
            }
            if !seen.insert(table.name.as_str()) {
                return Err(refuse("name is used twice in this workflow"));
            }
            if table.upsert.is_empty() {
                return Err(refuse("upsert_constraints is empty"));
            }
            if let Some(why) = over_query_limit(&table.sql) {
                return Err(refuse(&why));
            }
        }
    }
    Ok(())
}

/// Refuse, before any planning, a repeated view name, a query with more than 500 operators
/// or 5,000 tokens, and `$run.previous_time`,
/// `$group` and `WINDOW_LIMIT`: a query that read only new rows would erase the others
/// (P12.46 SA7).
///
/// # Errors
///
/// The first [`CheckError`], kind [`CheckKind::Shape`].
pub fn check_view_shapes(views: &[CheckedView]) -> Result<(), CheckError> {
    let mut seen = BTreeSet::new();
    for view in views {
        if !seen.insert(view.name.as_str()) {
            return Err(refused(&view.name, "name is used by two views".to_owned()));
        }
        if let Some(why) = over_query_limit(&view.sql) {
            return Err(refused(&view.name, why));
        }
        if let Some(construct) = new_rows_construct(&view.sql) {
            let why =
                format!("`{construct}` is not allowed: a view reads all its rows at each refresh");
            return Err(refused(&view.name, why));
        }
    }
    Ok(())
}

/// The first construct in `sql` that selects the rows since an earlier run.
fn new_rows_construct(sql: &str) -> Option<String> {
    let mut env = run_env(&validation_context());
    env.remove("run.previous_time");
    match substitute(sql, &env) {
        Err(EnvError::Unbound { name })
            if name == "run.previous_time" || name.starts_with("group.") =>
        {
            Some(format!("${name}"))
        }
        // Any other unbound name is the compile step's to report.
        _ => (!find_calls(sql, "WINDOW_LIMIT").is_empty()).then(|| "WINDOW_LIMIT".to_owned()),
    }
}

fn shape(workflow: &str, table: &str, why: &str) -> CheckError {
    refused(table, format!("workflow `{workflow}`: {why}"))
}

fn refused(table: &str, detail: String) -> CheckError {
    CheckError {
        table: table.to_owned(),
        detail,
        kind: CheckKind::Shape,
    }
}

/// Plan every table of every workflow against `inputs`. A workflow is planned after those it
/// `needs` or reads, and its tables in dataflow order. A planned table's output is an input to
/// the tables after it.
///
/// A `PIVOT` plans only with real rows (its columns are the values found at
/// run time). Its inner statement is planned; a table that reads its output
/// is not, because its columns are unknown. A table that reads itself is refused.
///
/// # Errors
///
/// The first [`CheckError`]: a cycle of tables or of workflows, a self-read, an upsert column missing
/// from the output, a compile failure, an unknown or relation-less input, or
/// a planner message.
pub async fn check_queries(
    workflows: &[CheckedWorkflow],
    inputs: &BTreeMap<String, InputSchema>,
) -> Result<(), CheckError> {
    let (workflows, inputs) = (workflows.to_vec(), inputs.clone());
    on_query_thread(move || async move { plan_workflows(&workflows, &inputs).await })
        .await
        .unwrap_or_else(|| Err(planning_failed()))
}

/// [`check_queries`] on the query thread.
async fn plan_workflows(
    workflows: &[CheckedWorkflow],
    inputs: &BTreeMap<String, InputSchema>,
) -> Result<(), CheckError> {
    let (session, mut known) = validation_session(inputs)?;
    let mut opaque = BTreeSet::new();
    let compiled = workflows
        .iter()
        .map(compile_workflow)
        .collect::<Result<Vec<_>, _>>()?;
    for index in workflow_order(workflows, &compiled)? {
        let (workflow, plans) = (&workflows[index], &compiled[index]);
        let order = order_by_dataflow(plans).map_err(|cycle| {
            let table = cycle.tables.first().cloned().unwrap_or_default();
            invalid(&table, cycle.to_string())
        })?;
        for index in order {
            let plan = &plans[index];
            for relation in &plan.relations {
                if *relation == plan.table {
                    return Err(shape(&workflow.name, &plan.table, "table reads itself"));
                }
                if known.contains(relation) || opaque.contains(relation) {
                    continue;
                }
                return Err(missing_relation(&plan.table, relation, inputs));
            }
            let reads_unplannable = plan.relations.iter().any(|r| opaque.contains(r));
            let declared = declared_of(&workflow.tables, &plan.table);
            let mut schema = None;
            if !reads_unplannable {
                let planned = plan_one(&session, &plan.table, &plan.sql)
                    .await
                    .map_err(|err| match err.kind {
                        CheckKind::Shape => shape(&workflow.name, &plan.table, &err.detail),
                        _ => err,
                    })?;
                if plan.pivot.is_none() {
                    if let Some(columns) = declared {
                        check_declared(&plan.table, &planned, columns)?;
                    }
                    schema = Some(planned);
                }
            }
            let schema = match (schema, declared) {
                (Some(planned), _) => planned,
                (None, Some(columns)) => declared_schema(columns),
                (None, None) => {
                    opaque.insert(plan.table.clone());
                    continue;
                }
            };
            let table = &workflow.tables[index];
            if let Some(missing) = table
                .upsert
                .iter()
                .find(|c| schema.field_with_name(c).is_err())
            {
                let why = format!("upsert constraint `{missing}` is not an output column");
                return Err(shape(&workflow.name, &plan.table, &why));
            }
            register(&session, &plan.table, &schema).map_err(|err| invalid(&plan.table, err))?;
            known.insert(plan.table.clone());
        }
    }
    Ok(())
}

/// Plan every view against `inputs`, after [`check_view_shapes`]. A view is planned after
/// the views it reads, which its readers see with their declared columns.
///
/// A `PIVOT` plans only with real rows, so only its inner statement is planned here.
///
/// # Errors
///
/// The first [`CheckError`]: a shape refusal, a compile failure, a view that reads itself or a
/// cycle of views, an unknown or relation-less input, a planner message, or a result that does
/// not fit the declared columns.
pub async fn check_view_queries(
    views: &[CheckedView],
    inputs: &BTreeMap<String, InputSchema>,
) -> Result<(), CheckError> {
    check_view_shapes(views)?;
    let (views, inputs) = (views.to_vec(), inputs.clone());
    on_query_thread(move || async move { plan_views(&views, &inputs).await })
        .await
        .unwrap_or_else(|| Err(planning_failed()))
}

/// A panic while planning, or no thread to plan on: a refusal, not a crash.
fn planning_failed() -> CheckError {
    invalid(
        "",
        "a query in this document could not be planned".to_owned(),
    )
}

/// [`check_view_queries`] on the query thread.
async fn plan_views(
    views: &[CheckedView],
    inputs: &BTreeMap<String, InputSchema>,
) -> Result<(), CheckError> {
    let (session, mut known) = validation_session(inputs)?;
    let ctx = validation_context();
    let plans = views
        .iter()
        .map(|v| compile(&v.name, &v.sql, &ctx).map_err(|err| invalid(&v.name, err.to_string())))
        .collect::<Result<Vec<_>, _>>()?;
    let reads: Vec<BTreeSet<String>> = plans
        .iter()
        .map(|p| p.relations.iter().cloned().collect())
        .collect();
    let nodes: Vec<_> = views
        .iter()
        .zip(&reads)
        .map(|(view, reads)| Reads {
            name: &view.name,
            reads,
        })
        .collect();
    let order = order_views(&nodes).map_err(|cycle| {
        let view = cycle.views.first().map_or("", String::as_str);
        invalid(view, cycle.to_string())
    })?;
    for index in order {
        let (view, plan) = (&views[index], &plans[index]);
        if let Some(relation) = plan.relations.iter().find(|r| !known.contains(*r)) {
            return Err(missing_relation(&view.name, relation, inputs));
        }
        let planned = plan_one(&session, &view.name, &plan.sql).await?;
        if plan.pivot.is_none() {
            check_declared(&view.name, &planned, &view.columns)?;
        }
        register(&session, &view.name, &declared_schema(&view.columns))
            .map_err(|err| invalid(&view.name, err))?;
        known.insert(view.name.clone());
    }
    Ok(())
}

/// A session with every known input registered, and the names of those inputs.
fn validation_session(
    inputs: &BTreeMap<String, InputSchema>,
) -> Result<(BatchSession, BTreeSet<String>), CheckError> {
    let session = BatchSession::build(
        &BatchRuntime::new(VALIDATION_POOL_BYTES),
        &validation_context(),
    )
    .map_err(|err| invalid("", err.to_string()))?;
    let mut known = BTreeSet::new();
    for (name, input) in inputs {
        if let InputSchema::Known(schema) = input {
            register(&session, name, schema).map_err(|err| invalid(name, err))?;
            known.insert(name.clone());
        }
    }
    Ok((session, known))
}

fn missing_relation(
    table: &str,
    relation: &str,
    inputs: &BTreeMap<String, InputSchema>,
) -> CheckError {
    CheckError {
        table: table.to_owned(),
        detail: relation.to_owned(),
        kind: match inputs.get(relation) {
            Some(InputSchema::NoRelation(_)) => CheckKind::NoRelation,
            _ => CheckKind::Unknown,
        },
    }
}

/// Each table's plan.
fn compile_workflow(workflow: &CheckedWorkflow) -> Result<Vec<QueryPlan>, CheckError> {
    let ctx = validation_context();
    workflow
        .tables
        .iter()
        .map(|t| compile(&t.name, &t.sql, &ctx).map_err(|err| invalid(&t.name, err.to_string())))
        .collect()
}

/// The indices of `workflows`, each after those it `needs` or reads.
fn workflow_order(
    workflows: &[CheckedWorkflow],
    compiled: &[Vec<QueryPlan>],
) -> Result<Vec<usize>, CheckError> {
    let nodes: Vec<_> = workflows
        .iter()
        .zip(compiled)
        .map(|(workflow, plans)| WorkflowNode {
            name: &workflow.name,
            needs: &workflow.needs,
            writes: plans.iter().map(|p| p.table.clone()).collect(),
            reads: plans.iter().flat_map(|p| p.relations.clone()).collect(),
        })
        .collect();
    let cycle = match workflow_dag(&nodes) {
        Ok((dag, None)) => return Ok(dag.order()),
        Ok((_, Some(cycle))) | Err(cycle) => cycle,
    };
    let walk: Vec<_> = cycle.nodes().iter().map(|&i| &workflows[i]).collect();
    let names: Vec<_> = walk.iter().map(|w| w.name.as_str()).collect();
    let table = walk
        .first()
        .and_then(|w| w.tables.first())
        .map_or("", |t| t.name.as_str());
    Err(invalid(
        table,
        format!(
            "workflow cycle {} (each one reads or `needs` the next)",
            names.join(" ")
        ),
    ))
}

fn declared_of<'a>(tables: &'a [CheckedTable], name: &str) -> Option<&'a [DeclaredColumn]> {
    tables
        .iter()
        .find(|t| t.name == name)
        .and_then(|t| t.columns.as_deref())
}

/// The declared columns as the schema readers plan against.
fn declared_schema(columns: &[DeclaredColumn]) -> SchemaRef {
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Field::new(&c.name, c.ty.arrow(), true))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Declared names equal planned names, and each planned type fits (CY-L3).
fn check_declared(
    table: &str,
    planned: &SchemaRef,
    declared: &[DeclaredColumn],
) -> Result<(), CheckError> {
    let mismatch = |detail: String| CheckError {
        table: table.to_owned(),
        detail,
        kind: CheckKind::OutputMismatch,
    };
    for field in planned.fields() {
        let Some(column) = declared.iter().find(|c| c.name == *field.name()) else {
            return Err(mismatch(format!(
                "output column `{}` is not declared; declare it in `columns`",
                field.name()
            )));
        };
        fits(field.data_type(), column.ty).map_err(|lossy| {
            mismatch(format!(
                "column `{}` is {} but declared {}; cast in the query",
                column.name, lossy.source, lossy.dest
            ))
        })?;
    }
    match declared
        .iter()
        .find(|c| planned.field_with_name(&c.name).is_err())
    {
        Some(column) => Err(mismatch(format!(
            "declared column `{}` is not in the query output; remove it or select it",
            column.name
        ))),
        None => Ok(()),
    }
}

/// Plan `sql` and refuse it when a rerun could write other rows (P3.1 D11): a
/// function that is not `Immutable`, or a join with no condition.
async fn plan_one(session: &BatchSession, table: &str, sql: &str) -> Result<SchemaRef, CheckError> {
    let options = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    let frame = session
        .ctx
        .sql_with_options(sql, options)
        .await
        .map_err(|err| invalid(table, err.to_string()))?;
    // The unoptimized plan: the optimizer folds `now()` into a literal.
    if let Some(function) = non_immutable_function(frame.logical_plan()) {
        let why = format!(
            "query calls `{function}`, which is not deterministic; \
             take time from the $run.time placeholder"
        );
        return Err(refused(table, why));
    }
    // After the optimizer, so a comma join with a matching WHERE already has its condition.
    let optimized = session
        .ctx
        .state()
        .optimize(frame.logical_plan())
        .map_err(|err| invalid(table, err.to_string()))?;
    if has_unconditioned_join(&optimized) {
        return Err(refused(
            table,
            "query has a join with no condition".to_owned(),
        ));
    }
    Ok(Arc::clone(frame.schema().inner()))
}

/// The first scalar function in `plan`, subqueries included, whose volatility is
/// not `Immutable`. The registry decides, so a DataFusion upgrade needs no list edit.
/// shortcut: aggregate and window functions are not checked; none is volatile in datafusion 54.
fn non_immutable_function(plan: &LogicalPlan) -> Option<String> {
    let mut found = None;
    let walked = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|e| {
                if let Expr::ScalarFunction(call) = e
                    && call.func.signature().volatility != Volatility::Immutable
                {
                    found = Some(call.func.name().to_owned());
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(if found.is_some() {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    debug_assert!(walked.is_ok(), "the walk closures never fail");
    found
}

fn has_unconditioned_join(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let walked = plan.apply_with_subqueries(|node| {
        found =
            matches!(node, LogicalPlan::Join(join) if join.on.is_empty() && join.filter.is_none());
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    debug_assert!(walked.is_ok(), "the walk closure never fails");
    found
}

fn register(session: &BatchSession, name: &str, schema: &SchemaRef) -> Result<(), String> {
    let provider =
        MemTable::try_new(Arc::clone(schema), vec![vec![]]).map_err(|e| e.to_string())?;
    session
        .org
        .register_table(name.to_owned(), Arc::new(provider))
        .map_err(|e| e.to_string())?;
    Ok(())
}

fn invalid(table: &str, detail: String) -> CheckError {
    CheckError {
        table: table.to_owned(),
        detail,
        kind: CheckKind::Invalid,
    }
}

/// One fixed context.
fn validation_context() -> RunContext {
    let time = TimestampUs::new(VALIDATION_TIME_US).expect("60 s after the epoch is renderable");
    RunContext {
        run_id: Uuid::nil(),
        time,
        previous_time: TimestampUs::EPOCH,
    }
}

// REBUILT FROM CHAT TRANSCRIPT after an accidental `git checkout` (code above is
// verbatim; the original tests below line ~420 were not recoverable).
#[cfg(test)]
mod tests {
    use super::*;
    use crate::limit::{MAX_OPERATORS, MAX_QUERY_TOKENS, tokens};
    use arrow::datatypes::{DataType, TimeUnit};

    fn cols(spec: &[(&str, BatchType)]) -> SchemaRef {
        let columns: Vec<_> = spec
            .iter()
            .map(|(name, ty)| InputColumn {
                name: (*name).to_owned(),
                ty: *ty,
            })
            .collect();
        input_schema(&columns)
    }

    fn inputs() -> BTreeMap<String, InputSchema> {
        let execution = cols(&[
            ("ts", BatchType::Timestamp),
            ("machine_id", BatchType::Text),
            ("execution", BatchType::Text),
            ("duration", BatchType::DoublePrecision),
            ("batch_id", BatchType::Text),
        ]);
        BTreeMap::from([
            ("execution".to_owned(), InputSchema::Known(execution)),
            (
                "runs".to_owned(),
                InputSchema::Known(cols(&[
                    ("run_id", BatchType::Text),
                    ("time", BatchType::Timestamp),
                ])),
            ),
            ("events".to_owned(), InputSchema::NoRelation("StreamQuery")),
        ])
    }

    fn workflow(tables: &[(&str, &str)]) -> Vec<CheckedWorkflow> {
        vec![CheckedWorkflow {
            name: "w".to_owned(),
            needs: Vec::new(),
            tables: tables
                .iter()
                .map(|(name, sql)| CheckedTable {
                    name: (*name).to_owned(),
                    sql: (*sql).to_owned(),
                    columns: None,
                    upsert: Vec::new(),
                })
                .collect(),
        }]
    }

    fn keyed(name: &str, sql: &str, upsert: &[&str]) -> Vec<CheckedWorkflow> {
        let mut workflows = workflow(&[(name, sql)]);
        workflows[0].tables[0].upsert = upsert.iter().map(|c| (*c).to_owned()).collect();
        workflows
    }

    fn refusal(err: &CheckError, parts: &[&str]) {
        assert_eq!(err.kind, CheckKind::Shape);
        let text = err.to_string();
        for part in parts {
            assert!(text.contains(part), "{text}");
        }
    }

    #[tokio::test]
    async fn refuses_an_upsert_constraint_that_is_not_an_output_column() {
        let sql = "SELECT machine_id, SUM(duration) AS total FROM execution GROUP BY machine_id";
        let ok = check_queries(&keyed("t", sql, &["machine_id"]), &inputs()).await;
        assert!(ok.is_ok(), "{ok:?}");

        let err = check_queries(&keyed("t", sql, &["nope"]), &inputs())
            .await
            .unwrap_err();
        refusal(&err, &["workflow `w`", "table `t`", "`nope`"]);
        let aliased = check_queries(
            &keyed(
                "t",
                "SELECT machine_id AS m FROM execution",
                &["machine_id"],
            ),
            &inputs(),
        )
        .await
        .unwrap_err();
        refusal(&aliased, &["`machine_id`"]);
    }

    #[test]
    fn refuses_empty_upsert_duplicate_and_reserved_names() {
        let empty = check_shapes(&keyed("t", "SELECT 1", &[])).unwrap_err();
        refusal(&empty, &["workflow `w`", "table `t`", "empty"]);

        let mut twice = keyed("t", "SELECT 1", &["a"]);
        let first = twice[0].tables[0].clone();
        twice[0].tables.push(first);
        refusal(
            &check_shapes(&twice).unwrap_err(),
            &["workflow `w`", "`t`", "twice"],
        );

        let reserved = check_shapes(&keyed("runs", "SELECT 1", &["a"])).unwrap_err();
        refusal(&reserved, &["workflow `w`", "`runs`", "reserved"]);

        assert!(check_shapes(&keyed("t", "SELECT 1", &["a"])).is_ok());
    }

    #[tokio::test]
    async fn refuses_a_table_that_reads_itself() {
        let err = check_queries(
            &keyed("t", "SELECT machine_id FROM t", &["machine_id"]),
            &inputs(),
        )
        .await
        .unwrap_err();
        refusal(&err, &["workflow `w`", "table `t`", "reads itself"]);
    }

    /// A workflow with one table keyed on `machine_id`.
    fn single(name: &str, needs: &[&str], table: &str, sql: &str) -> CheckedWorkflow {
        CheckedWorkflow {
            name: name.to_owned(),
            needs: needs.iter().map(|n| (*n).to_owned()).collect(),
            tables: vec![CheckedTable {
                name: table.to_owned(),
                sql: sql.to_owned(),
                columns: None,
                upsert: vec!["machine_id".to_owned()],
            }],
        }
    }

    #[tokio::test]
    async fn plans_a_reader_listed_before_the_workflow_that_writes_its_input() {
        let totals = single(
            "z_totals",
            &[],
            "totals",
            "SELECT machine_id FROM execution WHERE machine_id = 'machine-1'",
        );
        let workflows = [
            single("a_top", &[], "top", "SELECT machine_id FROM totals"),
            totals,
        ];

        let result = check_queries(&workflows, &inputs()).await;

        assert!(result.is_ok(), "{result:?}");
    }

    #[tokio::test]
    async fn refuses_a_cycle_across_workflows_and_names_it() {
        let from_execution = "SELECT machine_id FROM execution";
        // No table reads itself or its reader; only the two workflows do.
        let mut by_reads = [
            single("a", &[], "a_one", "SELECT machine_id FROM b_one"),
            single("b", &[], "b_one", from_execution),
        ];
        let second = single("b", &[], "b_two", "SELECT machine_id FROM a_two").tables;
        by_reads[1].tables.extend(second);
        let second = single("a", &[], "a_two", from_execution).tables;
        by_reads[0].tables.extend(second);
        let by_needs_and_read = [
            single("a", &[], "a_one", "SELECT machine_id FROM b_one"),
            single("b", &["a"], "b_one", from_execution),
        ];
        let by_needs = [
            single("a", &["b"], "a_one", from_execution),
            single("b", &["a"], "b_one", from_execution),
        ];

        for workflows in [&by_reads, &by_needs_and_read, &by_needs] {
            let err = check_queries(workflows, &inputs()).await.unwrap_err();
            assert_eq!(err.kind, CheckKind::Invalid);
            let text = err.to_string();
            // The walk starts at whichever workflow closed it.
            assert!(
                text.contains("workflow cycle a b a") || text.contains("workflow cycle b a b"),
                "{text}"
            );
        }
    }

    #[tokio::test]
    async fn a_reader_listed_before_another_workflows_pivot_is_not_planned() {
        let workflows = [
            single("a_after", &[], "after", "SELECT anything FROM wide"),
            single(
                "z_wide",
                &[],
                "wide",
                "PIVOT (SELECT batch_id, machine_id, execution, duration FROM execution) ON execution USING SUM(duration) GROUP BY batch_id, machine_id",
            ),
        ];
        // The pivot's columns are unknown, so neither upsert key is checked against them.
        let result = check_queries(&workflows, &inputs()).await;

        assert!(result.is_ok(), "{result:?}");
    }

    async fn check(tables: &[(&str, &str)]) -> Result<(), CheckError> {
        check_queries(&workflow(tables), &inputs()).await
    }

    #[tokio::test]
    async fn plans_lake_runs_cte_alias_and_earlier_output() {
        let result = check(&[
            (
                "totals",
                "SELECT machine_id, SUM(duration) AS total FROM execution GROUP BY machine_id",
            ),
            (
                "later",
                "SELECT t.machine_id FROM totals t JOIN runs b ON b.run_id = t.machine_id",
            ),
            (
                "cte",
                "WITH x AS (SELECT machine_id FROM execution) SELECT x.machine_id FROM x",
            ),
        ])
        .await;

        assert!(result.is_ok(), "{result:?}");
    }

    #[tokio::test]
    async fn plans_pivot_state_duration_and_run_placeholders() {
        let result = check(&[
            (
                "wide",
                "PIVOT (SELECT batch_id, machine_id, execution, duration FROM execution WHERE machine_id = 'machine-1' AND batch_id = $run.id) ON execution USING SUM(duration) GROUP BY batch_id, machine_id",
            ),
            ("windowed", "SELECT ts, machine_id FROM execution WHERE ts >= $run.previous_time AND ts < $run.time"),
            ("dwell", "SELECT ts, machine_id, STATE_DURATION(ts, machine_id) AS dwell FROM execution"),
        ])
        .await;

        assert!(result.is_ok(), "{result:?}");
    }

    #[tokio::test]
    async fn refuses_an_unknown_table_a_no_relation_input_and_an_unknown_column() {
        let unknown = check(&[("a", "SELECT x FROM nowhere")]).await.unwrap_err();
        let none = check(&[("a", "SELECT x FROM events")]).await.unwrap_err();
        let column = check(&[("a", "SELECT nope FROM execution")])
            .await
            .unwrap_err();

        assert_eq!(
            (unknown.kind, unknown.detail.as_str()),
            (CheckKind::Unknown, "nowhere")
        );
        assert_eq!(
            (none.kind, none.detail.as_str()),
            (CheckKind::NoRelation, "events")
        );
        assert_eq!(
            (column.kind, column.table.as_str()),
            (CheckKind::Invalid, "a")
        );
    }

    #[tokio::test]
    async fn an_operational_input_is_known_with_a_mirror_and_no_relation_without() {
        let columns = cols(&[("id", BatchType::BigInt), ("name", BatchType::Text)]);
        let sql = [("a", "SELECT id, name FROM orders")];
        let run = |orders: InputSchema| {
            let mut all = inputs();
            all.insert("orders".to_owned(), orders);
            async move { check_queries(&workflow(&sql), &all).await }
        };

        run(InputSchema::operational(Some(columns)))
            .await
            .expect("a mirror is a Lake input");
        let none = run(InputSchema::operational(None)).await.unwrap_err();
        assert_eq!(
            (none.kind, none.detail.as_str()),
            (CheckKind::NoRelation, "orders")
        );
    }

    #[tokio::test]
    async fn a_reader_of_a_pivot_output_is_not_planned() {
        let result = check(&[
            (
                "wide",
                "PIVOT (SELECT batch_id, machine_id, execution, duration FROM execution) ON execution USING SUM(duration) GROUP BY batch_id, machine_id",
            ),
            ("after", "SELECT anything FROM wide"),
        ])
        .await;

        assert!(result.is_ok(), "{result:?}");
    }

    fn declared(spec: &[(&str, BatchType)]) -> Vec<DeclaredColumn> {
        spec.iter()
            .map(|(name, ty)| DeclaredColumn {
                name: (*name).to_owned(),
                ty: *ty,
                nullable: true,
            })
            .collect()
    }

    async fn check_declared_tables(
        tables: &[(&str, &str, Option<Vec<DeclaredColumn>>)],
    ) -> Result<(), CheckError> {
        let workflows = vec![CheckedWorkflow {
            name: "w".to_owned(),
            needs: Vec::new(),
            tables: tables
                .iter()
                .map(|(name, sql, columns)| CheckedTable {
                    name: (*name).to_owned(),
                    sql: (*sql).to_owned(),
                    columns: columns.clone(),
                    upsert: Vec::new(),
                })
                .collect(),
        }];
        check_queries(&workflows, &inputs()).await
    }

    #[tokio::test]
    async fn ct_batch_declared_mismatch() {
        let total = Some(declared(&[("total", BatchType::DoublePrecision)]));
        let ok = check_declared_tables(&[(
            "daily",
            "SELECT CAST(1.5 AS DOUBLE) AS total",
            total.clone(),
        )])
        .await;
        assert!(ok.is_ok(), "{ok:?}");

        let err = check_declared_tables(&[(
            "daily",
            "SELECT CAST(1.5 AS DECIMAL(10,2)) AS total",
            total,
        )])
        .await
        .unwrap_err();
        assert_eq!(err.kind, CheckKind::OutputMismatch);
        let text = err.to_string();
        for part in ["daily", "total", "Decimal128", "double precision"] {
            assert!(text.contains(part), "{text}");
        }
    }

    #[tokio::test]
    async fn ct_batch_declared_names_must_match() {
        let two = "SELECT 1 AS a, 2 AS b";
        let cols = |names: &[&str]| {
            Some(declared(
                &names
                    .iter()
                    .map(|n| (*n, BatchType::BigInt))
                    .collect::<Vec<_>>(),
            ))
        };
        let ok = check_declared_tables(&[("t", two, cols(&["a", "b"]))]).await;
        assert!(ok.is_ok(), "{ok:?}");
        let extra_output = check_declared_tables(&[("t", two, cols(&["a"]))]).await;
        assert_eq!(extra_output.unwrap_err().kind, CheckKind::OutputMismatch);
        let extra_declared =
            check_declared_tables(&[("t", "SELECT 1 AS a", cols(&["a", "c"]))]).await;
        assert_eq!(extra_declared.unwrap_err().kind, CheckKind::OutputMismatch);
    }

    #[tokio::test]
    async fn ct_batch_unplannable_declared_feeds_readers() {
        let pivot = "PIVOT (SELECT batch_id, machine_id, execution, duration FROM execution) ON execution USING SUM(duration) GROUP BY batch_id, machine_id";
        let wide = Some(declared(&[("x", BatchType::BigInt)]));
        let reads_x = check_declared_tables(&[
            ("wide", pivot, wide.clone()),
            ("after", "SELECT x FROM wide", None),
        ])
        .await;
        assert!(reads_x.is_ok(), "{reads_x:?}");
        let reads_nope = check_declared_tables(&[
            ("wide", pivot, wide),
            ("after", "SELECT nope FROM wide", None),
        ])
        .await;
        assert_eq!(reads_nope.unwrap_err().kind, CheckKind::Invalid);
    }

    #[test]
    fn ct_batch_input_schema_nine_types() {
        use BatchType::*;
        let all = [
            Integer,
            BigInt,
            DoublePrecision,
            Text,
            Varchar,
            Boolean,
            Bytea,
            Timestamp,
            Timestamptz,
        ];
        let columns: Vec<_> = all
            .iter()
            .enumerate()
            .map(|(n, ty)| InputColumn {
                name: format!("c{n}"),
                ty: *ty,
            })
            .collect();
        let schema = input_schema(&columns);
        let types: Vec<_> = schema
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        assert_eq!(types[6], DataType::Binary);
        assert_eq!(types[7], DataType::Timestamp(TimeUnit::Microsecond, None));
        assert_eq!(
            types[8],
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(types.len(), 9);
    }

    #[test]
    fn refuses_a_100000_term_chain_before_any_parse() {
        let sql = format!(
            "SELECT id FROM lake WHERE {}",
            vec!["id = 1"; 100_000].join(" OR ")
        );
        let start = std::time::Instant::now();
        let err = check_shapes(&keyed("r23", &sql, &["id"])).unwrap_err();
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
        refusal(&err, &["workflow `w`", "table `r23`", "operators"]);
    }

    #[tokio::test]
    async fn refuses_2000_nested_parentheses_in_bounded_time() {
        let sql = format!("SELECT {}1{} AS id", "(".repeat(2000), ")".repeat(2000));
        let start = std::time::Instant::now();
        let err = check_queries(&keyed("r24", &sql, &["id"]), &inputs())
            .await
            .unwrap_err();
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
        assert_eq!((err.kind, err.table.as_str()), (CheckKind::Invalid, "r24"));
    }

    /// `SELECT 1|1|..|1 AS a`: 2 tokens a term, and `select`, `as`, `a`.
    fn chain(op: &str, terms: usize) -> String {
        format!("SELECT {} AS a", vec!["1"; terms].join(op))
    }

    /// `SELECT 1 AS a UNION ALL SELECT 1 ..`: 4 tokens a select.
    fn unions(selects: usize) -> String {
        let rest = " UNION ALL SELECT 1".repeat(selects - 1);
        format!("SELECT 1 AS a{rest}")
    }

    // `|` and `UNION ALL` are not operators, so only the token limit holds them: these plan
    // the deepest trees it lets through, from a 2 MiB test thread.
    #[tokio::test]
    async fn plans_each_deep_shape_at_the_token_limit_and_refuses_it_over() {
        let terms = (MAX_QUERY_TOKENS - 2) / 2;
        let selects = MAX_QUERY_TOKENS / 4;
        for (at, over) in [
            (chain("|", terms), chain("|", terms + 1)),
            (unions(selects), unions(selects + 1)),
        ] {
            assert_eq!(tokens(&at).map(|t| t.len()), Some(MAX_QUERY_TOKENS));
            let planned = check_queries(&keyed("t", &at, &["a"]), &inputs()).await;
            assert!(planned.is_ok(), "{at:.40}: {planned:?}");

            let err = check_queries(&keyed("t", &over, &["a"]), &inputs())
                .await
                .unwrap_err();
            assert_eq!(err.kind, CheckKind::Invalid);
            assert!(err.detail.contains("tokens; the limit is"), "{err}");
        }
        let words = "x ".repeat(MAX_QUERY_TOKENS + 1);
        let err = check_shapes(&keyed("t", &words, &["a"])).unwrap_err();
        refusal(&err, &["tokens; the limit is"]);
    }

    #[tokio::test]
    async fn view_check_refuses_an_uncounted_chain_over_the_token_limit() {
        let views = [view("v", &chain("|", MAX_QUERY_TOKENS))];

        let err = check_view_queries(&views, &inputs()).await.unwrap_err();

        refusal(&err, &["table `v`", "tokens; the limit is"]);
    }

    #[tokio::test]
    async fn plans_a_query_at_the_operator_limit_on_a_test_thread() {
        let or_chain = vec!["true"; MAX_OPERATORS].join(" OR ");
        let sum = vec!["1"; MAX_OPERATORS].join(" + ");
        for expr in [or_chain, sum] {
            let sql = format!("SELECT machine_id FROM execution WHERE CAST({expr} AS BOOLEAN)");
            let workflows = keyed("t", &sql, &["machine_id"]);
            assert!(check_shapes(&workflows).is_ok(), "{expr:.40}");
            let planned = check_queries(&workflows, &inputs()).await;
            assert!(planned.is_ok(), "{planned:?}");
        }
        let over = vec!["true"; MAX_OPERATORS + 2].join(" OR ");
        let sql = format!("SELECT machine_id FROM execution WHERE {over}");
        assert!(check_shapes(&keyed("t", &sql, &["machine_id"])).is_err());
    }

    #[tokio::test]
    async fn refuses_a_prefix_chain_cleanly_past_the_parser_limit() {
        let sql = format!(
            "SELECT machine_id FROM execution WHERE {}true",
            "NOT ".repeat(100)
        );
        let workflows = keyed("t", &sql, &["machine_id"]);
        assert!(check_shapes(&workflows).is_ok());
        let err = check_queries(&workflows, &inputs()).await.unwrap_err();
        assert_eq!(err.kind, CheckKind::Invalid);
    }

    #[tokio::test]
    async fn refuses_a_function_that_is_not_immutable() {
        for (call, name) in [
            ("random()", "random"),
            ("now()", "now"),
            ("current_date()", "current_date"),
            ("uuid()", "uuid"),
        ] {
            let sql = format!("SELECT machine_id, {call} AS v FROM execution");
            let err = check_queries(&keyed("t", &sql, &["machine_id"]), &inputs())
                .await
                .unwrap_err();
            refusal(
                &err,
                &["workflow `w`", "table `t`", name, "not deterministic"],
            );
        }
        let nested = "SELECT machine_id FROM execution WHERE duration > (SELECT random())";
        let err = check_queries(&keyed("t", nested, &["machine_id"]), &inputs())
            .await
            .unwrap_err();
        refusal(&err, &["`random`"]);
    }

    #[tokio::test]
    async fn refuses_a_join_with_no_condition() {
        for sql in [
            "SELECT a.machine_id FROM execution a CROSS JOIN runs b",
            "SELECT a.machine_id FROM execution a, runs b",
            "SELECT a.machine_id FROM execution a JOIN runs b ON true",
            "SELECT a.machine_id FROM execution a, runs b, execution c WHERE a.batch_id = b.run_id",
        ] {
            let err = check_queries(&keyed("t", sql, &["machine_id"]), &inputs())
                .await
                .unwrap_err();
            refusal(
                &err,
                &["workflow `w`", "table `t`", "join with no condition"],
            );
        }
    }

    #[tokio::test]
    async fn plans_a_deterministic_join_with_a_predicate() {
        for sql in [
            "SELECT a.machine_id FROM execution a JOIN runs b ON a.batch_id = b.run_id",
            "SELECT a.machine_id FROM execution a, runs b WHERE a.batch_id = b.run_id",
            "SELECT a.machine_id FROM execution a JOIN runs b ON a.ts < b.time",
            "SELECT machine_id, abs(duration) AS d FROM execution",
        ] {
            let result = check_queries(&keyed("t", sql, &["machine_id"]), &inputs()).await;
            assert!(result.is_ok(), "{sql}: {result:?}");
        }
    }

    fn view(name: &str, sql: &str) -> CheckedView {
        CheckedView {
            name: name.to_owned(),
            sql: sql.to_owned(),
            columns: declared(&[("machine_id", BatchType::Text)]),
        }
    }

    #[tokio::test]
    async fn view_refuses_previous_time_group_and_window_limit_beside_a_valid_query() {
        let valid = view(
            "v",
            "SELECT machine_id FROM execution WHERE ts >= $run.time - interval '1 day' \
             AND batch_id <> $run.id AND machine_id <> 'WINDOW_LIMIT(ts)'",
        );
        assert!(check_view_shapes(std::slice::from_ref(&valid)).is_ok());
        let ok = check_view_queries(&[valid], &inputs()).await;
        assert!(ok.is_ok(), "{ok:?}");

        for (filter, construct) in [
            ("ts >= $run.previous_time", "$run.previous_time"),
            ("machine_id = $group.machine_id", "$group.machine_id"),
            ("window_limit(ts)", "WINDOW_LIMIT"),
        ] {
            let sql = format!("SELECT machine_id FROM execution WHERE {filter}");
            let views = [view("v", &sql)];
            for err in [
                check_view_shapes(&views).unwrap_err(),
                check_view_queries(&views, &inputs()).await.unwrap_err(),
            ] {
                refusal(&err, &["table `v`", construct, "reads all its rows"]);
            }
        }
    }

    #[test]
    fn view_shapes_refuse_a_repeated_name_and_too_many_operators() {
        let one = view("v", "SELECT machine_id FROM execution");
        assert!(check_view_shapes(std::slice::from_ref(&one)).is_ok());
        refusal(
            &check_view_shapes(&[one.clone(), one]).unwrap_err(),
            &["table `v`", "two views"],
        );
        let over = vec!["true"; MAX_OPERATORS + 2].join(" OR ");
        let sql = format!("SELECT machine_id FROM execution WHERE {over}");
        refusal(
            &check_view_shapes(&[view("v", &sql)]).unwrap_err(),
            &["table `v`", "operators"],
        );
    }

    #[tokio::test]
    async fn view_chain_plans_in_any_listing_order_and_a_self_read_or_cycle_is_refused() {
        let chain = [
            view("a_top", "SELECT machine_id FROM b_days"),
            view("b_days", "SELECT machine_id FROM execution"),
        ];
        let ok = check_view_queries(&chain, &inputs()).await;
        assert!(ok.is_ok(), "{ok:?}");

        let own = [view("a", "SELECT machine_id FROM a")];
        let cycle = [
            view("a", "SELECT machine_id FROM b"),
            view("b", "SELECT machine_id FROM a"),
        ];
        for (views, walk) in [
            (&own[..], "view cycle a a"),
            (&cycle[..], "view cycle b a b"),
        ] {
            let err = check_view_queries(views, &inputs()).await.unwrap_err();
            assert_eq!(err.kind, CheckKind::Invalid);
            assert!(err.to_string().contains(walk), "{err}");
        }
    }

    #[tokio::test]
    async fn view_query_must_fit_its_declared_columns_and_read_known_relations() {
        let fit = check_view_queries(&[view("v", "SELECT 1 AS machine_id")], &inputs()).await;
        assert_eq!(fit.unwrap_err().kind, CheckKind::OutputMismatch);
        let unknown = check_view_queries(&[view("v", "SELECT x FROM nowhere")], &inputs()).await;
        assert_eq!(unknown.unwrap_err().kind, CheckKind::Unknown);
        let none = check_view_queries(&[view("v", "SELECT x FROM events")], &inputs()).await;
        assert_eq!(none.unwrap_err().kind, CheckKind::NoRelation);
    }
}
