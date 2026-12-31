// SPDX-License-Identifier: Apache-2.0
//! Function bodies: the D-SF2 check and the render (P12.32 § 1.2).
//!
//! `check_functions` parses each body with `sqlparser` and refuses what D-SF2 refuses,
//! before any write. `CheckedFunctions::render` rewrites each table label to its
//! relation on the checked tree and prints the tree, so Postgres receives what was checked.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;

use sqlparser::ast::{
    DataType, Expr, FromTable, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName,
    ObjectNamePart, Query, Select, SetExpr, Statement, TableAlias, TableAliasWithoutColumns,
    TableFactor, TableObject, TableWithJoins, Value as SqlValue, Visit, VisitMut, Visitor,
    VisitorMut,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use stair_bridge::LogicalType;
use stair_bridge::ObjectName as BridgeName;
use stair_bridge::PgSchema;
use stair_bridge::provision::{
    DefaultDdl, FunctionDdlSpec, ParamDdl, PgRelation as BridgeRelation, ReturnsDdl, Volatility,
};
use stair_catalog::{PgRelation, TableId};
use stair_org::{
    ColumnType, DefaultEntry, FunctionEntry, OrgDocument, ReturnsEntry, TableEntryKind,
    Volatility as OrgVolatility,
};
use stair_wire::{KEYWORD_CALLS, REG_TYPES, function_allowed};

use crate::column_types;
use crate::provision::functions::{BodyRelations, FunctionSql};

/// One refused rule of D-SF2.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum FunctionRule {
    #[error("sql does not parse: {0}")]
    Parse(String),
    #[error("only SELECT, INSERT, UPDATE and DELETE statements are allowed")]
    StatementKind,
    #[error("SELECT ... INTO is not allowed")]
    SelectInto,
    #[error("a stable or immutable function cannot INSERT, UPDATE or DELETE")]
    WriteInNonVolatile,
    #[error("function `{0}` is not allowed")]
    FunctionNotAllowed(String),
    #[error("a cast to a reg* type is not allowed")]
    RegCast,
    #[error("`{0}` is a qualified name; name a declared table by its label")]
    QualifiedName(String),
    #[error("table `{0}` is not Operational")]
    NotOperational(String),
    #[error("table `{0}` is retired or retiring in this apply")]
    Retiring(String),
    #[error("table `{0}` is not declared in `tables`")]
    Undeclared(String),
    #[error("`{0}` is a declared table label; a CTE or alias cannot take it")]
    ShadowingCte(String),
    #[error("parameter `{0}` shares a name with a column or an alias of the body")]
    ShadowedParameter(String),
    #[error("`{0}` is qualified by the function name; use the bare parameter name")]
    QualifiedParameter(String),
    #[error("setof `{0}` names a table with a bytea column")]
    SetofBytea(String),
    #[error("this FROM item is not allowed")]
    FromItem,
    #[error("a stable or immutable function cannot call stair_util.run_later")]
    RunLaterInNonVolatile,
    #[error(
        "stair_util.run_later takes a function name in quotes, jsonb_build_object with \
         quoted keys, and a time"
    )]
    RunLaterShape,
    #[error("stair_util.run_later: `{0}` is not a declared volatile function")]
    RunLaterTarget(String),
    #[error("stair_util.run_later: the arguments do not fit the parameters of `{0}`")]
    RunLaterArgs(String),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("function `{name}`: {rule}")]
pub(crate) struct FunctionError {
    pub name: String,
    pub rule: FunctionRule,
}

/// The document and the labels this apply retires.
pub(crate) struct ApplyTables<'a> {
    pub document: &'a OrgDocument,
    pub retiring: &'a BTreeSet<String>,
}

struct Checked {
    entry: FunctionEntry,
    statements: Vec<Statement>,
    /// Labels the body only reads (PD2); a written label is in `writes` alone.
    reads: BTreeSet<String>,
    /// Labels an `INSERT`, `UPDATE` or `DELETE` of the body targets (PD2).
    writes: BTreeSet<String>,
    /// Labels in the `FROM` of a query with a locking clause (P12.48 PD9).
    locks: BTreeSet<String>,
    /// Functions the body passes to `stair_util.run_later` (P12.46 SA3).
    schedules: BTreeSet<String>,
}

/// Every function of the document, parsed and checked.
pub(crate) struct CheckedFunctions {
    entries: Vec<Checked>,
}

/// First refusal over every function, in document order. Pure.
pub(crate) fn check_functions(tables: &ApplyTables<'_>) -> Result<CheckedFunctions, FunctionError> {
    let mut entries = Vec::new();
    for entry in &tables.document.functions {
        let refuse = |rule| FunctionError {
            name: entry.name.clone(),
            rule,
        };
        check_returns(tables, entry).map_err(refuse)?;
        let statements = parse_body(&entry.sql).map_err(refuse)?;
        let mut walk = Walk::new(tables, entry);
        for statement in &statements {
            walk.top_level(statement).map_err(refuse)?;
            if let ControlFlow::Break(rule) = Visit::visit(statement, &mut walk) {
                return Err(refuse(rule));
            }
        }
        walk.finish().map_err(refuse)?;
        let reads = walk.named.difference(&walk.writes).cloned().collect();
        entries.push(Checked {
            entry: entry.clone(),
            statements,
            reads,
            writes: walk.writes,
            locks: walk.locks,
            schedules: walk.schedules,
        });
    }
    Ok(CheckedFunctions { entries })
}

fn parse_body(sql: &str) -> Result<Vec<Statement>, FunctionRule> {
    let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
        .map_err(|err| FunctionRule::Parse(err.to_string()))?;
    if statements.is_empty() {
        return Err(FunctionRule::Parse("no statement".to_owned()));
    }
    Ok(statements)
}

fn check_returns(tables: &ApplyTables<'_>, entry: &FunctionEntry) -> Result<(), FunctionRule> {
    let ReturnsEntry::Setof(label) = &entry.returns else {
        return Ok(());
    };
    let table = live_operational(tables, label)?;
    if table.columns.iter().any(|c| c.ty == ColumnType::Bytea) {
        return Err(FunctionRule::SetofBytea(label.clone()));
    }
    Ok(())
}

/// The declared table behind `label`: Operational and not retiring.
fn live_operational<'a>(
    tables: &'a ApplyTables<'_>,
    label: &str,
) -> Result<&'a stair_org::TableEntry, FunctionRule> {
    let table = tables
        .document
        .tables
        .get(label)
        .ok_or_else(|| FunctionRule::Undeclared(label.to_owned()))?;
    if table.kind != TableEntryKind::Operational {
        return Err(FunctionRule::NotOperational(label.to_owned()));
    }
    if tables.retiring.contains(label) {
        return Err(FunctionRule::Retiring(label.to_owned()));
    }
    Ok(table)
}

/// A name as Postgres reads it: unquoted folds to lower case.
fn fold(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    }
}

/// The single identifier of a name, or the dotted text of a longer one.
fn single(name: &ObjectName) -> Result<String, String> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => Ok(fold(ident)),
        parts => Err(parts
            .iter()
            .map(|part| part.to_string())
            .collect::<Vec<_>>()
            .join(".")),
    }
}

#[derive(Default)]
struct Frame {
    ctes: HashSet<String>,
}

/// The read-only walk. One per function.
struct Walk<'a> {
    tables: &'a ApplyTables<'a>,
    entry: &'a FunctionEntry,
    scopes: Vec<Frame>,
    /// A CTE's query, by address, to the name it brings into scope when its query ends.
    pending: HashMap<*const Query, (String, bool)>,
    /// Names that are function calls in `FROM`, never relations.
    calls: HashSet<*const ObjectName>,
    named: BTreeSet<String>,
    writes: BTreeSet<String>,
    locks: BTreeSet<String>,
    aliases: BTreeSet<String>,
    schedules: BTreeSet<String>,
}

impl<'a> Walk<'a> {
    fn new(tables: &'a ApplyTables<'a>, entry: &'a FunctionEntry) -> Self {
        Self {
            tables,
            entry,
            scopes: Vec::new(),
            pending: HashMap::new(),
            calls: HashSet::new(),
            named: BTreeSet::new(),
            writes: BTreeSet::new(),
            locks: BTreeSet::new(),
            aliases: BTreeSet::new(),
            schedules: BTreeSet::new(),
        }
    }

    fn top_level(&self, statement: &Statement) -> Result<(), FunctionRule> {
        match statement {
            Statement::Query(_)
            | Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_) => Ok(()),
            _ => Err(FunctionRule::StatementKind),
        }
    }

    fn in_scope(&self, name: &str) -> bool {
        self.scopes.iter().any(|frame| frame.ctes.contains(name))
    }

    fn remember_alias(&mut self, ident: &Ident) -> Result<(), FunctionRule> {
        let name = fold(ident);
        if self.tables.document.tables.contains_key(&name) {
            return Err(FunctionRule::ShadowingCte(name));
        }
        self.aliases.insert(name);
        Ok(())
    }

    fn remember_table_alias(&mut self, alias: &Option<TableAlias>) -> Result<(), FunctionRule> {
        let Some(alias) = alias else {
            return Ok(());
        };
        self.remember_alias(&alias.name)?;
        for column in &alias.columns {
            self.aliases.insert(fold(&column.name));
        }
        Ok(())
    }

    fn check_call(&self, name: &ObjectName) -> Result<(), FunctionRule> {
        let Some(listed) = builtin_name(name) else {
            return Err(FunctionRule::FunctionNotAllowed(name.to_string()));
        };
        if !function_allowed(&listed) {
            return Err(FunctionRule::FunctionNotAllowed(listed));
        }
        Ok(())
    }

    fn check_expr_call(&mut self, call: &sqlparser::ast::Function) -> Result<(), FunctionRule> {
        if is_fail_call(call) {
            return Ok(());
        }
        if is_run_later_call(call) {
            return self.check_run_later(call);
        }
        let niladic = matches!(call.args, FunctionArguments::None);
        if niladic
            && single(&call.name)
                .is_ok_and(|name| KEYWORD_CALLS.binary_search(&name.as_str()).is_ok())
        {
            return Ok(());
        }
        self.check_call(&call.name)
    }

    /// `stair_util.run_later(target, args, run_at)` (P12.46 SA3). `render` appends the
    /// fourth argument, the caller, so a body cannot name one.
    fn check_run_later(&mut self, call: &sqlparser::ast::Function) -> Result<(), FunctionRule> {
        if self.entry.volatility != OrgVolatility::Volatile {
            return Err(FunctionRule::RunLaterInNonVolatile);
        }
        let [target, object, FunctionArg::Unnamed(_)] = call_args(call) else {
            return Err(FunctionRule::RunLaterShape);
        };
        let (Some(target), Some(keys)) = (string_literal(target), object_keys(object)) else {
            return Err(FunctionRule::RunLaterShape);
        };
        let declared = self
            .tables
            .document
            .functions
            .iter()
            .find(|f| f.name == target && f.volatility == OrgVolatility::Volatile)
            .ok_or_else(|| FunctionRule::RunLaterTarget(target.to_owned()))?;
        let distinct: BTreeSet<&str> = keys.iter().copied().collect();
        let known = distinct
            .iter()
            .all(|key| declared.params.iter().any(|param| param.name == *key));
        let complete = declared.params.iter().all(|param| {
            param.default != DefaultEntry::Absent || distinct.contains(param.name.as_str())
        });
        if distinct.len() != keys.len() || !known || !complete {
            return Err(FunctionRule::RunLaterArgs(target.to_owned()));
        }
        self.schedules.insert(target.to_owned());
        Ok(())
    }

    fn check_set_expr(&self, body: &SetExpr) -> Result<(), FunctionRule> {
        match body {
            SetExpr::SetOperation { left, right, .. } => {
                self.check_set_expr(left)?;
                self.check_set_expr(right)
            }
            SetExpr::Table(_) | SetExpr::Merge(_) => Err(FunctionRule::FromItem),
            _ => Ok(()),
        }
    }

    /// Parameter names against the columns of every named table and the body's aliases.
    fn finish(&self) -> Result<(), FunctionRule> {
        for param in &self.entry.params {
            let shadowed = self.aliases.contains(&param.name)
                || self.named.iter().any(|label| {
                    self.tables.document.tables[label]
                        .columns
                        .iter()
                        .any(|column| column.name == param.name)
                });
            if shadowed {
                return Err(FunctionRule::ShadowedParameter(param.name.clone()));
            }
        }
        Ok(())
    }
}

/// A call's name as the allow list reads it: unqualified or `pg_catalog.`-qualified.
fn builtin_name(name: &ObjectName) -> Option<String> {
    let parts: Vec<&Ident> = name.0.iter().filter_map(|part| part.as_ident()).collect();
    match (parts.as_slice(), name.0.len()) {
        ([name], 1) => Some(fold(name)),
        ([schema, name], 2) if fold(schema) == "pg_catalog" => Some(fold(name)),
        _ => None,
    }
}

/// Whether `call` names stair's own `stair_util.{name}`, the calls outside `pg_catalog`.
fn is_util_call(call: &sqlparser::ast::Function, name: &str) -> bool {
    let [
        ObjectNamePart::Identifier(schema),
        ObjectNamePart::Identifier(function),
    ] = call.name.0.as_slice()
    else {
        return false;
    };
    fold(schema) == "stair_util" && fold(function) == name
}

fn call_args(call: &sqlparser::ast::Function) -> &[FunctionArg] {
    match &call.args {
        FunctionArguments::List(list) => &list.args,
        _ => &[],
    }
}

fn string_literal(arg: &FunctionArg) -> Option<&str> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) = arg else {
        return None;
    };
    match &value.value {
        SqlValue::SingleQuotedString(text) => Some(text),
        _ => None,
    }
}

/// `stair_util.fail('…')`: its argument is one string literal (P12.32 D-SF2).
fn is_fail_call(call: &sqlparser::ast::Function) -> bool {
    is_util_call(call, "fail")
        && matches!(call_args(call), [message] if string_literal(message).is_some())
}

/// Whether `call` is `stair_util.run_later`; `Walk::check_run_later` decides its arguments.
pub(super) fn is_run_later_call(call: &sqlparser::ast::Function) -> bool {
    is_util_call(call, "run_later")
}

/// The keys of `jsonb_build_object('k', v, …)` when each key is a string literal.
fn object_keys(arg: &FunctionArg) -> Option<Vec<&str>> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(object))) = arg else {
        return None;
    };
    if builtin_name(&object.name)? != "jsonb_build_object" {
        return None;
    }
    call_args(object)
        .chunks(2)
        .map(|pair| match pair {
            [key, FunctionArg::Unnamed(_)] => string_literal(key),
            _ => None,
        })
        .collect()
}

fn is_reg_type(data_type: &DataType) -> bool {
    data_type
        .to_string()
        .to_ascii_lowercase()
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|word| REG_TYPES.binary_search(&word).is_ok())
}

impl Visitor for Walk<'_> {
    type Break = FunctionRule;

    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<FunctionRule> {
        let writes = matches!(
            statement,
            Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)
        );
        if writes && self.entry.volatility != OrgVolatility::Volatile {
            return ControlFlow::Break(FunctionRule::WriteInNonVolatile);
        }
        let declared = &self.tables.document.tables;
        self.writes.extend(
            write_targets(statement)
                .into_iter()
                .filter(|label| declared.contains_key(label)),
        );
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<FunctionRule> {
        if let Err(rule) = self.check_set_expr(&query.body) {
            return ControlFlow::Break(rule);
        }
        if let Some((name, true)) = self.pending.get(&std::ptr::from_ref(query)).cloned()
            && let Some(frame) = self.scopes.last_mut()
        {
            frame.ctes.insert(name);
        }
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                if let Err(rule) = self.remember_table_alias(&Some(cte.alias.clone())) {
                    return ControlFlow::Break(rule);
                }
                self.pending.insert(
                    std::ptr::from_ref(&*cte.query),
                    (fold(&cte.alias.name), with.recursive),
                );
            }
        }
        if !query.locks.is_empty() {
            let declared = &self.tables.document.tables;
            let mut names = Vec::new();
            from_names(&query.body, &mut names);
            self.locks.extend(
                names
                    .into_iter()
                    .filter(|label| declared.contains_key(label)),
            );
        }
        self.scopes.push(Frame::default());
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &Query) -> ControlFlow<FunctionRule> {
        self.scopes.pop();
        if let Some((name, false)) = self.pending.remove(&std::ptr::from_ref(query))
            && let Some(frame) = self.scopes.last_mut()
        {
            frame.ctes.insert(name);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<FunctionRule> {
        if select.into.is_some() {
            return ControlFlow::Break(FunctionRule::SelectInto);
        }
        for item in &select.projection {
            if let sqlparser::ast::SelectItem::ExprWithAlias { alias, .. } = item {
                self.aliases.insert(fold(alias));
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<FunctionRule> {
        let outcome = match factor {
            TableFactor::Table {
                name,
                alias,
                args: Some(_),
                ..
            } => {
                self.calls.insert(std::ptr::from_ref(name));
                self.check_call(name)
                    .and_then(|()| self.remember_table_alias(alias))
            }
            TableFactor::Table { alias, .. }
            | TableFactor::Derived { alias, .. }
            | TableFactor::NestedJoin { alias, .. }
            | TableFactor::UNNEST { alias, .. } => self.remember_table_alias(alias),
            TableFactor::Function { name, alias, .. } => self
                .check_call(name)
                .and_then(|()| self.remember_table_alias(alias)),
            _ => Err(FunctionRule::FromItem),
        };
        match outcome {
            Ok(()) => ControlFlow::Continue(()),
            Err(rule) => ControlFlow::Break(rule),
        }
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<FunctionRule> {
        if self.calls.contains(&std::ptr::from_ref(relation)) {
            return ControlFlow::Continue(());
        }
        let name = match single(relation) {
            Ok(name) => name,
            Err(dotted) => return ControlFlow::Break(FunctionRule::QualifiedName(dotted)),
        };
        if self.in_scope(&name) {
            return ControlFlow::Continue(());
        }
        match live_operational(self.tables, &name) {
            Ok(_) => {
                self.named.insert(name);
                ControlFlow::Continue(())
            }
            Err(rule) => ControlFlow::Break(rule),
        }
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<FunctionRule> {
        let outcome = match expr {
            Expr::Function(call) => self.check_expr_call(call),
            Expr::Cast { data_type, .. } if is_reg_type(data_type) => Err(FunctionRule::RegCast),
            Expr::TypedString(typed) if is_reg_type(&typed.data_type) => Err(FunctionRule::RegCast),
            Expr::CompoundIdentifier(parts)
                if parts.len() >= 2 && fold(&parts[0]) == self.entry.name =>
            {
                Err(FunctionRule::QualifiedParameter(fold(&parts[1])))
            }
            _ => Ok(()),
        };
        match outcome {
            Ok(()) => ControlFlow::Continue(()),
            Err(rule) => ControlFlow::Break(rule),
        }
    }
}

/// The names a DML statement writes: the `INSERT` target, the `UPDATE` table and each
/// `DELETE FROM` table.
fn write_targets(statement: &Statement) -> Vec<String> {
    let factors: Vec<&TableFactor> = match statement {
        Statement::Update(update) => vec![&update.table.relation],
        Statement::Delete(delete) => match &delete.from {
            FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from) => {
                from.iter().map(|table| &table.relation).collect()
            }
        },
        _ => Vec::new(),
    };
    let mut names: Vec<&ObjectName> = factors
        .into_iter()
        .filter_map(|factor| match factor {
            TableFactor::Table { name, .. } => Some(name),
            _ => None,
        })
        .collect();
    if let Statement::Insert(insert) = statement
        && let TableObject::TableName(name) = &insert.table
    {
        names.push(name);
    }
    names
        .into_iter()
        .filter_map(|name| single(name).ok())
        .collect()
}

/// The names in the `FROM` of a query, through its joins and sub-queries: the rows that its
/// locking clause locks. A sub-query elsewhere and a CTE are not locked.
fn from_names(body: &SetExpr, names: &mut Vec<String>) {
    match body {
        SetExpr::Select(select) => {
            for table in &select.from {
                joined_names(table, names);
            }
        }
        SetExpr::Query(query) => from_names(&query.body, names),
        _ => {}
    }
}

fn joined_names(table: &TableWithJoins, names: &mut Vec<String>) {
    let joined = table.joins.iter().map(|join| &join.relation);
    for factor in std::iter::once(&table.relation).chain(joined) {
        match factor {
            TableFactor::Table {
                name, args: None, ..
            } => names.extend(single(name).ok()),
            TableFactor::Derived { subquery, .. } => from_names(&subquery.body, names),
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => joined_names(table_with_joins, names),
            _ => {}
        }
    }
}

/// The rewrite: each declared label becomes its relation, aliased by the label so
/// `orders.id` and `FOR UPDATE OF orders` keep their meaning, and each `run_later` call gets
/// its caller.
struct Rewrite<'a> {
    relations: &'a BTreeMap<String, PgRelation>,
    /// The name of the function whose body this is.
    caller: &'a str,
}

impl Rewrite<'_> {
    fn relation_of(&self, name: &ObjectName) -> Option<(String, ObjectName)> {
        let label = single(name).ok()?;
        let relation = self.relations.get(&label)?;
        let qualified = ObjectName::from(vec![
            Ident::new(relation.schema.as_str()),
            Ident::with_quote('"', relation.table.as_str()),
        ]);
        Some((label, qualified))
    }
}

impl VisitorMut for Rewrite<'_> {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        if let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = factor
            && let Some((label, qualified)) = self.relation_of(name)
        {
            *name = qualified;
            alias.get_or_insert_with(|| TableAlias {
                explicit: true,
                name: Ident::with_quote('"', label),
                columns: Vec::new(),
                at: None,
            });
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Function(call) = expr
            && is_run_later_call(call)
            && let FunctionArguments::List(list) = &mut call.args
        {
            let caller = SqlValue::SingleQuotedString(self.caller.to_owned());
            list.args
                .push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::value(
                    caller,
                ))));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<()> {
        if let Statement::Insert(insert) = statement
            && let TableObject::TableName(name) = &mut insert.table
            && let Some((label, qualified)) = self.relation_of(name)
        {
            *name = qualified;
            insert
                .table_alias
                .get_or_insert_with(|| TableAliasWithoutColumns {
                    explicit: true,
                    alias: Ident::with_quote('"', label),
                });
        }
        ControlFlow::Continue(())
    }
}

impl CheckedFunctions {
    /// Whether any body writes `label` (folded, PD2).
    pub(crate) fn writes(&self, label: &str) -> bool {
        self.entries
            .iter()
            .any(|checked| checked.writes.iter().any(|w| w.eq_ignore_ascii_case(label)))
    }

    /// `from` and every function it can schedule, directly or through others (P12.46 SA8).
    fn reachable<'a>(&'a self, from: &'a Checked) -> Vec<&'a Checked> {
        let mut seen = BTreeSet::from([&from.entry.name]);
        let mut reached = vec![from];
        let mut next = 0;
        while let Some(checked) = reached.get(next).copied() {
            next += 1;
            for target in &checked.schedules {
                if seen.insert(target) {
                    reached.extend(self.entries.iter().find(|e| e.entry.name == *target));
                }
            }
        }
        reached
    }

    /// Replaces each table label by its relation, appends the caller to each `run_later` call,
    /// and renders each statement from the tree. A function's `reads` and `writes` hold the
    /// tables of every function it can schedule.
    ///
    /// # Errors
    ///
    /// `Undeclared` when a `setof` label has no relation in `relations`, or a table a body
    /// names has no id in `ids`.
    pub(crate) fn render(
        &self,
        relations: &BTreeMap<String, PgRelation>,
        ids: &BTreeMap<String, TableId>,
        table_api_role: &str,
    ) -> Result<Vec<FunctionSql>, FunctionError> {
        self.entries
            .iter()
            .map(|checked| {
                let mut statements = checked.statements.clone();
                let mut rewrite = Rewrite {
                    relations,
                    caller: &checked.entry.name,
                };
                for statement in &mut statements {
                    let _ = VisitMut::visit(statement, &mut rewrite);
                }
                let body = statements
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ");
                let refuse = |rule| FunctionError {
                    name: checked.entry.name.clone(),
                    rule,
                };
                let spec =
                    spec_of(&checked.entry, relations, body, table_api_role).map_err(refuse)?;
                let reached = self.reachable(checked);
                let writes: BTreeSet<&String> = reached.iter().flat_map(|c| &c.writes).collect();
                let reads: BTreeSet<&String> = reached
                    .iter()
                    .flat_map(|c| &c.reads)
                    .filter(|label| !writes.contains(label))
                    .collect();
                let relations_of = |labels: BTreeSet<&String>| {
                    labels
                        .into_iter()
                        .map(|label| bridge_relation(relations, label).map_err(refuse))
                        .collect::<Result<Vec<_>, _>>()
                };
                let mut named: BTreeSet<&String> =
                    checked.reads.iter().chain(&checked.writes).collect();
                if let ReturnsEntry::Setof(label) = &checked.entry.returns {
                    named.insert(label);
                }
                let body_relations = BodyRelations {
                    named: relations_of(named)?,
                    writes: relations_of(checked.writes.iter().collect())?,
                    locks: relations_of(checked.locks.iter().collect())?,
                };
                let table_ids = |labels: BTreeSet<&String>| {
                    labels
                        .into_iter()
                        .map(|label| {
                            ids.get(label)
                                .copied()
                                .ok_or_else(|| refuse(FunctionRule::Undeclared(label.clone())))
                        })
                        .collect::<Result<Vec<_>, _>>()
                };
                Ok(FunctionSql {
                    name: checked.entry.name.clone(),
                    spec,
                    reads: table_ids(reads)?,
                    writes: table_ids(writes)?,
                    relations: body_relations,
                })
            })
            .collect()
    }
}

fn logical(ty: ColumnType) -> LogicalType {
    column_types::logical(column_types::frozen(ty)).expect("a function type is a stored type")
}

fn bridge_relation(
    relations: &BTreeMap<String, PgRelation>,
    label: &str,
) -> Result<BridgeRelation, FunctionRule> {
    let undeclared = || FunctionRule::Undeclared(label.to_owned());
    let relation = relations.get(label).ok_or_else(undeclared)?;
    Ok(BridgeRelation {
        schema: PgSchema::new(relation.schema.as_str()).map_err(|_| undeclared())?,
        table: BridgeName::new(relation.table.as_str()),
    })
}

fn spec_of(
    entry: &FunctionEntry,
    relations: &BTreeMap<String, PgRelation>,
    body: String,
    table_api_role: &str,
) -> Result<FunctionDdlSpec, FunctionRule> {
    let params = entry
        .params
        .iter()
        .map(|param| ParamDdl {
            name: stair_bridge::ColumnName::new(&param.name),
            ty: logical(param.ty),
            default: match &param.default {
                DefaultEntry::Absent => DefaultDdl::Absent,
                DefaultEntry::Null | DefaultEntry::Value(serde_json::Value::Null) => {
                    DefaultDdl::Null
                }
                DefaultEntry::Value(serde_json::Value::String(text)) => {
                    DefaultDdl::Literal(text.clone())
                }
                DefaultEntry::Value(other) => DefaultDdl::Literal(other.to_string()),
            },
        })
        .collect();
    let returns = match &entry.returns {
        ReturnsEntry::Scalar(ty) => ReturnsDdl::Scalar(logical(*ty)),
        ReturnsEntry::Void => ReturnsDdl::Void,
        ReturnsEntry::Table(columns) => ReturnsDdl::Table(
            columns
                .iter()
                .map(|c| (stair_bridge::ColumnName::new(&c.name), logical(c.ty)))
                .collect(),
        ),
        ReturnsEntry::Setof(label) => ReturnsDdl::Setof(bridge_relation(relations, label)?),
    };
    Ok(FunctionDdlSpec {
        name: BridgeName::new(&entry.name),
        params,
        returns,
        volatility: match entry.volatility {
            OrgVolatility::Volatile => Volatility::Volatile,
            OrgVolatility::Stable => Volatility::Stable,
            OrgVolatility::Immutable => Volatility::Immutable,
        },
        body,
        table_api_role: table_api_role.to_owned(),
    })
}

#[cfg(test)]
#[path = "function_tests.rs"]
mod tests;
