// SPDX-License-Identifier: Apache-2.0
//! Serving-Postgres SQL. The only module that constructs statement text.

use crate::ids::{ColumnName, ObjectName};
use crate::write::{ApplyMode, LogicalColumn, LogicalType};

use super::config::PgSchema;
use super::stmt::{Param, Statement};
use super::types::logical_to_ddl;

pub(super) fn quote_ident(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for c in name.chars() {
        if c == '"' {
            out.push_str("\"\"");
        } else {
            out.push(c);
        }
    }
    out.push('"');
    out
}

fn push_qualified(sql: &mut String, schema: &PgSchema, table: &ObjectName) {
    sql.push_str(&quote_ident(schema.as_str()));
    sql.push('.');
    sql.push_str(&quote_ident(table.as_str()));
}

/// `CREATE SCHEMA IF NOT EXISTS`.
pub fn render_create_schema(schema: &PgSchema) -> String {
    let mut sql = String::from("CREATE SCHEMA IF NOT EXISTS ");
    sql.push_str(&quote_ident(schema.as_str()));
    sql
}

/// `CREATE TABLE IF NOT EXISTS` with optional `PRIMARY KEY`.
pub fn render_create_table(
    schema: &PgSchema,
    table: &ObjectName,
    columns: &[LogicalColumn],
    key: &[ColumnName],
) -> String {
    let mut sql = String::from("CREATE TABLE IF NOT EXISTS ");
    push_qualified(&mut sql, schema, table);
    sql.push_str(" (");
    for (i, col) in columns.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&quote_ident(col.name.as_str()));
        sql.push(' ');
        sql.push_str(logical_to_ddl(col.ty));
    }
    if !key.is_empty() {
        sql.push_str(", PRIMARY KEY (");
        for (i, col) in key.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&quote_ident(col.as_str()));
        }
        sql.push(')');
    }
    sql.push(')');
    sql
}

const STAIR_TABLE_READER: &str = "stair_table_reader";

pub(super) fn render_writer_relation_grants(
    schema: &PgSchema,
    table: &ObjectName,
) -> (String, String) {
    let mut revoke_public = String::from("REVOKE ALL ON ");
    push_qualified(&mut revoke_public, schema, table);
    revoke_public.push_str(" FROM PUBLIC");
    let mut grant_reader = String::from("GRANT SELECT ON ");
    push_qualified(&mut grant_reader, schema, table);
    grant_reader.push_str(" TO ");
    grant_reader.push_str(&quote_ident(STAIR_TABLE_READER));
    (revoke_public, grant_reader)
}

/// `ALTER TABLE … ADD COLUMN IF NOT EXISTS`.
pub fn render_add_column(schema: &PgSchema, table: &ObjectName, column: &LogicalColumn) -> String {
    let mut sql = String::from("ALTER TABLE ");
    push_qualified(&mut sql, schema, table);
    sql.push_str(" ADD COLUMN IF NOT EXISTS ");
    sql.push_str(&quote_ident(column.name.as_str()));
    sql.push(' ');
    sql.push_str(logical_to_ddl(column.ty));
    sql
}

/// `ALTER TABLE … ALTER COLUMN … TYPE`.
pub fn render_alter_column_type(
    schema: &PgSchema,
    table: &ObjectName,
    column: &LogicalColumn,
) -> String {
    let mut sql = String::from("ALTER TABLE ");
    push_qualified(&mut sql, schema, table);
    sql.push_str(" ALTER COLUMN ");
    sql.push_str(&quote_ident(column.name.as_str()));
    sql.push_str(" TYPE ");
    sql.push_str(logical_to_ddl(column.ty));
    sql
}

fn is_key_column(name: &ColumnName, key: &[ColumnName]) -> bool {
    key.iter().any(|k| k == name)
}

/// Prepared `INSERT` for `mode`. Placeholders are `$1..$n`.
pub fn render_insert(
    schema: &PgSchema,
    table: &ObjectName,
    columns: &[LogicalColumn],
    key: &[ColumnName],
    mode: ApplyMode,
) -> String {
    let mut sql = String::from("INSERT INTO ");
    push_qualified(&mut sql, schema, table);
    sql.push_str(" (");
    for (i, col) in columns.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&quote_ident(col.name.as_str()));
    }
    sql.push_str(") VALUES (");
    for (i, col) in columns.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push('$');
        sql.push_str(&(i + 1).to_string());
        if col.ty == LogicalType::Jsonb {
            sql.push_str("::text::jsonb");
        }
    }
    sql.push(')');
    match mode {
        ApplyMode::Insert => return sql,
        ApplyMode::DoNothing => {
            sql.push_str(" ON CONFLICT DO NOTHING");
            return sql;
        }
        ApplyMode::Upsert => {}
    }
    if key.is_empty() {
        return sql;
    }
    sql.push_str(" ON CONFLICT (");
    for (i, col) in key.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&quote_ident(col.as_str()));
    }
    sql.push(')');
    let update_cols: Vec<&LogicalColumn> = columns
        .iter()
        .filter(|c| !is_key_column(&c.name, key))
        .collect();
    if update_cols.is_empty() {
        sql.push_str(" DO NOTHING");
    } else {
        sql.push_str(" DO UPDATE SET ");
        for (i, col) in update_cols.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            let q = quote_ident(col.name.as_str());
            sql.push_str(&q);
            sql.push_str(" = EXCLUDED.");
            sql.push_str(&q);
        }
    }
    sql
}

/// `DELETE FROM t WHERE k1 = $1 [AND k2 = $2]`. Placeholders are typed binds, no cast.
pub fn render_delete(
    schema: &PgSchema,
    table: &ObjectName,
    columns: &[LogicalColumn],
    key: &[ColumnName],
) -> String {
    let mut sql = String::from("DELETE FROM ");
    push_qualified(&mut sql, schema, table);
    sql.push_str(" WHERE ");
    for (i, col) in key.iter().enumerate() {
        if i > 0 {
            sql.push_str(" AND ");
        }
        sql.push_str(&quote_ident(col.as_str()));
        sql.push_str(" = $");
        sql.push_str(&(i + 1).to_string());
        if columns
            .iter()
            .any(|column| column.name == *col && column.ty == LogicalType::Jsonb)
        {
            sql.push_str("::text::jsonb");
        }
    }
    sql
}

/// Relation a Table API statement reads or writes.
#[derive(Debug, Clone, Copy)]
pub struct Target<'a> {
    /// Schema of the relation.
    pub schema: &'a PgSchema,
    /// Table of the relation.
    pub table: &'a ObjectName,
}

/// A Table API function call: `"stair_fn"."name"(arg => value, ...)` (P12.32).
#[derive(Debug, Clone, Copy)]
pub struct FunctionRef<'a> {
    /// Function name inside `stair_fn`.
    pub name: &'a ObjectName,
    /// The arguments the caller supplied. Postgres applies the defaults of the rest.
    pub args: &'a [FunctionArg<'a>],
}

/// One supplied argument, bound as text and cast to its declared type.
#[derive(Debug, Clone, Copy)]
pub struct FunctionArg<'a> {
    /// Parameter name.
    pub name: &'a str,
    /// Value text, or `None` for SQL `NULL`.
    pub value: Option<&'a str>,
    /// Declared type.
    pub ty: LogicalType,
}

/// What a read selects from: a relation, or the rows of a function.
#[derive(Debug, Clone, Copy)]
pub enum Source<'a> {
    /// A table or view.
    Relation(Target<'a>),
    /// A set-returning function of `stair_fn`.
    Function(FunctionRef<'a>),
}

/// Declared column with the type its client text is cast to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedColumn {
    /// Column name.
    pub name: ColumnName,
    /// Declared type.
    pub ty: LogicalType,
}

/// Comparison operator of a [`Where::Cmp`] leaf.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    /// `=`
    Eq,
    /// `<>`
    Neq,
    /// `>`
    Gt,
    /// `>=`
    Gte,
    /// `<`
    Lt,
    /// `<=`
    Lte,
}

/// Right-hand side of a [`Where::Is`] leaf.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsTest {
    /// `IS NULL`
    Null,
    /// `IS TRUE`
    True,
    /// `IS FALSE`
    False,
}

/// Placement of nulls in an [`OrderBy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullsOrder {
    /// `NULLS FIRST`
    First,
    /// `NULLS LAST`
    Last,
}

/// Filter tree. Values are client text and bind as parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Where {
    /// `"c" <op> CAST($n::text AS <type>)`
    Cmp {
        /// Compared column.
        column: TypedColumn,
        /// Operator.
        op: CmpOp,
        /// Client text.
        value: String,
    },
    /// `"c" = ANY(CAST($n::text[] AS <type>[]))`. `[""]` binds an empty array.
    In {
        /// Compared column.
        column: TypedColumn,
        /// Client text, one entry per item.
        values: Vec<String>,
    },
    /// `"c" LIKE $n` or `"c" ILIKE $n`.
    Like {
        /// Compared column.
        column: ColumnName,
        /// `ILIKE` when set.
        case_insensitive: bool,
        /// SQL `LIKE` pattern.
        pattern: String,
    },
    /// `"c" IS NULL`, `IS TRUE` or `IS FALSE`.
    Is {
        /// Tested column.
        column: ColumnName,
        /// Test.
        test: IsTest,
    },
    /// `(w1 OR w2 ...)`. An empty list renders `FALSE`.
    Any(Vec<Where>),
    /// `(w1 AND w2 ...)`. An empty list renders `TRUE`.
    All(Vec<Where>),
}

/// `(column, output key)` pairs of a read or `RETURNING`. Never empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Projection(Vec<(ColumnName, ColumnName)>);

impl Projection {
    /// `None` when `columns` is empty.
    pub fn new(columns: Vec<(ColumnName, ColumnName)>) -> Option<Self> {
        (!columns.is_empty()).then_some(Self(columns))
    }

    /// `(column, output key)` pairs in output order.
    pub fn columns(&self) -> &[(ColumnName, ColumnName)] {
        &self.0
    }
}

/// One `ORDER BY` key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderBy {
    /// Ordered column.
    pub column: ColumnName,
    /// `DESC` when set.
    pub descending: bool,
    /// Null placement; the database default when `None`.
    pub nulls: Option<NullsOrder>,
}

/// What a write returns. The statement's cells are `[total, rows, body?, inserted?]`:
/// `total` is always NULL, `body` is present for `Rows`, `inserted` for
/// [`OnConflict::Update`].
#[derive(Debug, Clone, Copy)]
pub enum Returning<'a> {
    /// Row count only.
    Nothing,
    /// Row count and a JSON array of the projection.
    Rows {
        /// Columns and output keys of the body.
        projection: &'a Projection,
    },
}

/// Insert conflict rule on the declared key, which must be non-empty except for `Plain`.
#[derive(Debug, Clone, Copy)]
pub enum OnConflict<'a> {
    /// `ON CONFLICT (key) DO NOTHING`. The caller compares affected rows with
    /// input rows and rolls back when fewer.
    Fail {
        /// Declared key.
        key: &'a [ColumnName],
    },
    /// `ON CONFLICT (key) DO UPDATE SET c = EXCLUDED.c` for every column.
    Update {
        /// Declared key.
        key: &'a [ColumnName],
    },
    /// No conflict clause: a table with no key has nothing to conflict on (D-RW29).
    Plain,
}

/// Read of one page. The statement's cells are `[total, rows, body]`; `total` is NULL.
#[derive(Debug, Clone, Copy)]
pub struct Select<'a> {
    /// Relation or function read.
    pub source: Source<'a>,
    /// Columns and output keys of the body.
    pub projection: &'a Projection,
    /// Filter, or every row.
    pub filter: Option<&'a Where>,
    /// Sort keys. Empty keeps the scan order.
    pub order: &'a [OrderBy],
    /// Page size, or unbounded.
    pub limit: Option<i64>,
    /// Rows skipped.
    pub offset: i64,
}

/// SQL text and binds grow together, so `$n` always names the last bound value.
struct Sql {
    text: String,
    params: Vec<Param>,
}

impl Sql {
    fn new() -> Self {
        Self {
            text: String::new(),
            params: Vec::new(),
        }
    }

    fn push(&mut self, fragment: &str) {
        self.text.push_str(fragment);
    }

    fn ident(&mut self, name: &str) {
        self.text.push_str(&quote_ident(name));
    }

    fn idents(&mut self, names: &[ColumnName]) {
        for (i, name) in names.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.ident(name.as_str());
        }
    }

    fn relation(&mut self, target: Target<'_>) {
        push_qualified(&mut self.text, target.schema, target.table);
    }

    fn function_call(&mut self, call: FunctionRef<'_>) {
        self.push(&quote_ident(super::function::FUNCTION_SCHEMA));
        self.push(".");
        self.ident(call.name.as_str());
        self.push("(");
        for (i, arg) in call.args.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.ident(arg.name);
            self.push(" => ");
            self.cast_text(arg.value.map(str::to_owned), arg.ty);
        }
        self.push(")");
    }

    fn placeholder(&mut self, param: Param) {
        self.params.push(param);
        self.text.push('$');
        self.text.push_str(&self.params.len().to_string());
    }

    fn cast_text(&mut self, value: Option<String>, ty: LogicalType) {
        self.push("CAST(");
        self.placeholder(Param::Text(value));
        self.push("::text AS ");
        self.push(logical_to_ddl(ty));
        self.push(")");
    }

    fn finish(self) -> Statement {
        Statement::new(self.text, self.params)
    }
}

fn push_where(sql: &mut Sql, filter: &Where) {
    match filter {
        Where::Cmp { column, op, value } => {
            sql.ident(column.name.as_str());
            sql.push(match op {
                CmpOp::Eq => " = ",
                CmpOp::Neq => " <> ",
                CmpOp::Gt => " > ",
                CmpOp::Gte => " >= ",
                CmpOp::Lt => " < ",
                CmpOp::Lte => " <= ",
            });
            sql.cast_text(Some(value.clone()), column.ty);
        }
        Where::In { column, values } => {
            let items = match values.as_slice() {
                [only] if only.is_empty() => Vec::new(),
                _ => values.clone(),
            };
            sql.ident(column.name.as_str());
            sql.push(" = ANY(CAST(");
            sql.placeholder(Param::TextArray(items));
            sql.push("::text[] AS ");
            sql.push(logical_to_ddl(column.ty));
            sql.push("[]))");
        }
        Where::Like {
            column,
            case_insensitive,
            pattern,
        } => {
            sql.ident(column.as_str());
            sql.push(if *case_insensitive {
                " ILIKE "
            } else {
                " LIKE "
            });
            sql.placeholder(Param::Text(Some(pattern.clone())));
        }
        Where::Is { column, test } => {
            sql.ident(column.as_str());
            sql.push(match test {
                IsTest::Null => " IS NULL",
                IsTest::True => " IS TRUE",
                IsTest::False => " IS FALSE",
            });
        }
        Where::Any(terms) if terms.is_empty() => sql.push("FALSE"),
        Where::Any(terms) => push_joined(sql, terms, " OR "),
        Where::All(terms) if terms.is_empty() => sql.push("TRUE"),
        Where::All(terms) => push_joined(sql, terms, " AND "),
    }
}

fn push_joined(sql: &mut Sql, terms: &[Where], separator: &str) {
    sql.push("(");
    for (i, term) in terms.iter().enumerate() {
        if i > 0 {
            sql.push(separator);
        }
        push_where(sql, term);
    }
    sql.push(")");
}

fn push_where_clause(sql: &mut Sql, filter: &Where) {
    sql.push(" WHERE (");
    push_where(sql, filter);
    sql.push(")");
}

/// Name of the i-th projected column inside the `src` CTE. Output keys come
/// from the client, so they never name a CTE column.
fn cte_column(index: usize) -> String {
    format!("c{}", index + 1)
}

/// `last_ord`: the aggregate skips rows numbered above it.
fn push_json_body(sql: &mut Sql, projection: &Projection, ordered: bool, last_ord: Option<i64>) {
    sql.push("coalesce(json_agg((SELECT r FROM (SELECT ");
    for (i, (_, key)) in projection.0.iter().enumerate() {
        if i > 0 {
            sql.push(", ");
        }
        sql.push("\"src\".");
        sql.ident(&cte_column(i));
        sql.push(" AS ");
        sql.ident(key.as_str());
    }
    sql.push(") AS r)");
    if ordered {
        sql.push(" ORDER BY \"src\".\"ord\"");
    }
    sql.push(")");
    if let Some(last) = last_ord {
        sql.push(" FILTER (WHERE \"src\".\"ord\" <= ");
        sql.placeholder(Param::BigInt(last));
        sql.push(")");
    }
    sql.push(", '[]')::text");
}

/// One page, three text cells: total (always NULL), fetched row count, JSON body.
/// The CTE numbers its rows so the aggregate keeps the requested order, ties included.
/// With a `limit` the statement fetches one row beyond the page: the count cell sees
/// it, the body never does, so `count > limit` proves a further page (D-CT70).
pub fn render_select(s: &Select<'_>) -> Statement {
    let mut sql = Sql::new();
    sql.push("WITH \"src\" AS (SELECT ");
    for (i, (column, _)) in s.projection.0.iter().enumerate() {
        sql.ident(column.as_str());
        sql.push(" AS ");
        sql.ident(&cte_column(i));
        sql.push(", ");
    }
    sql.push("row_number() OVER (");
    if !s.order.is_empty() {
        sql.push("ORDER BY ");
        for (i, key) in s.order.iter().enumerate() {
            if i > 0 {
                sql.push(", ");
            }
            sql.ident(key.column.as_str());
            sql.push(if key.descending { " DESC" } else { " ASC" });
            match key.nulls {
                Some(NullsOrder::First) => sql.push(" NULLS FIRST"),
                Some(NullsOrder::Last) => sql.push(" NULLS LAST"),
                None => {}
            }
        }
    }
    sql.push(") AS \"ord\" FROM ");
    match s.source {
        Source::Relation(target) => sql.relation(target),
        Source::Function(call) => sql.function_call(call),
    }
    if let Some(filter) = s.filter {
        push_where_clause(&mut sql, filter);
    }
    sql.push(" ORDER BY \"ord\"");
    if let Some(limit) = s.limit {
        sql.push(" LIMIT ");
        sql.placeholder(Param::BigInt(limit.saturating_add(1)));
    }
    sql.push(" OFFSET ");
    sql.placeholder(Param::BigInt(s.offset));
    sql.push(") SELECT NULL::text, count(*)::text, ");
    push_json_body(
        &mut sql,
        s.projection,
        true,
        s.limit.map(|l| l.saturating_add(s.offset)),
    );
    sql.push(" FROM \"src\"");
    sql.finish()
}

/// `SELECT to_json(f(...))::text`: the one text cell of a scalar function.
pub fn render_function_scalar(call: &FunctionRef<'_>) -> Statement {
    let mut sql = Sql::new();
    sql.push("SELECT pg_catalog.to_json(");
    sql.function_call(*call);
    sql.push(")::text");
    sql.finish()
}

/// `SELECT f(...)`: runs a `void` function.
pub fn render_function_void(call: &FunctionRef<'_>) -> Statement {
    let mut sql = Sql::new();
    sql.push("SELECT ");
    sql.function_call(*call);
    sql.finish()
}

/// Rows `(kind, ordinal, name, type, flag, locks)` that describe one function of `stair_fn`:
/// `arg` rows (input name, type, whether it has a default), `col` rows (result columns),
/// and one `ret` row (return type, `provolatile`). No row means no such function. Binds: name.
///
/// `locks` is NULL but on the `ret` row. There it is a JSON array of `[schema, table]`: the
/// relations that the function's comment writes or locks and that have the trigger
/// `stair_sync_ins`, so the relations of synced tables (P12.48 PD9).
pub const FUNCTION_CATALOG: &str = "\
WITH p AS (SELECT p.proargnames, p.proargtypes::oid[] AS intypes, p.proallargtypes, \
    p.proargmodes, p.pronargs, p.pronargdefaults, p.prorettype, p.provolatile, \
    pg_catalog.obj_description(p.oid, 'pg_proc')::jsonb AS note \
  FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
  WHERE n.nspname = 'stair_fn' AND p.proname = $1::text), \
a AS (SELECT u.t, u.m, u.ord, p.proargnames[u.ord] AS nm, p.pronargdefaults \
  FROM p, unnest(coalesce(p.proallargtypes, p.intypes), \
    coalesce(p.proargmodes, array_fill('i'::\"char\", ARRAY[p.pronargs::int]))) \
    WITH ORDINALITY AS u(t, m, ord)), \
i AS (SELECT a.*, row_number() OVER (ORDER BY ord) AS iord, count(*) OVER () AS n \
  FROM a WHERE m = 'i') \
SELECT 'arg'::text, iord::text, nm::text, pg_catalog.format_type(t, NULL)::text, \
  (iord > n - pronargdefaults)::text, NULL::text FROM i \
UNION ALL SELECT 'col', ord::text, nm::text, pg_catalog.format_type(t, NULL)::text, '', NULL \
  FROM a WHERE m = 't' \
UNION ALL SELECT 'col', at.attnum::text, at.attname::text, \
    pg_catalog.format_type(at.atttypid, at.atttypmod)::text, '', NULL \
  FROM p JOIN pg_catalog.pg_type ty ON ty.oid = p.prorettype AND ty.typrelid <> 0 \
  JOIN pg_catalog.pg_attribute at ON at.attrelid = ty.typrelid AND at.attnum > 0 \
    AND NOT at.attisdropped \
UNION ALL SELECT 'ret', '0', '', pg_catalog.format_type(prorettype, NULL)::text, \
  provolatile::text, \
  (SELECT coalesce(pg_catalog.jsonb_agg(DISTINCT u.rel), '[]')::text \
    FROM pg_catalog.jsonb_array_elements((p.note -> 'writes') || (p.note -> 'locks')) AS u(rel) \
    JOIN pg_catalog.pg_trigger g ON g.tgname = 'stair_sync_ins' AND g.tgrelid = \
      pg_catalog.to_regclass(pg_catalog.format('%I.%I', u.rel ->> 0, u.rel ->> 1))) \
  FROM p";

/// [`FUNCTION_CATALOG`] bound to `name`.
pub fn render_function_catalog(name: &str) -> Statement {
    Statement::new(
        FUNCTION_CATALOG.to_owned(),
        vec![Param::Text(Some(name.to_owned()))],
    )
}

/// Distinct names of every function in `stair_fn`, sorted. No binds.
pub const FUNCTION_NAMES: &str = "SELECT DISTINCT p.proname::text FROM pg_catalog.pg_proc p \
  JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
  WHERE n.nspname = 'stair_fn' ORDER BY 1";

/// [`FUNCTION_NAMES`] with no binds.
pub fn render_function_names() -> Statement {
    Statement::new(FUNCTION_NAMES.to_owned(), Vec::new())
}

/// Closes a data-modifying CTE and reads its row count, body and inserted count.
fn finish_write(mut sql: Sql, returning: Returning<'_>, counts_inserted: bool) -> Statement {
    sql.push(" RETURNING ");
    let mut items = 0;
    if let Returning::Rows { projection } = returning {
        for (i, (column, _)) in projection.0.iter().enumerate() {
            if i > 0 {
                sql.push(", ");
            }
            sql.ident(column.as_str());
            sql.push(" AS ");
            sql.ident(&cte_column(i));
        }
        items = projection.0.len();
    }
    if counts_inserted {
        if items > 0 {
            sql.push(", ");
        }
        // `xmax = 0` marks a freshly inserted row in `ON CONFLICT DO UPDATE`.
        sql.push("(xmax = 0) AS \"ins\"");
        items += 1;
    }
    if items == 0 {
        sql.push("1");
    }
    sql.push(") SELECT NULL::text, count(*)::text");
    if let Returning::Rows { projection } = returning {
        sql.push(", ");
        push_json_body(&mut sql, projection, false, None);
    }
    if counts_inserted {
        sql.push(", count(*) FILTER (WHERE \"src\".\"ins\")::text");
    }
    sql.push(" FROM \"src\"");
    sql.finish()
}

/// Multi-row `INSERT` with the conflict rule on the declared key.
pub fn render_insert_rows(
    target: Target<'_>,
    cols: &[TypedColumn],
    rows: &[Vec<Option<String>>],
    on_conflict: OnConflict<'_>,
    returning: Returning<'_>,
) -> Statement {
    let mut sql = Sql::new();
    sql.push("WITH \"src\" AS (INSERT INTO ");
    sql.relation(target);
    sql.push(" (");
    for (i, col) in cols.iter().enumerate() {
        if i > 0 {
            sql.push(", ");
        }
        sql.ident(col.name.as_str());
    }
    sql.push(") VALUES ");
    for (i, row) in rows.iter().enumerate() {
        if i > 0 {
            sql.push(", ");
        }
        sql.push("(");
        for (j, (col, value)) in cols.iter().zip(row).enumerate() {
            if j > 0 {
                sql.push(", ");
            }
            sql.cast_text(value.clone(), col.ty);
        }
        sql.push(")");
    }
    match on_conflict {
        OnConflict::Plain => {}
        OnConflict::Fail { key } => {
            sql.push(" ON CONFLICT (");
            sql.idents(key);
            sql.push(") DO NOTHING");
        }
        OnConflict::Update { key } => {
            sql.push(" ON CONFLICT (");
            sql.idents(key);
            sql.push(") DO UPDATE SET ");
            for (i, col) in cols.iter().enumerate() {
                if i > 0 {
                    sql.push(", ");
                }
                sql.ident(col.name.as_str());
                sql.push(" = EXCLUDED.");
                sql.ident(col.name.as_str());
            }
        }
    }
    finish_write(
        sql,
        returning,
        matches!(on_conflict, OnConflict::Update { .. }),
    )
}

/// `UPDATE ... SET ... WHERE`. A filter is required: the bridge cannot render a
/// whole-table update.
pub fn render_update(
    target: Target<'_>,
    set: &[(TypedColumn, Option<String>)],
    filter: &Where,
    returning: Returning<'_>,
) -> Statement {
    let mut sql = Sql::new();
    sql.push("WITH \"src\" AS (UPDATE ");
    sql.relation(target);
    sql.push(" SET ");
    for (i, (col, value)) in set.iter().enumerate() {
        if i > 0 {
            sql.push(", ");
        }
        sql.ident(col.name.as_str());
        sql.push(" = ");
        sql.cast_text(value.clone(), col.ty);
    }
    push_where_clause(&mut sql, filter);
    finish_write(sql, returning, false)
}

/// `DELETE ... WHERE`. A filter is required: the bridge cannot render a
/// whole-table delete.
pub fn render_delete_where(
    target: Target<'_>,
    filter: &Where,
    returning: Returning<'_>,
) -> Statement {
    let mut sql = Sql::new();
    sql.push("WITH \"src\" AS (DELETE FROM ");
    sql.relation(target);
    push_where_clause(&mut sql, filter);
    finish_write(sql, returning, false)
}

const REQUEST_TABLE: &str = "\"stair_meta\".\"table_api_request\"";

/// Claims an idempotency key for this principal. Rows affected: 1 when claimed,
/// 0 when this principal already holds the key. `hash_hex` is lowercase hex.
pub fn render_claim_request(
    principal: &str,
    acting_for: &str,
    key: &str,
    hash_hex: &str,
) -> Statement {
    let mut sql = Sql::new();
    sql.push("INSERT INTO ");
    sql.push(REQUEST_TABLE);
    sql.push(
        " (\"principal\", \"acting_for\", \"request_key\", \"request_hash\", \
         \"created_at\") VALUES (",
    );
    sql.placeholder(Param::Text(Some(principal.to_owned())));
    sql.push(", ");
    sql.placeholder(Param::Text(Some(acting_for.to_owned())));
    sql.push(", ");
    sql.placeholder(Param::Text(Some(key.to_owned())));
    sql.push(", decode(");
    sql.placeholder(Param::Text(Some(hash_hex.to_owned())));
    sql.push(
        "::text, 'hex'), now()) ON CONFLICT (\"principal\", \"acting_for\", \
         \"request_key\") DO NOTHING",
    );
    sql.finish()
}

/// Cells of a claimed key: `[hash_hex, rows, inserted, body]`. The last three
/// are NULL for a row whose result is not stored yet.
pub fn render_read_request(principal: &str, acting_for: &str, key: &str) -> Statement {
    let mut sql = Sql::new();
    sql.push(
        "SELECT encode(\"request_hash\", 'hex'), \"result\"->>'rows', \
         \"result\"->>'inserted', \"result\"->>'body' FROM ",
    );
    sql.push(REQUEST_TABLE);
    sql.push(" WHERE \"principal\" = ");
    sql.placeholder(Param::Text(Some(principal.to_owned())));
    sql.push(" AND \"acting_for\" = ");
    sql.placeholder(Param::Text(Some(acting_for.to_owned())));
    sql.push(" AND \"request_key\" = ");
    sql.placeholder(Param::Text(Some(key.to_owned())));
    sql.finish()
}

/// Stores the result of a claimed key. `body` is kept as a JSON string, so a
/// retry reads back the exact text of the first reply.
pub fn render_store_result(
    principal: &str,
    acting_for: &str,
    key: &str,
    rows: u64,
    inserted: Option<u64>,
    body: Option<&str>,
) -> Statement {
    let mut sql = Sql::new();
    sql.push("UPDATE ");
    sql.push(REQUEST_TABLE);
    sql.push(" SET \"result\" = jsonb_build_object('rows', ");
    sql.placeholder(Param::Text(Some(rows.to_string())));
    sql.push("::text::bigint, 'inserted', ");
    sql.placeholder(Param::Text(inserted.map(|n| n.to_string())));
    sql.push("::text::bigint, 'body', ");
    sql.placeholder(Param::Text(body.map(str::to_owned)));
    sql.push("::text) WHERE \"principal\" = ");
    sql.placeholder(Param::Text(Some(principal.to_owned())));
    sql.push(" AND \"acting_for\" = ");
    sql.placeholder(Param::Text(Some(acting_for.to_owned())));
    sql.push(" AND \"request_key\" = ");
    sql.placeholder(Param::Text(Some(key.to_owned())));
    sql.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::write::{LogicalColumn, LogicalType};

    fn schema() -> PgSchema {
        PgSchema::public()
    }

    fn table(name: &str) -> ObjectName {
        ObjectName::new(name)
    }

    fn col(name: &str) -> ColumnName {
        ColumnName::new(name)
    }

    fn logical(name: &str, ty: LogicalType) -> LogicalColumn {
        LogicalColumn::new(col(name), ty)
    }

    #[test]
    fn create_table_with_primary_key() {
        let sql = render_create_table(
            &schema(),
            &table("orders"),
            &[
                logical("id", LogicalType::BigInt),
                logical("name", LogicalType::Varchar),
            ],
            &[col("id")],
        );
        assert_eq!(
            sql,
            r#"CREATE TABLE IF NOT EXISTS "public"."orders" ("id" BIGINT, "name" VARCHAR, PRIMARY KEY ("id"))"#
        );
    }

    #[test]
    fn ct_bridge_render_new_columns() {
        let sql = render_create_table(
            &schema(),
            &table("t"),
            &[
                logical("a", LogicalType::Integer),
                logical("b", LogicalType::Text),
                logical("c", LogicalType::Bytea),
            ],
            &[],
        );
        for token in ["INTEGER", "TEXT", "BYTEA"] {
            assert!(sql.contains(token), "{sql}");
        }
    }

    #[test]
    fn create_table_without_key() {
        let sql = render_create_table(
            &schema(),
            &table("events"),
            &[logical("body", LogicalType::Varchar)],
            &[],
        );
        assert_eq!(
            sql,
            r#"CREATE TABLE IF NOT EXISTS "public"."events" ("body" VARCHAR)"#
        );
        assert!(!sql.contains("PRIMARY KEY"));
    }

    #[test]
    fn create_table_composite_primary_key_preserves_caller_order() {
        let sql = render_create_table(
            &schema(),
            &table("cycle"),
            &[
                logical("b", LogicalType::Varchar),
                logical("a", LogicalType::Varchar),
                logical("val", LogicalType::Varchar),
            ],
            &[col("a"), col("b")],
        );
        assert_eq!(
            sql,
            r#"CREATE TABLE IF NOT EXISTS "public"."cycle" ("b" VARCHAR, "a" VARCHAR, "val" VARCHAR, PRIMARY KEY ("a", "b"))"#
        );
    }

    #[test]
    fn lake_create_grants_quote_the_relation() {
        let (revoke_public, grant_reader) =
            render_writer_relation_grants(&schema(), &table("ord\"ers"));
        assert_eq!(
            revoke_public,
            r#"REVOKE ALL ON "public"."ord""ers" FROM PUBLIC"#
        );
        assert_eq!(
            grant_reader,
            r#"GRANT SELECT ON "public"."ord""ers" TO "stair_table_reader""#
        );
    }

    #[test]
    fn same_bare_table_qualifies_under_staging_and_pg_schema() {
        let name = table("cycle");
        let cols = [col("id")];
        let staging = crate::render_insert(
            crate::SchemaName::Staging,
            &name,
            &cols,
            &[vec![crate::Value::BigInt(1)]],
        );
        let serving = render_insert(
            &PgSchema::public(),
            &name,
            &[logical("id", LogicalType::Varchar)],
            &cols,
            ApplyMode::Upsert,
        );
        let org = PgSchema::new("serving").expect("plain");
        let serving_org = render_insert(
            &org,
            &name,
            &[logical("id", LogicalType::Varchar)],
            &cols,
            ApplyMode::Upsert,
        );
        assert!(
            staging.sql().contains(r#""staging"."cycle""#),
            "{}",
            staging.sql()
        );
        assert!(serving.contains(r#""public"."cycle""#), "{serving}");
        assert!(
            serving_org.contains(r#""serving"."cycle""#),
            "{serving_org}"
        );
        assert!(
            !staging.sql().contains(r#""public"."cycle""#),
            "{}",
            staging.sql()
        );
        assert!(!serving.contains(r#""staging"."cycle""#), "{serving}");
        assert!(
            !crate::is_plain_identifier("staging.cycle"),
            "plan_rows refuses a dotted name before either renderer sees it"
        );
        let hazard = crate::render_insert(
            crate::SchemaName::Public,
            &table("staging.cycle"),
            &cols,
            &[vec![crate::Value::BigInt(1)]],
        );
        assert!(
            hazard.sql().contains(r#""staging"."cycle""#),
            "a dotted name that reached split_name would steal the schema: {}",
            hazard.sql()
        );
    }

    #[test]
    fn insert_plain_when_no_key() {
        let sql = render_insert(
            &schema(),
            &table("events"),
            &[
                logical("id", LogicalType::Varchar),
                logical("body", LogicalType::Varchar),
            ],
            &[],
            ApplyMode::Insert,
        );
        assert_eq!(
            sql,
            r#"INSERT INTO "public"."events" ("id", "body") VALUES ($1, $2)"#
        );
        assert!(!sql.contains("ON CONFLICT"));
    }

    #[test]
    fn insert_on_conflict_do_update() {
        let sql = render_insert(
            &schema(),
            &table("orders"),
            &[
                logical("id", LogicalType::Varchar),
                logical("name", LogicalType::Varchar),
                logical("qty", LogicalType::Varchar),
            ],
            &[col("id")],
            ApplyMode::Upsert,
        );
        assert_eq!(
            sql,
            r#"INSERT INTO "public"."orders" ("id", "name", "qty") VALUES ($1, $2, $3) ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name", "qty" = EXCLUDED."qty""#
        );
    }

    #[test]
    fn insert_on_conflict_do_nothing_when_every_column_is_key() {
        let sql = render_insert(
            &schema(),
            &table("pairs"),
            &[
                logical("a", LogicalType::Varchar),
                logical("b", LogicalType::Varchar),
            ],
            &[col("a"), col("b")],
            ApplyMode::Upsert,
        );
        assert_eq!(
            sql,
            r#"INSERT INTO "public"."pairs" ("a", "b") VALUES ($1, $2) ON CONFLICT ("a", "b") DO NOTHING"#
        );
        assert!(!sql.contains("DO UPDATE"));
    }

    #[test]
    fn insert_do_nothing_skips_non_key_columns() {
        let sql = render_insert(
            &schema(),
            &table("orders"),
            &[
                logical("id", LogicalType::Varchar),
                logical("name", LogicalType::Varchar),
            ],
            &[col("id")],
            ApplyMode::DoNothing,
        );
        assert_eq!(
            sql,
            r#"INSERT INTO "public"."orders" ("id", "name") VALUES ($1, $2) ON CONFLICT DO NOTHING"#
        );
        assert!(!sql.contains("DO UPDATE"));
    }

    #[test]
    fn add_column_if_not_exists() {
        let sql = render_add_column(
            &schema(),
            &table("orders"),
            &logical("note", LogicalType::Varchar),
        );
        assert_eq!(
            sql,
            r#"ALTER TABLE "public"."orders" ADD COLUMN IF NOT EXISTS "note" VARCHAR"#
        );
    }

    #[test]
    fn alter_column_type() {
        let sql = render_alter_column_type(
            &schema(),
            &table("orders"),
            &logical("amount", LogicalType::DoublePrecision),
        );
        assert_eq!(
            sql,
            r#"ALTER TABLE "public"."orders" ALTER COLUMN "amount" TYPE DOUBLE PRECISION"#
        );
        assert!(!sql.contains("SET DATA TYPE"));
    }

    #[test]
    fn create_schema_quotes_ident() {
        let schema = PgSchema::new("serving").expect("plain");
        assert_eq!(
            render_create_schema(&schema),
            r#"CREATE SCHEMA IF NOT EXISTS "serving""#
        );
    }

    #[test]
    fn delete_binds_one_key_without_cast() {
        let sql = render_delete(&schema(), &table("orders"), &[], &[col("id")]);
        assert_eq!(sql, r#"DELETE FROM "public"."orders" WHERE "id" = $1"#);
        assert!(!sql.contains("CAST"));
        assert!(!sql.contains("::"));
    }

    #[test]
    fn jsonb_insert_and_delete_cast_text_parameters() {
        let columns = [
            logical("id", LogicalType::Jsonb),
            logical("body", LogicalType::Varchar),
        ];
        let keys = [col("id")];
        for mode in [ApplyMode::Insert, ApplyMode::Upsert, ApplyMode::DoNothing] {
            let sql = render_insert(&schema(), &table("orders"), &columns, &keys, mode);
            assert!(sql.contains("VALUES ($1::text::jsonb, $2)"), "{sql}");
        }
        assert_eq!(
            render_delete(&schema(), &table("orders"), &columns, &keys),
            r#"DELETE FROM "public"."orders" WHERE "id" = $1::text::jsonb"#
        );
    }

    #[test]
    fn delete_binds_keys_in_caller_order_without_cast() {
        let sql = render_delete(&schema(), &table("lines"), &[], &[col("b"), col("a")]);
        assert_eq!(
            sql,
            r#"DELETE FROM "public"."lines" WHERE "b" = $1 AND "a" = $2"#
        );
        assert!(!sql.contains("CAST"));
        assert!(!sql.contains("::"));
    }
}

#[cfg(test)]
mod table_sql_tests {
    use super::*;
    use proptest::prelude::*;

    fn acme() -> PgSchema {
        PgSchema::new("acme").expect("plain")
    }

    fn typed(name: &str, ty: LogicalType) -> TypedColumn {
        TypedColumn {
            name: ColumnName::new(name),
            ty,
        }
    }

    fn col(name: &str) -> ColumnName {
        ColumnName::new(name)
    }

    fn projection(pairs: &[(&str, &str)]) -> Projection {
        Projection::new(pairs.iter().map(|(c, k)| (col(c), col(k))).collect()).expect("non-empty")
    }

    fn text(value: &str) -> Param {
        Param::Text(Some(value.to_owned()))
    }

    /// SQL with every quoted identifier removed, or `None` when a quote stays open.
    fn outside_quotes(sql: &str) -> Option<String> {
        let mut out = String::new();
        let mut chars = sql.chars().peekable();
        let mut in_ident = false;
        while let Some(c) = chars.next() {
            match (in_ident, c) {
                (true, '"') if chars.peek() == Some(&'"') => {
                    chars.next();
                }
                (true, '"') => in_ident = false,
                (true, _) => {}
                (false, '"') => in_ident = true,
                (false, c) => out.push(c),
            }
        }
        (!in_ident).then_some(out)
    }

    /// Placeholders run `$1..$n` with no gap, and `n` is `param_count`.
    fn assert_placeholders_match(stmt: &Statement) {
        let sql = outside_quotes(stmt.sql()).expect("balanced identifiers");
        let mut numbers: Vec<usize> = sql
            .split('$')
            .skip(1)
            .map(|rest| {
                let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
                digits.parse().expect("digits after $")
            })
            .collect();
        numbers.sort_unstable();
        numbers.dedup();
        assert_eq!(
            numbers,
            (1..=stmt.param_count()).collect::<Vec<_>>(),
            "{}",
            stmt.sql()
        );
    }

    fn delete_with(filter: &Where) -> Statement {
        let schema = acme();
        let table = ObjectName::new("items");
        let stmt = render_delete_where(
            Target {
                schema: &schema,
                table: &table,
            },
            filter,
            Returning::Nothing,
        );
        assert_placeholders_match(&stmt);
        stmt
    }

    fn delete_sql(inner: &str) -> String {
        format!(
            r#"WITH "src" AS (DELETE FROM "acme"."items" WHERE ({inner}) RETURNING 1) SELECT NULL::text, count(*)::text FROM "src""#
        )
    }

    #[test]
    fn all_joins_terms_with_and_and_empty_is_true() {
        let all = delete_with(&Where::All(vec![
            Where::Is {
                column: col("qty"),
                test: IsTest::Null,
            },
            Where::Any(vec![
                Where::Is {
                    column: col("a"),
                    test: IsTest::True,
                },
                Where::Is {
                    column: col("b"),
                    test: IsTest::False,
                },
            ]),
        ]));
        assert_eq!(
            all.sql(),
            delete_sql(r#"("qty" IS NULL AND ("a" IS TRUE OR "b" IS FALSE))"#)
        );
        assert_eq!(
            delete_with(&Where::All(Vec::new())).sql(),
            delete_sql("TRUE")
        );
    }

    #[test]
    fn claim_read_and_store_request_statements() {
        let claim = render_claim_request("org:a", "", "k1", "ab12");
        assert_eq!(
            claim.sql(),
            r#"INSERT INTO "stair_meta"."table_api_request" ("principal", "acting_for", "request_key", "request_hash", "created_at") VALUES ($1, $2, $3, decode($4::text, 'hex'), now()) ON CONFLICT ("principal", "acting_for", "request_key") DO NOTHING"#
        );
        assert_eq!(
            claim.params(),
            [text("org:a"), text(""), text("k1"), text("ab12")]
        );
        assert_placeholders_match(&claim);

        let read = render_read_request("org:a", "", "k1");
        assert_eq!(
            read.sql(),
            r#"SELECT encode("request_hash", 'hex'), "result"->>'rows', "result"->>'inserted', "result"->>'body' FROM "stair_meta"."table_api_request" WHERE "principal" = $1 AND "acting_for" = $2 AND "request_key" = $3"#
        );
        assert_eq!(read.params(), [text("org:a"), text(""), text("k1")]);

        let store = render_store_result("org:a", "", "k1", 3, None, Some("[{\"id\":1}]"));
        assert_eq!(
            store.sql(),
            r#"UPDATE "stair_meta"."table_api_request" SET "result" = jsonb_build_object('rows', $1::text::bigint, 'inserted', $2::text::bigint, 'body', $3::text) WHERE "principal" = $4 AND "acting_for" = $5 AND "request_key" = $6"#
        );
        assert_eq!(
            store.params(),
            [
                text("3"),
                Param::Text(None),
                text("[{\"id\":1}]"),
                text("org:a"),
                text(""),
                text("k1")
            ]
        );
        assert_placeholders_match(&store);
    }

    #[test]
    fn select_over_a_function_binds_each_argument_as_typed_text() {
        let name = ObjectName::new("open_orders");
        let args = [
            FunctionArg {
                name: "customer",
                value: Some("acme"),
                ty: LogicalType::Text,
            },
            FunctionArg {
                name: "since",
                value: None,
                ty: LogicalType::Timestamptz,
            },
        ];
        let proj = projection(&[("id", "id")]);
        let stmt = render_select(&Select {
            source: Source::Function(FunctionRef {
                name: &name,
                args: &args,
            }),
            projection: &proj,
            filter: None,
            order: &[],
            limit: None,
            offset: 0,
        });
        assert!(
            stmt.sql().contains(
                r#"FROM "stair_fn"."open_orders"("customer" => CAST($1::text AS TEXT), "since" => CAST($2::text AS TIMESTAMPTZ)) ORDER BY "ord" OFFSET $3)"#
            ),
            "{}",
            stmt.sql()
        );
        assert_eq!(
            &stmt.params()[..2],
            [text("acme"), Param::Text(None)].as_slice()
        );
        assert_placeholders_match(&stmt);
    }

    #[test]
    fn scalar_and_void_calls_with_no_arguments() {
        let name = ObjectName::new("f");
        let call = FunctionRef {
            name: &name,
            args: &[],
        };
        assert_eq!(
            render_function_scalar(&call).sql(),
            r#"SELECT pg_catalog.to_json("stair_fn"."f"())::text"#
        );
        assert_eq!(
            render_function_void(&call).sql(),
            r#"SELECT "stair_fn"."f"()"#
        );
    }

    #[test]
    fn a_hostile_argument_name_stays_inside_its_quotes() {
        let name = ObjectName::new("f");
        let args = [FunctionArg {
            name: "a\" => 1); DROP TABLE t; --",
            value: Some("x"),
            ty: LogicalType::Text,
        }];
        let sql = render_function_void(&FunctionRef {
            name: &name,
            args: &args,
        })
        .sql()
        .to_owned();
        assert!(
            sql.contains(r#""a"" => 1); DROP TABLE t; --" => CAST($1::text AS TEXT)"#),
            "{sql}"
        );
    }

    #[test]
    fn the_catalog_read_binds_the_name() {
        let stmt = render_function_catalog("open_orders");
        assert_eq!(stmt.params(), [text("open_orders")]);
        assert!(!stmt.sql().contains("open_orders"));
        assert_placeholders_match(&stmt);
    }

    #[test]
    fn function_names_read_the_sorted_distinct_names_with_no_bind() {
        let stmt = render_function_names();
        assert!(stmt.params().is_empty());
        assert_eq!(stmt.sql(), FUNCTION_NAMES);
        assert!(stmt.sql().contains("SELECT DISTINCT p.proname::text"));
        assert!(stmt.sql().contains("n.nspname = 'stair_fn'"));
        assert!(stmt.sql().ends_with("ORDER BY 1"));
        assert_placeholders_match(&stmt);
    }

    #[test]
    fn select_with_filter_order_and_page() {
        let schema = acme();
        let table = ObjectName::new("items");
        let proj = projection(&[("id", "id"), ("name", "label")]);
        let filter = Where::Cmp {
            column: typed("qty", LogicalType::BigInt),
            op: CmpOp::Gt,
            value: "2".into(),
        };
        let order = [OrderBy {
            column: col("id"),
            descending: false,
            nulls: None,
        }];
        let stmt = render_select(&Select {
            source: Source::Relation(Target {
                schema: &schema,
                table: &table,
            }),
            projection: &proj,
            filter: Some(&filter),
            order: &order,
            limit: Some(10),
            offset: 5,
        });
        assert_eq!(
            stmt.sql(),
            r#"WITH "src" AS (SELECT "id" AS "c1", "name" AS "c2", row_number() OVER (ORDER BY "id" ASC) AS "ord" FROM "acme"."items" WHERE ("qty" > CAST($1::text AS BIGINT)) ORDER BY "ord" LIMIT $2 OFFSET $3) SELECT NULL::text, count(*)::text, coalesce(json_agg((SELECT r FROM (SELECT "src"."c1" AS "id", "src"."c2" AS "label") AS r) ORDER BY "src"."ord") FILTER (WHERE "src"."ord" <= $4), '[]')::text FROM "src""#
        );
        assert_eq!(
            stmt.params(),
            [
                text("2"),
                Param::BigInt(11),
                Param::BigInt(5),
                Param::BigInt(15)
            ]
        );
        assert_placeholders_match(&stmt);
    }

    #[test]
    fn select_without_filter_order_or_limit() {
        let schema = acme();
        let table = ObjectName::new("items");
        let proj = projection(&[("id", "id")]);
        let stmt = render_select(&Select {
            source: Source::Relation(Target {
                schema: &schema,
                table: &table,
            }),
            projection: &proj,
            filter: None,
            order: &[],
            limit: None,
            offset: 0,
        });
        assert_eq!(
            stmt.sql(),
            r#"WITH "src" AS (SELECT "id" AS "c1", row_number() OVER () AS "ord" FROM "acme"."items" ORDER BY "ord" OFFSET $1) SELECT NULL::text, count(*)::text, coalesce(json_agg((SELECT r FROM (SELECT "src"."c1" AS "id") AS r) ORDER BY "src"."ord"), '[]')::text FROM "src""#
        );
        assert_eq!(stmt.params(), [Param::BigInt(0)]);
    }

    #[test]
    fn select_order_keys_carry_direction_and_nulls() {
        let schema = acme();
        let table = ObjectName::new("items");
        let proj = projection(&[("id", "id")]);
        let order = [
            OrderBy {
                column: col("qty"),
                descending: true,
                nulls: Some(NullsOrder::First),
            },
            OrderBy {
                column: col("id"),
                descending: false,
                nulls: Some(NullsOrder::Last),
            },
        ];
        let stmt = render_select(&Select {
            source: Source::Relation(Target {
                schema: &schema,
                table: &table,
            }),
            projection: &proj,
            filter: None,
            order: &order,
            limit: None,
            offset: 0,
        });
        assert!(
            stmt.sql().contains(
                r#"OVER (ORDER BY "qty" DESC NULLS FIRST, "id" ASC NULLS LAST) AS "ord""#
            ),
            "{}",
            stmt.sql()
        );
    }

    #[test]
    fn comparison_operators_render_as_written() {
        let cases = [
            (CmpOp::Eq, "="),
            (CmpOp::Neq, "<>"),
            (CmpOp::Gt, ">"),
            (CmpOp::Gte, ">="),
            (CmpOp::Lt, "<"),
            (CmpOp::Lte, "<="),
        ];
        for (op, symbol) in cases {
            let stmt = delete_with(&Where::Cmp {
                column: typed("qty", LogicalType::BigInt),
                op,
                value: "1".into(),
            });
            assert_eq!(
                stmt.sql(),
                delete_sql(&format!(r#""qty" {symbol} CAST($1::text AS BIGINT)"#))
            );
            assert_eq!(stmt.params(), [text("1")]);
        }
    }

    #[test]
    fn every_logical_type_casts_to_its_ddl_token() {
        let cases = [
            (LogicalType::BigInt, "BIGINT"),
            (LogicalType::DoublePrecision, "DOUBLE PRECISION"),
            (LogicalType::Boolean, "BOOLEAN"),
            (LogicalType::Timestamp, "TIMESTAMP"),
            (LogicalType::Timestamptz, "TIMESTAMPTZ"),
            (LogicalType::Varchar, "VARCHAR"),
        ];
        for (ty, ddl) in cases {
            let cmp = delete_with(&Where::Cmp {
                column: typed("c", ty),
                op: CmpOp::Eq,
                value: "x".into(),
            });
            assert_eq!(
                cmp.sql(),
                delete_sql(&format!(r#""c" = CAST($1::text AS {ddl})"#))
            );
            let list = delete_with(&Where::In {
                column: typed("c", ty),
                values: vec!["x".into()],
            });
            assert_eq!(
                list.sql(),
                delete_sql(&format!(r#""c" = ANY(CAST($1::text[] AS {ddl}[]))"#))
            );
        }
    }

    #[test]
    fn in_binds_one_array_and_an_empty_marker_binds_an_empty_array() {
        let stmt = delete_with(&Where::In {
            column: typed("id", LogicalType::BigInt),
            values: vec!["1".into(), "3".into()],
        });
        assert_eq!(
            stmt.params(),
            [Param::TextArray(vec!["1".into(), "3".into()])]
        );
        let empty = delete_with(&Where::In {
            column: typed("id", LogicalType::BigInt),
            values: vec![String::new()],
        });
        assert_eq!(empty.params(), [Param::TextArray(Vec::new())]);
        let two_blanks = delete_with(&Where::In {
            column: typed("id", LogicalType::BigInt),
            values: vec![String::new(), String::new()],
        });
        assert_eq!(
            two_blanks.params(),
            [Param::TextArray(vec![String::new(), String::new()])]
        );
    }

    #[test]
    fn like_ilike_is_and_any() {
        let like = delete_with(&Where::Like {
            column: col("name"),
            case_insensitive: false,
            pattern: "%pp%".into(),
        });
        assert_eq!(like.sql(), delete_sql(r#""name" LIKE $1"#));
        assert_eq!(like.params(), [text("%pp%")]);
        let ilike = delete_with(&Where::Like {
            column: col("name"),
            case_insensitive: true,
            pattern: "a%".into(),
        });
        assert_eq!(ilike.sql(), delete_sql(r#""name" ILIKE $1"#));
        for (test, sql) in [
            (IsTest::Null, r#""qty" IS NULL"#),
            (IsTest::True, r#""qty" IS TRUE"#),
            (IsTest::False, r#""qty" IS FALSE"#),
        ] {
            let stmt = delete_with(&Where::Is {
                column: col("qty"),
                test,
            });
            assert_eq!(stmt.sql(), delete_sql(sql));
            assert_eq!(stmt.param_count(), 0);
        }
        let any = delete_with(&Where::Any(vec![
            Where::Is {
                column: col("qty"),
                test: IsTest::Null,
            },
            Where::Cmp {
                column: typed("qty", LogicalType::BigInt),
                op: CmpOp::Gt,
                value: "5".into(),
            },
        ]));
        assert_eq!(
            any.sql(),
            delete_sql(r#"("qty" IS NULL OR "qty" > CAST($1::text AS BIGINT))"#)
        );
        assert_eq!(
            delete_with(&Where::Any(Vec::new())).sql(),
            delete_sql("FALSE")
        );
    }

    #[test]
    fn identifiers_double_their_quotes() {
        let schema = acme();
        let table = ObjectName::new("we\"ird");
        let stmt = render_delete_where(
            Target {
                schema: &schema,
                table: &table,
            },
            &Where::Is {
                column: col("a\"b"),
                test: IsTest::Null,
            },
            Returning::Nothing,
        );
        assert!(
            stmt.sql()
                .contains(r#"DELETE FROM "acme"."we""ird" WHERE ("a""b" IS NULL)"#),
            "{}",
            stmt.sql()
        );
    }

    fn insert_with(
        cols: &[TypedColumn],
        rows: &[Vec<Option<String>>],
        on_conflict: OnConflict<'_>,
        returning: Returning<'_>,
    ) -> Statement {
        let schema = acme();
        let table = ObjectName::new("items");
        let stmt = render_insert_rows(
            Target {
                schema: &schema,
                table: &table,
            },
            cols,
            rows,
            on_conflict,
            returning,
        );
        assert_placeholders_match(&stmt);
        stmt
    }

    fn id_name() -> Vec<TypedColumn> {
        vec![
            typed("id", LogicalType::BigInt),
            typed("name", LogicalType::Varchar),
        ]
    }

    const INSERT_HEAD: &str = r#"WITH "src" AS (INSERT INTO "acme"."items" ("id", "name") VALUES (CAST($1::text AS BIGINT), CAST($2::text AS VARCHAR)), (CAST($3::text AS BIGINT), CAST($4::text AS VARCHAR))"#;

    fn two_rows() -> Vec<Vec<Option<String>>> {
        vec![
            vec![Some("1".into()), Some("a".into())],
            vec![Some("2".into()), None],
        ]
    }

    #[test]
    fn plain_insert_does_nothing_on_key_conflict_and_counts_rows() {
        let key = [col("id")];
        let stmt = insert_with(
            &id_name(),
            &two_rows(),
            OnConflict::Fail { key: &key },
            Returning::Nothing,
        );
        assert_eq!(
            stmt.sql(),
            format!(
                r#"{INSERT_HEAD} ON CONFLICT ("id") DO NOTHING RETURNING 1) SELECT NULL::text, count(*)::text FROM "src""#
            )
        );
        assert_eq!(
            stmt.params(),
            [text("1"), text("a"), text("2"), Param::Text(None)]
        );
    }

    #[test]
    fn keyless_plain_insert_has_no_conflict_clause() {
        let stmt = insert_with(
            &id_name(),
            &two_rows(),
            OnConflict::Plain,
            Returning::Nothing,
        );
        assert_eq!(
            stmt.sql(),
            format!(r#"{INSERT_HEAD} RETURNING 1) SELECT NULL::text, count(*)::text FROM "src""#)
        );
    }

    #[test]
    fn insert_returning_rows_lists_only_the_projection() {
        let key = [col("id")];
        let proj = projection(&[("id", "ord"), ("name", "ins")]);
        let stmt = insert_with(
            &id_name(),
            &two_rows(),
            OnConflict::Fail { key: &key },
            Returning::Rows { projection: &proj },
        );
        assert_eq!(
            stmt.sql(),
            format!(
                r#"{INSERT_HEAD} ON CONFLICT ("id") DO NOTHING RETURNING "id" AS "c1", "name" AS "c2") SELECT NULL::text, count(*)::text, coalesce(json_agg((SELECT r FROM (SELECT "src"."c1" AS "ord", "src"."c2" AS "ins") AS r)), '[]')::text FROM "src""#
            )
        );
    }

    #[test]
    fn merge_upsert_updates_every_column_including_the_key() {
        let key = [col("id")];
        let proj = projection(&[("id", "id")]);
        let stmt = insert_with(
            &id_name(),
            &two_rows(),
            OnConflict::Update { key: &key },
            Returning::Rows { projection: &proj },
        );
        assert_eq!(
            stmt.sql(),
            format!(
                r#"{INSERT_HEAD} ON CONFLICT ("id") DO UPDATE SET "id" = EXCLUDED."id", "name" = EXCLUDED."name" RETURNING "id" AS "c1", (xmax = 0) AS "ins") SELECT NULL::text, count(*)::text, coalesce(json_agg((SELECT r FROM (SELECT "src"."c1" AS "id") AS r)), '[]')::text, count(*) FILTER (WHERE "src"."ins")::text FROM "src""#
            )
        );
    }

    #[test]
    fn merge_upsert_without_body_still_counts_inserted_rows() {
        let key = [col("id")];
        let stmt = insert_with(
            &id_name(),
            &two_rows(),
            OnConflict::Update { key: &key },
            Returning::Nothing,
        );
        assert!(
            stmt.sql().ends_with(
                r#"RETURNING (xmax = 0) AS "ins") SELECT NULL::text, count(*)::text, count(*) FILTER (WHERE "src"."ins")::text FROM "src""#
            ),
            "{}",
            stmt.sql()
        );
    }

    #[test]
    fn key_only_upsert_sets_the_key_columns() {
        let key = [col("a"), col("b")];
        let cols = [
            typed("a", LogicalType::Varchar),
            typed("b", LogicalType::Varchar),
        ];
        let rows = [vec![Some("x".to_owned()), Some("y".to_owned())]];
        let stmt = insert_with(
            &cols,
            &rows,
            OnConflict::Update { key: &key },
            Returning::Nothing,
        );
        assert!(
            stmt.sql().contains(
                r#"ON CONFLICT ("a", "b") DO UPDATE SET "a" = EXCLUDED."a", "b" = EXCLUDED."b" RETURNING"#
            ),
            "{}",
            stmt.sql()
        );
    }

    #[test]
    fn update_binds_set_values_before_filter_values() {
        let schema = acme();
        let table = ObjectName::new("items");
        let proj = projection(&[("id", "id")]);
        let stmt = render_update(
            Target {
                schema: &schema,
                table: &table,
            },
            &[
                (typed("qty", LogicalType::BigInt), Some("7".into())),
                (typed("name", LogicalType::Varchar), None),
            ],
            &Where::Cmp {
                column: typed("id", LogicalType::BigInt),
                op: CmpOp::Eq,
                value: "1".into(),
            },
            Returning::Rows { projection: &proj },
        );
        assert_eq!(
            stmt.sql(),
            r#"WITH "src" AS (UPDATE "acme"."items" SET "qty" = CAST($1::text AS BIGINT), "name" = CAST($2::text AS VARCHAR) WHERE ("id" = CAST($3::text AS BIGINT)) RETURNING "id" AS "c1") SELECT NULL::text, count(*)::text, coalesce(json_agg((SELECT r FROM (SELECT "src"."c1" AS "id") AS r)), '[]')::text FROM "src""#
        );
        assert_eq!(stmt.params(), [text("7"), Param::Text(None), text("1")]);
        assert_placeholders_match(&stmt);
    }

    #[test]
    fn delete_returning_rows_has_no_inserted_cell() {
        let schema = acme();
        let table = ObjectName::new("items");
        let proj = projection(&[("id", "id")]);
        let stmt = render_delete_where(
            Target {
                schema: &schema,
                table: &table,
            },
            &Where::Is {
                column: col("qty"),
                test: IsTest::Null,
            },
            Returning::Rows { projection: &proj },
        );
        assert_eq!(
            stmt.sql(),
            r#"WITH "src" AS (DELETE FROM "acme"."items" WHERE ("qty" IS NULL) RETURNING "id" AS "c1") SELECT NULL::text, count(*)::text, coalesce(json_agg((SELECT r FROM (SELECT "src"."c1" AS "id") AS r)), '[]')::text FROM "src""#
        );
    }

    proptest! {
        /// Client text is a bind or a doubled-quote identifier, never bare SQL.
        #[test]
        fn client_text_never_reaches_sql_outside_quoted_identifiers(tail in "[a-z\"'$;\\\\ ]{0,16}") {
            let hostile = format!("ZQX{tail}");
            let schema = acme();
            let table = ObjectName::new(hostile.clone());
            let target = Target { schema: &schema, table: &table };
            let column = typed(&hostile, LogicalType::Varchar);
            let proj = Projection::new(vec![(col(&hostile), col(&hostile))]).expect("non-empty");
            let filter = Where::Any(vec![
                Where::Cmp { column: column.clone(), op: CmpOp::Eq, value: hostile.clone() },
                Where::In { column: column.clone(), values: vec![hostile.clone()] },
                Where::Like { column: col(&hostile), case_insensitive: true, pattern: hostile.clone() },
                Where::Is { column: col(&hostile), test: IsTest::Null },
            ]);
            let order = [OrderBy { column: col(&hostile), descending: true, nulls: None }];
            let key = [col(&hostile)];
            let rows = [vec![Some(hostile.clone())]];
            let set = [(column.clone(), Some(hostile.clone()))];
            let statements = [
                render_select(&Select {
                    source: Source::Relation(target), projection: &proj, filter: Some(&filter),
                    order: &order, limit: Some(1), offset: 0,
                }),
                render_insert_rows(
                    target, std::slice::from_ref(&column), &rows,
                    OnConflict::Update { key: &key }, Returning::Rows { projection: &proj },
                ),
                render_update(target, &set, &filter, Returning::Rows { projection: &proj }),
                render_delete_where(target, &filter, Returning::Rows { projection: &proj }),
            ];
            for stmt in &statements {
                let bare = outside_quotes(stmt.sql());
                prop_assert!(bare.is_some(), "identifier broke out: {}", stmt.sql());
                prop_assert!(!bare.unwrap().contains("ZQX"), "{}", stmt.sql());
                assert_placeholders_match(stmt);
            }
        }
    }
}
