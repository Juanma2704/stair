// SPDX-License-Identifier: Apache-2.0
//! # DEPRECATED / STOPPED (2026-09-08)
//!
//! Failed Phase-8 ontology-action attempt. Not production. Do not extend,
//! cite as law, or ship. Redesign from scratch in a later session.
//! Historical reference only of a rejected approach.

//! Ontology-path DML. The only module that constructs those statements.
//!
//! Identifiers are quoted here; callers cannot concatenate SQL. Values travel
//! as bound parameters, never as literals.

use std::fmt;

use crate::ids::{ColumnName, ObjectName};
use crate::types::Value;

use super::config::PgSchema;
use super::probe::CastToken;

fn quote_ident(name: &str) -> String {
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

struct Binder {
    next: usize,
    params: Vec<Value>,
}

impl Binder {
    fn new() -> Self {
        Self {
            next: 1,
            params: Vec::new(),
        }
    }

    fn push_value(&mut self, sql: &mut String, value: &Value) -> usize {
        let n = self.next;
        Self::emit_placeholder(sql, n);
        self.next += 1;
        self.params.push(value.clone());
        n
    }

    fn emit_placeholder(sql: &mut String, n: usize) {
        sql.push('$');
        sql.push_str(&n.to_string());
    }

    fn finish(self, sql: String) -> Prepared {
        Prepared {
            sql,
            params: self.params,
        }
    }
}

/// Rendered statement text plus bound parameters in textual `$n` order.
pub struct Prepared {
    sql: String,
    params: Vec<Value>,
}

impl Prepared {
    /// Statement text. Identifiers are quoted; values are `$n` placeholders.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Bound values, one per `$n` in [`Self::sql`], in textual order.
    pub fn params(&self) -> &[Value] {
        &self.params
    }
}

impl fmt::Debug for Prepared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Prepared")
            .field("sql", &self.sql)
            .field("params", &self.params.len())
            .finish()
    }
}

/// A typed column and the value written to it. Used where D7 needs a cast token.
#[derive(Clone, Copy)]
pub struct TypedAssign<'a> {
    /// Destination column.
    pub column: &'a ColumnName,
    /// Closed-allowlist cast token interpolated into the CTE SELECT list.
    pub cast: CastToken,
    /// Bound value for that column.
    pub value: &'a Value,
}

/// A column and the value written to it. There is no parallel columns/values pair.
#[derive(Clone, Copy)]
pub struct Assign<'a> {
    /// Destination column.
    pub column: &'a ColumnName,
    /// Bound value for that column.
    pub value: &'a Value,
}

/// Non-empty list of [`Assign`]. Empty is unrepresentable — it is not valid SQL.
#[derive(Clone, Copy)]
pub struct Fields<'a>(&'a [Assign<'a>]);

impl<'a> Fields<'a> {
    /// Wrap `assigns` when it is non-empty.
    pub fn new(assigns: &'a [Assign<'a>]) -> Option<Self> {
        if assigns.is_empty() {
            None
        } else {
            Some(Self(assigns))
        }
    }
}

/// Predicate for UPDATE/DELETE `WHERE`. Required; there is no unconditional write.
pub enum Pred {
    /// `"col" = $n`. `Value::Null` still binds NULL; it is not rewritten to `IS NULL`.
    Eq {
        /// Compared column.
        column: ColumnName,
        /// Bound comparison value.
        value: Value,
    },
    /// `"col" IS NULL`. Consumes no placeholder.
    IsNull {
        /// Column tested for SQL NULL.
        column: ColumnName,
    },
    /// Terms joined by ` AND `, always parenthesised. Empty renders `FALSE`.
    All(Vec<Pred>),
}

/// `INSERT INTO s.t (cols) VALUES ($1..$n)`.
pub struct Insert<'a> {
    /// Target schema.
    pub schema: &'a PgSchema,
    /// Target table. Quoted whole; dots are not a schema split.
    pub table: &'a ObjectName,
    /// Non-empty column/value list.
    pub fields: Fields<'a>,
}

/// `UPDATE s.t SET … WHERE …`.
pub struct Update<'a> {
    /// Target schema.
    pub schema: &'a PgSchema,
    /// Target table. Quoted whole; dots are not a schema split.
    pub table: &'a ObjectName,
    /// Non-empty SET list.
    pub set: Fields<'a>,
    /// Required filter.
    pub filter: &'a Pred,
}

/// `DELETE FROM s.t WHERE …`.
pub struct Delete<'a> {
    /// Target schema.
    pub schema: &'a PgSchema,
    /// Target table. Quoted whole; dots are not a schema split.
    pub table: &'a ObjectName,
    /// Required filter.
    pub filter: &'a Pred,
}

/// Update-then-insert CTE, or a key-only INSERT when `fields` is empty.
pub struct Upsert<'a> {
    /// Target schema.
    pub schema: &'a PgSchema,
    /// Target table. Quoted whole; dots are not a schema split.
    pub table: &'a ObjectName,
    /// Primary-key column and value.
    pub key: TypedAssign<'a>,
    /// Non-key fields to SET. Empty falls through to a key-only INSERT.
    pub fields: &'a [TypedAssign<'a>],
}

/// `SELECT col::text FROM s.t WHERE pk = $1 LIMIT 1`.
pub struct PointRead<'a> {
    /// Target schema.
    pub schema: &'a PgSchema,
    /// Target table. Quoted whole; dots are not a schema split.
    pub table: &'a ObjectName,
    /// Projected column (one, no alias).
    pub column: &'a ColumnName,
    /// Primary-key equality.
    pub key: Assign<'a>,
}

fn push_pred(sql: &mut String, binder: &mut Binder, pred: &Pred) {
    match pred {
        Pred::Eq { column, value } => {
            sql.push_str(&quote_ident(column.as_str()));
            sql.push_str(" = ");
            binder.push_value(sql, value);
        }
        Pred::IsNull { column } => {
            sql.push_str(&quote_ident(column.as_str()));
            sql.push_str(" IS NULL");
        }
        Pred::All(terms) => {
            if terms.is_empty() {
                sql.push_str("FALSE");
                return;
            }
            sql.push('(');
            for (i, term) in terms.iter().enumerate() {
                if i > 0 {
                    sql.push_str(" AND ");
                }
                push_pred(sql, binder, term);
            }
            sql.push(')');
        }
    }
}

/// `INSERT INTO … (cols) VALUES ($1..$n)`.
pub fn render_insert(stmt: &Insert<'_>) -> Prepared {
    let mut sql = String::from("INSERT INTO ");
    push_qualified(&mut sql, stmt.schema, stmt.table);
    sql.push_str(" (");
    let mut binder = Binder::new();
    for (i, assign) in stmt.fields.0.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&quote_ident(assign.column.as_str()));
    }
    sql.push_str(") VALUES (");
    for (i, assign) in stmt.fields.0.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        binder.push_value(&mut sql, assign.value);
    }
    sql.push(')');
    binder.finish(sql)
}

/// `UPDATE … SET … WHERE …`.
pub fn render_update(stmt: &Update<'_>) -> Prepared {
    let mut sql = String::from("UPDATE ");
    push_qualified(&mut sql, stmt.schema, stmt.table);
    sql.push_str(" SET ");
    let mut binder = Binder::new();
    for (i, assign) in stmt.set.0.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&quote_ident(assign.column.as_str()));
        sql.push_str(" = ");
        binder.push_value(&mut sql, assign.value);
    }
    sql.push_str(" WHERE ");
    push_pred(&mut sql, &mut binder, stmt.filter);
    binder.finish(sql)
}

/// `DELETE FROM … WHERE …`.
pub fn render_delete(stmt: &Delete<'_>) -> Prepared {
    let mut sql = String::from("DELETE FROM ");
    push_qualified(&mut sql, stmt.schema, stmt.table);
    sql.push_str(" WHERE ");
    let mut binder = Binder::new();
    push_pred(&mut sql, &mut binder, stmt.filter);
    binder.finish(sql)
}

/// Update-then-insert CTE. Empty `fields` is a key-only `INSERT … VALUES ($1)`.
pub fn render_upsert(stmt: &Upsert<'_>) -> Prepared {
    if stmt.fields.is_empty() {
        let mut sql = String::from("INSERT INTO ");
        push_qualified(&mut sql, stmt.schema, stmt.table);
        sql.push_str(" (");
        sql.push_str(&quote_ident(stmt.key.column.as_str()));
        sql.push_str(") VALUES (");
        let mut binder = Binder::new();
        binder.push_value(&mut sql, stmt.key.value);
        sql.push(')');
        return binder.finish(sql);
    }

    let mut sql = String::from("WITH upsert AS (UPDATE ");
    push_qualified(&mut sql, stmt.schema, stmt.table);
    sql.push_str(" SET ");
    let mut binder = Binder::new();
    let mut field_ns = Vec::with_capacity(stmt.fields.len());
    for (i, assign) in stmt.fields.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&quote_ident(assign.column.as_str()));
        sql.push_str(" = ");
        field_ns.push(binder.push_value(&mut sql, assign.value));
    }
    sql.push_str(" WHERE ");
    sql.push_str(&quote_ident(stmt.key.column.as_str()));
    sql.push_str(" = ");
    let key_n = binder.push_value(&mut sql, stmt.key.value);
    sql.push_str(" RETURNING ");
    sql.push_str(&quote_ident(stmt.key.column.as_str()));
    sql.push_str(")\nINSERT INTO ");
    push_qualified(&mut sql, stmt.schema, stmt.table);
    sql.push_str(" (");
    sql.push_str(&quote_ident(stmt.key.column.as_str()));
    for assign in stmt.fields {
        sql.push_str(", ");
        sql.push_str(&quote_ident(assign.column.as_str()));
    }
    sql.push_str(") SELECT ");
    Binder::emit_placeholder(&mut sql, key_n);
    sql.push_str("::");
    sql.push_str(stmt.key.cast.as_str());
    for (assign, n) in stmt.fields.iter().zip(field_ns) {
        sql.push_str(", ");
        Binder::emit_placeholder(&mut sql, n);
        sql.push_str("::");
        sql.push_str(assign.cast.as_str());
    }
    sql.push_str(" WHERE NOT EXISTS (SELECT 1 FROM upsert)");
    binder.finish(sql)
}

/// `SELECT col::text FROM … WHERE pk = $1 LIMIT 1`.
///
/// P8.6 amends P8.4 D9: the projection is cast to `text` so the read is total
/// for `numeric` / `date` / `jsonb`. The predicate, `LIMIT 1`, and parameter
/// list are unchanged.
pub fn render_point_read(stmt: &PointRead<'_>) -> Prepared {
    let mut sql = String::from("SELECT ");
    sql.push_str(&quote_ident(stmt.column.as_str()));
    sql.push_str("::text FROM ");
    push_qualified(&mut sql, stmt.schema, stmt.table);
    sql.push_str(" WHERE ");
    sql.push_str(&quote_ident(stmt.key.column.as_str()));
    sql.push_str(" = ");
    let mut binder = Binder::new();
    binder.push_value(&mut sql, stmt.key.value);
    sql.push_str(" LIMIT 1");
    binder.finish(sql)
}

#[cfg(test)]
#[path = "dml_tests.rs"]
mod tests;
