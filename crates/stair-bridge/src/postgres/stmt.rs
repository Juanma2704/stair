// SPDX-License-Identifier: Apache-2.0
//! Table API statement: SQL text and its ordered bind values, built together.

/// One bound value. Client text always travels as `Text`; SQL casts it to the
/// declared type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Param {
    /// Text, or NULL.
    Text(Option<String>),
    /// `text[]`, bound once for an `in` list.
    TextArray(Vec<String>),
    /// `LIMIT` and `OFFSET`.
    BigInt(i64),
}

/// SQL text plus the values for its `$1..$n` placeholders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    sql: String,
    params: Vec<Param>,
}

impl Statement {
    pub(super) fn new(sql: String, params: Vec<Param>) -> Self {
        Self { sql, params }
    }

    /// A statement rendered by the caller from a validated syntax tree (P12.43 PD4). Client
    /// text still appears only as a bind.
    pub fn rendered(sql: String, params: Vec<Param>) -> Self {
        Self::new(sql, params)
    }

    /// Statement text. Client text appears only as a bind, never in here.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Number of `$n` placeholders.
    pub fn param_count(&self) -> usize {
        self.params.len()
    }

    /// The bind values, in `$n` order.
    pub fn params(&self) -> &[Param] {
        &self.params
    }
}
