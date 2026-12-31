// SPDX-License-Identifier: Apache-2.0
//! `$run.*` environment lookup through [`sql_quote`] (D-BS13).

use std::collections::BTreeMap;
use std::fmt;

use chrono::{DateTime, Utc};

use crate::run::{RunContext, TimestampUs};

/// Already-quoted SQL fragment. Construct only via [`sql_quote`] or [`timestamp_literal`].
#[derive(Clone, PartialEq, Eq)]
pub struct SqlLiteral(String);

impl SqlLiteral {
    /// Borrow the quoted fragment, including any surrounding quotes.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SqlLiteral {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SqlLiteral")
    }
}

/// Failures substituting `$run.*`. Names the placeholder, never a rendered statement.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum EnvError {
    /// Name is not bound on this context. No `$group.*` name is.
    #[error("${name} is not bound")]
    Unbound {
        /// Placeholder name after the `$`, e.g. `run.time`.
        name: String,
    },
}

/// Quote `value` as a SQL string literal, escaping embedded single quotes.
#[must_use]
pub fn sql_quote(value: &str) -> SqlLiteral {
    SqlLiteral(format!("'{}'", value.replace('\'', "''")))
}

/// `TIMESTAMP '<iso>'` at microsecond precision, UTC. The shape `WINDOW_LIMIT` emits.
#[must_use]
pub fn timestamp_literal(ts: TimestampUs) -> SqlLiteral {
    SqlLiteral(format!(
        "TIMESTAMP {}",
        sql_quote(&timestamp_iso(ts)).as_str()
    ))
}

/// Bound names for `ctx`: `run.id`, `run.time` and `run.previous_time`.
#[must_use]
pub fn run_env(ctx: &RunContext) -> BTreeMap<String, SqlLiteral> {
    let mut env = BTreeMap::new();
    env.insert("run.id".into(), sql_quote(&ctx.run_id.to_string()));
    env.insert("run.time".into(), timestamp_literal(ctx.time));
    env.insert(
        "run.previous_time".into(),
        timestamp_literal(ctx.previous_time),
    );
    env
}

/// Replace `$run.<name>` by looking up `env`. Single pass: replacement text is not scanned
/// again. Any other `$` text, such as a `$$` dollar quote, is left alone.
///
/// # Errors
///
/// Returns [`EnvError::Unbound`] for an unknown name, and for any `$group.<name>`.
pub fn substitute(sql: &str, env: &BTreeMap<String, SqlLiteral>) -> Result<String, EnvError> {
    const PREFIXES: [&str; 2] = ["$run.", "$group."];
    let mut out = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some(idx) = rest.find('$') {
        out.push_str(&rest[..idx]);
        rest = &rest[idx..];
        let Some(prefix) = PREFIXES.iter().find(|p| rest.starts_with(**p)) else {
            out.push('$');
            rest = &rest[1..];
            continue;
        };
        let name_len = match_name(&rest[prefix.len()..]);
        if name_len == 0 {
            out.push('$');
            rest = &rest[1..];
            continue;
        }
        let end = prefix.len() + name_len;
        let key = &rest[1..end];
        let literal = env.get(key).ok_or_else(|| EnvError::Unbound {
            name: key.to_owned(),
        })?;
        out.push_str(literal.as_str());
        rest = &rest[end..];
    }
    out.push_str(rest);
    Ok(out)
}

fn match_name(s: &str) -> usize {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return 0;
    };
    if !first.is_ascii_alphabetic() && first != '_' {
        return 0;
    }
    let mut end = first.len_utf8();
    for ch in chars {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            end += ch.len_utf8();
        } else {
            break;
        }
    }
    end
}

/// `"%Y-%m-%d %H:%M:%S.%f"` UTC with six fractional digits, space not `T`.
pub(crate) fn timestamp_iso(ts: TimestampUs) -> String {
    // `TimestampUs` is always a renderable instant; epoch is the unreachable fallback.
    let dt =
        DateTime::<Utc>::from_timestamp_micros(ts.micros()).unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
    format!(
        "{}.{:06}",
        dt.format("%Y-%m-%d %H:%M:%S"),
        dt.timestamp_subsec_micros()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn us(micros: i64) -> TimestampUs {
        TimestampUs::new(micros).expect("fixture")
    }

    fn ctx() -> RunContext {
        crate::run::test_ctx(1_700_000_000_123_456, 1_700_003_600_000_000)
    }

    #[test]
    fn sql_quote_matches_python_goldens_and_is_a_literal() {
        for (input, quoted) in [
            ("acme", "'acme'"),
            ("O'Brien", "'O''Brien'"),
            ("a''b", "'a''''b'"),
            ("", "''"),
        ] {
            assert_eq!(sql_quote(input).as_str(), quoted);
        }
        assert!(!format!("{:?}", sql_quote("O'Brien")).contains("O'Brien"));
    }

    #[test]
    fn timestamp_iso_matches_goldens() {
        for (micros, iso) in [
            (0, "1970-01-01 00:00:00.000000"),
            (1_700_000_000_000_000, "2023-11-14 22:13:20.000000"),
            (1_700_000_000_123_456, "2023-11-14 22:13:20.123456"),
            (1_700_000_000_000_001, "2023-11-14 22:13:20.000001"),
            (-1_000_000, "1969-12-31 23:59:59.000000"),
        ] {
            assert_eq!(timestamp_iso(us(micros)), iso, "micros={micros}");
        }
    }

    #[test]
    fn run_bindings_are_typed_timestamp_literals_and_a_quoted_id() {
        let ctx = ctx();
        let env = run_env(&ctx);
        let sql = substitute(
            "ts >= $run.previous_time AND ts < $run.time AND id = $run.id",
            &env,
        )
        .unwrap();
        assert_eq!(
            sql,
            format!(
                "ts >= TIMESTAMP '2023-11-14 22:13:20.123456' AND ts < TIMESTAMP '2023-11-14 23:13:20.000000' AND id = '{}'",
                ctx.run_id
            )
        );
    }

    #[test]
    fn unbound_run_name_and_any_group_name_are_errors() {
        let env = run_env(&ctx());
        for name in ["run.nope", "group.line"] {
            let err = substitute(&format!("SELECT ${name}"), &env).unwrap_err();
            assert_eq!(err, EnvError::Unbound { name: name.into() });
            assert!(err.to_string().contains(&format!("${name}")));
        }
    }

    #[test]
    fn substitution_is_single_pass() {
        let env = BTreeMap::from([("run.id".to_owned(), sql_quote("$run.time"))]);
        let sql = substitute("SELECT $run.id", &env).unwrap();
        assert_eq!(sql, "SELECT '$run.time'");
    }

    #[test]
    fn other_dollar_text_is_left_alone() {
        let env = run_env(&ctx());
        let sql = substitute("SELECT $$a$$, $1, $running, $run. , $run.time", &env).unwrap();
        assert!(sql.starts_with("SELECT $$a$$, $1, $running, $run. , TIMESTAMP '"));
    }
}
