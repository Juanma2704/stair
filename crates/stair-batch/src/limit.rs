// SPDX-License-Identifier: Apache-2.0
//! Bounds on authored SQL. Parse, plan and drop recurse once per tree level, and a stack
//! overflow aborts the process: no boundary catches it. So a query is held to a token and an
//! operator count before any parse, and is parsed, planned and dropped on a stack sized for those counts.

use std::future::Future;
use std::panic::AssertUnwindSafe;

use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use stair_rt::{QUERY_STACK_BYTES, catch_unwind, catch_unwind_async};

/// Most tokens, whitespace and comments aside, that one authored query may hold. A parsed tree
/// is no deeper than its tokens, whatever their kind.
///
/// Measured in a debug build at this count: the deepest shapes found (`EXCEPT` and `INTERSECT`
/// chains, about 1,660 levels) need under 64 MiB of stack, half of [`QUERY_STACK_BYTES`]. Join
/// chains of that depth are estimated from shorter ones to need about as much.
/// A view of 200 columns, each `coalesce(cast(nullif(t.s, '') as bigint), 0) as c`, is about
/// 4,200 tokens.
pub(crate) const MAX_QUERY_TOKENS: usize = 5_000;

/// Operator tokens a query may hold. A chain nests one tree level per operator. Some are far
/// deeper a level than a token count allows for: a chain of `IS TRUE` at 2,500 levels overflows
/// 64 MiB in execution. 500 levels of it are about 20 MiB by proportion.
pub(crate) const MAX_OPERATORS: usize = 500;

/// Why `sql` is over [`MAX_OPERATORS`] or [`MAX_QUERY_TOKENS`], if it is.
pub(crate) fn over_query_limit(sql: &str) -> Option<String> {
    let tokens = tokens(sql)?;
    let operators = tokens.iter().filter(|token| is_operator(token)).count();
    if operators > MAX_OPERATORS {
        return Some(format!(
            "query has {operators} operators (and, or, not, comparison, arithmetic); \
             the limit is {MAX_OPERATORS}"
        ));
    }
    (tokens.len() > MAX_QUERY_TOKENS).then(|| {
        format!(
            "query has {} tokens; the limit is {MAX_QUERY_TOKENS}",
            tokens.len()
        )
    })
}

fn is_operator(token: &Token) -> bool {
    match token {
        Token::Word(word) => matches!(
            word.keyword,
            Keyword::AND
                | Keyword::OR
                | Keyword::NOT
                | Keyword::IS
                | Keyword::LIKE
                | Keyword::ILIKE
        ),
        Token::Plus
        | Token::Minus
        | Token::Mul
        | Token::Div
        | Token::Mod
        | Token::StringConcat
        | Token::DoubleColon
        | Token::Eq
        | Token::Neq
        | Token::Lt
        | Token::Gt
        | Token::LtEq
        | Token::GtEq => true,
        _ => false,
    }
}

/// The tokens of `sql` without whitespace and comments, from the iterative tokenizer, so no
/// tree is built. `None` when it does not tokenize: the parser then fails the same way.
pub(crate) fn tokens(sql: &str) -> Option<Vec<Token>> {
    let mut tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize().ok()?;
    tokens.retain(|token| !matches!(token, Token::Whitespace(_)));
    Some(tokens)
}

/// Runs `work` on a new thread with [`QUERY_STACK_BYTES`] of stack and waits for it. `None`
/// when `work` panics or the thread does not start.
pub(crate) fn on_query_stack<T: Send>(work: impl FnOnce() -> T + Send) -> Option<T> {
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(QUERY_STACK_BYTES)
            .spawn_scoped(scope, move || catch_unwind(AssertUnwindSafe(work)))
            .ok()?
            .join()
            .ok()?
            .ok()
    })
}

/// [`on_query_stack`] for planning, which is async: the future is made, run and dropped on the
/// new thread, and the caller's thread is not blocked. `None` as there.
pub(crate) async fn on_query_thread<T, F>(work: impl FnOnce() -> F + Send + 'static) -> Option<T>
where
    T: Send + 'static,
    F: Future<Output = T>,
{
    let (done, reply) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .stack_size(QUERY_STACK_BYTES)
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            if let Ok(value) = runtime.block_on(catch_unwind_async(async move { work().await })) {
                // A caller that gave up no longer listens.
                let _ = done.send(value);
            }
        })
        .ok()?;
    reply.await.ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_leave_out_whitespace_and_comments() {
        let count = |sql| tokens(sql).map(|t| t.len());

        assert_eq!(count("select 1 -- one\n /* two */ as a"), Some(4));
        assert_eq!(count("select 'open"), None);
    }

    fn boom() -> u8 {
        panic!("boom")
    }

    #[tokio::test]
    async fn a_panic_on_the_query_thread_is_a_value() {
        assert_eq!(on_query_stack(|| 1), Some(1));
        assert_eq!(on_query_stack(boom), None);
        assert_eq!(on_query_thread(|| async { 1 }).await, Some(1));
        assert_eq!(on_query_thread(|| async { boom() }).await, None);
    }
}
