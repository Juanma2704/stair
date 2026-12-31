// SPDX-License-Identifier: Apache-2.0
//! The function step of an org apply (P12.32 § 1.3, PD2): one org-database transaction
//! that drops each function of `stair_fn` that left or changed, then creates and grants
//! each declared one that is missing. A function's comment tells whether it changed
//! (P12.48 PD9); one that the Table API role cannot execute counts as changed too.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use stair_bridge::provision::{
    FunctionDdlSpec, PgRelation, render_function_ddl, render_function_drops,
    render_function_schema, render_function_schema_grant, server_message,
};
use stair_bridge::synced;
use stair_bridge::table_sql::{Param, Statement};
use stair_bridge::{PgSession, RetryHint, SecretSource, WriteError};
use stair_catalog::{OrgId, TableId};

use super::OrgFailure;
use super::steps::{fail, open, past};
use crate::config::OrgDbAdmin;
use crate::install::OrgInstallHook;
use crate::names::storage::{org_database, org_roles};

const CHECK_BODIES: &str = "SET LOCAL check_function_bodies = on";
const SCHEMA: &str = "stair_fn";

/// Each `stair_fn` function with the digest of its definition (PD2).
const FUNCTION_DIGESTS: &str = "SELECT p.proname, pg_catalog.md5(pg_catalog.pg_get_functiondef(p.oid)) \
     FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
     WHERE n.nspname = 'stair_fn'";

/// Each `stair_fn` function: its quoted signature, its name and its comment. The comment is
/// NULL when the role `$1` cannot execute the function, so the step creates and grants it again.
const FUNCTION_COMMENTS: &str = "SELECT pg_catalog.format('%I.%I(%s)', n.nspname, p.proname, \
     pg_catalog.pg_get_function_identity_arguments(p.oid)), p.proname::text, \
     CASE WHEN pg_catalog.has_function_privilege($1::text, p.oid, 'EXECUTE') \
     THEN pg_catalog.obj_description(p.oid, 'pg_proc') END \
     FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
     WHERE n.nspname = 'stair_fn'";

/// One cell: the name and type of each column of the relations `($1[i], $2[i])`, in their
/// order. Empty when none of them exists.
const RELATION_COLUMNS: &str = "SELECT coalesce(pg_catalog.string_agg(pg_catalog.format(\
     '%s %I %s', r.ord, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod)), ', ' \
     ORDER BY r.ord, a.attnum), '') \
     FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS r(schema, name, ord) \
     JOIN pg_catalog.pg_attribute a ON a.attrelid = \
     pg_catalog.to_regclass(pg_catalog.format('%I.%I', r.schema, r.name)) \
     AND a.attnum > 0 AND NOT a.attisdropped";

/// One function ready to create: its name, its rendered spec and, for the kernel's
/// `function_table` (PD2), the tables that it reads and writes: those of its body and of every
/// function it can schedule with `run_later` (P12.46 SA8).
pub(crate) struct FunctionSql {
    pub name: String,
    pub spec: FunctionDdlSpec,
    pub reads: Vec<TableId>,
    pub writes: Vec<TableId>,
    pub relations: BodyRelations,
}

/// The relations of one body alone, unlike [`FunctionSql::reads`] and
/// [`FunctionSql::writes`]: what the function's comment is made from (P12.48 PD9).
#[derive(Default)]
pub(crate) struct BodyRelations {
    /// Named by the body or returned with `setof`: their columns are in the digest.
    pub named: Vec<PgRelation>,
    /// The target of an `INSERT`, `UPDATE` or `DELETE`.
    pub writes: Vec<PgRelation>,
    /// In the `FROM` of a query with a locking clause.
    pub locks: Vec<PgRelation>,
}

/// The functions of one org apply, in declared order.
pub(crate) struct FunctionPlan {
    pub org: OrgId,
    pub functions: Vec<FunctionSql>,
}

/// Runs the step. The first failing statement rolls back and no function changes.
///
/// # Errors
///
/// [`OrgFailure::Function`] when Postgres refuses a `CREATE FUNCTION`; the other
/// variants as for every org-database step.
pub(crate) async fn apply_functions(
    plan: &FunctionPlan,
    pg: &OrgDbAdmin,
    until: Instant,
) -> Result<(), OrgFailure> {
    past(until)?;
    let database = org_database(&plan.org);
    let password = SecretSource::from_env()
        .resolve(&pg.password)
        .map_err(|_| OrgFailure::Permanent {
            object: pg.password.as_str().to_owned(),
            reason: "org database secret unreadable",
        })?;
    let mut session = open(pg, &password, &database).await?;
    session.begin().await.map_err(|err| fail(&database, err))?;
    let stepped = run(
        &mut session,
        plan,
        &org_roles(&plan.org, &pg.user).table_api,
        pg.install.as_ref(),
    )
    .await;
    let ended = match stepped {
        Ok(()) => session
            .commit()
            .await
            .map(drop)
            .map_err(|err| fail(&database, err)),
        Err(failure) => {
            let _ = session.rollback().await;
            Err(failure)
        }
    };
    session.close().await;
    ended
}

async fn run(
    session: &mut PgSession,
    plan: &FunctionPlan,
    table_api_role: &str,
    hook: &dyn OrgInstallHook,
) -> Result<(), OrgFailure> {
    let step = |err| OrgFailure::of_locking(SCHEMA, err);
    session.execute(CHECK_BODIES).await.map_err(step)?;
    // A body check takes table locks, and a merge can hold one for minutes (P12.48 PD10).
    synced::wait_briefly(session).await.map_err(step)?;
    for statement in render_function_schema(table_api_role) {
        session.execute_statement(&statement).await.map_err(step)?;
    }
    let before = digests(session).await?;
    let mut wanted = BTreeMap::new();
    for function in &plan.functions {
        wanted.insert(function.name.as_str(), comment_of(session, function).await?);
    }
    let comments = Statement::rendered(
        FUNCTION_COMMENTS.to_owned(),
        vec![Param::Text(Some(table_api_role.to_owned()))],
    );
    let found = session
        .query_statement_rows(&comments)
        .await
        .map_err(step)?;
    let mut kept = BTreeSet::new();
    let mut dropped = Vec::new();
    for row in found {
        let mut cells = row.into_iter();
        let (Some(Some(signature)), Some(Some(name)), Some(comment)) =
            (cells.next(), cells.next(), cells.next())
        else {
            continue;
        };
        match wanted.get(name.as_str()) {
            Some(want) if comment.as_ref() == Some(want) => {
                kept.insert(name);
            }
            _ => dropped.push(signature),
        }
    }
    for statement in render_function_drops(&dropped) {
        session.execute_statement(&statement).await.map_err(step)?;
    }
    for function in &plan.functions {
        if kept.contains(&function.name) {
            continue;
        }
        let relations = &function.relations;
        for relation in relations.writes.iter().chain(&relations.locks) {
            synced::keep_off_merges(session, relation)
                .await
                .map_err(|err| {
                    if err.is_lock_busy() {
                        OrgFailure::of_locking(relation.table.as_str(), err)
                    } else {
                        function_failure(&function.name, err)
                    }
                })?;
        }
        let comment = function
            .spec
            .render_comment(&wanted[function.name.as_str()]);
        for statement in render_function_ddl(&function.spec)
            .into_iter()
            .chain([comment])
        {
            session
                .execute_statement(&statement)
                .await
                .map_err(|err| function_failure(&function.name, err))?;
        }
    }
    session
        .execute_statement(&render_function_schema_grant(table_api_role))
        .await
        .map_err(step)?;
    let after = digests(session).await?;
    for statement in hook_statements(hook, &before, &after, &plan.functions) {
        session.execute_statement(&statement).await.map_err(step)?;
    }
    Ok(())
}

/// The comment that `function` carries when it is up to date (P12.48 PD9). The columns are
/// those that the relations have now, in this transaction.
async fn comment_of(session: &mut PgSession, function: &FunctionSql) -> Result<String, OrgFailure> {
    let relations = &function.relations;
    let (schemas, tables) = relations
        .named
        .iter()
        .map(|r| (r.schema.as_str().to_owned(), r.table.as_str().to_owned()))
        .unzip();
    let binds = vec![Param::TextArray(schemas), Param::TextArray(tables)];
    let columns = session
        .query_statement_rows(&Statement::rendered(RELATION_COLUMNS.to_owned(), binds))
        .await
        .map_err(|err| fail(SCHEMA, err))?
        .into_iter()
        .flatten()
        .flatten()
        .collect::<String>();
    Ok(function
        .spec
        .comment(&columns, &relations.writes, &relations.locks))
}

/// `(proname, digest)` of every function in `stair_fn`.
async fn digests(session: &mut PgSession) -> Result<BTreeMap<String, String>, OrgFailure> {
    let rows = session
        .query_rows_text(FUNCTION_DIGESTS)
        .await
        .map_err(|err| fail(SCHEMA, err))?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let mut cells = row.into_iter();
            Some((cells.next()??, cells.next()??))
        })
        .collect())
}

/// What the install hook keeps for functions (PD2): the functions that are gone or whose
/// definition changed, and every function's read and write table sets.
fn hook_statements(
    hook: &dyn OrgInstallHook,
    before: &BTreeMap<String, String>,
    after: &BTreeMap<String, String>,
    functions: &[FunctionSql],
) -> Vec<Statement> {
    let forgotten: Vec<String> = before
        .iter()
        .filter(|(name, digest)| after.get(*name) != Some(*digest))
        .map(|(name, _)| name.clone())
        .collect();
    let rows: Vec<(String, [u8; 16], bool)> = functions
        .iter()
        .flat_map(|function| {
            let reads = function.reads.iter().map(|id| (false, id));
            let writes = function.writes.iter().map(|id| (true, id));
            reads
                .chain(writes)
                .map(|(write, id)| (function.name.clone(), *id.0.as_bytes(), write))
        })
        .collect();
    hook.function_rows(&forgotten, &rows)
}

/// A retryable error stays transient or busy; anything else is the function's own refusal.
fn function_failure(name: &str, err: WriteError) -> OrgFailure {
    if err.retry_hint() == RetryHint::Retryable {
        return OrgFailure::of_locking(name, err);
    }
    tracing::warn!(
        function = name,
        error = err.redacted_message(),
        "function refused"
    );
    OrgFailure::Function {
        name: name.to_owned(),
        message: server_message(&err).unwrap_or_else(|| err.redacted_message().to_owned()),
    }
}

#[cfg(test)]
mod install_hook_tests {
    use super::*;
    use crate::install::NoInstallHook;

    fn function(name: &str, reads: &[u128], writes: &[u128]) -> FunctionSql {
        use stair_bridge::provision::{FunctionDdlSpec, ReturnsDdl, Volatility};
        let ids = |raw: &[u128]| {
            raw.iter()
                .map(|n| TableId(uuid::Uuid::from_u128(*n)))
                .collect()
        };
        FunctionSql {
            name: name.to_owned(),
            spec: FunctionDdlSpec {
                name: stair_bridge::ObjectName::new(name),
                params: Vec::new(),
                returns: ReturnsDdl::Void,
                volatility: Volatility::Volatile,
                body: "SELECT 1".to_owned(),
                table_api_role: "api".to_owned(),
            },
            reads: ids(reads),
            writes: ids(writes),
            relations: BodyRelations::default(),
        }
    }

    /// Records what the step hands the hook.
    #[derive(Debug, Default)]
    struct Spy;

    #[async_trait::async_trait]
    impl OrgInstallHook for Spy {
        async fn install(
            &self,
            _: &mut PgSession,
            _: &crate::install::OrgInstallPlan<'_>,
        ) -> Result<(), crate::install::InstallError> {
            Ok(())
        }

        fn purge_table(&self, _: TableId) -> Option<Statement> {
            None
        }

        fn function_rows(
            &self,
            forgotten: &[String],
            rows: &[(String, [u8; 16], bool)],
        ) -> Vec<Statement> {
            vec![Statement::rendered(
                format!("forgotten={forgotten:?} rows={}", rows.len()),
                Vec::new(),
            )]
        }
    }

    fn digests(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(name, digest)| ((*name).to_owned(), (*digest).to_owned()))
            .collect()
    }

    // V16: a removed or changed function is forgotten; an unchanged or added one is not.
    #[test]
    fn install_hook_is_told_which_functions_are_gone_or_changed() {
        let before = digests(&[("gone", "a"), ("changed", "b"), ("same", "c")]);
        let after = digests(&[("changed", "x"), ("same", "c"), ("added", "d")]);

        let statements = hook_statements(&Spy, &before, &after, &[]);

        assert_eq!(
            statements[0].sql(),
            "forgotten=[\"changed\", \"gone\"] rows=0"
        );
    }

    // V16: every read and write of every function is one row.
    #[test]
    fn install_hook_gets_each_read_and_write_as_a_table_id_row() {
        let functions = [function("f", &[1], &[2]), function("g", &[], &[])];
        let none = BTreeMap::new();

        let statements = hook_statements(&Spy, &none, &none, &functions);

        assert_eq!(statements[0].sql(), "forgotten=[] rows=2");
    }

    // V23: the open build writes no kernel row for functions.
    #[test]
    fn install_hook_none_writes_no_function_row() {
        let before = digests(&[("gone", "a")]);
        let functions = [function("f", &[1], &[2])];

        let statements = hook_statements(&NoInstallHook, &before, &BTreeMap::new(), &functions);

        assert!(statements.is_empty());
    }
}
