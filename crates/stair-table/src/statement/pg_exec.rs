// SPDX-License-Identifier: Apache-2.0
//! Postgres execution: a read-only transaction, describe, run, collect (P12.43 PD4).

use serde_json::Value;
use stair_bridge::table_sql::Statement;
use stair_bridge::{PgSession, WriteError};

use super::StatementColumn;
use super::render::PgStatement;
use crate::error::{QueryFault, TableError};
use crate::lake_read::StatementRows;
use crate::model::{OrgId, Principal, SecretRef};
use crate::orgdb::OrgDatabases;
use crate::query::Bounds;

const PLAN_COLUMN: &str = "QUERY PLAN";

/// Runs `statement` for `org` in a `READ ONLY` transaction that always rolls back. The
/// transaction is the second layer: a write that passed the allowlist fails with `25006`.
pub(crate) async fn run(
    orgs: &OrgDatabases,
    org: &OrgId,
    secret: &SecretRef,
    caller: &Principal,
    bounds: &Bounds,
    statement: &PgStatement,
) -> Result<StatementRows, TableError> {
    let mut lease = orgs.session_for_org(org, secret, caller, bounds).await?;
    let db = lease.db();
    let started = db.begin_read_only(bounds.statement_timeout_ms).await;
    let outcome = match started {
        Ok(()) => collect(db, statement).await,
        Err(error) => Err(Fault::Store(error)),
    };
    let rolled_back = lease.db().rollback().await.is_ok();
    match outcome {
        Ok(rows) => {
            if rolled_back {
                lease.release();
            }
            Ok(rows)
        }
        Err(error) => {
            if rolled_back {
                lease.release();
            }
            Err(classify(error.sqlstate(), bounds))
        }
    }
}

/// A store failure, or a row the wrapper did not return as one JSON array.
enum Fault {
    Store(WriteError),
    Cell,
}

impl From<WriteError> for Fault {
    fn from(error: WriteError) -> Self {
        Self::Store(error)
    }
}

impl Fault {
    fn sqlstate(&self) -> &str {
        match self {
            Self::Store(error) => error.sqlstate(),
            Self::Cell => "",
        }
    }
}

async fn collect(db: &mut PgSession, statement: &PgStatement) -> Result<StatementRows, Fault> {
    let plain = Statement::rendered(statement.sql.clone(), statement.params.clone());
    if statement.explain {
        let lines = db.query_statement_rows(&plain).await?;
        return Ok(StatementRows {
            columns: vec![StatementColumn {
                name: PLAN_COLUMN.to_owned(),
                type_name: "text".to_owned(),
            }],
            rows: lines
                .into_iter()
                .map(|cells| {
                    vec![
                        cells
                            .into_iter()
                            .next()
                            .flatten()
                            .map_or(Value::Null, Value::String),
                    ]
                })
                .collect(),
        });
    }
    let described = db.describe_columns(&plain).await?;
    let aliases: Vec<String> = (1..=described.len()).map(|i| format!("c{i}")).collect();
    let list = aliases.join(", ");
    let wrapped = Statement::rendered(
        format!(
            "SELECT json_build_array({list})::text FROM ({}) AS q({list})",
            statement.sql
        ),
        statement.params.clone(),
    );
    let rows = db
        .query_statement_rows(&wrapped)
        .await?
        .into_iter()
        .map(|cells| {
            let text = cells.into_iter().next().flatten().unwrap_or_default();
            match serde_json::from_str::<Value>(&text) {
                Ok(Value::Array(row)) => Ok(row),
                _ => Err(Fault::Cell),
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(StatementRows {
        columns: described
            .into_iter()
            .map(|(name, type_name)| StatementColumn { name, type_name })
            .collect(),
        rows,
    })
}

/// A message from the store never reaches the caller: only its class does.
fn classify(sqlstate: &str, bounds: &Bounds) -> TableError {
    match sqlstate {
        "25006" => TableError::ReadOnlyViolation,
        "42501" => TableError::Unauthorized,
        state if state.starts_with("42") || state.starts_with("22") => TableError::InvalidQuery {
            fault: QueryFault::SqlSyntax,
        },
        _ => bounds.unavailable(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;

    #[test]
    fn a_timeout_a_pool_overrun_and_unknown_states_are_unavailable_with_the_hint() {
        let bounds = Bounds {
            unavailable_retry_after: Duration::from_secs(4),
            ..Bounds::default()
        };
        for state in ["57014", "53200", "40001", "08006", "XX000", ""] {
            assert_eq!(
                classify(state, &bounds),
                TableError::Unavailable {
                    retry_after: Duration::from_secs(4)
                },
                "{state}"
            );
        }
    }

    #[test]
    fn a_write_in_the_read_only_transaction_and_a_bad_statement_are_told_apart() {
        let bounds = Bounds::default();
        assert_eq!(classify("25006", &bounds), TableError::ReadOnlyViolation);
        assert_eq!(classify("42501", &bounds), TableError::Unauthorized);
        for state in ["42703", "42883", "22012"] {
            assert!(
                matches!(classify(state, &bounds), TableError::InvalidQuery { .. }),
                "{state}"
            );
        }
    }

    // Live tests: ignored, and a no-op without `SERVING_POSTGRES_URL`. Run one thread at a time:
    // SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
    //   cargo test -p stair-table --lib statement::pg_exec -- --ignored --test-threads=1
    const SECRET_ENV: &str = "STAIR_TABLE_PG_EXEC_TEST_URL";

    async fn fixture(url: &str, schema: &str) -> OrgDatabases {
        let mut admin = stair_bridge::PgConfig::from_url(url)
            .expect("url")
            .connect()
            .await
            .expect("connect");
        admin.ensure_table_api_request().await.expect("requests");
        for sql in [
            format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
            format!("CREATE SCHEMA {schema}"),
            format!("CREATE TABLE {schema}.customers (id bigint PRIMARY KEY, name text)"),
            format!(
                "CREATE TABLE {schema}.orders (id bigint PRIMARY KEY, cust bigint, total bigint)"
            ),
            format!("INSERT INTO {schema}.customers VALUES (1, 'ann'), (2, 'bob')"),
            format!("INSERT INTO {schema}.orders VALUES (1, 1, 10), (2, 1, 5), (3, 2, 7)"),
        ] {
            admin.execute(&sql).await.expect(&sql);
        }
        // SAFETY: ignored live tests run `--test-threads=1`.
        unsafe { std::env::set_var(SECRET_ENV, url) };
        OrgDatabases::new(stair_bridge::SecretSource::from_env(), crate::AuthMode::Off)
    }

    async fn run_sql(
        orgs: &OrgDatabases,
        bounds: &Bounds,
        sql: String,
        explain: bool,
    ) -> Result<StatementRows, TableError> {
        let statement = PgStatement {
            sql,
            params: Vec::new(),
            explain,
        };
        run(
            orgs,
            &OrgId::new("acme"),
            &SecretRef::new(SECRET_ENV),
            &Principal::org(&OrgId::new("acme")),
            bounds,
            &statement,
        )
        .await
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn live_a_join_and_an_aggregate_return_data_array_rows() {
        let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
            return;
        };
        let schema = format!("pgexec_a_{}", std::process::id());
        let orgs = fixture(&url, &schema).await;
        let sql = format!(
            "SELECT c.name, sum(o.total) AS total FROM {schema}.customers AS c \
             JOIN {schema}.orders AS o ON o.cust = c.id GROUP BY c.name ORDER BY c.name"
        );
        let got = run_sql(&orgs, &Bounds::default(), sql, false)
            .await
            .expect("runs");
        assert_eq!(
            got.rows,
            vec![vec![json!("ann"), json!(15)], vec![json!("bob"), json!(7)]]
        );
        assert_eq!(got.columns[0].name, "name");
        assert_eq!(got.columns[1].name, "total");
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn live_duplicate_output_names_do_not_collide() {
        let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
            return;
        };
        let schema = format!("pgexec_d_{}", std::process::id());
        let orgs = fixture(&url, &schema).await;
        let sql = format!(
            "SELECT c.id, o.id FROM {schema}.customers AS c JOIN {schema}.orders AS o ON o.cust = c.id \
             ORDER BY o.id"
        );
        let got = run_sql(&orgs, &Bounds::default(), sql, false)
            .await
            .expect("runs");
        assert_eq!(got.rows[0], vec![json!(1), json!(1)]);
        assert_eq!(got.rows[2], vec![json!(2), json!(3)]);
        assert_eq!(
            (got.columns[0].name.as_str(), got.columns[1].name.as_str()),
            ("id", "id")
        );
    }

    /// The second layer: a write that slipped past the allowlist fails with `25006`.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn live_a_hand_built_write_fails_in_the_read_only_transaction() {
        let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
            return;
        };
        let schema = format!("pgexec_w_{}", std::process::id());
        let orgs = fixture(&url, &schema).await;
        for sql in [
            format!(
                "WITH w AS (INSERT INTO {schema}.customers VALUES (9, 'x') RETURNING id) SELECT id FROM w"
            ),
            format!("WITH w AS (DELETE FROM {schema}.orders RETURNING id) SELECT id FROM w"),
        ] {
            assert_eq!(
                run_sql(&orgs, &Bounds::default(), sql, false).await.err(),
                Some(TableError::ReadOnlyViolation)
            );
        }
        let count = run_sql(
            &orgs,
            &Bounds::default(),
            format!("SELECT count(*) FROM {schema}.customers"),
            false,
        )
        .await
        .expect("count");
        assert_eq!(count.rows, vec![vec![json!(2)]], "nothing was written");
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn live_a_statement_over_the_timeout_is_unavailable() {
        let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
            return;
        };
        let schema = format!("pgexec_t_{}", std::process::id());
        let orgs = fixture(&url, &schema).await;
        let bounds = Bounds {
            statement_timeout_ms: 100,
            unavailable_retry_after: Duration::from_secs(2),
            ..Bounds::default()
        };
        assert_eq!(
            run_sql(&orgs, &bounds, "SELECT pg_sleep(3)".to_owned(), false)
                .await
                .err(),
            Some(TableError::Unavailable {
                retry_after: Duration::from_secs(2)
            })
        );
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn live_explain_returns_its_plan_lines_as_one_column() {
        let Ok(url) = std::env::var("SERVING_POSTGRES_URL") else {
            return;
        };
        let schema = format!("pgexec_e_{}", std::process::id());
        let orgs = fixture(&url, &schema).await;
        let sql = format!("EXPLAIN SELECT * FROM {schema}.orders");
        let got = run_sql(&orgs, &Bounds::default(), sql, true)
            .await
            .expect("runs");
        assert_eq!(got.columns.len(), 1);
        assert!(!got.rows.is_empty() && got.rows[0].len() == 1);
    }
}
