// SPDX-License-Identifier: Apache-2.0
//! Live serving-Postgres tests.
//!
//! Default `cargo test -p stair-bridge --features postgres` leaves these
//! ignored. Point them at a server with `SERVING_POSTGRES_URL`:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-bridge --features postgres --test live_postgres -- --ignored --test-threads=1
//! ```
//!
//! Skips (returns Ok) when `SERVING_POSTGRES_URL` is unset, even under `--ignored`.

#![cfg(feature = "postgres")]

use stair_bridge::dml::{
    Assign, Fields, Insert, PointRead, TypedAssign, Upsert, render_insert, render_point_read,
    render_upsert,
};
use stair_bridge::probe::{CastToken, column_facts};
use stair_bridge::schedule::{
    self, Attempt, AttemptEnd, Cancel, NewRun, PipelineClaim, Run, RunCause, RunError,
    RunErrorCode, RunFilter, RunKind, RunStatus, Slot, SlotKey, ViewRun, ViewStatus,
};
use stair_bridge::synced::{self, LockFor};
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use stair_bridge::table_sql::{
    CmpOp, Isolation, OnConflict, OrderBy, Projection, Returning, Select, Source, Target,
    TypedColumn, Where, render_delete_where, render_insert_rows, render_select, render_update,
};
use stair_bridge::{
    ApplyMode, BeforeCommit, Cell, ClaimError, ClaimRequest, ColumnName, Commit, CommitError,
    Committed, Ddl, EgressClaim, EgressCommit, EgressStore, EgressTable, LogicalColumn,
    LogicalType, ObjectName, Op, Parked, PartitionProgress, PartitionState, PgConfig, PgSchema,
    PgSession, PgStore, PgWriter, PlannedOp, Position, Progress, ProgressStore, Reason, RetryHint,
    Secret, SeedError, SeedStart, Store, StoredPayload, StoredPosition, TableOps, Value,
    WriteError, batch_upserts, decode_stored_payload,
};
use tokio_postgres::types::ToSql;

struct ParseHook {
    calls: AtomicU64,
    fail: bool,
}

impl BeforeCommit for ParseHook {
    fn before_commit(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), WriteError>> + Send + '_>>
    {
        Box::pin(async move {
            tokio::task::yield_now().await;
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail {
                return Err(stair_bridge::RwError::Decode {
                    reason: "private_payload".into(),
                }
                .into());
            }
            Ok(())
        })
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn parse_bridge_fresh_org() {
    let url =
        serving_url().expect("RW-9b requires SERVING_POSTGRES_URL for a disposable Postgres 16+");
    let admin = connect_client().await.expect("admin");
    let version: String = admin
        .query_one("SHOW server_version_num", &[])
        .await
        .expect("version")
        .get(0);
    assert!(version.parse::<u32>().expect("numeric version") >= 160_000);
    let database = format!("rw9b_{}", unique_schema().as_str());
    let mut cfg = parse_url(&url);
    cfg.database = database.clone();
    let roles = stair_bridge::provision::OrgRoles {
        owner: cfg.user.clone(),
        writer: format!("{database}_writer"),
        table_api: format!("{database}_api"),
    };
    admin
        .batch_execute(
            stair_bridge::provision::render_org_database(&database)
                .expect("database DDL")
                .sql(),
        )
        .await
        .expect("fresh database");
    admin
        .batch_execute(&format!(
            "CREATE ROLE {} LOGIN; CREATE ROLE {} LOGIN",
            quote_sql_ident(&roles.writer),
            quote_sql_ident(&roles.table_api)
        ))
        .await
        .expect("fixture roles");
    let mut target_cfg: tokio_postgres::Config = url.parse().expect("Postgres URL");
    target_cfg.dbname(&database);
    let (target, connection) = target_cfg
        .connect(tokio_postgres::NoTls)
        .await
        .expect("fresh org connection");
    let connection = tokio::spawn(async move {
        let _ = connection.await;
    });
    for statement in stair_bridge::provision::render_meta(&roles).expect("meta DDL") {
        target
            .batch_execute(statement.sql())
            .await
            .expect("provision meta");
    }
    let audit: String = target
        .query_one(
            stair_bridge::provision::AUDIT_META,
            &[&roles.owner, &roles.writer, &roles.table_api, &""],
        )
        .await
        .expect("meta audit")
        .get(0);
    assert_eq!(audit, "", "fresh org audit");
    target
        .batch_execute("CREATE TABLE public.parsed (id varchar PRIMARY KEY, body jsonb)")
        .await
        .expect("Parse relation");
    let mut store = PgStore::from(cfg.connect().await.expect("store connection"));
    let columns = vec![
        logical("id", LogicalType::Varchar),
        logical("body", LogicalType::Jsonb),
    ];
    let discovered = store
        .discover(&table("parsed"))
        .await
        .expect("discover")
        .expect("relation");
    assert_eq!(discovered[1].ty, Some(LogicalType::Jsonb));
    let writer = "parse.bridge";
    let state = store
        .claim(&claim_req(writer, &[(0, Some(0))]))
        .await
        .expect("claim");
    let progress = progress_for(writer, 0, 2, state.parts[0].incarnation);
    let tables = [TableOps {
        table: table("parsed"),
        columns,
        key: vec![col("id")],
        mode: ApplyMode::Upsert,
        ops: batch_upserts([vec![
            Value::Text("row".into()),
            Value::Json(r#"{"reading":21.5}"#.into()),
        ]]),
    }];
    let parked = [
        Parked {
            at: Position {
                partition: 0,
                at: at(0),
            },
            timestamp_ms: Some(0),
            table: None,
            reason: Reason::WrongType,
            field: Some("temp".into()),
            key: None,
            value: None,
        },
        Parked {
            at: Position {
                partition: 0,
                at: at(1),
            },
            timestamp_ms: Some(0),
            table: None,
            reason: Reason::InvalidJson,
            field: None,
            key: None,
            value: None,
        },
    ];
    let hook = ParseHook {
        calls: AtomicU64::new(0),
        fail: true,
    };
    let commit = Commit {
        tables: &tables,
        parked: &parked,
        progress: Some(&progress),
        before_commit: Some(&hook),
    };
    let err = store.commit(&commit).await.expect_err("hook fails");
    assert!(matches!(
        err,
        CommitError::Permanent {
            table: None,
            redacted_message: "before_commit",
            ..
        }
    ));
    assert_eq!(hook.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        target
            .query_one("SELECT count(*) FROM public.parsed", &[])
            .await
            .expect("rows")
            .get::<_, i64>(0),
        0
    );
    assert_eq!(
        target
            .query_one("SELECT count(*) FROM stair_meta.dead_letter", &[])
            .await
            .expect("letters")
            .get::<_, i64>(0),
        0
    );
    let boundary: Option<Vec<u8>> = target
        .query_one(
            "SELECT boundary FROM stair_meta.writer_progress WHERE writer = $1",
            &[&writer],
        )
        .await
        .expect("progress")
        .get(0);
    assert_eq!(boundary, Some(at(0).frame));
    let hook = ParseHook {
        calls: AtomicU64::new(0),
        fail: false,
    };
    let mut stale = progress.clone();
    stale.parts[0].incarnation = 0;
    assert!(matches!(
        store
            .commit(&Commit {
                progress: Some(&stale),
                before_commit: Some(&hook),
                ..commit
            })
            .await,
        Err(CommitError::Fenced)
    ));
    assert_eq!(hook.calls.load(Ordering::SeqCst), 0);
    store
        .commit(&Commit {
            before_commit: Some(&hook),
            ..commit
        })
        .await
        .expect("hook succeeds");
    assert_eq!(hook.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        target
            .query_one("SELECT body->>'reading' FROM public.parsed", &[])
            .await
            .expect("Jsonb row")
            .get::<_, String>(0),
        "21.5"
    );
    for (position, field) in [(0, Some("temp")), (1, None)] {
        let row = target
            .query_one(
                "SELECT field FROM stair_meta.dead_letter WHERE position = $1",
                &[&at(position).frame],
            )
            .await
            .expect("field round trip");
        assert_eq!(row.get::<_, Option<String>>(0).as_deref(), field);
    }
    for (id, body) in [("bad\0text", "{}"), ("bad_json", r#"{"bad":"\u0000"}"#)] {
        let err = target
            .execute(
                "INSERT INTO public.parsed VALUES ($1, $2::text::jsonb)",
                &[&id, &body],
            )
            .await
            .expect_err("Postgres refuses NUL");
        assert!(err.as_db_error().is_some(), "server must refuse NUL");
    }
    drop(store);
    drop(target);
    connection.await.expect("close fresh org connection");
    admin
        .batch_execute(&format!(
            "DROP DATABASE {} WITH (FORCE)",
            quote_sql_ident(&database)
        ))
        .await
        .expect("drop disposable org");
    admin
        .batch_execute(&format!(
            "DROP ROLE {}; DROP ROLE {}",
            quote_sql_ident(&roles.writer),
            quote_sql_ident(&roles.table_api)
        ))
        .await
        .expect("drop fixture roles");
}

const INSTANCE: &[u8] = b"live\0topic";

/// A stored boundary on a synthetic instance: opaque to the store, so no log adapter is needed.
fn at(offset: i64) -> StoredPosition {
    let ordinal = offset.to_be_bytes().to_vec();
    StoredPosition {
        frame: [INSTANCE, ordinal.as_slice()].concat(),
        instance: INSTANCE.to_vec(),
        ordinal,
    }
}

fn serving_url() -> Option<String> {
    match std::env::var("SERVING_POSTGRES_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => None,
    }
}

fn parse_url(url: &str) -> PgConfig {
    let url = url.trim();
    let rest = url
        .strip_prefix("postgres://")
        .or_else(|| url.strip_prefix("postgresql://"));
    if let Some(rest) = rest {
        let (auth_host, db) = rest.split_once('/').unwrap_or((rest, "postgres"));
        let database = db.split('?').next().unwrap_or("postgres");
        let (userinfo, hostport) = auth_host.split_once('@').unwrap_or(("postgres", auth_host));
        let (user, password) = match userinfo.split_once(':') {
            Some((u, p)) => (u, p),
            None => (userinfo, ""),
        };
        let (host, port) = match hostport.split_once(':') {
            Some((h, p)) => (h, p.parse().unwrap_or(5432)),
            None => (hostport, 5432),
        };
        return PgConfig::new(host, port, user, Secret::new(password.to_owned()), database);
    }
    let (host, port) = match url.split_once(':') {
        Some((host, port)) => (host.to_string(), port.parse().unwrap_or(5432)),
        None => (url.to_string(), 5432),
    };
    PgConfig::new(
        host,
        port,
        "postgres",
        Secret::new(String::new()),
        "postgres",
    )
}

fn unique_schema() -> PgSchema {
    static N: AtomicU64 = AtomicU64::new(0);
    PgSchema::new(format!(
        "stair_p26_{}_{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ))
    .expect("plain schema ident")
}

fn col(name: &str) -> ColumnName {
    ColumnName::new(name)
}

fn logical(name: &str, ty: LogicalType) -> LogicalColumn {
    LogicalColumn::new(col(name), ty)
}

fn typed<'a>(column: &'a LogicalColumn, value: &'a Value) -> TypedAssign<'a> {
    TypedAssign {
        column: &column.name,
        cast: CastToken::from(column.ty),
        value,
    }
}

fn table(name: &str) -> ObjectName {
    ObjectName::new(name)
}

async fn connect_writer() -> Option<PgWriter> {
    let url = serving_url()?;
    let mut cfg = parse_url(&url);
    cfg.schema = unique_schema();
    let session = cfg
        .connect()
        .await
        .expect("connect serving postgres (is SERVING_POSTGRES_URL up?)");
    Some(PgWriter::new(session))
}

async fn connect_client() -> Option<tokio_postgres::Client> {
    let url = serving_url()?;
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .expect("connect serving postgres (is SERVING_POSTGRES_URL up?)");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Some(client)
}

fn ops(
    table: &ObjectName,
    columns: &[ColumnName],
    key: &[ColumnName],
    rows: &[Vec<Value>],
) -> TableOps {
    TableOps {
        table: table.clone(),
        columns: columns
            .iter()
            .map(|c| LogicalColumn::new(c.clone(), LogicalType::Varchar))
            .collect(),
        key: key.to_vec(),
        mode: if key.is_empty() {
            ApplyMode::Insert
        } else {
            ApplyMode::Upsert
        },
        ops: batch_upserts(rows.iter().cloned()),
    }
}

async fn write_batch(w: &mut PgWriter, tables: &[TableOps]) -> Result<Committed, CommitError> {
    w.commit(&Commit {
        before_commit: None,
        tables,
        parked: &[],
        progress: None,
    })
    .await
}

#[tokio::test]
#[ignore]
async fn export_key_probe_checks_actual_table() {
    let Some(mut writer) = connect_writer().await else {
        return;
    };
    let name = table("export_key_probe");
    let key = [col("id")];
    writer
        .verify_export_key(&name, &key)
        .await
        .expect("absent table allowed");
    let schema = writer.session().unwrap().schema().as_str().to_owned();
    writer
        .session()
        .unwrap()
        .execute(&format!(
            "CREATE TABLE \"{schema}\".export_key_probe (id BIGINT, other BIGINT)"
        ))
        .await
        .unwrap();
    let error = writer.verify_export_key(&name, &key).await.unwrap_err();
    assert_eq!(error.retry_hint(), stair_bridge::RetryHint::Permanent);
    let rows = [vec![Value::BigInt(1)]];
    assert!(matches!(
        write_batch(&mut writer, &[ops(&name, &key, &key, &rows)]).await,
        Err(CommitError::Permanent {
            redacted_message: "missing_export_unique_index",
            ..
        })
    ));
    writer
        .session()
        .unwrap()
        .execute(&format!(
            "CREATE UNIQUE INDEX probe_partial ON \"{schema}\".export_key_probe (id) WHERE id > 0"
        ))
        .await
        .unwrap();
    assert!(writer.verify_export_key(&name, &key).await.is_err());
    writer
        .session()
        .unwrap()
        .execute(&format!(
            "CREATE UNIQUE INDEX probe_full ON \"{schema}\".export_key_probe (id) INCLUDE (other)"
        ))
        .await
        .unwrap();
    writer
        .verify_export_key(&name, &key)
        .await
        .expect("unique key");
    writer
        .session()
        .unwrap()
        .execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
}

fn bind_params(params: &[Value]) -> Vec<&(dyn ToSql + Sync)> {
    params.iter().map(|v| v as &(dyn ToSql + Sync)).collect()
}

#[tokio::test]
#[ignore]
async fn create_with_primary_key_upsert_twice_one_row() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let t = table("orders");
    w.create_table(
        &t,
        &[
            logical("id", LogicalType::BigInt),
            logical("name", LogicalType::Varchar),
        ],
        &[col("id")],
    )
    .await
    .expect("create");

    let columns = [col("id"), col("name")];
    let key = [col("id")];
    let first = [vec![Value::BigInt(1), Value::Text("a".into())]];
    let second = [vec![Value::BigInt(1), Value::Text("b".into())]];
    write_batch(&mut w, &[ops(&t, &columns, &key, &first)])
        .await
        .expect("first upsert");
    write_batch(&mut w, &[ops(&t, &columns, &key, &second)])
        .await
        .expect("second upsert");

    let schema = w
        .session()
        .expect("open session")
        .schema()
        .as_str()
        .to_owned();
    let count = w
        .session()
        .expect("open session")
        .query_i64(&format!(r#"SELECT COUNT(*) FROM "{schema}"."orders""#))
        .await
        .expect("count");
    assert_eq!(count, 1);
}

#[tokio::test]
#[ignore]
async fn write_batch_rolls_back_on_mid_batch_failure() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let t1 = table("kept");
    w.create_table(&t1, &[logical("id", LogicalType::BigInt)], &[col("id")])
        .await
        .expect("create t1");

    let columns = [col("id")];
    let key = [col("id")];
    let rows = [vec![Value::BigInt(1)]];
    let t2 = table("missing_table");
    let err = write_batch(
        &mut w,
        &[
            ops(&t1, &columns, &key, &rows),
            ops(&t2, &columns, &key, &rows),
        ],
    )
    .await
    .expect_err("second table missing");
    assert!(matches!(err, CommitError::Permanent { .. }));
    assert!(!err.to_string().contains("INSERT"));
    assert!(!err.to_string().contains("1"));

    let schema = w
        .session()
        .expect("open session")
        .schema()
        .as_str()
        .to_owned();
    let count = w
        .session()
        .expect("open session")
        .query_i64(&format!(r#"SELECT COUNT(*) FROM "{schema}"."kept""#))
        .await
        .expect("count after rollback");
    assert_eq!(count, 0);
}

#[tokio::test]
#[ignore]
async fn information_schema_display_names_parse() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let t = table("all_types");
    let columns = [
        logical("b", LogicalType::BigInt),
        logical("d", LogicalType::DoublePrecision),
        logical("flag", LogicalType::Boolean),
        logical("ts", LogicalType::Timestamp),
        logical("tstz", LogicalType::Timestamptz),
        logical("v", LogicalType::Varchar),
    ];
    w.create_table(&t, &columns, &[]).await.expect("create");
    let discovered = w
        .discover(&t)
        .await
        .expect("discover")
        .expect("table exists");
    let expected = [
        ("b", Some(LogicalType::BigInt)),
        ("d", Some(LogicalType::DoublePrecision)),
        ("flag", Some(LogicalType::Boolean)),
        ("ts", Some(LogicalType::Timestamp)),
        ("tstz", Some(LogicalType::Timestamptz)),
        ("v", Some(LogicalType::Varchar)),
    ];
    assert_eq!(discovered.len(), expected.len());
    for (got, (name, ty)) in discovered.iter().zip(expected) {
        assert_eq!(got.name.as_str(), name);
        assert_eq!(got.ty, ty, "column {name}");
    }
}

#[tokio::test]
#[ignore]
async fn upsert_cte_insert_then_update_one_row() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let Some(client) = connect_client().await else {
        return;
    };
    let t = table("p84_upsert");
    w.create_table(
        &t,
        &[
            logical("machine_id", LogicalType::BigInt),
            logical("zone", LogicalType::Varchar),
        ],
        &[col("machine_id")],
    )
    .await
    .expect("create");

    let schema = w.session().expect("open session").schema().clone();
    let key_col = logical("machine_id", LogicalType::BigInt);
    let zone_col = logical("zone", LogicalType::Varchar);
    let key = Value::BigInt(3);
    let first = Value::Text("north".into());
    let second = Value::Text("south".into());

    let run = |zone: &Value| {
        render_upsert(&Upsert {
            schema: &schema,
            table: &t,
            key: typed(&key_col, &key),
            fields: &[typed(&zone_col, zone)],
        })
    };

    let insert = run(&first);
    let stmt = client.prepare(insert.sql()).await.expect("prepare insert");
    let params = bind_params(insert.params());
    client.execute(&stmt, &params).await.expect("cte insert");

    let update = run(&second);
    let stmt = client.prepare(update.sql()).await.expect("prepare update");
    let params = bind_params(update.params());
    client.execute(&stmt, &params).await.expect("cte update");

    let count = w
        .session()
        .expect("open session")
        .query_i64(&format!(
            r#"SELECT COUNT(*) FROM "{}"."p84_upsert""#,
            schema.as_str()
        ))
        .await
        .expect("count");
    assert_eq!(count, 1);
    let pk = col("machine_id");
    let projected = col("zone");
    let read = render_point_read(&PointRead {
        schema: &schema,
        table: &t,
        column: &projected,
        key: Assign {
            column: &pk,
            value: &key,
        },
    });
    let stmt = client.prepare(read.sql()).await.expect("prepare read");
    let params = bind_params(read.params());
    let rows = client.query(&stmt, &params).await.expect("read zone");
    assert_eq!(rows.len(), 1);
    let got: String = rows[0].get(0);
    assert_eq!(got, "south");

    w.session()
        .expect("open session")
        .execute(&format!(r#"DROP TABLE "{}"."p84_upsert""#, schema.as_str()))
        .await
        .expect("drop");
}

#[tokio::test]
#[ignore]
async fn point_read_returns_value_and_misses() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let Some(client) = connect_client().await else {
        return;
    };
    let t = table("p84_read");
    w.create_table(
        &t,
        &[
            logical("machine_id", LogicalType::BigInt),
            logical("zone", LogicalType::Varchar),
        ],
        &[col("machine_id")],
    )
    .await
    .expect("create");

    let schema = w.session().expect("open session").schema().clone();
    let key_col = logical("machine_id", LogicalType::BigInt);
    let zone_col = logical("zone", LogicalType::Varchar);
    let key = Value::BigInt(3);
    let zone = Value::Text("north".into());
    let upsert = render_upsert(&Upsert {
        schema: &schema,
        table: &t,
        key: typed(&key_col, &key),
        fields: &[typed(&zone_col, &zone)],
    });
    let stmt = client.prepare(upsert.sql()).await.expect("prepare upsert");
    let params = bind_params(upsert.params());
    client.execute(&stmt, &params).await.expect("seed row");

    let pk = col("machine_id");
    let projected = col("zone");
    let hit = render_point_read(&PointRead {
        schema: &schema,
        table: &t,
        column: &projected,
        key: Assign {
            column: &pk,
            value: &key,
        },
    });
    let stmt = client.prepare(hit.sql()).await.expect("prepare point read");
    let params = bind_params(hit.params());
    let rows = client.query(&stmt, &params).await.expect("point read");
    assert_eq!(rows.len(), 1);
    let got: String = rows[0].get(0);
    assert_eq!(got, "north");

    let missing_key = Value::BigInt(99);
    let miss = render_point_read(&PointRead {
        schema: &schema,
        table: &t,
        column: &projected,
        key: Assign {
            column: &pk,
            value: &missing_key,
        },
    });
    let stmt = client.prepare(miss.sql()).await.expect("prepare miss");
    let params = bind_params(miss.params());
    let rows = client.query(&stmt, &params).await.expect("missing key");
    assert!(rows.is_empty());

    w.session()
        .expect("open session")
        .execute(&format!(r#"DROP TABLE "{}"."p84_read""#, schema.as_str()))
        .await
        .expect("drop");
}

#[tokio::test]
#[ignore]
async fn execute_prepared_binds_params_and_returns_row_count() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let t = table("p86_exec");
    w.create_table(
        &t,
        &[
            logical("machine_id", LogicalType::BigInt),
            logical("zone", LogicalType::Varchar),
        ],
        &[col("machine_id")],
    )
    .await
    .expect("create");

    let schema = w.session().expect("open session").schema().clone();
    let machine_id = col("machine_id");
    let zone = col("zone");
    let k = Value::BigInt(3);
    let z = Value::Text("north".into());
    let assigns = [
        Assign {
            column: &machine_id,
            value: &k,
        },
        Assign {
            column: &zone,
            value: &z,
        },
    ];
    let prepared = render_insert(&Insert {
        schema: &schema,
        table: &t,
        fields: Fields::new(&assigns).expect("non-empty"),
    });
    let n = w
        .session()
        .expect("open session")
        .execute_prepared(&prepared)
        .await
        .expect("insert");
    assert_eq!(n, 1);
    let count = w
        .session()
        .expect("open session")
        .query_i64(&format!(
            r#"SELECT COUNT(*) FROM "{}"."p86_exec""#,
            schema.as_str()
        ))
        .await
        .expect("count");
    assert_eq!(count, 1);
}

#[tokio::test]
#[ignore]
async fn query_cell_no_row_null_and_text() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let t = table("p86_cell");
    w.create_table(
        &t,
        &[
            logical("machine_id", LogicalType::BigInt),
            logical("zone", LogicalType::Varchar),
        ],
        &[col("machine_id")],
    )
    .await
    .expect("create");

    let schema = w.session().expect("open session").schema().clone();
    let pk = col("machine_id");
    let projected = col("zone");
    let machine_id = col("machine_id");
    let zone = col("zone");

    let key_null = Value::BigInt(1);
    let key_text = Value::BigInt(2);
    let null_val = Value::Null;
    let text_val = Value::Text("north".into());
    let null_row = [
        Assign {
            column: &machine_id,
            value: &key_null,
        },
        Assign {
            column: &zone,
            value: &null_val,
        },
    ];
    w.session()
        .expect("open session")
        .execute_prepared(&render_insert(&Insert {
            schema: &schema,
            table: &t,
            fields: Fields::new(&null_row).expect("non-empty"),
        }))
        .await
        .expect("insert null");
    let text_row = [
        Assign {
            column: &machine_id,
            value: &key_text,
        },
        Assign {
            column: &zone,
            value: &text_val,
        },
    ];
    w.session()
        .expect("open session")
        .execute_prepared(&render_insert(&Insert {
            schema: &schema,
            table: &t,
            fields: Fields::new(&text_row).expect("non-empty"),
        }))
        .await
        .expect("insert text");

    let miss_key = Value::BigInt(99);
    let miss = render_point_read(&PointRead {
        schema: &schema,
        table: &t,
        column: &projected,
        key: Assign {
            column: &pk,
            value: &miss_key,
        },
    });
    assert_eq!(
        w.session()
            .expect("open session")
            .query_cell(&miss)
            .await
            .expect("miss"),
        Cell::NoRow
    );

    let null_read = render_point_read(&PointRead {
        schema: &schema,
        table: &t,
        column: &projected,
        key: Assign {
            column: &pk,
            value: &key_null,
        },
    });
    assert_eq!(
        w.session()
            .expect("open session")
            .query_cell(&null_read)
            .await
            .expect("null"),
        Cell::Null
    );

    let text_read = render_point_read(&PointRead {
        schema: &schema,
        table: &t,
        column: &projected,
        key: Assign {
            column: &pk,
            value: &key_text,
        },
    });
    assert_eq!(
        w.session()
            .expect("open session")
            .query_cell(&text_read)
            .await
            .expect("text"),
        Cell::Text("north".into())
    );
}

#[tokio::test]
#[ignore]
async fn query_cell_is_total_across_column_types() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let schema = w.session().expect("open session").schema().clone();
    w.session()
        .expect("open session")
        .execute(&format!(
            r#"CREATE TABLE "{}"."p86_types" (
                id BIGINT PRIMARY KEY,
                n NUMERIC,
                d DATE,
                j JSONB,
                t TEXT,
                ts TIMESTAMPTZ
            )"#,
            schema.as_str()
        ))
        .await
        .expect("create");
    w.session()
        .expect("open session")
        .execute(&format!(
            r#"INSERT INTO "{}"."p86_types"
               VALUES (1, 1.25, '2020-01-15', '{{"a":1}}', 'hello',
                       TIMESTAMPTZ '2020-01-15 12:00:00+00')"#,
            schema.as_str()
        ))
        .await
        .expect("seed");

    let t = table("p86_types");
    let pk = col("id");
    let key = Value::BigInt(1);
    let n_col = col("n");
    let d_col = col("d");
    let j_col = col("j");
    let t_col = col("t");
    let ts_col = col("ts");
    let point = |column: &ColumnName| {
        render_point_read(&PointRead {
            schema: &schema,
            table: &t,
            column,
            key: Assign {
                column: &pk,
                value: &key,
            },
        })
    };

    let stmt = point(&n_col);
    let numeric = w
        .session()
        .expect("open session")
        .query_cell(&stmt)
        .await
        .expect("numeric");
    assert_eq!(numeric, Cell::Text("1.25".into()));

    let stmt = point(&d_col);
    let date = w
        .session()
        .expect("open session")
        .query_cell(&stmt)
        .await
        .expect("date");
    assert_eq!(date, Cell::Text("2020-01-15".into()));

    let stmt = point(&j_col);
    let jsonb = w
        .session()
        .expect("open session")
        .query_cell(&stmt)
        .await
        .expect("jsonb");
    match jsonb {
        Cell::Text(s) => assert!(s.contains("a"), "{s}"),
        other => panic!("jsonb {other:?}"),
    }

    let stmt = point(&t_col);
    let text = w
        .session()
        .expect("open session")
        .query_cell(&stmt)
        .await
        .expect("text");
    assert_eq!(text, Cell::Text("hello".into()));

    let stmt = point(&ts_col);
    let ts = w
        .session()
        .expect("open session")
        .query_cell(&stmt)
        .await
        .expect("timestamptz");
    match ts {
        Cell::Text(s) => assert!(s.contains("2020"), "{s}"),
        other => panic!("timestamptz {other:?}"),
    }
}

#[tokio::test]
#[ignore]
async fn column_facts_none_for_missing_nullable_ordinal() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let schema = w.session().expect("open session").schema().clone();
    w.session()
        .expect("open session")
        .execute(&format!(
            r#"CREATE TABLE "{}"."p86_facts" (
                id BIGINT PRIMARY KEY,
                opt TEXT,
                req TEXT NOT NULL
            )"#,
            schema.as_str()
        ))
        .await
        .expect("create");

    let t = table("p86_facts");
    let facts = column_facts(w.session().expect("open session"), &schema, &t)
        .await
        .expect("facts")
        .expect("table exists");
    assert_eq!(facts.len(), 3);
    assert_eq!(facts[0].name.as_str(), "id");
    assert!(!facts[0].nullable);
    assert_eq!(facts[0].cast, CastToken::from_data_type("bigint"));
    assert_eq!(facts[1].name.as_str(), "opt");
    assert!(facts[1].nullable);
    assert_eq!(facts[1].cast, CastToken::from_data_type("text"));
    assert_eq!(facts[2].name.as_str(), "req");
    assert!(!facts[2].nullable);
    assert_eq!(facts[2].cast, CastToken::from_data_type("text"));

    let missing = column_facts(
        w.session().expect("open session"),
        &schema,
        &table("p86_no_such"),
    )
    .await
    .expect("missing query");
    assert!(missing.is_none());
}

fn fresh(prefix: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    format!(
        "{prefix}{}_{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

fn lazy_store() -> Option<PgStore> {
    store_in(unique_schema())
}

fn store_in(schema: PgSchema) -> Option<PgStore> {
    let url = serving_url()?;
    let mut cfg = parse_url(&url);
    cfg.schema = schema;
    Some(PgStore::lazy(cfg))
}

fn claim_req(writer: &str, parts: &[(i32, Option<i64>)]) -> ClaimRequest {
    ClaimRequest {
        writer: writer.to_owned(),
        stream: "topic".to_owned(),
        partitions: parts
            .iter()
            .map(|(partition, seed)| (*partition, seed.map(at)))
            .collect(),
    }
}

fn progress_for(writer: &str, partition: i32, next: i64, incarnation: i64) -> Progress {
    Progress {
        writer: writer.to_owned(),
        stream: "topic".to_owned(),
        parts: vec![PartitionProgress {
            partition,
            next: at(next),
            incarnation,
        }],
    }
}

async fn seed_inc3(store: &mut PgStore, writer: &str) {
    let req = claim_req(writer, &[(0, Some(10))]);
    let mut state = store.claim(&req).await.expect("first claim");
    for _ in 0..2 {
        state = store.claim(&req).await.expect("reclaim");
    }
    assert_eq!(state.parts[0].incarnation, 3);
    assert_eq!(state.parts[0].position, Some(at(10)));
}

async fn fence_row(writer: &str, partition: i32) -> (Option<i64>, i64, i64) {
    let client = connect_client().await.expect("client");
    let row = client
        .query_one(
            "SELECT boundary_ordinal, epoch, incarnation FROM stair_meta.writer_progress \
             WHERE writer = $1 AND stream = $2 AND partition = $3",
            &[&writer, &"topic", &partition],
        )
        .await
        .expect("fence");
    let ordinal: Option<Vec<u8>> = row.get(0);
    let next = ordinal.map(|bytes| i64::from_be_bytes(bytes.try_into().expect("8 bytes")));
    (next, row.get(1), row.get(2))
}

async fn hold_row(writer: &str, partition: i32) -> tokio::sync::oneshot::Sender<()> {
    let url = serving_url().expect("url");
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let writer = writer.to_owned();
    tokio::spawn(async move {
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("holder");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client.batch_execute("BEGIN").await.expect("begin");
        let locked = client
            .execute(
                "UPDATE stair_meta.writer_progress SET updated_at = now() \
                 WHERE writer = $1 AND stream = $2 AND partition = $3",
                &[&writer, &"topic", &partition],
            )
            .await
            .expect("lock");
        assert_eq!(locked, 1, "holder missed the progress row");
        let _ = ready_tx.send(());
        let _ = release_rx.await;
        let _ = client.batch_execute("ROLLBACK").await;
    });
    tokio::time::timeout(Duration::from_secs(5), ready_rx)
        .await
        .expect("holder ready")
        .expect("holder alive");
    release_tx
}

fn assert_payload(got: Option<StoredPayload>, want: &Option<StoredPayload>) {
    match (&got, want) {
        (Some(StoredPayload::Double(left)), Some(StoredPayload::Double(right))) => {
            assert_eq!(left.to_bits(), right.to_bits());
        }
        _ => assert_eq!(&got, want),
    }
}

#[tokio::test]
#[ignore]
async fn claim_same_epoch_bumps_incarnation() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let writer = fresh("w");
    seed_inc3(&mut store, &writer).await;
    let state = store
        .claim(&claim_req(&writer, &[(0, Some(99))]))
        .await
        .expect("same epoch");
    assert_eq!(state.parts[0].incarnation, 4);
    assert_eq!(state.parts[0].position, Some(at(10)));
    assert_eq!(fence_row(&writer, 0).await, (Some(10), 0, 4));
}

#[tokio::test]
#[ignore]
async fn claim_legacy_epoch_stays_and_a_fresh_row_is_zero() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let writer = fresh("w");
    store
        .claim(&claim_req(&writer, &[(1, None)]))
        .await
        .expect("ensure meta");
    let client = connect_client().await.expect("client");
    client
        .execute(
            "INSERT INTO stair_meta.writer_progress \
             (writer, stream, partition, boundary, boundary_instance, boundary_ordinal, \
              epoch, incarnation) \
             VALUES ($1, 'topic', 0, $2, $3, $4, 7, 1)",
            &[&writer, &at(40).frame, &at(40).instance, &at(40).ordinal],
        )
        .await
        .expect("legacy row");
    let legacy = store
        .claim(&claim_req(&writer, &[(0, Some(99))]))
        .await
        .expect("legacy claim");
    assert_eq!(legacy.parts[0].position, Some(at(40)));
    assert_eq!(legacy.parts[0].incarnation, 2);
    assert_eq!(fence_row(&writer, 0).await, (Some(40), 7, 2));
    let fresh = store
        .claim(&claim_req(&writer, &[(2, Some(3))]))
        .await
        .expect("fresh");
    assert_eq!(fresh.parts[0].position, Some(at(3)));
    assert_eq!(fresh.parts[0].incarnation, 1);
    assert_eq!(fence_row(&writer, 2).await, (Some(3), 0, 1));
    let again = store
        .claim(&claim_req(&writer, &[(2, None)]))
        .await
        .expect("repeat");
    assert_eq!(again.parts[0].position, Some(at(3)));
    assert_eq!(again.parts[0].incarnation, 2);
    assert_eq!(fence_row(&writer, 2).await, (Some(3), 0, 2));
}

#[tokio::test]
#[ignore]
async fn claim_waits_for_the_committed_position() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let writer = fresh("w");
    store
        .claim(&claim_req(&writer, &[(0, Some(10))]))
        .await
        .expect("seed");
    hold_position(&writer, 120, true).await;
    let started = Instant::now();
    let state = tokio::time::timeout(
        Duration::from_secs(3),
        store.claim(&claim_req(&writer, &[(0, None)])),
    )
    .await
    .expect("claim finished")
    .expect("claim");
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(state.parts[0].position, Some(at(120)));
}

#[tokio::test]
#[ignore]
async fn claim_waits_rollback_keeps_the_old_position() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let writer = fresh("w");
    store
        .claim(&claim_req(&writer, &[(0, Some(10))]))
        .await
        .expect("seed");
    hold_position(&writer, 120, false).await;
    let started = Instant::now();
    let state = tokio::time::timeout(
        Duration::from_secs(3),
        store.claim(&claim_req(&writer, &[(0, None)])),
    )
    .await
    .expect("claim finished")
    .expect("claim");
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(state.parts[0].position, Some(at(10)));
}

async fn hold_position(writer: &str, next: i64, commit: bool) {
    let url = serving_url().expect("url");
    let writer = writer.to_owned();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("holder");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client.batch_execute("BEGIN").await.expect("begin");
        let partition = 0i32;
        client
            .execute(
                "UPDATE stair_meta.writer_progress \
                 SET boundary = $4, boundary_instance = $5, boundary_ordinal = $6 \
                 WHERE writer = $1 AND stream = $2 AND partition = $3",
                &[
                    &writer,
                    &"topic",
                    &partition,
                    &at(next).frame,
                    &at(next).instance,
                    &at(next).ordinal,
                ],
            )
            .await
            .expect("update");
        let _ = ready_tx.send(());
        tokio::time::sleep(Duration::from_millis(400)).await;
        let end = if commit { "COMMIT" } else { "ROLLBACK" };
        client.batch_execute(end).await.expect(end);
    });
    tokio::time::timeout(Duration::from_secs(5), ready_rx)
        .await
        .expect("holder ready")
        .expect("holder alive");
}

#[tokio::test]
#[ignore]
async fn claim_missing_row_inserts_seed() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let writer = fresh("w");
    let state = store
        .claim(&claim_req(&writer, &[(0, Some(4)), (1, None)]))
        .await
        .expect("insert");
    assert_eq!(state.parts[0].partition, 0);
    assert_eq!(state.parts[0].position, Some(at(4)));
    assert_eq!(state.parts[0].incarnation, 1);
    assert_eq!(state.parts[1].partition, 1);
    assert_eq!(state.parts[1].position, None);
    assert_eq!(state.parts[1].incarnation, 1);
}

#[tokio::test]
#[ignore]
async fn claim_lock_other_partition_is_not_blocked() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let writer = fresh("w");
    store
        .claim(&claim_req(&writer, &[(0, Some(0)), (1, Some(0))]))
        .await
        .expect("seed");
    let release = hold_row(&writer, 0).await;
    let started = Instant::now();
    let fast = tokio::time::timeout(
        Duration::from_secs(1),
        store.claim(&claim_req(&writer, &[(1, None)])),
    )
    .await;
    if fast.is_err() {
        let _ = release.send(());
        panic!("claim of another partition waited on the locked row");
    }
    fast.expect("timeout").expect("unlocked partition");
    assert!(started.elapsed() < Duration::from_secs(1));
    let started = Instant::now();
    let outcome = tokio::time::timeout(
        Duration::from_secs(4),
        store.claim(&claim_req(&writer, &[(0, None)])),
    )
    .await;
    let _ = release.send(());
    match outcome {
        Ok(Err(ClaimError::Transient(err))) => assert_eq!(err.sqlstate(), "55P03"),
        other => panic!("expected lock timeout, got {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(4));
}

/// A claim skips the DDL only while nothing is missing: an older `writer_progress` still gets
/// its `seeding` column.
#[tokio::test]
#[ignore]
async fn p1311_claim_adds_a_missing_seeding_column() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let writer = fresh("w");
    let request = claim_req(&writer, &[(0, Some(0))]);
    store.claim(&request).await.expect("seed");
    let client = connect_client().await.expect("url");
    client
        .batch_execute("ALTER TABLE stair_meta.writer_progress DROP COLUMN seeding")
        .await
        .expect("drop");

    store.claim(&request).await.expect("claim again");

    client
        .query(
            "SELECT seeding FROM stair_meta.writer_progress LIMIT 0",
            &[],
        )
        .await
        .expect("the column is back");
}

#[tokio::test]
#[ignore]
async fn commit_stale_incarnation_rolls_back() {
    let schema = unique_schema();
    let Some(mut owner) = store_in(schema.clone()) else {
        return;
    };
    let Some(mut stale) = store_in(schema) else {
        return;
    };
    let writer = fresh("w");
    let req = claim_req(&writer, &[(0, Some(0))]);
    let stale_state = stale.claim(&req).await.expect("claim A");
    let owner_state = owner.claim(&req).await.expect("claim B");
    assert_eq!(stale_state.parts[0].incarnation, 1);
    assert_eq!(owner_state.parts[0].incarnation, 2);
    let table_name = fresh("t");
    stale
        .create_table(
            &table(&table_name),
            &[
                logical("id", LogicalType::BigInt),
                logical("name", LogicalType::Varchar),
            ],
            &[col("id")],
        )
        .await
        .expect("create");
    let err = stale
        .commit(&Commit {
            before_commit: None,
            tables: &[row_ops(&table_name, "a")],
            parked: &[],
            progress: Some(&progress_for(
                &writer,
                0,
                1,
                stale_state.parts[0].incarnation,
            )),
        })
        .await
        .expect_err("stale incarnation");
    assert!(matches!(err, CommitError::Fenced));
    let schema = stale
        .session()
        .expect("session")
        .schema()
        .as_str()
        .to_owned();
    let count = stale
        .session()
        .expect("session")
        .query_i64(&format!(
            r#"SELECT COUNT(*) FROM "{schema}"."{table_name}""#
        ))
        .await
        .expect("count");
    assert_eq!(count, 0);
    owner
        .commit(&Commit {
            before_commit: None,
            tables: &[row_ops(&table_name, "b")],
            parked: &[],
            progress: Some(&progress_for(
                &writer,
                0,
                1,
                owner_state.parts[0].incarnation,
            )),
        })
        .await
        .expect("latest claim");
    let client = connect_client().await.expect("client");
    let name: String = client
        .query_one(
            &format!(r#"SELECT name FROM "{schema}"."{table_name}""#),
            &[],
        )
        .await
        .expect("name")
        .get(0);
    assert_eq!(name, "b");
}

fn row_ops(table_name: &str, name: &str) -> TableOps {
    TableOps {
        table: table(table_name),
        columns: vec![
            logical("id", LogicalType::BigInt),
            logical("name", LogicalType::Varchar),
        ],
        key: vec![col("id")],
        mode: ApplyMode::Upsert,
        ops: batch_upserts([vec![Value::BigInt(1), Value::Text(name.to_owned())]]),
    }
}

#[tokio::test]
#[ignore]
async fn payload_kinds_round_trip() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let writer = fresh("w");
    let state = store
        .claim(&claim_req(&writer, &[(0, None)]))
        .await
        .expect("claim");
    let samples = [
        (0, Some(StoredPayload::Bytes(vec![0xff, 0])), None, 2),
        (1, Some(StoredPayload::Str("hi".to_owned())), None, 2),
        (2, Some(StoredPayload::Str("a\"b".to_owned())), None, 3),
        (3, Some(StoredPayload::Int(7)), None, 1),
        (4, Some(StoredPayload::Int(-12)), None, 3),
        (5, Some(StoredPayload::Double(1.5)), None, 8),
        (6, Some(StoredPayload::Double(f64::NAN)), None, 8),
        (7, Some(StoredPayload::Double(f64::INFINITY)), None, 8),
        (8, Some(StoredPayload::Double(f64::NEG_INFINITY)), None, 8),
        (9, Some(StoredPayload::Json("null".to_owned())), None, 4),
        (10, Some(StoredPayload::Json("\"z\"".to_owned())), None, 3),
        (11, None, None, 0),
        (12, None, Some(StoredPayload::Json("null".to_owned())), 4),
    ];
    let parked: Vec<Parked> = samples
        .iter()
        .map(|(offset, key, value, _bytes)| Parked {
            field: None,
            at: Position {
                partition: 0,
                at: at(*offset),
            },
            timestamp_ms: Some(1),
            table: None,
            reason: Reason::ParseFailure,
            key: key.clone(),
            value: value.clone(),
        })
        .collect();
    store
        .commit(&Commit {
            before_commit: None,
            tables: &[],
            parked: &parked,
            progress: Some(&progress_for(&writer, 0, 13, state.parts[0].incarnation)),
        })
        .await
        .expect("commit payloads");
    assert_eq!(fence_row(&writer, 0).await.0, Some(13));
    let client = connect_client().await.expect("client");
    for (offset, key, value, bytes) in &samples {
        let row = client
            .query_one(
                "SELECT key_kind, key::text, key_raw, value_kind, value::text, value_raw, bytes \
                 FROM stair_meta.dead_letter \
                 WHERE writer = $1 AND stream = $2 AND partition = 0 AND position = $3 AND tbl = ''",
                &[&writer, &"topic", &at(*offset).frame],
            )
            .await
            .expect("letter");
        let got_key = decode_stored_payload(
            row.get::<_, Option<String>>(0).as_deref(),
            row.get::<_, Option<String>>(1).as_deref(),
            row.get::<_, Option<Vec<u8>>>(2).as_deref(),
        )
        .expect("key");
        let got_value = decode_stored_payload(
            row.get::<_, Option<String>>(3).as_deref(),
            row.get::<_, Option<String>>(4).as_deref(),
            row.get::<_, Option<Vec<u8>>>(5).as_deref(),
        )
        .expect("value");
        assert_payload(got_key, key);
        assert_payload(got_value, value);
        assert_eq!(row.get::<_, i64>(6), *bytes);
    }
}

fn delete_op(key: Vec<Value>) -> PlannedOp {
    PlannedOp {
        at: Position {
            partition: 0,
            at: at(1),
        },
        timestamp_ms: 0,
        op: Op::Delete(key),
        key: None,
        value: None,
    }
}

fn id_table(name: &ObjectName, mode: ApplyMode, ops: Vec<PlannedOp>) -> TableOps {
    TableOps {
        table: name.clone(),
        columns: vec![
            logical("id", LogicalType::BigInt),
            logical("name", LogicalType::Varchar),
        ],
        key: vec![col("id")],
        mode,
        ops,
    }
}

async fn count_where(w: &mut PgWriter, table_name: &str, predicate: &str) -> i64 {
    let schema = w
        .session()
        .expect("open session")
        .schema()
        .as_str()
        .to_owned();
    w.session()
        .expect("open session")
        .query_i64(&format!(
            r#"SELECT COUNT(*)::bigint FROM "{schema}"."{table_name}" WHERE {predicate}"#
        ))
        .await
        .expect("count")
}

#[tokio::test]
#[ignore]
async fn delete_int_key_removes_the_row() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let table_name = fresh("del");
    let t = table(&table_name);
    w.create_table(
        &t,
        &[
            logical("id", LogicalType::BigInt),
            logical("name", LogicalType::Varchar),
        ],
        &[col("id")],
    )
    .await
    .expect("create");
    let upsert = batch_upserts([
        vec![Value::Int(12), Value::Text("a".into())],
        vec![Value::Int(13), Value::Text("b".into())],
    ]);
    write_batch(&mut w, &[id_table(&t, ApplyMode::Upsert, upsert)])
        .await
        .expect("upsert");
    write_batch(
        &mut w,
        &[id_table(
            &t,
            ApplyMode::Upsert,
            vec![delete_op(vec![Value::Int(12)])],
        )],
    )
    .await
    .expect("delete");
    assert_eq!(count_where(&mut w, &table_name, "id = 12").await, 0);
    assert_eq!(count_where(&mut w, &table_name, "id = 13").await, 1);
}

#[tokio::test]
#[ignore]
async fn delete_then_upsert_keeps_the_row() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let table_name = fresh("ord");
    let t = table(&table_name);
    w.create_table(
        &t,
        &[
            logical("id", LogicalType::BigInt),
            logical("name", LogicalType::Varchar),
        ],
        &[col("id")],
    )
    .await
    .expect("create");
    let mut ops = vec![delete_op(vec![Value::Int(12)])];
    ops.extend(batch_upserts([vec![
        Value::Int(12),
        Value::Text("back".into()),
    ]]));
    write_batch(&mut w, &[id_table(&t, ApplyMode::Upsert, ops)])
        .await
        .expect("delete then upsert");
    assert_eq!(count_where(&mut w, &table_name, "id = 12").await, 1);
    assert_eq!(
        count_where(&mut w, &table_name, "id = 12 AND name = 'back'").await,
        1
    );
}

#[tokio::test]
#[ignore]
async fn delete_two_column_key_uses_key_order() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let table_name = fresh("pair");
    let t = table(&table_name);
    w.create_table(
        &t,
        &[
            logical("a", LogicalType::Varchar),
            logical("b", LogicalType::Varchar),
        ],
        &[col("b"), col("a")],
    )
    .await
    .expect("create");
    let mut batch = ops(
        &t,
        &[col("a"), col("b")],
        &[col("b"), col("a")],
        &[vec![Value::Text("1".into()), Value::Text("2".into())]],
    );
    write_batch(&mut w, std::slice::from_ref(&batch))
        .await
        .expect("upsert");
    batch.ops = vec![delete_op(vec![
        Value::Text("2".into()),
        Value::Text("1".into()),
    ])];
    write_batch(&mut w, &[batch]).await.expect("delete");
    assert_eq!(count_where(&mut w, &table_name, "true").await, 0);
}

#[tokio::test]
#[ignore]
async fn delete_on_insert_mode_writes_nothing() {
    let Some(mut w) = connect_writer().await else {
        return;
    };
    let table_name = fresh("ins");
    let t = table(&table_name);
    w.create_table(
        &t,
        &[
            logical("id", LogicalType::BigInt),
            logical("name", LogicalType::Varchar),
        ],
        &[col("id")],
    )
    .await
    .expect("create");
    write_batch(
        &mut w,
        &[id_table(
            &t,
            ApplyMode::Upsert,
            batch_upserts([vec![Value::Int(1), Value::Text("old".into())]]),
        )],
    )
    .await
    .expect("seed");
    let mut ops = batch_upserts([vec![Value::Int(2), Value::Text("new".into())]]);
    ops.push(delete_op(vec![Value::Int(1)]));
    let err = write_batch(&mut w, &[id_table(&t, ApplyMode::Insert, ops)])
        .await
        .expect_err("insert delete");
    assert!(
        matches!(err, CommitError::Permanent { table: Some(ref name), .. } if name.as_str() == table_name),
        "{err:?}"
    );
    assert_eq!(count_where(&mut w, &table_name, "id = 1").await, 1);
    assert_eq!(count_where(&mut w, &table_name, "id = 2").await, 0);
}

async fn connect_session() -> Option<PgSession> {
    let mut cfg = parse_url(&serving_url()?);
    cfg.schema = unique_schema();
    Some(
        cfg.connect()
            .await
            .expect("connect serving postgres (is SERVING_POSTGRES_URL up?)"),
    )
}

fn typed_col(name: &str, ty: LogicalType) -> TypedColumn {
    TypedColumn {
        name: col(name),
        ty,
    }
}

fn projection(pairs: &[(&str, &str)]) -> Projection {
    Projection::new(pairs.iter().map(|(c, key)| (col(c), col(key))).collect()).expect("non-empty")
}

fn body_rows(cell: &Option<String>) -> Vec<serde_json::Value> {
    let body: serde_json::Value =
        serde_json::from_str(cell.as_deref().expect("body cell")).expect("json body");
    body.as_array().expect("json array").clone()
}

fn assert_body_keys(cell: &Option<String>, expected: &[&str]) {
    let want: std::collections::BTreeSet<&str> = expected.iter().copied().collect();
    for row in body_rows(cell) {
        let got: std::collections::BTreeSet<&str> = row
            .as_object()
            .expect("json object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(got, want, "row {row}");
    }
}

/// A `pg_settings` value as the current transaction sees it.
async fn setting(session: &mut PgSession, name: &str) -> String {
    let schema = PgSchema::new("pg_catalog").expect("plain");
    let relation = table("pg_settings");
    let proj = projection(&[("setting", "setting")]);
    let filter = Where::Cmp {
        column: typed_col("name", LogicalType::Varchar),
        op: CmpOp::Eq,
        value: name.to_owned(),
    };
    let stmt = render_select(&Select {
        source: Source::Relation(Target {
            schema: &schema,
            table: &relation,
        }),
        projection: &proj,
        filter: Some(&filter),
        order: &[],
        limit: None,
        offset: 0,
    });
    let cells = session.query_row_text(&stmt).await.expect("setting");
    body_rows(&cells[2])[0]["setting"]
        .as_str()
        .expect("setting text")
        .to_owned()
}

/// Statements this session still holds, other than the query that asks.
async fn leftover_statements(session: &mut PgSession) -> Vec<String> {
    let schema = PgSchema::new("pg_catalog").expect("plain");
    let relation = table("pg_prepared_statements");
    let proj = projection(&[("statement", "statement")]);
    let stmt = render_select(&Select {
        source: Source::Relation(Target {
            schema: &schema,
            table: &relation,
        }),
        projection: &proj,
        filter: None,
        order: &[],
        limit: None,
        offset: 0,
    });
    let cells = session.query_row_text(&stmt).await.expect("statements");
    body_rows(&cells[2])
        .iter()
        .map(|row| row["statement"].as_str().expect("text").to_owned())
        .filter(|text| !text.contains("pg_prepared_statements"))
        .collect()
}

// V7
#[tokio::test]
#[ignore]
async fn begin_with_sets_level_and_timeout_and_no_statement_outlives_a_transaction() {
    let Some(mut session) = connect_session().await else {
        return;
    };
    let schema = session.schema().clone();
    session
        .execute(&format!(
            r#"CREATE TABLE "{}"."items" (id bigint PRIMARY KEY, name varchar)"#,
            schema.as_str()
        ))
        .await
        .expect("create");
    let relation = table("items");
    let target = Target {
        schema: &schema,
        table: &relation,
    };
    let cols = [
        typed_col("id", LogicalType::BigInt),
        typed_col("name", LogicalType::Varchar),
    ];
    let key = [col("id")];
    let proj = projection(&[("id", "id")]);
    let insert = render_insert_rows(
        target,
        &cols,
        &[vec![Some("1".into()), Some("a".into())]],
        OnConflict::Fail { key: &key },
        Returning::Nothing,
    );
    let read_all = Select {
        source: Source::Relation(target),
        projection: &proj,
        filter: None,
        order: &[],
        limit: None,
        offset: 0,
    };
    let read = render_select(&read_all);
    let bad_filter = Where::Cmp {
        column: typed_col("id", LogicalType::BigInt),
        op: CmpOp::Eq,
        value: "abc".into(),
    };
    let read_bad = render_select(&Select {
        filter: Some(&bad_filter),
        ..read_all
    });

    session
        .begin_with(Isolation::ReadCommitted, 4321)
        .await
        .expect("begin read committed");
    assert_eq!(
        setting(&mut session, "transaction_isolation").await,
        "read committed"
    );
    assert_eq!(setting(&mut session, "statement_timeout").await, "4321");
    session.execute_statement(&insert).await.expect("insert");
    session.query_row_text(&read).await.expect("read");
    session.commit().await.expect("commit");
    assert!(leftover_statements(&mut session).await.is_empty());

    session
        .begin_with(Isolation::RepeatableRead, 1000)
        .await
        .expect("next transaction");
    assert_eq!(
        setting(&mut session, "transaction_isolation").await,
        "repeatable read"
    );
    session.query_row_text(&read).await.expect("read");
    session.commit().await.expect("commit");

    session
        .begin_with(Isolation::ReadCommitted, 5000)
        .await
        .expect("begin");
    let err = session
        .query_row_text(&read_bad)
        .await
        .expect_err("cast of abc to bigint fails at execute");
    assert_eq!(err.sqlstate(), "22P02");
    session.rollback().await.expect("rollback");
    assert!(leftover_statements(&mut session).await.is_empty());
    session
        .begin_with(Isolation::ReadCommitted, 5000)
        .await
        .expect("next transaction after rollback");
    session.query_row_text(&read).await.expect("read");
    session.commit().await.expect("commit");
}

async fn create_typed_table(session: &mut PgSession) -> PgSchema {
    let schema = session.schema().clone();
    session
        .execute(&format!(
            r#"CREATE TABLE "{}"."typed" (k1 bigint, k2 varchar, d double precision, b boolean, ts timestamp, tz timestamptz, name varchar, PRIMARY KEY (k1, k2))"#,
            schema.as_str()
        ))
        .await
        .expect("create");
    schema
}

fn typed_columns() -> Vec<TypedColumn> {
    vec![
        typed_col("k1", LogicalType::BigInt),
        typed_col("k2", LogicalType::Varchar),
        typed_col("d", LogicalType::DoublePrecision),
        typed_col("b", LogicalType::Boolean),
        typed_col("ts", LogicalType::Timestamp),
        typed_col("tz", LogicalType::Timestamptz),
        typed_col("name", LogicalType::Varchar),
    ]
}

fn typed_row(k1: i64, k2: &str, d: &str, name: &str) -> Vec<Option<String>> {
    vec![
        Some(k1.to_string()),
        Some(k2.to_owned()),
        Some(d.to_owned()),
        Some("true".to_owned()),
        Some("2026-01-01 00:00:00".to_owned()),
        Some("2026-01-01T00:00:00Z".to_owned()),
        Some(name.to_owned()),
    ]
}

// V8, probe P-17: inserted count and body keys of writes
#[tokio::test]
#[ignore]
async fn write_bodies_carry_exactly_the_projection_keys_and_count_inserted_rows() {
    let Some(mut session) = connect_session().await else {
        return;
    };
    let schema = create_typed_table(&mut session).await;
    let relation = table("typed");
    let target = Target {
        schema: &schema,
        table: &relation,
    };
    let cols = typed_columns();
    let key = [col("k1"), col("k2")];
    let proj = projection(&[
        ("k1", "ord"),
        ("k2", "ins"),
        ("d", "d"),
        ("b", "b"),
        ("ts", "ts"),
        ("tz", "tz"),
        ("name", "name"),
    ]);
    let keys = ["ord", "ins", "d", "b", "ts", "tz", "name"];
    let returning = Returning::Rows { projection: &proj };

    let merge = |rows: &[Vec<Option<String>>]| {
        render_insert_rows(
            target,
            &cols,
            rows,
            OnConflict::Update { key: &key },
            returning,
        )
    };

    session
        .begin_with(Isolation::ReadCommitted, 5000)
        .await
        .expect("begin");
    let first = session
        .query_row_text(&merge(&[typed_row(1, "a", "1.5", "x")]))
        .await
        .expect("one new key");
    assert_eq!(
        (first[1].as_deref(), first[3].as_deref()),
        (Some("1"), Some("1"))
    );
    assert_body_keys(&first[2], &keys);
    assert!(body_rows(&first[2])[0]["d"].is_number());
    assert_eq!(body_rows(&first[2])[0]["b"], true);

    let again = session
        .query_row_text(&merge(&[typed_row(1, "a", "2.5", "y")]))
        .await
        .expect("one existing key");
    assert_eq!(
        (again[1].as_deref(), again[3].as_deref()),
        (Some("1"), Some("0"))
    );

    let mixed = session
        .query_row_text(&merge(&[
            typed_row(1, "a", "3.5", "z"),
            typed_row(2, "a", "1.0", "n"),
            typed_row(1, "b", "1.0", "n"),
            typed_row(3, "c", "1.0", "n"),
        ]))
        .await
        .expect("one existing, three new");
    assert_eq!(
        (mixed[1].as_deref(), mixed[3].as_deref()),
        (Some("4"), Some("3"))
    );
    assert_body_keys(&mixed[2], &keys);

    let plain = render_insert_rows(
        target,
        &cols,
        &[typed_row(1, "a", "0", "dup"), typed_row(9, "z", "0", "new")],
        OnConflict::Fail { key: &key },
        Returning::Nothing,
    );
    let plain = session.query_row_text(&plain).await.expect("plain insert");
    assert_eq!(plain.len(), 2);
    assert_eq!(
        plain[1].as_deref(),
        Some("1"),
        "the duplicate key is skipped, so rows < input"
    );

    let update = render_update(
        target,
        &[(typed_col("name", LogicalType::Varchar), Some("u".into()))],
        &Where::Cmp {
            column: typed_col("k1", LogicalType::BigInt),
            op: CmpOp::Eq,
            value: "1".into(),
        },
        returning,
    );
    let updated = session.query_row_text(&update).await.expect("update");
    assert_eq!(updated.len(), 3);
    assert_eq!(updated[1].as_deref(), Some("2"));
    assert_body_keys(&updated[2], &keys);

    let delete = render_delete_where(
        target,
        &Where::Cmp {
            column: typed_col("k1", LogicalType::BigInt),
            op: CmpOp::Gte,
            value: "3".into(),
        },
        returning,
    );
    let deleted = session.query_row_text(&delete).await.expect("delete");
    assert_eq!(deleted[1].as_deref(), Some("2"));
    assert_body_keys(&deleted[2], &keys);
    session.commit().await.expect("commit");
}

// V8, probe P-18: row order and keys of reads
#[tokio::test]
#[ignore]
async fn read_order_follows_the_order_key_when_unselected_and_when_keys_tie() {
    let Some(mut session) = connect_session().await else {
        return;
    };
    let schema = create_typed_table(&mut session).await;
    let relation = table("typed");
    let target = Target {
        schema: &schema,
        table: &relation,
    };
    let cols = typed_columns();
    let key = [col("k1"), col("k2")];
    let seed = render_insert_rows(
        target,
        &cols,
        &[
            typed_row(1, "a", "3.0", "x"),
            typed_row(2, "a", "1.0", "x"),
            typed_row(3, "a", "1.0", "x"),
            typed_row(4, "a", "2.0", "x"),
        ],
        OnConflict::Update { key: &key },
        Returning::Nothing,
    );
    session
        .begin_with(Isolation::ReadCommitted, 5000)
        .await
        .expect("begin");
    session.query_row_text(&seed).await.expect("seed");
    session.commit().await.expect("commit");

    let proj = projection(&[("k1", "ord"), ("k2", "ins")]);
    let by_d = |descending: bool, limit: Option<i64>, offset: i64| {
        let order = [OrderBy {
            column: col("d"),
            descending,
            nulls: None,
        }];
        render_select(&Select {
            source: Source::Relation(target),
            projection: &proj,
            filter: None,
            order: &order,
            limit,
            offset,
        })
    };
    let ids = |cells: &[Option<String>]| -> Vec<i64> {
        body_rows(&cells[2])
            .iter()
            .map(|row| row["ord"].as_i64().expect("k1"))
            .collect()
    };

    session
        .begin_with(Isolation::RepeatableRead, 5000)
        .await
        .expect("begin");
    let asc = session
        .query_row_text(&by_d(false, None, 0))
        .await
        .expect("asc");
    assert_body_keys(&asc[2], &["ord", "ins"]);
    let asc_ids = ids(&asc);
    assert_eq!(&asc_ids[2..], [4, 1]);
    assert_eq!(
        std::collections::BTreeSet::from([asc_ids[0], asc_ids[1]]),
        std::collections::BTreeSet::from([2, 3])
    );
    let again = session
        .query_row_text(&by_d(false, None, 0))
        .await
        .expect("asc again");
    assert_eq!(
        ids(&again),
        asc_ids,
        "tie order is stable inside one snapshot"
    );

    let desc = ids(&session
        .query_row_text(&by_d(true, None, 0))
        .await
        .expect("desc"));
    assert_eq!(&desc[..2], [1, 4]);

    let page = session
        .query_row_text(&by_d(false, Some(2), 1))
        .await
        .expect("page");
    // The count cell sees the row past the page (D-CT70); the body never does.
    assert_eq!(page[1].as_deref(), Some("3"));
    assert_eq!(ids(&page), asc_ids[1..3]);

    let none = render_select(&Select {
        source: Source::Relation(target),
        projection: &proj,
        filter: Some(&Where::Cmp {
            column: typed_col("k1", LogicalType::BigInt),
            op: CmpOp::Gt,
            value: "100".into(),
        }),
        order: &[],
        limit: None,
        offset: 0,
    });
    let none = session.query_row_text(&none).await.expect("empty");
    assert_eq!(none[1].as_deref(), Some("0"));
    assert_eq!(none[2].as_deref(), Some("[]"));
    session.commit().await.expect("commit");
}

// V9
#[tokio::test]
#[ignore]
async fn table_api_request_ddl_is_idempotent_and_read_progress_returns_the_streams_rows() {
    let (Some(mut session), Some(mut store)) = (connect_session().await, lazy_store()) else {
        return;
    };
    session
        .ensure_table_api_request()
        .await
        .expect("first apply");
    session
        .ensure_table_api_request()
        .await
        .expect("second apply");
    let relations = session
        .query_i64(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'stair_meta' AND c.relname = 'table_api_request'",
        )
        .await
        .expect("relation count");
    assert_eq!(relations, 1);

    let writer = fresh("w");
    store
        .claim(&claim_req(&writer, &[(0, Some(5)), (1, None)]))
        .await
        .expect("claim");
    let state = session.read_progress(&writer, "topic").await.expect("read");
    assert_eq!(
        state.parts,
        vec![
            PartitionState {
                partition: 0,
                position: Some(at(5)),
                incarnation: 1
            },
            PartitionState {
                partition: 1,
                position: None,
                incarnation: 1
            },
        ]
    );
    let other = session.read_progress(&writer, "other").await.expect("read");
    assert!(other.parts.is_empty());
}

fn quote_sql_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn error_names_relation(err: &WriteError, relation: &str) -> bool {
    let mut current: Option<&dyn std::error::Error> = Some(err);
    while let Some(item) = current {
        if item.to_string().contains(relation) {
            return true;
        }
        current = item.source();
    }
    false
}

async fn assert_sqlstate(client: &tokio_postgres::Client, sql: &str, code: &str) {
    match client.execute(sql, &[]).await {
        Ok(rows) => panic!("{sql} succeeded ({rows} rows)"),
        Err(err) => assert_eq!(
            err.as_db_error().map(|db| db.code().code()),
            Some(code),
            "{sql}: {err}"
        ),
    }
}

async fn relacl(client: &tokio_postgres::Client, schema: &str, relation: &str) -> Option<String> {
    let row = client
        .query_one(
            "SELECT c.relacl::text \
             FROM pg_catalog.pg_class AS c \
             JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema, &relation],
        )
        .await
        .expect("relacl");
    row.get(0)
}

async fn connect_role(url: &str, user: &str, password: &str) -> tokio_postgres::Client {
    let mut cfg: tokio_postgres::Config = url.parse().expect("serving url");
    cfg.user(user);
    cfg.password(password);
    let (client, connection) = cfg
        .connect(tokio_postgres::NoTls)
        .await
        .expect("connect test role");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// D-CT57: the writer's own grant passes only when the schema's owner owns the relation.
#[tokio::test]
#[ignore]
async fn writer_grant_passes_only_on_a_schema_owner_relation() {
    let Some(url) = serving_url() else {
        return;
    };
    let admin = connect_client().await.expect("admin");
    let (writer_role, planter_role) = (fresh("v44w_"), fresh("v44p_"));
    let schema = unique_schema();
    let s = quote_sql_ident(schema.as_str());
    let password = "v44test";
    admin
        .batch_execute(&format!(
            "CREATE ROLE {writer_role} LOGIN NOSUPERUSER PASSWORD '{password}'; \
             CREATE ROLE {planter_role} LOGIN NOSUPERUSER PASSWORD '{password}'; \
             CREATE SCHEMA {s}; \
             GRANT CREATE ON DATABASE postgres TO {writer_role}; \
             GRANT USAGE ON SCHEMA {s} TO {writer_role}; \
             GRANT USAGE, CREATE ON SCHEMA {s} TO {planter_role}; \
             CREATE TABLE {s}.provisioned (id bigint); \
             GRANT INSERT ON {s}.provisioned TO {writer_role};"
        ))
        .await
        .expect("roles and provisioned relation");
    let planter = connect_role(&url, &planter_role, password).await;
    planter
        .batch_execute(&format!(
            "CREATE TABLE {s}.planted (id bigint); \
             GRANT INSERT ON {s}.planted TO {writer_role};"
        ))
        .await
        .expect("planted relation");

    let mut cfg = parse_url(&url);
    cfg.user = writer_role.clone();
    cfg.password = Secret::new(password.to_owned());
    cfg.schema = schema;
    let mut writer = PgWriter::new(cfg.connect().await.expect("writer"));
    writer
        .discover(&table("provisioned"))
        .await
        .expect("schema owner's relation");
    let err = writer
        .discover(&table("planted"))
        .await
        .expect_err("planted relation");
    assert_eq!(err.retry_hint(), RetryHint::Permanent);
    assert!(error_names_relation(&err, "planted"), "{err}");

    drop(writer);
    drop(planter);
    admin
        .batch_execute(&format!(
            "DROP SCHEMA {s} CASCADE; \
             DROP OWNED BY {writer_role}, {planter_role}; \
             DROP ROLE {writer_role}; \
             DROP ROLE {planter_role};"
        ))
        .await
        .expect("cleanup");
}

/// V44a, V44b, and V44c.
#[tokio::test]
#[ignore]
async fn writer_relation_write_grants() {
    let Some(url) = serving_url() else {
        return;
    };
    let admin = connect_client().await.expect("admin");
    admin
        .batch_execute(
            "DO $$ BEGIN \
               CREATE ROLE stair_table_reader NOLOGIN; \
             EXCEPTION WHEN duplicate_object THEN NULL; \
             END $$;",
        )
        .await
        .expect("stair_table_reader");
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let foreign_role = format!("v44f_{}_{}", std::process::id(), stamp);
    let reader_role = format!("v44r_{}_{}", std::process::id(), stamp);
    let password = "v44test";
    admin
        .batch_execute(&format!(
            "CREATE ROLE {foreign_role} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '{password}'; \
             CREATE ROLE {reader_role} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '{password}'; \
             GRANT stair_table_reader TO {reader_role};"
        ))
        .await
        .expect("test roles");

    let mut writer = connect_writer().await.expect("writer");
    let schema = writer
        .session()
        .expect("open session")
        .schema()
        .as_str()
        .to_owned();
    let database: String = admin
        .query_one("SELECT current_database()", &[])
        .await
        .expect("database")
        .get(0);
    admin
        .batch_execute(&format!(
            "GRANT CONNECT ON DATABASE {} TO {foreign_role}, {reader_role}; \
             GRANT USAGE ON SCHEMA {} TO {foreign_role}, {reader_role};",
            quote_sql_ident(&database),
            quote_sql_ident(&schema),
        ))
        .await
        .expect("connect and usage");

    let orders = table("orders");
    writer
        .create_table(
            &orders,
            &[
                logical("id", LogicalType::BigInt),
                logical("name", LogicalType::Varchar),
            ],
            &[col("id")],
        )
        .await
        .expect("create orders");
    let qualified = format!("{}.{}", quote_sql_ident(&schema), quote_sql_ident("orders"));
    let foreign = connect_role(&url, &foreign_role, password).await;
    for sql in [
        format!("INSERT INTO {qualified} (id, name) VALUES (1, 'x')"),
        format!("UPDATE {qualified} SET name = 'y'"),
        format!("DELETE FROM {qualified}"),
        format!("TRUNCATE {qualified}"),
    ] {
        assert_sqlstate(&foreign, &sql, "42501").await;
    }

    let reader = connect_role(&url, &reader_role, password).await;
    reader
        .query(&format!("SELECT id FROM {qualified}"), &[])
        .await
        .expect("reader select");
    assert_sqlstate(
        &reader,
        &format!("INSERT INTO {qualified} (id, name) VALUES (2, 'z')"),
        "42501",
    )
    .await;

    let columns = [col("id"), col("name")];
    let key = [col("id")];
    let row = [vec![Value::BigInt(1), Value::Text("a".into())]];
    write_batch(&mut writer, &[ops(&orders, &columns, &key, &row)])
        .await
        .expect("owner flush");

    let leaked = table("foreign_grant");
    writer
        .create_table(&leaked, &[logical("id", LogicalType::BigInt)], &[col("id")])
        .await
        .expect("create foreign_grant");
    admin
        .batch_execute(&format!(
            "GRANT INSERT ON {}.{} TO {foreign_role}",
            quote_sql_ident(&schema),
            quote_sql_ident("foreign_grant"),
        ))
        .await
        .expect("foreign insert grant");
    let before = relacl(&admin, &schema, "foreign_grant").await;
    let err = writer
        .discover(&leaked)
        .await
        .expect_err("foreign write grant");
    assert_eq!(err.retry_hint(), RetryHint::Permanent);
    assert!(
        error_names_relation(&err, "foreign_grant"),
        "error does not name the relation: {err} / {:?}",
        err.source()
    );
    let after = relacl(&admin, &schema, "foreign_grant").await;
    assert_eq!(before, after, "discover changed grants");

    admin
        .batch_execute(&format!(
            "DROP OWNED BY {foreign_role}, {reader_role}; \
             DROP ROLE {foreign_role}; \
             DROP ROLE {reader_role};"
        ))
        .await
        .expect("drop test roles");
}

const PROVISIONED_PASSWORD: &str = "rw3test";

/// A controller-provisioned target: `stair_meta`, a writer schema with `orders`,
/// and a LOGIN writer role with exactly the program § 1.1 grants. The writer
/// holds no `CREATE` anywhere and no privilege at all on `dead_letter`, so any
/// statement that touches it, or any DDL, fails with `42501`.
struct Provisioned {
    admin: tokio_postgres::Client,
    role: String,
    schema: String,
    cfg: PgConfig,
}

async fn provisioned(prefix: &str) -> Option<Provisioned> {
    let url = serving_url()?;
    let admin = connect_client().await?;
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let role = format!("{prefix}_{}_{stamp}", std::process::id());
    let schema = format!("{prefix}_s_{}_{stamp}", std::process::id());
    let database: String = admin
        .query_one("SELECT current_database()", &[])
        .await
        .expect("database")
        .get(0);
    admin
        .batch_execute(&format!(
            "CREATE ROLE {role} LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE \
               PASSWORD '{PROVISIONED_PASSWORD}'; \
             CREATE SCHEMA {schema}; \
             CREATE TABLE {schema}.orders (id bigint PRIMARY KEY, name varchar); \
             CREATE SCHEMA IF NOT EXISTS stair_meta; \
             CREATE TABLE IF NOT EXISTS stair_meta.writer_progress ( \
               writer text NOT NULL, stream text NOT NULL, partition int NOT NULL, \
               position bigint, epoch bigint NOT NULL, incarnation bigint NOT NULL, \
               boundary bytea, boundary_instance bytea, boundary_ordinal bytea, \
               updated_at timestamptz NOT NULL DEFAULT now(), \
               PRIMARY KEY (writer, stream, partition)); \
             CREATE TABLE IF NOT EXISTS stair_meta.dead_letter ( \
               writer text NOT NULL, stream text NOT NULL, partition int NOT NULL, \
               position bytea NOT NULL, tbl text NOT NULL, reason text NOT NULL, \
               timestamp_ms bigint NOT NULL, key_kind text, key jsonb, key_raw bytea, \
               value_kind text, value jsonb, value_raw bytea, \
               held boolean NOT NULL DEFAULT false, bytes bigint NOT NULL, \
               created_at timestamptz NOT NULL DEFAULT now(), field text, \
               PRIMARY KEY (writer, stream, partition, position, tbl)); \
             CREATE TABLE IF NOT EXISTS stair_meta.table_binding ( \
               table_id bytea PRIMARY KEY, relation text NOT NULL DEFAULT 'x', \
               definition_version bigint NOT NULL DEFAULT 1, stream text, \
               retired_at timestamptz NULL); \
             CREATE TABLE IF NOT EXISTS stair_meta.log_stream ( \
               stream text PRIMARY KEY, instance bytea NOT NULL, \
               created_at timestamptz NOT NULL DEFAULT now(), dropped_at timestamptz NULL); \
             GRANT CONNECT ON DATABASE {database} TO {role}; \
             GRANT USAGE ON SCHEMA {schema}, stair_meta TO {role}; \
             GRANT SELECT, INSERT, UPDATE, DELETE ON {schema}.orders TO {role}; \
             GRANT SELECT, INSERT, UPDATE ON stair_meta.writer_progress TO {role}; \
             GRANT SELECT ON stair_meta.table_binding TO {role};",
            database = quote_sql_ident(&database),
        ))
        .await
        .expect("provisioned fixture");
    let mut cfg = parse_url(&url);
    cfg.user = role.clone();
    cfg.password = Secret::new(PROVISIONED_PASSWORD.to_owned());
    cfg.schema = PgSchema::new(schema.clone()).expect("plain schema ident");
    Some(Provisioned {
        admin,
        role,
        schema,
        cfg,
    })
}

impl Provisioned {
    async fn drop_fixture(&self) {
        self.admin
            .batch_execute(&format!(
                "DROP SCHEMA {schema} CASCADE; DROP OWNED BY {role}; DROP ROLE {role};",
                schema = self.schema,
                role = self.role,
            ))
            .await
            .expect("drop fixture");
    }

    fn orders(&self) -> TableOps {
        TableOps {
            table: table("orders"),
            columns: vec![
                logical("id", LogicalType::BigInt),
                logical("name", LogicalType::Varchar),
            ],
            key: vec![col("id")],
            mode: ApplyMode::Upsert,
            ops: batch_upserts([vec![Value::BigInt(1), Value::Text("a".into())]]),
        }
    }

    async fn backends(&self) -> i64 {
        self.admin
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE usename = $1",
                &[&self.role],
            )
            .await
            .expect("pg_stat_activity")
            .get(0)
    }

    /// Backends close asynchronously after the client drops; wait for the count.
    async fn backends_settle_to(&self, want: i64) -> i64 {
        for _ in 0..40 {
            if self.backends().await == want {
                return want;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.backends().await
    }

    async fn commit_orders(
        &self,
        store: &mut PgStore,
        writer: &str,
        state: &stair_bridge::State,
        next: i64,
    ) -> Result<Committed, CommitError> {
        let progress = Progress {
            writer: writer.to_owned(),
            stream: "topic".to_owned(),
            parts: vec![PartitionProgress {
                partition: 0,
                next: at(next),
                incarnation: state.parts[0].incarnation,
            }],
        };
        let tables = [self.orders()];
        store
            .commit(&Commit {
                before_commit: None,
                tables: &tables,
                parked: &[],
                progress: Some(&progress),
            })
            .await
    }
}

/// V9 live, V11 live, V13 live.
#[tokio::test]
#[ignore]
async fn provisioned_store_claims_and_commits_with_no_ddl_and_no_dead_letter_access() {
    let Some(fixture) = provisioned("rw3w").await else {
        return;
    };
    let writer = fresh("w");
    let mut store = PgStore::provisioned(fixture.cfg.clone());
    let state = store
        .claim(&claim_req(&writer, &[(0, None)]))
        .await
        .expect("provisioned claim: no DDL, no dead_letter read");
    assert_eq!(state.parts[0].position, None);
    fixture
        .commit_orders(&mut store, &writer, &state, 3)
        .await
        .expect("first commit");
    fixture
        .commit_orders(&mut store, &writer, &state, 4)
        .await
        .expect("second commit");
    let reclaimed = store
        .claim(&claim_req(&writer, &[(0, None)]))
        .await
        .expect("reclaim");
    assert_eq!(reclaimed.parts[0].position, Some(at(4)));
    assert_eq!(reclaimed.parts[0].incarnation, 2);

    // Near-miss: the bootstrap store needs CREATE on the database.
    let mut lazy = PgStore::lazy(fixture.cfg.clone());
    let refused = lazy
        .claim(&claim_req(&writer, &[(0, None)]))
        .await
        .expect_err("lazy claim runs DDL");
    assert!(matches!(refused, ClaimError::Permanent(_)), "{refused:?}");

    // Incomplete meta: the claim fails, naming the gap, and runs no DDL.
    fixture
        .admin
        .batch_execute("ALTER TABLE stair_meta.dead_letter RENAME TO dead_letter_gone")
        .await
        .expect("hide dead_letter");
    let incomplete = store.claim(&claim_req(&writer, &[(0, None)])).await;
    fixture
        .admin
        .batch_execute("ALTER TABLE stair_meta.dead_letter_gone RENAME TO dead_letter")
        .await
        .expect("restore dead_letter");
    match incomplete {
        Err(ClaimError::Permanent(err)) => {
            assert_eq!(err.redacted_message(), "stair_meta incomplete");
        }
        other => panic!("expected Permanent stair_meta incomplete, got {other:?}"),
    }
    fixture.drop_fixture().await;
}

/// V10: no session between transactions, none after an error.
#[tokio::test]
#[ignore]
async fn provisioned_store_holds_no_session_between_transactions() {
    let Some(fixture) = provisioned("rw3s").await else {
        return;
    };
    let writer = fresh("w");
    let mut store = PgStore::provisioned(fixture.cfg.clone());
    let state = store
        .claim(&claim_req(&writer, &[(0, None)]))
        .await
        .expect("claim");
    assert_eq!(fixture.backends_settle_to(0).await, 0, "after claim");
    fixture
        .commit_orders(&mut store, &writer, &state, 1)
        .await
        .expect("commit");
    assert_eq!(fixture.backends_settle_to(0).await, 0, "between flushes");

    let mut broken = fixture.orders();
    broken
        .columns
        .push(logical("missing", LogicalType::Varchar));
    broken.ops = batch_upserts([vec![
        Value::BigInt(2),
        Value::Text("b".into()),
        Value::Text("c".into()),
    ]]);
    let progress = Progress {
        writer: writer.clone(),
        stream: "topic".to_owned(),
        parts: vec![PartitionProgress {
            partition: 0,
            next: at(2),
            incarnation: state.parts[0].incarnation,
        }],
    };
    let failed = store
        .commit(&Commit {
            before_commit: None,
            tables: &[broken],
            parked: &[],
            progress: Some(&progress),
        })
        .await;
    assert!(failed.is_err(), "unknown column fails mid-transaction");
    assert_eq!(
        fixture.backends_settle_to(0).await,
        0,
        "after a failed flush"
    );

    // Near-miss: a held store keeps its session.
    // Its connect runs CREATE SCHEMA IF NOT EXISTS, which needs CREATE on the database.
    let database: String = fixture
        .admin
        .query_one("SELECT current_database()", &[])
        .await
        .expect("database")
        .get(0);
    fixture
        .admin
        .batch_execute(&format!(
            "GRANT CREATE ON DATABASE {} TO {}",
            quote_sql_ident(&database),
            fixture.role
        ))
        .await
        .expect("temporary create");
    let mut held = PgStore::lazy(fixture.cfg.clone());
    let tables = [fixture.orders()];
    held.commit(&Commit {
        before_commit: None,
        tables: &tables,
        parked: &[],
        progress: None,
    })
    .await
    .expect("held commit");
    assert_eq!(
        fixture.backends().await,
        1,
        "a held store shows one backend"
    );
    drop(held);
    fixture.drop_fixture().await;
}

/// V8 live: microsecond timestamps round-trip exactly through both column types.
#[tokio::test]
#[ignore]
async fn microsecond_timestamps_round_trip_exactly_through_timestamp_and_timestamptz() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let admin = connect_client().await.expect("admin");
    let micros = [1_700_000_000_000_001_i64, 1_700_000_000_000_002, -1_500_001];
    for (ty, name) in [
        (LogicalType::Timestamptz, "ts_tz"),
        (LogicalType::Timestamp, "ts_naive"),
    ] {
        let relation = table(name);
        let columns = [logical("k", ty), logical("n", LogicalType::BigInt)];
        store
            .create_table(&relation, &columns, &[col("k")])
            .await
            .expect("create");
        let rows: Vec<Vec<Value>> = micros
            .iter()
            .enumerate()
            .map(|(index, us)| vec![Value::TimestampMicros(*us), Value::BigInt(index as i64)])
            .collect();
        let ops = TableOps {
            table: relation,
            columns: columns.to_vec(),
            key: vec![col("k")],
            mode: ApplyMode::Upsert,
            ops: batch_upserts(rows),
        };
        let committed = store
            .commit(&Commit {
                before_commit: None,
                tables: &[ops],
                parked: &[],
                progress: None,
            })
            .await
            .expect("write");
        assert_eq!(committed.rows_affected, 3, "three distinct keys");
        let schema = store
            .session()
            .expect("session")
            .schema()
            .as_str()
            .to_owned();
        let rows = admin
            .query(
                &format!(
                    "SELECT (extract(epoch FROM k) * 1000000)::bigint FROM {}.{name} ORDER BY n",
                    quote_sql_ident(&schema)
                ),
                &[],
            )
            .await
            .expect("read back");
        let got: Vec<i64> = rows.iter().map(|row| row.get(0)).collect();
        assert_eq!(got, micros, "{name}");
    }
}

fn stream_req(writer: &str, stream: &str, parts: &[i32]) -> ClaimRequest {
    ClaimRequest {
        writer: writer.to_owned(),
        stream: stream.to_owned(),
        partitions: parts.iter().map(|p| (*p, None)).collect(),
    }
}

/// Binds a Lake stream to a fresh `table_id`; returns the id's bytes.
async fn bind_stream(admin: &tokio_postgres::Client, stream: &str) -> [u8; 16] {
    let id = *uuid_bytes();
    admin
        .execute(
            "INSERT INTO stair_meta.table_binding (table_id, stream) VALUES ($1, $2)",
            &[&id.as_slice(), &stream],
        )
        .await
        .expect("bind stream");
    id
}

fn uuid_bytes() -> Box<[u8; 16]> {
    static N: AtomicU64 = AtomicU64::new(1);
    let mut id = [0_u8; 16];
    id[..8].copy_from_slice(
        &std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
            .to_be_bytes()[8..],
    );
    id[8..].copy_from_slice(&N.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    Box::new(id)
}

/// Runs the cut's statements on `client`, inside its open transaction.
async fn run_cut(client: &tokio_postgres::Client, id: [u8; 16]) {
    let hex: String = id.iter().map(|b| format!("{b:02x}")).collect();
    let statements = stair_bridge::provision::render_binding_retire(id);
    client
        .execute(statements[0].sql(), &[])
        .await
        .expect("lock");
    client
        .execute(statements[1].sql(), &[&hex])
        .await
        .expect("cut");
}

async fn incarnations(admin: &tokio_postgres::Client, stream: &str) -> Vec<(i32, i64)> {
    admin
        .query(
            "SELECT partition, incarnation FROM stair_meta.writer_progress \
             WHERE stream = $1 ORDER BY partition",
            &[&stream],
        )
        .await
        .expect("read progress")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

async fn retired_at(admin: &tokio_postgres::Client, id: [u8; 16]) -> Option<String> {
    admin
        .query_one(
            "SELECT retired_at::text FROM stair_meta.table_binding WHERE table_id = $1",
            &[&id.as_slice()],
        )
        .await
        .expect("binding")
        .get(0)
}

/// V51: the cut marks once, moves every fence of its stream, and a replay or a
/// missing binding writes nothing.
#[tokio::test]
#[ignore]
async fn retire_cut_marks_once_and_is_a_no_op_when_replayed_or_absent() {
    let Some(fixture) = provisioned("rw8c").await else {
        return;
    };
    let stream = fresh("cut");
    let writer = fresh("w");
    let id = bind_stream(&fixture.admin, &stream).await;
    let mut store = PgStore::provisioned(fixture.cfg.clone());
    store
        .claim(&stream_req(&writer, &stream, &[0, 1]))
        .await
        .expect("claim");

    run_cut(&fixture.admin, id).await;
    let first = retired_at(&fixture.admin, id).await;
    let fences = incarnations(&fixture.admin, &stream).await;
    run_cut(&fixture.admin, id).await;
    run_cut(&fixture.admin, *uuid_bytes()).await;

    assert!(first.is_some());
    assert_eq!(fences, vec![(0, 2), (1, 2)]);
    assert_eq!(retired_at(&fixture.admin, id).await, first);
    assert_eq!(incarnations(&fixture.admin, &stream).await, fences);
    fixture.drop_fixture().await;
}

/// V51 claim first: a claim holding the lock with a first insert and an existing
/// row makes the cut wait; the cut then moves both fences and a stale flush rolls back.
#[tokio::test]
#[ignore]
async fn retire_cut_waits_for_a_claim_then_fences_every_partition() {
    let Some(fixture) = provisioned("rw8d").await else {
        return;
    };
    let stream = fresh("cf");
    let writer = fresh("w");
    let id = bind_stream(&fixture.admin, &stream).await;
    let mut store = PgStore::provisioned(fixture.cfg.clone());
    store
        .claim(&stream_req(&writer, &stream, &[0]))
        .await
        .expect("claim 0");
    let claimer = connect_client().await.expect("claimer");
    claimer.batch_execute("BEGIN").await.expect("begin");
    claimer
        .execute(
            "SELECT pg_advisory_xact_lock(hashtext('stair_meta')::bigint)",
            &[],
        )
        .await
        .expect("claim lock");
    claimer
        .batch_execute(&format!(
            "UPDATE stair_meta.writer_progress SET incarnation = incarnation + 1 \
               WHERE stream = '{stream}'; \
             INSERT INTO stair_meta.writer_progress \
               (writer, stream, partition, epoch, incarnation) \
               VALUES ('{writer}', '{stream}', 1, 0, 1)"
        ))
        .await
        .expect("claim writes");
    let cutter = connect_client().await.expect("cutter");
    let cut = tokio::spawn(async move { run_cut(&cutter, id).await });
    tokio::time::sleep(Duration::from_millis(400)).await;
    let waiting = !cut.is_finished();
    claimer.batch_execute("COMMIT").await.expect("commit claim");
    cut.await.expect("cut");

    assert!(waiting, "the cut did not wait for the claim");
    assert_eq!(
        incarnations(&fixture.admin, &stream).await,
        vec![(0, 3), (1, 2)]
    );
    let stale = fixture
        .admin
        .execute(
            "UPDATE stair_meta.writer_progress SET boundary = '\\x00' \
             WHERE writer = $1 AND stream = $2 AND partition = 0 AND incarnation = 2",
            &[&writer, &stream],
        )
        .await
        .expect("stale flush");
    assert_eq!(stale, 0, "a stale flush must be fenced");
    fixture.drop_fixture().await;
}

/// V51 cut first: a claim for an unseen partition waits, then is refused
/// `Permanent "table retired"` and inserts no row. A rolled-back cut lets it through.
#[tokio::test]
#[ignore]
async fn claim_waits_for_a_cut_then_is_refused_and_writes_nothing() {
    let Some(fixture) = provisioned("rw8e").await else {
        return;
    };
    let writer = fresh("w");
    for commit in [true, false] {
        let stream = fresh("cut");
        let id = bind_stream(&fixture.admin, &stream).await;
        let cutter = connect_client().await.expect("cutter");
        cutter.batch_execute("BEGIN").await.expect("begin");
        run_cut(&cutter, id).await;
        let cfg = fixture.cfg.clone();
        let (w, s) = (writer.clone(), stream.clone());
        let claim = tokio::spawn(async move {
            PgStore::provisioned(cfg)
                .claim(&stream_req(&w, &s, &[7]))
                .await
        });
        tokio::time::sleep(Duration::from_millis(400)).await;
        let waiting = !claim.is_finished();
        cutter
            .batch_execute(if commit { "COMMIT" } else { "ROLLBACK" })
            .await
            .expect("end cut");
        let result = claim.await.expect("claim task");

        assert!(waiting, "the claim did not wait for the cut");
        if commit {
            match result {
                Err(ClaimError::Permanent(err)) => {
                    assert_eq!(err.redacted_message(), "table retired");
                }
                other => panic!("expected Permanent table retired, got {other:?}"),
            }
            assert!(incarnations(&fixture.admin, &stream).await.is_empty());
        } else {
            result.expect("claim after a rolled-back cut");
            assert_eq!(retired_at(&fixture.admin, id).await, None);
            assert_eq!(incarnations(&fixture.admin, &stream).await, vec![(7, 1)]);
        }
    }
    fixture.drop_fixture().await;
}

/// PA-RC10: apply step 6 reads the cut through `observe_binding_retired`:
/// empty before the cut, `retired` after, empty for an absent binding.
#[tokio::test]
#[ignore]
async fn observe_binding_retired_reads_the_cut() {
    let Some(fixture) = provisioned("rw8c_observe").await else {
        return;
    };
    let stream = fresh("observe");
    let id = bind_stream(&fixture.admin, &stream).await;
    let hex: String = id.iter().map(|b| format!("{b:02x}")).collect();
    let observe = |hex: String| {
        let admin = &fixture.admin;
        async move {
            let statement = stair_bridge::provision::observe_binding_retired(&id);
            admin
                .query_one(statement.sql(), &[&hex])
                .await
                .expect("observe")
                .get::<_, String>(0)
        }
    };

    let before = observe(hex.clone()).await;
    run_cut(&fixture.admin, id).await;
    let after = observe(hex).await;
    let absent = observe("00".repeat(16)).await;

    assert_eq!(before, "");
    assert_eq!(after, "retired");
    assert_eq!(absent, "");
}

fn function_spec(
    name: &str,
    returns: stair_bridge::provision::ReturnsDdl,
    volatility: stair_bridge::provision::Volatility,
    body: &str,
    role: &str,
) -> stair_bridge::provision::FunctionDdlSpec {
    use stair_bridge::provision::{DefaultDdl, FunctionDdlSpec, ParamDdl};
    FunctionDdlSpec {
        name: table(name),
        params: vec![
            ParamDdl {
                name: col("status"),
                ty: LogicalType::Text,
                default: DefaultDdl::Absent,
            },
            ParamDdl {
                name: col("since"),
                ty: LogicalType::Timestamptz,
                default: DefaultDdl::Literal("1970-01-01T00:00:00Z".into()),
            },
        ],
        returns,
        volatility,
        body: body.into(),
        table_api_role: role.into(),
    }
}

/// P12.32 UV-2 and UV-4: the create, catalog read, read-only refusal, and a re-apply that
/// drops every function and changes a return type, against a real Postgres 16.
#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn functions_create_catalog_read_only_and_reapply() {
    use stair_bridge::provision::{
        ReturnsDdl, Volatility, render_function_ddl, render_function_drops,
        render_function_inventory,
    };
    let url = serving_url().expect("SERVING_POSTGRES_URL");
    let admin = connect_client().await.expect("admin");
    let database = format!("fn_{}", unique_schema().as_str());
    let role = format!("{database}_api");
    admin
        .batch_execute(&format!("CREATE DATABASE \"{database}\""))
        .await
        .expect("database");
    admin
        .batch_execute(&format!("CREATE ROLE \"{role}\" LOGIN"))
        .await
        .expect("role");
    let mut cfg = parse_url(&url);
    cfg.database = database.clone();
    let mut target_cfg: tokio_postgres::Config = url.parse().expect("url");
    target_cfg.dbname(&database);
    let (target, connection) = target_cfg
        .connect(tokio_postgres::NoTls)
        .await
        .expect("target");
    let connection = tokio::spawn(async move {
        let _ = connection.await;
    });
    target
        .batch_execute(
            "CREATE TABLE public.t_a (id bigint PRIMARY KEY, status text); \
             INSERT INTO public.t_a VALUES (1, 'open'), (2, 'closed'); \
             CREATE SCHEMA stair_fn",
        )
        .await
        .expect("table");
    let read = "SELECT id, status FROM public.t_a WHERE status = status";
    let rows = ReturnsDdl::Table(vec![
        (col("id"), LogicalType::BigInt),
        (col("status"), LogicalType::Text),
    ]);
    let write = "UPDATE public.t_a SET status = 'x'";
    for (name, returns, volatility, body) in [
        ("open_orders", rows.clone(), Volatility::Stable, read),
        ("touch", ReturnsDdl::Void, Volatility::Volatile, write),
    ] {
        let spec = function_spec(name, returns, volatility, body, &role);
        for statement in render_function_ddl(&spec) {
            target
                .batch_execute(statement.sql())
                .await
                .expect("apply statement");
        }
    }
    let mut session = cfg.connect().await.expect("session");

    let catalog = |name: &'static str| stair_bridge::table_sql::render_function_catalog(name);
    let found = session
        .query_statement_rows(&catalog("open_orders"))
        .await
        .expect("catalog");
    let cell = |row: &Vec<Option<String>>, i: usize| row[i].clone().unwrap_or_default();
    let kinds: Vec<(String, String, String)> = found
        .iter()
        .map(|r| (cell(r, 0), cell(r, 2), cell(r, 4)))
        .collect();
    assert!(
        kinds.contains(&("arg".into(), "status".into(), "false".into())),
        "{kinds:?}"
    );
    assert!(
        kinds.contains(&("arg".into(), "since".into(), "true".into())),
        "{kinds:?}"
    );
    assert!(
        kinds.contains(&("ret".into(), String::new(), "s".into())),
        "{kinds:?}"
    );
    assert_eq!(found.iter().filter(|r| cell(r, 0) == "col").count(), 2);
    let missing = session
        .query_statement_rows(&catalog("nope"))
        .await
        .expect("none");
    assert!(missing.is_empty());

    session.begin_read_only(5_000).await.expect("begin");
    let refused = session
        .execute("SELECT stair_fn.touch('open')")
        .await
        .expect_err("a write in a read-only transaction");
    assert_eq!(refused.sqlstate(), "25006");
    session.rollback().await.expect("rollback");

    // UV-4: drop all, then create the same name with another return type.
    let inventory: Vec<String> = session
        .query_statement_rows(&render_function_inventory())
        .await
        .expect("inventory")
        .into_iter()
        .filter_map(|mut row| row.remove(0))
        .collect();
    assert_eq!(inventory.len(), 2, "{inventory:?}");
    target.batch_execute("BEGIN").await.expect("begin apply");
    for statement in render_function_drops(&inventory) {
        target.batch_execute(statement.sql()).await.expect("drop");
    }
    let changed = function_spec(
        "open_orders",
        ReturnsDdl::Scalar(LogicalType::BigInt),
        Volatility::Stable,
        "SELECT count(*) FROM public.t_a",
        &role,
    );
    for statement in render_function_ddl(&changed) {
        target
            .batch_execute(statement.sql())
            .await
            .expect("recreate");
    }
    target.batch_execute("COMMIT").await.expect("commit apply");
    let after = session
        .query_statement_rows(&catalog("open_orders"))
        .await
        .expect("catalog after");
    assert_eq!(after.iter().filter(|r| cell(r, 0) == "col").count(), 0);
    assert!(
        session
            .query_statement_rows(&catalog("touch"))
            .await
            .expect("touch")
            .is_empty()
    );

    session.close().await;
    connection.abort();
    admin
        .batch_execute(&format!("DROP DATABASE \"{database}\" WITH (FORCE)"))
        .await
        .expect("drop database");
    admin
        .batch_execute(&format!("DROP ROLE \"{role}\""))
        .await
        .expect("drop role");
}

/// P12.48 PD9, V24: the catalog read keeps, of the relations in a function's comment, those
/// that have the trigger `stair_sync_ins`. The org has no schema `stair_sync`, and the
/// role that reads holds no right beyond the schema of the functions.
#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn function_step_catalog_lists_the_commented_relations_with_the_sync_trigger() {
    use stair_bridge::provision::{
        FunctionDdlSpec, PgRelation, ReturnsDdl, Volatility, render_function_ddl,
    };
    let url = serving_url().expect("SERVING_POSTGRES_URL");
    let mut admin = parse_url(&url).connect().await.expect("admin");
    let database = format!("fn_{}", unique_schema().as_str());
    let role = format!("{database}_api");
    for sql in [
        format!("CREATE DATABASE {database}"),
        format!("CREATE ROLE {role}"),
    ] {
        admin.execute(&sql).await.expect("setup");
    }
    let mut cfg = parse_url(&url);
    cfg.database = database.clone();
    let mut session = cfg.connect().await.expect("session");
    for sql in [
        "CREATE TABLE public.t_a (id bigint)",
        "CREATE TABLE public.t_b (id bigint)",
        "CREATE SCHEMA stair_fn",
        "CREATE FUNCTION public.noop() RETURNS trigger LANGUAGE plpgsql \
         AS 'BEGIN RETURN NEW; END'",
    ] {
        session.execute(sql).await.expect(sql);
    }
    session
        .execute(&format!("GRANT USAGE ON SCHEMA stair_fn TO {role}"))
        .await
        .expect("grant");
    let relation = |name: &str| PgRelation {
        schema: PgSchema::new("public").expect("schema"),
        table: table(name),
    };
    for name in ["commented", "bare"] {
        let spec = FunctionDdlSpec {
            name: table(name),
            params: Vec::new(),
            returns: ReturnsDdl::Void,
            volatility: Volatility::Volatile,
            body: "SELECT 1".into(),
            table_api_role: role.clone(),
        };
        let mut statements = render_function_ddl(&spec);
        if name == "commented" {
            // `t_gone` does not exist: a comment may outlive a relation.
            let writes = [relation("t_a"), relation("t_gone")];
            let locks = [relation("t_a"), relation("t_b")];
            statements.push(spec.render_comment(&spec.comment("", &writes, &locks)));
        }
        for statement in statements {
            session
                .execute_statement(&statement)
                .await
                .expect("create function");
        }
    }
    async fn locks(session: &mut PgSession, role: &str, name: &str) -> String {
        session
            .execute(&format!("SET ROLE {role}"))
            .await
            .expect("set role");
        let rows = session
            .query_statement_rows(&stair_bridge::table_sql::render_function_catalog(name))
            .await
            .expect("catalog");
        session.execute("RESET ROLE").await.expect("reset");
        let ret = rows.iter().find(|row| row[0].as_deref() == Some("ret"));
        ret.and_then(|row| row[5].clone()).expect("locks")
    }

    assert_eq!(locks(&mut session, &role, "commented").await, "[]");
    for (relation, listed) in [
        ("t_b", r#"[["public", "t_b"]]"#),
        ("t_a", r#"[["public", "t_a"], ["public", "t_b"]]"#),
    ] {
        session
            .execute(&format!(
                "CREATE TRIGGER stair_sync_ins AFTER INSERT ON public.{relation} \
                 FOR EACH ROW EXECUTE FUNCTION public.noop()"
            ))
            .await
            .expect("trigger");
        assert_eq!(locks(&mut session, &role, "commented").await, listed);
    }
    assert_eq!(locks(&mut session, &role, "bare").await, "[]");

    session.close().await;
    for sql in [
        format!("DROP DATABASE {database} WITH (FORCE)"),
        format!("DROP ROLE {role}"),
    ] {
        admin.execute(&sql).await.expect("cleanup");
    }
    admin.close().await;
}

/// P12.31 PD10: `claim_detector` claims every named stream and deletes only the detector's own
/// rows of unnamed streams, and refuses a writer without the suffix before any I/O.
#[tokio::test]
#[ignore]
async fn claim_detector_deletes_only_unnamed_detector_rows_and_refuses_another_writer() {
    let Some(mut store) = lazy_store() else {
        return;
    };
    let id = fresh("w");
    let (materializer, detector) = (id.clone(), format!("{id}.detector"));
    let claim = |writer: &str, stream: &str| ClaimRequest {
        writer: writer.to_owned(),
        stream: stream.to_owned(),
        partitions: vec![(0, Some(at(1)))],
    };
    for (writer, stream) in [
        (&materializer, "lake_a"),
        (&detector, "lake_a"),
        (&detector, "lake_gone"),
    ] {
        store.claim(&claim(writer, stream)).await.expect("seed");
    }

    let refused = store
        .claim_detector(&materializer, vec![claim(&materializer, "lake_a")])
        .await
        .expect_err("not a detector");
    assert!(matches!(refused, ClaimError::Permanent(_)));

    let states = store
        .claim_detector(&detector, vec![claim(&detector, "lake_a")])
        .await
        .expect("claim_detector");
    assert_eq!(states.len(), 1);
    assert_eq!(
        states[0].parts[0].incarnation, 2,
        "a stored row is incremented"
    );

    let mut session = connect_session().await.expect("session");
    for (writer, stream, left) in [
        (&materializer, "lake_a", 1),
        (&detector, "lake_a", 1),
        (&detector, "lake_gone", 0),
    ] {
        let state = session.read_progress(writer, stream).await.expect("read");
        assert_eq!(state.parts.len(), left, "{writer} {stream}");
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn live_relation_columns() {
    let Some(mut session) = connect_session().await else {
        return;
    };
    let admin = connect_client().await.expect("admin");
    let schema = unique_schema().as_str().to_owned();
    admin
        .batch_execute(&format!(
            "CREATE SCHEMA {schema}; \
             CREATE TABLE {schema}.b_orders (id bigint NOT NULL, note text, meta jsonb, shape point)"
        ))
        .await
        .expect("create relation");

    let missing = session.relation_columns(&schema, "b_absent").await;
    let found = session.relation_columns(&schema, "b_orders").await;
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .expect("drop schema");

    assert_eq!(missing.expect("missing"), None);
    let columns = found.expect("found").expect("relation exists");
    let shape: Vec<_> = columns
        .iter()
        .map(|c| (c.name.as_str(), c.ty, c.nullable))
        .collect();
    assert_eq!(
        shape,
        [
            ("id", Some(LogicalType::BigInt), false),
            ("note", Some(LogicalType::Text), true),
            ("meta", Some(LogicalType::Jsonb), true),
            ("shape", None, true),
        ]
    );
}

// ---- P12.36 egress store (V5 to V8) ------------------------------------------------------

const EGRESS_STREAM_A: &str = "egress_stream_a";
const EGRESS_STREAM_B: &str = "egress_stream_b";

struct EgressFixture {
    schema: PgSchema,
    writer: String,
    table: ObjectName,
    columns: Vec<LogicalColumn>,
    key: Vec<ColumnName>,
}

impl EgressFixture {
    fn new() -> Self {
        Self {
            schema: unique_schema(),
            writer: fresh("egress:test:"),
            table: table("orders"),
            columns: vec![
                logical("id", LogicalType::BigInt),
                logical("note", LogicalType::Text),
            ],
            key: vec![col("id")],
        }
    }

    /// A store per call: egress holds no session between transactions.
    fn store(&self) -> PgStore {
        let mut cfg = parse_url(&serving_url().expect("SERVING_POSTGRES_URL"));
        cfg.schema = self.schema.clone();
        PgStore::egress(cfg)
    }

    fn claim(&self, stream: &str) -> ClaimRequest {
        ClaimRequest {
            writer: self.writer.clone(),
            stream: stream.to_owned(),
            partitions: vec![(0, None)],
        }
    }

    fn progress(&self, stream: &str, offset: i64, incarnation: i64) -> Progress {
        Progress {
            writer: self.writer.clone(),
            stream: stream.to_owned(),
            parts: vec![PartitionProgress {
                partition: 0,
                next: at(offset),
                incarnation,
            }],
        }
    }

    fn first<'a>(&'a self, at: &'a Progress) -> SeedStart<'a> {
        SeedStart::First {
            table: EgressTable {
                table: &self.table,
                columns: &self.columns,
                key: &self.key,
            },
            at,
        }
    }

    fn row_ops(&self, id: i64, with_extra: bool) -> TableOps {
        let mut columns = self.columns.clone();
        let mut row = vec![Value::BigInt(id), Value::Text("n".to_owned())];
        if with_extra {
            columns.push(logical("extra", LogicalType::Text));
            row.push(Value::Text("x".to_owned()));
        }
        TableOps {
            table: self.table.clone(),
            columns,
            key: self.key.clone(),
            mode: ApplyMode::Upsert,
            ops: batch_upserts([row]),
        }
    }

    /// `(stream, incarnation, seeding)` of every row of this writer, ordered by stream.
    async fn rows(&self) -> Vec<(String, i64, bool)> {
        let client = connect_client().await.expect("client");
        client
            .query(
                "SELECT stream, incarnation, seeding FROM stair_meta.writer_progress \
                 WHERE writer = $1 ORDER BY stream, partition",
                &[&self.writer],
            )
            .await
            .expect("rows")
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect()
    }

    /// Destination rows, or `None` when the relation does not exist.
    async fn destination_count(&self) -> Option<i64> {
        let client = connect_client().await.expect("client");
        let sql = format!("SELECT count(*) FROM \"{}\".orders", self.schema.as_str());
        client.query_one(&sql, &[]).await.ok().map(|row| row.get(0))
    }

    async fn drop_schema(&self) {
        let client = connect_client().await.expect("client");
        client
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS \"{}\" CASCADE; \
                 DELETE FROM stair_meta.writer_progress WHERE writer = '{}'",
                self.schema.as_str(),
                self.writer
            ))
            .await
            .expect("cleanup");
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn egress_first_seed_over_a_foreign_relation_writes_no_row() {
    // V5. The relation exists and this writer has no row: `Foreign`, and nothing persists.
    let fx = EgressFixture::new();
    let mut store = fx.store();
    assert_eq!(
        store
            .claim_egress(&fx.claim(EGRESS_STREAM_A))
            .await
            .expect("claim"),
        EgressClaim::Fresh
    );
    let client = connect_client().await.expect("client");
    client
        .batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS \"{0}\"; CREATE TABLE \"{0}\".orders (id bigint)",
            fx.schema.as_str()
        ))
        .await
        .expect("foreign relation");

    let at = fx.progress(EGRESS_STREAM_A, 10, 1);
    let outcome = store.start_seed(&fx.first(&at)).await;

    assert!(matches!(outcome, Err(SeedError::Foreign)), "{outcome:?}");
    assert_eq!(fx.rows().await, []);
    fx.drop_schema().await;

    // Baseline: with no relation the same call writes the row and creates the table.
    let mut store = fx.store();
    store
        .claim_egress(&fx.claim(EGRESS_STREAM_A))
        .await
        .expect("claim");
    assert_eq!(store.start_seed(&fx.first(&at)).await.expect("seed"), 1);
    assert_eq!(fx.rows().await, [(EGRESS_STREAM_A.to_owned(), 1, true)]);
    assert_eq!(fx.destination_count().await, Some(0));
    fx.drop_schema().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn egress_racing_first_seeds_commit_one_and_fence_the_other() {
    // V6. Both claimed Fresh; exactly one `start_seed(First)` wins, the loser is `Fenced`.
    let fx = EgressFixture::new();
    let (mut first, mut second) = (fx.store(), fx.store());
    for store in [&mut first, &mut second] {
        let claim = store
            .claim_egress(&fx.claim(EGRESS_STREAM_A))
            .await
            .expect("claim");
        assert_eq!(claim, EgressClaim::Fresh);
    }
    let at = fx.progress(EGRESS_STREAM_A, 10, 1);

    let (seed_a, seed_b) = (fx.first(&at), fx.first(&at));
    let (a, b) = tokio::join!(first.start_seed(&seed_a), second.start_seed(&seed_b));

    let (won, lost) = match (a, b) {
        (Ok(inc), Err(err)) | (Err(err), Ok(inc)) => (inc, err),
        other => panic!("exactly one seed may win: {other:?}"),
    };
    assert_eq!(won, 1);
    assert!(
        matches!(lost, SeedError::Commit(CommitError::Fenced)),
        "{lost:?}"
    );
    assert_eq!(fx.rows().await, [(EGRESS_STREAM_A.to_owned(), 1, true)]);
    assert_eq!(fx.destination_count().await, Some(0));
    fx.drop_schema().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn egress_other_stream_reseeds_under_the_claimed_incarnation() {
    // V7. A finished seed under stream A; the claim under B reports OtherStream, and
    // `start_seed(Again)` leaves one row under B and an empty table.
    let fx = EgressFixture::new();
    let mut store = fx.store();
    store
        .claim_egress(&fx.claim(EGRESS_STREAM_A))
        .await
        .expect("claim a");
    let seed_at = fx.progress(EGRESS_STREAM_A, 10, 1);
    store
        .start_seed(&fx.first(&seed_at))
        .await
        .expect("first seed");
    let rows = fx.row_ops(1, false);
    let done = EgressCommit {
        ops: Some(&rows),
        added: &[],
        progress: &seed_at,
        seed_done: true,
    };
    store.commit_egress(&done).await.expect("seed commit");
    assert_eq!(fx.destination_count().await, Some(1));

    let claim = store
        .claim_egress(&fx.claim(EGRESS_STREAM_B))
        .await
        .expect("claim b");
    let EgressClaim::OtherStream(state) = claim else {
        panic!("rows under another stream are OtherStream: {claim:?}");
    };
    let claimed = state.parts[0].incarnation;
    assert_eq!(claimed, 2);

    // A stale incarnation is fenced and truncates nothing.
    let stale = fx.progress(EGRESS_STREAM_B, 20, claimed - 1);
    let again = SeedStart::Again {
        table: &fx.table,
        at: &stale,
    };
    let outcome = store.start_seed(&again).await;
    assert!(
        matches!(outcome, Err(SeedError::Commit(CommitError::Fenced))),
        "{outcome:?}"
    );
    assert_eq!(fx.destination_count().await, Some(1));

    let current = fx.progress(EGRESS_STREAM_B, 20, claimed);
    let again = SeedStart::Again {
        table: &fx.table,
        at: &current,
    };
    assert_eq!(store.start_seed(&again).await.expect("reseed"), claimed);
    assert_eq!(
        fx.rows().await,
        [(EGRESS_STREAM_B.to_owned(), claimed, true)]
    );
    assert_eq!(fx.destination_count().await, Some(0));
    fx.drop_schema().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn egress_commit_with_a_stale_incarnation_writes_nothing() {
    // V8. A stale commit adds no column and writes no row; the current one does both and ends
    // the seed.
    let fx = EgressFixture::new();
    let mut store = fx.store();
    store
        .claim_egress(&fx.claim(EGRESS_STREAM_A))
        .await
        .expect("claim");
    store
        .start_seed(&fx.first(&fx.progress(EGRESS_STREAM_A, 10, 1)))
        .await
        .expect("seed");
    let claim = store
        .claim_egress(&fx.claim(EGRESS_STREAM_A))
        .await
        .expect("reclaim");
    let EgressClaim::Seeding(state) = claim else {
        panic!("an unfinished seed is Seeding: {claim:?}");
    };
    assert_eq!(state.parts[0].incarnation, 2);

    let rows = fx.row_ops(7, true);
    let extra = [logical("extra", LogicalType::Text)];
    let stale = fx.progress(EGRESS_STREAM_A, 30, 1);
    let outcome = store
        .commit_egress(&EgressCommit {
            ops: Some(&rows),
            added: &extra,
            progress: &stale,
            seed_done: true,
        })
        .await;
    assert!(matches!(outcome, Err(CommitError::Fenced)), "{outcome:?}");
    assert_eq!(fx.destination_count().await, Some(0));
    assert_eq!(fx.rows().await, [(EGRESS_STREAM_A.to_owned(), 2, true)]);
    let columns = store
        .describe(&fx.table)
        .await
        .expect("describe")
        .expect("relation");
    assert!(columns.iter().all(|column| column.name.as_str() != "extra"));

    let current = fx.progress(EGRESS_STREAM_A, 30, 2);
    store
        .commit_egress(&EgressCommit {
            ops: Some(&rows),
            added: &extra,
            progress: &current,
            seed_done: true,
        })
        .await
        .expect("current commit");
    assert_eq!(fx.destination_count().await, Some(1));
    assert_eq!(fx.rows().await, [(EGRESS_STREAM_A.to_owned(), 2, false)]);
    let columns = store
        .describe(&fx.table)
        .await
        .expect("describe")
        .expect("relation");
    assert!(columns.iter().any(|column| column.name.as_str() == "extra"));
    fx.drop_schema().await;
}

// ---- P12.36 egress role under row-level security (V30) -----------------------------------

async fn as_role(base: &PgConfig, user: &str, database: &str) -> tokio_postgres::Client {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&base.host)
        .port(base.port)
        .user(user)
        .password("pw")
        .dbname(database);
    let (client, connection) = cfg
        .connect(tokio_postgres::NoTls)
        .await
        .expect("role connection");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

fn role_config(base: &PgConfig, user: &str, database: &str) -> PgConfig {
    let mut cfg = base.clone();
    cfg.user = user.to_owned();
    cfg.password = Secret::new("pw".to_owned());
    cfg.database = database.to_owned();
    cfg
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn egress_role_claims_and_advances_only_egress_rows() {
    use stair_bridge::provision::{
        AUDIT_DATABASE, AUDIT_META, AUDIT_SCHEMA, LoginPassword, OrgRoles, render_egress_meta,
        render_egress_role, render_meta, render_org_database, render_org_grants, render_org_marker,
    };
    let url = serving_url().expect("V30 requires SERVING_POSTGRES_URL for a disposable Postgres");
    let admin = connect_client().await.expect("admin");
    let database = format!("egress_{}", unique_schema().as_str());
    let base = parse_url(&url);
    let roles = OrgRoles {
        owner: base.user.clone(),
        writer: format!("{database}_writer"),
        table_api: format!("{database}_api"),
    };
    let egress = format!("{database}_egress");
    admin
        .batch_execute(render_org_database(&database).expect("database").sql())
        .await
        .expect("fresh database");
    admin
        .batch_execute(&format!(
            "CREATE ROLE {} LOGIN PASSWORD 'pw'; CREATE ROLE {} LOGIN",
            quote_sql_ident(&roles.writer),
            quote_sql_ident(&roles.table_api),
        ))
        .await
        .expect("fixture roles");
    let owner = as_role(&base, &base.user, &database).await;
    let mut setup = render_meta(&roles).expect("meta");
    setup.extend(
        render_egress_role(&database, &egress, LoginPassword::Verifier("pw")).expect("egress role"),
    );
    setup.extend(render_egress_meta(&roles, &egress).expect("egress meta"));
    for statement in setup {
        owner
            .batch_execute(statement.sql())
            .await
            .expect("provision");
    }
    let audit = |egress: String| {
        let owner = &owner;
        let roles = &roles;
        async move {
            owner
                .query_one(
                    AUDIT_META,
                    &[&roles.owner, &roles.writer, &roles.table_api, &egress],
                )
                .await
                .expect("meta audit")
                .get::<_, String>(0)
        }
    };
    assert_eq!(
        audit(egress.clone()).await,
        "",
        "the audit passes with the role"
    );
    assert_ne!(
        audit(String::new()).await,
        "",
        "an unexpected egress grantee fails it"
    );

    // The database and schema audits know the egress role too: it holds `CONNECT` on the
    // database, `USAGE` on `stair_meta` and nothing on the writer schema.
    admin
        .batch_execute(
            "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'stair_table_reader') \
             THEN CREATE ROLE stair_table_reader NOLOGIN; END IF; END $$",
        )
        .await
        .expect("reader group");
    let writer_schema = PgSchema::new("stair_lake").expect("schema");
    let mut grants = render_org_grants(&database, &writer_schema, &roles).expect("grants");
    grants.push(render_org_marker(&database, "m").expect("marker"));
    for statement in grants {
        owner
            .batch_execute(statement.sql())
            .await
            .expect("org grants");
    }
    let database_audit: String = owner
        .query_one(
            AUDIT_DATABASE,
            &[
                &database,
                &roles.owner,
                &roles.writer,
                &roles.table_api,
                &"m",
                &egress,
            ],
        )
        .await
        .expect("database audit")
        .get(0);
    assert_eq!(database_audit, "");
    for (schema, writer_privs, egress_privs) in [
        ("stair_lake", "CREATE,USAGE", ""),
        ("stair_meta", "USAGE", "USAGE"),
    ] {
        let found: String = owner
            .query_one(
                AUDIT_SCHEMA,
                &[
                    &schema,
                    &roles.owner,
                    &roles.writer,
                    &roles.table_api,
                    &writer_privs,
                    &egress,
                    &egress_privs,
                ],
            )
            .await
            .expect("schema audit")
            .get(0);
        assert_eq!(found, "", "{schema}");
    }

    // A writer-role row, and a writer-role claim before and after the egress role's work.
    let mut sink = PgStore::provisioned(role_config(&base, &roles.writer, &database));
    sink.claim(&claim_req("sink.w", &[(0, Some(0))]))
        .await
        .expect("sink claim");

    let writer = "egress:notify:0a";
    let request = ClaimRequest {
        writer: writer.to_owned(),
        stream: "s".to_owned(),
        partitions: vec![(0, None)],
    };
    let mut store = PgStore::egress_progress(role_config(&base, &egress, &database));
    let claim = store.claim_egress(&request).await.expect("claim");
    assert!(matches!(claim, EgressClaim::Fresh), "{claim:?}");
    let start = Progress {
        writer: writer.to_owned(),
        stream: "s".to_owned(),
        parts: vec![PartitionProgress {
            partition: 0,
            next: at(3),
            incarnation: 1,
        }],
    };
    assert_eq!(store.start_at(&start).await.expect("start_at"), 1);
    assert!(matches!(
        store.start_at(&start).await,
        Err(CommitError::Fenced)
    ));
    let claim = store.claim_egress(&request).await.expect("reclaim");
    let EgressClaim::Done(state) = claim else {
        panic!("an integration layer row is never seeding: {claim:?}");
    };
    let incarnation = state.parts[0].incarnation;
    assert_eq!(incarnation, 2);
    let advanced = Progress {
        parts: vec![PartitionProgress {
            partition: 0,
            next: at(9),
            incarnation,
        }],
        ..start
    };
    store
        .commit_egress(&EgressCommit {
            ops: None,
            added: &[],
            progress: &advanced,
            seed_done: false,
        })
        .await
        .expect("advance");
    let stored: Vec<u8> = owner
        .query_one(
            "SELECT boundary_ordinal FROM stair_meta.writer_progress WHERE writer = $1",
            &[&writer],
        )
        .await
        .expect("stored")
        .get(0);
    assert_eq!(stored, 9_i64.to_be_bytes());

    // P14.5 D-OW2: a CDC swap moves the writer to stream `s2`. A stale incarnation is fenced;
    // the claimed one upserts the new row, not seeding. The `s` row stays (P12.36 D-EG1).
    let moved = ClaimRequest {
        stream: "s2".to_owned(),
        ..request.clone()
    };
    let claim = store.claim_egress(&moved).await.expect("claim under s2");
    let EgressClaim::OtherStream(state) = claim else {
        panic!("the writer has rows only under `s`: {claim:?}");
    };
    let claimed = state
        .parts
        .iter()
        .map(|p| p.incarnation)
        .max()
        .expect("a part");
    let restart = |incarnation| Progress {
        writer: writer.to_owned(),
        stream: "s2".to_owned(),
        parts: vec![PartitionProgress {
            partition: 0,
            next: at(1),
            incarnation,
        }],
    };
    assert!(matches!(
        store.restart_at(&restart(claimed - 1)).await,
        Err(CommitError::Fenced)
    ));
    assert_eq!(
        store
            .restart_at(&restart(claimed))
            .await
            .expect("restart_at"),
        claimed
    );
    let rows: Vec<(String, bool)> = owner
        .query(
            "SELECT stream, seeding FROM stair_meta.writer_progress WHERE writer = $1 \
             ORDER BY stream",
            &[&writer],
        )
        .await
        .expect("rows")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(rows, [("s".to_owned(), false), ("s2".to_owned(), false)]);
    let claim = store
        .claim_egress(&moved)
        .await
        .expect("claim after restart");
    assert!(matches!(claim, EgressClaim::Done(_)), "{claim:?}");

    // The egress role cannot see, change or create a row that is not an `egress:` row.
    let egress_client = as_role(&base, &egress, &database).await;
    let seen: i64 = egress_client
        .query_one(
            "SELECT count(*) FROM stair_meta.writer_progress WHERE writer = 'sink.w'",
            &[],
        )
        .await
        .expect("select")
        .get(0);
    assert_eq!(seen, 0);
    let changed = egress_client
        .execute(
            "UPDATE stair_meta.writer_progress SET incarnation = 99 WHERE writer = 'sink.w'",
            &[],
        )
        .await
        .expect("update");
    assert_eq!(changed, 0);
    assert!(
        egress_client
            .execute(
                "INSERT INTO stair_meta.writer_progress \
                 (writer, stream, partition, epoch, incarnation) VALUES ('sink.x', 's', 0, 0, 1)",
                &[],
            )
            .await
            .is_err(),
        "a row outside `egress:` is refused"
    );
    let sink_incarnation: i64 = owner
        .query_one(
            "SELECT incarnation FROM stair_meta.writer_progress WHERE writer = 'sink.w'",
            &[],
        )
        .await
        .expect("sink row")
        .get(0);
    assert_eq!(sink_incarnation, 1);

    // The writer role still claims its own row.
    let state = sink
        .claim(&claim_req("sink.w", &[(0, Some(0))]))
        .await
        .expect("sink reclaim");
    assert_eq!(state.parts[0].incarnation, 2);

    // A missing policy fails the audit.
    owner
        .batch_execute("DROP POLICY egress_own ON stair_meta.writer_progress")
        .await
        .expect("drop policy");
    assert_ne!(audit(egress.clone()).await, "");

    drop(egress_client);
    drop(owner);
    for sql in [
        format!("DROP DATABASE {} WITH (FORCE)", quote_sql_ident(&database)),
        format!("DROP ROLE {}", quote_sql_ident(&roles.writer)),
        format!("DROP ROLE {}", quote_sql_ident(&roles.table_api)),
        format!("DROP ROLE {}", quote_sql_ident(&egress)),
    ] {
        admin.batch_execute(&sql).await.expect("cleanup");
    }
}

// P12.46: `stair_meta.run` and `stair_meta.schedule_slot` (ticket 4; V7, V8, V9).

/// A fresh org database with the two logins: `controller` is the owner, `writer` runs the clock
/// and the lanes, `api` runs functions and serves the run routes.
struct SchedDb {
    admin: tokio_postgres::Client,
    name: String,
    controller: PgSession,
    writer: PgSession,
    api: PgSession,
}

impl SchedDb {
    async fn open() -> SchedDb {
        static N: AtomicU64 = AtomicU64::new(0);
        let url = serving_url().expect("schedule_rows requires SERVING_POSTGRES_URL");
        let admin = connect_client().await.expect("admin");
        let name = format!(
            "sched_{}_{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        );
        let base = parse_url(&url);
        let roles = stair_bridge::provision::OrgRoles {
            owner: base.user.clone(),
            writer: format!("{name}_w"),
            table_api: format!("{name}_a"),
        };
        for sql in [
            format!("CREATE DATABASE {name}"),
            format!("CREATE ROLE {} LOGIN PASSWORD 'pw'", roles.writer),
            format!("CREATE ROLE {} LOGIN PASSWORD 'pw'", roles.table_api),
        ] {
            admin.batch_execute(&sql).await.expect("fixture");
        }
        let mut owner_cfg = base.clone();
        owner_cfg.database = name.clone();
        let mut controller = owner_cfg.connect().await.expect("controller");
        for statement in stair_bridge::provision::render_meta(&roles).expect("meta DDL") {
            controller
                .execute(statement.sql())
                .await
                .expect("provision meta");
        }
        let (audit, connection) = {
            let mut cfg: tokio_postgres::Config = url.parse().expect("Postgres URL");
            cfg.dbname(&name);
            cfg.connect(tokio_postgres::NoTls).await.expect("audit")
        };
        let connection = tokio::spawn(connection);
        let problem: String = audit
            .query_one(
                stair_bridge::provision::AUDIT_META,
                &[&roles.owner, &roles.writer, &roles.table_api, &""],
            )
            .await
            .expect("meta audit")
            .get(0);
        assert_eq!(problem, "", "stair_meta audit");
        drop(audit);
        connection.await.expect("join").expect("audit connection");
        SchedDb {
            writer: role_config(&base, &roles.writer, &name)
                .connect()
                .await
                .expect("writer"),
            api: role_config(&base, &roles.table_api, &name)
                .connect()
                .await
                .expect("api"),
            admin,
            name,
            controller,
        }
    }

    async fn drop_database(self) {
        let SchedDb { admin, name, .. } = self;
        admin
            .batch_execute(&format!("DROP DATABASE {name} WITH (FORCE)"))
            .await
            .expect("drop database");
        admin
            .batch_execute(&format!("DROP ROLE {name}_w; DROP ROLE {name}_a"))
            .await
            .expect("drop roles");
    }
}

/// One call of `stair_bridge::schedule` in its own committed transaction, as a caller runs it.
macro_rules! tx {
    ($session:expr, $call:ident($($arg:expr),*)) => {{
        $session.begin().await.expect("begin");
        let out = schedule::$call(&mut $session, $($arg),*)
            .await
            .expect(stringify!($call));
        $session.commit().await.expect("commit");
        out
    }};
}

fn function_run(function: &str, cause: RunCause, due_at: i64) -> NewRun {
    NewRun {
        kind: RunKind::Function,
        name: function.to_owned(),
        args: Some(serde_json::json!({})),
        cause,
        due_at,
    }
}

fn pipeline_run(pipeline: &str, due_at: i64) -> NewRun {
    NewRun {
        kind: RunKind::Pipeline,
        name: pipeline.to_owned(),
        args: None,
        cause: RunCause::Schedule(pipeline.to_owned()),
        due_at,
    }
}

fn empty_slot(key: SlotKey) -> Slot {
    Slot {
        key,
        declaration: "{}".to_owned(),
        last_slot: None,
        skipped: 0,
        positions: BTreeMap::new(),
        waiting_for: None,
    }
}

fn seen(position: &str) -> BTreeMap<String, String> {
    BTreeMap::from([("orders".to_owned(), position.to_owned())])
}

fn failed(code: RunErrorCode) -> AttemptEnd {
    AttemptEnd::Failed(RunError { code, detail: None })
}

/// Every run, the latest due first, read by the Table API role.
async fn all_runs(db: &mut SchedDb) -> Vec<Run> {
    let filter = RunFilter {
        limit: 100,
        ..RunFilter::default()
    };
    tx!(db.api, runs(&filter))
}

async fn slot_positions(db: &mut SchedDb, key: &SlotKey) -> BTreeMap<String, String> {
    let slots = tx!(db.writer, slots());
    slots
        .into_iter()
        .find(|slot| &slot.key == key)
        .expect("slot")
        .positions
}

async fn claim_one_pipeline(db: &mut SchedDb, positions: &BTreeMap<String, String>) -> Attempt {
    let due = tx!(db.writer, due_pipelines());
    let claim = tx!(db.writer, claim_pipeline(due[0].run_id, positions));
    match claim {
        PipelineClaim::Claimed(claimed) => claimed.attempt,
        other => panic!("expected a claim, got {other:?}"),
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_a_second_end_with_an_old_attempt_changes_nothing() {
    let mut db = SchedDb::open().await;
    let new = function_run("close", RunCause::Schedule("nightly".to_owned()), 1);
    assert!(tx!(db.writer, start_run(&new)));
    let first = tx!(db.writer, claim_functions(4)).remove(0).attempt;
    assert_eq!(first.number, 1);
    // The claim moved the next attempt a minute ahead.
    assert!(tx!(db.writer, claim_functions(4)).is_empty());

    let retry = AttemptEnd::Retry {
        after: Duration::ZERO,
        error: RunError {
            code: RunErrorCode::Database,
            detail: Some("40001".to_owned()),
        },
    };
    assert!(tx!(db.api, end_attempt(&first, &retry)));
    let waiting = all_runs(&mut db).await.remove(0);
    assert_eq!(waiting.status, RunStatus::Pending);
    assert_eq!(waiting.finished_at, None);
    assert_eq!(
        waiting.error.and_then(|error| error.detail),
        Some("40001".to_owned())
    );

    let second = tx!(db.writer, claim_functions(4)).remove(0).attempt;
    assert_eq!(second.number, 2);
    // The first attempt is stale: it neither locks nor ends the run.
    assert!(!tx!(db.api, lock_attempt(&first)));
    let before = all_runs(&mut db).await;
    assert!(!tx!(db.api, end_attempt(&first, &AttemptEnd::Success)));
    assert_eq!(all_runs(&mut db).await, before);

    assert!(tx!(db.api, lock_attempt(&second)));
    assert!(tx!(db.api, end_attempt(&second, &AttemptEnd::Success)));
    let done = all_runs(&mut db).await;
    assert_eq!(done[0].status, RunStatus::Success);
    assert_eq!(done[0].error, None);
    assert!(done[0].finished_at.is_some());
    // The same attempt cannot end twice.
    assert!(!tx!(
        db.api,
        end_attempt(&second, &failed(RunErrorCode::FunctionFailed))
    ));
    assert_eq!(all_runs(&mut db).await, done);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_a_finished_status_never_changes() {
    let mut db = SchedDb::open().await;
    let new = function_run("close", RunCause::Schedule("nightly".to_owned()), 1);
    assert!(tx!(db.writer, start_run(&new)));
    let attempt = tx!(db.writer, claim_functions(4)).remove(0).attempt;
    let id = attempt.run_id;
    assert_eq!(tx!(db.api, cancel_run(id)), Cancel::Canceled);
    let canceled = all_runs(&mut db).await;
    assert_eq!(canceled[0].status, RunStatus::Canceled);

    assert!(!tx!(db.api, lock_attempt(&attempt)));
    for end in [
        AttemptEnd::Success,
        AttemptEnd::Refused,
        AttemptEnd::GivenBack,
        failed(RunErrorCode::FunctionFailed),
    ] {
        assert!(!tx!(db.api, end_attempt(&attempt, &end)), "{end:?}");
    }
    assert!(!tx!(db.writer, record_views(&attempt, &[])));
    assert_eq!(
        tx!(db.api, cancel_run(id)),
        Cancel::NotPending(RunStatus::Canceled)
    );
    let key = SlotKey::Schedule("nightly".to_owned());
    assert_eq!(tx!(db.controller, cancel_open_runs(&key)), 0);
    assert_eq!(
        tx!(db.writer, claim_pipeline(id, &seen("t@1"))),
        PipelineClaim::Gone
    );
    assert_eq!(all_runs(&mut db).await, canceled);
    assert_eq!(tx!(db.api, run(id)).as_ref(), Some(&canceled[0]));

    let missing = uuid::Uuid::nil();
    assert_eq!(tx!(db.api, cancel_run(missing)), Cancel::Missing);
    assert_eq!(tx!(db.api, run(missing)), None);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_claim_functions_skips_a_row_another_session_locked() {
    let mut db = SchedDb::open().await;
    for (function, due_at) in [("older", 1), ("newer", 2)] {
        let new = function_run(function, RunCause::Function("seed".to_owned()), due_at);
        assert!(tx!(db.controller, start_run(&new)));
    }
    let older = all_runs(&mut db).await.remove(1);
    assert_eq!(older.name, "older");
    db.controller.begin().await.expect("begin");
    db.controller
        .execute(&format!(
            "SELECT 1 FROM stair_meta.run WHERE run_id = '{}' FOR UPDATE",
            older.run_id
        ))
        .await
        .expect("lock");

    // A wait for the lock would end in the statement timeout.
    db.writer
        .begin_with(Isolation::ReadCommitted, 2_000)
        .await
        .expect("begin");
    let claimed = schedule::claim_functions(&mut db.writer, 4)
        .await
        .expect("claim");
    db.writer.commit().await.expect("commit");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].name, "newer");
    db.controller.commit().await.expect("release");

    // The limit holds and the oldest due goes first.
    for (function, due_at) in [("third", 3), ("fourth", 4)] {
        let new = function_run(function, RunCause::Function("seed".to_owned()), due_at);
        assert!(tx!(db.controller, start_run(&new)));
    }
    let next = tx!(db.writer, claim_functions(1));
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].name, "older");
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_a_due_run_with_no_attempts_left_ends_attempts_exhausted() {
    let mut db = SchedDb::open().await;
    let key = SlotKey::Pipeline("daily".to_owned());
    tx!(db.controller, put_slot(&empty_slot(key.clone())));
    let function = function_run("close", RunCause::Schedule("nightly".to_owned()), 1);
    assert!(tx!(db.writer, start_run(&function)));
    assert!(tx!(db.writer, start_run(&pipeline_run("daily", 1))));
    db.controller
        .execute(
            "UPDATE stair_meta.run SET attempts = CASE kind WHEN 'function' THEN 10 ELSE 3 END",
        )
        .await
        .expect("spend attempts");

    assert!(tx!(db.writer, claim_functions(4)).is_empty());
    let due = tx!(db.writer, due_pipelines());
    assert_eq!(
        tx!(db.writer, claim_pipeline(due[0].run_id, &seen("t@9"))),
        PipelineClaim::Exhausted
    );
    for run in all_runs(&mut db).await {
        assert_eq!(run.status, RunStatus::Failed, "{}", run.name);
        assert_eq!(
            run.error.map(|error| error.code),
            Some(RunErrorCode::AttemptsExhausted)
        );
        assert!(run.finished_at.is_some());
    }
    // An exhausted pipeline run stores the positions, as a claim does.
    assert_eq!(slot_positions(&mut db, &key).await, seen("t@9"));
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_hold_at_most_one_pending_run_per_slot() {
    let mut db = SchedDb::open().await;
    let nightly = function_run("close", RunCause::Schedule("nightly".to_owned()), 1);
    assert!(tx!(db.writer, start_run(&nightly)));
    assert!(!tx!(db.writer, start_run(&nightly)));
    // An attempt leaves a function run `pending`, so the slot is still taken.
    assert_eq!(tx!(db.writer, claim_functions(4)).len(), 1);
    assert!(!tx!(db.writer, start_run(&nightly)));
    // Another schedule of the same function is another slot; a run a function made has none.
    let hourly = function_run("close", RunCause::Schedule("hourly".to_owned()), 1);
    assert!(tx!(db.writer, start_run(&hourly)));
    let later = function_run("close", RunCause::Function("open".to_owned()), 1);
    assert!(tx!(db.controller, start_run(&later)));
    assert!(tx!(db.controller, start_run(&later)));
    assert_eq!(tx!(db.controller, pending_function_runs("close")), 4);

    assert!(tx!(db.writer, start_run(&pipeline_run("nightly", 1))));
    assert!(!tx!(db.writer, start_run(&pipeline_run("nightly", 2))));
    claim_one_pipeline(&mut db, &seen("t@1")).await;
    // One works, one more may wait, and no third.
    assert!(tx!(db.writer, start_run(&pipeline_run("nightly", 2))));
    assert!(!tx!(db.writer, start_run(&pipeline_run("nightly", 3))));

    // A schedule's cancel leaves the pipeline of the same name and what functions scheduled.
    let schedule_key = SlotKey::Schedule("nightly".to_owned());
    assert_eq!(tx!(db.controller, cancel_open_runs(&schedule_key)), 1);
    assert_eq!(tx!(db.controller, pending_function_runs("close")), 3);
    let pipeline_key = SlotKey::Pipeline("nightly".to_owned());
    assert_eq!(tx!(db.controller, cancel_open_runs(&pipeline_key)), 2);
    assert_eq!(tx!(db.controller, cancel_open_runs(&SlotKey::Document)), 0);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_the_older_pipeline_run_claims_first() {
    let mut db = SchedDb::open().await;
    let key = SlotKey::Pipeline("daily".to_owned());
    tx!(db.controller, put_slot(&empty_slot(key.clone())));
    assert!(tx!(db.writer, start_run(&pipeline_run("daily", 10))));
    let interrupted = claim_one_pipeline(&mut db, &seen("t@1")).await;
    assert!(tx!(db.writer, start_run(&pipeline_run("daily", 20))));
    assert!(tx!(db.writer, start_run(&pipeline_run("other", 30))));
    let newer = all_runs(&mut db).await.remove(1).run_id;
    // While the older one runs, the newer one waits.
    assert_eq!(
        tx!(db.writer, claim_pipeline(newer, &seen("t@2"))),
        PipelineClaim::Gone
    );

    // The task crashed: the run comes back with its attempt, and the positions are cleared.
    let due = tx!(db.writer, due_pipelines());
    let listed: Vec<_> = due
        .iter()
        .map(|run| (run.name.as_str(), run.due_at))
        .collect();
    assert_eq!(listed, [("daily", 10), ("other", 30)]);
    assert!(slot_positions(&mut db, &key).await.is_empty());
    assert_eq!(
        tx!(db.writer, claim_pipeline(newer, &seen("t@2"))),
        PipelineClaim::Gone
    );
    // The refused claim stored nothing.
    assert!(slot_positions(&mut db, &key).await.is_empty());

    let claim = tx!(db.writer, claim_pipeline(interrupted.run_id, &seen("t@2")));
    let PipelineClaim::Claimed(older) = claim else {
        panic!("expected a claim, got {claim:?}");
    };
    assert_eq!(older.attempt.number, 2);
    assert_eq!(older.time, 10, "a scheduled run's time is its due time");
    assert!(!tx!(
        db.writer,
        end_attempt(&interrupted, &AttemptEnd::Success)
    ));
    assert!(tx!(
        db.writer,
        end_attempt(&older.attempt, &AttemptEnd::Success)
    ));
    let claim = tx!(db.writer, claim_pipeline(newer, &seen("t@3")));
    assert!(matches!(claim, PipelineClaim::Claimed(_)), "{claim:?}");

    // Without a schedule as cause, the time is the claim's.
    let deploy = NewRun {
        cause: RunCause::Deploy,
        ..pipeline_run("fresh", 5)
    };
    assert!(tx!(db.controller, start_run(&deploy)));
    let due = tx!(db.writer, due_pipelines());
    let claim = tx!(db.writer, claim_pipeline(due[0].run_id, &BTreeMap::new()));
    let PipelineClaim::Claimed(fresh) = claim else {
        panic!("expected a claim, got {claim:?}");
    };
    let stored = tx!(db.api, run(fresh.attempt.run_id)).expect("run");
    assert_eq!(Some(fresh.time), stored.started_at);
    assert_ne!(fresh.time, 5);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_given_back_returns_the_attempt_and_clears_positions() {
    let mut db = SchedDb::open().await;
    let key = SlotKey::Pipeline("daily".to_owned());
    let mut slot = empty_slot(key.clone());
    slot.waiting_for = Some("orders".to_owned());
    tx!(db.controller, put_slot(&slot));
    assert!(tx!(db.writer, start_run(&pipeline_run("daily", 1))));
    let attempt = claim_one_pipeline(&mut db, &seen("t@1")).await;
    assert_eq!(slot_positions(&mut db, &key).await, seen("t@1"));
    assert_eq!(tx!(db.writer, slots()).remove(0).waiting_for, None);

    let views = [
        ViewRun {
            view: "by_day".to_owned(),
            status: ViewStatus::Success,
            tries: 1,
            rows: Some(7),
            error: None,
            syncs: Vec::new(),
        },
        ViewRun {
            view: "by_week".to_owned(),
            status: ViewStatus::Running,
            tries: 1,
            rows: None,
            error: Some(RunError {
                code: RunErrorCode::OutOfMemory,
                detail: None,
            }),
            syncs: Vec::new(),
        },
    ];
    assert!(tx!(db.writer, record_views(&attempt, &views)));
    let running = all_runs(&mut db).await.remove(0);
    assert_eq!(running.status, RunStatus::Running);
    assert_eq!(running.views, views);
    let by_view = |view: &str| RunFilter {
        view: Some(view.to_owned()),
        limit: 10,
        ..RunFilter::default()
    };
    assert_eq!(tx!(db.api, runs(&by_view("by_week"))).len(), 1);
    assert!(tx!(db.api, runs(&by_view("by_month"))).is_empty());

    assert!(tx!(
        db.writer,
        end_attempt(&attempt, &AttemptEnd::GivenBack)
    ));
    let back = all_runs(&mut db).await.remove(0);
    assert_eq!((back.status, back.attempts), (RunStatus::Pending, 0));
    assert!(slot_positions(&mut db, &key).await.is_empty());
    // The claim after it clears the views of the earlier attempt.
    claim_one_pipeline(&mut db, &seen("t@1")).await;
    assert!(all_runs(&mut db).await[0].views.is_empty());
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_delete_finished_keeps_the_newest_run_of_each_slot() {
    let mut db = SchedDb::open().await;
    for key in [
        SlotKey::Schedule("nightly".to_owned()),
        SlotKey::Pipeline("daily".to_owned()),
    ] {
        tx!(db.controller, put_slot(&empty_slot(key)));
    }
    db.controller
        .execute(
            "INSERT INTO stair_meta.run \
             (kind, name, cause, caused_by, status, due_at, next_attempt_at, finished_at) \
             SELECT kind, label, cause, caused_by, status, now(), now(), \
                    now() - age * interval '1 day' \
             FROM (VALUES \
               ('function', 'nightly_old', 'schedule', 'nightly', 'success', 10), \
               ('function', 'nightly_kept', 'schedule', 'nightly', 'failed', 9), \
               ('function', 'later_old', 'function', 'nightly', 'success', 8), \
               ('function', 'later_recent', 'function', 'nightly', 'success', 6), \
               ('function', 'gone_schedule', 'schedule', 'removed', 'success', 8)) \
               AS old(kind, label, cause, caused_by, status, age)",
        )
        .await
        .expect("seed function runs");
    db.controller
        .execute(
            "INSERT INTO stair_meta.run \
             (kind, name, cause, status, attempts, due_at, next_attempt_at, finished_at) \
             VALUES ('pipeline', 'daily', 'deploy', 'success', 1, now() - interval '9 days', \
                     now(), now() - interval '9 days'), \
                    ('pipeline', 'daily', 'deploy', 'canceled', 2, now() - interval '8 days', \
                     now(), now() - interval '8 days'), \
                    ('pipeline', 'daily', 'deploy', 'pending', 0, now() - interval '20 days', \
                     now(), NULL)",
        )
        .await
        .expect("seed pipeline runs");

    tx!(db.writer, delete_finished());
    let left = all_runs(&mut db).await;
    let mut names: Vec<_> = left
        .iter()
        .map(|run| (run.name.as_str(), run.status.as_str()))
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            ("daily", "canceled"),
            ("daily", "pending"),
            ("later_recent", "success"),
            ("nightly_kept", "failed"),
        ]
    );
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_bind_every_value_so_a_quote_round_trips() {
    let mut db = SchedDb::open().await;
    let odd = r#"o'Brien "x" \ $1; DROP TABLE stair_meta.run; --"#;
    let key = SlotKey::Schedule(odd.to_owned());
    let slot = Slot {
        key: key.clone(),
        declaration: odd.to_owned(),
        last_slot: Some(1_766_000_000_123_457),
        skipped: 3,
        positions: BTreeMap::from([(odd.to_owned(), odd.to_owned())]),
        waiting_for: Some(odd.to_owned()),
    };
    tx!(db.controller, put_slot(&slot));
    tx!(db.controller, put_slot(&slot));
    assert_eq!(tx!(db.writer, lock_slot(&key)), Some(slot.clone()));
    assert_eq!(tx!(db.writer, slots()), std::slice::from_ref(&slot));
    let states = tx!(db.api, slot_states());
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].last_run, None);

    let args = serde_json::json!({ "name": odd, "count": 2 });
    let new = NewRun {
        args: Some(args.clone()),
        ..function_run(
            odd,
            RunCause::Schedule(odd.to_owned()),
            1_766_000_000_654_321,
        )
    };
    assert!(tx!(db.writer, start_run(&new)));
    let claimed = tx!(db.writer, claim_functions(4)).remove(0);
    assert_eq!(claimed.name, odd);
    assert_eq!(
        claimed.args.map(|args| serde_json::json!(args)),
        Some(args.clone())
    );
    let end = AttemptEnd::Failed(RunError {
        code: RunErrorCode::FunctionFailed,
        detail: Some(odd.to_owned()),
    });
    assert!(tx!(db.api, end_attempt(&claimed.attempt, &end)));

    let filter = RunFilter {
        kind: Some(RunKind::Function),
        status: Some(RunStatus::Failed),
        function: Some(odd.to_owned()),
        schedule: Some(odd.to_owned()),
        since: Some(new.due_at),
        until: Some(new.due_at + 1),
        limit: 10,
        ..RunFilter::default()
    };
    let found = tx!(db.api, runs(&filter));
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].name, odd);
    assert_eq!(found[0].args, Some(args));
    assert_eq!(found[0].cause, new.cause);
    assert_eq!(found[0].due_at, new.due_at, "microseconds survive");
    assert_eq!(
        found[0].error.as_ref().and_then(|e| e.detail.as_deref()),
        Some(odd)
    );
    let states = tx!(db.api, slot_states());
    assert_eq!(states[0].last_run.as_ref(), Some(&found[0]));
    for other in [
        RunFilter {
            until: Some(new.due_at),
            ..filter.clone()
        },
        RunFilter {
            offset: 1,
            ..filter.clone()
        },
        RunFilter {
            pipeline: Some(odd.to_owned()),
            ..filter.clone()
        },
    ] {
        assert!(tx!(db.api, runs(&other)).is_empty(), "{other:?}");
    }

    tx!(db.controller, delete_slot(&key));
    assert!(tx!(db.writer, slots()).is_empty());
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_unreadable_arguments_do_not_block_the_other_claims() {
    let mut db = SchedDb::open().await;
    let deep = format!("{{\"a\":{}{}}}", "[".repeat(200), "]".repeat(200));
    db.controller
        .execute(&format!(
            "INSERT INTO stair_meta.run \
             (kind, name, args, cause, caused_by, status, due_at, next_attempt_at) \
             VALUES ('function', 'deep', '{deep}', 'function', 'seed', 'pending', now(), now()), \
                    ('function', 'bare', NULL, 'function', 'seed', 'pending', now(), now())"
        ))
        .await
        .expect("seed");
    let mut claimed = tx!(db.writer, claim_functions(4));
    claimed.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(claimed[0].args, Some(BTreeMap::new()));
    assert_eq!(claimed[1].args, None);
    assert_eq!(all_runs(&mut db).await.len(), 2);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_a_rolled_back_start_leaves_no_row() {
    let mut db = SchedDb::open().await;
    let new = function_run("close", RunCause::Schedule("nightly".to_owned()), 1);
    db.writer.begin().await.expect("begin");
    assert!(
        schedule::start_run(&mut db.writer, &new)
            .await
            .expect("start")
    );
    db.writer.rollback().await.expect("rollback");
    assert!(all_runs(&mut db).await.is_empty());
    assert!(tx!(db.writer, start_run(&new)));
    assert_eq!(all_runs(&mut db).await.len(), 1);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn schedule_rows_holds_refuse_another_task_or_document() {
    let mut db = SchedDb::open().await;
    assert_eq!(tx!(db.controller, lock_document()), None);
    assert!(!tx!(db.writer, hold_document("abc")));
    let mut document = empty_slot(SlotKey::Document);
    document.declaration = "abc".to_owned();
    tx!(db.controller, put_slot(&document));
    assert_eq!(tx!(db.controller, lock_document()), Some("abc".to_owned()));
    assert!(!tx!(db.writer, hold_document("abd")));

    // While a task holds the document, the apply's lock waits.
    db.writer.begin().await.expect("begin");
    assert!(
        schedule::hold_document(&mut db.writer, "abc")
            .await
            .expect("hold")
    );
    db.controller
        .begin_with(Isolation::ReadCommitted, 500)
        .await
        .expect("begin");
    let blocked = schedule::lock_document(&mut db.controller)
        .await
        .expect_err("the lock waits");
    assert_eq!(blocked.sqlstate(), "57014");
    db.controller.rollback().await.expect("rollback");
    db.writer.commit().await.expect("commit");

    db.writer
        .execute(
            "INSERT INTO stair_meta.writer_progress \
             (writer, stream, partition, epoch, incarnation) VALUES ('w.batch', 'batch', 0, 0, 2)",
        )
        .await
        .expect("claim row");
    assert!(tx!(db.writer, hold_task("w.batch", 2)));
    assert!(!tx!(db.writer, hold_task("w.batch", 1)));
    assert!(!tx!(db.writer, hold_task("other.batch", 2)));

    // The Table API role reads slots and never writes or deletes.
    for sql in [
        "UPDATE stair_meta.schedule_slot SET skipped = 1",
        "DELETE FROM stair_meta.run",
    ] {
        let refused = db.api.execute(sql).await.expect_err(sql);
        assert_eq!(refused.sqlstate(), "42501", "{sql}");
    }
    db.drop_database().await;
}

/// P13.11 ticket 3: the open limit, the lead gate, ending older sessions, the rename.
mod p1311 {
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use stair_bridge::provision::{
        render_end_older_sessions, render_org_database, render_org_marker, render_rename_database,
    };
    use stair_bridge::table_sql::Isolation;
    use stair_bridge::{
        LeadCheck, ObjectName, PgConfig, PgProvision, PgSession, PgStore, Secret, SessionLead,
        WriteError,
    };
    use stair_log::{LogProvision, StreamId};
    use tokio::time::sleep;

    /// Past the 10 s of the open limit.
    const PAST_LIMIT: Duration = Duration::from_secs(12);

    #[derive(Debug)]
    struct Gate {
        leads: bool,
    }

    #[async_trait]
    impl LeadCheck for Gate {
        async fn admit(&self, _session: &mut PgSession) -> Result<(), WriteError> {
            self.leads().await
        }

        async fn leads(&self) -> Result<(), WriteError> {
            if self.leads {
                Ok(())
            } else {
                Err(WriteError::refused("not_leading"))
            }
        }
    }

    fn base() -> PgConfig {
        super::parse_url(&super::serving_url().expect("blocked: set SERVING_POSTGRES_URL"))
    }

    fn led(mut config: PgConfig, name: &str, leads: bool) -> PgConfig {
        config.lead = Some(SessionLead {
            name: name.to_owned(),
            check: Arc::new(Gate { leads }),
        });
        config
    }

    async fn open(config: &PgConfig) -> PgSession {
        config.connect().await.expect("connect")
    }

    async fn run(session: &mut PgSession, sql: &str) {
        session.execute(sql).await.expect(sql);
    }

    async fn cell(session: &mut PgSession, sql: &str) -> String {
        session.query_rows_text(sql).await.expect(sql)[0][0]
            .clone()
            .expect("a value")
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn an_idle_transaction_loses_its_lock_and_a_busy_one_lives() {
        let mut owner = open(&base()).await;
        let table = format!("p1311_idle_{}", std::process::id());
        run(&mut owner, &format!("CREATE TABLE {table} (id int)")).await;
        run(
            &mut owner,
            &format!("INSERT INTO {table} VALUES (1), (2), (3)"),
        )
        .await;
        let lock = |id: i32| format!("SELECT id FROM {table} WHERE id = {id} FOR UPDATE");

        let mut plain = open(&base()).await;
        plain.begin().await.expect("begin");
        run(&mut plain, &lock(1)).await;
        let mut levelled = open(&base()).await;
        levelled
            .begin_with(Isolation::ReadCommitted, 5_000)
            .await
            .expect("begin");
        run(&mut levelled, &lock(2)).await;
        let mut busy = open(&base()).await;
        busy.begin().await.expect("begin");
        run(&mut busy, &lock(3)).await;
        // 15 s in all, never 10 s silent.
        for _ in 0..3 {
            sleep(Duration::from_secs(5)).await;
            run(&mut busy, "SELECT 1").await;
        }

        run(
            &mut owner,
            &format!("SELECT id FROM {table} WHERE id < 3 FOR UPDATE NOWAIT"),
        )
        .await;
        assert!(plain.commit().await.is_err(), "the plain BEGIN lived on");
        assert!(
            levelled.commit().await.is_err(),
            "the levelled BEGIN lived on"
        );
        busy.commit().await.expect("a busy transaction commits");

        let mut reader = open(&base()).await;
        reader.begin_read_only(5_000).await.expect("begin");
        assert_eq!(
            cell(&mut reader, "SHOW idle_in_transaction_session_timeout").await,
            "10s"
        );
        reader.commit().await.expect("commit");
        assert_eq!(
            cell(&mut reader, "SHOW idle_in_transaction_session_timeout").await,
            "0",
            "the limit ends with its transaction"
        );
        run(&mut owner, &format!("DROP TABLE {table}")).await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn a_new_epoch_ends_only_the_older_sessions_of_its_instance_and_role() {
        let mut superuser = open(&base()).await;
        let role = format!("p1311_role_{}", std::process::id());
        run(
            &mut superuser,
            &format!("CREATE ROLE {role} LOGIN PASSWORD 'p1311'"),
        )
        .await;
        // The controller's role has no superuser rights.
        let mut mine = base();
        mine.user.clone_from(&role);
        mine.password = Secret::new("p1311".to_owned());
        let instance = format!("{:08x}", std::process::id());
        let name = |epoch: u32| format!("stair-controller/{instance}/{epoch}");

        let mut old = open(&led(mine.clone(), &name(1), true)).await;
        let mut newer = open(&led(mine.clone(), &name(3), true)).await;
        let mut other_instance = open(&led(mine.clone(), "stair-controller/0/1", true)).await;
        let mut other_role = open(&led(base(), &name(1), true)).await;
        let mut leader = open(&led(mine, &name(2), true)).await;
        assert_eq!(cell(&mut leader, "SHOW application_name").await, name(2));

        let statement = render_end_older_sessions(&instance, 2);
        let (running, ended) = tokio::join!(old.execute("SELECT pg_sleep(60)"), async {
            sleep(Duration::from_secs(1)).await;
            leader.query_statement_rows(&statement).await
        });

        assert_eq!(ended.expect("end"), vec![vec![Some("true".to_owned())]]);
        assert!(running.is_err(), "the older statement ran to its end");
        for session in [&mut newer, &mut other_instance, &mut other_role] {
            run(session, "SELECT 1").await;
        }
        drop((newer, other_instance, leader));
        sleep(Duration::from_millis(500)).await;
        run(&mut superuser, &format!("DROP ROLE {role}")).await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn a_refusing_check_gives_no_session_to_any_caller() {
        let name = format!("stair-controller/refused{}/1", std::process::id());
        let config = led(base(), &name, false);

        assert!(config.connect().await.is_err(), "connect");
        assert!(
            config.connect_provisioned().await.is_err(),
            "connect_provisioned"
        );
        let mut store = PgStore::lazy(config.clone());
        let refused = store
            .verify_export_key(&ObjectName::new("p1311"), &[super::col("id")])
            .await
            .expect_err("PgStore");
        assert_eq!(refused.redacted_message(), "not_leading");
        assert!(store.session().is_none());
        assert!(
            PgProvision::new(config)
                .describe(&StreamId::new("p1311"))
                .await
                .is_err(),
            "PgProvision"
        );

        sleep(PAST_LIMIT / 12).await;
        let mut owner = open(&base()).await;
        let left =
            format!("SELECT count(*) FROM pg_stat_activity WHERE application_name = '{name}'");
        assert_eq!(
            cell(&mut owner, &left).await,
            "0",
            "a refused session stays open"
        );
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn a_renamed_database_keeps_its_mark() {
        let mut owner = open(&base()).await;
        let from = format!("p1311_new_{}", std::process::id());
        let to = format!("p1311_final_{}", std::process::id());
        for statement in [
            render_org_database(&from).expect("create"),
            render_org_marker(&from, "p1311 mark").expect("mark"),
            render_rename_database(&from, &to).expect("rename"),
        ] {
            owner
                .execute_statement(&statement)
                .await
                .expect("statement");
        }
        let mark = format!(
            "SELECT shobj_description(oid, 'pg_database') FROM pg_database WHERE datname = '{to}'"
        );
        assert_eq!(cell(&mut owner, &mark).await, "p1311 mark");
        assert!(render_rename_database(&to, "not plain").is_err());
        run(&mut owner, &format!("DROP DATABASE {to}")).await;
    }
}

// V25, PD7: a lock for an Operational table is asked for briefly, and `ACCESS EXCLUSIVE` is
// never waited for while a merge holds the table.
#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn lock_wait_an_apply_asks_briefly_and_reads_do_not_queue_behind_a_merge() {
    let Some(mut apply) = connect_session().await else {
        return;
    };
    let mut merge = connect_session().await.expect("second session");
    let mut reader = connect_session().await.expect("third session");
    let schema = unique_schema();
    let relation = stair_bridge::provision::PgRelation {
        schema: schema.clone(),
        table: table("held"),
    };
    let read = format!("SELECT count(*) FROM {}.held", schema.as_str());
    for sql in [
        format!("CREATE SCHEMA {}", schema.as_str()),
        format!("CREATE TABLE {}.held (id bigint)", schema.as_str()),
    ] {
        apply.execute(&sql).await.expect("fixture");
    }

    // A read passes `EXCLUSIVE`, and stops `ACCESS EXCLUSIVE` only.
    reader.begin().await.expect("begin");
    reader.query_i64(&read).await.expect("read");
    apply.begin().await.expect("begin");
    synced::lock(&mut apply, &relation, LockFor::Rows)
        .await
        .expect("rows");
    assert_eq!(setting(&mut apply, "lock_timeout").await, "1500");
    apply.rollback().await.expect("rollback");
    apply.begin().await.expect("begin");
    let behind_a_read = synced::lock(&mut apply, &relation, LockFor::Ddl)
        .await
        .expect_err("the read goes on");
    assert!(behind_a_read.is_lock_not_available(), "{behind_a_read:?}");
    apply.rollback().await.expect("rollback");
    reader.commit().await.expect("commit");

    merge.begin().await.expect("begin");
    synced::lock(&mut merge, &relation, LockFor::Rows)
        .await
        .expect("merge");
    apply.begin().await.expect("begin");
    let started = std::time::Instant::now();
    let (held, rows) = tokio::join!(synced::lock(&mut apply, &relation, LockFor::Ddl), async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        reader.query_i64(&read).await
    });
    let waited = started.elapsed();
    assert!(held.expect_err("held").is_lock_not_available());
    assert_eq!(rows.expect("a read does not wait for a merge"), 0);
    // `deadlock_timeout` plus 0.5 s, and not the 1 s of the second lock on top.
    assert!(
        (1400..2500).contains(&waited.as_millis()),
        "waited {waited:?}"
    );
    apply.rollback().await.expect("rollback");

    apply.begin().await.expect("begin");
    synced::wait_briefly(&mut apply).await.expect("timeout");
    let kept_off = synced::keep_off_merges(&mut apply, &relation)
        .await
        .expect_err("held");
    assert!(kept_off.is_lock_not_available(), "{kept_off:?}");
    apply.rollback().await.expect("rollback");
    merge.commit().await.expect("commit");

    apply.begin().await.expect("begin");
    synced::lock(&mut apply, &relation, LockFor::Ddl)
        .await
        .expect("free");
    assert_eq!(setting(&mut apply, "lock_timeout").await, "1000");
    apply.commit().await.expect("commit");
    apply
        .execute(&format!("DROP SCHEMA {} CASCADE", schema.as_str()))
        .await
        .expect("drop fixture");
}
