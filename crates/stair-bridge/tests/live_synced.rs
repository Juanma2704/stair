// SPDX-License-Identifier: Apache-2.0
//! Live tests of synced tables (P12.48): the store, its triggers, the row and the audits
//! (`synced_store_*`), and the merge (`synced_merge_*`).
//!
//! `#[ignore]`: each test makes its own database and roles on the disposable Postgres 16 of
//! `SERVING_POSTGRES_URL`, whose user is a superuser, and drops them when it passes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use stair_bridge::provision::{
    ColumnDdl, OrgRoles, PgRelation, audit_database, audit_operational_relation,
    audit_synced_relation, render_add_columns, render_meta, render_operational_relation,
    render_org_database, render_org_grants, render_org_marker, render_reader_group,
};
use stair_bridge::synced::{
    self, Compare, GiveBack, LockFor, Owner, Phase, RowColumn, Stage, Staged, StoreCounts,
    SyncColumn, SyncShape, SyncValue, SyncedRow, synced_rows,
};
use stair_bridge::{
    ColumnName, LogicalType, ObjectName, PgConfig, PgSchema, PgSession, Secret, WriteError,
};

/// The rows that one marking batch marks.
const BATCH: i64 = 10_000;
const TABLE_ID: [u8; 16] = [0x5a; 16];
const TABLE: &str = "public.t_5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
const STORE: &str = "stair_sync.\"t_5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a\"";
const MARKER: &str = "synced";

/// One org database with its two login roles.
struct Org {
    base: PgConfig,
    roles: OrgRoles,
    database: String,
}

impl Org {
    /// A database as the controller provisions one, with no table.
    async fn new() -> Org {
        static N: AtomicU64 = AtomicU64::new(0);
        let base = base_config();
        let database = format!(
            "sync_{}_{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        );
        let roles = OrgRoles {
            owner: base.user.clone(),
            writer: format!("{database}_writer"),
            table_api: format!("{database}_api"),
        };
        let org = Org {
            base,
            roles,
            database,
        };
        let mut admin = org.base.connect().await.expect("admin");
        let create = render_org_database(&org.database).expect("database");
        admin.execute(create.sql()).await.expect("create database");
        let OrgRoles {
            owner,
            writer,
            table_api,
        } = &org.roles;
        for sql in [
            format!("CREATE ROLE {writer} LOGIN PASSWORD 'pw'"),
            format!("CREATE ROLE {table_api} LOGIN PASSWORD 'pw'"),
            format!("GRANT {writer} TO {owner} WITH INHERIT FALSE, SET TRUE"),
        ] {
            run(&mut admin, &sql).await;
        }
        // Another test may create the group at the same time.
        let group = render_reader_group();
        let _ = admin.execute_statement(&group).await;

        let mut owner = org.owner().await;
        let schema = PgSchema::new("stair_lake").expect("schema");
        let mut setup = render_org_grants(&org.database, &schema, &org.roles).expect("grants");
        setup.push(render_org_marker(&org.database, MARKER).expect("marker"));
        setup.extend(render_meta(&org.roles).expect("meta"));
        for statement in setup {
            owner
                .execute_statement(&statement)
                .await
                .expect("provision");
        }
        org
    }

    fn config(&self, user: &str, password: &str) -> PgConfig {
        let mut config = self.base.clone();
        config.user = user.to_owned();
        config.password = Secret::new(password.to_owned());
        config.database = self.database.clone();
        config
    }

    async fn owner(&self) -> PgSession {
        let password = self.base.password.expose().to_owned();
        let config = self.config(&self.base.user, &password);
        config.connect().await.expect("owner")
    }

    async fn writer(&self) -> PgSession {
        let config = self.config(&self.roles.writer, "pw");
        config.connect().await.expect("writer")
    }

    async fn app(&self) -> PgSession {
        let config = self.config(&self.roles.table_api, "pw");
        config.connect().await.expect("table api")
    }

    /// Creates the relation of `shape` as step 5 does, with no store.
    async fn create_table(&self, owner: &mut PgSession, shape: &SyncShape) {
        let key: Vec<ColumnName> = shape
            .columns
            .iter()
            .filter(|column| column.owner == Owner::Key)
            .map(|column| column.name.clone())
            .collect();
        let statements =
            render_operational_relation(&shape.relation, &ddl(shape), &key, &self.roles)
                .expect("relation");
        for statement in statements {
            owner.execute_statement(&statement).await.expect("relation");
        }
    }

    async fn prepare(&self, owner: &mut PgSession, shape: &SyncShape) {
        owner.begin().await.expect("begin");
        synced::prepare(owner, shape, &self.roles)
            .await
            .expect("prepare");
        owner.commit().await.expect("commit");
    }

    /// A table with its store, `ready` and with no row.
    async fn synced(&self, owner: &mut PgSession, shape: &SyncShape) {
        self.create_table(owner, shape).await;
        self.prepare(owner, shape).await;
        while synced::mark_batch(owner, shape).await.expect("mark") {}
    }

    async fn drop(self) {
        let mut admin = self.base.connect().await.expect("admin");
        for sql in [
            format!("DROP DATABASE {} WITH (FORCE)", self.database),
            format!("DROP ROLE {}", self.roles.writer),
            format!("DROP ROLE {}", self.roles.table_api),
        ] {
            run(&mut admin, &sql).await;
        }
    }
}

fn base_config() -> PgConfig {
    let url = std::env::var("SERVING_POSTGRES_URL").expect("SERVING_POSTGRES_URL");
    let rest = url.split_once("://").map_or(url.as_str(), |(_, rest)| rest);
    let (login, address) = rest.split_once('@').expect("user@host in the url");
    let (user, password) = login.split_once(':').unwrap_or((login, ""));
    let (host_port, database) = address.split_once('/').unwrap_or((address, "postgres"));
    let (host, port) = host_port.split_once(':').unwrap_or((host_port, "5432"));
    PgConfig::new(
        host,
        port.parse().expect("port"),
        user,
        Secret::new(password.to_owned()),
        database,
    )
}

async fn run(session: &mut PgSession, sql: &str) {
    if let Err(err) = session.execute(sql).await {
        panic!("{sql}: {err} {}", err.sqlstate());
    }
}

/// The SQLSTATE that `sql` is refused with.
async fn refused(session: &mut PgSession, sql: &str) -> String {
    match session.execute(sql).await {
        Ok(_) => panic!("accepted: {sql}"),
        Err(err) => err.sqlstate().to_owned(),
    }
}

/// Every row of `sql`, its cells joined with `|`; SQL NULL is empty.
async fn lines(session: &mut PgSession, sql: &str) -> Vec<String> {
    session
        .query_rows_text(sql)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {}", err.sqlstate()))
        .into_iter()
        .map(|cells| {
            let cells: Vec<String> = cells.into_iter().map(Option::unwrap_or_default).collect();
            cells.join("|")
        })
        .collect()
}

async fn count(session: &mut PgSession, sql: &str) -> i64 {
    session
        .query_i64(sql)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {}", err.sqlstate()))
}

fn column(id: u32, name: &str, ty: LogicalType, owner: Owner) -> SyncColumn {
    SyncColumn {
        id,
        name: ColumnName::new(name),
        ty,
        owner,
        returned: owner != Owner::Own,
    }
}

fn shape_of(columns: Vec<SyncColumn>) -> SyncShape {
    SyncShape {
        table_id: TABLE_ID,
        relation: PgRelation {
            schema: PgSchema::public(),
            table: ObjectName::new(TABLE.trim_start_matches("public.")),
        },
        columns,
    }
}

/// `customer_score` of the architecture.
fn scores() -> SyncShape {
    shape_of(vec![
        column(1, "customer_id", LogicalType::BigInt, Owner::Key),
        column(2, "orders_90d", LogicalType::BigInt, Owner::Pipeline),
        column(3, "risk_tier", LogicalType::Text, Owner::Pipeline),
        column(4, "note", LogicalType::Text, Owner::Own),
    ])
}

fn ddl(shape: &SyncShape) -> Vec<ColumnDdl> {
    shape
        .columns
        .iter()
        .map(|column| ColumnDdl {
            name: column.name.clone(),
            ty: column.ty,
            nullable: column.owner != Owner::Key,
        })
        .collect()
}

/// The store of [`scores`]: `key|mark|edited|c2|c3|c4`, by key.
async fn store(session: &mut PgSession) -> Vec<String> {
    let sql = format!("SELECT k1, mark, edited, c2, c3, c4 FROM {STORE} ORDER BY k1");
    lines(session, &sql).await
}

async fn row(owner: &mut PgSession) -> Option<SyncedRow> {
    synced_rows(owner).await.expect("rows").remove(&TABLE_ID)
}

async fn phase(owner: &mut PgSession) -> Option<Phase> {
    row(owner).await.map(|row| row.phase)
}

/// The sync triggers of the table, by name.
async fn triggers(owner: &mut PgSession) -> Vec<String> {
    let sql = format!(
        "SELECT tgname FROM pg_trigger WHERE tgrelid = '{TABLE}'::regclass AND NOT tgisinternal \
         ORDER BY tgname"
    );
    lines(owner, &sql).await
}

fn refusal(result: Result<(), WriteError>) -> &'static str {
    result.expect_err("refused").redacted_message()
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_triggers_record_each_app_write() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    org.synced(&mut owner, &scores()).await;
    let mut writer = org.writer().await;
    let mut app = org.app().await;

    // What the sync writes is not an edit.
    run(
        &mut writer,
        &format!("INSERT INTO {TABLE} SELECT g, g, 'a', NULL FROM generate_series(2, 9) g"),
    )
    .await;
    run(&mut writer, &format!("UPDATE {TABLE} SET orders_90d = 1")).await;
    run(
        &mut writer,
        &format!("DELETE FROM {TABLE} WHERE customer_id = 9"),
    )
    .await;
    assert_eq!(store(&mut owner).await, [""; 0]);

    for sql in [
        // An insert: the key is the app's. Its later edits are not recorded.
        "INSERT INTO T VALUES (1, 10, 'b', 'n')",
        "UPDATE T SET orders_90d = 11 WHERE customer_id = 1",
        // One column, then another of the same row.
        "UPDATE T SET orders_90d = 5 WHERE customer_id = 2",
        "UPDATE T SET risk_tier = 'low' WHERE customer_id = 2",
        "UPDATE T SET orders_90d = 6 WHERE customer_id = 2",
        // The value that the cell already has is an edit all the same.
        "UPDATE T SET risk_tier = risk_tier WHERE customer_id = 3",
        // An own column is not recorded.
        "UPDATE T SET note = 'mine' WHERE customer_id = 4",
        // A changed key is a delete and an insert; its edits go with the old key.
        "UPDATE T SET orders_90d = 50 WHERE customer_id = 5",
        "UPDATE T SET customer_id = 105, orders_90d = 51 WHERE customer_id = 5",
        // The same key is no change of it.
        "UPDATE T SET customer_id = 6 WHERE customer_id = 6",
        // A delete drops the edits.
        "UPDATE T SET risk_tier = 'gone' WHERE customer_id = 7",
        "DELETE FROM T WHERE customer_id = 7",
        // An upsert of a whole row that is there edits every pipeline column.
        "INSERT INTO T VALUES (8, 1, 'a', NULL) ON CONFLICT (customer_id) DO UPDATE SET \
         customer_id = excluded.customer_id, orders_90d = excluded.orders_90d, \
         risk_tier = excluded.risk_tier, note = excluded.note",
    ] {
        run(&mut app, &sql.replace(" T ", &format!(" {TABLE} "))).await;
    }
    assert_eq!(
        store(&mut owner).await,
        [
            "1|created|{}|||",
            "2||{2,3}|6|low|",
            "3||{3}||a|",
            "5|deleted|{}|||",
            "7|deleted|{}|||",
            "8||{2,3}|1|a|",
            "105|created|{}|||",
        ]
    );

    // A key that comes back after a delete, and an upsert that inserts, start clean.
    run(
        &mut app,
        &format!("INSERT INTO {TABLE} (customer_id) VALUES (7)"),
    )
    .await;
    run(
        &mut app,
        &format!(
            "INSERT INTO {TABLE} VALUES (9, 1, 'a', NULL) ON CONFLICT (customer_id) DO UPDATE \
             SET orders_90d = excluded.orders_90d"
        ),
    )
    .await;
    let found = store(&mut owner).await;
    assert!(found.contains(&"7|created|{}|||".to_owned()), "{found:?}");
    assert!(found.contains(&"9|created|{}|||".to_owned()), "{found:?}");

    // A setting that any session can set changes nothing.
    for sql in [
        "SET stair.sync = 'on'",
        "SET stair.principal = 'service:sync'",
        "SELECT set_config('stair.superadmin', 'true', false)",
    ] {
        run(&mut app, sql).await;
    }
    let before = store(&mut owner).await;
    for sql in [
        // A pipeline column, an own column, and a row that an app created.
        "UPDATE T SET orders_90d = 40 WHERE customer_id = 4",
        "UPDATE T SET note = 'again' WHERE customer_id = 6",
        "UPDATE T SET orders_90d = 12 WHERE customer_id = 1",
    ] {
        run(&mut app, &sql.replace(" T ", &format!(" {TABLE} "))).await;
    }
    let mut expected = before;
    expected.insert(3, "4||{2}|40||".to_owned());
    assert_eq!(store(&mut owner).await, expected);
    org.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_gives_no_right_but_the_writers() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    org.synced(&mut owner, &scores()).await;
    let mut app = org.app().await;
    let writer_role = &org.roles.writer;

    // The Table API role writes the table, and nothing beside it.
    run(
        &mut app,
        &format!("INSERT INTO {TABLE} (customer_id) VALUES (1)"),
    )
    .await;
    let function = format!("stair_sync.\"t_{}_ins\"", "5a".repeat(16));
    for sql in [
        format!("SELECT * FROM {STORE}"),
        format!("DELETE FROM {STORE}"),
        "SELECT * FROM stair_sync.synced_table".to_owned(),
        "UPDATE stair_sync.synced_table SET snapshot_id = 1".to_owned(),
        format!("SELECT {function}()"),
        format!("ALTER TABLE {TABLE} DISABLE TRIGGER stair_sync_ins"),
        format!("DROP TRIGGER stair_sync_ins ON {TABLE}"),
        "SET session_replication_role = 'replica'".to_owned(),
        format!("SET ROLE {writer_role}"),
        "CREATE TEMPORARY TABLE mine (id int)".to_owned(),
    ] {
        assert_eq!(refused(&mut app, &sql).await, "42501", "{sql}");
    }
    let executable = format!(
        "SELECT count(*) FROM pg_proc WHERE pronamespace = 'stair_sync'::regnamespace \
         AND has_function_privilege('{}', oid, 'execute')",
        org.roles.table_api
    );
    assert_eq!(count(&mut owner, &executable).await, 0);
    let pinned = format!(
        "SELECT count(*) FILTER (WHERE prosecdef AND proconfig = '{{search_path=pg_catalog}}' \
         AND pg_get_userbyid(proowner) = '{}')::text || '/' || count(*)::text FROM pg_proc \
         WHERE pronamespace = 'stair_sync'::regnamespace",
        org.roles.owner
    );
    assert_eq!(lines(&mut owner, &pinned).await, ["5/5"]);

    // The writer: rows of the store, the row's snapshot id, temporary tables.
    let mut writer = org.writer().await;
    for sql in [
        format!("UPDATE {STORE} SET mark = 'dropped'"),
        format!("INSERT INTO {STORE} (k1) VALUES (2)"),
        format!("DELETE FROM {STORE} WHERE k1 = 2"),
        "SELECT * FROM stair_sync.synced_table".to_owned(),
        "UPDATE stair_sync.synced_table SET snapshot_id = 7".to_owned(),
        "CREATE TEMPORARY TABLE staged (id int)".to_owned(),
    ] {
        run(&mut writer, &sql).await;
    }
    for sql in [
        "UPDATE stair_sync.synced_table SET phase = 'live'".to_owned(),
        "DELETE FROM stair_sync.synced_table".to_owned(),
        format!("ALTER TABLE {TABLE} DISABLE TRIGGER stair_sync_ins"),
        format!("ALTER TABLE {STORE} ADD COLUMN x int"),
        "CREATE TABLE stair_sync.mine (id int)".to_owned(),
    ] {
        assert_eq!(refused(&mut writer, &sql).await, "42501", "{sql}");
    }
    assert_eq!(
        row(&mut owner).await.expect("row").snapshot_id,
        Some(7),
        "the writer's update"
    );
    org.drop().await;
}

/// A table with the key `(flag boolean, doc jsonb, label text)`, declared in another order
/// than its columns, and `rows` rows that were there before the store.
async fn keyed(org: &Org, owner: &mut PgSession, rows: i64) -> SyncShape {
    let shape = shape_of(vec![
        column(1, "label", LogicalType::Text, Owner::Key),
        column(2, "flag", LogicalType::Boolean, Owner::Key),
        column(3, "doc", LogicalType::Jsonb, Owner::Key),
        column(4, "score", LogicalType::BigInt, Owner::Pipeline),
    ]);
    run(
        owner,
        &format!(
            "CREATE TABLE {TABLE} (label text, flag boolean, doc jsonb, score bigint, \
             PRIMARY KEY (flag, doc, label))"
        ),
    )
    .await;
    run(
        owner,
        &format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {TABLE} TO {}", {
            &org.roles.table_api
        }),
    )
    .await;
    run(
        owner,
        &format!(
            "INSERT INTO {TABLE} SELECT format('x'',\"%s', g), g % 2 = 0, \
             jsonb_build_object('n', g % 100, 's', 'a,b\"c''d\\e'), g \
             FROM generate_series(1, {rows}) g"
        ),
    )
    .await;
    org.prepare(owner, &shape).await;
    shape
}

/// Rows of the table that have no `created` mark.
async fn unmarked(owner: &mut PgSession) -> i64 {
    let sql = format!(
        "SELECT count(*) FROM {TABLE} t WHERE NOT EXISTS (SELECT 1 FROM {STORE} s \
         WHERE s.k1 = t.label AND s.k2 = t.flag AND s.k3 = t.doc AND s.mark = 'created')"
    );
    count(owner, &sql).await
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_marking_goes_on_after_a_lost_connection() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    let rows = 2 * BATCH + BATCH / 2;
    let shape = keyed(&org, &mut owner, rows).await;
    assert_eq!(phase(&mut owner).await, Some(Phase::Marking));
    assert_eq!(unmarked(&mut owner).await, rows);

    for (marked, more) in [(BATCH, true), (2 * BATCH, true), (rows, false)] {
        // Each batch on a session of its own, which is gone before the next one.
        let mut session = org.owner().await;
        let again = synced::mark_batch(&mut session, &shape)
            .await
            .expect("mark");
        session.close().await;
        assert_eq!(again, more);
        assert_eq!(unmarked(&mut owner).await, rows - marked);
        // The same document sent again keeps the phase and the last key.
        org.prepare(&mut owner, &shape).await;
    }
    assert_eq!(phase(&mut owner).await, Some(Phase::Ready));
    assert!(
        !synced::mark_batch(&mut owner, &shape)
            .await
            .expect("past marking")
    );
    let marks = format!("SELECT count(*) FROM {STORE} WHERE mark = 'created' AND edited = '{{}}'");
    assert_eq!(count(&mut owner, &marks).await, rows);

    // One column of the key changes: the old key is deleted, the new one created.
    let mut app = org.app().await;
    run(
        &mut app,
        &format!("UPDATE {TABLE} SET flag = NOT flag WHERE score = 1"),
    )
    .await;
    let changed =
        format!("SELECT mark, k2 FROM {STORE} WHERE k1 = format('x'',\"%s', 1) ORDER BY mark");
    assert_eq!(
        lines(&mut owner, &changed).await,
        ["created|t", "deleted|f"]
    );
    org.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_marking_loses_no_write_between_batches() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    let shape = scores();
    org.create_table(&mut owner, &shape).await;
    let rows = BATCH + 10;
    run(
        &mut owner,
        &format!("INSERT INTO {TABLE} SELECT g, g, 'a', 'n' FROM generate_series(1, {rows}) g"),
    )
    .await;
    org.prepare(&mut owner, &shape).await;
    assert!(
        synced::mark_batch(&mut owner, &shape)
            .await
            .expect("first batch")
    );

    let mut app = org.app().await;
    let (before, after) = (5, BATCH + 5);
    for sql in [
        // Marked already, so not recorded.
        format!("UPDATE {TABLE} SET orders_90d = 0 WHERE customer_id = {before}"),
        // Not marked yet: recorded, and the batch takes the edit back.
        format!("UPDATE {TABLE} SET orders_90d = 0 WHERE customer_id = {after}"),
        // Inserted on either side of the last key.
        format!("INSERT INTO {TABLE} (customer_id) VALUES (-1), ({rows} + 1)"),
        // Deleted before the batch reaches it.
        format!("DELETE FROM {TABLE} WHERE customer_id = {after} + 1"),
        // Moved behind the last key.
        format!("UPDATE {TABLE} SET customer_id = -2 WHERE customer_id = {after} + 2"),
    ] {
        run(&mut app, &sql).await;
    }
    let touched = format!(
        "SELECT k1, mark, edited, c2 FROM {STORE} WHERE k1 < 0 OR k1 IN ({before}) \
         OR k1 >= {after} ORDER BY k1"
    );
    let recorded = format!("{after}||{{2}}|0");
    assert!(lines(&mut owner, &touched).await.contains(&recorded));

    assert!(!synced::mark_batch(&mut owner, &shape).await.expect("last"));
    let mut expected = vec![
        "-2|created|{}|".to_owned(),
        "-1|created|{}|".to_owned(),
        format!("{before}|created|{{}}|"),
    ];
    expected.extend((after..=rows + 1).map(|key| match key - after {
        1 | 2 => format!("{key}|deleted|{{}}|"),
        _ => format!("{key}|created|{{}}|"),
    }));
    assert_eq!(lines(&mut owner, &touched).await, expected);
    let unmarked = format!(
        "SELECT count(*) FROM {TABLE} t WHERE NOT EXISTS (SELECT 1 FROM {STORE} s \
         WHERE s.k1 = t.customer_id AND s.mark = 'created')"
    );
    assert_eq!(count(&mut owner, &unmarked).await, 0);
    org.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_goes_live_only_when_ready_and_the_same() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    assert!(synced_rows(&mut owner).await.expect("no org").is_empty());
    let shape = keyed(&org, &mut owner, BATCH + 1).await;

    let not_ready = "synced table not ready";
    assert_eq!(
        refusal(synced::go_live(&mut owner, &shape).await),
        not_ready
    );
    assert!(synced::mark_batch(&mut owner, &shape).await.expect("first"));
    assert_eq!(
        refusal(synced::go_live(&mut owner, &shape).await),
        not_ready,
        "a batch is missing"
    );
    assert!(!synced::mark_batch(&mut owner, &shape).await.expect("last"));

    let mut extra = shape.clone();
    extra
        .columns
        .push(column(5, "rank", LogicalType::Integer, Owner::Own));
    let mut fewer = shape.clone();
    fewer.columns.pop();
    let mut owned = shape.clone();
    owned.columns[3].owner = Owner::Own;
    for other in [&extra, &fewer, &owned] {
        assert_eq!(refusal(synced::go_live(&mut owner, other).await), not_ready);
    }
    assert_eq!(phase(&mut owner).await, Some(Phase::Ready));

    synced::go_live(&mut owner, &shape).await.expect("ready");
    run(
        &mut owner,
        "UPDATE stair_sync.synced_table SET snapshot_id = 7",
    )
    .await;
    synced::go_live(&mut owner, &shape).await.expect("live");
    let found = row(&mut owner).await.expect("row");
    assert_eq!((found.phase, found.snapshot_id), (Phase::Live, None));
    let row_column = |id, name: &str, owner| RowColumn {
        id,
        name: name.to_owned(),
        owner,
    };
    assert_eq!(
        found.columns,
        [
            row_column(1, "label", Owner::Key),
            row_column(2, "flag", Owner::Key),
            row_column(3, "doc", Owner::Key),
            row_column(4, "score", Owner::Pipeline),
        ]
    );

    synced::stop(&mut owner, TABLE_ID).await.expect("stop");
    assert_eq!(phase(&mut owner).await, Some(Phase::Leaving));
    assert_eq!(
        refusal(synced::go_live(&mut owner, &shape).await),
        not_ready
    );
    org.drop().await;
}

/// The identity of everything that `prepare` writes: a rewrite changes an `xmin` or an `oid`.
async fn written(owner: &mut PgSession) -> Vec<String> {
    let sql = format!(
        "SELECT 'trigger ' || tgname, oid::text, xmin::text FROM pg_trigger \
           WHERE tgrelid = '{TABLE}'::regclass \
         UNION ALL SELECT 'function ' || proname, oid::text, xmin::text FROM pg_proc \
           WHERE pronamespace = 'stair_sync'::regnamespace \
         UNION ALL SELECT 'relation ' || relname, oid::text, xmin::text FROM pg_class \
           WHERE relnamespace = 'stair_sync'::regnamespace OR oid = '{TABLE}'::regclass \
         UNION ALL SELECT 'row', '', xmin::text FROM stair_sync.synced_table \
         UNION ALL SELECT 'database', '', xmin::text FROM pg_database \
           WHERE datname = current_database() \
         ORDER BY 1"
    );
    lines(owner, &sql).await
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_prepare_twice_changes_nothing_and_repairs() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    let shape = scores();
    org.synced(&mut owner, &shape).await;
    let first = written(&mut owner).await;

    // Another session holds the table against everything.
    let mut holder = org.owner().await;
    holder.begin().await.expect("begin");
    run(
        &mut holder,
        &format!("LOCK TABLE {TABLE} IN ACCESS EXCLUSIVE MODE"),
    )
    .await;
    run(&mut owner, "SET statement_timeout = '5s'").await;
    owner.begin().await.expect("begin");
    synced::prepare(&mut owner, &shape, &org.roles)
        .await
        .expect("all is there");
    let locks = format!(
        "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() \
         AND relation = '{TABLE}'::regclass"
    );
    assert_eq!(count(&mut owner, &locks).await, 0);
    owner.commit().await.expect("commit");
    holder.commit().await.expect("commit");
    assert_eq!(written(&mut owner).await, first);
    assert_eq!(phase(&mut owner).await, Some(Phase::Ready));

    let all = triggers(&mut owner).await;
    assert_eq!(
        all,
        [
            "stair_sync_c2",
            "stair_sync_c3",
            "stair_sync_del",
            "stair_sync_ins",
            "stair_sync_key",
        ]
    );
    for damage in [
        format!("DROP TRIGGER stair_sync_c3 ON {TABLE}"),
        format!("ALTER TABLE {TABLE} DISABLE TRIGGER stair_sync_ins"),
    ] {
        run(&mut owner, &damage).await;
        org.prepare(&mut owner, &shape).await;
        assert_eq!(triggers(&mut owner).await, all, "{damage}");
        let disabled = "SELECT count(*) FROM pg_trigger WHERE tgenabled <> 'O'";
        assert_eq!(count(&mut owner, disabled).await, 0, "{damage}");
    }
    org.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_grows_with_a_new_column_and_keeps_its_marks() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    org.synced(&mut owner, &scores()).await;
    synced::go_live(&mut owner, &scores()).await.expect("live");
    run(
        &mut owner,
        "UPDATE stair_sync.synced_table SET snapshot_id = 7",
    )
    .await;
    let mut writer = org.writer().await;
    run(
        &mut writer,
        &format!("INSERT INTO {TABLE} (customer_id) VALUES (1)"),
    )
    .await;
    let mut app = org.app().await;
    run(&mut app, &format!("UPDATE {TABLE} SET orders_90d = 5")).await;

    let mut wider = scores();
    wider
        .columns
        .push(column(5, "rank", LogicalType::Integer, Owner::Pipeline));
    let rank = ColumnDdl {
        name: ColumnName::new("rank"),
        ty: LogicalType::Integer,
        nullable: true,
    };
    let add = render_add_columns(&wider.relation, &[rank]).expect("add");
    owner.begin().await.expect("begin");
    owner.execute_statement(&add).await.expect("column");
    synced::prepare(&mut owner, &wider, &org.roles)
        .await
        .expect("prepare");
    owner.commit().await.expect("commit");

    let found = row(&mut owner).await.expect("row");
    assert_eq!((found.phase, found.snapshot_id), (Phase::Live, Some(7)));
    assert_eq!(found.columns.len(), 5);
    run(&mut app, &format!("UPDATE {TABLE} SET rank = 2")).await;
    let edits = format!("SELECT k1, mark, edited, c2, c5 FROM {STORE}");
    assert_eq!(lines(&mut owner, &edits).await, ["1||{2,5}|5|2"]);
    // The functions were written again, so they empty the new column too.
    run(&mut app, &format!("DELETE FROM {TABLE}")).await;
    assert_eq!(lines(&mut owner, &edits).await, ["1|deleted|{}||"]);
    org.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_is_taken_down_and_starts_anew() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    org.synced(&mut owner, &scores()).await;
    synced::go_live(&mut owner, &scores()).await.expect("live");
    run(
        &mut owner,
        "UPDATE stair_sync.synced_table SET snapshot_id = 7",
    )
    .await;
    let mut app = org.app().await;
    run(
        &mut app,
        &format!("INSERT INTO {TABLE} (customer_id) VALUES (1)"),
    )
    .await;

    // Given up after the document changed, before the store went: the next `from` finds none of
    // it, also when the columns have other owners now.
    synced::stop(&mut owner, TABLE_ID).await.expect("stop");
    let mut swapped = scores();
    swapped.columns[2].owner = Owner::Own;
    swapped.columns[3].owner = Owner::Pipeline;
    org.prepare(&mut owner, &swapped).await;
    assert_eq!(store(&mut owner).await, [""; 0]);
    assert_eq!(
        triggers(&mut owner).await,
        [
            "stair_sync_c2",
            "stair_sync_c4",
            "stair_sync_del",
            "stair_sync_ins",
            "stair_sync_key",
        ]
    );
    let anew = row(&mut owner).await.expect("row");
    assert_eq!((anew.phase, anew.snapshot_id), (Phase::Marking, None));
    let marked = "SELECT count(*) FROM stair_sync.synced_table WHERE marked_to IS NOT NULL";
    assert_eq!(count(&mut owner, marked).await, 0);

    owner.begin().await.expect("begin");
    synced::take_down(&mut owner, TABLE_ID, &swapped.relation, &org.roles)
        .await
        .expect("take down");
    owner.commit().await.expect("commit");
    assert_eq!(row(&mut owner).await, None);
    assert_eq!(triggers(&mut owner).await, [""; 0]);
    let left = "SELECT (SELECT count(*) FROM pg_proc \
         WHERE pronamespace = 'stair_sync'::regnamespace) \
         + (SELECT count(*) FROM pg_class WHERE relnamespace = 'stair_sync'::regnamespace \
         AND relname LIKE 't\\_%')";
    assert_eq!(count(&mut owner, left).await, 0);
    let mut writer = org.writer().await;
    let read = format!("SELECT * FROM {TABLE}");
    assert_eq!(refused(&mut writer, &read).await, "42501");
    // A plain table again: the app writes, and nothing records.
    run(&mut app, &format!("UPDATE {TABLE} SET orders_90d = 1")).await;

    org.prepare(&mut owner, &scores()).await;
    assert_eq!(phase(&mut owner).await, Some(Phase::Marking));
    org.drop().await;
}

async fn audited(owner: &mut PgSession, statement: &stair_bridge::table_sql::Statement) -> String {
    let cells = owner.query_row_text(statement).await.expect("audit");
    cells.into_iter().next().flatten().expect("one cell")
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_audits_go_by_the_row() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    let shape = scores();
    org.create_table(&mut owner, &shape).await;
    let roles = &org.roles;
    let relay = format!("{}_relay", org.database);
    let columns = ddl(&shape);
    let key = [ColumnName::new("customer_id")];
    let table = shape.relation.table.as_str();
    let publication = "stair_cdc_test";
    run(&mut owner, &format!("CREATE ROLE {relay}")).await;
    run(&mut owner, &format!("CREATE PUBLICATION {publication}")).await;
    let database = audit_database(&org.database, roles, MARKER, None);
    assert_eq!(audited(&mut owner, &database).await, "", "no TEMPORARY yet");

    let synced = [Phase::Marking, Phase::Ready, Phase::Live, Phase::Leaving].map(|phase| {
        Some(SyncedRow {
            phase,
            columns: Vec::new(),
            snapshot_id: None,
        })
    });
    let problem = |kind: &str| format!("relation {table} {kind}");
    let audit = |row: &Option<SyncedRow>, relay: &str| {
        audit_synced_relation(&shape.relation, &columns, &key, roles, row.as_ref(), relay)
    };

    // No writer grant: what a plain table has, and too little for a synced one.
    assert_eq!(audited(&mut owner, &audit(&None, "")).await, "");
    for found in &synced {
        let statement = audit(found, "");
        assert_eq!(
            audited(&mut owner, &statement).await,
            problem("writer privileges"),
            "{found:?}"
        );
    }

    let writer = &roles.writer;
    run(
        &mut owner,
        &format!("GRANT SELECT, INSERT, UPDATE ON {TABLE} TO {writer}"),
    )
    .await;
    assert_eq!(
        audited(&mut owner, &audit(&synced[0], "")).await,
        problem("writer privileges"),
        "one right short"
    );
    run(&mut owner, &format!("GRANT DELETE ON {TABLE} TO {writer}")).await;
    for found in &synced {
        assert_eq!(audited(&mut owner, &audit(found, "")).await, "");
    }
    let granted = format!("relation {table} grantee {writer}");
    assert_eq!(audited(&mut owner, &audit(&None, "")).await, granted);
    let today = audit_operational_relation(&shape.relation, &columns, &key, roles);
    assert_eq!(audited(&mut owner, &today).await, granted);
    run(
        &mut owner,
        &format!("GRANT TRUNCATE ON {TABLE} TO {writer}"),
    )
    .await;
    assert_eq!(
        audited(&mut owner, &audit(&synced[0], "")).await,
        problem("writer privileges"),
        "one right too many"
    );
    run(
        &mut owner,
        &format!("REVOKE TRUNCATE ON {TABLE} FROM {writer}"),
    )
    .await;

    // The relay, with no `SELECT`: right only for a synced table that is in no publication.
    for found in &synced {
        assert_eq!(audited(&mut owner, &audit(found, &relay)).await, "");
    }
    run(
        &mut owner,
        &format!("ALTER PUBLICATION {publication} ADD TABLE {TABLE}"),
    )
    .await;
    assert_eq!(
        audited(&mut owner, &audit(&synced[2], &relay)).await,
        problem("relay privileges"),
        "published"
    );
    run(&mut owner, &format!("GRANT SELECT ON {TABLE} TO {relay}")).await;
    for found in &synced {
        assert_eq!(audited(&mut owner, &audit(found, &relay)).await, "");
    }
    run(
        &mut owner,
        &format!("ALTER PUBLICATION {publication} DROP TABLE {TABLE}"),
    )
    .await;
    assert_eq!(
        audited(&mut owner, &audit(&synced[2], &relay)).await,
        problem("relay privileges"),
        "out of the publication"
    );
    assert_eq!(
        audited(&mut owner, &audit(&synced[2], "")).await,
        format!("relation {table} grantee {relay}"),
        "CDC is off"
    );
    // A table with no row: the relay holds `SELECT` when CDC is on, as today.
    run(&mut owner, &format!("REVOKE ALL ON {TABLE} FROM {writer}")).await;
    assert_eq!(audited(&mut owner, &audit(&None, &relay)).await, "");

    // The database: `TEMPORARY` for the writer, and for no other role.
    let on = format!("ON DATABASE {}", org.database);
    run(&mut owner, &format!("GRANT TEMPORARY {on} TO {writer}")).await;
    assert_eq!(audited(&mut owner, &database).await, "");
    for (grant, role) in [("CREATE", writer), ("TEMPORARY", &roles.table_api)] {
        run(&mut owner, &format!("GRANT {grant} {on} TO {role}")).await;
        assert_eq!(
            audited(&mut owner, &database).await,
            format!("database privilege of {role}")
        );
        run(&mut owner, &format!("REVOKE {grant} {on} FROM {role}")).await;
    }

    run(&mut owner, &format!("REVOKE ALL ON {TABLE} FROM {relay}")).await;
    run(&mut owner, &format!("DROP ROLE {relay}")).await;
    org.drop().await;
}

/// The audits of the release before this one, on an org that this one applied: they find
/// nothing without a synced table, so the release can be rolled back.
#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_leaves_an_org_without_one_as_the_last_release_audits_it() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    let shape = scores();
    org.create_table(&mut owner, &shape).await;
    // What an apply of this release does for an org with no synced table.
    assert!(synced_rows(&mut owner).await.expect("rows").is_empty());
    let schemas = "SELECT count(*) FROM pg_namespace WHERE nspname = 'stair_sync'";
    assert_eq!(count(&mut owner, schemas).await, 0);

    let OrgRoles {
        owner: owning,
        writer,
        table_api,
    } = &org.roles;
    let database = &org.database;
    let table = shape.relation.table.as_str();
    let signature = "customer_id bigint not null, orders_90d bigint, risk_tier text, note text";
    let quoted = |values: &[&str]| {
        values
            .iter()
            .map(|value| format!("'{value}'"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let audits: [(&str, &str, Vec<&str>); 6] = [
        (
            "database",
            TODAY_AUDIT_DATABASE,
            vec![database, owning, writer, table_api, MARKER, ""],
        ),
        ("roles", TODAY_AUDIT_ROLES, vec![writer, table_api, owning]),
        (
            "writer schema",
            TODAY_AUDIT_SCHEMA,
            vec![
                "stair_lake",
                owning,
                writer,
                table_api,
                "CREATE,USAGE",
                "",
                "",
            ],
        ),
        (
            "meta schema",
            TODAY_AUDIT_SCHEMA,
            vec!["stair_meta", owning, writer, table_api, "USAGE", "", ""],
        ),
        (
            "meta",
            TODAY_AUDIT_META,
            vec![owning, writer, table_api, ""],
        ),
        (
            "relation",
            TODAY_AUDIT_OPERATIONAL_RELATION,
            vec![
                "public",
                table,
                owning,
                table_api,
                signature,
                "customer_id",
                "",
            ],
        ),
    ];
    let execute = |name: &str, values: &[&str]| format!("EXECUTE {name}({})", quoted(values));
    for (at, (name, sql, values)) in audits.iter().enumerate() {
        let prepared = format!("today_{at}");
        run(&mut owner, &format!("PREPARE {prepared} AS {sql}")).await;
        let found = lines(&mut owner, &execute(&prepared, values)).await;
        assert_eq!(found, [""], "{name}");
    }

    // They do see a synced table: the check is not an empty one.
    org.prepare(&mut owner, &shape).await;
    let (_, _, values) = &audits[0];
    let found = lines(&mut owner, &execute("today_0", values)).await;
    assert_eq!(found, [format!("database privilege of {writer}")]);
    let (_, _, values) = &audits[5];
    let found = lines(&mut owner, &execute("today_5", values)).await;
    assert_eq!(found, [format!("relation {table} grantee {writer}")]);
    org.drop().await;
}

/// A synced table that is being marked holds no merge up: a batch gives way, too.
#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_store_batch_waits_briefly_for_a_held_table() {
    let org = Org::new().await;
    let mut owner = org.owner().await;
    let shape = scores();
    org.create_table(&mut owner, &shape).await;
    org.prepare(&mut owner, &shape).await;
    let mut merge = org.owner().await;
    merge.begin().await.expect("begin");
    run(&mut merge, &format!("LOCK TABLE {TABLE} IN EXCLUSIVE MODE")).await;

    let batch = synced::mark_batch(&mut owner, &shape);
    let held = tokio::time::timeout(Duration::from_secs(10), batch)
        .await
        .expect("the wait ends")
        .expect_err("held");
    assert!(held.is_lock_not_available(), "{held:?}");
    merge.commit().await.expect("commit");
    // The session is usable again, and nothing of the batch was kept.
    assert_eq!(phase(&mut owner).await, Some(Phase::Marking));
    assert!(!synced::mark_batch(&mut owner, &shape).await.expect("free"));
    org.drop().await;
}

// ---- The merge ----------------------------------------------------------------------------

const BOTH: [Compare; 2] = [Compare::Sent, Compare::Full];

/// The view as one sync sees it: by key, the values of the columns that it returns.
type View = BTreeMap<i64, Vec<SyncValue>>;

fn int(value: i64) -> SyncValue {
    SyncValue::BigInt(value)
}

fn text(value: &str) -> SyncValue {
    SyncValue::Text(value.to_owned())
}

/// The view of [`scores`]: `(customer_id, orders_90d, risk_tier)`.
fn view(rows: &[(i64, i64, &str)]) -> View {
    rows.iter()
        .map(|&(id, orders, tier)| (id, vec![int(orders), text(tier)]))
        .collect()
}

/// The view after it stopped returning `risk_tier`: `(customer_id, orders_90d)`.
fn orders(rows: &[(i64, i64)]) -> View {
    rows.iter()
        .map(|&(id, orders)| (id, vec![int(orders)]))
        .collect()
}

/// What the worker copies for `view`: every row, or the changed rows and the gone keys.
fn diff(applied: Option<&View>, view: &View) -> (Vec<Vec<SyncValue>>, Vec<Vec<SyncValue>>) {
    let rows = view
        .iter()
        .filter(|(id, values)| applied.and_then(|old| old.get(id)) != Some(values))
        .map(|(id, values)| {
            std::iter::once(int(*id))
                .chain(values.iter().cloned())
                .collect()
        })
        .collect();
    let gone = applied
        .into_iter()
        .flat_map(View::keys)
        .filter(|id| !view.contains_key(id))
        .map(|id| vec![int(*id)])
        .collect();
    (rows, gone)
}

/// What one sync writes.
#[derive(Clone)]
struct Sync {
    how: Compare,
    rows: Vec<Vec<SyncValue>>,
    gone: Vec<Vec<SyncValue>>,
    snapshot: i64,
}

/// One sync as the worker runs it, in a transaction of the writer. `locked: false` leaves the
/// merge's table lock out.
async fn try_sync(
    writer: &mut PgSession,
    shape: &SyncShape,
    sync: &Sync,
    locked: bool,
) -> Result<u64, WriteError> {
    async fn steps(
        writer: &mut PgSession,
        shape: &SyncShape,
        sync: &Sync,
        locked: bool,
    ) -> Result<u64, WriteError> {
        writer.begin().await?;
        let mut stage = Stage::open(writer, shape).await?;
        stage.rows(&sync.rows).await?;
        stage.gone(&sync.gone).await?;
        stage.close().await?;
        let (how, snapshot) = (sync.how, sync.snapshot);
        let changed = if locked {
            synced::merge(writer, shape, how, snapshot).await?
        } else {
            synced::merge_without_lock(writer, shape, how, snapshot).await?
        };
        writer.commit().await?;
        Ok(changed)
    }
    let result = steps(writer, shape, sync, locked).await;
    if result.is_err() {
        // The sync's error says more than a failed rollback of a session that is lost.
        let _ = writer.rollback().await;
    }
    result
}

/// A live synced table of [`scores`] or of a later document of it, and its view.
struct Case {
    org: Org,
    owner: PgSession,
    writer: PgSession,
    app: PgSession,
    /// The task's document.
    shape: SyncShape,
    /// The columns that the table has: more than the document knows while an apply is between
    /// its two parts.
    held: SyncShape,
    how: Compare,
    /// `None`: the next sync compares everything, as with no applied snapshot.
    applied: Option<View>,
    snapshot: i64,
}

impl Case {
    async fn new(how: Compare) -> Case {
        Case::of(how, scores()).await
    }

    async fn of(how: Compare, shape: SyncShape) -> Case {
        let org = Org::new().await;
        let mut owner = org.owner().await;
        org.synced(&mut owner, &shape).await;
        synced::go_live(&mut owner, &shape).await.expect("live");
        let writer = org.writer().await;
        let app = org.app().await;
        Case {
            org,
            owner,
            writer,
            app,
            held: shape.clone(),
            shape,
            how,
            applied: None,
            snapshot: 0,
        }
    }

    /// The next sync of `view`, not yet run.
    fn next(&mut self, view: View) -> Sync {
        let applied = self.applied.as_ref().filter(|_| self.how == Compare::Sent);
        let how = match applied {
            Some(_) => Compare::Sent,
            None => Compare::Full,
        };
        let (rows, gone) = diff(applied, &view);
        self.snapshot += 1;
        self.applied = Some(view);
        Sync {
            how,
            rows,
            gone,
            snapshot: self.snapshot,
        }
    }

    /// Syncs `view` and returns the changed rows.
    async fn sync(&mut self, view: View) -> u64 {
        let sync = self.next(view);
        let changed = try_sync(&mut self.writer, &self.shape, &sync, true)
            .await
            .unwrap_or_else(|err| panic!("sync: {err} {}", err.sqlstate()));
        let applied = synced::applied_snapshot(&mut self.writer, TABLE_ID)
            .await
            .expect("applied");
        assert_eq!(applied, Some(sync.snapshot));
        changed
    }

    /// Every row, its columns in the order of their ids.
    async fn table(&mut self) -> Vec<String> {
        let sql = format!("SELECT * FROM {TABLE} ORDER BY customer_id");
        lines(&mut self.owner, &sql).await
    }

    /// Every store row: `key|mark|edited|c2|c3|c4` and the later columns.
    async fn store(&mut self) -> Vec<String> {
        let sql = format!("SELECT * FROM {STORE} ORDER BY k1");
        lines(&mut self.owner, &sql).await
    }

    /// An app's statement on the table, written `T`. Returns the rows that it changed.
    async fn app(&mut self, sql: &str) -> u64 {
        let sql = sql.replace(" T ", &format!(" {TABLE} "));
        self.app
            .execute(&sql)
            .await
            .unwrap_or_else(|err| panic!("{sql}: {}", err.sqlstate()))
    }

    /// An apply up to the change of the document: the new columns and the triggers of `shape`.
    async fn provision(&mut self, shape: &SyncShape) {
        add_columns(&mut self.owner, &self.org.roles, &self.held, shape)
            .await
            .expect("provision");
        self.held = shape.clone();
    }

    /// An apply: [`Case::provision`], then the change of the document, which moves the edits of
    /// each pair of `moves`.
    async fn apply(&mut self, shape: SyncShape, moves: &[(u32, u32)]) {
        self.provision(&shape).await;
        change_document(&mut self.owner, &shape, moves)
            .await
            .expect("document");
        self.shape = shape;
        self.applied = None;
    }

    async fn give_back(&mut self, scope: GiveBack) {
        give_back(&mut self.owner, &self.shape, &scope).await;
        self.applied = None;
    }

    async fn drop(self) {
        self.org.drop().await;
    }
}

/// Step 5 of an apply: adds what `to` has and `from` has not, under the table's DDL lock.
async fn add_columns(
    owner: &mut PgSession,
    roles: &OrgRoles,
    from: &SyncShape,
    to: &SyncShape,
) -> Result<(), WriteError> {
    let added: Vec<ColumnDdl> = ddl(to)
        .into_iter()
        .filter(|new| from.columns.iter().all(|old| old.name != new.name))
        .collect();
    owner.begin().await?;
    let done = async {
        if !added.is_empty() {
            synced::lock(owner, &to.relation, LockFor::Ddl).await?;
            let add = render_add_columns(&to.relation, &added)?;
            owner.execute_statement(&add).await?;
        }
        synced::prepare(owner, to, roles).await
    }
    .await;
    end(owner, done).await
}

/// The transaction of an apply that changes the document.
async fn change_document(
    owner: &mut PgSession,
    shape: &SyncShape,
    moves: &[(u32, u32)],
) -> Result<(), WriteError> {
    owner.begin().await?;
    let done = async {
        synced::lock(owner, &shape.relation, LockFor::Rows).await?;
        for &(from, to) in moves {
            if synced::edits_to_move(owner, shape, from, to).await? {
                synced::move_edits(owner, shape, from, to).await?;
            }
        }
        synced::go_live(owner, shape).await
    }
    .await;
    end(owner, done).await
}

/// The admin action, in its transaction.
async fn give_back(owner: &mut PgSession, shape: &SyncShape, scope: &GiveBack) {
    owner.begin().await.expect("begin");
    synced::lock(owner, &shape.relation, LockFor::Rows)
        .await
        .expect("lock");
    synced::give_back(owner, shape, scope)
        .await
        .expect("give back");
    owner.commit().await.expect("commit");
}

async fn end(session: &mut PgSession, done: Result<(), WriteError>) -> Result<(), WriteError> {
    match done {
        Ok(()) => session.commit().await.map(drop),
        Err(err) => {
            let _ = session.rollback().await;
            Err(err)
        }
    }
}

/// [`scores`] after the view stopped returning `risk_tier`.
fn tier_stopped() -> SyncShape {
    let mut shape = scores();
    shape.columns[2].returned = false;
    shape
}

/// [`scores`] after `risk_tier` became `tier`, column 5.
fn renamed() -> SyncShape {
    let mut shape = tier_stopped();
    shape
        .columns
        .push(column(5, "tier", LogicalType::Text, Owner::Pipeline));
    shape
}

/// Waits until `sql` counts at least one.
async fn until(session: &mut PgSession, sql: &str) {
    let started = Instant::now();
    while count(session, sql).await == 0 {
        assert!(started.elapsed() < Duration::from_secs(10), "{sql}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Counts the sessions of `role` that wait for a lock.
fn waiting(role: &str) -> String {
    format!(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
         AND usename = '{role}' AND wait_event_type = 'Lock'"
    )
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c1_inserts_a_new_key() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        assert_eq!(f.sync(view(&[])).await, 0);
        assert_eq!(f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await, 2);
        assert_eq!(f.table().await, ["1|10|a|", "2|20|b|"]);
        assert_eq!(f.store().await, [""; 0]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c2_an_unedited_cell_follows_the_view() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
        assert_eq!(f.sync(view(&[(1, 11, "a"), (2, 20, "b")])).await, 1);
        assert_eq!(f.table().await, ["1|11|a|", "2|20|b|"]);
        assert_eq!(f.sync(view(&[(1, 11, "a"), (2, 20, "b")])).await, 0);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c3_an_edit_wins_on_its_cell() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 1")
            .await;
        f.sync(view(&[(1, 11, "b")])).await;
        assert_eq!(f.table().await, ["1|11|mine|"]);
        assert_eq!(f.store().await, ["1||{3}||mine|"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c4_the_same_value_is_an_edit() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("UPDATE T SET risk_tier = 'a' WHERE customer_id = 1")
            .await;
        f.sync(view(&[(1, 11, "b")])).await;
        assert_eq!(f.table().await, ["1|11|a|"]);
        assert_eq!(f.store().await, ["1||{3}||a|"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c5_no_sync_writes_an_own_column() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("UPDATE T SET note = 'n' WHERE customer_id = 1").await;
        assert_eq!(f.store().await, [""; 0]);
        f.sync(view(&[(1, 11, "b")])).await;
        assert_eq!(f.table().await, ["1|11|b|n"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c6_a_dropped_row_with_nothing_to_keep_leaves_nothing() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
        assert_eq!(f.sync(view(&[(2, 20, "b")])).await, 1);
        assert_eq!(f.table().await, ["2|20|b|"]);
        assert_eq!(f.store().await, [""; 0]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c7_a_dropped_row_keeps_its_edits() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 1")
            .await;
        assert_eq!(f.sync(view(&[])).await, 1);
        assert_eq!(f.table().await, [""; 0]);
        assert_eq!(f.store().await, ["1|dropped|{3}||mine|"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c8_a_returned_row_takes_edits_view_and_saved_values() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("UPDATE T SET risk_tier = 'mine', note = 'n' WHERE customer_id = 1")
            .await;
        f.sync(view(&[])).await;
        assert_eq!(f.store().await, ["1|dropped|{3}||mine|n"]);
        assert_eq!(f.sync(view(&[(1, 12, "c")])).await, 1);
        assert_eq!(f.table().await, ["1|12|mine|n"]);
        // The saved value left the store, the edit stays.
        assert_eq!(f.store().await, ["1||{3}||mine|"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c9_no_sync_writes_or_deletes_a_created_row() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("INSERT INTO T VALUES (2, 1, 'app', 'n')").await;
        f.sync(view(&[(1, 11, "a")])).await;
        f.sync(view(&[])).await;
        assert_eq!(f.table().await, ["2|1|app|n"]);
        assert_eq!(f.store().await, ["2|created|{}|||"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c10_a_created_row_stays_when_the_view_has_its_key() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[])).await;
        f.app("INSERT INTO T VALUES (1, 1, 'app', 'n')").await;
        assert_eq!(f.sync(view(&[(1, 10, "a")])).await, 0);
        assert_eq!(f.table().await, ["1|1|app|n"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c11_a_deleted_key_does_not_return() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 1")
            .await;
        f.app("INSERT INTO T (customer_id) VALUES (2)").await;
        f.app("DELETE FROM T WHERE customer_id IN (1, 2)").await;
        assert_eq!(f.store().await, ["1|deleted|{}|||", "2|deleted|{}|||"]);
        assert_eq!(f.sync(view(&[(1, 11, "b"), (2, 20, "b")])).await, 0);
        assert_eq!(f.table().await, [""; 0]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c12_a_deleted_key_that_is_inserted_again_has_no_old_edits() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 1")
            .await;
        f.app("DELETE FROM T WHERE customer_id = 1").await;
        f.app("INSERT INTO T (customer_id) VALUES (1)").await;
        f.sync(view(&[(1, 11, "b")])).await;
        assert_eq!(f.table().await, ["1|||"]);
        assert_eq!(f.store().await, ["1|created|{}|||"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c13_a_changed_key_is_a_delete_and_an_insert() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("UPDATE T SET customer_id = 2 WHERE customer_id = 1")
            .await;
        f.sync(view(&[(1, 11, "b"), (2, 20, "c")])).await;
        assert_eq!(f.table().await, ["2|10|a|"]);
        assert_eq!(f.store().await, ["1|deleted|{}|||", "2|created|{}|||"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c19_a_refused_row_changes_nothing() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        let row = |id: SyncValue, tier: &str| vec![id, int(11), text(tier)];
        for (rows, sqlstate) in [
            (vec![row(int(1), "b"), row(int(1), "c")], "23505"),
            (vec![row(int(1), "b"), row(SyncValue::Null, "c")], "23502"),
            (vec![row(int(1), "b\0")], "22021"),
        ] {
            let sync = Sync {
                how,
                rows,
                gone: Vec::new(),
                snapshot: 9,
            };
            let refused = try_sync(&mut f.writer, &f.shape, &sync, true)
                .await
                .expect_err("refused");
            assert_eq!(refused.sqlstate(), sqlstate);
        }
        // A value of another type, and a row of another width, never reach the server.
        for bad in [vec![int(1), text("11"), text("a")], vec![int(1)]] {
            f.writer.begin().await.expect("begin");
            let mut stage = Stage::open(&mut f.writer, &f.shape).await.expect("stage");
            let refused = stage.rows(&[bad]).await.expect_err("refused");
            assert_eq!(refused.redacted_message(), "synced row of another shape");
            drop(stage);
            f.writer.rollback().await.expect("rollback");
        }
        assert_eq!(f.table().await, ["1|10|a|"]);
        let applied = synced::applied_snapshot(&mut f.writer, TABLE_ID).await;
        assert_eq!(applied.expect("applied"), Some(1));
        f.drop().await;
    }
}

/// Every kind of key at once, then a view that changes, drops, returns and adds.
async fn mixed(f: &mut Case) -> (Vec<String>, Vec<String>) {
    f.sync(view(&[
        (1, 10, "a"),
        (2, 20, "b"),
        (3, 30, "c"),
        (4, 40, "d"),
        (5, 50, "e"),
    ]))
    .await;
    f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id IN (1, 3)")
        .await;
    f.app("UPDATE T SET note = 'n' WHERE customer_id = 4").await;
    f.app("DELETE FROM T WHERE customer_id = 5").await;
    f.app("INSERT INTO T VALUES (6, 1, 'app', 'own')").await;
    f.sync(view(&[
        (1, 11, "a"),
        (2, 21, "b"),
        (5, 51, "e"),
        (6, 61, "f"),
    ]))
    .await;
    f.sync(view(&[(1, 11, "a"), (3, 31, "c"), (7, 70, "g")]))
        .await;
    (f.table().await, f.store().await)
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c20_a_full_comparison_gives_the_same_rows() {
    let mut results = Vec::new();
    for how in BOTH {
        let mut f = Case::new(how).await;
        results.push(mixed(&mut f).await);
        f.drop().await;
    }
    assert_eq!(results[0], results[1]);
    assert_eq!(
        results[0].0,
        ["1|11|mine|", "3|31|mine|", "6|1|app|own", "7|70|g|"]
    );
    assert_eq!(
        results[0].1,
        [
            "1||{3}||mine|",
            "3||{3}||mine|",
            "4|dropped|{}|||n",
            "5|deleted|{}|||",
            "6|created|{}|||",
        ]
    );
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c21_a_stopped_column_keeps_values_and_edits() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
        f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 1")
            .await;
        f.apply(tier_stopped(), &[]).await;
        f.sync(orders(&[(1, 11), (2, 21)])).await;
        assert_eq!(f.table().await, ["1|11|mine|", "2|21|b|"]);
        // A write to the stopped column is still an edit.
        f.app("UPDATE T SET risk_tier = 'later' WHERE customer_id = 2")
            .await;
        f.sync(orders(&[])).await;
        assert_eq!(
            f.store().await,
            ["1|dropped|{3}||mine|", "2|dropped|{3}||later|"]
        );
        f.sync(orders(&[(1, 12), (2, 22)])).await;
        assert_eq!(f.table().await, ["1|12|mine|", "2|22|later|"]);
        // Returned again, it refreshes where nobody edited, and the edits win.
        f.apply(scores(), &[]).await;
        f.sync(view(&[(1, 13, "z"), (2, 23, "z")])).await;
        assert_eq!(f.table().await, ["1|13|mine|", "2|23|later|"]);
        assert_eq!(f.store().await, ["1||{3}||mine|", "2||{3}||later|"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c24_an_upsert_edits_what_it_sends() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app(
            "INSERT INTO T VALUES (1, 10, 'a', 'n') ON CONFLICT (customer_id) DO UPDATE SET \
             orders_90d = excluded.orders_90d, risk_tier = excluded.risk_tier, \
             note = excluded.note",
        )
        .await;
        f.sync(view(&[(1, 11, "b")])).await;
        assert_eq!(f.table().await, ["1|10|a|n"]);
        assert_eq!(f.store().await, ["1||{2,3}|10|a|"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c25_a_dropped_row_saves_what_the_view_does_not_return() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
        f.app("UPDATE T SET note = 'n' WHERE customer_id = 1").await;
        f.sync(view(&[(2, 20, "b")])).await;
        assert_eq!(f.store().await, ["1|dropped|{}|||n"]);
        // A stopped column is saved too.
        f.apply(tier_stopped(), &[]).await;
        f.sync(orders(&[])).await;
        assert_eq!(f.table().await, [""; 0]);
        assert_eq!(f.store().await, ["1|dropped|{}|||n", "2|dropped|{}||b|"]);
        f.sync(orders(&[(1, 10), (2, 20)])).await;
        assert_eq!(f.table().await, ["1|10||n", "2|20|b|"]);
        assert_eq!(f.store().await, [""; 0]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c26_an_insert_over_kept_values_starts_clean() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
        f.app("UPDATE T SET risk_tier = 'mine', note = 'n' WHERE customer_id IN (1, 2)")
            .await;
        f.sync(view(&[])).await;
        f.app("INSERT INTO T (customer_id, orders_90d) VALUES (1, 5)")
            .await;
        f.app(
            "INSERT INTO T (customer_id, note) VALUES (2, 'new') ON CONFLICT (customer_id) \
             DO UPDATE SET note = excluded.note",
        )
        .await;
        assert_eq!(f.store().await, ["1|created|{}|||", "2|created|{}|||"]);
        assert_eq!(f.sync(view(&[(1, 11, "b"), (2, 21, "c")])).await, 0);
        assert_eq!(f.table().await, ["1|5||", "2|||new"]);
        f.drop().await;
    }
}

/// A sync whose merge is held inside one of its step 5 statements while an app writes.
/// `event` names the statement, such as `BEFORE UPDATE ON <table>`: its snapshot is taken,
/// no row is written yet. With `locked` the app's write must wait, without it must not.
/// Returns how the merge and the app's write ended.
async fn held(
    f: &mut Case,
    sync: Sync,
    event: &str,
    write: &str,
    locked: bool,
) -> (Result<u64, WriteError>, Result<u64, WriteError>) {
    for sql in [
        "CREATE FUNCTION public.hold() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN PERFORM pg_advisory_xact_lock(42); RETURN NULL; END $$"
            .to_owned(),
        format!(
            "CREATE TRIGGER hold {event} FOR EACH STATEMENT WHEN (current_user = '{}') \
             EXECUTE FUNCTION public.hold()",
            f.org.roles.writer
        ),
    ] {
        run(&mut f.owner, &sql).await;
    }
    let mut holder = f.org.owner().await;
    run(&mut holder, "SELECT pg_advisory_lock(42)").await;
    let write = write.replace(" T ", &format!(" {TABLE} "));
    let api = waiting(&f.org.roles.table_api);
    let Case {
        writer, shape, app, ..
    } = f;
    let merge = try_sync(writer, shape, &sync, locked);
    let other = async {
        let advisory = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' \
             AND NOT granted AND database = \
             (SELECT oid FROM pg_database WHERE datname = current_database())";
        until(&mut holder, advisory).await;
        let release = "SELECT pg_advisory_unlock(42)";
        if locked {
            let (written, ()) = tokio::join!(app.execute(&write), async {
                until(&mut holder, &api).await;
                run(&mut holder, release).await;
            });
            written
        } else {
            let written = tokio::time::timeout(Duration::from_secs(10), app.execute(&write))
                .await
                .expect("nothing holds the app");
            run(&mut holder, release).await;
            written
        }
    };
    tokio::join!(merge, other)
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c27_an_insert_waits_for_the_merge_that_inserts_its_key() {
    let insert = "INSERT INTO T VALUES (2, 99, 'mine', NULL)";
    let upsert = "INSERT INTO T VALUES (2, 99, 'mine', NULL) ON CONFLICT (customer_id) \
                  DO UPDATE SET orders_90d = excluded.orders_90d, risk_tier = excluded.risk_tier";
    for how in BOTH {
        for write in [insert, upsert] {
            let mut f = Case::new(how).await;
            f.sync(view(&[(1, 10, "a")])).await;
            let sync = f.next(view(&[(1, 10, "a"), (2, 20, "b")]));
            let event = format!("BEFORE INSERT ON {TABLE}");
            let (merged, written) = held(&mut f, sync, &event, write, true).await;
            assert_eq!(merged.expect("merged"), 1);
            if write == insert {
                assert_eq!(written.expect_err("the key is there").sqlstate(), "23505");
                assert_eq!(f.table().await, ["1|10|a|", "2|20|b|"]);
            } else {
                assert_eq!(written.expect("an edit"), 1);
                assert_eq!(f.table().await, ["1|10|a|", "2|99|mine|"]);
                assert_eq!(f.store().await, ["2||{2,3}|99|mine|"]);
            }
            f.drop().await;
        }
    }
}

/// A sync that meets an app's open transaction, which wrote before the merge asked for its
/// lock. The app commits once the merge waits for it.
async fn sync_behind_an_open_write(f: &mut Case, view: View, writes: &[&str]) -> u64 {
    f.app.begin().await.expect("begin");
    for sql in writes {
        f.app(sql).await;
    }
    let sync = f.next(view);
    let merge_waits = waiting(&f.org.roles.writer);
    let Case {
        owner,
        writer,
        shape,
        app,
        ..
    } = f;
    let (changed, ()) = tokio::join!(try_sync(writer, shape, &sync, true), async {
        until(owner, &merge_waits).await;
        app.commit().await.expect("commit");
    });
    changed.expect("sync")
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c28_a_key_inserted_and_deleted_before_the_lock_stays_deleted() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        let new = view(&[(1, 10, "a"), (2, 20, "b")]);
        let writes = [
            "INSERT INTO T (customer_id) VALUES (2)",
            "DELETE FROM T WHERE customer_id = 2",
        ];
        assert_eq!(sync_behind_an_open_write(&mut f, new, &writes).await, 0);
        assert_eq!(f.table().await, ["1|10|a|"]);
        assert_eq!(f.store().await, ["2|deleted|{}|||"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c32_a_given_back_column_takes_the_views_values() {
    let mut f = Case::new(Compare::Sent).await;
    f.sync(view(&[(1, 10, "a")])).await;
    f.app("UPDATE T SET orders_90d = 1, risk_tier = 'mine' WHERE customer_id = 1")
        .await;
    f.give_back(GiveBack::Column(3)).await;
    let applied = synced::applied_snapshot(&mut f.writer, TABLE_ID).await;
    assert_eq!(applied.expect("applied"), None);
    // The old values stay until a sync.
    assert_eq!(f.table().await, ["1|1|mine|"]);
    f.sync(view(&[(1, 10, "a")])).await;
    assert_eq!(f.table().await, ["1|1|a|"]);
    assert_eq!(f.store().await, ["1||{2}|1||"]);
    f.give_back(GiveBack::Edits).await;
    f.sync(view(&[(1, 10, "a")])).await;
    assert_eq!(f.table().await, ["1|10|a|"]);
    assert_eq!(f.store().await, [""; 0]);
    f.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c33_given_back_created_rows_follow_the_view() {
    let mut f = Case::new(Compare::Sent).await;
    f.sync(view(&[])).await;
    f.app("INSERT INTO T VALUES (1, 1, 'app', 'one'), (2, 2, 'app', 'two')")
        .await;
    f.sync(view(&[(1, 10, "a")])).await;
    f.give_back(GiveBack::Rows).await;
    assert_eq!(f.store().await, [""; 0]);
    f.sync(view(&[(1, 10, "a")])).await;
    assert_eq!(f.table().await, ["1|10|a|one"]);
    assert_eq!(f.store().await, ["2|dropped|{}|||two"]);
    f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
    assert_eq!(f.table().await, ["1|10|a|one", "2|20|b|two"]);
    f.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c34_given_back_deleted_keys_return() {
    let mut f = Case::new(Compare::Sent).await;
    f.sync(view(&[(1, 10, "a")])).await;
    f.app("DELETE FROM T WHERE customer_id = 1").await;
    // The narrower scopes leave the mark.
    f.give_back(GiveBack::Edits).await;
    f.sync(view(&[(1, 10, "a")])).await;
    assert_eq!(f.table().await, [""; 0]);
    f.give_back(GiveBack::Rows).await;
    f.sync(view(&[(1, 10, "a")])).await;
    assert_eq!(f.table().await, ["1|10|a|"]);
    assert_eq!(f.store().await, [""; 0]);
    f.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_give_back_loses_no_saved_value() {
    let mut f = Case::new(Compare::Full).await;
    f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
    f.app("UPDATE T SET orders_90d = 1, note = 'n' WHERE customer_id = 1")
        .await;
    f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 2")
        .await;
    // Dropped while `risk_tier` is stopped, so its value is saved.
    f.apply(tier_stopped(), &[]).await;
    f.sync(orders(&[])).await;
    assert_eq!(
        f.store().await,
        ["1|dropped|{2}|1|a|n", "2|dropped|{3}||mine|"]
    );
    // The edit of a stopped column becomes its saved value.
    f.give_back(GiveBack::Column(3)).await;
    assert_eq!(
        f.store().await,
        ["1|dropped|{2}|1|a|n", "2|dropped|{}||mine|"]
    );
    // A column that the view returns again keeps the value that was saved for it, not an edit.
    f.apply(scores(), &[]).await;
    f.give_back(GiveBack::Edits).await;
    assert_eq!(
        f.store().await,
        ["1|dropped|{}||a|n", "2|dropped|{}||mine|"]
    );
    f.sync(view(&[(1, 11, "z"), (2, 21, "z")])).await;
    assert_eq!(f.table().await, ["1|11|z|n", "2|21|z|"]);
    assert_eq!(f.store().await, [""; 0]);
    f.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c35_moved_edits_reach_the_new_column() {
    let mut f = Case::new(Compare::Sent).await;
    let all = view(&[(1, 10, "a"), (2, 20, "b"), (3, 30, "c")]);
    f.sync(all.clone()).await;
    f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id IN (1, 2, 3)")
        .await;
    f.app("INSERT INTO T VALUES (9, 1, 'app', NULL)").await;
    f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
    // The column is there before the document moves to it: row 2 has an edit of its own.
    f.provision(&renamed()).await;
    f.app("UPDATE T SET tier = 'newer' WHERE customer_id = 2")
        .await;
    f.apply(renamed(), &[(3, 5)]).await;
    assert_eq!(
        f.store().await,
        [
            "1||{5}||||mine",
            "2||{3,5}||mine||newer",
            "3|dropped|{5}||mine||mine",
            "9|created|{}||||",
        ]
    );
    f.sync(all).await;
    assert_eq!(
        f.table().await,
        [
            "1|10|mine||mine",
            "2|20|mine||newer",
            "3|30|mine||mine",
            "9|1|app||",
        ]
    );
    f.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_moved_edit_reaches_a_column_that_stops_before_the_sync() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 1")
            .await;
        f.apply(renamed(), &[(3, 5)]).await;
        let mut stopped = renamed();
        stopped.columns[4].returned = false;
        f.apply(stopped, &[]).await;
        assert_eq!(f.table().await, ["1|10|mine||"]);
        assert_eq!(f.sync(orders(&[(1, 10)])).await, 1);
        assert_eq!(f.table().await, ["1|10|mine||mine"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c37_an_edit_of_a_created_row_is_not_recorded() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[])).await;
        f.app("INSERT INTO T VALUES (1, 1, 'app', NULL)").await;
        f.app("UPDATE T SET orders_90d = 2 WHERE customer_id = 1")
            .await;
        f.sync(view(&[(1, 10, "a")])).await;
        assert_eq!(f.table().await, ["1|2|app|"]);
        assert_eq!(f.store().await, ["1|created|{}|||"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c38_a_write_to_a_key_that_is_not_kept_stands() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
        let new = view(&[(1, 11, "a"), (2, 20, "b")]);
        let writes = ["UPDATE T SET risk_tier = 'mine' WHERE customer_id = 2"];
        assert_eq!(sync_behind_an_open_write(&mut f, new, &writes).await, 1);
        assert_eq!(f.table().await, ["1|11|a|", "2|20|mine|"]);
        assert_eq!(f.store().await, ["2||{3}||mine|"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_c42_an_empty_view_deletes_every_row_without_a_mark() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        let all = view(&[(1, 10, "a"), (2, 20, "b"), (3, 30, "c")]);
        f.sync(all.clone()).await;
        f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 2")
            .await;
        f.app("UPDATE T SET note = 'n' WHERE customer_id = 3").await;
        f.app("INSERT INTO T (customer_id) VALUES (9)").await;
        assert_eq!(f.sync(view(&[])).await, 3);
        assert_eq!(f.table().await, ["9|||"]);
        assert_eq!(
            f.store().await,
            [
                "2|dropped|{3}||mine|",
                "3|dropped|{}|||n",
                "9|created|{}|||"
            ]
        );
        assert_eq!(f.sync(all).await, 3);
        assert_eq!(
            f.table().await,
            ["1|10|a|", "2|20|mine|", "3|30|c|n", "9|||"]
        );
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_keeps_a_column_that_the_task_document_does_not_know() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
        // An apply added the columns and stopped, or has not changed the document yet. The
        // task's document, `f.shape`, knows neither.
        let mut wider = scores();
        wider.columns.extend([
            column(5, "rank", LogicalType::Integer, Owner::Pipeline),
            column(6, "extra", LogicalType::Text, Owner::Own),
        ]);
        f.provision(&wider).await;
        f.app("UPDATE T SET rank = 7 WHERE customer_id = 1").await;
        f.app("UPDATE T SET extra = 'e' WHERE customer_id = 2")
            .await;
        f.sync(view(&[])).await;
        assert_eq!(
            f.store().await,
            ["1|dropped|{5}||||7|", "2|dropped|{}|||||e"]
        );
        f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
        assert_eq!(f.table().await, ["1|10|a||7|", "2|20|b|||e"]);
        assert_eq!(f.store().await, ["1||{5}||||7|"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_counts_what_the_store_holds_and_what_can_move() {
    let mut f = Case::new(Compare::Full).await;
    f.sync(view(&[(1, 10, "a"), (2, 20, "b"), (3, 30, "c")]))
        .await;
    assert_eq!(
        synced::counts(&mut f.owner, TABLE_ID)
            .await
            .expect("counts"),
        StoreCounts::default()
    );
    f.app("UPDATE T SET orders_90d = 1 WHERE customer_id IN (1, 2)")
        .await;
    f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 2")
        .await;
    f.app("DELETE FROM T WHERE customer_id = 3").await;
    f.app("INSERT INTO T (customer_id) VALUES (4), (5)").await;
    f.sync(view(&[])).await;
    assert_eq!(
        synced::counts(&mut f.owner, TABLE_ID)
            .await
            .expect("counts"),
        StoreCounts {
            edits: BTreeMap::from([(2, 2), (3, 1)]),
            created: 2,
            deleted: 1,
            saved: 2,
        }
    );
    f.provision(&renamed()).await;
    let movable = |owner| synced::edits_to_move(owner, &f.shape, 3, 5);
    assert!(movable(&mut f.owner).await.expect("to move"));
    f.apply(renamed(), &[(3, 5)]).await;
    let moved = synced::edits_to_move(&mut f.owner, &f.shape, 3, 5).await;
    assert!(!moved.expect("moved"));
    f.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_records_a_write_of_a_session_that_set_a_stair_setting_once() {
    let mut f = Case::new(Compare::Sent).await;
    f.sync(view(&[(1, 10, "a")])).await;
    for sql in [
        "SET stair.sync = 'on'",
        "SET stair.principal = 'service:sync'",
        "SET stair.superadmin = 'true'",
    ] {
        run(&mut f.app, sql).await;
    }
    f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 1")
        .await;
    f.sync(view(&[(1, 11, "b")])).await;
    assert_eq!(f.table().await, ["1|11|mine|"]);
    assert_eq!(f.store().await, ["1||{3}||mine|"]);
    f.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_asks_for_the_lock_only_when_a_row_would_change() {
    for how in BOTH {
        let mut f = Case::new(how).await;
        f.sync(view(&[(1, 10, "a")])).await;
        // An app's open write holds the table against the merge's lock.
        f.app.begin().await.expect("begin");
        f.app("INSERT INTO T (customer_id) VALUES (2)").await;
        assert_eq!(f.sync(view(&[(1, 10, "a")])).await, 0);
        let changed = f.next(view(&[(1, 11, "a")]));
        let refused = try_sync(&mut f.writer, &f.shape, &changed, true)
            .await
            .expect_err("held");
        assert!(refused.is_lock_not_available(), "{refused:?}");
        f.app.commit().await.expect("commit");
        assert_eq!(f.table().await, ["1|10|a|", "2|||"]);
        f.drop().await;
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_stages_rows_and_gone_keys_in_any_order() {
    let mut f = Case::new(Compare::Sent).await;
    f.sync(view(&[(1, 10, "a"), (2, 20, "b")])).await;
    f.writer.begin().await.expect("begin");
    let mut stage = Stage::open(&mut f.writer, &f.shape).await.expect("stage");
    let row = |id: i64| vec![int(id), int(id), text("z")];
    let many: Vec<_> = (10..2_000).map(row).collect();
    stage.rows(&many).await.expect("rows");
    stage
        .gone(&[vec![int(1)], vec![int(2)]])
        .await
        .expect("gone");
    stage.rows(&[row(2)]).await.expect("more rows");
    // Key 2 is in both lists: it changed, and did not go.
    assert_eq!(
        stage.close().await.expect("close"),
        Staged {
            rows: 1_991,
            gone: 1
        }
    );
    let changed = synced::merge(&mut f.writer, &f.shape, Compare::Sent, 2).await;
    assert_eq!(changed.expect("merge"), 1_992);
    f.writer.commit().await.expect("commit");
    let table = f.table().await;
    assert_eq!((table.len(), table[0].as_str()), (1_991, "2|2|z|"));
    f.drop().await;
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_order_of_an_edit() {
    let edit = "UPDATE T SET risk_tier = 'mine' WHERE customer_id = 1";
    for how in BOTH {
        for locked in [true, false] {
            let mut f = Case::new(how).await;
            f.sync(view(&[(1, 10, "a")])).await;
            let sync = f.next(view(&[(1, 10, "b")]));
            let event = format!("BEFORE UPDATE ON {TABLE}");
            let (merged, written) = held(&mut f, sync, &event, edit, locked).await;
            assert_eq!((merged.expect("merged"), written.expect("written")), (1, 1));
            assert_eq!(f.store().await, ["1||{3}||mine|"]);
            let right = f.table().await == ["1|10|mine|"];
            assert_eq!(right, locked, "without the lock the view's value wins");
            f.drop().await;
        }
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_order_of_an_insert() {
    let upsert = "INSERT INTO T VALUES (2, 99, 'mine', NULL) ON CONFLICT (customer_id) \
                  DO UPDATE SET orders_90d = excluded.orders_90d, risk_tier = excluded.risk_tier";
    for how in BOTH {
        for locked in [true, false] {
            let mut f = Case::new(how).await;
            f.sync(view(&[(1, 10, "a")])).await;
            let sync = f.next(view(&[(1, 10, "a"), (2, 20, "b")]));
            let event = format!("BEFORE INSERT ON {TABLE}");
            let (merged, written) = held(&mut f, sync, &event, upsert, locked).await;
            assert_eq!(written.expect("written"), 1);
            if locked {
                assert_eq!(merged.expect("merged"), 1);
                assert_eq!(f.table().await, ["1|10|a|", "2|99|mine|"]);
            } else {
                // The app's row is there when the merge inserts its own.
                assert_eq!(merged.expect_err("merge fails").sqlstate(), "23505");
            }
            f.drop().await;
        }
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_order_of_a_delete() {
    let delete = "DELETE FROM T WHERE customer_id = 1";
    for how in BOTH {
        for locked in [true, false] {
            let mut f = Case::new(how).await;
            f.sync(view(&[(1, 10, "a")])).await;
            f.app("UPDATE T SET note = 'n' WHERE customer_id = 1").await;
            let sync = f.next(view(&[]));
            // The statement that saves what the view cannot give back.
            let event = format!("BEFORE INSERT ON {STORE}");
            let (merged, written) = held(&mut f, sync, &event, delete, locked).await;
            assert_eq!(merged.expect("merged"), u64::from(locked));
            // With the lock the app comes after the merge and finds no row. Without, it deletes
            // the row, and the merge then forgets that it did: the key would return.
            assert_eq!(written.expect("written"), u64::from(!locked));
            assert_eq!(f.table().await, [""; 0]);
            assert_eq!(f.store().await, ["1|dropped|{}|||n"]);
            f.drop().await;
        }
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_values_keep_their_bits_through_a_drop_and_a_return() {
    use LogicalType as T;
    let shape = shape_of(vec![
        column(1, "k", T::Integer, Owner::Key),
        column(2, "d", T::DoublePrecision, Owner::Pipeline),
        column(3, "at", T::Timestamp, Owner::Pipeline),
        column(4, "atz", T::Timestamptz, Owner::Pipeline),
        column(5, "doc", T::Jsonb, Owner::Pipeline),
        column(6, "flag", T::Boolean, Owner::Pipeline),
        column(7, "big", T::BigInt, Owner::Pipeline),
        column(8, "t", T::Text, Owner::Pipeline),
        column(9, "v", T::Varchar, Owner::Pipeline),
        column(10, "b", T::Bytea, Owner::Pipeline),
        column(11, "own_doc", T::Jsonb, Owner::Own),
        column(12, "own_d", T::DoublePrecision, Owner::Own),
    ]);
    let doc = "{\"b\": 1.50, \"a\": \"x\\n\\\"y\"}";
    let at = [i64::MIN, i64::MAX, 1, -1];
    let rows: Vec<Vec<SyncValue>> = [f64::NAN, -0.0, 5e-324, f64::INFINITY]
        .into_iter()
        .zip(at)
        .zip(0..)
        .map(|((d, at), k)| {
            vec![
                SyncValue::Integer(k),
                SyncValue::Double(d),
                SyncValue::Timestamp(at),
                SyncValue::Timestamptz(at),
                SyncValue::Json(doc.to_owned()),
                SyncValue::Bool(k % 2 == 0),
                int(i64::from(k) - 1),
                text("line\nbreak\té"),
                text("v"),
                SyncValue::Bytes(vec![0, 255, 92]),
            ]
        })
        .collect();
    let exact = format!(
        "SELECT k, encode(float8send(d), 'hex'), at::text, atz AT TIME ZONE 'UTC', doc::text, \
         flag::text, big, t, v, encode(b, 'hex'), own_doc::text, \
         encode(float8send(own_d), 'hex') FROM {TABLE} ORDER BY k"
    );
    for how in BOTH {
        let mut f = Case::of(how, shape.clone()).await;
        let sync = |rows: &[Vec<SyncValue>], snapshot| Sync {
            how: Compare::Full,
            rows: rows.to_vec(),
            gone: Vec::new(),
            snapshot,
        };
        let first = sync(&rows, 1);
        assert_eq!(
            try_sync(&mut f.writer, &f.shape, &first, true)
                .await
                .expect("sync"),
            4
        );
        let found = lines(&mut f.owner, &exact).await;
        let bytes = "line\nbreak\té|v|00ff5c";
        let doc_text = "{\"a\": \"x\\n\\\"y\", \"b\": 1.50}";
        for (k, (bits, time)) in [
            ("7ff8000000000000", "-infinity"),
            ("8000000000000000", "infinity"),
            ("0000000000000001", "1970-01-01 00:00:00.000001"),
            ("7ff0000000000000", "1969-12-31 23:59:59.999999"),
        ]
        .into_iter()
        .enumerate()
        {
            let (flag, big) = (k % 2 == 0, k as i64 - 1);
            let expected = format!("{k}|{bits}|{time}|{time}|{doc_text}|{flag}|{big}|{bytes}||");
            assert_eq!(found[k], expected);
        }
        // Edits of the doubles that are easy to lose, and own values.
        for (value, k) in [("NaN", 3), ("-0", 0), ("5e-324", 1)] {
            run(
                &mut f.app,
                &format!("UPDATE {TABLE} SET d = '{value}' WHERE k = {k}"),
            )
            .await;
        }
        run(
            &mut f.app,
            &format!(
                "UPDATE {TABLE} SET own_doc = '{{\"z\": 0.10, \"big\": 1e400}}', \
                 own_d = CASE k WHEN 0 THEN 'NaN'::float8 WHEN 1 THEN '-0' WHEN 2 THEN '5e-324' \
                 ELSE '-Infinity' END"
            ),
        )
        .await;
        let before = lines(&mut f.owner, &exact).await;
        let empty = sync(&[], 2);
        assert_eq!(
            try_sync(&mut f.writer, &f.shape, &empty, true)
                .await
                .expect("drop"),
            4
        );
        let back = Sync {
            how,
            ..sync(&rows, 3)
        };
        assert_eq!(
            try_sync(&mut f.writer, &f.shape, &back, true)
                .await
                .expect("return"),
            4
        );
        assert_eq!(lines(&mut f.owner, &exact).await, before);
        // A sync of the same rows finds nothing to write, also where a value is `NaN`.
        let again = Sync {
            how,
            ..sync(&rows, 4)
        };
        let changed = try_sync(&mut f.writer, &f.shape, &again, true).await;
        assert_eq!(changed.expect("again"), 0);
        f.drop().await;
    }
}

// ---- The merge, against a model -----------------------------------------------------------

/// A small generator with a fixed sequence for each seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((x ^ (x >> 31)) % bound as u64) as usize
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
}

/// The values of the model are an index into the values of their column's type, so that a
/// value is compared as Postgres prints it.
const VALUES: usize = 5;
const TEXTS: [&str; VALUES] = ["", "a", "b\nc", "é\"'", "\\x"];
const DOUBLES: [(f64, &str); VALUES] = [
    (0.5, "0.5"),
    (f64::NAN, "NaN"),
    (-0.0, "-0"),
    (f64::INFINITY, "Infinity"),
    (5e-324, "5e-324"),
];
const TYPES: [LogicalType; 3] = [
    LogicalType::BigInt,
    LogicalType::Text,
    LogicalType::DoublePrecision,
];

fn printed(ty: LogicalType, value: Option<usize>) -> String {
    match (value, ty) {
        (None, _) => "∅".to_owned(),
        (Some(at), LogicalType::Text) => TEXTS[at].to_owned(),
        (Some(at), LogicalType::DoublePrecision) => DOUBLES[at].1.to_owned(),
        (Some(at), _) => at.to_string(),
    }
}

fn sent(ty: LogicalType, value: Option<usize>) -> SyncValue {
    match (value, ty) {
        (None, _) => SyncValue::Null,
        (Some(at), LogicalType::Text) => text(TEXTS[at]),
        (Some(at), LogicalType::DoublePrecision) => SyncValue::Double(DOUBLES[at].0),
        (Some(at), _) => int(at as i64),
    }
}

fn literal(ty: LogicalType, value: Option<usize>) -> String {
    match value {
        None => "NULL".to_owned(),
        Some(_) => format!("'{}'", printed(ty, value).replace('\'', "''")),
    }
}

/// A key of the model: `a` and `b`.
type Key = (i64, &'static str);
/// The values of the non-null cells, by column id.
type Cells = BTreeMap<u32, usize>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mark {
    Created,
    Deleted,
    Dropped,
}

#[derive(Debug, Clone, Default)]
struct Entry {
    mark: Option<Mark>,
    edited: BTreeSet<u32>,
    cells: Cells,
}

#[derive(Debug, Clone, Copy)]
struct Col {
    id: u32,
    ty: LogicalType,
    owner: Owner,
}

/// What a document says of the columns outside the key: each that it knows, and whether the
/// view returns it.
type Document = BTreeMap<u32, bool>;
type ModelView = BTreeMap<Key, Cells>;

/// ST1 to ST5, ST10 and ST11 over one table.
struct Model {
    /// The columns of the table outside the key, which is `a bigint` 1 and `b text` 2.
    columns: Vec<Col>,
    /// The document that syncs run.
    document: Document,
    /// An apply that stopped before it changed the document.
    pending: Option<(Document, Vec<(u32, u32)>)>,
    table: BTreeMap<Key, Cells>,
    store: BTreeMap<Key, Entry>,
    applied: Option<ModelView>,
}

fn name(id: u32) -> String {
    match id {
        1 => "a".to_owned(),
        2 => "b".to_owned(),
        _ => format!("c_{id}"),
    }
}

impl Model {
    fn shape(&self, table_id: [u8; 16], document: &Document) -> SyncShape {
        let mut columns = vec![
            column(1, "a", LogicalType::BigInt, Owner::Key),
            column(2, "b", LogicalType::Text, Owner::Key),
        ];
        for col in &self.columns {
            if let Some(&returned) = document.get(&col.id) {
                let mut column = column(col.id, &name(col.id), col.ty, col.owner);
                column.returned = returned;
                columns.push(column);
            }
        }
        let relation = PgRelation {
            schema: PgSchema::public(),
            table: ObjectName::new(format!("t_{}", hex(table_id))),
        };
        SyncShape {
            table_id,
            relation,
            columns,
        }
    }

    /// The document of the org database, with every column that the table has: what the
    /// admin action uses, and what an apply starts from.
    fn whole_document(&self) -> Document {
        self.columns
            .iter()
            .map(|col| (col.id, self.document.get(&col.id).copied().unwrap_or(false)))
            .collect()
    }

    fn pipeline(&self) -> impl Iterator<Item = &Col> {
        self.columns
            .iter()
            .filter(|col| col.owner == Owner::Pipeline)
    }

    fn insert(&mut self, key: Key, cells: Cells) {
        self.table.insert(key, cells);
        let mark = Some(Mark::Created);
        self.store.insert(
            key,
            Entry {
                mark,
                ..Entry::default()
            },
        );
    }

    fn update(&mut self, key: Key, writes: &[(u32, Option<usize>)]) -> bool {
        let pipeline: BTreeSet<u32> = self.pipeline().map(|col| col.id).collect();
        let Some(row) = self.table.get_mut(&key) else {
            return false;
        };
        for &(id, value) in writes {
            set(row, id, value);
            if !pipeline.contains(&id) {
                continue;
            }
            let entry = self.store.entry(key).or_default();
            if entry.mark.is_none() {
                entry.edited.insert(id);
                set(&mut entry.cells, id, value);
            }
        }
        true
    }

    fn delete(&mut self, key: Key) -> bool {
        if self.table.remove(&key).is_none() {
            return false;
        }
        let mark = Some(Mark::Deleted);
        self.store.insert(
            key,
            Entry {
                mark,
                ..Entry::default()
            },
        );
        true
    }

    /// ST4 for every key, by the document that syncs run.
    fn merge(&mut self, view: &ModelView) {
        let returned: BTreeSet<u32> = self
            .document
            .iter()
            .filter(|(_, returned)| **returned)
            .map(|(id, _)| *id)
            .collect();
        let kept: Vec<u32> = self
            .columns
            .iter()
            .map(|col| col.id)
            .filter(|id| !returned.contains(id))
            .collect();
        let keys: BTreeSet<Key> = self.table.keys().chain(view.keys()).copied().collect();
        for key in keys {
            let mut entry = self.store.remove(&key).unwrap_or_default();
            if !matches!(entry.mark, Some(Mark::Created | Mark::Deleted)) {
                let row = self.table.remove(&key);
                if let Some(values) = view.get(&key) {
                    let back = row.is_none();
                    let mut row = row.unwrap_or_default();
                    for &id in &returned {
                        let value = if entry.edited.contains(&id) {
                            entry.cells.get(&id)
                        } else {
                            values.get(&id)
                        };
                        set(&mut row, id, value.copied());
                    }
                    for &id in &kept {
                        if entry.edited.contains(&id) || back {
                            set(&mut row, id, entry.cells.get(&id).copied());
                        }
                    }
                    if entry.mark == Some(Mark::Dropped) {
                        entry.mark = None;
                        entry.cells.retain(|id, _| entry.edited.contains(id));
                    }
                    self.table.insert(key, row);
                } else if let Some(row) = row {
                    let held = kept.iter().any(|id| row.contains_key(id));
                    if !entry.edited.is_empty() || held {
                        entry.mark = Some(Mark::Dropped);
                        for &id in &kept {
                            if !entry.edited.contains(&id) {
                                set(&mut entry.cells, id, row.get(&id).copied());
                            }
                        }
                    }
                }
            }
            if entry.mark.is_some() || !entry.edited.is_empty() {
                self.store.insert(key, entry);
            }
        }
    }

    fn give_back(&mut self, scope: GiveBack) {
        let document = self.whole_document();
        let given: Vec<u32> = self
            .pipeline()
            .map(|col| col.id)
            .filter(|id| !matches!(scope, GiveBack::Column(only) if only != *id))
            .collect();
        for entry in self.store.values_mut() {
            for &id in &given {
                let dropped = entry.mark == Some(Mark::Dropped);
                let saved = !entry.edited.contains(&id) || !document[&id];
                if !(dropped && saved) {
                    entry.cells.remove(&id);
                }
                entry.edited.remove(&id);
            }
        }
        let rows = scope == GiveBack::Rows;
        self.store.retain(|_, entry| match entry.mark {
            Some(Mark::Created | Mark::Deleted) => !rows,
            Some(Mark::Dropped) => !entry.edited.is_empty() || !entry.cells.is_empty(),
            None => !entry.edited.is_empty(),
        });
        self.applied = None;
    }

    fn change_document(&mut self, document: Document, moves: &[(u32, u32)]) {
        for &(from, to) in moves {
            for entry in self.store.values_mut() {
                if entry.edited.contains(&from) && !entry.edited.contains(&to) {
                    let value = entry.cells.get(&from).copied();
                    set(&mut entry.cells, to, value);
                    if entry.mark != Some(Mark::Dropped) {
                        entry.cells.remove(&from);
                    }
                    entry.edited.remove(&from);
                    entry.edited.insert(to);
                }
            }
        }
        self.document = document;
        self.pending = None;
        self.applied = None;
    }

    /// The table and the store as [`Model::found`] prints them.
    fn expected(&self) -> (Vec<String>, Vec<String>) {
        let cells = |cells: &Cells| {
            self.columns
                .iter()
                .map(|col| format!("|{}", printed(col.ty, cells.get(&col.id).copied())))
                .collect::<String>()
        };
        let table = self
            .table
            .iter()
            .map(|((a, b), row)| format!("{a}|{b}{}", cells(row)))
            .collect();
        let store = self
            .store
            .iter()
            .map(|((a, b), entry)| {
                let mark = match entry.mark {
                    Some(Mark::Created) => "created",
                    Some(Mark::Deleted) => "deleted",
                    Some(Mark::Dropped) => "dropped",
                    None => "-",
                };
                let edited: Vec<String> = entry.edited.iter().map(u32::to_string).collect();
                let values = cells(&entry.cells);
                format!("{a}|{b}|{mark}|{}{values}", edited.join(","))
            })
            .collect();
        (table, store)
    }

    async fn found(&self, owner: &mut PgSession, shape: &SyncShape) -> (Vec<String>, Vec<String>) {
        let relation = format!("public.{}", shape.relation.table.as_str());
        let store = format!("stair_sync.\"t_{}\"", hex(shape.table_id));
        let cells = |prefix: fn(u32) -> String| {
            self.columns
                .iter()
                .map(|col| format!(", coalesce({}::text, '∅')", prefix(col.id)))
                .collect::<String>()
        };
        let table = format!(
            "SELECT a, b{} FROM {relation} ORDER BY a, b COLLATE \"C\"",
            cells(name)
        );
        let store = format!(
            "SELECT k1, k2, coalesce(mark, '-'), (SELECT coalesce(string_agg(x::text, ',' \
             ORDER BY x), '') FROM unnest(edited) AS x){} FROM {store} \
             ORDER BY k1, k2 COLLATE \"C\"",
            cells(|id| format!("c{id}"))
        );
        (lines(owner, &table).await, lines(owner, &store).await)
    }
}

fn set(cells: &mut Cells, id: u32, value: Option<usize>) {
    match value {
        Some(value) => {
            cells.insert(id, value);
        }
        None => {
            cells.remove(&id);
        }
    }
}

fn hex(table: [u8; 16]) -> String {
    format!("{:032x}", u128::from_be_bytes(table))
}

fn random_key(rng: &mut Rng) -> Key {
    (rng.below(5) as i64, ["x", "y"][rng.below(2)])
}

fn random_value(rng: &mut Rng) -> Option<usize> {
    let at = rng.below(VALUES + 1);
    (at < VALUES).then_some(at)
}

/// How often each kind of step ran, over all seeds.
#[derive(Debug, Default)]
struct Ran {
    writes: usize,
    sent: usize,
    full: usize,
    behind: usize,
    given: usize,
    applies: usize,
    stopped: usize,
    moved: usize,
}

struct Run {
    model: Model,
    rng: Rng,
    table_id: [u8; 16],
    snapshot: i64,
}

impl Run {
    /// Some columns of the table, each with a value.
    fn writes(&mut self) -> Vec<(u32, Option<usize>)> {
        let mut writes: Vec<_> = self
            .model
            .columns
            .iter()
            .filter_map(|col| self.rng.chance(40).then_some(col.id))
            .map(|id| (id, None))
            .collect();
        if writes.is_empty() {
            let at = self.rng.below(self.model.columns.len());
            writes.push((self.model.columns[at].id, None));
        }
        for write in &mut writes {
            write.1 = random_value(&mut self.rng);
        }
        writes
    }

    fn type_of(&self, id: u32) -> LogicalType {
        let col = self.model.columns.iter().find(|col| col.id == id);
        col.expect("column").ty
    }

    /// One statement of an app, on the database and on the model.
    async fn app_writes(&mut self, app: &mut PgSession) {
        let key = random_key(&mut self.rng);
        let kind = self.rng.below(5);
        let writes = self.writes();
        let relation = format!("public.t_{}", hex(self.table_id));
        let which = format!("a = {} AND b = '{}'", key.0, key.1);
        let names: String = writes
            .iter()
            .map(|(id, _)| format!(", {}", name(*id)))
            .collect();
        let values: String = writes
            .iter()
            .map(|(id, value)| format!(", {}", literal(self.type_of(*id), *value)))
            .collect();
        let insert = format!(
            "INSERT INTO {relation} (a, b{names}) VALUES ({}, '{}'{values})",
            key.0, key.1
        );
        let cells = || {
            writes
                .iter()
                .filter_map(|(id, value)| Some((*id, (*value)?)))
                .collect::<Cells>()
        };
        let exists = self.model.table.contains_key(&key);
        let (sql, changes) = match kind {
            0 if exists => return,
            0 => {
                self.model.insert(key, cells());
                (insert, true)
            }
            1 => {
                let sets: Vec<String> = writes
                    .iter()
                    .map(|(id, value)| {
                        format!("{} = {}", name(*id), literal(self.type_of(*id), *value))
                    })
                    .collect();
                let sql = format!("UPDATE {relation} SET {} WHERE {which}", sets.join(", "));
                (sql, self.model.update(key, &writes))
            }
            2 => {
                let sets: Vec<String> = writes
                    .iter()
                    .map(|(id, _)| format!("{0} = excluded.{0}", name(*id)))
                    .collect();
                let sql = format!(
                    "{insert} ON CONFLICT (a, b) DO UPDATE SET {}",
                    sets.join(", ")
                );
                if !self.model.update(key, &writes) {
                    self.model.insert(key, cells());
                }
                (sql, true)
            }
            3 => {
                let sql = format!("DELETE FROM {relation} WHERE {which}");
                (sql, self.model.delete(key))
            }
            _ => {
                let to = random_key(&mut self.rng);
                if to == key || self.model.table.contains_key(&to) {
                    return;
                }
                let sql = format!(
                    "UPDATE {relation} SET a = {}, b = '{}' WHERE {which}",
                    to.0, to.1
                );
                let row = self.model.table.get(&key).cloned();
                let changes = self.model.delete(key);
                if let Some(row) = row {
                    self.model.insert(to, row);
                }
                (sql, changes)
            }
        };
        let changed = app
            .execute(&sql)
            .await
            .unwrap_or_else(|err| panic!("{sql}: {}", err.sqlstate()));
        assert_eq!(changed, u64::from(changes), "{sql}");
    }

    /// The next view: the applied one with some keys changed, dropped or added, and now and
    /// then an empty one.
    fn next_view(&mut self) -> ModelView {
        if self.rng.chance(8) {
            return ModelView::new();
        }
        let returned: Vec<u32> = self
            .model
            .document
            .iter()
            .filter(|(_, returned)| **returned)
            .map(|(id, _)| *id)
            .collect();
        let mut view = self.model.applied.clone().unwrap_or_default();
        for _ in 0..1 + self.rng.below(6) {
            let key = random_key(&mut self.rng);
            if self.rng.chance(30) {
                view.remove(&key);
                continue;
            }
            let mut cells = view.get(&key).cloned().unwrap_or_default();
            for &id in &returned {
                set(&mut cells, id, random_value(&mut self.rng));
            }
            view.insert(key, cells);
        }
        for cells in view.values_mut() {
            cells.retain(|id, _| returned.contains(id));
        }
        view
    }

    async fn syncs(&mut self, writer: &mut PgSession, ran: &mut Ran) {
        let view = self.next_view();
        let shape = self.model.shape(self.table_id, &self.model.document);
        let applied = self.model.applied.as_ref().filter(|_| self.rng.chance(60));
        let how = match applied {
            Some(_) => Compare::Sent,
            None => Compare::Full,
        };
        let row = |key: &Key| vec![int(key.0), text(key.1)];
        let rows = view
            .iter()
            .filter(|(key, cells)| applied.and_then(|old| old.get(key)) != Some(cells))
            .map(|(key, cells)| {
                let mut values = row(key);
                for column in shape.columns.iter().skip(2).filter(|c| c.returned) {
                    values.push(sent(column.ty, cells.get(&column.id).copied()));
                }
                values
            })
            .collect();
        let gone = applied
            .into_iter()
            .flat_map(ModelView::keys)
            .filter(|key| !view.contains_key(key))
            .map(row)
            .collect();
        self.snapshot += 1;
        let sync = Sync {
            how,
            rows,
            gone,
            snapshot: self.snapshot,
        };
        try_sync(writer, &shape, &sync, true)
            .await
            .unwrap_or_else(|err| panic!("sync: {err} {}", err.sqlstate()));
        match how {
            Compare::Sent => ran.sent += 1,
            Compare::Full => ran.full += 1,
        }
        ran.behind += usize::from(self.model.pending.is_some());
        self.model.merge(&view);
        self.model.applied = Some(view);
    }

    async fn admin(&mut self, owner: &mut PgSession) {
        let scope = match self.rng.below(3) {
            0 => {
                let pipeline: Vec<u32> = self.model.pipeline().map(|col| col.id).collect();
                GiveBack::Column(pipeline[self.rng.below(pipeline.len())])
            }
            1 => GiveBack::Edits,
            _ => GiveBack::Rows,
        };
        let shape = self
            .model
            .shape(self.table_id, &self.model.whole_document());
        give_back(owner, &shape, &scope).await;
        self.model.give_back(scope);
    }

    /// An apply: a new document, which may add a column, stop or return others and move edits.
    /// It may stop before it changes the document.
    async fn apply(&mut self, owner: &mut PgSession, roles: &OrgRoles, ran: &mut Ran) {
        let before = self
            .model
            .shape(self.table_id, &self.model.whole_document());
        let next = self.model.columns.iter().map(|col| col.id).max();
        let next = next.map_or(3, |id| id + 1);
        if self.model.columns.len() < 9 && self.rng.chance(30) {
            let owner = [Owner::Pipeline, Owner::Pipeline, Owner::Own][self.rng.below(3)];
            let ty = TYPES[self.rng.below(TYPES.len())];
            self.model.columns.push(Col {
                id: next,
                ty,
                owner,
            });
        }
        let mut document = self.model.whole_document();
        for col in &self.model.columns {
            if col.owner == Owner::Pipeline {
                let returned = self.rng.chance(if col.id == next { 80 } else { 70 });
                if col.id == next || self.rng.chance(35) {
                    document.insert(col.id, returned);
                }
            }
        }
        let mut moves = Vec::new();
        let pipeline: Vec<Col> = self.model.pipeline().copied().collect();
        for from in &pipeline {
            let to = pipeline.iter().find(|to| {
                to.ty == from.ty && document[&to.id] && !moves.iter().any(|&(_, t)| t == to.id)
            });
            if let Some(to) = to
                && !document[&from.id]
                && self.rng.chance(30)
            {
                moves.push((from.id, to.id));
            }
        }
        let after = self.model.shape(self.table_id, &document);
        add_columns(owner, roles, &before, &after)
            .await
            .expect("provision");
        // A new column is null everywhere in the model, as in the database.
        self.model.pending = Some((document, moves));
        if self.rng.chance(35) {
            ran.stopped += 1;
        } else {
            self.finish_apply(owner, ran).await;
        }
    }

    async fn finish_apply(&mut self, owner: &mut PgSession, ran: &mut Ran) {
        let Some((document, moves)) = self.model.pending.take() else {
            return;
        };
        let shape = self.model.shape(self.table_id, &document);
        change_document(owner, &shape, &moves)
            .await
            .expect("document");
        ran.applies += 1;
        ran.moved += moves.len();
        self.model.change_document(document, &moves);
    }
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_random_histories_agree_with_the_model() {
    const SEEDS: u64 = 40;
    const STEPS: usize = 90;
    let org = Org::new().await;
    let mut owner = org.owner().await;
    let mut writer = org.writer().await;
    let mut app = org.app().await;
    let mut ran = Ran::default();
    for seed in 0..SEEDS {
        // Shown with any failure below.
        println!("seed {seed}");
        let columns = vec![
            Col {
                id: 3,
                ty: LogicalType::BigInt,
                owner: Owner::Pipeline,
            },
            Col {
                id: 4,
                ty: LogicalType::Text,
                owner: Owner::Pipeline,
            },
            Col {
                id: 5,
                ty: LogicalType::DoublePrecision,
                owner: Owner::Pipeline,
            },
            Col {
                id: 6,
                ty: LogicalType::Text,
                owner: Owner::Own,
            },
        ];
        let document = BTreeMap::from([(3, true), (4, true), (5, true), (6, false)]);
        let model = Model {
            columns,
            document,
            pending: None,
            table: BTreeMap::new(),
            store: BTreeMap::new(),
            applied: None,
        };
        let mut run = Run {
            model,
            rng: Rng(seed),
            table_id: u128::from(seed + 1).to_be_bytes(),
            snapshot: 0,
        };
        let shape = run.model.shape(run.table_id, &run.model.document);
        org.synced(&mut owner, &shape).await;
        synced::go_live(&mut owner, &shape).await.expect("live");
        for step in 0..STEPS {
            match run.rng.below(100) {
                0..48 => {
                    ran.writes += 1;
                    run.app_writes(&mut app).await;
                }
                48..80 => run.syncs(&mut writer, &mut ran).await,
                80..86 => {
                    ran.given += 1;
                    run.admin(&mut owner).await;
                }
                86..94 => run.apply(&mut owner, &org.roles, &mut ran).await,
                _ => run.finish_apply(&mut owner, &mut ran).await,
            }
            let shape = run.model.shape(run.table_id, &run.model.whole_document());
            let found = run.model.found(&mut owner, &shape).await;
            assert_eq!(found, run.model.expected(), "seed {seed}, step {step}");
        }
    }
    println!("{ran:?}");
    org.drop().await;
}

// ---- The merge, with writers beside it and with a lost connection -------------------------

/// What one writer of [`synced_merge_writers_lose_no_write_while_columns_are_added`] last did
/// with one of its keys: `None` for a key that it never wrote.
#[derive(Debug, Clone, Default)]
struct Written {
    /// `Some(true)` for a `created` row, `Some(false)` for a `deleted` key.
    created: Option<bool>,
    /// The values that the app wrote, by column name.
    values: BTreeMap<&'static str, String>,
}

/// The pipeline columns and the own columns, in the two halves that the applies add.
const PIPELINE: [&str; 3] = ["risk_tier", "score", "grade"];
const OWN: [&str; 3] = ["note", "memo", "tag"];

fn writers_shape(added: usize) -> SyncShape {
    let mut shape = scores();
    let extra = [("score", "memo"), ("grade", "tag")];
    for (at, (pipeline, own)) in extra.into_iter().take(added).enumerate() {
        let id = 5 + 2 * at as u32;
        shape.columns.extend([
            column(id, pipeline, LogicalType::Text, Owner::Pipeline),
            column(id + 1, own, LogicalType::Text, Owner::Own),
        ]);
    }
    shape
}

async fn write_keys(
    mut app: PgSession,
    keys: std::ops::Range<i64>,
    added: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
) -> (BTreeMap<i64, Written>, u64) {
    let mut rng = Rng(keys.start as u64);
    let mut written: BTreeMap<i64, Written> =
        keys.clone().map(|key| (key, Written::default())).collect();
    let mut writes = 0;
    while !stop.load(Ordering::Relaxed) {
        let key = keys.start + rng.below((keys.end - keys.start) as usize) as i64;
        let columns = 1 + added.load(Ordering::SeqCst);
        let names = [PIPELINE[rng.below(columns)], OWN[rng.below(columns)]];
        let column = names[rng.below(2)];
        let value = format!("v{writes}");
        let sql = match rng.below(20) {
            0 => format!("INSERT INTO {TABLE} (customer_id, {column}) VALUES ({key}, '{value}')"),
            1 => format!("DELETE FROM {TABLE} WHERE customer_id = {key}"),
            _ => format!("UPDATE {TABLE} SET {column} = '{value}' WHERE customer_id = {key}"),
        };
        match app.execute(&sql).await {
            Ok(0) => continue,
            Ok(_) => {}
            // The row is there: the merge or an earlier insert put it.
            Err(err) if err.sqlstate() == "23505" => continue,
            Err(err) => panic!("{sql}: {}", err.sqlstate()),
        }
        writes += 1;
        let entry = written.get_mut(&key).expect("own key");
        if sql.starts_with("INSERT") {
            *entry = Written {
                created: Some(true),
                values: BTreeMap::from([(column, value)]),
            };
        } else if sql.starts_with("DELETE") {
            *entry = Written {
                created: Some(false),
                values: BTreeMap::new(),
            };
        } else {
            entry.values.insert(column, value);
        }
    }
    (written, writes)
}

/// The view of the writers' keys for one sync, in the shape of the task's document.
fn writers_view(shape: &SyncShape, rng: &mut Rng, round: i64, all: bool) -> Vec<Vec<SyncValue>> {
    let returned = shape
        .columns
        .iter()
        .filter(|c| c.returned && c.owner != Owner::Key);
    let types: Vec<LogicalType> = returned.map(|c| c.ty).collect();
    let mut rows = Vec::new();
    for key in (0..6).flat_map(|writer| writer * 100..writer * 100 + 40) {
        if !all && rng.chance(5) {
            continue;
        }
        let mut row = vec![int(key)];
        row.extend(types.iter().map(|ty| match ty {
            LogicalType::BigInt => int(round),
            _ => text(&format!("view{round}")),
        }));
        rows.push(row);
    }
    rows
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_writers_lose_no_write_while_columns_are_added() {
    const RUN: Duration = Duration::from_secs(20);
    let org = Org::new().await;
    let mut owner = org.owner().await;
    let mut shape = writers_shape(0);
    org.synced(&mut owner, &shape).await;
    synced::go_live(&mut owner, &shape).await.expect("live");
    let mut writer = org.writer().await;
    let added = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let mut apps = tokio::task::JoinSet::new();
    for at in 0..6 {
        let keys = at * 100..at * 100 + 40;
        apps.spawn(write_keys(
            org.app().await,
            keys,
            Arc::clone(&added),
            Arc::clone(&stop),
        ));
    }

    let started = Instant::now();
    let mut rng = Rng(7);
    let (mut merges, mut held, mut deadlocks) = (0, 0, 0);
    // The task's document: behind the table between the two parts of an apply.
    let mut task = shape.clone();
    for round in 0.. {
        if started.elapsed() > RUN {
            break;
        }
        let sync = Sync {
            how: Compare::Full,
            rows: writers_view(&task, &mut rng, round, false),
            gone: Vec::new(),
            snapshot: round,
        };
        // An apply adds columns a third and two thirds in, and changes the document a few
        // merges later. Its DDL lock can deadlock with a merge that has read the table: a
        // known fault of PD7, which both sides try again here.
        let due = (started.elapsed().as_secs() / 7).min(2) as usize;
        let provisioned = added.load(Ordering::SeqCst);
        let apply = async {
            if due > provisioned {
                tokio::time::sleep(Duration::from_millis(3)).await;
                let wider = writers_shape(due);
                let done = add_columns(&mut owner, &org.roles, &shape, &wider).await;
                (done, Some(wider))
            } else {
                (Ok(()), None)
            }
        };
        let (merged, (applied, wider)) =
            tokio::join!(try_sync(&mut writer, &task, &sync, true), apply);
        match merged {
            Ok(_) => merges += 1,
            Err(err) if err.is_lock_not_available() => held += 1,
            Err(err) if err.sqlstate() == "40P01" => deadlocks += 1,
            Err(err) => panic!("merge: {err} {}", err.sqlstate()),
        }
        match applied {
            Ok(()) => {
                if let Some(wider) = wider {
                    shape = wider;
                    added.store(due, Ordering::SeqCst);
                }
            }
            Err(err) if err.is_lock_not_available() => held += 1,
            Err(err) if err.sqlstate() == "40P01" => deadlocks += 1,
            Err(err) => panic!("apply: {err} {}", err.sqlstate()),
        }
        if task != shape && rng.chance(10) {
            match change_document(&mut owner, &shape, &[]).await {
                Ok(()) => task = shape.clone(),
                Err(err) if err.is_lock_not_available() => held += 1,
                Err(err) => panic!("document: {err} {}", err.sqlstate()),
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    let mut written = BTreeMap::new();
    let mut writes = 0;
    while let Some(done) = apps.join_next().await {
        let (keys, count) = done.expect("writer");
        written.extend(keys);
        writes += count;
    }
    assert_eq!(added.load(Ordering::SeqCst), 2, "both applies ran");
    change_document(&mut owner, &shape, &[])
        .await
        .expect("document");
    let last = Sync {
        how: Compare::Full,
        rows: writers_view(&shape, &mut rng, -1, true),
        gone: Vec::new(),
        snapshot: -1,
    };
    try_sync(&mut writer, &shape, &last, true)
        .await
        .expect("last");

    let columns = [
        "orders_90d",
        "risk_tier",
        "note",
        "score",
        "memo",
        "grade",
        "tag",
    ];
    let sql = format!(
        "SELECT customer_id, {} FROM {TABLE} ORDER BY customer_id",
        columns
            .map(|name| format!("coalesce({name}::text, '∅')"))
            .join(", ")
    );
    let found = lines(&mut owner, &sql).await;
    let expected: Vec<String> = written
        .iter()
        .filter(|(_, entry)| entry.created != Some(false))
        .map(|(key, entry)| {
            let cells: String = columns
                .iter()
                .map(|name| {
                    // What the app wrote, else the view's value, unless the row is the app's.
                    let view = match *name {
                        "orders_90d" => Some("-1"),
                        _ if PIPELINE.contains(name) => Some("view-1"),
                        _ => None,
                    };
                    let value = entry.values.get(name).map(String::as_str);
                    let view = view.filter(|_| entry.created.is_none());
                    format!("|{}", value.or(view).unwrap_or("∅"))
                })
                .collect();
            format!("{key}{cells}")
        })
        .collect();
    let wrong: Vec<_> = expected.iter().filter(|row| !found.contains(row)).collect();
    assert!(wrong.is_empty(), "not found: {wrong:?}");
    assert_eq!(found.len(), expected.len());
    println!("{writes} writes, {merges} merges, {held} held, {deadlocks} deadlocks");
    assert!(
        merges > 100 && writes > 1_000,
        "{merges} merges, {writes} writes"
    );
    org.drop().await;
}

/// A proxy to the server that cuts the connection at the `at`th statement that the client
/// sends, before it reaches the server or right after. Returns its port.
async fn cutting_proxy(server: (String, u16), at: usize, forwarded: bool) -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listen");
    let port = listener.local_addr().expect("address").port();
    tokio::spawn(async move {
        let (client, _) = listener.accept().await.expect("accept");
        let server = tokio::net::TcpStream::connect(server)
            .await
            .expect("server");
        // Each message goes on its own, so Nagle's algorithm would add 40 ms to most of them.
        client.set_nodelay(true).expect("nodelay");
        server.set_nodelay(true).expect("nodelay");
        let (mut from_client, mut to_client) = client.into_split();
        let (mut from_server, mut to_server) = server.into_split();
        let up = async {
            // The startup message has no type byte.
            let mut tag = None;
            let mut seen = 0;
            loop {
                let Ok(length) = from_client.read_u32().await else {
                    return;
                };
                let mut body = vec![0; length as usize - 4];
                if from_client.read_exact(&mut body).await.is_err() {
                    return;
                }
                let mut message: Vec<u8> = tag.into_iter().collect();
                message.extend(length.to_be_bytes());
                message.extend(body);
                // A simple query, an execute, or the end of a copy.
                seen += usize::from(matches!(tag, Some(b'Q' | b'E' | b'c')));
                let cut = seen == at;
                if (!cut || forwarded) && to_server.write_all(&message).await.is_err() {
                    return;
                }
                if cut {
                    return;
                }
                let Ok(next) = from_client.read_u8().await else {
                    return;
                };
                tag = Some(next);
            }
        };
        tokio::select! {
            () = up => {}
            _ = tokio::io::copy(&mut from_server, &mut to_client) => {}
        }
        drop((from_client, to_client));
        // The server gets an end of stream after what it has, not a reset that loses it.
        let _ = to_server.shutdown().await;
        let _ = tokio::io::copy(&mut from_server, &mut tokio::io::sink()).await;
    });
    port
}

#[tokio::test]
#[ignore = "requires an operator-provided disposable Postgres 16+"]
async fn synced_merge_killed_at_each_statement_changes_nothing_or_everything() {
    let mut f = Case::new(Compare::Sent).await;
    f.sync(view(&[
        (1, 10, "a"),
        (2, 20, "b"),
        (3, 30, "c"),
        (5, 50, "e"),
    ]))
    .await;
    f.app("UPDATE T SET risk_tier = 'mine' WHERE customer_id = 1")
        .await;
    f.app("UPDATE T SET note = 'n' WHERE customer_id = 3").await;
    f.app("INSERT INTO T (customer_id) VALUES (9)").await;
    f.app("DELETE FROM T WHERE customer_id = 5").await;
    // Changes, drops, adds, and returns a deleted key.
    let sync = f.next(view(&[
        (1, 11, "z"),
        (2, 21, "b"),
        (4, 40, "d"),
        (5, 51, "e"),
    ]));

    let state = |table: Vec<&str>, store: Vec<&str>, snapshot| {
        let own = |rows: Vec<&str>| rows.into_iter().map(str::to_owned).collect::<Vec<_>>();
        (own(table), own(store), Some(snapshot))
    };
    let before = state(
        vec!["1|10|mine|", "2|20|b|", "3|30|c|n", "9|||"],
        vec!["1||{3}||mine|", "5|deleted|{}|||", "9|created|{}|||"],
        1,
    );
    let after = state(
        vec!["1|11|mine|", "2|21|b|", "4|40|d|", "9|||"],
        vec![
            "1||{3}||mine|",
            "3|dropped|{}|||n",
            "5|deleted|{}|||",
            "9|created|{}|||",
        ],
        2,
    );
    let server = (f.org.base.host.clone(), f.org.base.port);
    // True once no proxied session of the writer is left: the fixture's own stays.
    let own = count(&mut f.writer, "SELECT pg_backend_pid()::bigint").await;
    let gone = format!(
        "SELECT (count(*) = 0)::int::bigint FROM pg_stat_activity \
         WHERE datname = current_database() AND usename = '{}' AND pid <> {own}",
        f.org.roles.writer
    );
    let mut at = 1;
    'cuts: loop {
        for forwarded in [false, true] {
            until(&mut f.owner, &gone).await;
            let mut config = f.org.config(&f.org.roles.writer, "pw");
            config.port = cutting_proxy(server.clone(), at, forwarded).await;
            config.host = "127.0.0.1".to_owned();
            let merged = match config.connect().await {
                Ok(mut writer) => try_sync(&mut writer, &f.shape, &sync, true).await,
                Err(err) => Err(err),
            };
            until(&mut f.owner, &gone).await;
            let snapshot = synced::applied_snapshot(&mut f.owner, TABLE_ID)
                .await
                .expect("applied");
            let found = (f.table().await, f.store().await, snapshot);
            if found == after {
                // Only a commit that reached the server, with its reply lost.
                assert!(forwarded && merged.is_err(), "cut at {at}: {merged:?}");
                break 'cuts;
            }
            assert_eq!(found, before, "cut at {at}, forwarded: {forwarded}");
            assert!(merged.is_err(), "cut at {at}");
        }
        at += 1;
    }
    println!("the commit is statement {at}");
    assert!(at > 15, "{at}");
    f.org.drop().await;
}

// ---- The audit statements of the release before synced tables, as text (V36) -------------

const TODAY_AUDIT_DATABASE: &str = "\
WITH d AS (SELECT oid, datdba, \
    pg_catalog.shobj_description(oid, 'pg_database') AS comment, \
    coalesce(datacl, pg_catalog.acldefault('d', datdba)) AS acl \
  FROM pg_catalog.pg_database WHERE datname = $1::text), \
grants AS (SELECT a.grantee, a.privilege_type FROM d, pg_catalog.aclexplode(d.acl) AS a) \
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'database missing'::text AS problem WHERE NOT EXISTS (SELECT 1 FROM d) \
  UNION ALL SELECT 'database owner' FROM d \
    WHERE pg_catalog.pg_get_userbyid(d.datdba) <> $2::text \
  UNION ALL SELECT 'database marker' FROM d WHERE d.comment IS DISTINCT FROM $5::text \
  UNION ALL SELECT 'database grant to PUBLIC' FROM grants WHERE grantee = 0 \
  UNION ALL SELECT 'database grantee ' || pg_catalog.pg_get_userbyid(grantee) FROM grants \
    WHERE grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(grantee) NOT IN ($2::text, $3::text, $4::text, $6::text) \
  UNION ALL SELECT 'database privilege of ' || pg_catalog.pg_get_userbyid(grantee) FROM grants \
    WHERE pg_catalog.pg_get_userbyid(grantee) IN ($3::text, $4::text, $6::text) \
      AND privilege_type <> 'CONNECT' \
  UNION ALL SELECT 'database connect of ' || r FROM unnest(ARRAY[$3::text, $4::text]) AS r \
    WHERE NOT EXISTS (SELECT 1 FROM grants WHERE grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(grantee) = r AND privilege_type = 'CONNECT') \
) AS p";

const TODAY_AUDIT_ROLES: &str = "\
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'role ' || r AS problem FROM unnest(ARRAY[$1::text, $2::text]) AS r \
    WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = r AND rolcanlogin) \
  UNION ALL SELECT 'roles are equal' WHERE $1::text = $2::text \
  UNION ALL SELECT 'role stair_table_reader' WHERE NOT EXISTS ( \
    SELECT 1 FROM pg_catalog.pg_roles \
    WHERE rolname = 'stair_table_reader' AND NOT rolcanlogin) \
  UNION ALL SELECT 'membership of ' || $3::text || ' in ' || $1::text WHERE NOT EXISTS ( \
    SELECT 1 FROM pg_catalog.pg_auth_members m \
    WHERE m.roleid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $1::text) \
      AND m.member = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $3::text)) \
  UNION ALL SELECT 'membership options of ' || $3::text || ' in ' || $1::text \
    FROM pg_catalog.pg_roles o \
    JOIN pg_catalog.pg_auth_members m ON m.member = o.oid \
      AND m.roleid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $1::text) \
    WHERE o.rolname = $3::text \
    GROUP BY o.rolsuper \
    HAVING NOT (o.rolsuper OR bool_or(m.admin_option)) OR bool_or(m.inherit_option) \
      OR NOT bool_or(m.set_option) \
  UNION ALL SELECT 'membership of ' || $2::text || ' in stair_table_reader' WHERE NOT EXISTS ( \
    SELECT 1 FROM pg_catalog.pg_auth_members m \
    WHERE m.roleid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = 'stair_table_reader') \
      AND m.member = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $2::text)) \
) AS p";

const TODAY_AUDIT_SCHEMA: &str = "\
WITH n AS (SELECT nspowner, coalesce(nspacl, pg_catalog.acldefault('n', nspowner)) AS acl \
  FROM pg_catalog.pg_namespace WHERE nspname = $1::text), \
grants AS (SELECT a.grantee, a.privilege_type FROM n, pg_catalog.aclexplode(n.acl) AS a) \
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'schema ' || $1::text || ' missing' AS problem WHERE NOT EXISTS (SELECT 1 FROM n) \
  UNION ALL SELECT 'schema ' || $1::text || ' owner' FROM n \
    WHERE pg_catalog.pg_get_userbyid(nspowner) <> $2::text \
  UNION ALL SELECT 'schema ' || $1::text || ' grant to PUBLIC' FROM grants WHERE grantee = 0 \
  UNION ALL SELECT 'schema ' || $1::text || ' grantee ' || pg_catalog.pg_get_userbyid(grantee) \
    FROM grants WHERE grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(grantee) NOT IN ($2::text, $3::text, $4::text, $6::text) \
  UNION ALL SELECT 'schema ' || $1::text || ' privileges of ' || want.role \
    FROM (VALUES ($3::text, $5::text), ($4::text, 'USAGE'), ($6::text, $7::text)) \
      AS want(role, privs) \
    WHERE coalesce((SELECT string_agg(privilege_type, ',' ORDER BY privilege_type) FROM grants \
      WHERE grantee <> 0 AND pg_catalog.pg_get_userbyid(grantee) = want.role), '') <> want.privs \
) AS p";

const TODAY_AUDIT_META: &str = "\
WITH want(tbl, cols, pk, writer_privs, api_privs, egress_privs) AS (VALUES \
  ('writer_progress', \
   'writer text not null, stream text not null, partition integer not null, position bigint, \
epoch bigint not null, incarnation bigint not null, boundary bytea, boundary_instance bytea, \
boundary_ordinal bytea, updated_at timestamp with time zone not null, seeding boolean not null', \
   'writer,stream,partition', 'DELETE,INSERT,SELECT,UPDATE', '', 'INSERT,SELECT,UPDATE'), \
  ('dead_letter', \
   'writer text not null, stream text not null, partition integer not null, \
position bytea not null, tbl text not null, reason text not null, timestamp_ms bigint not null, \
key_kind text, key jsonb, key_raw bytea, value_kind text, value jsonb, value_raw bytea, \
held boolean not null, bytes bigint not null, created_at timestamp with time zone not null, field text', \
   'writer,stream,partition,position,tbl', 'INSERT', '', ''), \
  ('table_binding', \
   'table_id bytea not null, relation text not null, definition_version bigint not null, \
stream text, retired_at timestamp with time zone', \
   'table_id', 'SELECT', 'SELECT', 'SELECT'), \
  ('table_api_request', \
   'principal text not null, acting_for text not null, request_key text not null, \
request_hash bytea not null, result jsonb, created_at timestamp with time zone not null', \
   'principal,acting_for,request_key', '', 'INSERT,SELECT,UPDATE', ''), \
  ('lake_key_file', \
   'table_id bytea not null, file_id bigint not null, path text not null', \
   'table_id,file_id', 'DELETE,INSERT,SELECT,UPDATE', '', ''), \
  ('lake_key_index', \
   'table_id bytea not null, key bytea not null, file_id bigint not null, pos bigint not null', \
   'table_id,key', 'DELETE,INSERT,SELECT,UPDATE', '', ''), \
  ('lake_key_head', \
   'table_id bytea not null, snapshot_id bigint not null', \
   'table_id', 'DELETE,INSERT,SELECT,UPDATE', '', ''), \
  ('run', \
   'run_id uuid not null, kind text not null, name text not null, args jsonb, \
cause text not null, caused_by text, asked_by text, status text not null, attempts integer not null, \
due_at timestamp with time zone not null, next_attempt_at timestamp with time zone not null, \
views jsonb, error_code text, error_detail text, started_at timestamp with time zone, \
finished_at timestamp with time zone', \
   'run_id', 'DELETE,INSERT,SELECT,UPDATE', 'INSERT,SELECT,UPDATE', ''), \
  ('schedule_slot', \
   'kind text not null, name text not null, declaration text not null, \
last_slot timestamp with time zone, skipped bigint not null, positions jsonb not null, \
waiting_for text', \
   'kind,name', 'DELETE,INSERT,SELECT,UPDATE', 'SELECT', '')), \
rel AS (SELECT w.*, c.oid AS reloid, c.relowner, \
    coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner)) AS acl \
  FROM want w LEFT JOIN pg_catalog.pg_class c ON c.relname = w.tbl AND c.relkind = 'r' \
    AND c.relnamespace = (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = 'stair_meta')) \
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'table ' || tbl || ' missing' AS problem FROM rel WHERE reloid IS NULL \
  UNION ALL SELECT 'table ' || tbl || ' owner' FROM rel \
    WHERE reloid IS NOT NULL AND pg_catalog.pg_get_userbyid(relowner) <> $1::text \
  UNION ALL SELECT 'table ' || tbl || ' columns' FROM rel WHERE reloid IS NOT NULL AND \
    (SELECT string_agg(a.attname || ' ' || pg_catalog.format_type(a.atttypid, a.atttypmod) \
       || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END, ', ' ORDER BY a.attnum) \
     FROM pg_catalog.pg_attribute a \
     WHERE a.attrelid = rel.reloid AND a.attnum > 0 AND NOT a.attisdropped) \
    IS DISTINCT FROM rel.cols \
  UNION ALL SELECT 'table ' || tbl || ' primary key' FROM rel WHERE reloid IS NOT NULL AND \
    (SELECT string_agg(a.attname, ',' ORDER BY k.ord) FROM pg_catalog.pg_index i \
     CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
     JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
     WHERE i.indrelid = rel.reloid AND i.indisprimary) IS DISTINCT FROM rel.pk \
  UNION ALL SELECT 'table ' || tbl || ' grant to PUBLIC' \
    FROM rel, pg_catalog.aclexplode(rel.acl) AS a WHERE reloid IS NOT NULL AND a.grantee = 0 \
  UNION ALL SELECT 'table ' || tbl || ' grantee ' || pg_catalog.pg_get_userbyid(a.grantee) \
    FROM rel, pg_catalog.aclexplode(rel.acl) AS a WHERE reloid IS NOT NULL AND a.grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(a.grantee) NOT IN ($1::text, $2::text, $3::text, $4::text) \
  UNION ALL SELECT 'table ' || tbl || ' privileges of ' || g.role FROM rel \
    CROSS JOIN LATERAL (VALUES ($2::text, rel.writer_privs), ($3::text, rel.api_privs), \
      ($4::text, rel.egress_privs)) AS g(role, privs) \
    WHERE reloid IS NOT NULL AND g.role <> '' AND coalesce((SELECT string_agg(a.privilege_type, ',' \
      ORDER BY a.privilege_type) FROM pg_catalog.aclexplode(rel.acl) AS a \
      WHERE a.grantee <> 0 AND pg_catalog.pg_get_userbyid(a.grantee) = g.role), '') <> g.privs \
  UNION ALL SELECT 'table writer_progress row security' FROM rel \
    WHERE tbl = 'writer_progress' AND reloid IS NOT NULL AND (SELECT relrowsecurity \
      FROM pg_catalog.pg_class WHERE oid = rel.reloid) IS DISTINCT FROM ($4::text <> '') \
  UNION ALL SELECT 'table writer_progress policies' FROM rel \
    WHERE tbl = 'writer_progress' AND reloid IS NOT NULL AND coalesce((SELECT string_agg( \
      p.policyname || ':' || array_to_string(p.roles, ',') || ':' || p.cmd || ':' \
      || coalesce(p.qual, '') || ':' || coalesce(p.with_check, ''), ';' ORDER BY p.policyname) \
      FROM pg_catalog.pg_policies p \
      WHERE p.schemaname = 'stair_meta' AND p.tablename = 'writer_progress'), '') \
    <> CASE WHEN $4::text = '' THEN '' ELSE 'egress_own:' || $4::text \
      || ':ALL:(writer ~~ ''egress:%''::text):(writer ~~ ''egress:%''::text);sink_all:' \
      || $2::text || ':ALL:true:true' END \
) AS p";

const TODAY_AUDIT_OPERATIONAL_RELATION: &str = "\
WITH r AS (SELECT c.oid AS reloid, c.relowner, \
    coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner)) AS acl \
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
  WHERE n.nspname = $1::text AND c.relname = $2::text AND c.relkind = 'r'), \
grants AS (SELECT a.grantee, a.privilege_type FROM r, pg_catalog.aclexplode(r.acl) AS a) \
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'relation ' || $2::text || ' missing' AS problem WHERE NOT EXISTS (SELECT 1 FROM r) \
  UNION ALL SELECT 'relation ' || $2::text || ' owner' FROM r \
    WHERE pg_catalog.pg_get_userbyid(relowner) <> $3::text \
  UNION ALL SELECT 'relation ' || $2::text || ' grant to PUBLIC' FROM grants WHERE grantee = 0 \
  UNION ALL SELECT 'relation ' || $2::text || ' grantee ' || pg_catalog.pg_get_userbyid(grantee) \
    FROM grants WHERE grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(grantee) NOT IN ($3::text, $4::text, $7::text) \
  UNION ALL SELECT 'relation ' || $2::text || ' table api privileges' FROM r \
    WHERE coalesce((SELECT string_agg(privilege_type, ',' ORDER BY privilege_type) FROM grants \
      WHERE grantee <> 0 AND pg_catalog.pg_get_userbyid(grantee) = $4::text), '') \
      <> 'DELETE,INSERT,SELECT,UPDATE' \
  UNION ALL SELECT 'relation ' || $2::text || ' relay privileges' FROM r WHERE $7::text <> '' \
    AND coalesce((SELECT string_agg(privilege_type, ',' ORDER BY privilege_type) FROM grants \
      WHERE grantee <> 0 AND pg_catalog.pg_get_userbyid(grantee) = $7::text), '') <> 'SELECT' \
  UNION ALL SELECT 'relation ' || $2::text || ' columns' FROM r WHERE \
    (SELECT string_agg(a.attname || ' ' || pg_catalog.format_type(a.atttypid, a.atttypmod) \
       || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END, ', ' ORDER BY a.attnum) \
     FROM pg_catalog.pg_attribute a \
     WHERE a.attrelid = r.reloid AND a.attnum > 0 AND NOT a.attisdropped) \
    IS DISTINCT FROM $5::text \
  UNION ALL SELECT 'relation ' || $2::text || ' primary key' FROM r WHERE \
    coalesce((SELECT string_agg(a.attname, ',' ORDER BY k.ord) FROM pg_catalog.pg_index i \
     CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
     JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
     WHERE i.indrelid = r.reloid AND i.indisprimary), '') <> $6::text \
) AS p";
