// SPDX-License-Identifier: Apache-2.0
//! Live CDC bridge tests: V5 to V8 and the relay DDL, on a real Postgres with
//! `wal_level = logical`.
//!
//! Needs an operator-provided disposable Postgres 14 or newer, a superuser URL, plain TCP:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-bridge --features cdc --test live_cdc -- --ignored --test-threads=1
//! ```
//!
//! Every test creates its own database and roles and drops them at the end.

#![cfg(feature = "cdc")]

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use futures::TryStreamExt;
use stair_bridge::cdc::{
    CdcError, CdcMeta, CopyDone, Datum, DirectEndpoint, Message, Progress, RebuildRequest,
    ReplicationSession, SourcePoint, SystemId, TableProgress, Tuple,
};
use stair_bridge::provision::{
    ColumnDdl, LoginPassword, OrgRoles, PUBLISH_INSERT, PgRelation, render_cdc_checks,
    render_cdc_meta, render_meta, render_org_database, render_publication, render_publication_with,
    render_publish_keyless_relation, render_publish_relation, render_relay_role,
};
use stair_bridge::{ColumnName, LogicalType, ObjectName, PgConfig, PgSchema, Secret, SslMode};
use tokio::time::{Instant, sleep, timeout};
use tokio_postgres::Client;

const BLOCKED: &str = "blocked: the operator must set SERVING_POSTGRES_URL";
const WAIT: Duration = Duration::from_secs(10);
const RELAY_PASSWORD: &str = "relay-secret-1";

fn serving_url() -> String {
    match std::env::var("SERVING_POSTGRES_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => panic!("{BLOCKED}"),
    }
}

async fn connect(cfg: &PgConfig) -> Client {
    let (client, connection) = tokio_postgres::Config::new()
        .host(&cfg.host)
        .port(cfg.port)
        .user(&cfg.user)
        .password(cfg.password.expose())
        .dbname(&cfg.database)
        .connect(tokio_postgres::NoTls)
        .await
        .expect("connect (is SERVING_POSTGRES_URL up?)");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// One disposable org database with the meta tables, the CDC tables and a relay role.
struct Fixture {
    admin: Client,
    superuser: PgConfig,
    relay: PgConfig,
    database: String,
    /// The owning role's session in the org database.
    owner: Client,
}

impl Fixture {
    async fn create() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let base = PgConfig::from_url(&serving_url()).expect("SERVING_POSTGRES_URL");
        let admin = connect(&base).await;
        let database = format!(
            "cdc_{}_{}",
            std::process::id(),
            COUNTER.fetch_add(1, Relaxed)
        );
        let owner_name: String = admin
            .query_one("SELECT current_user::text", &[])
            .await
            .expect("owner")
            .get(0);
        let roles = OrgRoles {
            owner: owner_name,
            writer: format!("{database}_writer"),
            table_api: format!("{database}_api"),
        };
        let relay_name = format!("{database}_relay");
        admin
            .batch_execute(render_org_database(&database).expect("ddl").sql())
            .await
            .expect("create database");
        admin
            .batch_execute(&format!(
                "CREATE ROLE \"{}\" LOGIN; CREATE ROLE \"{}\" LOGIN",
                roles.writer, roles.table_api
            ))
            .await
            .expect("roles");
        for statement in render_relay_role(
            &database,
            &relay_name,
            LoginPassword::Verifier(RELAY_PASSWORD),
        )
        .expect("relay")
        {
            admin
                .batch_execute(statement.sql())
                .await
                .expect("relay role");
        }
        let mut superuser = base.clone();
        superuser.database = database.clone();
        let mut relay = superuser.clone();
        relay.user = relay_name;
        relay.password = Secret::new(RELAY_PASSWORD.to_owned());
        let owner = connect(&superuser).await;
        for statement in render_meta(&roles).expect("meta") {
            owner
                .batch_execute(statement.sql())
                .await
                .expect("meta DDL");
        }
        for statement in render_cdc_meta(&relay.user).expect("cdc meta") {
            owner.batch_execute(statement.sql()).await.expect("cdc DDL");
        }
        Self {
            admin,
            superuser,
            relay,
            database,
            owner,
        }
    }

    fn endpoint(&self) -> DirectEndpoint {
        DirectEndpoint {
            host: self.superuser.host.clone(),
            port: self.superuser.port,
            ssl_mode: SslMode::Disabled,
        }
    }

    async fn session(&self, cfg: &PgConfig) -> ReplicationSession {
        ReplicationSession::connect(&self.endpoint(), &cfg.user, &cfg.password, &cfg.database)
            .await
            .expect("replication session")
    }

    async fn publish(&self, publication: &str, table: &str) {
        let rel = relation(table);
        self.owner
            .batch_execute(render_publication(publication).expect("publication").sql())
            .await
            .expect("create publication");
        for statement in
            render_publish_relation(publication, &rel, &self.relay.user).expect("publish")
        {
            self.owner
                .batch_execute(statement.sql())
                .await
                .expect("publish DDL");
        }
    }

    async fn confirmed_flush(&self, slot: &str) -> String {
        self.owner
            .query_one(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await
            .expect("slot row")
            .get(0)
    }

    /// A closed session releases its slot a moment after the socket closes.
    async fn drop_slot(&self, slot: &str) {
        let deadline = Instant::now() + WAIT;
        while let Err(err) = self
            .owner
            .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
            .await
        {
            assert!(Instant::now() < deadline, "drop slot {slot}: {err}");
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn finish(self) {
        drop(self.owner);
        // A closed replication session releases its slot a moment after the socket closes.
        let drop_database = format!("DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)", self.database);
        let deadline = Instant::now() + WAIT;
        while let Err(err) = self.admin.batch_execute(&drop_database).await {
            assert!(Instant::now() < deadline, "drop database: {err}");
            sleep(Duration::from_millis(100)).await;
        }
        let roles = [
            format!("{}_writer", self.database),
            format!("{}_api", self.database),
            format!("{}_relay", self.database),
        ];
        for role in roles {
            let _ = self
                .admin
                .batch_execute(&format!("DROP ROLE IF EXISTS \"{role}\""))
                .await;
        }
    }
}

fn relation(table: &str) -> PgRelation {
    PgRelation {
        schema: PgSchema::public(),
        table: ObjectName::new(table),
    }
}

fn text(value: &str) -> Datum {
    Datum::Text(value.as_bytes().to_vec().into())
}

/// Messages up to and including the next `Commit`.
async fn transaction(stream: &mut stair_bridge::cdc::ChangeStream) -> Vec<Message> {
    let mut messages = Vec::new();
    timeout(WAIT, async {
        loop {
            let message = stream.next().await.expect("next");
            let done = matches!(message, Message::Commit { .. });
            if !matches!(message, Message::Keepalive { .. }) {
                messages.push(message);
            }
            if done {
                return;
            }
        }
    })
    .await
    .expect("a transaction within the wait");
    messages
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn v5_temporary_slot_exports_a_snapshot_that_hides_later_commits() {
    let fx = Fixture::create().await;
    fx.owner
        .batch_execute(
            "CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t VALUES (1, 'a'), (2, 'b')",
        )
        .await
        .expect("table");

    let mut session = fx.session(&fx.superuser).await;
    let system = session.identify_system().await.expect("identify");
    assert!(system.system_id > 0 && system.timeline >= 1);
    let created = session
        .create_slot("cdc_v5_tmp", true, false)
        .await
        .expect("temporary slot");
    let snapshot = created
        .snapshot
        .expect("a temporary slot exports its snapshot");
    assert!(created.consistent_lsn > 0);

    fx.owner
        .batch_execute("INSERT INTO t VALUES (3, 'after C_t')")
        .await
        .expect("insert");
    let mut reader = connect(&fx.superuser).await;
    let tx = reader
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .start()
        .await
        .expect("begin");
    tx.batch_execute(&format!("SET TRANSACTION SNAPSHOT '{snapshot}'"))
        .await
        .expect("import snapshot while the session is open");
    let seen: i64 = tx
        .query_one("SELECT count(*) FROM t", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(
        seen, 2,
        "the row committed after C_t must not be in the snapshot"
    );
    tx.rollback().await.expect("rollback");

    let mut permanent = fx.session(&fx.superuser).await;
    let main = permanent
        .create_slot("cdc_v5_main", false, false)
        .await
        .expect("main slot");
    assert_eq!(main.snapshot, None);
    drop((permanent, session, reader));
    fx.drop_slot("cdc_v5_main").await;
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn v6_copy_text_equals_the_pgoutput_text_of_the_same_rows() {
    let fx = Fixture::create().await;
    fx.owner
        .batch_execute(
            "CREATE TABLE t (id int PRIMARY KEY, s text, n text, b bytea, ts timestamptz, \
             f float8, j jsonb)",
        )
        .await
        .expect("table");
    fx.publish("cdc_v6_pub", "t").await;
    let mut main = fx.session(&fx.relay).await;
    let slot = main
        .create_slot("cdc_v6_main", false, false)
        .await
        .expect("main slot");

    fx.owner
        .batch_execute(
            "INSERT INTO t VALUES \
             (1, E'back\\\\slash\\ttab\\nnew\\rline', NULL, decode('5c785c', 'hex'), \
              '2020-01-02 03:04:05.678901+05', 0.1, '{\"a\": [1, \"x\\\\y\"]}'), \
             (2, E'\\\\N', '', NULL, NULL, 1e300, 'null')",
        )
        .await
        .expect("rows");

    let mut copier = fx.session(&fx.relay).await;
    let snapshot = copier
        .create_slot("cdc_v6_tmp", true, false)
        .await
        .expect("temporary slot")
        .snapshot
        .expect("snapshot");
    let mut meta = CdcMeta::connect(&fx.relay).await.expect("meta");
    let columns: Vec<String> = ["id", "s", "n", "b", "ts", "f", "j"]
        .map(str::to_owned)
        .to_vec();
    let mut copied: Vec<Tuple> = meta
        .copy_rows(
            &snapshot,
            &stair_bridge::cdc::Relation {
                schema: "public".into(),
                table: "t".into(),
            },
            &columns,
        )
        .await
        .expect("copy")
        .try_collect()
        .await
        .expect("rows");
    copied.sort_by_key(|row| row.0[0] == text("2"));

    let mut stream = main
        .start("cdc_v6_main", &["cdc_v6_pub"], slot.consistent_lsn)
        .await
        .expect("start");
    let messages = transaction(&mut stream).await;
    let relation_flags: Vec<bool> = messages
        .iter()
        .find_map(|message| match message {
            Message::Relation(rel) => Some(rel.columns.iter().map(|column| column.key).collect()),
            _ => None,
        })
        .expect("a Relation message precedes the first change");
    // Under REPLICA IDENTITY FULL the server flags every column as key, so the flag cannot name
    // the declared primary key (D-CDC4 reads it as the key).
    assert_eq!(relation_flags, vec![true; 7]);
    let mut streamed: Vec<Tuple> = messages
        .into_iter()
        .filter_map(|message| match message {
            Message::Insert { new, .. } => Some(new),
            _ => None,
        })
        .collect();
    streamed.sort_by_key(|row| row.0[0] == text("2"));

    assert_eq!(copied.len(), 2);
    assert_eq!(copied, streamed, "one mapper must serve both paths");
    assert_eq!(copied[0].0[1], text("back\\slash\ttab\nnew\rline"));
    assert_eq!(copied[0].0[2], Datum::Null);
    assert_eq!(copied[1].0[1], text("\\N"), "the text \\N is not NULL");
    assert_eq!(copied[1].0[2], text(""));
    drop((stream, copier));
    fx.drop_slot("cdc_v6_main").await;
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs a Postgres with wal_level = logical"]
async fn a_failed_copy_leaves_the_session_able_to_write_its_request_with_the_server_error() {
    let fx = Fixture::create().await;
    let mut copier = fx.session(&fx.relay).await;
    let snapshot = copier
        .create_slot("cdc_copyfail_tmp", true, false)
        .await
        .expect("temporary slot")
        .snapshot
        .expect("snapshot");
    let mut meta = CdcMeta::connect(&fx.relay).await.expect("meta");
    let missing = stair_bridge::cdc::Relation {
        schema: "public".into(),
        table: "no_such_table".into(),
    };

    let columns = ["id".to_owned()];
    let failed = meta.copy_rows(&snapshot, &missing, &columns).await.is_err();

    assert!(failed, "a table that is not there cannot be copied");
    let detail = meta
        .copy_error()
        .expect("the server's own wording was kept");
    assert!(detail.starts_with("42P01 "), "{detail}");
    meta.abandon_copy().await;
    meta.request_rebuild(&RebuildRequest {
        reason: "CopyFailed".into(),
        tables: vec![[7; 16]],
        detail: Some(detail),
    })
    .await
    .expect("the request row can be written after the failed copy");
    drop(copier);
    fx.finish().await;
}

// V28
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn v28_a_fresh_slot_without_a_wal_keep_limit_has_no_safe_wal_size() {
    let fx = Fixture::create().await;
    let mut session = fx.session(&fx.relay).await;
    session
        .create_slot("cdc_v28_main", false, false)
        .await
        .expect("slot");

    let mut meta = CdcMeta::connect(&fx.relay).await.expect("meta");
    let health = meta
        .slot_health("cdc_v28_main")
        .await
        .expect("health")
        .expect("slot exists");

    assert_eq!(health.safe_wal_size, None);
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn keyless_one_slot_streams_both_publications() {
    let fx = Fixture::create().await;
    fx.owner
        .batch_execute(
            "CREATE TABLE keyed (id int PRIMARY KEY, v text); CREATE TABLE audit (v text)",
        )
        .await
        .expect("tables");
    fx.publish("cdc_kl_main", "keyed").await;
    fx.owner
        .batch_execute(
            render_publication_with("cdc_kl_ins", PUBLISH_INSERT)
                .expect("insert publication")
                .sql(),
        )
        .await
        .expect("create insert publication");
    for statement in
        render_publish_keyless_relation("cdc_kl_ins", &relation("audit"), &fx.relay.user)
            .expect("publish keyless")
    {
        fx.owner
            .batch_execute(statement.sql())
            .await
            .expect("keyless DDL");
    }
    let mut session = fx.session(&fx.relay).await;
    let slot = session
        .create_slot("cdc_kl_slot", false, false)
        .await
        .expect("slot");
    let mut stream = session
        .start(
            "cdc_kl_slot",
            &["cdc_kl_main", "cdc_kl_ins"],
            slot.consistent_lsn,
        )
        .await
        .expect("start");

    fx.owner
        .batch_execute(
            "INSERT INTO keyed VALUES (1, 'k'); INSERT INTO audit VALUES ('a'); \
             UPDATE audit SET v = 'b'",
        )
        .await
        .expect("changes");
    let messages = transaction(&mut stream).await;
    let inserts = messages
        .iter()
        .filter(|message| matches!(message, Message::Insert { .. }))
        .count();
    let others = messages
        .iter()
        .filter(|message| matches!(message, Message::Update { .. } | Message::Delete { .. }))
        .count();
    assert_eq!(
        inserts, 2,
        "both publications reach the one slot: {messages:?}"
    );
    assert_eq!(others, 0, "the keyless update stays out: {messages:?}");
    drop(stream);
    fx.drop_slot("cdc_kl_slot").await;
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn v7_only_ack_moves_confirmed_flush() {
    let fx = Fixture::create().await;
    fx.owner
        .batch_execute("CREATE TABLE t (id int PRIMARY KEY, v text)")
        .await
        .expect("table");
    fx.publish("cdc_v7_pub", "t").await;
    let mut session = fx.session(&fx.relay).await;
    let slot = session
        .create_slot("cdc_v7_main", false, false)
        .await
        .expect("slot");
    let before = fx.confirmed_flush("cdc_v7_main").await;

    let mut stream = session
        .start("cdc_v7_main", &["cdc_v7_pub"], slot.consistent_lsn)
        .await
        .expect("start");
    fx.owner
        .batch_execute("INSERT INTO t VALUES (1, 'x')")
        .await
        .expect("insert");
    let messages = transaction(&mut stream).await;
    let Some(Message::Commit { end_lsn, .. }) = messages.last() else {
        panic!("a transaction ends in Commit: {messages:?}");
    };
    let end_lsn = *end_lsn;
    sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        fx.confirmed_flush("cdc_v7_main").await,
        before,
        "reading and keepalives must not move confirmed_flush_lsn"
    );

    let mut meta = CdcMeta::connect(&fx.relay).await.expect("meta");
    let health = meta
        .slot_health("cdc_v7_main")
        .await
        .expect("health")
        .expect("slot exists");
    assert!(health.active_pid.is_some());
    assert_ne!(health.wal_status, "lost");

    stream.ack(end_lsn).await.expect("ack");
    let deadline = Instant::now() + WAIT;
    loop {
        let flushed = meta
            .slot_health("cdc_v7_main")
            .await
            .expect("health")
            .expect("slot")
            .confirmed_flush;
        if flushed == end_lsn {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "confirmed_flush stayed at {flushed}, want {end_lsn}"
        );
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        meta.slot_health("cdc_v7_missing").await.expect("health"),
        None
    );

    // CDC-L4: a second relay ends the first one's session.
    meta.end_other_sessions("cdc_v7_main")
        .await
        .expect("end sessions");
    let deadline = Instant::now() + WAIT;
    while stream.next().await.is_ok() {
        assert!(Instant::now() < deadline, "the first session must end");
    }
    drop(stream);
    fx.drop_slot("cdc_v7_main").await;
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn v8_relay_grants_split_and_progress_round_trips() {
    let fx = Fixture::create().await;
    let relay = connect(&fx.relay).await;
    let mut meta = CdcMeta::connect(&fx.relay).await.expect("meta");

    meta.request_rebuild(&RebuildRequest {
        reason: "SlotLost".into(),
        tables: vec![[7; 16]],
        detail: None,
    })
    .await
    .expect("the relay inserts a request");
    let denied = relay
        .batch_execute("UPDATE stair_meta.cdc_request SET answered_at = now()")
        .await
        .expect_err("the relay must not answer a request");
    assert_eq!(denied.code().map(|code| code.code()), Some("42501"));
    for statement in [
        "DELETE FROM stair_meta.cdc_progress",
        "DELETE FROM stair_meta.cdc_table_progress",
        "TRUNCATE stair_meta.cdc_request",
    ] {
        let denied = relay.batch_execute(statement).await.expect_err(statement);
        assert_eq!(
            denied.code().map(|code| code.code()),
            Some("42501"),
            "{statement}"
        );
    }
    let answered = fx
        .owner
        .execute(
            "UPDATE stair_meta.cdc_request SET answered_at = now() WHERE answered_at IS NULL",
            &[],
        )
        .await
        .expect("the owner answers");
    assert_eq!(answered, 1);
    let stored: Vec<u8> = fx
        .owner
        .query_one("SELECT tables[1] FROM stair_meta.cdc_request", &[])
        .await
        .expect("request")
        .get(0);
    assert_eq!(stored, vec![7; 16]);

    assert_eq!(
        meta.progress().await.expect("progress"),
        None,
        "no row before the first start"
    );
    let table = TableProgress {
        table_id: [1; 16],
        generation: 3,
        relation_oid: 16_400,
        boundary: vec![1, 2, 3],
        last_source: Some(SourcePoint {
            lsn: 0x1_0000_0A00,
            class: 1,
            ordinal: 4,
        }),
        copy: Some(CopyDone {
            lsn: 0x1_0000_0100,
            rows: 9,
        }),
    };
    let first = Progress {
        slot_epoch: 2,
        slot: "cdc_slot".into(),
        system: SystemId {
            system_id: u64::MAX,
            timeline: 1,
        },
        processed_through: 0x1_0000_0B00,
        tables: vec![table.clone()],
    };
    meta.record(&first)
        .await
        .expect("the relay writes its progress");
    let mut next = first.clone();
    next.processed_through = 0x1_0000_0C00;
    next.tables = vec![TableProgress {
        boundary: vec![9],
        last_source: Some(SourcePoint {
            lsn: 0x1_0000_0C00,
            class: 1,
            ordinal: 0,
        }),
        copy: None,
        ..table.clone()
    }];
    meta.record(&next).await.expect("second record");
    let read = meta.progress().await.expect("progress").expect("row");
    assert_eq!(read.processed_through, 0x1_0000_0C00);
    assert_eq!(read.system, first.system);
    assert_eq!(read.tables.len(), 1);
    assert_eq!(read.tables[0].boundary, vec![9]);
    assert_eq!(
        read.tables[0].copy,
        Some(CopyDone {
            lsn: 0x1_0000_0100,
            rows: 9
        }),
        "a record without a copy keeps the copy a record made earlier"
    );

    let mut stale = next.clone();
    stale.slot_epoch = 1;
    assert_eq!(
        meta.record(&stale).await,
        Err(CdcError::Permanent("stale epoch")),
        "an old relay must not overwrite a newer epoch"
    );
    assert_eq!(
        meta.progress()
            .await
            .expect("progress")
            .expect("row")
            .slot_epoch,
        2
    );

    let log_grants: bool = fx
        .owner
        .query_one(
            "SELECT bool_and(has_table_privilege($1, t, p)) FROM (VALUES \
             ('stair_meta.log_stream', 'SELECT'), ('stair_meta.log_progress', 'SELECT'), \
             ('stair_meta.log_counter', 'UPDATE'), ('stair_meta.log_entry', 'INSERT'), \
             ('stair_meta.log_file', 'INSERT')) AS g(t, p)",
            &[&fx.relay.user],
        )
        .await
        .expect("grants")
        .get(0);
    assert!(log_grants, "the relay appends and reads change log streams");
    fx.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn cdc_checks_refuse_what_u1_refuses_and_validate_clean_rows() {
    let fx = Fixture::create().await;
    fx.owner
        .batch_execute(
            "CREATE TABLE t (id varchar PRIMARY KEY, at timestamptz, v text); \
             INSERT INTO t VALUES ('a', now(), 'ok')",
        )
        .await
        .expect("table");
    let cols = [
        ("id", LogicalType::Varchar, false),
        ("at", LogicalType::Timestamptz, true),
        ("v", LogicalType::Text, true),
    ]
    .map(|(name, ty, nullable)| ColumnDdl {
        name: ColumnName::new(name),
        ty,
        nullable,
    });
    let key = [ColumnName::new("id")];
    let checks = render_cdc_checks(&relation("t"), &cols, &key, 2_048, 524_288).expect("checks");
    for check in &checks {
        fx.owner
            .batch_execute(check.add.sql())
            .await
            .expect("add NOT VALID");
    }
    for check in &checks {
        fx.owner
            .batch_execute(check.validate.sql())
            .await
            .expect("clean rows validate");
    }
    for bad in [
        "INSERT INTO t VALUES ('b', 'infinity', NULL)",
        "INSERT INTO t VALUES ('c', '-infinity', NULL)",
        "INSERT INTO t VALUES ('d', NULL, repeat('x', 524288))",
        "INSERT INTO t VALUES (repeat('k', 2049), NULL, NULL)",
    ] {
        let refused = fx.owner.batch_execute(bad).await.expect_err(bad);
        assert_eq!(
            refused.code().map(|code| code.code()),
            Some("23514"),
            "{bad}"
        );
    }
    fx.owner
        .batch_execute("INSERT INTO t VALUES (repeat('k', 2048), '0001-01-01', repeat('x', 1000))")
        .await
        .expect("a key of exactly 2048 bytes and the lowest timestamp are accepted");

    fx.owner
        .batch_execute("ALTER TABLE t DROP CONSTRAINT stair_cdc_ts_1; INSERT INTO t VALUES ('z', 'infinity', NULL)")
        .await
        .expect("an existing bad row");
    let failing = checks
        .iter()
        .find(|check| check.column.as_ref().is_some_and(|c| c.as_str() == "at"))
        .expect("timestamp check");
    fx.owner
        .batch_execute(failing.add.sql())
        .await
        .expect("add again NOT VALID");
    let refused = fx
        .owner
        .batch_execute(failing.validate.sql())
        .await
        .expect_err("validate fails on the existing infinity row");
    assert_eq!(refused.code().map(|code| code.code()), Some("23514"));
    fx.finish().await;
}

/// P13.11 ticket 3: the open limit and the lead gate of the relay's progress session.
mod p1311 {
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use futures::{StreamExt, TryStreamExt};
    use stair_bridge::cdc::{CdcMeta, Progress, Relation, SystemId, TableProgress};
    use stair_bridge::{LeadCheck, PgSession, SessionLead, WriteError};
    use tokio::time::sleep;

    use super::{Fixture, text};

    #[derive(Debug)]
    struct Refuses;

    #[async_trait]
    impl LeadCheck for Refuses {
        async fn admit(&self, _session: &mut PgSession) -> Result<(), WriteError> {
            self.leads().await
        }

        async fn leads(&self) -> Result<(), WriteError> {
            Err(WriteError::refused("not_leading"))
        }
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
    async fn a_refusing_check_gives_the_relay_no_session() {
        let fx = Fixture::create().await;
        let mut config = fx.relay.clone();
        config.lead = Some(SessionLead {
            name: "stair-controller/refused/1".to_owned(),
            check: Arc::new(Refuses),
        });
        assert!(CdcMeta::connect(&config).await.is_err());
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
    async fn a_progress_record_opens_with_the_limit() {
        let fx = Fixture::create().await;
        fx.owner
            .batch_execute(
                "CREATE TABLE p1311_seen (setting text); \
                 CREATE FUNCTION p1311_note() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER \
                 AS $$ BEGIN INSERT INTO public.p1311_seen VALUES \
                 (current_setting('idle_in_transaction_session_timeout')); RETURN NULL; END $$; \
                 CREATE TRIGGER p1311_progress AFTER INSERT ON stair_meta.cdc_table_progress \
                 FOR EACH ROW EXECUTE FUNCTION p1311_note()",
            )
            .await
            .expect("trigger");
        let mut meta = CdcMeta::connect(&fx.relay).await.expect("meta");
        meta.record(&Progress {
            slot_epoch: 1,
            slot: "p1311".into(),
            system: SystemId {
                system_id: 1,
                timeline: 1,
            },
            processed_through: 1,
            tables: vec![TableProgress {
                table_id: [1; 16],
                generation: 0,
                relation_oid: 16_400,
                boundary: vec![1],
                last_source: None,
                copy: None,
            }],
        })
        .await
        .expect("record");
        let setting: String = fx
            .owner
            .query_one("SELECT setting FROM p1311_seen", &[])
            .await
            .expect("seen")
            .get(0);
        assert_eq!(setting, "10s");
        drop(meta);
        fx.finish().await;
    }

    /// The server has sent every row long before this reader takes the second one. A COMMIT sent
    /// only after the last row would find the transaction ended by the limit.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
    async fn a_copy_outlives_a_reader_that_stalls_past_the_limit() {
        let fx = Fixture::create().await;
        fx.owner
            .batch_execute(&format!(
                "CREATE VIEW p1311_rows AS \
                 SELECT current_setting('idle_in_transaction_session_timeout') AS setting \
                 FROM generate_series(1, 1000); \
                 GRANT SELECT ON p1311_rows TO \"{}\"",
                fx.relay.user
            ))
            .await
            .expect("view");
        let mut exporter = fx.session(&fx.relay).await;
        let snapshot = exporter
            .create_slot("p1311_copy_tmp", true, false)
            .await
            .expect("slot")
            .snapshot
            .expect("snapshot");
        let mut meta = CdcMeta::connect(&fx.relay).await.expect("meta");
        {
            let view = Relation {
                schema: "public".into(),
                table: "p1311_rows".into(),
            };
            let columns = ["setting".to_owned()];
            let rows = meta
                .copy_rows(&snapshot, &view, &columns)
                .await
                .expect("copy");
            let mut rows = std::pin::pin!(rows);
            let first = rows.next().await.expect("a row").expect("first");
            assert_eq!(first.0[0], text("10s"));
            sleep(Duration::from_secs(12)).await;
            let rest: Vec<_> = rows.try_collect().await.expect("the copy commits");
            assert_eq!(rest.len(), 999);
        }
        drop((meta, exporter));
        fx.finish().await;
    }
}
