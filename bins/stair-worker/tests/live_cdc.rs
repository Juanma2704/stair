// SPDX-License-Identifier: Apache-2.0
//! V17: the relay against a real Postgres with `wal_level = logical`.
//!
//! One org database, one published table, the real relay (`run_cdc`) over a real PgLog. The
//! journey: insert, update with an unchanged TOAST column, delete, key change, then a kill
//! between the append and the record, and a restart. The stream must hold every change once.
//!
//! `lake_copy_*` (P12.48 V41): `orders` loses `from` and gets its first lake copy, while `audit`
//! beside it must keep reaching the lake. The test stands in for the controller with the
//! statements that the controller runs; the relay is the real one.
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@127.0.0.1:55432/postgres \
//!   cargo nextest run -p stair-worker -j 4 --run-ignored all -E 'binary(live_cdc)'
//! ```
//!
//! The test creates its own database and roles and drops them at the end.

#![cfg(feature = "cdc")]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use stair_bridge::provision::{
    ColumnDdl, LoginPassword, OrgRoles, PUBLISH_INSERT, PgRelation, render_cdc_checks,
    render_cdc_meta, render_meta, render_org_database, render_publication, render_publication_with,
    render_publish_keyless_relation, render_publish_relation, render_relay_role,
};
use stair_bridge::synced::{self, Owner, SyncColumn, SyncShape};
use stair_bridge::{
    ColumnName, LogicalType, ObjectName, PgConfig, PgLog, PgLogConfig, PgSchema, PgSession,
    S3Storage, Secret,
};
use stair_bridge::{SecretRef, SecretSource, SslMode};
use stair_codec::{
    Cell, ColumnId, Decoded, LakeColumn, LakeLayout, LakeType, LayoutSpec, Revision,
    SourcePosition, StreamKind, TableId, Value, decode,
};
use stair_control::{Credential, CredentialClient};
use stair_log::{
    AppendError, Appended, ConsumerId, LogAppend, LogError, LogRead, LogRecord, Partition,
    Position, ReadFrom, RecordStream, StreamId,
};
use stair_worker::{CdcConfig, OrgDbEndpoint, TaskError, run_cdc};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};
use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

const WAIT: Duration = Duration::from_secs(90);
const RELAY_PASSWORD: &str = "relay-secret-1";
const SECRET_NAME: &str = "relay_password";
const STREAM: &str = "acme.cdc.orders.g0";
const AUDIT_STREAM: &str = "acme.cdc.audit.g0";
const NOTES_BIG: &str = "(SELECT string_agg(md5(random()::text || g::text), '') \
                         FROM generate_series(1, 300) g)";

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

fn pg_log_config(database: PgConfig) -> PgLogConfig {
    PgLogConfig {
        database,
        bucket: "unused".to_owned(),
        prefix: "cdc".to_owned(),
        objects: S3Storage {
            region: Some("us-east-1".to_owned()),
            endpoint: None,
            path_style: false,
            credentials: None,
        },
        inline_max_bytes: 65_536,
        inline_cap_bytes: 1024 * 1024,
    }
}

fn column(id: u32, ty: LakeType, nullable: bool) -> LakeColumn {
    LakeColumn {
        id: ColumnId::new(id).unwrap(),
        ty,
        nullable,
        added_in: Revision::new(1).unwrap(),
        dropped_in: None,
    }
}

fn layout() -> LakeLayout {
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: Revision::new(1).unwrap(),
        stream: StreamKind::Cdc,
        columns: vec![
            column(1, LakeType::Bigint, false),
            column(2, LakeType::Text, true),
            column(3, LakeType::Bigint, true),
        ],
        key: vec![ColumnId::new(1).unwrap()],
        record_id_inputs: Vec::new(),
    })
    .unwrap()
}

/// A keyless table `audit (id, v)`: no declared key, so its records are keyed by source position.
fn keyless_layout() -> LakeLayout {
    LakeLayout::new(LayoutSpec {
        table: TableId([8; 16]),
        revision: Revision::new(1).unwrap(),
        stream: StreamKind::Cdc,
        columns: vec![
            column(1, LakeType::Bigint, true),
            column(2, LakeType::Text, true),
        ],
        key: Vec::new(),
        record_id_inputs: Vec::new(),
    })
    .unwrap()
}

fn orders_table() -> serde_json::Value {
    serde_json::json!({
        "table_id": TableId([7; 16]),
        "relation": { "schema": "public", "table": "orders" },
        "columns": [
            { "id": 1, "name": "id" },
            { "id": 2, "name": "notes" },
            { "id": 3, "name": "qty" }
        ],
        "layouts": [layout()],
        "generation": 0,
        "stream": STREAM,
        "copy": "Done"
    })
}

fn audit_table() -> serde_json::Value {
    serde_json::json!({
        "table_id": TableId([8; 16]),
        "relation": { "schema": "public", "table": "audit" },
        "columns": [{ "id": 1, "name": "id" }, { "id": 2, "name": "v" }],
        "layouts": [keyless_layout()],
        "generation": 0,
        "stream": AUDIT_STREAM,
        "copy": "Done"
    })
}

/// Slots are cluster-wide, so each test process names its own.
fn slot_name() -> String {
    format!("stair_cdc_live_{}", std::process::id())
}

fn relay_config(database: &str, role: &str) -> CdcConfig {
    config_of(database, role, vec![orders_table()])
}

fn config_of(database: &str, role: &str, tables: Vec<serde_json::Value>) -> CdcConfig {
    serde_json::from_value(serde_json::json!({
        "org": "acme",
        "database": database,
        "role": role,
        "password": SecretRef::named(SECRET_NAME),
        "slot": slot_name(),
        "publications": { "main": "stair_cdc_live", "insert": "stair_cdc_live_ins" },
        "slot_epoch": 0,
        "tables": tables
    }))
    .expect("relay config")
}

/// The relay's log, which can end the relay right after an append lands: the crash between the
/// append and the record (CDC-L1).
struct CrashAfterAppend {
    inner: PgLog,
    cancel: CancellationToken,
    armed: AtomicBool,
}

#[async_trait]
impl LogAppend for CrashAfterAppend {
    async fn append(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
    ) -> Vec<Result<Appended, AppendError>> {
        let done = self.inner.append(stream, records).await;
        if self.armed.swap(false, Ordering::SeqCst) {
            self.cancel.cancel();
        }
        done
    }

    fn boundary_at(&self, stream: &StreamId, next: i64) -> Result<Position, LogError> {
        self.inner.boundary_at(stream, next)
    }
}

#[async_trait]
impl LogRead for CrashAfterAppend {
    async fn read(
        &self,
        stream: &StreamId,
        partition: Partition,
        from: ReadFrom,
    ) -> Result<RecordStream, LogError> {
        self.inner.read(stream, partition, from).await
    }

    async fn start_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.inner.start_positions(stream).await
    }

    async fn end_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.inner.end_positions(stream).await
    }

    async fn report_progress(
        &self,
        consumer: &ConsumerId,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<(), LogError> {
        self.inner
            .report_progress(consumer, stream, partition, boundary)
            .await
    }

    fn chained(&self) -> bool {
        self.inner.chained()
    }
}

struct Live {
    admin: Client,
    owner: Client,
    database: String,
    relay_role: String,
    relay_pg: PgConfig,
    secrets: SecretSource,
    secrets_dir: std::path::PathBuf,
    endpoint: OrgDbEndpoint,
    reader: PgLog,
    roles: OrgRoles,
    /// The owning role in the org database, for the controller's statements.
    superuser: PgConfig,
}

impl Live {
    async fn create() -> Self {
        let url = std::env::var("SERVING_POSTGRES_URL").expect("blocked: set SERVING_POSTGRES_URL");
        let base = PgConfig::from_url(&url).expect("SERVING_POSTGRES_URL");
        let admin = connect(&base).await;
        let database = format!("cdc_live_{}", std::process::id());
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
        let relay_role = format!("{database}_relay");
        admin
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
            ))
            .await
            .expect("clean database");
        admin
            .batch_execute(render_org_database(&database).expect("ddl").sql())
            .await
            .expect("create database");
        admin
            .batch_execute(&format!(
                "DROP ROLE IF EXISTS \"{w}\", \"{a}\", \"{r}\"; \
                 CREATE ROLE \"{w}\" LOGIN; CREATE ROLE \"{a}\" LOGIN",
                w = roles.writer,
                a = roles.table_api,
                r = relay_role
            ))
            .await
            .expect("roles");
        for statement in render_relay_role(
            &database,
            &relay_role,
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
        let owner = connect(&superuser).await;
        for statement in render_meta(&roles).expect("meta") {
            owner
                .batch_execute(statement.sql())
                .await
                .expect("meta DDL");
        }
        for statement in render_cdc_meta(&relay_role).expect("cdc meta") {
            owner.batch_execute(statement.sql()).await.expect("cdc DDL");
        }
        owner
            .batch_execute(
                "CREATE TABLE orders (id bigint PRIMARY KEY, notes text, qty bigint); \
                 CREATE TABLE audit (id bigint, v text)",
            )
            .await
            .expect("tables");
        owner
            .batch_execute(render_publication("stair_cdc_live").expect("pub").sql())
            .await
            .expect("publication");
        let relation = PgRelation {
            schema: PgSchema::public(),
            table: ObjectName::new("orders"),
        };
        for statement in
            render_publish_relation("stair_cdc_live", &relation, &relay_role).expect("publish")
        {
            owner
                .batch_execute(statement.sql())
                .await
                .expect("publish DDL");
        }
        owner
            .batch_execute(
                render_publication_with("stair_cdc_live_ins", PUBLISH_INSERT)
                    .expect("insert pub")
                    .sql(),
            )
            .await
            .expect("insert publication");
        let audit = PgRelation {
            schema: PgSchema::public(),
            table: ObjectName::new("audit"),
        };
        for statement in render_publish_keyless_relation("stair_cdc_live_ins", &audit, &relay_role)
            .expect("publish keyless")
        {
            owner
                .batch_execute(statement.sql())
                .await
                .expect("keyless publish DDL");
        }

        // The statements `render_log_stream` renders, with the stream as a bound parameter.
        for stream in [STREAM, AUDIT_STREAM] {
            owner
                .execute(
                    "INSERT INTO stair_meta.log_stream (stream, instance) \
                     VALUES ($1::text, uuid_send(gen_random_uuid())) ON CONFLICT DO NOTHING",
                    &[&stream],
                )
                .await
                .expect("log stream");
            owner
                .execute(
                    "INSERT INTO stair_meta.log_counter (stream, partition, next_seq, \
                     start_seq, inline_bytes) VALUES ($1::text, 0, 0, 0, 0) \
                     ON CONFLICT DO NOTHING",
                    &[&stream],
                )
                .await
                .expect("log counter");
        }
        let operator = PgLog::connect(pg_log_config(superuser.clone()))
            .await
            .expect("operator log");

        let secrets_dir =
            std::env::temp_dir().join(format!("cdc_live_secrets_{}", std::process::id()));
        std::fs::create_dir_all(&secrets_dir).expect("secrets dir");
        std::fs::write(secrets_dir.join(SECRET_NAME), RELAY_PASSWORD).expect("secret");
        let mut relay_pg = superuser.clone();
        relay_pg.user = relay_role.clone();
        relay_pg.password = Secret::new(RELAY_PASSWORD.to_owned());
        Self {
            admin,
            owner,
            endpoint: OrgDbEndpoint {
                host: base.host.clone(),
                port: base.port,
                ssl_mode: SslMode::Disabled,
            },
            secrets: SecretSource::with_root(&secrets_dir),
            secrets_dir,
            reader: operator,
            database,
            relay_role,
            relay_pg,
            roles,
            superuser,
        }
    }

    async fn relay_log(&self) -> PgLog {
        PgLog::connect(pg_log_config(self.relay_pg.clone()))
            .await
            .expect("relay log")
    }

    fn spawn<L: LogAppend + LogRead>(
        &self,
        log: Arc<L>,
        cancel: CancellationToken,
    ) -> JoinHandle<Result<(), TaskError>> {
        self.spawn_config(relay_config(&self.database, &self.relay_role), log, cancel)
    }

    fn spawn_config<L: LogAppend + LogRead>(
        &self,
        config: CdcConfig,
        log: Arc<L>,
        cancel: CancellationToken,
    ) -> JoinHandle<Result<(), TaskError>> {
        let endpoint = self.endpoint.clone();
        let secrets = self.secrets.clone();
        let credentials = CredentialClient::new(
            Channel::from_static("http://127.0.0.1:1").connect_lazy(),
            Credential::new("boot".to_owned()),
        );
        tokio::spawn(async move {
            run_cdc(log, config, &endpoint, &credentials, &secrets, cancel).await
        })
    }

    async fn until<F: std::future::Future<Output = bool>>(
        &self,
        what: &str,
        mut probe: impl FnMut() -> F,
    ) {
        let deadline = Instant::now() + WAIT;
        while !probe().await {
            assert!(Instant::now() < deadline, "timed out: {what}");
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn slot_exists(&self) -> bool {
        self.owner
            .query_opt(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1 \
                 AND database = current_database()",
                &[&slot_name()],
            )
            .await
            .expect("slot query")
            .is_some()
    }

    /// The first start copied the table and recorded it: from here the relay only streams.
    async fn first_copy_recorded(&self) -> bool {
        self.owner
            .query_opt("SELECT 1 FROM stair_meta.cdc_table_progress", &[])
            .await
            .expect("table progress")
            .is_some()
    }

    async fn wal_now(&self) -> String {
        self.owner
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await
            .expect("wal lsn")
            .get(0)
    }

    async fn processed_at_least(&self, lsn: &str) -> bool {
        self.owner
            .query_opt(
                "SELECT processed_through >= $1::text::pg_lsn FROM stair_meta.cdc_progress",
                &[&lsn],
            )
            .await
            .expect("progress")
            .is_some_and(|row| row.get(0))
    }

    /// The last source position the table row records.
    async fn recorded_source(&self) -> Option<String> {
        self.owner
            .query_opt(
                "SELECT last_lsn::text || '/' || last_ordinal FROM stair_meta.cdc_table_progress",
                &[],
            )
            .await
            .expect("table progress")
            .and_then(|row| row.get(0))
    }

    async fn processed_through(&self) -> Option<String> {
        self.owner
            .query_opt(
                "SELECT processed_through::text FROM stair_meta.cdc_progress",
                &[],
            )
            .await
            .expect("progress")
            .map(|row| row.get(0))
    }

    /// Every record of the orders stream, in order.
    async fn records(&self) -> Vec<(Decoded, SourcePosition)> {
        self.records_of(STREAM, &layout()).await
    }

    /// Every record of `stream`, in order, decoded with `layout`.
    async fn records_of(
        &self,
        stream: &str,
        layout: &LakeLayout,
    ) -> Vec<(Decoded, SourcePosition)> {
        use futures::StreamExt;
        let stream = StreamId::new(stream);
        let end = self
            .reader
            .end_positions(&stream)
            .await
            .expect("end")
            .remove(0)
            .1;
        let start = self
            .reader
            .start_positions(&stream)
            .await
            .expect("start")
            .remove(0)
            .1;
        if start.compare(&end).expect("same instance").is_ge() {
            return Vec::new();
        }
        let mut records = self
            .reader
            .read(&stream, Partition::new(0), ReadFrom::Start)
            .await
            .expect("read");
        let mut out = Vec::new();
        while let Some(record) = records.next().await {
            let record = record.expect("record");
            let decoded = decode(layout, &record.key, record.value.as_deref()).expect("decode");
            let source = match &decoded {
                Decoded::Put { source, .. } | Decoded::Delete { source, .. } => {
                    source.expect("a cdc record has a source")
                }
            };
            let last = record.next.compare(&end).expect("same instance").is_ge();
            out.push((decoded, source));
            if last {
                break;
            }
        }
        out
    }

    /// The keyless table's records, once there are at least `count`.
    async fn until_audit_records(&self, count: usize) -> Vec<(Decoded, SourcePosition)> {
        let deadline = Instant::now() + WAIT;
        loop {
            let have = self.records_of(AUDIT_STREAM, &keyless_layout()).await;
            if have.len() >= count {
                return have;
            }
            assert!(
                Instant::now() < deadline,
                "timed out: {count} audit records"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn until_records(&self, count: usize) {
        let deadline = Instant::now() + WAIT;
        loop {
            let have = self.records().await.len();
            if have >= count {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out: {count} records, have {have}, progress {:?}",
                self.processed_through().await
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn finish(self) {
        let Self {
            admin,
            owner,
            database,
            reader,
            secrets_dir,
            ..
        } = self;
        drop(reader);
        let slot_exists = || async {
            owner
                .query_opt(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1 \
                 AND database = current_database()",
                    &[&slot_name()],
                )
                .await
                .expect("slot query")
                .is_some()
        };
        for _ in 0..50 {
            if owner
                .execute("SELECT pg_drop_replication_slot($1)", &[&slot_name()])
                .await
                .is_ok()
                || !slot_exists().await
            {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        drop(owner);
        let _ = admin
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
            ))
            .await;
        let _ = admin
            .batch_execute(&format!(
                "DROP ROLE IF EXISTS \"{database}_writer\", \"{database}_api\", \"{database}_relay\""
            ))
            .await;
        let _ = std::fs::remove_dir_all(&secrets_dir);
    }
}

type Row = (Option<String>, Option<i64>);

/// The mirror's rows: puts upsert by key, deletes remove.
fn fold(records: &[(Decoded, SourcePosition)]) -> BTreeMap<i64, Row> {
    let id = ColumnId::new(1).unwrap();
    let key_of = |cells: &[Cell]| match cells.iter().find(|c| c.column == id).map(|c| &c.value) {
        Some(Value::Bigint(n)) => *n,
        other => panic!("a key cell is a bigint: {other:?}"),
    };
    let mut rows = BTreeMap::new();
    for (decoded, _) in records {
        match decoded {
            Decoded::Put { cells, .. } => {
                let text = cells.iter().find_map(|c| match (&c.value, c.column.get()) {
                    (Value::Text(t), 2) => Some(t.clone()),
                    _ => None,
                });
                let qty = cells.iter().find_map(|c| match (&c.value, c.column.get()) {
                    (Value::Bigint(n), 3) => Some(*n),
                    _ => None,
                });
                rows.insert(key_of(cells), (text, qty));
            }
            Decoded::Delete { key, .. } => {
                rows.remove(&key_of(key));
            }
        }
    }
    rows
}

async fn table_rows(client: &Client) -> BTreeMap<i64, Row> {
    client
        .query("SELECT id, notes, qty FROM orders", &[])
        .await
        .expect("rows")
        .into_iter()
        .map(|row| (row.get(0), (row.get(1), row.get(2))))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn v17_the_stream_holds_every_change_once_across_a_kill_between_append_and_record() {
    let live = Live::create().await;

    // Relay A: first start, then four transactions.
    let cancel_a = CancellationToken::new();
    let relay_a = live.spawn(Arc::new(live.relay_log().await), cancel_a.clone());
    live.until("the first copy is recorded", || async {
        live.first_copy_recorded().await
    })
    .await;
    live.owner
        .batch_execute(&format!(
            "INSERT INTO orders VALUES (1, 'one', 10), (2, {NOTES_BIG}, 20)"
        ))
        .await
        .expect("insert");
    // The update changes `qty` only: `notes` is TOASTed, so pgoutput sends it unchanged.
    live.owner
        .batch_execute("UPDATE orders SET qty = 21 WHERE id = 2")
        .await
        .expect("update");
    live.owner
        .batch_execute("DELETE FROM orders WHERE id = 1")
        .await
        .expect("delete");
    live.owner
        .batch_execute("UPDATE orders SET id = 3 WHERE id = 2")
        .await
        .expect("key change");
    let mut relay_a = relay_a;
    tokio::select! {
        () = live.until_records(6) => {}
        ended = &mut relay_a => panic!("relay A ended early: {ended:?}"),
    }
    cancel_a.cancel();
    relay_a.await.expect("join").expect("relay A stops clean");
    let before = live.recorded_source().await.expect("table progress row");

    // Relay B appends one transaction and is killed before it records.
    let cancel_b = CancellationToken::new();
    let crashing = Arc::new(CrashAfterAppend {
        inner: live.relay_log().await,
        cancel: cancel_b.clone(),
        armed: AtomicBool::new(true),
    });
    live.owner
        .batch_execute("INSERT INTO orders VALUES (4, 'four', 40)")
        .await
        .expect("insert 4");
    let relay_b = live.spawn(crashing, cancel_b);
    timeout(WAIT, relay_b)
        .await
        .expect("B ends")
        .expect("join")
        .expect("B is cancelled, not failed");
    assert_eq!(live.records().await.len(), 7, "the append landed");
    assert_eq!(
        live.recorded_source().await.expect("table progress row"),
        before,
        "the record did not commit"
    );
    let insert_four = live.wal_now().await;

    // Relay C replays the transaction from the slot and appends nothing for it.
    let cancel_c = CancellationToken::new();
    let relay_c = live.spawn(Arc::new(live.relay_log().await), cancel_c.clone());
    live.until("C records the replayed transaction", || async {
        live.processed_at_least(&insert_four).await
    })
    .await;
    assert_eq!(
        live.records().await.len(),
        7,
        "no duplicate after the replay"
    );
    live.owner
        .batch_execute("INSERT INTO orders VALUES (5, 'five', 50)")
        .await
        .expect("insert 5");
    live.until_records(8).await;
    live.until("the slot acks what is recorded", || async {
        let flushed: String = live
            .owner
            .query_one(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots \
                 WHERE slot_name = $1 \
                 AND database = current_database()",
                &[&slot_name()],
            )
            .await
            .expect("slot")
            .get(0);
        Some(flushed) == live.processed_through().await
    })
    .await;
    cancel_c.cancel();
    relay_c.await.expect("join").expect("relay C stops clean");

    let records = live.records().await;
    assert_eq!(records.len(), 8, "every change once: no duplicate, no gap");
    let sources: Vec<_> = records.iter().map(|(_, s)| *s).collect();
    assert!(
        sources.windows(2).all(|pair| pair[0] < pair[1]),
        "source positions strictly increase (CDC-L3): {sources:?}"
    );
    assert_eq!(
        fold(&records),
        table_rows(&live.owner).await,
        "folding the stream gives the table, TOAST column included"
    );
    live.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn a_first_start_copies_the_rows_committed_before_its_slot_existed() {
    let live = Live::create().await;
    // The generation is `Done` (it started empty), and two rows land before the relay's slot.
    live.owner
        .batch_execute("INSERT INTO orders VALUES (1, 'one', 10), (2, 'two', 20)")
        .await
        .expect("insert before the slot");
    let cancel = CancellationToken::new();
    let mut relay = live.spawn(Arc::new(live.relay_log().await), cancel.clone());
    live.until("the slot exists", || async { live.slot_exists().await })
        .await;
    live.owner
        .batch_execute("INSERT INTO orders VALUES (3, 'three', 30)")
        .await
        .expect("insert after the slot");
    tokio::select! {
        () = live.until_records(3) => {}
        ended = &mut relay => panic!("the relay ended early: {ended:?}"),
    }
    cancel.cancel();
    relay.await.expect("join").expect("the relay stops clean");
    assert_eq!(
        fold(&live.records().await),
        table_rows(&live.owner).await,
        "the stream holds the rows from before the slot and the one after it"
    );
    live.finish().await;
}

/// V22 and V23's journey: a keyless table beside a keyed one, one slot over both publications.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn keyless_insert_reaches_the_log_once_update_and_delete_reach_nothing_and_truncate_rebuilds()
{
    let live = Live::create().await;
    let cancel = CancellationToken::new();
    let mut relay = live.spawn_config(
        config_of(
            &live.database,
            &live.relay_role,
            vec![orders_table(), audit_table()],
        ),
        Arc::new(live.relay_log().await),
        cancel.clone(),
    );
    live.until("both first copies are recorded", || async {
        live.owner
            .query_one("SELECT count(*) FROM stair_meta.cdc_table_progress", &[])
            .await
            .expect("table progress")
            .get::<_, i64>(0)
            == 2
    })
    .await;

    live.owner
        .batch_execute(
            "INSERT INTO audit VALUES (1, 'a'), (1, 'a'), (2, 'c'); \
             INSERT INTO orders VALUES (1, 'one', 10)",
        )
        .await
        .expect("inserts");
    live.until_audit_records(3).await;

    // The app's UPDATE and DELETE of keyless rows succeed in Postgres and reach nothing.
    live.owner
        .batch_execute("UPDATE audit SET v = 'b' WHERE id = 1")
        .await
        .expect("a keyless update succeeds");
    live.owner
        .batch_execute("DELETE FROM audit WHERE id = 2")
        .await
        .expect("a keyless delete succeeds");
    live.owner
        .batch_execute("UPDATE orders SET qty = 11 WHERE id = 1")
        .await
        .expect("keyed update");
    let after = live.wal_now().await;
    live.until("the relay passes the keyless update and delete", || async {
        live.processed_at_least(&after).await
    })
    .await;
    assert!(
        !relay.is_finished(),
        "the relay is still streaming: {relay:?}"
    );

    let audit = live.until_audit_records(3).await;
    assert_eq!(
        audit.len(),
        3,
        "one record per insert, none for update or delete"
    );
    let values: Vec<_> = audit
        .iter()
        .map(|(decoded, _)| match decoded {
            Decoded::Put { cells, .. } => cells
                .iter()
                .find_map(|c| match &c.value {
                    Value::Text(t) => Some(t.clone()),
                    _ => None,
                })
                .expect("a text cell"),
            Decoded::Delete { .. } => panic!("a keyless table never gets a delete"),
        })
        .collect();
    assert_eq!(
        values,
        ["a", "a", "c"],
        "the log keeps the rows as inserted"
    );
    let sources: Vec<_> = audit.iter().map(|(_, s)| *s).collect();
    assert!(sources.windows(2).all(|pair| pair[0] < pair[1]));
    live.until_records(2).await;
    assert_eq!(
        fold(&live.records().await),
        table_rows(&live.owner).await,
        "the keyed table is unchanged beside it"
    );

    live.owner
        .batch_execute("TRUNCATE audit")
        .await
        .expect("truncate");
    let ended = timeout(WAIT, &mut relay)
        .await
        .expect("the truncate stops the relay")
        .expect("join");
    let err = ended.expect_err("a truncate is a rebuild, not a clean stop");
    assert!(err.to_string().contains("Truncate"), "{err}");
    let requests: i64 = live
        .owner
        .query_one(
            "SELECT count(*) FROM stair_meta.cdc_request WHERE reason = 'Truncate'",
            &[],
        )
        .await
        .expect("requests")
        .get(0);
    assert_eq!(requests, 1);
    live.finish().await;
}

/// V23: before PostgreSQL 15 an unpublished table's transaction arrives as an empty Begin and
/// Commit pair. It moves `processed_through` and appends nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn keyless_empty_transactions_advance_processed_through_and_append_nothing() {
    let live = Live::create().await;
    let cancel = CancellationToken::new();
    let mut relay = live.spawn(Arc::new(live.relay_log().await), cancel.clone());
    live.until("the first copy is recorded", || async {
        live.first_copy_recorded().await
    })
    .await;
    live.owner
        .batch_execute("CREATE TABLE unpublished (x int); INSERT INTO unpublished VALUES (1)")
        .await
        .expect("unpublished change");
    let after = live.wal_now().await;
    tokio::select! {
        () = live.until("the empty transaction is recorded", || async {
            live.processed_at_least(&after).await
        }) => {}
        ended = &mut relay => panic!("the relay ended early: {ended:?}"),
    }
    assert!(live.records().await.is_empty(), "nothing is appended");
    cancel.cancel();
    relay.await.expect("join").expect("the relay stops clean");
    live.finish().await;
}

// ---- Synced tables (P12.48) ----------------------------------------------------------------

/// What CDC allows of one record and of one key here; far below a relay's own limit.
const MAX_RECORD: usize = 4096;
const MAX_KEY: usize = 1024;

/// How long a change of the other table may take to reach the lake (V17).
const A_MINUTE: Duration = Duration::from_secs(60);

fn orders_relation() -> PgRelation {
    PgRelation {
        schema: PgSchema::public(),
        table: ObjectName::new("orders"),
    }
}

/// `orders` with `from`: `id` is the key, `notes` the pipeline's, `qty` the author's.
fn orders_shape() -> SyncShape {
    let column = |id, name: &str, ty, owner| SyncColumn {
        id,
        name: ColumnName::new(name),
        ty,
        owner,
        returned: owner != Owner::Own,
    };
    SyncShape {
        table_id: [7; 16],
        relation: orders_relation(),
        columns: vec![
            column(1, "id", LogicalType::BigInt, Owner::Key),
            column(2, "notes", LogicalType::Text, Owner::Pipeline),
            column(3, "qty", LogicalType::BigInt, Owner::Own),
        ],
    }
}

/// `orders` as a config lists it when it joins CDC with its rows: with a copy to take.
fn orders_copy() -> serde_json::Value {
    let mut table = orders_table();
    table["copy"] = "Pending".into();
    table
}

/// One running relay.
struct Relay {
    cancel: CancellationToken,
    task: JoinHandle<Result<(), TaskError>>,
}

impl Relay {
    async fn stop(self) {
        assert!(
            !self.task.is_finished(),
            "the relay ended on its own: {:?}",
            self.task.await
        );
        self.cancel.cancel();
        self.task
            .await
            .expect("join")
            .expect("the relay stops clean");
    }
}

impl Live {
    async fn start(&self, tables: Vec<serde_json::Value>) -> Relay {
        let cancel = CancellationToken::new();
        let config = config_of(&self.database, &self.relay_role, tables);
        let task = self.spawn_config(config, Arc::new(self.relay_log().await), cancel.clone());
        Relay { cancel, task }
    }

    async fn session(&self) -> PgSession {
        self.superuser.connect().await.expect("owner session")
    }

    async fn sql(&self, sql: &str) {
        self.owner
            .batch_execute(sql)
            .await
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }

    /// E2's first half. `Err` holds the SQLSTATE.
    async fn takes_down(&self) -> Result<(), String> {
        let mut session = self.session().await;
        session.begin().await.expect("begin");
        let taken = synced::take_down(&mut session, [7; 16], &orders_relation(), &self.roles).await;
        if taken.is_ok() {
            session.commit().await.expect("commit");
        } else {
            session.rollback().await.expect("rollback");
        }
        session.close().await;
        taken.map_err(|err| err.sqlstate().to_owned())
    }

    /// E2's second half: the publication and the CHECKs, as step 5 writes them.
    async fn joins(&self) {
        let publish =
            render_publish_relation("stair_cdc_live", &orders_relation(), &self.relay_role)
                .expect("publish");
        self.sql("BEGIN").await;
        for statement in publish {
            self.sql(statement.sql()).await;
        }
        let columns: Vec<ColumnDdl> = orders_shape()
            .columns
            .into_iter()
            .map(|column| ColumnDdl {
                nullable: column.owner != Owner::Key,
                name: column.name,
                ty: column.ty,
            })
            .collect();
        let key = [ColumnName::new("id")];
        let checks = render_cdc_checks(&orders_relation(), &columns, &key, MAX_KEY, MAX_RECORD)
            .expect("checks");
        for check in checks {
            self.sql(check.add.sql()).await;
            self.sql(check.validate.sql()).await;
        }
        self.sql("COMMIT").await;
    }

    /// A change of `audit` reaches its stream within a minute, and the relay runs on (V17).
    async fn audit_reaches(&self, value: &str, relay: &Relay) {
        self.sql(&format!("INSERT INTO audit VALUES (1, '{value}')"))
            .await;
        let holds = async {
            loop {
                let records = self.records_of(AUDIT_STREAM, &keyless_layout()).await;
                let found = records.iter().any(|(decoded, _)| {
                    matches!(decoded, Decoded::Put { cells, .. } if cells.iter().any(
                        |cell| matches!(&cell.value, Value::Text(text) if text == value)))
                });
                if found {
                    return;
                }
                assert!(!relay.task.is_finished(), "the relay ended: {value}");
                sleep(Duration::from_millis(100)).await;
            }
        };
        timeout(A_MINUTE, holds)
            .await
            .unwrap_or_else(|_| panic!("`{value}` did not reach the lake"));
    }

    /// The lake copy comes to equal the table (V18).
    async fn copy_equals_the_table(&self) {
        let table = table_rows(&self.owner).await;
        let deadline = Instant::now() + WAIT;
        loop {
            let copy = fold(&self.records_of(STREAM, &layout()).await);
            if copy == table {
                return;
            }
            assert!(Instant::now() < deadline, "{copy:?} != {table:?}");
            sleep(Duration::from_millis(100)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SERVING_POSTGRES_URL with wal_level = logical"]
async fn lake_copy_from_goes_while_written_and_the_copy_comes_to_equal_the_table() {
    let live = Live::create().await;
    // `orders` has had `from` since it was made, so it never had a lake copy.
    live.sql(&format!(
        "ALTER PUBLICATION stair_cdc_live DROP TABLE orders; \
         ALTER TABLE orders REPLICA IDENTITY DEFAULT; \
         REVOKE SELECT ON orders FROM \"{}\"",
        live.relay_role
    ))
    .await;
    let mut session = live.session().await;
    session.begin().await.expect("begin");
    synced::prepare(&mut session, &orders_shape(), &live.roles)
        .await
        .expect("store");
    session.commit().await.expect("commit");
    session.close().await;
    live.sql("INSERT INTO orders VALUES (1, 'one', 10)").await;
    let relay = live.start(vec![audit_table()]).await;
    live.audit_reaches("started", &relay).await;

    // The document has lost `from`. A write that is open holds the take down back.
    let mut writer = live.session().await;
    writer.begin().await.expect("begin");
    writer
        .execute("INSERT INTO orders VALUES (2, 'two', 20)")
        .await
        .expect("an open write");
    assert_eq!(live.takes_down().await, Err("55P03".to_owned()));
    writer.commit().await.expect("commit");
    writer.close().await;
    live.takes_down().await.expect("takes down");
    // Stopped here, the same document finds no row and lists the table for the relay.
    live.audit_reaches("taken down", &relay).await;
    relay.stop().await;

    // Stopped here, the config lists a table that is not published yet: the relay cannot copy
    // it, and ends.
    let relay = live.start(vec![orders_copy(), audit_table()]).await;
    let ended = timeout(WAIT, relay.task)
        .await
        .expect("ends")
        .expect("join");
    assert!(ended.is_err(), "{ended:?}");
    live.sql("UPDATE orders SET notes = 'while it waited' WHERE id = 1")
        .await;

    // The same document publishes it, and the relay copies it.
    live.joins().await;
    let relay = live.start(vec![orders_copy(), audit_table()]).await;
    live.copy_equals_the_table().await;
    live.audit_reaches("copied", &relay).await;
    live.sql(
        "UPDATE orders SET qty = 31 WHERE id = 1; DELETE FROM orders WHERE id = 2; \
         INSERT INTO orders VALUES (3, 'three', 30)",
    )
    .await;
    live.copy_equals_the_table().await;
    live.audit_reaches("flowing", &relay).await;

    relay.stop().await;
    live.finish().await;
}
