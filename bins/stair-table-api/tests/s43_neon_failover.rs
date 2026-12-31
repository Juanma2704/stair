// SPDX-License-Identifier: Apache-2.0
//! S43 Operational (V46, program § 8.3, `#[ignore]`): the Neon primary dies during keyed
//! Table API transactions.
//!
//! The operator provides a disposable Neon pair and the two commands that take its primary
//! down and bring it back; the harness starts and stops nothing else. An unset variable is
//! `blocked` (the test panics), never a pass. Run one thread at a time:
//!
//! ```text
//! STAIR_S43_NEON_URL='postgres://user:pw@ep-x.neon.tech:5432/db?sslmode=require' \
//! STAIR_S43_KILL_PRIMARY_CMD='<shell command that kills the primary compute>' \
//! STAIR_S43_RESTORE_PRIMARY_CMD='<shell command that restores it>' \
//!   cargo test -p stair-table-api --test s43_neon_failover -j 2 -- --ignored --test-threads=1
//! ```
//!
//! * `STAIR_S43_NEON_URL`: the pair's endpoint, the one address the Table API and the checks
//!   use before and after the failover. `sslmode=require` turns TLS on.
//! * `STAIR_S43_KILL_PRIMARY_CMD` and `STAIR_S43_RESTORE_PRIMARY_CMD`: run with `sh -c`, once
//!   each. They may hold credentials, so the test never prints them. The restore command also
//!   runs if the test panics after the kill.
//!
//! The router, `TableService` and the org database are real. The directory is an in-process
//! fake and the log is `MemLog` (no row here writes a Lake table). The test creates one schema
//! in the pair's database and drops it at the end. The CDC half of S43 is out of Stage 1.
//! `PROBE` lines on stdout carry the counts; the unkeyed ones are not asserted.

use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use stair_bridge::{PgConfig, PgSession, SecretSource};
use stair_codec::WriteMode;
use stair_log::MemLog;
use stair_table::{
    AuthMode, Bounds, ColumnDecl, ColumnName, LogFormat, OrgDatabases, OrgId, Page, PgRelation,
    PhysicalTableId, ResolvedTable, SecretRef, TableDirectory, TableError, TableName, TableService,
    TableShape, TableSummary,
};
use stair_table_api::logs::SharedLog;
use stair_table_api::rest::{AppState, stage::Stage};
use stair_table_api::{Limits, router};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const URL_ENV: &str = "STAIR_S43_NEON_URL";
const KILL_ENV: &str = "STAIR_S43_KILL_PRIMARY_CMD";
const RESTORE_ENV: &str = "STAIR_S43_RESTORE_PRIMARY_CMD";
const REVISION: u64 = 7;
const WORKERS: i64 = 4;
const ID_STRIDE: i64 = 1_000_000;
const UNKEYED_EVERY: i64 = 5;
const WARM_ACKS: usize = 20;
const OUTAGE: Duration = Duration::from_secs(5);
const RECOVERY_ACKS: usize = 5;
const WAIT_LIMIT: Duration = Duration::from_secs(120);
const REPLAY_ATTEMPTS: u32 = 30;
const ID_CHUNK: usize = 500;

fn required(var: &str) -> String {
    std::env::var(var)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("blocked: the operator must set {var}"))
}

fn run_shell(command: &str) -> std::io::Result<std::process::ExitStatus> {
    Command::new("sh").arg("-c").arg(command).status()
}

/// The primary is down between `start` and `end`. Dropping it unended still restores it.
struct Outage {
    restore: String,
    restored: bool,
}

impl Outage {
    async fn start(kill: String, restore: String) -> Self {
        let outage = Self {
            restore,
            restored: false,
        };
        let status = tokio::task::spawn_blocking(move || run_shell(&kill))
            .await
            .expect("kill task")
            .expect("run the kill command");
        assert!(status.success(), "the kill command exited with {status}");
        outage
    }

    async fn end(mut self) {
        let restore = self.restore.clone();
        let status = tokio::task::spawn_blocking(move || run_shell(&restore))
            .await
            .expect("restore task")
            .expect("run the restore command");
        self.restored = true;
        assert!(status.success(), "the restore command exited with {status}");
    }
}

impl Drop for Outage {
    fn drop(&mut self) {
        if !self.restored {
            let _ = run_shell(&self.restore);
        }
    }
}

// ------------------------------------------------------------------ directory

struct Dir {
    tag: String,
}

fn decl(name: &str, data_type: &str, nullable: bool) -> ColumnDecl {
    ColumnDecl {
        name: ColumnName::new(name),
        data_type: data_type.to_owned(),
        nullable,
        column_id: 0,
    }
}

#[async_trait]
impl TableDirectory for Dir {
    async fn resolve(&self, org: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError> {
        if name.as_str() != "items" {
            return Err(TableError::NotFound);
        }
        Ok(ResolvedTable {
            engine_owned: false,
            org: org.clone(),
            name: name.clone(),
            physical: PhysicalTableId::new(format!("{}-items-0", self.tag)),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: REVISION,
            columns: vec![decl("id", "bigint", false), decl("label", "varchar", true)],
            key: vec![ColumnName::new("id")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: self.tag.clone(),
                    table: "items".to_owned(),
                },
                mirrored: false,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new(URL_ENV),
            kafka_secret_ref: None,
        })
    }

    async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
        Ok(Vec::new())
    }
}

// ------------------------------------------------------------------ stack

/// A transport failure is status 0: the caller never saw an acknowledgement.
#[derive(Clone)]
struct Reply {
    status: u16,
    text: String,
    preference_applied: Option<String>,
}

impl Reply {
    fn acknowledged(&self) -> bool {
        self.status == 201
    }

    fn transient(&self) -> bool {
        self.status == 0 || self.status == 429 || self.status >= 500
    }

    fn same_as(&self, other: &Reply) -> bool {
        self.status == other.status
            && self.text == other.text
            && self.preference_applied == other.preference_applied
    }
}

#[derive(Clone)]
struct Client {
    items_url: String,
    http: reqwest::Client,
}

impl Client {
    async fn insert(&self, id: i64, key: Option<&str>) -> Reply {
        let body = format!(r#"{{"id":{id},"label":"s43"}}"#);
        let mut request = self
            .http
            .post(&self.items_url)
            .header("content-type", "application/json")
            .header("prefer", "return=representation")
            .body(body);
        if let Some(key) = key {
            request = request.header("idempotency-key", key);
        }
        match request.send().await {
            Ok(response) => Reply {
                status: response.status().as_u16(),
                preference_applied: response
                    .headers()
                    .get("preference-applied")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned),
                text: response.text().await.unwrap_or_default(),
            },
            Err(error) => Reply {
                status: 0,
                text: error.to_string(),
                preference_applied: None,
            },
        }
    }
}

struct Keyed {
    id: i64,
    key: String,
    first: Reply,
}

struct Unkeyed {
    id: i64,
    first: Reply,
}

#[derive(Default)]
struct Ledger {
    keyed: Vec<Keyed>,
    unkeyed: Vec<Unkeyed>,
}

impl Ledger {
    fn acknowledged_keyed(&self) -> usize {
        self.keyed.iter().filter(|c| c.first.acknowledged()).count()
    }

    fn failed(&self) -> usize {
        let failed_keyed = self
            .keyed
            .iter()
            .filter(|c| !c.first.acknowledged())
            .count();
        failed_keyed + self.unkeyed.iter().filter(|c| c.first.transient()).count()
    }
}

fn lock(ledger: &Mutex<Ledger>) -> std::sync::MutexGuard<'_, Ledger> {
    ledger.lock().unwrap_or_else(PoisonError::into_inner)
}

fn spawn_worker(
    worker: i64,
    client: Client,
    tag: String,
    stop: Arc<AtomicBool>,
    ledger: Arc<Mutex<Ledger>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut sequence = 0;
        while !stop.load(Ordering::SeqCst) {
            sequence += 1;
            let id = worker * ID_STRIDE + sequence;
            if sequence % UNKEYED_EVERY == 0 {
                let first = client.insert(id, None).await;
                lock(&ledger).unkeyed.push(Unkeyed { id, first });
            } else {
                let key = format!("{tag}-{id}");
                let first = client.insert(id, Some(&key)).await;
                lock(&ledger).keyed.push(Keyed { id, key, first });
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
}

async fn until<F>(what: &str, mut probe: F)
where
    F: AsyncFnMut() -> bool,
{
    let start = Instant::now();
    while !probe().await {
        assert!(start.elapsed() < WAIT_LIMIT, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn connect(url: &str) -> PgSession {
    PgConfig::from_url(url)
        .expect("postgres url")
        .connect()
        .await
        .expect("connect to the Neon pair")
}

async fn count(db: &mut PgSession, sql: &str) -> i64 {
    db.query_i64(sql).await.expect("count")
}

// ------------------------------------------------------------------ row

/// V46: every acknowledged transaction is present after the primary is killed, a keyed retry
/// returns the stored result, and unkeyed retries are counted.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs an operator-provided disposable Neon pair (V46)"]
async fn neon_primary_killed_during_keyed_transactions() {
    static RUN: AtomicU64 = AtomicU64::new(0);
    let url = required(URL_ENV);
    let kill = required(KILL_ENV);
    let restore = required(RESTORE_ENV);
    let tag = format!(
        "s43_{}_{}",
        std::process::id(),
        RUN.fetch_add(1, Ordering::Relaxed)
    );

    let mut db = connect(&url).await;
    for statement in [
        "CREATE SCHEMA IF NOT EXISTS stair_meta".to_owned(),
        "CREATE TABLE IF NOT EXISTS stair_meta.table_api_request (
           principal text NOT NULL, acting_for text NOT NULL DEFAULT '',
           request_key text NOT NULL, request_hash bytea NOT NULL,
           result jsonb, created_at timestamptz NOT NULL,
           PRIMARY KEY (principal, acting_for, request_key))"
            .to_owned(),
        format!("CREATE SCHEMA {tag}"),
        format!("CREATE TABLE {tag}.items (id bigint PRIMARY KEY, label varchar)"),
    ] {
        db.execute(&statement).await.expect("fixture");
    }

    let bounds = Bounds::default();
    let service = TableService::new(
        Arc::new(Dir { tag: tag.clone() }),
        Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::KAFKA_1)),
        Arc::new(OrgDatabases::new(SecretSource::from_env(), AuthMode::Off)),
        None,
        bounds.clone(),
        std::time::Duration::from_secs(1),
    );
    let state = AppState {
        service: Arc::new(service),
        limits: Arc::new(Limits {
            bounds,
            ..Limits::default()
        }),
        stage: Stage::CURRENT,
        auth_mode: AuthMode::Off,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, router(state)).await.expect("serve");
    });
    let client = Client {
        items_url: format!("http://{addr}/v1/orgs/acme/tables/items"),
        http: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .expect("client"),
    };

    let stop = Arc::new(AtomicBool::new(false));
    let ledger = Arc::new(Mutex::new(Ledger::default()));
    let workers: Vec<_> = (1..=WORKERS)
        .map(|worker| {
            spawn_worker(
                worker,
                client.clone(),
                tag.clone(),
                stop.clone(),
                ledger.clone(),
            )
        })
        .collect();

    until("the warm-up acknowledgements", async || {
        lock(&ledger).acknowledged_keyed() >= WARM_ACKS
    })
    .await;
    let acknowledged_before_kill = lock(&ledger).acknowledged_keyed();

    let outage = Outage::start(kill, restore).await;
    let killed_at = Instant::now();
    tokio::time::sleep(OUTAGE).await;
    outage.end().await;
    until(
        "the pair to accept connections",
        async || match PgConfig::from_url(&url)
            .expect("postgres url")
            .connect()
            .await
        {
            Ok(session) => {
                session.close().await;
                true
            }
            Err(_) => false,
        },
    )
    .await;
    println!("PROBE s43 reachable_again {:?}", killed_at.elapsed());

    let failed_in_outage = lock(&ledger).failed();
    assert!(
        failed_in_outage > 0,
        "no request failed while the primary was down: the kill command changed nothing"
    );
    let acknowledged_at_restore = lock(&ledger).acknowledged_keyed();
    until("the service to acknowledge writes again", async || {
        lock(&ledger).acknowledged_keyed() >= acknowledged_at_restore + RECOVERY_ACKS
    })
    .await;
    stop.store(true, Ordering::SeqCst);
    for worker in workers {
        worker.await.expect("worker");
    }
    let ledger = std::mem::take(&mut *lock(&ledger));

    // Keyed retries: unacknowledged first sends finish, acknowledged ones repeat their reply.
    let mut present_ids = Vec::new();
    let mut resolved_after_failure = 0;
    for call in &ledger.keyed {
        let mut reply = call.first.clone();
        let mut attempts = 0;
        if !call.first.acknowledged() {
            reply = loop {
                let retry = client.insert(call.id, Some(&call.key)).await;
                attempts += 1;
                if !retry.transient() || attempts >= REPLAY_ATTEMPTS {
                    break retry;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            };
            assert!(
                reply.acknowledged(),
                "keyed retry of id {} ended {}: {}",
                call.id,
                reply.status,
                reply.text
            );
            resolved_after_failure += 1;
        }
        let replay = client.insert(call.id, Some(&call.key)).await;
        assert!(
            replay.same_as(&reply),
            "keyed replay of id {} differs: {} {} vs {} {}",
            call.id,
            replay.status,
            replay.text,
            reply.status,
            reply.text
        );
        present_ids.push(call.id);
    }

    // Unkeyed retries: counted, not asserted.
    let (mut applied_once, mut already_there, mut other) = (0, 0, 0);
    let mut unkeyed_retried = 0;
    for call in ledger.unkeyed.iter().filter(|c| !c.first.acknowledged()) {
        unkeyed_retried += 1;
        match client.insert(call.id, None).await.status {
            201 => applied_once += 1,
            409 => already_there += 1,
            _ => other += 1,
        }
    }

    // Presence: every acknowledged transaction is in the table, one request row per key.
    // The session opened before the kill died with the primary.
    let mut db = connect(&url).await;
    let mut found = 0;
    for chunk in present_ids.chunks(ID_CHUNK) {
        let list: Vec<String> = chunk.iter().map(i64::to_string).collect();
        let sql = format!(
            "SELECT count(*) FROM {tag}.items WHERE id IN ({})",
            list.join(",")
        );
        found += count(&mut db, &sql).await;
    }
    let present = i64::try_from(present_ids.len()).expect("count fits");
    assert_eq!(found, present, "an acknowledged transaction is missing");
    let request_rows = count(
        &mut db,
        &format!(
            "SELECT count(*) FROM stair_meta.table_api_request WHERE request_key LIKE '{tag}-%'"
        ),
    )
    .await;
    assert_eq!(request_rows, present, "one stored result per key");

    println!(
        "PROBE s43 keyed total={} acknowledged_before_kill={acknowledged_before_kill} \
         resolved_by_retry={resolved_after_failure} present={found}",
        ledger.keyed.len()
    );
    println!(
        "PROBE s43 unkeyed total={} retried={unkeyed_retried} applied_on_retry={applied_once} \
         already_applied={already_there} other={other}",
        ledger.unkeyed.len()
    );

    for statement in [
        format!("DROP SCHEMA {tag} CASCADE"),
        format!("DELETE FROM stair_meta.table_api_request WHERE request_key LIKE '{tag}-%'"),
    ] {
        db.execute(&statement).await.expect("cleanup");
    }
}
