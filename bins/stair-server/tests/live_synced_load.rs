// SPDX-License-Identifier: Apache-2.0
//! V38 (P12.48): the measurements U-3 to U-7 of the program. Each test starts stair as
//! `live_synced.rs` does, puts its load on it and prints what it counted. As written here each
//! runs a short form, which shows that the harness counts right. The numbers of the note come from
//! long runs, set by the variables below.
//!
//! The services and settings of `live_synced.rs`, and:
//!
//! - `P1248_SERVER_BIN`: another `stair-server` to start, to try another wait of PD7.
//! - `P1248_LOAD_SECS` (60), `P1248_TABLE_ROWS` (1000), `P1248_APPLIES` (2): U-3.
//! - `P1248_ASK_SECS` (60): the lock rule of U-3 alone, many times.
//! - `P1248_KEYS` (20000): U-4. `P1248_VIEW_ROWS` (10000): U-6. `P1248_UPSERTS` (100): U-5.
//! - `STAIR_TABLE_PGBOUNCER_URL`: a pooler in transaction mode in front of that Postgres, with
//!   the same user. Without it U-7 is not run.
//!
//! ```text
//! cargo nextest run -p stair-server -j 4 --run-ignored ignored-only --no-capture \
//!   -E 'test(~synced_load)'
//! ```

use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::Rng;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{MissedTickBehavior, interval, sleep};

const ADMIN_TOKEN: &str = "p1248-admin-token-of-thirty-two-bytes";
/// A change is looked for once a minute, so anything stair does on its own may take some.
const SOON: Duration = Duration::from_secs(240);
/// For a load of millions of rows, its view and its sync.
const LONG: Duration = Duration::from_secs(3600);
const POOLER_ENV: &str = "STAIR_TABLE_PGBOUNCER_URL";

fn setting(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |value| value.parse().expect(name))
}

fn required(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| panic!("{name} is not set; see the header of live_synced.rs"))
}

// --- the stack -----------------------------------------------------------------------------

#[derive(Clone)]
struct Postgres {
    host: String,
    port: u16,
    user: String,
    password: String,
}

impl Postgres {
    fn from_url(url: &str) -> Self {
        let (_, rest) = url.split_once("://").expect("scheme");
        let (userinfo, rest) = rest.split_once('@').expect("user and password");
        let (user, password) = userinfo.split_once(':').expect("password");
        let address = rest.split(['/', '?']).next().expect("host");
        let (host, port) = address.rsplit_once(':').expect("port");
        Self {
            host: host.to_owned(),
            port: port.parse().expect("port number"),
            user: user.to_owned(),
            password: password.to_owned(),
        }
    }

    async fn connect(&self, database: &str) -> tokio_postgres::Client {
        self.open(database).await.0
    }

    /// As [`Self::connect`], with the task that holds the socket: aborting it is a lost client.
    async fn open(&self, database: &str) -> (tokio_postgres::Client, JoinHandle<()>) {
        let (client, connection) = tokio_postgres::Config::new()
            .host(&self.host)
            .port(self.port)
            .user(&self.user)
            .password(&self.password)
            .dbname(database)
            .connect(tokio_postgres::NoTls)
            .await
            .expect("connect to the scratch Postgres");
        let socket = tokio::spawn(async move {
            // Ends with an error when a test drops the client mid-statement.
            let _ = connection.await;
        });
        (client, socket)
    }
}

struct Stack {
    org: String,
    dir: PathBuf,
    children: Vec<Child>,
    api: Api,
    /// Direct, also when stair goes through a pooler.
    postgres: Postgres,
    catalog_db: String,
    /// One stack at a time, shared with `live_synced.rs`.
    _lock: File,
}

impl Stack {
    /// `org_pg` is where stair finds the org database; the test itself always goes direct.
    async fn start(label: &str, org_pg: Option<&Postgres>) -> Self {
        let lock =
            File::create(std::env::temp_dir().join("stair-live-synced.lock")).expect("lock file");
        let lock = tokio::task::spawn_blocking(move || {
            lock.lock().expect("lock");
            lock
        })
        .await
        .expect("lock task");

        let postgres = Postgres::from_url(&required("SERVING_POSTGRES_URL"));
        let org_pg = org_pg.unwrap_or(&postgres);
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs();
        let org = format!("p48{label}{}x{stamp}", std::process::id());
        let dir = std::env::temp_dir().join(format!("stair-live-synced-{org}"));
        let secrets = dir.join("secrets");
        std::fs::create_dir_all(&secrets).expect("secrets dir");
        eprintln!("org {org}, logs in {}", dir.display());
        for (name, value) in [
            ("pg-password", postgres.password.as_str()),
            (
                "credential-key",
                "MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI=",
            ),
            (
                stair_bridge::CONTROL_TOKEN_WORKER,
                "p1248-worker-control-token-32-bytes!!",
            ),
            (
                stair_bridge::CONTROL_TOKEN_TABLE_API,
                "p1248-table-api-control-token-32-byte",
            ),
        ] {
            std::fs::write(secrets.join(name), value).expect("secret");
        }
        let catalog_db = format!("{org}_catalog");
        postgres
            .connect("postgres")
            .await
            .batch_execute(&format!("CREATE DATABASE {catalog_db}"))
            .await
            .expect("catalog database");

        let mut free = Vec::new();
        for _ in 0..5 {
            free.push(free_addr().await);
        }
        let [control, org_api, worker, query, table_api] = free[..] else {
            unreachable!("five addresses");
        };
        let env = BTreeMap::from([
            ("STAIR_DEPLOYMENT", "oss".to_owned()),
            ("STAIR_AUTH_MODE", "off".to_owned()),
            ("STAIR_ALLOW_UNAUTHENTICATED", "true".to_owned()),
            ("STAIR_SECRETS_DIR", secrets.display().to_string()),
            ("STAIR_METRICS_LISTEN", "127.0.0.1:0".to_owned()),
            (
                "STAIR_CATALOG_URL",
                format!(
                    "postgres://{}@{}:{}/{catalog_db}?sslmode=disable",
                    postgres.user, postgres.host, postgres.port
                ),
            ),
            ("STAIR_CATALOG_PASSWORD_NAME", "pg-password".to_owned()),
            ("STAIR_ORG_PG_HOST", org_pg.host.clone()),
            ("STAIR_ORG_PG_PORT", org_pg.port.to_string()),
            ("STAIR_ORG_PG_USER", org_pg.user.clone()),
            ("STAIR_ORG_PG_PASSWORD_SECRET", "pg-password".to_owned()),
            ("STAIR_ORG_PG_SSLMODE", "disabled".to_owned()),
            ("STAIR_CONTROL_LISTEN", control.to_string()),
            ("STAIR_ORG_LISTEN", org_api.to_string()),
            ("STAIR_WORKER_LISTEN", worker.to_string()),
            ("STAIR_QUERY_LISTEN", query.to_string()),
            ("STAIR_CONTROLLER_ADDR", format!("http://{control}")),
            ("STAIR_TABLE_API_LISTEN", table_api.to_string()),
            (
                "STAIR_TABLE_API_CONTROLLER_URL",
                format!("http://{control}"),
            ),
            ("STAIR_TABLE_API_ORG_URL", format!("http://{org_api}")),
            ("STAIR_TABLE_API_ADMIN_TOKEN", ADMIN_TOKEN.to_owned()),
            ("STAIR_TABLE_API_DIRECTORY_TTL_SECS", "1".to_owned()),
            ("STAIR_APPLY_TIMEOUT_SECS", "60".to_owned()),
            ("STAIR_HEARTBEAT_INTERVAL_MILLIS", "1000".to_owned()),
            ("STAIR_BATCH_TICK_SECS", "1".to_owned()),
            ("STAIR_WORKER_SLOTS", "32".to_owned()),
            ("STAIR_LAKE_COMMIT_INTERVAL_MS", "1000".to_owned()),
            (
                "STAIR_CDC_SPILL_DIR",
                dir.join("spill").display().to_string(),
            ),
            ("STAIR_LAKE_LOG", "pg".to_owned()),
            ("STAIR_LAKE_ENGINE", "on".to_owned()),
            ("STAIR_PGLOG_PREFIX", format!("live/{org}")),
            (
                "STAIR_PGLOG_ENDPOINT",
                required("STAIR_ICEBERG_S3_ENDPOINT"),
            ),
            ("STAIR_PGLOG_REGION", required("STAIR_ICEBERG_S3_REGION")),
            ("STAIR_PGLOG_PATH_STYLE", "true".to_owned()),
            (
                "AWS_ACCESS_KEY_ID",
                required("STAIR_ICEBERG_S3_ACCESS_KEY_ID"),
            ),
            (
                "AWS_SECRET_ACCESS_KEY",
                required("STAIR_ICEBERG_S3_SECRET_ACCESS_KEY"),
            ),
            ("AWS_ALLOW_HTTP", "true".to_owned()),
        ]);
        let server = std::env::var("P1248_SERVER_BIN")
            .unwrap_or_else(|_| env!("CARGO_BIN_EXE_stair-server").to_owned());
        let mut children = Vec::new();
        for role in ["controller", "worker", "table-api"] {
            // A worker that finds no controller at boot exits; a real deploy restarts it.
            if role == "worker" {
                eventually("the controller listens", SOON, async || {
                    TcpStream::connect(control)
                        .await
                        .map(drop)
                        .map_err(|err| err.to_string())
                })
                .await;
            }
            let log = File::create(dir.join(format!("{role}.log"))).expect("log file");
            let child = Command::new(&server)
                .arg(role)
                .envs(&env)
                .current_dir(&dir)
                .stdout(Stdio::from(log.try_clone().expect("log handle")))
                .stderr(Stdio::from(log))
                .kill_on_drop(true)
                .spawn()
                .expect("spawn stair-server");
            children.push(child);
        }
        let api = Api {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(90))
                .build()
                .expect("http client"),
            base: format!("http://{table_api}"),
            org: org.clone(),
        };
        let health = format!("{}/healthz", api.base);
        eventually("the Table API serves", SOON, async || {
            match api.http.get(&health).send().await {
                Ok(reply) if reply.status() == StatusCode::OK => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        Self {
            org,
            dir,
            children,
            api,
            postgres,
            catalog_db,
            _lock: lock,
        }
    }

    fn database(&self) -> String {
        format!("stair_{}", stair_bridge::provision::org_tag(&self.org))
    }

    fn role(&self, suffix: &str) -> String {
        format!("{}_{suffix}", self.database())
    }

    /// The owner of the org database.
    async fn org_db(&self) -> tokio_postgres::Client {
        self.postgres.connect(&self.database()).await
    }

    /// Direct SQL as the role that apps and functions run as.
    async fn direct_sql(&self) -> tokio_postgres::Client {
        let client = self.org_db().await;
        client
            .batch_execute(&format!("SET ROLE \"{}\"", self.role("table_api")))
            .await
            .expect("set role");
        client
    }

    fn worker_pid(&self) -> u32 {
        self.children[1].id().expect("a running worker")
    }

    /// Stops the processes and removes what the test made. A failed test keeps both.
    async fn destroy(mut self) {
        for child in self.children.iter_mut().rev() {
            child.kill().await.expect("kill");
        }
        let database = self.database();
        let admin = self.postgres.connect("postgres").await;
        eventually("the slots are free", SOON, async || {
            admin
                .execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
                     WHERE database = $1",
                    &[&database],
                )
                .await
                .map(drop)
                .map_err(|err| err.to_string())
        })
        .await;
        for name in [&database, &self.catalog_db] {
            admin
                .batch_execute(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
                .await
                .expect("drop database");
        }
        let roles = admin
            .query(
                "SELECT rolname::text FROM pg_roles WHERE rolname LIKE $1",
                &[&format!("{database}_%")],
            )
            .await
            .expect("roles");
        for row in roles {
            let role: String = row.get(0);
            admin
                .batch_execute(&format!("DROP ROLE IF EXISTS \"{role}\""))
                .await
                .expect("drop role");
        }
        std::fs::remove_dir_all(&self.dir).expect("remove the logs");
    }
}

/// A loopback port that was free a moment ago.
async fn free_addr() -> SocketAddr {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind")
        .local_addr()
        .expect("local addr")
}

/// Repeats `check` until it answers, and fails with its last complaint.
async fn eventually<T>(
    what: &str,
    within: Duration,
    mut check: impl AsyncFnMut() -> Result<T, String>,
) -> T {
    let until = Instant::now() + within;
    loop {
        match check().await {
            Ok(value) => return value,
            Err(complaint) => assert!(
                Instant::now() < until,
                "not within {within:?}: {what}\n{complaint}"
            ),
        }
        sleep(Duration::from_millis(250)).await;
    }
}

// --- the public routes ---------------------------------------------------------------------

#[derive(Clone)]
struct Api {
    http: reqwest::Client,
    base: String,
    org: String,
}

impl Api {
    async fn send(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Result<(StatusCode, Option<String>, Value), reqwest::Error> {
        let mut request = self
            .http
            .request(method, format!("{}/v1/orgs/{}/{path}", self.base, self.org))
            .bearer_auth(ADMIN_TOKEN)
            .header("Stair-By", "live-synced-load");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let reply = request.send().await?;
        let status = reply.status();
        let etag = reply
            .headers()
            .get("etag")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let text = reply.text().await?;
        let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
        Ok((status, etag, body))
    }

    /// Sends the document until an apply takes it, over whatever revision the org has.
    async fn apply(&self, document: &Value) -> Value {
        eventually("the apply ends", SOON, async || {
            let (status, etag, body) = self
                .send(Method::GET, "config", &[], None)
                .await
                .map_err(|err| err.to_string())?;
            let precondition = match (status, etag) {
                (StatusCode::OK, Some(etag)) if etag.starts_with('"') => ("If-Match", etag),
                (StatusCode::OK, Some(etag)) => ("If-Match", format!("\"{etag}\"")),
                (StatusCode::NOT_FOUND, _) => ("If-None-Match", "*".to_owned()),
                (status, _) => return Err(format!("GET config: {status} {body}")),
            };
            let (status, _, body) = self
                .send(
                    Method::PUT,
                    "config",
                    &[(precondition.0, &precondition.1)],
                    Some(document),
                )
                .await
                .map_err(|err| err.to_string())?;
            assert_ne!(status, StatusCode::BAD_REQUEST, "apply: {body}");
            status
                .is_success()
                .then_some(body)
                .ok_or_else(|| status.to_string())
        })
        .await
    }

    /// Writes rows, whole; the milliseconds that the accepted send took.
    async fn upsert(&self, table: &str, rows: &Value) -> f64 {
        let path = format!("tables/{table}");
        let headers = [("Prefer", "resolution=merge-duplicates")];
        eventually("the upsert is taken", SOON, async || {
            let started = Instant::now();
            let (status, _, body) = self
                .send(Method::POST, &path, &headers, Some(rows))
                .await
                .map_err(|err| err.to_string())?;
            let millis = started.elapsed().as_secs_f64() * 1000.0;
            status
                .is_success()
                .then_some(millis)
                .ok_or_else(|| format!("{status} {body}"))
        })
        .await
    }
}

// --- what a test reads of the org database -------------------------------------------------

/// The relation of the table `label`, from the reply of the apply that declared it.
fn relation(applied: &Value, label: &str) -> String {
    let id = applied["tables"]
        .as_array()
        .expect("tables")
        .iter()
        .find(|table| table["name"] == label)
        .unwrap_or_else(|| panic!("no table {label} in {applied}"))["table_id"]
        .as_str()
        .expect("a table id");
    format!("public.\"t_{}\"", id.replace('-', ""))
}

async fn count(db: &tokio_postgres::Client, relation: &str) -> i64 {
    db.query_one(&format!("SELECT count(*) FROM {relation}"), &[])
        .await
        .expect("count")
        .get(0)
}

async fn filled(db: &tokio_postgres::Client, relation: &str, rows: usize, within: Duration) {
    eventually(
        &format!("{rows} rows in {relation}"),
        within,
        async || match count(db, relation).await {
            found if found == rows as i64 => Ok(()),
            found => Err(format!("{found} rows")),
        },
    )
    .await;
}

/// The applied snapshot of the only synced table of the org.
async fn applied_snapshot(db: &tokio_postgres::Client) -> Option<String> {
    db.query_one("SELECT snapshot_id::text FROM stair_sync.synced_table", &[])
        .await
        .expect("synced table")
        .get(0)
}

/// What a watch of one synced table saw.
#[derive(Debug, Default)]
struct Syncs {
    /// Tries that committed: changes of the applied snapshot.
    won: usize,
    /// Tries that asked for the table's lock and left with the same snapshot.
    lost: usize,
    /// Of all tries, those that had to wait, won or lost.
    waited: usize,
    longest_lock_wait: f64,
}

/// Watches the writer's asks for the lock of `relation` until `stop`. A merge is the only thing
/// that takes `EXCLUSIVE` as the writer.
async fn watch_syncs(
    db: tokio_postgres::Client,
    relation: String,
    writer: String,
    stop: Arc<AtomicBool>,
    seen: Arc<std::sync::Mutex<Syncs>>,
) {
    let asks = format!(
        "SELECT l.pid, \
         coalesce(extract(epoch FROM clock_timestamp() - l.waitstart), 0)::float8 \
         FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid \
         WHERE l.relation = '{relation}'::regclass AND l.mode = 'ExclusiveLock' \
         AND a.usename = '{writer}'"
    );
    let asks = db.prepare(&asks).await.expect("prepare");
    let mut snapshot = applied_snapshot(&db).await;
    // The backends that hold or wait now, each with the snapshot from before it asked and its
    // longest wait.
    let mut asking: BTreeMap<i32, (Option<String>, f64)> = BTreeMap::new();
    while !stop.load(Ordering::Relaxed) {
        let rows = db.query(&asks, &[]).await.expect("locks");
        // Read after the locks: a commit is seen before its lock goes.
        let now = applied_snapshot(&db).await;
        {
            let mut seen = seen.lock().expect("seen");
            if now != snapshot {
                seen.won += 1;
            }
            let present: HashSet<i32> = rows.iter().map(|row| row.get(0)).collect();
            asking.retain(|pid, (before, waited)| {
                let gone = !present.contains(pid);
                if gone {
                    seen.lost += usize::from(*before == now);
                    seen.waited += usize::from(*waited > 0.05);
                }
                !gone
            });
            for row in &rows {
                let waited: f64 = row.get(1);
                seen.longest_lock_wait = seen.longest_lock_wait.max(waited);
                let ask = asking
                    .entry(row.get(0))
                    .or_insert_with(|| (snapshot.clone(), 0.0));
                ask.1 = ask.1.max(waited);
            }
        }
        snapshot = now;
        sleep(Duration::from_millis(10)).await;
    }
}

// --- the documents -------------------------------------------------------------------------

fn column(name: &str, ty: &str) -> Value {
    json!({"name": name, "type": ty})
}

fn keyed(key: &str, columns: &[Value]) -> Value {
    let mut all = vec![json!({"name": key, "type": "bigint", "nullable": false})];
    all.extend_from_slice(columns);
    json!({"kind": "operational", "key": [key], "columns": all})
}

fn view_document(
    tables: Value,
    view: &str,
    columns: &[Value],
    query: &str,
    on_change: &str,
) -> Value {
    json!({
        "settings": {"cdc": true},
        "tables": tables,
        "materialized_views": [{"name": view, "columns": columns, "query": query}],
        "pipelines": [{"name": "fill", "views": [view], "refresh": {"on_change": [on_change]}}]
    })
}

/// `orders` and the synced `score` over its count for each customer, with the own columns
/// `note` and `extras` more.
fn scores(extras: usize) -> Value {
    let mut own = vec![column("note", "text")];
    own.extend((0..extras).map(|n| column(&format!("extra_{n}"), "text")));
    view_document(
        json!({
            "orders": keyed("id", &[column("customer", "bigint")]),
            "score": {"kind": "operational", "from": "score_view", "key": ["customer_id"],
                      "columns": own}
        }),
        "score_view",
        &[
            column("customer_id", "bigint"),
            column("orders_90d", "bigint"),
            column("risk_tier", "text"),
        ],
        "select customer as customer_id, count(*) as orders_90d, 'low' as risk_tier \
         from orders group by customer",
        "orders",
    )
}

/// Adds one order for each of the customers `from..from + rows`, with ids from `first_id`.
async fn order(db: &tokio_postgres::Client, orders: &str, first_id: i64, from: i64, rows: i64) {
    db.execute(
        &format!(
            "INSERT INTO {orders} (id, customer) \
             SELECT $1::bigint + g, $2::bigint + g FROM generate_series(0, $3::bigint - 1) g"
        ),
        &[&first_id, &from, &rows],
    )
    .await
    .expect("orders");
}

/// A stack with `scores(0)` and `rows` customers, each in the synced table.
async fn scored(label: &str, rows: usize) -> (Stack, Value, String) {
    let stack = Stack::start(label, None).await;
    let applied = stack.api.apply(&scores(0)).await;
    let db = stack.org_db().await;
    order(&db, &relation(&applied, "orders"), 0, 1, rows as i64).await;
    let score = relation(&applied, "score");
    filled(&db, &score, rows, SOON).await;
    (stack, applied, score)
}

// --- U-3: the wait of a sync ---------------------------------------------------------------

/// Runs `write` in a transaction of 3 seconds once in every 20, until `stop`; how many ran.
async fn hold_now_and_then(
    db: tokio_postgres::Client,
    write: String,
    stop: Arc<AtomicBool>,
) -> usize {
    let transaction = format!("BEGIN; {write}; SELECT pg_sleep(3); COMMIT");
    let mut transactions = 0;
    let mut window = tokio::time::Instant::now();
    while !stop.load(Ordering::Relaxed) {
        // Uniform over the whole window: a sync, which comes on the minute like the change
        // before it, meets the transaction as often as at any other moment.
        let start = Duration::from_millis(rand::rng().random_range(0..20_000));
        tokio::time::sleep_until(window + start).await;
        db.batch_execute(&transaction)
            .await
            .expect("the app's transaction");
        transactions += 1;
        window += Duration::from_secs(20);
    }
    transactions
}

/// Asks for a table that such a transaction writes, at random moments and as a sync asks: up to
/// `deadlock_timeout` plus `above_ms`. Returns the asks, those that waited, and those lost.
async fn ask_now_and_then(
    postgres: Postgres,
    above_ms: u32,
    stream: usize,
    run: Duration,
) -> (usize, usize, usize) {
    let table = format!("p1248_asked_{}_{above_ms}_{stream}", std::process::id());
    let db = postgres.connect("postgres").await;
    db.batch_execute(&format!(
        "CREATE TABLE {table} (id int PRIMARY KEY, note int); INSERT INTO {table} VALUES (1, 0)"
    ))
    .await
    .expect("table");
    let stop = Arc::new(AtomicBool::new(false));
    let app = tokio::spawn(hold_now_and_then(
        postgres.connect("postgres").await,
        format!("UPDATE {table} SET note = 1"),
        stop.clone(),
    ));
    let ask = format!(
        "BEGIN; SELECT set_config('lock_timeout', (setting::bigint + {above_ms})::text, true) \
         FROM pg_settings WHERE name = 'deadlock_timeout'; \
         LOCK TABLE {table} IN EXCLUSIVE MODE"
    );
    let (mut asks, mut waited, mut lost) = (0, 0, 0);
    let started = Instant::now();
    // One ask in every 4 seconds, at a moment that does not depend on the asks before it: an
    // ask that waits must not move the next one away from the transaction.
    let mut window = tokio::time::Instant::now();
    while started.elapsed() < run {
        let pause = Duration::from_millis(rand::rng().random_range(0..2000));
        tokio::time::sleep_until(window + pause).await;
        window += Duration::from_secs(4);
        let asked = Instant::now();
        let got = db.batch_execute(&ask).await;
        asks += 1;
        waited += usize::from(asked.elapsed() > Duration::from_millis(50));
        if let Err(err) = got {
            assert_eq!(err.code().map(|code| code.code()), Some("55P03"), "{err}");
            lost += 1;
        }
        db.batch_execute("ROLLBACK").await.expect("rollback");
    }
    stop.store(true, Ordering::Relaxed);
    app.await.expect("app");
    db.batch_execute(&format!("DROP TABLE {table}"))
        .await
        .expect("drop");
    (asks, waited, lost)
}

/// The share of tries that each wait loses against that transaction, which the few syncs of a
/// run of ten minutes cannot tell.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres; see the header"]
async fn synced_load_asks_for_a_table_that_an_app_holds() {
    let run = Duration::from_secs(setting("P1248_ASK_SECS", 60) as u64);
    let postgres = Postgres::from_url(&required("SERVING_POSTGRES_URL"));
    let waits = [250, 500, 1000].map(|above_ms| {
        let mut streams = JoinSet::new();
        for stream in 0..4 {
            streams.spawn(ask_now_and_then(postgres.clone(), above_ms, stream, run));
        }
        (above_ms, streams)
    });
    for (above_ms, streams) in waits {
        let (mut asks, mut waited, mut lost) = (0, 0, 0);
        for stream in streams.join_all().await {
            asks += stream.0;
            waited += stream.1;
            lost += stream.2;
        }
        println!(
            "U-3 asks, {above_ms} ms above deadlock_timeout: {asks} asks, {waited} waited, \
             {lost} lost ({:.1} %)",
            lost as f64 * 100.0 / asks as f64
        );
        assert!(asks > 0 && lost <= waited);
    }
}

/// 50 writes a second through the Table API, a refresh of 100 changed rows each minute, and an
/// app transaction of 3 seconds on the table at a random moment of every 20 seconds.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn synced_load_writes_while_a_sync_waits_for_the_table() {
    let load = Duration::from_secs(setting("P1248_LOAD_SECS", 60) as u64);
    let rows = setting("P1248_TABLE_ROWS", 1000);
    let (stack, applied, score) = scored("wr", rows).await;
    let orders = relation(&applied, "orders");
    let stop = Arc::new(AtomicBool::new(false));
    let syncs = Arc::new(std::sync::Mutex::new(Syncs::default()));
    let watch = tokio::spawn(watch_syncs(
        stack.org_db().await,
        score.clone(),
        stack.role("writer"),
        stop.clone(),
        syncs.clone(),
    ));

    let app = tokio::spawn(hold_now_and_then(
        stack.direct_sql().await,
        format!("UPDATE {score} SET note = 'held' WHERE customer_id = 1"),
        stop.clone(),
    ));

    let source = stack.org_db().await;
    let changing = stop.clone();
    let changes = tokio::spawn(async move {
        let mut changes = 0;
        let mut next_id = rows as i64;
        while !changing.load(Ordering::Relaxed) {
            order(
                &source,
                &orders,
                next_id,
                1 + (changes * 100) % rows as i64,
                100,
            )
            .await;
            next_id += 100;
            changes += 1;
            sleep(Duration::from_secs(60)).await;
        }
        changes
    });

    let mut writes = JoinSet::new();
    let mut pace = interval(Duration::from_millis(20));
    pace.set_missed_tick_behavior(MissedTickBehavior::Burst);
    let started = Instant::now();
    let mut made = 0_usize;
    // At least one try of a sync, however short the run is asked to be.
    while started.elapsed() < load || {
        let seen = syncs.lock().expect("seen");
        seen.won + seen.lost == 0 && started.elapsed() < load + SOON
    } {
        pace.tick().await;
        let api = stack.api.clone();
        // Customer 1 is the app transaction's: a write must not wait for its row.
        let path = format!(
            "tables/score?customer_id=eq.{}",
            rand::rng().random_range(2..=rows)
        );
        made += 1;
        writes.spawn(async move {
            let sent = Instant::now();
            let set = json!({"note": "w", "risk_tier": "high"});
            let reply = api.send(Method::PATCH, &path, &[], Some(&set)).await;
            (
                reply.map(|(status, _, body)| (status, body)),
                sent.elapsed(),
            )
        });
    }
    let ran = started.elapsed();

    let (mut accepted, mut refused, mut longest) = (0, 0, Duration::ZERO);
    let mut failed: BTreeMap<String, usize> = BTreeMap::new();
    while let Some(write) = writes.join_next().await {
        let (reply, took) = write.expect("a write");
        longest = longest.max(took);
        match reply {
            Ok((status, _)) if status.is_success() => accepted += 1,
            Ok((StatusCode::SERVICE_UNAVAILABLE, _)) => refused += 1,
            Ok((status, body)) => {
                *failed
                    .entry(format!("{status} {}", body["code"]))
                    .or_default() += 1;
            }
            Err(err) => *failed.entry(err.without_url().to_string()).or_default() += 1,
        }
    }
    stop.store(true, Ordering::Relaxed);
    watch.await.expect("watch");
    let transactions = app.await.expect("app");
    changes.abort();
    {
        let seen = syncs.lock().expect("seen");
        let tries = seen.won + seen.lost;
        let other: usize = failed.values().sum();
        println!(
            "U-3 writes: {rows} rows, {:.0} s, {transactions} app transactions\n  \
             writes made {made}: accepted {accepted}, refused {refused}, other {other} {failed:?}\n  \
             longest write {:.2} s\n  \
             sync tries {tries}: won {}, lost {}; {} waited, the longest {:.2} s",
            ran.as_secs_f64(),
            longest.as_secs_f64(),
            seen.won,
            seen.lost,
            seen.waited,
            seen.longest_lock_wait,
        );
        assert_eq!(accepted + refused + other, made);
        assert!(tries > 0, "no sync was tried");
        assert!(longest <= ran, "{longest:?}");
        assert!(seen.lost <= seen.waited, "a try is lost by waiting");
    }
    stack.destroy().await;
}

/// Eight sessions read the table for about a second each while applies add a column.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn synced_load_applies_add_a_column_while_the_table_is_read() {
    let applies = setting("P1248_APPLIES", 2);
    let (stack, _, score) = scored("ap", setting("P1248_TABLE_ROWS", 1000)).await;
    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = JoinSet::new();
    for _ in 0..8 {
        let reader = stack.direct_sql().await;
        let (table, stop) = (score.clone(), stop.clone());
        readers.spawn(async move {
            let mut longest = Duration::ZERO;
            let pause = Duration::from_millis(rand::rng().random_range(0..1000));
            sleep(pause).await;
            while !stop.load(Ordering::Relaxed) {
                let seconds = rand::rng().random_range(0.8..1.2);
                let started = Instant::now();
                reader
                    .batch_execute(&format!("SELECT pg_sleep({seconds}) FROM {table} LIMIT 1"))
                    .await
                    .expect("a read");
                let waited = started
                    .elapsed()
                    .saturating_sub(Duration::from_secs_f64(seconds));
                longest = longest.max(waited);
            }
            longest
        });
    }

    let db = stack.org_db().await;
    let mut tries_of = Vec::new();
    for extra in 0..applies {
        // The apply before leaves a full sync to run, which would take the lock too.
        eventually("the table is synced", SOON, async || {
            applied_snapshot(&db)
                .await
                .map(drop)
                .ok_or_else(|| "no snapshot yet".to_owned())
        })
        .await;
        let document = scores(extra + 1);
        let started = Instant::now();
        let waiting = format!(
            "SELECT waitstart::text FROM pg_locks WHERE relation = '{score}'::regclass \
             AND mode = 'AccessExclusiveLock' AND NOT granted AND waitstart IS NOT NULL"
        );
        let added = format!(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = '{score}'::regclass \
             AND attname = 'extra_{extra}')"
        );
        // Each try waits once: the column shows when one of them got the lock.
        let watch = async {
            let mut waits = HashSet::new();
            loop {
                let asked = db.query(&waiting, &[]).await.expect("locks");
                let done: bool = db.query_one(&added, &[]).await.expect("column").get(0);
                if done {
                    return waits;
                }
                waits.extend(asked.iter().map(|row| row.get::<_, String>(0)));
                assert!(started.elapsed() < LONG, "the column was never added");
                sleep(Duration::from_millis(10)).await;
            }
        };
        let (_, waits) = tokio::join!(stack.api.apply(&document), watch);
        let tries = waits.len().max(1);
        println!(
            "U-3 apply {extra}: {tries} tries, {:.1} s",
            started.elapsed().as_secs_f64()
        );
        tries_of.push(tries);
    }
    stop.store(true, Ordering::Relaxed);
    let longest = readers.join_all().await.into_iter().max().expect("readers");
    let within_two = tries_of.iter().filter(|&&tries| tries <= 2).count();
    println!(
        "U-3 applies: {within_two} of {applies} needed at most two tries; tries {tries_of:?}; \
         longest a read waited {:.2} s",
        longest.as_secs_f64()
    );
    assert_eq!(tries_of.len(), applies);
    stack.destroy().await;
}

// --- U-4 and U-6: a large view -------------------------------------------------------------

/// What one sync of a large view looked like from outside the worker.
#[derive(Debug, Default)]
struct OneSync {
    /// The life of its transaction, which holds back the database's cleanup.
    transaction: f64,
    /// Of that, how long the table was locked.
    locked: f64,
    /// The most rows that a look saw in a `COPY` into its temporary tables. A copy of few rows
    /// ends between two looks, so only a large number says something.
    copied: i64,
    /// The worker's memory just before the transaction, and the most during it, in kB.
    before_kb: u64,
    peak_kb: u64,
}

fn resident_kb(pid: u32) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).expect("status");
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|rest| rest.split_whitespace().next()?.parse().ok())
        .expect("VmRSS")
}

/// Watches the writer until the applied snapshot is no longer `from`. Its short transactions,
/// such as a heartbeat, are not the sync's: the sync's has a temporary table.
async fn one_sync(stack: &Stack, relation: &str, from: Option<String>) -> OneSync {
    let db = stack.org_db().await;
    let writer = stack.role("writer");
    let open = format!(
        "SELECT a.pid, extract(epoch FROM clock_timestamp() - a.xact_start)::float8, \
         coalesce(c.tuples_processed, 0), \
         EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = a.pid AND l.granted \
           AND l.relation = '{relation}'::regclass AND l.mode = 'ExclusiveLock') \
         FROM pg_stat_activity a LEFT JOIN pg_stat_progress_copy c ON c.pid = a.pid \
         WHERE a.usename = '{writer}' AND a.xact_start IS NOT NULL \
         AND EXISTS (SELECT 1 FROM pg_locks t WHERE t.pid = a.pid \
           AND t.locktype = 'relation' AND t.mode = 'AccessExclusiveLock')"
    );
    let open = db.prepare(&open).await.expect("prepare");
    let pid = stack.worker_pid();
    let mut sync = OneSync::default();
    let mut idle_kb = resident_kb(pid);
    let mut locked_since = None;
    let started = Instant::now();
    loop {
        let rows = db.query(&open, &[]).await.expect("activity");
        let now_kb = resident_kb(pid);
        match rows.first() {
            Some(row) => {
                if sync.before_kb == 0 {
                    sync.before_kb = idle_kb;
                }
                sync.peak_kb = sync.peak_kb.max(now_kb);
                sync.transaction = sync.transaction.max(row.get(1));
                sync.copied = sync.copied.max(row.get(2));
                if row.get(3) {
                    let since = *locked_since.get_or_insert_with(Instant::now);
                    sync.locked = since.elapsed().as_secs_f64();
                }
            }
            None => idle_kb = now_kb,
        }
        if applied_snapshot(&db).await != from {
            return sync;
        }
        assert!(started.elapsed() < LONG, "no sync: {sync:?}");
        sleep(Duration::from_millis(20)).await;
    }
}

/// A synced table of `rows` rows, filled from the join of two tables, then changed in 1000 of
/// them. `payload` 32-byte pieces of text make each row wide. Prints both syncs.
async fn large_view(label: &str, rows: usize, payload: usize) {
    const PER_HIGH: usize = 1000;
    let high = rows.div_ceil(PER_HIGH);
    let rows = high * PER_HIGH;
    let stack = Stack::start(label, None).await;

    let mut columns = vec![column("k", "bigint"), column("v", "bigint")];
    let mut pieces = Vec::new();
    for piece in 0..payload {
        pieces.push(format!(
            "md5(cast(h.id * 1000000 + l.id * 100 + {piece} as varchar))"
        ));
    }
    let mut payload_column = String::new();
    if payload > 0 {
        columns.push(column("body", "text"));
        payload_column = format!(", concat({}) as body", pieces.join(", "));
    }
    let query = format!(
        "select h.id * 1000 + l.id as k, h.v as v{payload_column} from hi h join lo l on h.g = l.g"
    );
    let document = view_document(
        json!({
            "hi": keyed("id", &[column("g", "bigint"), column("v", "bigint")]),
            "lo": keyed("id", &[column("g", "bigint")]),
            "big": {"kind": "operational", "from": "wide_join", "key": ["k"], "columns": []}
        }),
        "wide_join",
        &columns,
        &query,
        "hi",
    );
    let applied = stack.api.apply(&document).await;
    let db = stack.org_db().await;
    let (hi, lo, big) = (
        relation(&applied, "hi"),
        relation(&applied, "lo"),
        relation(&applied, "big"),
    );
    db.batch_execute(&format!(
        "INSERT INTO {lo} (id, g) SELECT n, 0 FROM generate_series(0, {}) n",
        PER_HIGH - 1
    ))
    .await
    .expect("lo");
    // The first refresh must find `lo` in the lake.
    sleep(Duration::from_secs(5)).await;
    // The view may have refreshed with no rows already.
    let none = applied_snapshot(&db).await;
    db.batch_execute(&format!(
        "INSERT INTO {hi} (id, g, v) SELECT n, 0, 0 FROM generate_series(0, {}) n",
        high - 1
    ))
    .await
    .expect("hi");
    let first = one_sync(&stack, &big, none).await;
    filled(&db, &big, rows, LONG).await;
    let size: String = db
        .query_one(
            &format!("SELECT pg_size_pretty(pg_total_relation_size('{big}'))"),
            &[],
        )
        .await
        .expect("size")
        .get(0);

    let before = applied_snapshot(&db).await;
    db.batch_execute(&format!("UPDATE {hi} SET v = 1 WHERE id = 0"))
        .await
        .expect("change");
    let second = one_sync(&stack, &big, before).await;
    let changed: i64 = db
        .query_one(&format!("SELECT count(*) FROM {big} WHERE v = 1"), &[])
        .await
        .expect("changed")
        .get(0);
    println!(
        "{rows} rows of {} bytes of text, table and key {size}\n  first sync {first:?}\n  \
         second sync {second:?}",
        payload * 32
    );
    assert_eq!(changed, PER_HIGH as i64);
    stack.destroy().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn synced_load_memory_of_a_diff_of_many_keys() {
    large_view("um", setting("P1248_KEYS", 20_000), 0).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn synced_load_transaction_of_a_sync_of_a_wide_view() {
    large_view("uv", setting("P1248_VIEW_ROWS", 10_000), 32).await;
}

// --- U-5: whole rows of a wide table -------------------------------------------------------

/// Milliseconds of each upsert, as `median, 95th percentile`.
fn spread(mut millis: Vec<f64>) -> String {
    millis.sort_by(f64::total_cmp);
    let at = |share: usize| millis[(millis.len() - 1) * share / 100];
    format!("median {:.1} ms, p95 {:.1} ms", at(50), at(95))
}

/// Upserts of whole rows through the Table API: 20 columns that a pipeline fills, beside a plain
/// table of the same columns.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn synced_load_upserts_of_rows_of_20_pipeline_columns() {
    let upserts = setting("P1248_UPSERTS", 100);
    let rows = setting("P1248_TABLE_ROWS", 1000);
    let stack = Stack::start("up", None).await;
    let names: Vec<String> = (0..20).map(|n| format!("c{n:02}")).collect();
    let cells: Vec<Value> = names.iter().map(|name| column(name, "bigint")).collect();
    let counts: Vec<String> = names
        .iter()
        .map(|name| format!("count(*) as {name}"))
        .collect();
    let mut view_columns = vec![column("customer_id", "bigint")];
    view_columns.extend_from_slice(&cells);
    let document = view_document(
        json!({
            "orders": keyed("id", &[column("customer", "bigint")]),
            "wide_synced": {"kind": "operational", "from": "wide_view", "key": ["customer_id"],
                            "columns": []},
            "wide_plain": keyed("customer_id", &cells)
        }),
        "wide_view",
        &view_columns,
        &format!(
            "select customer as customer_id, {} from orders group by customer",
            counts.join(", ")
        ),
        "orders",
    );
    let applied = stack.api.apply(&document).await;
    let db = stack.org_db().await;
    let synced = relation(&applied, "wide_synced");
    let plain = relation(&applied, "wide_plain");
    order(&db, &relation(&applied, "orders"), 0, 1, rows as i64).await;
    filled(&db, &synced, rows, SOON).await;
    db.batch_execute(&format!("INSERT INTO {plain} SELECT * FROM {synced}"))
        .await
        .expect("the plain table's rows");

    let row = |key: usize, value: usize| {
        let mut row: serde_json::Map<String, Value> = names
            .iter()
            .map(|name| (name.clone(), json!(value)))
            .collect();
        row.insert("customer_id".to_owned(), json!(key));
        Value::Object(row)
    };
    let mut value = 1;
    // Rows of one request, and how many requests.
    for (batch, requests) in [
        (1, upserts),
        (100, upserts / 20 + 1),
        (1000, upserts / 100 + 1),
    ] {
        let batch = batch.min(rows);
        let (mut on_synced, mut on_plain) = (Vec::new(), Vec::new());
        for request in 0..requests {
            value += 1;
            let body: Vec<Value> = (0..batch)
                .map(|at| row(1 + (request * batch + at) % rows, value))
                .collect();
            let body = Value::Array(body);
            // In turns, so that a slow moment of the machine counts for both.
            on_synced.push(stack.api.upsert("wide_synced", &body).await);
            on_plain.push(stack.api.upsert("wide_plain", &body).await);
        }
        println!(
            "U-5 upsert of {batch} rows, {requests} requests\n  synced: {}\n  plain:  {}",
            spread(on_synced),
            spread(on_plain)
        );
    }

    // One statement of direct SQL that sets all 20 columns of every row.
    let set: Vec<String> = names.iter().map(|name| format!("{name} = 0")).collect();
    let sql = stack.direct_sql().await;
    for (label, table) in [("synced", &synced), ("plain", &plain)] {
        let started = Instant::now();
        let updated = sql
            .execute(&format!("UPDATE {table} SET {}", set.join(", ")), &[])
            .await
            .expect("update");
        println!(
            "U-5 one statement over {updated} rows, {label}: {:.0} ms",
            started.elapsed().as_secs_f64() * 1000.0
        );
    }
    let edited: i64 = db
        .query_one(
            &format!(
                "SELECT count(*) FROM stair_sync.{}",
                synced.trim_start_matches("public.")
            ),
            &[],
        )
        .await
        .expect("store")
        .get(0);
    assert_eq!(edited, rows as i64, "every row was written by an app");
    stack.destroy().await;
}

// --- U-7: a pooler in transaction mode -----------------------------------------------------

/// How long the table lock of a transaction outlives its client, which goes away in the middle
/// of a statement of `seconds`.
async fn lock_left(at: &Postgres, direct: &Postgres, seconds: u32, check: bool) -> f64 {
    let (client, socket) = at.open("postgres").await;
    let watcher = direct.connect("postgres").await;
    let interval = if check { "1s" } else { "0" };
    client
        .batch_execute(&format!(
            "BEGIN; SET LOCAL client_connection_check_interval = '{interval}'; \
             LOCK TABLE p1248_held IN EXCLUSIVE MODE"
        ))
        .await
        .expect("lock");
    let statement = tokio::spawn(async move {
        // It ends with the error of the closed connection.
        let _ = client
            .batch_execute(&format!("SELECT pg_sleep({seconds})"))
            .await;
    });
    sleep(Duration::from_millis(500)).await;
    socket.abort();
    let lost = Instant::now();
    eventually("the lock is gone", SOON, async || {
        let held: bool = watcher
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_locks \
                 WHERE relation = 'p1248_held'::regclass)",
                &[],
            )
            .await
            .map_err(|err| err.to_string())?
            .get(0);
        (!held).then_some(()).ok_or_else(|| "held".to_owned())
    })
    .await;
    statement.await.expect("statement");
    lost.elapsed().as_secs_f64()
}

/// The sync's binary `COPY` and its `client_connection_check_interval` through a pooler in
/// transaction mode, beside a direct connection.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres, lake and pooler; see the header"]
async fn synced_load_through_a_pooler_in_transaction_mode() {
    let Some(pooler) = std::env::var(POOLER_ENV).ok().filter(|url| !url.is_empty()) else {
        println!("U-7 not run: {POOLER_ENV} is not set");
        return;
    };
    let pooler = Postgres::from_url(&pooler);
    let stack = Stack::start("pl", Some(&pooler)).await;
    let applied = stack.api.apply(&scores(0)).await;
    let db = stack.org_db().await;
    let (orders, score) = (relation(&applied, "orders"), relation(&applied, "score"));
    // The first sync sends every row through `COPY`, the second only the changed ones.
    order(&db, &orders, 0, 1, 1000).await;
    filled(&db, &score, 1000, SOON).await;
    order(&db, &orders, 1000, 1, 100).await;
    eventually("the changed rows are synced", SOON, async || {
        let rows: i64 = db
            .query_one(
                &format!("SELECT count(*) FROM {score} WHERE orders_90d = 2"),
                &[],
            )
            .await
            .map_err(|err| err.to_string())?
            .get(0);
        (rows == 100)
            .then_some(())
            .ok_or_else(|| format!("{rows} rows"))
    })
    .await;
    println!("U-7 the stack through the pooler: 1000 rows synced by binary COPY, then 100 changed");

    let direct = stack.postgres.clone();
    let setup = direct.connect("postgres").await;
    setup
        .batch_execute("CREATE TABLE IF NOT EXISTS p1248_held (id int)")
        .await
        .expect("table");
    let direct_checked = lock_left(&direct, &direct, 10, true).await;
    let pooled_checked = lock_left(&pooler, &direct, 10, true).await;
    let pooled_unchecked = lock_left(&pooler, &direct, 10, false).await;
    setup
        .batch_execute("DROP TABLE p1248_held")
        .await
        .expect("drop");
    println!(
        "U-7 lock left after a lost client, 10 s statement:\n  direct with the check \
         {direct_checked:.2} s\n  pooled with the check {pooled_checked:.2} s\n  pooled without \
         {pooled_unchecked:.2} s"
    );
    assert!(direct_checked < 5.0, "{direct_checked}");
    assert!(pooled_checked < 5.0, "{pooled_checked}");
    stack.destroy().await;
}
