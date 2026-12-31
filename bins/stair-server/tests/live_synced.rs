// SPDX-License-Identifier: Apache-2.0
//! V37 (P12.48): synced tables on stair itself. Each test starts the controller, a worker (which
//! hosts the Batch task and the CDC relay) and the Table API as three processes, and uses the
//! public routes. It reads the org database directly only to check, to write direct SQL, and to
//! slow one merge down.
//!
//! Needs scratch services that the test may write to; never shared or production data:
//!
//! - `SERVING_POSTGRES_URL`: Postgres 16 with `wal_level = logical`, as a superuser.
//! - An Iceberg REST catalog that takes anonymous calls, and its S3: `STAIR_ICEBERG_URI`,
//!   `STAIR_ICEBERG_WAREHOUSE`, `STAIR_ICEBERG_S3_ENDPOINT`, `STAIR_ICEBERG_S3_REGION`,
//!   `STAIR_ICEBERG_S3_ACCESS_KEY_ID`, `STAIR_ICEBERG_S3_SECRET_ACCESS_KEY`, and a bucket for
//!   the Postgres log, `STAIR_PGLOG_BUCKET`.
//!
//! ```text
//! cargo nextest run -p stair-server -j 4 --run-ignored ignored-only -E 'test(~live_synced)'
//! ```
//!
//! The logs of the three processes stay in the directory that each test prints, and are removed
//! with the org database when the test passes. `P1248_SEED` repeats a random run.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio::time::sleep;

const ADMIN_TOKEN: &str = "p1248-admin-token-of-thirty-two-bytes";
/// How long anything that stair does on its own may take: a change is looked for once a minute,
/// and a run that finds a lake table not there yet waits another.
const SOON: Duration = Duration::from_secs(240);
const POLL: Duration = Duration::from_millis(250);
/// The sentinel customer: nobody edits it, so its row says which snapshot a sync applied.
const SENTINEL: i64 = 0;

// --- the stack -----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Role {
    Controller,
    Worker,
    TableApi,
}

impl Role {
    fn name(self) -> &'static str {
        match self {
            Self::Controller => "controller",
            Self::Worker => "worker",
            Self::TableApi => "table-api",
        }
    }
}

struct Postgres {
    host: String,
    port: u16,
    user: String,
    password: String,
}

impl Postgres {
    fn from_env() -> Self {
        let url = required("SERVING_POSTGRES_URL");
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
        let (client, connection) = tokio_postgres::Config::new()
            .host(&self.host)
            .port(self.port)
            .user(&self.user)
            .password(&self.password)
            .dbname(database)
            .connect(tokio_postgres::NoTls)
            .await
            .expect("connect to the scratch Postgres");
        tokio::spawn(connection);
        client
    }
}

fn required(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| panic!("{name} is not set; see the header of live_synced.rs"))
}

/// A loopback port that was free a moment ago.
async fn free_addr() -> SocketAddr {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind")
        .local_addr()
        .expect("local addr")
}

struct Stack {
    org: String,
    dir: PathBuf,
    env: BTreeMap<&'static str, String>,
    children: [Option<Child>; 3],
    api: Api,
    postgres: Postgres,
    catalog_db: String,
    /// One stack at a time, across the test processes: they share the machine and its Postgres.
    _lock: File,
}

impl Stack {
    async fn start(label: &str) -> Self {
        let lock =
            File::create(std::env::temp_dir().join("stair-live-synced.lock")).expect("lock file");
        let lock = tokio::task::spawn_blocking(move || {
            lock.lock().expect("lock");
            lock
        })
        .await
        .expect("lock task");

        let postgres = Postgres::from_env();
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

        let [control, org_api, worker, query, table_api] = [
            free_addr().await,
            free_addr().await,
            free_addr().await,
            free_addr().await,
            free_addr().await,
        ];
        let s3 = required("STAIR_ICEBERG_S3_ENDPOINT");
        let region = required("STAIR_ICEBERG_S3_REGION");
        let access = required("STAIR_ICEBERG_S3_ACCESS_KEY_ID");
        let secret = required("STAIR_ICEBERG_S3_SECRET_ACCESS_KEY");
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
            ("STAIR_ORG_PG_HOST", postgres.host.clone()),
            ("STAIR_ORG_PG_PORT", postgres.port.to_string()),
            ("STAIR_ORG_PG_USER", postgres.user.clone()),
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
            ("STAIR_PGLOG_ENDPOINT", s3),
            ("STAIR_PGLOG_REGION", region),
            ("STAIR_PGLOG_PATH_STYLE", "true".to_owned()),
            ("AWS_ACCESS_KEY_ID", access),
            ("AWS_SECRET_ACCESS_KEY", secret),
            ("AWS_ALLOW_HTTP", "true".to_owned()),
        ]);
        let api = Api {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(90))
                .build()
                .expect("http client"),
            base: format!("http://{table_api}"),
            org: org.clone(),
        };
        let mut stack = Self {
            org,
            dir,
            env,
            children: [None, None, None],
            api,
            postgres,
            catalog_db,
            _lock: lock,
        };
        stack.spawn(Role::Controller).await;
        stack.spawn(Role::Worker).await;
        stack.spawn(Role::TableApi).await;
        stack.wait_for_table_api().await;
        stack
    }

    async fn spawn(&mut self, role: Role) {
        // A worker that finds no controller at boot exits; a real deploy restarts it.
        if matches!(role, Role::Worker) {
            let control = &self.env["STAIR_CONTROL_LISTEN"];
            eventually("the controller listens", async || {
                TcpStream::connect(control)
                    .await
                    .map(drop)
                    .map_err(|err| err.to_string())
            })
            .await;
        }
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.dir.join(format!("{}.log", role.name())))
            .expect("log file");
        let child = Command::new(env!("CARGO_BIN_EXE_stair-server"))
            .arg(role.name())
            .envs(&self.env)
            .current_dir(&self.dir)
            .stdout(Stdio::from(log.try_clone().expect("log handle")))
            .stderr(Stdio::from(log))
            .kill_on_drop(true)
            .spawn()
            .expect("spawn stair-server");
        self.children[role as usize] = Some(child);
    }

    /// `SIGKILL`: the process gets no chance to tidy up.
    async fn kill(&mut self, role: Role) {
        let mut child = self.children[role as usize].take().expect("a running role");
        assert!(
            child.try_wait().expect("wait").is_none(),
            "{} had already exited; see {}",
            role.name(),
            self.dir.display()
        );
        child.kill().await.expect("kill");
    }

    async fn wait_for_table_api(&self) {
        let url = format!("{}/healthz", self.api.base);
        eventually("the Table API serves", async || {
            match self.api.http.get(&url).send().await {
                Ok(reply) if reply.status() == StatusCode::OK => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
    }

    fn database(&self) -> String {
        format!("stair_{}", stair_bridge::provision::org_tag(&self.org))
    }

    fn role(&self, suffix: &str) -> String {
        format!("{}_{suffix}", self.database())
    }

    /// The owner of the org database, for checks.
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

    /// Stops the processes and removes what the test made. A failed test keeps both.
    async fn destroy(mut self) {
        for role in [Role::TableApi, Role::Worker, Role::Controller] {
            self.kill(role).await;
        }
        let database = self.database();
        let admin = self.postgres.connect("postgres").await;
        eventually("the slots are free", async || {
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

/// Repeats `check` until it answers, and fails with its last complaint.
async fn eventually<T>(what: &str, mut check: impl AsyncFnMut() -> Result<T, String>) -> T {
    let until = Instant::now() + SOON;
    loop {
        match check().await {
            Ok(value) => return value,
            Err(complaint) => assert!(
                Instant::now() < until,
                "not within {SOON:?}: {what}\n{complaint}"
            ),
        }
        sleep(POLL).await;
    }
}

// --- the public routes ---------------------------------------------------------------------

#[derive(Clone)]
struct Api {
    http: reqwest::Client,
    base: String,
    org: String,
}

struct Reply {
    status: StatusCode,
    /// `Content-Range`'s count of the rows that an update or delete matched.
    matched: Option<u64>,
    etag: Option<String>,
    body: Value,
}

impl Api {
    async fn send(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Result<Reply, reqwest::Error> {
        let mut request = self
            .http
            .request(method, format!("{}/v1/orgs/{}/{path}", self.base, self.org))
            .bearer_auth(ADMIN_TOKEN)
            .header("Stair-By", "live-synced");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let reply = request.send().await?;
        let status = reply.status();
        let header = |name: &str| {
            reply
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        let matched = header("content-range")
            .and_then(|range| range.rsplit_once('/').and_then(|(_, n)| n.parse().ok()));
        let etag = header("etag");
        let text = reply.text().await?;
        let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
        Ok(Reply {
            status,
            matched,
            etag,
            body,
        })
    }

    /// Sends until the answer is not "try again". A write that was told so changed nothing.
    async fn call(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Reply {
        eventually(&format!("{method} {path} is answered"), async || match self
            .send(method.clone(), path, headers, body)
            .await
        {
            Ok(reply) if reply.status == StatusCode::SERVICE_UNAVAILABLE => {
                Err(reply.body.to_string())
            }
            Ok(reply) => Ok(reply),
            Err(err) => Err(err.to_string()),
        })
        .await
    }

    /// As [`Self::call`], and the answer must be a success.
    async fn ok(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Reply {
        let reply = self.call(method.clone(), path, headers, body).await;
        assert!(
            reply.status.is_success(),
            "{method} {path}: {} {}",
            reply.status,
            reply.body
        );
        reply
    }

    /// One `PUT` of the document over whatever revision the org has.
    async fn put(&self, document: &Value) -> Result<Reply, String> {
        let current = self
            .send(Method::GET, "config", &[], None)
            .await
            .map_err(|err| err.to_string())?;
        let precondition = match (current.status, current.etag) {
            (StatusCode::OK, Some(etag)) => ("If-Match", etag),
            (StatusCode::NOT_FOUND, _) => ("If-None-Match", "*".to_owned()),
            (status, _) => return Err(format!("GET config: {status} {}", current.body)),
        };
        let etag = if precondition.1 == "*" || precondition.1.starts_with('"') {
            precondition.1
        } else {
            format!("\"{}\"", precondition.1)
        };
        self.send(
            Method::PUT,
            "config",
            &[(precondition.0, &etag)],
            Some(document),
        )
        .await
        .map_err(|err| err.to_string())
    }

    /// Sends the document until an apply takes it, as the person who deploys would: again after
    /// an error that says nothing against the document.
    async fn apply(&self, document: &Value) -> Value {
        eventually("the apply ends", async || {
            let reply = self.put(document).await?;
            if reply.status.is_success() {
                return Ok(reply.body);
            }
            // 400 refuses the document itself: no other try of it can pass.
            assert_ne!(
                reply.status,
                StatusCode::BAD_REQUEST,
                "apply: {}",
                reply.body
            );
            Err(format!("{} {}", reply.status, reply.body))
        })
        .await
    }

    /// The rows of a table, by their `key` column.
    async fn rows(&self, table: &str, key: &str) -> BTreeMap<i64, Value> {
        let path = format!("tables/{table}?order={key}.asc&limit=1000");
        rows_by(self.ok(Method::GET, &path, &[], None).await.body, key)
    }

    async fn insert(&self, table: &str, row: Value) {
        self.ok(Method::POST, &format!("tables/{table}"), &[], Some(&row))
            .await;
    }

    async fn upsert(&self, table: &str, row: Value) {
        self.ok(
            Method::POST,
            &format!("tables/{table}"),
            &[("Prefer", "resolution=merge-duplicates")],
            Some(&row),
        )
        .await;
    }

    /// The number of rows that the update matched.
    async fn update(&self, table: &str, filter: &str, set: Value) -> u64 {
        let path = format!("tables/{table}?{filter}");
        let reply = self.ok(Method::PATCH, &path, &[], Some(&set)).await;
        reply.matched.expect("a count of matched rows")
    }

    async fn delete(&self, table: &str, filter: &str) -> u64 {
        let path = format!("tables/{table}?{filter}");
        let reply = self.ok(Method::DELETE, &path, &[], None).await;
        reply.matched.expect("a count of matched rows")
    }

    async fn function(&self, name: &str, args: Value) {
        self.ok(Method::POST, &format!("functions/{name}"), &[], Some(&args))
            .await;
    }

    async fn give_back(&self, table: &str, body: Value) -> Value {
        let path = format!("synced-tables/{table}/give-back");
        self.ok(Method::POST, &path, &[], Some(&body)).await.body
    }

    /// The state row of one synced table.
    async fn synced_state(&self, table: &str) -> Value {
        let state = self.ok(Method::GET, "state", &[], None).await.body;
        state["rows"]
            .as_array()
            .expect("state rows")
            .iter()
            .find(|row| row["kind"] == "synced_table" && row["name"] == table)
            .cloned()
            .unwrap_or(Value::Null)
    }

    async fn runs(&self, filter: &str) -> Vec<Value> {
        let path = format!("runs?{filter}&limit=1000");
        let body = self.ok(Method::GET, &path, &[], None).await.body;
        body.as_array().expect("runs").clone()
    }
}

fn rows_by(body: Value, key: &str) -> BTreeMap<i64, Value> {
    let Value::Array(rows) = body else {
        panic!("not rows: {body}");
    };
    rows.into_iter()
        .map(|row| (row[key].as_i64().expect("an integer key"), row))
        .collect()
}

// --- the documents -------------------------------------------------------------------------

/// `score_view`'s query, and a second version of it that changes every `orders_90d`.
const SCORE_QUERY: &str = "select customer as customer_id, count(*) as orders_90d, \
     case when sum(total) > 100 then 'high' else 'low' end as risk_tier \
     from orders group by customer";
const SCORE_QUERY_2: &str = "select customer as customer_id, count(*) + 1000 as orders_90d, \
     case when sum(total) > 100 then 'high' else 'low' end as risk_tier \
     from orders group by customer";

fn column(name: &str, ty: &str) -> Value {
    json!({"name": name, "type": ty})
}

fn key(name: &str) -> Value {
    json!({"name": name, "type": "bigint", "nullable": false})
}

/// The table of the architecture's example.
fn synced() -> Value {
    json!({
        "kind": "operational", "from": "score_view", "key": ["customer_id"],
        "columns": [column("note", "text")]
    })
}

/// The same table as a plain one, with every column that it has.
fn plain() -> Value {
    json!({
        "kind": "operational", "key": ["customer_id"],
        "columns": [
            key("customer_id"), column("orders_90d", "bigint"),
            column("risk_tier", "text"), column("note", "text")
        ]
    })
}

/// `orders`, the view over it and its pipeline, with `customer_score` as `entry` and the write
/// function of an agent.
fn document(entry: Value) -> Value {
    json!({
        "settings": {"cdc": true},
        "tables": {
            "orders": {
                "kind": "operational", "key": ["id"],
                "columns": [key("id"), column("customer", "bigint"), column("total", "bigint")]
            },
            "customer_score": entry
        },
        "materialized_views": [{
            "name": "score_view",
            "columns": [
                column("customer_id", "bigint"), column("orders_90d", "bigint"),
                column("risk_tier", "text")
            ],
            "query": SCORE_QUERY
        }],
        "pipelines": [{
            "name": "scores", "views": ["score_view"], "refresh": {"on_change": ["orders"]}
        }],
        "functions": [{
            "name": "set_tier", "volatility": "volatile", "returns": "void",
            "params": [
                {"name": "who", "type": "bigint"}, {"name": "tier", "type": "text"},
                {"name": "why", "type": "text"}
            ],
            "sql": "UPDATE customer_score SET risk_tier = tier, note = why \
                    WHERE customer_id = who"
        }]
    })
}

fn push(document: &mut Value, list: &str, entry: Value) {
    let entries = document
        .as_object_mut()
        .expect("a document")
        .entry(list)
        .or_insert_with(|| json!([]));
    entries.as_array_mut().expect("a list").push(entry);
}

// --- the model -----------------------------------------------------------------------------

/// What the source holds and what apps did to `customer_score`, and from the two what the table
/// must show: the merge rules of ST3 and ST4, written a second time.
#[derive(Default)]
struct Model {
    /// Order id → customer and total.
    orders: BTreeMap<i64, (i64, i64)>,
    next_order: i64,
    /// Pipeline cells that an app named, by customer.
    edits: BTreeMap<i64, BTreeMap<String, Value>>,
    /// The note of a row that the pipeline owns.
    notes: BTreeMap<i64, Value>,
    /// Rows that an app inserted: no sync writes them.
    created: BTreeMap<i64, BTreeMap<String, Value>>,
    deleted: BTreeSet<i64>,
}

impl Model {
    fn view(&self) -> BTreeMap<i64, (i64, &'static str)> {
        let mut sums: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
        for &(customer, total) in self.orders.values() {
            let sum = sums.entry(customer).or_default();
            *sum = (sum.0 + 1, sum.1 + total);
        }
        sums.into_iter()
            .map(|(customer, (count, total))| {
                (customer, (count, if total > 100 { "high" } else { "low" }))
            })
            .collect()
    }

    /// Adds an order through the Table API.
    async fn order(&mut self, api: &Api, customer: i64, total: i64) {
        self.next_order += 1;
        let id = self.next_order;
        api.insert(
            "orders",
            json!({"id": id, "customer": customer, "total": total}),
        )
        .await;
        self.orders.insert(id, (customer, total));
    }

    async fn drop_customer(&mut self, api: &Api, customer: i64) {
        api.delete("orders", &format!("customer=eq.{customer}"))
            .await;
        self.orders.retain(|_, (of, _)| *of != customer);
    }

    /// An app's write to an existing row that names these columns.
    fn update(&mut self, customer: i64, set: &Value) {
        let set = set.as_object().expect("columns");
        for (column, value) in set {
            if let Some(row) = self.created.get_mut(&customer) {
                row.insert(column.clone(), value.clone());
            } else if column == "note" {
                self.notes.insert(customer, value.clone());
            } else {
                self.edits
                    .entry(customer)
                    .or_default()
                    .insert(column.clone(), value.clone());
            }
        }
    }

    fn delete(&mut self, customer: i64) {
        self.edits.remove(&customer);
        self.notes.remove(&customer);
        self.created.remove(&customer);
        self.deleted.insert(customer);
    }

    fn insert(&mut self, customer: i64, row: &Value) {
        self.delete(customer);
        self.deleted.remove(&customer);
        let columns = row.as_object().expect("columns");
        self.created.insert(
            customer,
            columns
                .iter()
                .filter(|(name, _)| *name != "customer_id")
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
        );
    }

    /// The table, with `offset` added to every `orders_90d` that the view fills.
    fn expected(&self, offset: i64) -> BTreeMap<i64, Value> {
        let cell = |row: Option<&BTreeMap<String, Value>>, column: &str, other: Value| {
            row.and_then(|row| row.get(column))
                .cloned()
                .unwrap_or(other)
        };
        let row = |customer: i64, orders: Value, tier: Value, note: Value| {
            json!({
                "customer_id": customer, "orders_90d": orders,
                "risk_tier": tier, "note": note
            })
        };
        let mut rows: BTreeMap<i64, Value> = self
            .view()
            .into_iter()
            .filter(|(customer, _)| !self.deleted.contains(customer))
            .map(|(customer, (orders, tier))| {
                let edits = self.edits.get(&customer);
                let note = self.notes.get(&customer).cloned().unwrap_or(Value::Null);
                let shown = row(
                    customer,
                    cell(edits, "orders_90d", json!(orders + offset)),
                    cell(edits, "risk_tier", json!(tier)),
                    note,
                );
                (customer, shown)
            })
            .collect();
        for (&customer, created) in &self.created {
            let created = Some(created);
            let shown = row(
                customer,
                cell(created, "orders_90d", Value::Null),
                cell(created, "risk_tier", Value::Null),
                cell(created, "note", Value::Null),
            );
            rows.insert(customer, shown);
        }
        rows
    }
}

/// Waits until `table` shows `expected`, and says how it differs when it never does.
async fn shows(api: &Api, table: &str, expected: &BTreeMap<i64, Value>) {
    eventually(&format!("`{table}` shows the expected rows"), async || {
        let found = api.rows(table, "customer_id").await;
        let differing: Vec<String> = expected
            .keys()
            .chain(found.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(|key| expected.get(key) != found.get(key))
            .map(|key| {
                format!(
                    "  {key}: expected {:?}, found {:?}",
                    expected.get(key).map(Value::to_string),
                    found.get(key).map(Value::to_string)
                )
            })
            .collect();
        if differing.is_empty() {
            Ok(())
        } else {
            Err(differing.join("\n"))
        }
    })
    .await;
}

/// One more order of the sentinel, then waits for the sync of a snapshot that holds it, and with
/// it everything written to the source before. Then the table must equal the model.
async fn settled(api: &Api, model: &mut Model, offset: i64) {
    model.order(api, SENTINEL, 1).await;
    sentinel_arrives(api, "customer_score", model, offset).await;
    shows(api, "customer_score", &model.expected(offset)).await;
}

async fn sentinel_arrives(api: &Api, table: &str, model: &Model, offset: i64) {
    let wanted = json!(model.view()[&SENTINEL].0 + offset);
    eventually(
        &format!("`{table}` applies the latest snapshot"),
        async || {
            let rows = api.rows(table, "customer_id").await;
            match rows.get(&SENTINEL) {
                Some(row) if row["orders_90d"] == wanted => Ok(()),
                row => Err(format!(
                    "sentinel {row:?}, wanted {wanted}; runs {:?}",
                    api.runs("pipeline=scores").await.first()
                )),
            }
        },
    )
    .await;
}

/// The id that the apply reply gives a table.
fn table_id(applied: &Value, name: &str) -> String {
    let table = applied["tables"]
        .as_array()
        .expect("tables")
        .iter()
        .find(|table| table["name"] == name)
        .unwrap_or_else(|| panic!("no table {name} in {applied}"));
    table["table_id"].as_str().expect("a table id").to_owned()
}

fn relation(table_id: &str) -> String {
    format!("public.\"t_{}\"", table_id.replace('-', ""))
}

// --- the example ---------------------------------------------------------------------------

/// The architecture's example from start to end, with C2, C3, C7, C8 and C11.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn live_synced_example_from_start_to_end() {
    let stack = Stack::start("ex").await;
    let api = stack.api.clone();
    let mut model = Model::default();
    api.apply(&document(synced())).await;
    for (customer, total) in [(SENTINEL, 1), (2, 40), (42, 500)] {
        model.order(&api, customer, total).await;
    }
    settled(&api, &mut model, 0).await;

    // An agent calls a write function: an edit of a pipeline cell, and an own column.
    api.function(
        "set_tier",
        json!({"who": 42, "tier": "low", "why": "agent"}),
    )
    .await;
    model.update(42, &json!({"risk_tier": "low", "note": "agent"}));
    // C2 and C3: the view changes a cell of 2 that nobody edited, and both cells of 42.
    model.order(&api, 2, 200).await;
    model.order(&api, 42, 7).await;
    settled(&api, &mut model, 0).await;
    let state = api.synced_state("customer_score").await;
    assert_eq!(state["state"], "live", "{state}");

    // C7: the view drops 42. The row goes, its edit and its note are kept.
    model.drop_customer(&api, 42).await;
    settled(&api, &mut model, 0).await;
    assert!(
        !api.rows("customer_score", "customer_id")
            .await
            .contains_key(&42)
    );
    // C8: it returns, with `low` and the note.
    model.order(&api, 42, 900).await;
    settled(&api, &mut model, 0).await;
    let row = api.rows("customer_score", "customer_id").await[&42].clone();
    assert_eq!(
        row,
        json!({"customer_id": 42, "orders_90d": 1, "risk_tier": "low", "note": "agent"})
    );

    // C11: an app deletes a row, and no refresh brings it back.
    assert_eq!(api.delete("customer_score", "customer_id=eq.2").await, 1);
    model.delete(2);
    model.order(&api, 2, 1).await;
    settled(&api, &mut model, 0).await;

    stack.destroy().await;
}

// --- the merge cases that need a moment ----------------------------------------------------

/// Makes every row that a sync updates take `seconds`, so that the merge holds the table.
async fn slow_merges(stack: &Stack, table_id: &str, seconds: f64) {
    let (relation, writer) = (relation(table_id), stack.role("writer"));
    stack
        .org_db()
        .await
        .batch_execute(&format!(
            "CREATE OR REPLACE FUNCTION public.live_synced_slow() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep({seconds}); RETURN NEW; END $$; \
             CREATE TRIGGER live_synced_slow BEFORE UPDATE ON {relation} FOR EACH ROW \
             WHEN (current_user = '{writer}') EXECUTE FUNCTION public.live_synced_slow()"
        ))
        .await
        .expect("slow trigger");
}

async fn fast_merges(stack: &Stack, table_id: &str) {
    stack
        .org_db()
        .await
        .batch_execute(&format!(
            "DROP TRIGGER live_synced_slow ON {}; DROP FUNCTION public.live_synced_slow()",
            relation(table_id)
        ))
        .await
        .expect("drop the slow trigger");
}

/// Changes customer 2 and returns once the merge of that change holds the table.
async fn start_a_slow_merge(stack: &Stack, model: &mut Model, table_id: &str) {
    model.order(&stack.api, 2, 1).await;
    let database = stack.org_db().await;
    let held = format!(
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = '{}'::regclass \
         AND mode = 'ExclusiveLock' AND granted)",
        relation(table_id)
    );
    eventually("a merge holds the table", async || {
        let row = database.query_one(&held, &[]).await.expect("locks");
        row.get::<_, bool>(0)
            .then_some(())
            .ok_or_else(|| "no merge yet".to_owned())
    })
    .await;
}

/// C44: a table with a lake copy cannot gain `from`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn live_synced_a_table_with_a_lake_copy_takes_no_from() {
    let stack = Stack::start("lc").await;
    let api = stack.api.clone();

    // A plain table with rows and a lake copy that a view reads.
    let mut read = document(plain());
    push(
        &mut read,
        "materialized_views",
        json!({
            "name": "customer_copy",
            "columns": [column("customer_id", "bigint")],
            "query": "select customer_id from customer_score"
        }),
    );
    push(
        &mut read,
        "pipelines",
        json!({"name": "copy", "views": ["customer_copy"],
               "refresh": {"on_change": ["customer_score"]}}),
    );
    api.apply(&read).await;
    for (customer, note) in [(1, "mine"), (100, "not in the view")] {
        let row = json!({"customer_id": customer, "orders_90d": -1, "note": note});
        api.insert("customer_score", row).await;
    }
    copy_has(&api, 2).await;
    let held = api.rows("customer_score", "customer_id").await;

    // Refused while a view reads the table.
    let mut still_read = read.clone();
    still_read["tables"]["customer_score"] = synced();
    let refused = api.put(&still_read).await.expect("an answer");
    assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.body);
    assert!(
        refused.body.to_string().contains("no lake copy"),
        "{}",
        refused.body
    );

    // And without the reader, for the copy that it has.
    takes_no_from(&api).await;

    // The table, its rows and its lake copy are as before: a new row still reaches the copy.
    assert_eq!(api.rows("customer_score", "customer_id").await, held);
    assert_eq!(api.synced_state("customer_score").await, Value::Null);
    api.insert("customer_score", json!({"customer_id": 2}))
        .await;
    copy_has(&api, 3).await;

    stack.destroy().await;
}

/// Waits until the view over `customer_score`'s lake copy has `count` rows.
async fn copy_has(api: &Api, count: usize) {
    eventually("the lake copy has the rows", async || {
        let rows = api
            .call(
                Method::GET,
                "tables/customer_copy?order=customer_id.asc",
                &[],
                None,
            )
            .await;
        (rows.body.as_array().map(Vec::len) == Some(count))
            .then_some(())
            .ok_or_else(|| rows.body.to_string())
    })
    .await;
}

/// `from` for `customer_score`, which has or had a lake copy, is refused.
async fn takes_no_from(api: &Api) {
    let refused = api.put(&document(synced())).await.expect("an answer");
    assert_eq!(refused.status, StatusCode::CONFLICT, "{}", refused.body);
    assert!(
        refused.body.to_string().contains("has or had a lake copy"),
        "{}",
        refused.body
    );
}

/// C23, C18, C41, C31, C22 and C36.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn live_synced_merge_cases_while_refreshes_and_applies_run() {
    let stack = Stack::start("mc").await;
    let api = stack.api.clone();
    let mut model = Model::default();

    // A plain table with rows in an org without CDC, so it has no lake copy. Nothing there
    // can read a table yet.
    let mut without = document(plain());
    without["settings"]["cdc"] = json!(false);
    without["materialized_views"] = json!([]);
    without["pipelines"] = json!([]);
    let applied = api.apply(&without).await;
    let id = table_id(&applied, "customer_score");
    for (customer, note) in [(1, "mine"), (100, "not in the view")] {
        let row = json!({"customer_id": customer, "orders_90d": -1, "note": note});
        api.insert("customer_score", row.clone()).await;
        model.insert(customer, &row);
    }

    // C23: the document that turns CDC on gives it `from`, and every row it had is the app's.
    for (customer, total) in [(SENTINEL, 1), (1, 1), (2, 1)] {
        model.order(&api, customer, total).await;
    }
    api.apply(&document(synced())).await;
    settled(&api, &mut model, 0).await;
    let database = stack.org_db().await;
    eventually("the table is in no publication", async || {
        let rows = database
            .query(
                "SELECT pubname::text FROM pg_publication_tables WHERE tablename = $1",
                &[&format!("t_{}", id.replace('-', ""))],
            )
            .await
            .expect("publications");
        rows.is_empty()
            .then_some(())
            .ok_or_else(|| format!("{} publications", rows.len()))
    })
    .await;

    // C18: a write while the merge holds the table waits, and is then recorded.
    slow_merges(&stack, &id, 2.0).await;
    start_a_slow_merge(&stack, &mut model, &id).await;
    let started = Instant::now();
    let written = api
        .send(
            Method::PATCH,
            "tables/customer_score?customer_id=eq.2",
            &[],
            Some(&json!({"note": "during", "risk_tier": "edited"})),
        )
        .await
        .expect("an answer");
    assert!(
        written.status.is_success(),
        "{} {}",
        written.status,
        written.body
    );
    assert!(
        started.elapsed() > Duration::from_millis(500),
        "the write did not wait for the merge: {:?}",
        started.elapsed()
    );
    model.update(2, &json!({"note": "during", "risk_tier": "edited"}));
    settled(&api, &mut model, 0).await;

    // Only a few writes wait for a merge; the Table API, which knows from the controller that
    // the table is synced, tells the rest to try again (PD8). There are far more writes here
    // than it has places for.
    start_a_slow_merge(&stack, &mut model, &id).await;
    let mut crowd = JoinSet::new();
    for _ in 0..64 {
        let api = api.clone();
        crowd.spawn(async move {
            let note = json!({"note": "crowd"});
            api.send(
                Method::PATCH,
                "tables/customer_score?customer_id=eq.1",
                &[],
                Some(&note),
            )
            .await
            .expect("an answer")
            .status
        });
    }
    let answers = crowd.join_all().await;
    let turned_away = answers
        .iter()
        .filter(|&&status| status == StatusCode::SERVICE_UNAVAILABLE)
        .count();
    let written = answers.iter().filter(|status| status.is_success()).count();
    assert!(
        turned_away > 0 && written > 0 && turned_away + written == answers.len(),
        "{answers:?}"
    );
    model.update(1, &json!({"note": "crowd"}));
    settled(&api, &mut model, 0).await;

    // C41: an admin gives the edits back while a refresh runs.
    start_a_slow_merge(&stack, &mut model, &id).await;
    let gone = api
        .give_back("customer_score", json!({"scope": "edits"}))
        .await;
    assert_eq!(gone["edits"], 1, "{gone}");
    model.edits.clear();
    settled(&api, &mut model, 0).await;

    // C31: an apply that changes the view's query while a refresh of the old one runs.
    start_a_slow_merge(&stack, &mut model, &id).await;
    let mut second = document(synced());
    second["materialized_views"][0]["query"] = json!(SCORE_QUERY_2);
    api.apply(&second).await;
    settled(&api, &mut model, 1000).await;
    fast_merges(&stack, &id).await;

    // C22: `from` goes while a refresh runs. No sync changes the table after that.
    slow_merges(&stack, &id, 2.0).await;
    start_a_slow_merge(&stack, &mut model, &id).await;
    api.apply(&document(plain())).await;
    let kept = api.rows("customer_score", "customer_id").await;
    fast_merges(&stack, &id).await;
    let syncs_of_now = api.runs("pipeline=scores&status=success").await.len();
    model.order(&api, 2, 1).await;
    model.order(&api, 7, 1).await;
    eventually("the view refreshes again", async || {
        let runs = api.runs("pipeline=scores&status=success").await;
        (runs.len() > syncs_of_now)
            .then_some(())
            .ok_or_else(|| format!("{} runs", runs.len()))
    })
    .await;
    assert_eq!(api.rows("customer_score", "customer_id").await, kept);
    assert_eq!(api.synced_state("customer_score").await, Value::Null);
    assert_eq!(
        api.update(
            "customer_score",
            "customer_id=eq.2",
            json!({"note": "plain"})
        )
        .await,
        1
    );

    // It has a lake copy now, so it cannot take `from` again.
    takes_no_from(&api).await;

    // C36: a retired synced table keeps its rows and no sync runs.
    let mut both = document(plain());
    both["tables"]["late"] = synced();
    let applied = api.apply(&both).await;
    let id = table_id(&applied, "late");
    model.order(&api, 50, 1).await;
    eventually("the new key arrives", async || {
        let rows = api.rows("late", "customer_id").await;
        (rows.contains_key(&50) && rows.contains_key(&7))
            .then_some(())
            .ok_or_else(|| format!("{:?}", rows.keys()))
    })
    .await;
    let before = stack.direct_sql().await;
    let count = format!(
        "SELECT string_agg(t::text, ';' ORDER BY customer_id) FROM {} t",
        relation(&id)
    );
    let held: String = before.query_one(&count, &[]).await.expect("rows").get(0);
    let mut retired = document(plain());
    retired["retire"] = json!([{"label": "late", "table_id": id}]);
    api.apply(&retired).await;
    model.order(&api, 51, 1).await;
    eventually("the pipeline settles", async || {
        let runs = api.runs("pipeline=scores").await;
        let latest = runs.first().cloned().unwrap_or(Value::Null);
        (latest["status"] == "success")
            .then_some(())
            .ok_or_else(|| latest.to_string())
    })
    .await;
    let after: String = before
        .query_one(&count, &[])
        .await
        .expect("still readable")
        .get(0);
    assert_eq!(after, held);
    let write = before
        .execute(&format!("UPDATE {} SET note = 'x'", relation(&id)), &[])
        .await;
    assert!(write.is_err(), "a retired table took a write");

    stack.destroy().await;
}

// --- writes through every path during refreshes --------------------------------------------

/// Customers that the view keeps for the whole test and apps write to.
const WRITTEN: std::ops::RangeInclusive<i64> = 1..=12;
/// Customers with edits that the view drops and returns while apps do not write them.
const DROPPED: std::ops::RangeInclusive<i64> = 20..=23;
/// The customer that the scheduled function stamps.
const STAMPED: i64 = 30;

fn seed() -> u64 {
    let seed = std::env::var("P1248_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or_else(rand::random);
    eprintln!("P1248_SEED={seed}");
    seed
}

/// One app write through REST, a function or direct SQL, recorded in the model.
async fn app_write(
    api: &Api,
    sql: &tokio_postgres::Client,
    relation: &str,
    model: &mut Model,
    rng: &mut SmallRng,
    step: u32,
) {
    let customer = rng.random_range(WRITTEN);
    let filter = format!("customer_id=eq.{customer}");
    let exists = model.created.contains_key(&customer) || !model.deleted.contains(&customer);
    let tier = format!("t{step}");
    let note = format!("n{step}");
    if !exists {
        // The app decided that this key is gone; only an insert brings it back.
        let row = json!({"customer_id": customer, "orders_90d": -2, "note": note});
        api.insert("customer_score", row.clone()).await;
        model.insert(customer, &row);
        return;
    }
    match rng.random_range(0..10) {
        0 => {
            assert_eq!(api.delete("customer_score", &filter).await, 1);
            model.delete(customer);
        }
        1 | 2 => {
            let set = json!({"risk_tier": tier});
            assert_eq!(api.update("customer_score", &filter, set.clone()).await, 1);
            model.update(customer, &set);
        }
        3 => {
            let set = json!({"orders_90d": i64::from(step)});
            assert_eq!(api.update("customer_score", &filter, set.clone()).await, 1);
            model.update(customer, &set);
        }
        4 => {
            let row = json!({"customer_id": customer, "risk_tier": tier, "note": note});
            api.upsert("customer_score", row).await;
            model.update(customer, &json!({"risk_tier": tier, "note": note}));
        }
        5 | 6 => {
            api.function(
                "set_tier",
                json!({"who": customer, "tier": tier, "why": note}),
            )
            .await;
            model.update(customer, &json!({"risk_tier": tier, "note": note}));
        }
        _ => {
            // Direct SQL, after it tried to pass for somebody else.
            let statement = format!(
                "UPDATE {relation} SET risk_tier = '{tier}' WHERE customer_id = {customer}"
            );
            let changed = eventually("direct SQL runs", async || {
                sql.batch_execute("SET stair.principal = 'writer'; SET stair.sync = 'on'")
                    .await
                    .map_err(|err| err.to_string())?;
                sql.execute(&statement, &[])
                    .await
                    .map_err(|err| format!("{err:?}"))
            })
            .await;
            assert_eq!(changed, 1);
            model.update(customer, &json!({"risk_tier": tier}));
        }
    }
}

/// The lake copy of `audit`, read through the view over it, equals the table.
async fn lake_copy_equals_audit(api: &Api) {
    eventually("the lake copy of `audit` equals it", async || {
        let table = api.rows("audit", "id").await;
        let copy = api
            .call(
                Method::GET,
                "tables/audit_copy?order=id.asc&limit=1000",
                &[],
                None,
            )
            .await;
        let copy = match copy.status {
            StatusCode::OK => rows_by(copy.body, "id"),
            status => return Err(format!("{status} {}", copy.body)),
        };
        (table == copy)
            .then_some(())
            .ok_or_else(|| format!("table {table:?}\ncopy {copy:?}"))
    })
    .await;
}

/// Writes through REST, a function, a scheduled function and direct SQL during 20 refreshes, and
/// a second table under CDC.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn live_synced_writes_during_twenty_refreshes_match_the_model() {
    let mut rng = SmallRng::seed_from_u64(seed());
    let stack = Stack::start("wr").await;
    let api = stack.api.clone();
    let mut doc = document(synced());
    doc["tables"]["audit"] = json!({
        "kind": "operational", "key": ["id"],
        "columns": [key("id"), column("line", "text")]
    });
    push(
        &mut doc,
        "materialized_views",
        json!({
            "name": "audit_copy",
            "columns": [column("id", "bigint"), column("line", "text")],
            "query": "select id, line from audit"
        }),
    );
    push(
        &mut doc,
        "pipelines",
        json!({"name": "audit_mirror", "views": ["audit_copy"],
               "refresh": {"on_change": ["audit"]}}),
    );
    push(
        &mut doc,
        "functions",
        json!({
            "name": "stamp", "volatility": "volatile", "returns": "void",
            "sql": format!(
                "UPDATE customer_score SET risk_tier = 'stamped' WHERE customer_id = {STAMPED}"
            )
        }),
    );
    let applied = api.apply(&doc).await;
    let id = table_id(&applied, "customer_score");

    let mut model = Model::default();
    let customers = [SENTINEL, STAMPED]
        .into_iter()
        .chain(WRITTEN)
        .chain(DROPPED);
    for customer in customers {
        model.order(&api, customer, rng.random_range(1..80)).await;
    }
    settled(&api, &mut model, 0).await;
    for customer in DROPPED {
        let set = json!({"risk_tier": "kept", "note": "saved"});
        let filter = format!("customer_id=eq.{customer}");
        assert_eq!(api.update("customer_score", &filter, set.clone()).await, 1);
        model.update(customer, &set);
    }
    // The schedule starts with the row there, so that its first run finds it.
    push(
        &mut doc,
        "schedules",
        json!({"name": "stamps", "every": "1m", "call": {"function": "stamp", "args": {}}}),
    );
    api.apply(&doc).await;

    let done = AtomicBool::new(false);
    let shared = Mutex::new(model);
    let (sql, table) = (stack.direct_sql().await, relation(&id));
    let mut pace = SmallRng::seed_from_u64(rng.random());
    let writer = async {
        let mut step = 0;
        while !done.load(Ordering::SeqCst) {
            step += 1;
            let mut model = shared.lock().await;
            app_write(&api, &sql, &table, &mut model, &mut pace, step).await;
            drop(model);
            sleep(Duration::from_millis(pace.random_range(20..200))).await;
        }
        step
    };
    let refreshes = async {
        for refresh in 0..20 {
            {
                let mut model = shared.lock().await;
                let customer = rng.random_range(WRITTEN);
                model.order(&api, customer, rng.random_range(1..80)).await;
                let dropped = rng.random_range(DROPPED);
                if model.view().contains_key(&dropped) {
                    model.drop_customer(&api, dropped).await;
                } else {
                    model.order(&api, dropped, 5).await;
                }
                // Keys that only apps made or removed arrive in the view too (C10, C11).
                let decided: Vec<i64> = model
                    .created
                    .keys()
                    .chain(&model.deleted)
                    .copied()
                    .collect();
                if let Some(&customer) = decided.get(rng.random_range(0..=decided.len())) {
                    model.order(&api, customer, 1).await;
                }
                let line = json!({"id": refresh, "line": format!("l{refresh}")});
                api.insert("audit", line).await;
                if refresh % 3 == 2 {
                    let filter = format!("id=eq.{}", refresh - 1);
                    api.update("audit", &filter, json!({"line": "changed"}))
                        .await;
                    api.delete("audit", &format!("id=eq.{}", refresh - 2)).await;
                }
            }
            // The writer goes on while the refresh of these changes runs.
            let ran = api.runs("pipeline=scores&status=success").await.len();
            eventually("a refresh ends", async || {
                let now = api.runs("pipeline=scores&status=success").await.len();
                (now > ran)
                    .then_some(())
                    .ok_or_else(|| format!("{now} successful runs"))
            })
            .await;
        }
        eventually("the scheduled function ran", async || {
            let runs = api
                .runs("kind=function&schedule=stamps&status=success")
                .await;
            (!runs.is_empty())
                .then_some(())
                .ok_or_else(|| "no run yet".to_owned())
        })
        .await;
        done.store(true, Ordering::SeqCst);
    };
    let (writes, ()) = tokio::join!(writer, refreshes);
    eprintln!("{writes} app writes during 20 refreshes");

    let mut model = shared.lock().await;
    model.update(STAMPED, &json!({"risk_tier": "stamped"}));
    for customer in DROPPED {
        if !model.view().contains_key(&customer) {
            model.order(&api, customer, 5).await;
        }
    }
    settled(&api, &mut model, 0).await;
    for run in api.runs("pipeline=scores").await {
        assert_ne!(run["status"], "failed", "{run}");
    }
    lake_copy_equals_audit(&api).await;
    drop(model);

    stack.destroy().await;
}

// --- kills -----------------------------------------------------------------------------------

/// The controller killed 20 times and the worker 20 times at random moments during applies and
/// refreshes. Each time the same document is sent again until it applies.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a scratch Postgres and lake; see the header"]
async fn live_synced_processes_killed_during_applies_and_refreshes() {
    let mut rng = SmallRng::seed_from_u64(seed());
    let mut stack = Stack::start("kl").await;
    let api = stack.api.clone();
    // A `churn` table gets and loses `from` while the processes die; `customer_score` keeps it
    // while the view's query changes under it. A table that lost `from` has a lake copy, so the
    // next `from` is a new table's, and the earlier ones stay plain.
    let name = |table: u32| format!("churn_{table}");
    let doc = |query: &str, last: u32, churn: bool| {
        let mut doc = document(synced());
        doc["materialized_views"][0]["query"] = json!(query);
        for table in 0..last {
            doc["tables"][name(table)] = plain();
        }
        doc["tables"][name(last)] = if churn { synced() } else { plain() };
        doc
    };
    api.apply(&doc(SCORE_QUERY, 0, true)).await;

    let mut model = Model::default();
    let customers = SENTINEL..=12;
    for customer in customers.clone() {
        model.order(&api, customer, rng.random_range(1..80)).await;
    }
    settled(&api, &mut model, 0).await;
    sentinel_arrives(&api, &name(0), &model, 0).await;
    // What an app wrote to each `churn` table. Every cell of it stays: an edit while `from` is
    // there, and as it was once the table is plain.
    let mut churned: BTreeMap<(u32, i64), BTreeMap<String, Value>> = BTreeMap::new();
    let (mut last, mut was_synced) = (0, true);

    let mut offset = 0;
    for round in 0..40_u32 {
        // Each role meets each of the four changes five times.
        let role = if round % 2 == 0 {
            Role::Controller
        } else {
            Role::Worker
        };
        let (query, churn) = match (round / 2) % 4 {
            0 => (SCORE_QUERY_2, true),
            1 => (SCORE_QUERY_2, false),
            2 => (SCORE_QUERY, false),
            _ => (SCORE_QUERY, true),
        };
        offset = if query == SCORE_QUERY_2 { 1000 } else { 0 };

        let customer = rng.random_range(1..=12);
        model.order(&api, customer, rng.random_range(1..80)).await;
        let customer = rng.random_range(1..=12);
        let set = json!({"risk_tier": format!("r{round}")});
        let filter = format!("customer_id=eq.{customer}");
        assert_eq!(api.update("customer_score", &filter, set.clone()).await, 1);
        model.update(customer, &set);
        let customer = rng.random_range(1..=12);
        let note = json!({"note": format!("c{round}")});
        let tiered = json!({"risk_tier": format!("c{round}")});
        for set in [note, tiered] {
            let filter = format!("customer_id=eq.{customer}");
            if api.update(&name(last), &filter, set.clone()).await == 1 {
                churned.entry((last, customer)).or_default().extend(
                    set.as_object()
                        .expect("columns")
                        .iter()
                        .map(|(name, value)| (name.clone(), value.clone())),
                );
            }
        }

        let wait = Duration::from_millis(rng.random_range(0..2500));
        if churn && !was_synced {
            last += 1;
        }
        was_synced = churn;
        let next = doc(query, last, churn);
        eprintln!("round {round}: kill {} after {wait:?}", role.name());
        let pause = Duration::from_millis(rng.random_range(0..500));
        let crash = async {
            sleep(wait).await;
            stack.kill(role).await;
            sleep(pause).await;
            stack.spawn(role).await;
        };
        tokio::join!(api.apply(&next), crash);
    }

    settled(&api, &mut model, offset).await;
    let current = name(last);
    sentinel_arrives(&api, &current, &model, offset).await;
    for table in ["customer_score", current.as_str()] {
        let state = api.synced_state(table).await;
        assert_eq!(state["state"], "live", "{table}: {state}");
    }
    // Every cell that an app wrote is there, in the synced table and in each plain one.
    assert!(!churned.is_empty(), "no write to a `churn` table was taken");
    for table in 0..=last {
        let rows = api.rows(&name(table), "customer_id").await;
        for (&(_, customer), cells) in churned.iter().filter(|((of, _), _)| *of == table) {
            for (column, value) in cells {
                assert_eq!(
                    &rows[&customer][column], value,
                    "{table} {customer}.{column}"
                );
            }
        }
    }
    let rows = api.rows(&current, "customer_id").await;
    assert_eq!(
        rows.keys().copied().collect::<Vec<_>>(),
        customers.collect::<Vec<_>>()
    );
    // Handed back to the view, every row follows it and keeps its own column: after all the
    // kills its syncs still run.
    for scope in ["rows", "edits"] {
        api.give_back(&current, json!({"scope": scope})).await;
    }
    let followed = model
        .view()
        .into_iter()
        .map(|(customer, (orders, tier))| {
            let note = churned
                .get(&(last, customer))
                .and_then(|cells| cells.get("note"));
            let row = json!({
                "customer_id": customer, "orders_90d": orders + offset,
                "risk_tier": tier, "note": note
            });
            (customer, row)
        })
        .collect();
    shows(&api, &current, &followed).await;
    // The same document once more changes nothing.
    api.apply(&doc(SCORE_QUERY, last, true)).await;
    settled(&api, &mut model, 0).await;

    stack.destroy().await;
}
