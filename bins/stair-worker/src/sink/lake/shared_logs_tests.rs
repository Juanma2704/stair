// SPDX-License-Identifier: Apache-2.0
//! `SharedLogs` (P12.44 V22, V23) and the architecture B-5 comparison.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::future::join_all;
use stair_bridge::Secret;

use super::*;
use crate::control_fake::FakeControl;

const ROLE: &str = "pg-stair_acme_writer";

struct FakeLog {
    refused: AtomicBool,
}

/// Counts opens; `fail` makes the next opens fail, `refuse` makes them fail with a login refusal.
struct Opener {
    opens: Arc<AtomicUsize>,
    fail: Arc<AtomicBool>,
    refuse: Arc<AtomicBool>,
}

impl Opener {
    fn logs(&self) -> Arc<SharedLogs<FakeLog>> {
        self.logs_with(crate::control_fake::idle_client())
    }

    fn logs_with(&self, credentials: CredentialClient) -> Arc<SharedLogs<FakeLog>> {
        let (opens, fail, refuse) = (
            Arc::clone(&self.opens),
            Arc::clone(&self.fail),
            Arc::clone(&self.refuse),
        );
        SharedLogs::new(
            move |_pg| {
                let (opens, fail, refuse) =
                    (Arc::clone(&opens), Arc::clone(&fail), Arc::clone(&refuse));
                Box::pin(async move {
                    opens.fetch_add(1, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    if fail.load(Ordering::SeqCst) {
                        return Err(OpenError::new(
                            TaskError::new("connect failed"),
                            refuse.load(Ordering::SeqCst),
                        ));
                    }
                    Ok(FakeLog {
                        refused: AtomicBool::new(false),
                    })
                })
            },
            |log| log.refused.load(Ordering::SeqCst),
            credentials,
        )
    }

    fn opened(&self) -> usize {
        self.opens.load(Ordering::SeqCst)
    }
}

fn opener() -> Opener {
    Opener {
        opens: Arc::default(),
        fail: Arc::default(),
        refuse: Arc::default(),
    }
}

fn pg(user: &str, password: &str) -> PgConfig {
    PgConfig::new(
        "pooler",
        6432,
        user,
        Secret::new(password.to_owned()),
        "stair_acme",
    )
}

fn refuse(log: &FakeLog) {
    log.refused.store(true, Ordering::SeqCst);
}

#[tokio::test]
async fn shared_logs_one_key_opens_once_and_the_password_is_not_part_of_the_key() {
    let counting = opener();
    let logs = counting.logs();

    let held = join_all((0..10).map(|_| logs.connect(pg("writer", "one"), ROLE)))
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("connect");
    assert_eq!(counting.opened(), 1);
    assert!(held.iter().all(|log| Arc::ptr_eq(log, &held[0])));

    let other_user = logs
        .connect(pg("reader", "one"), ROLE)
        .await
        .expect("other user");
    assert_eq!(counting.opened(), 2);
    assert!(!Arc::ptr_eq(&other_user, &held[0]));

    let other_password = logs
        .connect(pg("writer", "two"), ROLE)
        .await
        .expect("password");
    assert_eq!(counting.opened(), 2);
    assert!(Arc::ptr_eq(&other_password, &held[0]));
}

#[tokio::test]
async fn shared_logs_reconnect_after_the_last_holder_drops() {
    let counting = opener();
    let logs = counting.logs();

    drop(
        logs.connect(pg("writer", "one"), ROLE)
            .await
            .expect("first"),
    );
    drop(
        logs.connect(pg("writer", "one"), ROLE)
            .await
            .expect("second"),
    );

    assert_eq!(counting.opened(), 2);
}

#[tokio::test]
async fn shared_logs_a_failed_open_stores_nothing_and_the_next_call_retries() {
    let counting = opener();
    let logs = counting.logs();

    counting.fail.store(true, Ordering::SeqCst);
    assert!(logs.connect(pg("writer", "one"), ROLE).await.is_err());
    counting.fail.store(false, Ordering::SeqCst);
    let log = logs
        .connect(pg("writer", "one"), ROLE)
        .await
        .expect("retry");
    let again = logs
        .connect(pg("writer", "one"), ROLE)
        .await
        .expect("shared");

    assert_eq!(counting.opened(), 2);
    assert!(Arc::ptr_eq(&log, &again));
}

#[tokio::test]
async fn shared_logs_a_refused_log_is_replaced_and_evict_forgets_the_key() {
    let counting = opener();
    let logs = counting.logs();

    let first = logs
        .connect(pg("writer", "one"), ROLE)
        .await
        .expect("first");
    refuse(&first);
    let second = logs
        .connect(pg("writer", "one"), ROLE)
        .await
        .expect("replaced");
    assert!(!Arc::ptr_eq(&first, &second));
    assert_eq!(counting.opened(), 2);

    logs.evict(&pg("writer", "one"));
    let third = logs
        .connect(pg("writer", "one"), ROLE)
        .await
        .expect("after evict");
    assert!(!Arc::ptr_eq(&second, &third));
    assert_eq!(counting.opened(), 3);
}

#[tokio::test]
async fn shared_logs_settle_drops_the_cached_password_only_for_a_refused_log() {
    let control = FakeControl::default();
    let credentials = control.client().await;
    let counting = opener();
    let logs = counting.logs_with(credentials.clone());
    let config = pg("writer", "one");

    credentials
        .role_password(ROLE)
        .await
        .expect("role")
        .expect("fetch");
    credentials
        .role_password(ROLE)
        .await
        .expect("role")
        .expect("cached");
    assert_eq!(control.role_calls(), 1);

    let log = logs.connect(config.clone(), ROLE).await.expect("connect");
    assert!(!logs.settle(&config, &log, ROLE));
    credentials
        .role_password(ROLE)
        .await
        .expect("role")
        .expect("still cached");
    assert_eq!(control.role_calls(), 1);
    assert!(Arc::ptr_eq(
        &log,
        &logs.connect(config.clone(), ROLE).await.expect("kept")
    ));

    refuse(&log);
    assert!(logs.settle(&config, &log, ROLE));
    credentials
        .role_password(ROLE)
        .await
        .expect("role")
        .expect("refetched");
    assert_eq!(control.role_calls(), 2);
    let fresh = logs.connect(config, ROLE).await.expect("after settle");
    assert!(!Arc::ptr_eq(&log, &fresh));
}

#[tokio::test]
async fn shared_logs_the_map_does_not_keep_dead_keys() {
    let counting = opener();
    let logs = counting.logs();

    for n in 0..100 {
        drop(
            logs.connect(pg(&format!("writer_{n}"), "one"), ROLE)
                .await
                .expect("connect"),
        );
    }
    let live = logs
        .connect(pg("writer_live", "one"), ROLE)
        .await
        .expect("live");

    let held = logs.keys.lock().expect("keys").len();
    assert!(held <= 2, "{held} keys for one live log");
    drop(live);
}

// ---- B-5: ten tasks on one `PgLog` against ten on their own ----

mod live {
    use std::num::NonZeroU32;
    use std::time::Duration;

    use opendal::Operator;
    use stair_bridge::provision::{OrgRoles, render_meta, render_org_database};
    use stair_bridge::{PgLog, PgLogConfig, PgLogFaults, PgProvision, S3Storage};
    use stair_log::{LogAppend, LogProvision, LogRecord, ReadFrom, StreamSpec};
    use tokio_postgres::Client;

    use super::*;

    const TASKS: usize = 10;
    const MEASURE: Duration = Duration::from_secs(5);

    async fn client_for(url: &str, database: Option<&str>) -> Client {
        let mut config: tokio_postgres::Config = url.parse().expect("SERVING_POSTGRES_URL");
        if let Some(database) = database {
            config.dbname(database);
        }
        let (client, connection) = config
            .connect(tokio_postgres::NoTls)
            .await
            .expect("connect (is SERVING_POSTGRES_URL up?)");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    /// One disposable org database with the meta tables and an in-memory object store.
    struct Fixture {
        url: String,
        database: String,
        roles: OrgRoles,
        memory: Operator,
    }

    impl Fixture {
        async fn create() -> Self {
            let url = std::env::var("SERVING_POSTGRES_URL").expect("SERVING_POSTGRES_URL");
            let admin = client_for(&url, None).await;
            let database = format!("shared_logs_{}", std::process::id());
            let owner: String = admin
                .query_one("SELECT current_user::text", &[])
                .await
                .expect("owner")
                .get(0);
            let roles = OrgRoles {
                owner,
                writer: format!("{database}_writer"),
                table_api: format!("{database}_api"),
            };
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
            let db = client_for(&url, Some(&database)).await;
            for statement in render_meta(&roles).expect("meta") {
                db.batch_execute(statement.sql()).await.expect("meta DDL");
            }
            Self {
                url,
                database,
                roles,
                memory: Operator::new(opendal::services::Memory::default()).expect("memory"),
            }
        }

        fn pg_config(&self) -> PgConfig {
            let mut config = PgConfig::from_url(&self.url).expect("url");
            config.database.clone_from(&self.database);
            config
        }

        async fn log(&self) -> Arc<PgLog> {
            let config = PgLogConfig {
                database: self.pg_config(),
                bucket: "bucket".to_owned(),
                prefix: "log".to_owned(),
                objects: S3Storage {
                    region: None,
                    endpoint: None,
                    path_style: false,
                    credentials: None,
                },
                inline_max_bytes: 4096,
                inline_cap_bytes: 1 << 20,
            };
            Arc::new(
                PgLog::connect_with(config, self.memory.clone(), PgLogFaults::default())
                    .await
                    .expect("connect PgLog"),
            )
        }

        async fn stream(&self, name: String) -> StreamId {
            let stream = StreamId::new(name);
            let spec = StreamSpec {
                partitions: NonZeroU32::MIN,
                max_record_bytes: NonZeroU32::new(1 << 20).expect("bytes"),
            };
            PgProvision::new(self.pg_config())
                .ensure(&stream, &spec)
                .await
                .expect("ensure");
            stream
        }

        async fn teardown(self) {
            let admin = client_for(&self.url, None).await;
            let _ = admin
                .batch_execute(&format!("DROP DATABASE \"{}\" WITH (FORCE)", self.database))
                .await;
            let _ = admin
                .batch_execute(&format!(
                    "DROP ROLE \"{}\"; DROP ROLE \"{}\"",
                    self.roles.writer, self.roles.table_api
                ))
                .await;
        }
    }

    /// Appends per second across `TASKS` tasks, task `n` on `logs[n]`, each with one idle cursor.
    async fn append_rate(fixture: &Fixture, logs: &[Arc<PgLog>], tag: &str) -> f64 {
        let mut tasks = Vec::new();
        for (n, log) in logs.iter().enumerate() {
            let appends = fixture.stream(format!("{tag}_append_{n}")).await;
            let idle = fixture.stream(format!("{tag}_idle_{n}")).await;
            let log = Arc::clone(log);
            tasks.push(tokio::spawn(async move {
                let mut cursor = log
                    .read(&idle, Partition::new(0), ReadFrom::Start)
                    .await
                    .expect("idle cursor");
                let idle_cursor =
                    tokio::spawn(async move { while cursor.next().await.is_some() {} });
                let record = LogRecord {
                    key: bytes::Bytes::from_static(b"k"),
                    value: Some(bytes::Bytes::from_static(b"v")),
                };
                let started = Instant::now();
                let mut appended = 0_u64;
                while started.elapsed() < MEASURE {
                    appended += log
                        .append(&appends, std::slice::from_ref(&record))
                        .await
                        .iter()
                        .filter(|result| result.is_ok())
                        .count() as u64;
                }
                idle_cursor.abort();
                appended
            }));
        }
        let total: u64 = join_all(tasks)
            .await
            .into_iter()
            .map(|done| done.expect("task"))
            .sum();
        total as f64 / MEASURE.as_secs_f64()
    }

    /// Prints the two rates for a human to record in architecture B-5.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL, a disposable Postgres 16 (architecture B-5)"]
    async fn live_shared_logs_throughput() {
        let fixture = Fixture::create().await;
        let one = fixture.log().await;
        let shared = append_rate(&fixture, &vec![one; TASKS], "shared").await;
        let mut own = Vec::new();
        for _ in 0..TASKS {
            own.push(fixture.log().await);
        }
        let separate = append_rate(&fixture, &own, "own").await;
        println!(
            "B-5 appends/s over {TASKS} tasks: one shared PgLog {shared:.1}, one PgLog per task {separate:.1}"
        );
        fixture.teardown().await;
    }
}

#[tokio::test]
async fn shared_logs_a_failed_open_drops_the_cached_password_only_for_a_login_refusal() {
    let control = FakeControl::default();
    let credentials = control.client().await;
    let counting = opener();
    let logs = counting.logs_with(credentials.clone());
    let fetch = || async {
        credentials
            .role_password(ROLE)
            .await
            .expect("role")
            .expect("password")
    };
    fetch().await;
    counting.fail.store(true, Ordering::SeqCst);

    assert!(logs.connect(pg("writer", "one"), ROLE).await.is_err());
    fetch().await;
    assert_eq!(
        control.role_calls(),
        1,
        "a plain failure keeps the password"
    );

    counting.refuse.store(true, Ordering::SeqCst);
    assert!(logs.connect(pg("writer", "one"), ROLE).await.is_err());
    fetch().await;
    assert_eq!(control.role_calls(), 2, "a refused login drops it");
}
