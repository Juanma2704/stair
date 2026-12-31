// SPDX-License-Identifier: Apache-2.0
//! V69 live half: two Parse tables on one source stream, against operator Kafka and Postgres 16+.
//!
//! Needs `SERVING_POSTGRES_URL` (a role that can create databases and roles; one TCP host and an
//! explicit port) and `STAIR_KAFKA_BOOTSTRAP_SERVERS`. It creates and drops its own database,
//! writer role and topics, so run it only against disposable servers.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::PathBuf;
use std::time::Duration;

use futures::StreamExt;
use serde_json::json;
use stair_bridge::provision::{OrgRoles, render_meta};
use stair_bridge::{
    KafkaConfig, KafkaLog, KafkaProvision, LakeKafkaProfile, SecretSource, SslMode,
};
use stair_control::{Credential, CredentialClient};
use stair_log::{
    LogAppend, LogProvision, LogRead, LogRecord, Partition, ReadFrom, StreamId, StreamSpec,
};
use stair_worker::{Limits, OrgDbEndpoint, ParseConfig, ParseTask, TaskError, run_parse};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tokio_postgres::{Client, Config, NoTls};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

const WAIT: Duration = Duration::from_secs(90);
const PG_ENV: &str = "SERVING_POSTGRES_URL";
const KAFKA_ENV: &str = "STAIR_KAFKA_BOOTSTRAP_SERVERS";
const READER_ROLE: &str = "stair_table_reader";
const ORG: &str = "acme";

fn required(var: &str) -> String {
    std::env::var(var)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("blocked: the operator must set {var}"))
}

async fn connect(config: &Config) -> Client {
    let (client, connection) = config
        .connect(NoTls)
        .await
        .unwrap_or_else(|_| panic!("connect to test Postgres"));
    tokio::spawn(connection);
    client
}

async fn until(what: &str, mut probe: impl AsyncFnMut() -> bool) {
    timeout(WAIT, async {
        while !probe().await {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

fn parse_config(
    table: &str,
    fields: serde_json::Value,
    republish: bool,
    database: &str,
    role: &str,
) -> ParseConfig {
    serde_json::from_value(json!({
        "table": {
            "name": table,
            "operation": "parse",
            "from": "plant",
            "parse_model": {"key": "k", "fields": fields},
            "upsert_constraints": [],
        },
        "relation": table,
        "republish": republish,
        "org": ORG,
        "user": role,
        "password": {"Named": role},
        "database": database,
        "schema": "writer",
        "cadence": {"commit_interval": 1, "commit_every": 1},
    }))
    .expect("parse config")
}

struct Running {
    cancel: CancellationToken,
    task: JoinHandle<Result<(), TaskError>>,
}

impl Running {
    fn alive(&self) -> bool {
        !self.task.is_finished()
    }

    async fn stop(self) {
        self.cancel.cancel();
        let outcome = timeout(WAIT, self.task)
            .await
            .expect("Parse task did not exit")
            .expect("Parse task panicked");
        assert!(outcome.is_ok(), "a cancelled Parse task stops cleanly");
    }
}

struct Env {
    admin: Client,
    db: Client,
    database: String,
    role: String,
    created_reader: bool,
    credentials: PathBuf,
    endpoint: OrgDbEndpoint,
    kafka: KafkaConfig,
    log: KafkaLog,
    source: StreamId,
    output: StreamId,
}

impl Env {
    async fn create() -> Self {
        let mut pg: Config = required(PG_ENV)
            .parse()
            .unwrap_or_else(|_| panic!("invalid {PG_ENV}"));
        let ([tokio_postgres::config::Host::Tcp(host)], [port]) = (pg.get_hosts(), pg.get_ports())
        else {
            panic!("{PG_ENV} needs one TCP host and an explicit port");
        };
        let endpoint = OrgDbEndpoint {
            host: host.clone(),
            port: *port,
            ssl_mode: SslMode::Disabled,
        };
        pg.ssl_mode(tokio_postgres::config::SslMode::Disable);
        pg.connect_timeout(Duration::from_secs(10));
        let admin = connect(&pg).await;
        let version: i32 = admin
            .query_one("SELECT current_setting('server_version_num')::int", &[])
            .await
            .expect("Postgres version")
            .get(0);
        assert!(version >= 160_000, "needs Postgres 16+");

        let nonce: u64 = rand::random();
        let database = format!("rw9c_{nonce:016x}");
        let role = format!("{database}_writer");
        let password = format!("{:032x}", rand::random::<u128>());
        let admin_role = pg.get_user().expect("operator user").to_owned();
        let created_reader = admin
            .query_one(
                "SELECT NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)",
                &[&READER_ROLE],
            )
            .await
            .expect("reader role probe")
            .get(0);
        if created_reader {
            admin
                .batch_execute(&format!("CREATE ROLE {READER_ROLE} NOLOGIN"))
                .await
                .expect("create reader role");
        }
        admin
            .batch_execute(&format!("CREATE DATABASE {database} TEMPLATE template0"))
            .await
            .expect("create disposable database");
        pg.dbname(&database);
        let db = connect(&pg).await;
        let roles = OrgRoles {
            owner: admin_role.clone(),
            writer: role.clone(),
            table_api: admin_role,
        };
        let meta = render_meta(&roles)
            .expect("render writer metadata")
            .iter()
            .map(|stmt| stmt.sql())
            .collect::<Vec<_>>()
            .join(";");
        db.batch_execute("SET log_statement = 'none'; SET log_min_error_statement = 'panic'")
            .await
            .expect("suppress statement logging on credential setup session");
        db.batch_execute(&format!(
            "BEGIN;
             CREATE ROLE {role} LOGIN PASSWORD '{password}';
             REVOKE CREATE, TEMPORARY, CONNECT ON DATABASE {database} FROM PUBLIC;
             REVOKE CREATE ON SCHEMA public FROM PUBLIC;
             GRANT CONNECT ON DATABASE {database} TO {role};
             CREATE SCHEMA writer;
             GRANT USAGE, CREATE ON SCHEMA writer TO {role};
             {meta};
             COMMIT;"
        ))
        .await
        .unwrap_or_else(|_| panic!("provision the Parse writer"));

        let credentials = std::env::temp_dir().join(&database);
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&credentials)
            .expect("create secret directory");
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(credentials.join(&role))
            .expect("create writer secret")
            .write_all(password.as_bytes())
            .expect("write writer secret");

        let kafka = KafkaConfig::from_env(&SecretSource::from_env())
            .unwrap_or_else(|_| panic!("Kafka configuration ({KAFKA_ENV})"));
        let source = StreamId::new(format!("plant.{database}"));
        let output = StreamId::new(format!("stream.output.{ORG}"));
        let provision = KafkaProvision::connect(&kafka, LakeKafkaProfile::SingleBrokerDev)
            .expect("Kafka provision");
        let one_partition = StreamSpec {
            partitions: std::num::NonZeroU32::MIN,
            max_record_bytes: std::num::NonZeroU32::new(589_824).expect("limit"),
        };
        for stream in [&source, &output] {
            provision
                .ensure(stream, &one_partition)
                .await
                .expect("create topics");
        }
        let log = KafkaLog::connect(&kafka).await.expect("connect Kafka");
        until("the source topic", async || {
            log.start_positions(&source)
                .await
                .is_ok_and(|p| p.len() == 1)
        })
        .await;
        Self {
            admin,
            db,
            database,
            role,
            created_reader,
            credentials,
            endpoint,
            kafka,
            log,
            source,
            output,
        }
    }

    fn start(&self, config: ParseConfig) -> Running {
        let task = ParseTask {
            stream: self.source.clone(),
            partitions: vec![Partition::new(0)],
            config,
        };
        let (kafka, endpoint) = (self.kafka.clone(), self.endpoint.clone());
        let secrets = SecretSource::with_root(&self.credentials);
        let limits = Limits {
            bad_row_limit: std::num::NonZeroU32::new(100).expect("limit"),
            encrypt_max_per_key: 1 << 20,
        };
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let task = tokio::spawn(async move {
            let log = KafkaLog::connect(&kafka)
                .await
                .expect("connect Parse Kafka");
            // Only a `pg-stair_` name reaches the controller; this role is a file secret.
            let credentials = CredentialClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy(),
                Credential::new("boot".to_owned()),
            );
            run_parse(
                &log,
                task,
                &endpoint,
                &credentials,
                &secrets,
                limits,
                stair_worker::task::ServingSignal::detached(),
                stop,
            )
            .await
        });
        Running { cancel, task }
    }

    async fn produce(&self, value: &str) {
        let record = LogRecord {
            key: "m1".as_bytes().to_vec().into(),
            value: Some(value.as_bytes().to_vec().into()),
        };
        for ack in timeout(WAIT, self.log.append(&self.source, &[record]))
            .await
            .expect("Kafka append timeout")
        {
            ack.expect("Kafka append");
        }
    }

    async fn count(&self, table: &str) -> i64 {
        self.db
            .query_one(&format!("SELECT count(*) FROM writer.{table}"), &[])
            .await
            .map_or(0, |row| row.get(0))
    }

    async fn finish(self) {
        let _ = fs::remove_dir_all(&self.credentials);
        drop(self.db);
        let _ = self
            .admin
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS {db} WITH (FORCE); DROP ROLE IF EXISTS {role}",
                db = self.database,
                role = self.role
            ))
            .await;
        if self.created_reader {
            let _ = self
                .admin
                .batch_execute(&format!("DROP ROLE IF EXISTS {READER_ROLE}"))
                .await;
        }
    }
}

fn fields(with_unit: bool) -> serde_json::Value {
    let mut fields = vec![
        json!({"name": "temp", "path": "temp", "ty": "Float"}),
        json!({"name": "at", "path": "at", "ty": "TimestampTz", "required": false}),
    ];
    if with_unit {
        fields.push(json!({"name": "unit", "path": "unit", "ty": "Str", "required": false}));
    }
    json!(fields)
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL (Postgres 16+) and STAIR_KAFKA_BOOTSTRAP_SERVERS"]
async fn two_parse_tables_on_one_source_stream_commit_each_under_its_own_writer() {
    let env = Env::create().await;
    let (database, role) = (env.database.clone(), env.role.clone());
    let first = env.start(parse_config(
        "readings_a",
        fields(false),
        false,
        &database,
        &role,
    ));
    let second = env.start(parse_config(
        "readings_b",
        fields(false),
        true,
        &database,
        &role,
    ));

    for round in 1..=3_i64 {
        env.produce(&format!(
            r#"{{"temp":{round},"at":"2026-11-22T10:00:0{round}Z"}}"#
        ))
        .await;
        until("both tables to commit the tick", async || {
            env.count("readings_a").await == round && env.count("readings_b").await == round
        })
        .await;
        assert!(
            first.alive() && second.alive(),
            "no Fenced stop (round {round})"
        );
    }

    let writers: Vec<String> = env
        .db
        .query(
            "SELECT writer FROM stair_meta.writer_progress ORDER BY writer",
            &[],
        )
        .await
        .expect("progress")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(writers, ["parse.readings_a", "parse.readings_b"]);

    for table in ["readings_a", "readings_b"] {
        let granted: bool = env
            .db
            .query_one(
                "SELECT has_table_privilege($1, $2, 'SELECT')",
                &[&READER_ROLE, &format!("writer.{table}")],
            )
            .await
            .expect("grant probe")
            .get(0);
        assert!(granted, "{table} is readable by {READER_ROLE}");
    }

    let republished = env
        .log
        .read(&env.output, Partition::new(0), ReadFrom::Start)
        .await
        .expect("read output")
        .take(3)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(
        republished.len(),
        3,
        "every written row of readings_b was produced"
    );
    let row: serde_json::Value = serde_json::from_slice(
        republished[0]
            .as_ref()
            .expect("record")
            .value
            .as_ref()
            .expect("value"),
    )
    .expect("row json");
    assert_eq!(row["organization_id"], ORG);
    assert_eq!(row["event_id"], "readings_b");
    assert!(row["_record_id"].is_string());

    first.stop().await;
    let widened = env.start(parse_config(
        "readings_a",
        fields(true),
        false,
        &database,
        &role,
    ));
    env.produce(r#"{"temp":4,"at":"2026-11-22T10:00:04Z","unit":"C"}"#)
        .await;
    until("the added optional field to add a column", async || {
        env.count("readings_a").await == 4
    })
    .await;
    let unit: i64 = env
        .db
        .query_one(
            "SELECT count(*) FROM information_schema.columns
             WHERE table_schema = 'writer' AND table_name = 'readings_a' AND column_name = 'unit'",
            &[],
        )
        .await
        .expect("column probe")
        .get(0);
    assert_eq!(unit, 1);

    widened.stop().await;
    second.stop().await;
    env.finish().await;
}
