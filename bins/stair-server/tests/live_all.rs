// SPDX-License-Identifier: Apache-2.0
//! V36: `stair-server all` against a scratch Postgres serves every role. Needs a scratch Postgres
//! the test may write to; it never uses shared or production data:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-server --test live_all -j 2 -- --ignored --nocapture
//! ```

use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio_postgres::{Client, Config, NoTls, config::Host};

const URL_ENV: &str = "SERVING_POSTGRES_URL";
const SERVE_WITHIN: Duration = Duration::from_secs(30);
const PASSWORD_NAME: &str = "catalog-password";
const CREDENTIAL_KEY: &str = "cDEzMTEtY3JlZGVudGlhbC1rZXktMzItYnl0ZXMhISE=";

/// A loopback port that was free a moment ago.
async fn free_addr() -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    listener.local_addr().expect("local addr")
}

/// `postgres://user:password@host/db` into the URL without its password and the password: the
/// controller refuses an inline password.
fn split_password(url: &str) -> (String, String) {
    let (scheme, rest) = url.split_once("://").expect("scheme");
    let (userinfo, host) = rest.split_once('@').expect("userinfo");
    let (user, password) = userinfo.split_once(':').expect("password");
    (format!("{scheme}://{user}@{host}"), password.to_owned())
}

async fn accepts(addr: SocketAddr) -> bool {
    TcpStream::connect(addr).await.is_ok()
}

async fn healthz_is_200(addr: SocketAddr) -> bool {
    let Ok(mut stream) = TcpStream::connect(addr).await else {
        return false;
    };
    let request = format!("GET /healthz HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    if stream.write_all(request.as_bytes()).await.is_err() {
        return false;
    }
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await.is_ok() && reply.starts_with("HTTP/1.0 200")
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn server_all_serves_every_role() {
    let Some(url) = std::env::var(URL_ENV)
        .ok()
        .filter(|url| !url.trim().is_empty())
    else {
        eprintln!("{URL_ENV} unset; V36 stays open");
        return;
    };
    let (catalog_url, password) = split_password(&url);
    let secrets: PathBuf =
        std::env::temp_dir().join(format!("stair-server-live-{}", std::process::id()));
    std::fs::create_dir_all(&secrets).expect("secrets dir");
    std::fs::write(secrets.join(PASSWORD_NAME), password).expect("password");
    std::fs::write(
        secrets.join(stair_bridge::CONTROL_TOKEN_TABLE_API),
        "v36-control-token-of-thirty-two-bytes!",
    )
    .expect("token");
    std::fs::write(secrets.join("credential-key"), CREDENTIAL_KEY).expect("key");
    std::fs::write(
        secrets.join(stair_bridge::CONTROL_TOKEN_WORKER),
        "v36-worker-token-of-thirty-two-bytes!!",
    )
    .expect("token");

    let (control, org, worker, query, table_api) = (
        free_addr().await,
        free_addr().await,
        free_addr().await,
        free_addr().await,
        free_addr().await,
    );
    let mut server = Command::new(env!("CARGO_BIN_EXE_stair-server"))
        .arg("all")
        .env("STAIR_DEPLOYMENT", "oss")
        .env("STAIR_AUTH_MODE", "off")
        .env("STAIR_ALLOW_UNAUTHENTICATED", "true")
        .env("STAIR_SECRETS_DIR", &secrets)
        .env("STAIR_BOOTSTRAP_TOKEN_FILE", secrets.join("admin-token"))
        .env("STAIR_CATALOG_URL", catalog_url)
        .env("STAIR_CATALOG_PASSWORD_NAME", PASSWORD_NAME)
        .env("STAIR_CONTROL_LISTEN", control.to_string())
        .env("STAIR_ORG_LISTEN", org.to_string())
        .env("STAIR_WORKER_LISTEN", worker.to_string())
        .env("STAIR_QUERY_LISTEN", query.to_string())
        .env("STAIR_CONTROLLER_ADDR", format!("http://{control}"))
        .env(
            "STAIR_TABLE_API_CONTROLLER_URL",
            format!("http://{control}"),
        )
        .env("STAIR_TABLE_API_LISTEN", table_api.to_string())
        .env("STAIR_METRICS_LISTEN", "127.0.0.1:0")
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn stair-server");

    let deadline = Instant::now() + SERVE_WITHIN;
    let mut serving = (false, false, false);
    while Instant::now() < deadline && server.try_wait().expect("wait").is_none() {
        serving = (
            accepts(control).await,
            accepts(worker).await,
            healthz_is_200(table_api).await,
        );
        if serving == (true, true, true) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let exited = server.try_wait().expect("wait");
    let _ = std::fs::remove_dir_all(&secrets);

    assert!(exited.is_none(), "stair-server exited early: {exited:?}");
    assert_eq!(
        serving,
        (true, true, true),
        "(controller, worker, table-api) serving"
    );
}

const ADMIN_TOKEN: &str = "p1311-admin-token-of-thirty-two-bytes!";
const DEPLOY_WITHIN: Duration = Duration::from_secs(90);
/// The advisory lock that keeps `CREATE INDEX` inside its statement.
const HOLD: i64 = 1311;

async fn connect(config: &Config, database: &str) -> Client {
    let (client, connection) = config
        .clone()
        .dbname(database)
        .connect(NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

async fn count(db: &Client, sql: &str) -> i64 {
    db.query_one(sql, &[]).await.expect(sql).get(0)
}

/// Polls until `sql` counts something.
async fn wait_for(db: &Client, sql: &str) {
    let deadline = Instant::now() + DEPLOY_WITHIN;
    while count(db, sql).await == 0 {
        assert!(Instant::now() < deadline, "never true: {sql}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn databases(db: &Client) -> Vec<String> {
    let rows = db
        .query("select datname from pg_database", &[])
        .await
        .expect("databases");
    rows.iter().map(|row| row.get(0)).collect()
}

async fn serving(server: &mut Child, table_api: SocketAddr) {
    let deadline = Instant::now() + SERVE_WITHIN;
    while !healthz_is_200(table_api).await {
        assert!(server.try_wait().expect("wait").is_none(), "server exited");
        assert!(Instant::now() < deadline, "not serving");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn document(index: bool) -> Value {
    let mut events = json!({"kind": "operational", "key": ["id"], "columns": [
        {"name": "id", "type": "text", "nullable": false},
        {"name": "body", "type": "text"}]});
    if index {
        events["indexes"] = json!([{"columns": ["body"]}]);
    }
    json!({"tables": {"events": events}})
}

/// V39 (EB4): the single-process edition deploys, writes and reads with the settings it had, and
/// after a kill during a deploy it finishes that deploy by itself.
#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1311_server_all_finishes_a_deploy_that_a_kill_cut() {
    let url = std::env::var(URL_ENV).expect("SERVING_POSTGRES_URL");
    let admin_config: Config = url.parse().expect("url");
    let user = admin_config.get_user().expect("user");
    let password =
        std::str::from_utf8(admin_config.get_password().expect("password")).expect("password text");
    let Some(Host::Tcp(host)) = admin_config.get_hosts().first() else {
        panic!("{URL_ENV} needs a TCP host");
    };
    let port = admin_config.get_ports().first().copied().unwrap_or(5432);
    let admin = connect(&admin_config, "postgres").await;
    // A catalog of its own, so no earlier deploy or instance id is in it.
    let catalog = format!("stair_live_p1311_{}", std::process::id());
    admin
        .batch_execute(&format!("create database {catalog}"))
        .await
        .expect("catalog database");
    let before = databases(&admin).await;

    let dir = std::env::temp_dir().join(&catalog);
    std::fs::create_dir_all(&dir).expect("secrets dir");
    for (name, value) in [
        (PASSWORD_NAME, password),
        ("credential-key", CREDENTIAL_KEY),
        (
            stair_bridge::CONTROL_TOKEN_TABLE_API,
            "p1311-control-token-of-the-table-api!",
        ),
        (
            stair_bridge::CONTROL_TOKEN_WORKER,
            "p1311-control-token-of-the-worker!!!!",
        ),
    ] {
        std::fs::write(dir.join(name), value).expect("secret");
    }

    let (control, org_listen, worker, query, table_api) = (
        free_addr().await,
        free_addr().await,
        free_addr().await,
        free_addr().await,
        free_addr().await,
    );
    let start = || {
        Command::new(env!("CARGO_BIN_EXE_stair-server"))
            .arg("all")
            .env("STAIR_DEPLOYMENT", "oss")
            .env("STAIR_AUTH_MODE", "off")
            .env("STAIR_ALLOW_UNAUTHENTICATED", "true")
            .env("STAIR_SECRETS_DIR", &dir)
            .env("STAIR_BOOTSTRAP_TOKEN_FILE", dir.join("admin-token"))
            .env(
                "STAIR_CATALOG_URL",
                format!("postgres://{user}@{host}:{port}/{catalog}?sslmode=disable"),
            )
            .env("STAIR_CATALOG_PASSWORD_NAME", PASSWORD_NAME)
            .env("STAIR_ORG_PG_HOST", host)
            .env("STAIR_ORG_PG_PORT", port.to_string())
            .env("STAIR_ORG_PG_USER", user)
            .env("STAIR_ORG_PG_PASSWORD_SECRET", PASSWORD_NAME)
            .env("STAIR_ORG_PG_SSLMODE", "disabled")
            .env("STAIR_CONTROL_LISTEN", control.to_string())
            .env("STAIR_ORG_LISTEN", org_listen.to_string())
            .env("STAIR_WORKER_LISTEN", worker.to_string())
            .env("STAIR_QUERY_LISTEN", query.to_string())
            .env("STAIR_CONTROLLER_ADDR", format!("http://{control}"))
            .env(
                "STAIR_TABLE_API_CONTROLLER_URL",
                format!("http://{control}"),
            )
            .env("STAIR_TABLE_API_ORG_URL", format!("http://{org_listen}"))
            .env("STAIR_TABLE_API_ADMIN_TOKEN", ADMIN_TOKEN)
            .env("STAIR_TABLE_API_LISTEN", table_api.to_string())
            .env("STAIR_METRICS_LISTEN", "off")
            .stdout(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn stair-server")
    };
    let http = reqwest::Client::new();
    let org = format!("p1311{}", std::process::id());
    let config_url = format!("http://{table_api}/v1/orgs/{org}/config");
    let rows_url = format!("http://{table_api}/v1/orgs/{org}/tables/events");

    let mut server = start();
    serving(&mut server, table_api).await;

    // A deploy, a write and a read.
    let deployed = http
        .put(&config_url)
        .bearer_auth(ADMIN_TOKEN)
        .header("stair-by", "p1311")
        .header("if-none-match", "*")
        .json(&document(false))
        .send()
        .await
        .expect("deploy");
    let status = deployed.status();
    let revision = deployed.headers().get("etag").cloned();
    assert!(status.is_success(), "{status}: {:?}", deployed.text().await);
    let revision = revision.expect("etag");
    let written = http
        .post(&rows_url)
        .json(&json!({"id": "a", "body": "x"}))
        .send()
        .await
        .expect("write");
    let status = written.status();
    assert!(status.is_success(), "{status}: {:?}", written.text().await);
    let read = |id: &str| http.get(format!("{rows_url}?id=eq.{id}")).send();
    let rows: Value = read("a").await.expect("read").json().await.expect("rows");
    assert_eq!(rows[0]["body"], "x", "{rows}");

    // Kill it inside the index build of the next deploy.
    let new: Vec<String> = databases(&admin)
        .await
        .into_iter()
        .filter(|name| !before.contains(name))
        .collect();
    let [database] = new.as_slice() else {
        panic!("want one org database, found {new:?}");
    };
    let org_db = connect(&admin_config, database).await;
    org_db
        .batch_execute(&format!(
            "create schema p1311; \
             create function p1311.hold() returns event_trigger language plpgsql as \
             $$ begin if exists (select 1 from pg_event_trigger_ddl_commands() \
             where schema_name = 'public') then \
             while not pg_try_advisory_xact_lock_shared({HOLD}) loop \
             perform pg_sleep(0.1); end loop; end if; end $$; \
             create event trigger p1311_hold on ddl_command_end \
             when tag in ('CREATE INDEX') execute function p1311.hold()"
        ))
        .await
        .expect("hold trigger");
    let holder = connect(&admin_config, database).await;
    holder
        .batch_execute(&format!("select pg_advisory_lock({HOLD})"))
        .await
        .expect("hold");
    let cut = tokio::spawn(
        http.put(&config_url)
            .bearer_auth(ADMIN_TOKEN)
            .header("stair-by", "p1311")
            .header("if-match", revision.clone())
            .json(&document(true))
            .send(),
    );
    let building = "select count(*) from pg_stat_activity where datname = current_database() \
                    and state = 'active' and query like 'CREATE INDEX IF NOT EXISTS \"ix%'";
    wait_for(&org_db, building).await;
    let old: i32 = org_db
        .query_one(&building.replace("count(*)", "pid"), &[])
        .await
        .expect("old session")
        .get(0);
    server.kill().await.expect("kill");
    let _ = cut.await;
    let catalog_db = connect(&admin_config, &catalog).await;
    let unfinished = "select count(*) from deploy where finished_at is null";
    assert_eq!(count(&catalog_db, unfinished).await, 1);

    // Started again with the same settings, it ends the old session and finishes the deploy.
    let mut server = start();
    serving(&mut server, table_api).await;
    wait_for(&org_db, &format!("{building} and pid <> {old}")).await;
    assert_eq!(
        count(
            &org_db,
            &format!("select count(*) from pg_stat_activity where pid = {old}")
        )
        .await,
        0
    );
    drop(holder);
    wait_for(
        &catalog_db,
        "select (count(*) = 0)::int::bigint from deploy where finished_at is null",
    )
    .await;
    assert_eq!(
        count(
            &catalog_db,
            "select count(*) from deploy where code is not null"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &org_db,
            "select count(*) from pg_indexes where schemaname = 'public' \
             and indexdef like '%body%'"
        )
        .await,
        1
    );
    let stored = http
        .get(&config_url)
        .bearer_auth(ADMIN_TOKEN)
        .send()
        .await
        .expect("config");
    assert_ne!(stored.headers().get("etag"), Some(&revision));
    let rows: Value = read("a").await.expect("read").json().await.expect("rows");
    assert_eq!(rows[0]["body"], "x", "{rows}");

    server.kill().await.expect("kill");
    drop((org_db, catalog_db));
    for name in new.iter().chain([&catalog]) {
        let _ = admin
            .batch_execute(&format!("drop database {name} with (force)"))
            .await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
