// SPDX-License-Identifier: Apache-2.0
//! Stock ADBC Flight SQL Python client against `stair-flight`
//! (`impl/phases/phase-9/indexing/spark-connect-adbc-client-auth.md` decision 2).
//!
//! Ignored by default: it runs a Python subprocess that needs
//! `adbc_driver_flightsql` and `pyarrow` importable.
//!
//! ```text
//! ADBC_PYTHON=/path/to/venv/bin/python \
//!   cargo test -p stair-worker --test adbc_flight_sql -j 4 -- --ignored --nocapture --test-threads=1
//! ```

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::process::Command;
use std::sync::{Arc, Mutex};

use arrow::array::{Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use stair_batch::{MemQueryEngine, QueryEngine, QueryError, QueryStream};
use stair_bridge::SecretSource;
use stair_control::{Credential, CredentialClient};
use stair_flight::{AllowAll, Authorizer, AuthzError, StairFlightService};
use stair_rt::CancellationToken;
use stair_worker::serve::spawn;
use stair_worker::{QueryConfig, QueryMount};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

const CLIENT: &str = r#"
import json, sys, warnings
import adbc_driver_manager
import adbc_driver_flightsql.dbapi as flight_sql

port, token = sys.argv[1], sys.argv[2]
kwargs = {"adbc.flight.sql.rpc.call_header.stair-org": "acme"}
if token != "-":
    kwargs["adbc.flight.sql.authorization_header"] = f"Bearer {token}"
out = {"stage": "connect"}
with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")
    try:
        conn = flight_sql.connect(f"grpc://127.0.0.1:{port}", db_kwargs=kwargs)
        out["stage"] = "execute"
        cur = conn.cursor()
        cur.execute("SELECT n, name FROM t")
        out["stage"] = "fetch"
        table = cur.fetch_arrow_table()
        out["schema"] = [[f.name, str(f.type), f.nullable] for f in table.schema]
        out["rows"] = table.to_pylist()
        cur.close()
        conn.close()
        out["stage"] = "done"
    except adbc_driver_manager.Error as e:
        out["error"] = {"type": type(e).__name__, "status_code": str(e.status_code), "message": str(e)}
    out["warnings"] = [str(w.message) for w in caught]
print(json.dumps(out))
"#;

type Log = Arc<Mutex<Vec<String>>>;

fn acme_engine() -> Arc<MemQueryEngine> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int32, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
        ],
    )
    .expect("batch");
    let mut orgs = BTreeMap::new();
    orgs.insert("acme".to_owned(), (schema as SchemaRef, vec![batch]));
    Arc::new(MemQueryEngine::new(orgs))
}

struct RecordingEngine {
    inner: Arc<dyn QueryEngine>,
    log: Log,
}

#[async_trait]
impl QueryEngine for RecordingEngine {
    async fn schema_of(&self, org: &str, sql: &str) -> Result<SchemaRef, QueryError> {
        self.log
            .lock()
            .expect("log")
            .push(format!("engine.schema_of org={org:?} sql={sql:?}"));
        self.inner.schema_of(org, sql).await
    }

    async fn stream(&self, org: &str, sql: &str) -> Result<QueryStream, QueryError> {
        self.log
            .lock()
            .expect("log")
            .push(format!("engine.stream org={org:?} sql={sql:?}"));
        self.inner.stream(org, sql).await
    }
}

struct RecordingAuthorizer {
    inner: Arc<dyn Authorizer>,
    log: Log,
}

#[async_trait]
impl Authorizer for RecordingAuthorizer {
    async fn authorize(&self, org: &str, credential: Option<&str>) -> Result<(), AuthzError> {
        let result = self.inner.authorize(org, credential).await;
        self.log.lock().expect("log").push(format!(
            "authorize org={org:?} credential={credential:?} -> {result:?}"
        ));
        result
    }
}

/// The authorizer, its secrets dir and the query token of `acme`. The good-token case also
/// needs a controller that answers `ListStairTables` for `acme` (P13.1 D21), so it cannot pass
/// against the unreachable channel below.
fn token_authorizer() -> (Arc<dyn Authorizer>, std::path::PathBuf, String) {
    let dir = std::env::temp_dir().join(format!("stair-adbc-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("mkdir");
    let secrets = SecretSource::with_root(&dir);
    // The controller mints query tokens (P12.44 D10); this fixed one is accepted only by a controller
    // that lists its hash for `acme`, which the good-token case below needs.
    let token = "acme-query-token".to_owned();
    let config = QueryConfig {
        listen: "127.0.0.1:0".parse().expect("addr"),
        concurrency: NonZeroUsize::new(2).expect("concurrency"),
        mem_bytes: 64 * 1024 * 1024,
        max_rows: 1_000,
        timeout: stair_batch::DEFAULT_STATEMENT_TIMEOUT,
    };
    // The authorizer under test never reaches the controller; the channel is never dialed.
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:1").connect_lazy();
    let credentials = CredentialClient::new(channel.clone(), Credential::new("boot".to_owned()));
    let mount = QueryMount::from_config(&config, channel, &credentials, &secrets);
    (mount.authorizer, dir, token)
}

async fn run_client(port: u16, token: &str) -> serde_json::Value {
    let python = std::env::var("ADBC_PYTHON").unwrap_or_else(|_| "python3".to_owned());
    let token = token.to_owned();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(python)
            .args(["-c", CLIENT, &port.to_string(), &token])
            .output()
            .expect("run python")
    })
    .await
    .expect("join");
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !stderr.trim().is_empty() {
        println!("python stderr:\n{stderr}");
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    println!("python stdout: {stdout}");
    serde_json::from_str(stdout.trim()).expect("client json")
}

fn dump(label: &str, log: &Log) {
    println!("--- {label} server log ---");
    for line in log.lock().expect("log").iter() {
        println!("{line}");
    }
}

fn expected_rows() -> serde_json::Value {
    serde_json::json!([
        {"n": 1, "name": "a"},
        {"n": 2, "name": "b"},
        {"n": 3, "name": null},
    ])
}

async fn spawn_recorded(
    authorizer: Arc<dyn Authorizer>,
) -> (u16, Log, CancellationToken, stair_rt::ServiceTask) {
    let log: Log = Arc::default();
    let engine = Arc::new(RecordingEngine {
        inner: acme_engine(),
        log: Arc::clone(&log),
    });
    let authorizer = Arc::new(RecordingAuthorizer {
        inner: authorizer,
        log: Arc::clone(&log),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    println!("stair-flight listening on 127.0.0.1:{port}");
    let shutdown = CancellationToken::new();
    let task = spawn(listener, engine, authorizer, &shutdown);
    (port, log, shutdown, task)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs ADBC_PYTHON with adbc_driver_flightsql + pyarrow"]
async fn adbc_allow_all_round_trip() {
    let (port, log, _shutdown, task) = spawn_recorded(Arc::new(AllowAll)).await;
    let out = run_client(port, "-").await;
    dump("allow_all", &log);
    assert_eq!(out["stage"], "done", "{out}");
    assert_eq!(out["rows"], expected_rows(), "{out}");
    assert_eq!(
        out["schema"],
        serde_json::json!([["n", "int32", false], ["name", "string", true]]),
        "{out}"
    );
    task.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs ADBC_PYTHON with adbc_driver_flightsql + pyarrow"]
async fn adbc_token_authorizer_gates() {
    let (authorizer, dir, token) = token_authorizer();
    let (port, log, _shutdown, task) = spawn_recorded(authorizer).await;

    let good = run_client(port, &token).await;
    dump("token good", &log);
    assert_eq!(good["stage"], "done", "{good}");
    assert_eq!(good["rows"], expected_rows(), "{good}");

    log.lock().expect("log").clear();
    let wrong = run_client(port, "wrong-token").await;
    dump("token wrong", &log);
    assert_eq!(wrong["stage"], "execute", "{wrong}");
    assert!(wrong["error"].is_object(), "{wrong}");

    log.lock().expect("log").clear();
    let missing = run_client(port, "-").await;
    dump("token missing", &log);
    assert_eq!(missing["stage"], "execute", "{missing}");
    assert!(missing["error"].is_object(), "{missing}");

    task.shutdown().await.expect("shutdown");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Same service as `spawn`, plus `trace_fn` to record every RPC path the
/// client sends (`spawn` exposes no tower hook).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs ADBC_PYTHON with adbc_driver_flightsql + pyarrow"]
async fn adbc_rpc_paths() {
    let paths: Log = Arc::default();
    let recorded = Arc::clone(&paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .trace_fn(move |req: &tonic::codegen::http::Request<()>| {
                recorded
                    .lock()
                    .expect("paths")
                    .push(req.uri().path().to_owned());
                tracing::Span::none()
            })
            .add_service(StairFlightService::new(acme_engine(), Arc::new(AllowAll)))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                token.cancelled_owned(),
            ),
    );

    let out = run_client(port, "-").await;
    dump("rpc paths", &paths);
    assert_eq!(out["stage"], "done", "{out}");
    let seen = paths.lock().expect("paths").clone();
    assert!(!seen.iter().any(|p| p.ends_with("/Handshake")), "{seen:?}");

    shutdown.cancel();
    server.await.expect("join").expect("serve");
}
