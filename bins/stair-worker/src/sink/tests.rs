// SPDX-License-Identifier: Apache-2.0
use super::config::ServingParams;
use super::probe::ProbeFactory;
use super::serving::{
    ServingHandler, ServingPump, assignment_from_progress, drain_pumps, partition_claim, run_joined,
};
use super::{SINK_CANCEL_GRACE, SinkFactory};
use crate::config::TELEMETRY_CAPACITY;
use crate::task::{
    CompletionPolicy, InstanceDesc, OrgId, PartitionId, RetryHint as WorkerHint, TaskContext,
    TaskEvent, TaskFactory, TaskTelemetry,
};
use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use serde_json::json;
use stair_bridge::{
    EgressPolicy, LoopCadence, LoopColdStart, OrgId as RwOrgId, RetryHint, SecretRef, SecretSource,
    SinkConfig, WriteError,
};
use stair_consumer::LoopConfig;
use stair_control::ids::{ScopeId, TaskId};
use stair_log::{LogAppend, LogRecord, MemLog, Partition};
use stair_sink::{Bindings, Flusher, KeySpec, SchemaPolicy};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn spec() -> Bytes {
    Bytes::from(
        serde_json::to_vec(&json!({
            "Sink": {
                "stream": "stream.output.acme",
                "destination": "warehouse"
            }
        }))
        .expect("spec"),
    )
}

fn inst(blob: Bytes) -> InstanceDesc {
    InstanceDesc {
        task_id: TaskId::from_packed(1),
        instance_idx: 0,
        org: OrgId::new("acme"),
        config_blob: blob,
    }
}

fn with_bindings(sink_config: &str) -> String {
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(sink_config) else {
        return sink_config.to_owned();
    };
    if let Some(obj) = value.as_object_mut() {
        obj.entry("bindings").or_insert_with(|| json!({}));
    }
    value.to_string()
}

fn blob_with(sink_config: &str, consumer: Option<LoopCadence>) -> Bytes {
    let consumer = consumer.unwrap_or_else(|| {
        LoopCadence::new(Duration::from_secs(5), 2_000, LoopColdStart::Earliest)
    });
    let config = SinkConfig::new(RwOrgId::new("acme"), with_bindings(sink_config), consumer);
    serde_json::to_vec(&config).expect("encode").into()
}

fn valid_inner() -> &'static str {
    r#"{
        "serving": [{
            "id": "warehouse",
            "bridge": "postgresql",
            "host": "serving.example",
            "user": "stair",
            "password": { "Named": "acme_serving_pw" },
            "database": "org_db"
        }],
        "bindings": {}
    }"#
}

fn with_secret<T>(f: impl FnOnce() -> T) -> T {
    with_named_secret("acme_serving_pw", "test-secret", f)
}

fn with_named_secret<T>(name: &str, value: &str, f: impl FnOnce() -> T) -> T {
    let _guard = env_lock().lock().expect("env lock");
    // SAFETY: single-threaded under the mutex; restored before return.
    unsafe {
        std::env::set_var(name, value);
    }
    let out = f();
    unsafe {
        std::env::remove_var(name);
    }
    out
}

fn inner_with_password(name: &str) -> String {
    format!(
        r#"{{
            "serving": [{{
                "id": "warehouse",
                "bridge": "postgresql",
                "host": "serving.example",
                "user": "stair",
                "password": {{ "Named": "{name}" }},
                "database": "org_db"
            }}],
            "bindings": {{}}
        }}"#
    )
}

/// Writes `orgs/{org}/{name}` under the test secrets directory.
fn org_secret_file(org: &str, name: &str, value: &str) {
    let dir = crate::config::test_org_secrets_root()
        .join("orgs")
        .join(org);
    std::fs::create_dir_all(&dir).expect("org dir");
    std::fs::write(dir.join(name), value).expect("org secret");
}

/// P13.7 ticket 12b (SV7): a name that exists only in another org's folder does not resolve.
#[test]
fn org_secret_another_orgs_file_is_not_found() {
    org_secret_file("acme_corp", "acme_corp_pw", "marker-corp");
    let Err(err) = factory().build(
        &spec(),
        &inst(blob_with(&inner_with_password("acme_corp_pw"), None)),
    ) else {
        panic!("another org's secret resolved");
    };
    let text = err.to_string();
    assert!(text.contains("not found for org `acme`"), "{text}");
    assert!(!text.contains("marker-corp"));
}

/// P13.7 ticket 12b (SV8): an environment variable with the secret's name is never read.
#[test]
fn org_secret_environment_variable_is_not_read() {
    with_named_secret("acme_env_only_pw", "marker-env", || {
        let Err(err) = factory().build(
            &spec(),
            &inst(blob_with(&inner_with_password("acme_env_only_pw"), None)),
        ) else {
            panic!("the environment value resolved");
        };
        let text = err.to_string();
        assert!(text.contains("acme_env_only_pw"), "{text}");
        assert!(!text.contains("marker-env"));
    });
}

/// A serving destination at `host`, with the password the test root holds.
fn inner_at_host(host: &str) -> String {
    inner_with_password("acme_serving_pw").replace("serving.example", host)
}

/// P13.7 ticket 12c (SV12, SV16): a host the policy refuses without a lookup fails decode, with
/// an error naming the destination, the host and the rule.
#[test]
fn egress_policy_decode_refuses_internal_hosts_by_name() {
    let policy = EgressPolicy::new(true, Some("10.0.0.0/8"), ["org-pg.internal".to_owned()])
        .expect("policy");
    let factory = factory().with_egress_policy(Arc::new(policy));
    for (host, rule) in [
        ("127.0.0.1", "loopback"),
        ("localhost", "loopback"),
        ("169.254.169.254", "metadata"),
        ("metadata.google.internal", "metadata"),
        ("0.0.0.0", "unspecified"),
        ("org-pg.internal", "own endpoint"),
    ] {
        let Err(err) = factory.build(&spec(), &inst(blob_with(&inner_at_host(host), None))) else {
            panic!("{host} was admitted");
        };
        let text = err.to_string();
        assert!(text.contains("warehouse"), "{text}");
        assert!(text.contains(host), "{text}");
        assert!(text.contains(rule), "{host}: {text}");
    }
    factory
        .decode(&spec(), &inst(blob_with(&inner_at_host("10.1.2.3"), None)))
        .expect("an allow-listed private address decodes");
}

/// P13.7 ticket 12c: the factory a test builds without a policy is strict, never open.
#[test]
fn egress_policy_default_factory_is_strict() {
    let Err(err) = factory().build(
        &spec(),
        &inst(blob_with(&inner_at_host("192.168.0.9"), None)),
    ) else {
        panic!("a private address passed the default policy");
    };
    assert!(err.to_string().contains("192.168.0.9"), "{err}");
}

/// The factory over an in-memory log: no backend type is named.
fn factory() -> SinkFactory<MemLog> {
    SinkFactory::new(
        Arc::new(MemLog::new(1)),
        SecretSource::with_root(crate::config::test_org_secrets_root()),
    )
}

#[test]
fn malformed_blob_is_spec_error() {
    let factory = factory();
    let Err(err) = factory.build(&spec(), &inst(Bytes::from_static(b"{"))) else {
        panic!("malformed blob should fail");
    };
    assert!(err.to_string().contains("malformed config blob"));
}

#[test]
fn refuse_sink_config_without_bindings() {
    let factory = factory();
    let cadence = LoopCadence::new(Duration::from_secs(5), 2_000, LoopColdStart::Earliest);
    let without = SinkConfig::new(RwOrgId::new("acme"), r#"{"serving":[]}"#, cadence);
    let blob = Bytes::from(serde_json::to_vec(&without).expect("encode"));
    let Err(err) = factory.build(&spec(), &inst(blob)) else {
        panic!("missing bindings should fail");
    };
    assert!(err.to_string().contains("bindings"), "got {}", err);

    let prepared = factory
        .decode(
            &spec(),
            &inst(blob_with(
                r#"{"serving":[],"bindings":{"orders":{"key":["id"]},"events":{"key":"record_id"}}}"#,
                None,
            )),
        )
        .expect("bindings present");
    assert_eq!(
        prepared
            .org
            .bindings
            .get(&stair_bridge::ObjectName::new("orders"))
            .map(|binding| &binding.key),
        Some(&stair_sink::Key::Columns(vec![
            stair_bridge::ColumnName::new("id")
        ]))
    );
    assert_eq!(
        prepared
            .org
            .bindings
            .get(&stair_bridge::ObjectName::new("events"))
            .map(|binding| &binding.key),
        Some(&stair_sink::Key::RecordId)
    );
}

#[test]
fn blank_sink_config_is_spec_error() {
    let factory = factory();
    let Err(err) = factory.build(&spec(), &inst(blob_with("  ", None))) else {
        panic!("blank sink_config should fail");
    };
    assert!(err.to_string().contains("sink_config is blank"));
}

#[test]
fn empty_serving_still_decodes() {
    let factory = factory();
    let prepared = factory
        .decode(&spec(), &inst(blob_with(r#"{"serving":[]}"#, None)))
        .expect("empty serving is legal");
    assert!(prepared.org.serving.is_empty());
    assert!(prepared.serving.is_empty());
}

#[test]
fn missing_serving_key_still_decodes() {
    let factory = factory();
    let prepared = factory
        .decode(&spec(), &inst(blob_with(r#"{}"#, None)))
        .expect("missing serving is legal");
    assert!(prepared.org.serving.is_empty());
    assert!(prepared.serving.is_empty());
}

#[test]
fn influxdb_bridge_is_spec_error() {
    // Decode accepts the org's system; the writer table refuses it, and no
    // PgConfig::connect is ever reached.
    let factory = factory();
    let inner = r#"{
        "serving": [{
            "id": "metrics",
            "bridge": "influxdb",
            "bucket": "telemetry"
        }]
    }"#;
    let Err(err) = factory.build(&spec(), &inst(blob_with(inner, None))) else {
        panic!("influxdb should fail");
    };
    assert!(
        err.to_string().contains("unsupported serving bridge"),
        "got {err}"
    );
}

#[test]
fn missing_bridge_is_spec_error() {
    let factory = factory();
    let inner = r#"{
        "serving": [{
            "id": "w",
            "host": "h",
            "user": "u",
            "password": { "Named": "acme_serving_pw" },
            "database": "db"
        }]
    }"#;
    let Err(err) = factory.build(&spec(), &inst(blob_with(inner, None))) else {
        panic!("missing bridge should fail");
    };
    assert!(err.to_string().contains("bridge is required"), "got {err}");
}

#[test]
fn two_serving_destinations_both_build() {
    // Python fans one plan out to every entry of `bridges`; two rows must
    // survive decode as two destinations.
    with_secret(|| {
        let factory = factory();
        let inner = r#"{
            "serving": [
                {"id": "warehouse", "bridge": "postgresql", "host": "a", "user": "u",
                 "password": { "Named": "acme_serving_pw" }, "database": "db"},
                {"id": "metrics", "bridge": "timescaledb", "host": "b", "user": "u",
                 "password": { "Named": "acme_serving_pw" }, "database": "db"}
            ]
        }"#;
        let prepared = factory
            .decode(&spec(), &inst(blob_with(inner, None)))
            .expect("two dests");
        assert_eq!(prepared.serving.len(), 2);
    });
}

#[test]
fn duplicate_serving_destination_is_spec_error() {
    let factory = factory();
    let inner = r#"{
        "serving": [
            {"id": "warehouse", "bridge": "postgresql", "host": "a", "user": "u",
             "password": { "Named": "acme_serving_pw" }, "database": "db"},
            {"id": "warehouse", "bridge": "postgresql", "host": "b", "user": "u",
             "password": { "Named": "acme_serving_pw" }, "database": "db"}
        ]
    }"#;
    let Err(err) = factory.build(&spec(), &inst(blob_with(inner, None))) else {
        panic!("duplicate should fail");
    };
    assert!(
        err.to_string().contains("postgresql.warehouse"),
        "got {err}"
    );
}

#[test]
fn keys_columns_is_spec_error() {
    let factory = factory();
    let inner = r#"{
        "serving": [{
            "id": "w",
            "bridge": "postgresql",
            "host": "h",
            "user": "u",
            "password": { "Named": "acme_serving_pw" },
            "database": "db"
        }],
        "keys": { "columns": ["_record_id"] }
    }"#;
    let Err(err) = factory.build(&spec(), &inst(blob_with(inner, None))) else {
        panic!("columns should fail");
    };
    assert!(err.to_string().contains("keys.columns is not supported"));
}

#[test]
fn temporal_trigger_mode_is_spec_error() {
    let factory = factory();
    let inner = r#"{
        "serving": [{
            "id": "w",
            "bridge": "postgresql",
            "host": "h",
            "user": "u",
            "password": { "Named": "acme_serving_pw" },
            "database": "db"
        }],
        "trigger_mode": "temporal"
    }"#;
    let Err(err) = factory.build(&spec(), &inst(blob_with(inner, None))) else {
        panic!("temporal should fail");
    };
    assert!(err.to_string().contains("trigger_mode temporal"));
}

#[test]
fn missing_secret_is_spec_error() {
    let _guard = env_lock().lock().expect("env lock");
    unsafe {
        std::env::remove_var("acme_serving_pw_missing");
    }
    let factory = factory();
    let inner = r#"{
        "serving": [{
            "id": "warehouse",
            "bridge": "postgresql",
            "host": "serving.example",
            "user": "stair",
            "password": { "Named": "acme_serving_pw_missing" },
            "database": "org_db"
        }]
    }"#;
    let Err(err) = factory.build(&spec(), &inst(blob_with(inner, None))) else {
        panic!("missing secret should fail");
    };
    assert!(err.to_string().contains("not found"));
}

#[test]
fn valid_decode_sets_grace_and_completion() {
    with_secret(|| {
        let factory = factory();
        let built = factory
            .build(&spec(), &inst(blob_with(valid_inner(), None)))
            .expect("decode");
        assert_eq!(built.cancel_grace, SINK_CANCEL_GRACE);
        assert_eq!(built.completion, CompletionPolicy::RunsUntilCancelled);
    });
}

#[test]
fn serving_secret_prefixed_by_org_builds() {
    with_secret(|| {
        let factory = factory();
        factory
            .build(
                &spec(),
                &inst(blob_with(&inner_with_password("acme_serving_pw"), None)),
            )
            .expect("acme_serving_pw belongs to org acme");
    });
}

#[test]
fn serving_secret_named_for_another_org_is_spec_error() {
    let factory = factory();
    let Err(err) = factory.build(
        &spec(),
        &inst(blob_with(&inner_with_password("globex_serving_pw"), None)),
    ) else {
        panic!("foreign org secret should fail");
    };
    let msg = err.to_string();
    assert!(
        msg.contains("warehouse"),
        "must name destination id, got: {msg}"
    );
    assert!(
        msg.contains("globex_serving_pw"),
        "must name rejected secret, got: {msg}"
    );
}

#[test]
fn serving_secret_org_prefix_without_separator_is_spec_error() {
    let factory = factory();
    let Err(err) = factory.build(
        &spec(),
        &inst(blob_with(&inner_with_password("acmeserving"), None)),
    ) else {
        panic!("prefix without separator should fail");
    };
    let msg = err.to_string();
    assert!(
        msg.contains("warehouse"),
        "must name destination id, got: {msg}"
    );
    assert!(
        msg.contains("acmeserving"),
        "must name rejected secret, got: {msg}"
    );
}

#[test]
fn serving_secret_org_prefix_is_case_insensitive_and_name_is_not_rewritten() {
    org_secret_file("acme", "ACME_serving_pw", "mixed-case-value");
    with_secret(|| {
        let factory = factory();
        let prepared = factory
            .decode(
                &spec(),
                &inst(blob_with(&inner_with_password("ACME_serving_pw"), None)),
            )
            .expect("ACME_serving_pw belongs to org acme");
        let ServingParams::Postgres(params) = &prepared.org.serving[0].params else {
            panic!("postgresql decodes to Postgres params");
        };
        match &params.password {
            SecretRef::Named(name) => {
                assert_eq!(name.as_str(), "ACME_serving_pw");
            }
            SecretRef::Literal(_) => panic!("password must stay Named"),
        }
    });
}

#[test]
fn keys_null_decodes_to_no_keys() {
    with_secret(|| {
        let factory = factory();
        let inner = r#"{
            "serving": [{
                "id": "warehouse",
                "bridge": "postgresql",
                "host": "serving.example",
                "user": "stair",
                "password": { "Named": "acme_serving_pw" },
                "database": "org_db"
            }],
            "keys": null
        }"#;
        let prepared = factory
            .decode(&spec(), &inst(blob_with(inner, None)))
            .expect("decode");
        assert_eq!(prepared.org.keys, KeySpec::None);
    });
}

#[test]
fn a_retired_batch_triggers_key_is_refused() {
    with_secret(|| {
        let factory = factory();
        let inner = r#"{
            "serving": [],
            "batch_triggers": { "machine_state": ["Root"] },
            "keys": null
        }"#;
        assert!(
            factory
                .decode(&spec(), &inst(blob_with(inner, None)))
                .is_err()
        );
    });
}

#[test]
fn omitted_consumer_is_bounded_default() {
    with_secret(|| {
        let factory = factory();
        let raw = serde_json::json!({
            "org": "acme",
            "sink_config": valid_inner()
        });
        let blob = Bytes::from(serde_json::to_vec(&raw).expect("blob"));
        let prepared = factory.decode(&spec(), &inst(blob)).expect("decode");
        assert_eq!(prepared.loop_config.commit_every, 2_000);
        assert_eq!(prepared.loop_config.commit_interval, Duration::from_secs(5));
    });
}

#[test]
fn explicit_commit_every_zero_is_spec_error() {
    let factory = factory();
    let cadence = LoopCadence::new(Duration::from_secs(5), 0, LoopColdStart::Earliest);
    let Err(err) = factory.build(&spec(), &inst(blob_with(valid_inner(), Some(cadence)))) else {
        panic!("zero should fail");
    };
    assert!(err.to_string().contains("commit_every"));
}

#[test]
fn commit_every_ten_thousand_fails_budget() {
    let factory = factory();
    let cadence = LoopCadence::new(Duration::from_secs(5), 10_000, LoopColdStart::Earliest);
    let Err(err) = factory.build(&spec(), &inst(blob_with(valid_inner(), Some(cadence)))) else {
        panic!("10_000 should fail");
    };
    assert!(err.to_string().contains("flush budget"));
}

#[test]
fn the_cadence_budget_is_commit_every_times_five_milliseconds_with_no_staging_term() {
    with_secret(|| {
        for (commit_every, builds) in [(6_000, true), (6_001, false), (10_000, false)] {
            let cadence = LoopCadence::new(
                Duration::from_secs(5),
                commit_every,
                LoopColdStart::Earliest,
            );
            let built = factory().build(&spec(), &inst(blob_with(valid_inner(), Some(cadence))));
            assert_eq!(built.is_ok(), builds, "commit_every {commit_every}");
        }
    });
}

#[test]
fn loop_config_from_blob_is_not_called_on_the_sink_blob() {
    with_secret(|| {
        let factory = factory();
        let cadence = LoopCadence::new(Duration::from_secs(2), 4, LoopColdStart::Earliest);
        let blob = blob_with(valid_inner(), Some(cadence));
        let prepared = factory
            .decode(&spec(), &inst(blob.clone()))
            .expect("decode");
        assert_eq!(prepared.loop_config.commit_interval, Duration::from_secs(2));
        assert_eq!(prepared.loop_config.commit_every, 4);
        let via_blob = LoopConfig::from_blob(&blob).expect("from_blob ignores unknown fields");
        assert_eq!(via_blob, LoopConfig::default());
        assert_ne!(prepared.loop_config, via_blob);
    });
}

#[test]
fn spec_stream_is_taken_from_the_task_spec_and_a_stored_topic_key_does_not_decode() {
    with_secret(|| {
        let prepared = factory()
            .decode(&spec(), &inst(blob_with(valid_inner(), None)))
            .expect("decode");
        assert_eq!(prepared.stream.as_str(), "stream.output.acme");
        let old = Bytes::from(
            serde_json::to_vec(&json!({
                "Sink": { "topic": "stream.output.acme", "destination": "warehouse" }
            }))
            .expect("spec"),
        );
        let Err(err) = factory().build(&old, &inst(blob_with(valid_inner(), None))) else {
            panic!("a spec with a topic key should fail");
        };
        assert!(err.to_string().contains("malformed spec blob"), "got {err}");
    });
}

#[test]
fn the_blob_cadence_becomes_the_loop_cadence_and_latest_is_the_end_cold_start() {
    with_secret(|| {
        let latest = LoopCadence::new(Duration::from_secs(2), 4, LoopColdStart::Latest);
        let prepared = factory()
            .decode(&spec(), &inst(blob_with(valid_inner(), Some(latest))))
            .expect("decode");
        assert_eq!(prepared.loop_config.commit_interval, Duration::from_secs(2));
        assert_eq!(prepared.loop_config.commit_every, 4);
        assert_eq!(
            prepared.loop_config.cold_start,
            stair_consumer::ColdStart::End
        );
    });
}

const STREAM: &str = "stream.output.acme";
const ROW: &str = r#"{"event_id":"orders","organization_id":"acme","value":1}"#;

type Seq = Arc<Mutex<Vec<&'static str>>>;

/// A pump on `log` for destination `label`, with a recording store that fails its first write
/// when `fail` is set.
async fn pump_on(
    log: &Arc<MemLog>,
    label: &'static str,
    seq: &Seq,
    fail: Option<WriteError>,
    tel: &mpsc::Sender<TaskTelemetry>,
) -> ServingPump<MemLog, ProbeFactory> {
    let store = ProbeFactory::new(label, Arc::clone(seq));
    if let Some(err) = fail {
        store.fail_write(err);
    }
    let stream = stair_log::StreamId::new(STREAM);
    let request = partition_claim(label, &stream, &[Partition::new(0)]);
    let (flusher, claimed) = Flusher::claim(store, SchemaPolicy::default(), request)
        .await
        .expect("claim");
    let handler = ServingHandler::new(
        label.to_owned(),
        RwOrgId::new("acme"),
        Bindings::default(),
        flusher,
        tel.clone(),
        TaskId::from_packed(1),
        ScopeId::new(1),
        None,
    );
    let config = LoopConfig {
        commit_every: 1,
        ..LoopConfig::default()
    };
    let mut pump = ServingPump::new(
        label.to_owned(),
        Arc::clone(log),
        handler,
        config,
        &mut SmallRng::seed_from_u64(1),
    );
    let assignment =
        assignment_from_progress(stream, vec![Partition::new(0)], &claimed).expect("assignment");
    pump.assign(&assignment).await.expect("assign");
    pump
}

async fn log_with_one_row() -> Arc<MemLog> {
    let log = Arc::new(MemLog::new(1));
    let stream = log.create_stream(STREAM);
    log.append(
        &stream,
        &[LogRecord {
            key: Bytes::new(),
            value: Some(Bytes::from_static(ROW.as_bytes())),
        }],
    )
    .await
    .remove(0)
    .expect("append");
    log
}

/// Run `pumps` for one second, then cancel.
async fn run_a_second(
    pumps: &mut [ServingPump<MemLog, ProbeFactory>],
    tel: &mpsc::Sender<TaskTelemetry>,
) -> Result<(), crate::task::TaskError> {
    let cancel = CancellationToken::new();
    let stopper = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        cancel.cancel();
    };
    let (result, ()) = tokio::join!(
        run_joined(pumps, &cancel, tel, TaskId::from_packed(1), ScopeId::new(1)),
        stopper
    );
    result
}

#[tokio::test(start_paused = true)]
async fn v13_a_transient_serving_fault_stops_the_task_with_a_retryable_stop() {
    let log = log_with_one_row().await;
    let seq: Seq = Arc::default();
    let (tel, _rx) = mpsc::channel(TELEMETRY_CAPACITY);
    let fault = WriteError::test_driver("08006", RetryHint::Retryable, "timeout");
    let mut pumps = [pump_on(&log, "serving", &seq, Some(fault), &tel).await];
    let err = run_a_second(&mut pumps, &tel).await.expect_err("stops");
    assert!(err.stops_task());
    assert_eq!(err.retry_hint, WorkerHint::Retryable);
}

#[tokio::test(start_paused = true)]
async fn v14_a_permanent_serving_fault_stops_the_task_with_a_retryable_stop() {
    let log = log_with_one_row().await;
    let seq: Seq = Arc::default();
    let (tel, _rx) = mpsc::channel(TELEMETRY_CAPACITY);
    let fault = WriteError::test_driver("42501", RetryHint::Permanent, "permission");
    let mut pumps = [pump_on(&log, "serving", &seq, Some(fault), &tel).await];
    let err = run_a_second(&mut pumps, &tel).await.expect_err("stops");
    assert!(err.stops_task());
    assert_eq!(err.retry_hint, WorkerHint::Retryable);
}

#[tokio::test(start_paused = true)]
async fn each_pump_writes_its_own_destination_and_stop_drains_every_pump() {
    let log = log_with_one_row().await;
    let seq: Seq = Arc::default();
    let (tel, _rx) = mpsc::channel(TELEMETRY_CAPACITY);
    let mut pumps = [
        pump_on(&log, "a", &seq, None, &tel).await,
        pump_on(&log, "b", &seq, None, &tel).await,
    ];
    run_a_second(&mut pumps, &tel).await.expect("cancel is Ok");
    let mut labels = seq.lock().expect("seq").clone();
    labels.sort_unstable();
    assert_eq!(labels, ["a", "b"], "one commit per destination");
    drain_pumps(Vec::from(pumps)).await;
    assert_eq!(
        seq.lock().expect("seq").len(),
        2,
        "nothing moved since the last flush, so the drain commits no table"
    );
}

#[tokio::test(start_paused = true)]
async fn zero_pumps_wait_for_cancel_and_return_ok() {
    let (tel, _rx) = mpsc::channel(TELEMETRY_CAPACITY);
    let mut pumps: [ServingPump<MemLog, ProbeFactory>; 0] = [];
    run_a_second(&mut pumps, &tel).await.expect("cancel is Ok");
}

#[tokio::test(start_paused = true)]
async fn a_pump_on_an_absent_stream_stops_the_task_start_retryably() {
    let log = Arc::new(MemLog::new(1));
    let seq: Seq = Arc::default();
    let (tel, _rx) = mpsc::channel(TELEMETRY_CAPACITY);
    let stream = stair_log::StreamId::new(STREAM);
    let store = ProbeFactory::new("a", Arc::clone(&seq));
    let (flusher, claimed) = Flusher::claim(
        store,
        SchemaPolicy::default(),
        partition_claim("a", &stream, &[Partition::new(0)]),
    )
    .await
    .expect("claim");
    let handler = ServingHandler::new(
        "a".to_owned(),
        RwOrgId::new("acme"),
        Bindings::default(),
        flusher,
        tel,
        TaskId::from_packed(1),
        ScopeId::new(1),
        None,
    );
    let mut pump = ServingPump::new(
        "a".to_owned(),
        log,
        handler,
        LoopConfig::default(),
        &mut SmallRng::seed_from_u64(1),
    );
    let assignment =
        assignment_from_progress(stream, vec![Partition::new(0)], &claimed).expect("assignment");
    let err = pump.assign(&assignment).await.expect_err("absent stream");
    assert!(err.stops_task());
    assert_eq!(err.retry_hint, WorkerHint::Retryable);
    assert_eq!(err.to_string(), "stream not found");
}

#[tokio::test]
async fn serving_sink_before_run_loop() {
    let blob = blob_with(r#"{"serving":[],"bindings":{}}"#, None);
    let mut task = factory().build(&spec(), &inst(blob)).expect("build").task;
    let (events, mut heard) = mpsc::unbounded_channel();
    let (telemetry, _rx) = mpsc::channel(TELEMETRY_CAPACITY);
    let ctx = TaskContext {
        task_id: TaskId::from_packed(1),
        scope_id: ScopeId::new(1),
        instance_idx: 0,
        org: OrgId::new("acme"),
        partitions: vec![PartitionId::new(0)],
        cancel: CancellationToken::new(),
        events,
        telemetry,
    };

    task.start(&ctx).await.expect("start");
    assert!(heard.try_recv().is_err(), "start claims, it does not serve");
    ctx.cancel.cancel();
    task.run(&ctx).await.expect("run");
    assert!(matches!(heard.try_recv(), Ok(TaskEvent::Serving { .. })));
}

// ---- P12.44 V24: which names ask the controller ----

mod org_role {
    use super::super::{OrgRoleError, resolve_org_role};
    use super::*;
    use crate::control_fake::{FakeControl, idle_client};

    fn secret_root(test: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!("org-role-{}-{test}", std::process::id()));
        std::fs::create_dir_all(&root).expect("secret root");
        std::fs::write(root.join("pg-customer_x"), "customer-pw\n").expect("secret file");
        root
    }

    #[tokio::test]
    async fn org_role_names_ask_the_controller_and_other_names_ask_the_secret_source() {
        let control = FakeControl::default();
        let credentials = control.client().await;
        let root = secret_root("split");
        let secrets = SecretSource::with_root(&root);

        let role = resolve_org_role(
            &SecretRef::named("pg-stair_acme_writer"),
            &credentials,
            &secrets,
        )
        .await
        .expect("org role");
        assert_eq!(role.expose(), "pw-stair_acme_writer");
        assert_eq!(control.role_calls(), 1);

        let customer = resolve_org_role(&SecretRef::named("pg-customer_x"), &credentials, &secrets)
            .await
            .expect("customer secret");
        assert_eq!(customer.expose(), "customer-pw");
        assert_eq!(
            control.role_calls(),
            1,
            "a customer name never asks the controller"
        );
        std::fs::remove_dir_all(&root).expect("remove secret root");
    }

    #[tokio::test]
    async fn org_role_a_literal_is_refused_and_a_silent_controller_is_retryable() {
        let secrets = SecretSource::with_root(secret_root("refused"));

        let literal = resolve_org_role(
            &SecretRef::Literal(stair_bridge::Secret::new("pw".to_owned())),
            &idle_client(),
            &secrets,
        )
        .await;
        assert!(matches!(literal, Err(OrgRoleError::Literal)));

        let unreachable = resolve_org_role(
            &SecretRef::named("pg-stair_acme_writer"),
            &idle_client(),
            &secrets,
        )
        .await
        .expect_err("no controller");
        let stop = unreachable.into_task_error(crate::task::TaskError::new);
        assert!(stop.stops_task());
        assert_eq!(stop.retry_hint, WorkerHint::Retryable);
    }
}
