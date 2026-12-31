// SPDX-License-Identifier: Apache-2.0
//! Where the worker stores its execution log entries (P21.1): the org database for an
//! Operational log, the org's change log for a Lake one.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use stair_bridge::{PgConfig, PgSession, SecretSource};
use stair_control::CredentialClient;
use stair_control::pb::control as pb;
use stair_log::{LogAppend, StreamId};
use stair_runlog::{
    Entry, EntryKind, ErrorCode, Flusher, LogSink, Name, Origin, Outcome, RunLog, Stamped,
    StoreError,
};
use stair_sink::SinkError;
use tokio::time::Instant;
use tonic::Code;

use crate::membership::Controller;
use crate::serve::catalog::ControllerTables;
use crate::sink::lake::{InjectedLog, OrgDbEndpoint};
use crate::sink::{OrgRole, secret_name};
use crate::task::TaskError;

/// How long one org's table answer is reused.
const ANSWER_TTL: Duration = Duration::from_secs(60);

/// What the process's tasks hold: where they record, and where they register their login.
pub type WorkerRunLog = (RunLog, Arc<dyn LoginRegistry>);

/// Where a task registers the login its org's log entries are written with.
pub trait LoginRegistry: Send + Sync {
    /// A later call replaces the org's login.
    fn register(&self, org: &str, role: OrgRole);

    /// The role registered for `org`.
    #[cfg(any(test, feature = "test-util"))]
    fn registered(&self, org: &str) -> Option<String>;
}

/// The process's execution log. `None` without a controller or an org-database endpoint: no
/// batch could be stored.
pub(crate) fn open<R: LogAppend>(
    log: InjectedLog<R>,
    controller: Option<&Controller>,
    endpoint: Option<&OrgDbEndpoint>,
    credentials: &CredentialClient,
    secrets: &SecretSource,
) -> Option<(WorkerRunLog, Flusher)> {
    let sink = Arc::new(WorkerLogSink::new(
        controller?.clone(),
        Box::new(log),
        endpoint?.clone(),
        credentials.clone(),
        secrets.clone(),
    ));
    let (run_log, flusher) = RunLog::new(Arc::clone(&sink) as Arc<dyn LogSink>);
    Some(((run_log, sink), flusher))
}

/// The execution log entries of one database sink (P21.1): its `sinks` entry id and the org.
#[derive(Clone)]
pub struct SinkLog {
    run_log: RunLog,
    org: String,
    sink: Name,
}

impl SinkLog {
    /// `None` when `sink` does not fit an entry name.
    pub fn new(run_log: &RunLog, org: &str, sink: &str) -> Option<Self> {
        let Some(sink) = Name::new(sink) else {
            tracing::warn!("sink id does not fit an execution log entry");
            return None;
        };
        Some(Self {
            run_log: run_log.clone(),
            org: org.to_owned(),
            sink,
        })
    }

    /// Adds committed rows to the sink's summary of the current minute.
    pub fn wrote(&self, table: &str, rows: u64, took: Duration) {
        if let Some(table) = Name::new(table) {
            self.run_log
                .wrote(&self.org, &self.sink, &table, rows, took);
        }
    }

    /// One entry for a failed write. A class 28 SQLSTATE is a login refusal, so `auth` whatever
    /// `code` says.
    pub fn failed(&self, table: Option<&str>, sqlstate: &str, code: ErrorCode, took: Duration) {
        let code = match ErrorCode::from_sqlstate(sqlstate) {
            ErrorCode::Auth => ErrorCode::Auth,
            _ => code,
        };
        self.run_log.record(
            &self.org,
            Entry {
                kind: EntryKind::Sink,
                name: self.sink.clone(),
                step: table.and_then(Name::new),
                outcome: Outcome::Failed(code),
                duration: took,
                rows: None,
                run_id: None,
                caller: None,
                origin: Origin::default(),
            },
        );
    }
}

/// The `sinks` entry id of a destination named `{system}.{id}`.
pub(crate) fn sink_entry(destination: &str) -> &str {
    destination
        .split_once('.')
        .map_or(destination, |(_, id)| id)
}

/// The SQLSTATE a sink failure carries, or empty.
pub(crate) fn sink_sqlstate(error: &SinkError) -> &str {
    match error {
        SinkError::Transient { sqlstate, .. } | SinkError::Permanent { sqlstate, .. } => sqlstate,
        SinkError::SchemaBreaking { .. } => "",
    }
}

/// The change log one login appends to.
#[async_trait]
pub(crate) trait LakeAppender: Send + Sync {
    async fn appender(&self, pg: PgConfig, secret: &str) -> Result<Arc<dyn LogAppend>, TaskError>;
}

#[async_trait]
impl<R: LogAppend> LakeAppender for InjectedLog<R> {
    async fn appender(&self, pg: PgConfig, secret: &str) -> Result<Arc<dyn LogAppend>, TaskError> {
        Ok(match self {
            Self::Shared(log) => Arc::clone(log) as _,
            Self::Open(logs) => logs.connect(pg, secret).await? as _,
        })
    }
}

/// The controller's answer for one org's log table.
#[derive(Clone)]
enum LogAnswer {
    Operational,
    Lake(StreamId),
    Missing,
    LakeOff,
}

enum Session {
    Operational(Box<PgSession>),
    Lake(Arc<dyn LogAppend>),
}

pub(crate) struct WorkerLogSink<C = Controller> {
    tables: C,
    lake: Box<dyn LakeAppender>,
    endpoint: OrgDbEndpoint,
    credentials: CredentialClient,
    secrets: SecretSource,
    logins: Mutex<HashMap<String, Arc<OrgRole>>>,
    answers: Mutex<HashMap<String, (Instant, LogAnswer)>>,
    sessions: Mutex<HashMap<String, Session>>,
}

fn lock<T>(map: &Mutex<T>) -> MutexGuard<'_, T> {
    map.lock().unwrap_or_else(PoisonError::into_inner)
}

fn failed(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> StoreError {
    StoreError::Failed(error.into())
}

impl<C: ControllerTables> LoginRegistry for WorkerLogSink<C> {
    fn register(&self, org: &str, role: OrgRole) {
        lock(&self.logins).insert(org.to_owned(), Arc::new(role));
    }

    #[cfg(any(test, feature = "test-util"))]
    fn registered(&self, org: &str) -> Option<String> {
        lock(&self.logins).get(org).map(|role| role.user.clone())
    }
}

impl<C: ControllerTables> WorkerLogSink<C> {
    fn new(
        tables: C,
        lake: Box<dyn LakeAppender>,
        endpoint: OrgDbEndpoint,
        credentials: CredentialClient,
        secrets: SecretSource,
    ) -> Self {
        Self {
            tables,
            lake,
            endpoint,
            credentials,
            secrets,
            logins: Mutex::default(),
            answers: Mutex::default(),
            sessions: Mutex::default(),
        }
    }

    fn cached_answer(&self, org: &str) -> Option<LogAnswer> {
        let answers = lock(&self.answers);
        let (asked_at, answer) = answers.get(org)?;
        (asked_at.elapsed() < ANSWER_TTL).then(|| answer.clone())
    }

    async fn answer(&self, org: &str) -> Result<LogAnswer, StoreError> {
        if let Some(answer) = self.cached_answer(org) {
            return Ok(answer);
        }
        let request = pb::GetStairTableRequest {
            org_id: org.to_owned(),
            table: stair_runlog::LABEL.to_owned(),
            known: None,
        };
        let answer = match self.tables.get(request).await {
            Ok(response) => match response.answer {
                Some(pb::get_stair_table_response::Answer::Table(table)) => match table.shape {
                    Some(pb::stair_table::Shape::Operational(_)) => LogAnswer::Operational,
                    Some(pb::stair_table::Shape::Lake(lake)) => {
                        LogAnswer::Lake(StreamId::new(lake.stream))
                    }
                    _ => {
                        return Err(failed(
                            "the log has neither an Operational nor a Lake shape",
                        ));
                    }
                },
                _ => return Err(failed("the controller answered without a table")),
            },
            Err(status) if status.code() == Code::NotFound => LogAnswer::Missing,
            Err(status) if status.code() == Code::FailedPrecondition => LogAnswer::LakeOff,
            Err(status) => return Err(failed(status)),
        };
        lock(&self.answers).insert(org.to_owned(), (Instant::now(), answer.clone()));
        Ok(answer)
    }

    async fn pg_config(&self, login: &OrgRole) -> Result<PgConfig, StoreError> {
        login
            .pg_config(
                &self.endpoint.host,
                self.endpoint.port,
                self.endpoint.ssl_mode,
                &self.credentials,
                &self.secrets,
            )
            .await
            .map_err(failed)
    }

    async fn connect(&self, login: &OrgRole) -> Result<PgSession, StoreError> {
        let config = self.pg_config(login).await?;
        config.connect_provisioned().await.map_err(|error| {
            if error.is_login_refusal() {
                self.credentials.refused(secret_name(&login.password));
            }
            failed(error)
        })
    }
}

#[async_trait]
impl<C: ControllerTables> LogSink for WorkerLogSink<C> {
    async fn store(&self, org: &str, batch: Vec<Stamped>) -> Result<(), StoreError> {
        let login = lock(&self.logins).get(org).map(Arc::clone);
        let login = login.ok_or_else(|| failed("no login is registered for the org"))?;
        let answer = self.answer(org).await?;
        // Out of the map while in use: a failed or dropped `store` drops the session with it.
        let held = lock(&self.sessions).remove(org);
        let session = match answer {
            LogAnswer::Missing => return Err(StoreError::NoTable),
            LogAnswer::LakeOff => return Err(StoreError::LakeOff),
            LogAnswer::Operational => {
                let mut db = match held {
                    Some(Session::Operational(db)) => db,
                    _ => Box::new(self.connect(&login).await?),
                };
                stair_runlog::insert(&mut db, &batch)
                    .await
                    .map_err(failed)?;
                Session::Operational(db)
            }
            LogAnswer::Lake(stream) => {
                let log = match held {
                    Some(Session::Lake(log)) => log,
                    _ => {
                        let config = self.pg_config(&login).await?;
                        self.lake
                            .appender(config, secret_name(&login.password))
                            .await
                            .map_err(failed)?
                    }
                };
                let records = stair_runlog::records(org, &batch).map_err(failed)?;
                let appended: Result<Vec<_>, _> =
                    log.append(&stream, &records).await.into_iter().collect();
                appended.map_err(failed)?;
                Session::Lake(log)
            }
        };
        lock(&self.sessions).insert(org.to_owned(), session);
        Ok(())
    }
}

/// What the producers' tests record into.
#[cfg(any(test, feature = "test-util"))]
pub(crate) mod testing {
    use super::*;

    #[derive(Default)]
    struct Stored(Mutex<Vec<Stamped>>);

    #[async_trait]
    impl LogSink for Stored {
        async fn store(&self, org: &str, batch: Vec<Stamped>) -> Result<(), StoreError> {
            assert_eq!(org, "acme");
            lock(&self.0).extend(batch);
            Ok(())
        }
    }

    /// A [`RunLog`] of org `acme` whose entries the test reads back.
    pub struct Kept {
        /// Records into the kept entries.
        pub log: RunLog,
        flusher: Flusher,
        stored: Arc<Stored>,
    }

    impl Default for Kept {
        fn default() -> Self {
            Self::new()
        }
    }

    impl Kept {
        /// An empty log.
        pub fn new() -> Self {
            let stored = Arc::new(Stored::default());
            let (log, flusher) = RunLog::new(Arc::clone(&stored) as Arc<dyn LogSink>);
            Self {
                log,
                flusher,
                stored,
            }
        }

        /// Stops the flusher, which emits the open summaries, and returns every entry.
        pub async fn entries(self) -> Vec<Entry> {
            self.flusher.run(std::future::ready(())).await;
            lock(&self.stored.0)
                .iter()
                .map(|stamped| stamped.entry.clone())
                .collect()
        }
    }

    /// A client that never dials: only a `pg-stair_` name or a hash fetch reaches the controller.
    /// Needs a Tokio runtime.
    pub fn idle_client() -> CredentialClient {
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        CredentialClient::new(channel, stair_control::Credential::new("boot".to_owned()))
    }

    /// The login registry of a process whose controller is never dialed.
    pub fn idle_registry() -> Arc<dyn LoginRegistry> {
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let credentials = idle_client();
        Arc::new(WorkerLogSink::new(
            crate::membership::controller(channel, &credentials),
            Box::new(InjectedLog::Shared(Arc::new(stair_log::MemLog::new(1)))),
            OrgDbEndpoint {
                host: "db.example".to_owned(),
                port: 5432,
                ssl_mode: stair_bridge::SslMode::default(),
            },
            credentials,
            SecretSource::from_env(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use stair_bridge::{PgSchema, SecretName, SecretRef, SslMode};
    use stair_log::MemLog;
    use tonic::Status;

    use super::testing::idle_client;
    use super::*;

    const STREAM: &str = "stair.acme.lake.log";

    /// A controller that answers every lookup the same way and counts them.
    struct Tables {
        answer: Result<(), Code>,
        asked: Arc<AtomicUsize>,
    }

    impl ControllerTables for Tables {
        async fn get(
            &self,
            request: pb::GetStairTableRequest,
        ) -> Result<pb::GetStairTableResponse, Status> {
            assert_eq!(request.table, stair_runlog::LABEL);
            self.asked.fetch_add(1, Ordering::SeqCst);
            self.answer
                .map_err(|code| Status::new(code, "scripted"))
                .map(|()| pb::GetStairTableResponse {
                    answer: Some(pb::get_stair_table_response::Answer::Table(
                        pb::StairTable {
                            shape: Some(pb::stair_table::Shape::Lake(pb::LakeShape {
                                stream: STREAM.to_owned(),
                                ..Default::default()
                            })),
                            ..Default::default()
                        },
                    )),
                })
        }
    }

    /// Hands out one in-memory log and counts how often it is asked for.
    struct Opens {
        log: Arc<MemLog>,
        count: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl LakeAppender for Opens {
        async fn appender(&self, _: PgConfig, _: &str) -> Result<Arc<dyn LogAppend>, TaskError> {
            self.count.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::clone(&self.log) as _)
        }
    }

    struct Fixture {
        sink: WorkerLogSink<Tables>,
        log: Arc<MemLog>,
        asked: Arc<AtomicUsize>,
        opened: Arc<AtomicUsize>,
        secrets: PathBuf,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.secrets);
        }
    }

    fn fixture(name: &str, answer: Result<(), Code>) -> Fixture {
        let secrets =
            std::env::temp_dir().join(format!("stair-runlog-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&secrets).expect("dir");
        std::fs::write(secrets.join("pg-writer"), "pw").expect("secret");
        let log = Arc::new(MemLog::new(1));
        let (asked, opened) = (Arc::default(), Arc::default());
        let sink = WorkerLogSink::new(
            Tables {
                answer,
                asked: Arc::clone(&asked),
            },
            Box::new(Opens {
                log: Arc::clone(&log),
                count: Arc::clone(&opened),
            }),
            OrgDbEndpoint {
                host: "db.example".to_owned(),
                port: 5432,
                ssl_mode: SslMode::default(),
            },
            idle_client(),
            SecretSource::with_root(&secrets),
        );
        Fixture {
            sink,
            log,
            asked,
            opened,
            secrets,
        }
    }

    fn writer() -> OrgRole {
        OrgRole {
            user: "stair_acme_writer".to_owned(),
            password: SecretRef::Named(SecretName::parse("pg-writer").expect("name")),
            database: "stair_acme".to_owned(),
            schema: PgSchema::new("stair_lake").expect("schema"),
        }
    }

    fn batch() -> Vec<Stamped> {
        vec![Stamped {
            id: uuid::Uuid::from_u128(1),
            time_us: 1,
            entry: Entry {
                kind: EntryKind::View,
                name: Name::new("nightly").expect("name"),
                step: None,
                outcome: Outcome::Ok,
                duration: Duration::from_millis(1),
                rows: Some(1),
                run_id: None,
                caller: None,
                origin: Origin::default(),
            },
        }]
    }

    #[tokio::test]
    async fn runlog_an_org_with_no_login_is_failed() {
        let f = fixture("no-login", Ok(()));
        let stored = f.sink.store("acme", batch()).await;
        assert!(matches!(stored, Err(StoreError::Failed(_))), "{stored:?}");
        assert_eq!(f.asked.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn runlog_each_controller_refusal_is_its_own_store_error() {
        let cases = [
            ("missing", Code::NotFound),
            ("lake-off", Code::FailedPrecondition),
            ("down", Code::Unavailable),
        ];
        for (name, code) in cases {
            let f = fixture(name, Err(code));
            f.sink.register("acme", writer());
            let stored = f.sink.store("acme", batch()).await;
            match code {
                Code::NotFound => assert!(matches!(stored, Err(StoreError::NoTable))),
                Code::FailedPrecondition => assert!(matches!(stored, Err(StoreError::LakeOff))),
                _ => assert!(matches!(stored, Err(StoreError::Failed(_)))),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn runlog_the_answer_lasts_60_s_and_a_failed_append_reopens_the_log() {
        let f = fixture("lake", Ok(()));
        f.sink.register("acme", writer());

        // No stream yet: the log refuses the append, and the session is not kept.
        let refused = f.sink.store("acme", batch()).await;
        assert!(matches!(refused, Err(StoreError::Failed(_))), "{refused:?}");
        f.log.create_stream(STREAM);
        f.sink.store("acme", batch()).await.expect("stored");
        f.sink.store("acme", batch()).await.expect("stored");
        assert_eq!(
            f.opened.load(Ordering::SeqCst),
            2,
            "reopened once, then kept"
        );
        assert_eq!(f.asked.load(Ordering::SeqCst), 1);

        tokio::time::advance(ANSWER_TTL).await;
        f.sink.store("acme", batch()).await.expect("stored");
        assert_eq!(f.asked.load(Ordering::SeqCst), 2);
        assert_eq!(f.opened.load(Ordering::SeqCst), 2);
    }
}
