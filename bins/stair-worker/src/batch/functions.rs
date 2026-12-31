// SPDX-License-Identifier: Apache-2.0
//! The function lane (P12.46 SA9, E3): once a second it claims due function runs and calls them
//! through `stair-table`, four at once.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use stair_bridge::schedule::{
    self, Attempt, AttemptEnd, RunError, RunErrorCode, RunFilter, RunKind, RunStatus,
};
use stair_control::pb::control as pb;
use stair_rt::CancellationToken;
use stair_runlog::{Entry, EntryKind, ErrorCode, Name, Origin, Outcome, RunId, RunLog};
use stair_table::{
    AuthMode, Bounds, CallEnd, KeyId, OrgDatabases, OrgId, Principal, ScheduledCall, run_scheduled,
};
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, timeout};

use super::now_us;
use super::org_db::{DbStop, Hold, OrgDb, RETRY_PAUSE};
use crate::membership::Controller;
use crate::task::TaskError;
use crate::usage::Usage;

/// Functions one org runs at once (PD8).
const CONCURRENT_CALLS: usize = 4;
/// How often the lane looks for due runs.
const POLL: Duration = Duration::from_secs(1);
/// How often finished runs past their age are deleted.
const CLEANUP_EVERY: Duration = Duration::from_secs(3600);
/// How long the controller may take before the lane counts it as no answer.
const KEY_WAIT: Duration = Duration::from_secs(5);

/// What the lane holds.
pub(crate) struct FunctionLane {
    pub(crate) db: OrgDb,
    pub(crate) orgs: Arc<OrgDatabases>,
    pub(crate) org: OrgId,
    pub(crate) mode: AuthMode,
    pub(crate) controller: Option<Controller>,
    pub(crate) usage: Option<Usage>,
    pub(crate) run_log: Option<RunLog>,
}

/// A call that returned.
pub(super) struct Called {
    name: String,
    attempt: Attempt,
    caller: String,
    end: CallEnd,
    took: Duration,
}

/// An end of an attempt that the lane has to store.
pub(super) struct Unstored {
    name: String,
    attempt: Attempt,
    end: AttemptEnd,
    caller: Option<String>,
    took: Duration,
}

/// Claims and calls until `stop`, then waits for the calls in flight.
pub(crate) async fn run_function_lane(
    mut lane: FunctionLane,
    stop: CancellationToken,
) -> Result<(), TaskError> {
    let mut calls = JoinSet::new();
    let mut unstored = VecDeque::new();
    let mut poll = tokio::time::interval(POLL);
    poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut cleanup = tokio::time::interval(CLEANUP_EVERY);
    loop {
        let turn = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            Some(joined) = calls.join_next() => {
                lane.finished(joined, &mut unstored);
                lane.turn(&mut calls, &mut unstored).await
            }
            _ = cleanup.tick() => lane.delete_finished().await,
            _ = poll.tick() => lane.turn(&mut calls, &mut unstored).await,
        };
        let Err(stopped) = turn else { continue };
        let Some(error) = stopped.settle(&stop).await? else {
            break;
        };
        tracing::warn!(error = %error, "function lane; trying again");
        tokio::select! {
            () = stop.cancelled() => break,
            () = tokio::time::sleep(RETRY_PAUSE) => {}
        }
    }
    // A call ends within the request timeout, far under the task's cancel grace.
    while let Some(joined) = calls.join_next().await {
        lane.finished(joined, &mut unstored);
    }
    if lane.store(&mut unstored).await.is_err() {
        // The row stays `pending`, and the next task claims it again after a minute.
        tracing::warn!("an attempt's end was not stored before the task stopped");
    }
    Ok(())
}

impl FunctionLane {
    /// Claims what there is room for and stores what ended. Both run, so that one end Postgres
    /// refuses does not stop the claims.
    async fn turn(
        &mut self,
        calls: &mut JoinSet<Called>,
        unstored: &mut VecDeque<Unstored>,
    ) -> Result<(), DbStop> {
        let claimed = self.claim(calls, unstored).await;
        let stored = self.store(unstored).await;
        claimed.and(stored)
    }

    async fn claim(
        &mut self,
        calls: &mut JoinSet<Called>,
        unstored: &mut VecDeque<Unstored>,
    ) -> Result<(), DbStop> {
        if calls.len() >= CONCURRENT_CALLS {
            return Ok(());
        }
        let principal = match self.mode {
            AuthMode::Off => Some(Principal::org(&self.org)),
            AuthMode::Enforce => {
                if !self.has_due_run().await? {
                    return Ok(());
                }
                // No answer: claim nothing, so no attempt is used (SA9).
                let Some(principal) = self.ask_runtime_key().await else {
                    return Ok(());
                };
                principal
            }
        };
        self.claim_as(principal.as_ref(), calls, unstored).await
    }

    /// Claims and calls as `principal`. `None` is an org with no runtime key: each claimed run
    /// ends `refused` without a call (SA8).
    pub(super) async fn claim_as(
        &mut self,
        principal: Option<&Principal>,
        calls: &mut JoinSet<Called>,
        unstored: &mut VecDeque<Unstored>,
    ) -> Result<(), DbStop> {
        let free = u32::try_from(CONCURRENT_CALLS - calls.len()).unwrap_or(0);
        let claimed = self
            .db
            .transaction(Hold::Nothing, async |session| {
                schedule::claim_functions(session, free).await
            })
            .await?;
        for run in claimed {
            let (name, attempt) = (run.name, run.attempt);
            let without_a_call = match (run.args, principal) {
                (Some(args), Some(principal)) => {
                    let call = ScheduledCall {
                        org: self.org.clone(),
                        attempt,
                        function: name,
                        args,
                        principal: principal.clone(),
                    };
                    let orgs = Arc::clone(&self.orgs);
                    calls.spawn(async move {
                        let started = Instant::now();
                        let end = run_scheduled(&orgs, &Bounds::default(), &call).await;
                        Called {
                            name: call.function,
                            attempt: call.attempt,
                            caller: call.principal.principal,
                            end,
                            took: started.elapsed(),
                        }
                    });
                    continue;
                }
                (None, _) => AttemptEnd::Failed(RunError {
                    code: RunErrorCode::BadArguments,
                    detail: None,
                }),
                (Some(_), None) => AttemptEnd::Refused,
            };
            unstored.push_back(Unstored {
                name,
                attempt,
                end: without_a_call,
                caller: None,
                took: Duration::ZERO,
            });
        }
        Ok(())
    }

    /// Whether a pending function run may be due, so the controller is asked only then.
    async fn has_due_run(&mut self) -> Result<bool, DbStop> {
        let filter = RunFilter {
            kind: Some(RunKind::Function),
            status: Some(RunStatus::Pending),
            until: Some(now_us()),
            limit: 1,
            ..RunFilter::default()
        };
        let due = self
            .db
            .transaction(Hold::Nothing, async |session| {
                schedule::runs(session, &filter).await
            })
            .await?;
        Ok(!due.is_empty())
    }

    /// `None`: no answer. `Some(None)`: the org has no runtime key.
    async fn ask_runtime_key(&mut self) -> Option<Option<Principal>> {
        let request = pb::GetRuntimeKeyRequest {
            org_id: self.org.as_str().to_owned(),
        };
        let controller = self.controller.as_mut()?;
        match timeout(KEY_WAIT, controller.get_runtime_key(request)).await {
            Ok(Ok(reply)) => principal_of(reply.into_inner().key),
            Ok(Err(status)) => {
                tracing::warn!(code = ?status.code(), "no runtime key answer");
                None
            }
            Err(_) => {
                tracing::warn!("the runtime key request timed out");
                None
            }
        }
    }

    pub(super) fn finished(
        &self,
        joined: Result<Called, JoinError>,
        unstored: &mut VecDeque<Unstored>,
    ) {
        let Ok(called) = joined else {
            // The claim's minute passes and the run is claimed again.
            tracing::error!("a scheduled call's task failed");
            return;
        };
        match called.end {
            CallEnd::Committed => {
                if let Some(usage) = &self.usage {
                    usage.function_succeeded(self.org.as_str());
                }
                let caller = Some(called.caller);
                self.record(
                    &called.name,
                    called.attempt,
                    caller,
                    called.took,
                    Outcome::Ok,
                );
            }
            CallEnd::NotOwned => {}
            CallEnd::Ended(end) => unstored.push_back(Unstored {
                name: called.name,
                attempt: called.attempt,
                end,
                caller: Some(called.caller),
                took: called.took,
            }),
        }
    }

    /// Stores each end. One that Postgres refuses goes to the back of the queue.
    pub(super) async fn store(&mut self, unstored: &mut VecDeque<Unstored>) -> Result<(), DbStop> {
        while let Some(next) = unstored.pop_front() {
            let stored = self
                .db
                .transaction(Hold::Nothing, async |session| {
                    schedule::end_attempt(session, &next.attempt, &next.end).await
                })
                .await;
            match stored {
                Ok(true) => {
                    if let Some(outcome) = outcome_of(&next.end) {
                        self.record(&next.name, next.attempt, next.caller, next.took, outcome);
                    }
                }
                // Already ended: nothing changed.
                Ok(false) => {}
                Err(stopped) => {
                    unstored.push_back(next);
                    return Err(stopped);
                }
            }
        }
        Ok(())
    }

    async fn delete_finished(&mut self) -> Result<(), DbStop> {
        self.db
            .transaction(Hold::Nothing, async |session| {
                schedule::delete_finished(session).await
            })
            .await
    }

    fn record(
        &self,
        function: &str,
        attempt: Attempt,
        caller: Option<String>,
        took: Duration,
        outcome: Outcome,
    ) {
        let (Some(run_log), Some(name)) = (&self.run_log, Name::new(function)) else {
            return;
        };
        run_log.record(
            self.org.as_str(),
            Entry {
                kind: EntryKind::Function,
                name,
                step: None,
                outcome,
                duration: took,
                rows: None,
                run_id: RunId::new(&attempt.run_id.to_string()),
                caller,
                origin: Origin::default(),
            },
        );
    }
}

/// The principal of the controller's answer: the key and nothing else, so no role or standing is
/// added to it (SA-L3, SA-L4). `None`: the answer is unreadable.
fn principal_of(key: Option<pb::RuntimeKey>) -> Option<Option<Principal>> {
    let Some(key) = key else { return Some(None) };
    let Some(id) = KeyId::parse(&key.key_id) else {
        tracing::error!("the runtime key id is not a key id");
        return None;
    };
    Some(Some(Principal {
        principal: key.principal,
        via: None,
        key: Some(id),
        superadmin: false,
        token_role: None,
    }))
}

/// The log outcome of a stored end. The entry holds the code and no `detail`.
fn outcome_of(end: &AttemptEnd) -> Option<Outcome> {
    let code = match end {
        AttemptEnd::Refused => ErrorCode::Permission,
        AttemptEnd::Failed(error) | AttemptEnd::Retry { error, .. } => match error.code {
            RunErrorCode::Database => error
                .detail
                .as_deref()
                .map_or(ErrorCode::Unavailable, ErrorCode::from_sqlstate),
            RunErrorCode::FunctionMissing => ErrorCode::InvalidDefinition,
            RunErrorCode::BadArguments => ErrorCode::InvalidInput,
            // `fail()` logs as a direct call's does; the rest are not a function's codes.
            RunErrorCode::FunctionFailed
            | RunErrorCode::AttemptsExhausted
            | RunErrorCode::ViewFailed
            | RunErrorCode::SourceEmpty
            | RunErrorCode::SnapshotExpired
            | RunErrorCode::OutOfMemory
            | RunErrorCode::SyncRowRefused
            | RunErrorCode::SyncLockBusy => ErrorCode::Internal,
        },
        // `run_scheduled` commits a success itself, and a function's attempt is not given back.
        AttemptEnd::Success | AttemptEnd::GivenBack => return None,
    };
    Some(Outcome::Failed(code))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use async_trait::async_trait;
    use bytes::Bytes;
    use stair_bridge::provision::{
        DefaultDdl, FunctionDdlSpec, OrgRoles, ParamDdl, ReturnsDdl, Volatility,
        render_function_ddl, render_function_schema, render_meta,
    };
    use stair_bridge::schedule::{NewRun, RunCause, Slot, SlotKey};
    use stair_bridge::{
        BatchConfig, ColumnName, LogicalType, ObjectName, PgConfig, PgSchema, PgSession,
        SecretSource,
    };
    use stair_control::ids::{ScopeId, TaskId};
    use stair_org::{BatchInput, BatchWork, Every, FunctionCall, OrgLogin, Schedule};
    use stair_runlog::{Flusher, LogSink, Stamped, StoreError};
    use stair_table::Authz;
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::FunctionRights;
    use crate::batch::org_db::{Login, TaskClaim};
    use crate::batch::sources::LakeSources;
    use crate::batch::triggers::{Trigger, When, fire, run_triggers};
    use crate::batch::{BatchFactory, WRITER_SCHEMA};
    use crate::control_fake::FakeControl;
    use crate::run_log::testing::idle_registry;
    use crate::serve::catalog::namespace_of;
    use crate::sink::lake::OrgDbEndpoint;
    use crate::task::{InstanceDesc, OrgId as TaskOrg, TaskContext, TaskError, TaskFactory};

    const MINUTE: i64 = 60_000_000;
    const DOCUMENT: &str = "doc-1";

    #[derive(Default)]
    struct Stored(Mutex<Vec<Stamped>>);

    #[async_trait]
    impl LogSink for Stored {
        async fn store(&self, _org: &str, batch: Vec<Stamped>) -> Result<(), StoreError> {
            self.0.lock().expect("entries").extend(batch);
            Ok(())
        }
    }

    /// An org database as the controller provisions it, with its two roles and three
    /// functions, on the server of `SERVING_POSTGRES_URL`.
    struct Fixture {
        url: String,
        admin: PgSession,
        org: String,
        database: String,
        writer: String,
        api: String,
        endpoint: OrgDbEndpoint,
        fake: FakeControl,
        usage: Usage,
        _queued: mpsc::UnboundedReceiver<stair_usage::UsageEvent>,
        stored: Arc<Stored>,
        run_log: RunLog,
        flusher: Flusher,
    }

    impl Fixture {
        async fn new(label: &str) -> Self {
            static N: AtomicU64 = AtomicU64::new(0);
            let url = std::env::var("SERVING_POSTGRES_URL").expect("needs SERVING_POSTGRES_URL");
            let n = N.fetch_add(1, Ordering::SeqCst);
            let org = format!("{label}_{}_{n}", std::process::id());
            let database = namespace_of(&org);
            let (writer, api) = (
                format!("{database}_writer"),
                format!("{database}_table_api"),
            );
            let server_config = PgConfig::from_url(&url).expect("url");
            let owner = server_config.user.clone();
            let endpoint = OrgDbEndpoint {
                host: server_config.host.clone(),
                port: server_config.port,
                ssl_mode: server_config.ssl_mode,
            };
            let mut server = server_config.connect().await.expect("server");
            for sql in [
                format!("CREATE DATABASE {database}"),
                // The fake controller serves `pw-{role}` as a role's password.
                format!("CREATE ROLE {writer} LOGIN PASSWORD 'pw-{writer}'"),
                format!("CREATE ROLE {api} LOGIN PASSWORD 'pw-{api}' NOSUPERUSER NOBYPASSRLS"),
            ] {
                server.execute(&sql).await.expect(&sql);
            }
            server.close().await;
            let mut config = PgConfig::from_url(&url).expect("url");
            config.database.clone_from(&database);
            let mut admin = config.connect().await.expect("admin");
            admin
                .ensure_table_api_request()
                .await
                .expect("request table");
            let roles = OrgRoles {
                owner,
                writer: writer.clone(),
                table_api: api.clone(),
            };
            for statement in render_meta(&roles).expect("meta DDL") {
                admin.execute(statement.sql()).await.expect("DDL");
            }
            for sql in [
                "CREATE SCHEMA stair_fn".to_owned(),
                format!("GRANT CONNECT ON DATABASE {database} TO {writer}, {api}"),
                format!("GRANT USAGE ON SCHEMA public, stair_meta, stair_fn TO {api}"),
                format!("GRANT USAGE ON SCHEMA stair_meta TO {writer}"),
                format!("GRANT SELECT, INSERT, UPDATE ON stair_meta.table_api_request TO {api}"),
                "CREATE TABLE public.effect (n bigint)".to_owned(),
                format!("GRANT SELECT, INSERT ON public.effect TO {api}"),
            ] {
                admin.execute(&sql).await.expect(&sql);
            }
            for statement in render_function_schema(&api) {
                admin.execute(statement.sql()).await.expect("DDL");
            }
            let insert = "INSERT INTO public.effect VALUES (n)";
            for (name, body) in [
                ("record", insert.to_owned()),
                ("slow", format!("SELECT pg_sleep(2); {insert}")),
                (
                    "slow_boom",
                    format!("SELECT pg_sleep(2); {insert}; SELECT 1 / 0"),
                ),
            ] {
                let spec = FunctionDdlSpec {
                    name: ObjectName::new(name),
                    params: vec![ParamDdl {
                        name: ColumnName::new("n"),
                        ty: LogicalType::BigInt,
                        default: DefaultDdl::Absent,
                    }],
                    returns: ReturnsDdl::Void,
                    volatility: Volatility::Volatile,
                    body,
                    table_api_role: api.clone(),
                };
                for statement in render_function_ddl(&spec) {
                    admin.execute(statement.sql()).await.expect("DDL");
                }
            }
            let stored = Arc::new(Stored::default());
            let (run_log, flusher) = RunLog::new(Arc::clone(&stored) as Arc<dyn LogSink>);
            let (usage, queued) = Usage::channel();
            Self {
                url,
                admin,
                org,
                database,
                writer,
                api,
                endpoint,
                fake: FakeControl::default(),
                usage,
                _queued: queued,
                stored,
                run_log,
                flusher,
            }
        }

        fn named(role: &str) -> OrgLogin {
            OrgLogin {
                user: role.to_owned(),
                secret: format!("pg-{role}"),
            }
        }

        async fn login(&self, role: &str) -> Login {
            Login::new(
                &Self::named(role),
                &self.database,
                PgSchema::new(WRITER_SCHEMA).expect("schema"),
                self.endpoint.clone(),
                self.fake.client().await,
                SecretSource::from_env(),
            )
            .expect("login")
        }

        /// The session of one loop of a task that claims the org now.
        async fn org_db(&self, document: &str) -> OrgDb {
            let writer = self.login(&self.writer).await;
            let claim = TaskClaim::take(&writer).await.expect("claim");
            OrgDb::new(writer, Arc::new(claim), document.into())
        }

        /// A lane driven by hand, and the queue of ends it stores.
        async fn lane(&self) -> FunctionLane {
            let orgs = OrgDatabases::new(self.login(&self.api).await, AuthMode::Enforce)
                .with_gate(Authz::open().gate);
            FunctionLane {
                db: self.org_db(DOCUMENT).await,
                orgs: Arc::new(orgs),
                org: OrgId::new(self.org.as_str()),
                mode: AuthMode::Enforce,
                controller: None,
                usage: Some(self.usage.clone()),
                run_log: Some(self.run_log.clone()),
            }
        }

        /// The product task, started and running until the returned token is canceled.
        async fn task(
            &self,
            mode: AuthMode,
            work: Vec<BatchWork>,
        ) -> (CancellationToken, JoinHandle<Result<(), TaskError>>) {
            let log_sink = idle_registry();
            let factory = BatchFactory {
                rights: FunctionRights {
                    gate: Authz::open().gate,
                    mode,
                },
                secrets: SecretSource::from_env(),
                credentials: self.fake.client().await,
                endpoint: self.endpoint.clone(),
                controller: Some(self.fake.controller().await),
                usage: Some(self.usage.clone()),
                run_log: Some((self.run_log.clone(), Arc::clone(&log_sink))),
            };
            let input = BatchInput {
                document: DOCUMENT.to_owned(),
                work,
                sources: Default::default(),
                synced: Default::default(),
                writer: Self::named(&self.writer),
                table_api: Self::named(&self.api),
                lake_writer_secret: None,
            };
            let config = BatchConfig::new(
                stair_bridge::OrgId::new(self.org.as_str()),
                serde_json::to_string(&input).expect("input"),
                Duration::from_secs(5),
            );
            let inst = InstanceDesc {
                task_id: TaskId::from_packed(1),
                instance_idx: 0,
                org: TaskOrg::new(self.org.as_str()),
                config_blob: serde_json::to_vec(&config).expect("config").into(),
            };
            let mut task = factory
                .build(&Bytes::from_static(br#""Batch""#), &inst)
                .expect("build")
                .task;
            let cancel = CancellationToken::new();
            let ctx = TaskContext {
                task_id: inst.task_id,
                scope_id: ScopeId::new(1),
                instance_idx: 0,
                org: inst.org,
                partitions: Vec::new(),
                cancel: cancel.clone(),
                events: mpsc::unbounded_channel().0,
                telemetry: mpsc::channel(1).0,
            };
            task.start(&ctx).await.expect("start");
            // The sinks of this org write their log entries with the task's writer login.
            assert_eq!(log_sink.registered(&self.org), Some(self.writer.clone()));
            let running = tokio::spawn(async move { task.run(&ctx).await });
            (cancel, running)
        }

        async fn count(&mut self, from_where: &str) -> i64 {
            let sql = format!("SELECT count(*) FROM {from_where}");
            self.admin.query_i64(&sql).await.expect(&sql)
        }

        async fn wait_for(&mut self, from_where: &str, rows: i64) {
            let deadline = Instant::now() + Duration::from_secs(20);
            while self.count(from_where).await != rows {
                assert!(Instant::now() < deadline, "not {rows} rows of {from_where}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        /// A pending function run, as `run_later` or a clock leaves it.
        async fn pending(&mut self, function: &str, n: i64) {
            let run = NewRun {
                kind: RunKind::Function,
                name: function.to_owned(),
                args: Some(serde_json::json!({ "n": n })),
                cause: RunCause::Function("caller".to_owned()),
                due_at: now_us(),
            };
            self.admin.begin().await.expect("begin");
            assert!(
                schedule::start_run(&mut self.admin, &run)
                    .await
                    .expect("run")
            );
            self.admin.commit().await.expect("commit");
        }

        async fn put_slot(&mut self, slot: Slot) {
            self.admin.begin().await.expect("begin");
            schedule::put_slot(&mut self.admin, &slot)
                .await
                .expect("slot");
            self.admin.commit().await.expect("commit");
        }

        /// The document row, and one schedule's slot whose last slot is `behind` slots of one
        /// minute ago.
        async fn reconciled(&mut self, work: &BatchWork, document: &str, behind: i64) {
            let BatchWork::Schedule(declared) = work else {
                panic!("a schedule");
            };
            let newest = now_us().div_euclid(MINUTE) * MINUTE;
            let slot = |key, declaration, last_slot| Slot {
                key,
                declaration,
                last_slot,
                skipped: 0,
                positions: Default::default(),
                waiting_for: None,
            };
            self.put_slot(slot(SlotKey::Document, document.to_owned(), None))
                .await;
            self.put_slot(slot(
                SlotKey::Schedule(declared.name.clone()),
                serde_json::to_string(work).expect("declaration"),
                Some(newest - behind * MINUTE),
            ))
            .await;
        }

        /// Every log entry, as `(name, outcome)`.
        async fn logged(&mut self) -> Vec<(String, Outcome)> {
            let (run_log, flusher) = RunLog::new(Arc::clone(&self.stored) as Arc<dyn LogSink>);
            let flusher = std::mem::replace(&mut self.flusher, flusher);
            self.run_log = run_log;
            flusher.run(std::future::ready(())).await;
            let entries = self.stored.0.lock().expect("entries");
            entries
                .iter()
                .map(|stamped| {
                    (
                        stamped.entry.name.as_str().to_owned(),
                        stamped.entry.outcome,
                    )
                })
                .collect()
        }

        /// How many billed requests were counted.
        async fn billed(&self) -> u64 {
            self.usage
                .counted()
                .await
                .iter()
                .map(|event| event.value)
                .sum()
        }

        async fn finish(self) {
            let Self {
                url,
                admin,
                database,
                writer,
                api,
                ..
            } = self;
            admin.close().await;
            let mut server = PgConfig::from_url(&url)
                .expect("url")
                .connect()
                .await
                .expect("server");
            for sql in [
                format!("DROP DATABASE {database} WITH (FORCE)"),
                format!("DROP ROLE {writer}"),
                format!("DROP ROLE {api}"),
            ] {
                server.execute(&sql).await.expect(&sql);
            }
            server.close().await;
        }
    }

    fn every_minute(n: i64) -> BatchWork {
        BatchWork::Schedule(Schedule {
            name: "nightly".to_owned(),
            every: Every {
                every: "1m".to_owned(),
                offset: None,
            },
            call: FunctionCall {
                function: "record".to_owned(),
                args: [("n".to_owned(), n.into())].into(),
            },
        })
    }

    fn trigger() -> Trigger {
        Trigger {
            key: SlotKey::Schedule("nightly".to_owned()),
            when: When::Every(stair_batch::Cadence::parse("1m", None).expect("grid")),
        }
    }

    async fn stop(cancel: CancellationToken, running: JoinHandle<Result<(), TaskError>>) {
        cancel.cancel();
        running.await.expect("join").expect("the task ends cleanly");
    }

    #[test]
    fn function_lane_the_principal_is_the_key_and_nothing_else() {
        let key = |key_id: &str| pb::RuntimeKey {
            principal: "service:app".to_owned(),
            key_id: key_id.to_owned(),
        };
        let id = "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f";

        assert_eq!(principal_of(None), Some(None), "no runtime key");
        assert_eq!(principal_of(Some(key("not-an-id"))), None, "no answer");
        let principal = principal_of(Some(key(id))).flatten().expect("principal");
        assert_eq!(
            principal,
            Principal {
                principal: "service:app".to_owned(),
                via: None,
                key: KeyId::parse(id),
                superadmin: false,
                token_role: None,
            }
        );
    }

    #[test]
    fn function_lane_logs_a_code_and_never_the_detail() {
        let failed = |code, detail: Option<&str>| {
            outcome_of(&AttemptEnd::Failed(RunError {
                code,
                detail: detail.map(str::to_owned),
            }))
        };
        assert_eq!(
            failed(RunErrorCode::Database, Some("23505")),
            Some(Outcome::Failed(ErrorCode::Constraint))
        );
        assert_eq!(
            failed(RunErrorCode::FunctionFailed, Some("out of stock")),
            Some(Outcome::Failed(ErrorCode::Internal))
        );
        assert_eq!(
            outcome_of(&AttemptEnd::Refused),
            Some(Outcome::Failed(ErrorCode::Permission))
        );
        assert_eq!(outcome_of(&AttemptEnd::Success), None);
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn function_lane_claims_a_run_later_row_with_no_work() {
        let mut fx = Fixture::new("later").await;
        fx.admin
            .execute(
                "SELECT stair_util.run_later('record', jsonb_build_object('n', 7), now(), 'place')",
            )
            .await
            .expect("run_later");

        let (cancel, running) = fx.task(AuthMode::Off, Vec::new()).await;
        fx.wait_for("stair_meta.run WHERE status = 'success'", 1)
            .await;
        stop(cancel, running).await;

        assert_eq!(fx.count("public.effect WHERE n = 7").await, 1);
        assert_eq!(fx.billed().await, 1);
        assert_eq!(fx.logged().await, [("record".to_owned(), Outcome::Ok)]);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn function_lane_claims_nothing_without_a_controller_answer() {
        let mut fx = Fixture::new("silent").await;
        fx.pending("record", 1).await;

        // The fake controller answers `GetRuntimeKey` with `Unimplemented`.
        let (cancel, running) = fx.task(AuthMode::Enforce, Vec::new()).await;
        tokio::time::sleep(POLL * 3).await;
        stop(cancel, running).await;

        let untouched = "stair_meta.run WHERE status = 'pending' AND attempts = 0";
        assert_eq!(fx.count(untouched).await, 1);
        assert_eq!(fx.count("public.effect").await, 0);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn function_lane_refuses_with_no_runtime_key_and_calls_nothing() {
        let mut fx = Fixture::new("refused").await;
        let mut lane = fx.lane().await;
        let (mut calls, mut unstored) = (JoinSet::new(), VecDeque::new());

        // No runtime key: no call is spawned.
        fx.pending("record", 1).await;
        lane.claim_as(None, &mut calls, &mut unstored)
            .await
            .expect("claim");
        assert!(calls.is_empty());
        lane.store(&mut unstored).await.expect("store");

        // A runtime key under the open gate, which knows no keys: the call is refused too.
        let key = principal_of(Some(pb::RuntimeKey {
            principal: "service:app".to_owned(),
            key_id: "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f".to_owned(),
        }))
        .flatten();
        fx.pending("record", 2).await;
        lane.claim_as(key.as_ref(), &mut calls, &mut unstored)
            .await
            .expect("claim");
        let joined = calls.join_next().await.expect("a call");
        lane.finished(joined, &mut unstored);
        lane.store(&mut unstored).await.expect("store");

        let refused = "stair_meta.run WHERE status = 'refused' AND attempts = 1";
        assert_eq!(fx.count(refused).await, 2);
        assert_eq!(fx.count("public.effect").await, 0);
        assert_eq!(fx.billed().await, 0);
        let denied = ("record".to_owned(), Outcome::Failed(ErrorCode::Permission));
        assert_eq!(fx.logged().await, [denied.clone(), denied]);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn function_lane_two_tasks_and_one_slot_make_one_run() {
        let mut fx = Fixture::new("handoff").await;
        let work = every_minute(1);
        // One slot between the stored one and the newest was missed.
        fx.reconciled(&work, DOCUMENT, 2).await;
        let mut old = fx.org_db(DOCUMENT).await;
        let writer = fx.login(&fx.writer).await;
        let claim = Arc::new(TaskClaim::take(&writer).await.expect("claim"));
        let mut new = OrgDb::new(writer.clone(), Arc::clone(&claim), DOCUMENT.into());
        let mut also_new = OrgDb::new(writer, claim, DOCUMENT.into());
        let (slot, now) = (trigger(), now_us());

        let replaced = fire(&mut old, &slot, now).await;
        let (first, second) =
            tokio::join!(fire(&mut new, &slot, now), fire(&mut also_new, &slot, now));

        assert!(matches!(replaced, Err(DbStop::Replaced)), "{replaced:?}");
        first.expect("fired");
        second.expect("fired");
        assert_eq!(fx.count("stair_meta.run").await, 1);
        let moved = "stair_meta.schedule_slot WHERE kind = 'schedule' AND skipped = 1";
        assert_eq!(fx.count(moved).await, 1);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn function_lane_clock_of_an_old_document_adds_nothing() {
        let mut fx = Fixture::new("moved").await;
        fx.reconciled(&every_minute(1), "doc-2", 2).await;

        let mut db = fx.org_db(DOCUMENT).await;
        let fired = fire(&mut db, &trigger(), now_us()).await;
        assert!(matches!(fired, Err(DbStop::DocumentMoved)), "{fired:?}");

        // The loop does not end on it, or the controller would start the task again.
        let cancel = CancellationToken::new();
        let sources = Arc::new(LakeSources::new(
            fx.org.clone(),
            Default::default(),
            SecretSource::from_env(),
            None::<Controller>,
        ));
        let clock = tokio::spawn(run_triggers(db, sources, vec![trigger()], cancel.clone()));
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!clock.is_finished());
        stop(cancel, clock).await;

        assert_eq!(fx.count("stair_meta.run").await, 0);
        assert_eq!(
            fx.count("stair_meta.schedule_slot WHERE skipped > 0").await,
            0
        );
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn function_lane_calls_the_newest_missed_slot_once() {
        let mut fx = Fixture::new("clock").await;
        let work = every_minute(9);
        fx.reconciled(&work, DOCUMENT, 3).await;

        let (cancel, running) = fx.task(AuthMode::Off, vec![work]).await;
        let succeeded = "stair_meta.run WHERE status = 'success' AND cause = 'schedule' \
                         AND caused_by = 'nightly'";
        fx.wait_for(succeeded, 1).await;
        stop(cancel, running).await;

        assert_eq!(fx.count("public.effect WHERE n = 9").await, 1);
        let counted = "stair_meta.schedule_slot WHERE kind = 'schedule' AND skipped >= 2";
        assert_eq!(fx.count(counted).await, 1);
        fx.finish().await;
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn function_lane_runs_four_at_once_and_a_failure_stops_no_other() {
        let mut fx = Fixture::new("four").await;
        fx.pending("slow_boom", 0).await;
        for n in 1..=4 {
            fx.pending("slow", n).await;
        }

        let (cancel, running) = fx.task(AuthMode::Off, Vec::new()).await;
        let in_flight = "stair_meta.run WHERE finished_at IS NULL AND attempts > 0";
        let mut most = 0;
        let deadline = Instant::now() + Duration::from_secs(20);
        while fx
            .count("stair_meta.run WHERE finished_at IS NOT NULL")
            .await
            < 5
        {
            most = most.max(fx.count(in_flight).await);
            assert!(Instant::now() < deadline, "five runs did not end");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        stop(cancel, running).await;

        assert_eq!(most, 4, "claimed and not ended");
        assert_eq!(fx.count("stair_meta.run WHERE status = 'success'").await, 4);
        let failed = "stair_meta.run WHERE status = 'failed' AND error_detail = '22012'";
        assert_eq!(fx.count(failed).await, 1);
        assert_eq!(fx.count("public.effect").await, 4);
        assert_eq!(fx.billed().await, 4);
        fx.finish().await;
    }
}
