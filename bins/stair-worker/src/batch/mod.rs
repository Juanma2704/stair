// SPDX-License-Identifier: Apache-2.0
//! Batch task kind (P12.46 SA9): the org's clocks, change checks, function lane and refresh
//! lane, over the rows of `stair_meta.run`.

mod arrow;
mod functions;
pub(crate) mod lake;
mod org_db;
mod refresh;
pub(crate) mod sources;
mod sync;
mod triggers;
pub(crate) mod view;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::TryFutureExt;
use serde::Deserialize;
use stair_batch::{BatchRuntime, Cadence};
use stair_bridge::schedule::SlotKey;
use stair_bridge::{BatchConfig, LakeTableRef, PgSchema, SecretName, SecretSource};
use stair_control::CredentialClient;
use stair_org::{
    BatchInput, BatchWork, Every, OrgLogin, Refresh, SourceTable, SyncTarget, SyncedTable,
};
use stair_table::{OrgDatabases, OrgId};
use tokio::sync::Mutex;

use self::functions::{FunctionLane, run_function_lane};
use self::org_db::{Login, OrgDb, TaskClaim};
use self::refresh::{PipelineWork, RefreshLane, Refreshed, run_refresh_lane};
use self::sources::{LakeSources, Sources};
use self::sync::FedTable;
use self::triggers::{Trigger, When, run_triggers};
use self::view::{ViewWriter, run_view_upkeep};
use crate::FunctionRights;
use crate::membership::Controller;
use crate::run_log::WorkerRunLog;
use crate::serve::catalog::namespace_of;
use crate::sink::lake::OrgDbEndpoint;
use crate::task::{
    BuiltTask, CompletionPolicy, InstanceDesc, SpecBytes, SpecError, StopReason, StopReport, Task,
    TaskContext, TaskError, TaskFactory,
};
use crate::usage::Usage;

/// Batch `stop()` join grace (D10).
const BATCH_CANCEL_GRACE: Duration = Duration::from_secs(60);

/// The memory pool of a task's view queries, unless `STAIR_BATCH_MEM_BYTES` sets another.
const DEFAULT_BATCH_MEM_BYTES: usize = 512 * 1024 * 1024;

/// The writer role's schema, as the controller provisions it.
const WRITER_SCHEMA: &str = "stair_lake";

/// What every Batch task of this process is built from.
pub(crate) struct BatchFactory {
    pub(crate) rights: FunctionRights,
    pub(crate) secrets: SecretSource,
    pub(crate) credentials: CredentialClient,
    pub(crate) endpoint: OrgDbEndpoint,
    pub(crate) controller: Option<Controller>,
    pub(crate) usage: Option<Usage>,
    pub(crate) run_log: Option<WorkerRunLog>,
}

/// The stored spec: `TaskSpec::Batch` names no stream (D-BS17).
#[derive(Deserialize)]
enum BatchSpecWire {
    Batch,
}

impl TaskFactory for BatchFactory {
    fn build(&self, spec: &SpecBytes, inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        serde_json::from_slice::<BatchSpecWire>(spec)
            .map_err(|e| SpecError::new(format!("malformed spec blob: {e}")))?;
        let config: BatchConfig = serde_json::from_slice(&inst.config_blob)
            .map_err(|e| SpecError::new(format!("malformed config blob: {e}")))?;
        let input: BatchInput = serde_json::from_str(&config.batch_config)
            .map_err(|e| SpecError::new(format!("malformed batch input: {e}")))?;
        let org = config.org.as_str();
        // The org database is named as its Lakekeeper namespace is.
        let database = namespace_of(org);
        let schema = PgSchema::new(WRITER_SCHEMA)
            .map_err(|_| SpecError::new("the writer schema is not an identifier"))?;
        let login = |named: &OrgLogin| {
            Login::new(
                named,
                &database,
                schema.clone(),
                self.endpoint.clone(),
                self.credentials.clone(),
                self.secrets.clone(),
            )
            .map_err(|e| SpecError::new(format!("org database login: {e}")))
        };
        let lake_writer = input
            .lake_writer_secret
            .as_deref()
            .map(SecretName::parse)
            .transpose()
            .map_err(|e| SpecError::new(format!("lake writer secret: {e}")))?;
        let Loops {
            clocks,
            checks,
            pipelines,
        } = loops(&input.work, &input.synced)?;
        let task = BatchTask {
            writer: login(&input.writer)?,
            table_api: login(&input.table_api)?,
            clocks,
            checks,
            pipelines,
            view_tables: view_tables(&input.sources),
            lake_writer,
            secrets: self.secrets.clone(),
            sources: Arc::new(LakeSources::new(
                org.to_owned(),
                input.sources,
                self.secrets.clone(),
                self.controller.clone(),
            )),
            document: input.document.into(),
            org: org.to_owned(),
            rights: self.rights.clone(),
            controller: self.controller.clone(),
            usage: self.usage.clone(),
            run_log: self.run_log.clone(),
            claim: None,
        };
        Ok(BuiltTask {
            cancel_grace: BATCH_CANCEL_GRACE,
            completion: CompletionPolicy::RunsUntilCancelled,
            task: Box::new(task),
        })
    }
}

/// What the loops of one task work on (PD7).
struct Loops {
    /// Every schedule, and every pipeline with `every`.
    clocks: Vec<Trigger>,
    /// Every pipeline with `on_change`.
    checks: Vec<Trigger>,
    pipelines: Vec<PipelineWork>,
}

fn loops(work: &[BatchWork], targets: &BTreeMap<String, SyncTarget>) -> Result<Loops, SpecError> {
    let mut loops = Loops {
        clocks: Vec::new(),
        checks: Vec::new(),
        pipelines: Vec::new(),
    };
    for item in work {
        match item {
            BatchWork::Schedule(schedule) => loops.clocks.push(Trigger {
                key: SlotKey::Schedule(schedule.name.clone()),
                when: every("schedule", &schedule.name, &schedule.every)?,
            }),
            BatchWork::Pipeline {
                name,
                refresh,
                views,
                synced,
            } => {
                let key = SlotKey::Pipeline(name.clone());
                let watches = match refresh {
                    Refresh::Every(grid) => {
                        let when = every("pipeline", name, grid)?;
                        loops.clocks.push(Trigger { key, when });
                        Vec::new()
                    }
                    Refresh::OnChange { on_change } => {
                        let when = When::OnChange(on_change.clone());
                        loops.checks.push(Trigger { key, when });
                        on_change.clone()
                    }
                };
                loops.pipelines.push(PipelineWork {
                    name: name.clone(),
                    watches,
                    views: views.clone(),
                    fed: fed_tables(synced, targets)?,
                });
            }
        }
    }
    Ok(loops)
}

/// The synced tables of one pipeline, each with where the worker writes it.
fn fed_tables(
    synced: &[SyncedTable],
    targets: &BTreeMap<String, SyncTarget>,
) -> Result<Vec<FedTable>, SpecError> {
    synced
        .iter()
        .map(|synced| {
            let refused = |why| SpecError::new(format!("synced table `{}`: {why}", synced.table));
            let target = targets
                .get(&synced.table)
                .ok_or_else(|| refused("the input does not say where it is"))?;
            FedTable::new(synced, target).map_err(refused)
        })
        .collect()
}

fn every(what: &str, name: &str, grid: &Every) -> Result<When, SpecError> {
    Cadence::parse(&grid.every, grid.offset.as_deref())
        .map(When::Every)
        .map_err(|e| SpecError::new(format!("{what} `{name}`: {e}")))
}

/// The table of each view, as the controller names it.
fn view_tables(sources: &BTreeMap<String, SourceTable>) -> BTreeMap<String, LakeTableRef> {
    sources
        .iter()
        .filter_map(|(label, source)| match source {
            SourceTable::View { table } => Some((
                label.clone(),
                LakeTableRef {
                    namespace: table.namespace.clone(),
                    table: table.table.clone(),
                },
            )),
            SourceTable::Analytical { .. } | SourceTable::Operational { .. } => None,
        })
        .collect()
}

fn batch_mem_bytes() -> usize {
    std::env::var("STAIR_BATCH_MEM_BYTES")
        .ok()
        .and_then(|raw| raw.parse().ok())
        .filter(|&bytes| bytes > 0)
        .unwrap_or(DEFAULT_BATCH_MEM_BYTES)
}

/// Now, in Unix microseconds, as the run and slot rows hold time.
fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
        })
}

struct BatchTask {
    org: String,
    document: Arc<str>,
    writer: Login,
    table_api: Login,
    clocks: Vec<Trigger>,
    checks: Vec<Trigger>,
    pipelines: Vec<PipelineWork>,
    view_tables: BTreeMap<String, LakeTableRef>,
    lake_writer: Option<SecretName>,
    secrets: SecretSource,
    /// The tables that a change check watches and a refresh reads. Connected on first use.
    sources: Arc<LakeSources>,
    rights: FunctionRights,
    controller: Option<Controller>,
    usage: Option<Usage>,
    run_log: Option<WorkerRunLog>,
    claim: Option<Arc<TaskClaim>>,
}

#[async_trait]
impl Task for BatchTask {
    async fn start(&mut self, _ctx: &TaskContext) -> Result<(), TaskError> {
        // The process's execution log entries of this org are written with the writer login.
        if let Some((_, log_sink)) = &self.run_log {
            log_sink.register(&self.org, self.writer.role());
        }
        self.claim = Some(Arc::new(TaskClaim::take(&self.writer).await?));
        Ok(())
    }

    async fn run(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        let claim = self
            .claim
            .clone()
            .ok_or_else(|| TaskError::new("batch not started"))?;
        // Each loop has its own session, so one that waits for a lock stops no other (PD8).
        let db = || {
            OrgDb::new(
                self.writer.clone(),
                Arc::clone(&claim),
                Arc::clone(&self.document),
            )
        };
        let orgs = OrgDatabases::new(self.table_api.clone(), self.rights.mode)
            .with_gate(Arc::clone(&self.rights.gate));
        let lane = FunctionLane {
            db: db(),
            orgs: Arc::new(orgs),
            org: OrgId::new(self.org.as_str()),
            mode: self.rights.mode,
            controller: self.controller.clone(),
            usage: self.usage.clone(),
            run_log: self.run_log.as_ref().map(|(run_log, _)| run_log.clone()),
        };
        let clocks = std::mem::take(&mut self.clocks);
        let checks = std::mem::take(&mut self.checks);
        let pipelines = std::mem::take(&mut self.pipelines);
        let sources: Arc<dyn Sources> = Arc::clone(&self.sources) as Arc<dyn Sources>;
        // The error of any loop stops all of them, and so ends the task.
        let stop = ctx.cancel.child_token();
        // Only the function lane always starts: a `run_later` row can wait with no work.
        let triggered = async |triggers: Vec<Trigger>| {
            if triggers.is_empty() {
                return Ok(());
            }
            run_triggers(db(), Arc::clone(&sources), triggers, stop.clone())
                .await
                .inspect_err(|_| stop.cancel())
        };
        let functions = run_function_lane(lane, stop.clone()).inspect_err(|_| stop.cancel());
        let refreshes = async {
            if pipelines.is_empty() {
                return Ok(());
            }
            let writer = Arc::new(ViewWriter::new(
                self.lake_writer.clone(),
                self.secrets.clone(),
                std::mem::take(&mut self.view_tables),
            ));
            let org = self.org.clone();
            let usage = self.usage.clone();
            let lane = RefreshLane {
                db: Arc::new(Mutex::new(db())),
                org: self.org.clone(),
                pipelines,
                sources: Arc::clone(&sources),
                writer: Arc::clone(&writer),
                runtime: Arc::new(BatchRuntime::new(batch_mem_bytes())),
                run_log: self.run_log.as_ref().map(|(run_log, _)| run_log.clone()),
                billed: Box::new(move |refreshed: Refreshed| {
                    if let Some(usage) = &usage {
                        usage.view_refreshed(&org, refreshed.event_id, refreshed.took);
                    }
                }),
            };
            let meter = self
                .usage
                .clone()
                .map(|usage| (usage, stair_usage::OrgId::new(self.org.as_str())));
            // The upkeep of the view tables runs beside the lane, until the same stop.
            let lane = run_refresh_lane(lane, stop.clone()).inspect_err(|_| stop.cancel());
            let (ended, ()) = tokio::join!(lane, run_view_upkeep(writer, meter, stop.clone()));
            ended
        };
        ctx.serving().notify();
        let (clocked, checked, functions, refreshes) =
            tokio::join!(triggered(clocks), triggered(checks), functions, refreshes);
        clocked.and(checked).and(functions).and(refreshes)
    }

    async fn stop(&mut self, _reason: StopReason) -> Result<StopReport, TaskError> {
        Ok(StopReport::default())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use stair_bridge::SslMode;
    use stair_control::ids::TaskId;
    use stair_table::{AuthMode, Authz};

    use super::*;
    use crate::task::OrgId;

    /// The `config_blob` text the controller writes for one schedule (`lower::batch_spec`).
    const INPUT: &str = r#"{"document":"5f2c","work":[{"kind":"schedule","name":"nightly","every":"24h","offset":"3h","call":{"function":"close_stale","args":{"days":30}}}],"sources":{},"writer":{"user":"stair_acme_writer","secret":"pg-stair_acme_writer"},"table_api":{"user":"stair_acme_table_api","secret":"pg-stair_acme_table_api"},"lake_writer_secret":null}"#;

    /// One pipeline on a clock and one on a change, as the controller writes them.
    const PIPED: &str = r#"{"document":"9a","work":[{"kind":"pipeline","name":"hourly","refresh":{"every":"1h"},"views":[{"name":"per_day","columns":[{"name":"n","type":"bigint","nullable":true}],"query":"select n from clicks"}]},{"kind":"pipeline","name":"live","refresh":{"on_change":["clicks"]},"views":[{"name":"people","columns":[{"name":"n","type":"bigint","nullable":true}],"query":"select n from clicks"}]}],"sources":{"clicks":{"Analytical":{"table":{"namespace":"stair_acme","table":"t_1"},"columns":[[1,"n"]]}},"per_day":{"View":{"table":{"namespace":"stair_acme","table":"v_per_day"}}},"people":{"View":{"table":{"namespace":"stair_acme","table":"v_people"}}}},"writer":{"user":"stair_acme_writer","secret":"pg-stair_acme_writer"},"table_api":{"user":"stair_acme_table_api","secret":"pg-stair_acme_table_api"},"lake_writer_secret":"lake-writer-acme"}"#;

    fn factory() -> BatchFactory {
        BatchFactory {
            rights: FunctionRights {
                gate: Authz::open().gate,
                mode: AuthMode::Enforce,
            },
            secrets: SecretSource::from_env(),
            credentials: crate::control_fake::idle_client(),
            endpoint: OrgDbEndpoint {
                host: "db.example".to_owned(),
                port: 5432,
                ssl_mode: SslMode::default(),
            },
            controller: None,
            usage: None,
            run_log: None,
        }
    }

    fn inst(config_blob: Bytes) -> InstanceDesc {
        InstanceDesc {
            task_id: TaskId::from_packed(1),
            instance_idx: 0,
            org: OrgId::new("acme"),
            config_blob,
        }
    }

    fn config_blob(input: &str) -> Bytes {
        let config = BatchConfig::new(
            stair_bridge::OrgId::new("acme"),
            input.to_owned(),
            Duration::from_secs(5),
        );
        serde_json::to_vec(&config).expect("encode").into()
    }

    fn refusal(spec: &'static str, blob: Bytes) -> String {
        match factory().build(&Bytes::from_static(spec.as_bytes()), &inst(blob)) {
            Ok(_) => panic!("built"),
            Err(error) => error.to_string(),
        }
    }

    #[tokio::test]
    async fn function_lane_decodes_the_batch_input_the_controller_writes() {
        let built = factory()
            .build(
                &Bytes::from_static(br#""Batch""#),
                &inst(config_blob(INPUT)),
            )
            .expect("build");
        assert_eq!(built.cancel_grace, BATCH_CANCEL_GRACE);
        assert!(matches!(
            built.completion,
            CompletionPolicy::RunsUntilCancelled
        ));
        let input: BatchInput = serde_json::from_str(INPUT).expect("input");
        assert_eq!(serde_json::to_string(&input).expect("encode"), INPUT);
    }

    #[test]
    fn batch_input_with_functions_only_starts_no_change_check_and_no_refresh() {
        let input: BatchInput = serde_json::from_str(INPUT).expect("input");

        let loops = loops(&input.work, &input.synced).expect("loops");

        assert_eq!(loops.clocks.len(), 1);
        assert!(loops.checks.is_empty());
        assert!(loops.pipelines.is_empty());
        assert!(view_tables(&input.sources).is_empty());
    }

    #[test]
    fn batch_input_puts_each_pipeline_on_the_loop_of_its_trigger() {
        let input: BatchInput = serde_json::from_str(PIPED).expect("input");

        let loops = loops(&input.work, &input.synced).expect("loops");

        let keys =
            |triggers: &[Trigger]| triggers.iter().map(|t| t.key.clone()).collect::<Vec<_>>();
        assert_eq!(
            keys(&loops.clocks),
            [SlotKey::Pipeline("hourly".to_owned())]
        );
        assert_eq!(keys(&loops.checks), [SlotKey::Pipeline("live".to_owned())]);
        let watched: Vec<_> = loops
            .pipelines
            .iter()
            .map(|p| (p.name.as_str(), p.watches.len(), p.views.len()))
            .collect();
        assert_eq!(watched, [("hourly", 0, 1), ("live", 1, 1)]);
        let tables = view_tables(&input.sources);
        assert_eq!(tables.keys().collect::<Vec<_>>(), ["people", "per_day"]);
        assert_eq!(tables["per_day"].table, "v_per_day");
    }

    #[tokio::test]
    async fn function_lane_refuses_a_spec_or_input_it_does_not_know() {
        let unit = r#""Batch""#;
        for (spec, blob, needle) in [
            (unit, Bytes::from_static(b"{"), "malformed config blob"),
            (unit, config_blob("{}"), "malformed batch input"),
            (
                unit,
                config_blob(&INPUT.replace("\"sources\"", "\"extra\":1,\"sources\"")),
                "malformed batch input",
            ),
            (
                unit,
                config_blob(&INPUT.replace("24h", "1s")),
                "schedule `nightly`",
            ),
            (
                unit,
                config_blob(&INPUT.replace("pg-stair_acme_writer", "../x")),
                "org database login",
            ),
            (
                r#"{"Batch":{"topic":"t"}}"#,
                config_blob(INPUT),
                "malformed spec blob",
            ),
        ] {
            let refused = refusal(spec, blob);
            assert!(refused.contains(needle), "{needle}: {refused}");
        }
    }
}
