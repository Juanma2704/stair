// SPDX-License-Identifier: Apache-2.0
//! Sink task kind: read the org's output stream and write each serving destination.

pub(crate) mod config;
pub(crate) mod lake;
pub(crate) mod parse;
pub(crate) mod parse_task;
#[cfg(test)]
pub(crate) mod probe;
pub(crate) mod serving;
pub(crate) mod writers;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use stair_bridge::{
    EgressPolicy, LoopCadence, LoopColdStart, OrgSecrets, PgConfig, PgSchema, PgWriter, Secret,
    SecretError, SecretRef, SecretSource, SinkConfig, SslMode, cadence_fits,
};
use stair_consumer::{ColdStart, LoopConfig};
use stair_control::{CredentialClient, FetchError};
use stair_log::{LogRead, Partition, StreamId};
use stair_runlog::RunLog;

use crate::config::DEFAULT_RESET_GRACE;
use crate::task::{
    BuiltTask, CompletionPolicy, InstanceDesc, RetryHint, SpecBytes, SpecError, StopReason,
    StopReport, Task, TaskContext, TaskError, TaskFactory,
};

use self::config::OrgSinkConfig;
use self::serving::{ServingPump, drain_pumps, run_joined, start_live_pumps};
use self::writers::serving_writer;

/// Sink `stop()` join grace (T10). Derived from a bounded `commit_every = 2_000`
/// flush; independently matches Python's `revoke_flush_timeout`.
pub(crate) const SINK_CANCEL_GRACE: Duration = Duration::from_secs(60);

const _: () = assert!(
    stair_bridge::SINK_FLUSH_BUDGET_CEILING.as_secs() == DEFAULT_RESET_GRACE.as_secs(),
    "SINK_FLUSH_BUDGET_CEILING must stay tied to DEFAULT_RESET_GRACE"
);

/// Builds a Sink task. Decode and secret resolution are apply-time; destinations
/// stay lazy (W11). The log is the process's handle: the task names no backend.
pub(crate) struct SinkFactory<R> {
    log: Arc<R>,
    secrets: SecretSource,
    /// Checked before every serving connection (P13.7 ticket 12c). Strict until start sets the
    /// deployment's policy, so no factory is ever unguarded.
    policy: Arc<EgressPolicy>,
    /// Where flushes are recorded; `None` records nothing.
    run_log: Option<RunLog>,
}

impl<R: LogRead> SinkFactory<R> {
    pub(crate) fn new(log: Arc<R>, secrets: SecretSource) -> Self {
        Self {
            log,
            secrets,
            policy: Arc::new(EgressPolicy::strict()),
            run_log: None,
        }
    }

    /// Where the built tasks record their flushes. No login is registered: a sink's config
    /// carries none.
    pub(crate) fn with_run_log(mut self, run_log: Option<RunLog>) -> Self {
        self.run_log = run_log;
        self
    }

    pub(crate) fn with_egress_policy(mut self, policy: Arc<EgressPolicy>) -> Self {
        self.policy = policy;
        self
    }

    fn decode(&self, spec: &SpecBytes, inst: &InstanceDesc) -> Result<PreparedSink, SpecError> {
        let stream = decode_sink_stream(spec)?;
        let config: SinkConfig = serde_json::from_slice(&inst.config_blob)
            .map_err(|e| SpecError::new(format!("malformed config blob: {e}")))?;
        if config.sink_config.trim().is_empty() {
            return Err(SpecError::new("sink_config is blank"));
        }
        if config.consumer.commit_every == 0 {
            return Err(SpecError::new("commit_every must be at least 1"));
        }
        if !cadence_fits(config.consumer.commit_every) {
            return Err(SpecError::new("commit_every exceeds flush budget"));
        }
        let org = OrgSinkConfig::from_sink_config(&config.sink_config)
            .map_err(|e| SpecError::new(e.to_string()))?;
        org.require_org_prefixed_secrets(config.org.as_str())
            .map_err(|e| SpecError::new(e.to_string()))?;

        let mut serving = Vec::with_capacity(org.serving.len());
        for dest in &org.serving {
            serving.push(serving_writer(
                dest,
                &self.secrets.orgs(),
                config.org.as_str(),
                &self.policy,
            )?);
        }
        let loop_config = loop_config(&config.consumer);

        Ok(PreparedSink {
            stream,
            config,
            org,
            serving,
            loop_config,
            run_log: self.run_log.clone(),
        })
    }
}

/// The loop's cadence from the blob's. `Earliest` starts at the first record the log holds;
/// `Latest` at the end boundary.
fn loop_config(cadence: &LoopCadence) -> LoopConfig {
    LoopConfig {
        commit_interval: cadence.commit_interval,
        commit_every: cadence.commit_every,
        cold_start: match cadence.cold_start {
            LoopColdStart::Earliest => ColdStart::Start,
            LoopColdStart::Latest => ColdStart::End,
        },
        ..LoopConfig::default()
    }
}

/// The stream the stored spec names. A spec that still holds the retired `topic` key does not
/// decode, and re-applying the org document replaces it.
fn decode_sink_stream(spec: &SpecBytes) -> Result<StreamId, SpecError> {
    let wire: SinkSpecEnvelope = serde_json::from_slice(spec)
        .map_err(|e| SpecError::new(format!("malformed spec blob: {e}")))?;
    if wire.sink.stream.trim().is_empty() {
        return Err(SpecError::new("sink stream is blank"));
    }
    Ok(StreamId::new(wire.sink.stream))
}

#[derive(Deserialize)]
struct SinkSpecEnvelope {
    #[serde(rename = "Sink")]
    sink: SinkSpecWire,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SinkSpecWire {
    stream: String,
    #[allow(dead_code)]
    destination: serde_json::Value,
}

/// A named secret of the deployment; a literal is refused.
///
/// # Errors
///
/// The name does not resolve, or `secret` is a literal.
pub fn resolve_named(
    secret: &SecretRef,
    secrets: &SecretSource,
) -> Result<Secret<String>, SpecError> {
    match secret {
        SecretRef::Named(name) => secrets
            .resolve(name)
            .map_err(|err| SpecError::new(err.to_string())),
        SecretRef::Literal(_) => Err(SpecError::new("serving password must be a named secret")),
    }
}

/// A secret an org document names, read only from `org`'s own folder (P13.7 ticket 12b).
///
/// # Errors
///
/// The name does not resolve, or `secret` is a literal.
pub fn resolve_org_named(
    secret: &SecretRef,
    secrets: &OrgSecrets,
    org: &str,
) -> Result<Secret<String>, SpecError> {
    match secret {
        SecretRef::Named(name) => secrets
            .resolve(org, name)
            .map_err(|err| SpecError::new(err.to_string())),
        SecretRef::Literal(_) => Err(SpecError::new("serving password must be a named secret")),
    }
}

/// Why an org-role password could not be read.
#[derive(Debug, thiserror::Error)]
pub enum OrgRoleError {
    /// The controller did not deliver it; the caller retries (P12.44 § 1.7).
    #[error("{0}")]
    Fetch(#[from] FetchError),
    /// The deployment's `SecretSource` could not read the name.
    #[error("{0}")]
    Secret(#[from] SecretError),
    /// The reference holds a value, not a name.
    #[error("serving password must be a named secret")]
    Literal,
}

impl OrgRoleError {
    /// A fetch failure stops `Retryable`, so one controller with a stale key never stops a task
    /// for good; `otherwise` shapes every other failure for the caller.
    pub fn into_task_error(self, otherwise: impl FnOnce(String) -> TaskError) -> TaskError {
        match self {
            Self::Fetch(err) => TaskError::stop(err.to_string(), RetryHint::Retryable),
            other => otherwise(other.to_string()),
        }
    }
}

/// The password of an org login role: a `pg-stair_` name comes from the controller through
/// `credentials`, any other name from `secrets` (P12.44 § 4.1).
///
/// # Errors
///
/// [`OrgRoleError`].
pub async fn resolve_org_role(
    secret: &SecretRef,
    credentials: &CredentialClient,
    secrets: &SecretSource,
) -> Result<Secret<String>, OrgRoleError> {
    let SecretRef::Named(name) = secret else {
        return Err(OrgRoleError::Literal);
    };
    match credentials.role_password(name.as_str()).await {
        Some(fetched) => Ok(Secret::new(fetched?.expose().to_owned())),
        None => Ok(secrets.resolve(name)?),
    }
}

/// A login of the org database: the log reader (Table API role), or an integration layer egress's progress
/// role (P12.36 PD7).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrgRole {
    /// The role.
    pub user: String,
    /// Its secret name. Only a named secret is accepted.
    pub password: SecretRef,
    /// The org database (NAMES).
    pub database: String,
    /// The schema the role connects with.
    pub schema: PgSchema,
}

impl OrgRole {
    /// The org database as this role sees it.
    ///
    /// # Errors
    ///
    /// The password cannot be read: `Retryable` for a failed fetch, else `Permanent`.
    pub async fn pg_config(
        &self,
        host: &str,
        port: u16,
        ssl_mode: SslMode,
        credentials: &CredentialClient,
        secrets: &SecretSource,
    ) -> Result<PgConfig, TaskError> {
        let password = resolve_org_role(&self.password, credentials, secrets)
            .await
            .map_err(|err| {
                err.into_task_error(|reason| TaskError::stop(reason, RetryHint::Permanent))
            })?;
        let mut config = PgConfig::new(
            host,
            port,
            self.user.as_str(),
            password,
            self.database.as_str(),
        );
        config.schema = self.schema.clone();
        config.ssl_mode = ssl_mode;
        Ok(config)
    }
}

/// The name a named reference holds, for `SharedLogs::settle`. `resolve_org_role` has already
/// refused a literal, so the empty name is never reached.
pub fn secret_name(secret: &SecretRef) -> &str {
    match secret {
        SecretRef::Named(name) => name.as_str(),
        SecretRef::Literal(_) => "",
    }
}

/// Apply-time decode result. Serving destinations are constructed but not connected.
pub(crate) struct PreparedSink {
    stream: StreamId,
    config: SinkConfig,
    org: OrgSinkConfig,
    serving: Vec<PgWriter>,
    loop_config: LoopConfig,
    run_log: Option<RunLog>,
}

impl<R: LogRead> TaskFactory for SinkFactory<R> {
    fn build(&self, spec: &SpecBytes, inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        let prepared = self.decode(spec, inst)?;
        Ok(BuiltTask {
            cancel_grace: SINK_CANCEL_GRACE,
            completion: CompletionPolicy::RunsUntilCancelled,
            task: Box::new(SinkTask {
                prepared,
                log: Arc::clone(&self.log),
                pumps: Vec::new(),
            }),
        })
    }
}

struct SinkTask<R, SD = PgWriter> {
    prepared: PreparedSink,
    log: Arc<R>,
    pumps: Vec<ServingPump<R, SD>>,
}

pub(crate) fn ctx_partitions(ctx: &TaskContext) -> Vec<Partition> {
    ctx.partitions
        .iter()
        .map(|p| Partition::new(p.get()))
        .collect()
}

#[async_trait]
impl<R: LogRead> Task for SinkTask<R> {
    async fn start(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        self.pumps = start_live_pumps(&self.log, &mut self.prepared, ctx).await?;
        Ok(())
    }

    async fn run(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        ctx.serving().notify();
        run_joined(
            &mut self.pumps,
            &ctx.cancel,
            &ctx.telemetry,
            ctx.task_id,
            ctx.scope_id,
        )
        .await
    }

    async fn stop(&mut self, _reason: StopReason) -> Result<StopReport, TaskError> {
        drain_pumps(std::mem::take(&mut self.pumps)).await;
        Ok(StopReport::default())
    }
}

#[cfg(test)]
mod tests;
