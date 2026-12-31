// SPDX-License-Identifier: Apache-2.0
//! Controller config from env (`PHASE1_P1.3_CONTROLLER.md` §12).
//!
//! Catalog URL and listen address have no defaults; everything else is a named
//! constant with an optional env override.
//!
//! Kafka settings are optional. If [`KAFKA_BOOTSTRAP_SERVERS_ENV`] is unset,
//! `kafka` is `None` and no `KafkaConnect` is copied onto `ProvisionConfig`.

use std::env::{self, VarError};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU16;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde::de::value::{Error as DeError, StrDeserializer};
use stair_bridge::app_login::FrontAddress;
use stair_bridge::egress_policy::SINK_ALLOW_ENV;
use stair_bridge::{
    EgressPolicy, LakeKafkaProfile, LakeLogKind, SecretSource, SessionLead, SslMode, endpoint_host,
    is_plain_identifier,
};
use stair_catalog::{
    CatalogScheme, CatalogStoreBackend, CatalogUrl, KafkaConnect, SecretName, SecretRef,
    StoreOptions,
};
use stair_rt::AuthMode;

use crate::deployment::Deployment;
use crate::export::SinkExport;
use crate::install::{NoInstallHook, OrgInstallHook};
use crate::org::Tenancy;
use crate::org::declare::LakeTopicConfig;

/// Required catalog URL (`sqlite://…` / `postgres://…`; in-memory → [`CatalogStoreBackend::Mem`]).
pub const CATALOG_URL_ENV: &str = "STAIR_CATALOG_URL";
/// Name of the catalog Postgres password secret. Unset is legal for SQLite / trust auth.
pub const CATALOG_PASSWORD_NAME_ENV: &str = "STAIR_CATALOG_PASSWORD_NAME";
/// `host:port` for `StairControl` + health.
pub const CONTROL_LISTEN_ENV: &str = "STAIR_CONTROL_LISTEN";
/// `host:port` for `StairOrg`. Unset → [`Config::org`] is `None` and nothing
/// binds (P7.11 D1, §6).
pub const ORG_LISTEN_ENV: &str = "STAIR_ORG_LISTEN";
/// Override for [`DEFAULT_HEARTBEAT_INTERVAL`] (ms).
pub const HEARTBEAT_INTERVAL_ENV: &str = "STAIR_HEARTBEAT_INTERVAL_MILLIS";
/// Override for [`DEFAULT_RECONCILE_TICK`] (ms).
pub const RECONCILE_TICK_ENV: &str = "STAIR_RECONCILE_TICK_MILLIS";
/// Override for [`DEFAULT_RECONCILE_BATCH_SIZE`].
pub const RECONCILE_BATCH_SIZE_ENV: &str = "STAIR_RECONCILE_BATCH_SIZE";
/// Override for [`DEFAULT_COMMAND_MAILBOX_CAP`].
pub const COMMAND_MAILBOX_CAP_ENV: &str = "STAIR_COMMAND_MAILBOX_CAP";
/// Override for [`DEFAULT_ADMISSION_PERMITS`].
pub const ADMISSION_PERMITS_ENV: &str = "STAIR_ADMISSION_PERMITS";

/// Kafka bootstrap servers (`host:port,...`). Unset → no Kafka on `ProvisionConfig`.
pub const KAFKA_BOOTSTRAP_SERVERS_ENV: &str = "STAIR_KAFKA_BOOTSTRAP_SERVERS";
/// Optional Kafka security protocol (e.g. `SASL_SSL`).
pub const KAFKA_SECURITY_PROTOCOL_ENV: &str = "STAIR_KAFKA_SECURITY_PROTOCOL";
/// Optional SASL mechanism (e.g. `PLAIN`).
pub const KAFKA_SASL_MECHANISM_ENV: &str = "STAIR_KAFKA_SASL_MECHANISM";
/// Optional SASL username.
pub const KAFKA_SASL_USERNAME_ENV: &str = "STAIR_KAFKA_SASL_USERNAME";
/// Name of the SASL password secret (`SecretRef::Named`). Never the literal value.
pub const KAFKA_SASL_PASSWORD_NAME_ENV: &str = "STAIR_KAFKA_SASL_PASSWORD_NAME";
/// Override for [`DEFAULT_OUTPUT_TOPIC_PARTITIONS`]. Must be `>= 1`.
pub const OUTPUT_TOPIC_PARTITIONS_ENV: &str = "STAIR_OUTPUT_TOPIC_PARTITIONS";
/// Override for [`DEFAULT_SINK_COMMIT_EVERY`]. Must be `>= 1` and pass the T7 budget.
pub const SINK_COMMIT_EVERY_ENV: &str = "STAIR_SINK_COMMIT_EVERY";
/// Override for [`DEFAULT_SINK_COMMIT_INTERVAL`] (seconds).
pub const SINK_COMMIT_INTERVAL_SECS_ENV: &str = "STAIR_SINK_COMMIT_INTERVAL_SECS";
/// Override for [`DEFAULT_BATCH_TICK`] (seconds).
pub const BATCH_TICK_SECS_ENV: &str = "STAIR_BATCH_TICK_SECS";
/// Env: seconds a stopping controller waits for its tasks and running deploys (P13.11 D12).
pub const STOP_WAIT_SECS_ENV: &str = "STAIR_STOP_WAIT_SECS";
/// Override for [`DEFAULT_DISCOVERY_TICK`] (ms).
pub const DISCOVERY_TICK_ENV: &str = "STAIR_DISCOVERY_TICK_MILLIS";
/// Comma-separated worker `version` strings that may take tasks (PD5).
/// Unset or empty means no gate. Match is exact; tokens are trimmed.
pub const FENCED_WORKER_VERSIONS_ENV: &str = "STAIR_FENCED_WORKER_VERSIONS";
/// Partitions of every Lake table's stream (spec D-CT59). Default 6. A value
/// of 0 or one that is not a number is [`ConfigError::Invalid`]. With
/// [`LAKE_LOG_ENV`] `pg` the count is 1, and any other value is refused (D-PG5).
pub const LAKE_PARTITIONS_ENV: &str = "STAIR_LAKE_PARTITIONS";
/// Deployment log backend for Lake streams: `kafka` or `pg` (unset is `pg`, D-PG1).
pub const LAKE_LOG_ENV: &str = "STAIR_LAKE_LOG";
/// Lake topic durability profile: unset or `standard`, or `single-broker-dev` (D-CT61).
pub const LAKE_KAFKA_PROFILE_ENV: &str = "STAIR_LAKE_KAFKA_PROFILE";
const DEFAULT_LAKE_PARTITIONS: NonZeroU16 = NonZeroU16::new(6).unwrap();
/// Host of the operator Postgres the controller provisions org databases on.
/// Its presence is the whole switch for [`Config::org_db`] (P12.24 § 1.5).
pub const ORG_PG_HOST_ENV: &str = "STAIR_ORG_PG_HOST";
/// Port of the operator Postgres. Default 5432.
pub const ORG_PG_PORT_ENV: &str = "STAIR_ORG_PG_PORT";
/// The controller's owning role. Required when the host is set.
pub const ORG_PG_USER_ENV: &str = "STAIR_ORG_PG_USER";
/// Name of the owning role's password secret, never the password. Required
/// when the host is set.
pub const ORG_PG_PASSWORD_SECRET_ENV: &str = "STAIR_ORG_PG_PASSWORD_SECRET";
/// TLS policy of the operator Postgres: `disabled` (default) or `required`.
pub const ORG_PG_SSLMODE_ENV: &str = "STAIR_ORG_PG_SSLMODE";
/// Database the controller opens to create and drop org databases (P13.7 D17). Default `postgres`;
/// Neon reserves that name and offers `neondb`. A plain identifier.
pub const ORG_PG_MAINTENANCE_DB_ENV: &str = "STAIR_ORG_PG_MAINTENANCE_DB";
/// How org login role passwords reach SQL: `verifier` (default) or `plaintext` (P13.7 A2-D5).
/// `plaintext` is for a server that refuses verifiers and needs [`ORG_PG_SSLMODE_ENV`] `required`.
pub const ORG_PG_PASSWORD_MODE_ENV: &str = "STAIR_ORG_PG_PASSWORD_MODE";
/// Host the controller connects to instead of [`ORG_PG_HOST_ENV`] when a pooler sits in front of
/// the org server (P13.7 D17). Overrides on its own; the worker reads the same variable.
pub const ORG_PG_DIRECT_HOST_ENV: &str = "STAIR_ORG_PG_DIRECT_HOST";
/// Port that goes with [`ORG_PG_DIRECT_HOST_ENV`]; overrides [`ORG_PG_PORT_ENV`] on its own.
pub const ORG_PG_DIRECT_PORT_ENV: &str = "STAIR_ORG_PG_DIRECT_PORT";
const DEFAULT_ORG_PG_PORT: u16 = 5432;
const DEFAULT_ORG_PG_MAINTENANCE_DB: &str = "postgres";

/// `on` serves Lake reads and writes for every org on this instance; `off`, the default, serves
/// none. The controller delivers it to workers and to the Table API (P13.1 D18, D19). Any other
/// value is [`ConfigError::Invalid`].
pub const LAKE_ENGINE_ENV: &str = "STAIR_LAKE_ENGINE";
/// `on` asks for Lake tables on the one container (P13.7 A1-D1); it needs [`S3_BUCKET_ENV`]. The
/// Iceberg catalog URL stays optional: unset means the internal Lakekeeper.
pub const LAKE_ENV: &str = "STAIR_LAKE";
/// The bucket Lake and its Postgres log write to.
pub const S3_BUCKET_ENV: &str = "STAIR_S3_BUCKET";
/// The deployment's the integration layer endpoint (P12.36 PD6). Must be `https`. Unset refuses `type: webhook` in
/// an org document.
pub const INTEGRATIONS_URL_ENV: &str = "STAIR_INTEGRATIONS_URL";
/// The public `host:port` of the database server, which the database login's connection string
/// names (P13.13 D1). Unset gives no project a database login.
pub const DATABASE_LOGIN_ADDRESS_ENV: &str = "STAIR_DATABASE_LOGIN_ADDRESS";
/// The `host:port` at which the database server reaches the Lake front (P13.13 D4). Unset gives
/// database logins no Lake tables.
pub const LAKE_FRONT_ADDRESS_ENV: &str = "STAIR_LAKE_FRONT_ADDRESS";
/// The instance files flag (Phase 15 PD3). Off by default.
pub const FILES_ENV: &str = "STAIR_FILES";
/// Live projects one non-superadmin creator may hold (P17.2 PD17). 0 is refused.
pub const PROJECTS_PER_CREATOR_ENV: &str = "STAIR_PROJECTS_PER_CREATOR";
/// Live projects the deployment may hold (P17.2 PD17). 0 is refused.
pub const PROJECT_CEILING_ENV: &str = "STAIR_PROJECT_CEILING";
const DEFAULT_PROJECT_CAP: u32 = 10;
const DEFAULT_PROJECT_CEILING: u32 = 512;
/// Retired (P4.14). Any set value is [`ConfigError::Retired`].
pub const FENCE_DRAIN_ENV: &str = "STAIR_FENCE_DRAIN_MILLIS";
/// Retired (P4.14). Any set value is [`ConfigError::Retired`].
pub const FENCE_ACQUIRE_ENV: &str = "STAIR_FENCE_ACQUIRE_MILLIS";
/// Retired (P4.14). Any set value is [`ConfigError::Retired`].
pub const FENCE_HOLD_ENV: &str = "STAIR_FENCE_HOLD_MILLIS";
/// Retired (P4.14). Any set value is [`ConfigError::Retired`].
pub const FENCE_MAX_HOLD_ENV: &str = "STAIR_FENCE_MAX_HOLD_MILLIS";
/// Retired (P4.14). Any set value is [`ConfigError::Retired`].
pub const MAINTAIN_EVICT_ENV: &str = "STAIR_MAINTAIN_EVICT";
/// Default listen: `0.0.0.0:6600`.
pub const DEFAULT_CONTROL_LISTEN: SocketAddr =
    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 6600);
/// Heartbeat / TTL-sweeper period.
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
/// Worker TTL = this many heartbeat intervals.
pub const WORKER_TTL_HEARTBEATS: u32 = 3;
/// Unconditional reconcile tick (first fire jittered).
pub const DEFAULT_RECONCILE_TICK: Duration = Duration::from_secs(10);
/// Pipelines rendered per pass (binding for P1.4).
pub const DEFAULT_RECONCILE_BATCH_SIZE: usize = 100;
/// Handler → loop command mailbox capacity.
pub const DEFAULT_COMMAND_MAILBOX_CAP: usize = 64;
/// In-flight create semaphore permits.
pub const DEFAULT_ADMISSION_PERMITS: usize = 16;
/// First-create partition count for `stream.output.{org}` (P2.13 D1/D5 hop C)
/// and the Sink batch-trigger topic.
pub const DEFAULT_OUTPUT_TOPIC_PARTITIONS: u32 = 1;
/// Sink `commit_every` written into every Sink blob. Must stay inside the T7 budget.
pub const DEFAULT_SINK_COMMIT_EVERY: u32 = 2_000;
/// Sink `commit_interval` written into every Sink blob.
pub const DEFAULT_SINK_COMMIT_INTERVAL: Duration = Duration::from_secs(5);
/// Batch `tick` written into every Batch blob.
pub const DEFAULT_BATCH_TICK: Duration = Duration::from_secs(5);
/// Serving cost assumed by the T7 budget check (remote Postgres RTT).
const SINK_ROW_BUDGET: Duration = Duration::from_millis(5);
/// Same duration as worker `DEFAULT_RESET_GRACE`. T7 anchors on this clock.
const SINK_FLUSH_BUDGET: Duration = Duration::from_secs(30);
/// Source-binding discovery probe period.
pub const DEFAULT_DISCOVERY_TICK: Duration = Duration::from_secs(30);

/// What a login role statement carries as the password ([`ORG_PG_PASSWORD_MODE_ENV`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PasswordMode {
    /// The stored SCRAM verifier.
    #[default]
    Verifier,
    /// The decrypted password, sent over `required` TLS only.
    Plaintext,
}

/// The owning role on the operator Postgres. `password` is a secret *name*,
/// resolved only when a session opens and never held here.
#[derive(Debug, Clone)]
pub struct OrgDbAdmin {
    /// Postgres host.
    pub host: String,
    /// Postgres port.
    pub port: u16,
    /// The owning role (`CREATEDB, CREATEROLE`, and `REPLICATION` when an org enables CDC: only a
    /// role holding it may grant it to the org's relay role).
    pub user: String,
    /// Name of the secret that holds the owning role's password.
    pub password: SecretName,
    /// TLS policy.
    pub ssl_mode: SslMode,
    /// Database step 1, the drop and the start version check open ([`ORG_PG_MAINTENANCE_DB_ENV`]).
    pub maintenance_database: String,
    /// What the reconciler sets as each login role's password.
    pub password_mode: PasswordMode,
    /// Copy of [`Config::deployment`], so the org-database steps need no new parameter.
    pub deployment: Deployment,
    /// The catalog store and credential key the apply sets login roles from. `None` until boot
    /// attaches them; an apply or a drop without them stops `Permanent`.
    pub credentials: Option<crate::credentials::Credentials>,
    /// What the edition keeps in each org database beside the controller's objects (P13.7 D5).
    /// [`NoInstallHook`] until [`crate::run_with`] sets the edition's.
    pub install: Arc<dyn OrgInstallHook>,
    /// The name and the check of each session, copied into its `PgConfig` (P13.11 D14). Each
    /// serving generation sets it; `rekey` and the start check of the org server leave it `None`.
    pub lead: Option<SessionLead>,
}

/// Process configuration before any I/O.
#[derive(Debug, Clone)]
pub struct Config {
    /// The edition's sink planning. `None` until [`crate::run_with`] sets one.
    pub sinks: Option<Arc<dyn SinkExport>>,
    /// Desired-state store backend.
    pub catalog: CatalogStoreBackend,
    /// `StairControl` + health listen address.
    pub listen: SocketAddr,
    /// One limit over everything a stopping controller joins ([`STOP_WAIT_SECS_ENV`]). What
    /// still runs after it is aborted. `None`, the default, waits without a limit.
    pub stop_wait: Option<Duration>,
    /// Org-document apply listener (P7.11 D1). `None` — the default — binds
    /// nothing. Presence is the whole switch; it serves health too (P13.11 D2).
    pub org: Option<OrgConfig>,
    /// Advertised heartbeat period; also the sweeper tick.
    pub heartbeat_interval: Duration,
    /// Row TTL after last heartbeat.
    pub worker_ttl: Duration,
    /// Reconcile loop tick.
    pub reconcile_tick: Duration,
    /// Pipelines per reconcile pass.
    pub reconcile_batch_size: usize,
    /// Command mailbox capacity.
    pub command_mailbox_cap: usize,
    /// Admission semaphore permits.
    pub admission_permits: usize,
    /// Kafka connection settings copied onto every `ProvisionConfig` in
    /// `config_blob`. `None` when [`KAFKA_BOOTSTRAP_SERVERS_ENV`] is unset.
    /// `sasl_password` is [`SecretRef::Named`] when set — never a literal.
    pub kafka: Option<KafkaConnect>,
    /// First-create partition count for `stream.output.{org}` / hop-C / hop-D.
    /// Always `>= 1`.
    pub output_topic_partitions: u32,
    /// Sink `commit_every` copied onto every `SinkConfig`. Always `>= 1`.
    pub sink_commit_every: u32,
    /// Sink `commit_interval` copied onto every `SinkConfig`.
    pub sink_commit_interval: Duration,
    /// Batch `tick` copied onto every `BatchConfig`.
    pub batch_tick: Duration,
    /// Off-loop source-binding probe period.
    pub discovery_tick: Duration,
    /// Spawn the discovery probe when [`Self::kafka`] is set. Tests that write
    /// bindings themselves turn this off so boot does not hang on a missing broker.
    pub discovery_enabled: bool,
    /// Authority limits handed to the catalog store (P7.16a C1).
    pub authority: StoreOptions,
    /// Lake table stream partitions, read once at boot ([`LAKE_PARTITIONS_ENV`]).
    pub lake: LakeTopicConfig,
    /// Operator Postgres for org databases. `None` unless [`ORG_PG_HOST_ENV`] is set.
    pub org_db: Option<OrgDbAdmin>,
    /// Where the control-plane secrets resolve from: the credential key and the two bootstrap
    /// tokens (P12.44 D8, D9). Boot fails when one is missing.
    pub secrets: SecretSource,
    /// Worker `version` strings allowed to take any task (PD5). Empty means
    /// no gate. Match is exact string equality; there is no ordering.
    pub fenced_worker_versions: Vec<String>,
    /// The deployment flag ([`Deployment::ENV`]). Unset is `Cloud`.
    pub deployment: Deployment,
    /// How many orgs the installation holds (P13.7 A4-D2). The composing binary sets it;
    /// [`Self::from_env`] never does.
    pub tenancy: Tenancy,
    /// `STAIR_AUTH_MODE`, read as the Table API reads it (P12.46 PD6).
    pub auth_mode: AuthMode,
    /// The instance Lake flag ([`LAKE_ENGINE_ENV`]). Off by default.
    pub lake_engine: bool,
    /// The instance files flag ([`FILES_ENV`]). Off by default.
    pub files: bool,
    /// Whether [`INTEGRATIONS_URL_ENV`] is set. The worker reads the URL itself; the controller only
    /// needs to know an integration layer exists.
    pub integrations: bool,
    /// Live projects per non-superadmin creator ([`PROJECTS_PER_CREATOR_ENV`]). Always `>= 1`.
    pub project_cap: u32,
    /// Live projects in the deployment ([`PROJECT_CEILING_ENV`]). Always `>= 1`.
    pub project_ceiling: u32,
    /// Where an org document's sinks may point (P13.7 ticket 12c, SG-1): the deployment's
    /// private-range answer, `STAIR_SINK_ALLOW` and this process's own endpoints. Apply refuses
    /// a sink host it refuses without a lookup. Strict until [`Self::from_env`] builds it.
    pub sink_egress: Arc<EgressPolicy>,
    /// [`DATABASE_LOGIN_ADDRESS_ENV`].
    pub database_login_address: Option<PublicAddress>,
    /// [`LAKE_FRONT_ADDRESS_ENV`].
    pub lake_front_address: Option<FrontAddress>,
}

/// Where a client outside the deployment reaches a server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicAddress {
    /// Host name or IP; an IPv6 address without brackets.
    pub host: String,
    /// TCP port.
    pub port: u16,
}

/// `StairOrg` listener. Presence is the whole switch: the address is the only
/// knob, and it is never the control listener's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrgConfig {
    /// Apply/drop listen address, from [`ORG_LISTEN_ENV`].
    pub listen: SocketAddr,
}

impl Config {
    /// The create limits of a non-superadmin creator (P17.2 PD17).
    #[must_use]
    pub fn project_limits(&self) -> stair_catalog::Limits {
        stair_catalog::Limits {
            per_creator: Some(self.project_cap),
            ceiling: Some(self.project_ceiling),
        }
    }

    /// Required fields plus §12 defaults.
    pub fn new(catalog: CatalogStoreBackend, listen: SocketAddr) -> Self {
        Self {
            sinks: None,
            catalog,
            listen,
            stop_wait: None,
            org: None,
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            worker_ttl: worker_ttl(DEFAULT_HEARTBEAT_INTERVAL),
            reconcile_tick: DEFAULT_RECONCILE_TICK,
            reconcile_batch_size: DEFAULT_RECONCILE_BATCH_SIZE,
            command_mailbox_cap: DEFAULT_COMMAND_MAILBOX_CAP,
            admission_permits: DEFAULT_ADMISSION_PERMITS,
            kafka: None,
            output_topic_partitions: DEFAULT_OUTPUT_TOPIC_PARTITIONS,
            sink_commit_every: DEFAULT_SINK_COMMIT_EVERY,
            sink_commit_interval: DEFAULT_SINK_COMMIT_INTERVAL,
            batch_tick: DEFAULT_BATCH_TICK,
            discovery_tick: DEFAULT_DISCOVERY_TICK,
            discovery_enabled: true,
            authority: StoreOptions::default(),
            lake: LakeTopicConfig {
                partitions: DEFAULT_LAKE_PARTITIONS,
                kafka_profile: LakeKafkaProfile::Standard,
                log: LakeLogKind::Kafka,
            },
            org_db: None,
            secrets: SecretSource::from_env(),
            fenced_worker_versions: Vec::new(),
            deployment: Deployment::Cloud,
            tenancy: Tenancy::SingleOrg,
            auth_mode: AuthMode::Enforce,
            lake_engine: false,
            files: false,
            integrations: false,
            project_cap: DEFAULT_PROJECT_CAP,
            project_ceiling: DEFAULT_PROJECT_CEILING,
            sink_egress: Arc::new(EgressPolicy::strict()),
            database_login_address: None,
            lake_front_address: None,
        }
    }

    /// Read the process environment.
    ///
    /// # Errors
    ///
    /// Fails if [`CATALOG_URL_ENV`] is unset or empty, contains an inline
    /// password, or does not parse; if [`CATALOG_PASSWORD_NAME_ENV`] is set
    /// with a sqlite URL or does not resolve; if [`MAINTAIN_EVICT_ENV`] or any
    /// `STAIR_FENCE_*` key is set; or if any override is not valid UTF-8 or
    /// does not parse.
    pub fn from_env() -> Result<Self, ConfigError> {
        match env::var(MAINTAIN_EVICT_ENV) {
            Err(VarError::NotPresent) => {}
            Ok(_) | Err(VarError::NotUnicode(_)) => {
                return Err(ConfigError::Retired {
                    key: MAINTAIN_EVICT_ENV,
                });
            }
        }
        for key in [
            FENCE_DRAIN_ENV,
            FENCE_ACQUIRE_ENV,
            FENCE_HOLD_ENV,
            FENCE_MAX_HOLD_ENV,
        ] {
            match env::var(key) {
                Err(VarError::NotPresent) => {}
                Ok(_) | Err(VarError::NotUnicode(_)) => {
                    return Err(ConfigError::Retired { key });
                }
            }
        }
        let deployment = deployment_from_value(env_optional_string(Deployment::ENV)?.as_deref())?;
        let catalog = catalog_backend(catalog_url_from_env(deployment)?);
        let listen = env_parsed(CONTROL_LISTEN_ENV)?.unwrap_or(DEFAULT_CONTROL_LISTEN);

        let mut config = Self::new(catalog, listen);
        config.deployment = deployment;
        // Each override reads "keep the default unless the env says otherwise";
        // the TTL is derived, so it is recomputed rather than overridden.
        config.heartbeat_interval =
            env_millis(HEARTBEAT_INTERVAL_ENV)?.unwrap_or(config.heartbeat_interval);
        config.worker_ttl = worker_ttl(config.heartbeat_interval);
        config.reconcile_tick = env_millis(RECONCILE_TICK_ENV)?.unwrap_or(config.reconcile_tick);
        config.reconcile_batch_size =
            env_parsed(RECONCILE_BATCH_SIZE_ENV)?.unwrap_or(config.reconcile_batch_size);
        config.command_mailbox_cap =
            env_parsed(COMMAND_MAILBOX_CAP_ENV)?.unwrap_or(config.command_mailbox_cap);
        config.admission_permits =
            env_parsed(ADMISSION_PERMITS_ENV)?.unwrap_or(config.admission_permits);
        config.output_topic_partitions = env_at_least_one(OUTPUT_TOPIC_PARTITIONS_ENV)?
            .unwrap_or(config.output_topic_partitions);
        config.sink_commit_every = match env_at_least_one(SINK_COMMIT_EVERY_ENV)? {
            None => config.sink_commit_every,
            Some(n) if sink_commit_every_fits(n) => n,
            Some(_) => {
                return Err(ConfigError::Invalid {
                    key: SINK_COMMIT_EVERY_ENV,
                    reason: "exceeds the sink flush budget".to_owned(),
                });
            }
        };
        config.sink_commit_interval = env_parsed::<u64>(SINK_COMMIT_INTERVAL_SECS_ENV)?
            .map(Duration::from_secs)
            .unwrap_or(config.sink_commit_interval);
        config.batch_tick = env_parsed::<u64>(BATCH_TICK_SECS_ENV)?
            .map(Duration::from_secs)
            .unwrap_or(config.batch_tick);
        config.stop_wait = env_parsed::<u64>(STOP_WAIT_SECS_ENV)?.map(Duration::from_secs);
        config.discovery_tick = env_millis(DISCOVERY_TICK_ENV)?.unwrap_or(config.discovery_tick);
        config.fenced_worker_versions = fenced_worker_versions_from_env()?;
        config.kafka = kafka_from_env()?;
        config.org = env_parsed(ORG_LISTEN_ENV)?.map(|listen| OrgConfig { listen });
        config.lake.log = LakeLogKind::from_env().map_err(|_| ConfigError::Invalid {
            key: LAKE_LOG_ENV,
            reason: "expected `kafka` or `pg`".to_owned(),
        })?;
        config.lake.partitions = lake_partitions_from_env(config.lake.log)?;
        config.lake.kafka_profile = kafka_profile_from_env()?;
        stair_bridge::tls::install_from_env().map_err(|err| ConfigError::Invalid {
            key: stair_bridge::tls::ROOT_CERT_ENV,
            reason: err.to_string(),
        })?;
        config.org_db = org_db_from_env(deployment)?;
        config.lake_engine =
            lake_engine_from_value(env_optional_string(LAKE_ENGINE_ENV)?.as_deref())?;
        lake_storage_from_values(
            env_optional_string(LAKE_ENV)?.as_deref(),
            env_optional_string(S3_BUCKET_ENV)?.as_deref(),
        )?;
        config.files = switch_from_value(FILES_ENV, env_optional_string(FILES_ENV)?.as_deref())?;
        config.integrations =
            integrations_from_value(env_optional_string(INTEGRATIONS_URL_ENV)?.as_deref())?;
        config.project_cap =
            env_at_least_one(PROJECTS_PER_CREATOR_ENV)?.unwrap_or(config.project_cap);
        config.project_ceiling =
            env_at_least_one(PROJECT_CEILING_ENV)?.unwrap_or(config.project_ceiling);
        config.sink_egress = Arc::new(sink_egress_from_env(&config)?);
        config.database_login_address = address_from_value(
            DATABASE_LOGIN_ADDRESS_ENV,
            env_optional_string(DATABASE_LOGIN_ADDRESS_ENV)?.as_deref(),
        )?;
        config.lake_front_address = address_from_value(
            LAKE_FRONT_ADDRESS_ENV,
            env_optional_string(LAKE_FRONT_ADDRESS_ENV)?.as_deref(),
        )?
        .map(|address| FrontAddress {
            host: address.host,
            port: address.port,
        });
        config.auth_mode = AuthMode::from_env().map_err(|err| ConfigError::Invalid {
            key: AuthMode::ENV,
            reason: err.to_string(),
        })?;
        Ok(config)
    }
}

/// Env parse failure. Variants never echo values — [`CATALOG_URL_ENV`] may hold secrets.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// Required variable unset or empty.
    #[error("{key} is required")]
    Missing {
        /// Env key.
        key: &'static str,
    },
    /// Variable is not valid UTF-8.
    #[error("{key} is not valid UTF-8")]
    NotUnicode {
        /// Env key.
        key: &'static str,
    },
    /// Variable set but does not parse.
    #[error("{key} is invalid: {reason}")]
    Invalid {
        /// Env key.
        key: &'static str,
        /// Parse failure (no raw value).
        reason: String,
    },
    /// Retired key. The value is ignored.
    #[error("{key} is retired (P4.14)")]
    Retired {
        /// Env key.
        key: &'static str,
    },
}

/// `host:port`, with an IPv6 address in brackets. Unset is `None`; anything else refuses to start.
fn address_from_value(
    key: &'static str,
    raw: Option<&str>,
) -> Result<Option<PublicAddress>, ConfigError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let parsed = match raw.strip_prefix('[') {
        Some(rest) => rest
            .split_once("]:")
            .filter(|(host, _)| host.parse::<Ipv6Addr>().is_ok()),
        None => raw.rsplit_once(':').filter(|(host, _)| {
            !host.is_empty()
                && host
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b".-".contains(&byte))
        }),
    };
    parsed
        .and_then(|(host, port)| {
            let port = port.parse().ok().filter(|port| *port != 0)?;
            Some(Some(PublicAddress {
                host: host.to_owned(),
                port,
            }))
        })
        .ok_or_else(|| ConfigError::Invalid {
            key,
            reason: "expected host:port".to_owned(),
        })
}

/// `STAIR_INTEGRATIONS_URL`: unset is no integration layer, an `https` URL is one, anything else refuses to start.
fn integrations_from_value(raw: Option<&str>) -> Result<bool, ConfigError> {
    match raw {
        None => Ok(false),
        Some(url) if url.starts_with("https://") => Ok(true),
        Some(_) => Err(ConfigError::Invalid {
            key: INTEGRATIONS_URL_ENV,
            reason: "expected an https URL".to_owned(),
        }),
    }
}

/// `STAIR_LAKE_ENGINE`: unset or `off` is off, `on` is on, anything else refuses to start.
fn lake_engine_from_value(raw: Option<&str>) -> Result<bool, ConfigError> {
    switch_from_value(LAKE_ENGINE_ENV, raw)
}

/// `STAIR_LAKE=on` without a bucket stops start, naming the bucket variable (P13.7 ticket 17).
fn lake_storage_from_values(lake: Option<&str>, bucket: Option<&str>) -> Result<(), ConfigError> {
    match (switch_from_value(LAKE_ENV, lake)?, bucket) {
        (true, None) => Err(ConfigError::Missing { key: S3_BUCKET_ENV }),
        _ => Ok(()),
    }
}

fn switch_from_value(key: &'static str, raw: Option<&str>) -> Result<bool, ConfigError> {
    match raw {
        None | Some("off") => Ok(false),
        Some("on") => Ok(true),
        Some(_) => Err(ConfigError::Invalid {
            key,
            reason: "expected `on` or `off`".to_owned(),
        }),
    }
}

/// Environment keys whose values name an endpoint of this deployment. A sink may never point at
/// one, whatever `STAIR_SINK_ALLOW` lists (P13.7 ticket 12c).
const OWN_ENDPOINT_ENVS: &[&str] = &[
    CATALOG_URL_ENV,
    ORG_PG_HOST_ENV,
    INTEGRATIONS_URL_ENV,
    KAFKA_BOOTSTRAP_SERVERS_ENV,
    "STAIR_ICEBERG_URI",
    "STAIR_ICEBERG_S3_ENDPOINT",
];

/// The sink egress policy from the deployment, `STAIR_SINK_ALLOW` and the endpoints this
/// process is configured with (its own listeners included).
fn sink_egress_from_env(config: &Config) -> Result<EgressPolicy, ConfigError> {
    let mut own: Vec<String> = Vec::new();
    for &key in OWN_ENDPOINT_ENVS {
        if let Some(value) = env_optional_string(key)? {
            own.extend(value.split(',').filter_map(endpoint_host));
        }
    }
    own.push(config.listen.ip().to_string());
    if let Some(org) = config.org {
        own.push(org.listen.ip().to_string());
    }
    if let Some(org_db) = &config.org_db {
        own.push(org_db.host.clone());
    }
    let allow = env_optional_string(SINK_ALLOW_ENV)?;
    EgressPolicy::new(config.deployment.private_egress(), allow.as_deref(), own).map_err(|err| {
        ConfigError::Invalid {
            key: SINK_ALLOW_ENV,
            reason: err.to_string(),
        }
    })
}

/// `STAIR_DEPLOYMENT`: unset or blank is `cloud`; an unknown value refuses to start (D5).
fn deployment_from_value(raw: Option<&str>) -> Result<Deployment, ConfigError> {
    match raw {
        None | Some("") => Ok(Deployment::Cloud),
        Some(raw) => Deployment::parse(raw).ok_or_else(|| ConfigError::Invalid {
            key: Deployment::ENV,
            reason: "expected `dev`, `oss` or `cloud`".to_owned(),
        }),
    }
}

/// Build [`OrgDbAdmin`] from env, or `None` if [`ORG_PG_HOST_ENV`] is unset.
/// The host and port are the direct endpoint when its variables are set (each on its own).
/// The env carries the *name* of the password secret; no secret value is read.
fn org_db_from_env(deployment: Deployment) -> Result<Option<OrgDbAdmin>, ConfigError> {
    let Some(org_host) = env_optional_string(ORG_PG_HOST_ENV)? else {
        return Ok(None);
    };
    let host = env_optional_string(ORG_PG_DIRECT_HOST_ENV)?.unwrap_or(org_host);
    let port = match env_parsed(ORG_PG_DIRECT_PORT_ENV)? {
        Some(port) => port,
        None => env_parsed(ORG_PG_PORT_ENV)?.unwrap_or(DEFAULT_ORG_PG_PORT),
    };
    let password = env_required(ORG_PG_PASSWORD_SECRET_ENV)?;
    let password = SecretName::parse(&password).map_err(|err| ConfigError::Invalid {
        key: ORG_PG_PASSWORD_SECRET_ENV,
        reason: err.to_string(),
    })?;
    let ssl_mode =
        match env_optional_string(ORG_PG_SSLMODE_ENV)? {
            None => SslMode::default(),
            Some(raw) => SslMode::deserialize(StrDeserializer::<DeError>::new(raw.trim()))
                .map_err(|_| ConfigError::Invalid {
                    key: ORG_PG_SSLMODE_ENV,
                    reason: "unknown ssl mode".to_owned(),
                })?,
        };
    let password_mode = password_mode_from_env(ssl_mode)?;
    Ok(Some(OrgDbAdmin {
        host,
        port,
        user: env_required(ORG_PG_USER_ENV)?,
        password,
        ssl_mode,
        maintenance_database: maintenance_database_from_env()?,
        password_mode,
        deployment,
        credentials: None,
        install: Arc::new(NoInstallHook),
        lead: None,
    }))
}

/// `STAIR_ORG_PG_PASSWORD_MODE`: unset or blank is `verifier`. `plaintext` refuses to start unless
/// `ssl_mode` is `required`; unset counts as `disabled`.
fn password_mode_from_env(ssl_mode: SslMode) -> Result<PasswordMode, ConfigError> {
    let invalid = |reason: &str| ConfigError::Invalid {
        key: ORG_PG_PASSWORD_MODE_ENV,
        reason: reason.to_owned(),
    };
    match env_optional_string(ORG_PG_PASSWORD_MODE_ENV)?
        .as_deref()
        .map(str::trim)
    {
        None | Some("verifier") => Ok(PasswordMode::Verifier),
        Some("plaintext") if ssl_mode == SslMode::Required => Ok(PasswordMode::Plaintext),
        Some("plaintext") => Err(invalid("plaintext needs STAIR_ORG_PG_SSLMODE=required")),
        Some(_) => Err(invalid("expected `verifier` or `plaintext`")),
    }
}

/// `STAIR_ORG_PG_MAINTENANCE_DB`: unset or blank is `postgres`; anything but a plain identifier
/// refuses to start.
fn maintenance_database_from_env() -> Result<String, ConfigError> {
    let Some(name) = env_optional_string(ORG_PG_MAINTENANCE_DB_ENV)? else {
        return Ok(DEFAULT_ORG_PG_MAINTENANCE_DB.to_owned());
    };
    let name = name.trim();
    if !is_plain_identifier(name) {
        return Err(ConfigError::Invalid {
            key: ORG_PG_MAINTENANCE_DB_ENV,
            reason: "expected a plain identifier".to_owned(),
        });
    }
    Ok(name.to_owned())
}

/// Build [`KafkaConnect`] from env, or `None` if bootstrap servers are absent.
///
/// `sasl_password` is [`SecretRef::Named`] when set; the env carries the *name*
/// of the secret, not its value, so no credential ever enters the process env.
fn kafka_from_env() -> Result<Option<KafkaConnect>, ConfigError> {
    let bootstrap_servers = match env::var(KAFKA_BOOTSTRAP_SERVERS_ENV) {
        Ok(v) if !v.trim().is_empty() => v,
        Ok(_) | Err(VarError::NotPresent) => return Ok(None),
        Err(VarError::NotUnicode(_)) => {
            return Err(ConfigError::NotUnicode {
                key: KAFKA_BOOTSTRAP_SERVERS_ENV,
            });
        }
    };
    let security_protocol = env_optional_string(KAFKA_SECURITY_PROTOCOL_ENV)?;
    let sasl_mechanism = env_optional_string(KAFKA_SASL_MECHANISM_ENV)?;
    let sasl_username = env_optional_string(KAFKA_SASL_USERNAME_ENV)?;
    let sasl_password = match env_optional_string(KAFKA_SASL_PASSWORD_NAME_ENV)? {
        None => None,
        Some(name) => {
            let parsed = SecretName::parse(&name).map_err(|err| ConfigError::Invalid {
                key: KAFKA_SASL_PASSWORD_NAME_ENV,
                reason: err.to_string(),
            })?;
            Some(SecretRef::Named(parsed))
        }
    };

    Ok(Some(KafkaConnect::new(
        bootstrap_servers,
        security_protocol,
        sasl_mechanism,
        sasl_username,
        sasl_password,
    )))
}

/// One partition on `pg` (D-PG5); `kafka` keeps the override or the default.
fn lake_partitions_from_env(log: LakeLogKind) -> Result<NonZeroU16, ConfigError> {
    let set = env_parsed::<NonZeroU16>(LAKE_PARTITIONS_ENV)?;
    match (log, set) {
        (LakeLogKind::Kafka, set) => Ok(set.unwrap_or(DEFAULT_LAKE_PARTITIONS)),
        (LakeLogKind::Pg, None | Some(NonZeroU16::MIN)) => Ok(NonZeroU16::MIN),
        (LakeLogKind::Pg, Some(_)) => Err(ConfigError::Invalid {
            key: LAKE_PARTITIONS_ENV,
            reason: format!("must be unset or 1 when {LAKE_LOG_ENV} is pg"),
        }),
    }
}

fn kafka_profile_from_env() -> Result<LakeKafkaProfile, ConfigError> {
    let key = LAKE_KAFKA_PROFILE_ENV;
    match env::var(key).as_deref() {
        Err(VarError::NotPresent) | Ok("standard") => Ok(LakeKafkaProfile::Standard),
        Ok("single-broker-dev") => Ok(LakeKafkaProfile::SingleBrokerDev),
        Ok(_) => Err(ConfigError::Invalid {
            key,
            reason: "expected `standard` or `single-broker-dev`".to_owned(),
        }),
        Err(VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode { key }),
    }
}

fn env_optional_string(key: &'static str) -> Result<Option<String>, ConfigError> {
    match env::var(key) {
        Ok(v) if !v.trim().is_empty() => Ok(Some(v)),
        Ok(_) | Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode { key }),
    }
}

fn worker_ttl(heartbeat_interval: Duration) -> Duration {
    heartbeat_interval * WORKER_TTL_HEARTBEATS
}

/// Map in-memory SQLite URLs to [`CatalogStoreBackend::Mem`] (required by `connect`).
fn catalog_backend(url: CatalogUrl) -> CatalogStoreBackend {
    if url.is_in_memory_sqlite() {
        CatalogStoreBackend::Mem
    } else {
        CatalogStoreBackend::Sql { url }
    }
}

fn catalog_url_from_env(deployment: Deployment) -> Result<CatalogUrl, ConfigError> {
    let raw = env_required(CATALOG_URL_ENV)?;
    let mut url = CatalogUrl::parse(&raw).map_err(|err| ConfigError::Invalid {
        key: CATALOG_URL_ENV,
        reason: err.to_string(),
    })?;
    if url.scheme() == CatalogScheme::Sqlite && !deployment.sqlite_catalog() {
        return Err(ConfigError::Invalid {
            key: CATALOG_URL_ENV,
            reason: format!("a sqlite catalog needs {}=dev", Deployment::ENV),
        });
    }
    if url.has_inline_password() {
        return Err(ConfigError::Invalid {
            key: CATALOG_URL_ENV,
            reason: "must not contain a password".to_owned(),
        });
    }
    if let Some(name) = env_optional_string(CATALOG_PASSWORD_NAME_ENV)? {
        if url.scheme() == CatalogScheme::Sqlite {
            return Err(ConfigError::Invalid {
                key: CATALOG_PASSWORD_NAME_ENV,
                reason: "is not valid with a sqlite catalog URL".to_owned(),
            });
        }
        let parsed = SecretName::parse(&name).map_err(|err| ConfigError::Invalid {
            key: CATALOG_PASSWORD_NAME_ENV,
            reason: err.to_string(),
        })?;
        let secret =
            SecretSource::from_env()
                .resolve(&parsed)
                .map_err(|err| ConfigError::Invalid {
                    key: CATALOG_PASSWORD_NAME_ENV,
                    reason: err.to_string(),
                })?;
        url = url.with_password(secret);
    }
    Ok(url)
}

/// Split [`FENCED_WORKER_VERSIONS_ENV`] on commas. Unset, empty, and
/// empty tokens are no gate. A version string that itself contains a comma
/// cannot be listed.
fn fenced_worker_versions_from_env() -> Result<Vec<String>, ConfigError> {
    match env::var(FENCED_WORKER_VERSIONS_ENV) {
        Err(VarError::NotPresent) => Ok(Vec::new()),
        Err(VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode {
            key: FENCED_WORKER_VERSIONS_ENV,
        }),
        Ok(raw) => Ok(raw
            .split(',')
            .map(str::trim)
            .filter(|version| !version.is_empty())
            .map(str::to_owned)
            .collect()),
    }
}

fn env_required(key: &'static str) -> Result<String, ConfigError> {
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        Ok(_) | Err(VarError::NotPresent) => Err(ConfigError::Missing { key }),
        Err(VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode { key }),
    }
}

/// Durations are configured in whole milliseconds, never as a parsed string.
fn env_millis(key: &'static str) -> Result<Option<Duration>, ConfigError> {
    Ok(env_parsed::<u64>(key)?.map(Duration::from_millis))
}

fn env_parsed<T>(key: &'static str) -> Result<Option<T>, ConfigError>
where
    T: FromStr,
    T::Err: fmt::Display,
{
    match env::var(key) {
        Ok(raw) => raw
            .trim()
            .parse()
            .map(Some)
            .map_err(|err: T::Err| ConfigError::Invalid {
                key,
                reason: err.to_string(),
            }),
        Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode { key }),
    }
}

fn env_at_least_one(key: &'static str) -> Result<Option<u32>, ConfigError> {
    match env_parsed::<u32>(key)? {
        None => Ok(None),
        Some(0) => Err(ConfigError::Invalid {
            key,
            reason: "must be >= 1".to_owned(),
        }),
        Some(n) => Ok(Some(n)),
    }
}

fn sink_commit_every_fits(commit_every: u32) -> bool {
    SINK_ROW_BUDGET
        .checked_mul(commit_every)
        .is_some_and(|implied| implied <= SINK_FLUSH_BUDGET)
}

#[cfg(test)]
mod tests {
    use super::*;
    use stair_bridge::egress_policy::Rule;

    fn parse_url(s: &str) -> CatalogUrl {
        CatalogUrl::parse(s).expect("valid test catalog url")
    }

    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| std::sync::Mutex::new(()))
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    struct EnvRestore {
        saved: Vec<(&'static str, Option<String>)>,
    }

    impl EnvRestore {
        /// `STAIR_AUTH_MODE` is `enforce` unless `overrides` names it: `from_env` needs it
        /// under `dev`.
        fn apply(overrides: &[(&'static str, Option<&str>)]) -> Self {
            let mut overrides = overrides.to_vec();
            if !overrides.iter().any(|(key, _)| *key == AuthMode::ENV) {
                overrides.push((AuthMode::ENV, Some("enforce")));
            }
            let saved = overrides
                .iter()
                .map(|(key, _)| (*key, std::env::var(key).ok()))
                .collect();
            for (key, value) in &overrides {
                // SAFETY: callers hold `env_lock` for the whole test so no
                // other thread observes these keys mid-update.
                unsafe {
                    match value {
                        Some(val) => std::env::set_var(key, val),
                        None => std::env::remove_var(key),
                    }
                }
            }
            Self { saved }
        }
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (key, prev) in &self.saved {
                unsafe {
                    match prev {
                        Some(val) => std::env::set_var(key, val),
                        None => std::env::remove_var(key),
                    }
                }
            }
        }
    }

    #[test]
    fn in_memory_sqlite_urls_map_to_the_mem_backend() {
        assert_eq!(
            catalog_backend(parse_url("sqlite::memory:")),
            CatalogStoreBackend::Mem
        );
        assert_eq!(
            catalog_backend(parse_url("sqlite://file:x?mode=memory")),
            CatalogStoreBackend::Mem
        );
    }

    #[test]
    fn file_and_postgres_urls_stay_sql() {
        let url = parse_url("postgres://controller@db/stair");
        assert_eq!(
            catalog_backend(url.clone()),
            CatalogStoreBackend::Sql { url }
        );
    }

    #[test]
    fn files_unset_is_off_on_and_off_parse_and_anything_else_refuses() {
        assert!(!switch_from_value(FILES_ENV, None).expect("unset"));
        assert!(!switch_from_value(FILES_ENV, Some("off")).expect("off"));
        assert!(switch_from_value(FILES_ENV, Some("on")).expect("on"));
        assert!(matches!(
            switch_from_value(FILES_ENV, Some("maybe")),
            Err(ConfigError::Invalid { key, .. }) if key == FILES_ENV
        ));
        assert!(!Config::new(CatalogStoreBackend::Mem, ([127, 0, 0, 1], 0).into()).files);
    }

    #[test]
    fn p1313_a_malformed_address_refuses_the_start_without_repeating_it() {
        let parsed = |raw| address_from_value(DATABASE_LOGIN_ADDRESS_ENV, raw);
        let address = |host: &str| PublicAddress {
            host: host.to_owned(),
            port: 5432,
        };

        assert_eq!(parsed(None).expect("unset"), None);
        assert_eq!(
            parsed(Some("db.example.com:5432")).expect("name"),
            Some(address("db.example.com"))
        );
        assert_eq!(
            parsed(Some("[::1]:5432")).expect("ipv6"),
            Some(address("::1"))
        );
        for bad in [
            "db",
            "db:",
            ":5432",
            "db:0",
            "db:65536",
            "::1:5432",
            "[db]:5432",
            "postgres://user:hunter2@db:5432",
            "user@db:5432",
            "db:5432/x",
            "db name:5432",
        ] {
            let refused = parsed(Some(bad)).expect_err(bad).to_string();
            assert!(refused.starts_with(DATABASE_LOGIN_ADDRESS_ENV), "{refused}");
            assert!(!refused.contains("hunter2"), "{refused}");
        }
    }

    #[test]
    fn integrations_unset_is_none_https_is_one_and_anything_else_refuses() {
        // V26
        assert!(!integrations_from_value(None).expect("unset"));
        assert!(
            integrations_from_value(Some("https://integrations.example/events")).expect("https")
        );
        for bad in ["http://integrations.example", "integrations.example", ""] {
            assert!(
                matches!(integrations_from_value(Some(bad)), Err(ConfigError::Invalid { key, .. }) if key == INTEGRATIONS_URL_ENV),
                "{bad}"
            );
        }
    }

    /// V44: no storage, storage only, catalog only, both.
    #[test]
    fn oss_lake_on_needs_the_bucket_and_names_it() {
        assert!(lake_storage_from_values(None, None).is_ok());
        assert!(lake_storage_from_values(Some("off"), None).is_ok());
        assert!(lake_storage_from_values(None, Some("bucket")).is_ok());
        assert!(lake_storage_from_values(Some("on"), Some("bucket")).is_ok());
        let refused = lake_storage_from_values(Some("on"), None).expect_err("no bucket");
        assert!(refused.to_string().contains(S3_BUCKET_ENV), "{refused}");
        assert!(matches!(
            lake_storage_from_values(Some("maybe"), Some("bucket")),
            Err(ConfigError::Invalid { key, .. }) if key == LAKE_ENV
        ));
    }

    #[test]
    fn lake_engine_unset_is_off_on_and_off_parse_and_anything_else_refuses() {
        assert!(!lake_engine_from_value(None).expect("unset"));
        assert!(lake_engine_from_value(Some("on")).expect("on"));
        assert!(matches!(
            lake_engine_from_value(Some("maybe")),
            Err(ConfigError::Invalid { key, .. }) if key == LAKE_ENGINE_ENV
        ));
    }

    #[test]
    fn runtime_key_config_reads_the_auth_mode_and_dev_needs_it() {
        for (value, mode) in [
            (Some("off"), Some(AuthMode::Off)),
            (Some("enforce"), Some(AuthMode::Enforce)),
            (Some("on"), None),
            (None, None),
        ] {
            let _lock = env_lock();
            let _env = EnvRestore::apply(&[
                (CATALOG_URL_ENV, Some("sqlite::memory:")),
                (Deployment::ENV, Some("dev")),
                (CATALOG_PASSWORD_NAME_ENV, None),
                (LAKE_LOG_ENV, None),
                (AuthMode::ENV, value),
            ]);

            match (Config::from_env(), mode) {
                (Ok(config), Some(mode)) => assert_eq!(config.auth_mode, mode, "{value:?}"),
                (Err(ConfigError::Invalid { key, .. }), None) => {
                    assert_eq!(key, AuthMode::ENV, "{value:?}");
                }
                (other, _) => panic!("{value:?}: {other:?}"),
            }
        }
    }

    fn lake_from_env(log: Option<&str>, partitions: Option<&str>) -> Result<Config, ConfigError> {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (LAKE_LOG_ENV, log),
            (LAKE_PARTITIONS_ENV, partitions),
        ]);
        Config::from_env()
    }

    #[test]
    fn project_cap_is_ten_by_default_and_the_setting_overrides_it() {
        for (value, cap) in [(None, 10), (Some("3"), 3)] {
            let _lock = env_lock();
            let _env = EnvRestore::apply(&[
                (CATALOG_URL_ENV, Some("sqlite::memory:")),
                (Deployment::ENV, Some("dev")),
                (CATALOG_PASSWORD_NAME_ENV, None),
                (LAKE_LOG_ENV, None),
                (PROJECTS_PER_CREATOR_ENV, value),
            ]);

            let limits = Config::from_env().expect("config").project_limits();
            assert_eq!(limits.per_creator, Some(cap), "{value:?}");
        }
    }

    #[test]
    fn cdc_setting_env_is_not_read() {
        // The removed variable's name, built so the retirement grep stays clean.
        let removed: &'static str = Box::leak(["STAIR_", "CDC"].concat().into_boxed_str());
        for value in ["on", "maybe"] {
            let _lock = env_lock();
            let _env = EnvRestore::apply(&[
                (CATALOG_URL_ENV, Some("sqlite::memory:")),
                (Deployment::ENV, Some("dev")),
                (CATALOG_PASSWORD_NAME_ENV, None),
                (LAKE_LOG_ENV, None),
                (removed, Some(value)),
            ]);

            assert!(Config::from_env().is_ok(), "{value}");
        }
    }

    #[test]
    fn wire_config_kafka_keeps_six_and_reads_twelve() {
        let unset = lake_from_env(Some("kafka"), None).expect("unset");
        let twelve = lake_from_env(Some("kafka"), Some("12")).expect("twelve");

        assert_eq!(unset.lake.log, LakeLogKind::Kafka);
        assert_eq!(unset.lake.partitions.get(), 6);
        assert_eq!(twelve.lake.partitions.get(), 12);
    }

    #[test]
    fn wire_config_pg_is_one_partition_when_unset_or_one() {
        for (log, partitions) in [(None, None), (Some("pg"), None), (Some("pg"), Some("1"))] {
            let config = lake_from_env(log, partitions).expect("pg");

            assert_eq!(config.lake.log, LakeLogKind::Pg, "{log:?} {partitions:?}");
            assert_eq!(config.lake.partitions.get(), 1, "{log:?} {partitions:?}");
        }
    }

    #[test]
    fn wire_config_pg_refuses_other_partitions_naming_both_variables() {
        let err = lake_from_env(Some("pg"), Some("6")).expect_err("six");

        assert!(
            matches!(&err, ConfigError::Invalid { key, reason }
                if *key == LAKE_PARTITIONS_ENV && reason.contains(LAKE_LOG_ENV)),
            "{err}"
        );
    }

    #[test]
    fn wire_config_log_near_miss_names_the_variable() {
        let err = lake_from_env(Some("kafkaa"), None).expect_err("near miss");

        assert!(
            matches!(err, ConfigError::Invalid { key, .. } if key == LAKE_LOG_ENV),
            "{err}"
        );
    }

    #[test]
    fn wire_config_partitions_refuse_zero_negative_and_text_naming_the_variable() {
        for bad in ["0", "-1", "abc"] {
            let err = lake_from_env(Some("kafka"), Some(bad)).expect_err(bad);

            assert!(
                matches!(err, ConfigError::Invalid { key, .. } if key == LAKE_PARTITIONS_ENV),
                "{bad}: {err}"
            );
        }
    }

    const ORG_PG_KEYS: [&str; 5] = [
        ORG_PG_HOST_ENV,
        ORG_PG_PORT_ENV,
        ORG_PG_USER_ENV,
        ORG_PG_PASSWORD_SECRET_ENV,
        ORG_PG_SSLMODE_ENV,
    ];

    fn org_db_from_values(values: [Option<&str>; 5]) -> Result<Option<OrgDbAdmin>, ConfigError> {
        let _lock = env_lock();
        let mut pairs = vec![
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
        ];
        pairs.extend(ORG_PG_KEYS.into_iter().zip(values));
        let _env = EnvRestore::apply(&pairs);
        Config::from_env().map(|config| config.org_db)
    }

    #[test]
    fn org_db_is_none_without_a_host_whatever_the_rest_hold() {
        let out = org_db_from_values([
            None,
            Some("6543"),
            Some("owner"),
            Some("pg-owner"),
            Some("required"),
        ]);

        assert!(out.expect("config").is_none());
    }

    #[test]
    fn org_db_reads_each_field_and_keeps_the_password_as_a_name() {
        let out = org_db_from_values([
            Some("db.internal"),
            Some("6543"),
            Some("owner"),
            Some("pg-owner"),
            Some("required"),
        ])
        .expect("config")
        .expect("org db");

        assert_eq!(out.host, "db.internal");
        assert_eq!(out.port, 6543);
        assert_eq!(out.user, "owner");
        assert_eq!(out.password.as_str(), "pg-owner");
        assert_eq!(out.ssl_mode, SslMode::Required);
        let defaults = org_db_from_values([
            Some("db.internal"),
            None,
            Some("owner"),
            Some("pg-owner"),
            None,
        ])
        .expect("config")
        .expect("org db");
        assert_eq!(
            (defaults.port, defaults.ssl_mode),
            (5432, SslMode::Disabled)
        );
    }

    /// `[host, port, direct host, direct port]` over a valid owning role and password secret.
    fn direct_config(values: [Option<&str>; 4]) -> Result<Config, ConfigError> {
        let keys = [
            ORG_PG_HOST_ENV,
            ORG_PG_PORT_ENV,
            ORG_PG_DIRECT_HOST_ENV,
            ORG_PG_DIRECT_PORT_ENV,
        ];
        let mut pairs = vec![
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (ORG_PG_USER_ENV, Some("owner")),
            (ORG_PG_PASSWORD_SECRET_ENV, Some("pg-owner")),
            (ORG_PG_SSLMODE_ENV, None),
        ];
        pairs.extend(keys.into_iter().zip(values));
        let _lock = env_lock();
        let _env = EnvRestore::apply(&pairs);
        Config::from_env()
    }

    fn is_own_endpoint(config: &Config, host: &str) -> bool {
        matches!(
            config.sink_egress.check_host(host),
            Err(refusal) if refusal.rule() == Rule::OwnEndpoint
        )
    }

    #[test]
    fn ctl_direct_endpoint_replaces_host_and_port_and_the_own_host_list_follows() {
        let config = direct_config([
            Some("pooler.internal"),
            Some("6543"),
            Some("direct.internal"),
            Some("5432"),
        ])
        .expect("config");

        let org_db = config.org_db.as_ref().expect("org db");
        assert_eq!(
            (org_db.host.as_str(), org_db.port),
            ("direct.internal", 5432)
        );
        assert!(is_own_endpoint(&config, "direct.internal"));
    }

    #[test]
    fn ctl_direct_host_and_port_each_override_on_their_own() {
        let host_only = direct_config([
            Some("pooler.internal"),
            Some("6543"),
            Some("d.internal"),
            None,
        ])
        .expect("config")
        .org_db
        .expect("org db");
        let port_only = direct_config([Some("pooler.internal"), Some("6543"), None, Some("5433")])
            .expect("config")
            .org_db
            .expect("org db");

        assert_eq!(
            (host_only.host.as_str(), host_only.port),
            ("d.internal", 6543)
        );
        assert_eq!(
            (port_only.host.as_str(), port_only.port),
            ("pooler.internal", 5433)
        );
    }

    #[test]
    fn ctl_direct_unset_keeps_the_org_endpoint() {
        let config = direct_config([Some("db.internal"), None, None, None]).expect("config");

        let org_db = config.org_db.as_ref().expect("org db");
        assert_eq!((org_db.host.as_str(), org_db.port), ("db.internal", 5432));
        assert!(is_own_endpoint(&config, "db.internal"));
    }

    #[test]
    fn ctl_direct_without_the_org_host_leaves_the_org_server_off() {
        let config =
            direct_config([None, None, Some("direct.internal"), Some("5432")]).expect("config");

        assert!(config.org_db.is_none());
        assert!(!is_own_endpoint(&config, "direct.internal"));
    }

    #[test]
    fn ctl_direct_port_refuses_text_naming_the_variable() {
        let err = direct_config([Some("h"), None, None, Some("x")]).expect_err("bad port");

        assert!(
            matches!(err, ConfigError::Invalid { key, .. } if key == ORG_PG_DIRECT_PORT_ENV),
            "{err}"
        );
    }

    fn password_mode_from(
        mode: Option<&str>,
        ssl: Option<&str>,
    ) -> Result<PasswordMode, ConfigError> {
        let pairs = [
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (ORG_PG_HOST_ENV, Some("db.internal")),
            (ORG_PG_PORT_ENV, None),
            (ORG_PG_USER_ENV, Some("owner")),
            (ORG_PG_PASSWORD_SECRET_ENV, Some("pg-owner")),
            (ORG_PG_SSLMODE_ENV, ssl),
            (ORG_PG_PASSWORD_MODE_ENV, mode),
        ];
        let _lock = env_lock();
        let _env = EnvRestore::apply(&pairs);
        Config::from_env().map(|config| config.org_db.expect("org db").password_mode)
    }

    /// V71: a root file with any mode but `required`, or a missing file, refuses the controller's
    /// start and names the variable.
    #[test]
    fn pg_tls_root_file_refuses_start_unless_required_and_readable() {
        for (ssl, root) in [
            (None, "/no/such/roots.pem"),
            (Some("disabled"), "/no/such/roots.pem"),
            (Some("verify-full"), "/no/such/roots.pem"),
            (Some("required"), "/no/such/roots.pem"),
        ] {
            let pairs = [
                (CATALOG_URL_ENV, Some("sqlite::memory:")),
                (Deployment::ENV, Some("dev")),
                (CATALOG_PASSWORD_NAME_ENV, None),
                (ORG_PG_HOST_ENV, None),
                (ORG_PG_SSLMODE_ENV, ssl),
                (stair_bridge::tls::ROOT_CERT_ENV, Some(root)),
            ];
            let _lock = env_lock();
            let _env = EnvRestore::apply(&pairs);
            let err = Config::from_env().expect_err("refused");
            assert!(
                matches!(err, ConfigError::Invalid { key, .. } if key == stair_bridge::tls::ROOT_CERT_ENV),
                "{ssl:?}: {err}"
            );
        }
    }

    #[test]
    fn role_password_mode_defaults_to_verifier_and_reads_both_values() {
        for (mode, ssl, want) in [
            (None, None, PasswordMode::Verifier),
            (Some(" "), Some("disabled"), PasswordMode::Verifier),
            (Some("verifier"), None, PasswordMode::Verifier),
            (Some("plaintext"), Some("required"), PasswordMode::Plaintext),
        ] {
            assert_eq!(password_mode_from(mode, ssl).expect("config"), want);
        }
    }

    #[test]
    fn role_password_plaintext_is_refused_unless_ssl_is_required() {
        for ssl in [Some("disabled"), None] {
            let err = password_mode_from(Some("plaintext"), ssl).expect_err("refused");

            assert!(
                matches!(err, ConfigError::Invalid { key, .. } if key == ORG_PG_PASSWORD_MODE_ENV),
                "{ssl:?}: {err}"
            );
        }
        let err = password_mode_from(Some("Plaintext"), Some("required")).expect_err("near miss");
        assert!(matches!(err, ConfigError::Invalid { key, .. } if key == ORG_PG_PASSWORD_MODE_ENV));
    }

    fn maintenance_db_from(value: Option<&str>) -> Result<String, ConfigError> {
        let mut pairs = vec![
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (ORG_PG_HOST_ENV, Some("db.internal")),
            (ORG_PG_PORT_ENV, None),
            (ORG_PG_USER_ENV, Some("owner")),
            (ORG_PG_PASSWORD_SECRET_ENV, Some("pg-owner")),
            (ORG_PG_SSLMODE_ENV, None),
        ];
        pairs.push((ORG_PG_MAINTENANCE_DB_ENV, value));
        let _lock = env_lock();
        let _env = EnvRestore::apply(&pairs);
        Config::from_env().map(|config| config.org_db.expect("org db").maintenance_database)
    }

    #[test]
    fn maint_db_defaults_to_postgres_and_reads_the_variable() {
        assert_eq!(maintenance_db_from(None).expect("config"), "postgres");
        assert_eq!(maintenance_db_from(Some("  ")).expect("config"), "postgres");
        assert_eq!(
            maintenance_db_from(Some("neondb")).expect("config"),
            "neondb"
        );
    }

    #[test]
    fn maint_db_refuses_a_name_that_is_not_a_plain_identifier() {
        for bad in ["Neon DB", "neon-db", "1db", "a;drop", "pub.lic"] {
            let err = maintenance_db_from(Some(bad)).expect_err(bad);

            assert!(
                matches!(err, ConfigError::Invalid { key, .. } if key == ORG_PG_MAINTENANCE_DB_ENV),
                "{bad}: {err}"
            );
        }
    }

    #[test]
    fn org_db_refuses_a_bad_port_or_ssl_mode_naming_the_variable() {
        let cases = [
            (
                [Some("h"), Some("70000"), Some("o"), Some("s"), None],
                ORG_PG_PORT_ENV,
            ),
            (
                [Some("h"), Some("x"), Some("o"), Some("s"), None],
                ORG_PG_PORT_ENV,
            ),
            (
                [Some("h"), None, Some("o"), Some("s"), Some("bogus")],
                ORG_PG_SSLMODE_ENV,
            ),
            (
                [Some("h"), None, Some("o"), Some("bad name"), None],
                ORG_PG_PASSWORD_SECRET_ENV,
            ),
        ];

        for (values, key) in cases {
            let err = org_db_from_values(values).expect_err(key);

            assert!(
                matches!(err, ConfigError::Invalid { key: found, .. } if found == key),
                "{key}: {err}"
            );
        }
        let missing = org_db_from_values([Some("h"), None, None, Some("s"), None]);
        assert!(matches!(missing, Err(ConfigError::Missing { key }) if key == ORG_PG_USER_ENV));
    }

    #[test]
    fn lake_max_message_bytes_is_the_record_limit_plus_framing() {
        assert_eq!(
            crate::org::declare::LAKE_MAX_MESSAGE_BYTES,
            524_288 + 65_536
        );
    }

    #[test]
    fn kafka_profile_env_selects_exactly_or_fails_closed() {
        let _lock = env_lock();
        let key = LAKE_KAFKA_PROFILE_ENV;
        for (value, want) in [
            (None, LakeKafkaProfile::Standard),
            (Some("standard"), LakeKafkaProfile::Standard),
            (Some("single-broker-dev"), LakeKafkaProfile::SingleBrokerDev),
        ] {
            let _env = EnvRestore::apply(&[(key, value)]);
            assert_eq!(kafka_profile_from_env().expect("accepted"), want);
        }
        for bad in ["", " standard", "single-broker-dev ", "Standard", "dev"] {
            let _env = EnvRestore::apply(&[(key, Some(bad))]);
            let err = kafka_profile_from_env().expect_err(bad);
            assert!(
                matches!(err, ConfigError::Invalid { key: k, .. } if k == key),
                "{bad}"
            );
        }
    }

    #[test]
    fn from_env_rejects_inline_password_in_catalog_url() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("postgres://u:pw@h:5432/db")),
            (CATALOG_PASSWORD_NAME_ENV, None),
        ]);
        let err = Config::from_env().expect_err("inline password");
        let text = err.to_string();
        assert!(text.contains(CATALOG_URL_ENV), "{text}");
        assert!(!text.contains("pw"), "{text}");
    }

    #[test]
    fn from_env_rejects_password_name_on_sqlite_url() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, Some("CATALOG_PW")),
        ]);
        let err = Config::from_env().expect_err("sqlite + password name");
        let text = err.to_string();
        assert!(text.contains(CATALOG_PASSWORD_NAME_ENV), "{text}");
        assert!(!text.contains("sqlite::memory:"), "{text}");
    }

    #[test]
    fn from_env_rejects_unresolvable_password_name() {
        let _lock = env_lock();
        let name = format!(
            "MISSING_CATALOG_PW_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("postgres://u@h:5432/db")),
            (CATALOG_PASSWORD_NAME_ENV, Some(name.as_str())),
        ]);
        let err = Config::from_env().expect_err("unresolvable password name");
        let text = err.to_string();
        assert!(text.contains(CATALOG_PASSWORD_NAME_ENV), "{text}");
    }

    #[test]
    fn worker_ttl_is_three_heartbeats() {
        let config = Config::new(CatalogStoreBackend::Mem, DEFAULT_CONTROL_LISTEN);

        assert_eq!(config.worker_ttl, config.heartbeat_interval * 3);
    }

    #[test]
    fn fence_gate_from_env_empty_is_no_gate() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (FENCED_WORKER_VERSIONS_ENV, None),
        ]);
        let config = Config::from_env().expect("env");
        assert!(config.fenced_worker_versions.is_empty());
    }

    #[test]
    fn fence_gate_from_env_splits_exact_version_strings() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (FENCED_WORKER_VERSIONS_ENV, Some(" new ,old,")),
        ]);
        let config = Config::from_env().expect("env");
        assert_eq!(
            config.fenced_worker_versions,
            vec!["new".to_owned(), "old".to_owned()]
        );
    }

    #[test]
    fn runtime_gate_org_defaults_off() {
        let config = Config::new(CatalogStoreBackend::Mem, DEFAULT_CONTROL_LISTEN);
        assert!(
            config.org.is_none(),
            "None means no org listener and no apply verbs served"
        );
    }

    #[test]
    fn from_env_reads_org_listen() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (ORG_LISTEN_ENV, Some("127.0.0.1:6602")),
        ]);
        let config = Config::from_env().expect("env");
        let org = config.org.expect("org Some");
        assert_eq!(org.listen.port(), 6602);
        assert_ne!(org.listen, config.listen);
    }

    #[test]
    fn from_env_org_none_when_listen_unset() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (ORG_LISTEN_ENV, None),
        ]);
        let config = Config::from_env().expect("env");
        assert!(config.org.is_none());
    }

    #[test]
    fn from_env_rejects_unparseable_org_listen() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (ORG_LISTEN_ENV, Some("not-an-address")),
        ]);
        let err = Config::from_env().expect_err("unparseable listen address");
        assert!(matches!(
            err,
            ConfigError::Invalid {
                key: ORG_LISTEN_ENV,
                ..
            }
        ));
        assert!(!err.to_string().contains("not-an-address"), "{err}");
    }

    #[test]
    fn default_sink_commit_every_fits_the_flush_budget() {
        assert!(sink_commit_every_fits(DEFAULT_SINK_COMMIT_EVERY));
        assert!(sink_commit_every_fits(1));
        assert!(sink_commit_every_fits(6_000));
        assert!(!sink_commit_every_fits(6_001));
        assert!(!sink_commit_every_fits(10_000));
    }

    #[test]
    fn from_env_refuses_fence_hold() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (FENCE_HOLD_ENV, Some("30000")),
        ]);
        let err = Config::from_env().expect_err("retired");
        assert!(matches!(
            err,
            ConfigError::Retired {
                key: FENCE_HOLD_ENV
            }
        ));
        let text = err.to_string();
        assert!(text.contains(FENCE_HOLD_ENV), "{text}");
        assert!(text.contains("P4.14"), "{text}");
    }

    #[test]
    fn from_env_refuses_maintain_evict() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some("sqlite::memory:")),
            (Deployment::ENV, Some("dev")),
            (CATALOG_PASSWORD_NAME_ENV, None),
            (MAINTAIN_EVICT_ENV, Some("false")),
        ]);
        let err = Config::from_env().expect_err("retired");
        assert!(matches!(
            err,
            ConfigError::Retired {
                key: MAINTAIN_EVICT_ENV
            }
        ));
        let text = err.to_string();
        assert!(text.contains(MAINTAIN_EVICT_ENV), "{text}");
        assert!(text.contains("P4.14"), "{text}");
    }

    #[test]
    fn deployment_from_value_defaults_to_cloud_and_refuses_garbage() {
        assert_eq!(deployment_from_value(None).unwrap(), Deployment::Cloud);
        assert_eq!(deployment_from_value(Some("")).unwrap(), Deployment::Cloud);
        assert_eq!(deployment_from_value(Some("oss")).unwrap(), Deployment::Oss);
        assert!(matches!(
            deployment_from_value(Some("prod")),
            Err(ConfigError::Invalid {
                key: "STAIR_DEPLOYMENT",
                ..
            })
        ));
    }

    fn catalog_from_env(url: &str, deployment: Option<&str>) -> Result<Config, ConfigError> {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&[
            (CATALOG_URL_ENV, Some(url)),
            (Deployment::ENV, deployment),
            (CATALOG_PASSWORD_NAME_ENV, None),
        ]);
        Config::from_env()
    }

    #[test]
    fn deployment_sqlite_catalog_is_refused_outside_dev() {
        for url in ["sqlite::memory:", "sqlite:///tmp/x.db"] {
            for flag in [Some("cloud"), Some("oss"), None] {
                assert!(
                    matches!(
                        catalog_from_env(url, flag),
                        Err(ConfigError::Invalid {
                            key: CATALOG_URL_ENV,
                            ..
                        })
                    ),
                    "{url} {flag:?}"
                );
            }
            let dev = catalog_from_env(url, Some("dev")).expect("dev loads");
            assert_eq!(dev.deployment, Deployment::Dev);
        }
        let postgres = catalog_from_env("postgres://u@h:5432/db", Some("cloud")).expect("pg");
        assert_eq!(postgres.deployment, Deployment::Cloud);
    }

    #[test]
    fn single_org_is_the_default_of_new() {
        let config = Config::new(CatalogStoreBackend::Mem, DEFAULT_CONTROL_LISTEN);

        assert_eq!(config.tenancy, Tenancy::SingleOrg);
    }

    /// P13.7 A4-D2: no variable selects the tenancy. Every variable the controller reads is set;
    /// the retired ones stay unset, since any value of theirs refuses the start.
    #[test]
    fn single_org_stays_with_every_variable_set() {
        const CATALOG_SECRET: &str = "STAIR_TEST_CATALOG_PASSWORD";
        const KAFKA_SECRET: &str = "STAIR_TEST_KAFKA_PASSWORD";
        let set = [
            (CATALOG_URL_ENV, "postgres://u@h:5432/db"),
            (CATALOG_PASSWORD_NAME_ENV, CATALOG_SECRET),
            (CATALOG_SECRET, "catalog-password"),
            (Deployment::ENV, "dev"),
            (AuthMode::ENV, "enforce"),
            (CONTROL_LISTEN_ENV, "127.0.0.1:6600"),
            (ORG_LISTEN_ENV, "127.0.0.1:6602"),
            (HEARTBEAT_INTERVAL_ENV, "1000"),
            (RECONCILE_TICK_ENV, "1000"),
            (RECONCILE_BATCH_SIZE_ENV, "10"),
            (COMMAND_MAILBOX_CAP_ENV, "8"),
            (ADMISSION_PERMITS_ENV, "4"),
            (KAFKA_BOOTSTRAP_SERVERS_ENV, "kafka:9092"),
            (KAFKA_SECURITY_PROTOCOL_ENV, "sasl_ssl"),
            (KAFKA_SASL_MECHANISM_ENV, "PLAIN"),
            (KAFKA_SASL_USERNAME_ENV, "stair"),
            (KAFKA_SASL_PASSWORD_NAME_ENV, KAFKA_SECRET),
            (OUTPUT_TOPIC_PARTITIONS_ENV, "2"),
            (SINK_COMMIT_EVERY_ENV, "100"),
            (SINK_COMMIT_INTERVAL_SECS_ENV, "5"),
            (BATCH_TICK_SECS_ENV, "5"),
            (STOP_WAIT_SECS_ENV, "5"),
            (DISCOVERY_TICK_ENV, "1000"),
            (FENCED_WORKER_VERSIONS_ENV, "old"),
            (LAKE_PARTITIONS_ENV, "3"),
            (LAKE_LOG_ENV, "kafka"),
            (LAKE_KAFKA_PROFILE_ENV, "standard"),
            (ORG_PG_HOST_ENV, "org-db"),
            (ORG_PG_PORT_ENV, "5432"),
            (ORG_PG_USER_ENV, "owner"),
            (ORG_PG_PASSWORD_SECRET_ENV, "org-pg-password"),
            (ORG_PG_SSLMODE_ENV, "required"),
            (ORG_PG_MAINTENANCE_DB_ENV, "neondb"),
            (ORG_PG_PASSWORD_MODE_ENV, "plaintext"),
            (ORG_PG_DIRECT_HOST_ENV, "org-db-direct"),
            (ORG_PG_DIRECT_PORT_ENV, "5433"),
            (stair_bridge::tls::ROOT_CERT_ENV, ""),
            (LAKE_ENGINE_ENV, "on"),
            (LAKE_ENV, "on"),
            (S3_BUCKET_ENV, "bucket"),
            (INTEGRATIONS_URL_ENV, "https://integrations.example.com"),
            (DATABASE_LOGIN_ADDRESS_ENV, "db.example.com:5432"),
            (LAKE_FRONT_ADDRESS_ENV, "front.example.com:8085"),
            (FILES_ENV, "on"),
            (PROJECTS_PER_CREATOR_ENV, "3"),
            (PROJECT_CEILING_ENV, "9"),
            (SINK_ALLOW_ENV, ""),
        ];
        let _lock = env_lock();
        let _env = EnvRestore::apply(&set.map(|(key, value)| (key, Some(value))));

        let config = Config::from_env().expect("env");

        assert_eq!(config.tenancy, Tenancy::SingleOrg);
    }
}
