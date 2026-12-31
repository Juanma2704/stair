// SPDX-License-Identifier: Apache-2.0
//! `PgLog`: the Postgres and S3 Stair Log backend (PHASE12_PGLOG program § 1.2).
//!
//! One `PgLog` serves one org database. The log tables live in `stair_meta`;
//! payloads over the inline limit live in S3. `append` acks after `COMMIT` (D-PG2).

mod admin;
mod append;
mod frame;
mod objects;
mod position;
mod read;
mod saved;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use opendal::Operator;
use stair_log::{
    AppendError, Appended, ConsumerId, LogAdmin, LogAppend, LogError, LogRead, LogRecord,
    Partition, Position, ReadFrom, RecordStream, StreamId,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::postgres::{PgConfig, PgSession};
use crate::retry::RetryHint;
use crate::s3::S3Storage;
use crate::secret::SecretSource;
use crate::write::WriteError;

/// Longest an append may take before it is `Unavailable` or `OutcomeUnknown` (LT-L4).
pub(crate) const APPEND_DEADLINE: Duration = Duration::from_secs(10);
/// How long a reader with no new rows sleeps before it polls again (D4).
pub(crate) const POLL_INTERVAL: Duration = Duration::from_secs(1);
/// How long a reader with no new rows sleeps while its last records came within
/// [`BUSY_POLL_WINDOW`] (AW-2).
pub(crate) const BUSY_POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How long after a poll that found records the reader keeps [`BUSY_POLL_INTERVAL`] (AW-2).
pub(crate) const BUSY_POLL_WINDOW: Duration = Duration::from_secs(10);
/// Entries one read poll fetches.
pub(crate) const READ_BATCH_ENTRIES: i64 = 256;
/// An inline entry younger than this is never drained.
pub(crate) const DRAIN_MIN_AGE: Duration = Duration::from_secs(60);
/// Bytes one drain segment aims for.
pub(crate) const SEGMENT_TARGET_BYTES: usize = 8 * 1024 * 1024;
/// An unreferenced object younger than this is never swept.
pub(crate) const ORPHAN_GRACE: Duration = Duration::from_secs(60 * 60);
/// Least time between two orphan sweeps of one stream.
pub(crate) const ORPHAN_SWEEP_EVERY: Duration = Duration::from_secs(10 * 60);
/// The oldest kept entry older than this raises the held-log alarm.
pub(crate) const HELD_ALARM_AGE: Duration = Duration::from_secs(60 * 60);
/// U-1 record limit (`stair_codec::MAX_RECORD_BYTES`; the bridge does not depend on the codec).
const MAX_RECORD_BYTES: usize = 524_288;

const _: () = assert!(ORPHAN_GRACE.as_secs() > APPEND_DEADLINE.as_secs());

const APPENDER_NAME: &str = "stair-pglog-appender";
const SESSION_NAME: &str = "stair-pglog-session";
const REQUEST_BUFFER: usize = 1024;
const LOG_TABLES: i64 = 5;
const PRESENT_TABLES: &str = "\
SELECT count(*) FROM pg_catalog.pg_class AS c \
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
WHERE n.nspname = 'stair_meta' AND c.relkind = 'r' \
  AND c.relname IN ('log_stream', 'log_counter', 'log_file', 'log_entry', 'log_progress')";

const DEFAULT_INLINE_BYTES: u32 = 4096;
const DEFAULT_INLINE_CAP_BYTES: u64 = 1024 * 1024;

/// Settings of one org's `PgLog`.
#[derive(Clone, Debug)]
pub struct PgLogConfig {
    /// The org database.
    pub database: PgConfig,
    /// Payload bucket, shared by every org of the deployment.
    pub bucket: String,
    /// Key prefix inside the bucket; object keys start with it.
    pub prefix: String,
    /// Region, endpoint, path style and credentials.
    pub objects: S3Storage,
    /// D-PG3: an append under this many bytes is stored inline. `0` means pointers only.
    pub inline_max_bytes: u32,
    /// D-PG3: inline bytes one partition may hold.
    pub inline_cap_bytes: u64,
}

impl PgLogConfig {
    /// Reads the S3 settings and the two inline caps from `STAIR_PGLOG_*`;
    /// `database` comes from the caller. Credentials come from the ambient chain.
    ///
    /// # Errors
    ///
    /// [`PgLogError::Config`] for a missing or empty bucket or prefix, a cap that does not parse,
    /// or a `STAIR_PGLOG_PATH_STYLE` that is not `true` or `false`.
    pub fn from_env(database: PgConfig, _secrets: &SecretSource) -> Result<Self, PgLogError> {
        Self::from_lookup(database, |key| std::env::var(key).ok())
    }

    fn from_lookup(
        database: PgConfig,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, PgLogError> {
        let required = |key: &'static str| {
            lookup(key)
                .filter(|value| !value.is_empty())
                .ok_or(PgLogError::Config(key))
        };
        let optional = |key: &str| lookup(key).filter(|value| !value.is_empty());
        Ok(Self {
            database,
            bucket: required("STAIR_PGLOG_BUCKET")?,
            prefix: required("STAIR_PGLOG_PREFIX")?,
            objects: S3Storage {
                region: optional("STAIR_PGLOG_REGION"),
                endpoint: optional("STAIR_PGLOG_ENDPOINT"),
                path_style: parse_bool(lookup("STAIR_PGLOG_PATH_STYLE"), "STAIR_PGLOG_PATH_STYLE")?,
                credentials: None,
            },
            inline_max_bytes: parse_number(
                lookup("STAIR_PGLOG_INLINE_BYTES"),
                "STAIR_PGLOG_INLINE_BYTES",
            )?
            .unwrap_or(DEFAULT_INLINE_BYTES),
            inline_cap_bytes: parse_number(
                lookup("STAIR_PGLOG_INLINE_CAP_BYTES"),
                "STAIR_PGLOG_INLINE_CAP_BYTES",
            )?
            .unwrap_or(DEFAULT_INLINE_CAP_BYTES),
        })
    }
}

fn parse_number<T: std::str::FromStr>(
    value: Option<String>,
    key: &'static str,
) -> Result<Option<T>, PgLogError> {
    value
        .map(|text| text.parse().map_err(|_| PgLogError::Config(key)))
        .transpose()
}

/// Unset is `false`; only `true` and `false` parse.
fn parse_bool(value: Option<String>, key: &'static str) -> Result<bool, PgLogError> {
    Ok(parse_number(value, key)?.unwrap_or(false))
}

/// Why a `PgLog` could not be built.
#[derive(Debug, thiserror::Error)]
pub enum PgLogError {
    /// A setting is missing or malformed; names the setting.
    #[error("pglog setting {0} is missing or malformed")]
    Config(&'static str),
    /// A database connection failed; the message is redacted.
    #[error("pglog database connection failed: {0}")]
    Connect(String),
    /// The `stair_meta` log tables are absent; `PgLog` runs no DDL.
    #[error("the stair_meta log tables are missing")]
    MissingTables,
    /// The first connection was refused for its login (SQLSTATE `28P01` or `28000`).
    #[error("the database refused the pglog login")]
    LoginRefused,
}

/// Test hooks that provoke the failures the lookup, orphan, deadline and login paths exist for.
/// Each stays set until cleared.
#[derive(Clone, Debug, Default)]
pub struct PgLogFaults {
    /// The appender discards a successful `COMMIT` result and runs the lost-reply lookup.
    pub drop_commit_reply: Arc<AtomicBool>,
    /// `put_new` stores the object and then reports an error.
    pub fail_put_after_store: Arc<AtomicBool>,
    /// Milliseconds the appender sleeps after `BEGIN`, before it rechecks its deadline.
    pub delay_after_begin_ms: Arc<AtomicU64>,
    /// `BEGIN` gets a server error.
    pub fail_begin: Arc<AtomicBool>,
    /// Every reconnect after the first reports a login refusal.
    pub refuse_login: Arc<AtomicBool>,
}

impl PgLogFaults {
    fn drop_commit_reply(&self) -> bool {
        self.drop_commit_reply.load(Ordering::Relaxed)
    }

    fn fail_put_after_store(&self) -> bool {
        self.fail_put_after_store.load(Ordering::Relaxed)
    }

    fn delay_after_begin(&self) -> Duration {
        Duration::from_millis(self.delay_after_begin_ms.load(Ordering::Relaxed))
    }

    fn fail_begin(&self) -> bool {
        self.fail_begin.load(Ordering::Relaxed)
    }

    fn refuse_login(&self) -> bool {
        self.refuse_login.load(Ordering::Relaxed)
    }
}

/// State every task of one `PgLog` shares.
pub(crate) struct Shared {
    pub(crate) config: PgLogConfig,
    pub(crate) op: Operator,
    pub(crate) faults: PgLogFaults,
    pub(crate) appender: mpsc::Sender<append::Work>,
    /// A reconnect was refused its login; never cleared (PD7).
    login_refused: AtomicBool,
    /// 16 random bytes minted at connect; the appender's S3 key segment and the head of every append id.
    pub(crate) session: [u8; 16],
    appends: AtomicU64,
    objects: AtomicU64,
    instances: Mutex<HashMap<String, Bytes>>,
    near_cap: Mutex<HashSet<String>>,
    last_sweep: Mutex<HashMap<String, Instant>>,
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    fn new(
        config: PgLogConfig,
        op: Operator,
        faults: PgLogFaults,
        appender: mpsc::Sender<append::Work>,
    ) -> Self {
        Self {
            config,
            op,
            faults,
            appender,
            login_refused: AtomicBool::new(false),
            session: rand::random(),
            appends: AtomicU64::new(0),
            objects: AtomicU64::new(0),
            instances: Mutex::default(),
            near_cap: Mutex::default(),
            last_sweep: Mutex::default(),
        }
    }

    pub(crate) fn remember_instance(&self, stream: &str, instance: &Bytes) {
        locked(&self.instances).insert(stream.to_owned(), instance.clone());
    }

    pub(crate) fn cached_instance(&self, stream: &str) -> Option<Bytes> {
        locked(&self.instances).get(stream).cloned()
    }

    /// No I/O (PD7): an uncached stream is `UnknownStream`; the lineage is empty, so reads do not check it.
    pub(crate) fn boundary_at(&self, stream: &str, next: i64) -> Result<Position, LogError> {
        let instance = self
            .cached_instance(stream)
            .ok_or(LogError::UnknownStream)?;
        position::position_at(&instance, next, Bytes::new())
    }

    pub(crate) fn is_near_cap(&self, stream: &str) -> bool {
        locked(&self.near_cap).contains(stream)
    }

    pub(crate) fn set_near_cap(&self, stream: &str, near: bool) {
        let mut marked = locked(&self.near_cap);
        if near {
            marked.insert(stream.to_owned());
        } else {
            marked.remove(stream);
        }
    }

    /// True at most once per [`ORPHAN_SWEEP_EVERY`] for `stream`.
    pub(crate) fn sweep_due(&self, stream: &str) -> bool {
        let mut last = locked(&self.last_sweep);
        let due = last
            .get(stream)
            .is_none_or(|at| at.elapsed() >= ORPHAN_SWEEP_EVERY);
        if due {
            last.insert(stream.to_owned(), Instant::now());
        }
        due
    }

    pub(crate) fn next_append_id(&self) -> [u8; 16] {
        let mut id = [0; 16];
        id[..8].copy_from_slice(&self.session[..8]);
        id[8..].copy_from_slice(&self.appends.fetch_add(1, Ordering::Relaxed).to_be_bytes());
        id
    }

    pub(crate) fn next_object_key(&self, instance: &[u8]) -> String {
        let n = self.objects.fetch_add(1, Ordering::Relaxed);
        objects::object_key(&self.config.prefix, instance, &self.session, n)
    }

    /// `put_new` plus the `fail_put_after_store` hook.
    pub(crate) async fn put_object(&self, key: &str, payload: Bytes) -> Result<(), ()> {
        objects::put_new(&self.op, key, payload)
            .await
            .map_err(|_| ())?;
        if self.faults.fail_put_after_store() {
            return Err(());
        }
        Ok(())
    }

    /// A reconnect: a login refusal sets `login_refused` for good, and the caller sees the failure.
    pub(crate) async fn reconnect(&self, application_name: &str) -> Result<PgSession, WriteError> {
        let opened = if self.faults.refuse_login() {
            Err(WriteError::classified(
                "28P01",
                RetryHint::Permanent,
                "login_refused",
                None,
            ))
        } else {
            PgSession::connect_named(&self.config.database, application_name).await
        };
        if opened.as_ref().is_err_and(WriteError::is_login_refusal) {
            self.login_refused.store(true, Ordering::Relaxed);
        }
        opened
    }

    pub(crate) async fn open_session(&self) -> Result<PgSession, LogError> {
        self.reconnect(SESSION_NAME)
            .await
            .map_err(|err| LogError::Unavailable(err.redacted_message().to_owned()))
    }
}

/// Stops the appender when the `PgLog` goes.
struct Tasks {
    appender: JoinHandle<()>,
}

impl Drop for Tasks {
    fn drop(&mut self) {
        self.appender.abort();
    }
}

/// The Postgres and S3 log of one org. Cheap to share behind an `Arc`.
pub struct PgLog {
    shared: Arc<Shared>,
    _tasks: Tasks,
}

impl PgLog {
    /// Opens the appender connection and checks that the `stair_meta` log tables exist.
    /// Runs no DDL and opens no listener.
    ///
    /// # Errors
    ///
    /// [`PgLogError`] when a setting, the object store or the database is unusable;
    /// [`PgLogError::LoginRefused`] when the database refuses the login.
    pub async fn connect(config: PgLogConfig) -> Result<Self, PgLogError> {
        let op = objects::operator(&config)?;
        Self::start(config, op, PgLogFaults::default()).await
    }

    /// [`Self::connect`] over a caller's object store, with fault hooks.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`].
    #[cfg(any(test, feature = "test-util"))]
    pub async fn connect_with(
        config: PgLogConfig,
        op: Operator,
        faults: PgLogFaults,
    ) -> Result<Self, PgLogError> {
        Self::start(config, op, faults).await
    }

    async fn start(
        config: PgLogConfig,
        op: Operator,
        faults: PgLogFaults,
    ) -> Result<Self, PgLogError> {
        let connect = |err: WriteError| {
            if err.is_login_refusal() {
                PgLogError::LoginRefused
            } else {
                PgLogError::Connect(err.redacted_message().to_owned())
            }
        };
        let mut appender = PgSession::connect_named(&config.database, APPENDER_NAME)
            .await
            .map_err(connect)?;
        let present = appender.query_i64(PRESENT_TABLES).await.map_err(connect)?;
        if present != LOG_TABLES {
            return Err(PgLogError::MissingTables);
        }
        let (requests, queue) = mpsc::channel(REQUEST_BUFFER);
        let shared = Arc::new(Shared::new(config, op, faults, requests));
        let appender = tokio::spawn(append::run(Arc::clone(&shared), queue, appender));
        Ok(Self {
            shared,
            _tasks: Tasks { appender },
        })
    }

    /// True once a reconnect was refused its login (SQLSTATE `28P01` or `28000`); never clears.
    /// The holder replaces this log (PD7).
    pub fn login_refused(&self) -> bool {
        self.shared.login_refused.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl LogAppend for PgLog {
    async fn append(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
    ) -> Vec<Result<Appended, AppendError>> {
        append::append(&self.shared, stream, records, &[]).await
    }

    fn boundary_at(&self, stream: &StreamId, next: i64) -> Result<Position, LogError> {
        self.shared.boundary_at(stream.as_str(), next)
    }
}

#[async_trait]
impl LogRead for PgLog {
    async fn read(
        &self,
        stream: &StreamId,
        partition: Partition,
        from: ReadFrom,
    ) -> Result<RecordStream, LogError> {
        read::read(&self.shared, stream, partition, from).await
    }

    async fn start_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        let (start, _) = read::edges(&self.shared, stream).await?;
        Ok(vec![(Partition::new(0), start)])
    }

    async fn end_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        let (_, end) = read::edges(&self.shared, stream).await?;
        Ok(vec![(Partition::new(0), end)])
    }

    async fn report_progress(
        &self,
        consumer: &ConsumerId,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<(), LogError> {
        read::report_progress(&self.shared, consumer, stream, partition, boundary).await
    }

    fn chained(&self) -> bool {
        true
    }
}

#[async_trait]
impl LogAdmin for PgLog {
    async fn trim_before(
        &self,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<Position, LogError> {
        admin::trim_before(&self.shared, stream, partition, boundary).await
    }
}

/// A driver error as a redacted [`LogError`]: the SQLSTATE or `connection`, never a message.
pub(crate) fn unavailable(err: &tokio_postgres::Error) -> LogError {
    let reason = err
        .as_db_error()
        .map_or("connection", |db| db.code().code());
    LogError::Unavailable(format!("postgres {reason}"))
}

/// Column `index` of `row`, or a redacted [`LogError`] for an unexpected shape.
pub(crate) fn column<'a, T: tokio_postgres::types::FromSql<'a>>(
    row: &'a tokio_postgres::Row,
    index: usize,
) -> Result<T, LogError> {
    row.try_get(index)
        .map_err(|_| LogError::Unavailable("unexpected row".to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::secret::Secret;

    fn database() -> PgConfig {
        PgConfig::new("localhost", 5432, "u", Secret::new(String::new()), "d")
    }

    fn config_from(pairs: &[(&str, &str)]) -> Result<PgLogConfig, PgLogError> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        PgLogConfig::from_lookup(database(), |key| map.get(key).cloned())
    }

    const REQUIRED: [(&str, &str); 2] = [
        ("STAIR_PGLOG_BUCKET", "bucket"),
        ("STAIR_PGLOG_PREFIX", "log"),
    ];

    #[test]
    fn pglog_config_unset_cells_take_their_defaults() {
        let config = config_from(&REQUIRED).expect("config");
        assert_eq!(config.bucket, "bucket");
        assert_eq!(config.prefix, "log");
        assert_eq!(config.objects.region, None);
        assert_eq!(config.objects.endpoint, None);
        assert!(!config.objects.path_style);
        assert!(config.objects.credentials.is_none());
        assert_eq!(config.inline_max_bytes, 4096);
        assert_eq!(config.inline_cap_bytes, 1024 * 1024);
    }

    #[test]
    fn pglog_config_reads_every_setting() {
        let mut pairs = REQUIRED.to_vec();
        pairs.extend([
            ("STAIR_PGLOG_REGION", "eu-west-1"),
            ("STAIR_PGLOG_ENDPOINT", "http://minio:9000"),
            ("STAIR_PGLOG_INLINE_BYTES", "0"),
            ("STAIR_PGLOG_INLINE_CAP_BYTES", "16384"),
        ]);
        let config = config_from(&pairs).expect("config");
        assert_eq!(config.objects.region.as_deref(), Some("eu-west-1"));
        assert_eq!(
            config.objects.endpoint.as_deref(),
            Some("http://minio:9000")
        );
        assert_eq!(config.inline_max_bytes, 0);
        assert_eq!(config.inline_cap_bytes, 16384);
    }

    #[test]
    fn pglog_config_path_style_parses_true_false_and_rejects_the_rest() {
        let style = |value: &'static str| {
            let mut pairs = REQUIRED.to_vec();
            pairs.push(("STAIR_PGLOG_PATH_STYLE", value));
            config_from(&pairs).map(|config| config.objects.path_style)
        };
        assert!(matches!(style("true"), Ok(true)));
        assert!(matches!(style("false"), Ok(false)));
        assert!(matches!(
            style("yes"),
            Err(PgLogError::Config("STAIR_PGLOG_PATH_STYLE"))
        ));
    }

    #[test]
    fn pglog_config_missing_empty_or_malformed_values_are_errors() {
        assert!(matches!(
            config_from(&[("STAIR_PGLOG_PREFIX", "log")]),
            Err(PgLogError::Config("STAIR_PGLOG_BUCKET"))
        ));
        assert!(matches!(
            config_from(&[("STAIR_PGLOG_BUCKET", "b")]),
            Err(PgLogError::Config("STAIR_PGLOG_PREFIX"))
        ));
        assert!(matches!(
            config_from(&[("STAIR_PGLOG_BUCKET", ""), ("STAIR_PGLOG_PREFIX", "log")]),
            Err(PgLogError::Config("STAIR_PGLOG_BUCKET"))
        ));
        for bad in [
            ("STAIR_PGLOG_INLINE_BYTES", "4k"),
            ("STAIR_PGLOG_INLINE_CAP_BYTES", "-1"),
        ] {
            let mut pairs = REQUIRED.to_vec();
            pairs.push(bad);
            assert!(matches!(config_from(&pairs), Err(PgLogError::Config(key)) if key == bad.0));
        }
    }

    fn detached() -> Shared {
        let (appender, _queue) = mpsc::channel(1);
        Shared::new(
            config_from(&REQUIRED).expect("config"),
            Operator::new(opendal::services::Memory::default()).expect("memory"),
            PgLogFaults::default(),
            appender,
        )
    }

    #[test]
    fn pglog_position_boundary_at_uses_the_cache_and_no_lineage() {
        let shared = detached();
        assert_eq!(shared.boundary_at("s", 3), Err(LogError::UnknownStream));
        assert_eq!(shared.boundary_at("s", -1), Err(LogError::UnknownStream));
        let instance = Bytes::from_static(b"0123456789abcdef");
        shared.remember_instance("s", &instance);
        assert_eq!(shared.boundary_at("s", -1), Err(LogError::InvalidPosition));
        let boundary = shared.boundary_at("s", 3).expect("boundary");
        assert_eq!(boundary.instance(), &instance[..]);
        assert_eq!(boundary.ordinal(), &3_u64.to_be_bytes()[..]);
        assert_eq!(position::lineage_of(&boundary), Ok(Bytes::new()));
    }

    #[test]
    fn pglog_pool_login_refusal_is_only_28p01_and_28000() {
        let refusal = |sqlstate| WriteError::test_driver(sqlstate, RetryHint::Permanent, "x");
        assert!(refusal("28P01").is_login_refusal());
        assert!(refusal("28000").is_login_refusal());
        assert!(!refusal("28001").is_login_refusal());
        assert!(!refusal("").is_login_refusal());
    }

    #[tokio::test]
    async fn pglog_pool_reconnect_sets_login_refused_only_for_a_refusal() {
        let mut shared = detached();
        shared.config.database.host = "127.0.0.1".to_owned();
        shared.config.database.port = 1;
        assert!(shared.reconnect("t").await.is_err());
        assert!(
            !shared.login_refused.load(Ordering::Relaxed),
            "a plain connection failure is not a refusal"
        );
        shared.faults.refuse_login.store(true, Ordering::Relaxed);
        let refused = shared.reconnect("t").await.err().expect("refused");
        assert_eq!(refused.sqlstate(), "28P01");
        assert!(shared.login_refused.load(Ordering::Relaxed));
        shared.faults.refuse_login.store(false, Ordering::Relaxed);
        assert!(shared.reconnect("t").await.is_err());
        assert!(
            shared.login_refused.load(Ordering::Relaxed),
            "login_refused never clears"
        );
    }

    #[test]
    fn pglog_config_orphan_grace_outlasts_the_append_deadline() {
        assert!(ORPHAN_GRACE > APPEND_DEADLINE);
    }
}
