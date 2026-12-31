// SPDX-License-Identifier: Apache-2.0
//! Process configuration from env (`PHASE1_P1.5_WORKER_HOST.md` §12).

use std::env::{self, VarError};
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU32;
use std::str::FromStr;
use std::time::Duration;

use stair_control::leader::Controllers;

use crate::serve::QueryConfig;

/// Bind address for `StairWorker` + health.
pub const WORKER_LISTEN_ENV: &str = "STAIR_WORKER_LISTEN";
/// Host the controller and the Table API dial, without a port. Unset: see
/// [`Config::register_host`].
pub const ADVERTISE_HOST_ENV: &str = "STAIR_WORKER_ADVERTISE_HOST";
/// Controller `StairControl` URI (`http://host:port` or `host:port`).
pub const CONTROLLER_ADDR_ENV: &str = "STAIR_CONTROLLER_ADDR";
/// Override for [`DEFAULT_SLOTS`].
pub const SLOTS_ENV: &str = "STAIR_WORKER_SLOTS";
/// Override for [`stair_sink::DEFAULT_BAD_ROW_LIMIT`]. `0` is refused.
pub const SINK_BAD_ROW_LIMIT_ENV: &str = "STAIR_WORKER_SINK_BAD_ROW_LIMIT";
/// Encryptions one Parse task may spend under its key (P6.1 E5). Refused above 2^32.
pub const ENCRYPT_MAX_PER_KEY_ENV: &str = "STAIR_ENCRYPT_MAX_PER_KEY";
/// Lake commit interval in whole milliseconds, from [`MIN_LAKE_COMMIT_INTERVAL_MS`] to
/// [`MAX_LAKE_COMMIT_INTERVAL_MS`] (P12.37 D-IC5).
pub const LAKE_COMMIT_INTERVAL_ENV: &str = "STAIR_LAKE_COMMIT_INTERVAL_MS";
/// Override for [`DEFAULT_RESOURCE_GROUP`].
pub const RESOURCE_GROUP_ENV: &str = "STAIR_WORKER_RESOURCE_GROUP";
/// Override for the crate version advertised at register.
pub const VERSION_ENV: &str = "STAIR_WORKER_VERSION";
/// Override for [`DEFAULT_RESET_GRACE`] (ms).
pub const RESET_GRACE_ENV: &str = "STAIR_WORKER_RESET_GRACE_MILLIS";
/// Override for [`DEFAULT_SHUTDOWN_LINGER`] (ms).
pub const SHUTDOWN_LINGER_ENV: &str = "STAIR_WORKER_SHUTDOWN_LINGER_MILLIS";
/// When `1` / `true` / `yes`, [`crate::run`] registers the print-and-hold demo factory.
pub const DEMO_TASKS_ENV: &str = "STAIR_DEMO_TASKS";

/// Default listen: `0.0.0.0:6700`.
pub const DEFAULT_WORKER_LISTEN: SocketAddr =
    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 6700);
/// Advertised slot count.
pub const DEFAULT_SLOTS: u32 = 4;
/// Default for [`ENCRYPT_MAX_PER_KEY_ENV`].
pub const DEFAULT_ENCRYPT_MAX_PER_KEY: u64 = 1 << 30;
/// Hard cap on [`ENCRYPT_MAX_PER_KEY_ENV`]: the AES-GCM random-nonce bound.
const MAX_ENCRYPT_PER_KEY: u64 = 1 << 32;
/// Default for [`LAKE_COMMIT_INTERVAL_ENV`], and its upper bound: D-IC5 commits within 60 s.
pub const MAX_LAKE_COMMIT_INTERVAL_MS: u64 = 60_000;
/// Lower bound of [`LAKE_COMMIT_INTERVAL_ENV`]: below it the commit time dominates.
pub const MIN_LAKE_COMMIT_INTERVAL_MS: u64 = 1_000;
/// Placement / cordon group.
pub const DEFAULT_RESOURCE_GROUP: &str = "default";
/// A factory's default `stop()` join grace when it has no stronger opinion
/// (`BuiltTask::cancel_grace` is always what actually governs a slot — this
/// is a value factories may reference, not something the host itself reads).
pub const DEFAULT_CANCEL_GRACE: Duration = Duration::from_secs(30);
/// One window for a whole-worker reset.
pub const DEFAULT_RESET_GRACE: Duration = Duration::from_secs(30);
/// Bound on `sender.closed()` after `Shutdown`.
pub const DEFAULT_SHUTDOWN_LINGER: Duration = Duration::from_secs(5);
/// Droppable telemetry channel capacity.
pub const TELEMETRY_CAPACITY: usize = 256;

/// Host loop timing (injected into the task host).
#[derive(Debug, Clone)]
pub struct HostConfig {
    /// Shared join window for a full reset.
    pub reset_grace: Duration,
    /// Bound on waiting for the controller to see `Shutdown`.
    pub shutdown_linger: Duration,
    /// Bounded telemetry channel capacity.
    pub telemetry_capacity: usize,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            reset_grace: DEFAULT_RESET_GRACE,
            shutdown_linger: DEFAULT_SHUTDOWN_LINGER,
            telemetry_capacity: TELEMETRY_CAPACITY,
        }
    }
}

impl HostConfig {
    /// Short graces for paused-clock tests.
    #[cfg(any(test, feature = "test-util"))]
    pub fn test() -> Self {
        Self {
            reset_grace: Duration::from_millis(80),
            shutdown_linger: Duration::from_millis(20),
            telemetry_capacity: TELEMETRY_CAPACITY,
        }
    }
}

/// Process configuration before any I/O.
#[derive(Debug, Clone)]
pub struct Config {
    /// `StairWorker` + health listen address.
    pub listen: SocketAddr,
    /// [`ADVERTISE_HOST_ENV`].
    pub advertise_host: Option<AdvertisedHost>,
    /// Controller addresses, comma separated; parsed where they are dialed.
    pub controller_addr: String,
    /// Advertised parallelism.
    pub slots: u32,
    /// Consecutive bad rows on one partition before a sink task stops.
    pub sink_bad_row_limit: NonZeroU32,
    /// Encryptions one Parse task may spend under its key.
    pub encrypt_max_per_key: u64,
    /// How long a Lake table buffers before it commits.
    pub lake_commit_interval: Duration,
    /// Placement group.
    pub resource_group: String,
    /// Build version sent at register.
    pub version: String,
    /// Task-host timing.
    pub host: HostConfig,
    /// Query serving. `None` unless `STAIR_QUERY_LISTEN` is set.
    pub query: Option<QueryConfig>,
}

impl Config {
    /// Required controller address plus §12 defaults.
    pub fn new(controller_addr: impl Into<String>) -> Self {
        Self {
            listen: DEFAULT_WORKER_LISTEN,
            advertise_host: None,
            controller_addr: controller_addr.into(),
            slots: DEFAULT_SLOTS,
            sink_bad_row_limit: stair_sink::DEFAULT_BAD_ROW_LIMIT,
            encrypt_max_per_key: DEFAULT_ENCRYPT_MAX_PER_KEY,
            lake_commit_interval: Duration::from_millis(MAX_LAKE_COMMIT_INTERVAL_MS),
            resource_group: DEFAULT_RESOURCE_GROUP.to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            host: HostConfig::default(),
            query: None,
        }
    }

    /// The host for `RegisterWorker` (P13.11 D9, PD7): [`ADVERTISE_HOST_ENV`], else the listen
    /// address. A worker that listens on all addresses reports the local address of its route to
    /// the first controller, and loopback when that controller is on this host.
    ///
    /// # Errors
    ///
    /// Only when the route is needed: the controller's name does not resolve, or no route
    /// reaches it.
    pub async fn register_host(&self) -> io::Result<String> {
        if let Some(host) = &self.advertise_host {
            return Ok(host.0.clone());
        }
        let listen = self.listen.ip();
        if !listen.is_unspecified() {
            return Ok(uri_host(listen));
        }
        let controllers = Controllers::parse(&self.controller_addr).map_err(io::Error::other)?;
        // Resolving the name blocks.
        let route = tokio::task::spawn_blocking(move || controllers.local_ip()).await??;
        // Loopback follows the listen family: `localhost` may resolve to `::1` first.
        Ok(uri_host(match listen {
            IpAddr::V4(_) if route.is_loopback() => Ipv4Addr::LOCALHOST.into(),
            IpAddr::V6(_) if route.is_loopback() => Ipv6Addr::LOCALHOST.into(),
            _ => route,
        }))
    }

    /// Read the process environment.
    ///
    /// # Errors
    ///
    /// Fails if [`CONTROLLER_ADDR_ENV`] is unset or empty, or if any override
    /// does not parse.
    pub fn from_env() -> Result<Self, ConfigError> {
        let controller_addr = env_required(CONTROLLER_ADDR_ENV)?;
        let mut config = Self::new(controller_addr);
        if let Some(listen) = env_parsed(WORKER_LISTEN_ENV)? {
            config.listen = listen;
        }
        if let Some(host) = env_optional(ADVERTISE_HOST_ENV)? {
            config.advertise_host = Some(host.parse()?);
        }
        if let Some(slots) = env_parsed(SLOTS_ENV)? {
            config.slots = slots;
        }
        config.sink_bad_row_limit = load_sink_bad_row_limit()?;
        config.encrypt_max_per_key = load_encrypt_max_per_key()?;
        config.lake_commit_interval = load_lake_commit_interval()?;
        if let Some(group) = env_optional(RESOURCE_GROUP_ENV)? {
            config.resource_group = group;
        }
        if let Some(version) = env_optional(VERSION_ENV)? {
            config.version = version;
        }
        if let Some(millis) = env_parsed::<u64>(RESET_GRACE_ENV)? {
            config.host.reset_grace = Duration::from_millis(millis);
        }
        if let Some(millis) = env_parsed::<u64>(SHUTDOWN_LINGER_ENV)? {
            config.host.shutdown_linger = Duration::from_millis(millis);
        }
        config.query = QueryConfig::from_env()?;
        Ok(config)
    }
}

/// `ip` as the host of a URI, so an IPv6 address has its brackets.
fn uri_host(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(ip) => ip.to_string(),
        IpAddr::V6(ip) => format!("[{ip}]"),
    }
}

/// A host that others can dial, as `RegisterWorker` sends it: a host name or an IP address,
/// with no scheme and no port, an IPv6 address in brackets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvertisedHost(String);

impl FromStr for AdvertisedHost {
    type Err = ConfigError;

    /// An IPv6 address may come with or without brackets. `0.0.0.0` and `::`, which nobody
    /// can dial, are refused.
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let host = raw.trim();
        let bare = host
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
            .unwrap_or(host);
        let parsed = match bare.parse::<IpAddr>() {
            Ok(ip) => (!ip.is_unspecified()).then(|| uri_host(ip)),
            Err(_) => (!host.is_empty()
                && host
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-._".contains(&byte)))
            .then(|| host.to_owned()),
        };
        parsed.map(Self).ok_or_else(|| ConfigError::Invalid {
            key: ADVERTISE_HOST_ENV,
            reason: "expected a host name or an IP address, without a scheme or a port".to_owned(),
        })
    }
}

/// Whether the process should host the pretend-work factory.
#[must_use]
pub fn demo_tasks_enabled() -> bool {
    env::var(DEMO_TASKS_ENV).is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes"
        )
    })
}

/// Env parse failure. Variants never echo values.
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
    /// Required variable whose name is computed (per-org token name).
    #[error("{key} is required")]
    MissingOwned {
        /// Env key (not a secret value).
        key: String,
    },
}

pub(crate) fn load_sink_bad_row_limit() -> Result<NonZeroU32, ConfigError> {
    Ok(env_parsed(SINK_BAD_ROW_LIMIT_ENV)?.unwrap_or(stair_sink::DEFAULT_BAD_ROW_LIMIT))
}

pub(crate) fn load_encrypt_max_per_key() -> Result<u64, ConfigError> {
    let budget = env_parsed(ENCRYPT_MAX_PER_KEY_ENV)?.unwrap_or(DEFAULT_ENCRYPT_MAX_PER_KEY);
    if budget > MAX_ENCRYPT_PER_KEY {
        return Err(ConfigError::Invalid {
            key: ENCRYPT_MAX_PER_KEY_ENV,
            reason: format!("above {MAX_ENCRYPT_PER_KEY}"),
        });
    }
    Ok(budget)
}

pub(crate) fn load_lake_commit_interval() -> Result<Duration, ConfigError> {
    let millis = env_parsed(LAKE_COMMIT_INTERVAL_ENV)?.unwrap_or(MAX_LAKE_COMMIT_INTERVAL_MS);
    if !(MIN_LAKE_COMMIT_INTERVAL_MS..=MAX_LAKE_COMMIT_INTERVAL_MS).contains(&millis) {
        return Err(ConfigError::Invalid {
            key: LAKE_COMMIT_INTERVAL_ENV,
            reason: format!(
                "outside {MIN_LAKE_COMMIT_INTERVAL_MS}..={MAX_LAKE_COMMIT_INTERVAL_MS} ms"
            ),
        });
    }
    Ok(Duration::from_millis(millis))
}

pub(crate) fn env_required(key: &'static str) -> Result<String, ConfigError> {
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        Ok(_) | Err(VarError::NotPresent) => Err(ConfigError::Missing { key }),
        Err(VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode { key }),
    }
}

/// `None` when `key` is unset or blank.
///
/// # Errors
///
/// The value is not Unicode.
pub fn env_optional(key: &'static str) -> Result<Option<String>, ConfigError> {
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(value)),
        Ok(_) | Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(_)) => Err(ConfigError::NotUnicode { key }),
    }
}

pub(crate) fn env_parsed<T>(key: &'static str) -> Result<Option<T>, ConfigError>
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

/// Serializes tests that mutate process env (`Config::from_env`).
#[cfg(test)]
pub(crate) fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(|err| err.into_inner())
}

/// A secrets directory for tests with `orgs/acme/acme_serving_pw` holding a marker value, the
/// one org secret the test documents name (P13.7 ticket 12b).
#[cfg(test)]
pub(crate) fn test_org_secrets_root() -> std::path::PathBuf {
    static ROOT: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
    ROOT.get_or_init(|| {
        let root =
            std::env::temp_dir().join(format!("stair-worker-org-secrets-{}", std::process::id()));
        let org = root.join("orgs").join("acme");
        std::fs::create_dir_all(&org).expect("org secrets dir");
        std::fs::write(org.join("acme_serving_pw"), "test-secret").expect("org secret");
        root
    })
    .clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn register_host(controller: &str, listen: &str, advertise: Option<&str>) -> String {
        let mut config = Config::new(controller);
        config.listen = listen.parse().expect("listen");
        config.advertise_host = advertise.map(|host| host.parse().expect("advertise"));
        config.register_host().await.expect("a host")
    }

    /// V35: with a controller on this host, loopback as before, in the listen family.
    #[tokio::test]
    async fn p1311_all_addresses_beside_the_controller_advertises_loopback() {
        for (controller, listen, host) in [
            ("127.0.0.1:6600", "0.0.0.0:6700", "127.0.0.1"),
            ("localhost:6600", "0.0.0.0:6700", "127.0.0.1"),
            ("127.0.0.1:6600", "[::]:6700", "[::1]"),
        ] {
            assert_eq!(register_host(controller, listen, None).await, host);
        }
    }

    /// V35: with a controller on another host, the address on the route to it. 192.0.2.1 is a
    /// documentation address and nothing is sent to it; the test needs a default route.
    #[tokio::test]
    async fn p1311_all_addresses_advertises_the_route_to_a_controller_elsewhere() {
        let route = Controllers::parse("192.0.2.1:6600")
            .expect("list")
            .local_ip()
            .expect("a default route");
        assert!(!route.is_loopback(), "{route}");

        let host = register_host("192.0.2.1:6600", "0.0.0.0:6700", None).await;

        assert_eq!(host, route.to_string());
    }

    /// V35: the setting wins, and one listen address is advertised as it is.
    #[tokio::test]
    async fn p1311_the_setting_or_the_one_listen_address_is_advertised() {
        for (listen, advertise, host) in [
            (
                "0.0.0.0:6700",
                Some("worker-0.internal"),
                "worker-0.internal",
            ),
            ("10.0.0.7:6700", Some("10.1.2.3"), "10.1.2.3"),
            ("10.0.0.7:6700", None, "10.0.0.7"),
            ("[fd00::7]:6700", None, "[fd00::7]"),
        ] {
            assert_eq!(
                register_host("192.0.2.1:6600", listen, advertise).await,
                host
            );
        }
    }

    #[test]
    fn p1311_the_advertised_host_is_a_name_or_an_address_without_a_port() {
        for (raw, host) in [
            (" worker_0.svc.cluster.local ", "worker_0.svc.cluster.local"),
            ("10.0.0.7", "10.0.0.7"),
            ("fd00::7", "[fd00::7]"),
            ("[fd00::7]", "[fd00::7]"),
        ] {
            let parsed: AdvertisedHost = raw.parse().expect(raw);
            assert_eq!(parsed.0, host);
        }
        for raw in [
            "",
            "0.0.0.0",
            "::",
            "[::]",
            "worker:6700",
            "http://worker",
            "a/b",
            "a b",
            "[worker]",
        ] {
            assert!(raw.parse::<AdvertisedHost>().is_err(), "{raw}");
        }
    }

    struct EnvRestore {
        saved: Vec<(&'static str, Option<String>)>,
    }

    impl EnvRestore {
        fn apply(overrides: &[(&'static str, Option<&str>)]) -> Self {
            let saved = overrides
                .iter()
                .map(|(key, _)| (*key, env::var(key).ok()))
                .collect();
            for (key, value) in overrides {
                unsafe {
                    match value {
                        Some(val) => env::set_var(key, val),
                        None => env::remove_var(key),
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
                        Some(value) => env::set_var(key, value),
                        None => env::remove_var(key),
                    }
                }
            }
        }
    }

    #[test]
    fn badrow_absent_limit_is_default_and_zero_is_refused() {
        let _lock = env_lock();
        let _restore = EnvRestore::apply(&[
            (CONTROLLER_ADDR_ENV, Some("127.0.0.1:6600")),
            (SINK_BAD_ROW_LIMIT_ENV, None),
            ("STAIR_QUERY_LISTEN", None),
        ]);
        let absent = Config::from_env().expect("absent limit");
        assert_eq!(absent.sink_bad_row_limit.get(), 10_000);
        unsafe { env::set_var(SINK_BAD_ROW_LIMIT_ENV, "0") };
        let zero = Config::from_env().expect_err("zero");
        assert!(matches!(
            zero,
            ConfigError::Invalid {
                key: SINK_BAD_ROW_LIMIT_ENV,
                ..
            }
        ));
    }

    #[test]
    fn encrypt_budget_defaults_to_2_pow_30_and_is_refused_above_2_pow_32() {
        let _lock = env_lock();
        let _restore = EnvRestore::apply(&[(ENCRYPT_MAX_PER_KEY_ENV, None)]);
        assert_eq!(load_encrypt_max_per_key().expect("unset"), 1 << 30);
        for (raw, accepted) in [
            ("4294967296", Some(1_u64 << 32)),
            ("4294967297", None),
            ("many", None),
            ("-1", None),
        ] {
            unsafe { env::set_var(ENCRYPT_MAX_PER_KEY_ENV, raw) };
            match (load_encrypt_max_per_key(), accepted) {
                (Ok(budget), Some(want)) => assert_eq!(budget, want),
                (Err(ConfigError::Invalid { key, .. }), None) => {
                    assert_eq!(key, ENCRYPT_MAX_PER_KEY_ENV);
                }
                (other, _) => panic!("{raw}: {other:?}"),
            }
        }
    }

    #[test]
    fn lake_interval_unset_is_60_s() {
        let _lock = env_lock();
        let _restore = EnvRestore::apply(&[(LAKE_COMMIT_INTERVAL_ENV, None)]);
        assert_eq!(
            load_lake_commit_interval().expect("unset"),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn lake_interval_refuses_every_value_outside_1000_to_60000_whole_ms() {
        let _lock = env_lock();
        let _restore = EnvRestore::apply(&[(LAKE_COMMIT_INTERVAL_ENV, None)]);
        for raw in ["999", "60001", "0", "-1", "abc", "1s", "1000.5", ""] {
            unsafe { env::set_var(LAKE_COMMIT_INTERVAL_ENV, raw) };
            match load_lake_commit_interval() {
                Err(err @ ConfigError::Invalid { key, .. }) => {
                    assert_eq!(key, LAKE_COMMIT_INTERVAL_ENV, "{raw:?}");
                    assert!(
                        err.to_string().starts_with(LAKE_COMMIT_INTERVAL_ENV),
                        "{err}"
                    );
                }
                other => panic!("{raw:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn lake_interval_accepts_both_bounds() {
        let _lock = env_lock();
        let _restore = EnvRestore::apply(&[(LAKE_COMMIT_INTERVAL_ENV, None)]);
        for (raw, want) in [("1000", 1_u64), ("60000", 60)] {
            unsafe { env::set_var(LAKE_COMMIT_INTERVAL_ENV, raw) };
            assert_eq!(
                load_lake_commit_interval().expect(raw),
                Duration::from_secs(want)
            );
        }
    }
}
