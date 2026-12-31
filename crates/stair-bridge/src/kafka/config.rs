// SPDX-License-Identifier: Apache-2.0
//! [`KafkaConfig`] and librdkafka key assembly (K3).

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::secret::{Secret, SecretName, SecretSource};

use super::error::KafkaError;

const BOOTSTRAP_SERVERS_ENV: &str = "STAIR_KAFKA_BOOTSTRAP_SERVERS";
const SECURITY_PROTOCOL_ENV: &str = "STAIR_KAFKA_SECURITY_PROTOCOL";
const SASL_MECHANISM_ENV: &str = "STAIR_KAFKA_SASL_MECHANISM";
const SASL_USERNAME_ENV: &str = "STAIR_KAFKA_SASL_USERNAME";
const SASL_PASSWORD_NAME_ENV: &str = "STAIR_KAFKA_SASL_PASSWORD_NAME";
const DEFAULT_BOOTSTRAP_SERVERS: &str = "localhost:9092";

const PINNED_AUTO_COMMIT: &str = "enable.auto.commit";
const PINNED_AUTO_STORE: &str = "enable.auto.offset.store";
const PARTITIONER: &str = "partitioner";

/// Consumer group id. Required by librdkafka's high-level consumer; grants no partitions.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GroupId(String);

impl GroupId {
    /// Wrap `value`.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Borrow the inner string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for GroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("GroupId").field(&self.0).finish()
    }
}

impl fmt::Display for GroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for GroupId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Which librdkafka client role defaults to apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClientRole {
    Admin,
    #[cfg_attr(not(feature = "kafka"), allow(dead_code))]
    Consumer,
    #[cfg_attr(not(feature = "kafka"), allow(dead_code))]
    Producer,
    #[cfg(feature = "kafka")]
    DurableProducer,
    #[cfg(feature = "kafka")]
    LogReader,
}

/// Stair Kafka connection. Holds no sockets.
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct KafkaConfig {
    /// `bootstrap.servers`.
    pub bootstrap_servers: String,
    /// `security.protocol`. `None` leaves librdkafka's default.
    #[serde(default)]
    pub security_protocol: Option<String>,
    /// `sasl.mechanisms`. Required when the protocol is SASL.
    #[serde(default)]
    pub sasl_mechanism: Option<String>,
    /// `sasl.username`. Required when the protocol is SASL.
    #[serde(default)]
    pub sasl_username: Option<String>,
    /// `sasl.password`. Required when the protocol is SASL. Redacted in [`Debug`].
    #[serde(default)]
    pub sasl_password: Option<Secret<String>>,
    /// Raw librdkafka keys. Last-wins except the pinned auto-commit pair.
    #[serde(default)]
    pub extra: BTreeMap<String, String>,
    /// Producer in-flight delivery-future bound. Default `128`. Not a librdkafka key.
    #[serde(default = "default_max_in_flight")]
    pub max_in_flight: usize,
}

fn default_max_in_flight() -> usize {
    128
}

impl fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaConfig")
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("security_protocol", &self.security_protocol)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field("max_in_flight", &self.max_in_flight)
            .field("extra", &redacted_extra(&self.extra))
            .finish_non_exhaustive()
    }
}

fn redacted_extra(extra: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    extra
        .iter()
        .map(|(k, v)| {
            let value = if k.to_ascii_lowercase().contains("password") {
                "***".to_string()
            } else {
                v.clone()
            };
            (k.clone(), value)
        })
        .collect()
}

impl KafkaConfig {
    /// Field-wise constructor. SASL fields start unset; `extra` starts empty.
    pub fn new(bootstrap_servers: impl Into<String>) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.into(),
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            extra: BTreeMap::new(),
            max_in_flight: default_max_in_flight(),
        }
    }

    /// Stair Kafka client from `STAIR_KAFKA_*` env vars and `secrets`.
    ///
    /// `STAIR_KAFKA_BOOTSTRAP_SERVERS` defaults to `localhost:9092`. Unset SASL
    /// vars leave those fields empty (a plaintext broker is valid). When
    /// `STAIR_KAFKA_SASL_PASSWORD_NAME` is set, the name is parsed and resolved
    /// through `secrets`; a set name that does not resolve is an error, not a
    /// silent `None`. `extra` and `max_in_flight` keep their defaults.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Secret`] when the password name is invalid or does
    /// not resolve from `secrets`.
    pub fn from_env(secrets: &SecretSource) -> Result<Self, KafkaError> {
        let bootstrap_servers = std::env::var(BOOTSTRAP_SERVERS_ENV)
            .unwrap_or_else(|_| DEFAULT_BOOTSTRAP_SERVERS.to_owned());
        let mut cfg = Self::new(bootstrap_servers);
        cfg.security_protocol = env_optional(SECURITY_PROTOCOL_ENV);
        cfg.sasl_mechanism = env_optional(SASL_MECHANISM_ENV);
        cfg.sasl_username = env_optional(SASL_USERNAME_ENV);
        cfg.sasl_password = match env_optional(SASL_PASSWORD_NAME_ENV) {
            None => None,
            Some(raw) => {
                let name = SecretName::parse(&raw)?;
                Some(secrets.resolve(&name)?)
            }
        };
        Ok(cfg)
    }

    pub(crate) fn assemble(
        &self,
        role: ClientRole,
    ) -> Result<BTreeMap<String, String>, KafkaError> {
        if self.bootstrap_servers.trim().is_empty() {
            return Err(KafkaError::config("bootstrap_servers"));
        }

        let mut map = BTreeMap::new();
        apply_role_defaults(&mut map, role);
        apply_typed(self, &mut map)?;
        apply_extra(&mut map, &self.extra);
        pin_auto_commit(&mut map, &self.extra);
        pin_role(&mut map, role, &self.extra);
        Ok(map)
    }

    pub(crate) fn to_rdkafka(&self, role: ClientRole) -> Result<rdkafka::ClientConfig, KafkaError> {
        let assembled = self.assemble(role)?;
        let mut cfg = rdkafka::ClientConfig::new();
        for (key, value) in assembled {
            cfg.set(key, value);
        }
        Ok(cfg)
    }
}

fn env_optional(key: &str) -> Option<String> {
    match std::env::var(key) {
        Ok(value) if !value.trim().is_empty() => Some(value),
        _ => None,
    }
}

fn apply_role_defaults(map: &mut BTreeMap<String, String>, role: ClientRole) {
    map.insert("enable.metrics.push".into(), "false".into());
    match role {
        ClientRole::Admin => {}
        ClientRole::Consumer => {}
        #[cfg(feature = "kafka")]
        ClientRole::DurableProducer | ClientRole::LogReader => {}
        ClientRole::Producer => {
            map.insert(PARTITIONER.into(), "murmur2".into());
            map.insert("enable.idempotence".into(), "false".into());
        }
    }
}

fn apply_typed(cfg: &KafkaConfig, map: &mut BTreeMap<String, String>) -> Result<(), KafkaError> {
    map.insert("bootstrap.servers".into(), cfg.bootstrap_servers.clone());

    if let Some(protocol) = cfg.security_protocol.as_deref() {
        let normalized = normalize_security_protocol(protocol)?;
        map.insert("security.protocol".into(), normalized.clone());
        if normalized.to_ascii_uppercase().contains("SASL") {
            let mechanism = cfg
                .sasl_mechanism
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| KafkaError::config("sasl_mechanism"))?;
            let username = cfg
                .sasl_username
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| KafkaError::config("sasl_username"))?;
            let password = cfg
                .sasl_password
                .as_ref()
                .ok_or_else(|| KafkaError::config("sasl_password"))?;
            map.insert("sasl.mechanisms".into(), mechanism.to_string());
            map.insert("sasl.username".into(), username.to_string());
            map.insert("sasl.password".into(), password.expose().clone());
        }
    }
    Ok(())
}

fn normalize_security_protocol(raw: &str) -> Result<String, KafkaError> {
    match raw.trim().to_ascii_uppercase().replace('-', "_").as_str() {
        "PLAINTEXT" => Ok("plaintext".into()),
        "SSL" => Ok("ssl".into()),
        "SASL_PLAINTEXT" => Ok("sasl_plaintext".into()),
        "SASL_SSL" => Ok("sasl_ssl".into()),
        _ => Err(KafkaError::config("security_protocol")),
    }
}

fn apply_extra(map: &mut BTreeMap<String, String>, extra: &BTreeMap<String, String>) {
    for (key, value) in extra {
        if key == PINNED_AUTO_COMMIT || key == PINNED_AUTO_STORE {
            continue;
        }
        if map.insert(key.clone(), value.clone()).is_some() {
            tracing::warn!(key, "kafka extra overrode a default");
            if key == PARTITIONER {
                tracing::warn!(
                    "kafka extra overrode partitioner; key-to-partition parity with RisingWave may break"
                );
            }
        }
    }
}

fn pin_auto_commit(map: &mut BTreeMap<String, String>, extra: &BTreeMap<String, String>) {
    for key in [PINNED_AUTO_COMMIT, PINNED_AUTO_STORE] {
        if extra.contains_key(key) {
            tracing::warn!(
                key,
                "kafka extra tried to override a pinned auto-commit key; dropped"
            );
        }
        map.insert(key.into(), "false".into());
    }
}

/// Keys `extra` cannot override for a role (PD6 durable profile, LT-L8 read profile).
fn pin_role(
    map: &mut BTreeMap<String, String>,
    role: ClientRole,
    extra: &BTreeMap<String, String>,
) {
    let pins: &[(&str, &str)] = match role {
        #[cfg(feature = "kafka")]
        ClientRole::DurableProducer => &[
            ("acks", "all"),
            ("enable.idempotence", "true"),
            (PARTITIONER, "murmur2"),
        ],
        #[cfg(feature = "kafka")]
        ClientRole::LogReader => &[("auto.offset.reset", "error")],
        ClientRole::Admin | ClientRole::Consumer | ClientRole::Producer => &[],
    };
    for &(key, value) in pins {
        if extra.get(key).is_some_and(|requested| requested != value) {
            tracing::warn!(key, "kafka extra tried to override a role pin; dropped");
        }
        map.insert(key.into(), value.into());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> KafkaConfig {
        KafkaConfig::new("localhost:9092")
    }

    #[test]
    fn producer_defaults_then_typed_then_extra() {
        let mut cfg = sample();
        cfg.extra.insert("linger.ms".into(), "100".into());
        let map = cfg.assemble(ClientRole::Producer).expect("assemble");
        assert_eq!(
            map.get("bootstrap.servers").map(String::as_str),
            Some("localhost:9092")
        );
        assert_eq!(map.get("partitioner").map(String::as_str), Some("murmur2"));
        assert_eq!(
            map.get("enable.idempotence").map(String::as_str),
            Some("false")
        );
        assert_eq!(
            map.get("enable.metrics.push").map(String::as_str),
            Some("false")
        );
        assert_eq!(map.get("linger.ms").map(String::as_str), Some("100"));
        assert_eq!(
            map.get(PINNED_AUTO_COMMIT).map(String::as_str),
            Some("false")
        );
        assert_eq!(
            map.get(PINNED_AUTO_STORE).map(String::as_str),
            Some("false")
        );
    }

    #[test]
    fn extra_last_wins_except_pinned() {
        let mut cfg = sample();
        cfg.extra.insert(PARTITIONER.into(), "consistent".into());
        cfg.extra.insert("enable.idempotence".into(), "true".into());
        let map = cfg.assemble(ClientRole::Producer).expect("assemble");
        assert_eq!(map.get(PARTITIONER).map(String::as_str), Some("consistent"));
        assert_eq!(
            map.get("enable.idempotence").map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn hostile_extra_cannot_enable_auto_commit() {
        let mut cfg = sample();
        cfg.extra.insert(PINNED_AUTO_COMMIT.into(), "true".into());
        cfg.extra.insert(PINNED_AUTO_STORE.into(), "true".into());
        let map = cfg.assemble(ClientRole::Consumer).expect("assemble");
        assert_eq!(
            map.get(PINNED_AUTO_COMMIT).map(String::as_str),
            Some("false")
        );
        assert_eq!(
            map.get(PINNED_AUTO_STORE).map(String::as_str),
            Some("false")
        );
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn durable_producer_pins_survive_hostile_extra() {
        let mut cfg = sample();
        cfg.extra.insert("acks".into(), "1".into());
        cfg.extra
            .insert("enable.idempotence".into(), "false".into());
        cfg.extra.insert(PARTITIONER.into(), "random".into());
        let map = cfg.assemble(ClientRole::DurableProducer).expect("assemble");
        assert_eq!(map.get("acks").map(String::as_str), Some("all"));
        assert_eq!(
            map.get("enable.idempotence").map(String::as_str),
            Some("true")
        );
        assert_eq!(map.get(PARTITIONER).map(String::as_str), Some("murmur2"));
    }

    #[test]
    fn plain_producer_keeps_p24_idempotence_default() {
        let map = sample().assemble(ClientRole::Producer).expect("assemble");
        assert_eq!(
            map.get("enable.idempotence").map(String::as_str),
            Some("false")
        );
        assert_eq!(map.get("acks"), None);
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn log_reader_pins_offset_reset_error_and_auto_commit() {
        let mut cfg = sample();
        cfg.extra
            .insert("auto.offset.reset".into(), "earliest".into());
        cfg.extra.insert(PINNED_AUTO_COMMIT.into(), "true".into());
        cfg.extra.insert(PINNED_AUTO_STORE.into(), "true".into());
        let map = cfg.assemble(ClientRole::LogReader).expect("assemble");
        assert_eq!(
            map.get("auto.offset.reset").map(String::as_str),
            Some("error")
        );
        assert_eq!(
            map.get(PINNED_AUTO_COMMIT).map(String::as_str),
            Some("false")
        );
        assert_eq!(
            map.get(PINNED_AUTO_STORE).map(String::as_str),
            Some("false")
        );
    }

    #[test]
    fn consumer_role_leaves_offset_reset_to_extra() {
        let mut cfg = sample();
        cfg.extra
            .insert("auto.offset.reset".into(), "earliest".into());
        let map = cfg.assemble(ClientRole::Consumer).expect("assemble");
        assert_eq!(
            map.get("auto.offset.reset").map(String::as_str),
            Some("earliest")
        );
    }

    #[test]
    fn debug_redacts_password() {
        let mut cfg = sample();
        cfg.sasl_password = Some(Secret::new("super-secret".into()));
        cfg.extra
            .insert("sasl.password".into(), "also-secret".into());
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("super-secret"), "{debug}");
        assert!(!debug.contains("also-secret"), "{debug}");
        assert!(debug.contains("***"), "{debug}");
    }

    #[test]
    fn unknown_security_protocol_is_config() {
        let mut cfg = sample();
        cfg.security_protocol = Some("KERBEROS".into());
        let err = cfg.assemble(ClientRole::Admin).expect_err("protocol");
        assert!(matches!(err, KafkaError::Config { .. }));
        assert_eq!(err.retry_hint(), crate::RetryHint::Permanent);
    }

    #[test]
    fn sasl_protocol_requires_fields() {
        let mut cfg = sample();
        cfg.security_protocol = Some("SASL_SSL".into());
        let err = cfg.assemble(ClientRole::Admin).expect_err("sasl");
        assert!(matches!(err, KafkaError::Config { field } if field == "sasl_mechanism"));
    }

    #[test]
    fn empty_bootstrap_is_config() {
        let cfg = KafkaConfig::new("  ");
        let err = cfg.assemble(ClientRole::Admin).expect_err("bootstrap");
        assert!(matches!(err, KafkaError::Config { field } if field == "bootstrap_servers"));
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
        fn apply(overrides: &[(&'static str, Option<&str>)]) -> Self {
            let saved = overrides
                .iter()
                .map(|(key, _)| (*key, std::env::var(key).ok()))
                .collect();
            for (key, value) in overrides {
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

    fn unique_name(prefix: &str) -> String {
        format!(
            "{prefix}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        )
    }

    fn sasl_unset() -> [(&'static str, Option<&'static str>); 4] {
        [
            (SECURITY_PROTOCOL_ENV, None),
            (SASL_MECHANISM_ENV, None),
            (SASL_USERNAME_ENV, None),
            (SASL_PASSWORD_NAME_ENV, None),
        ]
    }

    #[test]
    fn from_env_unset_sasl_has_no_password() {
        let _lock = env_lock();
        let _env = EnvRestore::apply(&sasl_unset());
        let root = std::env::temp_dir().join(unique_name("kafka-from-env"));
        std::fs::create_dir_all(&root).expect("temp root");
        let cfg = KafkaConfig::from_env(&SecretSource::with_root(&root)).expect("from_env");
        assert!(cfg.sasl_password.is_none());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn from_env_resolves_password_name_and_debug_redacts() {
        let _lock = env_lock();
        let name = unique_name("kafka_pw");
        let root = std::env::temp_dir().join(unique_name("kafka-from-env"));
        std::fs::create_dir_all(&root).expect("temp root");
        std::fs::write(root.join(&name), "super-secret\n").expect("write secret");
        let _env = EnvRestore::apply(&[
            (SECURITY_PROTOCOL_ENV, None),
            (SASL_MECHANISM_ENV, None),
            (SASL_USERNAME_ENV, None),
            (SASL_PASSWORD_NAME_ENV, Some(name.as_str())),
        ]);
        let cfg = KafkaConfig::from_env(&SecretSource::with_root(&root)).expect("from_env");
        let password = cfg.sasl_password.as_ref().expect("resolved");
        assert_eq!(password.expose(), "super-secret");
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("super-secret"), "{debug}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn from_env_missing_password_name_is_error() {
        let _lock = env_lock();
        let name = unique_name("kafka_missing");
        let root = std::env::temp_dir().join(unique_name("kafka-from-env"));
        std::fs::create_dir_all(&root).expect("temp root");
        let _env = EnvRestore::apply(&[
            (SECURITY_PROTOCOL_ENV, None),
            (SASL_MECHANISM_ENV, None),
            (SASL_USERNAME_ENV, None),
            (SASL_PASSWORD_NAME_ENV, Some(name.as_str())),
        ]);
        let err = KafkaConfig::from_env(&SecretSource::with_root(&root)).expect_err("missing");
        assert!(matches!(err, KafkaError::Secret(_)), "{err}");
        assert_eq!(err.retry_hint(), crate::RetryHint::Permanent);
        let _ = std::fs::remove_dir_all(&root);
    }
}
