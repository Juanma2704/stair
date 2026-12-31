// SPDX-License-Identifier: Apache-2.0
//! Live `#[ignore]` Kafka env shared by crate and bin tests.
//!
//! Product construction is [`KafkaConfig::from_env`] plus [`SecretSource`].
//! This module only loads a repo `.env` the same way bin `main()` does and
//! aliases `KAFKA_BOOTSTRAP` when `STAIR_KAFKA_BOOTSTRAP_SERVERS` is unset.

use stair_bridge::{KafkaConfig, SecretSource};

const BOOTSTRAP_SERVERS_ENV: &str = "STAIR_KAFKA_BOOTSTRAP_SERVERS";
const BOOTSTRAP_ALIAS_ENV: &str = "KAFKA_BOOTSTRAP";

pub fn env_nonempty(key: &str) -> Option<String> {
    match std::env::var(key) {
        Ok(value) if !value.trim().is_empty() => Some(value),
        _ => None,
    }
}

/// Non-overriding `.env` load, then `KAFKA_BOOTSTRAP` alias. Idempotent.
fn prepare() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // Same non-overriding load as bin `main()`. A missing `.env` is fine.
        let _ = dotenvy::dotenv();
        if env_nonempty(BOOTSTRAP_SERVERS_ENV).is_some() {
            return;
        }
        let Some(alias) = env_nonempty(BOOTSTRAP_ALIAS_ENV) else {
            return;
        };
        // SAFETY: `ONCE` serializes this write. The key is unset, and `alias`
        // is a bootstrap host, not a password.
        unsafe {
            std::env::set_var(BOOTSTRAP_SERVERS_ENV, alias);
        }
    });
}

/// True when the operator opted into a broker (product var or alias).
///
/// [`KafkaConfig::from_env`] still defaults bootstrap to localhost; live
/// Ingest/Sink skip unless this is set so a missing Warpstream mapping does
/// not look like a successful plaintext connect.
#[allow(dead_code)]
pub fn kafka_opted_in() -> bool {
    prepare();
    env_nonempty(BOOTSTRAP_SERVERS_ENV).is_some()
}

/// Same client construction as the product binaries.
pub fn config_from_env() -> KafkaConfig {
    prepare();
    KafkaConfig::from_env(&SecretSource::from_env())
        .unwrap_or_else(|err| panic!("kafka config from STAIR_KAFKA_* / SecretSource: {err}"))
}
