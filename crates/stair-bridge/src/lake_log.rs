// SPDX-License-Identifier: Apache-2.0
//! Deployment log backend (D-PG1, PD3): one setting, read once at boot.

use thiserror::Error;

const ENV_KEY: &str = "STAIR_LAKE_LOG";

/// Which log backend this deployment runs for every Lake stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LakeLogKind {
    /// The Kafka scale fallback.
    Kafka,
    /// `PgLog`, the default.
    Pg,
}

/// Lake topic durability profile (D-CT61). The standard profile is the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LakeKafkaProfile {
    /// Three replicas, two in sync (D-CT13).
    Standard,
    /// One replica, one in sync: local single-broker development only.
    SingleBrokerDev,
}

/// `STAIR_LAKE_LOG` held a value other than `kafka` or `pg`.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("{ENV_KEY} must be `kafka` or `pg`")]
pub struct LakeLogKindError;

impl LakeLogKind {
    /// `STAIR_LAKE_LOG`: `kafka` or `pg`; unset means `pg`. Any other value is an error.
    ///
    /// # Errors
    ///
    /// [`LakeLogKindError`] for any other value, including an empty or non-UTF-8 one.
    pub fn from_env() -> Result<Self, LakeLogKindError> {
        match std::env::var(ENV_KEY) {
            Ok(value) => Self::parse(Some(value)),
            Err(std::env::VarError::NotPresent) => Self::parse(None),
            Err(std::env::VarError::NotUnicode(_)) => Err(LakeLogKindError),
        }
    }

    fn parse(value: Option<String>) -> Result<Self, LakeLogKindError> {
        match value.as_deref() {
            None | Some("pg") => Ok(Self::Pg),
            Some("kafka") => Ok(Self::Kafka),
            Some(_) => Err(LakeLogKindError),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(value: Option<&str>) -> Result<LakeLogKind, LakeLogKindError> {
        LakeLogKind::parse(value.map(str::to_owned))
    }

    #[test]
    fn lake_log_unset_and_pg_give_pg() {
        assert_eq!(parse(None), Ok(LakeLogKind::Pg));
        assert_eq!(parse(Some("pg")), Ok(LakeLogKind::Pg));
    }

    #[test]
    fn lake_log_kafka_gives_kafka() {
        assert_eq!(parse(Some("kafka")), Ok(LakeLogKind::Kafka));
    }

    #[test]
    fn lake_log_near_misses_are_errors() {
        for bad in ["kafkaa", "PG", "", "pg ", "Kafka"] {
            assert_eq!(parse(Some(bad)), Err(LakeLogKindError), "{bad:?}");
        }
    }
}
