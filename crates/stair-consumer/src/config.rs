// SPDX-License-Identifier: Apache-2.0
//! Loop cadence, cold-start policy and the assignment.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};
use stair_log::{Partition, Position, StreamId};

/// Cadence and cold-start policy, decoded from the kind's `config_blob`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct LoopConfig {
    /// Interval between flush ticks. Default 5 s.
    #[serde(
        default = "default_commit_interval",
        deserialize_with = "deserialize_secs"
    )]
    pub commit_interval: Duration,
    /// Flush after this many stores. `0` disables the count trigger.
    #[serde(default)]
    pub commit_every: u32,
    /// First wait before a reopen. Doubles on each failed reopen, up to `commit_interval`.
    #[serde(default = "default_reopen_base", deserialize_with = "deserialize_secs")]
    pub reopen_base: Duration,
    /// Where a partition with no resume position starts.
    #[serde(default)]
    pub cold_start: ColdStart,
}

const fn default_commit_interval() -> Duration {
    Duration::from_secs(5)
}

const fn default_reopen_base() -> Duration {
    Duration::from_millis(100)
}

fn deserialize_secs<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    struct Secs;

    impl Visitor<'_> for Secs {
        type Value = Duration;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a non-negative number of seconds")
        }

        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Duration, E> {
            Ok(Duration::from_secs(v))
        }

        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Duration, E> {
            u64::try_from(v)
                .map(Duration::from_secs)
                .map_err(|_| E::custom("a duration must be non-negative"))
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Duration, E> {
            if !v.is_finite() || v < 0.0 {
                return Err(E::custom(
                    "a duration must be a non-negative finite number of seconds",
                ));
            }
            Ok(Duration::from_secs_f64(v))
        }
    }

    deserializer.deserialize_any(Secs)
}

impl Default for LoopConfig {
    fn default() -> Self {
        Self {
            commit_interval: default_commit_interval(),
            commit_every: 0,
            reopen_base: default_reopen_base(),
            cold_start: ColdStart::Start,
        }
    }
}

impl LoopConfig {
    /// Decode from a task `config_blob`. Empty bytes and `{}` are defaults.
    ///
    /// # Errors
    ///
    /// [`ConfigError::LoopConfig`] when the blob is not empty and is not valid JSON for this
    /// struct.
    pub fn from_blob(bytes: &[u8]) -> Result<Self, ConfigError> {
        if bytes.is_empty() {
            return Ok(Self::default());
        }
        serde_json::from_slice(bytes).map_err(ConfigError::LoopConfig)
    }
}

/// Where a partition with no resume position starts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColdStart {
    /// The first record the log still holds. Default.
    #[default]
    Start,
    /// The end boundary the log reports at `assign`.
    End,
}

/// Decode failure of a config blob.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The loop config blob is not the expected JSON.
    #[error("loop config is malformed: {0}")]
    LoopConfig(#[source] serde_json::Error),
}

/// One stream, the instance's partitions, and the boundaries its progress row holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    /// The one stream the loop reads.
    pub stream: StreamId,
    /// From `TaskContext.partitions`. Authoritative.
    pub partitions: Vec<Partition>,
    /// Boundaries claimed in `writer_progress`, for partitions in [`Self::partitions`].
    pub resume: BTreeMap<Partition, Position>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_blob_defaults_for_empty_bytes_and_an_empty_object() {
        let expected = LoopConfig {
            commit_interval: Duration::from_secs(5),
            commit_every: 0,
            reopen_base: Duration::from_millis(100),
            cold_start: ColdStart::Start,
        };
        assert_eq!(LoopConfig::from_blob(b"").unwrap(), expected);
        assert_eq!(LoopConfig::from_blob(b"{}").unwrap(), expected);
    }

    #[test]
    fn from_blob_reads_every_field() {
        let config = LoopConfig::from_blob(
            br#"{"commit_interval": 2, "commit_every": 7, "reopen_base": 0.5, "cold_start": "end"}"#,
        )
        .unwrap();
        assert_eq!(config.commit_interval, Duration::from_secs(2));
        assert_eq!(config.commit_every, 7);
        assert_eq!(config.reopen_base, Duration::from_millis(500));
        assert_eq!(config.cold_start, ColdStart::End);
    }

    #[test]
    fn from_blob_refuses_a_malformed_blob_and_a_negative_duration() {
        for bad in [
            &b"{"[..],
            br#"{"commit_interval": -1}"#,
            br#"{"cold_start": "earliest"}"#,
        ] {
            assert!(
                matches!(LoopConfig::from_blob(bad), Err(ConfigError::LoopConfig(_))),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
    }
}
