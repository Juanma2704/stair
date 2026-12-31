// SPDX-License-Identifier: Apache-2.0
//! Task configuration carried in `TaskInstance.config_blob`: cadence, Sink and Batch payloads.

use std::fmt;
use std::time::Duration;

use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize};

use crate::ids::{ObjectName, OrgId};
use crate::rw::ColdTable;

/// Broker position when a partition has no resume offset.
///
/// Same serde as [`stair_consumer::ColdStart`] (`snake_case`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoopColdStart {
    /// `StartOffset::Earliest`.
    #[default]
    Earliest,
    /// `StartOffset::Latest`.
    Latest,
}

/// Loop cadence on a Sink `config_blob`. Same serde shape as `LoopConfig`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LoopCadence {
    /// Interval between commit ticks, in seconds. Default 5.
    #[serde(
        default = "default_commit_interval",
        deserialize_with = "deserialize_secs",
        serialize_with = "serialize_secs"
    )]
    pub commit_interval: Duration,
    /// Commit after this many stores. `0` disables the count trigger.
    #[serde(default)]
    pub commit_every: u32,
    /// Offset used when a partition has no resume entry.
    #[serde(default)]
    pub cold_start: LoopColdStart,
}

const fn default_commit_interval() -> Duration {
    Duration::from_secs(5)
}

fn serialize_secs<S>(dur: &Duration, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.serialize_f64(dur.as_secs_f64())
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
                .map_err(|_| E::custom("commit_interval must be non-negative"))
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Duration, E> {
            if !v.is_finite() || v < 0.0 {
                return Err(E::custom(
                    "commit_interval must be a non-negative finite number of seconds",
                ));
            }
            Ok(Duration::from_secs_f64(v))
        }
    }

    deserializer.deserialize_any(Secs)
}

impl LoopCadence {
    /// Field-wise constructor. [`Self::default`] is interval 5 s / `commit_every`
    /// 0 / [`LoopColdStart::Earliest`]. A Sink blob that omits `consumer` uses
    /// 5 s / 2_000 instead.
    pub fn new(commit_interval: Duration, commit_every: u32, cold_start: LoopColdStart) -> Self {
        Self {
            commit_interval,
            commit_every,
            cold_start,
        }
    }
}

impl Default for LoopCadence {
    fn default() -> Self {
        Self::new(default_commit_interval(), 0, LoopColdStart::Earliest)
    }
}

/// Sink blob default cadence: 5 s / 2_000 / [`LoopColdStart::Earliest`].
///
/// Not [`LoopCadence::default`] — that sets `commit_every = 0`.
fn sink_cadence() -> LoopCadence {
    LoopCadence::new(Duration::from_secs(5), 2_000, LoopColdStart::Earliest)
}

const fn default_batch_tick() -> Duration {
    Duration::from_secs(5)
}

/// Per-row serving budget used by [`cadence_fits`]. Remote Postgres RTT, not localhost.
pub const SINK_ROW_BUDGET: Duration = Duration::from_millis(5);

/// Ceiling for an implied Sink flush. Tied to the worker reset window by a
/// worker-side const assertion against `DEFAULT_RESET_GRACE`.
pub const SINK_FLUSH_BUDGET_CEILING: Duration = Duration::from_secs(30);

/// Whether `commit_every` rows can finish inside [`SINK_FLUSH_BUDGET_CEILING`].
///
/// `implied_flush = commit_every × 5 ms`. Default `2_000` fits (10 s); `6_000` fits
/// (30 s); `6_001` does not. `commit_every == 0` is refused separately.
#[must_use]
pub fn cadence_fits(commit_every: u32) -> bool {
    SINK_ROW_BUDGET
        .checked_mul(commit_every)
        .is_some_and(|implied| implied <= SINK_FLUSH_BUDGET_CEILING)
}

/// Wire payload inside a Sink `TaskInstance.config_blob`. Not a catalog row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SinkConfig {
    /// Organisation this task consumes and writes for.
    pub org: OrgId,
    /// Verbatim `TaskSpecRecord.input`. The controller copies; it never parses.
    pub sink_config: String,
    /// Nested consumer cadence. Omitted → 5 s / 2_000 / Earliest, not [`LoopCadence::default`].
    #[serde(default = "sink_cadence")]
    pub consumer: LoopCadence,
}

impl SinkConfig {
    /// Build an assignment payload.
    pub fn new(org: OrgId, sink_config: impl Into<String>, consumer: LoopCadence) -> Self {
        Self {
            org,
            sink_config: sink_config.into(),
            consumer,
        }
    }
}

/// One catalog table on the Batch wire. `cold` is `None` when not mirrored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TableRead {
    /// Logical table name. Bare; the worker resolves against this list.
    pub name: ObjectName,
    /// Present iff the spec is mirrored. Omitted → hot-only.
    #[serde(default)]
    pub cold: Option<ColdTable>,
}

impl TableRead {
    /// Field-wise constructor.
    pub fn new(name: ObjectName, cold: Option<ColdTable>) -> Self {
        Self { name, cold }
    }
}

/// Wire payload inside a Batch `TaskInstance.config_blob`. Not a catalog row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct BatchConfig {
    /// Organisation this task consumes for.
    pub org: OrgId,
    /// Verbatim `TaskSpecRecord.input`. The controller copies; it never parses.
    pub batch_config: String,
    /// Detector and ticker period, in seconds. Omitted → 5 s.
    #[serde(
        default = "default_batch_tick",
        deserialize_with = "deserialize_secs",
        serialize_with = "serialize_secs"
    )]
    pub tick: Duration,
}

impl BatchConfig {
    /// Build an assignment payload.
    pub fn new(org: OrgId, batch_config: impl Into<String>, tick: Duration) -> Self {
        Self {
            org,
            batch_config: batch_config.into(),
            tick,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample_sink() -> SinkConfig {
        SinkConfig::new(OrgId::new("acme"), r#"{"serving":[]}"#, sink_cadence())
    }

    #[test]
    fn sink_config_encoding_is_canonical() {
        let config = sample_sink();
        let first = serde_json::to_vec(&config).expect("encode");
        let decoded: SinkConfig = serde_json::from_slice(&first).expect("decode");
        let second = serde_json::to_vec(&decoded).expect("re-encode");
        assert_eq!(first, second);
        assert_eq!(decoded.sink_config, r#"{"serving":[]}"#);
        assert_eq!(decoded.consumer.commit_every, 2_000);
        assert_eq!(decoded.consumer.commit_interval, Duration::from_secs(5));
        assert_eq!(decoded.consumer.cold_start, LoopColdStart::Earliest);
    }

    #[test]
    fn cadence_fits_default_and_rejects_over_budget() {
        assert!(cadence_fits(2_000));
        assert!(cadence_fits(1));
        assert!(cadence_fits(6_000));
        assert!(!cadence_fits(6_001));
        assert!(!cadence_fits(10_000));
    }

    #[test]
    fn sink_config_omitted_consumer_is_sink_cadence_not_loop_default() {
        let raw = serde_json::json!({
            "org": "acme",
            "sink_config": "{}"
        });
        let decoded: SinkConfig = serde_json::from_value(raw).expect("decode");
        assert_eq!(decoded.consumer.commit_every, 2_000);
        assert_eq!(decoded.consumer.commit_interval, Duration::from_secs(5));
        assert_ne!(
            decoded.consumer.commit_every,
            LoopCadence::default().commit_every
        );
    }

    fn sample_batch() -> BatchConfig {
        BatchConfig::new(
            OrgId::new("acme"),
            r#"{"workflows":[]}"#,
            default_batch_tick(),
        )
    }

    #[test]
    fn batch_config_encoding_is_canonical() {
        let config = sample_batch();
        let first = serde_json::to_vec(&config).expect("encode");
        let decoded: BatchConfig = serde_json::from_slice(&first).expect("decode");
        let second = serde_json::to_vec(&decoded).expect("re-encode");
        assert_eq!(first, second);
        assert_eq!(decoded.batch_config, r#"{"workflows":[]}"#);
        assert_eq!(decoded.tick, Duration::from_secs(5));
    }

    #[test]
    fn batch_config_refuses_a_blob_that_still_names_consumer() {
        let json = r#"{"org":"acme","batch_config":"{}","consumer":{"commit_every":1}}"#;
        assert!(serde_json::from_str::<BatchConfig>(json).is_err());
    }

    #[test]
    fn batch_config_omitted_tick_is_five_seconds() {
        let raw = serde_json::json!({
            "org": "acme",
            "batch_config": "{}"
        });
        let decoded: BatchConfig = serde_json::from_value(raw).expect("decode");
        assert_eq!(decoded.tick, Duration::from_secs(5));
    }

    #[test]
    fn batch_config_round_trips_a_non_default_tick() {
        let config = BatchConfig::new(OrgId::new("acme"), "{}", Duration::from_secs(9));
        let bytes = serde_json::to_vec(&config).expect("encode");
        let decoded: BatchConfig = serde_json::from_slice(&bytes).expect("decode");
        assert_eq!(decoded.tick, Duration::from_secs(9));
    }

    #[test]
    fn duplicated_state_is_retired_on_the_wire() {
        let json = r#"{"name":"t","cold":{"namespace":["acme"],"name":"t","state":"duplicated"}}"#;
        assert!(serde_json::from_str::<TableRead>(json).is_err());
    }

    #[test]
    fn tables_unknown_state_is_decode_error() {
        let json = r#"{"name":"t","cold":{"namespace":["acme"],"name":"t","state":"bogus"}}"#;
        let err = serde_json::from_str::<TableRead>(json).expect_err("unknown state");
        let msg = err.to_string();
        assert!(
            msg.contains("unknown variant"),
            "expected unknown-variant error, got {msg}"
        );
    }
}
