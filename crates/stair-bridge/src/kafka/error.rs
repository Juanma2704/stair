// SPDX-License-Identifier: Apache-2.0
//! Kafka errors. Unclassified broker failures are Retryable; named rows are Permanent.

use std::error::Error as StdError;

use rdkafka::error::{KafkaError as RdKafkaError, RDKafkaErrorCode};

use crate::ids::TopicName;
use crate::retry::RetryHint;

/// Key, value, and timestamp copied off a message that failed to decode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBytes {
    /// Raw key. `None` when the record had no key.
    pub key: Option<Vec<u8>>,
    /// Raw value. `None` when the record had no value.
    pub value: Option<Vec<u8>>,
    /// Broker timestamp, milliseconds, or `0` when unavailable.
    pub timestamp_ms: i64,
}

/// Classified Kafka (or config) failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum KafkaError {
    /// Unclassified librdkafka failure. Retryable.
    #[error("kafka broker error")]
    Broker {
        /// Preserved driver error.
        #[source]
        source: Box<dyn StdError + Send + Sync + 'static>,
    },
    /// Topic still missing after create.
    #[error("topic {topic} not found on the broker")]
    TopicNotFound {
        /// Topic that was expected to exist.
        topic: TopicName,
    },
    /// Create future still pending at the finalize timeout.
    #[error("timed out waiting for topic creation")]
    CreateTimeout,
    /// `TOPIC_AUTHORIZATION_FAILED` on metadata or create.
    #[error("topic authorization failed")]
    Permission,
    /// Conflicting re-`register` of the same name.
    #[error("topic {topic} already registered with a different declaration")]
    TopicConfigConflict {
        /// Topic whose second declaration disagreed.
        topic: TopicName,
    },
    /// Codec mismatch or encode failure. Permanent.
    #[error("serialize failed: {reason}")]
    Serialize {
        /// Why encoding failed.
        reason: String,
    },
    /// Codec mismatch or malformed payload. Permanent. Coordinates for poison-skip.
    #[error("deserialize failed at {topic} partition {partition} offset {offset}: {reason}")]
    Deserialize {
        /// Topic of the poison message.
        topic: TopicName,
        /// Partition of the poison message.
        partition: i32,
        /// Offset of the poison message.
        offset: i64,
        /// Why decoding failed.
        reason: String,
        /// Raw key, value, and timestamp. Filled only by `Topic::deserialize`.
        raw: Option<Box<RawBytes>>,
    },
    /// Validation at `connect_*`. Permanent.
    #[error("invalid config: {field}")]
    Config {
        /// Field that was missing or invalid.
        field: String,
    },
    /// SASL password name was set but could not be resolved. Permanent.
    #[error("kafka sasl password: {0}")]
    Secret(#[from] crate::secret::SecretError),
}

impl KafkaError {
    pub(crate) fn broker<E>(source: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self::Broker {
            source: Box::new(source),
        }
    }

    pub(crate) fn topic_not_found(topic: TopicName) -> Self {
        Self::TopicNotFound { topic }
    }

    #[cfg(feature = "kafka")]
    pub(crate) fn topic_config_conflict(topic: TopicName) -> Self {
        Self::TopicConfigConflict { topic }
    }

    #[cfg(feature = "kafka")]
    pub(crate) fn serialize(reason: impl Into<String>) -> Self {
        Self::Serialize {
            reason: reason.into(),
        }
    }

    #[cfg(feature = "kafka")]
    pub(crate) fn deserialize(
        topic: TopicName,
        partition: i32,
        offset: i64,
        reason: impl Into<String>,
    ) -> Self {
        Self::Deserialize {
            topic,
            partition,
            offset,
            reason: reason.into(),
            raw: None,
        }
    }

    pub(crate) fn config(field: impl Into<String>) -> Self {
        Self::Config {
            field: field.into(),
        }
    }

    /// Controller retry hint. Unclassified broker errors are Retryable.
    pub fn retry_hint(&self) -> RetryHint {
        match self {
            Self::Broker { .. } | Self::TopicNotFound { .. } | Self::CreateTimeout => {
                RetryHint::Retryable
            }
            Self::Permission
            | Self::TopicConfigConflict { .. }
            | Self::Serialize { .. }
            | Self::Deserialize { .. }
            | Self::Config { .. }
            | Self::Secret(_) => RetryHint::Permanent,
        }
    }

    /// Stable redacted key. Never a topic name, never a broker string.
    pub fn redacted_message(&self) -> &'static str {
        match self {
            Self::TopicNotFound { .. } => "topic_not_found",
            Self::CreateTimeout => "timeout",
            Self::Permission => "permission",
            Self::TopicConfigConflict { .. } => "topic_config",
            Self::Config { .. } => "config",
            Self::Secret(_) => "secret",
            Self::Serialize { .. } | Self::Deserialize { .. } => "codec",
            Self::Broker { .. } => "broker",
        }
    }
}

/// Map a librdkafka error. Named codes win; everything else is Retryable [`KafkaError::Broker`].
///
/// `rdkafka::error::KafkaError::rdkafka_error_code` returns `None` for [`RdKafkaError::AdminOp`],
/// so that variant is unwrapped here.
pub(crate) fn map_rdkafka(err: RdKafkaError) -> KafkaError {
    match &err {
        RdKafkaError::ClientConfig(_, _, _, _) | RdKafkaError::ClientCreation(_) => {
            return KafkaError::config("rdkafka");
        }
        _ => {}
    }
    let code = match &err {
        RdKafkaError::AdminOp(code) => Some(*code),
        other => other.rdkafka_error_code(),
    };
    match code {
        Some(RDKafkaErrorCode::TopicAuthorizationFailed) => KafkaError::Permission,
        Some(RDKafkaErrorCode::UnknownTopicOrPartition) => {
            KafkaError::topic_not_found(TopicName::new(""))
        }
        _ => KafkaError::broker(err),
    }
}

pub(crate) fn map_error_code(code: RDKafkaErrorCode) -> KafkaError {
    map_rdkafka(RdKafkaError::AdminOp(code))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::error::KafkaError as RdKafkaError;

    #[test]
    fn unclassified_is_retryable() {
        let err = map_rdkafka(RdKafkaError::MetadataFetch(
            RDKafkaErrorCode::BrokerNotAvailable,
        ));
        assert!(matches!(err, KafkaError::Broker { .. }));
        assert_eq!(err.retry_hint(), RetryHint::Retryable);
        assert_eq!(err.redacted_message(), "broker");
    }

    #[test]
    fn authorization_failed_is_permanent_permission() {
        let err = map_rdkafka(RdKafkaError::AdminOp(
            RDKafkaErrorCode::TopicAuthorizationFailed,
        ));
        assert!(matches!(err, KafkaError::Permission));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
    }

    #[test]
    fn unknown_topic_is_named_retryable() {
        let err = map_rdkafka(RdKafkaError::MetadataFetch(
            RDKafkaErrorCode::UnknownTopicOrPartition,
        ));
        assert!(matches!(err, KafkaError::TopicNotFound { .. }));
        assert_eq!(err.retry_hint(), RetryHint::Retryable);
    }

    #[test]
    fn client_creation_is_permanent_config() {
        let err = map_rdkafka(RdKafkaError::ClientCreation("bad conf".into()));
        assert!(matches!(err, KafkaError::Config { .. }));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn deserialize_carries_coordinates() {
        let err = KafkaError::deserialize(TopicName::new("acme.orders"), 3, 42, "truncated int");
        match err {
            KafkaError::Deserialize {
                topic,
                partition,
                offset,
                raw,
                ..
            } => {
                assert_eq!(topic.as_str(), "acme.orders");
                assert_eq!(partition, 3);
                assert_eq!(offset, 42);
                assert!(raw.is_none());
            }
            other => panic!("expected Deserialize, got {other:?}"),
        }
        assert_eq!(
            KafkaError::deserialize(TopicName::new("t"), 0, 0, "x").retry_hint(),
            RetryHint::Permanent
        );
    }
}
