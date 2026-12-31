// SPDX-License-Identifier: Apache-2.0
//! Stair-owned Kafka client. Behind `kafka-admin` (config, errors, admin)
//! and `kafka` (topics, consumer, producer).

mod admin;
mod config;
mod error;
mod provision;

#[cfg(feature = "kafka")]
mod consumer;
#[cfg(feature = "kafka")]
mod log;
#[cfg(feature = "kafka")]
mod producer;
#[cfg(feature = "kafka")]
mod record;
#[cfg(feature = "kafka")]
mod topic;

pub use admin::TopicConfig;
pub use config::{GroupId, KafkaConfig};
pub use error::{KafkaError, RawBytes};
pub use provision::KafkaProvision;

#[cfg(feature = "kafka")]
pub use consumer::{KafkaConsumer, StartOffset};
#[cfg(feature = "kafka")]
pub use log::KafkaLog;
#[cfg(feature = "kafka")]
pub use producer::KafkaProducer;
#[cfg(feature = "kafka")]
pub use record::{boundary_offset, stored_boundary, to_log_record, topic_instance};
#[cfg(feature = "kafka")]
pub use topic::{
    Codec, ConsumedMessage, Partition, Payload, RawMessage, SerializedMessage, Topic, TopicRegistry,
};

/// Live tests only: `"<base>.<32 lowercase hex>"` from 16 random bytes, so no two runs share a
/// stream. The log never mints a name; the harness does.
#[cfg(all(feature = "kafka", feature = "test-util"))]
#[must_use]
pub fn unique_stream_name(base: &str) -> stair_log::StreamId {
    let suffix = rand::random::<u128>();
    stair_log::StreamId::new(format!("{base}.{suffix:032x}"))
}
