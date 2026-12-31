// SPDX-License-Identifier: Apache-2.0
//! Assign-only consumer. No `subscribe`; partitions come from the controller.

use std::time::Duration;

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::{Offset, TopicPartitionList};

use crate::ids::TopicName;

use super::config::{ClientRole, GroupId, KafkaConfig};
use super::error::{KafkaError, map_rdkafka};
use super::topic::{Partition, RawMessage};

const SEEK_TIMEOUT: Duration = Duration::from_secs(30);

/// Resume position applied with [`KafkaConsumer::assign`] / [`KafkaConsumer::seek`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartOffset {
    /// `Offset::Beginning`.
    Earliest,
    /// `Offset::End`.
    Latest,
    /// An exact offset.
    Exact(i64),
}

impl StartOffset {
    fn to_rdkafka(self) -> Offset {
        match self {
            Self::Earliest => Offset::Beginning,
            Self::Latest => Offset::End,
            Self::Exact(n) => Offset::Offset(n),
        }
    }
}

/// High-level consumer bound to one assignment. Group id is a lag-dashboard label.
pub struct KafkaConsumer {
    inner: StreamConsumer,
}

impl KafkaConsumer {
    pub(crate) fn from_config(config: &KafkaConfig, group: &GroupId) -> Result<Self, KafkaError> {
        if group.as_str().trim().is_empty() {
            return Err(KafkaError::config("group.id"));
        }
        let mut cfg = config.to_rdkafka(ClientRole::Consumer)?;
        cfg.set("group.id", group.as_str());
        let inner: StreamConsumer = cfg.create().map_err(map_rdkafka)?;
        Ok(Self { inner })
    }

    /// Apply a controller-chosen assignment. Each partition has an explicit start.
    ///
    /// # Errors
    ///
    /// Returns a classified [`KafkaError`] if librdkafka rejects the assignment.
    pub fn assign(&self, parts: &[(TopicName, Partition, StartOffset)]) -> Result<(), KafkaError> {
        let mut tpl = TopicPartitionList::with_capacity(parts.len());
        for (topic, partition, start) in parts {
            tpl.add_partition_offset(topic.as_str(), partition.id(), start.to_rdkafka())
                .map_err(map_rdkafka)?;
        }
        Consumer::assign(&self.inner, &tpl).map_err(map_rdkafka)
    }

    /// Wait for the next message. Does not decode.
    ///
    /// # Errors
    ///
    /// Returns a classified [`KafkaError`] on a consumer or broker failure.
    pub async fn recv(&self) -> Result<RawMessage<'_>, KafkaError> {
        let msg = self.inner.recv().await.map_err(map_rdkafka)?;
        Ok(RawMessage::from_borrowed(msg))
    }

    /// Pause consumption on `parts`.
    ///
    /// # Errors
    ///
    /// Returns a classified [`KafkaError`] if librdkafka rejects the pause.
    pub fn pause(&self, parts: &[(TopicName, Partition)]) -> Result<(), KafkaError> {
        self.inner
            .pause(&partition_list(parts))
            .map_err(map_rdkafka)
    }

    /// Resume consumption on `parts`.
    ///
    /// # Errors
    ///
    /// Returns a classified [`KafkaError`] if librdkafka rejects the resume.
    pub fn resume(&self, parts: &[(TopicName, Partition)]) -> Result<(), KafkaError> {
        self.inner
            .resume(&partition_list(parts))
            .map_err(map_rdkafka)
    }

    /// Seek `topic`/`p` to `to`.
    ///
    /// # Errors
    ///
    /// Returns a classified [`KafkaError`] if librdkafka rejects the seek.
    pub fn seek(&self, topic: &TopicName, p: Partition, to: StartOffset) -> Result<(), KafkaError> {
        self.inner
            .seek(topic.as_str(), p.id(), to.to_rdkafka(), SEEK_TIMEOUT)
            .map_err(map_rdkafka)
    }
}

fn partition_list(parts: &[(TopicName, Partition)]) -> TopicPartitionList {
    let mut tpl = TopicPartitionList::with_capacity(parts.len());
    for (topic, partition) in parts {
        tpl.add_partition(topic.as_str(), partition.id());
    }
    tpl
}

impl KafkaConfig {
    /// Build a consumer for `group`. Synchronous: `ClientConfig::create` starts
    /// librdkafka threads without a network round trip.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Config`] when bootstrap, security, SASL, or `group`
    /// is invalid.
    pub fn connect_consumer(&self, group: &GroupId) -> Result<KafkaConsumer, KafkaError> {
        KafkaConsumer::from_config(self, group)
    }
}
