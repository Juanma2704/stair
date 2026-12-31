// SPDX-License-Identifier: Apache-2.0
//! `KafkaProvision`: the controller's `LogProvision` over Kafka (D-LT6). Creates a stream with the
//! durable profile, reads the settings back and audits them. It holds no producer and no consumer.

use async_trait::async_trait;
use stair_log::{LogProvision, Partition, ProvisionError, StreamId, StreamInfo, StreamSpec};

use super::admin::{AuditedTopicConfig, KafkaAdmin, TopicConfig};
use super::config::KafkaConfig;
use super::error::KafkaError;
use crate::ids::TopicName;
use crate::lake_log::LakeKafkaProfile;
use crate::retry::RetryHint;

/// How often and how long `ensure` waits for a created topic to become visible.
const VISIBLE_ATTEMPTS: u32 = 40;
const VISIBLE_POLL: std::time::Duration = std::time::Duration::from_millis(250);

/// `LogProvision` for a Kafka cluster. Only the controller holds one.
pub struct KafkaProvision {
    admin: KafkaAdmin,
    profile: LakeKafkaProfile,
}

impl KafkaProvision {
    /// Builds the admin client from `config`. Opens no connection.
    ///
    /// # Errors
    ///
    /// [`KafkaError`] when the config is invalid.
    pub fn connect(config: &KafkaConfig, profile: LakeKafkaProfile) -> Result<Self, KafkaError> {
        Ok(Self {
            admin: KafkaAdmin::from_config(config)?,
            profile,
        })
    }

    /// Live tests only: deletes the stream's topic after a run.
    ///
    /// # Errors
    ///
    /// A classified [`KafkaError`] when the broker rejects the delete.
    #[cfg(feature = "test-util")]
    pub async fn delete(&self, stream: &StreamId) -> Result<(), KafkaError> {
        self.admin
            .delete_topics(&[TopicName::new(stream.as_str())])
            .await
    }

    /// A created topic takes a moment to show, with its settings, in every broker's metadata:
    /// read it back until it audits clean, within a bound. Real drift still ends as `NotDurable`.
    async fn audited_after_create(
        &self,
        topic: &TopicName,
        want: &TopicConfig,
    ) -> Result<Option<AuditedTopicConfig>, ProvisionError> {
        let mut found = self.audited(topic).await?;
        for _ in 0..VISIBLE_ATTEMPTS {
            if found
                .as_ref()
                .is_some_and(|found| audit(found, want).is_ok())
            {
                break;
            }
            tokio::time::sleep(VISIBLE_POLL).await;
            found = self.audited(topic).await?;
        }
        Ok(found)
    }

    async fn audited(
        &self,
        topic: &TopicName,
    ) -> Result<Option<AuditedTopicConfig>, ProvisionError> {
        let mut found = self
            .admin
            .topic_configs(std::slice::from_ref(topic))
            .await
            .map_err(provision_error)?;
        Ok(found.remove(topic).flatten())
    }
}

#[async_trait]
impl LogProvision for KafkaProvision {
    async fn ensure(
        &self,
        stream: &StreamId,
        spec: &StreamSpec,
    ) -> Result<StreamInfo, ProvisionError> {
        let topic = TopicName::new(stream.as_str());
        let partitions = i32::try_from(spec.partitions.get())
            .map_err(|_| ProvisionError::Refused("partition count out of range".to_owned()))?;
        let max_record_bytes = i32::try_from(spec.max_record_bytes.get())
            .map_err(|_| ProvisionError::Refused("record limit out of range".to_owned()))?;
        let want = self.profile.topic_config(partitions, max_record_bytes);

        let mut found = self.audited(&topic).await?;
        if found.is_none() {
            self.admin
                .create(&[(topic.clone(), want.clone())])
                .await
                .map_err(provision_error)?;
            found = self.audited_after_create(&topic, &want).await?;
        }
        let Some(found) = found else {
            return Err(ProvisionError::Unavailable(
                "topic not visible after create".to_owned(),
            ));
        };
        audit(&found, &want)?;
        Ok(info_of(&found))
    }

    async fn describe(&self, stream: &StreamId) -> Result<Option<StreamInfo>, ProvisionError> {
        let topic = TopicName::new(stream.as_str());
        let mut found = self
            .admin
            .inspect(std::slice::from_ref(&topic))
            .await
            .map_err(provision_error)?;
        Ok(found.remove(&topic).flatten().map(|meta| StreamInfo {
            partitions: partitions_of(meta.num_partitions),
        }))
    }
}

/// Every audited setting must equal the profile's expectation. The partition count is not
/// compared: the spec's count is an upper bound, and an existing topic is never altered.
fn audit(found: &AuditedTopicConfig, want: &TopicConfig) -> Result<(), ProvisionError> {
    let wanted = |key: &str| want.extra_config.get(key).map_or("", String::as_str);
    let holds = found.replication_factor == want.replication_factor
        && found.min_insync_replicas == wanted("min.insync.replicas")
        && found.unclean_leader_election_enable == wanted("unclean.leader.election.enable")
        && found.retention_ms == wanted("retention.ms")
        && found.retention_bytes == wanted("retention.bytes")
        && found.cleanup_policy == wanted("cleanup.policy")
        && found.max_message_bytes == wanted("max.message.bytes");
    if holds {
        Ok(())
    } else {
        Err(ProvisionError::NotDurable)
    }
}

fn info_of(found: &AuditedTopicConfig) -> StreamInfo {
    StreamInfo {
        partitions: partitions_of(found.num_partitions),
    }
}

fn partitions_of(count: i32) -> Vec<Partition> {
    (0..u32::try_from(count).unwrap_or_default())
        .map(Partition::new)
        .collect()
}

/// A retryable broker fault is `Unavailable`; anything else is a refusal. Carries no payload.
fn provision_error(error: KafkaError) -> ProvisionError {
    match error.retry_hint() {
        RetryHint::Retryable => ProvisionError::Unavailable(error.to_string()),
        RetryHint::Permanent => ProvisionError::Refused(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RECORD_LIMIT: i32 = 524_288;

    fn expected() -> TopicConfig {
        LakeKafkaProfile::Standard.topic_config(6, RECORD_LIMIT)
    }

    fn observed() -> AuditedTopicConfig {
        AuditedTopicConfig {
            unclean_leader_election_enable: "false".into(),
            min_insync_replicas: "2".into(),
            replication_factor: 3,
            num_partitions: 6,
            retention_ms: "-1".into(),
            retention_bytes: "-1".into(),
            cleanup_policy: "delete".into(),
            max_message_bytes: RECORD_LIMIT.to_string(),
        }
    }

    #[test]
    fn a_topic_made_by_the_profile_audits_clean() {
        assert_eq!(audit(&observed(), &expected()), Ok(()));
    }

    #[test]
    fn each_drifted_setting_is_not_durable() {
        let drifts: [fn(&mut AuditedTopicConfig); 7] = [
            |c| c.replication_factor = 1,
            |c| c.min_insync_replicas = "1".to_owned(),
            |c| c.unclean_leader_election_enable = "true".to_owned(),
            |c| c.retention_ms = "604800000".to_owned(),
            |c| c.retention_bytes = "1".to_owned(),
            |c| c.cleanup_policy = "compact".to_owned(),
            |c| c.max_message_bytes = "1".to_owned(),
        ];
        for drift in drifts {
            let mut changed = observed();
            drift(&mut changed);
            assert_eq!(
                audit(&changed, &expected()),
                Err(ProvisionError::NotDurable)
            );
        }
    }

    #[test]
    fn a_larger_partition_count_is_not_a_drift() {
        let mut more = observed();
        more.num_partitions = 12;
        assert_eq!(audit(&more, &expected()), Ok(()));
    }

    #[test]
    fn the_single_broker_profile_audits_against_itself_only() {
        let dev = LakeKafkaProfile::SingleBrokerDev.topic_config(1, RECORD_LIMIT);
        let mut dev_topic = observed();
        dev_topic.replication_factor = 1;
        dev_topic.min_insync_replicas = "1".into();
        assert_eq!(audit(&dev_topic, &dev), Ok(()));
        assert_eq!(
            audit(&dev_topic, &expected()),
            Err(ProvisionError::NotDurable)
        );
    }

    #[test]
    fn a_retryable_kafka_error_is_unavailable_and_any_other_is_refused() {
        let retryable = KafkaError::broker(std::io::Error::other("down"));
        assert!(matches!(
            provision_error(retryable),
            ProvisionError::Unavailable(_)
        ));
        assert!(matches!(
            provision_error(KafkaError::Permission),
            ProvisionError::Refused(_)
        ));
        assert!(matches!(
            provision_error(KafkaError::config("x")),
            ProvisionError::Refused(_)
        ));
    }

    #[test]
    fn partitions_are_listed_in_index_order() {
        assert_eq!(
            partitions_of(3),
            [Partition::new(0), Partition::new(1), Partition::new(2)]
        );
        assert!(partitions_of(-1).is_empty());
    }
}
