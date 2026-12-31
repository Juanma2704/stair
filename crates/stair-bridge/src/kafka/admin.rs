// SPDX-License-Identifier: Apache-2.0
//! The Kafka admin client and the durable-profile settings. Private to `provision.rs`: only the
//! controller creates topics, and only through `LogProvision` (D-LT6).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rdkafka::admin::{
    AdminClient, AdminOptions, NewTopic, OwnedResourceSpecifier, ResourceSpecifier,
    TopicReplication,
};
use rdkafka::error::RDKafkaErrorCode;

use crate::ids::TopicName;
use crate::lake_log::LakeKafkaProfile;

use super::config::{ClientRole, KafkaConfig};
use super::error::{KafkaError, map_error_code, map_rdkafka};

const METADATA_TIMEOUT: Duration = Duration::from_secs(30);
const CREATE_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CREATE_FINALIZE_TIMEOUT: Duration = Duration::from_secs(60);

const KEY_MIN_INSYNC_REPLICAS: &str = "min.insync.replicas";
const KEY_UNCLEAN_LEADER_ELECTION: &str = "unclean.leader.election.enable";
const KEY_RETENTION_MS: &str = "retention.ms";
const KEY_RETENTION_BYTES: &str = "retention.bytes";
const KEY_CLEANUP_POLICY: &str = "cleanup.policy";
const KEY_MAX_MESSAGE_BYTES: &str = "max.message.bytes";
const LAKE_UNCLEAN_LEADER_ELECTION: &str = "false";
const LAKE_RETENTION_MS: &str = "-1";
const LAKE_RETENTION_BYTES: &str = "-1";
const LAKE_CLEANUP_POLICY: &str = "delete";

/// Create-time topic configuration. An existing topic's broker config is authoritative.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicConfig {
    /// Partition count to request on create. Default `1`.
    pub num_partitions: i32,
    /// Replication factor. `-1` means broker default.
    pub replication_factor: i32,
    /// Extra topic config (`cleanup.policy`, …) applied only on create.
    pub extra_config: BTreeMap<String, String>,
}

impl Default for TopicConfig {
    fn default() -> Self {
        Self {
            num_partitions: 1,
            replication_factor: -1,
            extra_config: BTreeMap::new(),
        }
    }
}

impl TopicConfig {
    /// `num_partitions` partitions and broker-default replication.
    pub fn new(num_partitions: i32) -> Self {
        Self {
            num_partitions,
            ..Self::default()
        }
    }
}

impl LakeKafkaProfile {
    /// D-CT13 + PA-14 settings; `max_message_bytes` is the caller's PA-28 limit.
    #[must_use]
    pub fn topic_config(self, num_partitions: i32, max_message_bytes: i32) -> TopicConfig {
        let (replication_factor, min_insync_replicas) = match self {
            Self::Standard => (3, "2"),
            Self::SingleBrokerDev => (1, "1"),
        };
        TopicConfig {
            num_partitions,
            replication_factor,
            extra_config: BTreeMap::from([
                (
                    KEY_MIN_INSYNC_REPLICAS.to_owned(),
                    min_insync_replicas.to_owned(),
                ),
                (
                    KEY_UNCLEAN_LEADER_ELECTION.to_owned(),
                    LAKE_UNCLEAN_LEADER_ELECTION.to_owned(),
                ),
                (KEY_RETENTION_MS.to_owned(), LAKE_RETENTION_MS.to_owned()),
                (
                    KEY_RETENTION_BYTES.to_owned(),
                    LAKE_RETENTION_BYTES.to_owned(),
                ),
                (
                    KEY_CLEANUP_POLICY.to_owned(),
                    LAKE_CLEANUP_POLICY.to_owned(),
                ),
                (
                    KEY_MAX_MESSAGE_BYTES.to_owned(),
                    max_message_bytes.to_string(),
                ),
            ]),
        }
    }
}

/// The settings the Lake topic audit reads (spec § 4.7 / program § 4.4).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct AuditedTopicConfig {
    /// Topic `unclean.leader.election.enable`, broker string.
    pub unclean_leader_election_enable: String,
    /// Topic `min.insync.replicas`, broker string.
    pub min_insync_replicas: String,
    /// Replication factor from partition replica lists.
    pub replication_factor: i32,
    /// Partition count on the broker.
    pub num_partitions: i32,
    /// Topic `retention.ms`, broker string.
    pub retention_ms: String,
    /// Topic `retention.bytes`, broker string.
    pub retention_bytes: String,
    /// Topic `cleanup.policy`, broker string.
    pub cleanup_policy: String,
    /// Topic `max.message.bytes`, broker string.
    pub max_message_bytes: String,
}

/// What a metadata request found for one topic.
pub(super) struct TopicMeta {
    pub(super) num_partitions: i32,
    /// From the first partition's replica list.
    pub(super) replication_factor: i32,
}

/// Live admin handle. Owns an [`AdminClient`]. Metadata uses a cloned `Arc` handle
/// inside `spawn_blocking`.
pub(super) struct KafkaAdmin {
    inner: Arc<AdminClient<rdkafka::client::DefaultClientContext>>,
}

impl KafkaAdmin {
    pub(crate) fn from_config(config: &KafkaConfig) -> Result<Self, KafkaError> {
        let mut cfg = config.to_rdkafka(ClientRole::Admin)?;
        // Inspect must not auto-create: Kafka would land 1 partition instead of the declared
        // count.
        cfg.set("allow.auto.create.topics", "false");
        cfg.set("metadata.max.age.ms", "1");
        cfg.set("topic.metadata.refresh.interval.ms", "100");
        let admin: AdminClient<_> = cfg.create().map_err(map_rdkafka)?;
        Ok(Self {
            inner: Arc::new(admin),
        })
    }

    /// Delete `names`. Unknown topics are success.
    ///
    /// # Errors
    ///
    /// Returns a classified [`KafkaError`] if the broker rejects the request.
    #[cfg(feature = "test-util")]
    pub(super) async fn delete_topics(&self, names: &[TopicName]) -> Result<(), KafkaError> {
        if names.is_empty() {
            return Ok(());
        }
        let names: Vec<&str> = names.iter().map(TopicName::as_str).collect();
        let opts = AdminOptions::new().request_timeout(Some(CREATE_REQUEST_TIMEOUT));
        let results = self
            .inner
            .delete_topics(&names, &opts)
            .await
            .map_err(map_rdkafka)?;
        for result in results {
            match result {
                Ok(_) => {}
                Err((_, RDKafkaErrorCode::UnknownTopicOrPartition)) => {}
                Err((_, RDKafkaErrorCode::TopicAuthorizationFailed)) => {
                    return Err(KafkaError::Permission);
                }
                Err((_, code)) => return Err(map_error_code(code)),
            }
        }
        Ok(())
    }
}

impl KafkaAdmin {
    /// Metadata for `names` with topic auto-create off. A missing name maps to `None`.
    pub(super) async fn inspect(
        &self,
        names: &[TopicName],
    ) -> Result<BTreeMap<TopicName, Option<TopicMeta>>, KafkaError> {
        let wanted: Vec<TopicName> = names.to_vec();
        let handle = Arc::clone(&self.inner);
        // Per-name metadata. `fetch_metadata(None)` is the whole cluster and
        // times out on Warpstream-sized catalogs, so discovery never binds.
        let found = tokio::task::spawn_blocking(move || inspect_named(&handle, &wanted))
            .await
            .map_err(KafkaError::broker)??;
        Ok(found)
    }

    /// Create `specs`. `TOPIC_ALREADY_EXISTS` is success.
    pub(super) async fn create(
        &self,
        specs: &[(TopicName, TopicConfig)],
    ) -> Result<(), KafkaError> {
        let owned: Vec<(TopicName, TopicConfig)> = specs.to_vec();
        {
            if owned.is_empty() {
                return Ok(());
            }
            let new_topics: Vec<NewTopic<'_>> = owned
                .iter()
                .map(|(name, cfg)| {
                    let mut topic = NewTopic::new(
                        name.as_str(),
                        cfg.num_partitions,
                        TopicReplication::Fixed(cfg.replication_factor),
                    );
                    for (key, value) in &cfg.extra_config {
                        topic = topic.set(key, value);
                    }
                    topic
                })
                .collect();
            let opts = AdminOptions::new()
                .request_timeout(Some(CREATE_REQUEST_TIMEOUT))
                .operation_timeout(Some(CREATE_FINALIZE_TIMEOUT));
            let fut = self.inner.create_topics(&new_topics, &opts);
            match tokio::time::timeout(CREATE_FINALIZE_TIMEOUT, fut).await {
                Err(_) => Err(KafkaError::CreateTimeout),
                Ok(Err(err)) => Err(map_rdkafka(err)),
                Ok(Ok(results)) => classify_topic_results(results),
            }
        }
    }

    /// Audited settings for `names`. A missing name maps to `None`.
    pub(super) async fn topic_configs(
        &self,
        names: &[TopicName],
    ) -> Result<BTreeMap<TopicName, Option<AuditedTopicConfig>>, KafkaError> {
        let meta = self.inspect(names).await?;
        let mut out = BTreeMap::new();
        for name in names {
            let Some(Some(topic)) = meta.get(name) else {
                out.insert(name.clone(), None);
                continue;
            };
            let spec = ResourceSpecifier::Topic(name.as_str());
            let opts = AdminOptions::new().request_timeout(Some(METADATA_TIMEOUT));
            let results = self
                .inner
                .describe_configs(&[spec], &opts)
                .await
                .map_err(map_rdkafka)?;
            let Some(result) = results.into_iter().next() else {
                return Err(KafkaError::config("describe_configs"));
            };
            match result {
                Err(RDKafkaErrorCode::UnknownTopicOrPartition) => {
                    out.insert(name.clone(), None);
                }
                Err(RDKafkaErrorCode::TopicAuthorizationFailed) => {
                    return Err(KafkaError::Permission);
                }
                Err(code) => return Err(map_error_code(code)),
                Ok(resource) => {
                    if let OwnedResourceSpecifier::Topic(ref resource_name) = resource.specifier
                        && resource_name != name.as_str()
                    {
                        return Err(KafkaError::config("describe_configs"));
                    }
                    out.insert(
                        name.clone(),
                        Some(AuditedTopicConfig {
                            unclean_leader_election_enable: config_entry(
                                &resource,
                                KEY_UNCLEAN_LEADER_ELECTION,
                            ),
                            min_insync_replicas: config_entry(&resource, KEY_MIN_INSYNC_REPLICAS),
                            replication_factor: topic.replication_factor,
                            num_partitions: topic.num_partitions,
                            retention_ms: config_entry(&resource, KEY_RETENTION_MS),
                            retention_bytes: config_entry(&resource, KEY_RETENTION_BYTES),
                            cleanup_policy: config_entry(&resource, KEY_CLEANUP_POLICY),
                            max_message_bytes: config_entry(&resource, KEY_MAX_MESSAGE_BYTES),
                        }),
                    );
                }
            }
        }
        Ok(out)
    }
}

fn inspect_named(
    handle: &AdminClient<rdkafka::client::DefaultClientContext>,
    wanted: &[TopicName],
) -> Result<BTreeMap<TopicName, Option<TopicMeta>>, KafkaError> {
    let mut out = BTreeMap::new();
    for name in wanted {
        let metadata = handle
            .inner()
            .fetch_metadata(Some(name.as_str()), METADATA_TIMEOUT)
            .map_err(map_rdkafka)?;
        let mut hit = None;
        for topic in metadata.topics() {
            if let Some(err) = topic.error() {
                let code = RDKafkaErrorCode::from(err);
                match code {
                    RDKafkaErrorCode::UnknownTopicOrPartition => continue,
                    RDKafkaErrorCode::TopicAuthorizationFailed => {
                        return Err(KafkaError::Permission);
                    }
                    _ => return Err(map_error_code(code)),
                }
            }
            if topic.name() != name.as_str() {
                continue;
            }
            let replicas: Vec<Vec<i32>> = topic
                .partitions()
                .iter()
                .map(|p| p.replicas().to_vec())
                .collect();
            let num_partitions = i32::try_from(replicas.len()).unwrap_or(i32::MAX);
            let replication_factor = replicas.first().map(|r| r.len() as i32).unwrap_or(0);
            hit = Some(TopicMeta {
                num_partitions,
                replication_factor,
            });
            break;
        }
        out.insert(name.clone(), hit);
    }
    Ok(out)
}

fn config_entry(resource: &rdkafka::admin::ConfigResource, key: &str) -> String {
    resource
        .get(key)
        .and_then(|entry| entry.value.clone())
        .unwrap_or_default()
}

fn classify_topic_results(results: Vec<rdkafka::admin::TopicResult>) -> Result<(), KafkaError> {
    for result in results {
        match result {
            Ok(_) => {}
            Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((_, RDKafkaErrorCode::TopicAuthorizationFailed)) => {
                return Err(KafkaError::Permission);
            }
            Err((_, code)) => return Err(map_error_code(code)),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const V1_RECORD_LIMIT: i32 = 524_288;

    fn v1_near_misses(baseline: &TopicConfig) -> Vec<TopicConfig> {
        let mut min_isr_1 = baseline.clone();
        min_isr_1
            .extra_config
            .insert(KEY_MIN_INSYNC_REPLICAS.to_owned(), "1".to_owned());
        let mut rf_2 = baseline.clone();
        rf_2.replication_factor = 2;
        let mut unclean = baseline.clone();
        unclean
            .extra_config
            .insert(KEY_UNCLEAN_LEADER_ELECTION.to_owned(), "true".to_owned());
        let mut retention_week = baseline.clone();
        retention_week
            .extra_config
            .insert(KEY_RETENTION_MS.to_owned(), "604800000".to_owned());
        let mut compact = baseline.clone();
        compact
            .extra_config
            .insert(KEY_CLEANUP_POLICY.to_owned(), "compact".to_owned());
        vec![min_isr_1, rf_2, unclean, retention_week, compact]
    }

    #[test]
    fn the_standard_profile_records_dct13_and_stage1_retention() {
        let recorded = LakeKafkaProfile::Standard.topic_config(1, V1_RECORD_LIMIT);
        assert_eq!(
            recorded.extra_config.get(KEY_MIN_INSYNC_REPLICAS).unwrap(),
            "2"
        );
        assert_eq!(recorded.replication_factor, 3);
        assert_eq!(
            recorded
                .extra_config
                .get(KEY_UNCLEAN_LEADER_ELECTION)
                .unwrap(),
            "false"
        );
        assert_eq!(recorded.extra_config.get(KEY_RETENTION_MS).unwrap(), "-1");
        assert_eq!(
            recorded.extra_config.get(KEY_RETENTION_BYTES).unwrap(),
            "-1"
        );
        assert_eq!(
            recorded.extra_config.get(KEY_CLEANUP_POLICY).unwrap(),
            "delete"
        );
        assert_eq!(
            recorded.extra_config.get(KEY_MAX_MESSAGE_BYTES).unwrap(),
            &V1_RECORD_LIMIT.to_string()
        );
        for near_miss in v1_near_misses(&recorded) {
            assert_ne!(recorded, near_miss);
        }
    }

    #[test]
    fn the_single_broker_dev_profile_differs_from_the_standard_one_in_replication() {
        let dev = LakeKafkaProfile::SingleBrokerDev.topic_config(2, 1024);
        let standard = LakeKafkaProfile::Standard.topic_config(2, 1024);
        assert_eq!(dev.replication_factor, 1);
        assert_eq!(dev.extra_config[KEY_MIN_INSYNC_REPLICAS], "1");
        assert_ne!(dev, standard);
        assert_eq!(dev.extra_config[KEY_RETENTION_MS], "-1");
    }
}
