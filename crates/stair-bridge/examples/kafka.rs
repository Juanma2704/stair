// SPDX-License-Identifier: Apache-2.0
//! Produce and consume one message through the Stair Kafka client.
//!
//! Partitions are assigned explicitly. There is no `subscribe`. `flush` is the
//! commit gate: a produce is not durable until it returns.
//!
//! ```text
//! KAFKA_BOOTSTRAP=localhost:9092 cargo run -p stair-bridge --features kafka --example kafka
//! ```

use std::num::NonZeroU32;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use stair_bridge::{
    GroupId, KafkaConfig, KafkaProvision, LakeKafkaProfile, Partition, Payload, StartOffset, Topic,
    TopicName,
};
use stair_log::{LogProvision, StreamId, StreamSpec};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bootstrap =
        std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "localhost:9092".to_owned());
    let cfg = KafkaConfig::new(bootstrap);

    let name = unique_topic();
    let topic = Topic::new(name.clone());

    // One local broker: the single-broker profile. Only the controller creates topics in the
    // product; the example does it through the same `LogProvision`.
    let provision = KafkaProvision::connect(&cfg, LakeKafkaProfile::SingleBrokerDev)?;
    let spec = StreamSpec {
        partitions: NonZeroU32::MIN,
        max_record_bytes: NonZeroU32::new(524_288).ok_or("record bound")?,
    };
    let observed = provision
        .ensure(&StreamId::new(name.as_str()), &spec)
        .await?;
    let n = i32::try_from(observed.partitions.len())?;

    let mut producer = cfg.connect_producer()?;
    let key = Payload::Bytes(b"order-1".to_vec());
    let value = Payload::json(&serde_json::json!({"n": 1}))?;
    producer.produce(&topic, Some(&key), &value).await?;
    producer.flush().await?;

    let consumer = cfg.connect_consumer(&unique_group())?;
    let assignment: Vec<_> = (0..n)
        .map(|p| (name.clone(), Partition::new(p), StartOffset::Earliest))
        .collect();
    consumer.assign(&assignment)?;

    let raw = tokio::time::timeout(Duration::from_secs(30), consumer.recv())
        .await
        .map_err(|_| "recv timed out (is Kafka up on KAFKA_BOOTSTRAP?)")??;
    let consumed = topic.deserialize(&raw)?;

    println!(
        "topic={} partition={} offset={} key={:?} value={:?}",
        consumed.topic,
        consumed.partition.id(),
        consumed.offset,
        consumed.key,
        consumed.value
    );
    Ok(())
}

fn unique_topic() -> TopicName {
    TopicName::new(format!("stair_example_{}_{}", std::process::id(), nanos()))
}

fn unique_group() -> GroupId {
    GroupId::new(format!("stair-example-{}-{}", std::process::id(), nanos()))
}

fn nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is before unix epoch")
        .as_nanos()
}
