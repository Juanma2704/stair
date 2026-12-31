// SPDX-License-Identifier: Apache-2.0
//! Reach the Kafka broker from `STAIR_KAFKA_*` (same path as the product bins).
//!
//! Loads a repo `.env` without overriding already-set vars. Resolves
//! `STAIR_KAFKA_SASL_PASSWORD_NAME` through [`SecretSource`] (env first).
//! Proves the broker answered by inspecting one topic. A missing name is
//! success: cluster-wide metadata times out on Warpstream-sized catalogs.
//!
//! ```text
//! cargo run -p stair-bridge --features kafka-admin --example kafka_probe
//! cargo run -p stair-bridge --features kafka-admin --example kafka_probe -- some.topic
//! ```

use stair_bridge::{KafkaConfig, KafkaProvision, LakeKafkaProfile, SecretSource};
use stair_log::{LogProvision, StreamId};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = dotenvy::dotenv();

    let topic = std::env::args()
        .nth(1)
        .map(StreamId::new)
        .unwrap_or_else(|| StreamId::new("_stair_engine_probe"));

    let cfg = KafkaConfig::from_env(&SecretSource::from_env())?;
    println!(
        "bootstrap={} protocol={:?} sasl={:?} user={:?} inspect={}",
        cfg.bootstrap_servers,
        cfg.security_protocol,
        cfg.sasl_mechanism,
        cfg.sasl_username,
        topic.as_str()
    );

    let provision = KafkaProvision::connect(&cfg, LakeKafkaProfile::Standard)?;
    match provision.describe(&topic).await? {
        Some(info) => println!(
            "reachable topic={} partitions={}",
            topic.as_str(),
            info.partitions.len()
        ),
        None => println!("reachable topic={} (not present)", topic.as_str()),
    }
    Ok(())
}
