// SPDX-License-Identifier: Apache-2.0
//! Bounded in-flight producer. [`KafkaProducer::flush`] is the commit gate.

use std::collections::VecDeque;
use std::time::Duration;

use rdkafka::error::{KafkaError as RdKafkaError, RDKafkaErrorCode};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord};

use super::config::{ClientRole, KafkaConfig};
use super::error::{KafkaError, map_rdkafka};
use super::topic::{Payload, Topic};

const PRODUCER_ON_ERROR_RETRIES: u32 = 10;
const QUEUE_DRAIN_SLEEP: Duration = Duration::from_millis(50);

/// Producer that serializes through a caller-supplied [`Topic`] and bounds delivery futures.
pub struct KafkaProducer {
    inner: FutureProducer,
    in_flight: VecDeque<DeliveryFuture>,
    max_in_flight: usize,
}

impl KafkaProducer {
    pub(crate) fn from_config(config: &KafkaConfig) -> Result<Self, KafkaError> {
        let cfg = config.to_rdkafka(ClientRole::Producer)?;
        let inner: FutureProducer = cfg.create().map_err(map_rdkafka)?;
        Ok(Self {
            inner,
            in_flight: VecDeque::new(),
            max_in_flight: config.max_in_flight.max(1),
        })
    }

    /// Serialize through `topic`, send, and retain the delivery future.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Serialize`] on a codec mismatch, or a classified
    /// [`KafkaError`] if the send queue stays full after bounded retries or a
    /// delivery already in flight failed while making room.
    pub async fn produce(
        &mut self,
        topic: &Topic,
        key: Option<&Payload>,
        value: &Payload,
    ) -> Result<(), KafkaError> {
        let ser = topic.serialize(key, value)?;
        self.await_slot().await?;
        let topic_name = topic.name.as_str();
        let key = ser.key.as_deref();
        let value = ser.value.as_deref();
        for attempt in 1..=PRODUCER_ON_ERROR_RETRIES {
            let mut record = FutureRecord::<[u8], [u8]>::to(topic_name);
            if let Some(k) = key {
                record = record.key(k);
            }
            if let Some(v) = value {
                record = record.payload(v);
            }
            match self.inner.send_result(record) {
                Ok(fut) => {
                    self.in_flight.push_back(fut);
                    return Ok(());
                }
                Err((err, _)) => {
                    if !is_queue_full(&err) {
                        return Err(map_rdkafka(err));
                    }
                    if attempt == PRODUCER_ON_ERROR_RETRIES {
                        return Err(map_rdkafka(err));
                    }
                    self.drain_one().await?;
                }
            }
        }
        Err(map_rdkafka(RdKafkaError::MessageProduction(
            RDKafkaErrorCode::QueueFull,
        )))
    }

    /// Drain in-flight deliveries. Returns the first failure. Commit-gate.
    ///
    /// # Errors
    ///
    /// Returns the first classified delivery failure, if any.
    pub async fn flush(&mut self) -> Result<(), KafkaError> {
        let mut first_err = None;
        while let Some(fut) = self.in_flight.pop_front() {
            if let Err(err) = delivery_result(fut).await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    async fn await_slot(&mut self) -> Result<(), KafkaError> {
        while self.in_flight.len() >= self.max_in_flight {
            self.drain_one().await?;
        }
        Ok(())
    }

    async fn drain_one(&mut self) -> Result<(), KafkaError> {
        if let Some(fut) = self.in_flight.pop_front() {
            delivery_result(fut).await
        } else {
            tokio::time::sleep(QUEUE_DRAIN_SLEEP).await;
            Ok(())
        }
    }
}

async fn delivery_result(fut: DeliveryFuture) -> Result<(), KafkaError> {
    match fut.await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err((err, _))) => Err(map_rdkafka(err)),
        Err(canceled) => Err(KafkaError::broker(canceled)),
    }
}

fn is_queue_full(err: &RdKafkaError) -> bool {
    matches!(err.rdkafka_error_code(), Some(RDKafkaErrorCode::QueueFull))
}

impl KafkaConfig {
    /// Build a producer. Synchronous: `ClientConfig::create` starts librdkafka
    /// threads without a network round trip.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Config`] when bootstrap, security, or SASL is invalid.
    pub fn connect_producer(&self) -> Result<KafkaProducer, KafkaError> {
        KafkaProducer::from_config(self)
    }
}
