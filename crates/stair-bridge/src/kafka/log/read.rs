// SPDX-License-Identifier: Apache-2.0
//! `LogRead` for `KafkaLog`: assign-only reads, watermark edges, advisory progress.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{BoxStream, Stream, StreamExt};
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::{Message, Offset, TopicPartitionList};
use stair_log::{
    ConsumerId, LogError, LogRead, Partition, Position, ReadFrom, Record, RecordStream, StreamId,
};

use super::errors::consume_failure;
#[cfg(test)]
use super::position::instance_bytes;
use super::position::{boundary_offset, encode_ordinal, next_ordinal, position_at};
use super::{KafkaLog, READ_GROUP_ID};
use crate::ids::TopicName;
use crate::kafka::config::ClientRole;
use crate::kafka::error::{KafkaError, map_rdkafka};

/// Bound on each metadata, watermark and commit round trip.
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

#[async_trait]
impl LogRead for KafkaLog {
    async fn read(
        &self,
        stream: &StreamId,
        partition: Partition,
        from: ReadFrom,
    ) -> Result<RecordStream, LogError> {
        let (topic, instance) = self.stream_instance(stream);
        let partition_id = partition_id(partition)?;
        let consumer = Arc::new(self.consumer(ClientRole::LogReader, READ_GROUP_ID)?);
        let probe = Arc::clone(&consumer);
        let name = topic.as_str().to_owned();
        let (low, high) = blocking(move || {
            probe
                .fetch_watermarks(&name, partition_id, QUERY_TIMEOUT)
                .map_err(|err| consume_failure(&err))
        })
        .await?;
        let start = check_from(&instance, low, high, &from)?;
        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset(topic.as_str(), partition_id, Offset::Offset(start))
            .map_err(|err| consume_failure(&err))?;
        consumer
            .assign(&assignment)
            .map_err(|err| consume_failure(&err))?;
        Ok(end_after_error(messages(consumer, instance)))
    }

    async fn start_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        let edges = self.edges(stream).await?;
        Ok(edges.into_iter().map(|(id, low, _)| (id, low)).collect())
    }

    async fn end_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        let edges = self.edges(stream).await?;
        Ok(edges.into_iter().map(|(id, _, high)| (id, high)).collect())
    }

    async fn report_progress(
        &self,
        consumer: &ConsumerId,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<(), LogError> {
        let (topic, instance) = self.stream_instance(stream);
        let commits = commit_list(&topic, partition, &instance, boundary)?;
        let group = self.consumer(ClientRole::Consumer, consumer.as_str())?;
        blocking(move || {
            group
                .commit(&commits, CommitMode::Sync)
                .map_err(|err| consume_failure(&err))
        })
        .await
    }

    fn chained(&self) -> bool {
        false
    }
}

impl KafkaLog {
    /// Topic and stream instance of `stream`: any topic the broker holds.
    fn stream_instance(&self, stream: &StreamId) -> (TopicName, Bytes) {
        let topic = TopicName::new(stream.as_str());
        let instance = self.instance_of(&topic);
        (topic, instance)
    }

    fn consumer(&self, role: ClientRole, group: &str) -> Result<StreamConsumer, LogError> {
        let mut config = self
            .config
            .to_rdkafka(role)
            .map_err(|err| unavailable(&err))?;
        config.set("group.id", group);
        config
            .create()
            .map_err(|err| unavailable(&map_rdkafka(err)))
    }

    /// Per partition: the start and end boundaries from the watermarks.
    async fn edges(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position, Position)>, LogError> {
        let (topic, instance) = self.stream_instance(stream);
        let consumer = self.consumer(ClientRole::LogReader, READ_GROUP_ID)?;
        let name = topic.as_str().to_owned();
        let watermarks = blocking(move || {
            let metadata = consumer
                .fetch_metadata(Some(&name), QUERY_TIMEOUT)
                .map_err(|err| consume_failure(&err))?;
            let partitions = metadata
                .topics()
                .iter()
                .find(|topic| topic.name() == name)
                .map(|topic| topic.partitions())
                .filter(|partitions| !partitions.is_empty())
                .ok_or(LogError::UnknownStream)?;
            partitions
                .iter()
                .map(|partition| {
                    let id = partition.id();
                    let (low, high) = consumer
                        .fetch_watermarks(&name, id, QUERY_TIMEOUT)
                        .map_err(|err| consume_failure(&err))?;
                    Ok((id, low, high))
                })
                .collect::<Result<Vec<_>, LogError>>()
        })
        .await?;
        watermarks
            .into_iter()
            .map(|(id, low, high)| {
                let partition = u32::try_from(id).map_err(|_| LogError::UnknownPartition)?;
                Ok((
                    Partition::new(partition),
                    position_at(&instance, encode_ordinal(low)?)?,
                    position_at(&instance, encode_ordinal(high)?)?,
                ))
            })
            .collect()
    }
}

/// Offset to assign, or the lost-history or bad-position error (LT-L1, LT-L7,
/// LT-L8). `low` and `high` themselves are valid: `high` is a pending read.
fn check_from(instance: &[u8], low: i64, high: i64, from: &ReadFrom) -> Result<i64, LogError> {
    match from {
        ReadFrom::Start => Ok(low),
        ReadFrom::End => Ok(high),
        ReadFrom::At(boundary) => match boundary_offset(instance, boundary)? {
            offset if offset < low => Err(LogError::TailLost),
            offset if offset > high => Err(LogError::PositionAhead),
            offset => Ok(offset),
        },
    }
}

/// The offset to commit for `boundary` (D-LT3). A repeat builds the same list.
fn commit_list(
    topic: &TopicName,
    partition: Partition,
    instance: &[u8],
    boundary: &Position,
) -> Result<TopicPartitionList, LogError> {
    let offset = boundary_offset(instance, boundary)?;
    let mut commits = TopicPartitionList::new();
    commits
        .add_partition_offset(
            topic.as_str(),
            partition_id(partition)?,
            Offset::Offset(offset),
        )
        .map_err(|_| LogError::InvalidPosition)?;
    Ok(commits)
}

fn partition_id(partition: Partition) -> Result<i32, LogError> {
    i32::try_from(partition.index()).map_err(|_| LogError::UnknownPartition)
}

fn unavailable(err: &KafkaError) -> LogError {
    LogError::Unavailable(err.redacted_message().to_owned())
}

/// Runs a blocking librdkafka call off the async workers.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, LogError> + Send + 'static,
) -> Result<T, LogError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| LogError::Unavailable("blocking task failed".to_owned()))?
}

/// Every message of the assigned partition, in log order. Owns the consumer,
/// so dropping the stream releases it.
fn messages(
    consumer: Arc<StreamConsumer>,
    instance: Bytes,
) -> BoxStream<'static, Result<Record, LogError>> {
    futures::stream::unfold(consumer, move |consumer| {
        let instance = instance.clone();
        async move {
            let item = match consumer.recv().await {
                Ok(message) => record(&message, &instance),
                Err(err) => Err(consume_failure(&err)),
            };
            Some((item, consumer))
        }
    })
    .boxed()
}

fn record(message: &impl Message, instance: &Bytes) -> Result<Record, LogError> {
    let offset = message.offset();
    let partition = u32::try_from(message.partition()).map_err(|_| LogError::UnknownPartition)?;
    Ok(Record {
        partition: Partition::new(partition),
        position: position_at(instance, encode_ordinal(offset)?)?,
        next: position_at(instance, next_ordinal(offset)?)?,
        key: message
            .key()
            .map_or_else(Bytes::new, Bytes::copy_from_slice),
        value: message.payload().map(Bytes::copy_from_slice),
    })
}

/// Yields `source` up to and including its first error, then ends without
/// polling `source` again (LT-L8: nothing after a terminal error).
fn end_after_error<S>(source: S) -> RecordStream
where
    S: Stream<Item = Result<Record, LogError>> + Send + Unpin + 'static,
{
    futures::stream::unfold(Some(source), |state| async move {
        let mut source = state?;
        let item = source.next().await?;
        let rest = item.is_ok().then_some(source);
        Some((item, rest))
    })
    .boxed()
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::super::build_producer;
    use super::*;
    use crate::kafka::config::KafkaConfig;

    /// V2: a Kafka offset gap (compaction, transaction markers) is legal, so no chain is promised.
    #[test]
    fn chained_kafka_log_reports_false_without_a_broker() {
        let config = KafkaConfig::new("127.0.0.1:1");
        let log = KafkaLog {
            producer: Mutex::new(Arc::new(build_producer(&config).expect("producer"))),
            config,
            cluster_id: "c1".into(),
        };
        assert!(!log.chained());
    }

    fn instance() -> Bytes {
        instance_bytes("c1", "ab")
    }

    fn at(instance: &Bytes, offset: i64) -> Position {
        position_at(instance, encode_ordinal(offset).expect("ordinal")).expect("position")
    }

    fn from_at(offset: i64) -> ReadFrom {
        ReadFrom::At(at(&instance(), offset))
    }

    #[test]
    fn start_and_end_need_no_position() {
        assert_eq!(check_from(&instance(), 5, 9, &ReadFrom::Start), Ok(5));
        assert_eq!(check_from(&instance(), 5, 9, &ReadFrom::End), Ok(9));
    }

    #[test]
    fn both_watermarks_are_valid_and_one_past_either_is_not() {
        let check = |offset| check_from(&instance(), 5, 9, &from_at(offset));
        assert_eq!(check(4), Err(LogError::TailLost));
        assert_eq!(check(5), Ok(5));
        assert_eq!(check(9), Ok(9));
        assert_eq!(check(10), Err(LogError::PositionAhead));
    }

    #[test]
    fn another_instance_is_foreign_whatever_the_ordinal_says() {
        let other = at(&instance_bytes("c2", "ab"), 7);
        assert_eq!(
            check_from(&instance(), 5, 9, &ReadFrom::At(other)),
            Err(LogError::ForeignPosition)
        );
    }

    #[test]
    fn same_instance_with_a_short_ordinal_is_invalid() {
        let short =
            Position::new(instance(), Bytes::from_static(&[0; 7]), Bytes::new()).expect("position");
        assert_eq!(
            check_from(&instance(), 5, 9, &ReadFrom::At(short)),
            Err(LogError::InvalidPosition)
        );
    }

    #[test]
    fn commit_list_holds_the_boundary_offset_and_repeats() {
        let topic = TopicName::new("t.ab");
        let boundary = at(&instance(), 41);
        let first = commit_list(&topic, Partition::new(2), &instance(), &boundary).expect("list");
        let again = commit_list(&topic, Partition::new(2), &instance(), &boundary).expect("list");
        let entry = &first.elements()[0];
        assert_eq!(
            (entry.topic(), entry.partition(), entry.offset()),
            ("t.ab", 2, Offset::Offset(41))
        );
        assert_eq!(first.count(), 1);
        assert_eq!(first, again);
    }

    #[test]
    fn commit_list_refuses_bad_boundaries_before_any_io() {
        let topic = TopicName::new("t.ab");
        let foreign = at(&instance_bytes("c2", "ab"), 41);
        let short =
            Position::new(instance(), Bytes::from_static(&[0; 9]), Bytes::new()).expect("position");
        assert_eq!(
            commit_list(&topic, Partition::new(0), &instance(), &foreign),
            Err(LogError::ForeignPosition)
        );
        assert_eq!(
            commit_list(&topic, Partition::new(0), &instance(), &short),
            Err(LogError::InvalidPosition)
        );
    }

    fn record_at(offset: i64) -> Record {
        let instance = instance();
        Record {
            partition: Partition::new(0),
            position: at(&instance, offset),
            next: at(&instance, offset + 1),
            key: Bytes::from_static(b"k"),
            value: None,
        }
    }

    #[tokio::test]
    async fn terminal_error_ends_the_stream_with_no_later_item() {
        let source = futures::stream::iter(vec![
            Ok(record_at(0)),
            Err(LogError::TailLost),
            Ok(record_at(1)),
            Err(LogError::Unavailable("later".into())),
        ]);
        let items: Vec<_> = end_after_error(source).collect().await;
        assert_eq!(items, vec![Ok(record_at(0)), Err(LogError::TailLost)]);
    }

    #[tokio::test]
    async fn healthy_source_passes_through_unchanged() {
        let source = futures::stream::iter(vec![Ok(record_at(0)), Ok(record_at(1))]);
        let items: Vec<_> = end_after_error(source).collect().await;
        assert_eq!(items, vec![Ok(record_at(0)), Ok(record_at(1))]);
    }
}
