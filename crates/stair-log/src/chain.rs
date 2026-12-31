// SPDX-License-Identifier: Apache-2.0
use futures::StreamExt;
use futures::stream;
use std::cmp::Ordering;

use crate::{LogError, LogRead, Partition, Position, ReadFrom, RecordStream, StreamId};

/// Reads like `LogRead::read`. On a chained log the stream ends with `Gap`
/// at the first record whose position is not the boundary before it.
pub async fn read_checked<L: LogRead + ?Sized>(
    log: &L,
    stream: &StreamId,
    partition: Partition,
    from: ReadFrom,
) -> Result<RecordStream, LogError> {
    let expected = match &from {
        ReadFrom::At(boundary) => Some(boundary.clone()),
        ReadFrom::Start | ReadFrom::End => None,
    };
    let records = log.read(stream, partition, from).await?;
    if !log.chained() {
        return Ok(records);
    }
    let stream = stream.clone();
    let checked = stream::unfold(Some((records, expected)), move |state| {
        let stream = stream.clone();
        async move {
            let (mut records, expected) = state?;
            let item = records.next().await?;
            let Ok(record) = &item else {
                return Some((item, Some((records, expected))));
            };
            let follows = expected
                .as_ref()
                .is_none_or(|boundary| record.position.compare(boundary) == Ok(Ordering::Equal));
            if !follows {
                tracing::error!(
                    stream = stream.as_str(),
                    partition = partition.index(),
                    "chained log gap"
                );
                return Some((Err(LogError::Gap), None));
            }
            let next: Position = record.next.clone();
            Some((item, Some((records, Some(next)))))
        }
    });
    Ok(checked.boxed())
}
