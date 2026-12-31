// SPDX-License-Identifier: Apache-2.0
use std::cmp::Ordering;
use std::collections::HashMap;

use bytes::Bytes;

use super::{
    Acked, Check, Harness, ends_of, join_appenders, same, scan, spawn_appenders, test_record,
};
use crate::{LogRead, LogRecord, Partition, StreamId};

const ROUNDS: u64 = 12;
const MAX_APPENDERS: u64 = 4;
const MAX_BATCH: u64 = 5;
const KEYS: u64 = 4;
const SEED: u64 = 0x9E37_79B9_7F4A_7C15;

/// Fixed-seed xorshift64, so every run draws the same trials.
struct Trials(u64);

impl Trials {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }

    /// Concurrent appenders, each with a batch of keyed records with unique test ids.
    fn batches(&mut self, round: u64) -> Vec<Vec<LogRecord>> {
        let appenders = 1 + self.below(MAX_APPENDERS);
        (0..appenders)
            .map(|appender| {
                let size = 1 + self.below(MAX_BATCH);
                (0..size)
                    .map(|index| {
                        let key = format!("key-{}", self.below(KEYS));
                        test_record(&key, &format!("ordering-{round}-{appender}-{index}"))
                    })
                    .collect()
            })
            .collect()
    }
}

/// Property over random concurrent appenders: reads return acked records in position order.
/// Never asserts the order in which acks arrive.
pub(super) async fn check<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let mut trials = Trials(SEED);
    for round in 0..ROUNDS {
        let stream = h.fresh_stream().await;
        let tasks = spawn_appenders(&owned, &stream, trials.batches(round));
        let acked = join_appenders(tasks).await?;
        keys_stay_on_one_partition(&acked)?;
        batches_keep_input_order(&acked)?;
        reads_match_acks(log, &stream, &acked).await?;
    }
    Ok(())
}

fn keys_stay_on_one_partition(acked: &[Acked]) -> Result<(), String> {
    let mut homes: HashMap<&Bytes, Partition> = HashMap::new();
    for (record, appended) in acked.iter().flatten() {
        if *homes.entry(&record.key).or_insert(appended.partition) != appended.partition {
            return Err("one key reached two partitions".to_owned());
        }
    }
    Ok(())
}

fn batches_keep_input_order(acked: &[Acked]) -> Result<(), String> {
    for batch in acked {
        for (index, (_, earlier)) in batch.iter().enumerate() {
            for (_, later) in &batch[index + 1..] {
                let in_order = earlier.partition != later.partition
                    || earlier.position.compare(&later.position) == Ok(Ordering::Less);
                if !in_order {
                    return Err("records of one batch lost their input order".to_owned());
                }
            }
        }
    }
    Ok(())
}

async fn reads_match_acks<L: LogRead>(
    log: &L,
    stream: &StreamId,
    acked: &[Acked],
) -> Result<(), String> {
    let acked: Vec<_> = acked.iter().flatten().collect();
    for (partition, _) in ends_of(log, stream).await? {
        let stored = scan(log, stream, partition).await?;
        let expected: Vec<_> = acked
            .iter()
            .filter(|(_, appended)| appended.partition == partition)
            .collect();
        if stored.len() != expected.len() {
            return Err(format!(
                "partition {} holds {} records, {} were acked",
                partition.index(),
                stored.len(),
                expected.len()
            ));
        }
        if stored
            .windows(2)
            .any(|pair| pair[0].position.compare(&pair[1].position) != Ok(Ordering::Less))
        {
            return Err("a read returned records out of position order".to_owned());
        }
        for (record, appended) in expected {
            let found = stored.iter().any(|stored| {
                same(&stored.position, &appended.position)
                    && stored.key == record.key
                    && stored.value == record.value
            });
            if !found {
                return Err("an acked record is not readable at its position".to_owned());
            }
        }
    }
    Ok(())
}
