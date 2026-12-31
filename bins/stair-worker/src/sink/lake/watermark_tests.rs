// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;

use bytes::Bytes;
use stair_log::{Partition, Position};

use super::watermark::{BatchRange, CatchUp, Landing, WATERMARK_KEY, WRITER_FORMAT_KEY, Watermark};

fn p(n: u32) -> Partition {
    Partition::new(n)
}

fn pos(n: u64) -> Position {
    Position::new(
        Bytes::from_static(b"inst"),
        Bytes::copy_from_slice(&n.to_be_bytes()),
        Bytes::new(),
    )
    .expect("position")
}

fn range(parts: &[(u32, Option<u64>, u64)]) -> BatchRange {
    BatchRange {
        start: parts.iter().map(|(i, s, _)| (p(*i), s.map(pos))).collect(),
        end: parts.iter().map(|(i, _, e)| (p(*i), pos(*e))).collect(),
    }
}

fn w(parts: &[(u32, u64)]) -> Watermark {
    let r = BatchRange {
        start: BTreeMap::new(),
        end: parts.iter().map(|(i, e)| (p(*i), pos(*e))).collect(),
    };
    Watermark::default().advanced(&r)
}

#[test]
fn lake_watermark_advanced_keeps_a_partition_the_batch_did_not_touch() {
    let stored = w(&[(0, 5), (1, 8)]);
    let next = stored.advanced(&range(&[(0, Some(5), 9)]));
    assert_eq!(next, w(&[(0, 9), (1, 8)]));
    assert!(next.summary()[WATERMARK_KEY].contains("\"1\""));
}

#[test]
fn lake_watermark_landing_classifies_by_equality() {
    let r = range(&[(0, Some(1), 5), (1, Some(2), 6)]);
    assert_eq!(w(&[(0, 5), (1, 6)]).landing(&r), Landing::Landed);
    assert_eq!(w(&[(0, 1), (1, 2)]).landing(&r), Landing::NotLanded);
    assert_eq!(w(&[(0, 5), (1, 2)]).landing(&r), Landing::Foreign, "a mix");
    assert_eq!(w(&[(0, 99), (1, 2)]).landing(&r), Landing::Foreign);
}

#[test]
fn lake_watermark_landing_with_no_start_means_absent() {
    let r = range(&[(0, None, 5)]);
    assert_eq!(Watermark::default().landing(&r), Landing::NotLanded);
    assert_eq!(w(&[(0, 5)]).landing(&r), Landing::Landed);
    assert_eq!(w(&[(0, 3)]).landing(&r), Landing::Foreign);
}

#[test]
fn lake_watermark_contiguity_is_per_partition() {
    let stored = w(&[(0, 5), (1, 8)]);
    assert!(stored.contiguous(p(0), &pos(5)));
    assert!(!stored.contiguous(p(1), &pos(9)), "gap on partition 1");
    assert!(
        stored.contiguous(p(0), &pos(5)),
        "partition 0 still contiguous"
    );
    assert!(
        stored.contiguous(p(7), &pos(123)),
        "an absent partition accepts any first record"
    );
}

#[test]
fn lake_watermark_summary_carries_both_keys() {
    let summary = w(&[(0, 5)]).summary();
    assert!(summary.contains_key(WATERMARK_KEY));
    assert!(summary.contains_key(WRITER_FORMAT_KEY));
}

#[test]
fn catch_up_reached() {
    let end = CatchUp::new(vec![(p(0), pos(5))]);
    assert!(end.reached(&w(&[(0, 5)])), "W at the end");
    assert!(end.reached(&w(&[(0, 6)])), "W past the end");
    assert!(!end.reached(&w(&[(0, 4)])), "W one before the end");
    assert!(!end.reached(&Watermark::default()), "nothing committed yet");

    let foreign = Position::new(
        Bytes::from_static(b"other"),
        Bytes::copy_from_slice(&9u64.to_be_bytes()),
        Bytes::new(),
    )
    .expect("position");
    let other = Watermark::default().advanced(&BatchRange {
        start: BTreeMap::new(),
        end: BTreeMap::from([(p(0), foreign)]),
    });
    assert!(
        !end.reached(&other),
        "another stream instance is not caught up"
    );

    let empty = CatchUp::new(vec![]);
    assert!(
        empty.reached(&Watermark::default()),
        "no end position never blocks"
    );
}
