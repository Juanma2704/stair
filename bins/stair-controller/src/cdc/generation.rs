// SPDX-License-Identifier: Apache-2.0
//! Generations of one table's CDC stream and mirror (P12.38 D-CDC5, § 4.4). A generation is a
//! stream, an Iceberg mirror and a `mirror-g<n>` spec. The read generation is the `mirror` field
//! of the table's `Operational` spec.

use stair_bridge::LakeTableRef;
use stair_catalog::{OrgId, TableId};
use stair_codec::{PositionClass, SourcePosition};
use stair_log::StreamId;

use crate::cdc::config::{CdcConfig, CopyState};
use crate::names::storage::{cdc_stream, mirror_table};
use crate::provision::OrgFailure;

/// Mirror generations older than this many below the read generation are not swept: the sweep
/// is stateless, so its cost per tick is bounded.
const SWEEP_WINDOW: u32 = 64;

/// What a minted generation needs written beside the config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MirrorSpec {
    pub generation: u32,
    pub stream: StreamId,
    pub table: LakeTableRef,
}

/// The copy the relay recorded for one generation (`cdc_table_progress`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Copied {
    pub lsn: u64,
    pub rows: u64,
}

/// What `ready` knows of the generation under test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GenFacts {
    pub generation: u32,
    pub copy: CopyState,
    pub copied: Option<Copied>,
}

/// The next generation of `table`, `copy` as given. The config keeps the newest generation only.
///
/// # Panics
///
/// When `table` is not in `cfg`: the caller picked it from `cfg`.
pub(super) fn mint(cfg: &mut CdcConfig, table: TableId, copy: CopyState) -> MirrorSpec {
    let org = OrgId::new(&cfg.org);
    let entry = cfg
        .table_mut(table)
        .expect("a minted table is in the config");
    entry.generation += 1;
    entry.copy = copy;
    let stream = cdc_stream(&org, table, entry.generation);
    entry.stream = stream.as_str().to_owned();
    MirrorSpec {
        generation: entry.generation,
        stream,
        table: mirror_table(&org, table, entry.generation),
    }
}

/// Whether `gen` should become the read generation (§ 4.4 step 4). It must be newer than the read
/// generation, and either started empty, or have its copy recorded with no rows, or have the
/// mirror's source position at or past the copy's last row (copy ordinals start at 0).
pub(super) fn ready(
    op_mirror: Option<u32>,
    gen_facts: &GenFacts,
    summary: Option<SourcePosition>,
) -> bool {
    if op_mirror.is_some_and(|read| read >= gen_facts.generation) {
        return false;
    }
    match (gen_facts.copy, gen_facts.copied) {
        (CopyState::Done, _) => true,
        (CopyState::Pending, None) => false,
        (CopyState::Pending, Some(copied)) if copied.rows == 0 => true,
        (CopyState::Pending, Some(copied)) => summary.is_some_and(|reached| {
            reached
                >= SourcePosition {
                    lsn: copied.lsn,
                    class: PositionClass::Copy,
                    ordinal: copied.rows - 1,
                }
        }),
    }
}

/// `lsn.class.ordinal`, as the mirror writes it into every snapshot summary.
pub(super) fn parse_source(raw: &str) -> Option<SourcePosition> {
    let mut parts = raw.split('.');
    let (Some(lsn), Some(class), Some(ordinal), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    Some(SourcePosition {
        lsn: lsn.parse().ok()?,
        class: match class {
            "0" => PositionClass::Copy,
            "1" => PositionClass::Change,
            _ => return None,
        },
        ordinal: ordinal.parse().ok()?,
    })
}

/// The three removals of one old generation. Each is a no-op when its object is gone, and the spec
/// goes first so the old mirror stops before its table and stream disappear.
#[async_trait::async_trait]
pub(crate) trait GenerationOps: Send + Sync {
    async fn drop_spec(
        &self,
        org: &OrgId,
        table: TableId,
        generation: u32,
    ) -> Result<(), OrgFailure>;
    async fn drop_table(
        &self,
        org: &OrgId,
        table: TableId,
        generation: u32,
    ) -> Result<(), OrgFailure>;
    async fn drop_stream(
        &self,
        org: &OrgId,
        table: TableId,
        generation: u32,
    ) -> Result<(), OrgFailure>;
}

/// Removes every mirror spec, Iceberg table and stream of a generation below `read`, every tick.
/// A crash between the removals leaves objects the next tick removes again.
pub(super) async fn cleanup(
    org: &OrgId,
    table: TableId,
    read: u32,
    ops: &dyn GenerationOps,
) -> Result<(), OrgFailure> {
    for generation in read.saturating_sub(SWEEP_WINDOW)..read {
        ops.drop_spec(org, table, generation).await?;
        ops.drop_table(org, table, generation).await?;
        ops.drop_stream(org, table, generation).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use uuid::Uuid;

    use super::*;
    use crate::cdc::config::tests::declared;

    fn at(lsn: u64, class: PositionClass, ordinal: u64) -> SourcePosition {
        SourcePosition {
            lsn,
            class,
            ordinal,
        }
    }

    fn pending(rows: u64) -> GenFacts {
        GenFacts {
            generation: 1,
            copy: CopyState::Pending,
            copied: Some(Copied { lsn: 100, rows }),
        }
    }

    #[test]
    fn a_done_generation_is_ready_when_no_mirror_is_readable() {
        let done = GenFacts {
            generation: 0,
            copy: CopyState::Done,
            copied: None,
        };

        assert!(ready(None, &done, None));
        assert!(!ready(Some(0), &done, None), "already the read generation");
    }

    #[test]
    fn a_pending_generation_waits_for_the_last_copied_row() {
        let short = Some(at(100, PositionClass::Copy, 8));
        let end = Some(at(100, PositionClass::Copy, 9));

        assert!(!ready(Some(0), &pending(10), short), "one ordinal short");
        assert!(ready(Some(0), &pending(10), end));
        assert!(ready(
            Some(0),
            &pending(10),
            Some(at(100, PositionClass::Change, 0))
        ));
        assert!(!ready(Some(0), &pending(10), None));
    }

    #[test]
    fn an_empty_copy_is_ready_at_once_and_an_unrecorded_one_is_not() {
        let unrecorded = GenFacts {
            copied: None,
            ..pending(0)
        };

        assert!(ready(Some(0), &pending(0), None));
        assert!(!ready(Some(0), &unrecorded, None));
    }

    #[test]
    fn the_summary_text_parses_as_the_worker_writes_it() {
        assert_eq!(parse_source("77.0.3"), Some(at(77, PositionClass::Copy, 3)));
        assert_eq!(
            parse_source("77.1.0"),
            Some(at(77, PositionClass::Change, 0))
        );
        for bad in ["", "1.2.3", "1.0", "1.0.0.0", "a.0.0"] {
            assert_eq!(parse_source(bad), None, "{bad}");
        }
    }

    #[test]
    fn mint_moves_the_table_to_the_next_generation_and_names_its_objects() {
        let org = OrgId::new("acme");
        let mut cfg = crate::cdc::config::build(
            &org,
            None,
            &[declared(7, 1)],
            &std::collections::BTreeMap::new(),
        )
        .expect("config");
        let lr = stair_catalog::TableId(Uuid::from_u128(7));

        let minted = mint(&mut cfg, lr, CopyState::Pending);

        assert_eq!(minted.generation, 1);
        assert_eq!(cfg.tables[0].generation, 1);
        assert_eq!(cfg.tables[0].copy, CopyState::Pending);
        assert_eq!(cfg.tables[0].stream, minted.stream.as_str());
        assert!(minted.table.table.ends_with("_g1"));
    }

    /// Fails the n-th call (counting from 1) once, then behaves.
    struct Flaky {
        calls: AtomicUsize,
        fail_at: AtomicUsize,
        gone: Mutex<Vec<(&'static str, u32)>>,
    }

    impl Flaky {
        fn new(fail_at: usize) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                fail_at: AtomicUsize::new(fail_at),
                gone: Mutex::new(Vec::new()),
            }
        }

        fn call(&self, what: &'static str, generation: u32) -> Result<(), OrgFailure> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if n == self.fail_at.load(Ordering::SeqCst) {
                return Err(OrgFailure::Deadline);
            }
            let mut gone = self.gone.lock().expect("lock");
            if !gone.contains(&(what, generation)) {
                gone.push((what, generation));
            }
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl GenerationOps for Flaky {
        async fn drop_spec(&self, _: &OrgId, _: TableId, g: u32) -> Result<(), OrgFailure> {
            self.call("spec", g)
        }
        async fn drop_table(&self, _: &OrgId, _: TableId, g: u32) -> Result<(), OrgFailure> {
            self.call("table", g)
        }
        async fn drop_stream(&self, _: &OrgId, _: TableId, g: u32) -> Result<(), OrgFailure> {
            self.call("stream", g)
        }
    }

    #[tokio::test]
    async fn a_cleanup_killed_between_the_removals_is_finished_by_the_next_tick() {
        let org = OrgId::new("acme");
        let lr = TableId(Uuid::from_u128(7));
        for kill in 1..=6 {
            let ops = Flaky::new(kill);

            let first = cleanup(&org, lr, 2, &ops).await;
            assert!(first.is_err(), "kill at {kill}");
            cleanup(&org, lr, 2, &ops).await.expect("second tick");

            let gone = ops.gone.lock().expect("lock").clone();
            for generation in 0..2 {
                for what in ["spec", "table", "stream"] {
                    assert!(
                        gone.contains(&(what, generation)),
                        "{what} g{generation} after kill {kill}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn a_generation_at_or_above_the_read_generation_is_never_removed() {
        let org = OrgId::new("acme");
        let ops = Flaky::new(usize::MAX);

        cleanup(&org, TableId(Uuid::from_u128(7)), 1, &ops)
            .await
            .expect("cleanup");

        let gone = ops.gone.lock().expect("lock").clone();
        assert!(gone.iter().all(|(_, generation)| *generation == 0));
    }
}
