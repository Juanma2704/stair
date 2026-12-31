// SPDX-License-Identifier: Apache-2.0
//! CG1–CG3 properties P1–P12 over generated histories (P7.15B ticket 10, S3,
//! PD5). Each case builds a fresh SQLite store, applies the generated events,
//! and compares every store answer with `Model`, the oracle in
//! `support/history.rs`. Control rows: the generator's coverage tail (P3).

use std::future::Future;
use std::num::NonZeroU32;

use proptest::prelude::*;
use stair_catalog::{
    OrgId, SchemaVersion, SqlJobSpecStore, StairTable, TableCatalog, TableId, TableLookup,
};

#[path = "support/history.rs"]
mod history;

use history::{
    Event, Loader, Model, Pick, Summary, TempDb, Variant, case, initial_mints, lr_uuid, observe,
    open, org_count, org_name,
};

fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("current-thread runtime")
        .block_on(future)
}

/// Default 64 cases; `PROPTEST_CASES` overrides it.
fn config() -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(64);
    ProptestConfig {
        cases,
        ..ProptestConfig::default()
    }
}

struct Run {
    store: SqlJobSpecStore,
    loader: Loader,
    orgs: usize,
    _db: TempDb,
}

impl Run {
    async fn open(tag: &str, events: &[Event]) -> Self {
        let (store, history, db) = open(tag).await;
        Self {
            store,
            loader: Loader::new(history),
            orgs: org_count(events),
            _db: db,
        }
    }

    async fn replay(tag: &str, events: &[Event]) -> Self {
        let mut run = Self::open(tag, events).await;
        for event in events {
            run.loader.step(event).await;
        }
        run
    }

    fn model(&self) -> &Model {
        self.loader.model()
    }

    fn slots(&self) -> usize {
        self.model().len()
    }

    fn owner(&self, slot: usize) -> usize {
        self.model().org_of(slot)
    }

    fn versions(&self, slot: usize) -> u32 {
        self.model().rows_len(slot) as u32
    }

    async fn table(&self, org: usize, slot: usize, at: Pick) -> TableLookup {
        self.store
            .table(
                &OrgId::new(org_name(org)),
                TableId(lr_uuid(slot)),
                at.selection(),
            )
            .await
            .expect("table read is not an error")
    }

    /// Reads through the store and checks the answer against the oracle.
    async fn read(&self, org: usize, slot: usize, at: Pick) -> Summary {
        let observed = observe(&self.table(org, slot, at).await);
        assert_eq!(
            observed,
            self.model().lookup(org, slot, at),
            "org {org}, slot {slot}, {at:?}"
        );
        observed
    }
}

fn as_table(lookup: TableLookup) -> Option<StairTable> {
    match lookup {
        TableLookup::Published(table) | TableLookup::Retired(table) => Some(table),
        _ => None,
    }
}

/// Every field of a version read that no later event may change (P4).
fn immutable_equal(earlier: &StairTable, later: &StairTable) -> bool {
    earlier.version == later.version
        && earlier.committed_by == later.committed_by
        && earlier.committed_at == later.committed_at
        && earlier.definition == later.definition
        && earlier.schema_version == later.schema_version
        && earlier.schema == later.schema
}

/// Every LR's Published and version reads, with labels kept.
async fn snapshot(run: &Run) -> Vec<Vec<Summary>> {
    let mut all = vec![];
    for slot in 0..run.slots() {
        let owner = run.owner(slot);
        let mut reads = vec![run.read(owner, slot, Pick::Published).await];
        for v in 1..=run.versions(slot) {
            reads.push(run.read(owner, slot, Pick::Version(v)).await);
        }
        all.push(reads);
    }
    all
}

proptest! {
    #![proptest_config(config())]

    /// P1: `Version(v)` returns exactly row `(lr, v)`. Where that row chose an
    /// older pair than the latest row, its pair differs from the latest's.
    #[test]
    fn p01_version_read_returns_exactly_its_row(events in case()) {
        block_on(async {
            let run = Run::replay("p01", &events).await;
            for slot in 0..run.slots() {
                let owner = run.owner(slot);
                let n = run.versions(slot);
                if n == 0 {
                    continue;
                }
                let latest = run.read(owner, slot, Pick::Published).await;
                let chosen = run.model().committed(slot);
                for v in 1..=n {
                    let row = run.read(owner, slot, Pick::Version(v)).await;
                    assert_eq!(row.version, Some(v));
                    let pair = chosen[v as usize - 1];
                    if pair != chosen[n as usize - 1] {
                        assert_ne!(
                            (row.definition, row.schema_version),
                            (latest.definition, latest.schema_version),
                            "slot {slot}, row {v} chose an older pair"
                        );
                    }
                }
            }
        });
    }

    /// P2: `Published` returns the highest row; `latest` is true only for it.
    #[test]
    fn p02_published_is_highest_row_and_only_it_is_latest(events in case()) {
        block_on(async {
            let run = Run::replay("p02", &events).await;
            for slot in 0..run.slots() {
                let owner = run.owner(slot);
                let n = run.versions(slot);
                if n == 0 {
                    continue;
                }
                let published = run.read(owner, slot, Pick::Published).await;
                assert_eq!(published.version, Some(n));
                assert!(published.latest);
                for v in 1..=n {
                    let row = run.read(owner, slot, Pick::Version(v)).await;
                    assert_eq!(row.latest, v == n, "slot {slot}, row {v}");
                }
            }
        });
    }

    /// P3: two rows share a definition exactly when they chose one; same for
    /// schema revisions. Each initial Table has a schema-only and a
    /// definition-only pair among its first three rows (generator tail).
    #[test]
    fn p03_definition_and_schema_equality_follow_the_chosen_rows(events in case()) {
        block_on(async {
            let run = Run::replay("p03", &events).await;
            let initial = initial_mints(&events);
            for slot in 0..run.slots() {
                let owner = run.owner(slot);
                let n = run.versions(slot);
                let mut seen = vec![];
                for v in 1..=n {
                    seen.push(run.read(owner, slot, Pick::Version(v)).await);
                }
                let chosen = run.model().committed(slot);
                for a in 0..seen.len() {
                    for b in a + 1..seen.len() {
                        assert_eq!(
                            seen[a].definition == seen[b].definition,
                            chosen[a].0 == chosen[b].0,
                            "definition, slot {slot}, rows {a} {b}"
                        );
                        assert_eq!(
                            seen[a].schema_version == seen[b].schema_version,
                            chosen[a].1 == chosen[b].1,
                            "schema, slot {slot}, rows {a} {b}"
                        );
                    }
                }
                if slot < initial && n >= 3 {
                    assert!(
                        chosen[0].0 == chosen[1].0 && chosen[0].1 != chosen[1].1,
                        "slot {slot}: no schema-only pair in the tail"
                    );
                    assert!(
                        chosen[1].0 != chosen[2].0 && chosen[1].1 == chosen[2].1,
                        "slot {slot}: no definition-only pair in the tail"
                    );
                }
            }
        });
    }

    /// P4: after any later event, the immutable content of every earlier
    /// `Version(v)` answer is unchanged. Current fields match the oracle.
    #[test]
    fn p04_later_events_do_not_change_earlier_version_answers(events in case()) {
        block_on(async {
            let mut run = Run::open("p04", &events).await;
            let mut recorded: Vec<(usize, u32, StairTable)> = vec![];
            for event in &events {
                let known: Vec<u32> = (0..run.slots()).map(|s| run.versions(s)).collect();
                run.loader.step(event).await;
                for slot in 0..run.slots() {
                    let before = known.get(slot).copied().unwrap_or(0);
                    for v in before + 1..=run.versions(slot) {
                        let lookup = run.table(run.owner(slot), slot, Pick::Version(v)).await;
                        if let Some(table) = as_table(lookup) {
                            recorded.push((slot, v, table));
                        }
                    }
                }
            }
            for (slot, v, earlier) in &recorded {
                let later = as_table(run.table(run.owner(*slot), *slot, Pick::Version(*v)).await)
                    .expect("a recorded version row still reads as a version");
                assert!(immutable_equal(earlier, &later), "slot {slot}, row {v} changed");
            }
            for slot in 0..run.slots() {
                let owner = run.owner(slot);
                run.read(owner, slot, Pick::Published).await;
                for v in 1..=run.versions(slot) {
                    run.read(owner, slot, Pick::Version(v)).await;
                }
            }
        });
    }

    /// P5: each LR maps to exactly the model's variant, for every selection.
    #[test]
    fn p05_each_lr_maps_to_the_modelled_variant(events in case()) {
        block_on(async {
            let run = Run::replay("p05", &events).await;
            for slot in 0..run.slots() {
                let owner = run.owner(slot);
                let n = run.versions(slot);
                run.read(owner, slot, Pick::Published).await;
                for v in 1..=n + 1 {
                    let row = run.read(owner, slot, Pick::Version(v)).await;
                    if n > 0 && v > n {
                        assert_eq!(row.variant, Variant::NoSuchVersion, "slot {slot}");
                    }
                }
            }
        });
    }

    /// P6: an LR read under another org is `Absent`, never an error.
    #[test]
    fn p06_other_orgs_read_absent(events in case()) {
        block_on(async {
            let run = Run::replay("p06", &events).await;
            for slot in 0..run.slots() {
                let owner = run.owner(slot);
                for org in (0..run.orgs).filter(|org| *org != owner) {
                    let read = run.read(org, slot, Pick::Published).await;
                    assert_eq!(read.variant, Variant::Absent, "slot {slot}, org {org}");
                }
            }
        });
    }

    /// P8: `dependents(lr)` is exactly the same-org LRs whose highest,
    /// non-retired definition refs `lr`, in the stated order.
    #[test]
    fn p08_dependents_are_live_same_org_refs_in_order(events in case()) {
        block_on(async {
            let run = Run::replay("p08", &events).await;
            for target in 0..run.slots() {
                for org in 0..run.orgs {
                    let observed = run
                        .store
                        .dependents(&OrgId::new(org_name(org)), TableId(lr_uuid(target)))
                        .await
                        .expect("dependents read is not an error");
                    assert_eq!(observed, run.model().dependents(org, target), "target {target}, org {org}");
                }
            }
        });
    }

    /// P9: `etag` is `(lr, schema_version)` of the selected row, and changes
    /// between adjacent rows only when they name another revision.
    #[test]
    fn p09_etag_follows_the_selected_schema_revision(events in case()) {
        block_on(async {
            let run = Run::replay("p09", &events).await;
            for slot in 0..run.slots() {
                let owner = run.owner(slot);
                let mut etags = vec![];
                for v in 1..=run.versions(slot) {
                    let lookup = run.table(owner, slot, Pick::Version(v)).await;
                    let summary = observe(&lookup);
                    let etag = as_table(lookup).and_then(|table| table.etag());
                    let expected = summary.schema_version.map(|sv| {
                        (
                            TableId(lr_uuid(slot)),
                            SchemaVersion(NonZeroU32::new(sv).expect("schema versions are non-zero")),
                        )
                    });
                    assert_eq!(etag, expected, "slot {slot}, row {v}");
                    etags.push((etag, summary.schema_version));
                }
                for pair in etags.windows(2) {
                    assert_eq!(pair[0].0 == pair[1].0, pair[0].1 == pair[1].1, "slot {slot}");
                }
            }
        });
    }

    /// P10: `ReleaseLabel` and `Redeclare` never change any LR's answers
    /// apart from its label. After `ReleaseLabel` the label is `None`. After
    /// `Redeclare` the new LR carries the label under a new `table_id`.
    #[test]
    fn p10_label_events_leave_histories_and_ids_alone(events in case()) {
        block_on(async {
            let mut run = Run::open("p10", &events).await;
            for event in &events {
                let label_event = matches!(event, Event::ReleaseLabel { .. } | Event::Redeclare { .. });
                let before = if label_event { Some(snapshot(&run).await) } else { None };
                let known = run.slots();
                if !run.loader.step(event).await {
                    continue;
                }
                let Some(before) = before else {
                    continue;
                };
                let after = snapshot(&run).await;
                for (slot, reads) in before.iter().enumerate() {
                    let kept: Vec<Summary> = reads.iter().map(Summary::without_label).collect();
                    let now: Vec<Summary> = after[slot].iter().map(Summary::without_label).collect();
                    assert_eq!(kept, now, "slot {slot} changed beyond its label");
                }
                match event {
                    Event::ReleaseLabel { lr } => {
                        let slot = lr % known;
                        if run.model().is_table(slot) {
                            assert_eq!(after[slot][0].label, None, "slot {slot} still labelled");
                        }
                    }
                    Event::Redeclare { .. } => {
                        assert!(after[known][0].label.is_some(), "new LR {known} has no label");
                    }
                    _ => {}
                }
            }
            snapshot(&run).await;
        });
    }

    /// P11: `table` returns `WrongKind` for every non-Table LR.
    #[test]
    fn p11_only_tables_are_read_as_tables(events in case()) {
        block_on(async {
            let run = Run::replay("p11", &events).await;
            for slot in 0..run.slots() {
                let owner = run.owner(slot);
                let read = run.read(owner, slot, Pick::Published).await;
                if !run.model().is_table(slot) {
                    assert_eq!(read.variant, Variant::WrongKind, "slot {slot}");
                }
            }
        });
    }

    /// P12: `dependents` of another org's LR is empty, and `dependents` of
    /// an org never lists an LR of another org, even with cross-org refs.
    #[test]
    fn p12_dependents_stay_inside_the_org(events in case()) {
        block_on(async {
            let run = Run::replay("p12", &events).await;
            for target in 0..run.slots() {
                let owner = run.owner(target);
                for org in (0..run.orgs).filter(|org| *org != owner) {
                    let observed = run
                        .store
                        .dependents(&OrgId::new(org_name(org)), TableId(lr_uuid(target)))
                        .await
                        .expect("dependents read is not an error");
                    assert!(observed.is_empty(), "target {target} read under org {org}");
                }
                let own = run
                    .store
                    .dependents(&OrgId::new(org_name(owner)), TableId(lr_uuid(target)))
                    .await
                    .expect("dependents read is not an error");
                for dependent in own {
                    let source = (0..run.slots())
                        .find(|slot| lr_uuid(*slot) == dependent.table_id.0)
                        .expect("a dependent is a minted LR");
                    assert_eq!(run.owner(source), owner, "target {target} lists another org");
                }
            }
        });
    }
}
