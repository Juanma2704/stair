// SPDX-License-Identifier: Apache-2.0
//! Relay core tests: hand-built messages, no Postgres (program § 5).

use bytes::Bytes;
use stair_bridge::cdc::{Datum, Message, RelColumn, RelationMsg, Tuple};
use stair_codec::{
    ColumnId, LakeColumn, LakeLayout, LakeType, LayoutSpec, Revision, StreamKind, TableId,
};

use super::*;

const ID: u32 = 1;
const NOTES: u32 = 2;

pub(crate) fn text(value: &str) -> Datum {
    Datum::Text(Bytes::copy_from_slice(value.as_bytes()))
}

fn column(id: u32, ty: LakeType, nullable: bool) -> LakeColumn {
    LakeColumn {
        id: ColumnId::new(id).unwrap(),
        ty,
        nullable,
        added_in: Revision::new(1).unwrap(),
        dropped_in: None,
    }
}

pub(crate) fn table() -> CdcTable {
    let layout = LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: Revision::new(1).unwrap(),
        stream: StreamKind::Cdc,
        columns: vec![
            column(ID, LakeType::Bigint, false),
            column(NOTES, LakeType::Text, true),
        ],
        key: vec![ColumnId::new(ID).unwrap()],
        record_id_inputs: Vec::new(),
    })
    .unwrap();
    CdcTable {
        table_id: TableId([7; 16]),
        relation: CdcRelation {
            schema: "public".to_owned(),
            table: "orders".to_owned(),
        },
        columns: vec![
            CdcColumn {
                id: ColumnId::new(ID).unwrap(),
                name: "id".to_owned(),
            },
            CdcColumn {
                id: ColumnId::new(NOTES).unwrap(),
                name: "notes".to_owned(),
            },
        ],
        layouts: vec![layout],
        generation: 0,
        stream: "acme.cdc.07.g0".to_owned(),
        copy: CopyState::Done,
    }
}

/// The same table with no declared key: its layout takes `Identity::Position` (D-CDC14).
pub(crate) fn keyless_table() -> CdcTable {
    let mut t = table();
    t.layouts = t
        .layouts
        .iter()
        .map(|layout| {
            LakeLayout::new(LayoutSpec {
                key: Vec::new(),
                ..LayoutSpec::from(layout.clone())
            })
            .unwrap()
        })
        .collect();
    t
}

/// The `orders` relation of a keyless table: default identity, so no column is flagged.
pub(crate) fn keyless_rel(oid: u32) -> RelationMsg {
    let mut relation = rel(oid, false);
    relation.columns[0].key = false;
    relation
}

pub(crate) fn config() -> CdcConfig {
    CdcConfig {
        org: "acme".to_owned(),
        database: "acme".to_owned(),
        role: "relay".to_owned(),
        password: SecretRef::named("relay_password"),
        slot: "stair_cdc_acme".to_owned(),
        publications: Publications {
            main: "stair_cdc_acme".to_owned(),
            insert: "stair_cdc_acme_ins".to_owned(),
        },
        slot_epoch: 0,
        tables: vec![table()],
    }
}

/// The `orders` relation. `full` is `REPLICA IDENTITY FULL`, which flags every column.
pub(crate) fn rel(oid: u32, full: bool) -> RelationMsg {
    RelationMsg {
        oid,
        schema: "public".to_owned(),
        name: "orders".to_owned(),
        replica_identity: if full { b'f' } else { b'd' },
        columns: vec![
            RelColumn {
                name: "id".to_owned(),
                type_oid: 20,
                key: true,
            },
            RelColumn {
                name: "notes".to_owned(),
                type_oid: 25,
                key: full,
            },
        ],
    }
}

fn settings() -> Settings {
    Settings::from_lookup(|_| Ok(None)).unwrap()
}

fn core(processed_through: u64) -> Core {
    core_of(config(), processed_through)
}

fn keyless_core() -> Core {
    let cfg = CdcConfig {
        tables: vec![keyless_table()],
        ..config()
    };
    core_of(cfg, 0)
}

fn core_of(cfg: CdcConfig, processed_through: u64) -> Core {
    let runs = cfg.tables.iter().map(|t| TableRun::new(t, None)).collect();
    let restart = Restart {
        processed_through,
        tails: BTreeMap::new(),
    };
    let system = SystemId {
        system_id: 1,
        timeline: 1,
    };
    Core::new(cfg, system, runs, restart, &settings())
}

fn begin(lsn: u64) -> Message {
    Message::Begin {
        final_lsn: lsn,
        commit_us: 0,
        xid: 1,
    }
}

fn commit(lsn: u64, end: u64) -> Message {
    Message::Commit {
        commit_lsn: lsn,
        end_lsn: end,
        commit_us: 0,
    }
}

fn insert(id: &str) -> Message {
    Message::Insert {
        rel: 10,
        new: Tuple(vec![text(id), text("n")]),
    }
}

fn run(core: &mut Core, messages: Vec<Message>) -> Result<Step, CdcStop> {
    let mut last = Step::Nothing;
    for message in messages {
        last = core.on_message(message)?;
    }
    Ok(last)
}

#[test]
fn a_commit_lsn_equal_to_processed_through_is_appended_and_an_end_lsn_equal_is_skipped() {
    let mut replayed = core(100);
    let step = run(
        &mut replayed,
        vec![
            Message::Relation(rel(10, true)),
            begin(100),
            insert("1"),
            commit(100, 120),
        ],
    )
    .unwrap();
    let Step::Commit(commit_step) = step else {
        panic!("a commit at P ends above P and is appended");
    };
    assert_eq!(commit_step.batches.len(), 1);
    assert_eq!(commit_step.batches[0].recs.len(), 1);

    let mut skipped = core(100);
    let step = run(
        &mut skipped,
        vec![
            Message::Relation(rel(10, true)),
            begin(90),
            insert("1"),
            commit(90, 100),
        ],
    )
    .unwrap();
    assert!(
        matches!(step, Step::Nothing),
        "end_lsn = P is already in the log"
    );
}

#[test]
fn an_update_with_an_unchanged_datum_is_a_full_put_with_an_old_tuple_and_a_fault_without() {
    let update = |old: Option<Tuple>| Message::Update {
        rel: 10,
        old,
        new: Tuple(vec![text("1"), Datum::Unchanged]),
    };
    let mut with_old = core(0);
    let step = run(
        &mut with_old,
        vec![
            Message::Relation(rel(10, true)),
            begin(5),
            update(Some(Tuple(vec![text("1"), text("kept")]))),
            commit(5, 6),
        ],
    )
    .unwrap();
    let Step::Commit(done) = step else {
        panic!("a full put");
    };
    let layout = &config().tables[0].layouts[0];
    let rec = &done.batches[0].recs[0];
    let Ok(stair_codec::Decoded::Put { cells, .. }) =
        stair_codec::decode(layout, &rec.key, rec.value.as_deref())
    else {
        panic!("decodes as a put");
    };
    assert_eq!(cells.len(), 2, "the unchanged column was filled");

    let mut without = core(0);
    let result = run(
        &mut without,
        vec![Message::Relation(rel(10, true)), begin(5), update(None)],
    );
    assert!(matches!(result, Err(CdcStop::Fault(_))));
}

#[test]
fn a_replayed_truncate_at_or_below_the_copy_lsn_does_not_rebuild_and_one_above_does() {
    let mut relay = core(0);
    relay.runs[0].copy = Some(CopyDone { lsn: 50, rows: 1 });
    let truncate = |lsn| {
        vec![
            Message::Relation(rel(10, true)),
            begin(lsn),
            Message::Truncate { rels: vec![10] },
        ]
    };
    assert!(run(&mut relay, truncate(50)).is_ok());
    relay.tx = None;
    let Err(CdcStop::Rebuild { reason, tables }) = run(&mut relay, truncate(60)) else {
        panic!("a truncate above the copy rebuilds");
    };
    assert_eq!(reason, RebuildReason::Truncate);
    assert_eq!(tables, vec![TableId([7; 16])]);
}

#[test]
fn changes_at_or_below_the_copy_lsn_are_dropped_and_ordinals_count_from_zero() {
    let mut relay = core(0);
    relay.runs[0].copy = Some(CopyDone { lsn: 50, rows: 1 });
    let step = run(
        &mut relay,
        vec![
            Message::Relation(rel(10, true)),
            begin(50),
            insert("1"),
            commit(50, 51),
            begin(60),
            insert("2"),
            insert("3"),
            commit(60, 61),
        ],
    )
    .unwrap();
    let Step::Commit(done) = step else {
        panic!("the second transaction commits");
    };
    assert_eq!(done.batches[0].recs.len(), 2);
    assert_eq!(done.batches[0].last.ordinal, 1);
}

#[test]
fn a_keepalive_moves_processed_through_only_with_nothing_in_flight() {
    let mut relay = core(10);
    assert!(matches!(
        relay.on_message(Message::Keepalive { wal_end: 20 }),
        Ok(Step::Idle(20))
    ));
    assert!(matches!(
        relay.on_message(Message::Keepalive { wal_end: 5 }),
        Ok(Step::Nothing)
    ));
    relay.on_message(begin(30)).unwrap();
    assert!(matches!(
        relay.on_message(Message::Keepalive { wal_end: 40 }),
        Ok(Step::Nothing)
    ));
}

#[test]
fn a_changed_relation_oid_after_binding_is_a_mismatch() {
    let mut relay = core(0);
    relay.on_message(Message::Relation(rel(10, true))).unwrap();
    let Err(CdcStop::Mismatch { .. }) = relay.on_message(Message::Relation(rel(11, true))) else {
        panic!("a dropped and recreated relation is out-of-band DDL");
    };
}

#[tokio::test]
async fn a_relay_secret_not_yet_written_retries_and_any_other_secret_failure_is_a_fault() {
    let dir = std::env::temp_dir().join(format!("cdc-secret-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("relay_password")).unwrap();
    let cfg = config();

    let credentials = crate::control_fake::idle_client();
    let missing = password(
        &cfg,
        &credentials,
        &SecretSource::with_root(dir.join("absent")),
    )
    .await;
    let unreadable = password(&cfg, &credentials, &SecretSource::with_root(&dir)).await;
    std::fs::remove_dir_all(&dir).unwrap();

    assert!(matches!(missing, Err(CdcStop::Retryable(_))));
    assert!(matches!(unreadable, Err(CdcStop::Fault(_))));
}

#[test]
fn keyless_insert_is_one_put_and_an_update_or_delete_is_a_fault() {
    let mut relay = keyless_core();
    let step = run(
        &mut relay,
        vec![
            Message::Relation(keyless_rel(10)),
            begin(5),
            insert("1"),
            insert("1"),
            commit(5, 6),
        ],
    )
    .unwrap();
    let Step::Commit(done) = step else {
        panic!("the inserts commit");
    };
    assert_eq!(done.batches[0].recs.len(), 2, "identical rows stay two");
    assert_ne!(done.batches[0].recs[0].key, done.batches[0].recs[1].key);

    let changes = [
        Message::Update {
            rel: 10,
            old: None,
            new: Tuple(vec![text("1"), text("n")]),
        },
        Message::Delete {
            rel: 10,
            old: Tuple(vec![text("1"), text("n")]),
        },
    ];
    for change in changes {
        let mut relay = keyless_core();
        let result = run(
            &mut relay,
            vec![Message::Relation(keyless_rel(10)), begin(7), change],
        );
        assert!(matches!(result, Err(CdcStop::Fault(_))));
    }
}

#[test]
fn keyless_truncate_rebuilds_once_and_a_replay_below_the_copy_lsn_does_not() {
    let mut relay = keyless_core();
    relay.runs[0].copy = Some(CopyDone { lsn: 50, rows: 1 });
    let truncate = |lsn| {
        vec![
            Message::Relation(keyless_rel(10)),
            begin(lsn),
            Message::Truncate { rels: vec![10] },
        ]
    };
    assert!(run(&mut relay, truncate(50)).is_ok());
    relay.tx = None;
    let Err(CdcStop::Rebuild { reason, tables }) = run(&mut relay, truncate(60)) else {
        panic!("a keyless truncate above the copy rebuilds");
    };
    assert_eq!(reason, RebuildReason::Truncate);
    assert_eq!(tables, vec![TableId([7; 16])]);
}
