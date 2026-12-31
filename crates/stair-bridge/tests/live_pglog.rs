// SPDX-License-Identifier: Apache-2.0
//! Live `PgLog` tests: the conformance suite and the V10 to V24 attacks on a real Postgres.
//!
//! Needs an operator-provided disposable Postgres 13 or newer (`gen_random_uuid`), plain TCP:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-bridge --features pglog,test-util,stair-log/conformance \
//!   --test live_pglog -- --ignored --test-threads=1
//! ```
//!
//! Every test is `#[ignore]` and creates and drops its own database. The object store is the
//! `opendal` memory service; no S3 is needed.

#![cfg(feature = "pglog")]

use std::num::NonZeroU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use opendal::Operator;
use stair_bridge::provision::{OrgRoles, render_binding_retire, render_meta, render_org_database};
use stair_bridge::{PgConfig, PgLog, PgLogConfig, PgLogFaults, PgProvision, S3Storage};
use stair_log::conformance::{
    Harness, Outcome, Report, run_chained, run_lost_object, run_stage1, run_trim,
};
use stair_log::{
    AppendError, Appended, Fault, LogAdmin, LogAppend, LogError, LogProvision, LogRead, LogRecord,
    Partition, Position, ProvisionError, ReadFrom, Record, SAVED_PORTION_BYTES, SAVED_PORTION_ROWS,
    SavedRow, SavedRows, StreamId, StreamSpec, read_checked,
};
use tokio::time::timeout;
use tokio_postgres::Client;

const BLOCKED: &str = "blocked: the operator must set SERVING_POSTGRES_URL";
const BUCKET: &str = "bucket";
const PREFIX: &str = "log";
const READ_WAIT: Duration = Duration::from_secs(10);
const PENDING_WAIT: Duration = Duration::from_millis(300);
/// `3 × POLL_INTERVAL`.
const WAKE_WAIT: Duration = Duration::from_secs(3);
const FRAME_OVERHEAD: usize = 13;

/// Rows `PgLog` cannot provoke from inside the process. The lost reply is covered by `pglog_live_lost_reply`.
// `provision.not_durable`: the operator declares durability (D-PG7); `PgProvision` never refuses it.
const ALLOWED_NOT_MET: [&str; 4] = [
    "outcome.lose_ack",
    "idempotence.retry",
    "durable.fault",
    "provision.not_durable",
];
const REQUIRED_PASS: [&str; 7] = [
    "origin.foreign",
    "origin.ahead",
    "durable.happy",
    "chained.contiguous",
    "chained.gap",
    "lost.object",
    "lost.trimmed",
];

fn serving_url() -> String {
    match std::env::var("SERVING_POSTGRES_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => panic!("{BLOCKED}"),
    }
}

async fn client_for(url: &str, database: Option<&str>) -> Client {
    let mut config: tokio_postgres::Config = url.parse().expect("SERVING_POSTGRES_URL");
    if let Some(database) = database {
        config.dbname(database);
    }
    let (client, connection) = config
        .connect(tokio_postgres::NoTls)
        .await
        .expect("connect (is SERVING_POSTGRES_URL up?)");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// One disposable org database with the meta tables.
struct Fixture {
    url: String,
    database: String,
    roles: OrgRoles,
    db: Client,
    memory: Operator,
    streams: AtomicU64,
}

const LIVE_SPEC: StreamSpec = StreamSpec {
    partitions: NonZeroU32::MIN,
    max_record_bytes: NonZeroU32::MIN,
};

impl Fixture {
    async fn create() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let url = serving_url();
        let admin = client_for(&url, None).await;
        let database = format!(
            "pglog_{}_{}",
            std::process::id(),
            COUNTER.fetch_add(1, Relaxed)
        );
        let owner: String = admin
            .query_one("SELECT current_user::text", &[])
            .await
            .expect("owner")
            .get(0);
        let roles = OrgRoles {
            owner,
            writer: format!("{database}_writer"),
            table_api: format!("{database}_api"),
        };
        admin
            .batch_execute(render_org_database(&database).expect("ddl").sql())
            .await
            .expect("create database");
        admin
            .batch_execute(&format!(
                "CREATE ROLE \"{}\" LOGIN; CREATE ROLE \"{}\" LOGIN",
                roles.writer, roles.table_api
            ))
            .await
            .expect("roles");
        let db = client_for(&url, Some(&database)).await;
        for statement in render_meta(&roles).expect("meta") {
            db.batch_execute(statement.sql()).await.expect("meta DDL");
        }
        Self {
            url,
            database,
            roles,
            db,
            memory: Operator::new(opendal::services::Memory::default()).expect("memory"),
            streams: AtomicU64::new(0),
        }
    }

    fn pg_config(&self) -> PgConfig {
        let mut config = PgConfig::from_url(&self.url).expect("url");
        config.database.clone_from(&self.database);
        config
    }

    fn log_config(&self, inline_max_bytes: u32, inline_cap_bytes: u64) -> PgLogConfig {
        PgLogConfig {
            database: self.pg_config(),
            bucket: BUCKET.to_owned(),
            prefix: PREFIX.to_owned(),
            objects: S3Storage {
                region: None,
                endpoint: None,
                path_style: false,
                credentials: None,
            },
            inline_max_bytes,
            inline_cap_bytes,
        }
    }

    async fn log_with(&self, inline_max: u32, inline_cap: u64, faults: PgLogFaults) -> Arc<PgLog> {
        let config = self.log_config(inline_max, inline_cap);
        Arc::new(
            PgLog::connect_with(config, self.memory.clone(), faults)
                .await
                .expect("connect PgLog"),
        )
    }

    async fn log(&self) -> Arc<PgLog> {
        self.log_with(4096, 1024 * 1024, PgLogFaults::default())
            .await
    }

    fn unique_name(&self) -> StreamId {
        StreamId::new(format!("s_{}", self.streams.fetch_add(1, Relaxed)))
    }

    async fn fresh_stream(&self) -> StreamId {
        let stream = self.unique_name();
        PgProvision::new(self.pg_config())
            .ensure(&stream, &LIVE_SPEC)
            .await
            .expect("ensure");
        stream
    }

    async fn teardown(self) {
        let admin = client_for(&self.url, None).await;
        drop(self.db);
        let _ = admin
            .batch_execute(&format!("DROP DATABASE \"{}\" WITH (FORCE)", self.database))
            .await;
        let _ = admin
            .batch_execute(&format!(
                "DROP ROLE \"{}\"; DROP ROLE \"{}\"",
                self.roles.writer, self.roles.table_api
            ))
            .await;
    }

    /// Re-mints the instance and empties the stream: a drop and recreate under the same id.
    async fn remint(&self, stream: &StreamId) {
        let name = stream.as_str();
        self.db.batch_execute("BEGIN").await.expect("begin");
        self.db
            .execute(
                "DELETE FROM stair_meta.log_entry WHERE stream = $1",
                &[&name],
            )
            .await
            .expect("history");
        self.db
            .execute(
                "UPDATE stair_meta.log_counter SET next_seq = 0, start_seq = 0, inline_bytes = 0 \
                 WHERE stream = $1",
                &[&name],
            )
            .await
            .expect("counter");
        self.db
            .execute(
                "UPDATE stair_meta.log_stream SET instance = uuid_send(gen_random_uuid()) \
                 WHERE stream = $1",
                &[&name],
            )
            .await
            .expect("re-mint");
        self.db.batch_execute("COMMIT").await.expect("commit");
    }

    /// Deletes entries at or above `at`, lowers `next_seq`, and appends records so the ids differ.
    async fn truncate_and_refill(&self, log: &PgLog, stream: &StreamId, at: &Position) {
        let seq = seq(at);
        let name = stream.as_str();
        let old_next: i64 = self
            .db
            .query_one(
                "SELECT next_seq FROM stair_meta.log_counter WHERE stream = $1",
                &[&name],
            )
            .await
            .expect("next")
            .get(0);
        self.db.batch_execute("BEGIN").await.expect("begin");
        self.db
            .execute(
                "DELETE FROM stair_meta.log_entry WHERE stream = $1 AND first_seq >= $2",
                &[&name, &seq],
            )
            .await
            .expect("delete");
        self.db
            .execute(
                "UPDATE stair_meta.log_counter SET next_seq = $2, inline_bytes = 0 WHERE stream = $1",
                &[&name, &seq],
            )
            .await
            .expect("lower");
        self.db.batch_execute("COMMIT").await.expect("commit");
        let refill: Vec<LogRecord> = (0..=(old_next - seq))
            .map(|i| record(&format!("refill-{i}")))
            .collect();
        for result in log.append(stream, &refill).await {
            result.expect("refill append");
        }
    }

    /// Makes reads skip ordinal 1: every inline entry is re-stored as one entry per record, without
    /// the second record. The first piece keeps the original entry id, so `At(1)` still passes its lineage check.
    async fn inject_gap(&self, stream: &StreamId) -> bool {
        let name = stream.as_str();
        let rows = self
            .db
            .query(
                "SELECT first_seq, entry_id, inline FROM stair_meta.log_entry \
                 WHERE stream = $1 ORDER BY first_seq",
                &[&name],
            )
            .await
            .expect("entries");
        let mut pieces: Vec<(i64, Option<Vec<u8>>, Vec<u8>)> = Vec::new();
        for row in &rows {
            let (first_seq, entry_id): (i64, Vec<u8>) = (row.get(0), row.get(1));
            let inline: Option<Vec<u8>> = row.get(2);
            let Some(frame) = inline else { return false };
            for (offset, one) in split_frame(&frame).into_iter().enumerate() {
                let reuse = (offset == 0).then(|| entry_id.clone());
                pieces.push((first_seq + offset as i64, reuse, one));
            }
        }
        if pieces.len() < 3 {
            return false;
        }
        self.db.batch_execute("BEGIN").await.expect("begin");
        self.db
            .execute(
                "DELETE FROM stair_meta.log_entry WHERE stream = $1",
                &[&name],
            )
            .await
            .expect("delete");
        for (seq, entry_id, frame) in pieces.into_iter().filter(|(seq, ..)| *seq != 1) {
            self.db
                .execute(
                    "INSERT INTO stair_meta.log_entry (stream, partition, first_seq, last_seq, \
                     entry_id, append_id, inline) \
                     VALUES ($1, 0, $2, $2, coalesce($3, uuid_send(gen_random_uuid())), \
                     uuid_send(gen_random_uuid()), $4)",
                    &[&name, &seq, &entry_id, &frame],
                )
                .await
                .expect("re-insert");
        }
        self.db.batch_execute("COMMIT").await.expect("commit");
        true
    }

    async fn counter(&self, stream: &StreamId) -> (i64, i64, i64) {
        let row = self
            .db
            .query_one(
                "SELECT start_seq, next_seq, inline_bytes FROM stair_meta.log_counter WHERE stream = $1",
                &[&stream.as_str()],
            )
            .await
            .expect("counter");
        (row.get(0), row.get(1), row.get(2))
    }

    async fn first_seqs(&self, stream: &StreamId) -> Vec<i64> {
        self.db
            .query(
                "SELECT first_seq FROM stair_meta.log_entry WHERE stream = $1 ORDER BY first_seq",
                &[&stream.as_str()],
            )
            .await
            .expect("entries")
            .iter()
            .map(|row| row.get(0))
            .collect()
    }

    /// Per entry in order: `(inline, has file)`.
    async fn placement(&self, stream: &StreamId) -> Vec<(bool, bool)> {
        self.db
            .query(
                "SELECT inline IS NOT NULL, file_id IS NOT NULL FROM stair_meta.log_entry \
                 WHERE stream = $1 ORDER BY first_seq",
                &[&stream.as_str()],
            )
            .await
            .expect("placement")
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect()
    }

    /// The `index`th entry of the stream, in order, with its first sequence number and object key.
    async fn pointer(&self, stream: &StreamId, index: i64) -> Option<(i64, String)> {
        let row = self
            .db
            .query_opt(
                "SELECT e.first_seq, f.object_key FROM stair_meta.log_entry e \
                 JOIN stair_meta.log_file f ON f.file_id = e.file_id \
                 WHERE e.stream = $1 AND e.partition = 0 ORDER BY e.first_seq OFFSET $2 LIMIT 1",
                &[&stream.as_str(), &index],
            )
            .await
            .expect("pointer")?;
        Some((row.get(0), row.get(1)))
    }

    async fn files(&self) -> i64 {
        self.db
            .query_one("SELECT count(*) FROM stair_meta.log_file", &[])
            .await
            .expect("files")
            .get(0)
    }

    async fn instance_hex(&self, stream: &StreamId) -> String {
        self.db
            .query_one(
                "SELECT encode(instance, 'hex') FROM stair_meta.log_stream WHERE stream = $1",
                &[&stream.as_str()],
            )
            .await
            .expect("instance")
            .get(0)
    }

    async fn age_entries(&self, stream: &StreamId) {
        self.db
            .execute(
                "UPDATE stair_meta.log_entry SET committed_at = now() - interval '2 minutes' \
                 WHERE stream = $1",
                &[&stream.as_str()],
            )
            .await
            .expect("age");
    }

    async fn objects(&self) -> Vec<String> {
        self.memory
            .list_with(&format!("{PREFIX}/"))
            .recursive(true)
            .await
            .expect("list")
            .into_iter()
            .filter(|entry| entry.metadata().is_file())
            .map(|entry| entry.path().to_owned())
            .collect()
    }
}

/// One frame per record of `frame`, in the layout of program § 2: `count`, then per record
/// `key_len`, key, a tag (0 tombstone, 1 value) and for a value `value_len` and the value.
fn split_frame(frame: &[u8]) -> Vec<Vec<u8>> {
    let u32_at =
        |at: usize| u32::from_be_bytes(frame[at..at + 4].try_into().expect("u32")) as usize;
    let count = u32_at(0);
    let mut at = 4;
    let mut pieces = Vec::new();
    for _ in 0..count {
        let start = at;
        at += 4 + u32_at(at);
        let tagged = frame[at];
        at += 1;
        if tagged == 1 {
            at += 4 + u32_at(at);
        }
        let mut piece = 1_u32.to_be_bytes().to_vec();
        piece.extend_from_slice(&frame[start..at]);
        pieces.push(piece);
    }
    pieces
}

fn record(value: &str) -> LogRecord {
    LogRecord {
        key: Bytes::from_static(b"k"),
        value: Some(Bytes::copy_from_slice(value.as_bytes())),
    }
}

fn record_of(bytes: usize) -> LogRecord {
    LogRecord {
        key: Bytes::new(),
        value: Some(Bytes::from(vec![7; bytes])),
    }
}

fn seq(position: &Position) -> i64 {
    i64::from_be_bytes(position.ordinal().try_into().expect("8-byte ordinal"))
}

/// The lineage part of a position, read from its framing (`Position` has no accessor).
fn lineage(position: &Position) -> Vec<u8> {
    let frame = position.to_bytes();
    let mut at = 1;
    let mut part = Vec::new();
    for _ in 0..3 {
        let len = usize::from(u16::from_be_bytes([frame[at], frame[at + 1]]));
        part = frame[at + 2..at + 2 + len].to_vec();
        at += 2 + len;
    }
    part
}

fn oks(results: Vec<Result<Appended, AppendError>>) -> Vec<Appended> {
    results
        .into_iter()
        .map(|result| result.expect("append ok"))
        .collect()
}

async fn append_ok(log: &PgLog, stream: &StreamId, records: &[LogRecord]) -> Vec<Appended> {
    oks(log.append(stream, records).await)
}

async fn read_n(
    log: &PgLog,
    stream: &StreamId,
    from: ReadFrom,
    count: usize,
) -> Result<Vec<Record>, LogError> {
    let mut records = read_checked(log, stream, Partition::new(0), from).await?;
    let mut taken = Vec::new();
    while taken.len() < count {
        match timeout(READ_WAIT, records.next()).await {
            Ok(Some(item)) => taken.push(item?),
            _ => panic!("read ended after {} of {count} records", taken.len()),
        }
    }
    Ok(taken)
}

struct PgHarness {
    fixture: Fixture,
    log: Arc<PgLog>,
    extra: Mutex<Vec<Arc<PgLog>>>,
}

#[async_trait]
impl Harness for PgHarness {
    type Log = PgLog;

    fn log(&self) -> Arc<PgLog> {
        Arc::clone(&self.log)
    }

    fn provision(&self) -> Arc<dyn LogProvision> {
        Arc::new(PgProvision::new(self.fixture.pg_config()))
    }

    fn unique_name(&self) -> StreamId {
        self.fixture.unique_name()
    }

    async fn break_durable_profile(&self) -> Result<bool, String> {
        Ok(false)
    }

    async fn inject(&self, _fault: Fault) -> Result<bool, String> {
        Ok(false)
    }

    async fn new_session(&self) -> Result<bool, String> {
        let second = self.fixture.log().await;
        self.extra
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(second);
        Ok(true)
    }

    async fn recreate(&self, stream: &StreamId) -> Result<bool, String> {
        self.fixture.remint(stream).await;
        Ok(true)
    }

    async fn truncate_and_refill(
        &self,
        stream: &StreamId,
        _partition: Partition,
        at: &Position,
    ) -> Result<bool, String> {
        self.fixture
            .truncate_and_refill(&self.log, stream, at)
            .await;
        Ok(true)
    }

    async fn inject_gap(&self, stream: &StreamId, _partition: Partition) -> Result<bool, String> {
        Ok(self.fixture.inject_gap(stream).await)
    }

    async fn delete_object(
        &self,
        stream: &StreamId,
        _partition: Partition,
    ) -> Result<bool, String> {
        let Some((_, key)) = self.fixture.pointer(stream, 0).await else {
            return Ok(false);
        };
        self.fixture
            .memory
            .delete(&key)
            .await
            .map_err(|error| error.to_string())?;
        Ok(true)
    }
}

fn assert_report(report: &Report, problems: &mut Vec<String>) {
    for (id, outcome) in &report.rows {
        println!("{id}: {outcome:?}");
        let fine = match outcome {
            Outcome::Pass => true,
            Outcome::NotMet(_) => ALLOWED_NOT_MET.contains(id) && !REQUIRED_PASS.contains(id),
            Outcome::Fail(_) => false,
        };
        if !fine {
            problems.push(format!("{id}: {outcome:?}"));
        }
    }
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_conformance() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let harness = PgHarness {
        fixture,
        log,
        extra: Mutex::default(),
    };
    let mut problems = Vec::new();
    assert_report(&run_stage1(&harness).await, &mut problems);
    assert_report(&run_trim(&harness).await, &mut problems);
    assert_report(&run_chained(&harness).await, &mut problems);
    harness.fixture.teardown().await;
    let fixture = Fixture::create().await;
    let log = fixture.log_with(0, 1 << 20, PgLogFaults::default()).await;
    let pointers = PgHarness {
        fixture,
        log,
        extra: Mutex::default(),
    };
    assert_report(&run_lost_object(&pointers).await, &mut problems);
    pointers.fixture.teardown().await;
    assert!(
        problems.is_empty(),
        "rows outside the allow-list: {problems:#?}"
    );
}

/// Every item of a read from `Start` until its stream ends.
async fn drain(log: &PgLog, stream: &StreamId) -> Vec<Result<Record, LogError>> {
    let mut records = log
        .read(stream, Partition::new(0), ReadFrom::Start)
        .await
        .expect("read");
    let mut items = Vec::new();
    while let Some(item) = timeout(READ_WAIT, records.next())
        .await
        .expect("the stream must end")
    {
        items.push(item);
    }
    items
}

/// Three calls of two records each, one object per call. Returns the stream and the position of
/// the third call's first record.
async fn three_pointers(fixture: &Fixture, log: &PgLog) -> (StreamId, Position) {
    let stream = fixture.fresh_stream().await;
    let mut third = None;
    for call in 0..3 {
        let records = [record(&format!("{call}a")), record(&format!("{call}b"))];
        third = Some(append_ok(log, &stream, &records).await.remove(0).position);
    }
    (stream, third.expect("third call"))
}

fn lost(first_seq: i64, key: &str) -> LogError {
    LogError::ObjectLost {
        first_seq: u64::try_from(first_seq).expect("sequence"),
        key: key.to_owned(),
    }
}

/// V6: the records before the lost entry arrive, then `ObjectLost`, then nothing; again the same.
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_lost_object() {
    let fixture = Fixture::create().await;
    let log = fixture.log_with(0, 1 << 20, PgLogFaults::default()).await;
    let (stream, _) = three_pointers(&fixture, &log).await;
    let baseline = read_n(&log, &stream, ReadFrom::Start, 6)
        .await
        .expect("read");
    assert_eq!(baseline.len(), 6);

    let (first_seq, key) = fixture.pointer(&stream, 1).await.expect("second pointer");
    fixture.memory.delete(&key).await.expect("delete");
    for _ in 0..2 {
        let items = drain(&log, &stream).await;
        assert_eq!(items.len(), 3, "{items:?}");
        assert_eq!(seq(&items[0].as_ref().expect("first").position), 0);
        assert_eq!(seq(&items[1].as_ref().expect("second").position), 1);
        assert_eq!(items[2].as_ref().err(), Some(&lost(first_seq, &key)));
    }
    fixture.teardown().await;
}

/// V7: a short object is lost; a corrupt one of the same length is transient.
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_lost_short() {
    let fixture = Fixture::create().await;
    let log = fixture.log_with(0, 1 << 20, PgLogFaults::default()).await;

    let (short, _) = three_pointers(&fixture, &log).await;
    let (first_seq, key) = fixture.pointer(&short, 1).await.expect("pointer");
    fixture
        .memory
        .write(&key, vec![0_u8])
        .await
        .expect("shorten");
    let items = drain(&log, &short).await;
    assert_eq!(
        items.last().expect("last").as_ref().err(),
        Some(&lost(first_seq, &key))
    );

    let (corrupt, _) = three_pointers(&fixture, &log).await;
    let (_, key) = fixture.pointer(&corrupt, 1).await.expect("pointer");
    let len = fixture.memory.read(&key).await.expect("read").len();
    fixture
        .memory
        .write(&key, vec![0xFF_u8; len])
        .await
        .expect("garble");
    let items = drain(&log, &corrupt).await;
    assert!(
        matches!(items.last(), Some(Err(LogError::Unavailable(_)))),
        "{items:?}"
    );
    fixture.teardown().await;
}

/// V8: an entry trimmed after its object went is gone, not lost.
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_lost_trimmed() {
    let fixture = Fixture::create().await;
    let log = fixture.log_with(0, 1 << 20, PgLogFaults::default()).await;
    let (stream, floor) = three_pointers(&fixture, &log).await;
    let (first_seq, key) = fixture.pointer(&stream, 1).await.expect("pointer");
    fixture.memory.delete(&key).await.expect("delete");
    let before = drain(&log, &stream).await;
    assert_eq!(
        before.last().expect("last").as_ref().err(),
        Some(&lost(first_seq, &key))
    );

    let start = log
        .trim_before(&stream, Partition::new(0), &floor)
        .await
        .expect("trim");
    assert_eq!(seq(&start), 4);
    let kept = read_n(&log, &stream, ReadFrom::Start, 2)
        .await
        .expect("read");
    assert_eq!(
        kept.iter().map(|r| seq(&r.position)).collect::<Vec<_>>(),
        [4, 5]
    );
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_lost_reply() {
    let fixture = Fixture::create().await;
    let faults = PgLogFaults::default();
    let log = fixture.log_with(4096, 1 << 20, faults.clone()).await;
    let stream = fixture.fresh_stream().await;

    let baseline = append_ok(&log, &stream, &[record("baseline")]).await;
    faults.drop_commit_reply.store(true, Relaxed);
    let lost = append_ok(&log, &stream, &[record("lost-reply")]).await;
    faults.drop_commit_reply.store(false, Relaxed);

    assert_eq!(fixture.first_seqs(&stream).await, [0, 1]);
    assert_eq!(seq(&baseline[0].position), 0);
    assert_eq!(seq(&lost[0].position), 1);
    let stored = fixture
        .db
        .query_one(
            "SELECT entry_id FROM stair_meta.log_entry WHERE stream = $1 AND first_seq = 1",
            &[&stream.as_str()],
        )
        .await
        .expect("entry")
        .get::<_, Vec<u8>>(0);
    assert_eq!(lineage(&lost[0].next), stored);
    let read = read_n(&log, &stream, ReadFrom::Start, 2)
        .await
        .expect("read");
    assert_eq!(read[1].value.as_deref(), Some(&b"lost-reply"[..]));
    assert!(
        timeout(
            PENDING_WAIT,
            read_checked(
                &*log,
                &stream,
                Partition::new(0),
                ReadFrom::At(lost[0].next.clone())
            )
            .await
            .expect("tail")
            .next()
        )
        .await
        .is_err(),
        "the record must appear exactly once"
    );
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_route() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let stream = fixture.fresh_stream().await;
    append_ok(&log, &stream, &[record_of(4096 - 1 - FRAME_OVERHEAD)]).await;
    append_ok(&log, &stream, &[record_of(4096 - FRAME_OVERHEAD)]).await;
    assert_eq!(
        fixture.placement(&stream).await,
        [(true, false), (false, true)]
    );
    let keys = fixture.objects().await;
    assert_eq!(keys.len(), 1);
    assert!(keys[0].starts_with(&format!(
        "{PREFIX}/{}/",
        fixture.instance_hex(&stream).await
    )));

    let pointers_only = fixture.log_with(0, 1 << 20, PgLogFaults::default()).await;
    let other = fixture.fresh_stream().await;
    append_ok(
        &pointers_only,
        &other,
        &[record_of(10 - FRAME_OVERHEAD.min(9))],
    )
    .await;
    assert_eq!(fixture.placement(&other).await, [(false, true)]);

    let group = fixture.fresh_stream().await;
    let calls = (0..20).map(|i| {
        let log = Arc::clone(&log);
        let group = group.clone();
        async move { oks(log.append(&group, &[record(&format!("small-{i}"))]).await) }
    });
    futures::future::join_all(calls).await;
    assert_eq!(fixture.placement(&group).await, vec![(true, false); 20]);
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_cap() {
    const CAP: i64 = 16384;
    let fixture = Fixture::create().await;
    let log = fixture
        .log_with(4096, CAP as u64, PgLogFaults::default())
        .await;
    let stream = fixture.fresh_stream().await;
    let watcher = {
        let (db, name) = (
            client_for(&fixture.url, Some(&fixture.database)).await,
            stream.as_str().to_owned(),
        );
        tokio::spawn(async move {
            let mut worst = 0_i64;
            loop {
                let row = db
                    .query_one(
                        "SELECT inline_bytes FROM stair_meta.log_counter WHERE stream = $1",
                        &[&name],
                    )
                    .await
                    .expect("inline_bytes");
                worst = worst.max(row.get(0));
                tokio::time::sleep(Duration::from_millis(2)).await;
                if worst > CAP {
                    return worst;
                }
            }
        })
    };
    let calls = (0..10).map(|_| {
        let log = Arc::clone(&log);
        let stream = stream.clone();
        async move {
            oks(log
                .append(&stream, &[record_of(3000 - FRAME_OVERHEAD)])
                .await)
        }
    });
    futures::future::join_all(calls).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!watcher.is_finished(), "inline_bytes passed the cap");
    watcher.abort();
    let placement = fixture.placement(&stream).await;
    assert_eq!(placement.len(), 10);
    assert!(placement.iter().any(|(inline, _)| *inline));
    assert!(
        placement.iter().any(|(_, pointed)| *pointed),
        "calls past the cap are pointers"
    );
    assert!(fixture.counter(&stream).await.2 <= CAP);
    assert_eq!(
        read_n(&log, &stream, ReadFrom::Start, 10)
            .await
            .expect("read")
            .len(),
        10
    );
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_put_fault() {
    let fixture = Fixture::create().await;
    let faults = PgLogFaults::default();
    let log = fixture.log_with(4096, 1 << 20, faults.clone()).await;
    let stream = fixture.fresh_stream().await;
    let big: Vec<LogRecord> = (0..10).map(|_| record_of(512 * 1024)).collect();

    faults.fail_put_after_store.store(true, Relaxed);
    let failed = log.append(&stream, &big).await;
    faults.fail_put_after_store.store(false, Relaxed);
    assert!(
        failed
            .iter()
            .all(|r| matches!(r, Err(AppendError::Unavailable)))
    );
    assert!(fixture.first_seqs(&stream).await.is_empty());
    let orphan = fixture.objects().await;
    assert_eq!(orphan.len(), 1);
    assert!(orphan[0].starts_with(&format!(
        "{PREFIX}/{}/",
        fixture.instance_hex(&stream).await
    )));

    append_ok(&log, &stream, &big).await;
    let start = log.start_positions(&stream).await.expect("start")[0]
        .1
        .clone();
    log.trim_before(&stream, Partition::new(0), &start)
        .await
        .expect("trim runs the sweep");
    let kept = fixture.objects().await;
    assert_eq!(
        kept.len(),
        2,
        "a young orphan and a referenced object both stay"
    );
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_concurrency() {
    const TASKS: usize = 4;
    const CALLS: usize = 200;
    let fixture = Fixture::create().await;
    let logs = [
        fixture.log_with(4096, 4096, PgLogFaults::default()).await,
        fixture.log_with(4096, 4096, PgLogFaults::default()).await,
    ];
    let stream = fixture.fresh_stream().await;
    let mut tasks = Vec::new();
    for (index, log) in logs
        .iter()
        .enumerate()
        .flat_map(|(i, log)| (0..TASKS).map(move |t| (i * TASKS + t, log)))
    {
        let (log, stream) = (Arc::clone(log), stream.clone());
        tasks.push(tokio::spawn(async move {
            let mut acked = 0;
            for call in 0..CALLS {
                let result = log
                    .append(&stream, &[record(&format!("t{index}-{call}"))])
                    .await;
                acked += usize::from(result.iter().all(Result::is_ok));
            }
            acked
        }));
    }
    let mut total = 0;
    for task in tasks {
        total += task.await.expect("task");
    }
    let records = read_n(&logs[0], &stream, ReadFrom::Start, total)
        .await
        .expect("read");
    for (expected, record) in records.iter().enumerate() {
        assert_eq!(seq(&record.position), expected as i64, "no gap, no repeat");
    }
    let mut last = std::collections::BTreeMap::new();
    for record in &records {
        let text = String::from_utf8(record.value.clone().expect("value").to_vec()).expect("utf8");
        let (task, call) = text.split_once('-').expect("label");
        let call: usize = call.parse().expect("call");
        let before = last.insert(task.to_owned(), call);
        assert!(
            before.is_none_or(|b| b < call),
            "a task's calls stay in order"
        );
    }
    assert_eq!(fixture.counter(&stream).await.1, total as i64);
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_refill() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let stream = fixture.fresh_stream().await;
    let stored = append_ok(&log, &stream, &[record("a")]).await;
    let more = append_ok(&log, &stream, &[record("b"), record("c")]).await;
    let old = more[1].next.clone();

    let mut reader = read_checked(
        &*log,
        &stream,
        Partition::new(0),
        ReadFrom::At(stored[0].next.clone()),
    )
    .await
    .expect("reader");
    assert!(reader.next().await.expect("baseline").is_ok());
    assert!(reader.next().await.expect("baseline").is_ok());
    let mut waiting = read_checked(&*log, &stream, Partition::new(0), ReadFrom::At(old.clone()))
        .await
        .expect("baseline read at the end");

    fixture
        .truncate_and_refill(&log, &stream, &stored[0].next)
        .await;
    assert_eq!(
        read_checked(&*log, &stream, Partition::new(0), ReadFrom::At(old))
            .await
            .err(),
        Some(LogError::Truncated)
    );
    let item = timeout(READ_WAIT, waiting.next())
        .await
        .expect("wake")
        .expect("item");
    assert_eq!(item.err(), Some(LogError::Truncated));
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_drain() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let stream = fixture.fresh_stream().await;
    let mut calls = Vec::new();
    for i in 0..4 {
        calls.push(
            append_ok(
                &log,
                &stream,
                &[record(&format!("old-{i}")), record(&format!("older-{i}"))],
            )
            .await,
        );
    }
    fixture.age_entries(&stream).await;
    append_ok(&log, &stream, &[record("young")]).await;
    let before = read_n(&log, &stream, ReadFrom::Start, 9)
        .await
        .expect("before");
    let ids = |rows: Vec<tokio_postgres::Row>| -> Vec<(i64, i64, Vec<u8>)> {
        rows.iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect()
    };
    let identity = "SELECT first_seq, last_seq, entry_id FROM stair_meta.log_entry WHERE stream = $1 ORDER BY first_seq";
    let identity_before = ids(fixture
        .db
        .query(identity, &[&stream.as_str()])
        .await
        .expect("ids"));
    let inline_before = fixture.counter(&stream).await.2;

    let start = log.start_positions(&stream).await.expect("start")[0]
        .1
        .clone();
    log.trim_before(&stream, Partition::new(0), &start)
        .await
        .expect("trim");

    let after = read_n(&log, &stream, ReadFrom::Start, 9)
        .await
        .expect("after");
    assert_eq!(
        before
            .iter()
            .map(|r| (
                seq(&r.position),
                seq(&r.next),
                r.key.clone(),
                r.value.clone()
            ))
            .collect::<Vec<_>>(),
        after
            .iter()
            .map(|r| (
                seq(&r.position),
                seq(&r.next),
                r.key.clone(),
                r.value.clone()
            ))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        before
            .iter()
            .map(|r| lineage(&r.position))
            .collect::<Vec<_>>(),
        after
            .iter()
            .map(|r| lineage(&r.position))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        identity_before,
        ids(fixture
            .db
            .query(identity, &[&stream.as_str()])
            .await
            .expect("ids"))
    );
    let placement = fixture.placement(&stream).await;
    assert_eq!(
        placement,
        [
            (false, true),
            (false, true),
            (false, true),
            (false, true),
            (true, false)
        ]
    );
    let (_, _, inline_after) = fixture.counter(&stream).await;
    assert!(inline_after < inline_before);
    assert_eq!(fixture.files().await, 1);
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_trim() {
    let fixture = Fixture::create().await;
    let log = fixture.log_with(0, 1 << 20, PgLogFaults::default()).await;
    let stream = fixture.fresh_stream().await;
    let first = append_ok(&log, &stream, &[record("0"), record("1")]).await;
    let second = append_ok(&log, &stream, &[record("2"), record("3")]).await;
    let third = append_ok(&log, &stream, &[record("4"), record("5")]).await;
    assert_eq!(fixture.objects().await.len(), 3);

    let inside = &second[1].position;
    let start = log
        .trim_before(&stream, Partition::new(0), inside)
        .await
        .expect("trim");
    assert_eq!(seq(&start), 3);
    assert_eq!(
        fixture.first_seqs(&stream).await,
        [2, 4],
        "the straddling entry stays"
    );
    assert_eq!(
        fixture.objects().await.len(),
        2,
        "the first entry's object went with it"
    );
    let kept = read_n(&log, &stream, ReadFrom::Start, 3)
        .await
        .expect("read");
    assert_eq!(
        kept.iter().map(|r| seq(&r.position)).collect::<Vec<_>>(),
        [3, 4, 5]
    );
    let reported = log.start_positions(&stream).await.expect("start");
    assert_eq!(seq(&reported[0].1), 3);

    let lower = log
        .trim_before(&stream, Partition::new(0), &first[0].position)
        .await
        .expect("lower");
    assert_eq!(seq(&lower), 3, "a lower floor leaves the start");

    let above = third[1].next.clone();
    let end = log
        .trim_before(&stream, Partition::new(0), &above)
        .await
        .expect("full trim");
    assert_eq!(seq(&end), 6);
    assert!(fixture.objects().await.is_empty());
    assert_eq!(fixture.files().await, 0);

    let beyond = Position::new(
        Bytes::copy_from_slice(third[1].next.instance()),
        Bytes::copy_from_slice(&7_u64.to_be_bytes()),
        Bytes::new(),
    )
    .expect("position");
    assert_eq!(
        log.trim_before(&stream, Partition::new(0), &beyond)
            .await
            .err(),
        Some(LogError::PositionAhead)
    );
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_tombstone() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let stream = fixture.fresh_stream().await;
    let stored = append_ok(&log, &stream, &[record("a")]).await;

    let table_id = [9_u8; 16];
    fixture
        .db
        .execute(
            "INSERT INTO stair_meta.table_binding (table_id, relation, definition_version, stream) \
             VALUES ($1, 'public.t', 1, $2)",
            &[&table_id.as_slice(), &stream.as_str()],
        )
        .await
        .expect("binding");
    let mut session = fixture.pg_config().connect().await.expect("session");
    session.begin().await.expect("begin");
    for statement in render_binding_retire(table_id) {
        session.execute_statement(&statement).await.expect("retire");
    }
    session.commit().await.expect("commit");

    let late = log
        .append(&stream, &[record("late"), record("later")])
        .await;
    assert!(
        late.iter()
            .all(|r| matches!(r, Err(AppendError::Unavailable)))
    );
    assert_eq!(fixture.first_seqs(&stream).await, [0]);
    let p0 = Partition::new(0);
    assert_eq!(
        log.read(&stream, p0, ReadFrom::Start).await.err(),
        Some(LogError::UnknownStream)
    );
    assert_eq!(
        log.start_positions(&stream).await.err(),
        Some(LogError::UnknownStream)
    );
    assert_eq!(
        log.end_positions(&stream).await.err(),
        Some(LogError::UnknownStream)
    );
    assert_eq!(
        log.trim_before(&stream, p0, &stored[0].position)
            .await
            .err(),
        Some(LogError::UnknownStream)
    );

    let other = fixture.fresh_stream().await;
    let old = append_ok(&log, &other, &[record("b")]).await;
    fixture.remint(&other).await;
    assert_eq!(
        log.read(&other, p0, ReadFrom::At(old[0].next.clone()))
            .await
            .err(),
        Some(LogError::ForeignPosition)
    );
    assert_eq!(
        log.trim_before(&other, p0, &old[0].next).await.err(),
        Some(LogError::ForeignPosition)
    );
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_partition() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let stream = fixture.fresh_stream().await;
    append_ok(&log, &stream, &[record("a")]).await;
    assert_eq!(
        log.read(&stream, Partition::new(1), ReadFrom::Start)
            .await
            .err(),
        Some(LogError::UnknownPartition)
    );
    let ends = log.end_positions(&stream).await.expect("ends");
    let starts = log.start_positions(&stream).await.expect("starts");
    assert_eq!(ends.iter().map(|(p, _)| p.index()).collect::<Vec<_>>(), [0]);
    assert_eq!(
        starts.iter().map(|(p, _)| p.index()).collect::<Vec<_>>(),
        [0]
    );
    let second = log.append(&stream, &[record("b")]).await;
    assert!(second[0].is_ok());
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_wake() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let stream = fixture.fresh_stream().await;
    let mut pending = read_checked(&*log, &stream, Partition::new(0), ReadFrom::Start)
        .await
        .expect("reader");
    assert!(
        timeout(PENDING_WAIT, pending.next()).await.is_err(),
        "pending at the end"
    );
    append_ok(&log, &stream, &[record("one")]).await;
    let first = timeout(WAKE_WAIT, pending.next())
        .await
        .expect("woken")
        .expect("item");
    assert!(first.is_ok());

    assert!(
        timeout(PENDING_WAIT, pending.next()).await.is_err(),
        "pending again after the first record"
    );
    append_ok(&log, &stream, &[record("two")]).await;
    let second = timeout(WAKE_WAIT, pending.next())
        .await
        .expect("polled")
        .expect("item");
    assert!(second.is_ok());
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_ends() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let stream = fixture.fresh_stream().await;
    let writer = {
        let (log, stream) = (Arc::clone(&log), stream.clone());
        tokio::spawn(async move {
            for i in 0..150 {
                log.append(&stream, &[record(&format!("w-{i}"))]).await;
            }
        })
    };
    for _ in 0..40 {
        let (_, end) = log.end_positions(&stream).await.expect("ends").remove(0);
        let next = seq(&end);
        if next == 0 {
            assert!(lineage(&end).is_empty());
        } else {
            let id: Vec<u8> = fixture
                .db
                .query_one(
                    "SELECT entry_id FROM stair_meta.log_entry WHERE stream = $1 AND last_seq = $2",
                    &[&stream.as_str(), &(next - 1)],
                )
                .await
                .expect("the entry holding next - 1")
                .get(0);
            assert_eq!(lineage(&end), id);
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    writer.await.expect("writer");
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_maintenance_fault() {
    let fixture = Fixture::create().await;
    let faults = PgLogFaults::default();
    let log = fixture.log_with(4096, 1 << 20, faults.clone()).await;
    let stream = fixture.fresh_stream().await;
    let stored = append_ok(&log, &stream, &[record("a")]).await;
    append_ok(&log, &stream, &[record("b")]).await;
    append_ok(&log, &stream, &[record("c")]).await;
    fixture.age_entries(&stream).await;

    faults.fail_put_after_store.store(true, Relaxed);
    let start = log
        .trim_before(&stream, Partition::new(0), &stored[0].next)
        .await
        .expect("a failed drain never fails the trim");
    faults.fail_put_after_store.store(false, Relaxed);

    assert_eq!(seq(&start), 1);
    assert_eq!(fixture.counter(&stream).await.0, 1);
    assert_eq!(
        fixture.placement(&stream).await,
        [(true, false), (true, false)]
    );
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn library_provision_ensure_describe_and_tombstone() {
    let fixture = Fixture::create().await;
    let provision = PgProvision::new(fixture.pg_config());
    let stream = fixture.unique_name();
    let first = provision.ensure(&stream, &LIVE_SPEC).await.expect("first");
    let second = provision.ensure(&stream, &LIVE_SPEC).await.expect("second");
    assert_eq!(first, second);
    assert_eq!(first.partitions, [Partition::new(0)]);
    assert_eq!(
        provision
            .describe(&StreamId::new("absent_name"))
            .await
            .expect("absent"),
        None
    );
    fixture
        .db
        .execute(
            "UPDATE stair_meta.log_stream SET dropped_at = now() WHERE stream = $1",
            &[&stream.as_str()],
        )
        .await
        .expect("tombstone");
    let dropped = provision
        .ensure(&stream, &LIVE_SPEC)
        .await
        .expect_err("dropped");
    assert!(
        matches!(dropped, ProvisionError::Refused(ref msg) if msg.contains("log stream dropped")),
        "{dropped:?}"
    );
    assert_eq!(
        provision.describe(&stream).await.expect("describe dropped"),
        None
    );
    fixture.teardown().await;
}

/// A TCP proxy on a loopback port that delays every chunk by `one_way` in both directions, so a
/// round trip through it costs about `2 × one_way`. Returns the port and a count of the chunks
/// clients sent (one per statement while a client is otherwise idle).
async fn delay_proxy(target: (String, u16), one_way: Duration) -> (u16, Arc<AtomicU64>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    async fn pipe(
        mut from: tokio::net::tcp::OwnedReadHalf,
        mut to: tokio::net::tcp::OwnedWriteHalf,
        one_way: Duration,
        chunks: Option<Arc<AtomicU64>>,
    ) {
        let (queue, mut due) =
            tokio::sync::mpsc::unbounded_channel::<(tokio::time::Instant, Vec<u8>)>();
        let writer = tokio::spawn(async move {
            while let Some((at, chunk)) = due.recv().await {
                tokio::time::sleep_until(at).await;
                if to.write_all(&chunk).await.is_err() {
                    return;
                }
            }
        });
        let mut buffer = vec![0; 64 * 1024];
        while let Ok(read) = from.read(&mut buffer).await {
            if read == 0 {
                break;
            }
            if let Some(chunks) = &chunks {
                chunks.fetch_add(1, Relaxed);
            }
            let at = tokio::time::Instant::now() + one_way;
            if queue.send((at, buffer[..read].to_vec())).is_err() {
                break;
            }
        }
        drop(queue);
        let _ = writer.await;
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let port = listener.local_addr().expect("proxy addr").port();
    let sent = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&sent);
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let Ok(server) = TcpStream::connect((target.0.as_str(), target.1)).await else {
                continue;
            };
            let _ = (client.set_nodelay(true), server.set_nodelay(true));
            let (client_read, client_write) = client.into_split();
            let (server_read, server_write) = server.into_split();
            tokio::spawn(pipe(
                client_read,
                server_write,
                one_way,
                Some(Arc::clone(&counted)),
            ));
            tokio::spawn(pipe(server_read, client_write, one_way, None));
        }
    });
    (port, sent)
}

/// A `PgLog` whose connections go through `port`.
async fn log_through(fixture: &Fixture, port: u16) -> Arc<PgLog> {
    let mut config = fixture.log_config(4096, 1024 * 1024);
    config.database.port = port;
    Arc::new(
        PgLog::connect_with(config, fixture.memory.clone(), PgLogFaults::default())
            .await
            .expect("connect PgLog through the proxy"),
    )
}

/// The fastest of five `SELECT 1` round trips through `port`.
async fn round_trip_through(fixture: &Fixture, port: u16) -> Duration {
    let direct = fixture.pg_config();
    let url: tokio_postgres::Config = fixture.url.parse().expect("url");
    let mut through_proxy = tokio_postgres::Config::new();
    through_proxy
        .host(&direct.host)
        .port(port)
        .user(url.get_user().expect("user"))
        .dbname(&fixture.database);
    if let Some(password) = url.get_password() {
        through_proxy.password(password);
    }
    let (probe, connection) = through_proxy
        .connect(tokio_postgres::NoTls)
        .await
        .expect("connect probe");
    tokio::spawn(connection);
    let mut round_trip = Duration::MAX;
    for _ in 0..5 {
        let started = std::time::Instant::now();
        probe.simple_query("SELECT 1").await.expect("select 1");
        round_trip = round_trip.min(started.elapsed());
    }
    round_trip
}

/// WV4: a one-record append costs at most 5 round trips (AW-1: about 4; 11 before).
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_round_trips() {
    let fixture = Fixture::create().await;
    let stream = fixture.fresh_stream().await;
    let direct = fixture.pg_config();
    let (port, _) = delay_proxy(
        (direct.host.clone(), direct.port),
        Duration::from_millis(20),
    )
    .await;
    let log = log_through(&fixture, port).await;
    let round_trip = round_trip_through(&fixture, port).await;
    append_ok(&log, &stream, &[record("warm")]).await;
    let mut one_append = Duration::MAX;
    for n in 0..3 {
        let started = std::time::Instant::now();
        append_ok(&log, &stream, &[record(&format!("r{n}"))]).await;
        one_append = one_append.min(started.elapsed());
    }

    println!(
        "round trip {round_trip:?}, one-record append {one_append:?}, ratio {:.1}",
        one_append.as_secs_f64() / round_trip.as_secs_f64()
    );
    assert!(
        one_append <= round_trip * 5,
        "append {one_append:?} is more than 5 round trips of {round_trip:?}"
    );
    drop(log);
    fixture.teardown().await;
}

/// WV6: a group whose second stream is dropped between enqueue and lock still lands the first
/// stream's entry, and moves no counter without its entry.
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_group_drop() {
    let fixture = Fixture::create().await;
    let faults = PgLogFaults::default();
    let log = fixture.log_with(4096, 1024 * 1024, faults.clone()).await;
    let (kept, dropped) = (fixture.fresh_stream().await, fixture.fresh_stream().await);
    faults.delay_after_begin_ms.store(600, Relaxed);

    // The first call holds the appender, so the next two queue up and commit as one group.
    let busy = tokio::spawn({
        let (log, kept) = (Arc::clone(&log), kept.clone());
        async move { log.append(&kept, &[record("first")]).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let grouped = tokio::spawn({
        let (log, kept, dropped) = (Arc::clone(&log), kept.clone(), dropped.clone());
        async move {
            let (kept_records, dropped_records) = ([record("kept")], [record("dropped")]);
            tokio::join!(
                log.append(&kept, &kept_records),
                log.append(&dropped, &dropped_records)
            )
        }
    });
    // The group's BEGIN starts after about 600 ms; drop the stream while it waits after BEGIN.
    tokio::time::sleep(Duration::from_millis(900)).await;
    fixture
        .db
        .execute(
            "UPDATE stair_meta.log_stream SET dropped_at = now() WHERE stream = $1",
            &[&dropped.as_str()],
        )
        .await
        .expect("drop");
    assert!(busy.await.expect("busy").iter().all(Result::is_ok));
    let (kept_result, dropped_result) = grouped.await.expect("group");

    assert!(kept_result.iter().all(Result::is_ok), "{kept_result:?}");
    assert!(
        dropped_result.iter().all(Result::is_err),
        "{dropped_result:?}"
    );
    assert_eq!(fixture.first_seqs(&kept).await, [0, 1], "both entries");
    assert_eq!(fixture.counter(&kept).await.1, 2);
    assert!(fixture.first_seqs(&dropped).await.is_empty(), "no entry");
    assert_eq!(fixture.counter(&dropped).await.1, 0, "counter unmoved");
    drop(log);
    fixture.teardown().await;
}

/// WV7: a group whose entry insert fails is answered `Unavailable` and leaves no row; the
/// transaction is rolled back, never committed.
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_failed_insert() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let stream = fixture.fresh_stream().await;
    append_ok(&log, &stream, &[record("zero")]).await;
    // Pull the counter back, so the next entry's first_seq collides with the stored one.
    fixture
        .db
        .execute(
            "UPDATE stair_meta.log_counter SET next_seq = 0 WHERE stream = $1",
            &[&stream.as_str()],
        )
        .await
        .expect("rewind");

    let results = log.append(&stream, &[record("clash")]).await;

    assert!(
        results
            .iter()
            .all(|result| matches!(result, Err(AppendError::Unavailable))),
        "{results:?}"
    );
    assert_eq!(fixture.first_seqs(&stream).await, [0], "no new entry");
    assert_eq!(
        fixture.counter(&stream).await.1,
        0,
        "the counter rolled back"
    );
    fixture.teardown().await;
}

/// With two appenders racing for one counter row, every acknowledged position still carries the
/// id of the entry that holds the record before it (the lock statement's lateral read can be
/// behind the counter after a lock wait).
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_contended_lineage() {
    let fixture = Fixture::create().await;
    let logs = [fixture.log().await, fixture.log().await];
    let stream = fixture.fresh_stream().await;
    let mut tasks = Vec::new();
    for task in 0..8 {
        let (log, stream) = (Arc::clone(&logs[task % 2]), stream.clone());
        tasks.push(tokio::spawn(async move {
            let mut positions = Vec::new();
            for call in 0..50 {
                positions.extend(oks(log
                    .append(&stream, &[record(&format!("t{task}-{call}"))])
                    .await));
            }
            positions
        }));
    }
    let mut checked = 0;
    for task in tasks {
        for appended in task.await.expect("task") {
            let seq = seq(&appended.position);
            if seq == 0 {
                continue;
            }
            let holder: Vec<u8> = fixture
                .db
                .query_one(
                    "SELECT entry_id FROM stair_meta.log_entry \
                     WHERE stream = $1 AND first_seq <= $2 AND last_seq >= $2",
                    &[&stream.as_str(), &(seq - 1)],
                )
                .await
                .expect("holder")
                .get(0);
            assert_eq!(lineage(&appended.position), holder, "lineage of seq {seq}");
            checked += 1;
        }
    }
    assert_eq!(checked, 399);
    fixture.teardown().await;
}

/// WV9: a poll that finds one entry costs at most 2 round trips (AW-2: one statement).
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_poll_round_trips() {
    let fixture = Fixture::create().await;
    let stream = fixture.fresh_stream().await;
    append_ok(&*fixture.log().await, &stream, &[record("one")]).await;
    let direct = fixture.pg_config();
    let (port, _) = delay_proxy(
        (direct.host.clone(), direct.port),
        Duration::from_millis(20),
    )
    .await;
    let log = log_through(&fixture, port).await;
    let round_trip = round_trip_through(&fixture, port).await;
    let mut reader = read_checked(&*log, &stream, Partition::new(0), ReadFrom::Start)
        .await
        .expect("reader");

    let started = std::time::Instant::now();
    let first = timeout(READ_WAIT, reader.next())
        .await
        .expect("record")
        .expect("item");
    let one_poll = started.elapsed();

    assert!(first.is_ok(), "{first:?}");
    println!("round trip {round_trip:?}, one poll {one_poll:?}");
    assert!(
        one_poll <= round_trip * 2,
        "poll {one_poll:?} is more than 2 round trips of {round_trip:?}"
    );
    drop(reader);
    drop(log);
    fixture.teardown().await;
}

/// WV10: a record appended 2 s after the last one is read within 300 ms (busy poll window).
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_busy_poll() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    let stream = fixture.fresh_stream().await;
    let mut reader = read_checked(&*log, &stream, Partition::new(0), ReadFrom::Start)
        .await
        .expect("reader");
    append_ok(&log, &stream, &[record("one")]).await;
    let first = timeout(READ_WAIT, reader.next()).await.expect("first");
    assert!(first.is_some_and(|item| item.is_ok()));
    tokio::time::sleep(Duration::from_secs(2)).await;

    append_ok(&log, &stream, &[record("two")]).await;
    let appended = std::time::Instant::now();
    let second = timeout(READ_WAIT, reader.next()).await.expect("second");
    let waited = appended.elapsed();

    assert!(second.is_some_and(|item| item.is_ok()));
    assert!(
        waited <= Duration::from_millis(300),
        "second record read {waited:?} after its append"
    );
    drop(reader);
    fixture.teardown().await;
}

/// WV11: a reader on an idle stream still polls about once a second (P12.44 D4 load).
#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn pglog_live_idle_poll() {
    let fixture = Fixture::create().await;
    let stream = fixture.fresh_stream().await;
    let direct = fixture.pg_config();
    let (port, sent) = delay_proxy((direct.host.clone(), direct.port), Duration::ZERO).await;
    let log = log_through(&fixture, port).await;
    let mut reader = read_checked(&*log, &stream, Partition::new(0), ReadFrom::Start)
        .await
        .expect("reader");

    let before = sent.load(Relaxed);
    let idle = timeout(Duration::from_secs(15), reader.next()).await;
    let polls = sent.load(Relaxed) - before;

    assert!(idle.is_err(), "the stream is idle");
    println!("{polls} statements in 15 s");
    assert!(polls <= 16, "{polls} polls in 15 s");
    drop(reader);
    drop(log);
    fixture.teardown().await;
}

/// P13.11 ticket 3: the open limit and the lead gate of the log's sessions.
mod p1311 {
    use std::sync::Arc;

    use async_trait::async_trait;
    use stair_bridge::{LeadCheck, PgLog, PgLogFaults, PgSession, SessionLead, WriteError};
    use stair_log::{LogAdmin, LogAppend, Partition};

    use super::{Fixture, record};

    #[derive(Debug)]
    struct Refuses;

    #[async_trait]
    impl LeadCheck for Refuses {
        async fn admit(&self, _session: &mut PgSession) -> Result<(), WriteError> {
            self.leads().await
        }

        async fn leads(&self) -> Result<(), WriteError> {
            Err(WriteError::refused("not_leading"))
        }
    }

    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn a_refusing_check_opens_no_log() {
        let fx = Fixture::create().await;
        let mut config = fx.log_config(4096, 1024 * 1024);
        config.database.lead = Some(SessionLead {
            name: "stair-controller/refused/1".to_owned(),
            check: Arc::new(Refuses),
        });
        let opened = PgLog::connect_with(config, fx.memory.clone(), PgLogFaults::default()).await;
        assert!(opened.is_err());
        fx.teardown().await;
    }

    /// A trigger reads the setting inside each transaction.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn append_trim_and_drain_open_with_the_limit() {
        let fx = Fixture::create().await;
        fx.db
            .batch_execute(
                "CREATE TABLE p1311_seen (source text, setting text); \
                 CREATE FUNCTION p1311_note() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN INSERT INTO public.p1311_seen VALUES (TG_TABLE_NAME, \
                 current_setting('idle_in_transaction_session_timeout')); RETURN NULL; END $$; \
                 CREATE TRIGGER p1311_counter AFTER UPDATE ON stair_meta.log_counter \
                 FOR EACH ROW EXECUTE FUNCTION p1311_note(); \
                 CREATE TRIGGER p1311_file AFTER INSERT ON stair_meta.log_file \
                 FOR EACH ROW EXECUTE FUNCTION p1311_note()",
            )
            .await
            .expect("triggers");
        let log = fx.log().await;
        let stream = fx.fresh_stream().await;
        let seen = || async {
            let rows = fx
                .db
                .query(
                    "SELECT DISTINCT source, setting FROM p1311_seen ORDER BY 1",
                    &[],
                )
                .await
                .expect("seen");
            fx.db
                .batch_execute("DELETE FROM p1311_seen")
                .await
                .expect("clear");
            rows.iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
                .collect::<Vec<_>>()
        };
        let limited = |source: &str| (source.to_owned(), "10s".to_owned());

        let appended = log.append(&stream, &[record("a")]).await;
        let first = appended[0].as_ref().expect("append").position.clone();
        assert_eq!(seen().await, [limited("log_counter")], "append");

        // Nothing is below the first entry, so the trim leaves it to the drain.
        fx.age_entries(&stream).await;
        log.trim_before(&stream, Partition::new(0), &first)
            .await
            .expect("trim");
        assert_eq!(
            seen().await,
            [limited("log_counter"), limited("log_file")],
            "trim and drain"
        );
        fx.teardown().await;
    }
}

// --- P13.13 ticket 5: saved rows (V17, DL-7) ---

const TABLE: [u8; 16] = [7; 16];

/// Saves rows as the trigger does: `count` rows of one cell of `bytes` bytes and a null.
async fn save(fixture: &Fixture, count: usize, bytes: usize) {
    fixture
        .db
        .execute(
            "INSERT INTO stair_meta.saved_row (table_id, cells) \
             SELECT $1, ARRAY[repeat('x', $3), NULL] FROM generate_series(1, $2)",
            &[
                &TABLE.as_slice(),
                &i32::try_from(count).expect("count"),
                &i32::try_from(bytes).expect("bytes"),
            ],
        )
        .await
        .expect("save rows");
}

async fn waiting(fixture: &Fixture) -> i64 {
    fixture
        .db
        .query_one("SELECT count(*) FROM stair_meta.saved_row", &[])
        .await
        .expect("count")
        .get(0)
}

/// Records the stream holds.
async fn stored(log: &PgLog, stream: &StreamId) -> i64 {
    seq(&log.end_positions(stream).await.expect("end")[0].1)
}

fn ids(rows: &[SavedRow]) -> Vec<i64> {
    rows.iter().map(|row| row.id).collect()
}

/// The rows, once the appender has a connection again. The mover asks again each second.
async fn read_again(log: &PgLog) -> Vec<SavedRow> {
    timeout(READ_WAIT, async {
        loop {
            if let Ok(rows) = log.saved_rows(TABLE).await {
                return rows;
            }
            tokio::time::sleep(PENDING_WAIT).await;
        }
    })
    .await
    .expect("reconnected")
}

fn records_for(rows: &[SavedRow]) -> Vec<LogRecord> {
    rows.iter()
        .map(|row| record(&format!("row-{}", row.id)))
        .collect()
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn p1313_saved_rows_come_oldest_first_in_portions_and_a_refused_one_stays() {
    let fixture = Fixture::create().await;
    let log = fixture.log().await;
    assert_eq!(log.saved_rows(TABLE).await, Ok(Vec::new()));

    // The bytes: one row comes whatever its size, the next only while the sum fits.
    save(&fixture, 1, SAVED_PORTION_BYTES + 1).await;
    save(&fixture, 2, SAVED_PORTION_BYTES / 2).await;
    save(&fixture, 1, 1).await;
    let big = log.saved_rows(TABLE).await.expect("big");
    assert_eq!(big.len(), 1);
    assert_eq!(
        big[0].cells,
        [Some("x".repeat(SAVED_PORTION_BYTES + 1)), None]
    );
    log.refuse_saved(big[0].id, "too large")
        .await
        .expect("refuse");
    let halves = log.saved_rows(TABLE).await.expect("halves");
    assert_eq!(halves.len(), 2, "exactly the bytes, and not one more row");
    assert!(halves[0].id < halves[1].id && big[0].id < halves[0].id);
    assert!(log.saved_rows([8; 16]).await.expect("other").is_empty());
    let reason: String = fixture
        .db
        .query_one(
            "SELECT refused FROM stair_meta.saved_row WHERE id = $1",
            &[&big[0].id],
        )
        .await
        .expect("reason")
        .get(0);
    assert_eq!(reason, "too large");

    // The rows.
    fixture
        .db
        .batch_execute("TRUNCATE stair_meta.saved_row")
        .await
        .expect("truncate");
    save(&fixture, SAVED_PORTION_ROWS + 1, 1).await;
    let full = log.saved_rows(TABLE).await.expect("full");
    assert_eq!(full.len(), SAVED_PORTION_ROWS);
    assert!(full.windows(2).all(|pair| pair[0].id < pair[1].id));

    // Before an apply has made the table, there is nothing to move.
    fixture
        .db
        .batch_execute("DROP TABLE stair_meta.saved_row")
        .await
        .expect("drop");
    assert_eq!(log.saved_rows(TABLE).await, Ok(Vec::new()));
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn p1313_two_movers_on_the_same_rows_store_each_once() {
    const ROUNDS: i64 = 20;
    let fixture = Fixture::create().await;
    let (first, second) = (fixture.log().await, fixture.log().await);
    let stream = fixture.fresh_stream().await;
    for round in 0..ROUNDS {
        save(&fixture, 3, 1).await;
        let rows = first.saved_rows(TABLE).await.expect("rows");
        assert_eq!(second.saved_rows(TABLE).await.expect("rows"), rows);
        let (records, taken) = (records_for(&rows), ids(&rows));
        // The second mover is a second process, or the same one in every other round.
        let other = if round % 2 == 0 { &second } else { &first };
        let (mine, theirs) = tokio::join!(
            first.append_saved(&stream, &records, &taken),
            other.append_saved(&stream, &records, &taken),
        );
        let lost = [&mine, &theirs]
            .into_iter()
            .filter(|outcome| **outcome == Err(AppendError::Unavailable))
            .count();
        // In one process both can share a group, which then rolls back whole.
        assert!(
            lost == 1 || (round % 2 == 1 && lost == 2),
            "{mine:?} {theirs:?}"
        );
        if lost == 2 {
            first
                .append_saved(&stream, &records, &taken)
                .await
                .expect("alone");
        }
        assert_eq!(stored(&first, &stream).await, 3 * (round + 1));
        assert_eq!(waiting(&fixture).await, 0);
    }
    // One row of a portion is gone: none of it is stored.
    save(&fixture, 2, 1).await;
    let rows = first.saved_rows(TABLE).await.expect("rows");
    fixture
        .db
        .execute(
            "DELETE FROM stair_meta.saved_row WHERE id = $1",
            &[&rows[0].id],
        )
        .await
        .expect("delete one");
    assert_eq!(
        first
            .append_saved(&stream, &records_for(&rows), &ids(&rows))
            .await,
        Err(AppendError::Unavailable)
    );
    assert_eq!(stored(&first, &stream).await, 3 * ROUNDS);
    assert_eq!(waiting(&fixture).await, 1);
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn p1313_a_cut_before_in_and_after_the_commit_loses_and_doubles_nothing() {
    let fixture = Fixture::create().await;
    let faults = PgLogFaults::default();
    let log = fixture.log_with(4096, 1024 * 1024, faults.clone()).await;
    let stream = fixture.fresh_stream().await;
    save(&fixture, 2, 1).await;
    let rows = log.saved_rows(TABLE).await.expect("rows");
    let (records, taken) = (records_for(&rows), ids(&rows));
    let unchanged = async || {
        assert_eq!(stored(&log, &stream).await, 0);
        assert_eq!(waiting(&fixture).await, 2);
    };

    faults.fail_begin.store(true, Relaxed);
    assert_eq!(
        log.append_saved(&stream, &records, &taken).await,
        Err(AppendError::Unavailable)
    );
    faults.fail_begin.store(false, Relaxed);
    unchanged().await;

    // The appender's connection is gone before the call: the next one opens a new one.
    fixture
        .db
        .execute(
            "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity \
             WHERE datname = current_database() AND application_name = 'stair-pglog-appender'",
            &[],
        )
        .await
        .expect("terminate");
    assert_eq!(read_again(&log).await, rows);

    // At the commit: it is refused, then the server process ends in it.
    for at_commit in [
        "RAISE EXCEPTION 'refused'",
        "PERFORM pg_terminate_backend(pg_backend_pid())",
    ] {
        fixture
            .db
            .batch_execute(&format!(
                "CREATE OR REPLACE FUNCTION stair_meta.cut() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN {at_commit}; RETURN NULL; END $$; \
                 DROP TRIGGER IF EXISTS cut ON stair_meta.saved_row; \
                 CREATE CONSTRAINT TRIGGER cut AFTER DELETE ON stair_meta.saved_row \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION stair_meta.cut()"
            ))
            .await
            .expect("cut trigger");
        assert_eq!(
            log.append_saved(&stream, &records, &taken).await,
            Err(AppendError::Unavailable),
            "{at_commit}"
        );
        unchanged().await;
    }
    fixture
        .db
        .batch_execute("DROP TRIGGER cut ON stair_meta.saved_row")
        .await
        .expect("drop trigger");
    assert_eq!(read_again(&log).await, rows);

    // The commit landed and its reply is lost.
    faults.drop_commit_reply.store(true, Relaxed);
    log.append_saved(&stream, &records, &taken)
        .await
        .expect("looked up");
    faults.drop_commit_reply.store(false, Relaxed);
    assert_eq!(stored(&log, &stream).await, 2);
    assert_eq!(waiting(&fixture).await, 0);
    // The caller reads again, and a repeat stores nothing.
    assert_eq!(log.saved_rows(TABLE).await, Ok(Vec::new()));
    assert_eq!(
        log.append_saved(&stream, &records, &taken).await,
        Err(AppendError::Unavailable)
    );
    assert_eq!(stored(&log, &stream).await, 2);
    fixture.teardown().await;
}

#[tokio::test]
#[ignore = "requires SERVING_POSTGRES_URL"]
async fn p1313_an_s3_payload_is_stored_with_the_delete_and_a_gone_stream_deletes_nothing() {
    let fixture = Fixture::create().await;
    // Every payload goes to the object store.
    let log = fixture
        .log_with(0, 1024 * 1024, PgLogFaults::default())
        .await;
    let stream = fixture.fresh_stream().await;
    save(&fixture, 2, 1).await;
    let rows = log.saved_rows(TABLE).await.expect("rows");
    let (records, taken) = (records_for(&rows), ids(&rows));
    let next = log
        .append_saved(&stream, &records, &taken)
        .await
        .expect("stored");
    assert_eq!(seq(&next), 2);
    assert_eq!(waiting(&fixture).await, 0);
    let pointers: i64 = fixture
        .db
        .query_one(
            "SELECT count(*) FROM stair_meta.log_entry WHERE file_id IS NOT NULL",
            &[],
        )
        .await
        .expect("entries")
        .get(0);
    assert_eq!(pointers, 1);
    let read = read_n(&log, &stream, ReadFrom::Start, 2)
        .await
        .expect("read");
    let values: Vec<_> = read.iter().map(|record| record.value.clone()).collect();
    assert_eq!(
        values,
        records.iter().map(|r| r.value.clone()).collect::<Vec<_>>()
    );

    save(&fixture, 1, 1).await;
    let rows = log.saved_rows(TABLE).await.expect("rows");
    fixture
        .db
        .execute(
            "UPDATE stair_meta.log_stream SET dropped_at = now() WHERE stream = $1",
            &[&stream.as_str()],
        )
        .await
        .expect("tombstone");
    // With the instance cached, and on a log that never saw the stream.
    for log in [&log, &fixture.log().await] {
        assert_eq!(
            log.append_saved(&stream, &records_for(&rows), &ids(&rows))
                .await,
            Err(AppendError::Unavailable)
        );
        assert_eq!(waiting(&fixture).await, 1);
    }
    fixture.teardown().await;
}
