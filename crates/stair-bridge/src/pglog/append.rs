// SPDX-License-Identifier: Apache-2.0
//! Append path (program § 5.1, § 4.2): one appender task per `PgLog`, one connection, no timer.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use stair_log::{AppendError, Appended, LogError, LogRecord, Partition, RefusedReason, StreamId};
use stair_metrics::Timer;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_postgres::Client;
use tokio_postgres::types::Type;

use super::position::position_at;
use super::{APPEND_DEADLINE, APPENDER_NAME, MAX_RECORD_BYTES, Shared, frame, saved};
use crate::metrics::{self, GroupEnd, Storage};
use crate::postgres::{OPEN_LIMIT, PgSession};

/// Where an append's payload lives when its entry row commits.
pub(crate) enum Body {
    Inline(Bytes),
    /// The whole object holds the frame; `len` is its size.
    Pointer {
        key: String,
        len: i64,
    },
}

/// What the appender's one connection does.
pub(crate) enum Work {
    Append(Request),
    Saved(saved::Call),
}

/// One `append` call, queued for the appender.
pub(crate) struct Request {
    stream: String,
    append_id: [u8; 16],
    entry_id: [u8; 16],
    count: i64,
    body: Body,
    /// The saved rows that these records come from, deleted in the group's transaction.
    saved: Vec<i64>,
    deadline: Instant,
    reply: oneshot::Sender<Result<Stored, AppendError>>,
}

/// Where a committed call landed.
pub(crate) struct Stored {
    instance: Bytes,
    first_seq: i64,
    entry_id: [u8; 16],
    /// Entry holding the record before the first one; empty when none is kept.
    previous: Bytes,
}

/// How far an attempt got before the outcome was known (§ 5.1 step 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Attempt {
    FailedBeforeCommit,
    Committed,
    CommitRejected,
    CommitLost(Lookup),
}

/// What the lost-reply lookup found for the group's append ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lookup {
    AllFound,
    NoneFound,
    SomeFound,
    TimedOut,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Stored,
    Unavailable,
    Unknown,
}

/// The outcome map of § 5.1 step 6. Pure.
pub(super) fn classify(attempt: Attempt) -> Verdict {
    match attempt {
        Attempt::Committed | Attempt::CommitLost(Lookup::AllFound) => Verdict::Stored,
        Attempt::FailedBeforeCommit
        | Attempt::CommitRejected
        | Attempt::CommitLost(Lookup::NoneFound) => Verdict::Unavailable,
        Attempt::CommitLost(Lookup::SomeFound | Lookup::TimedOut) => Verdict::Unknown,
    }
}

/// What a caller sees for a group that is not stored.
fn refusal(verdict: Verdict) -> AppendError {
    match verdict {
        Verdict::Unknown => AppendError::OutcomeUnknown,
        Verdict::Stored | Verdict::Unavailable => AppendError::Unavailable,
    }
}

fn all<T: Clone>(count: usize, outcome: Result<Appended, T>) -> Vec<Result<Appended, T>> {
    vec![outcome; count]
}

/// `append`, counted and timed (P13.9 ticket 5). `saved`: the rows to delete with the records.
pub(super) async fn append(
    shared: &Arc<Shared>,
    stream: &StreamId,
    records: &[LogRecord],
    saved: &[i64],
) -> Vec<Result<Appended, AppendError>> {
    let timer = Timer::start();
    let results = append_untimed(shared, stream, records, saved).await;
    if !results.is_empty() {
        metrics::appended(timer, records.len(), &results);
    }
    results
}

/// `append` steps 1 to 4: refuse, frame, route, queue, await the reply.
async fn append_untimed(
    shared: &Arc<Shared>,
    stream: &StreamId,
    records: &[LogRecord],
    saved: &[i64],
) -> Vec<Result<Appended, AppendError>> {
    let count = records.len();
    if count == 0 {
        return Vec::new();
    }
    let too_big = records.iter().any(|record| {
        record.key.len() + record.value.as_ref().map_or(0, Bytes::len) > MAX_RECORD_BYTES
    });
    if too_big {
        return all(
            count,
            Err(AppendError::Refused(RefusedReason::RecordTooLarge)),
        );
    }
    let unavailable = || all(count, Err(AppendError::Unavailable));
    let payload = frame::encode(records);
    let name = stream.as_str();
    let inline = i64::try_from(payload.len())
        .is_ok_and(|len| len < i64::from(shared.config.inline_max_bytes))
        && !shared.is_near_cap(name);
    let storage = if inline {
        Storage::Inline
    } else {
        Storage::Object
    };
    metrics::payload(storage, payload.len());
    let body = if inline {
        Body::Inline(payload)
    } else {
        match put_payload(shared, name, payload).await {
            Some(body) => body,
            None => return unavailable(),
        }
    };
    let (reply, answer) = oneshot::channel();
    let request = Request {
        stream: name.to_owned(),
        append_id: shared.next_append_id(),
        entry_id: rand::random(),
        count: count as i64,
        body,
        saved: saved.to_vec(),
        deadline: Instant::now() + APPEND_DEADLINE,
        reply,
    };
    if shared.appender.send(Work::Append(request)).await.is_err() {
        return unavailable();
    }
    match answer.await {
        Ok(Ok(stored)) => {
            shared.remember_instance(name, &stored.instance);
            appended(&stored, count)
        }
        Ok(Err(error)) => all(count, Err(error)),
        Err(_) => unavailable(),
    }
}

/// PUTs `payload` on the caller's task so a slow PUT never blocks the appender.
/// `None`: the PUT failed, and any stored object is an orphan for the sweep.
async fn put_payload(shared: &Shared, stream: &str, payload: Bytes) -> Option<Body> {
    let instance = match shared.cached_instance(stream) {
        Some(instance) => instance,
        None => fetch_instance(shared, stream).await?,
    };
    let key = shared.next_object_key(&instance);
    let len = i64::try_from(payload.len()).ok()?;
    match timeout(APPEND_DEADLINE, shared.put_object(&key, payload)).await {
        Ok(Ok(())) => Some(Body::Pointer { key, len }),
        _ => None,
    }
}

async fn fetch_instance(shared: &Shared, stream: &str) -> Option<Bytes> {
    let session = timeout(APPEND_DEADLINE, shared.open_session())
        .await
        .ok()?
        .ok()?;
    let row = session
        .client()
        .ok()?
        .query_typed_opt(
            "SELECT instance FROM stair_meta.log_stream WHERE stream = $1 AND dropped_at IS NULL",
            &[(&stream, Type::TEXT)],
        )
        .await
        .ok()??;
    let instance = Bytes::from(row.try_get::<_, Vec<u8>>(0).ok()?);
    shared.remember_instance(stream, &instance);
    Some(instance)
}

fn appended(stored: &Stored, count: usize) -> Vec<Result<Appended, AppendError>> {
    (0..count as i64)
        .map(|index| {
            let seq = stored.first_seq + index;
            let before = if index == 0 {
                stored.previous.clone()
            } else {
                Bytes::copy_from_slice(&stored.entry_id)
            };
            let build = || -> Result<Appended, LogError> {
                Ok(Appended {
                    partition: Partition::new(0),
                    position: position_at(&stored.instance, seq, before)?,
                    next: position_at(
                        &stored.instance,
                        seq + 1,
                        Bytes::copy_from_slice(&stored.entry_id),
                    )?,
                })
            };
            build().map_err(|_| AppendError::OutcomeUnknown)
        })
        .collect()
}

/// The appender: take one call, then every call already queued, commit the appends as one group
/// and run the saved-row calls after it.
pub(super) async fn run(shared: Arc<Shared>, mut queue: mpsc::Receiver<Work>, first: PgSession) {
    let mut session = Some(first);
    while let Some(head) = queue.recv().await {
        let (mut group, mut calls) = (Vec::new(), Vec::new());
        let mut next = Some(head);
        while let Some(work) = next {
            match work {
                Work::Append(request) => group.push(request),
                Work::Saved(call) => calls.push(call),
            }
            next = queue.try_recv().ok();
        }
        if !group.is_empty() {
            serve(&shared, &mut session, group).await;
        }
        for call in calls {
            saved::serve(&shared, &mut session, call).await;
        }
    }
}

fn reply_all(group: Vec<Request>, error: AppendError) {
    for request in group {
        let _ = request.reply.send(Err(error));
    }
}

/// What the group's streams looked like when their counter rows were locked.
struct Locked {
    instance: Bytes,
    next_seq: i64,
    inline_bytes: i64,
    previous: Bytes,
}

enum Prepared {
    /// Every request that has a live stream, with where it landed.
    Ready(Vec<Option<Stored>>),
    /// Indexes of inline requests that would pass a stream's cap.
    OverCap(Vec<usize>),
    /// The deadline passed while the pooler granted a connection (D5): nothing was written.
    Expired,
    /// Another task has moved a saved row of the group (P13.13 DL-7): the group rolls back.
    RowsGone,
}

/// A `BEGIN` the server rejects: the `fail_begin` hook's server error.
const REJECTED_BEGIN: &str = "BEGIN ISOLATION LEVEL REJECTED";

fn remaining_ms(group: &[Request]) -> Option<u128> {
    group
        .iter()
        .map(|request| request.deadline)
        .min()?
        .checked_duration_since(Instant::now())
        .map(|left| left.as_millis())
        .filter(|ms| *ms > 0)
}

async fn serve(shared: &Arc<Shared>, session: &mut Option<PgSession>, mut group: Vec<Request>) {
    let (mut live, expired): (Vec<_>, Vec<_>) = group
        .drain(..)
        .partition(|request| request.deadline > Instant::now());
    reply_all(expired, AppendError::Unavailable);
    loop {
        if remaining_ms(&live).is_none() {
            return reply_all(live, AppendError::Unavailable);
        }
        if session.is_none() {
            *session = timeout(APPEND_DEADLINE, shared.reconnect(APPENDER_NAME))
                .await
                .ok()
                .and_then(Result::ok);
        }
        let Some(open) = session.as_ref() else {
            return reply_all(live, AppendError::Unavailable);
        };
        let Ok(client) = open.client() else {
            *session = None;
            return reply_all(live, AppendError::Unavailable);
        };
        match prepare(shared, client, &live).await {
            Err(error) => {
                let streams: Vec<&str> = live.iter().map(|r| r.stream.as_str()).collect();
                tracing::warn!(?streams, %error, db = ?error.as_db_error(), "pglog append group failed before commit");
                return abandon(session, live).await;
            }
            Ok(Prepared::Expired | Prepared::RowsGone) => return abandon(session, live).await,
            Ok(Prepared::OverCap(indexes)) => {
                let _ = client.batch_execute("ROLLBACK").await;
                live = reroute(shared, live, &indexes).await;
            }
            Ok(Prepared::Ready(landed)) => {
                return commit(shared, session, live, landed).await;
            }
        }
    }
}

/// Rolls the open transaction back and answers every request `Unavailable`; no row was written.
/// A failed `ROLLBACK` drops the session.
async fn abandon(session: &mut Option<PgSession>, group: Vec<Request>) {
    let rolled_back = match session.as_ref().and_then(|open| open.client().ok()) {
        Some(client) => client.batch_execute("ROLLBACK").await.is_ok(),
        None => false,
    };
    if !rolled_back {
        *session = None;
    }
    reply_all(group, refusal(classify(Attempt::FailedBeforeCommit)));
}

/// Steps 2 to 4 of § 4.2 in three round trips (AW-1): `BEGIN` with `SET LOCAL statement_timeout`,
/// recheck the time left, lock the group's counters, then write its entries and counters in one
/// statement. Leaves the transaction open. Statements are unnamed and typed: none outlives it.
async fn prepare(
    shared: &Shared,
    client: &Client,
    group: &[Request],
) -> Result<Prepared, tokio_postgres::Error> {
    let Some(timeout_ms) = remaining_ms(group) else {
        return Ok(Prepared::Expired);
    };
    let begin = if shared.faults.fail_begin() {
        REJECTED_BEGIN.to_owned()
    } else {
        format!("BEGIN; {OPEN_LIMIT}; SET LOCAL statement_timeout = {timeout_ms}")
    };
    client.batch_execute(&begin).await?;
    let delay = shared.faults.delay_after_begin();
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
    if remaining_ms(group).is_none() {
        return Ok(Prepared::Expired);
    }
    let mut streams = lock_streams(client, group).await?;
    let over_cap = over_cap(shared, group, &streams);
    if !over_cap.is_empty() {
        return Ok(Prepared::OverCap(over_cap));
    }
    let landed: Vec<Option<Stored>> = group
        .iter()
        .map(|request| {
            let state = streams.get_mut(request.stream.as_str())?.as_mut()?;
            Some(place(request, state))
        })
        .collect();
    // After the counters are locked. A stream that is gone deletes nothing.
    for (request, stored) in group.iter().zip(&landed) {
        if stored.is_some()
            && !request.saved.is_empty()
            && !saved::delete(client, &request.saved).await?
        {
            return Ok(Prepared::RowsGone);
        }
    }
    if landed.iter().any(Option::is_some) {
        write_group(client, group, &landed, &streams).await?;
    }
    for (stream, slot) in &streams {
        let under = slot.as_ref().is_some_and(|state| {
            state.inline_bytes
                <= i64::try_from(shared.config.inline_cap_bytes)
                    .unwrap_or(i64::MAX)
                    .saturating_sub(i64::from(shared.config.inline_max_bytes))
        });
        if under {
            shared.set_near_cap(stream, false);
        }
    }
    Ok(Prepared::Ready(landed))
}

/// Locks every counter row of the group in stream byte order, with each stream's entry ending just
/// before `next_seq`.
const LOCK_COUNTERS: &str = "\
SELECT c.stream, s.instance, c.next_seq, c.inline_bytes, e.last_seq, e.entry_id \
FROM stair_meta.log_counter c JOIN stair_meta.log_stream s ON s.stream = c.stream \
LEFT JOIN LATERAL (SELECT last_seq, entry_id FROM stair_meta.log_entry \
  WHERE stream = c.stream AND partition = 0 AND first_seq < c.next_seq \
  ORDER BY first_seq DESC LIMIT 1) e ON true \
WHERE c.stream = ANY($1) AND c.partition = 0 AND s.dropped_at IS NULL \
ORDER BY c.stream COLLATE \"C\" FOR UPDATE OF c";

/// The entry ending just before `next_seq`, read after the lock is held.
const PREVIOUS_ENTRY: &str = "\
SELECT last_seq, entry_id FROM stair_meta.log_entry \
WHERE stream = $1 AND partition = 0 AND first_seq < $2 ORDER BY first_seq DESC LIMIT 1";

/// Locks the group's counter rows in one statement. `None`: the stream is missing or dropped.
async fn lock_streams<'a>(
    client: &Client,
    group: &'a [Request],
) -> Result<BTreeMap<&'a str, Option<Locked>>, tokio_postgres::Error> {
    let mut streams: BTreeMap<&str, Option<Locked>> =
        group.iter().map(|r| (r.stream.as_str(), None)).collect();
    let names: Vec<&str> = streams.keys().copied().collect();
    let rows = client
        .query_typed(LOCK_COUNTERS, &[(&names, Type::TEXT_ARRAY)])
        .await?;
    for row in rows {
        let stream: &str = row.try_get(0)?;
        let next_seq: i64 = row.try_get(2)?;
        let ends_before = |last: i64| last == next_seq - 1;
        let entry = if row.try_get::<_, Option<i64>>(4)?.is_some_and(ends_before) {
            Some(row.try_get::<_, Vec<u8>>(5)?)
        } else {
            // The lateral read uses the statement's snapshot, which a wait for the lock can leave
            // behind the counter, so a miss is read again now that the lock is held.
            client
                .query_typed_opt(
                    PREVIOUS_ENTRY,
                    &[(&stream, Type::TEXT), (&next_seq, Type::INT8)],
                )
                .await?
                .filter(|entry| entry.try_get::<_, i64>(0).is_ok_and(ends_before))
                .map(|entry| entry.try_get::<_, Vec<u8>>(1))
                .transpose()?
        };
        let locked = Locked {
            instance: Bytes::from(row.try_get::<_, Vec<u8>>(1)?),
            next_seq,
            inline_bytes: row.try_get(3)?,
            previous: entry.map(Bytes::from).unwrap_or_default(),
        };
        if let Some(slot) = streams.get_mut(stream) {
            *slot = Some(locked);
        }
    }
    Ok(streams)
}

/// Indexes of inline requests that would raise a stream's `inline_bytes` past the cap (D-PG3, exact).
fn over_cap(
    shared: &Shared,
    group: &[Request],
    streams: &BTreeMap<&str, Option<Locked>>,
) -> Vec<usize> {
    let cap = i64::try_from(shared.config.inline_cap_bytes).unwrap_or(i64::MAX);
    let mut used: BTreeMap<&str, i64> = streams
        .iter()
        .filter_map(|(stream, slot)| Some((*stream, slot.as_ref()?.inline_bytes)))
        .collect();
    let mut over = Vec::new();
    for (index, request) in group.iter().enumerate() {
        let (Body::Inline(payload), Some(total)) =
            (&request.body, used.get_mut(request.stream.as_str()))
        else {
            continue;
        };
        let size = payload.len() as i64;
        if *total + size > cap {
            over.push(index);
        } else {
            *total += size;
        }
    }
    over
}

/// Where `request` lands on its locked stream; moves the stream's counter past it.
fn place(request: &Request, state: &mut Locked) -> Stored {
    let first_seq = state.next_seq;
    if let Body::Inline(payload) = &request.body {
        state.inline_bytes += payload.len() as i64;
    }
    let stored = Stored {
        instance: state.instance.clone(),
        first_seq,
        entry_id: request.entry_id,
        previous: state.previous.clone(),
    };
    state.next_seq = first_seq + request.count;
    state.previous = Bytes::copy_from_slice(&request.entry_id);
    stored
}

/// Inserts the group's entries, a `log_file` row for each pointer, and moves the counters.
const WRITE_GROUP: &str = "\
WITH file AS ( \
  INSERT INTO stair_meta.log_file (object_key, refs) \
  SELECT key, 1 FROM unnest($7::text[]) AS key WHERE key IS NOT NULL \
  RETURNING file_id, object_key), \
entry AS ( \
  INSERT INTO stair_meta.log_entry \
    (stream, partition, first_seq, last_seq, entry_id, append_id, inline, \
     file_id, file_offset, file_len) \
  SELECT r.stream, 0, r.first_seq, r.last_seq, r.entry_id, r.append_id, r.inline, \
    file.file_id, CASE WHEN r.key IS NOT NULL THEN 0 END, r.len \
  FROM unnest($1::text[], $2::int8[], $3::int8[], $4::bytea[], $5::bytea[], $6::bytea[], \
    $7::text[], $8::int8[]) AS r(stream, first_seq, last_seq, entry_id, append_id, inline, key, len) \
  LEFT JOIN file ON file.object_key = r.key) \
UPDATE stair_meta.log_counter c SET next_seq = u.next_seq, inline_bytes = u.inline_bytes \
FROM unnest($9::text[], $10::int8[], $11::int8[]) AS u(stream, next_seq, inline_bytes) \
WHERE c.stream = u.stream AND c.partition = 0";

async fn write_group(
    client: &Client,
    group: &[Request],
    landed: &[Option<Stored>],
    streams: &BTreeMap<&str, Option<Locked>>,
) -> Result<(), tokio_postgres::Error> {
    let placed: Vec<(&Request, &Stored)> = group
        .iter()
        .zip(landed)
        .filter_map(|(request, stored)| Some((request, stored.as_ref()?)))
        .collect();
    let stream: Vec<&str> = placed.iter().map(|(r, _)| r.stream.as_str()).collect();
    let first_seq: Vec<i64> = placed.iter().map(|(_, s)| s.first_seq).collect();
    let last_seq: Vec<i64> = placed
        .iter()
        .map(|(r, s)| s.first_seq + r.count - 1)
        .collect();
    let entry_id: Vec<&[u8]> = placed.iter().map(|(r, _)| r.entry_id.as_slice()).collect();
    let append_id: Vec<&[u8]> = placed.iter().map(|(r, _)| r.append_id.as_slice()).collect();
    let inline: Vec<Option<&[u8]>> = placed
        .iter()
        .map(|(r, _)| match &r.body {
            Body::Inline(payload) => Some(payload.as_ref()),
            Body::Pointer { .. } => None,
        })
        .collect();
    let (key, len): (Vec<Option<&str>>, Vec<Option<i64>>) = placed
        .iter()
        .map(|(r, _)| match &r.body {
            Body::Inline(_) => (None, None),
            Body::Pointer { key, len } => (Some(key.as_str()), Some(*len)),
        })
        .unzip();
    let counters: Vec<(&str, &Locked)> = streams
        .iter()
        .filter_map(|(stream, slot)| Some((*stream, slot.as_ref()?)))
        .collect();
    let counter_stream: Vec<&str> = counters.iter().map(|(stream, _)| *stream).collect();
    let next_seq: Vec<i64> = counters.iter().map(|(_, state)| state.next_seq).collect();
    let inline_bytes: Vec<i64> = counters
        .iter()
        .map(|(_, state)| state.inline_bytes)
        .collect();
    client
        .execute_typed(
            WRITE_GROUP,
            &[
                (&stream, Type::TEXT_ARRAY),
                (&first_seq, Type::INT8_ARRAY),
                (&last_seq, Type::INT8_ARRAY),
                (&entry_id, Type::BYTEA_ARRAY),
                (&append_id, Type::BYTEA_ARRAY),
                (&inline, Type::BYTEA_ARRAY),
                (&key, Type::TEXT_ARRAY),
                (&len, Type::INT8_ARRAY),
                (&counter_stream, Type::TEXT_ARRAY),
                (&next_seq, Type::INT8_ARRAY),
                (&inline_bytes, Type::INT8_ARRAY),
            ],
        )
        .await?;
    Ok(())
}

/// Step 5.3: mark each stream near its cap, PUT the offending payloads, requeue them as pointers.
/// A request whose PUT fails is answered `Unavailable`. Holds no counter lock: the transaction is rolled back.
async fn reroute(shared: &Arc<Shared>, group: Vec<Request>, indexes: &[usize]) -> Vec<Request> {
    let mut kept = Vec::with_capacity(group.len());
    let mut moved = Vec::new();
    for (index, request) in group.into_iter().enumerate() {
        if indexes.contains(&index) {
            shared.set_near_cap(&request.stream, true);
            moved.push(request);
        } else {
            kept.push(request);
        }
    }
    let mut pointers = Vec::with_capacity(moved.len());
    for mut request in moved {
        let Body::Inline(payload) =
            std::mem::replace(&mut request.body, Body::Inline(Bytes::new()))
        else {
            continue;
        };
        match put_payload(shared, &request.stream, payload).await {
            Some(body) => {
                request.body = body;
                pointers.push(request);
            }
            None => {
                let _ = request.reply.send(Err(AppendError::Unavailable));
            }
        }
    }
    pointers.extend(kept);
    pointers
}

/// Steps 5.5 to 7: `COMMIT`, the outcome map, replies. Nothing follows the replies (D4).
async fn commit(
    shared: &Arc<Shared>,
    session: &mut Option<PgSession>,
    group: Vec<Request>,
    mut landed: Vec<Option<Stored>>,
) {
    let (timer, size) = (Timer::start(), group.len());
    let Some(client) = session.as_ref().and_then(|open| open.client().ok()) else {
        metrics::group_committed(timer, size, GroupEnd::FailedBeforeCommit);
        return reply_all(group, AppendError::Unavailable);
    };
    let limit = remaining_ms(&group).map_or(APPEND_DEADLINE, |ms| {
        std::time::Duration::from_millis(u64::try_from(ms).unwrap_or(u64::MAX))
    });
    let sent = timeout(limit, client.batch_execute("COMMIT")).await;
    let attempt = match sent {
        Ok(Ok(())) if !shared.faults.drop_commit_reply() => Attempt::Committed,
        Ok(Err(err)) if err.as_db_error().is_some() => Attempt::CommitRejected,
        // The reply is lost (or dropped by the fault hook): look the group's ids up.
        _ => {
            *session = None;
            let ids: Vec<Vec<u8>> = group.iter().map(|r| r.append_id.to_vec()).collect();
            let (lookup, found) = resolve_lost_reply(shared, &ids).await;
            for (slot, request) in landed.iter_mut().zip(&group) {
                if let (Some(stored), Some(first_seq)) =
                    (slot.as_mut(), found.get(&request.append_id))
                {
                    stored.first_seq = *first_seq;
                }
            }
            Attempt::CommitLost(lookup)
        }
    };
    let ended = match attempt {
        Attempt::FailedBeforeCommit => GroupEnd::FailedBeforeCommit,
        Attempt::Committed => GroupEnd::Committed,
        Attempt::CommitRejected => GroupEnd::Rejected,
        Attempt::CommitLost(_) => GroupEnd::ReplyLost,
    };
    metrics::group_committed(timer, size, ended);
    let verdict = classify(attempt);
    if verdict == Verdict::Unknown {
        tracing::error!(?attempt, "append outcome unknown after a lost commit reply");
    }
    for (request, stored) in group.into_iter().zip(landed) {
        let outcome = match (verdict, stored) {
            (Verdict::Stored, Some(stored)) => Ok(stored),
            (verdict, _) => Err(refusal(verdict)),
        };
        let _ = request.reply.send(outcome);
    }
}

/// Looks the group's append ids up on a fresh connection, within [`APPEND_DEADLINE`] (LT-L4, PG-L3).
/// Returns what was found and each found id's `first_seq`.
pub(super) async fn resolve_lost_reply(
    shared: &Shared,
    ids: &[Vec<u8>],
) -> (Lookup, BTreeMap<[u8; 16], i64>) {
    let query = async {
        let session = shared.reconnect(APPENDER_NAME).await.ok()?;
        let rows = session
            .client()
            .ok()?
            .query_typed(
                "SELECT append_id, first_seq FROM stair_meta.log_entry WHERE append_id = ANY($1)",
                &[(&ids, Type::BYTEA_ARRAY)],
            )
            .await
            .ok()?;
        rows.iter()
            .map(|row| {
                let id: [u8; 16] = row.try_get::<_, Vec<u8>>(0).ok()?.try_into().ok()?;
                Some((id, row.try_get::<_, i64>(1).ok()?))
            })
            .collect::<Option<BTreeMap<_, _>>>()
    };
    match timeout(APPEND_DEADLINE, query).await {
        Ok(Some(found)) if found.len() == ids.len() => (Lookup::AllFound, found),
        Ok(Some(found)) if found.is_empty() => (Lookup::NoneFound, found),
        Ok(Some(found)) => (Lookup::SomeFound, found),
        _ => (Lookup::TimedOut, BTreeMap::new()),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn request_due_in(left: Duration) -> Request {
        let (reply, _answer) = oneshot::channel();
        Request {
            stream: "s".to_owned(),
            append_id: [0; 16],
            entry_id: [0; 16],
            count: 1,
            body: Body::Inline(Bytes::new()),
            saved: Vec::new(),
            deadline: Instant::now() + left,
            reply,
        }
    }

    #[test]
    fn pglog_pool_remaining_time_recheck_keeps_a_millisecond_and_drops_none_left() {
        let group = [
            request_due_in(Duration::from_secs(10)),
            request_due_in(Duration::from_secs(5)),
        ];
        assert!(remaining_ms(&group).is_some_and(|ms| (1..=5_000).contains(&ms)));
        let tight = [request_due_in(Duration::from_millis(20))];
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(remaining_ms(&tight), None, "past the deadline");
        assert_eq!(remaining_ms(&[request_due_in(Duration::ZERO)]), None);
        assert_eq!(remaining_ms(&[]), None);
    }

    #[test]
    fn pglog_classify_follows_the_step_six_table() {
        use Attempt::*;
        let rows = [
            (FailedBeforeCommit, Verdict::Unavailable),
            (CommitRejected, Verdict::Unavailable),
            (Committed, Verdict::Stored),
            (CommitLost(Lookup::AllFound), Verdict::Stored),
            (CommitLost(Lookup::NoneFound), Verdict::Unavailable),
            (CommitLost(Lookup::TimedOut), Verdict::Unknown),
            (CommitLost(Lookup::SomeFound), Verdict::Unknown),
        ];
        for (attempt, want) in rows {
            assert_eq!(classify(attempt), want, "{attempt:?}");
        }
    }
}
