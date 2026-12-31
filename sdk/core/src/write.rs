// SPDX-License-Identifier: Apache-2.0
//! Writes as steps: describe when none is cached, the chunk plan, one request per chunk in input
//! order, one idempotency key per Operational chunk, and 413 halving (D1, D3, PD7, PD11). A Lake
//! insert or upsert carries no key and sends its `yes` rows again (`lake.rs`). Update and delete
//! are one request.

use std::collections::VecDeque;
use std::ops::Range;

use percent_encoding::utf8_percent_encode;
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use stair_wire::{Describe, ErrorCode, Feature, RetryClass, TableKind, header};

use crate::encode::{Filter, write_query};
use crate::errors::{
    ErrorClass, Failure, RowEnd, UNEXPECTED_REPLY, lake_row_failure, write_failure,
};
use crate::http::{Body, HttpMethod, HttpReply, HttpRequest, RESERVED, api_request};
use crate::lake::LakeRows;
use crate::operation::{Accepted, Outcome, Step};
use crate::retry::{Miss, Replay, decide};
use crate::session::Session;

/// The body cap when the server's facts are unknown (D11).
const DEFAULT_MAX_BODY_BYTES: u64 = 1024 * 1024;
/// The status of a body over the server's byte cap.
const STATUS_PAYLOAD_TOO_LARGE: u16 = 413;
const SUCCESS_STATUSES: Range<u16> = 200..300;
pub(crate) const CONTENT_TYPE: &str = "Content-Type";
pub(crate) const JSON_MEDIA_TYPE: &str = "application/json";
const MERGE_DUPLICATES: &str = "resolution=merge-duplicates";
/// `[`, `]`: the bytes a chunk body adds around its rows.
const BRACKETS: u64 = 2;

/// What a write call does.
pub(crate) enum Write {
    Insert,
    /// With `on_conflict` when given.
    Upsert(Option<Vec<String>>),
    Update(Vec<Filter>),
    Delete(Vec<Filter>),
}

pub(crate) struct WriteCall {
    table: String,
    write: Write,
    /// The caller's rows (one JSON array) or set (one JSON object); empty for delete.
    body: Vec<u8>,
    /// Each input row's JSON text, sent as given (PD3); filled by `begin`.
    rows: Vec<Box<RawValue>>,
    phase: Phase,
    /// Row ranges not yet committed, in input order; the front one is in flight (PD7).
    chunks: VecDeque<Range<usize>>,
    /// An attempt of the request in flight got a lost reply or a 504 `outcome_unknown`.
    maybe_stored: bool,
    /// Set by describe for an insert or upsert of a Lake table.
    lake: Option<LakeRows>,
}

enum Phase {
    Describing,
    /// `keyed`: describe allows idempotency keys.
    Writing {
        keyed: bool,
    },
}

impl WriteCall {
    pub(crate) fn new(table: &str, write: Write, body: &[u8]) -> WriteCall {
        WriteCall {
            table: table.to_owned(),
            write,
            body: body.to_vec(),
            rows: Vec::new(),
            phase: Phase::Describing,
            chunks: VecDeque::new(),
            maybe_stored: false,
            lake: None,
        }
    }

    pub(crate) fn write(&self) -> &Write {
        &self.write
    }

    pub(crate) fn describing(&self) -> bool {
        matches!(self.phase, Phase::Describing)
    }

    /// A Lake insert or upsert, answered 200 with one outcome per row.
    pub(crate) fn lake(&self) -> bool {
        self.lake.is_some()
    }

    /// Describe changes nothing; a keyed write resends with its key (D1).
    pub(crate) fn replay(&self) -> Replay {
        match self.phase {
            Phase::Writing { keyed: false } => Replay::UnkeyedWrite,
            Phase::Describing | Phase::Writing { keyed: true } => Replay::Safe,
        }
    }

    /// Checks the input before any `Send`, then describe, or the first request when describe is
    /// cached. Writing no rows is done at once.
    pub(crate) fn begin(&mut self, session: &Session) -> Step {
        if let Some(failure) = self.refuse_input(session) {
            return Step::Fail(failure);
        }
        if self.rows_write() && self.rows.is_empty() {
            return Step::Done(Outcome::Written { matched: None });
        }
        match session.describe(&self.table) {
            Some(describe) => self.start(session, &describe),
            None => {
                let route = format!("tables/{}/describe", self.table_segment());
                send(api_request(session.config(), HttpMethod::Get, &route))
            }
        }
    }

    /// Any reply that names another schema revision drops the cached describe (PD8).
    pub(crate) fn note_revision(&self, session: &Session, reply: &HttpReply) {
        if let Some(revision) = reply.schema_revision() {
            session.drop_stale_describe(&self.table, revision);
        }
    }

    /// An attempt that did not end accepted; a lost reply or a 504 may have stored the rows.
    pub(crate) fn note_miss(&mut self, failure: &Failure) {
        self.maybe_stored |= failure.outcome_unknown;
    }

    /// An accepted reply: describe, then the first request; or the chunk committed, then the next
    /// chunk or the end. A Lake 200 first sends its `yes` rows again while the chunk's budget
    /// lasts (`attempts` made); a row still not appended then stops the write.
    pub(crate) fn accept(
        &mut self,
        session: &Session,
        reply: &HttpReply,
        attempts: u32,
    ) -> Accepted {
        if self.describing() {
            let Ok(describe) = serde_json::from_slice::<Describe>(&reply.body) else {
                return Accepted::Next(Step::Fail(Failure::unexpected_reply(reply.status)));
            };
            session.store_describe(&self.table, describe.clone());
            return Accepted::Next(self.start(session, &describe));
        }
        if let Some(lake) = &mut self.lake {
            if !lake.record(&reply.body) {
                return Accepted::Next(
                    self.stopped(session, Failure::unexpected_reply(reply.status)),
                );
            }
            let retry = lake.retry_rows();
            let miss = Miss::Refused {
                retryable: RetryClass::Yes,
                retry_after_ms: None,
            };
            if !retry.is_empty()
                && let Some(delay_ms) = decide(attempts, miss, Replay::UnkeyedWrite)
            {
                lake.send(retry);
                return Accepted::Resend {
                    request: self.build(session),
                    delay_ms,
                };
            }
            lake.answered();
            if let Some(failure) = self.lake_failure() {
                return Accepted::Next(Step::Fail(failure));
            }
        }
        self.chunks.pop_front();
        if self.chunks.is_empty() {
            let matched = match self.write {
                Write::Update(_) | Write::Delete(_) => matched_rows(reply),
                Write::Insert | Write::Upsert(_) => None,
            };
            return Accepted::Next(Step::Done(Outcome::Written { matched }));
        }
        Accepted::Next(self.request(session))
    }

    /// The request in flight stopped with `failure`. A 413 on a chunk of several rows halves it
    /// into two new requests, unless an attempt may have stored it. Otherwise the write ends by
    /// the write end states; describe, update and delete end with the bare `failure`.
    pub(crate) fn stopped(&mut self, session: &Session, failure: Failure) -> Step {
        // No chunk is planned while describing, nor for update and delete.
        let Some(chunk) = self.chunks.front().cloned() else {
            return Step::Fail(failure);
        };
        // A 2xx the core cannot read may have stored the rows, as a lost reply may (pass 4).
        let unreadable_success = failure.code == UNEXPECTED_REPLY
            && failure
                .status
                .is_some_and(|status| SUCCESS_STATUSES.contains(&status));
        if self.maybe_stored || unreadable_success {
            return Step::Fail(self.chunk_failure(chunk, RowEnd::Unknown, failure));
        }
        let too_large = failure.status == Some(STATUS_PAYLOAD_TOO_LARGE)
            && failure.code == ErrorCode::InvalidRecord.as_str();
        // A Lake chunk with appended rows is not halved: its rows are no longer one request.
        let answered = self
            .lake
            .as_ref()
            .is_some_and(|lake| lake.any_outcome(chunk.clone()));
        if too_large && chunk.len() > 1 && !answered {
            let middle = chunk.start + chunk.len() / 2;
            self.chunks.pop_front();
            self.chunks.push_front(middle..chunk.end);
            self.chunks.push_front(chunk.start..middle);
            return self.request(session);
        }
        Step::Fail(self.chunk_failure(chunk, RowEnd::Failed, failure))
    }

    /// The write end states for `chunk`, whose request in flight ended `in_flight` on `cause`.
    fn chunk_failure(
        &self,
        chunk: Range<usize>,
        in_flight: RowEnd<'static>,
        cause: Failure,
    ) -> Failure {
        let rows = self.rows.len();
        match &self.lake {
            Some(lake) => write_failure(
                rows,
                chunk.start,
                lake.ends(chunk, in_flight),
                cause,
                lake.rows(),
            ),
            None => write_failure(
                rows,
                chunk.start,
                vec![in_flight; chunk.len()],
                cause,
                Vec::new(),
            ),
        }
    }

    /// After a Lake 200 and its resends: the write end states when a row of the front chunk was
    /// not appended, with the first such row as the cause.
    fn lake_failure(&self) -> Option<Failure> {
        let lake = self.lake.as_ref()?;
        let chunk = self.chunks.front().cloned()?;
        let cause = lake_row_failure(lake.first_not_appended(chunk.clone())?);
        Some(self.chunk_failure(chunk, RowEnd::Failed, cause))
    }

    fn rows_write(&self) -> bool {
        matches!(self.write, Write::Insert | Write::Upsert(_))
    }

    /// The refusal of the input, if any: rows must be one JSON array and `set` one JSON object.
    /// With the server's facts, a row whose one-row body is over `max_body_bytes` is refused.
    fn refuse_input(&mut self, session: &Session) -> Option<Failure> {
        match &self.write {
            Write::Insert | Write::Upsert(_) => match serde_json::from_slice(&self.body) {
                Ok(rows) => self.rows = rows,
                Err(_) => return Some(invalid_record("Rows must be one JSON array.")),
            },
            Write::Update(_) => {
                if serde_json::from_slice::<Map<String, Value>>(&self.body).is_err() {
                    return Some(invalid_record("The update set must be one JSON object."));
                }
            }
            Write::Delete(_) => {}
        }
        let max_bytes = session.server()?.limits.max_body_bytes;
        let index = self
            .rows
            .iter()
            .position(|row| row_bytes(row) + BRACKETS > max_bytes)?;
        Some(invalid_record(&format!(
            "Row {index} alone is over max_body_bytes ({max_bytes} bytes)."
        )))
    }

    /// Refuses a Lake insert or upsert when the server's facts omit `lake` (D11). Then plans the
    /// chunks by `max_body_rows` and `max_body_bytes`, from the server's facts, else describe and
    /// the default cap, and sends the first request.
    fn start(&mut self, session: &Session, describe: &Describe) -> Step {
        let lake = describe.kind == TableKind::Lake && self.rows_write();
        if lake && let Err(failure) = session.require_feature(&Feature::Lake) {
            return Step::Fail(failure);
        }
        self.phase = Phase::Writing {
            keyed: describe.operations.idempotency_key,
        };
        self.lake = lake.then(|| LakeRows::new(self.rows.len()));
        if self.rows_write() {
            let (max_rows, max_bytes) = session.server().map_or(
                (describe.limits.max_body_rows, DEFAULT_MAX_BODY_BYTES),
                |server| (server.limits.max_body_rows, server.limits.max_body_bytes),
            );
            self.chunks = plan(&self.rows, max_rows, max_bytes);
        }
        self.request(session)
    }

    /// A new request for the front chunk, or the update or delete. A resend reuses the request
    /// as sent, key included.
    fn request(&mut self, session: &Session) -> Step {
        self.maybe_stored = false;
        if let (Some(lake), Some(chunk)) = (&mut self.lake, self.chunks.front()) {
            lake.send(chunk.clone().collect());
        }
        send(self.build(session))
    }

    /// The request for the rows in flight, or the update or delete, with a fresh key when
    /// describe allows keys.
    fn build(&self, session: &Session) -> HttpRequest {
        let (method, query, body) = match &self.write {
            Write::Insert => (HttpMethod::Post, String::new(), self.chunk_body()),
            Write::Upsert(on_conflict) => (
                HttpMethod::Post,
                write_query(&[], on_conflict.as_deref()),
                self.chunk_body(),
            ),
            Write::Update(filters) => (
                HttpMethod::Patch,
                write_query(filters, None),
                Some(self.body.clone()),
            ),
            Write::Delete(filters) => (HttpMethod::Delete, write_query(filters, None), None),
        };
        let mut route = format!("tables/{}", self.table_segment());
        if !query.is_empty() {
            route.push('?');
            route.push_str(&query);
        }
        let mut request = api_request(session.config(), method, &route);
        if let Some(body) = body {
            request
                .headers
                .push((CONTENT_TYPE.to_owned(), JSON_MEDIA_TYPE.to_owned()));
            request.body = Body::Json(body);
        }
        if matches!(self.write, Write::Upsert(_)) {
            request
                .headers
                .push((header::PREFER.to_owned(), MERGE_DUPLICATES.to_owned()));
        }
        if matches!(self.phase, Phase::Writing { keyed: true }) {
            request
                .headers
                .push((header::IDEMPOTENCY_KEY.to_owned(), session.next_key()));
        }
        request
    }

    /// The rows in flight as one JSON array, each row as the caller wrote it: the front chunk, or
    /// a Lake chunk's rows to send again.
    fn chunk_body(&self) -> Option<Vec<u8>> {
        let chunk = self.chunks.front()?.clone();
        let sent: Vec<usize> = match &self.lake {
            Some(lake) => lake.sent().to_vec(),
            None => chunk.collect(),
        };
        let mut body = vec![b'['];
        for (place, &row) in sent.iter().enumerate() {
            if place > 0 {
                body.push(b',');
            }
            body.extend_from_slice(self.rows[row].get().as_bytes());
        }
        body.push(b']');
        Some(body)
    }

    fn table_segment(&self) -> String {
        utf8_percent_encode(&self.table, RESERVED).to_string()
    }
}

/// `N` of `Content-Range: */N` on an update's or delete's reply.
fn matched_rows(reply: &HttpReply) -> Option<u64> {
    reply
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(header::CONTENT_RANGE))
        .and_then(|(_, value)| value.strip_prefix("*/")?.parse().ok())
}

/// Consecutive row ranges, each at most `max_rows` rows and `max_bytes` bytes as one JSON array.
/// A row over `max_bytes` alone goes in a chunk of its own; the server's 413 then decides.
fn plan(rows: &[Box<RawValue>], max_rows: u64, max_bytes: u64) -> VecDeque<Range<usize>> {
    let mut chunks = VecDeque::new();
    let mut start = 0;
    let mut bytes = BRACKETS;
    for (index, row) in rows.iter().enumerate() {
        let count = (index - start) as u64;
        let added = row_bytes(row) + u64::from(count > 0);
        if count > 0 && (count >= max_rows || bytes + added > max_bytes) {
            chunks.push_back(start..index);
            start = index;
            bytes = BRACKETS + row_bytes(row);
        } else {
            bytes += added;
        }
    }
    chunks.push_back(start..rows.len());
    chunks
}

fn row_bytes(row: &RawValue) -> u64 {
    row.get().len() as u64
}

fn send(request: HttpRequest) -> Step {
    Step::Send {
        request,
        delay_ms: 0,
    }
}

fn invalid_record(message: &str) -> Failure {
    Failure::client(
        ErrorClass::InvalidRequest,
        ErrorCode::InvalidRecord.as_str(),
        message,
    )
}
