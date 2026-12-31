// SPDX-License-Identifier: Apache-2.0
//! `Operation`: one call as steps (PD2). The caller sends each `Send` and passes back the reply
//! or the fault; the operation answers with the next step. This file owns the accepted statuses.

use std::mem;

use stair_wire::{ErrorCode, RetryClass, ServerFacts, WhoamiCommon};

use crate::config::ConfigCall;
use crate::errors::{ErrorClass, Failure};
use crate::files::{FileCall, signed_failure};
use crate::function::{FunctionCall, function_done};
use crate::http::{Fault, HttpMethod, HttpReply, HttpRequest, api_request};
use crate::read::{ReadCall, ReadPage};
use crate::retry::{Miss, Replay, decide};
use crate::schema::SchemaCall;
use crate::session::Session;
use crate::statement::{StatementCall, StatementPage, statement_done};
use crate::write::{Write, WriteCall};

/// What the caller does next.
#[derive(Clone, Debug, PartialEq)]
pub enum Step {
    /// Send `request` after waiting `delay_ms`, then call `reply` or `fault`.
    Send {
        request: HttpRequest,
        delay_ms: u32,
    },
    Done(Outcome),
    Fail(Failure),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    /// `body`: the reply's JSON text. `server`: its facts, also stored in the session.
    Whoami {
        body: String,
        server: Option<ServerFacts>,
    },
    Read(ReadPage),
    /// JSON text of the table list, or of one table's describe.
    Schema(String),
    /// Every row of an insert or upsert committed, or the update or delete applied.
    /// `matched`: the rows an update or delete matched; `None` for an insert or upsert, and
    /// from a server that does not send the count.
    Written {
        matched: Option<u64>,
    },
    /// JSON text: the rows array or the scalar; `None` for `void` (204).
    Function(Option<String>),
    Statement(StatementPage),
    /// JSON text of the register reply.
    Uploaded(String),
    /// JSON text of the list reply.
    Files(String),
    /// The caller returns the bytes it kept from the signed GET (PD4).
    Downloaded,
    FileDeleted,
    /// An org-config call's reply text and its `ETag` revision, unquoted (P19.3 AM-1).
    Config {
        body: String,
        etag: Option<String>,
    },
}

/// What an accepted reply leads to.
pub(crate) enum Accepted {
    /// A new request with its own budget, or the end.
    Next(Step),
    /// A Lake chunk's `yes` rows, sent again on the chunk's budget after `delay_ms`.
    Resend { request: HttpRequest, delay_ms: u32 },
}

/// The call an operation runs.
pub(crate) enum Call {
    Whoami,
    Read(ReadCall),
    Schema(SchemaCall),
    Write(WriteCall),
    Function(FunctionCall),
    Statement(StatementCall),
    File(FileCall),
    Config(ConfigCall),
}

const WHOAMI_ROUTE: &str = "whoami";
const STATUS_OK: u16 = 200;
const STATUS_CREATED: u16 = 201;
const STATUS_NO_CONTENT: u16 = 204;

impl Call {
    /// Program § Accepted statuses. Writes never ask for `return=representation`.
    fn accepts(&self, status: u16) -> bool {
        match self {
            Call::Whoami | Call::Read(_) | Call::Schema(_) | Call::Statement(_) => {
                status == STATUS_OK
            }
            Call::Function(_) => status == STATUS_OK || status == STATUS_NO_CONTENT,
            Call::Write(write) if write.describing() || write.lake() => status == STATUS_OK,
            Call::Write(write) => match write.write() {
                Write::Insert => status == STATUS_CREATED,
                Write::Upsert(_) => status == STATUS_CREATED || status == STATUS_OK,
                Write::Update(_) | Write::Delete(_) => status == STATUS_NO_CONTENT,
            },
            Call::File(file) if file.issuing_upload() => status == STATUS_CREATED,
            Call::File(_) => status == STATUS_OK,
            Call::Config(config) => config.accepts(status),
        }
    }

    /// A request to a signed URL is in flight: its reply comes from the object store.
    fn signed(&self) -> bool {
        matches!(self, Call::File(file) if file.signed())
    }

    /// A statement changes nothing, and every function call carries a key (D1).
    fn replay(&self) -> Replay {
        match self {
            Call::Whoami
            | Call::Read(_)
            | Call::Schema(_)
            | Call::Function(_)
            | Call::Statement(_) => Replay::Safe,
            Call::Write(write) => write.replay(),
            Call::File(file) => file.replay(),
            Call::Config(config) if config.writes() => Replay::UnkeyedWrite,
            Call::Config(_) => Replay::Safe,
        }
    }
}

/// One call's state. Used by one caller at a time.
pub struct Operation {
    session: Session,
    call: Call,
    state: State,
}

enum State {
    Ready,
    Sent { request: HttpRequest, attempts: u32 },
    Ended(Step),
}

impl Operation {
    pub(crate) fn new(session: Session, call: Call) -> Operation {
        Operation {
            session,
            call,
            state: State::Ready,
        }
    }

    /// The first step. Called once; after `Done` or `Fail` it returns that step again.
    pub fn begin(&mut self) -> Step {
        match mem::replace(&mut self.state, State::Ready) {
            State::Ready => {}
            other => return self.repeat_or_refuse(other),
        }
        let step = match &mut self.call {
            Call::Whoami => Step::Send {
                request: api_request(self.session.config(), HttpMethod::Get, WHOAMI_ROUTE),
                delay_ms: 0,
            },
            Call::Read(read) => read.begin(&self.session),
            Call::Schema(schema) => schema.begin(&self.session),
            Call::Write(write) => write.begin(&self.session),
            Call::Function(function) => function.begin(&self.session),
            Call::Statement(statement) => statement.begin(&self.session),
            Call::File(file) => file.begin(&self.session),
            Call::Config(config) => config.begin(&self.session),
        };
        self.advance(step)
    }

    /// The reply to the last `Send`.
    pub fn reply(&mut self, reply: HttpReply) -> Step {
        let (request, attempts) = match mem::replace(&mut self.state, State::Ready) {
            State::Sent { request, attempts } => (request, attempts),
            other => return self.repeat_or_refuse(other),
        };
        match &self.call {
            Call::Whoami
            | Call::Schema(_)
            | Call::Function(_)
            | Call::Statement(_)
            | Call::File(_)
            | Call::Config(_) => {}
            Call::Read(read) => read.note_revision(&self.session, &reply),
            Call::Write(write) => write.note_revision(&self.session, &reply),
        }
        if self.call.accepts(reply.status) {
            return match self.done(reply, attempts) {
                Accepted::Next(step) => self.advance(step),
                Accepted::Resend { request, delay_ms } => {
                    self.send(request, attempts + 1, delay_ms)
                }
            };
        }
        if self.call.signed() {
            return self.stop(signed_failure(reply.status));
        }
        let Some(failure) = Failure::from_reply(&reply) else {
            return self.stop(Failure::unexpected_reply(reply.status));
        };
        let miss = Miss::Refused {
            retryable: failure.retryable.unwrap_or(RetryClass::No),
            retry_after_ms: failure.retry_after_ms,
        };
        self.retry_or_fail(request, attempts, miss, failure)
    }

    /// The last `Send` got no reply.
    pub fn fault(&mut self, fault: Fault) -> Step {
        let (request, attempts) = match mem::replace(&mut self.state, State::Ready) {
            State::Sent { request, attempts } => (request, attempts),
            other => return self.repeat_or_refuse(other),
        };
        self.retry_or_fail(
            request,
            attempts,
            Miss::NoReply(fault),
            Failure::transport(fault),
        )
    }

    /// The step after an accepted reply to a request that made `attempts` attempts: a new request
    /// for a call with more steps, a Lake resend, or the end.
    fn done(&mut self, reply: HttpReply, attempts: u32) -> Accepted {
        match &mut self.call {
            Call::Whoami => Accepted::Next(whoami_done(&self.session, reply)),
            Call::Read(read) => Accepted::Next(read.accept(&self.session, reply)),
            Call::Schema(schema) => Accepted::Next(schema.accept(&self.session, reply)),
            Call::Write(write) => write.accept(&self.session, &reply, attempts),
            Call::Function(_) => Accepted::Next(function_done(&reply)),
            Call::Statement(_) => Accepted::Next(statement_done(&reply)),
            Call::File(file) => Accepted::Next(file.accept(&self.session, &reply)),
            Call::Config(config) => Accepted::Next(config.accept(reply)),
        }
    }

    fn retry_or_fail(
        &mut self,
        request: HttpRequest,
        attempts: u32,
        miss: Miss,
        failure: Failure,
    ) -> Step {
        match &mut self.call {
            Call::Write(write) => write.note_miss(&failure),
            Call::Whoami
            | Call::Read(_)
            | Call::Function(_)
            | Call::Schema(_)
            | Call::Statement(_)
            | Call::File(_)
            | Call::Config(_) => {}
        }
        // Apply and org create resend only a request that never left (PD9).
        if let Call::Config(config) = &self.call
            && config.writes()
            && !matches!(miss, Miss::NoReply(Fault::NotSent))
        {
            return self.stop(failure);
        }
        match decide(attempts, miss, self.call.replay()) {
            Some(delay_ms) => self.send(request, attempts + 1, delay_ms),
            None => self.stop(failure),
        }
    }

    /// The request in flight gets no further attempt. A write may go on with new requests (413
    /// halving) or end by the write end states; any other call fails with `failure`.
    fn stop(&mut self, failure: Failure) -> Step {
        let step = match &mut self.call {
            Call::Write(write) => write.stopped(&self.session, failure),
            Call::Whoami
            | Call::Read(_)
            | Call::Schema(_)
            | Call::Function(_)
            | Call::Statement(_)
            | Call::File(_)
            | Call::Config(_) => Step::Fail(failure),
        };
        self.advance(step)
    }

    fn send(&mut self, request: HttpRequest, attempts: u32, delay_ms: u32) -> Step {
        let step = Step::Send {
            request: request.clone(),
            delay_ms,
        };
        self.state = State::Sent { request, attempts };
        step
    }

    /// A `Send` starts a new request with its own budget; any other step ends the operation.
    fn advance(&mut self, step: Step) -> Step {
        match step {
            Step::Send { request, delay_ms } => self.send(request, 1, delay_ms),
            ended => self.end(ended),
        }
    }

    fn end(&mut self, step: Step) -> Step {
        self.state = State::Ended(step.clone());
        step
    }

    /// A call that does not fit `state`: an ended operation repeats its step; any other ends it.
    fn repeat_or_refuse(&mut self, state: State) -> Step {
        match state {
            State::Ended(step) => self.end(step),
            State::Ready | State::Sent { .. } => self.end(Step::Fail(out_of_order())),
        }
    }
}

/// A 200 that does not read as a `whoami` body fails `unexpected_reply`; one with no `server`
/// stores `None` (D11 fallback).
fn whoami_done(session: &Session, reply: HttpReply) -> Step {
    let status = reply.status;
    let Ok(whoami) = serde_json::from_slice::<WhoamiCommon>(&reply.body) else {
        return Step::Fail(Failure::unexpected_reply(status));
    };
    let Ok(body) = String::from_utf8(reply.body) else {
        return Step::Fail(Failure::unexpected_reply(status));
    };
    session.store_server(whoami.server.clone());
    Step::Done(Outcome::Whoami {
        body,
        server: whoami.server,
    })
}

/// `reply` or `fault` with no `Send` in flight, or `begin` twice.
fn out_of_order() -> Failure {
    Failure::client(
        ErrorClass::InvalidRequest,
        ErrorCode::InvalidRequest.as_str(),
        "Call begin once, then reply or fault once after each Send.",
    )
}
