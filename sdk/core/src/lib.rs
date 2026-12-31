// SPDX-License-Identifier: Apache-2.0
//! The SDK core (P19.1 D1): every Table API rule both SDKs follow, with no network I/O, clock or
//! thread. A start method on `Session` returns an `Operation`; the language driver sends each
//! `Step::Send` and feeds back the reply or the fault.

mod check;
mod config;
mod encode;
mod errors;
mod files;
mod function;
mod http;
mod keys;
mod lake;
mod operation;
mod read;
mod retry;
mod schema;
mod session;
mod statement;
mod write;

pub use encode::{Filter, Nulls, OrderBy, ReadQuery};
pub use errors::{ErrorClass, Failure, LakeRow, Partial};
pub use files::Upload;
pub use http::{Body, Fault, HttpMethod, HttpReply, HttpRequest};
pub use keys::KeySource;
pub use operation::{Operation, Outcome, Step};
pub use read::ReadPage;
pub use session::{Config, Session};
pub use stair_wire::{
    ColumnType, Engine, FUNCTION_ALLOWLIST, Operator, ParamType, RetryClass, ServerFacts,
    StatementColumn, StatementSource,
};
pub use statement::{ParamValue, StatementArg, StatementPage};
