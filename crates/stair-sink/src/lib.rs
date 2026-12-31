// SPDX-License-Identifier: Apache-2.0
//! Write-path planner: [`WritePlan`], value-only schema inference, classify +
//! table HOLD, flush [`Buffer`], and [`Flusher`].
//!
//! Serving writes org databases through `stair-bridge` `postgres`. This crate
//! never names a driver. No telemetry destination. The Sink task is **P2.6b**.
//!
//! Binding: `impl/phases/phase-2/PHASE2_P2.6_SINK.md`.

#![warn(missing_docs)]

mod batch;
mod bind;
mod buffer;
mod error;
mod flusher;
mod infer;
mod key;
mod keys;
pub mod parse;
mod plan;
mod record;
mod route;
mod schema;

pub use batch::table_ops;
pub use bind::{Binding, Bindings, Key, OnTombstone};
pub use buffer::Buffer;
pub use error::SinkError;
pub use flusher::{
    DEFAULT_BAD_ROW_LIMIT, FlushError, Flushed, Flusher, TableError, WriteFailure, Written,
};
pub use key::decode_key;
pub use keys::{KeySpec, UpsertKey};
pub use plan::{PlanError, TableSchema, TableWrite, Work, WritePlan, plan_events, plan_records};
pub use record::{Intent, Record};
pub use route::DestinationId;
pub use schema::{
    ColumnMismatch, SchemaChange, SchemaDiff, SchemaGuard, SchemaPolicy, classify_change,
};
