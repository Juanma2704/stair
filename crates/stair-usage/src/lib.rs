// SPDX-License-Identifier: Apache-2.0
//! Usage metering types shared by every producer and the controller (P20.1).
//!
//! The crate does no I/O: a producer passes in the [`UsageSink`] and the [`Clock`].

mod counter;
mod event;
mod flush;
mod id;
pub mod metrics;
mod unit;

pub use counter::Counters;
pub use event::{
    InstanceId, Kind, OrgId, OutputLabel, Producer, ProducerKind, RequestClass, Subject, TableId,
    Timestamp, UsageEvent,
};
pub use flush::{
    Clock, FlushReport, Flusher, Refusal, RefusalReason, SinkError, SystemClock, UsageSink,
    until_next_window,
};
pub use id::{P20_NAMESPACE, requests_id, storage_id, view_refresh_id};
pub use unit::Unit;
