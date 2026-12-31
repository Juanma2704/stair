// SPDX-License-Identifier: Apache-2.0
//! Poll loop for one task reading one stream through [`stair_log::LogRead`]: dispatch, local
//! pending set, flush cadence and reopen. No backend client, no offset store, no commit path.
//!
//! Binding: `obsidian/stair/phases/phase-2/PHASE2_P2.4B_CONSUMER.md`.

#![warn(missing_docs)]

mod config;
mod consumer;
mod handler;
mod pending;

#[cfg(feature = "test-util")]
mod fake;

pub use config::{Assignment, ColdStart, ConfigError, LoopConfig};
pub use consumer::{ConsumerLoop, LoopError};
pub use handler::MessageHandler;
pub use pending::Pending;

#[cfg(feature = "test-util")]
pub use fake::{FakeError, FakeHandler, FakeOutcome, ScriptStep, ScriptedLog, scripted_record};

#[cfg(all(test, feature = "test-util"))]
mod loop_tests;
