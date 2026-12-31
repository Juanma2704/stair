// SPDX-License-Identifier: Apache-2.0
//! Stream domain model: [`Event`], [`DataPoint`], and series identity.
//!
//! The crate is the wire contract and nothing else — no Kafka client, no poll
//! loop, no Ingest / Sink body. SQL type inference lives behind the
//! `sql-types` feature and must not appear in `stair-bridge`. Entity identity lives
//! in tags, never a privileged field on [`Event`]. `series_id` is catalog
//! grain, derived at call sites via [`resolve_series_id`].
//!
//! Decode is [`Event::from_msg`]. An event and its row carry no time; this
//! crate never reads a clock. Encode is `impl Serialize` for [`Event`] and
//! [`DataPoint`].
//!
//! Binding: `impl/phases/phase-2/PHASE2_P2.4C_STREAM.md`.
//!
//! ```
//! use stair_stream::Event;
//! use serde_json::json;
//!
//! # fn main() -> Result<(), stair_stream::DecodeError> {
//! let event = Event::from_msg(json!({"event_id": "temp", "value": 21.5}))?;
//! assert_eq!(event.event_id, "temp");
//! # Ok(())
//! # }
//! ```

#![warn(missing_docs)]

mod codec;
#[cfg(feature = "crypto")]
mod crypto;
mod event;
#[cfg(feature = "sql-types")]
mod infer;
mod point;
mod series;

pub use codec::DecodeError;
#[cfg(feature = "crypto")]
pub use crypto::{
    Aad, EncryptError, EnvelopeRef, FieldCipher, FieldReader, KeyLoadError, ReadError,
};
pub use event::{Event, entity_key};
#[cfg(feature = "sql-types")]
pub use infer::{FieldType, InferError, columns_for};
pub use point::{DataPoint, Field, table_name_for};
pub use series::{SeriesError, SeriesId, resolve_series_id, series_key_tags_for};
