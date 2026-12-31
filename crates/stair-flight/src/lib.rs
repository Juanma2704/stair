// SPDX-License-Identifier: Apache-2.0
//! Arrow Flight SQL protocol in front of the P5.1 query seam.
//!
//! Binding: `impl/phases/phase-5/PHASE5_P5.2_FLIGHT_SQL.md`.

#![warn(missing_docs)]

mod authz;
mod error;
mod header;
mod keep_alive;
mod metrics;
mod service;
mod ticket;

pub use authz::{AllowAll, Authorizer, AuthzError};
pub use metrics::init as init_metrics;
pub use service::StairFlightService;
