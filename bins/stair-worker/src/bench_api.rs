// SPDX-License-Identifier: Apache-2.0
//! Criterion seam: `pub(crate)` parse without opening its module in production builds.

use serde_json::{Map, Value};
use stair_stream::Event;

use crate::sink::parse::parse_rw_row;

/// Republish-row parse. Panics on skip.
#[must_use]
pub fn parse_sink_event(row: &Map<String, Value>, org_id: &str) -> Event {
    let org = crate::task::OrgId::new(org_id);
    parse_rw_row(row, &org).unwrap_or_else(|skip| panic!("sink parse skip: {skip}"))
}
