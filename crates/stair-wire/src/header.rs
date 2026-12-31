// SPDX-License-Identifier: Apache-2.0
//! Header names in canonical case. The server compares them ignoring ASCII case.

pub const AUTHORIZATION: &str = "Authorization";
/// The scheme prefix of an `Authorization` value, with its trailing space.
pub const BEARER: &str = "Bearer ";
pub const IDEMPOTENCY_KEY: &str = "Idempotency-Key";
pub const SCHEMA_REVISION: &str = "Stair-Schema-Revision";
pub const POSITION_TOKEN: &str = "Stair-Token";
pub const WARNING: &str = "Stair-Warning";
pub const PREFER: &str = "Prefer";
pub const PREFERENCE_APPLIED: &str = "Preference-Applied";
pub const CONTENT_RANGE: &str = "Content-Range";
pub const LINK: &str = "Link";
pub const RETRY_AFTER: &str = "Retry-After";
