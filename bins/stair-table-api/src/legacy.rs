// SPDX-License-Identifier: Apache-2.0
//! RN3: names written before the rename that clients and the integration layer still send. Read-only: nothing
//! here is ever written, and each legacy prefix is accepted only as the kind it always was.

pub(crate) const SERVICE_PREFIX: &str = "cosmos-svc.";
pub(crate) const GLOBAL_PREFIX: &str = "cosmos-svc-global.";
pub(crate) const TOKEN_HEADER: &str = "cosmos-token";
pub(crate) const SCHEMA_REVISION_HEADER: &str = "cosmos-schema-revision";
