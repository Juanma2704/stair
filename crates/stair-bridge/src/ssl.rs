// SPDX-License-Identifier: Apache-2.0
//! TLS policy shared by RisingWave pgwire and serving Postgres.

use serde::{Deserialize, Serialize};

/// TLS policy. Stair default is [`SslMode::Disabled`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum SslMode {
    /// No TLS (`NoTls`). The only path v1 live tests exercise.
    #[default]
    Disabled,
    /// Prefer TLS; not implemented (connect returns a config error).
    Preferred,
    /// Require TLS. Serving Postgres implements this; RisingWave pgwire does not.
    Required,
    /// Verify CA; not implemented in v1 (connect returns a config error).
    #[serde(rename = "verify-ca")]
    VerifyCa,
    /// Verify CA and hostname; not implemented in v1 (connect returns a config error).
    #[serde(rename = "verify-full")]
    VerifyFull,
}
