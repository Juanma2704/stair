// SPDX-License-Identifier: Apache-2.0
//! The Table API wire contract (P19.1 D10): error codes, retry classes, header names, operators,
//! and the JSON shapes of describe, the function list, statements, Lake write outcomes, `whoami`
//! and errors. Depends on `serde` only, so the SDK core can build it for Wasm.

/// `Serialize` through `as_str` and `Deserialize` through `parse`, for enums whose wire strings a
/// derive cannot write. `open`: `parse` reads any string (PD16). `closed`: an unknown string fails.
macro_rules! text_serde {
    ($ty:ty, open) => {
        text_serde!(@serialize $ty);
        impl<'de> serde::Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = <String as serde::Deserialize>::deserialize(deserializer)?;
                Ok(Self::parse(&text))
            }
        }
    };
    ($ty:ty, closed) => {
        text_serde!(@serialize $ty);
        impl<'de> serde::Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = <String as serde::Deserialize>::deserialize(deserializer)?;
                Self::parse(&text).ok_or_else(|| {
                    serde::de::Error::invalid_value(
                        serde::de::Unexpected::Str(&text),
                        &stringify!($ty),
                    )
                })
            }
        }
    };
    (@serialize $ty:ty) => {
        impl serde::Serialize for $ty {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }
    };
}

mod describe;
mod error;
mod function;
mod function_allow;
pub mod header;
mod lake;
mod operator;
mod server;
mod statement;

pub use describe::{
    ColumnType, Describe, DescribeLimits, DescribedColumn, Lookup, Operations, ReadOperations,
    TableKind, UpsertOperation, Warning, WriteMode,
};
pub use error::{
    DEPLOY_REFUSED_PREFIX, ErrorBody, ErrorCode, INSTANCE_BOUND_PREFIX, INSTANCE_OVER_LIMIT_PREFIX,
    RetryClass,
};
pub use function::{FunctionDescription, FunctionParam, FunctionReturns, ReturnColumn, Volatility};
pub use function_allow::{FUNCTION_ALLOWLIST, KEYWORD_CALLS, REG_TYPES, function_allowed};
pub use lake::{APPENDED, LakeRowOutcome};
pub use operator::Operator;
pub use server::{Feature, ServerFacts, ServerLimits, WhoamiCommon};
pub use statement::{
    Engine, Manifest, ParamType, StatementColumn, StatementParam, StatementReply, StatementRequest,
    StatementRows, StatementSchema, StatementSource, StatementStatus,
};
