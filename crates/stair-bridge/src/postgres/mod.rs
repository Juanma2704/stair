// SPDX-License-Identifier: Apache-2.0
//! Serving Postgres. Behind `postgres`. Prepared DML; not RisingWave pgwire.

pub mod app_login;
mod config;
pub mod dml;
mod error;
mod function;
mod key_index;
mod lead;
mod meta;
pub mod probe;
mod progress;
pub mod provision;
mod render;
pub mod schedule;
mod session;
mod stmt;
pub mod synced;
mod types;
mod write;

pub use config::{PgConfig, PgSchema};
pub use lead::{LeadCheck, SessionLead};
pub use meta::decode_stored_payload;
pub use provision::PgProvision;
pub use session::{
    BIND_VERSION, Cell, KeyId, MAX_PRINCIPAL_ID_BYTES, PgSession, RelationColumn, SessionBinding,
};
pub use write::{MetaMode, PgStore, PgWriter, SessionMode};

#[cfg(any(feature = "cdc", feature = "pglog"))]
pub(crate) use session::OPEN_LIMIT;

/// Table API statements: [`Statement`](table_sql::Statement) and the renderers
/// that build it. Namespaced because the crate root already has a RisingWave
/// `Statement`.
pub mod table_sql {
    pub use super::function::Volatility;
    pub use super::render::{
        CmpOp, FunctionArg, FunctionRef, IsTest, NullsOrder, OnConflict, OrderBy, Projection,
        Returning, Select, Source, Target, TypedColumn, Where, render_claim_request,
        render_delete_where, render_function_catalog, render_function_names,
        render_function_scalar, render_function_void, render_insert_rows, render_read_request,
        render_select, render_store_result, render_update,
    };
    pub use super::session::Isolation;
    pub use super::stmt::{Param, Statement};
}
