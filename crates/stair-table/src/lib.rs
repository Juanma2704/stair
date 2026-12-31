// SPDX-License-Identifier: Apache-2.0
//! Stair Table domain types, errors, position token and idempotency hash.

mod authz;
mod describe;
mod directory;
mod error;
mod front;
mod function;
mod function_list;
mod gate;
mod idem;
mod instant;
mod lake;
mod lake_read;
mod logs;
mod metrics;
mod model;
mod operational;
mod orgdb;
mod query;
mod read;
mod route;
mod scheduled;
mod schema;
mod service;
mod statement;
mod token;
mod view_columns;

pub use authz::{
    ApiKey, Authz, CreateKeyError, CreatorState, Gate, KeyAuthority, ManagedKey, NewSourceWriter,
    OrgAuthority, SourceId, SourceStanding, SourceWriterRow, timed_authority, timed_gate,
};
pub use describe::{DescribedColumn, TableDescription, TableSummary};
pub use directory::TableDirectory;
pub use error::{
    DeclField, Feature, NotReadyReason, QueryFault, RecordFault, Refusal, RetryClass, TableError,
    TailLostReason, Unsupported,
};
pub use front::{FrontForm, FrontQuery, FrontRefusal, FrontType, front_comparable, front_query};
pub use function::{
    ArgInput, Called, FunctionDef, FunctionOutcome, FunctionParam, FunctionReply, FunctionRequest,
    FunctionReturns,
};
pub use gate::{
    Privilege, function_refusal, kernel_failed, kernel_unavailable, log_decision, refusal,
    table_object,
};
pub use idem::{
    CanonicalRequest, IdempotencyKey, RequestHash, ResultShape, WriteKind, request_hash,
};
pub use lake::LakeRowOutcome;
pub use lake_read::{
    AnswerMemory, AnswerRoom, LakeColumnInfo, LakeEngine, LakePage, LakeSelect, LakeStatement,
    StatementRows, render_lake_select,
};
pub use logs::ChangeLogs;
pub use metrics::init as init_metrics;
pub use model::{
    ColumnDecl, ColumnName, LakeProducer, OnDuplicate, OrgId, OrgRole, PgRelation, PhysicalTableId,
    Principal, ReadReply, ReadRequest, ResolvedTable, Right, Row, Scalar, SecretRef, SnapshotRef,
    TableKind, TableName, TableShape, TokenRole, Via, WriteOp, WriteRequest, WriterId,
};
#[cfg(feature = "panic-hook")]
pub use operational::panic_hook;
pub use operational::{OperationalReply, write_operational};
pub use orgdb::{OrgDatabases, OrgDbSecrets, OrgSession, TxnMode, TxnRetry};
pub use query::{
    BoundQuery, Bounds, CmpKind, Expr, IsValue, Logic, NonEmptyFilter, Nulls, Op, OrderItem, Page,
    Query, SelectItem, bind, bind_function,
};
pub use read::{read_lake, read_table};
pub use route::{Capabilities, Method, RouteRequest, capabilities, check, column_operators};
pub use scheduled::{CallEnd, ScheduledCall, run_scheduled};
pub use schema::check_rows;
pub use service::{FrontAnswer, FrontError, TableService, WriteReply};
pub use stair_bridge::schedule::{
    Cancel, Run, RunCause, RunError, RunErrorCode, RunFilter, RunKind, RunStatus, Slot, SlotKey,
    SlotState, ViewRun, ViewStatus,
};
pub use stair_bridge::{KeyId, LogicalType};
pub use stair_codec::{TableId, WriteMode};
pub use stair_rt::{AuthMode, AuthModeError};
pub use statement::{
    Engine, ParamType, Stated, StatementColumn, StatementParam, StatementReply, StatementRequest,
    StatementSource,
};
pub use token::{LogFormat, MAX_TOKEN_BYTES, PositionToken};
pub use view_columns::{EngineViewColumns, ViewColumns};
