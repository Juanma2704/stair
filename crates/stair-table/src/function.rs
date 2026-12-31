// SPDX-License-Identifier: Apache-2.0
//! Calls of declared SQL functions (P12.32 D-SF4 to D-SF10).
//!
//! One transaction per call. It reads the function's shape from `pg_proc` inside that
//! transaction, decodes the arguments against it, and runs a named-argument call. A `POST`
//! to a volatile function reruns in a read-write transaction under the deadlock rerun and
//! the idempotency claim of an Operational write.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::Value;
use stair_bridge::provision::server_message;
use stair_bridge::table_sql::{
    FunctionArg, FunctionRef, Isolation, Select, Source, Volatility, render_claim_request,
    render_function_catalog, render_function_scalar, render_function_void, render_select,
    render_store_result,
};
use stair_bridge::{LogicalType, ObjectName, PgSession, WriteError};
use stair_rt::catch_unwind_async;

use crate::authz::Gate;
use crate::error::{QueryFault, RecordFault, Refusal, TableError, invalid_record};
use crate::idem::{IdempotencyKey, function_hash};
use crate::model::{ColumnDecl, ColumnName, OrgId, PgRelation, Principal, Scalar, SecretRef};
use crate::operational::{
    TxnFault, classify, lost, number, replay, roll_back, run_with_deadlock_rerun,
};
use crate::orgdb::{OrgDatabases, OrgSession};
use crate::query::{Bounds, Query, bind_function, conjunction, type_token};
use crate::service::bare;

/// A parameter of a declared function, as `pg_proc` holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FunctionParam {
    pub name: String,
    pub ty: LogicalType,
    pub has_default: bool,
}

/// How a declared function answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FunctionReturns {
    Scalar(LogicalType),
    Rows(Vec<ColumnDecl>),
    Void,
}

/// A declared function, read from `pg_proc` inside the call's own transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FunctionDef {
    pub name: String,
    pub params: Vec<FunctionParam>,
    pub returns: FunctionReturns,
    pub volatility: Volatility,
    /// The relations of synced tables that the body writes or whose rows it locks, in the
    /// order of their names (P12.48 PD9).
    pub locks: Vec<PgRelation>,
}

/// An argument as the route received it: a JSON body value, or a query-string text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArgInput {
    Json(Value),
    Text(String),
}

pub struct FunctionRequest {
    pub org: OrgId,
    pub org_db_secret_ref: SecretRef,
    pub name: String,
    /// `GET`: the call runs read-only whatever the function's volatility.
    pub read_only_method: bool,
    pub args: Vec<(String, ArgInput)>,
    /// Result filters over the rows of a function that returns rows.
    pub query: Query,
    pub principal: Principal,
    pub idempotency_key: Option<IdempotencyKey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FunctionReply {
    Rows {
        body: String,
        rows: u64,
        offset: u64,
        more: bool,
    },
    Scalar {
        body: String,
    },
    NoContent,
}

/// What one call answered, and whether it was answered from a stored `Idempotency-Key` result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FunctionOutcome {
    pub reply: FunctionReply,
    pub replayed: bool,
}

/// What one call answered, and what the execution log needs to record it (P21.1).
#[derive(Debug)]
pub struct Called {
    pub result: Result<FunctionOutcome, Refusal>,
    /// The definition was read and the permission check passed.
    pub admitted: bool,
    /// SQLSTATE of the failing statement, when the database named one.
    pub sqlstate: Option<String>,
}

/// What a call leaves for [`Called`]. It outlives the work, so a timed-out or panicked
/// call still says whether it was admitted.
#[derive(Default)]
pub(crate) struct Trace {
    admitted: AtomicBool,
    sqlstate: Mutex<Option<String>>,
}

impl Trace {
    fn set_sqlstate(&self, sqlstate: Option<&str>) {
        // A driver error that is not the database's has an empty SQLSTATE.
        let named = sqlstate.filter(|sqlstate| !sqlstate.is_empty());
        *self.sqlstate.lock().unwrap_or_else(PoisonError::into_inner) = named.map(str::to_owned);
    }

    pub(crate) fn sqlstate(&self) -> Option<String> {
        self.sqlstate
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

macro_rules! text_like {
    () => {
        LogicalType::Text | LogicalType::Varchar | LogicalType::Timestamp | LogicalType::Timestamptz
    };
}

/// Decodes one argument as strictly as its declared type allows. The JSON body takes a
/// number in range, a boolean or a string; the query string takes text that parses.
/// Timestamps pass as text: Postgres reads them, and `22007`/`22008` answer as a bad type.
pub(crate) fn decode_arg(input: &ArgInput, ty: LogicalType) -> Result<Scalar, TableError> {
    let scalar = match input {
        ArgInput::Json(Value::Null) => Some(Scalar::Null),
        ArgInput::Json(value) => decode_json(value, ty),
        ArgInput::Text(text) => decode_text(text, ty),
    };
    scalar.ok_or_else(|| invalid_record(None, RecordFault::BadType))
}

fn decode_json(value: &Value, ty: LogicalType) -> Option<Scalar> {
    match (ty, value) {
        (LogicalType::Integer, Value::Number(n)) => {
            let n = n.as_i64().filter(|n| i32::try_from(*n).is_ok())?;
            Some(Scalar::Number(n.to_string()))
        }
        (LogicalType::BigInt, Value::Number(n)) => Some(Scalar::Number(n.as_i64()?.to_string())),
        (LogicalType::DoublePrecision, Value::Number(n)) => {
            n.as_f64().filter(|n| n.is_finite())?;
            Some(Scalar::Number(n.to_string()))
        }
        // `jsonb` stores a non-finite double as one of these texts (P12.46 B-3).
        (LogicalType::DoublePrecision, Value::String(text))
            if matches!(text.as_str(), "NaN" | "Infinity" | "-Infinity") =>
        {
            Some(Scalar::Number(text.clone()))
        }
        (LogicalType::Boolean, Value::Bool(flag)) => Some(Scalar::Bool(*flag)),
        (text_like!(), Value::String(text)) => Some(Scalar::Text(text.clone())),
        _ => None,
    }
}

fn decode_text(text: &str, ty: LogicalType) -> Option<Scalar> {
    match ty {
        LogicalType::Integer => text
            .parse::<i32>()
            .ok()
            .map(|n| Scalar::Number(n.to_string())),
        LogicalType::BigInt => text
            .parse::<i64>()
            .ok()
            .map(|n| Scalar::Number(n.to_string())),
        LogicalType::DoublePrecision => text
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite())
            .map(|_| Scalar::Number(text.to_owned())),
        LogicalType::Boolean => match text {
            "true" => Some(Scalar::Bool(true)),
            "false" => Some(Scalar::Bool(false)),
            _ => None,
        },
        text_like!() => Some(Scalar::Text(text.to_owned())),
        LogicalType::Bytea | LogicalType::Jsonb => None,
    }
}

/// The `pg_proc` rows of one function as a [`FunctionDef`]. A type the Table API does not
/// serve makes the function invisible, as an absent one.
pub(crate) fn parse_def(name: &str, rows: &[Vec<Option<String>>]) -> Option<FunctionDef> {
    let cell = |row: &Vec<Option<String>>, i: usize| row.get(i).cloned().flatten();
    let mut args = Vec::new();
    let mut columns = Vec::new();
    let mut ret = None;
    let mut locks = Vec::new();
    for row in rows {
        let kind = cell(row, 0)?;
        let ordinal: u32 = cell(row, 1)?.parse().ok()?;
        let (label, ty, flag) = (
            cell(row, 2),
            cell(row, 3)?,
            cell(row, 4).unwrap_or_default(),
        );
        match kind.as_str() {
            "arg" => args.push((ordinal, label?, function_type(&ty)?, flag == "true")),
            "col" => columns.push((ordinal, label?, function_type(&ty)?)),
            "ret" => {
                ret = Some((ty, Volatility::from_flag(&flag)?));
                if let Some(json) = cell(row, 5) {
                    let pairs: Vec<(String, String)> = serde_json::from_str(&json).ok()?;
                    locks = pairs
                        .into_iter()
                        .map(|(schema, table)| PgRelation { schema, table })
                        .collect();
                }
            }
            _ => return None,
        }
    }
    args.sort_by_key(|arg| arg.0);
    columns.sort_by_key(|column| column.0);
    locks.sort();
    let (ret_type, volatility) = ret?;
    let returns = if !columns.is_empty() {
        FunctionReturns::Rows(
            columns
                .into_iter()
                .map(|(_, name, ty)| ColumnDecl {
                    name: ColumnName::new(name),
                    data_type: type_token(ty).to_owned(),
                    nullable: true,
                    column_id: 0,
                })
                .collect(),
        )
    } else if ret_type == "void" {
        FunctionReturns::Void
    } else {
        FunctionReturns::Scalar(function_type(&ret_type)?)
    };
    Some(FunctionDef {
        name: name.to_owned(),
        params: args
            .into_iter()
            .map(|(_, name, ty, has_default)| FunctionParam {
                name,
                ty,
                has_default,
            })
            .collect(),
        returns,
        volatility,
        locks,
    })
}

/// `format_type` names of the eight function types (D-SF1).
fn function_type(name: &str) -> Option<LogicalType> {
    match name {
        "bigint" => Some(LogicalType::BigInt),
        "integer" => Some(LogicalType::Integer),
        "double precision" => Some(LogicalType::DoublePrecision),
        "boolean" => Some(LogicalType::Boolean),
        "text" => Some(LogicalType::Text),
        "character varying" => Some(LogicalType::Varchar),
        "timestamp without time zone" => Some(LogicalType::Timestamp),
        "timestamp with time zone" => Some(LogicalType::Timestamptz),
        _ => None,
    }
}

pub(crate) struct Decoded {
    name: String,
    value: Scalar,
    ty: LogicalType,
}

/// Why the supplied arguments do not fit a function.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArgumentFault {
    /// An unknown or repeated name.
    Unknown,
    /// A required parameter was not supplied.
    Missing,
    /// A value does not fit its parameter's type.
    BadValue,
}

/// The route's answers: a name that does not fit is no such function (`PGRST202`), a bad value
/// is a bad type.
impl From<ArgumentFault> for TableError {
    fn from(fault: ArgumentFault) -> Self {
        match fault {
            ArgumentFault::Unknown | ArgumentFault::Missing => Self::FunctionNotFound,
            ArgumentFault::BadValue => invalid_record(None, RecordFault::BadType),
        }
    }
}

/// Each supplied argument against the parameter of its name, before the call.
pub(crate) fn decode_args(
    def: &FunctionDef,
    supplied: &[(String, ArgInput)],
) -> Result<Vec<Decoded>, ArgumentFault> {
    let mut decoded: Vec<Decoded> = Vec::new();
    for (name, input) in supplied {
        let param = def
            .params
            .iter()
            .find(|param| param.name == *name)
            .filter(|_| decoded.iter().all(|seen| seen.name != *name))
            .ok_or(ArgumentFault::Unknown)?;
        decoded.push(Decoded {
            name: name.clone(),
            value: decode_arg(input, param.ty).map_err(|_| ArgumentFault::BadValue)?,
            ty: param.ty,
        });
    }
    let missing = def
        .params
        .iter()
        .any(|param| !param.has_default && decoded.iter().all(|arg| arg.name != param.name));
    if missing {
        return Err(ArgumentFault::Missing);
    }
    Ok(decoded)
}

fn has_terms(query: &Query) -> bool {
    *query != Query::empty()
}

fn value_text(value: &Scalar) -> Option<String> {
    match value {
        Scalar::Null => None,
        Scalar::Bool(flag) => Some(flag.to_string()),
        Scalar::Number(text) | Scalar::Text(text) => Some(text.clone()),
    }
}

pub(crate) async fn call(
    orgs: &OrgDatabases,
    bounds: &Bounds,
    request: &FunctionRequest,
) -> Called {
    let commit_sent = AtomicBool::new(false);
    let trace = Trace::default();
    let work = run_with_deadlock_rerun(bounds, || {
        attempt(orgs, bounds, request, &commit_sent, &trace)
    });
    let result = match catch_unwind_async(tokio::time::timeout(bounds.request_timeout, work)).await
    {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) | Err(_) => Err(lost(commit_sent.load(Ordering::SeqCst), bounds)),
    };
    Called {
        result: result.map_err(bare),
        admitted: trace.admitted.into_inner(),
        sqlstate: trace
            .sqlstate
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner),
    }
}

/// How a call ended: a read-write call commits, anything else only ends its transaction.
enum Done {
    Write(FunctionOutcome),
    NoWrite(FunctionOutcome),
}

async fn attempt(
    orgs: &OrgDatabases,
    bounds: &Bounds,
    request: &FunctionRequest,
    commit_sent: &AtomicBool,
    trace: &Trace,
) -> Result<FunctionOutcome, TxnFault> {
    // A rerun after a deadlock reports its own failure, not the earlier one.
    trace.set_sqlstate(None);
    let mut lease = orgs
        .session_for_org(
            &request.org,
            &request.org_db_secret_ref,
            &request.principal,
            bounds,
        )
        .await
        .map_err(TxnFault::Refused)?;
    let gate = orgs.enforced().then(|| Arc::clone(&orgs.gate));
    match execute(&mut lease, bounds, request, gate.as_deref(), trace).await {
        Ok(Done::Write(reply)) => {
            #[cfg(feature = "panic-hook")]
            crate::operational::panic_hook::fire(
                crate::operational::panic_hook::Point::BeforeCommit,
            );
            commit_sent.store(true, Ordering::SeqCst);
            match lease.db().commit().await {
                Ok(_) => {
                    #[cfg(feature = "panic-hook")]
                    crate::operational::panic_hook::fire(
                        crate::operational::panic_hook::Point::AfterCommit,
                    );
                    lease.release();
                    Ok(reply)
                }
                Err(error) => {
                    trace.set_sqlstate(Some(error.sqlstate()));
                    Err(classify(error.sqlstate(), true, bounds))
                }
            }
        }
        Ok(Done::NoWrite(reply)) => {
            roll_back(lease).await;
            Ok(reply)
        }
        Err(fault) => {
            roll_back(lease).await;
            Err(fault)
        }
    }
}

/// A statement of the call failed before `COMMIT`.
fn call_fault(error: &WriteError, bounds: &Bounds, trace: &Trace) -> TxnFault {
    trace.set_sqlstate(Some(error.sqlstate()));
    statement_fault(error.sqlstate(), server_message(error), bounds)
}

/// `P0001` is a body's `stair_util.fail`: the caller gets its message (D-SF9).
fn statement_fault(sqlstate: &str, message: Option<String>, bounds: &Bounds) -> TxnFault {
    if sqlstate == "P0001" {
        return TxnFault::Refused(TableError::FunctionFailed {
            message: message.unwrap_or_default(),
        });
    }
    classify(sqlstate, false, bounds)
}

pub(crate) async fn read_def(
    db: &mut PgSession,
    name: &str,
    bounds: &Bounds,
    trace: &Trace,
) -> Result<FunctionDef, TxnFault> {
    let rows = db
        .query_statement_rows(&render_function_catalog(name))
        .await
        .map_err(|error| call_fault(&error, bounds, trace))?;
    parse_def(name, &rows).ok_or(TxnFault::Refused(TableError::FunctionNotFound))
}

/// Begins the transaction, reads the definition, and runs the call. A `GET` is `READ ONLY`.
/// A `POST` begins read-write, because the volatility is unknown until the catalog is read,
/// and turns read-only there for a function that is not volatile (PD4). A call that writes
/// restarts its transaction only when it has to wait for a synced table (P12.48 E4).
async fn execute(
    lease: &mut OrgSession,
    bounds: &Bounds,
    request: &FunctionRequest,
    gate: Option<&dyn Gate>,
    trace: &Trace,
) -> Result<Done, TxnFault> {
    let refused = |error: WriteError| call_fault(&error, bounds, trace);
    if request.read_only_method {
        lease
            .db()
            .begin_read_only(bounds.statement_timeout_ms)
            .await
    } else {
        lease
            .db()
            .begin_with(Isolation::ReadCommitted, bounds.statement_timeout_ms)
            .await
    }
    .map_err(refused)?;
    let mut def = read_def(lease.db(), &request.name, bounds, trace).await?;
    let writes = !request.read_only_method && def.volatility == Volatility::Volatile;
    if !writes && !request.read_only_method {
        lease.db().set_read_only().await.map_err(refused)?;
    }
    let mut place = None;
    // Whether the transaction that read `def` is still open: a wait for a lock rolls it back.
    let mut open = true;
    let args = loop {
        if !open {
            lease
                .db()
                .begin_with(Isolation::ReadCommitted, bounds.statement_timeout_ms)
                .await
                .map_err(refused)?;
            def = read_def(lease.db(), &request.name, bounds, trace).await?;
        }
        if let Some(gate) = gate {
            gate.function(lease.db(), &request.org, &request.name, &request.principal)
                .await
                .map_err(TxnFault::Refused)?;
        }
        trace.admitted.store(true, Ordering::SeqCst);
        let args =
            decode_args(&def, &request.args).map_err(|fault| TxnFault::Refused(fault.into()))?;
        let rows_def = matches!(def.returns, FunctionReturns::Rows(_));
        if has_terms(&request.query) && (writes || !rows_def) {
            return Err(TxnFault::Refused(TableError::InvalidQuery {
                fault: QueryFault::NotFilterable,
            }));
        }
        // Only a call that writes can write or lock a row. The others ask for nothing.
        if !writes
            || lease
                .lock_for_write(&def.locks, &mut place)
                .await
                .map_err(refused)?
        {
            break args;
        }
        open = false;
    };
    let db = lease.db();
    let reply = if writes {
        run_write(db, bounds, request, &def, &args, trace).await?
    } else {
        FunctionOutcome {
            reply: run(db, bounds, request, &def, &args, trace).await?,
            replayed: false,
        }
    };
    Ok(if writes {
        Done::Write(reply)
    } else {
        Done::NoWrite(reply)
    })
}

/// The call of a read-write transaction: the idempotency claim around it (D-SF6).
async fn run_write(
    db: &mut PgSession,
    bounds: &Bounds,
    request: &FunctionRequest,
    def: &FunctionDef,
    args: &[Decoded],
    trace: &Trace,
) -> Result<FunctionOutcome, TxnFault> {
    let fresh = |reply| FunctionOutcome {
        reply,
        replayed: false,
    };
    let Some(key) = request.idempotency_key.as_ref() else {
        return run(db, bounds, request, def, args, trace).await.map(fresh);
    };
    let supplied: Vec<(String, Scalar)> = args
        .iter()
        .map(|arg| (arg.name.clone(), arg.value.clone()))
        .collect();
    let hash = function_hash(&def.name, &supplied);
    let principal = &request.principal;
    let claim = render_claim_request(&principal.principal, "", key.as_str(), &hash.to_hex());
    let claimed = db
        .execute_statement(&claim)
        .await
        .map_err(|error| call_fault(&error, bounds, trace))?;
    if claimed == 0 {
        let stored = replay(db, key, principal, &hash, bounds).await?;
        return Ok(FunctionOutcome {
            reply: replayed(def, stored.rows, stored.body),
            replayed: true,
        });
    }
    let reply = run(db, bounds, request, def, args, trace).await?;
    let (rows, body) = stored_parts(&reply);
    let store = render_store_result(&principal.principal, "", key.as_str(), rows, None, body);
    db.execute_statement(&store)
        .await
        .map_err(|error| call_fault(&error, bounds, trace))?;
    Ok(fresh(reply))
}

fn stored_parts(reply: &FunctionReply) -> (u64, Option<&str>) {
    match reply {
        FunctionReply::Rows { body, rows, .. } => (*rows, Some(body)),
        FunctionReply::Scalar { body } => (1, Some(body)),
        FunctionReply::NoContent => (0, None),
    }
}

fn replayed(def: &FunctionDef, rows: u64, body: Option<String>) -> FunctionReply {
    match def.returns {
        FunctionReturns::Rows(_) => FunctionReply::Rows {
            body: body.unwrap_or_else(|| "[]".to_owned()),
            rows,
            offset: 0,
            more: false,
        },
        FunctionReturns::Scalar(_) => FunctionReply::Scalar {
            body: body.unwrap_or_else(|| "null".to_owned()),
        },
        FunctionReturns::Void => FunctionReply::NoContent,
    }
}

pub(crate) async fn run(
    db: &mut PgSession,
    bounds: &Bounds,
    request: &FunctionRequest,
    def: &FunctionDef,
    args: &[Decoded],
    trace: &Trace,
) -> Result<FunctionReply, TxnFault> {
    let fail = |error: WriteError| call_fault(&error, bounds, trace);
    let texts: Vec<Option<String>> = args.iter().map(|arg| value_text(&arg.value)).collect();
    let call_args: Vec<FunctionArg<'_>> = args
        .iter()
        .zip(&texts)
        .map(|(arg, text)| FunctionArg {
            name: &arg.name,
            value: text.as_deref(),
            ty: arg.ty,
        })
        .collect();
    let name = ObjectName::new(&request.name);
    let call = FunctionRef {
        name: &name,
        args: &call_args,
    };
    match &def.returns {
        FunctionReturns::Void => {
            db.execute_statement(&render_function_void(&call))
                .await
                .map_err(fail)?;
            Ok(FunctionReply::NoContent)
        }
        FunctionReturns::Scalar(_) => {
            let cells = db
                .query_row_text(&render_function_scalar(&call))
                .await
                .map_err(fail)?;
            let body = cells.into_iter().next().flatten();
            Ok(FunctionReply::Scalar {
                body: body.unwrap_or_else(|| "null".to_owned()),
            })
        }
        FunctionReturns::Rows(columns) => run_rows(db, bounds, request, columns, call, trace).await,
    }
}

async fn run_rows(
    db: &mut PgSession,
    bounds: &Bounds,
    request: &FunctionRequest,
    columns: &[ColumnDecl],
    call: FunctionRef<'_>,
    trace: &Trace,
) -> Result<FunctionReply, TxnFault> {
    let bound = bind_function(&request.query, columns, bounds).map_err(TxnFault::Refused)?;
    let filter = conjunction(bound.filter.clone());
    let statement = render_select(&Select {
        source: Source::Function(call),
        projection: &bound.projection,
        filter: Some(&filter),
        order: &bound.order,
        limit: bound.limit,
        offset: bound.offset,
    });
    let cells = db
        .query_row_text(&statement)
        .await
        .map_err(|error| call_fault(&error, bounds, trace))?;
    let fetched = number(cells.get(1)).ok_or_else(|| TxnFault::Refused(lost(false, bounds)))?;
    let body = cells
        .get(2)
        .cloned()
        .flatten()
        .unwrap_or_else(|| "[]".to_owned());
    // Without a `limit` of the caller's, more rows than `max_rows` is an error, not a page.
    if request.query.page.limit.is_none() && fetched > bounds.max_rows {
        return Err(TxnFault::Refused(TableError::InvalidQuery {
            fault: QueryFault::LimitExceeded {
                limit: "max_rows".to_owned(),
                n: bounds.max_rows,
            },
        }));
    }
    let page_bound = bound.limit.map_or(u64::MAX, |limit| limit as u64);
    Ok(FunctionReply::Rows {
        body,
        rows: fetched.min(page_bound),
        offset: request.query.page.offset,
        more: page_bound > 0 && fetched > page_bound,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn row(cells: [&str; 5]) -> Vec<Option<String>> {
        cells
            .iter()
            .map(|cell| (!cell.is_empty()).then(|| (*cell).to_owned()))
            .collect()
    }

    #[test]
    fn parses_a_table_function_with_a_default_and_volatility() {
        let rows = [
            row(["arg", "2", "since", "timestamp with time zone", "true"]),
            row(["arg", "1", "customer", "text", "false"]),
            row(["col", "4", "status", "text", ""]),
            row(["col", "3", "id", "bigint", ""]),
            row(["ret", "0", "", "record", "s"]),
        ];

        let def = parse_def("open_orders", &rows).expect("visible");

        assert_eq!(def.volatility, Volatility::Stable);
        assert_eq!(
            def.params,
            [
                FunctionParam {
                    name: "customer".into(),
                    ty: LogicalType::Text,
                    has_default: false
                },
                FunctionParam {
                    name: "since".into(),
                    ty: LogicalType::Timestamptz,
                    has_default: true
                },
            ]
        );
        let FunctionReturns::Rows(columns) = def.returns else {
            panic!("rows")
        };
        let names: Vec<_> = columns
            .iter()
            .map(|c| (c.name.as_str(), c.data_type.as_str()))
            .collect();
        assert_eq!(names, [("id", "bigint"), ("status", "text")]);
    }

    #[test]
    fn parses_scalar_void_and_hides_a_type_it_does_not_serve() {
        let scalar = [row(["ret", "0", "", "double precision", "i"])];
        let def = parse_def("f", &scalar).expect("scalar");
        assert_eq!(
            def.returns,
            FunctionReturns::Scalar(LogicalType::DoublePrecision)
        );
        assert_eq!(def.volatility, Volatility::Immutable);
        let void = [row(["ret", "0", "", "void", "v"])];
        assert_eq!(
            parse_def("f", &void).expect("void").returns,
            FunctionReturns::Void
        );
        for hidden in [
            [row(["ret", "0", "", "bytea", "v"])].to_vec(),
            [
                row(["arg", "1", "a", "jsonb", "false"]),
                row(["ret", "0", "", "void", "v"]),
            ]
            .to_vec(),
            [
                row(["col", "1", "a", "numeric", ""]),
                row(["ret", "0", "", "record", "v"]),
            ]
            .to_vec(),
            Vec::new(),
        ] {
            assert!(parse_def("f", &hidden).is_none(), "{hidden:?}");
        }
    }

    #[test]
    fn waiting_place_the_locks_of_a_function_are_read_in_the_order_of_names() {
        let mut ret = row(["ret", "0", "", "void", "v"]);
        let locks = |ret: &Vec<Option<String>>| {
            let def = parse_def("f", std::slice::from_ref(ret)).expect("visible");
            def.locks
                .into_iter()
                .map(|r| (r.schema, r.table))
                .collect::<Vec<_>>()
        };
        assert!(locks(&ret).is_empty(), "no sixth cell");
        ret.push(Some(r#"[["public", "b"], ["public", "a"]]"#.to_owned()));
        assert_eq!(
            locks(&ret),
            [("public".into(), "a".into()), ("public".into(), "b".into())]
        );
        ret[5] = Some("[\"public\"]".to_owned());
        assert!(parse_def("f", &[ret]).is_none(), "not pairs");
    }

    #[test]
    fn json_arguments_decode_strictly() {
        let json = |value| decode_arg(&ArgInput::Json(value), LogicalType::BigInt);
        assert_eq!(json(json!(5)).unwrap(), Scalar::Number("5".into()));
        assert_eq!(json(json!(null)).unwrap(), Scalar::Null);
        for bad in [json!("5"), json!(5.5), json!(true), json!(u64::MAX)] {
            assert!(matches!(json(bad), Err(TableError::InvalidRecord { .. })));
        }
        let int = |value| decode_arg(&ArgInput::Json(value), LogicalType::Integer);
        assert!(int(json!(2_147_483_647)).is_ok());
        assert!(int(json!(2_147_483_648_i64)).is_err());
        let text = |value| decode_arg(&ArgInput::Json(value), LogicalType::Text);
        assert_eq!(text(json!("x")).unwrap(), Scalar::Text("x".into()));
        assert!(text(json!(1)).is_err());
        let flag = |value| decode_arg(&ArgInput::Json(value), LogicalType::Boolean);
        assert_eq!(flag(json!(false)).unwrap(), Scalar::Bool(false));
        assert!(flag(json!("false")).is_err());
        let double = |value| decode_arg(&ArgInput::Json(value), LogicalType::DoublePrecision);
        assert_eq!(double(json!(1.5)).unwrap(), Scalar::Number("1.5".into()));
        assert!(double(json!("1.5")).is_err());
    }

    #[test]
    fn text_arguments_parse_per_type() {
        let text = |value: &str, ty| decode_arg(&ArgInput::Text(value.into()), ty);
        assert_eq!(
            text("12", LogicalType::BigInt).unwrap(),
            Scalar::Number("12".into())
        );
        assert_eq!(
            text("true", LogicalType::Boolean).unwrap(),
            Scalar::Bool(true)
        );
        assert_eq!(
            text("a b", LogicalType::Varchar).unwrap(),
            Scalar::Text("a b".into())
        );
        assert_eq!(
            text("2026-01-01T00:00:00Z", LogicalType::Timestamptz).unwrap(),
            Scalar::Text("2026-01-01T00:00:00Z".into())
        );
        for (value, ty) in [
            ("x", LogicalType::BigInt),
            ("1.5", LogicalType::Integer),
            ("TRUE", LogicalType::Boolean),
            ("inf", LogicalType::DoublePrecision),
            ("3", LogicalType::Bytea),
        ] {
            assert!(text(value, ty).is_err(), "{value}");
        }
    }

    fn def(params: &[(&str, bool)]) -> FunctionDef {
        FunctionDef {
            name: "f".into(),
            params: params
                .iter()
                .map(|(name, has_default)| FunctionParam {
                    name: (*name).into(),
                    ty: LogicalType::Text,
                    has_default: *has_default,
                })
                .collect(),
            returns: FunctionReturns::Void,
            volatility: Volatility::Volatile,
            locks: Vec::new(),
        }
    }

    fn arg(name: &str) -> (String, ArgInput) {
        (name.into(), ArgInput::Text("x".into()))
    }

    #[test]
    fn arguments_must_match_the_parameters() {
        let f = def(&[("a", false), ("b", true)]);
        assert_eq!(decode_args(&f, &[arg("a")]).unwrap().len(), 1);
        assert_eq!(decode_args(&f, &[arg("a"), arg("b")]).unwrap().len(), 2);
        for (supplied, fault) in [
            (vec![], ArgumentFault::Missing),
            (vec![arg("b")], ArgumentFault::Missing),
            (vec![arg("a"), arg("z")], ArgumentFault::Unknown),
            (vec![arg("a"), arg("a")], ArgumentFault::Unknown),
        ] {
            assert_eq!(decode_args(&f, &supplied).err(), Some(fault));
            assert_eq!(TableError::from(fault), TableError::FunctionNotFound);
        }
        let bad = [("a".to_owned(), ArgInput::Json(json!(1)))];
        assert_eq!(decode_args(&f, &bad).err(), Some(ArgumentFault::BadValue));
        assert!(matches!(
            TableError::from(ArgumentFault::BadValue),
            TableError::InvalidRecord { .. }
        ));
    }

    #[test]
    fn scheduled_call_a_non_finite_double_decodes_from_its_stored_text() {
        let decode = |value, ty| decode_arg(&ArgInput::Json(value), ty);
        for text in ["NaN", "Infinity", "-Infinity"] {
            assert_eq!(
                decode(json!(text), LogicalType::DoublePrecision).unwrap(),
                Scalar::Number(text.into())
            );
            for ty in [LogicalType::BigInt, LogicalType::Integer] {
                assert!(decode(json!(text), ty).is_err(), "{text}");
            }
        }
        for text in ["nan", "inf", "+Infinity", "1.5", ""] {
            assert!(
                decode(json!(text), LogicalType::DoublePrecision).is_err(),
                "{text}"
            );
        }
    }

    #[test]
    fn p0001_is_function_failed_with_the_raised_message() {
        let bounds = Bounds::default();
        let TxnFault::Refused(error) =
            statement_fault("P0001", Some("out of stock".into()), &bounds)
        else {
            panic!("refused");
        };
        assert_eq!(
            error,
            TableError::FunctionFailed {
                message: "out of stock".into()
            }
        );
        assert_eq!(error.code(), "function_failed");
        assert_eq!(error.wire_code(), stair_wire::ErrorCode::FunctionFailed);
        assert_eq!(error.retry(), crate::error::RetryClass::No);

        assert!(matches!(
            statement_fault("40001", Some("x".into()), &bounds),
            TxnFault::Refused(error) if error == bounds.unavailable()
        ));
        assert!(matches!(
            statement_fault("23505", Some("x".into()), &bounds),
            TxnFault::Refused(TableError::Conflict)
        ));
    }

    #[test]
    fn a_replayed_reply_takes_the_shape_of_the_function() {
        let rows = FunctionDef {
            returns: FunctionReturns::Rows(Vec::new()),
            ..def(&[])
        };
        assert_eq!(
            replayed(&rows, 2, Some("[1,2]".into())),
            FunctionReply::Rows {
                body: "[1,2]".into(),
                rows: 2,
                offset: 0,
                more: false
            }
        );
        assert_eq!(replayed(&def(&[]), 0, None), FunctionReply::NoContent);
        let scalar = FunctionDef {
            returns: FunctionReturns::Scalar(LogicalType::Text),
            ..def(&[])
        };
        assert_eq!(
            replayed(&scalar, 1, None),
            FunctionReply::Scalar {
                body: "null".into()
            }
        );
    }
}
