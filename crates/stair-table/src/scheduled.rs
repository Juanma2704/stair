// SPDX-License-Identifier: Apache-2.0
//! One attempt of a scheduled function run (P12.46 SA4, SA5, SA8).
//!
//! One transaction locks the run, asks the gate, runs the function and marks the run `success`,
//! so the function's writes and the mark commit together (SA-L1). The caller stores every other
//! end. A `detail` holds the text of `fail()` or a SQLSTATE, never another server message.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use stair_bridge::provision::org_db_secret;
use stair_bridge::schedule::{
    self, Attempt, AttemptEnd, Cancel, MAX_FUNCTION_ATTEMPTS, Run, RunError, RunErrorCode,
    RunFilter, SlotState,
};
use stair_bridge::table_sql::Isolation;
use stair_bridge::{PgSession, WriteError};
use stair_rt::catch_unwind_async;
use uuid::Uuid;

use crate::authz::Gate;
use crate::error::TableError;
use crate::function::{ArgInput, FunctionRequest, Trace, decode_args, read_def, run};
use crate::model::{OrgId, Principal, SecretRef};
use crate::operational::{TxnFault, roll_back};
use crate::orgdb::{OrgDatabases, OrgSession, TxnMode};
use crate::query::{Bounds, Query};

/// A claimed function run, ready to call.
pub struct ScheduledCall {
    pub org: OrgId,
    pub attempt: Attempt,
    pub function: String,
    pub args: BTreeMap<String, Value>,
    /// The runtime key, or under `off` the org.
    pub principal: Principal,
}

/// How a scheduled call ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallEnd {
    /// The function's writes and the `success` mark.
    Committed,
    /// The run was canceled, or a newer attempt has it.
    NotOwned,
    /// Rolled back, or the reply to `COMMIT` was lost. The caller stores this end, which changes
    /// nothing when the commit landed.
    Ended(AttemptEnd),
}

/// Runs one attempt, bounded by `bounds.request_timeout`. A deadlock is not rerun here: it ends
/// the attempt as a temporary error.
pub async fn run_scheduled(orgs: &OrgDatabases, bounds: &Bounds, call: &ScheduledCall) -> CallEnd {
    let work = tokio::time::timeout(bounds.request_timeout, transaction(orgs, bounds, call));
    match catch_unwind_async(work).await {
        Ok(Ok(end)) => end,
        Ok(Err(_)) | Err(_) => CallEnd::Ended(end_of(None, &call.attempt)),
    }
}

async fn transaction(orgs: &OrgDatabases, bounds: &Bounds, call: &ScheduledCall) -> CallEnd {
    let request = FunctionRequest {
        org: call.org.clone(),
        org_db_secret_ref: SecretRef::new(org_db_secret(call.org.as_str()).as_str()),
        name: call.function.clone(),
        read_only_method: false,
        args: call
            .args
            .iter()
            .map(|(name, value)| (name.clone(), ArgInput::Json(value.clone())))
            .collect(),
        query: Query::empty(),
        principal: call.principal.clone(),
        idempotency_key: None,
    };
    let leased = orgs
        .session_for_org(
            &request.org,
            &request.org_db_secret_ref,
            &request.principal,
            bounds,
        )
        .await;
    let Ok(mut lease) = leased else {
        return CallEnd::Ended(end_of(None, &call.attempt));
    };
    let gate = orgs.enforced().then(|| Arc::clone(&orgs.gate));
    let ran = execute(&mut lease, bounds, &call.attempt, &request, gate.as_deref());
    if let Err(end) = ran.await {
        roll_back(lease).await;
        return end;
    }
    #[cfg(feature = "panic-hook")]
    crate::operational::panic_hook::fire(crate::operational::panic_hook::Point::BeforeCommit);
    if let Err(error) = lease.db().commit().await {
        return statement_end(&error, &call.attempt);
    }
    #[cfg(feature = "panic-hook")]
    crate::operational::panic_hook::fire(crate::operational::panic_hook::Point::AfterCommit);
    lease.release();
    CallEnd::Committed
}

/// The run routes of P12.46 SA10, one transaction each; the route checks the caller.
impl OrgDatabases {
    /// Every slot with its newest run, the document's row included.
    pub async fn schedules(
        &self,
        org: &OrgId,
        caller: &Principal,
        bounds: &Bounds,
    ) -> Result<Vec<SlotState>, TableError> {
        let owned = bounds.clone();
        self.in_org(
            org,
            caller,
            bounds,
            TxnMode::ReadOnly,
            async move |db: &mut PgSession| {
                let owned = owned.clone();
                schedule::slot_states(db)
                    .await
                    .map_err(|error| rows_fault(&error, &owned))
            },
        )
        .await
    }

    /// One page of runs, the latest due first.
    pub async fn runs(
        &self,
        org: &OrgId,
        caller: &Principal,
        bounds: &Bounds,
        filter: &RunFilter,
    ) -> Result<Vec<Run>, TableError> {
        // The closure owns its captures: a borrowed one makes the future fail `Send` inference.
        let (owned, filter) = (bounds.clone(), filter.clone());
        self.in_org(
            org,
            caller,
            bounds,
            TxnMode::ReadOnly,
            async move |db: &mut PgSession| {
                let owned = owned.clone();
                let filter = filter.clone();
                schedule::runs(db, &filter)
                    .await
                    .map_err(|error| rows_fault(&error, &owned))
            },
        )
        .await
    }

    /// `None` when this org has no such run. `run` is this type's transaction runner.
    pub async fn one_run(
        &self,
        org: &OrgId,
        caller: &Principal,
        bounds: &Bounds,
        id: Uuid,
    ) -> Result<Option<Run>, TableError> {
        let owned = bounds.clone();
        self.in_org(
            org,
            caller,
            bounds,
            TxnMode::ReadOnly,
            async move |db: &mut PgSession| {
                let owned = owned.clone();
                schedule::run(db, id)
                    .await
                    .map_err(|error| rows_fault(&error, &owned))
            },
        )
        .await
    }

    /// Cancels a `pending` run. Waits for an attempt that holds the row, then decides.
    pub async fn cancel_run(
        &self,
        org: &OrgId,
        caller: &Principal,
        bounds: &Bounds,
        id: Uuid,
    ) -> Result<Cancel, TableError> {
        let owned = bounds.clone();
        self.in_org(
            org,
            caller,
            bounds,
            TxnMode::ReadCommitted,
            async move |db: &mut PgSession| {
                let owned = owned.clone();
                schedule::cancel_run(db, id)
                    .await
                    .map_err(|error| rows_fault(&error, &owned))
            },
        )
        .await
    }
}

/// A failed statement on the run rows: nothing was committed, so the caller may send it again.
fn rows_fault(error: &WriteError, bounds: &Bounds) -> TableError {
    tracing::error!(
        error = error.redacted_message(),
        sqlstate = error.sqlstate(),
        "run rows"
    );
    bounds.unavailable()
}

/// Everything before `COMMIT`. On `Err` the transaction is rolled back. The lock on the run
/// comes before the gate, and the gate before the locks of synced tables (P12.48 E4).
async fn execute(
    lease: &mut OrgSession,
    bounds: &Bounds,
    attempt: &Attempt,
    request: &FunctionRequest,
    gate: Option<&dyn Gate>,
) -> Result<(), CallEnd> {
    let broke = |error: WriteError| statement_end(&error, attempt);
    let trace = Trace::default();
    let faulted = |fault| CallEnd::Ended(fault_end(fault, trace.sqlstate(), attempt));
    let mut place = None;
    let (def, args) = loop {
        lease
            .db()
            .begin_with(Isolation::ReadCommitted, bounds.statement_timeout_ms)
            .await
            .map_err(broke)?;
        if !schedule::lock_attempt(lease.db(), attempt)
            .await
            .map_err(broke)?
        {
            return Err(CallEnd::NotOwned);
        }
        let def = read_def(lease.db(), &request.name, bounds, &trace)
            .await
            .map_err(faulted)?;
        if let Some(gate) = gate {
            gate.function(lease.db(), &request.org, &request.name, &request.principal)
                .await
                .map_err(|error| {
                    CallEnd::Ended(match error {
                        // Both answers of a gate that says no: the key is gone or lost the right.
                        TableError::FunctionNotFound | TableError::Unauthorized => {
                            AttemptEnd::Refused
                        }
                        // The gate could not be asked, and names no SQLSTATE.
                        _ => end_of(None, attempt),
                    })
                })?;
        }
        let args = decode_args(&def, &request.args)
            .map_err(|_| CallEnd::Ended(failed(RunErrorCode::BadArguments, None)))?;
        if lease
            .lock_for_write(&def.locks, &mut place)
            .await
            .map_err(broke)?
        {
            break (def, args);
        }
    };
    let db = lease.db();
    run(db, bounds, request, &def, &args, &trace)
        .await
        .map_err(faulted)?;
    if !schedule::end_attempt(db, attempt, &AttemptEnd::Success)
        .await
        .map_err(broke)?
    {
        return Err(CallEnd::NotOwned);
    }
    Ok(())
}

fn statement_end(error: &WriteError, attempt: &Attempt) -> CallEnd {
    // A driver error that is not the database's has an empty SQLSTATE.
    let sqlstate = Some(error.sqlstate()).filter(|sqlstate| !sqlstate.is_empty());
    CallEnd::Ended(end_of(sqlstate, attempt))
}

/// The end of a failed definition read or call. `sqlstate` is the database's, if it named one.
fn fault_end(fault: TxnFault, sqlstate: Option<String>, attempt: &Attempt) -> AttemptEnd {
    match (fault, sqlstate) {
        // `fail()`: the author said stop.
        (TxnFault::Refused(TableError::FunctionFailed { message }), _) => {
            failed(RunErrorCode::FunctionFailed, Some(message))
        }
        (_, Some(sqlstate)) => end_of(Some(&sqlstate), attempt),
        (TxnFault::Refused(TableError::FunctionNotFound), None) => {
            failed(RunErrorCode::FunctionMissing, None)
        }
        // More rows than `max_rows`, which rolls a direct call back too.
        (TxnFault::Refused(TableError::InvalidQuery { .. }), None) => {
            failed(RunErrorCode::Database, None)
        }
        (_, None) => end_of(None, attempt),
    }
}

fn failed(code: RunErrorCode, detail: Option<String>) -> AttemptEnd {
    AttemptEnd::Failed(RunError { code, detail })
}

// SA5 caps the wait at 5 minutes. The longest wait is under it, so no cap is coded.
const _: () = assert!(1 << (MAX_FUNCTION_ATTEMPTS - 2) <= 5 * 60);

/// The one retry decision of a function run (SA5): wait 1 s, doubling, while the error is
/// temporary and attempts are left.
fn end_of(sqlstate: Option<&str>, attempt: &Attempt) -> AttemptEnd {
    let error = RunError {
        code: RunErrorCode::Database,
        detail: sqlstate.map(str::to_owned),
    };
    if is_temporary(sqlstate) && attempt.number < MAX_FUNCTION_ATTEMPTS {
        let after = Duration::from_secs(1 << attempt.number.saturating_sub(1));
        AttemptEnd::Retry { after, error }
    } else {
        AttemptEnd::Failed(error)
    }
}

/// SA5's closed list. Not `classify_sqlstate`, which calls a read-only server final, and not
/// the Table API's classes, which would retry a division by zero.
fn is_temporary(sqlstate: Option<&str>) -> bool {
    // No SQLSTATE: the connection was refused or lost.
    let Some(code) = sqlstate else { return true };
    matches!(
        code,
        "40001" | "40P01" | "55P03" | "57014" | "57P01" | "57P02" | "57P03" | "25006"
    ) || code.starts_with("08")
        || code.starts_with("53")
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    fn attempt(number: u32) -> Attempt {
        Attempt {
            run_id: Uuid::nil(),
            number,
        }
    }

    fn database(sqlstate: Option<&str>) -> RunError {
        RunError {
            code: RunErrorCode::Database,
            detail: sqlstate.map(str::to_owned),
        }
    }

    /// V15.
    #[test]
    fn scheduled_call_end_of_retries_only_a_listed_sqlstate_and_stops_at_ten() {
        let listed = [
            "08000", "08001", "08003", "08004", "08006", "08007", "08P01", "40001", "40P01",
            "53000", "53100", "53200", "53300", "53400", "55P03", "57014", "57P01", "57P02",
            "57P03", "25006",
        ];
        for sqlstate in listed.into_iter().map(Some).chain([None]) {
            assert_eq!(
                end_of(sqlstate, &attempt(9)),
                AttemptEnd::Retry {
                    after: Duration::from_secs(256),
                    error: database(sqlstate),
                },
                "{sqlstate:?}"
            );
            assert_eq!(
                end_of(sqlstate, &attempt(10)),
                AttemptEnd::Failed(database(sqlstate)),
                "{sqlstate:?}"
            );
        }
        for sqlstate in [
            "22012", "23505", "40000", "40002", "42501", "42883", "55006", "57000", "57P04",
            "58030", "P0001", "XX000",
        ] {
            for number in [1, 9, 10] {
                assert_eq!(
                    end_of(Some(sqlstate), &attempt(number)),
                    AttemptEnd::Failed(database(Some(sqlstate))),
                    "{sqlstate} at {number}"
                );
            }
        }
        for (number, seconds) in [(1, 1), (2, 2), (3, 4)] {
            assert_eq!(
                end_of(Some("40001"), &attempt(number)),
                AttemptEnd::Retry {
                    after: Duration::from_secs(seconds),
                    error: database(Some("40001")),
                }
            );
        }
    }

    #[test]
    fn scheduled_call_fault_end_keeps_only_the_fail_text() {
        let of = |error, sqlstate: Option<&str>| {
            fault_end(
                TxnFault::Refused(error),
                sqlstate.map(str::to_owned),
                &attempt(1),
            )
        };
        let raised = TableError::FunctionFailed {
            message: "out of stock".into(),
        };
        assert_eq!(
            of(raised, Some("P0001")),
            failed(RunErrorCode::FunctionFailed, Some("out of stock".into()))
        );
        assert_eq!(
            of(TableError::Conflict, Some("23505")),
            failed(RunErrorCode::Database, Some("23505".into()))
        );
        // A `42883` from the database is not the absent definition.
        assert_eq!(
            of(TableError::FunctionNotFound, Some("42883")),
            failed(RunErrorCode::Database, Some("42883".into()))
        );
        assert_eq!(
            of(TableError::FunctionNotFound, None),
            failed(RunErrorCode::FunctionMissing, None)
        );
        assert_eq!(
            fault_end(TxnFault::Deadlock, Some("40P01".into()), &attempt(1)),
            AttemptEnd::Retry {
                after: Duration::from_secs(1),
                error: database(Some("40P01")),
            }
        );
        assert_eq!(
            of(Bounds::default().unavailable(), None),
            AttemptEnd::Retry {
                after: Duration::from_secs(1),
                error: database(None),
            }
        );
    }
}
