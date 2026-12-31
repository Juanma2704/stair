// SPDX-License-Identifier: Apache-2.0
//! The files step of the org apply and the ready set it feeds (Phase 15 PD5, program § 4.6).
//!
//! The step observes, creates in one transaction when absent, then audits. An audit difference is
//! never repaired: the org is marked not ready and the directory stops serving `files` for it.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use stair_bridge::provision::{audit_files, observe_files, render_files};
use stair_bridge::{PgSession, SecretSource};
use stair_catalog::OrgId;

use super::OrgFailure;
use super::steps::{open, past};
use crate::config::OrgDbAdmin;
use crate::names::storage::{org_database, org_roles};

const FILES_LOCK: &str = "SELECT pg_advisory_xact_lock(hashtext('stair_files'))";

/// What the files step last answered for each org in this controller process. Derived, not
/// authoritative: a restart rebuilds it from the boot task.
#[derive(Debug, Default)]
pub struct FilesReady(RwLock<BTreeMap<OrgId, bool>>);

/// What this process knows of one org's files tables (P13.11 D13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FilesCheck {
    Ready,
    Refused,
    /// No step of this process has reached an answer.
    Unchecked,
}

impl FilesReady {
    pub(crate) fn check(&self, org: &OrgId) -> FilesCheck {
        let checked = self.0.read().unwrap_or_else(PoisonError::into_inner);
        match checked.get(org) {
            Some(true) => FilesCheck::Ready,
            Some(false) => FilesCheck::Refused,
            None => FilesCheck::Unchecked,
        }
    }

    pub(crate) fn mark(&self, org: &OrgId, ready: bool) {
        self.0
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(org.clone(), ready);
    }
}

/// Why the step did not leave the files tables ready.
#[derive(Debug)]
pub(crate) enum FilesRefused {
    /// The step did not run to an answer: the deadline passed or the database was unreachable.
    Skipped(String),
    /// An audit found a difference, or Postgres refused the DDL. The first difference.
    Refused(String),
}

/// Observes, creates and audits `stair_files` for one org.
pub(crate) async fn files_step(
    org: &OrgId,
    pg: &OrgDbAdmin,
    until: Instant,
) -> Result<(), FilesRefused> {
    past(until).map_err(skipped)?;
    let secrets = SecretSource::from_env();
    let password = secrets
        .resolve(&pg.password)
        .map_err(|_| FilesRefused::Skipped("org database secret unreadable".to_owned()))?;
    let mut session = open(pg, &password, &org_database(org))
        .await
        .map_err(skipped)?;
    let roles = org_roles(org, &pg.user);
    let outcome = transaction(&mut session, &roles).await;
    session.close().await;
    outcome
}

fn skipped(failure: OrgFailure) -> FilesRefused {
    FilesRefused::Skipped(match failure {
        OrgFailure::Deadline => "deadline".to_owned(),
        OrgFailure::Transient(error) => error.redacted_message().to_owned(),
        OrgFailure::Permanent { object, reason } => format!("{reason}: {object}"),
        other => format!("{other:?}"),
    })
}

async fn transaction(
    session: &mut PgSession,
    roles: &stair_bridge::provision::OrgRoles,
) -> Result<(), FilesRefused> {
    let statements = render_files(roles).map_err(|error| refused(error.redacted_message()))?;
    session
        .begin()
        .await
        .map_err(|error| FilesRefused::Skipped(error.redacted_message().to_owned()))?;
    let result = async {
        session
            .execute(FILES_LOCK)
            .await
            .map_err(unreachable_or_refused)?;
        let present = text_cell(session, &observe_files()).await? == "present";
        if !present {
            for stmt in &statements {
                session
                    .execute_statement(stmt)
                    .await
                    .map_err(unreachable_or_refused)?;
            }
        }
        let problem = text_cell(session, &audit_files(roles)).await?;
        if problem.is_empty() {
            Ok(())
        } else {
            Err(FilesRefused::Refused(problem))
        }
    }
    .await;
    if result.is_err() {
        let _ = session.rollback().await;
        return result;
    }
    session
        .commit()
        .await
        .map_err(|error| FilesRefused::Skipped(error.redacted_message().to_owned()))?;
    Ok(())
}

async fn text_cell(
    session: &mut PgSession,
    stmt: &stair_bridge::table_sql::Statement,
) -> Result<String, FilesRefused> {
    let row = session
        .query_row_text(stmt)
        .await
        .map_err(unreachable_or_refused)?;
    Ok(row.into_iter().next().flatten().unwrap_or_default())
}

fn refused(reason: &str) -> FilesRefused {
    FilesRefused::Refused(reason.to_owned())
}

/// A retryable driver fault means the database could not answer; anything else is a refusal.
fn unreachable_or_refused(error: stair_bridge::WriteError) -> FilesRefused {
    let reason = error.redacted_message().to_owned();
    match error.retry_hint() {
        stair_bridge::RetryHint::Retryable => FilesRefused::Skipped(reason),
        _ => FilesRefused::Refused(reason),
    }
}

/// Runs the step and records the result. Never fails the caller: tables keep serving.
pub(crate) async fn run_and_mark(org: &OrgId, pg: &OrgDbAdmin, ready: &FilesReady, until: Instant) {
    match files_step(org, pg, until).await {
        Ok(()) => ready.mark(org, true),
        Err(FilesRefused::Refused(difference)) => {
            tracing::warn!(org = org.as_str(), difference, "files step refused");
            ready.mark(org, false);
        }
        // A step that never reached an answer says nothing about the tables: leave the mark.
        Err(FilesRefused::Skipped(reason)) => {
            tracing::warn!(org = org.as_str(), reason, "files step skipped");
        }
    }
}

/// The boot task: the step for every provisioned org, one at a time, each within `per_org`. Boot
/// never waits on it, and one unreachable database cannot stall the others.
pub(crate) async fn ensure_files_for_existing_orgs(
    pg: OrgDbAdmin,
    orgs: Vec<OrgId>,
    ready: Arc<FilesReady>,
    per_org: Duration,
) {
    for org in orgs {
        run_and_mark(&org, &pg, &ready, Instant::now() + per_org).await;
    }
}
