// SPDX-License-Identifier: Apache-2.0
//! The data path's own numbers (P13.9 tickets 4 and 5): every Table API write and read by table
//! kind and outcome, its latency and its rows, and every authorization question by check and
//! decision, and how long a request waits for an org database session (ticket 12, the P13.8
//! benchmark contract's M18). No label names an org, a table or a principal (architecture D5).

use std::sync::LazyLock;

use stair_metrics::{
    Counter, EncodeLabelSet, Family, Histogram, Timer, Unit, label_values, latency,
};

use crate::error::{RetryClass, TableError};
use crate::model::TableKind;

label_values! {
    /// A data operation of the service.
    pub(crate) enum Op {
        Write => "write",
        Read => "read",
    }
}

label_values! {
    /// The table kind, or `unresolved` when the request ended before the table was known.
    pub(crate) enum Kind {
        Operational => "operational",
        Lake => "lake",
        Unresolved => "unresolved",
    }
}

impl From<TableKind> for Kind {
    fn from(kind: TableKind) -> Self {
        match kind {
            TableKind::Operational => Kind::Operational,
            TableKind::Lake => Kind::Lake,
        }
    }
}

label_values! {
    /// How an operation ended, in Pierre Zemb's classes: the caller's fault, a conflict the
    /// caller resolves by re-reading, or the system unable to answer now.
    pub(crate) enum Ending {
        Ok => "ok",
        ClientError => "client_error",
        Conflict => "conflict",
        Unavailable => "unavailable",
    }
}

impl Ending {
    fn of(error: &TableError) -> Self {
        match error.retry() {
            RetryClass::No => Ending::ClientError,
            RetryClass::NotAsSent => Ending::Conflict,
            RetryClass::Yes | RetryClass::YesWithCare => Ending::Unavailable,
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OpLabels {
    op: Op,
    kind: Kind,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct EndingLabels {
    op: Op,
    kind: Kind,
    outcome: Ending,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ErrorLabels {
    op: Op,
    kind: Kind,
    /// `TableError::code`, a closed set of about thirty values.
    code: &'static str,
}

label_values! {
    /// An authorization question (the `Gate` and `OrgAuthority` methods).
    pub(crate) enum Check {
        Binding => "binding",
        OnConnect => "on_connect",
        Table => "table",
        Function => "function",
        Readable => "readable",
        Callable => "callable",
        Role => "role",
        OrgWriter => "org_writer",
        Whoami => "whoami",
        Create => "can_create",
        MakeSource => "make_source_writer",
        RemoveSource => "remove_source_writer",
        Standing => "source_standing",
        Sweep => "sweep_source_writers",
        ListSources => "list_source_writers",
    }
}

label_values! {
    /// What an authorization question answered: yes, no, or no answer.
    pub(crate) enum Decision {
        Granted => "granted",
        Denied => "denied",
        Error => "error",
    }
}

impl Decision {
    pub(crate) fn of<T>(result: &Result<T, TableError>) -> Self {
        match result {
            Ok(_) => Decision::Granted,
            Err(
                TableError::Unauthorized
                | TableError::Unauthenticated
                | TableError::NotFound
                | TableError::FunctionNotFound
                | TableError::McpOff
                | TableError::SourceIdTaken
                | TableError::NotInThisEdition { .. },
            ) => Decision::Denied,
            Err(_) => Decision::Error,
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CheckLabels {
    check: Check,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DecisionLabels {
    check: Check,
    decision: Decision,
}

type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

label_values! {
    /// Where a leased org database session came from.
    pub(crate) enum Source {
        Idle => "idle",
        New => "new",
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct LeaseLabels {
    source: Source,
}

struct TableMetrics {
    requests: Family<EndingLabels, Counter>,
    errors: Family<ErrorLabels, Counter>,
    duration: Histograms<OpLabels>,
    rows: Family<OpLabels, Counter>,
    checks: Family<DecisionLabels, Counter>,
    check_duration: Histograms<CheckLabels>,
    leases: Family<LeaseLabels, Counter>,
    lease_wait: Histogram,
}

static TABLE: LazyLock<TableMetrics> = LazyLock::new(|| {
    let metrics = TableMetrics {
        requests: Family::default(),
        errors: Family::default(),
        duration: Family::new_with_constructor(latency),
        rows: Family::default(),
        checks: Family::default(),
        check_duration: Family::new_with_constructor(latency),
        leases: Family::default(),
        lease_wait: latency(),
    };
    let mut registry = stair_metrics::registry();
    registry.register(
        "table_requests",
        "Table writes and reads by table kind and outcome",
        metrics.requests.clone(),
    );
    registry.register(
        "table_errors",
        "Table writes and reads that failed, by error code",
        metrics.errors.clone(),
    );
    registry.register_with_unit(
        "table_request_duration",
        "Table write and read latency inside the service, resolution included",
        Unit::Seconds,
        metrics.duration.clone(),
    );
    registry.register(
        "table_rows",
        "Rows written, or returned by a read",
        metrics.rows.clone(),
    );
    registry.register(
        "authz_checks",
        "Authorization questions by check and decision",
        metrics.checks.clone(),
    );
    registry.register_with_unit(
        "authz_check_duration",
        "Authorization question latency, the database round trip included",
        Unit::Seconds,
        metrics.check_duration.clone(),
    );
    registry.register(
        "postgres_session_leases",
        "Org database sessions leased, reused from idle or newly connected",
        metrics.leases.clone(),
    );
    registry.register_with_unit(
        "postgres_session_wait",
        "Time a request waited for a free org database session slot",
        Unit::Seconds,
        metrics.lease_wait.clone(),
    );
    metrics
});

/// Registers the families, so they show on the first scrape.
pub fn init() {
    LazyLock::force(&TABLE);
}

/// Records one finished write or read. `kind` is None when the table was never resolved.
pub(crate) fn finished(
    op: Op,
    kind: Option<TableKind>,
    timer: Timer,
    result: Result<u64, &TableError>,
) {
    let kind = kind.map_or(Kind::Unresolved, Kind::from);
    timer.observe(&TABLE.duration.get_or_create(&OpLabels { op, kind }));
    let outcome = match result {
        Ok(rows) => {
            TABLE
                .rows
                .get_or_create(&OpLabels { op, kind })
                .inc_by(rows);
            Ending::Ok
        }
        Err(error) => {
            TABLE
                .errors
                .get_or_create(&ErrorLabels {
                    op,
                    kind,
                    code: error.code(),
                })
                .inc();
            Ending::of(error)
        }
    };
    TABLE
        .requests
        .get_or_create(&EndingLabels { op, kind, outcome })
        .inc();
}

/// Records one lease: the wait for a session slot, and whether an idle session was reused.
pub(crate) fn leased(waited: Timer, source: Source) {
    waited.observe(&TABLE.lease_wait);
    TABLE.leases.get_or_create(&LeaseLabels { source }).inc();
}

/// Records one answered authorization question.
pub(crate) fn checked(check: Check, timer: Timer, decision: Decision) {
    timer.observe(&TABLE.check_duration.get_or_create(&CheckLabels { check }));
    TABLE
        .checks
        .get_or_create(&DecisionLabels { check, decision })
        .inc();
}

#[cfg(test)]
pub(crate) fn checks(check: Check, decision: Decision) -> u64 {
    TABLE
        .checks
        .get_or_create(&DecisionLabels { check, decision })
        .get()
}

#[cfg(test)]
pub(crate) fn requests(op: Op, kind: Kind, outcome: Ending) -> u64 {
    TABLE
        .requests
        .get_or_create(&EndingLabels { op, kind, outcome })
        .get()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn table_metrics_classify_errors_by_retry_class() {
        let busy = TableError::Unavailable {
            retry_after: Duration::from_secs(1),
        };
        assert_eq!(Ending::of(&busy), Ending::Unavailable);
        assert_eq!(Ending::of(&TableError::StaleToken), Ending::Conflict);
        assert_eq!(Ending::of(&TableError::KeyExists), Ending::ClientError);
        assert_eq!(
            Decision::of::<()>(&Err(TableError::Unauthorized)),
            Decision::Denied
        );
        assert_eq!(Decision::of::<()>(&Err(busy)), Decision::Error);
    }

    #[test]
    fn mcp_off_is_a_denied_decision_with_its_own_code() {
        assert_eq!(
            Decision::of::<()>(&Err(TableError::McpOff)),
            Decision::Denied
        );
        assert_eq!(TableError::McpOff.code(), "mcp_off");
    }

    #[test]
    fn table_metrics_count_rows_and_codes() {
        let before = requests(Op::Read, Kind::Lake, Ending::Ok);
        finished(Op::Read, Some(TableKind::Lake), Timer::start(), Ok(7));
        assert_eq!(requests(Op::Read, Kind::Lake, Ending::Ok), before + 1);
        let failed = requests(Op::Write, Kind::Unresolved, Ending::ClientError);
        finished(Op::Write, None, Timer::start(), Err(&TableError::NotFound));
        assert_eq!(
            requests(Op::Write, Kind::Unresolved, Ending::ClientError),
            failed + 1
        );
        init();
        let page = stair_metrics::encode();
        assert!(
            page.contains("stair_table_errors_total{op=\"write\""),
            "{page}"
        );
    }

    #[test]
    fn table_metrics_follow_the_naming_rules() {
        init();
        finished(Op::Write, None, Timer::start(), Ok(3));
        finished(Op::Read, None, Timer::start(), Err(&TableError::Conflict));
        checked(Check::Table, Timer::start(), Decision::Granted);
        leased(Timer::start(), Source::New);
        stair_metrics::assert_clean();
        let page = stair_metrics::encode();
        assert!(page.contains("stair_postgres_session_leases_total{source=\"new\"}"));
        assert!(page.contains("stair_postgres_session_wait_seconds_bucket"));
    }
}
