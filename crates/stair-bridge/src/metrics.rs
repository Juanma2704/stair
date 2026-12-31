// SPDX-License-Identifier: Apache-2.0
//! The external systems stair waits on (P13.9 ticket 5): Postgres connections, PgLog appends
//! and group commits, object store requests and Iceberg catalog calls. Each call is counted by
//! outcome and timed; no label names an org, a stream, a key, a table or an address.

use std::sync::LazyLock;

use stair_metrics::{
    BATCH_ROWS, Counter, EncodeLabelSet, Family, Histogram, LATENCY, OutcomeLabels, Timer, Unit,
    histogram, label_values, latency, slow_latency,
};

label_values! {
    /// An object store request.
    pub(crate) enum ObjectOp {
        Put => "put",
        Get => "get",
        Stat => "stat",
        Delete => "delete",
        List => "list",
    }
}

label_values! {
    /// Where a PgLog payload went: in the row, or to the object store with a pointer.
    pub(crate) enum Storage {
        Inline => "inline",
        Object => "object",
    }
}

label_values! {
    /// How a PgLog group commit ended (append.rs `Attempt`).
    pub(crate) enum GroupEnd {
        Committed => "committed",
        FailedBeforeCommit => "failed_before_commit",
        Rejected => "rejected",
        ReplyLost => "reply_lost",
    }
}

label_values! {
    /// A request a Lake `FileIO` sends to its object store (LR0).
    pub(crate) enum FileRequest {
        Read => "read",
        Open => "open",
        Stat => "stat",
    }
}

label_values! {
    /// An Iceberg catalog call.
    pub(crate) enum CatalogCall {
        LoadTable => "load_table",
        Commit => "commit",
        ExpireSnapshots => "expire_snapshots",
    }
}

label_values! {
    /// How a catalog call ended: a commit that lost the race is a conflict, not an error.
    pub(crate) enum CatalogEnd {
        Ok => "ok",
        Conflict => "conflict",
        NotFound => "not_found",
        Error => "error",
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ObjectLabels {
    op: ObjectOp,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ObjectEndLabels {
    op: ObjectOp,
    outcome: stair_metrics::Outcome,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct StorageLabels {
    storage: Storage,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct GroupLabels {
    outcome: GroupEnd,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct FileRequestLabels {
    op: FileRequest,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CallLabels {
    call: CatalogCall,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CallEndLabels {
    call: CatalogCall,
    outcome: CatalogEnd,
}

type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

struct BridgeMetrics {
    pg_connects: Family<OutcomeLabels, Counter>,
    pg_connect_duration: Histogram,
    appends: Family<OutcomeLabels, Counter>,
    append_records: Counter,
    append_bytes: Family<StorageLabels, Counter>,
    append_duration: Histograms<OutcomeLabels>,
    group_commits: Family<GroupLabels, Counter>,
    group_commit_duration: Histogram,
    group_size: Histogram,
    objects: Family<ObjectEndLabels, Counter>,
    object_duration: Histograms<ObjectLabels>,
    object_bytes: Family<ObjectLabels, Counter>,
    catalog: Family<CallEndLabels, Counter>,
    catalog_duration: Histograms<CallLabels>,
    file_requests: Family<FileRequestLabels, Counter>,
    storage_clients: Counter,
}

static BRIDGE: LazyLock<BridgeMetrics> = LazyLock::new(|| {
    let metrics = BridgeMetrics {
        pg_connects: Family::default(),
        pg_connect_duration: histogram(LATENCY),
        appends: Family::default(),
        append_records: Counter::default(),
        append_bytes: Family::default(),
        append_duration: Family::new_with_constructor(latency),
        group_commits: Family::default(),
        group_commit_duration: histogram(LATENCY),
        group_size: histogram(BATCH_ROWS),
        objects: Family::default(),
        object_duration: Family::new_with_constructor(latency),
        object_bytes: Family::default(),
        catalog: Family::default(),
        catalog_duration: Family::new_with_constructor(slow_latency),
        file_requests: Family::default(),
        storage_clients: Counter::default(),
    };
    let mut registry = stair_metrics::registry();
    let r = &mut *registry;
    r.register(
        "postgres_connects",
        "Postgres connections opened, by outcome",
        metrics.pg_connects.clone(),
    );
    r.register_with_unit(
        "postgres_connect_duration",
        "Time to open a Postgres connection, TLS included",
        Unit::Seconds,
        metrics.pg_connect_duration.clone(),
    );
    r.register(
        "pglog_appends",
        "PgLog append calls by outcome",
        metrics.appends.clone(),
    );
    r.register(
        "pglog_append_records",
        "Records handed to PgLog appends",
        metrics.append_records.clone(),
    );
    r.register_with_unit(
        "pglog_append",
        "Framed payload bytes appended, inline in the row or behind an object pointer",
        Unit::Bytes,
        metrics.append_bytes.clone(),
    );
    r.register_with_unit(
        "pglog_append_duration",
        "PgLog append latency, from the call to the commit reply",
        Unit::Seconds,
        metrics.append_duration.clone(),
    );
    r.register(
        "pglog_group_commits",
        "PgLog group commits by outcome",
        metrics.group_commits.clone(),
    );
    r.register_with_unit(
        "pglog_group_commit_duration",
        "Time from COMMIT to its classified outcome, a lost-reply lookup included",
        Unit::Seconds,
        metrics.group_commit_duration.clone(),
    );
    r.register(
        "pglog_group_size",
        "Append requests in one group commit",
        metrics.group_size.clone(),
    );
    r.register(
        "object_store_requests",
        "Object store requests by operation and outcome",
        metrics.objects.clone(),
    );
    r.register_with_unit(
        "object_store_request_duration",
        "Object store request latency by operation",
        Unit::Seconds,
        metrics.object_duration.clone(),
    );
    r.register_with_unit(
        "object_store",
        "Bytes written by puts and read by gets",
        Unit::Bytes,
        metrics.object_bytes.clone(),
    );
    r.register(
        "iceberg_catalog_calls",
        "Iceberg catalog calls by call and outcome",
        metrics.catalog.clone(),
    );
    r.register_with_unit(
        "iceberg_catalog_call_duration",
        "Iceberg catalog call latency, a commit's metadata write included",
        Unit::Seconds,
        metrics.catalog_duration.clone(),
    );
    r.register(
        "iceberg_file_requests",
        "Object store requests Iceberg file IO sent, by operation: read a whole file, open a ranged reader, stat",
        metrics.file_requests.clone(),
    );
    r.register(
        "iceberg_storage_clients",
        "Object store clients Iceberg file IO built; each may open its own connections",
        metrics.storage_clients.clone(),
    );
    drop(registry);
    metrics
});

/// Registers the families and primes the failure series at zero, so the first scrape shows
/// them and a rate over the first error is defined (a family with no series prints nothing).
pub fn init() {
    use stair_metrics::Outcome;
    for outcome in [Outcome::Ok, Outcome::Error] {
        let labels = OutcomeLabels { outcome };
        drop(BRIDGE.pg_connects.get_or_create(&labels));
        drop(BRIDGE.appends.get_or_create(&labels));
    }
    for op in [FileRequest::Read, FileRequest::Open, FileRequest::Stat] {
        drop(
            BRIDGE
                .file_requests
                .get_or_create(&FileRequestLabels { op }),
        );
    }
    for storage in [Storage::Inline, Storage::Object] {
        drop(
            BRIDGE
                .append_bytes
                .get_or_create(&StorageLabels { storage }),
        );
    }
}

#[cfg(feature = "postgres")]
pub(crate) fn pg_connected<T, E>(timer: Timer, result: &Result<T, E>) {
    timer.observe(&BRIDGE.pg_connect_duration);
    BRIDGE
        .pg_connects
        .get_or_create(&OutcomeLabels::of(result))
        .inc();
}

#[cfg(feature = "pglog")]
pub(crate) fn appended<T, E>(timer: Timer, records: usize, results: &[Result<T, E>]) {
    let labels = OutcomeLabels::of(&results.first().map_or(Ok(()), |r| r.as_ref().map(|_| ())));
    timer.observe(&BRIDGE.append_duration.get_or_create(&labels));
    BRIDGE.appends.get_or_create(&labels).inc();
    BRIDGE.append_records.inc_by(records as u64);
}

#[cfg(feature = "pglog")]
pub(crate) fn payload(storage: Storage, bytes: usize) {
    BRIDGE
        .append_bytes
        .get_or_create(&StorageLabels { storage })
        .inc_by(bytes as u64);
}

#[cfg(feature = "pglog")]
pub(crate) fn group_committed(timer: Timer, size: usize, outcome: GroupEnd) {
    timer.observe(&BRIDGE.group_commit_duration);
    BRIDGE.group_size.observe(size as f64);
    BRIDGE
        .group_commits
        .get_or_create(&GroupLabels { outcome })
        .inc();
}

/// Records one object store request; `bytes` counts for puts and gets.
#[cfg(feature = "pglog")]
pub(crate) fn object<T, E>(op: ObjectOp, timer: Timer, result: &Result<T, E>, bytes: u64) {
    let labels = ObjectLabels { op };
    timer.observe(&BRIDGE.object_duration.get_or_create(&labels));
    if result.is_ok() && bytes > 0 {
        BRIDGE.object_bytes.get_or_create(&labels).inc_by(bytes);
    }
    BRIDGE
        .objects
        .get_or_create(&ObjectEndLabels {
            op,
            outcome: stair_metrics::Outcome::of(result),
        })
        .inc();
}

#[cfg(feature = "iceberg")]
pub(crate) fn catalog<T>(
    call: CatalogCall,
    timer: Timer,
    result: &Result<T, crate::iceberg::IcebergError>,
) {
    use crate::iceberg::IcebergError;
    let outcome = match result {
        Ok(_) => CatalogEnd::Ok,
        Err(IcebergError::CommitConflict) => CatalogEnd::Conflict,
        Err(IcebergError::TableNotFound { .. } | IcebergError::NamespaceNotFound { .. }) => {
            CatalogEnd::NotFound
        }
        Err(_) => CatalogEnd::Error,
    };
    timer.observe(&BRIDGE.catalog_duration.get_or_create(&CallLabels { call }));
    BRIDGE
        .catalog
        .get_or_create(&CallEndLabels { call, outcome })
        .inc();
}

/// Counts one object store request of an Iceberg `FileIO`.
#[cfg(feature = "iceberg")]
pub(crate) fn file_request(op: FileRequest) {
    BRIDGE
        .file_requests
        .get_or_create(&FileRequestLabels { op })
        .inc();
}

/// Counts one object store client an Iceberg `FileIO` built.
#[cfg(feature = "iceberg")]
pub(crate) fn storage_client() {
    BRIDGE.storage_clients.inc();
}

#[cfg(all(test, feature = "iceberg"))]
pub(crate) fn file_requests(op: FileRequest) -> u64 {
    BRIDGE
        .file_requests
        .get_or_create(&FileRequestLabels { op })
        .get()
}

#[cfg(all(test, feature = "iceberg"))]
pub(crate) fn storage_clients() -> u64 {
    BRIDGE.storage_clients.get()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bridge_metrics_register_with_units() {
        init();
        let page = stair_metrics::encode();
        for family in [
            "stair_postgres_connects_total{outcome=\"error\"} 0",
            "stair_postgres_connect_duration_seconds",
            "stair_pglog_append_bytes_total{storage=\"object\"}",
            "stair_pglog_group_size",
        ] {
            assert!(page.contains(family), "{family} missing from {page}");
        }
    }

    #[cfg(feature = "pglog")]
    #[test]
    fn bridge_metrics_count_object_bytes_only_on_success() {
        let get = || {
            BRIDGE
                .object_bytes
                .get_or_create(&ObjectLabels { op: ObjectOp::Get })
                .get()
        };
        let before = get();
        object(ObjectOp::Get, Timer::start(), &Ok::<(), ()>(()), 10);
        object(ObjectOp::Get, Timer::start(), &Err::<(), ()>(()), 10);
        assert_eq!(get(), before + 10);
    }

    #[test]
    fn bridge_metrics_follow_the_naming_rules() {
        init();
        pg_connected(Timer::start(), &Ok::<(), ()>(()));
        appended(Timer::start(), 1, &[Ok::<(), ()>(())]);
        payload(Storage::Object, 10);
        group_committed(Timer::start(), 1, GroupEnd::Committed);
        object(ObjectOp::Get, Timer::start(), &Ok::<(), ()>(()), 10);
        #[cfg(feature = "iceberg")]
        catalog(
            CatalogCall::Commit,
            Timer::start(),
            &Ok::<(), crate::iceberg::IcebergError>(()),
        );
        #[cfg(feature = "iceberg")]
        {
            file_request(FileRequest::Read);
            storage_client();
        }
        stair_metrics::assert_clean();
    }
}
