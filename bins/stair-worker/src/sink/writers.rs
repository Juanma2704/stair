// SPDX-License-Identifier: Apache-2.0
//! The map from an org's serving system onto a writer.
//!
//! Lives in the task, not in `stair-sink` (W11). A writer connects on its first
//! verb; build never opens a socket.

use std::sync::Arc;

use stair_bridge::{EgressPolicy, OrgSecrets, PgConfig, PgWriter};

use crate::task::SpecError;

use super::config::{PgParams, ServingDestination, ServingParams, ServingSystem};

/// Map the org's system onto a writer, or refuse it.
///
/// This is `_get_bridge_class` (`core/bridge/sql_store.py:24-45`): the dispatch
/// table is what makes a system writable, and a system missing from it raises
/// rather than falling back to another engine. Nothing here opens a socket, and
/// an unsupported system fails before its secret is resolved. `postgresql`,
/// `timescaledb` and `supabase` share the Postgres wire writer
/// (`core/bridge/sql_store.py:14-20`).
///
/// # Errors
///
/// [`SpecError`] when the system has no writer in the tree, when the host is one
/// the egress policy refuses without a lookup (P13.7 ticket 12c), or when the
/// password does not resolve from `org`'s own secrets folder (P13.7 ticket 12b).
/// The writer carries `policy`, so every connect resolves the host, checks every
/// address and connects to a checked one.
pub(crate) fn serving_writer(
    dest: &ServingDestination,
    secrets: &OrgSecrets,
    org: &str,
    policy: &Arc<EgressPolicy>,
) -> Result<PgWriter, SpecError> {
    match (dest.system, &dest.params) {
        (
            ServingSystem::Postgresql | ServingSystem::Timescaledb | ServingSystem::Supabase,
            ServingParams::Postgres(params),
        ) => {
            refuse_host(&dest.qualified_name(), &params.host, policy)?;
            Ok(PgWriter::lazy(pg_config(params, secrets, org)?)
                .with_egress_policy(Arc::clone(policy)))
        }
        (system, _) => Err(SpecError::new(format!(
            "unsupported serving bridge: {}",
            system.as_str()
        ))),
    }
}

/// The decode-time half of the egress policy: a host the policy refuses without a
/// lookup fails apply with an error naming the destination, the host and the rule.
pub(crate) fn refuse_host(
    destination: &str,
    host: &str,
    policy: &EgressPolicy,
) -> Result<(), SpecError> {
    policy.check_host(host).map_err(|refusal| {
        SpecError::new(format!("serving destination `{destination}`: {refusal}"))
    })
}

pub(crate) fn pg_config(
    params: &PgParams,
    secrets: &OrgSecrets,
    org: &str,
) -> Result<PgConfig, SpecError> {
    let password = super::resolve_org_named(&params.password, secrets, org)?;
    let mut config = PgConfig::new(
        params.host.clone(),
        params.port,
        params.user.clone(),
        password,
        params.database.clone(),
    );
    config.schema = params.schema.clone();
    config.ssl_mode = params.ssl_mode;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    use stair_bridge::{
        ColumnName, Commit, CommitError, Committed, Ddl, DiscoveredColumn, LogicalColumn,
        LogicalType, ObjectName, RetryHint, Store, Value, WriteError,
    };
    use stair_sink::{Buffer, Flusher, SchemaPolicy, plan_events, table_ops};
    use stair_stream::Event;

    fn block_on<F: Future>(fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(v) => v,
            Poll::Pending => panic!("future pending (test writer is always ready)"),
        }
    }

    struct CountingFactory {
        connects: Arc<AtomicUsize>,
        opened: bool,
    }

    impl CountingFactory {
        fn open(&mut self) {
            if !self.opened {
                self.opened = true;
                self.connects.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    impl Ddl for CountingFactory {
        fn discover(
            &mut self,
            _table: &ObjectName,
        ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send
        {
            self.open();
            std::future::ready(Ok(None))
        }

        fn create_table(
            &mut self,
            _table: &ObjectName,
            _columns: &[LogicalColumn],
            _key: &[ColumnName],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            self.open();
            std::future::ready(Ok(()))
        }

        fn apply_columns(
            &mut self,
            _table: &ObjectName,
            _added: &[LogicalColumn],
            _widened: &[LogicalColumn],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            self.open();
            std::future::ready(Ok(()))
        }
    }

    impl Store for CountingFactory {
        fn commit(
            &mut self,
            commit: &Commit<'_>,
        ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
            if commit.before_commit.is_some() {
                return std::future::ready(Err(CommitError::Permanent {
                    table: None,
                    sqlstate: String::new(),
                    redacted_message: "before_commit",
                }));
            }
            self.open();
            let rows: u64 = commit
                .tables
                .iter()
                .map(|ops| u64::try_from(ops.ops.len()).unwrap_or(u64::MAX))
                .sum();
            std::future::ready(Ok(Committed {
                rows_expected: rows,
                rows_affected: rows,
            }))
        }
    }

    #[test]
    fn destination_stays_lazy_until_write() {
        let connects = Arc::new(AtomicUsize::new(0));
        let factory = CountingFactory {
            connects: Arc::clone(&connects),
            opened: false,
        };
        let mut dest = Flusher::new(factory, SchemaPolicy::default());
        assert_eq!(connects.load(Ordering::Relaxed), 0);

        let events: Vec<Event> = Vec::new();
        let plan = plan_events(&events, &stair_sink::KeySpec::None);
        block_on(dest.write(table_ops(&plan))).expect("empty plan");
        assert_eq!(
            connects.load(Ordering::Relaxed),
            0,
            "empty plan must not connect"
        );
    }

    struct FlakyState {
        connects: AtomicUsize,
        open: AtomicBool,
        fail_write: AtomicBool,
    }

    struct FlakyFactory {
        state: Arc<FlakyState>,
    }

    impl FlakyFactory {
        fn open(&self) {
            if !self.state.open.swap(true, Ordering::Relaxed) {
                self.state.connects.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    impl Ddl for FlakyFactory {
        fn discover(
            &mut self,
            _table: &ObjectName,
        ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send
        {
            self.open();
            std::future::ready(Ok(None))
        }

        fn create_table(
            &mut self,
            _table: &ObjectName,
            _columns: &[LogicalColumn],
            _key: &[ColumnName],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            self.open();
            std::future::ready(Ok(()))
        }

        fn apply_columns(
            &mut self,
            _table: &ObjectName,
            _added: &[LogicalColumn],
            _widened: &[LogicalColumn],
        ) -> impl Future<Output = Result<(), WriteError>> + Send {
            self.open();
            std::future::ready(Ok(()))
        }
    }

    impl Store for FlakyFactory {
        fn commit(
            &mut self,
            commit: &Commit<'_>,
        ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
            if commit.before_commit.is_some() {
                return std::future::ready(Err(CommitError::Permanent {
                    table: None,
                    sqlstate: String::new(),
                    redacted_message: "before_commit",
                }));
            }
            self.open();
            if self.state.fail_write.swap(false, Ordering::Relaxed) {
                self.state.open.store(false, Ordering::Relaxed);
                return std::future::ready(Err(CommitError::from(WriteError::test_driver(
                    "08006",
                    RetryHint::Retryable,
                    "timeout",
                ))));
            }
            let rows: u64 = commit
                .tables
                .iter()
                .map(|ops| u64::try_from(ops.ops.len()).unwrap_or(u64::MAX))
                .sum();
            std::future::ready(Ok(Committed {
                rows_expected: rows,
                rows_affected: rows,
            }))
        }
    }

    #[test]
    fn serving_transient_drops_writer_and_next_flush_reconnects() {
        let state = Arc::new(FlakyState {
            connects: AtomicUsize::new(0),
            open: AtomicBool::new(false),
            fail_write: AtomicBool::new(false),
        });
        let factory = FlakyFactory {
            state: Arc::clone(&state),
        };
        let mut dest = Flusher::new(factory, SchemaPolicy::default());

        let plan = {
            use stair_sink::{TableSchema, TableWrite, UpsertKey, WritePlan};
            WritePlan {
                writes: vec![TableWrite {
                    table: ObjectName::new("orders"),
                    schema: TableSchema {
                        columns: vec![LogicalColumn::new(
                            ColumnName::new("id"),
                            LogicalType::BigInt,
                        )],
                        key: UpsertKey::None,
                    },
                    rows: vec![vec![Value::BigInt(1)]],
                }],
                errors: vec![],
            }
        };

        block_on(dest.write(table_ops(&plan))).expect("first write");
        assert_eq!(state.connects.load(Ordering::Relaxed), 1);

        state.fail_write.store(true, Ordering::Relaxed);
        let err = block_on(dest.write(table_ops(&plan)))
            .map_err(|failure| failure.into_sink_error(stair_sink::DestinationId::new("warehouse")))
            .expect_err("transient");
        assert!(matches!(err, stair_sink::SinkError::Transient { .. }));

        block_on(dest.write(table_ops(&plan))).expect("reconnect");
        assert_eq!(state.connects.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn buffer_take_empties_before_first_write() {
        let mut buf = Buffer::new();
        buf.push(1u32);
        buf.push(2u32);
        let batch = buf.take();
        assert_eq!(batch, vec![1, 2]);
        assert!(buf.is_empty());
        assert!(
            buf.take().is_empty(),
            "take must leave the buffer empty before any write"
        );
    }
}
