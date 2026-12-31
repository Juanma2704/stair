// SPDX-License-Identifier: Apache-2.0
//! Off-loop Sink source-binding probe. Catalog writes stay on the reconcile loop.
//!
//! Sink (and Batch) specs need partition bindings before they can place. The
//! probe reads the latest consuming-spec map, inspects broker metadata, and
//! sends proposals. The loop validates each proposal against the snapshot it
//! holds at apply time and writes [`JobSpecMutation::SetPartitionBinding`].

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rand::Rng;
use stair_catalog::{
    DesiredState, JobSpecMutation, Namespace, PartitionId, SpecId, TaskSpec, TopicName,
};
use stair_log::{LogProvision, ProvisionError, StreamId};
use stair_rt::{CancellationToken, ServiceTask};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, MissedTickBehavior};

const DISCOVERY_TASK: &str = "source-discovery";

/// Inspect failures that did not fail the controller.
static INSPECT_ERRORS: AtomicU64 = AtomicU64::new(0);

/// Broker metadata proposed for one consuming spec. Not a catalog write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BindingProposal {
    pub(crate) spec_id: SpecId,
    pub(crate) topic: TopicName,
    pub(crate) partitions: Vec<PartitionId>,
}

/// Every consuming spec in the snapshot, keyed by spec id.
#[must_use]
pub(crate) fn consuming_topics(desired: &DesiredState) -> BTreeMap<SpecId, TopicName> {
    let mut out = BTreeMap::new();
    for (_ns, doc) in desired.namespaces() {
        for spec in doc.specs.values() {
            if let Some(topic) = source_topic(&spec.body) {
                out.insert(spec.spec_id, topic.clone());
            }
        }
    }
    out
}

/// Source topic of a consuming spec. `OrgStore`, `Operational`, `Batch`, `Cdc` and `Egress` have
/// none.
#[must_use]
pub(crate) fn source_topic(body: &TaskSpec) -> Option<&TopicName> {
    match body {
        TaskSpec::Sink { stream, .. } => Some(stream),
        TaskSpec::Materialize { stream, .. } | TaskSpec::Parse { stream } => Some(stream),
        TaskSpec::OrgStore { .. }
        | TaskSpec::Operational { .. }
        | TaskSpec::Batch
        | TaskSpec::Cdc { .. }
        | TaskSpec::Egress { .. } => None,
    }
}

/// Validate a proposal against the snapshot held at apply time.
///
/// Dropped when the spec is gone, the topic no longer matches, the id set is
/// unchanged, or the partition list is empty. Never writes `Some([])`.
#[must_use]
pub(crate) fn binding_write(
    desired: &DesiredState,
    proposal: &BindingProposal,
) -> Option<(Namespace, JobSpecMutation)> {
    if proposal.partitions.is_empty() {
        return None;
    }
    for (ns, doc) in desired.namespaces() {
        let Some(spec) = doc.specs.get(&proposal.spec_id) else {
            continue;
        };
        let topic = source_topic(&spec.body)?;
        if topic != &proposal.topic {
            return None;
        }
        let mut incoming = proposal.partitions.clone();
        incoming.sort_unstable();
        incoming.dedup();
        if incoming.is_empty() {
            return None;
        }
        if let Some(stored) = doc.partition_bindings.get(&proposal.spec_id)
            && stored.as_slice() == incoming.as_slice()
        {
            return None;
        }
        return Some((
            ns.clone(),
            JobSpecMutation::SetPartitionBinding {
                spec_id: proposal.spec_id,
                partitions: incoming,
            },
        ));
    }
    None
}

/// One inspect pass: `describe` once per unique name. An absent stream, a stream with no
/// partitions and a refused name yield no proposal. A transient failure fails the pass.
pub(crate) async fn inspect_proposals<P: LogProvision + ?Sized>(
    provision: &P,
    topics: &BTreeMap<SpecId, TopicName>,
) -> Result<Vec<BindingProposal>, ProvisionError> {
    let mut unique: BTreeMap<TopicName, Vec<SpecId>> = BTreeMap::new();
    for (id, name) in topics {
        unique.entry(name.clone()).or_default().push(*id);
    }
    let mut out = Vec::new();
    for (name, spec_ids) in unique {
        let described = match provision.describe(&StreamId::new(name.as_str())).await {
            Ok(described) => described,
            Err(error) if error.is_transient() => return Err(error),
            Err(error) => {
                tracing::warn!(stream = name.as_str(), %error, "source discovery skipped a stream");
                continue;
            }
        };
        let Some(info) = described.filter(|info| !info.partitions.is_empty()) else {
            continue;
        };
        let partitions: Vec<PartitionId> = info
            .partitions
            .iter()
            .map(|partition| PartitionId::new(partition.index()))
            .collect();
        for spec_id in spec_ids {
            out.push(BindingProposal {
                spec_id,
                topic: name.clone(),
                partitions: partitions.clone(),
            });
        }
    }
    Ok(out)
}

/// Spawn the off-loop probe. Catalog writes stay with the caller.
pub(crate) fn spawn_probe(
    provision: Arc<dyn LogProvision>,
    mut topics: watch::Receiver<Arc<BTreeMap<SpecId, TopicName>>>,
    proposals: mpsc::Sender<Vec<BindingProposal>>,
    tick: Duration,
    parent: &CancellationToken,
) -> ServiceTask {
    ServiceTask::spawn_child(DISCOVERY_TASK, parent, move |shutdown| async move {
        let mut ticker = jittered_interval(tick);
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                _ = topics.changed() => {}
                _ = ticker.tick() => {}
            }
            let map = {
                let guard = topics.borrow_and_update();
                Arc::clone(&*guard)
            };
            match inspect_proposals(&*provision, &map).await {
                Ok(batch) if batch.is_empty() => {}
                Ok(batch) => {
                    if proposals.send(batch).await.is_err() {
                        break;
                    }
                }
                Err(err) => {
                    INSPECT_ERRORS.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        error = %err,
                        inspect_errors = INSPECT_ERRORS.load(Ordering::Relaxed),
                        "source discovery inspect failed"
                    );
                }
            }
        }
    })
}

fn jittered_interval(period: Duration) -> tokio::time::Interval {
    let delay = period.mul_f64(rand::rng().random_range(0.0..1.0));
    let mut ticker = tokio::time::interval_at(Instant::now() + delay, period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticker
}

#[cfg(test)]
mod tests {
    use super::*;
    use stair_catalog::{
        Namespace, NamespaceDoc, OrgId, Parallelism, Pipeline, PipelineId, PipelineKind,
        ProvisionPhase, SinkRef, TaskSpec, TaskSpecRecord,
    };
    use stair_log::{MemLog, ProvisionCall};

    fn sink_record(spec_id: u32, pipeline_id: u32, topic: &str) -> TaskSpecRecord {
        TaskSpecRecord {
            spec_id: SpecId::new(spec_id),
            pipeline_id: PipelineId::new(pipeline_id),
            spec_key: spec_id.to_string(),
            body: TaskSpec::Sink {
                stream: TopicName::new(topic),
                destination: SinkRef::new("warehouse"),
            },
            parallelism: None,
            input: None,
        }
    }

    #[test]
    fn batch_and_org_store_have_no_source() {
        assert!(source_topic(&TaskSpec::Batch).is_none());
        assert!(
            source_topic(&TaskSpec::OrgStore {
                org: OrgId::new("acme"),
            })
            .is_none()
        );
    }

    fn snapshot(spec: TaskSpecRecord, binding: Option<Vec<PartitionId>>) -> DesiredState {
        let ns = Namespace::Org(OrgId::new("acme"));
        let mut doc = NamespaceDoc::default();
        doc.pipelines.insert(
            spec.pipeline_id,
            Pipeline {
                pipeline_id: spec.pipeline_id,
                org_id: OrgId::new("acme"),
                kind: PipelineKind::Sink,
                phase: ProvisionPhase::Ready,
                parallelism: Parallelism::Singleton,
            },
        );
        let spec_id = spec.spec_id;
        if let Some(parts) = binding {
            doc.partition_bindings.insert(spec_id, parts);
        }
        doc.specs.insert(spec_id, spec);
        DesiredState::default().with_namespace(ns, doc)
    }

    fn proposal(n: u32) -> BindingProposal {
        BindingProposal {
            spec_id: SpecId::new(30),
            topic: TopicName::new("acme.raw"),
            partitions: (0..n).map(PartitionId::new).collect(),
        }
    }

    #[test]
    fn deleted_spec_is_dropped() {
        let desired = DesiredState::default();
        assert!(binding_write(&desired, &proposal(2)).is_none());
    }

    #[test]
    fn topic_mismatch_is_dropped() {
        let desired = snapshot(sink_record(30, 3, "acme.other"), None);
        assert!(binding_write(&desired, &proposal(2)).is_none());
    }

    #[test]
    fn unchanged_set_is_dropped() {
        let desired = snapshot(
            sink_record(30, 3, "acme.raw"),
            Some(vec![PartitionId::new(0), PartitionId::new(1)]),
        );
        assert!(binding_write(&desired, &proposal(2)).is_none());
    }

    #[test]
    fn empty_partitions_are_dropped() {
        let desired = snapshot(sink_record(30, 3, "acme.raw"), None);
        assert!(binding_write(&desired, &proposal(0)).is_none());
    }

    #[test]
    fn changed_set_writes_binding() {
        let desired = snapshot(sink_record(30, 3, "acme.raw"), None);
        let (ns, mutation) = binding_write(&desired, &proposal(2)).expect("write");
        assert_eq!(ns, Namespace::Org(OrgId::new("acme")));
        match mutation {
            JobSpecMutation::SetPartitionBinding {
                spec_id,
                partitions,
            } => {
                assert_eq!(spec_id, SpecId::new(30));
                assert_eq!(partitions, vec![PartitionId::new(0), PartitionId::new(1)]);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    fn topics_of(spec: u32, name: &str) -> BTreeMap<SpecId, TopicName> {
        BTreeMap::from([(SpecId::new(spec), TopicName::new(name))])
    }

    #[tokio::test]
    async fn missing_topic_yields_no_proposal() {
        let log = MemLog::new(3);
        let out = inspect_proposals(&log, &topics_of(1, "acme.raw"))
            .await
            .expect("inspect");
        assert!(out.is_empty());
    }

    #[tokio::test]
    async fn a_transient_describe_failure_is_err() {
        let log = MemLog::new(3);
        log.fail_next_provision();
        inspect_proposals(&log, &topics_of(1, "acme.raw"))
            .await
            .expect_err("unavailable");
    }

    #[tokio::test]
    async fn found_topic_emits_contiguous_ids_and_describes_each_name_once() {
        let log = MemLog::new(3);
        log.create_stream("acme.raw");
        let mut topics = topics_of(7, "acme.raw");
        topics.insert(SpecId::new(8), TopicName::new("acme.raw"));
        let out = inspect_proposals(&log, &topics).await.expect("inspect");
        assert_eq!(out.len(), 2);
        assert_eq!(
            out[0].partitions,
            vec![
                PartitionId::new(0),
                PartitionId::new(1),
                PartitionId::new(2)
            ]
        );
        assert_eq!(
            log.provision_calls(),
            [ProvisionCall::Describe(StreamId::new("acme.raw"))]
        );
    }

    /// A log that holds the stream with no partition.
    struct EmptyStream;

    #[async_trait::async_trait]
    impl LogProvision for EmptyStream {
        async fn ensure(
            &self,
            _: &StreamId,
            _: &stair_log::StreamSpec,
        ) -> Result<stair_log::StreamInfo, ProvisionError> {
            Err(ProvisionError::NotDurable)
        }

        async fn describe(
            &self,
            _: &StreamId,
        ) -> Result<Option<stair_log::StreamInfo>, ProvisionError> {
            Ok(Some(stair_log::StreamInfo { partitions: vec![] }))
        }
    }

    #[tokio::test]
    async fn zero_partitions_yields_nothing() {
        let out = inspect_proposals(&EmptyStream, &topics_of(7, "acme.raw"))
            .await
            .expect("inspect");
        assert!(out.is_empty());
    }

    #[tokio::test]
    async fn probe_emits_contiguous_ids_for_a_live_topic() {
        let log = Arc::new(MemLog::new(2));
        log.create_stream("acme.raw");
        let (_tx, rx) = watch::channel(Arc::new(topics_of(7, "acme.raw")));
        let (ptx, mut prx) = mpsc::channel(4);
        let shutdown = CancellationToken::new();
        let task = spawn_probe(log, rx, ptx, Duration::from_millis(5), &shutdown);
        let batch = tokio::time::timeout(Duration::from_secs(2), prx.recv())
            .await
            .expect("proposal")
            .expect("open");
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].partitions,
            vec![PartitionId::new(0), PartitionId::new(1)]
        );
        shutdown.cancel();
        let _ = task.shutdown().await;
    }

    #[tokio::test]
    async fn describe_failure_is_retried_on_the_next_tick() {
        let log = Arc::new(MemLog::new(1));
        log.create_stream("acme.raw");
        log.fail_next_provision();
        let (_tx, rx) = watch::channel(Arc::new(topics_of(7, "acme.raw")));
        let (ptx, mut prx) = mpsc::channel(4);
        let shutdown = CancellationToken::new();
        let task = spawn_probe(log.clone(), rx, ptx, Duration::from_millis(5), &shutdown);
        let batch = tokio::time::timeout(Duration::from_secs(2), prx.recv())
            .await
            .expect("retry proposal")
            .expect("open");
        assert_eq!(batch.len(), 1);
        assert!(log.provision_calls().len() >= 2);
        shutdown.cancel();
        let _ = task.shutdown().await;
    }
}
