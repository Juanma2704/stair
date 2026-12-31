// SPDX-License-Identifier: Apache-2.0
//! The fence on every catalog write of one org apply (D-RW25 rule 2).

use std::collections::BTreeMap;
use std::future::Future;

use stair_catalog::{ApplyError, JobSpecStore, Namespace, OrgId, Revision, SpecId, TaskSpecRecord};
use stair_rt::CancellationToken;
use tokio::time::Instant;

use crate::admission::AdmissionError;

/// Write attempts per call, the first included.
const WRITE_ATTEMPTS: u32 = 3;

#[derive(Debug)]
pub(crate) enum ChainError {
    /// Another writer changed a spec of this org since the last accepted write.
    Conflict,
    /// Only phases moved, but every attempt lost the revision race.
    PhaseDrift,
    /// The request deadline passed before the write.
    Deadline,
    /// The catalog owner is lost; nothing more is written.
    Lost,
    Store(AdmissionError),
}

/// The org's spec map after the last write this call accepted. The loop moves
/// phases between our writes; a changed spec means someone else wrote.
pub(crate) struct OrgChain {
    ns: Namespace,
    specs: BTreeMap<SpecId, TaskSpecRecord>,
    until: Option<Instant>,
    lost: CancellationToken,
}

impl OrgChain {
    pub(crate) async fn begin(
        jobs: &dyn JobSpecStore,
        org: &OrgId,
        lost: CancellationToken,
    ) -> Self {
        let ns = Namespace::Org(org.clone());
        let specs = specs_of(jobs, &ns).await;
        Self {
            ns,
            specs,
            until: None,
            lost,
        }
    }

    /// From here every write first checks `until` (program § 4.2, step 6).
    pub(crate) fn guard_deadline(&mut self, until: Instant) {
        self.until = Some(until);
    }

    /// Runs `op` with the namespace's current revision. A lost race on the
    /// revision is retried while the specs are unchanged.
    // shortcut: progress writes bump the intent revision; P7.16 per-group revisions (decision 19) replace this.
    pub(crate) async fn write<T, F, Fut>(
        &mut self,
        jobs: &dyn JobSpecStore,
        mut op: F,
    ) -> Result<T, ChainError>
    where
        F: FnMut(Option<Revision>) -> Fut,
        Fut: Future<Output = Result<T, AdmissionError>>,
    {
        let mut attempts = 0;
        loop {
            if self.lost.is_cancelled() {
                return Err(ChainError::Lost);
            }
            if self.until.is_some_and(|until| Instant::now() >= until) {
                return Err(ChainError::Deadline);
            }
            let doc = jobs.namespace(self.ns.clone()).await;
            let none = BTreeMap::new();
            if *doc.as_ref().map_or(&none, |doc| &doc.specs) != self.specs {
                return Err(ChainError::Conflict);
            }
            if attempts == WRITE_ATTEMPTS {
                return Err(ChainError::PhaseDrift);
            }
            attempts += 1;
            let revision = doc.map_or_else(Revision::default, |doc| doc.revision);
            match op(Some(revision)).await {
                Ok(done) => {
                    self.specs = specs_of(jobs, &self.ns).await;
                    return Ok(done);
                }
                Err(AdmissionError::Catalog(ApplyError::RevisionConflict { .. })) => {}
                Err(err) => return Err(ChainError::Store(err)),
            }
        }
    }
}

async fn specs_of(jobs: &dyn JobSpecStore, ns: &Namespace) -> BTreeMap<SpecId, TaskSpecRecord> {
    jobs.namespace(ns.clone())
        .await
        .map(|doc| doc.specs.clone())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use stair_catalog::{
        CatalogStoreBackend, JobSpecMutation, Parallelism, Pipeline, PipelineId, PipelineKind,
        ProvisionPhase, SqlJobSpecStore, TaskSpec, TopicName,
    };
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    fn acme() -> OrgId {
        OrgId::new("acme")
    }

    fn ns() -> Namespace {
        Namespace::Org(acme())
    }

    fn spec(spec_id: u32, topic: &str) -> TaskSpecRecord {
        TaskSpecRecord {
            spec_id: SpecId::new(spec_id),
            pipeline_id: PipelineId::new(1),
            spec_key: "s".to_owned(),
            body: TaskSpec::Parse {
                stream: TopicName::new(topic),
            },
            parallelism: None,
            input: None,
        }
    }

    async fn seeded() -> SqlJobSpecStore {
        let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .unwrap();
        store
            .apply(
                ns(),
                None,
                JobSpecMutation::ReservePipelineIds(stair_catalog::Reserve::Run(
                    5.try_into().unwrap(),
                )),
            )
            .await
            .unwrap();
        store
            .apply(
                ns(),
                None,
                JobSpecMutation::CreatePipeline {
                    pipeline: Pipeline {
                        pipeline_id: PipelineId::new(1),
                        org_id: acme(),
                        kind: PipelineKind::Provision,
                        phase: ProvisionPhase::Pending,
                        parallelism: Parallelism::Singleton,
                    },
                    specs: vec![spec(100, "acme.one")],
                },
            )
            .await
            .unwrap();
        store
    }

    /// A phase move: the revision changes, the specs do not.
    async fn bump_phase(store: &SqlJobSpecStore, phase: ProvisionPhase) {
        store
            .apply(
                ns(),
                None,
                JobSpecMutation::SetProvisionPhase {
                    pipeline_id: PipelineId::new(1),
                    phase,
                },
            )
            .await
            .unwrap();
    }

    async fn conditional_noop(
        store: &SqlJobSpecStore,
        expected: Option<Revision>,
    ) -> Result<(), AdmissionError> {
        store
            .apply(
                ns(),
                expected,
                JobSpecMutation::SetProvisionPhase {
                    pipeline_id: PipelineId::new(1),
                    phase: ProvisionPhase::Provisioning,
                },
            )
            .await
            .map(drop)
            .map_err(AdmissionError::from)
    }

    #[tokio::test]
    async fn v27_a_phase_only_bump_is_retried_at_the_new_revision() {
        let store = seeded().await;
        let mut chain = OrgChain::begin(&store, &acme(), CancellationToken::new()).await;
        let calls = AtomicU32::new(0);
        let (store_ref, calls_ref) = (&store, &calls);

        chain
            .write(&store, |expected| async move {
                if calls_ref.fetch_add(1, Ordering::SeqCst) == 0 {
                    bump_phase(store_ref, ProvisionPhase::Provisioning).await;
                }
                store_ref
                    .apply(
                        ns(),
                        expected,
                        JobSpecMutation::SetProvisionPhase {
                            pipeline_id: PipelineId::new(1),
                            phase: ProvisionPhase::Ready,
                        },
                    )
                    .await
                    .map(drop)
                    .map_err(AdmissionError::from)
            })
            .await
            .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn v27_three_lost_races_with_equal_specs_are_phase_drift_and_no_fourth_write() {
        let store = seeded().await;
        let mut chain = OrgChain::begin(&store, &acme(), CancellationToken::new()).await;
        let calls = AtomicU32::new(0);
        let (store_ref, calls_ref) = (&store, &calls);

        let err = chain
            .write(&store, |expected| async move {
                let n = calls_ref.fetch_add(1, Ordering::SeqCst);
                // Alternate so the bump is always a legal phase move.
                let phase = if n % 2 == 0 {
                    ProvisionPhase::Provisioning
                } else {
                    ProvisionPhase::Failed
                };
                bump_phase(store_ref, phase).await;
                conditional_noop(store_ref, expected).await
            })
            .await
            .unwrap_err();

        assert!(matches!(err, ChainError::PhaseDrift), "{err:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn v27_a_changed_spec_is_a_conflict_and_no_later_write_happens() {
        let store = seeded().await;
        let mut chain = OrgChain::begin(&store, &acme(), CancellationToken::new()).await;
        store
            .apply(
                ns(),
                None,
                JobSpecMutation::ReplacePipelineSpecs {
                    pipeline_id: PipelineId::new(1),
                    specs: vec![spec(100, "acme.two")],
                },
            )
            .await
            .unwrap();
        let calls = AtomicU32::new(0);
        let (store_ref, calls_ref) = (&store, &calls);

        let err = chain
            .write(&store, |expected| async move {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                conditional_noop(store_ref, expected).await
            })
            .await
            .unwrap_err();

        assert!(matches!(err, ChainError::Conflict), "{err:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn v27_a_lost_owner_stops_the_call_before_its_next_write() {
        let store = seeded().await;
        let lost = CancellationToken::new();
        let mut chain = OrgChain::begin(&store, &acme(), lost.clone()).await;
        lost.cancel();
        let calls = AtomicU32::new(0);
        let (store_ref, calls_ref) = (&store, &calls);

        let err = chain
            .write(&store, |expected| async move {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                conditional_noop(store_ref, expected).await
            })
            .await
            .unwrap_err();

        assert!(matches!(err, ChainError::Lost), "{err:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn v27_a_passed_deadline_stops_the_call_before_its_next_write() {
        let store = seeded().await;
        let mut chain = OrgChain::begin(&store, &acme(), CancellationToken::new()).await;
        chain.guard_deadline(Instant::now());

        let err = chain
            .write(&store, |expected| conditional_noop(&store, expected))
            .await
            .unwrap_err();

        assert!(matches!(err, ChainError::Deadline), "{err:?}");
    }
}
