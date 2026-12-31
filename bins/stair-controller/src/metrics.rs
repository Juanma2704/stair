// SPDX-License-Identifier: Apache-2.0
//! The controller's loop (P13.9 ticket 8): what woke it, how long each reconcile pass took,
//! the desired sets it pushed, the workers it knows, how long a command waited for admission,
//! and every org provisioning run. No label names an org, a pipeline or a worker.

use std::sync::LazyLock;

use stair_metrics::{
    Counter, EncodeLabelSet, Family, Gauge, Histogram, LATENCY, OutcomeLabels, Timer, Unit,
    histogram, label_values, slow_latency,
};

label_values! {
    /// What woke the reconcile loop.
    pub(crate) enum Wake {
        Command => "command",
        WorkerEvent => "worker_event",
        StreamEvent => "stream_event",
        StoreChange => "store_change",
        Proposals => "proposals",
        Tick => "tick",
    }
}

label_values! {
    /// A pushed desired set: work to run, or the empty set that stops a scope.
    pub(crate) enum PushKind {
        Apply => "apply",
        Stop => "stop",
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct WakeLabels {
    source: Wake,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct PushLabels {
    kind: PushKind,
}

type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

struct ControllerMetrics {
    wakes: Family<WakeLabels, Counter>,
    pass_duration: Histogram,
    pushes: Family<PushLabels, Counter>,
    workers: Gauge,
    admission_wait: Histogram,
    provisions: Family<OutcomeLabels, Counter>,
    provision_duration: Histograms<OutcomeLabels>,
    leading: Gauge,
}

static CONTROLLER: LazyLock<ControllerMetrics> = LazyLock::new(|| {
    let metrics = ControllerMetrics {
        wakes: Family::default(),
        pass_duration: histogram(LATENCY),
        pushes: Family::default(),
        workers: Gauge::default(),
        admission_wait: histogram(LATENCY),
        provisions: Family::default(),
        provision_duration: Family::new_with_constructor(slow_latency),
        leading: Gauge::default(),
    };
    let mut registry = stair_metrics::registry();
    let r = &mut *registry;
    r.register(
        "controller_wakes",
        "Reconcile loop wake-ups by source; each is followed by one pass",
        metrics.wakes.clone(),
    );
    r.register_with_unit(
        "controller_reconcile_duration",
        "One reconcile pass: snapshot, plan, diff and push",
        Unit::Seconds,
        metrics.pass_duration.clone(),
    );
    r.register(
        "controller_pushes",
        "Desired sets pushed to workers, by kind",
        metrics.pushes.clone(),
    );
    r.register(
        "controller_workers",
        "Workers in the registry at the last pass",
        metrics.workers.clone(),
    );
    r.register_with_unit(
        "controller_admission_wait",
        "Time an apply or drop command waited for an admission permit",
        Unit::Seconds,
        metrics.admission_wait.clone(),
    );
    r.register(
        "controller_org_provisions",
        "Org provisioning runs by outcome",
        metrics.provisions.clone(),
    );
    r.register_with_unit(
        "controller_org_provision_duration",
        "One org provisioning run: database, log, Lakekeeper and tables",
        Unit::Seconds,
        metrics.provision_duration.clone(),
    );
    r.register(
        "controller_leading",
        "1 while this controller leads, 0 while it waits for the lock",
        metrics.leading.clone(),
    );
    drop(registry);
    metrics
});

/// Registers the families and primes the failure series at zero.
pub(crate) fn init() {
    drop(CONTROLLER.provisions.get_or_create(&OutcomeLabels {
        outcome: stair_metrics::Outcome::Error,
    }));
}

pub(crate) fn leading(leads: bool) {
    CONTROLLER.leading.set(i64::from(leads));
}

pub(crate) fn woke(source: Wake) {
    CONTROLLER.wakes.get_or_create(&WakeLabels { source }).inc();
}

pub(crate) fn reconciled(timer: Timer, workers: usize) {
    timer.observe(&CONTROLLER.pass_duration);
    CONTROLLER
        .workers
        .set(i64::try_from(workers).unwrap_or(i64::MAX));
}

pub(crate) fn pushed(kind: PushKind) {
    CONTROLLER.pushes.get_or_create(&PushLabels { kind }).inc();
}

pub(crate) fn admitted(timer: Timer) {
    timer.observe(&CONTROLLER.admission_wait);
}

pub(crate) fn provisioned<T, E>(timer: Timer, result: &Result<T, E>) {
    let labels = OutcomeLabels::of(result);
    timer.observe(&CONTROLLER.provision_duration.get_or_create(&labels));
    CONTROLLER.provisions.get_or_create(&labels).inc();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn controller_metrics_count_wakes_and_keep_the_worker_gauge() {
        init();
        let ticks = || {
            CONTROLLER
                .wakes
                .get_or_create(&WakeLabels { source: Wake::Tick })
                .get()
        };
        let before = ticks();
        woke(Wake::Tick);
        assert_eq!(ticks(), before + 1);
        reconciled(Timer::start(), 3);
        leading(true);
        let page = stair_metrics::encode();
        assert!(page.contains("stair_controller_leading 1"), "{page}");
        assert!(page.contains("stair_controller_workers 3"), "{page}");
        assert!(
            page.contains("stair_controller_org_provisions_total{outcome=\"error\"}"),
            "{page}"
        );
    }

    #[test]
    fn controller_metrics_follow_the_naming_rules() {
        stair_metrics::init_process("controller", stair_metrics::Edition::Open);
        stair_bridge::init_metrics();
        init();
        woke(Wake::Tick);
        reconciled(Timer::start(), 1);
        pushed(PushKind::Apply);
        admitted(Timer::start());
        provisioned(Timer::start(), &Ok::<(), ()>(()));
        stair_metrics::assert_clean();
    }
}
