// SPDX-License-Identifier: Apache-2.0
//! The usage path's own numbers (P20.1 PD17). No label names a tenant or a customer (UM-1).
//!
//! The flusher counts what a producer sent, lost or had refused; the controller's ingest and
//! fold, and the billing exporter, call the public functions.

use std::fmt;
use std::sync::LazyLock;

use stair_metrics::prometheus_client::encoding::LabelValueEncoder;
use stair_metrics::{
    Counter, EncodeLabelSet, EncodeLabelValue, Family, Histogram, Outcome, OutcomeLabels, Timer,
    Unit as MetricUnit, slow_latency,
};

use crate::event::{Kind, Timestamp};
use crate::flush::RefusalReason;
use crate::unit::Unit;

const UNITS: [Unit; 5] = [
    Unit::StorageOperationalBytes,
    Unit::StorageLakeBytes,
    Unit::StorageFilesBytes,
    Unit::Requests,
    Unit::WorkflowSeconds,
];

const REFUSAL_REASONS: [RefusalReason; 5] = [
    RefusalReason::UnitNotForCaller,
    RefusalReason::OrgNotServed,
    RefusalReason::OrgUnknown,
    RefusalReason::ValueOverCeiling,
    RefusalReason::Malformed,
];

impl EncodeLabelValue for Unit {
    fn encode(&self, encoder: &mut LabelValueEncoder) -> fmt::Result {
        EncodeLabelValue::encode(&self.as_str(), encoder)
    }
}

impl EncodeLabelValue for RefusalReason {
    fn encode(&self, encoder: &mut LabelValueEncoder) -> fmt::Result {
        let text = match self {
            Self::UnitNotForCaller => "unit_not_for_caller",
            Self::OrgNotServed => "org_not_served",
            Self::OrgUnknown => "org_unknown",
            Self::ValueOverCeiling => "value_over_ceiling",
            Self::Malformed => "malformed",
        };
        EncodeLabelValue::encode(&text, encoder)
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct UnitLabels {
    unit: Unit,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RefusedLabels {
    unit: Unit,
    reason: RefusalReason,
}

struct UsageMetrics {
    flushed: Family<UnitLabels, Counter>,
    dropped: Family<UnitLabels, Counter>,
    refused: Family<RefusedLabels, Counter>,
    ingest_lag: Histogram,
    fold_duration: Histogram,
    fills: Family<UnitLabels, Counter>,
    billing_sends: Family<OutcomeLabels, Counter>,
}

static USAGE: LazyLock<UsageMetrics> = LazyLock::new(|| {
    let metrics = UsageMetrics {
        flushed: Family::default(),
        dropped: Family::default(),
        refused: Family::default(),
        ingest_lag: slow_latency(),
        fold_duration: slow_latency(),
        fills: Family::default(),
        billing_sends: Family::default(),
    };
    for unit in UNITS {
        for family in [&metrics.flushed, &metrics.dropped, &metrics.fills] {
            drop(family.get_or_create(&UnitLabels { unit }));
        }
        for reason in REFUSAL_REASONS {
            drop(
                metrics
                    .refused
                    .get_or_create(&RefusedLabels { unit, reason }),
            );
        }
    }
    for outcome in [Outcome::Ok, Outcome::Error] {
        drop(
            metrics
                .billing_sends
                .get_or_create(&OutcomeLabels { outcome }),
        );
    }
    let mut registry = stair_metrics::registry();
    registry.register(
        "usage_events_flushed",
        "Usage events a producer sent and the controller stored",
        metrics.flushed.clone(),
    );
    registry.register(
        "usage_dropped_events",
        "Usage events lost because a producer's buffer was full",
        metrics.dropped.clone(),
    );
    registry.register(
        "usage_refused_events",
        "Usage events the controller will never accept, by reason",
        metrics.refused.clone(),
    );
    registry.register_with_unit(
        "usage_ingest_lag",
        "Time from the end of what an event measured to its receipt",
        MetricUnit::Seconds,
        metrics.ingest_lag.clone(),
    );
    registry.register_with_unit(
        "usage_fold_duration",
        "One fold of received events into hourly totals",
        MetricUnit::Seconds,
        metrics.fold_duration.clone(),
    );
    registry.register(
        "usage_fills",
        "Hours filled with the previous storage sample",
        metrics.fills.clone(),
    );
    registry.register(
        "billing_sends",
        "Hourly totals sent to the billing provider, by outcome",
        metrics.billing_sends.clone(),
    );
    drop(registry);
    metrics
});

/// Registers the families and primes every labelled series at zero.
pub fn init() {
    LazyLock::force(&USAGE);
}

pub(crate) fn flushed(unit: Unit) {
    USAGE.flushed.get_or_create(&UnitLabels { unit }).inc();
}

pub(crate) fn dropped(unit: Unit) {
    USAGE.dropped.get_or_create(&UnitLabels { unit }).inc();
}

pub(crate) fn refused(unit: Unit, reason: RefusalReason) {
    USAGE
        .refused
        .get_or_create(&RefusedLabels { unit, reason })
        .inc();
}

/// Records one stored event's lag. A producer clock ahead of this one reads as no lag.
pub fn event_ingested(kind: &Kind, received_at: Timestamp) {
    let measured_until = match *kind {
        Kind::Absolute { time } => time,
        Kind::Incremental { stop, .. } => stop,
    };
    let lag = (received_at - measured_until).to_std().unwrap_or_default();
    USAGE.ingest_lag.observe(lag.as_secs_f64());
}

/// Records one fold that wrote its hours.
pub fn fold_finished(timer: Timer) {
    timer.observe(&USAGE.fold_duration);
}

/// Records one stored fill.
pub fn hour_filled(unit: Unit) {
    USAGE.fills.get_or_create(&UnitLabels { unit }).inc();
}

/// Records one send to the billing provider.
pub fn billing_sent(outcome: Outcome) {
    USAGE
        .billing_sends
        .get_or_create(&OutcomeLabels { outcome })
        .inc();
}

/// The flushed, dropped and refused counts of one unit.
#[cfg(test)]
pub(crate) fn event_counts(unit: Unit, reason: RefusalReason) -> (u64, u64, u64) {
    (
        USAGE.flushed.get_or_create(&UnitLabels { unit }).get(),
        USAGE.dropped.get_or_create(&UnitLabels { unit }).get(),
        USAGE
            .refused
            .get_or_create(&RefusedLabels { unit, reason })
            .get(),
    )
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;

    use super::*;

    #[test]
    fn usage_metrics_follow_the_naming_rules() {
        init();
        let now = Timestamp::UNIX_EPOCH + TimeDelta::hours(1);
        let kind = Kind::Absolute {
            time: now - TimeDelta::seconds(90),
        };
        event_ingested(&kind, now);
        fold_finished(Timer::start());
        stair_metrics::assert_clean();

        let page = stair_metrics::encode();
        for series in [
            "stair_usage_events_flushed_total{unit=\"requests\"}",
            "stair_usage_dropped_events_total{unit=\"workflow_seconds\"}",
            "stair_usage_refused_events_total{unit=\"requests\",reason=\"org_unknown\"}",
            "stair_usage_ingest_lag_seconds_sum 90.0",
            "stair_usage_fold_duration_seconds_count 1",
            "stair_usage_fills_total{unit=\"storage_lake_bytes\"}",
            "stair_billing_sends_total{outcome=\"error\"} 0",
        ] {
            assert!(page.contains(series), "{series} missing:\n{page}");
        }
    }
}
