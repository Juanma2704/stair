// SPDX-License-Identifier: Apache-2.0
use chrono::TimeDelta;
use stair_catalog::OrgRecords;
use stair_control::pb::control::UsageWindow;

use super::super::test_support::{Fixture, now};
use super::*;
use crate::credentials::OrgSets;

fn event(org: &str, unit: UsageUnit, value: u64) -> UsageEventWire {
    let stop_us = now().timestamp_micros();
    let window = usage_event_wire::Kind::Window(UsageWindow {
        start_us: stop_us - 1,
        stop_us,
    });
    let (kind, subject, classes) = match unit {
        UsageUnit::Requests => (window, None, [("read".to_owned(), value)].into()),
        UsageUnit::WorkflowSeconds => (window, None, Default::default()),
        unit => (
            usage_event_wire::Kind::TimeUs(stop_us),
            (unit == UsageUnit::StorageLakeBytes).then(|| "output:totals".to_owned()),
            Default::default(),
        ),
    };
    UsageEventWire {
        event_id: Uuid::new_v4().as_bytes().to_vec(),
        org_id: org.to_owned(),
        unit: unit.into(),
        kind: Some(kind),
        value,
        classes,
        subject,
        producer: Uuid::new_v4().to_string(),
    }
}

async fn report(
    fixture: &Fixture,
    worker: bool,
    events: Vec<UsageEventWire>,
) -> Vec<(u32, Reason)> {
    let message = ReportUsageRequest { events };
    let request = if worker {
        fixture.worker_call(message)
    } else {
        fixture.table_api(message)
    };
    let response = fixture
        .service
        .report_usage(request)
        .await
        .expect("answered");
    response
        .into_inner()
        .refused
        .iter()
        .map(|refusal| (refusal.index, refusal.reason()))
        .collect()
}

async fn stored(fixture: &Fixture) -> usize {
    let day = TimeDelta::days(1);
    fixture
        .usage
        .events_received(now() - day, now() + day)
        .await
        .expect("read")
        .len()
}

#[tokio::test]
async fn usage_ingest_refuses_each_bad_event_and_keeps_the_rest() {
    let mut fixture = Fixture::new(&["acme", "beta", "gone"]).await;
    fixture.hold(1, "acme");
    fixture.hold(2, "gone");
    fixture
        .records
        .mark_dropped(&OrgId::new("gone".to_owned()))
        .await
        .expect("drop");

    let refused = report(
        &fixture,
        true,
        vec![
            event("acme", UsageUnit::WorkflowSeconds, 3),
            event("beta", UsageUnit::WorkflowSeconds, 3),
            event("nobody", UsageUnit::WorkflowSeconds, 3),
            event("gone", UsageUnit::StorageLakeBytes, 10),
            event("acme", UsageUnit::WorkflowSeconds, 86_401),
        ],
    )
    .await;

    assert_eq!(
        refused,
        [
            (1, Reason::OrgNotServed),
            (2, Reason::OrgUnknown),
            (4, Reason::ValueOverCeiling),
        ]
    );
    assert_eq!(stored(&fixture).await, 2);
}

#[tokio::test]
async fn usage_ingest_binds_each_unit_to_its_caller() {
    let mut fixture = Fixture::new(&["acme"]).await;
    fixture.hold(1, "acme");

    let from_api = report(
        &fixture,
        false,
        vec![
            event("acme", UsageUnit::Requests, 2),
            event("acme", UsageUnit::StorageLakeBytes, 1),
            event("acme", UsageUnit::StorageOperationalBytes, 1),
        ],
    )
    .await;
    let from_worker = report(
        &fixture,
        true,
        vec![
            event("acme", UsageUnit::Requests, 2),
            event("acme", UsageUnit::StorageOperationalBytes, 1),
            event("acme", UsageUnit::StorageFilesBytes, 1),
        ],
    )
    .await;

    assert_eq!(
        from_api,
        [(1, Reason::UnitNotForCaller), (2, Reason::UnitNotForCaller)]
    );
    assert_eq!(
        from_worker,
        [
            (0, Reason::UnitNotForCaller),
            (1, Reason::UnitNotForCaller),
            (2, Reason::UnitNotForCaller),
        ]
    );
    assert_eq!(stored(&fixture).await, 1);
}

/// V22.
#[tokio::test]
async fn function_usage_a_worker_reports_requests_of_class_function_only() {
    let mut fixture = Fixture::new(&["acme"]).await;
    fixture.hold(1, "acme");
    let requests = |classes: &[&str]| {
        let mut wire = event("acme", UsageUnit::Requests, classes.len() as u64);
        wire.classes = classes
            .iter()
            .map(|class| ((*class).to_owned(), 1))
            .collect();
        wire
    };

    let refused = report(
        &fixture,
        true,
        vec![
            requests(&["function"]),
            requests(&["read"]),
            requests(&["write"]),
            requests(&["statement"]),
            requests(&["file"]),
            requests(&["function", "read"]),
        ],
    )
    .await;

    assert_eq!(
        refused,
        [1, 2, 3, 4, 5].map(|index| (index, Reason::UnitNotForCaller))
    );
    assert_eq!(stored(&fixture).await, 1);
}

#[tokio::test]
async fn usage_ingest_accepts_a_left_org_for_two_hours_only() {
    let fixture = Fixture::new(&["near", "far"]).await;
    for (org, minutes_before_stop) in [("near", 90), ("far", 150)] {
        let held: OrgSets = [(
            fixture.worker,
            [stair_catalog::OrgId::new(org.to_owned())].into(),
        )]
        .into();
        let left_at = now() - TimeDelta::minutes(minutes_before_stop);
        // `record` prunes against its own `now`, so the older removal is recorded on its own.
        fixture.assignments.record(&held, &OrgSets::new(), left_at);
    }

    let refused = report(
        &fixture,
        true,
        vec![
            event("near", UsageUnit::WorkflowSeconds, 1),
            event("far", UsageUnit::WorkflowSeconds, 1),
        ],
    )
    .await;

    assert_eq!(refused, [(1, Reason::OrgNotServed)]);
}

#[tokio::test]
async fn usage_ingest_refuses_malformed_events() {
    let fixture = Fixture::new(&["acme"]).await;
    let good = || event("acme", UsageUnit::Requests, 2);
    let mut short_id = good();
    short_id.event_id.pop();
    let mut no_kind = good();
    no_kind.kind = None;
    let mut wrong_sum = good();
    wrong_sum.value = 3;
    let mut unknown_class = good();
    unknown_class.classes = [("delete".to_owned(), 2)].into();
    let mut with_subject = good();
    with_subject.subject = Some("output:totals".to_owned());
    let mut bad_producer = good();
    bad_producer.producer = "SELECT 1".to_owned();
    let mut no_unit = good();
    no_unit.unit = 0;
    let mut bad_label = event("acme", UsageUnit::StorageLakeBytes, 1);
    bad_label.subject = Some("output:not a label".to_owned());

    let events = vec![
        short_id,
        no_kind,
        wrong_sum,
        unknown_class,
        with_subject,
        bad_producer,
        no_unit,
        bad_label,
        event("", UsageUnit::Requests, 2),
    ];
    let count = events.len();

    let refused = report(&fixture, false, events).await;

    assert_eq!(refused.len(), count);
    assert!(
        refused
            .iter()
            .all(|(_, reason)| *reason == Reason::Malformed)
    );
    assert_eq!(stored(&fixture).await, 0);
}

#[tokio::test]
async fn usage_ingest_refuses_an_oversized_call_and_an_unproven_worker() {
    let fixture = Fixture::new(&["acme"]).await;
    let oversized = ReportUsageRequest {
        events: vec![event("acme", UsageUnit::Requests, 1); 1_001],
    };
    let mut unproven = fixture.worker_call(ReportUsageRequest { events: Vec::new() });
    unproven.metadata_mut().remove("x-stair-worker-secret");

    let oversized = fixture
        .service
        .report_usage(fixture.table_api(oversized))
        .await;
    let unproven = fixture.service.report_usage(unproven).await;

    assert_eq!(
        oversized.map_err(|status| status.code()).err(),
        Some(tonic::Code::InvalidArgument)
    );
    assert_eq!(
        unproven.map_err(|status| status.code()).err(),
        Some(tonic::Code::Unauthenticated)
    );
}
