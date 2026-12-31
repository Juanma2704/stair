// SPDX-License-Identifier: Apache-2.0
use chrono::TimeDelta;
use stair_usage::Subject;

use super::super::test_support::{Fixture, now};
use super::*;

fn hour(org: &str, after_hours: i64, subject: Option<Subject>, value: i64) -> HourRow {
    let at = now() + TimeDelta::hours(after_hours);
    HourRow {
        org: OrgId::new(org),
        unit: Unit::StorageLakeBytes,
        subject,
        hour: at,
        billed_month: Month::of(at),
        value,
        flagged: false,
    }
}

fn request(grain: UsageGrain, days: i64) -> GetUsageRequest {
    GetUsageRequest {
        org_id: "acme".to_owned(),
        from_us: now().timestamp_micros(),
        to_us: (now() + TimeDelta::days(days)).timestamp_micros(),
        grain: grain.into(),
        unit: None,
    }
}

async fn read(fixture: &Fixture, grain: UsageGrain) -> Vec<(i64, i64, bool)> {
    let response = fixture
        .service
        .get_usage(fixture.table_api(request(grain, 31)))
        .await
        .expect("answered");
    response
        .into_inner()
        .rows
        .iter()
        .map(|row| {
            let after = row.period_start_us - now().timestamp_micros();
            (after / 3_600_000_000, row.value, row.closed)
        })
        .collect()
}

#[tokio::test]
async fn usage_read_sums_one_orgs_hours_to_the_grain() {
    let fixture = Fixture::new(&[]).await;
    let rows = [
        hour("acme", 0, Some(Subject::Database), 10),
        hour("acme", 0, Some(Subject::Files), 1),
        hour("acme", 1, Some(Subject::Database), 20),
        hour("acme", 24, Some(Subject::Database), 40),
        hour("beta", 0, Some(Subject::Database), 1000),
    ];
    fixture
        .usage
        .write_hours(&rows, now())
        .await
        .expect("write");

    assert_eq!(
        read(&fixture, UsageGrain::Hour).await,
        [(0, 11, false), (1, 20, false), (24, 40, false)]
    );
    assert_eq!(
        read(&fixture, UsageGrain::Day).await,
        [(0, 31, false), (24, 40, false)]
    );
    // `now` is the 10th, so the month starts nine days before it.
    assert_eq!(read(&fixture, UsageGrain::Month).await, [(-216, 71, false)]);

    fixture
        .usage
        .close_month(Month::of(now()), now())
        .await
        .expect("close");
    assert_eq!(read(&fixture, UsageGrain::Month).await, [(-216, 71, true)]);
}

#[tokio::test]
async fn usage_read_refuses_a_long_hourly_range_and_a_worker() {
    let fixture = Fixture::new(&[]).await;
    let code = |result: Result<Response<GetUsageResponse>, Status>| {
        result.map(|_| ()).map_err(|status| status.code())
    };

    let long = fixture.table_api(request(UsageGrain::Hour, 32));
    let daily = fixture.table_api(request(UsageGrain::Day, 32));
    let worker = fixture.worker_call(request(UsageGrain::Day, 1));

    assert_eq!(
        code(fixture.service.get_usage(long).await),
        Err(tonic::Code::InvalidArgument)
    );
    assert_eq!(code(fixture.service.get_usage(daily).await), Ok(()));
    assert_eq!(
        code(fixture.service.get_usage(worker).await),
        Err(tonic::Code::PermissionDenied)
    );
}
