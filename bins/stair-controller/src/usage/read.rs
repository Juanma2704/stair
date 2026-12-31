// SPDX-License-Identifier: Apache-2.0
//! `GetUsage` (P20.1 D12): one org's hourly totals, summed to the asked grain across subjects.

use std::collections::BTreeMap;

use chrono::{Datelike, DurationRound, TimeDelta};
use stair_catalog::{HourRow, Month, UsageQuery};
use stair_control::pb::control::{
    GetUsageRequest, GetUsageResponse, UsageGrain, UsageRow, UsageUnit,
};
use stair_usage::{OrgId, Timestamp, Unit};
use tonic::{Request, Response, Status};

use super::ingest::unit_from_wire;
use super::{UsageService, store_failure};
use crate::credentials::{CallerKind, only};

/// The widest range an hourly read may ask for.
const MAX_HOURLY_RANGE: TimeDelta = TimeDelta::days(31);

impl UsageService {
    /// The Table API checks who may read the org; the controller checks only that it asks.
    pub(crate) async fn get_usage(
        &self,
        request: Request<GetUsageRequest>,
    ) -> Result<Response<GetUsageResponse>, Status> {
        only(&request, CallerKind::TableApi)?;
        let request = request.into_inner();
        let invalid = Status::invalid_argument;
        let grain = request.grain();
        if grain == UsageGrain::Unspecified {
            return Err(invalid("grain is hour, day or month"));
        }
        let time = |micros| {
            Timestamp::from_timestamp_micros(micros).ok_or_else(|| invalid("time out of range"))
        };
        let (from, to) = (time(request.from_us)?, time(request.to_us)?);
        if request.org_id.is_empty() || from >= to {
            return Err(invalid(
                "an org and a range with from before to are required",
            ));
        }
        if grain == UsageGrain::Hour && to - from > MAX_HOURLY_RANGE {
            return Err(invalid("an hourly read covers at most 31 days"));
        }
        let unit = match request.unit {
            Some(_) => Some(unit_from_wire(request.unit()).ok_or_else(|| invalid("unknown unit"))?),
            None => None,
        };
        let query = UsageQuery {
            org: OrgId::new(request.org_id),
            from,
            to,
            unit,
        };
        let hours = self
            .store
            .hours(&query)
            .await
            .map_err(|error| store_failure(&error))?;
        let closed = self
            .store
            .closed_months()
            .await
            .map_err(|error| store_failure(&error))?;
        let rows = sum_periods(&hours, grain)
            .into_iter()
            .map(
                |((period_start, unit, billed_month), (value, flagged))| UsageRow {
                    unit: wire_unit(unit).into(),
                    period_start_us: period_start.timestamp_micros(),
                    billed_month: billed_month.to_string(),
                    value,
                    flagged,
                    closed: closed.contains_key(&billed_month),
                },
            )
            .collect();
        Ok(Response::new(GetUsageResponse { rows }))
    }
}

/// `(period start, unit, billed month)` to `(value, any hour flagged)`.
fn sum_periods(
    hours: &[HourRow],
    grain: UsageGrain,
) -> BTreeMap<(Timestamp, Unit, Month), (i64, bool)> {
    let mut periods = BTreeMap::new();
    for row in hours {
        let day = row
            .hour
            .duration_trunc(TimeDelta::days(1))
            .unwrap_or(row.hour);
        let start = match grain {
            UsageGrain::Day => day,
            UsageGrain::Month => day.with_day(1).unwrap_or(day),
            UsageGrain::Hour | UsageGrain::Unspecified => row.hour,
        };
        let (value, flagged) = periods
            .entry((start, row.unit, row.billed_month))
            .or_insert((0i64, false));
        *value = value.saturating_add(row.value);
        *flagged |= row.flagged;
    }
    periods
}

fn wire_unit(unit: Unit) -> UsageUnit {
    match unit {
        Unit::StorageOperationalBytes => UsageUnit::StorageOperationalBytes,
        Unit::StorageLakeBytes => UsageUnit::StorageLakeBytes,
        Unit::StorageFilesBytes => UsageUnit::StorageFilesBytes,
        Unit::Requests => UsageUnit::Requests,
        Unit::WorkflowSeconds => UsageUnit::WorkflowSeconds,
    }
}

#[cfg(test)]
mod tests;
