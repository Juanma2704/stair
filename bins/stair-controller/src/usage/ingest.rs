// SPDX-License-Identifier: Apache-2.0
//! `ReportUsage` (P20.1 D5, PD9): each event is judged on its own, in the order malformed, unit
//! for this caller, org known, org served, value ceiling.

use std::collections::{BTreeMap, BTreeSet};

use stair_catalog::{OrgId, StoredEvent};
use stair_control::pb::control::{
    ReportUsageRequest, ReportUsageResponse, UsageEventWire, UsageRefusal,
    UsageRefusalReason as Reason, UsageUnit, usage_event_wire,
};
use stair_org::names::TableLabel;
use stair_usage::{Kind, OutputLabel, RequestClass, Subject, TableId, Timestamp, Unit};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{UsageService, store_failure};
use crate::credentials::{Caller, caller};

/// The most events one call may carry.
const MAX_EVENTS_PER_REPORT: usize = 1_000;

impl UsageService {
    pub(crate) async fn report_usage(
        &self,
        request: Request<ReportUsageRequest>,
    ) -> Result<Response<ReportUsageResponse>, Status> {
        let caller = caller(&request, &self.registry)?;
        let events = request.into_inner().events;
        if events.len() > MAX_EVENTS_PER_REPORT {
            return Err(Status::invalid_argument(
                "at most 1000 usage events per call",
            ));
        }
        // Dropped records stay: an org's last events still count.
        let known: BTreeSet<OrgId> = self
            .records
            .all()
            .await
            .map_err(|error| {
                tracing::error!(%error, "usage ingest could not read the org records");
                Status::unavailable("org records unavailable")
            })?
            .into_iter()
            .map(|record| record.org)
            .collect();
        let received_at = self.clock.now();
        let mut accepted = Vec::new();
        let mut refused = Vec::new();
        for (index, wire) in (0u32..).zip(events) {
            match self.judge(caller, wire, &known, received_at) {
                Ok(event) => accepted.push(event),
                Err(reason) => refused.push(UsageRefusal {
                    index,
                    reason: reason.into(),
                }),
            }
        }
        self.store
            .insert_events(&accepted)
            .await
            .map_err(|error| store_failure(&error))?;
        for event in &accepted {
            stair_usage::metrics::event_ingested(&event.kind, event.received_at);
        }
        Ok(Response::new(ReportUsageResponse { refused }))
    }

    fn judge(
        &self,
        caller: Caller,
        wire: UsageEventWire,
        known: &BTreeSet<OrgId>,
        received_at: Timestamp,
    ) -> Result<StoredEvent, Reason> {
        let event = parse(wire, received_at).ok_or(Reason::Malformed)?;
        let unit_allowed = match caller {
            Caller::TableApi => event.unit == Unit::Requests,
            Caller::Worker(_) => match event.unit {
                Unit::WorkflowSeconds | Unit::StorageLakeBytes => true,
                // A scheduled function that succeeds is one request (P12.46 SA14). The worker
                // answers no other kind of request.
                Unit::Requests => event.classes.as_ref().is_some_and(|classes| {
                    classes.keys().all(|class| *class == RequestClass::Function)
                }),
                Unit::StorageOperationalBytes | Unit::StorageFilesBytes => false,
            },
        };
        if !unit_allowed {
            return Err(Reason::UnitNotForCaller);
        }
        let org = OrgId::new(event.org.as_str().to_owned());
        if !known.contains(&org) {
            return Err(Reason::OrgUnknown);
        }
        let happened = match event.kind {
            Kind::Absolute { time } => time,
            Kind::Incremental { stop, .. } => stop,
        };
        if let Caller::Worker(worker) = caller
            && !self.assignments.served(worker, &org, happened)
        {
            return Err(Reason::OrgNotServed);
        }
        if event.value > event.unit.ceiling() {
            return Err(Reason::ValueOverCeiling);
        }
        Ok(event)
    }
}

/// The wire event as a stored one, or `None` when any field does not fit its unit. The org is
/// bounded later: only an id with an org record is stored.
fn parse(wire: UsageEventWire, received_at: Timestamp) -> Option<StoredEvent> {
    let unit = unit_from_wire(wire.unit())?;
    let time = |micros| Timestamp::from_timestamp_micros(micros);
    let kind = match wire.kind? {
        usage_event_wire::Kind::TimeUs(at) => Kind::Absolute { time: time(at)? },
        usage_event_wire::Kind::Window(window) => Kind::Incremental {
            start: time(window.start_us)?,
            stop: time(window.stop_us)?,
        },
    };
    let classes = wire
        .classes
        .into_iter()
        .map(|(name, count)| Some((request_class(&name)?, count)))
        .collect::<Option<BTreeMap<_, _>>>()?;
    let subject = match wire.subject.as_deref() {
        Some(text) => Some(subject(text)?),
        None => None,
    };
    let shape_fits = match (unit, &kind, &subject) {
        (Unit::Requests, Kind::Incremental { start, stop }, None) => {
            let total = classes
                .values()
                .try_fold(0u64, |sum, count| sum.checked_add(*count));
            start <= stop && total == Some(wire.value)
        }
        (Unit::WorkflowSeconds, Kind::Incremental { start, stop }, None) => {
            start <= stop && classes.is_empty()
        }
        (Unit::StorageLakeBytes, Kind::Absolute { .. }, Some(_))
        | (Unit::StorageOperationalBytes | Unit::StorageFilesBytes, Kind::Absolute { .. }, None) => {
            classes.is_empty()
        }
        _ => false,
    };
    if !shape_fits || wire.org_id.is_empty() {
        return None;
    }
    Some(StoredEvent {
        event_id: Uuid::from_slice(&wire.event_id).ok()?,
        org: stair_usage::OrgId::new(wire.org_id),
        unit,
        kind,
        value: wire.value,
        classes: (unit == Unit::Requests).then_some(classes),
        subject,
        producer: Uuid::parse_str(&wire.producer).ok()?.to_string(),
        received_at,
    })
}

pub(super) fn unit_from_wire(unit: UsageUnit) -> Option<Unit> {
    match unit {
        UsageUnit::Unspecified => None,
        UsageUnit::StorageOperationalBytes => Some(Unit::StorageOperationalBytes),
        UsageUnit::StorageLakeBytes => Some(Unit::StorageLakeBytes),
        UsageUnit::StorageFilesBytes => Some(Unit::StorageFilesBytes),
        UsageUnit::Requests => Some(Unit::Requests),
        UsageUnit::WorkflowSeconds => Some(Unit::WorkflowSeconds),
    }
}

fn request_class(name: &str) -> Option<RequestClass> {
    match name {
        "read" => Some(RequestClass::Read),
        "write" => Some(RequestClass::Write),
        "statement" => Some(RequestClass::Statement),
        "function" => Some(RequestClass::Function),
        "file" => Some(RequestClass::File),
        _ => None,
    }
}

/// The subjects a producer may name: `table:<uuid>` and `output:<table label>`.
fn subject(text: &str) -> Option<Subject> {
    match text.split_once(':')? {
        ("table", id) => Some(Subject::Table(TableId(Uuid::parse_str(id).ok()?))),
        ("output", label) => {
            TableLabel::parse(label).ok()?;
            Some(Subject::Output(OutputLabel(label.to_owned())))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests;
