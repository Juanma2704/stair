// SPDX-License-Identifier: Apache-2.0
//! The `ReportUsage` side of a usage flusher (P20.1), shared by every producer that reports to
//! the controller.

use std::time::Duration;

use async_trait::async_trait;
use stair_usage::{
    Kind, Refusal, RefusalReason, RequestClass, SinkError, Unit, UsageEvent, UsageSink,
};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;

use crate::pb::control::stair_control_client::StairControlClient;
use crate::pb::control::{
    ReportUsageRequest, UsageEventWire, UsageRefusal, UsageRefusalReason, UsageUnit, UsageWindow,
    usage_event_wire,
};

/// A send that takes longer keeps its events for the next window.
const REPORT_DEADLINE: Duration = Duration::from_secs(5);

/// Reports a flusher's events to the controller.
pub struct ControlUsageSink<I>(pub StairControlClient<InterceptedService<Channel, I>>);

#[async_trait]
impl<I> UsageSink for ControlUsageSink<I>
where
    I: Interceptor + Clone + Send + Sync,
{
    async fn report(&self, events: &[UsageEvent]) -> Result<Vec<Refusal>, SinkError> {
        let request = ReportUsageRequest {
            events: events.iter().map(wire_event).collect(),
        };
        let mut control = self.0.clone();
        let reply = tokio::time::timeout(REPORT_DEADLINE, control.report_usage(request))
            .await
            .map_err(|_| SinkError("deadline elapsed".to_owned()))?
            .map_err(|status| SinkError(format!("{:?}", status.code())))?;
        Ok(reply.into_inner().refused.iter().map(refusal).collect())
    }
}

fn wire_event(event: &UsageEvent) -> UsageEventWire {
    let unit = match event.unit {
        Unit::StorageOperationalBytes => UsageUnit::StorageOperationalBytes,
        Unit::StorageLakeBytes => UsageUnit::StorageLakeBytes,
        Unit::StorageFilesBytes => UsageUnit::StorageFilesBytes,
        Unit::Requests => UsageUnit::Requests,
        Unit::WorkflowSeconds => UsageUnit::WorkflowSeconds,
    };
    let kind = match event.kind {
        Kind::Absolute { time } => usage_event_wire::Kind::TimeUs(time.timestamp_micros()),
        Kind::Incremental { start, stop } => usage_event_wire::Kind::Window(UsageWindow {
            start_us: start.timestamp_micros(),
            stop_us: stop.timestamp_micros(),
        }),
    };
    let classes = event.classes.iter().flatten().map(|(class, count)| {
        let name = match class {
            RequestClass::Read => "read",
            RequestClass::Write => "write",
            RequestClass::Statement => "statement",
            RequestClass::Function => "function",
            RequestClass::File => "file",
        };
        (name.to_owned(), *count)
    });
    UsageEventWire {
        event_id: event.event_id.as_bytes().to_vec(),
        org_id: event.org.as_str().to_owned(),
        unit: unit.into(),
        kind: Some(kind),
        value: event.value,
        classes: classes.collect(),
        subject: event.subject.as_ref().map(ToString::to_string),
        producer: event.producer.instance.as_uuid().to_string(),
    }
}

fn refusal(wire: &UsageRefusal) -> Refusal {
    let reason = match wire.reason() {
        UsageRefusalReason::UnitNotForCaller => RefusalReason::UnitNotForCaller,
        UsageRefusalReason::OrgNotServed => RefusalReason::OrgNotServed,
        UsageRefusalReason::OrgUnknown => RefusalReason::OrgUnknown,
        UsageRefusalReason::ValueOverCeiling => RefusalReason::ValueOverCeiling,
        UsageRefusalReason::Malformed | UsageRefusalReason::Unspecified => RefusalReason::Malformed,
    };
    Refusal {
        index: wire.index as usize,
        reason,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use stair_usage::{InstanceId, OrgId, Producer, ProducerKind, Timestamp, requests_id};

    use super::*;

    /// The controller refuses as malformed any class name or id shape it does not know.
    #[test]
    fn usage_wire_carries_the_names_the_controller_parses() {
        let instance = InstanceId::random();
        let org = OrgId::new("acme");
        let start = Timestamp::from_timestamp(600, 0).expect("time");
        let stop = Timestamp::from_timestamp(900, 0).expect("time");
        let classes = BTreeMap::from([
            (RequestClass::Read, 1),
            (RequestClass::Write, 2),
            (RequestClass::Statement, 3),
            (RequestClass::Function, 4),
            (RequestClass::File, 5),
        ]);
        let event = UsageEvent {
            event_id: requests_id(&instance, &org, start),
            org,
            unit: Unit::Requests,
            kind: Kind::Incremental { start, stop },
            value: 15,
            classes: Some(classes),
            subject: None,
            producer: Producer {
                kind: ProducerKind::TableApi,
                instance,
            },
        };
        let wire = wire_event(&event);
        assert_eq!(wire.event_id, event.event_id.as_bytes());
        assert_eq!(wire.unit(), UsageUnit::Requests);
        assert_eq!(wire.producer, instance.as_uuid().to_string());
        assert_eq!(
            wire.kind,
            Some(usage_event_wire::Kind::Window(UsageWindow {
                start_us: 600_000_000,
                stop_us: 900_000_000,
            }))
        );
        let mut names: Vec<(&str, u64)> = wire
            .classes
            .iter()
            .map(|(name, count)| (name.as_str(), *count))
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                ("file", 5),
                ("function", 4),
                ("read", 1),
                ("statement", 3),
                ("write", 2)
            ]
        );
    }
}
