// SPDX-License-Identifier: Apache-2.0
//! Worker metering (P20.1 D4, D8, D9): size samples and view refresh times are queued here,
//! scheduled function calls are counted (P12.46 SA14), and one task owns the flusher that reports every five
//! minutes over `ReportUsage`.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use stair_control::usage::ControlUsageSink;
use stair_rt::{CancellationToken, ServiceTask};
use stair_usage::{
    Counters, Flusher, InstanceId, Kind, OrgId, Producer, ProducerKind, RequestClass, Subject,
    SystemClock, Timestamp, Unit, UsageEvent, storage_id, until_next_window,
};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::membership::Controller;

/// The producers' end of this process's flusher. A push never waits on a send.
#[derive(Clone)]
pub(crate) struct Usage {
    producer: Producer,
    events: mpsc::UnboundedSender<UsageEvent>,
    requests: Arc<Counters>,
}

impl Usage {
    pub(crate) fn channel() -> (Self, mpsc::UnboundedReceiver<UsageEvent>) {
        let producer = Producer {
            kind: ProducerKind::Worker,
            instance: InstanceId::random(),
        };
        let (events, queued) = mpsc::unbounded_channel();
        let requests = Arc::new(Counters::default());
        (
            Self {
                producer,
                events,
                requests,
            },
            queued,
        )
    }

    /// A scheduled function that succeeded is one request of class `function`, as a direct
    /// call is.
    pub(crate) fn function_succeeded(&self, org: &str) {
        self.requests
            .add(&OrgId::new(org), RequestClass::Function, 1);
    }

    /// A committed view refresh is its run time in `workflow_seconds` (P12.46 SA14, A-SA8g).
    /// `event_id` is made from the run and the view, so a repeated refresh counts once.
    pub(crate) fn view_refreshed(&self, org: &str, event_id: Uuid, took: Duration) {
        let stop = Timestamp::from(SystemTime::now());
        // The receiver is gone only at shutdown; a lost event under-bills (D4).
        let _ = self.events.send(UsageEvent {
            event_id,
            org: OrgId::new(org),
            unit: Unit::WorkflowSeconds,
            kind: Kind::Incremental {
                start: stop - took,
                stop,
            },
            value: took.as_secs() + u64::from(took.subsec_nanos() > 0),
            classes: None,
            subject: None,
            producer: self.producer,
        });
    }

    /// Queues the current size of one Lake table or view.
    pub(crate) fn storage_sampled(&self, org: &OrgId, subject: &Subject, bytes: u64) {
        let time = Timestamp::from(SystemTime::now());
        // The receiver is gone only at shutdown; a lost sample is filled by the controller (D9).
        let _ = self.events.send(UsageEvent {
            event_id: storage_id(org, Unit::StorageLakeBytes, subject, time),
            org: org.clone(),
            unit: Unit::StorageLakeBytes,
            kind: Kind::Absolute { time },
            value: bytes,
            classes: None,
            subject: Some(subject.clone()),
            producer: self.producer,
        });
    }
}

/// Starts the flusher over `control`. Shutting the task down sends the open window.
pub(crate) fn start(control: Controller) -> (Usage, ServiceTask) {
    let (usage, events) = Usage::channel();
    let flusher = Flusher::new(
        Arc::clone(&usage.requests),
        usage.producer,
        Arc::new(ControlUsageSink(control)),
        Arc::new(SystemClock),
    );
    // Its own parent: the process token fires before the last runs finish.
    let task = ServiceTask::spawn_child("usage-flush", &CancellationToken::new(), move |stop| {
        flush_every_window(flusher, events, stop)
    });
    (usage, task)
}

/// Ticks at each five-minute mark until `stop`, then flushes the open window.
async fn flush_every_window(
    flusher: Flusher,
    mut events: mpsc::UnboundedReceiver<UsageEvent>,
    stop: CancellationToken,
) {
    let next_mark = tokio::time::sleep(until_next_window(SystemTime::now()));
    tokio::pin!(next_mark);
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            () = &mut next_mark => {
                flusher.tick().await.warn_on_loss();
                let wait = until_next_window(SystemTime::now());
                next_mark.as_mut().reset(tokio::time::Instant::now() + wait);
            }
            Some(event) = events.recv() => flusher.push(event),
        }
    }
    while let Ok(event) = events.try_recv() {
        flusher.push(event);
    }
    flusher.close().await.warn_on_loss();
}

#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use stair_usage::{Refusal, SinkError, UsageSink};

    use super::*;

    #[derive(Default)]
    struct Reported(Mutex<Vec<UsageEvent>>);

    #[async_trait]
    impl UsageSink for Reported {
        async fn report(&self, events: &[UsageEvent]) -> Result<Vec<Refusal>, SinkError> {
            self.0.lock().expect("events").extend_from_slice(events);
            Ok(Vec::new())
        }
    }

    impl Usage {
        /// The requests counted so far, as the next report would carry them.
        pub(crate) async fn counted(&self) -> Vec<UsageEvent> {
            let reported = Arc::new(Reported::default());
            Flusher::new(
                Arc::clone(&self.requests),
                self.producer,
                Arc::clone(&reported) as Arc<dyn UsageSink>,
                Arc::new(SystemClock),
            )
            .close()
            .await;
            std::mem::take(&mut *reported.0.lock().expect("events"))
        }
    }
}

#[cfg(test)]
mod tests {
    use stair_usage::TableId;

    use super::*;

    #[tokio::test]
    async fn function_usage_one_success_is_one_request_of_class_function() {
        let (usage, _queued) = Usage::channel();

        usage.function_succeeded("acme");
        usage.function_succeeded("acme");

        let events = usage.counted().await;
        let [event] = events.as_slice() else {
            panic!("{events:?}");
        };
        assert_eq!(
            (event.org.as_str(), event.unit, event.value),
            ("acme", Unit::Requests, 2)
        );
        assert_eq!(
            event.classes.as_ref().expect("classes"),
            &std::collections::BTreeMap::from([(RequestClass::Function, 2)])
        );
        assert_eq!(event.producer, usage.producer);
        assert!(usage.counted().await.is_empty(), "a count is reported once");
    }

    #[test]
    fn refresh_is_billed_as_its_run_time_rounded_up_under_its_own_id() {
        let (usage, mut queued) = Usage::channel();
        let event_id = Uuid::from_u128(7);

        usage.view_refreshed("acme", event_id, Duration::from_millis(1_200));

        let event = queued.try_recv().expect("queued");
        assert_eq!(
            (event.event_id, event.unit, event.value, event.org.as_str()),
            (event_id, Unit::WorkflowSeconds, 2, "acme")
        );
        let Kind::Incremental { start, stop } = event.kind else {
            panic!("{:?}", event.kind);
        };
        assert_eq!(stop - Duration::from_millis(1_200), start);
    }

    #[test]
    fn size_sample_is_one_absolute_lake_event_per_subject_and_hour() {
        let (usage, mut queued) = Usage::channel();
        let (org, subject) = (
            OrgId::new("acme"),
            Subject::Table(TableId(uuid::Uuid::nil())),
        );

        usage.storage_sampled(&org, &subject, 42);

        let event = queued.try_recv().expect("queued");
        let Kind::Absolute { time } = event.kind else {
            panic!("{:?}", event.kind);
        };
        assert_eq!(
            (event.unit, event.value, event.subject),
            (Unit::StorageLakeBytes, 42, Some(subject.clone()))
        );
        assert_eq!(
            event.event_id,
            storage_id(&org, Unit::StorageLakeBytes, &subject, time)
        );
    }
}
