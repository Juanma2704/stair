// SPDX-License-Identifier: Apache-2.0
use stair_bridge::Reason;
use stair_log::Partition;

use super::stop::{LakeCause, LakeStop, lake_stop};
use crate::task::RetryHint;

fn permanent(cause: LakeCause) -> LakeStop {
    LakeStop::Permanent {
        partition: Some(Partition::new(0)),
        cause,
    }
}

#[test]
fn lake_stop_fenced_and_retryable_restart() {
    let fenced = LakeStop::Fenced {
        table: "ns.t".to_owned(),
    };
    assert_eq!(lake_stop(fenced).retry_hint, RetryHint::Retryable);
    let retryable = LakeStop::Retryable("catalog down".to_owned());
    assert_eq!(lake_stop(retryable).retry_hint, RetryHint::Retryable);
}

#[test]
fn lake_stop_permanent_causes_never_restart() {
    for cause in [
        LakeCause::Fault(Reason::MissingRequiredField),
        LakeCause::NewerFormat,
        LakeCause::Gap,
        LakeCause::Watermark,
        LakeCause::Shape,
        LakeCause::KeyIndex,
    ] {
        assert_eq!(
            lake_stop(permanent(cause)).retry_hint,
            RetryHint::Permanent,
            "{cause:?}"
        );
    }
}

#[test]
fn lake_stop_newer_revision_stays_retryable() {
    assert_eq!(
        lake_stop(permanent(LakeCause::NewerRevision)).retry_hint,
        RetryHint::Retryable
    );
}

#[test]
fn lake_stop_every_stop_ends_the_task() {
    assert!(lake_stop(permanent(LakeCause::Gap)).stops_task());
}
