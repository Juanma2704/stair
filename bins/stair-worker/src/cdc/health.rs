// SPDX-License-Identifier: Apache-2.0
//! CDC-L2: a gap is detected before it is published.

use stair_bridge::cdc::{Progress, SlotHealth, SystemId};

use super::CdcConfig;
use super::stop::RebuildReason;

/// What to do with the slot before streaming.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SlotVerdict {
    /// No record of this epoch: drop any leftover slot, create one, write the org row.
    FirstStart,
    /// Stream from the processed-through LSN.
    Stream {
        from: u64,
    },
    Rebuild(RebuildReason),
    /// The row's epoch is above the config's: this binding is stale.
    Stale,
}

/// The verdict for `row` (absent on a first start), the slot (absent when missing) and the
/// cluster the connection reached.
pub(crate) fn check_slot(
    cfg: &CdcConfig,
    row: Option<&Progress>,
    slot: Option<&SlotHealth>,
    sys: &SystemId,
) -> SlotVerdict {
    let Some(row) = row else {
        return SlotVerdict::FirstStart;
    };
    if row.slot_epoch < cfg.slot_epoch {
        return SlotVerdict::FirstStart;
    }
    if row.slot_epoch > cfg.slot_epoch {
        return SlotVerdict::Stale;
    }
    if row.system != *sys {
        return SlotVerdict::Rebuild(RebuildReason::IdentityChanged);
    }
    match slot {
        Some(health)
            if health.wal_status != "lost"
                && !health.conflicting
                && health.confirmed_flush <= row.processed_through =>
        {
            SlotVerdict::Stream {
                from: row.processed_through,
            }
        }
        _ => SlotVerdict::Rebuild(RebuildReason::SlotLost),
    }
}

/// D-CDC13: the slot is about to lose WAL: `unreserved`, or less than `threshold` bytes of
/// room. A server with no `max_slot_wal_keep_size` reports no room figure and never trips it.
pub(crate) fn wal_at_risk(health: &SlotHealth, threshold: u64) -> bool {
    health.wal_status == "unreserved"
        || health
            .safe_wal_size
            .is_some_and(|room| i128::from(room) < i128::from(threshold))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cdc::tests::config;

    fn row(epoch: u32, through: u64) -> Progress {
        Progress {
            slot_epoch: epoch,
            slot: "s".to_owned(),
            system: SystemId {
                system_id: 7,
                timeline: 1,
            },
            processed_through: through,
            tables: Vec::new(),
        }
    }

    fn slot(flush: u64) -> SlotHealth {
        SlotHealth {
            active_pid: None,
            wal_status: "reserved".to_owned(),
            confirmed_flush: flush,
            conflicting: false,
            safe_wal_size: None,
        }
    }

    #[test]
    fn wal_risk_is_unreserved_or_room_below_the_threshold() {
        let with = |status: &str, room| SlotHealth {
            wal_status: status.to_owned(),
            safe_wal_size: room,
            ..slot(0)
        };
        assert!(wal_at_risk(&with("unreserved", None), 100));
        assert!(wal_at_risk(&with("reserved", Some(99)), 100));
        assert!(!wal_at_risk(&with("reserved", Some(100)), 100));
        assert!(!wal_at_risk(&with("extended", None), 100));
    }

    const SYS: SystemId = SystemId {
        system_id: 7,
        timeline: 1,
    };

    #[test]
    fn a_missing_slot_at_the_same_epoch_is_lost_and_below_the_config_epoch_is_a_first_start() {
        let mut cfg = config();
        cfg.slot_epoch = 2;
        assert_eq!(
            check_slot(&cfg, Some(&row(2, 100)), None, &SYS),
            SlotVerdict::Rebuild(RebuildReason::SlotLost)
        );
        assert_eq!(
            check_slot(&cfg, Some(&row(1, 100)), None, &SYS),
            SlotVerdict::FirstStart
        );
        assert_eq!(check_slot(&cfg, None, None, &SYS), SlotVerdict::FirstStart);
        assert_eq!(
            check_slot(&cfg, Some(&row(3, 100)), None, &SYS),
            SlotVerdict::Stale
        );
    }

    #[test]
    fn a_healthy_slot_streams_and_each_damage_is_a_rebuild() {
        let mut cfg = config();
        cfg.slot_epoch = 1;
        let ok = row(1, 100);
        assert_eq!(
            check_slot(&cfg, Some(&ok), Some(&slot(90)), &SYS),
            SlotVerdict::Stream { from: 100 }
        );
        let ahead = slot(101);
        let lost = SlotHealth {
            wal_status: "lost".to_owned(),
            ..slot(90)
        };
        let conflicting = SlotHealth {
            conflicting: true,
            ..slot(90)
        };
        for damaged in [ahead, lost, conflicting] {
            assert_eq!(
                check_slot(&cfg, Some(&ok), Some(&damaged), &SYS),
                SlotVerdict::Rebuild(RebuildReason::SlotLost)
            );
        }
        let moved = SystemId {
            system_id: 7,
            timeline: 2,
        };
        assert_eq!(
            check_slot(&cfg, Some(&ok), Some(&slot(90)), &moved),
            SlotVerdict::Rebuild(RebuildReason::IdentityChanged)
        );
    }
}
