// SPDX-License-Identifier: Apache-2.0
//! Enable-time preflight (program § 4.6): read-only checks over the owning-role session that
//! refuse a CDC enable the server cannot carry. No DDL, no `SET`, no slot command.

use stair_bridge::{PgSession, SecretSource};
use stair_catalog::OrgId;

use super::OrgFailure;
use super::steps::{fail, open, permanent};
use crate::config::OrgDbAdmin;
use crate::names::storage::cdc_slot;

/// The server's main slot plus the temporary copy slot (D-CDC6); likewise walsenders.
const SLOTS_NEEDED: i64 = 2;
/// Postgres 16: `render_membership` grants with `SET FALSE` and `INHERIT FALSE`, and
/// `OBSERVE_MEMBERSHIP` reads `pg_auth_members.set_option`, both new in 16 (D2, D17).
const MIN_VERSION: i64 = 160_000;
/// Client connections the relay's worker holds on the org server (P12.44 D7).
const RELAY_CLIENT_SESSIONS: i64 = 3;

/// One row: version, `wal_level`, free slots, free walsenders, idle slot timeout, inactive slots
/// that hold WAL, `max_connections`, `superuser_reserved_connections`, client backends, whether
/// the role `rds_replication` exists, whether the owner can give the relay `REPLICATION`: by
/// granting that role when it exists (as `grant_replication` does), else by `rolreplication`.
const OBSERVE: &str = "\
SELECT current_setting('server_version_num'), current_setting('wal_level'), \
(current_setting('max_replication_slots')::int8 \
  - (SELECT count(*) FROM pg_catalog.pg_replication_slots))::text, \
(current_setting('max_wal_senders')::int8 \
  - (SELECT count(*) FROM pg_catalog.pg_stat_replication))::text, \
coalesce(current_setting('idle_replication_slot_timeout', true), '0'), \
coalesce((SELECT string_agg(slot_name::text, ',') FROM pg_catalog.pg_replication_slots \
  WHERE NOT active AND restart_lsn IS NOT NULL), ''), \
current_setting('max_connections'), current_setting('superuser_reserved_connections'), \
(SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE backend_type = 'client backend')::text, \
EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'rds_replication')::text, \
(CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'rds_replication') \
  THEN pg_catalog.pg_has_role(current_user, 'rds_replication', 'MEMBER WITH ADMIN OPTION') \
  ELSE coalesce((SELECT rolreplication FROM pg_catalog.pg_roles WHERE rolname = current_user), false) \
END)::text";

/// One row at controller start: version, then what the owner's own statements check: `CREATE
/// DATABASE` needs `rolcreatedb`, `CREATE ROLE` needs `rolcreaterole`, and `pg_terminate_backend`
/// needs `USAGE` of `pg_signal_backend` (a bare `MEMBER` granted `INHERIT FALSE` is not enough).
const START_PROBE: &str = "\
SELECT current_setting('server_version_num'), \
coalesce((SELECT rolcreatedb FROM pg_catalog.pg_roles WHERE rolname = current_user), false)::text, \
coalesce((SELECT rolcreaterole FROM pg_catalog.pg_roles WHERE rolname = current_user), false)::text, \
pg_catalog.pg_has_role(current_user, 'pg_signal_backend', 'USAGE')::text";

#[derive(Debug)]
pub(super) struct Observed {
    version: i64,
    wal_level: String,
    free_slots: i64,
    free_walsenders: i64,
    idle_timeout: String,
    inactive_slots: Vec<String>,
    max_connections: i64,
    reserved_connections: i64,
    client_sessions: i64,
    rds_replication_exists: bool,
    owner_may_give_replication: bool,
}

/// What the owning role can do that every provisioning run needs (A2-D2).
#[derive(Debug)]
struct OwnerCaps {
    can_create_databases: bool,
    can_create_roles: bool,
    can_signal_backends: bool,
}

impl Observed {
    /// Client connections the server still accepts from a role that is not a superuser.
    fn free_connections(&self) -> i64 {
        self.max_connections - self.reserved_connections - self.client_sessions
    }
}

/// The refusal for a server below [`MIN_VERSION`], naming the found and the needed number.
fn version_failure(found: i64) -> Option<String> {
    (found < MIN_VERSION).then(|| format!("server_version_num {found} is below {MIN_VERSION}"))
}

/// Every failed check, named. Empty means the enable may go on.
pub(super) fn preflight_failures(seen: &Observed) -> Vec<String> {
    let mut failed = Vec::new();
    failed.extend(version_failure(seen.version));
    if seen.wal_level != "logical" {
        failed.push(format!("wal_level is `{}`, not `logical`", seen.wal_level));
    }
    if seen.free_slots < SLOTS_NEEDED {
        failed.push(format!(
            "{} free replication slots, {SLOTS_NEEDED} needed",
            seen.free_slots
        ));
    }
    if seen.free_walsenders < SLOTS_NEEDED {
        failed.push(format!(
            "{} free walsenders, {SLOTS_NEEDED} needed",
            seen.free_walsenders
        ));
    }
    if seen.free_connections() < RELAY_CLIENT_SESSIONS {
        failed.push(format!(
            "{} free client connections ({} max, {} reserved, {} in use), {RELAY_CLIENT_SESSIONS} needed",
            seen.free_connections(),
            seen.max_connections,
            seen.reserved_connections,
            seen.client_sessions
        ));
    }
    // No setting names the relay's expected downtime, so any nonzero timeout refuses.
    let digits: String = seen
        .idle_timeout
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    if digits.chars().any(|digit| digit != '0') {
        failed.push(format!(
            "idle_replication_slot_timeout is `{}`, not 0",
            seen.idle_timeout
        ));
    }
    if !seen.owner_may_give_replication {
        failed.push(if seen.rds_replication_exists {
            "the owner cannot grant `rds_replication` (needs `MEMBER WITH ADMIN OPTION`)".to_owned()
        } else {
            "the owner lacks `REPLICATION` (`rolreplication`)".to_owned()
        });
    }
    failed
}

/// Every failed start check, named: the server floor, then each missing owner capability.
fn start_failures(found_version: i64, caps: &OwnerCaps) -> Vec<String> {
    let mut failed = Vec::new();
    failed.extend(version_failure(found_version));
    for (held, missing) in [
        (
            caps.can_create_databases,
            "the owner lacks `CREATEDB` (`rolcreatedb`)",
        ),
        (
            caps.can_create_roles,
            "the owner lacks `CREATEROLE` (`rolcreaterole`)",
        ),
        (
            caps.can_signal_backends,
            "the owner lacks `USAGE` of `pg_signal_backend`",
        ),
    ] {
        if !held {
            failed.push(missing.to_owned());
        }
    }
    failed
}

/// The refusal for a failed enable, naming every check.
fn refusal(failed: &[String]) -> OrgFailure {
    OrgFailure::Refused {
        reason: format!("cdc preflight failed: {}", failed.join("; ")),
    }
}

/// One read at controller start: every failed check of the org server and its owning role, named.
/// `Err` means the server could not be asked; the caller decides whether that stops the start.
/// A row that is short or unreadable counts as every item missing.
pub(crate) async fn start_refusal(pg: &OrgDbAdmin) -> Result<Vec<String>, OrgFailure> {
    let password = SecretSource::from_env()
        .resolve(&pg.password)
        .map_err(|_| permanent(pg.password.as_str(), "org database secret unreadable"))?;
    let mut session = open(pg, &password, &pg.maintenance_database).await?;
    let answer = session.query_rows_text(START_PROBE).await;
    session.close().await;
    let rows = answer.map_err(|err| fail("org server start probe", err))?;
    let cells: Vec<Option<String>> = rows.into_iter().next().unwrap_or_default();
    let held = |at: usize| cells.get(at).and_then(Option::as_deref) == Some("true");
    let found = cells
        .first()
        .and_then(Option::as_deref)
        .and_then(|cell| cell.parse().ok())
        .unwrap_or(0);
    let caps = OwnerCaps {
        can_create_databases: held(1),
        can_create_roles: held(2),
        can_signal_backends: held(3),
    };
    Ok(start_failures(found, &caps))
}

/// The relay role must log in with `REPLICATION` (B-CDC9). `state` is `observe_relay_role`'s
/// answer after the role was ensured: `ours` means `rolcanlogin` and `rolreplication` or `rds_replication` membership.
pub(super) fn role_refusal(state: &str, relay: &str) -> Option<OrgFailure> {
    (state != "ours").then(|| OrgFailure::Refused {
        reason: format!(
            "cdc relay role `{relay}` lacks login and replication (or rds_replication)"
        ),
    })
}

/// Observes the server and refuses a failed enable. Inactive foreign slots are logged only.
pub(super) async fn check(session: &mut PgSession, org: &OrgId) -> Result<(), OrgFailure> {
    let rows = session
        .query_rows_text(OBSERVE)
        .await
        .map_err(|err| fail("cdc preflight", err))?;
    let cells: Vec<String> = rows
        .into_iter()
        .next()
        .unwrap_or_default()
        .into_iter()
        .map(Option::unwrap_or_default)
        .collect();
    let [
        version,
        wal_level,
        slots,
        senders,
        idle_timeout,
        inactive,
        max,
        reserved,
        clients,
        rds_replication_exists,
        owner_may_give_replication,
    ] = cells.as_slice()
    else {
        return Err(OrgFailure::Refused {
            reason: "cdc preflight: the server answered an unexpected row".to_owned(),
        });
    };
    let own = cdc_slot(org);
    let seen = Observed {
        version: version.parse().unwrap_or(0),
        wal_level: wal_level.clone(),
        free_slots: slots.parse().unwrap_or(0),
        free_walsenders: senders.parse().unwrap_or(0),
        idle_timeout: idle_timeout.clone(),
        inactive_slots: inactive
            .split(',')
            .filter(|name| !name.is_empty() && *name != own)
            .map(str::to_owned)
            .collect(),
        max_connections: max.parse().unwrap_or(0),
        reserved_connections: reserved.parse().unwrap_or(0),
        client_sessions: clients.parse().unwrap_or(0),
        rds_replication_exists: rds_replication_exists == "true",
        owner_may_give_replication: owner_may_give_replication == "true",
    };
    if !seen.inactive_slots.is_empty() {
        tracing::warn!(
            slots = ?seen.inactive_slots,
            "inactive replication slots retain WAL on the org's server"
        );
    }
    let failed = preflight_failures(&seen);
    if failed.is_empty() {
        Ok(())
    } else {
        Err(refusal(&failed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn passing() -> Observed {
        Observed {
            version: 160_000,
            wal_level: "logical".to_owned(),
            free_slots: 2,
            free_walsenders: 2,
            idle_timeout: "0".to_owned(),
            inactive_slots: vec!["a".to_owned(), "b".to_owned()],
            max_connections: 76,
            reserved_connections: 3,
            client_sessions: 70,
            rds_replication_exists: false,
            owner_may_give_replication: true,
        }
    }

    fn all_caps() -> OwnerCaps {
        OwnerCaps {
            can_create_databases: true,
            can_create_roles: true,
            can_signal_backends: true,
        }
    }

    #[test]
    fn a_passing_server_returns_no_failure_even_with_inactive_foreign_slots() {
        assert!(preflight_failures(&passing()).is_empty());
    }

    #[test]
    fn each_failing_observation_is_named() {
        let cases = [
            (
                Observed {
                    version: 130_000,
                    ..passing()
                },
                "server_version_num",
            ),
            (
                Observed {
                    wal_level: "replica".to_owned(),
                    ..passing()
                },
                "wal_level",
            ),
            (
                Observed {
                    free_slots: 1,
                    ..passing()
                },
                "replication slots",
            ),
            (
                Observed {
                    free_walsenders: 1,
                    ..passing()
                },
                "walsenders",
            ),
            (
                Observed {
                    idle_timeout: "1d".to_owned(),
                    ..passing()
                },
                "idle_replication_slot_timeout",
            ),
            (
                Observed {
                    client_sessions: 71,
                    ..passing()
                },
                "free client connections",
            ),
        ];
        for (seen, name) in cases {
            let failed = preflight_failures(&seen);
            assert_eq!(failed.len(), 1, "{failed:?}");
            assert!(failed[0].contains(name), "{failed:?}");
        }
    }

    #[test]
    fn free_connections_count_the_reserved_ones_out() {
        assert_eq!(passing().free_connections(), RELAY_CLIENT_SESSIONS);
        let short = Observed {
            client_sessions: 71,
            ..passing()
        };
        let failed = preflight_failures(&short);
        assert_eq!(failed.len(), 1, "{failed:?}");
        for count in ["2 free", "76 max", "3 reserved", "71 in use", "3 needed"] {
            assert!(failed[0].contains(count), "{count}: {failed:?}");
        }
        let ignoring_reserved = Observed {
            client_sessions: 73,
            ..passing()
        };
        assert_eq!(
            preflight_failures(&ignoring_reserved).len(),
            1,
            "73 in use of 76 with 3 reserved is 0 free"
        );
    }

    #[test]
    fn a_refusal_names_every_failed_check() {
        let seen = Observed {
            version: 130_000,
            free_slots: 1,
            ..passing()
        };
        let OrgFailure::Refused { reason } = refusal(&preflight_failures(&seen)) else {
            panic!("not a refusal");
        };
        assert!(reason.contains("server_version_num") && reason.contains("replication slots"));
    }

    #[test]
    fn pg_floor_refuses_below_160000_and_names_both_numbers() {
        for found in [150_013, 159_999] {
            let reason = version_failure(found).expect("below the floor");
            assert!(
                reason.contains(&found.to_string()) && reason.contains("160000"),
                "{reason}"
            );
        }
        assert_eq!(version_failure(160_000), None);
        assert_eq!(version_failure(170_004), None);
    }

    #[test]
    fn pg_floor_cdc_preflight_passes_from_160000_only() {
        for version in [150_000, 159_999] {
            let seen = Observed {
                version,
                ..passing()
            };
            let failed = preflight_failures(&seen);
            assert_eq!(failed.len(), 1, "{failed:?}");
            assert!(failed[0].contains("server_version_num"), "{failed:?}");
        }
        assert!(preflight_failures(&passing()).is_empty());
    }

    #[test]
    fn a_relay_role_without_replication_is_refused_by_name() {
        let Some(OrgFailure::Refused { reason }) = role_refusal("foreign", "relay_x") else {
            panic!("not refused");
        };
        assert!(reason.contains("relay_x"));
        assert!(role_refusal("ours", "relay_x").is_none());
    }

    #[test]
    fn owner_caps_start_refuses_each_missing_item_by_name() {
        let cases = [
            (
                OwnerCaps {
                    can_create_databases: false,
                    ..all_caps()
                },
                "CREATEDB",
            ),
            (
                OwnerCaps {
                    can_create_roles: false,
                    ..all_caps()
                },
                "CREATEROLE",
            ),
            (
                OwnerCaps {
                    can_signal_backends: false,
                    ..all_caps()
                },
                "pg_signal_backend",
            ),
        ];
        for (caps, name) in cases {
            let failed = start_failures(160_000, &caps);
            assert_eq!(failed.len(), 1, "{failed:?}");
            assert!(failed[0].contains(name), "{failed:?}");
        }
    }

    #[test]
    fn owner_caps_start_names_every_missing_item_at_once() {
        let none = OwnerCaps {
            can_create_databases: false,
            can_create_roles: false,
            can_signal_backends: false,
        };
        let failed = start_failures(150_000, &none);
        assert_eq!(failed.len(), 4, "{failed:?}");
        for name in [
            "server_version_num",
            "CREATEDB",
            "CREATEROLE",
            "pg_signal_backend",
        ] {
            assert!(
                failed.iter().any(|item| item.contains(name)),
                "{name}: {failed:?}"
            );
        }
    }

    #[test]
    fn owner_caps_start_accepts_an_owner_with_all_and_does_not_ask_for_replication() {
        assert!(start_failures(160_000, &all_caps()).is_empty());
        assert!(start_failures(170_004, &all_caps()).is_empty());
    }

    #[test]
    fn owner_caps_cdc_refuses_an_owner_without_rolreplication() {
        let seen = Observed {
            owner_may_give_replication: false,
            ..passing()
        };
        let failed = preflight_failures(&seen);
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert!(failed[0].contains("rolreplication"), "{failed:?}");
    }

    #[test]
    fn owner_caps_cdc_refuses_an_owner_that_cannot_grant_rds_replication() {
        let seen = Observed {
            rds_replication_exists: true,
            owner_may_give_replication: false,
            ..passing()
        };
        let failed = preflight_failures(&seen);
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert!(failed[0].contains("rds_replication"), "{failed:?}");
    }

    #[test]
    fn owner_caps_cdc_accepts_an_rds_shaped_owner_that_can_grant() {
        let seen = Observed {
            rds_replication_exists: true,
            owner_may_give_replication: true,
            ..passing()
        };
        assert!(preflight_failures(&seen).is_empty());
    }

    #[test]
    fn owner_caps_cdc_names_replication_with_the_other_failed_checks() {
        let seen = Observed {
            wal_level: "replica".to_owned(),
            owner_may_give_replication: false,
            ..passing()
        };
        let failed = preflight_failures(&seen);
        assert_eq!(failed.len(), 2, "{failed:?}");
    }
}
