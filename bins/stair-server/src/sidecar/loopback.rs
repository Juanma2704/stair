// SPDX-License-Identifier: Apache-2.0
//! `all` binds every internal port to loopback (P13.7 A1-D7). The controller and worker listeners
//! come from the operator's variables, so a non-loopback address stops the start, unless the
//! operator opts in with `STAIR_ALLOW_REMOTE_ROLES=true`. Lakekeeper's bind is fixed by the
//! supervisor and needs no check.

use std::net::SocketAddr;

const ALLOW_REMOTE_ROLES: &str = "STAIR_ALLOW_REMOTE_ROLES";

/// The listener variables `all` keeps on loopback: controller 6600 and 6601, worker 6700 and 6800.
const INTERNAL_LISTENERS: [&str; 4] = [
    "STAIR_CONTROL_LISTEN",
    "STAIR_ORG_LISTEN",
    "STAIR_WORKER_LISTEN",
    "STAIR_QUERY_LISTEN",
];

#[derive(Debug, thiserror::Error)]
#[error(
    "`{key}` is not a loopback `ip:port` address; `all` keeps internal ports on loopback, so \
     bind it to 127.0.0.1 or set `{ALLOW_REMOTE_ROLES}=true`"
)]
pub(crate) struct RemoteBind {
    key: &'static str,
}

/// `get` reads a variable. An unset listener is not checked: its role refuses to start without it.
pub(crate) fn check(get: impl Fn(&str) -> Option<String>) -> Result<(), RemoteBind> {
    if get(ALLOW_REMOTE_ROLES).as_deref() == Some("true") {
        return Ok(());
    }
    for key in INTERNAL_LISTENERS {
        let Some(value) = get(key) else { continue };
        if !value
            .parse::<SocketAddr>()
            .is_ok_and(|addr| addr.ip().is_loopback())
        {
            return Err(RemoteBind { key });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |key| {
            pairs
                .iter()
                .find(|(name, _)| *name == key)
                .map(|(_, value)| (*value).to_owned())
        }
    }

    /// SC-V9.
    #[test]
    fn loopback_refuses_a_remote_listener_unless_remote_roles_are_allowed() {
        let remote = [
            ("STAIR_CONTROL_LISTEN", "127.0.0.1:6600"),
            ("STAIR_ORG_LISTEN", "0.0.0.0:6601"),
        ];
        let refused = check(env(&remote)).expect_err("0.0.0.0 is not loopback");
        assert!(
            refused.to_string().contains("STAIR_ORG_LISTEN"),
            "{refused}"
        );

        let allowed = [remote[0], remote[1], ("STAIR_ALLOW_REMOTE_ROLES", "true")];
        assert!(check(env(&allowed)).is_ok());
    }

    #[test]
    fn loopback_accepts_ipv4_and_ipv6_loopback_and_unset_listeners() {
        let local = [
            ("STAIR_CONTROL_LISTEN", "127.0.0.1:6600"),
            ("STAIR_WORKER_LISTEN", "[::1]:6700"),
        ];
        assert!(check(env(&local)).is_ok());
    }

    #[test]
    fn loopback_refuses_a_listener_that_is_not_an_address() {
        let named = [("STAIR_QUERY_LISTEN", "localhost:6800")];
        assert!(check(env(&named)).is_err());
    }
}
