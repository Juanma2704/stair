// SPDX-License-Identifier: Apache-2.0
//! The addresses `stair-server all` fills when the operator set none (P13.7 AS-4): the controller's
//! two gRPC listeners and the worker's two listeners bind loopback, and each role dials the
//! others there. Role subcommands fill nothing: they keep the role's own binds for multi-container
//! installs. An operator who moves `STAIR_CONTROL_LISTEN` also sets the two controller URLs.
//! Every subcommand fills `STAIR_DEPLOYMENT=oss` when it is unset (P13.7 D6).

use stair_rt::Deployment;

const LOOPBACK_DEFAULTS: [(&str, &str); 6] = [
    ("STAIR_CONTROL_LISTEN", "127.0.0.1:6600"),
    ("STAIR_ORG_LISTEN", "127.0.0.1:6601"),
    ("STAIR_WORKER_LISTEN", "127.0.0.1:6700"),
    ("STAIR_QUERY_LISTEN", "127.0.0.1:6800"),
    ("STAIR_CONTROLLER_ADDR", "http://127.0.0.1:6600"),
    ("STAIR_TABLE_API_CONTROLLER_URL", "http://127.0.0.1:6600"),
];

/// The defaults whose variable `is_set` reports unset.
fn missing(is_set: impl Fn(&str) -> bool) -> impl Iterator<Item = (&'static str, &'static str)> {
    LOOPBACK_DEFAULTS
        .into_iter()
        .filter(move |(key, _)| !is_set(key))
}

/// `oss` when the operator left the deployment unset or blank.
fn deployment_default(current: Option<&std::ffi::OsStr>) -> Option<&'static str> {
    current
        .is_none_or(|value| value.is_empty())
        .then_some("oss")
}

/// Sets `STAIR_DEPLOYMENT=oss` when unset.
///
/// # Safety
///
/// As [`fill_loopback_defaults`].
pub(crate) unsafe fn fill_deployment_default() {
    if let Some(value) = deployment_default(std::env::var_os(Deployment::ENV).as_deref()) {
        // SAFETY: the caller guarantees a single thread.
        unsafe { std::env::set_var(Deployment::ENV, value) };
    }
}

/// Sets every unset variable of the table.
///
/// # Safety
///
/// Call it before any other thread exists: `set_var` races a concurrent environment read.
pub(crate) unsafe fn fill_loopback_defaults() {
    for (key, value) in missing(|key| std::env::var_os(key).is_some()) {
        // SAFETY: the caller guarantees a single thread.
        unsafe { std::env::set_var(key, value) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_fills_every_listener_with_loopback() {
        for (key, value) in LOOPBACK_DEFAULTS {
            let host = value.trim_start_matches("http://");
            assert!(host.starts_with("127.0.0.1:"), "{key}={value}");
        }
        assert_eq!(missing(|_| false).count(), LOOPBACK_DEFAULTS.len());
    }

    #[test]
    fn server_defaults_an_unset_or_blank_deployment_to_oss() {
        use std::ffi::OsStr;
        assert_eq!(deployment_default(None), Some("oss"));
        assert_eq!(deployment_default(Some(OsStr::new(""))), Some("oss"));
        assert_eq!(deployment_default(Some(OsStr::new("cloud"))), None);
    }

    #[test]
    fn server_keeps_a_variable_the_operator_set() {
        let filled: Vec<_> = missing(|key| key == "STAIR_WORKER_LISTEN")
            .map(|(key, _)| key)
            .collect();
        assert_eq!(filled.len(), LOOPBACK_DEFAULTS.len() - 1);
        assert!(!filled.contains(&"STAIR_WORKER_LISTEN"));
    }
}
