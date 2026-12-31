// SPDX-License-Identifier: Apache-2.0
//! The worker's egress policy for org sinks (P13.7 ticket 12c, SG-1).
//!
//! Built once at start from `STAIR_DEPLOYMENT`, `STAIR_SINK_ALLOW` and the endpoints this
//! process is configured to reach, then handed to every factory that opens a connection an org
//! document names.

use std::sync::Arc;

use stair_bridge::egress_policy::{AllowError, SINK_ALLOW_ENV};
use stair_bridge::{EgressPolicy, endpoint_host};
use stair_rt::Deployment;

/// Environment keys whose values name this deployment's own endpoints. A sink may never point
/// at one of them, whatever the allow list says.
const OWN_ENDPOINT_ENVS: &[&str] = &[
    "STAIR_CONTROLLER_ADDR",
    "STAIR_ORG_PG_HOST",
    "STAIR_ORG_PG_DIRECT_HOST",
    "STAIR_INTEGRATIONS_URL",
    "STAIR_ICEBERG_URI",
    "STAIR_ICEBERG_S3_ENDPOINT",
    "STAIR_KAFKA_BOOTSTRAP_SERVERS",
];

/// Why the policy could not be built. Boot stops on either.
#[derive(Debug, thiserror::Error)]
pub enum PolicyError {
    /// `STAIR_DEPLOYMENT` holds an unknown value.
    #[error("STAIR_DEPLOYMENT: expected `dev`, `oss` or `cloud`")]
    Deployment,
    /// An allow-list entry is malformed.
    #[error(transparent)]
    Allow(#[from] AllowError),
}

/// `STAIR_DEPLOYMENT`: unset or blank is `cloud`; an unknown value refuses to start.
pub(crate) fn deployment(raw: Option<&str>) -> Result<Deployment, PolicyError> {
    match raw {
        None | Some("") => Ok(Deployment::Cloud),
        Some(raw) => Deployment::parse(raw).ok_or(PolicyError::Deployment),
    }
}

/// The policy from a lookup of environment keys (the process environment at start).
pub(crate) fn from_lookup(
    env: impl Fn(&str) -> Option<String>,
) -> Result<Arc<EgressPolicy>, PolicyError> {
    let deployment = deployment(env(Deployment::ENV).as_deref())?;
    let own = OWN_ENDPOINT_ENVS
        .iter()
        .filter_map(|key| env(key))
        .flat_map(|value| {
            value
                .split(',')
                .filter_map(endpoint_host)
                .collect::<Vec<_>>()
        });
    let allow = env(SINK_ALLOW_ENV);
    let policy = EgressPolicy::new(deployment.private_egress(), allow.as_deref(), own)?;
    Ok(Arc::new(policy))
}

/// The policy from the process environment.
pub(crate) fn from_env() -> Result<Arc<EgressPolicy>, PolicyError> {
    from_lookup(|key| std::env::var(key).ok())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn build(pairs: &[(&str, &str)]) -> Result<Arc<EgressPolicy>, PolicyError> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        from_lookup(|key| map.get(key).cloned())
    }

    #[test]
    fn egress_policy_unset_deployment_is_cloud_and_refuses_private() {
        let policy = build(&[]).expect("policy");
        policy
            .check_host("10.0.0.5")
            .expect_err("cloud refuses private");
        policy
            .check_host("db.example.com")
            .expect("public name passes");
    }

    #[test]
    fn egress_policy_dev_follows_cloud_and_oss_allows_private() {
        let dev = build(&[("STAIR_DEPLOYMENT", "dev")]).expect("dev");
        dev.check_host("192.168.1.10")
            .expect_err("dev follows cloud");
        let oss = build(&[("STAIR_DEPLOYMENT", "oss")]).expect("oss");
        oss.check_host("192.168.1.10").expect("oss allows private");
        oss.check_host("127.0.0.1")
            .expect_err("loopback always refused");
    }

    #[test]
    fn egress_policy_unknown_deployment_or_bad_allow_entry_stops_boot() {
        assert!(matches!(
            build(&[("STAIR_DEPLOYMENT", "prod")]),
            Err(PolicyError::Deployment)
        ));
        let err = build(&[("STAIR_SINK_ALLOW", "10.0.0.0/40")]).expect_err("bad entry");
        assert!(err.to_string().contains("10.0.0.0/40"), "{err}");
    }

    #[test]
    fn egress_policy_own_endpoints_come_from_the_process_configuration() {
        let policy = build(&[
            ("STAIR_DEPLOYMENT", "oss"),
            ("STAIR_SINK_ALLOW", "org-pg.internal,10.0.0.0/8"),
            ("STAIR_CONTROLLER_ADDR", "http://controller.internal:6600"),
            ("STAIR_ORG_PG_HOST", "org-pg.internal"),
            ("STAIR_KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092"),
        ])
        .expect("policy");
        for host in ["controller.internal", "org-pg.internal", "kafka-2"] {
            let refused = policy.check_host(host).expect_err(host);
            assert!(refused.to_string().contains(host), "{refused}");
        }
    }
}
