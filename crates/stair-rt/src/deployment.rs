// SPDX-License-Identifier: Apache-2.0
//! The one deployment flag, `STAIR_DEPLOYMENT`. The controller and the Table API read it (P13.6
//! AM-9); each insecure shortcut asks one predicate here, so a new unit adds a method, not a flag.

/// Which kind of deployment this process runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Deployment {
    /// A local engineer stack.
    Dev,
    /// A self-hosted open-source deployment.
    Oss,
    /// The hosted deployment. The default.
    #[default]
    Cloud,
}

impl Deployment {
    /// The environment key read at boot.
    pub const ENV: &'static str = "STAIR_DEPLOYMENT";

    /// `dev`, `oss` or `cloud`, exact and lowercase.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "dev" => Some(Self::Dev),
            "oss" => Some(Self::Oss),
            "cloud" => Some(Self::Cloud),
            _ => None,
        }
    }

    /// The controller creates org login roles itself from a named secret.
    pub fn dev_org_mode(self) -> bool {
        self == Self::Dev
    }

    /// The environment key that lets `cloud` call an anonymous catalog, when its value is `true`.
    pub const ANONYMOUS_CATALOG_ENV: &'static str = "STAIR_ICEBERG_ANONYMOUS";

    /// Lake catalog calls carry no credential. `cloud` keeps per-org catalog credentials unless
    /// [`Self::ANONYMOUS_CATALOG_ENV`] opts out, for a catalog that has no OIDC yet.
    pub fn anonymous_catalog(self) -> bool {
        let opted_out = std::env::var(Self::ANONYMOUS_CATALOG_ENV).is_ok_and(|v| v == "true");
        self.anonymous_catalog_when(opted_out)
    }

    fn anonymous_catalog_when(self, opted_out: bool) -> bool {
        self != Self::Cloud || opted_out
    }

    /// A `sqlite:` control catalog is legal.
    pub fn sqlite_catalog(self) -> bool {
        self == Self::Dev
    }

    /// Org sinks may reach private address ranges without an allow-list entry (SG-1: `oss`
    /// only; `dev` follows `cloud`).
    pub fn private_egress(self) -> bool {
        self == Self::Oss
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deployment_parse_accepts_three_exact_values() {
        for (raw, want) in [
            ("dev", Deployment::Dev),
            ("oss", Deployment::Oss),
            ("cloud", Deployment::Cloud),
        ] {
            assert_eq!(Deployment::parse(raw), Some(want));
        }
        assert!(Deployment::Oss.private_egress());
        assert!(!Deployment::Dev.private_egress());
        assert!(!Deployment::Cloud.private_egress());
        for raw in ["DEV", "prod", "", " dev", "dev\n"] {
            assert_eq!(Deployment::parse(raw), None, "{raw:?}");
        }
    }

    #[test]
    fn deployment_parse_predicates() {
        let table = [
            (Deployment::Dev, true, true, true),
            (Deployment::Oss, false, true, false),
            (Deployment::Cloud, false, false, false),
        ];
        for (d, org, anon, sqlite) in table {
            assert_eq!(d.dev_org_mode(), org);
            assert_eq!(d.anonymous_catalog(), anon);
            assert_eq!(d.sqlite_catalog(), sqlite);
        }
        assert_eq!(Deployment::default(), Deployment::Cloud);
    }

    #[test]
    fn cloud_calls_an_anonymous_catalog_only_when_opted_out() {
        assert!(!Deployment::Cloud.anonymous_catalog_when(false));
        assert!(Deployment::Cloud.anonymous_catalog_when(true));
        assert!(Deployment::Oss.anonymous_catalog_when(false));
    }
}
