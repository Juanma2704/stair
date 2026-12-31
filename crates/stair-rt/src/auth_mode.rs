// SPDX-License-Identifier: Apache-2.0
//! `STAIR_AUTH_MODE` (spec D-CT51, pass 18): whether a failed Table API role
//! rule refuses the org (`enforce`) or only warns (`off`). The default depends on
//! `STAIR_DEPLOYMENT` (P13.7 D6, AS-1).

use std::env::{self, VarError};

use crate::Deployment;

/// The second switch `off` needs under `oss` (P13.7 OS-6).
const ALLOW_ENV: &str = "STAIR_ALLOW_UNAUTHENTICATED";

/// How the Table API and the controller treat a caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMode {
    /// A failed role rule only warns.
    Off,
    /// A failed role rule refuses the org.
    Enforce,
}

/// The auth mode or the deployment is missing or not one of the accepted values.
#[derive(Debug, thiserror::Error)]
#[error(
    "{} must be `off` or `enforce`; it must be set under `dev` and `cloud`, and `off` under `oss` needs {ALLOW_ENV}=true",
    AuthMode::ENV
)]
pub struct AuthModeError;

impl AuthMode {
    /// The environment key read at boot.
    pub const ENV: &'static str = "STAIR_AUTH_MODE";

    /// Reads the auth mode for the `STAIR_DEPLOYMENT` of this process. Unset is `Enforce`
    /// under `oss` and an error under `dev` and `cloud`; `off` under `oss` needs
    /// `STAIR_ALLOW_UNAUTHENTICATED=true`. Any value other than exact `off` or `enforce`,
    /// empty included, is an error, and so is an unknown deployment.
    pub fn from_env() -> Result<Self, AuthModeError> {
        let deployment = match env::var(Deployment::ENV).as_deref() {
            Err(VarError::NotPresent) | Ok("") => Deployment::Cloud,
            Ok(raw) => Deployment::parse(raw).ok_or(AuthModeError)?,
            Err(VarError::NotUnicode(_)) => return Err(AuthModeError),
        };
        let allow = env::var(ALLOW_ENV).as_deref() == Ok("true");
        match env::var(Self::ENV) {
            Ok(value) => Self::resolve(Some(&value), deployment, allow),
            Err(VarError::NotPresent) => Self::resolve(None, deployment, allow),
            Err(VarError::NotUnicode(_)) => Err(AuthModeError),
        }
    }

    fn resolve(
        value: Option<&str>,
        deployment: Deployment,
        allow_unauthenticated: bool,
    ) -> Result<Self, AuthModeError> {
        match (value, deployment) {
            (None, Deployment::Oss) => Ok(Self::Enforce),
            (None, Deployment::Dev | Deployment::Cloud) => Err(AuthModeError),
            (Some(value), _) => match Self::parse(value)? {
                Self::Off if deployment == Deployment::Oss && !allow_unauthenticated => {
                    Err(AuthModeError)
                }
                mode => Ok(mode),
            },
        }
    }

    fn parse(value: &str) -> Result<Self, AuthModeError> {
        match value {
            "off" => Ok(Self::Off),
            "enforce" => Ok(Self::Enforce),
            _ => Err(AuthModeError),
        }
    }

    /// `off` or `enforce`, as the environment writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Enforce => "enforce",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_two_modes() {
        assert_eq!(AuthMode::parse("off").unwrap(), AuthMode::Off);
        assert_eq!(AuthMode::parse("enforce").unwrap(), AuthMode::Enforce);
    }

    #[test]
    fn rejects_everything_else() {
        for value in ["OFF", "", "disabled", "Enforce", " off"] {
            assert!(AuthMode::parse(value).is_err(), "{value:?}");
        }
    }

    #[test]
    fn auth_mode_oss_defaults_to_enforce_and_off_needs_the_second_switch() {
        let oss = |value, allow| AuthMode::resolve(value, Deployment::Oss, allow);
        assert_eq!(oss(None, false).unwrap(), AuthMode::Enforce);
        assert_eq!(oss(Some("enforce"), false).unwrap(), AuthMode::Enforce);
        assert!(oss(Some("off"), false).is_err());
        assert_eq!(oss(Some("off"), true).unwrap(), AuthMode::Off);
        assert!(oss(Some("bogus"), true).is_err());
    }

    #[test]
    fn auth_mode_dev_and_cloud_refuse_an_unset_mode() {
        for deployment in [Deployment::Dev, Deployment::Cloud] {
            assert!(AuthMode::resolve(None, deployment, true).is_err());
            assert_eq!(
                AuthMode::resolve(Some("off"), deployment, false).unwrap(),
                AuthMode::Off
            );
            assert_eq!(
                AuthMode::resolve(Some("enforce"), deployment, false).unwrap(),
                AuthMode::Enforce
            );
        }
    }

    #[test]
    fn names_round_trip() {
        for mode in [AuthMode::Off, AuthMode::Enforce] {
            assert_eq!(AuthMode::parse(mode.as_str()).unwrap(), mode);
        }
    }
}
