// SPDX-License-Identifier: Apache-2.0
//! The subcommand line (P13.7 D3, V37). No flag parser: the grammar is one word, and
//! `admin-token` takes the one flag `--rotate`.

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Command {
    /// The controller, one worker and the Table API in one process (the default).
    All,
    Controller,
    Worker,
    TableApi,
    /// Prints the effective configuration, secrets as `set` or `unset`, then every problem. With a
    /// role it fills no defaults and checks that role alone (A3-D4).
    CheckConfig(Option<Role>),
    /// Exit 0 when the Table API answers and the controller accepts a connection (A1-D10).
    Healthcheck,
    /// Replaces the bootstrap admin token.
    AdminTokenRotate,
    /// Lakekeeper's terms and warehouse (A1-D6); without a flag it prints the terms link.
    LakeBootstrap(LakeBootstrap),
}

/// A standalone role, as `check-config --role` names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    Controller,
    Worker,
    TableApi,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct LakeBootstrap {
    pub accept_terms: bool,
    pub reset_credential: bool,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum UsageError {
    #[error("unknown subcommand `{0}`")]
    Unknown(String),
    #[error("`{subcommand}` takes no argument, got `{argument}`")]
    UnexpectedArgument {
        subcommand: &'static str,
        argument: String,
    },
    #[error("`admin-token` needs exactly `--rotate`")]
    AdminTokenNeedsRotate,
    #[error("`check-config --role` needs `controller`, `worker` or `table-api`")]
    RoleNeedsValue,
    #[error("`lake` needs `bootstrap`, then `--accept-lakekeeper-terms` or `--reset-credential`")]
    LakeNeedsBootstrap,
}

pub(crate) const USAGE: &str = "usage: stair-server [all | controller | worker | table-api | check-config [--role controller|worker|table-api] | healthcheck | admin-token --rotate | lake bootstrap [--accept-lakekeeper-terms] [--reset-credential]]";

/// Parses the arguments after the program name. No argument is `all`.
pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Command, UsageError> {
    let mut args = args.into_iter();
    let Some(subcommand) = args.next() else {
        return Ok(Command::All);
    };
    let (command, name) = match subcommand.as_str() {
        "all" => (Command::All, "all"),
        "controller" => (Command::Controller, "controller"),
        "worker" => (Command::Worker, "worker"),
        "table-api" => (Command::TableApi, "table-api"),
        "check-config" => return parse_check_config(args),
        "healthcheck" => (Command::Healthcheck, "healthcheck"),
        "admin-token" => {
            return match (args.next().as_deref(), args.next()) {
                (Some("--rotate"), None) => Ok(Command::AdminTokenRotate),
                _ => Err(UsageError::AdminTokenNeedsRotate),
            };
        }
        "lake" => return parse_lake_bootstrap(args),
        _ => return Err(UsageError::Unknown(subcommand)),
    };
    match args.next() {
        None => Ok(command),
        Some(argument) => Err(UsageError::UnexpectedArgument {
            subcommand: name,
            argument,
        }),
    }
}

fn parse_check_config(mut args: impl Iterator<Item = String>) -> Result<Command, UsageError> {
    let unexpected = |argument| UsageError::UnexpectedArgument {
        subcommand: "check-config",
        argument,
    };
    let Some(flag) = args.next() else {
        return Ok(Command::CheckConfig(None));
    };
    if flag != "--role" {
        return Err(unexpected(flag));
    }
    let role = match args.next().as_deref() {
        Some("controller") => Role::Controller,
        Some("worker") => Role::Worker,
        Some("table-api") => Role::TableApi,
        _ => return Err(UsageError::RoleNeedsValue),
    };
    match args.next() {
        None => Ok(Command::CheckConfig(Some(role))),
        Some(argument) => Err(unexpected(argument)),
    }
}

fn parse_lake_bootstrap(mut args: impl Iterator<Item = String>) -> Result<Command, UsageError> {
    if args.next().as_deref() != Some("bootstrap") {
        return Err(UsageError::LakeNeedsBootstrap);
    }
    let mut flags = LakeBootstrap::default();
    for argument in args {
        match argument.as_str() {
            "--accept-lakekeeper-terms" => flags.accept_terms = true,
            "--reset-credential" => flags.reset_credential = true,
            _ => {
                return Err(UsageError::UnexpectedArgument {
                    subcommand: "lake bootstrap",
                    argument,
                });
            }
        }
    }
    Ok(Command::LakeBootstrap(flags))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_words(words: &[&str]) -> Result<Command, UsageError> {
        parse(words.iter().map(|word| (*word).to_owned()))
    }

    #[test]
    fn server_parses_every_subcommand() {
        let cases = [
            (&[][..], Command::All),
            (&["all"], Command::All),
            (&["controller"], Command::Controller),
            (&["worker"], Command::Worker),
            (&["table-api"], Command::TableApi),
            (&["check-config"], Command::CheckConfig(None)),
            (
                &["check-config", "--role", "table-api"],
                Command::CheckConfig(Some(Role::TableApi)),
            ),
            (&["healthcheck"], Command::Healthcheck),
            (&["admin-token", "--rotate"], Command::AdminTokenRotate),
        ];
        for (words, want) in cases {
            assert_eq!(parse_words(words), Ok(want), "{words:?}");
        }
    }

    #[test]
    fn server_refuses_an_unknown_subcommand() {
        for word in ["serve", "All", "--help", ""] {
            assert_eq!(
                parse_words(&[word]),
                Err(UsageError::Unknown(word.to_owned()))
            );
        }
    }

    #[test]
    fn server_role_subcommand_never_starts_another_role() {
        assert_eq!(
            parse_words(&["controller", "worker"]),
            Err(UsageError::UnexpectedArgument {
                subcommand: "controller",
                argument: "worker".to_owned(),
            })
        );
        assert!(parse_words(&["all", "table-api"]).is_err());
        assert!(parse_words(&["check-config", "--json"]).is_err());
        assert!(parse_words(&["check-config", "--role", "worker", "x"]).is_err());
        for words in [
            &["check-config", "--role"][..],
            &["check-config", "--role", "all"],
        ] {
            assert_eq!(parse_words(words), Err(UsageError::RoleNeedsValue));
        }
    }

    #[test]
    fn server_admin_token_needs_exactly_rotate() {
        for words in [
            &["admin-token"][..],
            &["admin-token", "--show"],
            &["admin-token", "--rotate", "x"],
        ] {
            assert_eq!(parse_words(words), Err(UsageError::AdminTokenNeedsRotate));
        }
    }

    #[test]
    fn server_lake_bootstrap_takes_two_flags() {
        let want = Command::LakeBootstrap(LakeBootstrap {
            accept_terms: true,
            reset_credential: true,
        });
        assert_eq!(
            parse_words(&[
                "lake",
                "bootstrap",
                "--accept-lakekeeper-terms",
                "--reset-credential"
            ]),
            Ok(want)
        );
        assert_eq!(
            parse_words(&["lake", "bootstrap"]),
            Ok(Command::LakeBootstrap(LakeBootstrap::default()))
        );
        assert_eq!(parse_words(&["lake"]), Err(UsageError::LakeNeedsBootstrap));
        assert!(parse_words(&["lake", "bootstrap", "--yes"]).is_err());
    }
}
