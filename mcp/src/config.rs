// SPDX-License-Identifier: Apache-2.0
//! Start settings: two environment variables and four flags (D2, PD9).

use std::collections::BTreeSet;
use std::fmt;

use reqwest::Url;

pub const DEFAULT_INLINE_MAX_BYTES: u64 = 5 * 1024 * 1024;

pub struct Config {
    /// `STAIR_URL`, http or https, no query or fragment; a path is a prefix.
    pub base_url: Url,
    /// `STAIR_TOKEN`, non-empty.
    pub token: String,
    pub flags: Flags,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("base_url", &self.base_url.as_str())
            .field("token", &"<redacted>")
            .field("flags", &self.flags)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct Flags {
    pub org: Option<String>,
    pub read_only: bool,
    pub groups: BTreeSet<Group>,
    pub inline_max_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Group {
    Orgs,
    Tables,
    Files,
    Destructive,
    /// Table creation (P16.3 A6): `declare_table`. Opt-in.
    Schema,
    /// Connector sources that create tables or run (P14.6): `create_source`, `update_source`,
    /// `delete_source`, `run_source`. Opt-in, as `schema` is.
    Sources,
}

impl Group {
    pub fn named(name: &str) -> Option<Group> {
        match name {
            "orgs" => Some(Group::Orgs),
            "tables" => Some(Group::Tables),
            "files" => Some(Group::Files),
            "destructive" => Some(Group::Destructive),
            "schema" => Some(Group::Schema),
            "sources" => Some(Group::Sources),
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{0} is not set")]
    Missing(&'static str),
    #[error("STAIR_URL: {0}")]
    Url(String),
    #[error("unknown flag {0}")]
    UnknownFlag(String),
    #[error("unknown group {0}")]
    UnknownGroup(String),
    #[error("flag {0} given twice")]
    Repeated(&'static str),
    #[error("--inline-max-bytes must be a positive integer")]
    Cap,
}

pub fn parse(args: &[String], env: &dyn Fn(&str) -> Option<String>) -> Result<Config, ConfigError> {
    let required = |name: &'static str| {
        env(name)
            .filter(|value| !value.is_empty())
            .ok_or(ConfigError::Missing(name))
    };
    let base_url = parse_url(&required("STAIR_URL")?)?;
    let token = required("STAIR_TOKEN")?;
    Ok(Config {
        base_url,
        token,
        flags: parse_flags(args)?,
    })
}

fn parse_url(text: &str) -> Result<Url, ConfigError> {
    let bad = |reason: &str| ConfigError::Url(reason.to_owned());
    let url = Url::parse(text).map_err(|_| bad("is not a valid URL"))?;
    if !matches!(url.scheme(), "http" | "https") || url.cannot_be_a_base() || !url.has_host() {
        return Err(bad("must be an http or https URL"));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(bad("must not hold a query or a fragment"));
    }
    Ok(url)
}

fn parse_flags(args: &[String]) -> Result<Flags, ConfigError> {
    let mut org = None;
    let mut read_only = false;
    let mut groups: Option<BTreeSet<Group>> = None;
    let mut cap = None;
    let mut rest = args.iter();
    while let Some(flag) = rest.next() {
        match flag.as_str() {
            "--read-only" if read_only => return Err(ConfigError::Repeated("--read-only")),
            "--read-only" => read_only = true,
            "--org" => {
                if org.is_some() {
                    return Err(ConfigError::Repeated("--org"));
                }
                org = Some(
                    rest.next()
                        .filter(|v| !v.is_empty())
                        .ok_or(ConfigError::Missing("--org value"))?
                        .clone(),
                );
            }
            "--features" => {
                if groups.is_some() {
                    return Err(ConfigError::Repeated("--features"));
                }
                let list = rest
                    .next()
                    .ok_or(ConfigError::Missing("--features value"))?;
                groups = Some(
                    list.split(',')
                        .map(|name| {
                            Group::named(name)
                                .ok_or_else(|| ConfigError::UnknownGroup(name.to_owned()))
                        })
                        .collect::<Result<_, _>>()?,
                );
            }
            "--inline-max-bytes" => {
                if cap.is_some() {
                    return Err(ConfigError::Repeated("--inline-max-bytes"));
                }
                let value = rest
                    .next()
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|n| *n > 0);
                cap = Some(value.ok_or(ConfigError::Cap)?);
            }
            other => return Err(ConfigError::UnknownFlag(other.to_owned())),
        }
    }
    Ok(Flags {
        org,
        read_only,
        groups: groups.unwrap_or_else(|| BTreeSet::from([Group::Orgs, Group::Tables])),
        inline_max_bytes: cap.unwrap_or(DEFAULT_INLINE_MAX_BYTES),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(url: Option<&str>, token: Option<&str>) -> impl Fn(&str) -> Option<String> {
        let url = url.map(str::to_owned);
        let token = token.map(str::to_owned);
        move |name| match name {
            "STAIR_URL" => url.clone(),
            "STAIR_TOKEN" => token.clone(),
            _ => None,
        }
    }

    fn run(args: &[&str]) -> Result<Config, ConfigError> {
        let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
        parse(&args, &env(Some("http://h:1"), Some("tok-SECRET-123")))
    }

    #[test]
    fn v3_both_variables_required() {
        assert!(run(&[]).is_ok());
        for (url, token, name) in [
            (None, Some("t"), "STAIR_URL"),
            (Some(""), Some("t"), "STAIR_URL"),
            (Some("http://h"), None, "STAIR_TOKEN"),
            (Some("http://h"), Some(""), "STAIR_TOKEN"),
        ] {
            let err = parse(&[], &env(url, token)).unwrap_err();
            assert!(
                matches!(err, ConfigError::Missing(n) if n == name),
                "{err:?}"
            );
        }
    }

    #[test]
    fn v3_url_prefix_kept_and_bad_urls_refused() {
        let ok = parse(&[], &env(Some("http://h/prefix"), Some("t"))).unwrap();
        assert_eq!(ok.base_url.path(), "/prefix");
        for bad in ["ftp://h", "http://h/?a=1", "http://h/#f", "nope"] {
            let err = parse(&[], &env(Some(bad), Some("t"))).unwrap_err();
            assert!(matches!(err, ConfigError::Url(_)), "{bad}: {err:?}");
        }
    }

    #[test]
    fn v4_groups() {
        let default = run(&[]).unwrap().flags.groups;
        assert_eq!(default, BTreeSet::from([Group::Orgs, Group::Tables]));
        let files = run(&["--features", "files"]).unwrap().flags.groups;
        assert_eq!(files, BTreeSet::from([Group::Files]));
        let all = run(&["--features", "orgs,tables,files,destructive"])
            .unwrap()
            .flags
            .groups;
        assert_eq!(all.len(), 4);
        let sources = run(&["--features", "tables,sources"]).unwrap().flags.groups;
        assert_eq!(sources, BTreeSet::from([Group::Tables, Group::Sources]));
    }

    #[test]
    fn v5_bad_flags() {
        assert!(matches!(run(&["--nope"]), Err(ConfigError::UnknownFlag(_))));
        assert!(matches!(
            run(&["--features", "x"]),
            Err(ConfigError::UnknownGroup(_))
        ));
        assert!(matches!(
            run(&["--read-only", "--read-only"]),
            Err(ConfigError::Repeated(_))
        ));
        assert!(matches!(
            run(&["--org", "a", "--org", "b"]),
            Err(ConfigError::Repeated(_))
        ));
        for bad in ["0", "-1", "abc"] {
            assert!(
                matches!(run(&["--inline-max-bytes", bad]), Err(ConfigError::Cap)),
                "{bad}"
            );
        }
        assert!(matches!(
            run(&["--inline-max-bytes"]),
            Err(ConfigError::Cap)
        ));
        assert_eq!(
            run(&["--inline-max-bytes", "1"])
                .unwrap()
                .flags
                .inline_max_bytes,
            1
        );
        assert_eq!(run(&[]).unwrap().flags.inline_max_bytes, 5_242_880);
    }

    #[test]
    fn v6_token_never_printed() {
        let debug = format!("{:?}", run(&[]).unwrap());
        assert!(debug.contains("<redacted>") && !debug.contains("SECRET"));
        let errors = [
            parse(&[], &env(Some("ftp://SECRET-host"), Some("t"))).unwrap_err(),
            parse(&[], &env(Some("not SECRET url"), Some("t"))).unwrap_err(),
        ];
        for error in errors {
            assert!(!error.to_string().contains("SECRET"), "{error}");
        }
    }
}
