// SPDX-License-Identifier: Apache-2.0
//! `check-config` (P13.7 D6, OS-7, D17): the effective configuration as `NAME=value` lines. A
//! secret, or any `STAIR_*` variable this list does not know, prints as `set` or `unset`, never
//! its value (V39). [`problems`] lists what a start would refuse, all at once (A3-D4).

use stair_bridge::{
    CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER, Secret, SecretName, SecretSource,
};
use stair_control::leader::Controllers;
use stair_controller::credentials::Sealer;
use stair_worker::config::{ADVERTISE_HOST_ENV, AdvertisedHost};

use crate::cli::Role;

/// Variables whose value is safe to print. `STAIR_ORG_PG_SSLROOTCERT` is a path, never contents.
const PLAIN: &[&str] = &[
    "STAIR_DEPLOYMENT",
    "STAIR_ALLOW_UNAUTHENTICATED",
    "STAIR_BOOTSTRAP_TOKEN_FILE",
    "STAIR_CONTROL_LISTEN",
    "STAIR_ORG_LISTEN",
    "STAIR_WORKER_LISTEN",
    "STAIR_WORKER_ADVERTISE_HOST",
    "STAIR_STOP_WAIT_SECS",
    "STAIR_QUERY_LISTEN",
    "STAIR_CONTROLLER_ADDR",
    "STAIR_TABLE_API_LISTEN",
    "STAIR_TABLE_API_CONTROLLER_URL",
    "STAIR_TABLE_API_ORG_URL",
    "STAIR_INTEGRATIONS_EGRESS_SERVICE",
    "STAIR_ORG_PG_HOST",
    "STAIR_ORG_PG_PORT",
    "STAIR_ORG_PG_DIRECT_HOST",
    "STAIR_ORG_PG_DIRECT_PORT",
    "STAIR_ORG_PG_USER",
    "STAIR_ORG_PG_SSLMODE",
    "STAIR_ORG_PG_SSLROOTCERT",
    "STAIR_ORG_PG_MAINTENANCE_DB",
    "STAIR_ORG_PG_PASSWORD_MODE",
    "STAIR_LAKE",
    "STAIR_LAKE_ENGINE",
    "STAIR_LAKE_LOG",
    "STAIR_S3_BUCKET",
    "STAIR_S3_PREFIX",
    "STAIR_S3_ENDPOINT",
    "STAIR_S3_REGION",
    "STAIR_S3_PATH_STYLE",
    "STAIR_S3_SECRET_ACCESS_KEY_FILE",
    "STAIR_S3_STS",
    "STAIR_S3_STS_ROLE_ARN",
    "STAIR_LAKEKEEPER_ENCRYPTION_KEY_FILE",
    "STAIR_LAKEKEEPER_ACCEPT_TERMS",
    "STAIR_LAKEKEEPER_BIN",
    "STAIR_ICEBERG_URI",
    "STAIR_PGLOG_BUCKET",
];

/// Variables that may hold a secret, or a name that points at one.
const SECRET: &[&str] = &[
    "STAIR_CATALOG_URL",
    "STAIR_CATALOG_PASSWORD_NAME",
    "STAIR_ORG_PG_PASSWORD_SECRET",
    "STAIR_TABLE_API_ADMIN_TOKEN",
    "STAIR_S3_ACCESS_KEY_ID",
    "STAIR_S3_SECRET_ACCESS_KEY",
    "STAIR_LAKEKEEPER_PG_URL",
    "STAIR_KAFKA_SASL_PASSWORD_NAME",
];

const CREDENTIAL_KEY: &str = "credential-key";
const CONTROL_LISTEN: &str = "STAIR_CONTROL_LISTEN";
const CONTROLLER_ADDR: &str = "STAIR_CONTROLLER_ADDR";
const TABLE_API_CONTROLLER_URL: &str = "STAIR_TABLE_API_CONTROLLER_URL";
const TABLE_API_ORG_URL: &str = "STAIR_TABLE_API_ORG_URL";
const CATALOG_URL: &str = "STAIR_CATALOG_URL";
/// Listen hosts that accept a connection on any address, so any dial host reaches them.
const WILDCARD_HOSTS: [&str; 2] = ["0.0.0.0", "[::]"];

const AUTH_MODE: &str = "STAIR_AUTH_MODE";
const UNSET: &str = "unset";
const SET: &str = "set";

/// `get` reads one variable; `names` lists every variable of the process, so one this list does
/// not know is still reported as `set`. `auth_mode` is the resolved mode, not the raw variable.
pub(crate) fn render(
    get: impl Fn(&str) -> Option<String>,
    auth_mode: &str,
    names: impl IntoIterator<Item = String>,
) -> String {
    let mut lines = vec![format!("{AUTH_MODE}={auth_mode}")];
    for name in PLAIN {
        lines.push(format!("{name}={}", get(name).as_deref().unwrap_or(UNSET)));
    }
    for name in SECRET {
        lines.push(format!("{name}={}", presence(get(name).is_some())));
    }
    lines.push(format!(
        "lakekeeper encryption key file={}",
        get("STAIR_LAKEKEEPER_ENCRYPTION_KEY_FILE")
            .as_deref()
            .unwrap_or(crate::sidecar::DEFAULT_KEY_FILE)
    ));
    let known = |name: &str| name == AUTH_MODE || PLAIN.contains(&name) || SECRET.contains(&name);
    let mut other: Vec<_> = names
        .into_iter()
        .filter(|name| name.starts_with("STAIR_") && !known(name))
        .collect();
    other.sort();
    lines.extend(other.into_iter().map(|name| format!("{name}={SET}")));
    lines.join("\n")
}

/// Every problem, one line each. `role` is `None` for the `all` stack, whose loopback defaults the
/// caller filled, and `Some` for a standalone role, which gets no defaults. No line holds a secret.
pub(crate) fn problems(
    get: impl Fn(&str) -> Option<String>,
    secrets: &SecretSource,
    role: Option<Role>,
) -> Vec<String> {
    let set = |name: &str| get(name).filter(|value| !value.trim().is_empty());
    let mut problems = secret_problems(secrets, role);
    match role {
        None => {
            listen_problems(&set, &mut problems);
            if set(TABLE_API_ORG_URL).is_none() {
                problems.push(unset(TABLE_API_ORG_URL));
            }
        }
        Some(role) => role_problems(&set, role, &mut problems),
    }
    address_problems(&set, role, &mut problems);
    if matches!(role, None | Some(Role::Worker))
        && let Some(Err(error)) = set(ADVERTISE_HOST_ENV).map(|host| host.parse::<AdvertisedHost>())
    {
        problems.push(error.to_string());
    }
    problems
}

/// Each address list the role dials parses as the role reads it (P13.11 D3).
fn address_problems(
    set: &impl Fn(&str) -> Option<String>,
    role: Option<Role>,
    problems: &mut Vec<String>,
) {
    let dialed: &[&str] = match role {
        None => &[CONTROLLER_ADDR, TABLE_API_CONTROLLER_URL, TABLE_API_ORG_URL],
        Some(Role::Controller) => &[],
        Some(Role::Worker) => &[CONTROLLER_ADDR],
        Some(Role::TableApi) => &[TABLE_API_CONTROLLER_URL, TABLE_API_ORG_URL],
    };
    for name in dialed {
        if let Some(Err(error)) = set(name).map(|list| Controllers::parse(&list)) {
            problems.push(format!("`{name}`: {error}"));
        }
    }
}

/// What a start of one role reads and requires (A3-D4). `all` is the controller's set.
struct Needs {
    secrets: &'static [&'static str],
    /// Variables the role's own config requires and finds unset.
    required: &'static [&'static str],
    /// The address the role dials; a moved `STAIR_CONTROL_LISTEN` needs it too.
    dial: Option<&'static str>,
}

fn needs(role: Role) -> Needs {
    match role {
        Role::Controller => Needs {
            secrets: &[
                CREDENTIAL_KEY,
                CONTROL_TOKEN_WORKER,
                CONTROL_TOKEN_TABLE_API,
            ],
            required: &[CATALOG_URL],
            dial: None,
        },
        Role::Worker => Needs {
            secrets: &[CONTROL_TOKEN_WORKER],
            required: &[CONTROLLER_ADDR],
            dial: Some(CONTROLLER_ADDR),
        },
        Role::TableApi => Needs {
            secrets: &[CONTROL_TOKEN_TABLE_API],
            required: &[TABLE_API_CONTROLLER_URL, TABLE_API_ORG_URL],
            dial: Some(TABLE_API_CONTROLLER_URL),
        },
    }
}

/// The secrets `role` reads, as a role start reads them: a missing one by name, a `credential-key`
/// that is not 32 bytes of standard base64 with padding, an empty token, equal tokens. In the order
/// a start would meet them.
pub(crate) fn secret_problems(secrets: &SecretSource, role: Option<Role>) -> Vec<String> {
    let mut problems = Vec::new();
    let mut tokens = Vec::new();
    for name in needs(role.unwrap_or(Role::Controller)).secrets {
        match read(secrets, name) {
            Err(problem) => problems.push(problem),
            Ok(_) if *name == CREDENTIAL_KEY => {
                if Sealer::from_secrets(secrets).is_err() {
                    problems.push(format!(
                        "secret `{CREDENTIAL_KEY}` is not 32 bytes of standard base64 with padding"
                    ));
                }
            }
            Ok(token) => tokens.push(token),
        }
    }
    if let [worker, table_api] = tokens.as_slice()
        && worker.expose() == table_api.expose()
    {
        problems.push(format!(
            "secret `{CONTROL_TOKEN_TABLE_API}` equals `{CONTROL_TOKEN_WORKER}`"
        ));
    }
    problems
}

fn read(secrets: &SecretSource, name: &str) -> Result<Secret<String>, String> {
    let parsed = SecretName::parse(name).map_err(|err| err.to_string())?;
    let value = secrets.resolve(&parsed).map_err(|err| err.to_string())?;
    if value.expose().is_empty() {
        return Err(format!("secret `{name}` is empty"));
    }
    Ok(value)
}

fn unset(name: &str) -> String {
    format!("`{name}` is required and not set")
}

/// `STAIR_CONTROL_LISTEN` against the two dial addresses of the `all` stack (A3-D4).
fn listen_problems(set: &impl Fn(&str) -> Option<String>, problems: &mut Vec<String>) {
    let Some(listen) = set(CONTROL_LISTEN) else {
        return;
    };
    let Some((listen_host, listen_port)) = host_port(&listen) else {
        return;
    };
    let wildcard = WILDCARD_HOSTS.contains(&listen_host);
    for dial in [CONTROLLER_ADDR, TABLE_API_CONTROLLER_URL] {
        let Some(list) = set(dial) else { continue };
        for (host, port) in list
            .split(',')
            .filter_map(|address| host_port(address.trim()))
        {
            if port != listen_port {
                problems.push(format!(
                    "`{CONTROL_LISTEN}` port differs from the port in `{dial}`"
                ));
            }
            if !wildcard && !host.eq_ignore_ascii_case(listen_host) {
                problems.push(format!(
                    "`{CONTROL_LISTEN}` host differs from the host in `{dial}`"
                ));
            }
        }
    }
}

/// What a standalone role's own config requires, and a moved listen address with no dial address.
fn role_problems(set: &impl Fn(&str) -> Option<String>, role: Role, problems: &mut Vec<String>) {
    let Needs { required, dial, .. } = needs(role);
    problems.extend(
        required
            .iter()
            .filter(|name| set(name).is_none())
            .map(|name| unset(name)),
    );
    if let Some(dial) = dial
        && set(CONTROL_LISTEN).is_some()
        && set(dial).is_none()
    {
        problems.push(format!("`{CONTROL_LISTEN}` is set but `{dial}` is not"));
    }
}

/// The host and port of `host:port` or `scheme://host:port/path`; a bracketed IPv6 host keeps its
/// brackets. `None` when there is no port.
fn host_port(address: &str) -> Option<(&str, &str)> {
    let rest = address.split_once("://").map_or(address, |(_, rest)| rest);
    rest.split('/').next()?.rsplit_once(':')
}

fn presence(is_set: bool) -> &'static str {
    if is_set { SET } else { UNSET }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    const MARKER: &str = "marker-9f3a";

    /// V39: every secret variable set to a marker; the marker is nowhere in the output.
    #[test]
    fn check_config_never_prints_a_secret_or_an_unknown_variable() {
        let mut env: BTreeMap<String, String> = SECRET
            .iter()
            .map(|name| ((*name).to_owned(), MARKER.to_owned()))
            .collect();
        env.insert("STAIR_SOMETHING_NEW".to_owned(), MARKER.to_owned());
        env.insert("STAIR_ORG_PG_HOST".to_owned(), "db.example".to_owned());

        let out = render(
            |name| env.get(name).cloned(),
            "enforce",
            env.keys().cloned(),
        );

        assert!(!out.contains(MARKER), "{out}");
        assert!(out.contains("STAIR_CATALOG_URL=set"), "{out}");
        assert!(out.contains("STAIR_SOMETHING_NEW=set"), "{out}");
        assert!(out.contains("STAIR_ORG_PG_HOST=db.example"), "{out}");
        assert!(out.contains("STAIR_ORG_PG_PASSWORD_SECRET=set"), "{out}");
    }

    #[test]
    fn check_config_shows_the_hosted_postgres_settings_and_the_resolved_mode() {
        let out = render(|_| None, "enforce", []);

        for name in [
            "STAIR_ORG_PG_DIRECT_HOST",
            "STAIR_ORG_PG_DIRECT_PORT",
            "STAIR_ORG_PG_MAINTENANCE_DB",
            "STAIR_ORG_PG_SSLROOTCERT",
            "STAIR_ORG_PG_PASSWORD_MODE",
            "STAIR_S3_BUCKET",
        ] {
            assert!(out.contains(&format!("{name}=unset")), "{name}\n{out}");
        }
        assert!(out.starts_with("STAIR_AUTH_MODE=enforce"), "{out}");
    }

    #[test]
    fn lake_config_check_config_lists_every_lake_variable() {
        let out = render(|_| None, "enforce", []);
        for name in [
            "STAIR_LAKE",
            "STAIR_S3_PREFIX",
            "STAIR_S3_ENDPOINT",
            "STAIR_S3_REGION",
            "STAIR_S3_PATH_STYLE",
            "STAIR_S3_SECRET_ACCESS_KEY_FILE",
            "STAIR_S3_STS",
            "STAIR_S3_STS_ROLE_ARN",
            "STAIR_ICEBERG_URI",
            "STAIR_LAKEKEEPER_ENCRYPTION_KEY_FILE",
            "STAIR_LAKEKEEPER_ACCEPT_TERMS",
            "STAIR_LAKEKEEPER_BIN",
            "STAIR_S3_ACCESS_KEY_ID",
            "STAIR_S3_SECRET_ACCESS_KEY",
            "STAIR_LAKEKEEPER_PG_URL",
        ] {
            assert!(out.contains(&format!("{name}=unset")), "{name}\n{out}");
        }
    }

    /// `(name, value)` pairs; `None` removes the name.
    type Overrides<'a> = &'a [(&'a str, Option<&'a str>)];
    type Pairs<'a> = &'a [(&'a str, &'a str)];

    const KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
    const KEY_31_BYTES: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==";
    const KEY_33_BYTES: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const WORKER_TOKEN: &str = "worker-token-0001";
    const TABLE_API_TOKEN: &str = "table-api-token-0002";

    const ALL_ENV: [(&str, &str); 4] = [
        (CONTROL_LISTEN, "127.0.0.1:6600"),
        (CONTROLLER_ADDR, "http://127.0.0.1:6600"),
        (TABLE_API_CONTROLLER_URL, "http://127.0.0.1:6600"),
        (TABLE_API_ORG_URL, "http://127.0.0.1:6601"),
    ];

    /// A secrets directory that removes itself.
    struct Secrets(std::path::PathBuf);

    impl Secrets {
        /// The three secrets, then `overrides` (`None` removes the file).
        fn with(overrides: &[(&str, Option<&str>)]) -> Self {
            static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let dir =
                std::env::temp_dir().join(format!("stair-check-config-{}-{n}", std::process::id()));
            std::fs::create_dir_all(&dir).expect("dir");
            let mut files = BTreeMap::from([
                (CREDENTIAL_KEY, Some(KEY)),
                (CONTROL_TOKEN_WORKER, Some(WORKER_TOKEN)),
                (CONTROL_TOKEN_TABLE_API, Some(TABLE_API_TOKEN)),
            ]);
            files.extend(overrides.iter().copied());
            for (name, value) in files {
                if let Some(value) = value {
                    std::fs::write(dir.join(name), value).expect("secret");
                }
            }
            Self(dir)
        }

        fn source(&self) -> SecretSource {
            SecretSource::with_root(&self.0)
        }
    }

    impl Drop for Secrets {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// `base` with `overrides` applied (`None` removes the variable), checked against `secrets`.
    fn check(
        role: Option<Role>,
        base: &[(&str, &str)],
        overrides: &[(&str, Option<&str>)],
        secrets: &[(&str, Option<&str>)],
    ) -> Vec<String> {
        let mut env: BTreeMap<&str, Option<&str>> = base
            .iter()
            .map(|(name, value)| (*name, Some(*value)))
            .collect();
        env.extend(overrides.iter().copied());
        let secrets = Secrets::with(secrets);
        problems(
            |name| env.get(name).copied().flatten().map(str::to_owned),
            &secrets.source(),
            role,
        )
    }

    fn check_all(
        overrides: &[(&str, Option<&str>)],
        secrets: &[(&str, Option<&str>)],
    ) -> Vec<String> {
        check(None, &ALL_ENV, overrides, secrets)
    }

    /// BU-V12 and BU-V13: the clean stack is silent, and each problem gives its own line.
    #[test]
    fn check_config_gives_each_problem_its_own_line() {
        assert_eq!(check_all(&[], &[]), Vec::<String>::new());

        let cases: [(&str, Overrides, Overrides); 12] = [
            (CREDENTIAL_KEY, &[], &[(CREDENTIAL_KEY, None)]),
            (CONTROL_TOKEN_WORKER, &[], &[(CONTROL_TOKEN_WORKER, None)]),
            (
                CONTROL_TOKEN_TABLE_API,
                &[],
                &[(CONTROL_TOKEN_TABLE_API, None)],
            ),
            ("32 bytes", &[], &[(CREDENTIAL_KEY, Some(KEY_31_BYTES))]),
            ("32 bytes", &[], &[(CREDENTIAL_KEY, Some(KEY_33_BYTES))]),
            ("empty", &[], &[(CONTROL_TOKEN_WORKER, Some(""))]),
            (
                "equals",
                &[],
                &[(CONTROL_TOKEN_TABLE_API, Some(WORKER_TOKEN))],
            ),
            (
                "port differs",
                &[(CONTROLLER_ADDR, Some("http://127.0.0.1:6601"))],
                &[],
            ),
            (
                "port differs",
                &[(TABLE_API_CONTROLLER_URL, Some("http://127.0.0.1:6601"))],
                &[],
            ),
            (
                "host differs",
                &[(CONTROLLER_ADDR, Some("http://10.0.0.5:6600"))],
                &[],
            ),
            (
                "host differs",
                &[(TABLE_API_CONTROLLER_URL, Some("http://10.0.0.5:6600"))],
                &[],
            ),
            (TABLE_API_ORG_URL, &[(TABLE_API_ORG_URL, None)], &[]),
        ];
        for (fragment, env, secrets) in cases {
            let lines = check_all(env, secrets);
            assert_eq!(lines.len(), 1, "{fragment}: {lines:?}");
            assert!(lines[0].contains(fragment), "{fragment}: {lines:?}");
        }
    }

    /// BU-V14: a wildcard listen host matches any dial host; a port or host difference does not.
    #[test]
    fn check_config_listen_rule_accepts_a_wildcard_host_only() {
        for listen in ["0.0.0.0:6600", "[::]:6600"] {
            assert_eq!(
                check_all(&[(CONTROL_LISTEN, Some(listen))], &[]),
                Vec::<String>::new()
            );
        }
        for listen in ["0.0.0.0:6609", "[::]:6609"] {
            let lines = check_all(&[(CONTROL_LISTEN, Some(listen))], &[]);
            assert_eq!(lines.len(), 2, "{lines:?}");
            assert!(
                lines.iter().all(|line| line.contains("port differs")),
                "{lines:?}"
            );
        }
        let lines = check_all(&[(CONTROL_LISTEN, Some("10.0.0.5:6600"))], &[]);
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(
            lines.iter().all(|line| line.contains("host differs")),
            "{lines:?}"
        );
    }

    /// BU-V15: a role mode fills no default, and names what its own config needs.
    #[test]
    fn check_config_role_mode_names_what_the_role_requires() {
        let roles: [(Role, Pairs, &str, &str); 3] = [
            (
                Role::Controller,
                &[(CATALOG_URL, "postgres://u@db/stair")],
                CATALOG_URL,
                CREDENTIAL_KEY,
            ),
            (
                Role::Worker,
                &[(CONTROLLER_ADDR, "http://c:6600")],
                CONTROLLER_ADDR,
                CONTROL_TOKEN_WORKER,
            ),
            (
                Role::TableApi,
                &[
                    (TABLE_API_CONTROLLER_URL, "http://c:6600"),
                    (TABLE_API_ORG_URL, "http://c:6601"),
                ],
                TABLE_API_ORG_URL,
                CONTROL_TOKEN_TABLE_API,
            ),
        ];
        for (role, base, variable, secret) in roles {
            assert_eq!(
                check(Some(role), base, &[], &[]),
                Vec::<String>::new(),
                "{role:?}"
            );
            let lines = check(Some(role), base, &[(variable, None)], &[]);
            assert_eq!(lines.len(), 1, "{role:?}: {lines:?}");
            assert!(lines[0].contains(variable), "{role:?}: {lines:?}");
            let lines = check(Some(role), base, &[], &[(secret, None)]);
            assert_eq!(lines.len(), 1, "{role:?}: {lines:?}");
            assert!(lines[0].contains(secret), "{role:?}: {lines:?}");
        }
        for (role, dial) in [
            (Role::Worker, CONTROLLER_ADDR),
            (Role::TableApi, TABLE_API_CONTROLLER_URL),
        ] {
            let lines = check(Some(role), &[(CONTROL_LISTEN, "0.0.0.0:7000")], &[], &[]);
            assert!(
                lines
                    .iter()
                    .any(|line| line.contains(CONTROL_LISTEN) && line.contains(dial)),
                "{role:?}: {lines:?}"
            );
        }
        let lines = check(Some(Role::Controller), &[(CATALOG_URL, "x")], &[], &[]);
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn p1311_check_config_checks_each_address_of_a_list() {
        let two = "http://127.0.0.1:6600,127.0.0.1:6600";
        assert_eq!(
            check_all(&[(CONTROLLER_ADDR, Some(two))], &[]),
            Vec::<String>::new()
        );
        for (list, problem) in [
            ("127.0.0.1:6600,https://127.0.0.1:6600", "scheme"),
            ("127.0.0.1:6600,127.0.0.1", "host:port"),
            ("127.0.0.1:6600,127.0.0.1:6601", "port differs"),
        ] {
            let lines = check_all(&[(CONTROLLER_ADDR, Some(list))], &[]);
            assert_eq!(lines.len(), 1, "{list}: {lines:?}");
            assert!(
                lines[0].contains(CONTROLLER_ADDR) && lines[0].contains(problem),
                "{list}: {lines:?}"
            );
        }
    }

    #[test]
    fn p1311_check_config_refuses_an_advertised_host_a_worker_would_refuse() {
        let bad = [(ADVERTISE_HOST_ENV, Some("worker:6700"))];
        for lines in [
            check_all(&bad, &[]),
            check(
                Some(Role::Worker),
                &[(CONTROLLER_ADDR, "c:6600")],
                &bad,
                &[],
            ),
        ] {
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert!(lines[0].contains(ADVERTISE_HOST_ENV), "{lines:?}");
        }
        let good = [(ADVERTISE_HOST_ENV, Some("worker-0"))];
        assert_eq!(check_all(&good, &[]), Vec::<String>::new());
    }

    /// BU-V16: no problem line holds a secret value.
    #[test]
    fn check_config_problem_lines_hold_no_secret_value() {
        let secrets = [
            (CREDENTIAL_KEY, Some(MARKER)),
            (CONTROL_TOKEN_WORKER, Some(MARKER)),
            (CONTROL_TOKEN_TABLE_API, Some(MARKER)),
        ];
        let lines = check_all(&[], &secrets);
        assert!(lines.len() >= 2, "{lines:?}");
        assert!(lines.iter().all(|line| !line.contains(MARKER)), "{lines:?}");
    }
}
