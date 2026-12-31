// SPDX-License-Identifier: Apache-2.0
//! [`CatalogUrl`]: a catalog DSN whose `Debug` / `Display` never print credentials.

use std::fmt;
use std::str::FromStr;

use stair_bridge::Secret;

/// SQLite or Postgres. Unrecognised schemes are rejected by [`CatalogUrl::parse`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogScheme {
    /// `sqlite:` — file or in-memory.
    Sqlite,
    /// `postgres:` / `postgresql:`.
    Postgres,
}

/// Why [`CatalogUrl::parse`] rejected a DSN. Display never contains the input.
#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum CatalogUrlError {
    /// Scheme was not `sqlite`, `postgres`, or `postgresql`.
    #[error("unsupported catalog backend URL scheme (expected sqlite or postgres)")]
    UnsupportedScheme,
    /// Scheme was recognised but the rest of the DSN could not be parsed.
    #[error("invalid catalog URL")]
    Invalid,
}

/// Catalog DSN plus an optional password resolved outside the URL.
///
/// [`Self::parse`] accepts an inline userinfo password so test fixtures can
/// pass a full DSN. The controller refuses that case; [`Self::has_inline_password`]
/// is the check. `Debug` and `Display` print scheme, user, host, port and
/// database — never userinfo credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct CatalogUrl {
    scheme: CatalogScheme,
    dsn: String,
    password: Option<Secret<String>>,
    inline_password: bool,
    user: Option<String>,
    host: Option<String>,
    port: Option<u16>,
    database: Option<String>,
}

impl CatalogUrl {
    /// Parse `s` as a catalog DSN.
    ///
    /// An inline password is stored only as the [`Self::has_inline_password`]
    /// flag; it is not copied into [`Self::with_password`].
    ///
    /// # Errors
    ///
    /// Returns [`CatalogUrlError::UnsupportedScheme`] when the scheme is not
    /// sqlite or postgres. Returns [`CatalogUrlError::Invalid`] when the scheme
    /// is recognised but the rest of the DSN cannot be parsed. Neither variant
    /// includes the input string.
    pub fn parse(s: &str) -> Result<Self, CatalogUrlError> {
        let colon = s.find(':').ok_or(CatalogUrlError::UnsupportedScheme)?;
        let rest = &s[colon + 1..];
        match s[..colon].to_ascii_lowercase().as_str() {
            "sqlite" => parse_sqlite(s, rest),
            "postgres" | "postgresql" => parse_postgres(s, rest),
            _ => Err(CatalogUrlError::UnsupportedScheme),
        }
    }

    /// Attach a password resolved outside the DSN.
    #[must_use]
    pub fn with_password(mut self, password: Secret<String>) -> Self {
        self.password = Some(password);
        self
    }

    /// Whether the original DSN carried a userinfo or `password=` query value.
    #[must_use]
    pub fn has_inline_password(&self) -> bool {
        self.inline_password
    }

    /// SQLite or Postgres.
    #[must_use]
    pub fn scheme(&self) -> CatalogScheme {
        self.scheme
    }

    /// `sqlite::memory:` / `mode=memory` — those URLs belong on
    /// [`crate::CatalogStoreBackend::Mem`], not `Sql`.
    #[must_use]
    pub fn is_in_memory_sqlite(&self) -> bool {
        if self.scheme != CatalogScheme::Sqlite {
            return false;
        }
        let lower = self.dsn.to_ascii_lowercase();
        lower.contains(":memory:") || lower.contains("mode=memory")
    }

    /// The database that a Postgres catalog connects to: the one the options that open it name
    /// (path, `?dbname=` or `PGDATABASE`), else the user's name, as Postgres takes it (P13.13
    /// PD11). `None` for SQLite.
    #[must_use]
    pub fn postgres_database(&self) -> Option<String> {
        if self.scheme != CatalogScheme::Postgres {
            return None;
        }
        // An URL that these options cannot read opens no catalog.
        let options = crate::postgres::connect_options(self).ok()?;
        let name = options
            .get_database()
            .unwrap_or_else(|| options.get_username());
        Some(name.to_owned())
    }

    pub(crate) fn dsn(&self) -> &str {
        &self.dsn
    }

    pub(crate) fn password(&self) -> Option<&Secret<String>> {
        self.password.as_ref()
    }
}

impl FromStr for CatalogUrl {
    type Err = CatalogUrlError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for CatalogUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.scheme {
            CatalogScheme::Sqlite => f.write_str("sqlite://")?,
            CatalogScheme::Postgres => f.write_str("postgres://")?,
        }
        if let Some(user) = &self.user {
            write!(f, "{user}@")?;
        }
        if let Some(host) = &self.host {
            f.write_str(host)?;
        }
        if let Some(port) = self.port {
            write!(f, ":{port}")?;
        }
        if let Some(database) = &self.database {
            write!(f, "/{database}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for CatalogUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogUrl")
            .field("scheme", &self.scheme)
            .field("user", &self.user)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .finish()
    }
}

fn parse_sqlite(s: &str, rest: &str) -> Result<CatalogUrl, CatalogUrlError> {
    Ok(CatalogUrl {
        scheme: CatalogScheme::Sqlite,
        dsn: s.to_owned(),
        password: None,
        inline_password: sqlite_has_inline_password(rest),
        user: None,
        host: None,
        port: None,
        database: Some(rest.to_owned()),
    })
}

fn sqlite_has_inline_password(rest: &str) -> bool {
    let Some(after_slashes) = rest.strip_prefix("//") else {
        return false;
    };
    let authority = after_slashes
        .split(['/', '?'])
        .next()
        .unwrap_or(after_slashes);
    if let Some((userinfo, _)) = authority.rsplit_once('@')
        && userinfo.contains(':')
    {
        return true;
    }
    after_slashes
        .split_once('?')
        .is_some_and(|(_, query)| query_has_password(query))
}

fn parse_postgres(s: &str, rest: &str) -> Result<CatalogUrl, CatalogUrlError> {
    let rest = rest.strip_prefix("//").ok_or(CatalogUrlError::Invalid)?;
    let parts = parse_authority(rest)?;
    Ok(CatalogUrl {
        scheme: CatalogScheme::Postgres,
        dsn: s.to_owned(),
        password: None,
        inline_password: parts.inline_password,
        user: parts.user,
        host: parts.host,
        port: parts.port,
        database: parts.database,
    })
}

struct AuthorityParts {
    inline_password: bool,
    user: Option<String>,
    host: Option<String>,
    port: Option<u16>,
    database: Option<String>,
}

fn parse_authority(rest: &str) -> Result<AuthorityParts, CatalogUrlError> {
    let (without_query, query) = match rest.split_once('?') {
        Some((head, query)) => (head, Some(query)),
        None => (rest, None),
    };
    let query_password = query.is_some_and(query_has_password);

    let (authority, path) = match without_query.split_once('/') {
        Some((authority, path)) => (authority, Some(path)),
        None => (without_query, None),
    };

    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((userinfo, hostport)) => (Some(userinfo), hostport),
        None => (None, authority),
    };

    let (user, userinfo_password) = match userinfo {
        Some(ui) => match ui.split_once(':') {
            Some((user, _)) => (non_empty(user), true),
            None => (non_empty(ui), false),
        },
        None => (None, false),
    };

    let (host, port) = if hostport.is_empty() {
        (None, None)
    } else {
        let (host, port) = split_host_port(hostport)?;
        (non_empty(&host), port)
    };

    Ok(AuthorityParts {
        inline_password: userinfo_password || query_password,
        user,
        host,
        port,
        database: path.and_then(non_empty),
    })
}

fn split_host_port(hostport: &str) -> Result<(String, Option<u16>), CatalogUrlError> {
    if hostport.starts_with('[') {
        let close = hostport.find(']').ok_or(CatalogUrlError::Invalid)?;
        let host = hostport[1..close].to_owned();
        let rest = &hostport[close + 1..];
        let port = if let Some(port) = rest.strip_prefix(':') {
            Some(parse_port(port)?)
        } else if rest.is_empty() {
            None
        } else {
            return Err(CatalogUrlError::Invalid);
        };
        return Ok((host, port));
    }
    match hostport.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() => Ok((host.to_owned(), Some(parse_port(port)?))),
        None => Ok((hostport.to_owned(), None)),
        Some(_) => Err(CatalogUrlError::Invalid),
    }
}

fn parse_port(s: &str) -> Result<u16, CatalogUrlError> {
    s.parse().map_err(|_| CatalogUrlError::Invalid)
}

fn query_has_password(query: &str) -> bool {
    query
        .split('&')
        .any(|pair| pair.split('=').next() == Some("password"))
}

fn non_empty(s: &str) -> Option<String> {
    if s.is_empty() {
        None
    } else {
        Some(s.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INLINE: &str = "postgres://u:pw@h:5432/db";

    fn assert_redacted(text: &str) {
        assert!(text.contains('u'), "{text}");
        assert!(text.contains('h'), "{text}");
        assert!(text.contains("5432"), "{text}");
        assert!(text.contains("db"), "{text}");
        assert!(!text.contains("pw"), "{text}");
    }

    #[test]
    fn debug_and_display_of_inline_password_dsn_omit_the_password() {
        let url = CatalogUrl::parse(INLINE).expect("valid postgres dsn");
        assert!(url.has_inline_password());
        assert_eq!(url.scheme(), CatalogScheme::Postgres);
        assert_redacted(&format!("{url:?}"));
        assert_redacted(&format!("{url}"));
    }

    #[test]
    fn debug_and_display_of_with_password_omit_the_secret() {
        let url = CatalogUrl::parse("postgres://u@h:5432/db")
            .expect("valid postgres dsn")
            .with_password(Secret::new("pw".to_owned()));
        assert!(!url.has_inline_password());
        assert_redacted(&format!("{url:?}"));
        assert_redacted(&format!("{url}"));
    }

    #[test]
    fn parse_rejects_unsupported_scheme_without_echoing_the_dsn() {
        let dsn = "mysql://root:secret@localhost/stair";
        let err = CatalogUrl::parse(dsn).expect_err("mysql is unsupported");
        assert_eq!(err, CatalogUrlError::UnsupportedScheme);
        let text = err.to_string();
        assert!(!text.contains(dsn), "{text}");
        assert!(!text.contains("secret"), "{text}");
        assert!(!text.contains("mysql://"), "{text}");
    }

    #[test]
    fn parse_accepts_sqlite_memory_and_file_urls() {
        let memory = CatalogUrl::parse("sqlite::memory:").expect("memory");
        assert_eq!(memory.scheme(), CatalogScheme::Sqlite);
        assert!(memory.is_in_memory_sqlite());
        assert!(!memory.has_inline_password());

        let file = CatalogUrl::parse("sqlite:///tmp/stair.db").expect("file");
        assert_eq!(file.scheme(), CatalogScheme::Sqlite);
        assert!(!file.is_in_memory_sqlite());
    }

    fn database_of(url: &str) -> Option<String> {
        CatalogUrl::parse(url).expect("url").postgres_database()
    }

    #[test]
    fn p1313_the_database_is_the_one_the_connection_opens() {
        for url in [
            "postgres://u@h:5432/cat",
            "postgres://u@h:5432/?dbname=cat",
            "postgres://u@h:5432/other?dbname=cat",
        ] {
            assert_eq!(database_of(url).as_deref(), Some("cat"), "{url}");
        }
        // No name in the URL: `PGDATABASE`, else the user's name.
        let unnamed = std::env::var("PGDATABASE").unwrap_or_else(|_| "u".to_owned());
        for url in ["postgres://u@h:5432", "postgres://u@h:5432/"] {
            assert_eq!(database_of(url), Some(unnamed.clone()), "{url}");
        }
        assert_eq!(database_of("sqlite::memory:"), None);
        assert_eq!(database_of("sqlite:///tmp/stair.db"), None);
    }

    #[test]
    fn query_password_parameter_counts_as_inline() {
        let url = CatalogUrl::parse("postgres://u@h:5432/db?password=pw").expect("valid");
        assert!(url.has_inline_password());
        assert_redacted(&format!("{url:?}"));
        assert_redacted(&format!("{url}"));
    }
}
