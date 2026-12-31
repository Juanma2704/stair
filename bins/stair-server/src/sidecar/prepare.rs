// SPDX-License-Identifier: Apache-2.0
//! What Lakekeeper needs before `migrate` (P13.7 A1-D5): its own database on the Postgres server
//! and its encryption key. Both steps are idempotent; neither prints the URL or the key.

use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::time::Duration;

use postgres_native_tls::MakeTlsConnector;
use rand::Rng;
use stair_bridge::{Secret, is_plain_identifier, tls};
use tokio::time::timeout;
use tokio_postgres::error::SqlState;

/// Where the generated key lives when `STAIR_LAKEKEEPER_ENCRYPTION_KEY_FILE` is unset.
pub(crate) const DEFAULT_KEY_FILE: &str = "/var/lib/stair/lakekeeper-encryption-key";
const KEY_BYTES: usize = 32;
const KEY_FILE_MODE: u32 = 0o600;
/// Always present on a Postgres server; the connection that creates the database opens it.
const MAINTENANCE_DATABASE: &str = "postgres";
const CONNECT_LIMIT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub(crate) enum KeyError {
    #[error("the encryption key file cannot be used: {0}")]
    Io(#[from] io::Error),
    #[error("the encryption key file is empty")]
    Empty,
}

/// Messages never carry the URL: it holds the database password.
#[derive(Debug, thiserror::Error)]
pub(crate) enum DatabaseError {
    #[error("`STAIR_LAKEKEEPER_PG_URL` is not a Postgres connection URL")]
    BadUrl,
    #[error("`STAIR_LAKEKEEPER_PG_URL` names no database")]
    NoDatabase,
    #[error("the Lakekeeper database name must be lowercase letters, digits and `_`")]
    BadName,
    #[error("TLS for the Postgres connection cannot be set up")]
    Tls,
    #[error("no Postgres session within the limit")]
    Timeout,
    #[error("Postgres: {0}")]
    Postgres(#[from] tokio_postgres::Error),
}

/// The key in `path`. Missing: generate 32 random bytes as 64 hex characters and publish them
/// with mode 0600 in one step, so an existing file is never replaced and a reader never sees a
/// partial key.
pub(crate) fn ensure_key(path: &Path) -> Result<Secret<String>, KeyError> {
    match fs::read_to_string(path) {
        Ok(key) => return non_empty(key),
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut bytes = [0u8; KEY_BYTES];
    rand::rng().fill(&mut bytes);
    let key: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    let staging = path.with_extension(format!("new-{}", std::process::id()));
    let written = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(KEY_FILE_MODE)
        .open(&staging)
        .and_then(|mut file| file.write_all(key.as_bytes()));
    // `hard_link` fails when `path` exists, so a start racing this one keeps the first key.
    let published = written.and_then(|()| fs::hard_link(&staging, path));
    let _ = fs::remove_file(&staging);
    match published {
        Ok(()) => Ok(Secret::new(key)),
        Err(err) if err.kind() == ErrorKind::AlreadyExists => non_empty(fs::read_to_string(path)?),
        Err(err) => Err(err.into()),
    }
}

fn non_empty(key: String) -> Result<Secret<String>, KeyError> {
    let key = key.trim();
    if key.is_empty() {
        return Err(KeyError::Empty);
    }
    Ok(Secret::new(key.to_owned()))
}

/// Creates the database `url` names when the server has none of that name. The session opens the
/// maintenance database with the same role, which needs `CREATEDB` (P13.7 D2).
pub(crate) async fn ensure_database(url: &Secret<String>) -> Result<(), DatabaseError> {
    let mut config: tokio_postgres::Config =
        url.expose().parse().map_err(|_| DatabaseError::BadUrl)?;
    let name = config
        .get_dbname()
        .ok_or(DatabaseError::NoDatabase)?
        .to_owned();
    if !is_plain_identifier(&name) {
        return Err(DatabaseError::BadName);
    }
    config.dbname(MAINTENANCE_DATABASE);
    let tls = MakeTlsConnector::new(tls::connector().map_err(|_| DatabaseError::Tls)?);
    let (client, connection) = timeout(CONNECT_LIMIT, config.connect(tls))
        .await
        .map_err(|_| DatabaseError::Timeout)??;
    let driver = tokio::spawn(connection);
    let exists = client
        .query_opt("SELECT 1 FROM pg_database WHERE datname = $1", &[&name])
        .await?
        .is_some();
    let created = if exists {
        Ok(())
    } else {
        client
            .batch_execute(&format!("CREATE DATABASE \"{name}\""))
            .await
    };
    drop(client);
    let _ = driver.await;
    match created {
        Err(err) if err.code() == Some(&SqlState::DUPLICATE_DATABASE) => Ok(()),
        other => Ok(other?),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{Arc, Mutex};

    use super::*;

    /// A fresh directory under the system temp dir, removed on drop.
    struct Dir(std::path::PathBuf);

    impl Dir {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("stair-lakekeeper-db-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("dir");
            Self(dir)
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl Write for Captured {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().expect("lock").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Self;

        fn make_writer(&'a self) -> Self {
            self.clone()
        }
    }

    #[test]
    fn lakekeeper_db_key_is_generated_once_with_mode_0600() {
        let dir = Dir::new("generate");
        let path = dir.0.join("nested").join("key");

        let first = ensure_key(&path).expect("first");
        let second = ensure_key(&path).expect("second");

        let on_disk = fs::read_to_string(&path).expect("read");
        assert_eq!(on_disk.len(), KEY_BYTES * 2);
        assert!(on_disk.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_eq!(first.expose(), &on_disk);
        assert_eq!(second.expose(), &on_disk);
        let mode = fs::metadata(&path).expect("stat").permissions().mode();
        assert_eq!(mode & 0o777, KEY_FILE_MODE);
        let leftovers = fs::read_dir(path.parent().expect("parent"))
            .expect("ls")
            .count();
        assert_eq!(leftovers, 1, "staging file left behind");
    }

    #[test]
    fn lakekeeper_db_existing_key_file_is_never_overwritten() {
        let dir = Dir::new("existing");
        let path = dir.0.join("key");
        fs::write(&path, "operator-supplied-key\n").expect("write");

        let key = ensure_key(&path).expect("key");

        assert_eq!(key.expose(), "operator-supplied-key");
        assert_eq!(
            fs::read_to_string(&path).expect("read"),
            "operator-supplied-key\n"
        );
    }

    #[test]
    fn lakekeeper_db_empty_key_file_is_refused_not_replaced() {
        let dir = Dir::new("empty");
        let path = dir.0.join("key");
        fs::write(&path, "\n").expect("write");

        assert!(matches!(ensure_key(&path), Err(KeyError::Empty)));
        assert_eq!(fs::read_to_string(&path).expect("read"), "\n");
    }

    /// SC-V11: the key bytes reach no log line, error, `Debug` or `Display` output.
    #[test]
    fn lakekeeper_db_key_never_reaches_a_log_line_or_error() {
        let dir = Dir::new("secrecy");
        let path = dir.0.join("key");
        let captured = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(captured.clone())
            .with_max_level(tracing::Level::TRACE)
            .finish();

        let key = tracing::subscriber::with_default(subscriber, || {
            let key = ensure_key(&path).expect("key");
            tracing::info!(key = ?key, shown = %key, "key ready");
            let err = ensure_key(&dir.0).expect_err("a directory is no key file");
            tracing::error!(error = &err as &dyn std::error::Error, "key refused");
            key
        });

        let secret = key.expose().clone();
        let logged = String::from_utf8(captured.0.lock().expect("lock").clone()).expect("utf8");
        assert!(logged.contains("key ready"), "{logged}");
        for text in [logged, format!("{key:?}"), format!("{key}")] {
            assert!(!text.contains(&secret), "{text}");
        }
    }

    #[tokio::test]
    async fn lakekeeper_db_bad_url_error_does_not_echo_the_url() {
        let url = Secret::new("postgres://role:hunter2@db:notaport/x".to_owned());

        let err = ensure_database(&url).await.expect_err("bad url");

        assert!(!err.to_string().contains("hunter2"), "{err}");
        assert!(matches!(err, DatabaseError::BadUrl));
    }

    #[tokio::test]
    async fn lakekeeper_db_name_must_be_a_plain_identifier() {
        for (url, expected) in [
            ("postgres://r:p@localhost:1/", "NoDatabase"),
            ("postgres://r:p@localhost:1/Bad%22Name", "BadName"),
        ] {
            let err = ensure_database(&Secret::new(url.to_owned()))
                .await
                .expect_err(url);
            assert!(format!("{err:?}").starts_with(expected), "{url}: {err:?}");
        }
    }

    /// SC-V10. `SERVING_POSTGRES_URL=postgres://… cargo nextest run -p stair-server
    /// lakekeeper_db_live --run-ignored only`: the first call creates the database, the second
    /// changes nothing.
    #[tokio::test]
    #[ignore = "needs SERVING_POSTGRES_URL"]
    async fn lakekeeper_db_live_creates_the_database_once() {
        let base = std::env::var("SERVING_POSTGRES_URL").expect("SERVING_POSTGRES_URL");
        let name = format!("stair_lakekeeper_test_{}", std::process::id());
        let config: tokio_postgres::Config = base.parse().expect("url");
        let mut target = config.clone();
        target.dbname(&name);
        let url = Secret::new(render(&target));

        ensure_database(&url).await.expect("first");
        ensure_database(&url).await.expect("second");

        let tls = MakeTlsConnector::new(tls::connector().expect("tls"));
        let (admin, connection) = config.connect(tls).await.expect("admin");
        tokio::spawn(connection);
        let count = admin
            .query_one(
                "SELECT count(*) FROM pg_database WHERE datname = $1",
                &[&name],
            )
            .await
            .expect("count")
            .get::<_, i64>(0);
        admin
            .batch_execute(&format!("DROP DATABASE \"{name}\""))
            .await
            .expect("drop");
        assert_eq!(count, 1);
    }

    /// Rebuilds a URL from a parsed config (host, port, user, password, database only).
    fn render(config: &tokio_postgres::Config) -> String {
        let host = match config.get_hosts().first() {
            Some(tokio_postgres::config::Host::Tcp(host)) => host.clone(),
            _ => "localhost".to_owned(),
        };
        let password = config
            .get_password()
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
            .unwrap_or_default();
        format!(
            "postgres://{}:{password}@{host}:{}/{}",
            config.get_user().unwrap_or("postgres"),
            config.get_ports().first().copied().unwrap_or(5432),
            config.get_dbname().unwrap_or("postgres"),
        )
    }
}
