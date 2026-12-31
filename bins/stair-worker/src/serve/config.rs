// SPDX-License-Identifier: Apache-2.0
//! Query-serving process config (`PHASE5_P5.3_HOST.md` H2/H3/H6/H7 knobs).

use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

use stair_batch::DEFAULT_STATEMENT_TIMEOUT;

use crate::config::{ConfigError, DEMO_TASKS_ENV, demo_tasks_enabled, env_optional, env_parsed};

/// Bind address for the Flight SQL listener.
pub(crate) const QUERY_LISTEN_ENV: &str = "STAIR_QUERY_LISTEN";
/// Override for [`DEFAULT_QUERY_CONCURRENCY`].
pub(crate) const QUERY_CONCURRENCY_ENV: &str = "STAIR_QUERY_CONCURRENCY";
/// Override for [`DEFAULT_QUERY_MEM_BYTES`].
pub(crate) const QUERY_MEM_BYTES_ENV: &str = "STAIR_QUERY_MEM_BYTES";
/// Override for [`DEFAULT_QUERY_MAX_ROWS`].
pub(crate) const QUERY_MAX_ROWS_ENV: &str = "STAIR_QUERY_MAX_ROWS";
/// Statement timeout in milliseconds (P12.37 D-IC14). Default [`DEFAULT_STATEMENT_TIMEOUT`].
pub(crate) const QUERY_TIMEOUT_MS_ENV: &str = "STAIR_QUERY_TIMEOUT_MS";

/// Default in-flight query permit.
pub(crate) const DEFAULT_QUERY_CONCURRENCY: NonZeroUsize = NonZeroUsize::new(2).unwrap();
/// Default serving pool size (256 MiB).
pub(crate) const DEFAULT_QUERY_MEM_BYTES: usize = 256 * 1024 * 1024;
/// Default extract row cap.
pub(crate) const DEFAULT_QUERY_MAX_ROWS: u64 = 1_000_000;

/// Parsed query-serving knobs. Present only when [`QUERY_LISTEN_ENV`] is set.
#[derive(Debug, Clone)]
pub struct QueryConfig {
    /// Flight SQL listen address.
    pub listen: SocketAddr,
    /// Concurrent `stream` permits.
    pub concurrency: NonZeroUsize,
    /// Serving `BatchRuntime` memory pool bytes.
    pub mem_bytes: usize,
    /// Per-statement extract row cap.
    pub max_rows: u64,
    /// A statement's stream is cancelled after this long.
    pub timeout: Duration,
}

impl QueryConfig {
    /// Parse query env. `Ok(None)` when [`QUERY_LISTEN_ENV`] is unset.
    ///
    /// # Errors
    ///
    /// Boot-failure arms in `PHASE5_P5.3_HOST.md` row Q5 (except Q5b).
    pub(crate) fn from_env() -> Result<Option<Self>, ConfigError> {
        let Some(raw) = env_optional(QUERY_LISTEN_ENV)? else {
            return Ok(None);
        };
        let listen: SocketAddr = raw
            .trim()
            .parse()
            .map_err(|err: std::net::AddrParseError| ConfigError::Invalid {
                key: QUERY_LISTEN_ENV,
                reason: err.to_string(),
            })?;
        if demo_tasks_enabled() {
            return Err(ConfigError::Invalid {
                key: QUERY_LISTEN_ENV,
                reason: format!("incompatible with {DEMO_TASKS_ENV}"),
            });
        }

        let concurrency = env_parsed(QUERY_CONCURRENCY_ENV)?.unwrap_or(DEFAULT_QUERY_CONCURRENCY);
        let mem_bytes = match env_parsed::<NonZeroUsize>(QUERY_MEM_BYTES_ENV)? {
            Some(n) => n.get(),
            None => DEFAULT_QUERY_MEM_BYTES,
        };
        let max_rows = match env_parsed::<NonZeroU64>(QUERY_MAX_ROWS_ENV)? {
            Some(n) => n.get(),
            None => DEFAULT_QUERY_MAX_ROWS,
        };

        let timeout = match env_parsed::<NonZeroU64>(QUERY_TIMEOUT_MS_ENV)? {
            Some(ms) => Duration::from_millis(ms.get()),
            None => DEFAULT_STATEMENT_TIMEOUT,
        };

        Ok(Some(Self {
            listen,
            concurrency,
            mem_bytes,
            max_rows,
            timeout,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{CONTROLLER_ADDR_ENV, Config, DEMO_TASKS_ENV};

    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        crate::config::env_lock()
    }

    struct EnvRestore {
        saved: Vec<(String, Option<String>)>,
    }

    impl EnvRestore {
        fn apply(overrides: &[(&str, Option<&str>)]) -> Self {
            let saved = overrides
                .iter()
                .map(|(key, _)| ((*key).to_owned(), std::env::var(key).ok()))
                .collect();
            for (key, value) in overrides {
                // SAFETY: callers hold `env_lock` for the whole test so no
                // other thread observes these keys mid-update.
                unsafe {
                    match value {
                        Some(val) => std::env::set_var(key, val),
                        None => std::env::remove_var(key),
                    }
                }
            }
            Self { saved }
        }
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (key, prev) in &self.saved {
                unsafe {
                    match prev {
                        Some(val) => std::env::set_var(key, val),
                        None => std::env::remove_var(key),
                    }
                }
            }
        }
    }

    fn load(extra: &[(&str, Option<&str>)]) -> Result<Config, ConfigError> {
        let mut pairs: Vec<(&str, Option<&str>)> = vec![
            (CONTROLLER_ADDR_ENV, Some("127.0.0.1:6600")),
            (QUERY_LISTEN_ENV, None),
            (QUERY_CONCURRENCY_ENV, None),
            (QUERY_MEM_BYTES_ENV, None),
            (QUERY_MAX_ROWS_ENV, None),
            (DEMO_TASKS_ENV, None),
        ];
        for &(key, value) in extra {
            if let Some(slot) = pairs.iter_mut().find(|(k, _)| *k == key) {
                slot.1 = value;
            } else {
                pairs.push((key, value));
            }
        }
        let _restore = EnvRestore::apply(&pairs);
        Config::from_env()
    }

    fn load_locked(extra: &[(&str, Option<&str>)]) -> Result<Config, ConfigError> {
        let _lock = env_lock();
        load(extra)
    }

    #[test]
    fn q5_no_listen_means_query_none() {
        let config = load_locked(&[]).expect("base env");
        assert!(config.query.is_none());
    }

    #[test]
    fn q5_listen_alone_parses_with_defaults() {
        let config = load_locked(&[(QUERY_LISTEN_ENV, Some("127.0.0.1:50051"))]).expect("valid");
        let query = config.query.expect("listen set");
        assert_eq!(query.listen, "127.0.0.1:50051".parse().unwrap());
        assert_eq!(query.concurrency, DEFAULT_QUERY_CONCURRENCY);
        assert_eq!(query.mem_bytes, DEFAULT_QUERY_MEM_BYTES);
        assert_eq!(query.max_rows, DEFAULT_QUERY_MAX_ROWS);
    }

    #[test]
    fn q5_concurrency_zero_is_invalid() {
        let err = load_locked(&[
            (QUERY_LISTEN_ENV, Some("127.0.0.1:50051")),
            (QUERY_CONCURRENCY_ENV, Some("0")),
        ])
        .expect_err("concurrency 0");
        assert!(
            matches!(err, ConfigError::Invalid { key, .. } if key == QUERY_CONCURRENCY_ENV),
            "{err}"
        );
    }

    #[test]
    fn q5_mem_bytes_zero_is_invalid() {
        let err = load_locked(&[
            (QUERY_LISTEN_ENV, Some("127.0.0.1:50051")),
            (QUERY_MEM_BYTES_ENV, Some("0")),
        ])
        .expect_err("mem 0");
        assert!(
            matches!(err, ConfigError::Invalid { key, .. } if key == QUERY_MEM_BYTES_ENV),
            "{err}"
        );
    }

    #[test]
    fn q5_max_rows_zero_is_invalid() {
        let err = load_locked(&[
            (QUERY_LISTEN_ENV, Some("127.0.0.1:50051")),
            (QUERY_MAX_ROWS_ENV, Some("0")),
        ])
        .expect_err("max_rows 0");
        assert!(
            matches!(err, ConfigError::Invalid { key, .. } if key == QUERY_MAX_ROWS_ENV),
            "{err}"
        );
    }

    #[test]
    fn q5_unparseable_knobs_are_invalid() {
        for (key, value) in [
            (QUERY_CONCURRENCY_ENV, "nope"),
            (QUERY_MEM_BYTES_ENV, "nope"),
            (QUERY_MAX_ROWS_ENV, "nope"),
        ] {
            let err = load_locked(&[
                (QUERY_LISTEN_ENV, Some("127.0.0.1:50051")),
                (key, Some(value)),
            ])
            .expect_err(key);
            assert!(
                matches!(err, ConfigError::Invalid { key: k, .. } if k == key),
                "{key}: {err}"
            );
        }
    }

    #[test]
    fn q5_demo_tasks_with_listen_is_boot_failure() {
        let err = load_locked(&[
            (QUERY_LISTEN_ENV, Some("127.0.0.1:50051")),
            (DEMO_TASKS_ENV, Some("1")),
        ])
        .expect_err("demo + listen");
        assert!(
            matches!(err, ConfigError::Invalid { key, .. } if key == QUERY_LISTEN_ENV),
            "{err}"
        );
    }
}
