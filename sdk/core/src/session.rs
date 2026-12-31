// SPDX-License-Identifier: Apache-2.0
//! `Session`: the checked config, the key source and the caches: the server's facts from
//! `whoami` (D11) and each table's describe (PD8).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use stair_wire::{Describe, ErrorCode, Feature, ServerFacts};

use crate::config::ConfigCall;
use crate::encode::{Filter, ReadQuery};
use crate::errors::{ErrorClass, Failure};
use crate::files::{FileCall, Upload, UploadStep};
use crate::function::FunctionCall;
use crate::keys::{KeySource, UuidV4Keys};
use crate::operation::{Call, Operation};
use crate::read::ReadCall;
use crate::schema::SchemaCall;
use crate::statement::{StatementArg, StatementCall};
use crate::write::{Write, WriteCall};

/// Where and as whom to call. `url` is the base the token goes to, with an `http` or `https`
/// scheme; `org` is one path segment.
pub struct Config {
    pub url: String,
    pub org: String,
    pub token: String,
}

const SCHEMES: [&str; 2] = ["http", "https"];

/// The one client-only code: the server's facts omit a feature the call needs (D11, PD19).
const FEATURE_MISSING: &str = "feature_missing";

/// Shared by every operation it starts; cheap to clone and safe across threads.
#[derive(Clone)]
pub struct Session {
    inner: Arc<Inner>,
}

struct Inner {
    config: Config,
    keys: Arc<dyn KeySource>,
    caches: Mutex<Caches>,
}

/// What the session learned from the server. One mutex holds every cache.
#[derive(Default)]
struct Caches {
    server: Option<ServerFacts>,
    /// Keyed by the table name the caller passed; no time-based expiry (PD8).
    describes: HashMap<String, Describe>,
}

impl Session {
    /// Checks the URL scheme, the org segment and that the token is not empty.
    #[expect(
        clippy::result_large_err,
        reason = "the program fixes Result<Session, Failure>; it runs once per client"
    )]
    pub fn new(config: Config) -> Result<Session, Failure> {
        Session::with_keys(config, Arc::new(UuidV4Keys))
    }

    /// `new` with the caller's key source: the test seam. No binding exports it.
    #[doc(hidden)]
    #[expect(
        clippy::result_large_err,
        reason = "the program fixes Result<Session, Failure>; it runs once per client"
    )]
    pub fn with_keys(mut config: Config, keys: Arc<dyn KeySource>) -> Result<Session, Failure> {
        config.url.truncate(config.url.trim_end_matches('/').len());
        let scheme_ok = config.url.split_once("://").is_some_and(|(scheme, rest)| {
            SCHEMES
                .iter()
                .any(|known| scheme.eq_ignore_ascii_case(known))
                && !rest.is_empty()
        });
        if !scheme_ok {
            return Err(refuse(
                "url must start with http:// or https:// and name a host",
            ));
        }
        if config.org.is_empty() || config.org.contains('/') {
            return Err(refuse("org must be one non-empty path segment"));
        }
        if config.token.is_empty() {
            return Err(refuse("token must not be empty"));
        }
        Ok(Session {
            inner: Arc::new(Inner {
                config,
                keys,
                caches: Mutex::default(),
            }),
        })
    }

    /// The facts the last `whoami` reported; `None` before it, or from a server older than AM-4.
    pub fn server(&self) -> Option<ServerFacts> {
        self.caches().server.clone()
    }

    /// `GET /v1/orgs/{org}/whoami`; its `Done` stores the server's facts.
    pub fn whoami(&self) -> Operation {
        Operation::new(self.clone(), Call::Whoami)
    }

    /// `GET …/tables`, every page: the tables the caller may read, as one JSON array.
    pub fn tables(&self) -> Operation {
        Operation::new(self.clone(), Call::Schema(SchemaCall::List(Vec::new())))
    }

    /// `GET …/tables/{table}/describe`, always from the server; it fills the describe cache.
    pub fn describe_table(&self, table: &str) -> Operation {
        let call = SchemaCall::Describe(table.to_owned());
        Operation::new(self.clone(), Call::Schema(call))
    }

    /// `GET …/tables/{table}` with `query`, after describe when none is cached (PD2).
    pub fn read(&self, table: &str, query: ReadQuery) -> Operation {
        Operation::new(self.clone(), Call::Read(ReadCall::new(table, query)))
    }

    /// `POST …/tables/{table}` per chunk; `rows` is one JSON array.
    pub fn insert(&self, table: &str, rows: &[u8]) -> Operation {
        self.write(table, Write::Insert, rows)
    }

    /// `insert` with `Prefer: resolution=merge-duplicates` and `on_conflict` when given.
    pub fn upsert(&self, table: &str, rows: &[u8], on_conflict: Option<Vec<String>>) -> Operation {
        self.write(table, Write::Upsert(on_conflict), rows)
    }

    /// One `PATCH …/tables/{table}` with the filters; `set` is one JSON object.
    pub fn update(&self, table: &str, filters: Vec<Filter>, set: &[u8]) -> Operation {
        self.write(table, Write::Update(filters), set)
    }

    /// One `DELETE …/tables/{table}` with the filters.
    pub fn delete(&self, table: &str, filters: Vec<Filter>) -> Operation {
        self.write(table, Write::Delete(filters), &[])
    }

    /// `POST …/functions/{name}`; `args` is one JSON object.
    pub fn call_function(&self, name: &str, args: &[u8]) -> Operation {
        Operation::new(self.clone(), Call::Function(FunctionCall::new(name, args)))
    }

    /// `POST …/statements`; `row_limit` is checked against the server's `max_rows` when known.
    pub fn statement(
        &self,
        sql: &str,
        params: Vec<StatementArg>,
        row_limit: Option<u64>,
    ) -> Operation {
        Operation::new(
            self.clone(),
            Call::Statement(StatementCall::new(sql, params, row_limit)),
        )
    }

    /// `POST …/files/uploads`, the caller's bytes to the signed URL, then register (PD4).
    pub fn upload(&self, upload: Upload) -> Operation {
        self.file(FileCall::Upload {
            upload,
            step: UploadStep::Issue,
        })
    }

    /// `GET …/files/download?path=`, then the signed URL; the caller keeps the bytes (PD4).
    pub fn download(&self, path: &str) -> Operation {
        self.file(FileCall::Download {
            path: path.to_owned(),
            signed: false,
        })
    }

    /// One `GET …/files?prefix` page, from `cursor` when given.
    pub fn list_files(&self, prefix: &str, cursor: Option<&str>, limit: Option<u64>) -> Operation {
        self.file(FileCall::List {
            prefix: prefix.to_owned(),
            cursor: cursor.map(str::to_owned),
            limit,
        })
    }

    /// One `DELETE …/files?path=`.
    pub fn delete_file(&self, path: &str) -> Operation {
        self.file(FileCall::Delete {
            path: path.to_owned(),
        })
    }

    /// `GET /v1/orgs/{org}/config`: the stored document and its revision (P19.3 AM-1).
    pub fn config_read(&self) -> Operation {
        self.config_call(ConfigCall::read())
    }

    /// `POST /v1/orgs/{org}/plan` with `document`, based on the revision `if_match`.
    pub fn config_plan(&self, document: &[u8], if_match: &str) -> Operation {
        self.config_call(ConfigCall::plan(document, if_match))
    }

    /// `PUT /v1/orgs/{org}/config` with `document`, based on the revision `if_match`. Resent
    /// only after `fault(NotSent)`.
    pub fn config_apply(&self, document: &[u8], if_match: &str) -> Operation {
        self.config_call(ConfigCall::apply(document, if_match))
    }

    /// `GET /v1/orgs/{org}/state`: one row per object.
    pub fn config_state(&self) -> Operation {
        self.config_call(ConfigCall::state())
    }

    /// `POST /v1/orgs` with `{"name": name}`, and `organization` when one is given. Resent only
    /// after `fault(NotSent)`.
    pub fn create_org(&self, name: &str, organization: Option<&str>) -> Operation {
        self.config_call(ConfigCall::create_org(name, organization))
    }

    fn config_call(&self, config: ConfigCall) -> Operation {
        Operation::new(self.clone(), Call::Config(config))
    }

    fn file(&self, file: FileCall) -> Operation {
        Operation::new(self.clone(), Call::File(file))
    }

    fn write(&self, table: &str, write: Write, body: &[u8]) -> Operation {
        Operation::new(
            self.clone(),
            Call::Write(WriteCall::new(table, write, body)),
        )
    }

    /// A fresh idempotency key (PD11).
    pub(crate) fn next_key(&self) -> String {
        self.inner.keys.next()
    }

    pub(crate) fn config(&self) -> &Config {
        &self.inner.config
    }

    pub(crate) fn store_server(&self, server: Option<ServerFacts>) {
        self.caches().server = server;
    }

    /// Refuses `feature` when the server's facts omit it; with no facts, checks nothing (D11).
    #[expect(
        clippy::result_large_err,
        reason = "Failure is the program's public error; check.rs passes it on with `?`"
    )]
    pub(crate) fn require_feature(&self, feature: &Feature) -> Result<(), Failure> {
        let caches = self.caches();
        let Some(server) = &caches.server else {
            return Ok(());
        };
        if server.features.contains(feature) {
            return Ok(());
        }
        let message = format!(
            "The server (version {}) does not offer the {} feature.",
            server.version,
            feature.as_str()
        );
        Err(Failure::client(
            ErrorClass::InvalidRequest,
            FEATURE_MISSING,
            &message,
        ))
    }

    pub(crate) fn describe(&self, table: &str) -> Option<Describe> {
        self.caches().describes.get(table).cloned()
    }

    pub(crate) fn store_describe(&self, table: &str, describe: Describe) {
        self.caches().describes.insert(table.to_owned(), describe);
    }

    /// Drops the cached describe of `table` when a reply names another revision (PD8).
    pub(crate) fn drop_stale_describe(&self, table: &str, revision: u64) {
        let mut caches = self.caches();
        if caches
            .describes
            .get(table)
            .is_some_and(|cached| cached.schema_revision != revision)
        {
            caches.describes.remove(table);
        }
    }

    fn caches(&self) -> MutexGuard<'_, Caches> {
        self.inner
            .caches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

fn refuse(message: &str) -> Failure {
    Failure::client(
        ErrorClass::InvalidRequest,
        ErrorCode::InvalidRequest.as_str(),
        message,
    )
}
