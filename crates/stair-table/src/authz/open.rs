// SPDX-License-Identifier: Apache-2.0
//! The open implementation (AM-8, PD21): a caller's rights come from the role its service token
//! carries, and a superadmin counts as `admin`. A `reader` reads, a `writer` also writes and calls
//! a `VOLATILE` function, and nobody writes a workflow output. It binds nothing and reads nothing
//! but `stair_fn`'s rows of `pg_proc`.

use std::collections::{BTreeSet, HashMap};

use async_trait::async_trait;
use serde_json::{Value, json};
use stair_bridge::table_sql::{Statement, Volatility};
use stair_bridge::{PgSession, SessionBinding};

use super::{Gate, OrgAuthority};
use crate::error::{Refusal, TableError};
use crate::gate::{
    Privilege, function_refusal, kernel_failed, log_decision, refusal, table_object,
};
use crate::model::{OrgId, OrgRole, Principal, ResolvedTable, TokenRole};
use crate::service::bare;

const AUTHZ: &str = "open";

/// Each function of `stair_fn` with its volatility; for an overloaded name, the one with the
/// lowest oid, as the kernel reads it.
const FUNCTION_VOLATILITY: &str = "SELECT DISTINCT ON (p.proname) p.proname::text, \
  p.provolatile::text FROM pg_catalog.pg_proc p \
  JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
  WHERE n.nspname = 'stair_fn' ORDER BY p.proname, p.oid";

pub(super) struct OpenGate;

pub(super) struct OpenAuthority;

/// The caller's role: `admin` for a superadmin, else the matched token's role.
fn role_of(caller: &Principal) -> Option<TokenRole> {
    if caller.superadmin {
        Some(TokenRole::Admin)
    } else {
        caller.token_role
    }
}

fn level(role: TokenRole) -> u8 {
    match role {
        TokenRole::Reader => 1,
        TokenRole::Writer => 2,
        TokenRole::Admin => 3,
    }
}

fn holds(caller: &Principal, needed: TokenRole) -> bool {
    role_of(caller).is_some_and(|role| level(role) >= level(needed))
}

/// A `VOLATILE` body may write, so calling it needs `writer`.
fn call_needs(volatility: Volatility) -> TokenRole {
    match volatility {
        Volatility::Volatile => TokenRole::Writer,
        Volatility::Stable | Volatility::Immutable => TokenRole::Reader,
    }
}

async fn volatilities(db: &mut PgSession) -> Result<HashMap<String, Volatility>, TableError> {
    let stmt = Statement::rendered(FUNCTION_VOLATILITY.to_owned(), Vec::new());
    let rows = db
        .query_statement_rows(&stmt)
        .await
        .map_err(|e| kernel_failed(&e))?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let mut cells = row.into_iter();
            let name = cells.next().flatten()?;
            let flag = cells.next().flatten()?;
            Some((name, Volatility::from_flag(&flag)?))
        })
        .collect())
}

#[async_trait]
impl Gate for OpenGate {
    fn binding(&self, _caller: &Principal) -> Result<Option<SessionBinding>, TableError> {
        Ok(None)
    }

    async fn on_connect(&self, _db: &mut PgSession) -> Result<(), TableError> {
        Ok(())
    }

    async fn table(
        &self,
        _db: &mut PgSession,
        table: &ResolvedTable,
        caller: &Principal,
        asked: Privilege,
    ) -> Result<(), TableError> {
        let read_only = !table.shape.accepts_writes();
        let read_true = holds(caller, TokenRole::Reader);
        let asked_true = match asked {
            Privilege::Read => read_true,
            Privilege::Write => !read_only && holds(caller, TokenRole::Writer),
        };
        let outcome = refusal(read_only, asked, asked_true, read_true);
        let object = table_object(table.table_id);
        log_decision(AUTHZ, caller, &table.org, asked.verb(), &object, &outcome);
        outcome
    }

    async fn function(
        &self,
        db: &mut PgSession,
        org: &OrgId,
        name: &str,
        caller: &Principal,
    ) -> Result<(), TableError> {
        let outcome = match volatilities(db).await {
            Ok(known) => match known.get(name) {
                Some(volatility) => function_refusal(
                    holds(caller, call_needs(*volatility)),
                    holds(caller, TokenRole::Reader),
                ),
                None => Err(TableError::FunctionNotFound),
            },
            Err(error) => Err(error),
        };
        log_decision(AUTHZ, caller, org, "call", name, &outcome);
        outcome
    }

    async fn readable(
        &self,
        _db: &mut PgSession,
        caller: &Principal,
        ids: &[[u8; 16]],
    ) -> Result<BTreeSet<[u8; 16]>, TableError> {
        if !holds(caller, TokenRole::Reader) {
            return Ok(BTreeSet::new());
        }
        Ok(ids.iter().copied().collect())
    }

    async fn callable(
        &self,
        db: &mut PgSession,
        caller: &Principal,
        names: &[String],
    ) -> Result<BTreeSet<String>, TableError> {
        if role_of(caller).is_none() {
            return Ok(BTreeSet::new());
        }
        let known = volatilities(db).await?;
        Ok(names
            .iter()
            .filter(|name| {
                known
                    .get(name.as_str())
                    .is_some_and(|volatility| holds(caller, call_needs(*volatility)))
            })
            .cloned()
            .collect())
    }
}

#[async_trait]
impl OrgAuthority for OpenAuthority {
    async fn role(&self, _org: &OrgId, caller: &Principal) -> Result<Option<OrgRole>, Refusal> {
        match role_of(caller) {
            Some(TokenRole::Admin) => Ok(Some(OrgRole::Admin)),
            Some(TokenRole::Writer | TokenRole::Reader) => Ok(Some(OrgRole::Member)),
            None => Err(bare(TableError::NotFound)),
        }
    }

    async fn org_writer(&self, _org: &OrgId, caller: &Principal) -> Result<bool, Refusal> {
        match role_of(caller) {
            Some(role) => Ok(level(role) >= level(TokenRole::Writer)),
            None => Err(bare(TableError::NotFound)),
        }
    }

    /// An admin token role or a superadmin (P16.3 G3); no dataset grant exists without the kernel.
    async fn can_create(
        &self,
        _org: &OrgId,
        caller: &Principal,
        _dataset: &str,
    ) -> Result<bool, Refusal> {
        match role_of(caller) {
            Some(role) => Ok(role == TokenRole::Admin),
            None => Err(bare(TableError::NotFound)),
        }
    }

    async fn whoami(&self, _org: &OrgId, caller: &Principal) -> Result<Value, Refusal> {
        let Some(role) = role_of(caller) else {
            return Err(bare(TableError::NotFound));
        };
        let (role, right) = match role {
            TokenRole::Admin => ("admin", "writer"),
            TokenRole::Writer => ("member", "writer"),
            TokenRole::Reader => ("member", "reader"),
        };
        Ok(json!({
            "principal": caller.principal,
            "superadmin": caller.superadmin,
            "role": role,
            "right": right,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use stair_bridge::{PgConfig, Secret, SecretError};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::AuthMode;
    use crate::authz::Authz;
    use crate::lake::tests::lake_table;
    use crate::model::{PgRelation, SecretRef, TableShape, test_view_table};
    use crate::orgdb::{OrgDatabases, OrgDbSecrets, TxnMode};
    use crate::query::Bounds;

    /// `stair_fn` as the stand-in's `pg_proc` holds it.
    const CATALOG: &[(&str, &str)] =
        &[("f_stable", "s"), ("f_immutable", "i"), ("f_volatile", "v")];

    type Seen = Arc<Mutex<Vec<String>>>;

    /// A Postgres stand-in that records the text of every statement it is sent. It answers the
    /// role probe with no refusal, the volatility read with [`CATALOG`], and anything else with
    /// no row.
    async fn recording_server() -> (String, Seen) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let seen = Seen::default();
        let held = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serve(socket, Arc::clone(&held)));
            }
        });
        (
            format!("postgres://role:pw@127.0.0.1:{port}/db?sslmode=disable"),
            seen,
        )
    }

    fn message(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&u32::try_from(body.len() + 4).expect("len").to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn cstr(body: &[u8]) -> (String, &[u8]) {
        let end = body.iter().position(|b| *b == 0).expect("a nul");
        (
            String::from_utf8_lossy(&body[..end]).into_owned(),
            &body[end + 1..],
        )
    }

    /// Rows of cells, each cell its wire bytes.
    type Cells = Vec<Vec<Vec<u8>>>;

    /// The answer to `sql`: column type oids and binary cells, or `None` for no row shape.
    fn answer(sql: &str) -> Option<(Vec<u32>, Cells)> {
        if sql.contains("rolbypassrls") {
            return Some((vec![23], vec![vec![0i32.to_be_bytes().to_vec()]]));
        }
        if sql.contains("provolatile") {
            let rows = CATALOG
                .iter()
                .map(|(name, flag)| vec![name.as_bytes().to_vec(), flag.as_bytes().to_vec()])
                .collect();
            return Some((vec![25, 25], rows));
        }
        None
    }

    fn params_of(sql: &str) -> u16 {
        let mut most = 0;
        let mut rest = sql;
        while let Some(at) = rest.find('$') {
            rest = &rest[at + 1..];
            let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
            most = most.max(digits.parse().unwrap_or(0));
        }
        most
    }

    fn row_description(types: &[u32]) -> Vec<u8> {
        let mut body = u16::try_from(types.len())
            .expect("n")
            .to_be_bytes()
            .to_vec();
        for (i, oid) in types.iter().enumerate() {
            body.extend_from_slice(format!("c{i}\0").as_bytes());
            body.extend_from_slice(&0u32.to_be_bytes());
            body.extend_from_slice(&0u16.to_be_bytes());
            body.extend_from_slice(&oid.to_be_bytes());
            body.extend_from_slice(&(-1i16).to_be_bytes());
            body.extend_from_slice(&(-1i32).to_be_bytes());
            body.extend_from_slice(&0u16.to_be_bytes());
        }
        message(b'T', &body)
    }

    async fn serve(mut socket: TcpStream, seen: Seen) {
        let Ok(len) = socket.read_u32().await else {
            return;
        };
        let mut startup = vec![0; usize::try_from(len).expect("len") - 4];
        if socket.read_exact(&mut startup).await.is_err() {
            return;
        }
        let mut hello = message(b'R', &0u32.to_be_bytes());
        hello.extend(message(b'Z', b"I"));
        if socket.write_all(&hello).await.is_err() {
            return;
        }
        let mut statements: HashMap<String, String> = HashMap::new();
        let mut portal = String::new();
        loop {
            let Ok(tag) = socket.read_u8().await else {
                return;
            };
            let Ok(len) = socket.read_u32().await else {
                return;
            };
            let mut body = vec![0; usize::try_from(len).expect("len") - 4];
            if socket.read_exact(&mut body).await.is_err() {
                return;
            }
            let reply = match tag {
                b'Q' => {
                    let (sql, _) = cstr(&body);
                    seen.lock().expect("seen").push(sql);
                    let mut out = message(b'C', b"SELECT 0\0");
                    out.extend(message(b'Z', b"T"));
                    out
                }
                b'P' => {
                    let (name, rest) = cstr(&body);
                    let (sql, _) = cstr(rest);
                    seen.lock().expect("seen").push(sql.clone());
                    statements.insert(name, sql);
                    message(b'1', b"")
                }
                b'D' => {
                    let (name, _) = cstr(&body[1..]);
                    let sql = statements.get(&name).cloned().unwrap_or_default();
                    let mut out = Vec::new();
                    if body[0] == b'S' {
                        let n = params_of(&sql);
                        let mut params = n.to_be_bytes().to_vec();
                        for _ in 0..n {
                            params.extend_from_slice(&25u32.to_be_bytes());
                        }
                        out.extend(message(b't', &params));
                    }
                    match answer(&sql) {
                        Some((types, _)) => out.extend(row_description(&types)),
                        None => out.extend(message(b'n', b"")),
                    }
                    out
                }
                b'B' => {
                    let (_, rest) = cstr(&body);
                    let (name, _) = cstr(rest);
                    portal = statements.get(&name).cloned().unwrap_or_default();
                    message(b'2', b"")
                }
                b'E' => {
                    let rows = answer(&portal).map(|(_, rows)| rows).unwrap_or_default();
                    let mut out = Vec::new();
                    for row in &rows {
                        let mut data = u16::try_from(row.len()).expect("n").to_be_bytes().to_vec();
                        for cell in row {
                            data.extend_from_slice(
                                &u32::try_from(cell.len()).expect("len").to_be_bytes(),
                            );
                            data.extend_from_slice(cell);
                        }
                        out.extend(message(b'D', &data));
                    }
                    out.extend(message(b'C', format!("SELECT {}\0", rows.len()).as_bytes()));
                    out
                }
                b'S' => message(b'Z', b"I"),
                b'C' => message(b'3', b""),
                b'X' => return,
                _ => Vec::new(),
            };
            if socket.write_all(&reply).await.is_err() {
                return;
            }
        }
    }

    async fn session(url: &str) -> PgSession {
        PgConfig::from_url(url)
            .expect("url")
            .connect()
            .await
            .expect("the stand-in accepts")
    }

    fn with_role(role: Option<TokenRole>) -> Principal {
        Principal {
            token_role: role,
            ..Principal::user("ana", false).expect("an id")
        }
    }

    /// Every caller kind V55 names, with the role it holds.
    fn callers() -> Vec<(&'static str, Principal, Option<TokenRole>)> {
        vec![
            (
                "reader",
                with_role(Some(TokenRole::Reader)),
                Some(TokenRole::Reader),
            ),
            (
                "writer",
                with_role(Some(TokenRole::Writer)),
                Some(TokenRole::Writer),
            ),
            (
                "admin",
                with_role(Some(TokenRole::Admin)),
                Some(TokenRole::Admin),
            ),
            ("none", with_role(None), None),
            (
                "superadmin",
                Principal::user("root", true).expect("an id"),
                Some(TokenRole::Admin),
            ),
        ]
    }

    fn at_least(held: Option<TokenRole>, needed: TokenRole) -> bool {
        held.is_some_and(|role| level(role) >= level(needed))
    }

    fn names() -> Vec<String> {
        ["f_stable", "f_immutable", "f_volatile", "f_absent"]
            .map(str::to_owned)
            .to_vec()
    }

    /// V55: every caller against a read and a write of a table, a write of a workflow output,
    /// and each kind of function; the two list filters keep exactly what the single answer allows.
    #[tokio::test]
    async fn open_gate_rules_follow_the_token_role() {
        let (url, seen) = recording_server().await;
        let mut db = session(&url).await;
        let gate = OpenGate;
        let table = lake_table(false);
        let output = test_view_table();
        let org = OrgId::new("acme");
        for (label, caller, held) in callers() {
            let reads = at_least(held, TokenRole::Reader);
            let writes = at_least(held, TokenRole::Writer);
            let read = gate.table(&mut db, &table, &caller, Privilege::Read).await;
            let write = gate.table(&mut db, &table, &caller, Privilege::Write).await;
            let out = gate
                .table(&mut db, &output, &caller, Privilege::Write)
                .await;
            let hidden = Err(TableError::NotFound);
            assert_eq!(read, if reads { Ok(()) } else { hidden.clone() }, "{label}");
            let want_write = match (reads, writes) {
                (_, true) => Ok(()),
                (true, false) => Err(TableError::Unauthorized),
                (false, _) => hidden.clone(),
            };
            assert_eq!(write, want_write, "{label}");
            let want_out = if reads {
                Err(TableError::ReadOnlyTable)
            } else {
                hidden.clone()
            };
            assert_eq!(out, want_out, "{label}: an output is never written");

            let mut allowed = BTreeSet::new();
            for name in names() {
                let called = gate.function(&mut db, &org, &name, &caller).await;
                let want = match name.as_str() {
                    "f_absent" => Err(TableError::FunctionNotFound),
                    "f_volatile" if writes => Ok(()),
                    "f_volatile" if reads => Err(TableError::Unauthorized),
                    _ if reads => Ok(()),
                    _ => Err(TableError::FunctionNotFound),
                };
                assert_eq!(called, want, "{label} calls {name}");
                if called.is_ok() {
                    allowed.insert(name);
                }
            }
            let callable = gate
                .callable(&mut db, &caller, &names())
                .await
                .expect("callable");
            assert_eq!(callable, allowed, "{label}: the call filter");

            let ids = [table.table_id, output.table_id];
            let readable = gate
                .readable(&mut db, &caller, &ids)
                .await
                .expect("readable");
            let want: BTreeSet<_> = if reads { ids.into() } else { BTreeSet::new() };
            assert_eq!(readable, want, "{label}: the read filter");
        }
        let seen = seen.lock().expect("seen").clone();
        assert!(
            seen.iter().all(|sql| sql.contains("provolatile")),
            "only the volatility read: {seen:?}"
        );
    }

    /// V55: the org-level answers follow the same roles; a superadmin is an admin.
    #[tokio::test]
    async fn open_authority_maps_the_token_role() {
        let authority = OpenAuthority;
        let org = OrgId::new("acme");
        for (label, caller, held) in callers() {
            let role = authority.role(&org, &caller).await;
            let writer = authority.org_writer(&org, &caller).await;
            let whoami = authority.whoami(&org, &caller).await;
            let create = authority.can_create(&org, &caller, "agent_x").await;
            match held {
                None => {
                    assert_eq!(create, Err(bare(TableError::NotFound)), "{label}");
                    for refused in [role.err(), writer.err(), whoami.err()] {
                        assert_eq!(refused, Some(bare(TableError::NotFound)), "{label}");
                    }
                }
                Some(held) => {
                    let want = if held == TokenRole::Admin {
                        OrgRole::Admin
                    } else {
                        OrgRole::Member
                    };
                    assert_eq!(role, Ok(Some(want)), "{label}");
                    assert_eq!(writer, Ok(held != TokenRole::Reader), "{label}");
                    assert_eq!(create, Ok(held == TokenRole::Admin), "{label}");
                    let whoami = whoami.expect("whoami");
                    assert_eq!(whoami["principal"], caller.principal.as_str(), "{label}");
                    assert_eq!(whoami["superadmin"], caller.superadmin, "{label}");
                }
            }
        }
    }

    /// V10 (PD7): the open build keeps every source default. Four methods answer
    /// `source_not_in_this_edition` to every caller; the sweep finds nothing to sweep.
    #[tokio::test]
    async fn open_authority_answers_sources_not_in_this_edition() {
        use crate::authz::{NewSourceWriter, SourceId};
        use crate::query::Page;

        let authority = OpenAuthority;
        let org = OrgId::new("acme");
        let id = SourceId::parse("abcd1234").expect("an id");
        let page = Page {
            offset: 0,
            limit: Some(10),
        };
        let not_here = Refusal::not_in_edition("sources");
        assert_eq!(not_here.error.code(), "source_not_in_this_edition");
        for (label, caller, _) in callers() {
            let w = NewSourceWriter {
                id: &id,
                dataset: "sales",
                tables: &[],
                unclaimed: Duration::from_secs(60),
                creator: Some(&caller),
            };
            assert_eq!(
                authority.make_source_writer(&org, &caller, &w).await,
                Err(not_here.clone()),
                "{label}"
            );
            assert_eq!(
                authority.remove_source_writer(&org, &caller, &id).await,
                Err(not_here.clone()),
                "{label}"
            );
            assert_eq!(
                authority.source_standing(&org, &caller, &id).await,
                Err(not_here.clone()),
                "{label}"
            );
            assert_eq!(
                authority.list_source_writers(&org, &caller, page).await,
                Err(not_here.clone()),
                "{label}"
            );
            assert_eq!(
                authority.sweep_source_writers(&org, &caller).await,
                Ok(Vec::new()),
                "{label}"
            );
        }
    }

    #[derive(Clone, Default)]
    struct LogBuf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuf {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// V30: one decision line per token role, from the open gate, with no `via` field.
    #[tokio::test]
    async fn open_gate_writes_one_decision_line_per_decision() {
        let (url, _) = recording_server().await;
        let mut db = session(&url).await;
        let table = lake_table(false);
        for (label, caller, _) in callers() {
            let buf = LogBuf::default();
            let writer = buf.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::INFO)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            let guard = tracing::subscriber::set_default(subscriber);
            let _ = OpenGate
                .table(&mut db, &table, &caller, Privilege::Read)
                .await;
            drop(guard);
            let text = String::from_utf8(buf.0.lock().expect("log buffer").clone()).expect("utf8");
            assert_eq!(text.lines().count(), 1, "{label}: {text}");
            for field in ["stair::authz", "authz=\"open\"", "principal=\"user:"] {
                assert!(text.contains(field), "{label}: {field} missing from {text}");
            }
            assert!(!text.contains(" via="), "{label}: {text}");
        }
    }

    struct FixedUrl(String);

    #[async_trait]
    impl OrgDbSecrets for FixedUrl {
        async fn url(&self, _: &SecretRef) -> Result<Secret<String>, SecretError> {
            Ok(Secret::new(self.0.clone()))
        }

        fn refused(&self, _: &SecretRef) {}
    }

    /// V56, V28: a lease, a read and a write through the open gate under `enforce` bind nothing,
    /// ask no kernel and never call `version()`; an `org:` caller still gets a lease.
    #[tokio::test]
    async fn open_gate_binds_nothing_under_enforce() {
        let (url, seen) = recording_server().await;
        let dbs = OrgDatabases::new(FixedUrl(url), AuthMode::Enforce).with_gate(Authz::open().gate);
        let table = ResolvedTable {
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: "public".into(),
                    table: "orders".into(),
                },
                mirrored: false,
                synced: false,
            },
            ..lake_table(false)
        };
        let bounds = Bounds {
            request_timeout: Duration::from_secs(5),
            ..Bounds::default()
        };
        let writer = with_role(Some(TokenRole::Writer));
        for (asked, mode, marker) in [
            (Privilege::Read, TxnMode::ReadOnly, "SELECT 'the read'"),
            (
                Privilege::Write,
                TxnMode::ReadCommitted,
                "SELECT 'the write'",
            ),
        ] {
            let done = dbs
                .in_transaction(
                    &table,
                    &writer,
                    asked,
                    &bounds,
                    mode,
                    async move |db: &mut PgSession| {
                        db.execute(marker)
                            .await
                            .map(drop)
                            .map_err(|e| kernel_failed(&e))
                    },
                )
                .await;
            assert_eq!(done, Ok(()), "{marker}");
        }
        let org = Principal::org(&table.org);
        let leased = dbs
            .session_for_org(&table.org, &SecretRef::new("db"), &org, &bounds)
            .await;
        assert!(
            leased.is_ok(),
            "an open lease never refuses for having no binding"
        );

        let seen = seen.lock().expect("seen").clone();
        for marker in ["BEGIN", "the read", "the write"] {
            assert!(
                seen.iter().any(|sql| sql.contains(marker)),
                "{marker}: {seen:?}"
            );
        }
        for sql in &seen {
            for banned in ["stair.", "_authz", "version()"] {
                assert!(!sql.contains(banned), "{banned} in {sql}");
            }
        }
    }
}
