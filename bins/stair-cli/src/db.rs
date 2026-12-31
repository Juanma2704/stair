// SPDX-License-Identifier: Apache-2.0
//! `stair db` and `stair db password` (P13.13 D5): the project's connection string. The string
//! alone goes to standard output, so it can be piped; all else goes to standard error.

use std::io::Write;

use serde_json::{Value, json};

use crate::query::visible;
use crate::{Console, Env, Failure, Http, HttpRequest, Method, emit, refused, request, send};

/// What the string does and skips (D2, D7, D8).
const ABOUT: &str = "\
This string reaches the whole project and nothing outside it: it reads and writes Operational
tables, reads and adds to Lake tables, and reads materialized views and retired tables.
It skips the rights of API keys and people, and row rules: whoever holds it sees every row. It
also reads the names of tables and columns, table sizes and row counts, the source of every
function and the Lake front's address.
Nothing it does shows in the Logs page, refusals or agent traces, and its requests are not counted
in usage. Stair records only who looked at the string or changed its password, and when. The
API's Idempotency-Key and reply limits do not apply to it.
It has no limit on connections or time: one app can take every connection of the Postgres server,
and a transaction that stays open holds up deploys. If a project must show who read what, keep its
string to yourself.";

/// For a string that asks for a verified certificate (D5).
const CERTIFICATE: &str = "\
Some clients need a certificate file too, which is not part of the string: psql and psycopg
refuse a remote server until sslrootcert is set (sslrootcert=system, with libpq 16 or later), and
every client on Supabase needs Supabase's own root certificate.";

const COST: &str = "The running app loses its database until it has the new string.";

/// One run of `stair db`: the project, and where its requests and output go.
pub(crate) struct Db<'a> {
    pub conn: &'a Env,
    pub http: &'a dyn Http,
    pub out: &'a mut dyn Write,
    pub err: &'a mut dyn Write,
    pub org: &'a str,
    pub as_json: bool,
}

impl Db<'_> {
    pub(crate) fn show(self) -> Result<(), Failure> {
        let Self {
            conn,
            http,
            out,
            err,
            org,
            as_json,
        } = self;
        let request = request(conn, Method::GET, &[org, "database-login"], None, None)?;
        let reply = ready(http, request, org)?;
        let url = url_of(&reply)?;
        emit(out, as_json, &url, || json!({ "url": url }));
        if url.contains("sslmode=verify-full") {
            writeln!(err, "{CERTIFICATE}").ok();
        }
        if let Some(note) = reply["lake"].as_str().and_then(lake_note) {
            writeln!(err, "{note}").ok();
        }
        let rows = |key: &str| reply[key].as_u64().filter(|rows| *rows > 0);
        if let Some(rows) = rows("waiting_rows") {
            writeln!(
                err,
                "Saved Lake rows that wait to reach their table: {rows}."
            )
            .ok();
        }
        if let Some(rows) = rows("refused_rows") {
            writeln!(
                err,
                "Saved Lake rows that were refused and are not in their table: {rows}."
            )
            .ok();
        }
        writeln!(err, "{ABOUT}").ok();
        Ok(())
    }

    /// `db password`: asks `console` first, unless `yes`.
    pub(crate) fn change_password(self, console: &dyn Console, yes: bool) -> Result<(), Failure> {
        let Self {
            conn,
            http,
            out,
            err,
            org,
            as_json,
        } = self;
        let request = request(
            conn,
            Method::POST,
            &[org, "database-login", "password"],
            None,
            None,
        )?;
        writeln!(err, "{COST}").ok();
        if !yes {
            match console.confirm(&format!("Change the database password of {org}?")) {
                Some(true) => {}
                Some(false) => return Err(refused("declined; the password is as it was")),
                None => {
                    return Err(refused(
                        "no terminal to ask: pass --yes to change the password",
                    ));
                }
            }
        }
        let reply = crate::json(&crate::succeeded(send(http, request)?, org)?.body)?;
        match (reply["state"].as_str(), reply["reason"].as_str()) {
            (Some("ready"), _) => {
                let url = url_of(&reply)?;
                emit(out, as_json, &url, || json!({ "url": url }));
            }
            // Changed, though the server cannot show a string now.
            (_, Some(reason @ "no_project_ref")) => {
                writeln!(err, "{}", no_string(reason)).ok();
                if as_json {
                    writeln!(out, "{}", json!({ "ok": true })).ok();
                }
            }
            (_, reason) => return Err(refused(no_string(reason.unwrap_or_default()))),
        }
        writeln!(err, "The password is changed; the old one no longer works.").ok();
        Ok(())
    }
}

/// The reply of a project that has a string; else why it has none.
fn ready(http: &dyn Http, request: HttpRequest, org: &str) -> Result<Value, Failure> {
    let reply = crate::succeeded(send(http, request)?, org)?;
    let body = crate::json(&reply.body)?;
    match body["state"].as_str() {
        Some("ready") => Ok(body),
        _ => Err(refused(no_string(
            body["reason"].as_str().unwrap_or_default(),
        ))),
    }
}

fn url_of(reply: &Value) -> Result<String, Failure> {
    reply["url"]
        .as_str()
        .map(visible)
        .ok_or_else(|| refused("the reply carries no connection string"))
}

fn no_string(reason: &str) -> String {
    let why = match reason.split_once(':') {
        Some(("open_database", name)) => {
            let name = visible(name);
            format!(
                "database `{name}` of the Postgres server takes connections from every login. \
                 Its owner runs `REVOKE CONNECT ON DATABASE \"{name}\" FROM PUBLIC`; then deploy \
                 the project again."
            )
        }
        Some(("vendor_database", name)) => {
            let name = visible(name);
            format!(
                "database `{name}` of the Postgres server is the vendor's own, which takes \
                 connections from every login and which nobody can close, and stair uses it. If \
                 it is the maintenance database, set STAIR_ORG_PG_MAINTENANCE_DB to another one \
                 (on Neon: `neondb`); if the catalog is in a database of that name, move the \
                 catalog to a database of another name; do both when both hold. Then deploy the \
                 project again."
            )
        }
        _ => match reason {
            "no_address" => "this server gives none: its operator has not set \
                             STAIR_DATABASE_LOGIN_ADDRESS."
                .to_owned(),
            "not_enforced" => {
                "this server does not enforce sign-in (STAIR_AUTH_MODE=enforce).".to_owned()
            }
            "no_project_ref" => "this server's public address is Supabase's shared pooler, and \
                                 stair's own address is not db.<ref>.supabase.co, so the user \
                                 name cannot be made."
                .to_owned(),
            "next_deploy" => "it is not made yet: deploy the project. If a change of the password \
                              was cut off, `stair db password` finishes it."
                .to_owned(),
            other => visible(other),
        },
    };
    format!("no database connection string: {why}")
}

/// Why the string has no Lake tables; `None` when it has them.
fn lake_note(lake: &str) -> Option<String> {
    let why = match lake {
        "ready" => return None,
        "no_address" => {
            "the operator has not set where Postgres reaches the Lake front \
             (STAIR_LAKE_FRONT_ADDRESS)."
        }
        "no_extension" => {
            "the project's database has no postgres_fdw link; the warning of a deploy names what \
             an administrator runs once."
        }
        "no_collation" => "the Postgres server cannot make the collation that Lake text needs.",
        _ => return Some(format!("Lake tables are missing: {}", visible(lake))),
    };
    Some(format!("Lake tables are missing: {why}"))
}
