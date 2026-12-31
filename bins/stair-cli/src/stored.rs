// SPDX-License-Identifier: Apache-2.0
//! The verbs of the stored config and its working file: link, pull, list, diff, apply, retire.

use std::io::Write;

use serde_json::Value;

use crate::work::Workdir;
use crate::{
    Console, Env, Failure, Http, HttpReply, Method, Precondition, emit, json, refused, render,
    request, rows, send, server_refusal, succeeded, usage,
};

pub(crate) fn revision(reply: &HttpReply) -> Result<String, Failure> {
    reply
        .etag
        .as_deref()
        .map(|etag| etag.trim_matches('"').to_owned())
        .filter(|revision| !revision.is_empty())
        .ok_or_else(|| refused("the reply carries no ETag"))
}

/// `link`: selects the folder's project. It pulls the config unless a working file exists; a
/// project with no config yet is still selected.
pub(crate) fn link(
    conn: &Env,
    work: &Workdir,
    http: &dyn Http,
    out: &mut dyn Write,
    tag: &str,
    as_json: bool,
) -> Result<(), Failure> {
    let no_env = |_: &str| None::<String>;
    let tag = work.org(Some(tag), &no_env)?;
    let (note, pulled) = if work.file_exists(&tag) {
        (format!("linked {tag}; kept the working file"), None)
    } else {
        let request = request(conn, Method::GET, &[&tag, "config"], None, None)?;
        let reply = send(http, request)?;
        match reply.status {
            200 => {
                let revision = revision(&reply)?;
                work.write_file(&tag, &reply.body)?;
                work.write_revision(&tag, &revision)?;
                let note = format!(
                    "linked {tag}; the project exists: pulled its stored config at {revision}. Edit it (config add --replace), then `stair config apply`, not --new"
                );
                (note, Some(revision))
            }
            404 => (
                format!(
                    "linked {tag}; no stored config: add entries, then config diff --new and config apply --new"
                ),
                None,
            ),
            _ => return Err(server_refusal(reply.status, &reply.body, &tag)),
        }
    };
    work.set_org(&tag)?;
    emit(
        out,
        as_json,
        &note,
        || serde_json::json!({ "project": tag, "pulled": pulled }),
    );
    Ok(())
}

/// Fetches the stored config into the working file. An edited file is kept unless forced.
pub(crate) fn pull(
    conn: &Env,
    work: &Workdir,
    http: &dyn Http,
    out: &mut dyn Write,
    org: &str,
    force: bool,
    as_json: bool,
) -> Result<(), Failure> {
    if !force && work.is_edited(org)? {
        return Err(refused(format!(
            "{org}: the working file has local edits. Run `stair config apply {org}` to send them, or `stair config pull {org} --force` to discard them."
        )));
    }
    let request = request(conn, Method::GET, &[org, "config"], None, None)?;
    let reply = succeeded(send(http, request)?, org)?;
    let revision = revision(&reply)?;
    work.write_file(org, &reply.body)?;
    work.write_revision(org, &revision)?;
    emit(
        out,
        as_json,
        &format!("pulled {org} at {revision}"),
        || serde_json::json!({ "project": org, "revision": revision }),
    );
    Ok(())
}

/// `config list`: the live state of the project's objects.
pub(crate) fn list(
    conn: &Env,
    http: &dyn Http,
    out: &mut dyn Write,
    org: &str,
    kind: Option<&str>,
    as_json: bool,
) -> Result<(), Failure> {
    let request = request(conn, Method::GET, &[org, "state"], None, None)?;
    let reply = succeeded(send(http, request)?, org)?;
    if as_json {
        writeln!(out, "{}", reply.body.trim_end()).ok();
    } else {
        let body = json(&reply.body)?;
        write!(out, "{}", render::state(rows(&body, "rows"), kind)).ok();
    }
    Ok(())
}

/// The working file and the precondition it is planned or applied under.
pub(crate) fn precondition(work: &Workdir, org: &str, new: bool) -> Result<Precondition, Failure> {
    if new {
        if work.revision(org).is_some() {
            return Err(refused(format!(
                "{org} already has a stored config: use `stair config apply {org}` (or `config diff`), not --new"
            )));
        }
        return Ok(Precondition::IfNoneMatch);
    }
    work.revision(org)
        .map(Precondition::IfMatch)
        .ok_or_else(|| {
            refused(format!(
                "no revision for {org}: pull it first, or use --new for a first apply"
            ))
        })
}

/// `POST …/plan`: the server's answer for the working file, nothing written. Returns the reply
/// body and its `changes` array.
pub(crate) fn plan_reply(
    conn: &Env,
    http: &dyn Http,
    document: &str,
    org: &str,
    precondition: Precondition,
) -> Result<(String, Vec<Value>), Failure> {
    let mut request = request(
        conn,
        Method::POST,
        &[org, "plan"],
        Some(precondition),
        Some(document.to_owned()),
    )?;
    // The plan route takes no provenance: it writes nothing.
    request.by.clear();
    let reply = succeeded(send(http, request)?, org)?;
    let changes = rows(&json(&reply.body)?, "changes").to_vec();
    Ok((reply.body, changes))
}

pub(crate) fn working_document(work: &Workdir, org: &str) -> Result<String, Failure> {
    work.read(org)?
        .ok_or_else(|| refused(format!("no working file for {org}: run `stair link {org}`")))
}

/// `config diff`: each change, the count, and a refused row as a failure (exit 1).
pub(crate) fn diff(
    conn: &Env,
    work: &Workdir,
    http: &dyn Http,
    out: &mut dyn Write,
    org: &str,
    new: bool,
    as_json: bool,
) -> Result<(), Failure> {
    let document = working_document(work, org)?;
    let (body, changes) = plan_reply(conn, http, &document, org, precondition(work, org, new)?)?;
    let (lines, summary) = render::plan(&changes);
    if as_json {
        writeln!(out, "{}", body.trim_end()).ok();
    } else {
        write!(out, "{lines}").ok();
    }
    if summary.refused > 0 {
        return Err(refused(format!(
            "{} row(s) refused; fix the working file and diff again",
            summary.refused
        )));
    }
    Ok(())
}

/// The flags of `apply`: a first apply, and skipping the question.
#[derive(Clone, Copy)]
pub(crate) struct ApplyFlags {
    pub(crate) new: bool,
    pub(crate) yes: bool,
    pub(crate) json: bool,
}

/// `apply`: the plan, then the PUT, only when no row is refused and the person (or `--yes`)
/// agrees. The sidecar is rewritten only when the server accepts.
pub(crate) fn apply(
    conn: &Env,
    work: &Workdir,
    http: &dyn Http,
    out: &mut dyn Write,
    console: &dyn Console,
    org: &str,
    flags: ApplyFlags,
) -> Result<(), Failure> {
    let document = working_document(work, org)?;
    let precondition = precondition(work, org, flags.new)?;
    let (_, changes) = plan_reply(conn, http, &document, org, precondition.clone())?;
    let (lines, summary) = render::plan(&changes);
    // With `--json` the server's reply is the answer, so the plan goes to nobody.
    if !flags.json {
        write!(out, "{lines}").ok();
    }
    if summary.refused > 0 {
        return Err(refused(format!(
            "apply stopped: {} row(s) refused; nothing was sent",
            summary.refused
        )));
    }
    if !flags.yes {
        match console.confirm(&format!("Apply these changes to {org}?")) {
            Some(true) => {}
            Some(false) => return Err(refused("apply declined; nothing was sent")),
            None => {
                return Err(usage(
                    "config apply needs --yes without a terminal; nothing was sent",
                ));
            }
        }
    }
    let request = request(
        conn,
        Method::PUT,
        &[org, "config"],
        Some(precondition),
        Some(document),
    )?;
    let reply = succeeded(send(http, request)?, org)?;
    work.write_revision(org, &revision(&reply)?)?;
    writeln!(out, "{}", reply.body.trim_end()).ok();
    if !flags.json {
        write!(out, "{}", render::apply_warnings(&reply.body)).ok();
    }
    Ok(())
}

pub(crate) fn table(
    conn: &Env,
    http: &dyn Http,
    out: &mut dyn Write,
    org: &str,
    label: &str,
    table_id: &str,
    action: &str,
) -> Result<(), Failure> {
    let body = table_body(table_id)?;
    let request = request(
        conn,
        Method::POST,
        &[org, "tables", label, action],
        None,
        Some(body),
    )?;
    let reply = send(http, request)?;
    writeln!(out, "{}", succeeded(reply, org)?.body.trim_end()).ok();
    Ok(())
}

pub(crate) fn table_body(table_id: &str) -> Result<String, Failure> {
    let bytes = table_id.as_bytes();
    let uuid = bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        });
    if uuid {
        Ok(format!("{{\"table_id\":\"{table_id}\"}}"))
    } else {
        Err(usage("table_id is not a UUID"))
    }
}
