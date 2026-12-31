// SPDX-License-Identifier: Apache-2.0
//! `stair schedules` and `stair runs …` (P12.46 SA10): the run routes. The server admits an
//! org admin or a `writer` on the org, and checks every filter value.

use crate::args::{Command, Output, Print, call, org_flag, output};
use crate::{Failure, Method, usage};

const USAGE: &str = "usage: stair schedules | runs list [--kind function|pipeline] [--status s] \
     [--function f] [--pipeline p] [--view v] [--schedule s] [--since t] [--until t] [--limit n] \
     [--offset n] | runs get <id> [--output text|json] | runs cancel <id> [--org o]";
/// Each is a flag here and a query key of `GET …/runs`.
const FILTERS: [&str; 10] = [
    "kind", "status", "function", "pipeline", "view", "schedule", "since", "until", "limit",
    "offset",
];

/// The words after `schedules`: none, or `--org o`.
pub(crate) fn schedules(rest: &[&str]) -> Result<Command, Failure> {
    let (words, org) = org_flag(rest);
    if !words.is_empty() {
        return Err(usage(USAGE));
    }
    Ok(call(org, Method::GET, &["schedules"], None, Print::Body))
}

/// The words after `runs`.
pub(crate) fn parse(rest: &[&str]) -> Result<Command, Failure> {
    let (words, org) = org_flag(rest);
    match words.as_slice() {
        ["list", flags @ ..] => list(org, flags),
        ["get", rest @ ..] => {
            let (id, format) = match rest {
                [id] => (id, Output::Text),
                [id, "--output", value] | ["--output", value, id] => (id, output(value)?),
                _ => return Err(usage(USAGE)),
            };
            let print = match format {
                Output::Text => Print::Run,
                Output::Json => Print::Body,
            };
            Ok(call(org, Method::GET, &["runs", run_id(id)?], None, print))
        }
        ["cancel", id] => Ok(call(
            org,
            Method::POST,
            &["runs", run_id(id)?, "cancel"],
            None,
            Print::Ok,
        )),
        _ => Err(usage(USAGE)),
    }
}

fn list(org: Option<String>, flags: &[&str]) -> Result<Command, Failure> {
    let mut filters = Vec::new();
    for pair in flags.chunks(2) {
        let [flag, value] = pair else {
            return Err(usage(USAGE));
        };
        let key = FILTERS
            .into_iter()
            .find(|key| flag.strip_prefix("--") == Some(*key))
            .ok_or_else(|| usage(USAGE))?;
        filters.push((key, (*value).to_owned()));
    }
    let mut command = call(org, Method::GET, &["runs"], None, Print::Body);
    if let Command::Call { query, .. } = &mut command {
        *query = filters;
    }
    Ok(command)
}

/// A run id is a UUID. Checked here, so that `.` or `..` can never change the path.
fn run_id(id: &str) -> Result<&str, Failure> {
    let plain = !id.is_empty() && id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-');
    if plain {
        Ok(id)
    } else {
        Err(usage(format!("`{id}` is not a run id")))
    }
}
