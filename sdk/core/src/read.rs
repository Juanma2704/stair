// SPDX-License-Identifier: Apache-2.0
//! A read as steps: describe when none is cached, the checks, one page request, and the page
//! decode with `has_more` by the described kind (D7, PD2, PD3, PD8). No further page is fetched.

use percent_encoding::utf8_percent_encode;
use serde_json::value::RawValue;
use stair_wire::{ColumnType, Describe, TableKind, header};

use crate::check::check_read;
use crate::encode::{ReadQuery, read_query};
use crate::errors::Failure;
use crate::http::{HttpMethod, HttpReply, HttpRequest, RESERVED, api_request};
use crate::operation::{Outcome, Step};
use crate::session::Session;

/// One page. `rows`: the reply's JSON array as sent (PD3). `columns`: the selection, in order.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadPage {
    pub rows: String,
    pub columns: Vec<(String, ColumnType)>,
    pub has_more: bool,
    pub schema_revision: Option<u64>,
}

pub(crate) struct ReadCall {
    table: String,
    query: ReadQuery,
    /// The describe the query passed and its selection; `None` while describe is in flight.
    checked: Option<Checked>,
}

struct Checked {
    describe: Describe,
    columns: Vec<(String, ColumnType)>,
}

impl ReadCall {
    pub(crate) fn new(table: &str, query: ReadQuery) -> ReadCall {
        ReadCall {
            table: table.to_owned(),
            query,
            checked: None,
        }
    }

    /// The page request when a cached describe passes the checks; else describe. A check that
    /// fails against the cached describe refetches it once (PD8).
    pub(crate) fn begin(&mut self, session: &Session) -> Step {
        let Some(describe) = session.describe(&self.table) else {
            return self.describe_request(session);
        };
        match check_read(session, &describe, &self.query) {
            Ok(columns) => self.page_request(session, Checked { describe, columns }),
            Err(_) => self.describe_request(session),
        }
    }

    /// Any reply that names another schema revision drops the cached describe (PD8).
    pub(crate) fn note_revision(&self, session: &Session, reply: &HttpReply) {
        if let Some(revision) = reply.schema_revision() {
            session.drop_stale_describe(&self.table, revision);
        }
    }

    /// An accepted reply: describe, then checks and the page request; or the page.
    pub(crate) fn accept(&mut self, session: &Session, reply: HttpReply) -> Step {
        match self.checked.take() {
            None => self.described(session, &reply),
            Some(checked) => page(session, &self.query, checked, reply),
        }
    }

    /// A describe reply fills the cache; a check that fails against it is final.
    fn described(&mut self, session: &Session, reply: &HttpReply) -> Step {
        let Ok(describe) = serde_json::from_slice::<Describe>(&reply.body) else {
            return Step::Fail(Failure::unexpected_reply(reply.status));
        };
        session.store_describe(&self.table, describe.clone());
        match check_read(session, &describe, &self.query) {
            Ok(columns) => self.page_request(session, Checked { describe, columns }),
            Err(failure) => Step::Fail(failure),
        }
    }

    fn describe_request(&mut self, session: &Session) -> Step {
        self.checked = None;
        let route = format!("tables/{}/describe", self.table_segment());
        send(api_request(session.config(), HttpMethod::Get, &route))
    }

    fn page_request(&mut self, session: &Session, checked: Checked) -> Step {
        self.checked = Some(checked);
        let mut route = format!("tables/{}", self.table_segment());
        let query = read_query(&self.query);
        if !query.is_empty() {
            route.push('?');
            route.push_str(&query);
        }
        send(api_request(session.config(), HttpMethod::Get, &route))
    }

    fn table_segment(&self) -> String {
        utf8_percent_encode(&self.table, RESERVED).to_string()
    }
}

fn send(request: HttpRequest) -> Step {
    Step::Send {
        request,
        delay_ms: 0,
    }
}

/// A 200 page whose body is not a JSON array fails `unexpected_reply`.
fn page(session: &Session, query: &ReadQuery, checked: Checked, reply: HttpReply) -> Step {
    let status = reply.status;
    let schema_revision = reply.schema_revision();
    let link = reply.header(header::LINK).is_some();
    let Ok(rows) = String::from_utf8(reply.body) else {
        return Step::Fail(Failure::unexpected_reply(status));
    };
    let count = match serde_json::from_str::<Vec<&RawValue>>(&rows) {
        Ok(items) => items.len() as u64,
        Err(_) => return Step::Fail(Failure::unexpected_reply(status)),
    };
    let max_rows = session
        .server()
        .map_or(checked.describe.limits.max_rows, |server| {
            server.limits.max_rows
        });
    Step::Done(Outcome::Read(ReadPage {
        rows,
        columns: checked.columns,
        has_more: has_more(checked.describe.kind, link, count, query.limit, max_rows),
        schema_revision,
    }))
}

/// D7. Operational: the reply carries `Link`. Lake, Batch outputs included: the page holds
/// `min(limit, max_rows)` rows, a bound of 0 never.
fn has_more(kind: TableKind, link: bool, count: u64, limit: Option<u64>, max_rows: u64) -> bool {
    match kind {
        TableKind::Operational => link,
        TableKind::Lake => {
            let bound = limit.map_or(max_rows, |limit| limit.min(max_rows));
            bound > 0 && count == bound
        }
    }
}
