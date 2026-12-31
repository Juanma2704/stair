// SPDX-License-Identifier: Apache-2.0
//! Recorded-reply harness (program § Test seams → Core). A fixture file is a list of cases; each
//! case lists exchanges, the expected request and its reply or fault, then the end it expects.
//! The harness drives one `Operation`, checks each `Send` (method, path, the headers that matter,
//! body, `delay_ms`), and fails on a `Send` past the last exchange. Nothing sleeps. A case may
//! load server facts first, start a read, a write, a function call, a statement or a file call,
//! expect a page, a write's row ranges or an outcome, and run further calls on its session.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde::Deserialize;
use serde_json::Value;
use stair_sdk_core::{
    Body, Config, ErrorClass, Failure, Fault, Filter, HttpMethod, HttpReply, HttpRequest,
    KeySource, Nulls, Operation, Operator, OrderBy, Outcome, ParamType, ParamValue, ReadQuery,
    Session, StatementArg, StatementColumn, StatementSource, Step, Upload,
};
use stair_wire::{Feature, header};

const BASE: &str = "https://stair.test";
const ORG: &str = "acme";
const TOKEN: &str = "tok-secret";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    name: String,
    /// Server facts a `whoami` stores before the call; absent: none.
    #[serde(default)]
    server: Option<Value>,
    /// The read to start, for a file whose start function reads.
    #[serde(default)]
    read: Option<ReadInput>,
    /// The write to start, for a file whose start function writes.
    #[serde(default)]
    write: Option<WriteInput>,
    /// The function to call, for a file whose start function calls one.
    #[serde(default)]
    function: Option<FunctionInput>,
    /// The statement to run, with no parameters, for a file whose start function runs one.
    #[serde(default)]
    statement: Option<StatementInput>,
    /// The file call to make, for a file whose start function makes one.
    #[serde(default)]
    file: Option<FileInput>,
    /// The org-config call to make, for a file whose start function makes one.
    #[serde(default)]
    config: Option<ConfigInput>,
    exchanges: Vec<Exchange>,
    end: End,
    /// What `Done(Read)` must hold.
    #[serde(default)]
    page: Option<ExpectedPage>,
    /// What `Done(Function)` or `Done(Statement)` must hold.
    #[serde(default)]
    outcome: Option<ExpectedOutcome>,
    /// Calls run after this one, in order, on the same session.
    #[serde(default)]
    then: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadInput {
    table: String,
    select: Option<String>,
    /// `[column, operator, value]`.
    #[serde(default)]
    filters: Vec<(String, String, Value)>,
    #[serde(default)]
    order: Vec<OrderInput>,
    limit: Option<u64>,
    offset: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteInput {
    table: String,
    /// `insert`, `upsert`, `update` or `delete`.
    op: String,
    /// The rows (insert, upsert) or the set (update), serialized compactly.
    body: Option<Value>,
    /// The rows or the set as raw text, for input that is not JSON.
    body_text: Option<String>,
    on_conflict: Option<Vec<String>>,
    /// `[column, operator, value]`.
    #[serde(default)]
    filters: Vec<(String, String, Value)>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FunctionInput {
    name: String,
    /// The arguments, serialized compactly.
    args: Option<Value>,
    /// The arguments as raw text, for input that is not one JSON object.
    args_text: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatementInput {
    sql: String,
    row_limit: Option<u64>,
}

/// `op` is `upload` (path, size, content type, sha256), `download` or `delete` (path) or `list`
/// (prefix, cursor, limit).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileInput {
    op: String,
    path: Option<String>,
    size: Option<u64>,
    content_type: Option<String>,
    sha256: Option<String>,
    prefix: Option<String>,
    cursor: Option<String>,
    limit: Option<u64>,
}

/// `op` is `read`, `plan`, `apply`, `state` or `create_org`. `document` is sent as its compact
/// text; `name` is the org create's name.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigInput {
    op: String,
    document: Option<Value>,
    if_match: Option<String>,
    name: Option<String>,
}

/// `{"function": text or null}`, `{"statement": page}`, `{"uploaded": text}`, `{"files": text}`,
/// `"downloaded"` or `"file_deleted"`.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum ExpectedOutcome {
    Function(Option<String>),
    Statement(ExpectedStatement),
    Uploaded(String),
    Files(String),
    Downloaded,
    FileDeleted,
    Config(ExpectedConfig),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedConfig {
    body: Value,
    etag: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedStatement {
    rows: String,
    columns: Vec<StatementColumn>,
    truncated: bool,
    sources: Vec<StatementSource>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OrderInput {
    column: String,
    #[serde(default)]
    descending: bool,
    /// `"first"` or `"last"`.
    nulls: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedPage {
    has_more: bool,
    /// `[name, type]`.
    columns: Vec<(String, String)>,
    schema_revision: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Exchange {
    request: ExpectedRequest,
    reply: Option<RecordedReply>,
    fault: Option<RecordedFault>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedRequest {
    method: String,
    /// A path under the base, or a whole URL (a signed URL).
    path: String,
    /// `null` means the header must be absent.
    #[serde(default)]
    headers: BTreeMap<String, Option<String>>,
    /// The request carries exactly `headers`, no other.
    #[serde(default)]
    exact_headers: bool,
    /// Absent: `Body::Empty`, or `Body::Payload` when `payload` is set.
    body: Option<Value>,
    #[serde(default)]
    payload: bool,
    #[serde(default)]
    keep_reply_body: bool,
    delay_ms: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedReply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Option<Value>,
    /// The body as raw text, for bodies that are not JSON.
    body_text: Option<String>,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum RecordedFault {
    NotSent,
    Unknown,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum End {
    Done,
    Fail(Box<ExpectedFail>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedFail {
    class: String,
    code: String,
    status: Option<u16>,
    #[serde(default)]
    outcome_unknown: bool,
    schema_revision: Option<u64>,
    /// The error's `details`; absent: not checked.
    #[serde(default)]
    details: Option<String>,
    /// The row ranges of a `PartialWrite`; absent: no `partial` and no `cause`.
    partial: Option<ExpectedPartial>,
}

/// Half-open ranges as `[start, end]`; a failed range adds its failure's code. Lake rows as
/// `[index, status, retry class or null]`; absent: none.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedPartial {
    committed: Vec<(usize, usize)>,
    failed: Vec<(usize, usize, String)>,
    unknown: Vec<(usize, usize)>,
    not_sent: Vec<(usize, usize)>,
    #[serde(default)]
    lake_rows: Vec<(usize, String, Option<String>)>,
    cause: ExpectedCause,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedCause {
    class: String,
    code: String,
    outcome_unknown: bool,
}

/// One driven case: its session, last step, and the body of the last reply fed. Calls under
/// `then` are checked against their own `end` and `page` only.
struct Replayed {
    name: String,
    session: Session,
    step: Step,
    last_reply_body: Vec<u8>,
}

/// Yields `key-1`, `key-2`, and so on.
#[derive(Default)]
struct CountingKeys(AtomicUsize);

impl KeySource for CountingKeys {
    fn next(&self) -> String {
        format!("key-{}", self.0.fetch_add(1, Ordering::SeqCst) + 1)
    }
}

fn config() -> Config {
    Config {
        url: format!("{BASE}/"),
        org: ORG.to_owned(),
        token: TOKEN.to_owned(),
    }
}

fn session() -> Session {
    Session::with_keys(config(), Arc::new(CountingKeys::default())).expect("a valid config")
}

impl RecordedReply {
    fn to_reply(&self) -> HttpReply {
        let body = match (&self.body_text, &self.body) {
            (Some(text), _) => text.clone().into_bytes(),
            (None, Some(value)) => serde_json::to_vec(value).expect("json"),
            (None, None) => Vec::new(),
        };
        HttpReply {
            status: self.status,
            headers: self.headers.clone(),
            body,
        }
    }
}

impl ExpectedRequest {
    fn check(&self, at: &str, request: &HttpRequest, delay_ms: u32) {
        assert_eq!(request.method.as_str(), self.method, "{at}: method");
        let url = if self.path.starts_with('/') {
            format!("{BASE}{}", self.path)
        } else {
            self.path.clone()
        };
        assert_eq!(request.url, url, "{at}: url");
        assert_eq!(delay_ms, self.delay_ms, "{at}: delay_ms");
        assert_eq!(
            request.keep_reply_body, self.keep_reply_body,
            "{at}: keep_reply_body"
        );
        // PD8: the core never sends the schema revision; the server's checks stay authoritative.
        assert!(
            request
                .headers
                .iter()
                .all(|(key, _)| !key.eq_ignore_ascii_case(header::SCHEMA_REVISION)),
            "{at}: {} sent",
            header::SCHEMA_REVISION
        );
        for (name, expected) in &self.headers {
            let found = request
                .headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str());
            assert_eq!(found, expected.as_deref(), "{at}: header {name}");
        }
        if self.exact_headers {
            let mut sent = request.headers.clone();
            sent.sort();
            let expected: Vec<(String, String)> = self
                .headers
                .iter()
                .filter_map(|(name, value)| Some((name.clone(), value.clone()?)))
                .collect();
            assert_eq!(sent, expected, "{at}: exactly these headers");
        }
        match (&self.body, &request.body) {
            (None, Body::Empty) if !self.payload => {}
            (None, Body::Payload) if self.payload => {}
            (Some(expected), Body::Json(bytes)) => {
                let sent: Value = serde_json::from_slice(bytes).expect("a JSON body");
                assert_eq!(&sent, expected, "{at}: body");
            }
            (expected, sent) => panic!("{at}: body {expected:?}, sent {sent:?}"),
        }
    }
}

impl ReadInput {
    fn query(&self) -> ReadQuery {
        ReadQuery {
            select: self.select.clone(),
            filters: filters(&self.filters),
            order: self
                .order
                .iter()
                .map(|order| OrderBy {
                    column: order.column.clone(),
                    descending: order.descending,
                    nulls: order.nulls.as_deref().map(|nulls| match nulls {
                        "first" => Nulls::First,
                        "last" => Nulls::Last,
                        other => panic!("nulls {other}"),
                    }),
                })
                .collect(),
            limit: self.limit,
            offset: self.offset,
        }
    }
}

fn filters(input: &[(String, String, Value)]) -> Vec<Filter> {
    input
        .iter()
        .map(|(column, op, value)| Filter {
            column: column.clone(),
            op: Operator::parse(op),
            value: value.clone(),
        })
        .collect()
}

impl ExpectedPage {
    fn check(&self, name: &str, step: &Step) {
        let Step::Done(Outcome::Read(page)) = step else {
            panic!("{name}: expected Done(Read), got {step:?}");
        };
        assert_eq!(page.has_more, self.has_more, "{name}: has_more");
        let columns: Vec<(String, String)> = page
            .columns
            .iter()
            .map(|(column, ty)| (column.clone(), ty.as_str().to_owned()))
            .collect();
        assert_eq!(columns, self.columns, "{name}: columns");
        assert_eq!(
            page.schema_revision, self.schema_revision,
            "{name}: schema_revision"
        );
    }
}

impl ExpectedOutcome {
    fn check(&self, name: &str, step: &Step) {
        match (self, step) {
            (ExpectedOutcome::Function(expected), Step::Done(Outcome::Function(result))) => {
                assert_eq!(result, expected, "{name}: function result");
            }
            (ExpectedOutcome::Statement(expected), Step::Done(Outcome::Statement(page))) => {
                assert_eq!(page.rows, expected.rows, "{name}: rows");
                assert_eq!(page.columns, expected.columns, "{name}: columns");
                assert_eq!(page.truncated, expected.truncated, "{name}: truncated");
                assert_eq!(page.sources, expected.sources, "{name}: sources");
            }
            (ExpectedOutcome::Uploaded(expected), Step::Done(Outcome::Uploaded(text)))
            | (ExpectedOutcome::Files(expected), Step::Done(Outcome::Files(text))) => {
                assert_eq!(text, expected, "{name}: reply text");
            }
            (ExpectedOutcome::Downloaded, Step::Done(Outcome::Downloaded))
            | (ExpectedOutcome::FileDeleted, Step::Done(Outcome::FileDeleted)) => {}
            (ExpectedOutcome::Config(expected), Step::Done(Outcome::Config { body, etag })) => {
                let body: Value = serde_json::from_str(body).expect("a JSON reply");
                assert_eq!(body, expected.body, "{name}: config body");
                assert_eq!(etag, &expected.etag, "{name}: etag");
            }
            _ => panic!("{name}: outcome does not match {step:?}"),
        }
    }
}

impl ExpectedFail {
    fn check(&self, name: &str, step: &Step) {
        let Step::Fail(failure) = step else {
            panic!("{name}: expected Fail, got {step:?}");
        };
        assert_eq!(format!("{:?}", failure.class), self.class, "{name}: class");
        assert_eq!(failure.code, self.code, "{name}: code");
        assert_eq!(failure.status, self.status, "{name}: status");
        assert_eq!(
            failure.outcome_unknown, self.outcome_unknown,
            "{name}: outcome_unknown"
        );
        assert_eq!(
            failure.schema_revision, self.schema_revision,
            "{name}: schema_revision"
        );
        if let Some(details) = &self.details {
            assert_eq!(failure.details.as_ref(), Some(details), "{name}: details");
        }
        let Some(expected) = &self.partial else {
            assert_eq!(failure.partial, None, "{name}: partial");
            assert_eq!(failure.cause, None, "{name}: cause");
            return;
        };
        let partial = failure.partial.as_ref().expect("a partial");
        let pairs = |ranges: &[Range<usize>]| -> Vec<(usize, usize)> {
            ranges
                .iter()
                .map(|range| (range.start, range.end))
                .collect()
        };
        assert_eq!(
            pairs(&partial.committed),
            expected.committed,
            "{name}: committed"
        );
        let failed: Vec<(usize, usize, String)> = partial
            .failed
            .iter()
            .map(|(range, failure)| (range.start, range.end, failure.code.clone()))
            .collect();
        assert_eq!(failed, expected.failed, "{name}: failed");
        assert_eq!(pairs(&partial.unknown), expected.unknown, "{name}: unknown");
        assert_eq!(
            pairs(&partial.not_sent),
            expected.not_sent,
            "{name}: not_sent"
        );
        let lake_rows: Vec<(usize, String, Option<String>)> = partial
            .lake_rows
            .iter()
            .map(|row| {
                let class = row.retryable.map(|class| class.as_str().to_owned());
                (row.index, row.status.clone(), class)
            })
            .collect();
        assert_eq!(lake_rows, expected.lake_rows, "{name}: lake_rows");
        let cause = failure.cause.as_ref().expect("a cause");
        assert_eq!(
            format!("{:?}", cause.class),
            expected.cause.class,
            "{name}: cause class"
        );
        assert_eq!(cause.code, expected.cause.code, "{name}: cause code");
        assert_eq!(
            cause.outcome_unknown, expected.cause.outcome_unknown,
            "{name}: cause outcome_unknown"
        );
        assert_eq!(cause.partial, None, "{name}: cause is bare");
    }
}

/// Starts the operation a case runs.
type Start = fn(&Session, &Case) -> Operation;

/// Drives every case in `tests/replies/<file>` through the operation `start` returns.
fn replay(file: &str, start: Start) -> Vec<Replayed> {
    cases(file)
        .into_iter()
        .map(|case| drive(file, case, start))
        .collect()
}

fn cases(file: &str) -> Vec<Case> {
    let path = format!("{}/tests/replies/{file}", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).expect("fixture file");
    let cases: Vec<Case> = serde_json::from_str(&text).expect("fixture shape");
    assert!(!cases.is_empty(), "{file}: no cases");
    cases
}

fn drive(file: &str, case: Case, start: Start) -> Replayed {
    let name = format!("{file} {}", case.name);
    let session = session();
    if let Some(server) = &case.server {
        load_facts(&session, server);
    }
    let (step, last_reply_body) = run(&name, &session, &case, start);
    for (index, next) in case.then.iter().enumerate() {
        run(&format!("{name} then {index}"), &session, next, start);
    }
    Replayed {
        name,
        session,
        step,
        last_reply_body,
    }
}

/// Runs one call: its exchanges, the terminal rule, its `end` and its `page`.
fn run(name: &str, session: &Session, case: &Case, start: Start) -> (Step, Vec<u8>) {
    let mut operation = start(session, case);
    let mut step = operation.begin();
    let mut last_reply_body = Vec::new();
    for (index, exchange) in case.exchanges.iter().enumerate() {
        let at = format!("{name} exchange {index}");
        let Step::Send { request, delay_ms } = &step else {
            panic!("{at}: expected a Send, got {step:?}");
        };
        exchange.request.check(&at, request, *delay_ms);
        step = match (&exchange.reply, exchange.fault) {
            (Some(recorded), None) => {
                let reply = recorded.to_reply();
                last_reply_body = reply.body.clone();
                operation.reply(reply)
            }
            (None, Some(RecordedFault::NotSent)) => operation.fault(Fault::NotSent),
            (None, Some(RecordedFault::Unknown)) => operation.fault(Fault::Unknown),
            _ => panic!("{at}: give exactly one of reply and fault"),
        };
    }
    assert!(
        !matches!(step, Step::Send { .. }),
        "{name}: a Send after the last exchange: {step:?}"
    );
    assert_terminal(name, &mut operation, &step);
    match &case.end {
        End::Done => assert!(matches!(step, Step::Done(_)), "{name}: {step:?}"),
        End::Fail(expected) => expected.check(name, &step),
    }
    if let Some(page) = &case.page {
        page.check(name, &step);
    }
    if let Some(outcome) = &case.outcome {
        outcome.check(name, &step);
    }
    (step, last_reply_body)
}

/// A `whoami` whose 200 body carries `server`, so the session holds those facts.
fn load_facts(session: &Session, server: &Value) {
    let body = serde_json::json!({
        "principal": "user:svc",
        "superadmin": false,
        "role": "admin",
        "server": server,
    });
    let mut operation = session.whoami();
    assert!(matches!(operation.begin(), Step::Send { .. }));
    let step = operation.reply(HttpReply {
        status: 200,
        headers: Vec::new(),
        body: serde_json::to_vec(&body).expect("json"),
    });
    assert!(matches!(step, Step::Done(_)), "facts: {step:?}");
    assert!(session.server().is_some(), "facts stored");
}

/// After `Done` or `Fail`, every call returns that step again.
fn assert_terminal(name: &str, operation: &mut Operation, step: &Step) {
    let any_reply = HttpReply {
        status: 200,
        headers: Vec::new(),
        body: b"{}".to_vec(),
    };
    assert_eq!(&operation.begin(), step, "{name}: begin after the end");
    assert_eq!(
        &operation.reply(any_reply),
        step,
        "{name}: reply after the end"
    );
    assert_eq!(
        &operation.fault(Fault::Unknown),
        step,
        "{name}: fault after the end"
    );
}

fn whoami(session: &Session, _case: &Case) -> Operation {
    session.whoami()
}

fn read(session: &Session, case: &Case) -> Operation {
    let input = case.read.as_ref().expect("a read case names its read");
    session.read(&input.table, input.query())
}

fn write(session: &Session, case: &Case) -> Operation {
    let input = case.write.as_ref().expect("a write case names its write");
    let body = match (&input.body_text, &input.body) {
        (Some(text), _) => text.clone().into_bytes(),
        (None, Some(value)) => serde_json::to_vec(value).expect("json"),
        (None, None) => Vec::new(),
    };
    let table = &input.table;
    match input.op.as_str() {
        "insert" => session.insert(table, &body),
        "upsert" => session.upsert(table, &body, input.on_conflict.clone()),
        "update" => session.update(table, filters(&input.filters), &body),
        "delete" => session.delete(table, filters(&input.filters)),
        other => panic!("op {other}"),
    }
}

fn function(session: &Session, case: &Case) -> Operation {
    let input = case
        .function
        .as_ref()
        .expect("a function case names its function");
    let args = match (&input.args_text, &input.args) {
        (Some(text), _) => text.clone().into_bytes(),
        (None, Some(value)) => serde_json::to_vec(value).expect("json"),
        (None, None) => Vec::new(),
    };
    session.call_function(&input.name, &args)
}

fn statement(session: &Session, case: &Case) -> Operation {
    let input = case
        .statement
        .as_ref()
        .expect("a statement case names its statement");
    session.statement(&input.sql, Vec::new(), input.row_limit)
}

fn file(session: &Session, case: &Case) -> Operation {
    let input = case.file.as_ref().expect("a file case names its file call");
    let path = || input.path.clone().expect("a path");
    match input.op.as_str() {
        "upload" => session.upload(Upload {
            path: path(),
            size: input.size.expect("a size"),
            content_type: input.content_type.clone().expect("a content type"),
            sha256: input.sha256.clone().expect("a sha256"),
        }),
        "download" => session.download(&path()),
        "list" => session.list_files(
            input.prefix.as_deref().unwrap_or_default(),
            input.cursor.as_deref(),
            input.limit,
        ),
        "delete" => session.delete_file(&path()),
        other => panic!("op {other}"),
    }
}

fn first_request(session: &Session) -> (HttpRequest, u32) {
    match session.whoami().begin() {
        Step::Send { request, delay_ms } => (request, delay_ms),
        other => panic!("expected a Send, got {other:?}"),
    }
}

/// V14: a body with `server` stores it; `Outcome::Whoami` carries the reply text as sent.
#[test]
fn whoami_stores_server_facts() {
    for (replayed, feature) in replay("whoami_server.json", whoami)
        .into_iter()
        .zip([Feature::Files, Feature::Lake])
    {
        let name = &replayed.name;
        let Step::Done(Outcome::Whoami { body, server }) = &replayed.step else {
            panic!("{name}: {:?}", replayed.step);
        };
        assert_eq!(body.as_bytes(), replayed.last_reply_body, "{name}: body");
        let facts = server.as_ref().expect("server facts");
        assert_eq!(facts.version, "0.1.0", "{name}");
        assert_eq!(facts.features, [feature], "{name}");
        assert_eq!(facts.limits.max_in_list, 100, "{name}");
        assert_eq!(replayed.session.server().as_ref(), Some(facts), "{name}");
    }
}

/// V14 fallback (D11): a body from a server older than AM-4 leaves `server` as `None`.
#[test]
fn whoami_without_server_leaves_none() {
    for replayed in replay("whoami_no_server.json", whoami) {
        let name = &replayed.name;
        let Step::Done(Outcome::Whoami { server, .. }) = &replayed.step else {
            panic!("{name}: {:?}", replayed.step);
        };
        assert_eq!(server, &None, "{name}");
        assert_eq!(replayed.session.server(), None, "{name}");
    }
}

/// A 200 that does not read as a `whoami` body fails `unexpected_reply` and stores nothing.
#[test]
fn whoami_unreadable_200_fails_unexpected_reply() {
    for replayed in replay("whoami_unreadable.json", whoami) {
        assert_eq!(replayed.session.server(), None, "{}", replayed.name);
    }
}

/// V14: the first step is `Send(GET {base}/v1/orgs/{org}/whoami)` with no delay; the org is one
/// percent-encoded path segment.
#[test]
fn whoami_first_step_is_get_whoami() {
    let (request, delay_ms) = first_request(&session());
    assert_eq!(request.method, HttpMethod::Get);
    assert_eq!(request.url, "https://stair.test/v1/orgs/acme/whoami");
    assert_eq!(request.body, Body::Empty);
    assert!(!request.keep_reply_body);
    assert_eq!(delay_ms, 0);

    let spaced = Session::new(Config {
        org: "acme corp".to_owned(),
        ..config()
    })
    .expect("a valid config");
    let (request, _) = first_request(&spaced);
    assert_eq!(request.url, "https://stair.test/v1/orgs/acme%20corp/whoami");
}

/// V11: a request to the configured base carries `Authorization: Bearer <token>`; the masked
/// view and `Debug` show `Bearer ***` and never the token.
#[test]
fn auth_bearer_goes_to_the_base_and_is_masked() {
    let (request, _) = first_request(&session());
    assert!(request.url.starts_with(&format!("{BASE}/")));
    assert_eq!(
        request.headers,
        [("Authorization".to_owned(), format!("Bearer {TOKEN}"))]
    );
    assert_eq!(
        request.masked_headers(),
        [("Authorization".to_owned(), "Bearer ***".to_owned())]
    );
    let shown = format!("{request:?}");
    assert!(shown.contains("Bearer ***"), "{shown}");
    assert!(!shown.contains(TOKEN), "{shown}");
}

/// V11, PD5: a 301, 302 and 307 each fail `Other` `unexpected_reply` with the status, and no
/// second `Send` follows, even when the body is a retryable error body.
#[test]
fn auth_redirects_fail_unexpected_reply() {
    assert_eq!(replay("auth_redirect.json", whoami).len(), 4);
}

/// PD5: a status the step does not accept, with a body that is not an error body, fails
/// `unexpected_reply`.
#[test]
fn auth_unaccepted_status_without_error_body_fails() {
    assert_eq!(replay("auth_unaccepted.json", whoami).len(), 3);
}

/// `Session::new` checks the URL scheme, the org segment and the token, and never echoes the
/// token.
#[test]
fn auth_new_refuses_bad_config() {
    let cases = [
        ("ftp://stair.test", ORG, TOKEN),
        ("stair.test", ORG, TOKEN),
        ("https://", ORG, TOKEN),
        ("https:///", ORG, TOKEN),
        (BASE, "", TOKEN),
        (BASE, "acme/other", TOKEN),
        (BASE, ORG, ""),
    ];
    for (url, org, token) in cases {
        let refused = Session::new(Config {
            url: url.to_owned(),
            org: org.to_owned(),
            token: token.to_owned(),
        });
        let Err(failure) = refused else {
            panic!("{url} {org:?} {token:?}: accepted");
        };
        assert_eq!(failure.class, ErrorClass::InvalidRequest, "{url} {org:?}");
        assert_eq!(failure.code, "invalid_request", "{url} {org:?}");
        assert_eq!(failure.status, None, "{url} {org:?}");
        assert!(!format!("{failure:?}").contains(TOKEN), "{url} {org:?}");
    }
    for url in ["http://stair.test", "HTTPS://stair.test/base/"] {
        let config = Config {
            url: url.to_owned(),
            ..config()
        };
        assert!(Session::new(config).is_ok(), "{url}");
    }
}

/// V13: three attempts per request; delays 0, 200, 400 with no `retry_after_ms`, else the
/// server's value; `with_care` resends a call that changes nothing.
#[test]
fn retry_budget_is_three_attempts() {
    assert_eq!(replay("retry_budget.json", whoami).len(), 3);
}

/// V13: two 503s then a 200 ends `Done`; `fault(NotSent)` and `fault(Unknown)` both resend.
#[test]
fn retry_recovers_within_the_budget() {
    for replayed in replay("retry_recover.json", whoami) {
        assert!(
            replayed.session.server().is_some(),
            "{}: facts stored",
            replayed.name
        );
    }
}

/// V13: `no` and `not_as_sent` end after one `Send`.
#[test]
fn retry_refused_classes_send_once() {
    assert_eq!(replay("retry_refused.json", whoami).len(), 3);
}

/// V13, D1: faults resend within the budget, then fail `Transport`; a lost reply sets
/// `outcome_unknown`.
#[test]
fn retry_faults_end_transport_after_the_budget() {
    for replayed in replay("retry_faults.json", whoami) {
        let Step::Fail(Failure { retryable, .. }) = &replayed.step else {
            panic!("{}", replayed.name);
        };
        assert_eq!(retryable, &None, "{}", replayed.name);
    }
}

/// V12, PD6: every code in the not-found, permission and conflict lists picks its class before
/// the status; `stale_schema` 409 is `Conflict` and carries the schema revision.
#[test]
fn class_of_code_lists_before_status() {
    assert_eq!(replay("class_of_codes.json", whoami).len(), 18);
}

/// V12: retry class `yes` or `with_care` is `Retryable`, an unknown code included; a 503 whose
/// class is `no` is `Other`.
#[test]
fn class_of_retry_class_before_status() {
    assert_eq!(replay("class_of_retry.json", whoami).len(), 3);
}

/// V12: any other code goes by status: 404, 401 and 403, 409, then 400, 405, 406, 413, 415 and
/// 501; the rest is `Other`.
#[test]
fn class_of_status_fallback() {
    assert_eq!(replay("class_of_status.json", whoami).len(), 15);
}

/// Caller contract: `reply` before `begin`, or `begin` twice, ends the operation `InvalidRequest`
/// with no `Send`; the end then repeats.
#[test]
fn whoami_out_of_order_calls_fail_invalid_request() {
    let session = session();
    let mut early = session.whoami();
    let step = early.fault(Fault::NotSent);
    let Step::Fail(failure) = &step else {
        panic!("{step:?}");
    };
    assert_eq!(failure.class, ErrorClass::InvalidRequest);
    assert_eq!(early.begin(), step);

    let mut twice = session.whoami();
    assert!(matches!(twice.begin(), Step::Send { .. }));
    let Step::Fail(failure) = twice.begin() else {
        panic!("begin twice sent again");
    };
    assert_eq!(failure.code, "invalid_request");
}

/// V15, D7: Operational `has_more` is `Link`; a Lake page, Batch outputs included, is full at
/// `min(limit, max_rows)` rows, `max_rows` from the server's facts, else from describe.
#[test]
fn read_has_more_by_described_kind() {
    assert_eq!(replay("read_has_more.json", read).len(), 12);
}

/// V16, PD8, PD2: describe goes first and is cached; a check that fails against the cached
/// describe refetches it once, then fails with no data `Send`; a reply naming another revision,
/// error replies included, drops the entry; no request carries `Stair-Schema-Revision`.
#[test]
fn read_describe_cached_and_refreshed_by_revision() {
    assert_eq!(replay("read_describe.json", read).len(), 4);
}

/// V17, D11: an in-list of `max_in_list` values sends, one more fails `invalid_filter` before
/// the data `Send`; the facts' `max_in_list` wins over describe's.
#[test]
fn read_check_in_list_against_max_in_list() {
    assert_eq!(replay("read_check_in_list.json", read).len(), 4);
}

/// V17, PD19: an operator the column does not list, an unknown column, a value that does not
/// fit its operator, or a capability describe does not offer fails before the data `Send`.
#[test]
fn read_check_refuses_before_sending() {
    for replayed in replay("read_check_refused.json", read) {
        let Step::Fail(failure) = &replayed.step else {
            panic!("{}", replayed.name);
        };
        assert!(!failure.message.is_empty(), "{}", replayed.name);
        assert_eq!(failure.retryable, None, "{}", replayed.name);
    }
}

/// V17, D11: a Lake read when the facts omit `lake` fails `feature_missing`, naming the feature
/// and the server version; with no facts, or with `lake`, it sends.
#[test]
fn read_check_lake_feature() {
    let replayed = replay("read_check_lake.json", read);
    assert_eq!(replayed.len(), 4);
    let Step::Fail(failure) = &replayed[0].step else {
        panic!("{}", replayed[0].name);
    };
    assert!(failure.message.contains("lake"), "{}", failure.message);
    assert!(failure.message.contains("0.1.0"), "{}", failure.message);
}

/// V18, PD3: `ReadPage.rows` is the reply body byte for byte; a 200 whose body is not a JSON
/// array fails `unexpected_reply`.
#[test]
fn read_rows_text_is_the_reply_body() {
    let replayed = replay("read_rows_text.json", read);
    assert_eq!(replayed.len(), 3);
    for replayed in &replayed[..2] {
        let Step::Done(Outcome::Read(page)) = &replayed.step else {
            panic!("{}: {:?}", replayed.name, replayed.step);
        };
        assert_eq!(
            page.rows.as_bytes(),
            replayed.last_reply_body,
            "{}",
            replayed.name
        );
    }
}

/// The query string the server parses: select as written, quoted in-list strings, `is`,
/// percent-encoded values (`+` and `&` included), quoted column names, order with
/// `.nullsfirst`/`.nullslast`, limit and offset; the selection's columns by alias.
#[test]
fn read_encode_query_string() {
    assert_eq!(replay("read_encode.json", read).len(), 4);
}

/// The describe reply the write fixtures open with: `orders`, Operational, keys allowed.
fn describe_reply() -> HttpReply {
    let case = cases("write_key.json").remove(0);
    case.exchanges[0]
        .reply
        .as_ref()
        .expect("a describe reply")
        .to_reply()
}

/// The `Send` that answering the describe of a fresh write produces.
fn first_write_request(operation: &mut Operation) -> HttpRequest {
    assert!(
        matches!(operation.begin(), Step::Send { .. }),
        "describe first"
    );
    match operation.reply(describe_reply()) {
        Step::Send { request, .. } => request,
        other => panic!("expected a Send, got {other:?}"),
    }
}

fn header_value<'a>(request: &'a HttpRequest, name: &str) -> Option<&'a str> {
    request
        .headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

/// V19, D1, PD11: a retry and a lost reply resend the chunk's key; each chunk gets a new key;
/// update and delete carry one; with no key (describe refuses keys), `with_care` and a lost reply
/// end the request, `yes` and `fault(NotSent)` resend it.
#[test]
fn write_key_reused_on_retry_new_per_chunk() {
    assert_eq!(replay("write_key.json", write).len(), 8);
}

/// V19, PD11: the default `KeySource` writes a v4 UUID within the server's 128-byte key cap and
/// alphabet, a new one per chunk.
#[test]
fn write_key_default_source_is_a_v4_uuid() {
    let session = Session::new(config()).expect("a valid config");
    let mut operation = session.insert("orders", br#"[{"id":1}]"#);
    let request = first_write_request(&mut operation);
    let key = header_value(&request, header::IDEMPOTENCY_KEY).expect("a key");
    assert!(key.len() <= 128, "{key}");
    assert!(
        key.chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | ':' | '-')),
        "{key}"
    );
    let uuid = uuid::Uuid::parse_str(key).expect("a UUID");
    assert_eq!(uuid.get_version_num(), 4, "{key}");

    let mut second = session.insert("orders", br#"[{"id":2}]"#);
    let Step::Send { request: again, .. } = second.begin() else {
        panic!("the cached describe sends the chunk at once");
    };
    assert_ne!(header_value(&again, header::IDEMPOTENCY_KEY), Some(key));
}

/// V19, D1: a 413 halves a chunk into two new requests with new keys, down to one row; a one-row
/// 413 fails `InvalidRequest`; a 413 after a lost reply or a 504 ends the chunk `unknown` without
/// halving, but a later chunk halves again; a 413 that is not an error body is
/// `unexpected_reply`; a row over the facts' byte cap fails before any `Send`.
#[test]
fn write_too_large_halves_with_new_keys() {
    assert_eq!(replay("write_too_large.json", write).len(), 8);
}

/// D11: with no facts, the default 1 MiB cap plans the chunks, and a row over it is sent alone
/// rather than refused. Rows go out as the caller wrote them (PD3).
#[test]
fn write_too_large_default_cap_sends_a_big_row_alone() {
    let big = format!(r#"{{"id": 2, "name": "{}"}}"#, "x".repeat(1024 * 1024));
    let rows = format!(r#"[ {{"id": 1}} , {big}, {{"id": 3}} ]"#);
    let mut operation = session().insert("orders", rows.as_bytes());
    let mut request = first_write_request(&mut operation);
    for expected in [
        r#"[{"id": 1}]"#.to_owned(),
        format!("[{big}]"),
        r#"[{"id": 3}]"#.to_owned(),
    ] {
        assert_eq!(request.body, Body::Json(expected.into_bytes()));
        let step = operation.reply(HttpReply {
            status: 201,
            headers: Vec::new(),
            body: Vec::new(),
        });
        request = match step {
            Step::Send { request, .. } => request,
            Step::Done(Outcome::Written { .. }) => break,
            other => panic!("{other:?}"),
        };
    }
    assert!(matches!(
        operation.begin(),
        Step::Done(Outcome::Written { .. })
    ));
}

/// V20, D3: one case per row of program § Write end states for Operational writes, and the bare
/// failure for a single chunk, an update included.
#[test]
fn write_end_states_by_row() {
    assert_eq!(replay("write_end.json", write).len(), 11);
}

/// V21, PD7: each chunk's `Send` comes only from the previous chunk's reply, in input order, a
/// halved chunk included; the write stops at the first chunk that fails and `not_sent` is the
/// tail.
#[test]
fn write_serial_chunks_in_input_order() {
    assert_eq!(replay("write_serial.json", write).len(), 3);
}

/// The chunk plan: `max_body_rows` and `max_body_bytes` from the facts, else describe's rows; a
/// cached describe is not fetched again, unless a write reply named another revision (PD8); a
/// failed describe ends the write with its bare failure.
#[test]
fn write_plan_by_rows_and_bytes() {
    assert_eq!(replay("write_plan.json", write).len(), 6);
}

/// Caller contract and accepted statuses: rows not one JSON array or a set not one object fail
/// `InvalidRequest` before any `Send`; no rows is done at once; upsert sends `Prefer` and
/// `on_conflict` and takes 201 or 200; an insert or delete answered 200 is `unexpected_reply`,
/// and the insert's rows are `unknown` (program pass 4).
#[test]
fn write_input_checks_and_accepted_statuses() {
    assert_eq!(replay("write_input.json", write).len(), 8);
}

/// V22, D1: no Lake request carries `Idempotency-Key`; a 200 sends again only the rows whose
/// retry class is `yes`, mapped to input indices, as a new request on the chunk's budget of three
/// (error replies count too); a row still `yes` after the budget is `failed`; each chunk has its
/// own budget; Lake upsert sends `Prefer` and no key.
#[test]
fn lake_resend_yes_rows_on_the_chunk_budget() {
    assert_eq!(replay("lake_resend.json", write).len(), 8);
}

/// V22, D1, D3: a `with_care` row and a lost reply never resend; a one-chunk lost reply ends bare
/// `Transport` with `outcome_unknown`, a 504 keeps the server's error; after an appended chunk the
/// same loss ends `PartialWrite` with that cause; a lost resend leaves its rows `unknown`.
#[test]
fn lake_with_care_and_lost_reply_never_resend() {
    assert_eq!(replay("lake_no_resend.json", write).len(), 5);
}

/// V20 Lake rows, D3: `appended` is committed, `outcome_unknown` unknown, any other status failed
/// with a `Failure` from its status, class and hint; the cause of a Lake 200 is its first row not
/// appended; `lake_rows` keeps every row that got a status; chunk-level answers sort as for
/// Operational writes, a resend's answer only for its rows; a 413 halves a fresh chunk but not a
/// resend; only a 200 with one outcome per row is accepted, and any other 2xx leaves its rows
/// `unknown` (program pass 4).
#[test]
fn lake_end_states_by_row() {
    let replayed = replay("lake_end.json", write);
    assert_eq!(replayed.len(), 12);
    let Step::Fail(failure) = &replayed[0].step else {
        panic!("{}", replayed[0].name);
    };
    let partial = failure.partial.as_ref().expect("a partial");
    let (_, row) = &partial.failed[0];
    assert_eq!(row.class, ErrorClass::Other);
    assert_eq!(row.retryable, Some(stair_sdk_core::RetryClass::No));
    assert_eq!(
        row.hint.as_deref(),
        Some(
            "A value does not fit its column type. describe lists the types; details names the row."
        )
    );
    assert_eq!(row.status, None);
    assert!(!row.outcome_unknown);
    assert_eq!(failure.cause.as_deref(), Some(row));
}

/// Program pass 4, write end states: a chunk whose last answer is a 2xx that fails
/// `unexpected_reply` (an unaccepted 2xx, or a Lake 200 that is not one outcome per row) ends its
/// rows `unknown`, after a committed chunk or a Lake resend too; a 3xx stays `failed`.
#[test]
fn write_unreadable_2xx_ends_unknown() {
    assert_eq!(replay("write_unreadable.json", write).len(), 4);
}

/// D11: a Lake insert or upsert fails `feature_missing` before any write `Send` when the facts
/// omit `lake`, a cached describe at `begin`; with `lake`, or with no facts, it sends; an
/// Operational insert needs no `lake`.
#[test]
fn lake_feature_checked_on_insert_and_upsert() {
    assert_eq!(replay("lake_feature.json", write).len(), 5);
}

/// P19.10 D5, CL-2, CL-3: one `POST` and nothing else; it carries a key that a retry, a
/// `with_care` reply and a lost reply resend; a second call has another key; the budget is three
/// attempts.
#[test]
fn function_call_is_one_keyed_post() {
    assert_eq!(replay("function_key.json", function).len(), 5);
}

/// V23, accepted statuses: 204 is `Function(None)`; a 200 is the rows or the scalar as sent;
/// other statuses and non-JSON bodies are `unexpected_reply`; arguments that are not one JSON
/// object fail before any `Send`; the name is one percent-encoded path segment; a `404` with
/// `PGRST202` is not found (P19.10 D5).
#[test]
fn function_result_by_status() {
    assert_eq!(replay("function_result.json", function).len(), 7);
}

/// V25, D7: `row_limit == max_rows` sends, `max_rows + 1` fails `invalid_filter` before sending,
/// with no facts any value sends, an absent one is not sent; `truncated`, the columns, the
/// sources and the rows as sent reach `StatementPage`.
#[test]
fn statement_row_limit_against_max_rows() {
    assert_eq!(replay("statement_row_limit.json", statement).len(), 4);
}

/// D1: a statement changes nothing, so `yes`, `with_care` and a lost reply resend within the
/// budget; a 200 that is not a statement reply is `unexpected_reply`.
#[test]
fn statement_resends_and_reads_the_reply() {
    assert_eq!(replay("statement_reply.json", statement).len(), 3);
}

/// The parameters a statement sends, or its terminal step when it sends none.
fn sent_parameters(params: Vec<StatementArg>) -> Result<Value, Box<Step>> {
    let mut operation = session().statement("SELECT 1", params, None);
    match operation.begin() {
        Step::Send { request, .. } => {
            let Body::Json(bytes) = &request.body else {
                panic!("a JSON body: {request:?}");
            };
            let body: Value = serde_json::from_slice(bytes).expect("a JSON body");
            Ok(body["parameters"].clone())
        }
        ended => Err(Box::new(ended)),
    }
}

fn arg(name: &str, value: ParamValue) -> StatementArg {
    StatementArg {
        name: name.to_owned(),
        value,
    }
}

fn date(year: i32, month: u32, day: u32) -> ParamValue {
    ParamValue::Date { year, month, day }
}

fn timestamp(year: i32, hour: u32, second: u32, micros: u32) -> ParamValue {
    ParamValue::Timestamp {
        year,
        month: 12,
        day: 16,
        hour,
        minute: 5,
        second,
        micros,
    }
}

/// V24: each `ParamValue` writes the text and type the server parses: STRING as given, BOOLEAN
/// `true`/`false`, INT decimal, DOUBLE shortest round-trip, DATE `YYYY-MM-DD` (years 1 and 9999,
/// a leap day), TIMESTAMP `YYYY-MM-DDTHH:MM:SS.ffffff`, `Typed` as written.
#[test]
fn statement_param_text_per_variant() {
    let cases = [
        (ParamValue::Text("it's 1".to_owned()), "it's 1", "STRING"),
        (ParamValue::Bool(true), "true", "BOOLEAN"),
        (ParamValue::Bool(false), "false", "BOOLEAN"),
        (ParamValue::Int(-42), "-42", "INT"),
        (ParamValue::Int(i64::MIN), "-9223372036854775808", "INT"),
        (ParamValue::Double(0.1), "0.1", "DOUBLE"),
        (ParamValue::Double(1.0), "1.0", "DOUBLE"),
        (ParamValue::Double(-0.0), "-0.0", "DOUBLE"),
        (ParamValue::Double(1e300), "1e300", "DOUBLE"),
        (
            ParamValue::Double(f64::MIN_POSITIVE),
            "2.2250738585072014e-308",
            "DOUBLE",
        ),
        (date(1, 1, 1), "0001-01-01", "DATE"),
        (date(9999, 12, 31), "9999-12-31", "DATE"),
        (date(2024, 2, 29), "2024-02-29", "DATE"),
        (
            timestamp(2026, 9, 7, 42),
            "2026-12-16T09:05:07.000042",
            "TIMESTAMP",
        ),
        (
            timestamp(1, 0, 0, 0),
            "0001-12-16T00:05:00.000000",
            "TIMESTAMP",
        ),
        (
            timestamp(9999, 23, 59, 999_999),
            "9999-12-16T23:05:59.999999",
            "TIMESTAMP",
        ),
        (
            ParamValue::Typed {
                value: "2026-12-16 09:05:07".to_owned(),
                ty: ParamType::Timestamp,
            },
            "2026-12-16 09:05:07",
            "TIMESTAMP",
        ),
    ];
    for (value, text, ty) in cases {
        if let ParamValue::Double(number) = &value {
            assert_eq!(text.parse::<f64>().ok(), Some(*number), "{text} reads back");
        }
        let sent = sent_parameters(vec![arg("p", value.clone())])
            .unwrap_or_else(|step| panic!("{value:?}: {step:?}"));
        assert_eq!(
            sent,
            serde_json::json!([{"name": "p", "value": text, "type": ty}]),
            "{value:?}"
        );
    }
    let none = sent_parameters(Vec::new()).expect("sends");
    assert_eq!(none, Value::Null, "no parameters: the key is left out");
}

/// V24: a NaN or infinite `Double`, a year outside 1 to 9999, and any other date or time field
/// out of range fail `InvalidRequest` `invalid_filter` with no `Send`, naming the parameter.
#[test]
fn statement_param_refusals_before_sending() {
    let refused = [
        ParamValue::Double(f64::NAN),
        ParamValue::Double(f64::INFINITY),
        ParamValue::Double(f64::NEG_INFINITY),
        date(0, 1, 1),
        date(10000, 1, 1),
        date(-1, 1, 1),
        date(2026, 0, 1),
        date(2026, 13, 1),
        date(2026, 1, 0),
        date(2026, 4, 31),
        date(2023, 2, 29),
        date(1900, 2, 29),
        timestamp(0, 0, 0, 0),
        timestamp(10000, 0, 0, 0),
        timestamp(2026, 24, 0, 0),
        timestamp(2026, 0, 60, 0),
        timestamp(2026, 0, 0, 1_000_000),
    ];
    for value in refused {
        let ok = arg("fine", ParamValue::Int(1));
        let step = sent_parameters(vec![ok, arg("bad", value.clone())])
            .expect_err(&format!("{value:?} was sent"));
        let Step::Fail(failure) = *step else {
            panic!("{value:?}: {step:?}");
        };
        assert_eq!(failure.class, ErrorClass::InvalidRequest, "{value:?}");
        assert_eq!(failure.code, "invalid_filter", "{value:?}");
        assert_eq!(failure.status, None, "{value:?}");
        assert!(failure.message.contains("bad"), "{}", failure.message);
    }
}

/// V26, PD4, PD5: the issue (201), the caller's bytes to the signed URL with exactly its signed
/// headers, then register (`Done(Uploaded)` with the reply text). A store reply other than 200
/// ends `Retryable` (408, 429, 500, 502 to 504) or `Other` and never sends register; a lost reply
/// to an unkeyed step is not resent.
#[test]
fn files_upload_signs_then_registers() {
    assert_eq!(replay("files_upload.json", file).len(), 19);
}

/// V26, PD5: the signed step carries `Body::Payload`, no `Authorization` and no other header
/// than the signed ones, even in `Debug`.
#[test]
fn files_upload_signed_step_carries_no_token() {
    let mut operation = session().upload(Upload {
        path: "a.txt".to_owned(),
        size: 3,
        content_type: "text/plain".to_owned(),
        sha256: "ab".repeat(32),
    });
    assert!(matches!(operation.begin(), Step::Send { .. }));
    let issued = serde_json::json!({
        "upload_id": "u-1",
        "url": {
            "method": "PUT",
            "url": "https://store.test/b/u-1?sig=1",
            "headers": {"if-none-match": "*", "content-length": "3"},
            "expires_at": "2026-12-16T10:15:00Z",
        },
    });
    let step = operation.reply(HttpReply {
        status: 201,
        headers: Vec::new(),
        body: serde_json::to_vec(&issued).expect("json"),
    });
    let Step::Send { request, .. } = step else {
        panic!("expected the signed Send, got {step:?}");
    };
    assert_eq!(request.method, HttpMethod::Put);
    assert_eq!(request.url, "https://store.test/b/u-1?sig=1");
    assert_eq!(request.body, Body::Payload);
    assert!(!request.keep_reply_body);
    assert_eq!(
        request.headers,
        [
            ("content-length".to_owned(), "3".to_owned()),
            ("if-none-match".to_owned(), "*".to_owned()),
        ]
    );
    assert!(!format!("{request:?}").contains(TOKEN));
}

/// V26, PD4: the issue, then the signed GET with `keep_reply_body` and exactly its signed
/// headers (`Done(Downloaded)`); a lost reply to either is resent; a store failure ends by status.
#[test]
fn files_download_keeps_the_reply_body() {
    assert_eq!(replay("files_download.json", file).len(), 8);
}

/// List and delete are one request each; `Done(Files)` holds the reply text; delete is unkeyed.
#[test]
fn files_list_and_delete_one_request_each() {
    assert_eq!(replay("files_list_delete.json", file).len(), 8);
}

/// V26, D11: facts that omit `files` fail every file call `feature_missing` before any `Send`;
/// facts that list it, or no facts, send.
#[test]
fn files_feature_missing_without_files() {
    for replayed in replay("files_feature.json", file) {
        let Step::Fail(failure) = &replayed.step else {
            continue;
        };
        assert!(failure.message.contains("files"), "{}", failure.message);
        assert!(failure.message.contains("0.1.0"), "{}", failure.message);
    }
}

fn config_call(session: &Session, case: &Case) -> Operation {
    let input = case.config.as_ref().expect("a config case names its call");
    let document = input
        .document
        .as_ref()
        .map(|value| serde_json::to_vec(value).expect("json"))
        .unwrap_or_default();
    let if_match = input.if_match.as_deref().unwrap_or_default();
    match input.op.as_str() {
        "read" => session.config_read(),
        "plan" => session.config_plan(&document, if_match),
        "apply" => session.config_apply(&document, if_match),
        "state" => session.config_state(),
        "create_org" => session.create_org(input.name.as_deref().expect("a name"), None),
        other => panic!("config op {other}"),
    }
}

// V28
#[test]
fn config_plan_rows_and_resend_on_yes() {
    replay("config_plan.json", config_call);
}

// V28
#[test]
fn config_apply_etag_errors_and_resends() {
    replay("config_apply.json", config_call);
}

// V28
#[test]
fn config_read_state_and_create_org() {
    replay("config_read.json", config_call);
}
