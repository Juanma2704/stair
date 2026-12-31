// SPDX-License-Identifier: Apache-2.0
//! `stair-sdk-wasm`: the SDK core for TypeScript, one to one (P19.1 § Bindings). Every rule lives
//! in the core; this crate only converts arguments in and steps out. It reads no JavaScript
//! global: `runtime.ts` instantiates the module.

use std::ops::Range;

use stair_sdk_core as sdk;
use wasm_bindgen::JsCast;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    /// One `[name, value]` header pair.
    #[wasm_bindgen(typescript_type = "[string, string]")]
    pub type HeaderPair;

    #[wasm_bindgen(method, structural, indexing_getter, catch)]
    fn get(this: &HeaderPair, index: u32) -> Result<JsValue, JsValue>;
}

/// A read or write filter: `column=op.value`. `value_json` is JSON text.
#[wasm_bindgen]
pub struct Filter(sdk::Filter);

#[wasm_bindgen]
impl Filter {
    #[wasm_bindgen(constructor)]
    pub fn new(column: String, op: &str, value_json: &str) -> Result<Filter, JsError> {
        let value = serde_json::from_str(value_json)
            .map_err(|err| JsError::new(&format!("valueJson is not JSON: {err}")))?;
        Ok(Filter(sdk::Filter {
            column,
            op: sdk::Operator::parse(op),
            value,
        }))
    }
}

/// One `order` item.
#[wasm_bindgen]
pub struct Order(sdk::OrderBy);

#[wasm_bindgen]
impl Order {
    #[wasm_bindgen(constructor)]
    pub fn new(column: String, descending: bool, nulls: Option<String>) -> Result<Order, JsError> {
        let nulls = match nulls.as_deref() {
            None => None,
            Some("first") => Some(sdk::Nulls::First),
            Some("last") => Some(sdk::Nulls::Last),
            Some(other) => {
                return Err(JsError::new(&format!(
                    "nulls must be \"first\", \"last\" or undefined, not {other:?}"
                )));
            }
        };
        Ok(Order(sdk::OrderBy {
            column,
            descending,
            nulls,
        }))
    }
}

/// One named statement parameter; one constructor per core `ParamValue` variant.
#[wasm_bindgen]
pub struct Param(sdk::StatementArg);

impl Param {
    fn of(name: String, value: sdk::ParamValue) -> Param {
        Param(sdk::StatementArg { name, value })
    }
}

#[wasm_bindgen]
impl Param {
    pub fn text(name: String, value: String) -> Param {
        Param::of(name, sdk::ParamValue::Text(value))
    }

    pub fn boolean(name: String, value: bool) -> Param {
        Param::of(name, sdk::ParamValue::Bool(value))
    }

    pub fn integer(name: String, value: i64) -> Param {
        Param::of(name, sdk::ParamValue::Int(value))
    }

    pub fn double(name: String, value: f64) -> Param {
        Param::of(name, sdk::ParamValue::Double(value))
    }

    pub fn date(name: String, year: i32, month: u32, day: u32) -> Param {
        Param::of(name, sdk::ParamValue::Date { year, month, day })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the program fixes one argument per timestamp field"
    )]
    pub fn timestamp(
        name: String,
        year: i32,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
        second: u32,
        micros: u32,
    ) -> Param {
        let value = sdk::ParamValue::Timestamp {
            year,
            month,
            day,
            hour,
            minute,
            second,
            micros,
        };
        Param::of(name, value)
    }

    /// `param_type`: a `ParamType` name, such as `INT`.
    pub fn typed(name: String, value: String, param_type: &str) -> Result<Param, JsError> {
        let ty = sdk::ParamType::parse(param_type)
            .ok_or_else(|| JsError::new(&format!("unknown parameter type {param_type:?}")))?;
        Ok(Param::of(name, sdk::ParamValue::Typed { value, ty }))
    }
}

/// One client's session. `new Session(...)` throws the core's `Failure`. Arrays of `Filter`,
/// `Order` and `Param` are moved into the call, as wasm-bindgen passes them by value.
#[wasm_bindgen]
pub struct Session(sdk::Session);

#[wasm_bindgen]
impl Session {
    #[wasm_bindgen(constructor)]
    pub fn new(url: String, org: String, token: String) -> Result<Session, JsValue> {
        sdk::Session::new(sdk::Config { url, org, token })
            .map(Session)
            .map_err(|failure| Failure(failure).into())
    }

    /// `ServerFacts` as JSON text.
    pub fn server(&self) -> Result<Option<String>, JsError> {
        Ok(self
            .0
            .server()
            .map(|facts| serde_json::to_string(&facts))
            .transpose()?)
    }

    pub fn whoami(&self) -> Operation {
        Operation(self.0.whoami())
    }

    pub fn read(
        &self,
        table: &str,
        select: Option<String>,
        filters: Vec<Filter>,
        order: Vec<Order>,
        limit: Option<u64>,
        offset: Option<u64>,
    ) -> Operation {
        let query = sdk::ReadQuery {
            select,
            filters: core_filters(filters),
            order: order.into_iter().map(|item| item.0).collect(),
            limit,
            offset,
        };
        Operation(self.0.read(table, query))
    }

    pub fn insert(&self, table: &str, rows: &[u8]) -> Operation {
        Operation(self.0.insert(table, rows))
    }

    pub fn tables(&self) -> Operation {
        Operation(self.0.tables())
    }

    #[wasm_bindgen(js_name = describeTable)]
    pub fn describe_table(&self, table: &str) -> Operation {
        Operation(self.0.describe_table(table))
    }

    pub fn upsert(&self, table: &str, rows: &[u8], on_conflict: Option<Vec<String>>) -> Operation {
        Operation(self.0.upsert(table, rows, on_conflict))
    }

    pub fn update(&self, table: &str, filters: Vec<Filter>, set: &[u8]) -> Operation {
        Operation(self.0.update(table, core_filters(filters), set))
    }

    pub fn delete(&self, table: &str, filters: Vec<Filter>) -> Operation {
        Operation(self.0.delete(table, core_filters(filters)))
    }

    #[wasm_bindgen(js_name = callFunction)]
    pub fn call_function(&self, name: &str, args: &[u8]) -> Operation {
        Operation(self.0.call_function(name, args))
    }

    pub fn statement(&self, sql: &str, params: Vec<Param>, row_limit: Option<u64>) -> Operation {
        let params = params.into_iter().map(|param| param.0).collect();
        Operation(self.0.statement(sql, params, row_limit))
    }

    pub fn upload(
        &self,
        path: String,
        size: u64,
        content_type: String,
        sha256: String,
    ) -> Operation {
        Operation(self.0.upload(sdk::Upload {
            path,
            size,
            content_type,
            sha256,
        }))
    }

    pub fn download(&self, path: &str) -> Operation {
        Operation(self.0.download(path))
    }

    #[wasm_bindgen(js_name = listFiles)]
    pub fn list_files(
        &self,
        prefix: &str,
        cursor: Option<String>,
        limit: Option<u64>,
    ) -> Operation {
        Operation(self.0.list_files(prefix, cursor.as_deref(), limit))
    }

    /// `GET /v1/orgs/{org}/config` (P19.3 AM-1).
    #[wasm_bindgen(js_name = configRead)]
    pub fn config_read(&self) -> Operation {
        Operation(self.0.config_read())
    }

    /// `POST /v1/orgs/{org}/plan`, based on the revision `if_match`.
    #[wasm_bindgen(js_name = configPlan)]
    pub fn config_plan(&self, document: &[u8], if_match: &str) -> Operation {
        Operation(self.0.config_plan(document, if_match))
    }

    /// `PUT /v1/orgs/{org}/config`, based on the revision `if_match`.
    #[wasm_bindgen(js_name = configApply)]
    pub fn config_apply(&self, document: &[u8], if_match: &str) -> Operation {
        Operation(self.0.config_apply(document, if_match))
    }

    /// `GET /v1/orgs/{org}/state`.
    #[wasm_bindgen(js_name = configState)]
    pub fn config_state(&self) -> Operation {
        Operation(self.0.config_state())
    }

    /// `POST /v1/orgs` with `{"name": name}`, and `organization` when one is given.
    #[wasm_bindgen(js_name = createOrg)]
    pub fn create_org(&self, name: &str, organization: Option<String>) -> Operation {
        Operation(self.0.create_org(name, organization.as_deref()))
    }

    #[wasm_bindgen(js_name = deleteFile)]
    pub fn delete_file(&self, path: &str) -> Operation {
        Operation(self.0.delete_file(path))
    }
}

/// One call's steps: `begin`, then `reply` or `fault` after each send step.
#[wasm_bindgen]
pub struct Operation(sdk::Operation);

#[wasm_bindgen]
impl Operation {
    pub fn begin(&mut self) -> Step {
        Step(self.0.begin())
    }

    /// `headers`: the reply's `[name, value]` pairs.
    pub fn reply(
        &mut self,
        status: u16,
        headers: Vec<HeaderPair>,
        body: &[u8],
    ) -> Result<Step, JsError> {
        let headers = headers
            .iter()
            .map(header_pair)
            .collect::<Option<_>>()
            .ok_or_else(|| JsError::new("each header must be a [name, value] pair of strings"))?;
        let reply = sdk::HttpReply {
            status,
            headers,
            body: body.to_vec(),
        };
        Ok(Step(self.0.reply(reply)))
    }

    /// `sent`: whether any byte of the request may have left the host.
    pub fn fault(&mut self, sent: bool) -> Step {
        let fault = if sent {
            sdk::Fault::Unknown
        } else {
            sdk::Fault::NotSent
        };
        Step(self.0.fault(fault))
    }
}

/// The core `Step`. `kind` is `send`, `done` or `fail`; getters another kind carries are
/// `undefined`. On `send`, `body` is the JSON body, or `undefined` when there is none or when
/// `payload` asks for the caller's upload bytes; `keepBody`: keep the reply bytes and pass an
/// empty body.
#[wasm_bindgen]
pub struct Step(sdk::Step);

impl Step {
    fn request(&self) -> Option<&sdk::HttpRequest> {
        match &self.0 {
            sdk::Step::Send { request, .. } => Some(request),
            sdk::Step::Done(_) | sdk::Step::Fail(_) => None,
        }
    }
}

#[wasm_bindgen]
impl Step {
    #[wasm_bindgen(getter)]
    pub fn kind(&self) -> String {
        let name = match self.0 {
            sdk::Step::Send { .. } => "send",
            sdk::Step::Done(_) => "done",
            sdk::Step::Fail(_) => "fail",
        };
        name.to_owned()
    }

    #[wasm_bindgen(getter)]
    pub fn method(&self) -> Option<String> {
        self.request()
            .map(|request| request.method.as_str().to_owned())
    }

    #[wasm_bindgen(getter)]
    pub fn url(&self) -> Option<String> {
        self.request().map(|request| request.url.clone())
    }

    #[wasm_bindgen(getter)]
    pub fn headers(&self) -> Option<Vec<HeaderPair>> {
        self.request().map(|request| header_pairs(&request.headers))
    }

    #[wasm_bindgen(getter = maskedHeaders)]
    pub fn masked_headers(&self) -> Option<Vec<HeaderPair>> {
        self.request()
            .map(|request| header_pairs(&request.masked_headers()))
    }

    #[wasm_bindgen(getter)]
    pub fn body(&self) -> Option<Vec<u8>> {
        match &self.request()?.body {
            sdk::Body::Json(bytes) => Some(bytes.clone()),
            sdk::Body::Empty | sdk::Body::Payload => None,
        }
    }

    #[wasm_bindgen(getter)]
    pub fn payload(&self) -> Option<bool> {
        self.request()
            .map(|request| matches!(request.body, sdk::Body::Payload))
    }

    #[wasm_bindgen(getter = keepBody)]
    pub fn keep_body(&self) -> Option<bool> {
        self.request().map(|request| request.keep_reply_body)
    }

    #[wasm_bindgen(getter = delayMs)]
    pub fn delay_ms(&self) -> Option<u32> {
        match self.0 {
            sdk::Step::Send { delay_ms, .. } => Some(delay_ms),
            sdk::Step::Done(_) | sdk::Step::Fail(_) => None,
        }
    }

    #[wasm_bindgen(getter)]
    pub fn done(&self) -> Option<Done> {
        match &self.0 {
            sdk::Step::Done(outcome) => Some(Done(outcome.clone())),
            sdk::Step::Send { .. } | sdk::Step::Fail(_) => None,
        }
    }

    #[wasm_bindgen(getter)]
    pub fn failure(&self) -> Option<Failure> {
        match &self.0 {
            sdk::Step::Fail(failure) => Some(Failure(failure.clone())),
            sdk::Step::Send { .. } | sdk::Step::Done(_) => None,
        }
    }
}

/// The core `Outcome`: `kind` names the variant; getters it does not carry are `undefined`.
/// `body`, `server`, `rows`, `columns` and `sources` are JSON text.
#[wasm_bindgen]
pub struct Done(sdk::Outcome);

#[wasm_bindgen]
impl Done {
    #[wasm_bindgen(getter)]
    pub fn kind(&self) -> String {
        let name = match self.0 {
            sdk::Outcome::Whoami { .. } => "whoami",
            sdk::Outcome::Read(_) => "read",
            sdk::Outcome::Schema(_) => "schema",
            sdk::Outcome::Written { .. } => "written",
            sdk::Outcome::Function(_) => "function",
            sdk::Outcome::Statement(_) => "statement",
            sdk::Outcome::Uploaded(_) => "uploaded",
            sdk::Outcome::Files(_) => "files",
            sdk::Outcome::Downloaded => "downloaded",
            sdk::Outcome::FileDeleted => "file_deleted",
            sdk::Outcome::Config { .. } => "config",
        };
        name.to_owned()
    }

    /// The `whoami` body, the function result (`undefined` for `void`), the upload register
    /// reply, the file list reply or an org-config reply.
    #[wasm_bindgen(getter)]
    pub fn body(&self) -> Option<String> {
        match &self.0 {
            sdk::Outcome::Whoami { body, .. }
            | sdk::Outcome::Schema(body)
            | sdk::Outcome::Uploaded(body)
            | sdk::Outcome::Files(body)
            | sdk::Outcome::Config { body, .. } => Some(body.clone()),
            sdk::Outcome::Function(body) => body.clone(),
            _ => None,
        }
    }

    /// An org-config reply's `ETag` revision, unquoted.
    #[wasm_bindgen(getter)]
    pub fn etag(&self) -> Option<String> {
        match &self.0 {
            sdk::Outcome::Config { etag, .. } => etag.clone(),
            _ => None,
        }
    }

    #[wasm_bindgen(getter)]
    pub fn server(&self) -> Result<Option<String>, JsError> {
        match &self.0 {
            sdk::Outcome::Whoami {
                server: Some(facts),
                ..
            } => Ok(Some(serde_json::to_string(facts)?)),
            _ => Ok(None),
        }
    }

    #[wasm_bindgen(getter)]
    pub fn rows(&self) -> Option<String> {
        match &self.0 {
            sdk::Outcome::Read(page) => Some(page.rows.clone()),
            sdk::Outcome::Statement(page) => Some(page.rows.clone()),
            _ => None,
        }
    }

    #[wasm_bindgen(getter)]
    pub fn columns(&self) -> Result<Option<String>, JsError> {
        Ok(match &self.0 {
            sdk::Outcome::Read(page) => Some(serde_json::to_string(&page.columns)?),
            sdk::Outcome::Statement(page) => Some(serde_json::to_string(&page.columns)?),
            _ => None,
        })
    }

    /// The rows an update or delete matched.
    #[wasm_bindgen(getter)]
    pub fn matched(&self) -> Option<u64> {
        match &self.0 {
            sdk::Outcome::Written { matched } => *matched,
            _ => None,
        }
    }

    #[wasm_bindgen(getter = hasMore)]
    pub fn has_more(&self) -> Option<bool> {
        match &self.0 {
            sdk::Outcome::Read(page) => Some(page.has_more),
            _ => None,
        }
    }

    #[wasm_bindgen(getter = schemaRevision)]
    pub fn schema_revision(&self) -> Option<u64> {
        match &self.0 {
            sdk::Outcome::Read(page) => page.schema_revision,
            _ => None,
        }
    }

    #[wasm_bindgen(getter)]
    pub fn truncated(&self) -> Option<bool> {
        match &self.0 {
            sdk::Outcome::Statement(page) => Some(page.truncated),
            _ => None,
        }
    }

    #[wasm_bindgen(getter)]
    pub fn sources(&self) -> Result<Option<String>, JsError> {
        Ok(match &self.0 {
            sdk::Outcome::Statement(page) => Some(serde_json::to_string(&page.sources)?),
            _ => None,
        })
    }
}

/// The core `Failure`. `class` is the `ErrorClass` in snake case; `retryable` the retry class.
#[wasm_bindgen]
pub struct Failure(sdk::Failure);

#[wasm_bindgen]
impl Failure {
    #[wasm_bindgen(getter)]
    pub fn class(&self) -> String {
        class_name(self.0.class).to_owned()
    }

    #[wasm_bindgen(getter)]
    pub fn code(&self) -> String {
        self.0.code.clone()
    }

    #[wasm_bindgen(getter)]
    pub fn message(&self) -> String {
        self.0.message.clone()
    }

    #[wasm_bindgen(getter)]
    pub fn details(&self) -> Option<String> {
        self.0.details.clone()
    }

    #[wasm_bindgen(getter)]
    pub fn hint(&self) -> Option<String> {
        self.0.hint.clone()
    }

    #[wasm_bindgen(getter)]
    pub fn retryable(&self) -> Option<String> {
        self.0.retryable.map(|class| class.as_str().to_owned())
    }

    #[wasm_bindgen(getter = retryAfterMs)]
    pub fn retry_after_ms(&self) -> Option<u64> {
        self.0.retry_after_ms
    }

    #[wasm_bindgen(getter)]
    pub fn status(&self) -> Option<u16> {
        self.0.status
    }

    #[wasm_bindgen(getter = schemaRevision)]
    pub fn schema_revision(&self) -> Option<u64> {
        self.0.schema_revision
    }

    #[wasm_bindgen(getter = outcomeUnknown)]
    pub fn outcome_unknown(&self) -> bool {
        self.0.outcome_unknown
    }

    #[wasm_bindgen(getter)]
    pub fn partial(&self) -> Option<Partial> {
        self.0.partial.clone().map(Partial)
    }

    #[wasm_bindgen(getter)]
    pub fn cause(&self) -> Option<Failure> {
        self.0.cause.as_deref().cloned().map(Failure)
    }
}

/// The core `Partial`; each range is `[start, end]`, end exclusive.
#[wasm_bindgen]
pub struct Partial(sdk::Partial);

#[wasm_bindgen]
impl Partial {
    #[wasm_bindgen(getter, unchecked_return_type = "[number, number][]")]
    pub fn committed(&self) -> Vec<JsValue> {
        range_pairs(&self.0.committed)
    }

    #[wasm_bindgen(getter, unchecked_return_type = "[[number, number], Failure][]")]
    pub fn failed(&self) -> Vec<JsValue> {
        self.0
            .failed
            .iter()
            .map(|(rows, failure)| {
                let pair = vec![range_pair(rows), Failure(failure.clone()).into()];
                JsValue::from(pair)
            })
            .collect()
    }

    #[wasm_bindgen(getter, unchecked_return_type = "[number, number][]")]
    pub fn unknown(&self) -> Vec<JsValue> {
        range_pairs(&self.0.unknown)
    }

    #[wasm_bindgen(getter = notSent, unchecked_return_type = "[number, number][]")]
    pub fn not_sent(&self) -> Vec<JsValue> {
        range_pairs(&self.0.not_sent)
    }

    #[wasm_bindgen(getter = lakeRows)]
    pub fn lake_rows(&self) -> Vec<LakeRow> {
        self.0.lake_rows.iter().cloned().map(LakeRow).collect()
    }
}

/// One Lake input row's last status and retry class.
#[wasm_bindgen]
pub struct LakeRow(sdk::LakeRow);

#[wasm_bindgen]
impl LakeRow {
    #[wasm_bindgen(getter)]
    pub fn index(&self) -> usize {
        self.0.index
    }

    #[wasm_bindgen(getter)]
    pub fn status(&self) -> String {
        self.0.status.clone()
    }

    #[wasm_bindgen(getter)]
    pub fn retryable(&self) -> Option<String> {
        self.0.retryable.map(|class| class.as_str().to_owned())
    }
}

fn core_filters(filters: Vec<Filter>) -> Vec<sdk::Filter> {
    filters.into_iter().map(|filter| filter.0).collect()
}

/// `None` when the pair is not two strings.
fn header_pair(pair: &HeaderPair) -> Option<(String, String)> {
    let name = pair.get(0).ok()?.as_string()?;
    let value = pair.get(1).ok()?.as_string()?;
    Some((name, value))
}

fn header_pairs(headers: &[(String, String)]) -> Vec<HeaderPair> {
    headers
        .iter()
        .map(|(name, value)| JsValue::from(vec![name.clone(), value.clone()]).unchecked_into())
        .collect()
}

fn range_pair(rows: &Range<usize>) -> JsValue {
    JsValue::from(vec![JsValue::from(rows.start), JsValue::from(rows.end)])
}

fn range_pairs(ranges: &[Range<usize>]) -> Vec<JsValue> {
    ranges.iter().map(range_pair).collect()
}

fn class_name(class: sdk::ErrorClass) -> &'static str {
    match class {
        sdk::ErrorClass::NotFound => "not_found",
        sdk::ErrorClass::PermissionDenied => "permission_denied",
        sdk::ErrorClass::InvalidRequest => "invalid_request",
        sdk::ErrorClass::Conflict => "conflict",
        sdk::ErrorClass::Retryable => "retryable",
        sdk::ErrorClass::Transport => "transport",
        sdk::ErrorClass::PartialWrite => "partial_write",
        sdk::ErrorClass::Other => "other",
    }
}

/// The functions a compiled function body may call (P19.3 PD7), sorted, from `stair-wire`.
#[wasm_bindgen(js_name = functionAllowlist)]
pub fn function_allowlist() -> Vec<String> {
    let mut names: Vec<String> = sdk::FUNCTION_ALLOWLIST
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    names.sort_unstable();
    names
}
