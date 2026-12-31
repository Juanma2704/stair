// SPDX-License-Identifier: Apache-2.0
//! `stair_sdk._core`: the SDK core for Python, one to one (P19.1 § Bindings). Every rule lives
//! in the core; this crate only converts arguments in and steps out.

use std::ops::Range;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use stair_sdk_core as sdk;

/// A read or write filter: `column=op.value`. `value_json` is JSON text.
#[pyclass(module = "stair_sdk._core", frozen)]
struct Filter(sdk::Filter);

#[pymethods]
impl Filter {
    #[new]
    fn new(column: String, op: &str, value_json: &str) -> PyResult<Self> {
        let value = serde_json::from_str(value_json)
            .map_err(|err| PyValueError::new_err(format!("value_json is not JSON: {err}")))?;
        Ok(Filter(sdk::Filter {
            column,
            op: sdk::Operator::parse(op),
            value,
        }))
    }
}

/// One `order` item.
#[pyclass(module = "stair_sdk._core", frozen)]
struct Order(sdk::OrderBy);

#[pymethods]
impl Order {
    #[new]
    fn new(column: String, descending: bool, nulls: Option<&str>) -> PyResult<Self> {
        let nulls = match nulls {
            None => None,
            Some("first") => Some(sdk::Nulls::First),
            Some("last") => Some(sdk::Nulls::Last),
            Some(other) => {
                return Err(PyValueError::new_err(format!(
                    "nulls must be \"first\", \"last\" or None, not {other:?}"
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
#[pyclass(module = "stair_sdk._core", frozen)]
struct Param(sdk::StatementArg);

impl Param {
    fn of(name: String, value: sdk::ParamValue) -> Param {
        Param(sdk::StatementArg { name, value })
    }
}

#[pymethods]
impl Param {
    #[staticmethod]
    fn text(name: String, value: String) -> Param {
        Param::of(name, sdk::ParamValue::Text(value))
    }

    #[staticmethod]
    fn boolean(name: String, value: bool) -> Param {
        Param::of(name, sdk::ParamValue::Bool(value))
    }

    #[staticmethod]
    fn integer(name: String, value: i64) -> Param {
        Param::of(name, sdk::ParamValue::Int(value))
    }

    #[staticmethod]
    fn double(name: String, value: f64) -> Param {
        Param::of(name, sdk::ParamValue::Double(value))
    }

    #[staticmethod]
    fn date(name: String, year: i32, month: u32, day: u32) -> Param {
        Param::of(name, sdk::ParamValue::Date { year, month, day })
    }

    #[staticmethod]
    #[expect(
        clippy::too_many_arguments,
        reason = "the program fixes one argument per timestamp field"
    )]
    fn timestamp(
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

    /// `type`: a `ParamType` name, such as `INT`.
    #[staticmethod]
    fn typed(name: String, value: String, r#type: &str) -> PyResult<Param> {
        let ty = sdk::ParamType::parse(r#type)
            .ok_or_else(|| PyValueError::new_err(format!("unknown parameter type {type:?}")))?;
        Ok(Param::of(name, sdk::ParamValue::Typed { value, ty }))
    }
}

/// One client's session. `Session(...)` raises `ValueError` whose `failure` attribute is the
/// core's `Failure`.
#[pyclass(module = "stair_sdk._core", frozen)]
struct Session(sdk::Session);

#[pymethods]
impl Session {
    #[new]
    fn new(py: Python<'_>, url: String, org: String, token: String) -> PyResult<Self> {
        sdk::Session::new(sdk::Config { url, org, token })
            .map(Session)
            .map_err(|failure| value_error(py, failure))
    }

    /// `ServerFacts` as JSON text.
    fn server(&self) -> PyResult<Option<String>> {
        self.0
            .server()
            .map(|facts| serde_json::to_string(&facts).map_err(json_error))
            .transpose()
    }

    fn whoami(&self) -> Operation {
        Operation(self.0.whoami())
    }

    fn read(
        &self,
        table: &str,
        select: Option<String>,
        filters: Vec<PyRef<'_, Filter>>,
        order: Vec<PyRef<'_, Order>>,
        limit: Option<u64>,
        offset: Option<u64>,
    ) -> Operation {
        let query = sdk::ReadQuery {
            select,
            filters: core_filters(&filters),
            order: order.iter().map(|item| item.0.clone()).collect(),
            limit,
            offset,
        };
        Operation(self.0.read(table, query))
    }

    fn insert(&self, table: &str, rows: &[u8]) -> Operation {
        Operation(self.0.insert(table, rows))
    }

    fn tables(&self) -> Operation {
        Operation(self.0.tables())
    }

    fn describe_table(&self, table: &str) -> Operation {
        Operation(self.0.describe_table(table))
    }

    fn upsert(&self, table: &str, rows: &[u8], on_conflict: Option<Vec<String>>) -> Operation {
        Operation(self.0.upsert(table, rows, on_conflict))
    }

    fn update(&self, table: &str, filters: Vec<PyRef<'_, Filter>>, set: &[u8]) -> Operation {
        Operation(self.0.update(table, core_filters(&filters), set))
    }

    fn delete(&self, table: &str, filters: Vec<PyRef<'_, Filter>>) -> Operation {
        Operation(self.0.delete(table, core_filters(&filters)))
    }

    fn call_function(&self, name: &str, args: &[u8]) -> Operation {
        Operation(self.0.call_function(name, args))
    }

    fn statement(
        &self,
        sql: &str,
        params: Vec<PyRef<'_, Param>>,
        row_limit: Option<u64>,
    ) -> Operation {
        let params = params.iter().map(|param| param.0.clone()).collect();
        Operation(self.0.statement(sql, params, row_limit))
    }

    fn upload(&self, path: String, size: u64, content_type: String, sha256: String) -> Operation {
        Operation(self.0.upload(sdk::Upload {
            path,
            size,
            content_type,
            sha256,
        }))
    }

    fn download(&self, path: &str) -> Operation {
        Operation(self.0.download(path))
    }

    fn list_files(&self, prefix: &str, cursor: Option<&str>, limit: Option<u64>) -> Operation {
        Operation(self.0.list_files(prefix, cursor, limit))
    }

    fn delete_file(&self, path: &str) -> Operation {
        Operation(self.0.delete_file(path))
    }
}

/// One call's steps: `begin`, then `reply` or `fault` after each `Send`.
#[pyclass(module = "stair_sdk._core")]
struct Operation(sdk::Operation);

#[pymethods]
impl Operation {
    fn begin(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        step_object(py, self.0.begin())
    }

    /// Releases the GIL while the core decodes the reply.
    fn reply(
        &mut self,
        py: Python<'_>,
        status: u16,
        headers: Vec<(String, String)>,
        body: &[u8],
    ) -> PyResult<Py<PyAny>> {
        let reply = sdk::HttpReply {
            status,
            headers,
            body: body.to_vec(),
        };
        let operation = &mut self.0;
        let step = py.detach(|| operation.reply(reply));
        step_object(py, step)
    }

    /// `sent`: whether any byte of the request may have left the host.
    fn fault(&mut self, py: Python<'_>, sent: bool) -> PyResult<Py<PyAny>> {
        let fault = if sent {
            sdk::Fault::Unknown
        } else {
            sdk::Fault::NotSent
        };
        step_object(py, self.0.fault(fault))
    }
}

/// `Step::Send`. `body` is the JSON body, or `None` when there is none or when `payload` asks
/// for the caller's upload bytes. `keep_body`: keep the reply bytes and pass an empty body.
#[pyclass(module = "stair_sdk._core", name = "Send", frozen, get_all)]
struct SendStep {
    method: &'static str,
    url: String,
    headers: Vec<(String, String)>,
    masked_headers: Vec<(String, String)>,
    body: Option<Vec<u8>>,
    payload: bool,
    keep_body: bool,
    delay_ms: u32,
}

/// `Step::Done`: `kind` names the `Outcome` variant; fields it does not carry are `None`.
/// `body`, `server`, `rows`, `columns` and `sources` are JSON text.
#[pyclass(module = "stair_sdk._core", frozen, get_all)]
#[derive(Default)]
struct Done {
    kind: &'static str,
    body: Option<String>,
    server: Option<String>,
    rows: Option<String>,
    columns: Option<String>,
    has_more: Option<bool>,
    schema_revision: Option<u64>,
    truncated: Option<bool>,
    sources: Option<String>,
}

/// `Step::Fail`.
#[pyclass(module = "stair_sdk._core", frozen, get_all)]
struct Fail {
    failure: Py<Failure>,
}

/// The core `Failure`. `class_` is the `ErrorClass` in snake case; `retryable` the retry class.
#[pyclass(module = "stair_sdk._core", frozen, get_all)]
struct Failure {
    class_: &'static str,
    code: String,
    message: String,
    details: Option<String>,
    hint: Option<String>,
    retryable: Option<&'static str>,
    retry_after_ms: Option<u64>,
    status: Option<u16>,
    schema_revision: Option<u64>,
    outcome_unknown: bool,
    partial: Option<Py<Partial>>,
    cause: Option<Py<Failure>>,
}

/// The core `Partial`; each range is `(start, end)`, end exclusive.
#[pyclass(module = "stair_sdk._core", frozen, get_all)]
struct Partial {
    committed: Vec<(usize, usize)>,
    failed: Vec<((usize, usize), Py<Failure>)>,
    unknown: Vec<(usize, usize)>,
    not_sent: Vec<(usize, usize)>,
    lake_rows: Vec<Py<LakeRow>>,
}

#[pyclass(module = "stair_sdk._core", frozen, get_all)]
struct LakeRow {
    index: usize,
    status: String,
    retryable: Option<&'static str>,
}

fn core_filters(filters: &[PyRef<'_, Filter>]) -> Vec<sdk::Filter> {
    filters.iter().map(|filter| filter.0.clone()).collect()
}

fn json_error(err: serde_json::Error) -> PyErr {
    PyValueError::new_err(err.to_string())
}

/// `ValueError(message)` with the `Failure` as its `failure` attribute.
fn value_error(py: Python<'_>, failure: sdk::Failure) -> PyErr {
    let error = PyValueError::new_err(failure.message.clone());
    match failure_object(py, failure).and_then(|object| error.value(py).setattr("failure", object))
    {
        Ok(()) => error,
        Err(conversion) => conversion,
    }
}

fn step_object(py: Python<'_>, step: sdk::Step) -> PyResult<Py<PyAny>> {
    match step {
        sdk::Step::Send { request, delay_ms } => {
            Ok(Py::new(py, send_step(request, delay_ms))?.into_any())
        }
        sdk::Step::Done(outcome) => Ok(Py::new(py, done(outcome)?)?.into_any()),
        sdk::Step::Fail(failure) => {
            let failure = failure_object(py, failure)?;
            Ok(Py::new(py, Fail { failure })?.into_any())
        }
    }
}

fn send_step(request: sdk::HttpRequest, delay_ms: u32) -> SendStep {
    let masked_headers = request.masked_headers();
    let (body, payload) = match request.body {
        sdk::Body::Empty => (None, false),
        sdk::Body::Json(bytes) => (Some(bytes), false),
        sdk::Body::Payload => (None, true),
    };
    SendStep {
        method: request.method.as_str(),
        url: request.url,
        headers: request.headers,
        masked_headers,
        body,
        payload,
        keep_body: request.keep_reply_body,
        delay_ms,
    }
}

fn done(outcome: sdk::Outcome) -> PyResult<Done> {
    Ok(match outcome {
        sdk::Outcome::Whoami { body, server } => Done {
            kind: "whoami",
            body: Some(body),
            server: server
                .map(|facts| serde_json::to_string(&facts).map_err(json_error))
                .transpose()?,
            ..Done::default()
        },
        sdk::Outcome::Read(page) => Done {
            kind: "read",
            rows: Some(page.rows),
            columns: Some(serde_json::to_string(&page.columns).map_err(json_error)?),
            has_more: Some(page.has_more),
            schema_revision: page.schema_revision,
            ..Done::default()
        },
        sdk::Outcome::Schema(body) => Done {
            kind: "schema",
            body: Some(body),
            ..Done::default()
        },
        sdk::Outcome::Written { .. } => Done {
            kind: "written",
            ..Done::default()
        },
        sdk::Outcome::Function(body) => Done {
            kind: "function",
            body,
            ..Done::default()
        },
        sdk::Outcome::Statement(page) => Done {
            kind: "statement",
            rows: Some(page.rows),
            columns: Some(serde_json::to_string(&page.columns).map_err(json_error)?),
            truncated: Some(page.truncated),
            sources: Some(serde_json::to_string(&page.sources).map_err(json_error)?),
            ..Done::default()
        },
        sdk::Outcome::Uploaded(body) => Done {
            kind: "uploaded",
            body: Some(body),
            ..Done::default()
        },
        sdk::Outcome::Files(body) => Done {
            kind: "files",
            body: Some(body),
            ..Done::default()
        },
        sdk::Outcome::Downloaded => Done {
            kind: "downloaded",
            ..Done::default()
        },
        sdk::Outcome::FileDeleted => Done {
            kind: "file_deleted",
            ..Done::default()
        },
        // P19.3 OQ-2 A: no Python method starts an org-config call; the arm keeps the match whole.
        sdk::Outcome::Config { body, .. } => Done {
            kind: "config",
            body: Some(body),
            ..Done::default()
        },
    })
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

fn failure_object(py: Python<'_>, failure: sdk::Failure) -> PyResult<Py<Failure>> {
    let partial = failure
        .partial
        .map(|partial| partial_object(py, partial))
        .transpose()?;
    let cause = failure
        .cause
        .map(|cause| failure_object(py, *cause))
        .transpose()?;
    let object = Failure {
        class_: class_name(failure.class),
        code: failure.code,
        message: failure.message,
        details: failure.details,
        hint: failure.hint,
        retryable: failure.retryable.map(sdk::RetryClass::as_str),
        retry_after_ms: failure.retry_after_ms,
        status: failure.status,
        schema_revision: failure.schema_revision,
        outcome_unknown: failure.outcome_unknown,
        partial,
        cause,
    };
    Py::new(py, object)
}

fn partial_object(py: Python<'_>, partial: sdk::Partial) -> PyResult<Py<Partial>> {
    let failed = partial
        .failed
        .into_iter()
        .map(|(rows, failure)| Ok((bounds(&rows), failure_object(py, failure)?)))
        .collect::<PyResult<_>>()?;
    let lake_rows = partial
        .lake_rows
        .into_iter()
        .map(|row| {
            let object = LakeRow {
                index: row.index,
                status: row.status,
                retryable: row.retryable.map(sdk::RetryClass::as_str),
            };
            Py::new(py, object)
        })
        .collect::<PyResult<_>>()?;
    let object = Partial {
        committed: partial.committed.iter().map(bounds).collect(),
        failed,
        unknown: partial.unknown.iter().map(bounds).collect(),
        not_sent: partial.not_sent.iter().map(bounds).collect(),
        lake_rows,
    };
    Py::new(py, object)
}

fn bounds(rows: &Range<usize>) -> (usize, usize) {
    (rows.start, rows.end)
}

#[pymodule]
fn _core(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Session>()?;
    module.add_class::<Operation>()?;
    module.add_class::<Filter>()?;
    module.add_class::<Order>()?;
    module.add_class::<Param>()?;
    module.add_class::<SendStep>()?;
    module.add_class::<Done>()?;
    module.add_class::<Fail>()?;
    module.add_class::<Failure>()?;
    module.add_class::<Partial>()?;
    module.add_class::<LakeRow>()?;
    Ok(())
}
