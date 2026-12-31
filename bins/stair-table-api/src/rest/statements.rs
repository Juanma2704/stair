// SPDX-License-Identifier: Apache-2.0
//! `POST /v1/orgs/{org}/statements`: read-only SQL with joins over an org's tables (P12.43).
//!
//! The handler holds HTTP only: the URL limit, the body shape and the reply shape. Every
//! rule lives in `TableService::statement`, and the route has no auth of its own (D-ST9).

use std::time::Instant;

use axum::body::{Body as HttpBody, to_bytes};
use axum::extract::{Path, Request, State};
use axum::http::header::CONTENT_TYPE;
use axum::response::Response;
use serde_json::Value;
use stair_runlog::Outcome;
use stair_table::{
    Engine, OrgId, ParamType, Principal, QueryFault, RecordFault, Refusal, StatementParam,
    StatementReply, StatementRequest, TableError,
};

use super::body::too_large;
use super::error::{ErrorContext, body_shape, excluded, plain, to_response};
use super::function::error_code;
use super::reply::{JSON_CONTENT_TYPE, respond};
use super::{AppState, path_segment, url_within_limit};
use crate::origin::RefusedName;
use crate::traced::{Finished, request_log, traced};

const JSON_MEDIA_TYPE: &str = "application/json";

fn failure(refusal: &Refusal) -> Response {
    let cx = ErrorContext {
        had_idempotency_key: false,
    };
    let response = to_response(refusal, &cx);
    respond(response.status, response.headers, response.body)
}

pub async fn statements(
    State(app): State<AppState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    match serve(&app, &parts, body, org).await {
        Ok(response) => response,
        Err(refusal) => failure(&refusal),
    }
}

async fn serve(
    app: &AppState,
    parts: &axum::http::request::Parts,
    body: HttpBody,
    org: String,
) -> Result<Response, Refusal> {
    url_within_limit(app, parts).map_err(plain)?;
    if parts.method != axum::http::Method::POST {
        return Err(plain(excluded()));
    }
    let org = OrgId::new(path_segment(org).map_err(plain)?);
    let is_json = parts
        .headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case(JSON_MEDIA_TYPE));
    if !is_json {
        return Err(plain(TableError::InvalidRecord {
            row: None,
            reason: RecordFault::MediaType,
        }));
    }
    let max_body = app.limits.max_body_bytes;
    // One byte over the limit is enough to refuse it.
    let bytes = to_bytes(body, max_body.saturating_add(1))
        .await
        .unwrap_or_default();
    if bytes.len() > max_body {
        return Err(plain(too_large(max_body)));
    }
    let caller = super::caller(app, parts, &org).map_err(plain)?;
    let request = parse_request(&bytes, org, caller, app.limits.max_sql_bytes).map_err(plain)?;
    let timeout = app.limits.bounds.request_timeout;
    let trace = request_log(&parts.extensions)
        .map(|trace| (trace, request.org.clone(), request.principal.clone()));
    let started = Instant::now();
    let stated = app.service.statement(request, timeout).await;
    if let Some(((log, at), org, caller)) = trace {
        let outcome = match &stated.result {
            Ok(_) => Outcome::Ok,
            Err(refusal) => Outcome::Failed(error_code(&refusal.error, None)),
        };
        let finished = Finished {
            org: org.as_str(),
            caller: &caller,
            outcome,
            duration: started.elapsed(),
            write: false,
            tables: &stated.tables,
            rows: None,
            named_in: Some("a statement"),
        };
        traced(&log, &at, &finished);
    }
    Ok(match stated.result {
        Ok(reply) => success(reply),
        Err(refusal) => {
            let mut response = failure(&refusal);
            if let Some(table) = stated.refused {
                RefusedName::mark(&mut response, table.as_str(), &refusal.error);
            }
            response
        }
    })
}

/// An unknown field, a missing field or a field of the wrong type is `invalid_record`.
fn parse_request(
    bytes: &[u8],
    org: OrgId,
    principal: Principal,
    max_sql_bytes: usize,
) -> Result<StatementRequest, TableError> {
    // Read a `Value` first so a duplicate key keeps its last value.
    let Ok(body @ Value::Object(_)) = serde_json::from_slice::<Value>(bytes) else {
        return Err(body_shape());
    };
    // serde also reads a struct from an array; the body and each parameter must be objects.
    let array_parameter = body["parameters"]
        .as_array()
        .is_some_and(|items| items.iter().any(|item| !item.is_object()));
    if array_parameter {
        return Err(body_shape());
    }
    let wire: stair_wire::StatementRequest =
        serde_json::from_value(body).map_err(|_| body_shape())?;
    if wire.statement.len() > max_sql_bytes {
        return Err(TableError::InvalidQuery {
            fault: QueryFault::LimitExceeded {
                limit: "max_sql_bytes".to_owned(),
                n: max_sql_bytes as u64,
            },
        });
    }
    Ok(StatementRequest {
        principal,
        org,
        statement: wire.statement,
        parameters: wire.parameters.into_iter().map(parse_param).collect(),
        row_limit: wire.row_limit,
    })
}

/// The parameter type was read by `stair_wire::ParamType::parse`, any case.
fn parse_param(param: stair_wire::StatementParam) -> StatementParam {
    let ty = match param.ty {
        stair_wire::ParamType::String => ParamType::String,
        stair_wire::ParamType::Boolean => ParamType::Boolean,
        stair_wire::ParamType::Int => ParamType::Int,
        stair_wire::ParamType::Double => ParamType::Double,
        stair_wire::ParamType::Date => ParamType::Date,
        stair_wire::ParamType::Timestamp => ParamType::Timestamp,
    };
    StatementParam {
        name: param.name,
        value: param.value,
        ty,
    }
}

fn success(reply: StatementReply) -> Response {
    let columns: Vec<_> = reply
        .columns
        .into_iter()
        .zip(0..)
        .map(|(column, position)| stair_wire::StatementColumn {
            name: column.name,
            type_name: column.type_name,
            position,
        })
        .collect();
    let sources = reply
        .sources
        .into_iter()
        .map(|source| stair_wire::StatementSource {
            table: source.table.as_str().to_owned(),
            engine: match source.engine {
                Engine::Postgres => stair_wire::Engine::Postgres,
                Engine::Iceberg => stair_wire::Engine::Iceberg,
            },
            schema_revision: source.schema_revision,
            mirror_position: source.mirror_position,
        })
        .collect();
    let rows = reply.rows.len() as u64;
    let body = stair_wire::StatementReply {
        status: stair_wire::StatementStatus {
            state: "SUCCEEDED".to_owned(),
        },
        manifest: stair_wire::Manifest {
            format: "JSON_ARRAY".to_owned(),
            schema: stair_wire::StatementSchema {
                column_count: columns.len() as u64,
                columns,
            },
            total_row_count: rows,
            truncated: reply.truncated,
            sources,
        },
        result: stair_wire::StatementRows {
            row_count: rows,
            data_array: reply.rows,
        },
    };
    respond(
        200,
        vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())],
        serde_json::to_string(&body).expect("a statement reply serializes"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<StatementRequest, TableError> {
        parse_request(
            text.as_bytes(),
            OrgId::new("acme"),
            Principal::org(&OrgId::new("acme")),
            100,
        )
    }

    #[test]
    fn a_full_body_parses_into_the_request() {
        let request = parse(
            r#"{"statement":"SELECT 1 FROM t WHERE a = :a","parameters":[{"name":"a","value":"x","type":"string"}],"row_limit":5}"#,
        )
        .expect("parses");
        assert_eq!(request.row_limit, Some(5));
        assert_eq!(request.parameters[0].ty, ParamType::String);
        let request = parse(r#"{"statement":"x","row_limit":null}"#).expect("parses");
        assert_eq!(request.row_limit, None);
    }

    #[test]
    fn unknown_missing_and_mistyped_fields_are_invalid_record() {
        for text in [
            r#"{"statement":"SELECT 1","wait_timeout":"5s"}"#,
            r#"{"parameters":[]}"#,
            r#"{"statement":5}"#,
            r#"{"statement":"x","row_limit":-1}"#,
            r#"{"statement":"x","parameters":[{"name":"a","value":"1","type":"INT","extra":1}]}"#,
            r#"{"statement":"x","parameters":[{"name":"a","value":"1"}]}"#,
            r#"{"statement":"x","parameters":[{"name":"a","value":"1","type":"BLOB"}]}"#,
            r#"[1]"#,
            r#"["SELECT 1"]"#,
            r#"{"statement":"x","parameters":[["a","1","INT"]]}"#,
            r#"{"statement":"x","parameters":null}"#,
            r#"{"statement":"x","row_limit":1.5}"#,
            "nope",
        ] {
            assert_eq!(parse(text), Err(body_shape()), "{text}");
        }
    }

    #[test]
    fn a_statement_over_max_sql_bytes_is_refused() {
        let long = format!(r#"{{"statement":"{}"}}"#, "x".repeat(101));
        assert!(matches!(
            parse(&long),
            Err(TableError::InvalidQuery {
                fault: QueryFault::LimitExceeded { .. }
            })
        ));
    }
}
