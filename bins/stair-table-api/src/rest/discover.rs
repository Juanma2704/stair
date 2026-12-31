// SPDX-License-Identifier: Apache-2.0
//! `GET /tables` and `GET /tables/{table}/describe` (REST § 3.5, § 3.7).

use axum::extract::{Path, Request, State};
use axum::http::Method as HttpMethod;
use axum::response::Response;
use stair_bridge::LogicalType;
use stair_bridge::table_sql::Volatility;
use stair_org::{TableEntryKind, TableWarning, table_warnings};
use stair_table::{
    Capabilities, ColumnName, FunctionDef, FunctionReturns, OrgId, Refusal, TableDescription,
    TableError, TableKind, TableName, TableSummary, Unsupported, WriteMode,
};
use stair_wire::{ColumnType, Operator};

use super::error::{
    ErrorContext, SCHEMA_REVISION_HEADER, excluded, json_escape, plain, to_response,
};
use super::reply::{JSON_CONTENT_TYPE, respond};
use super::stage::enabled_operations;
use super::{AppState, list_page, path_segment, url_within_limit};
use crate::origin::RefusedName;

pub async fn tables(
    State(app): State<AppState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    if let Err(error) = url_within_limit(&app, &parts) {
        return fail(error);
    }
    if parts.method != HttpMethod::GET {
        return fail(TableError::NotSupported {
            what: Unsupported::SchemaChange,
        });
    }
    let Ok(org) = path_segment(org) else {
        return fail(TableError::NotFound);
    };
    let page = match list_page(parts.uri.query().unwrap_or("")) {
        Ok(page) => page,
        Err(error) => return fail(error),
    };
    let org = OrgId::new(org);
    let caller = match super::caller(&app, &parts, &org) {
        Ok(caller) => caller,
        Err(error) => return fail(error),
    };
    match app.service.list(&org, &caller, page).await {
        Ok(rows) => ok(list_json(&rows), None),
        Err(refusal) => fail_refusal(refusal),
    }
}

/// `GET /functions`: the functions the caller may call now, one JSON array, no `Link`.
pub async fn functions(
    State(app): State<AppState>,
    Path(org): Path<String>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    if let Err(error) = url_within_limit(&app, &parts) {
        return fail(error);
    }
    if parts.method != HttpMethod::GET {
        return fail(TableError::NotSupported {
            what: Unsupported::SchemaChange,
        });
    }
    let Ok(org) = path_segment(org) else {
        return fail(TableError::NotFound);
    };
    let page = match list_page(parts.uri.query().unwrap_or("")) {
        Ok(page) => page,
        Err(error) => return fail(error),
    };
    let org = OrgId::new(org);
    let caller = match super::caller(&app, &parts, &org) {
        Ok(caller) => caller,
        Err(error) => return fail(error),
    };
    match app.service.functions(&org, &caller, page).await {
        Ok(defs) => ok(functions_json(&defs), None),
        Err(refusal) => fail_refusal(refusal),
    }
}

pub async fn describe(
    State(app): State<AppState>,
    Path((org, name)): Path<(String, String)>,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    if let Err(error) = url_within_limit(&app, &parts) {
        return fail(error);
    }
    if parts.method != HttpMethod::GET {
        return fail(excluded());
    }
    let asked = name.clone();
    let (Ok(org), Ok(name)) = (path_segment(org), path_segment(name)) else {
        let mut response = fail(TableError::NotFound);
        RefusedName::mark(&mut response, &asked, &TableError::NotFound);
        return response;
    };
    let org = OrgId::new(org);
    let caller = match super::caller(&app, &parts, &org) {
        Ok(caller) => caller,
        Err(error) => return fail(error),
    };
    match app
        .service
        .describe(&org, &caller, &TableName::new(name))
        .await
    {
        Ok(described) => {
            let revision = described.schema_revision;
            let caps = enabled_operations(app.stage, &described.caps);
            ok(
                describe_json(&described, &caps, &app.limits),
                Some(revision),
            )
        }
        Err(refusal) => {
            let error = refusal.error.clone();
            let mut response = fail_refusal(refusal);
            RefusedName::mark(&mut response, &asked, &error);
            response
        }
    }
}

/// The warnings of a table of `kind` with `key_columns` key columns (PD-RW34).
pub(super) fn table_warnings_of(kind: TableKind, key_columns: usize) -> Vec<TableWarning> {
    let kind = match kind {
        TableKind::Operational => TableEntryKind::Operational,
        TableKind::Lake => TableEntryKind::Lake,
    };
    table_warnings(kind, key_columns)
}

fn warnings(kind: TableKind, key_columns: usize) -> Vec<stair_wire::Warning> {
    table_warnings_of(kind, key_columns)
        .into_iter()
        .map(|w| stair_wire::Warning {
            code: w.code().to_owned(),
            message: w.message().to_owned(),
            hint: w.hint().to_owned(),
        })
        .collect()
}

fn list_json(rows: &[TableSummary]) -> String {
    let mut out = String::from("[");
    for (index, row) in rows.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"name\":{},\"kind\":{},\"schema_revision\":{},\"warnings\":{}}}",
            json_str(row.name.as_str()),
            serde_json::to_string(&wire_kind(row.kind)).expect("a kind serializes"),
            row.schema_revision,
            serde_json::to_string(&warnings(row.kind, row.key_columns))
                .expect("warnings serialize"),
        ));
    }
    out.push(']');
    out
}

fn functions_json(defs: &[FunctionDef]) -> String {
    let defs: Vec<_> = defs.iter().map(function_description).collect();
    serde_json::to_string(&defs).expect("function descriptions serialize")
}

fn function_description(def: &FunctionDef) -> stair_wire::FunctionDescription {
    let params = def
        .params
        .iter()
        .map(|param| stair_wire::FunctionParam {
            name: param.name.clone(),
            ty: column_type(param.ty),
            has_default: param.has_default,
        })
        .collect();
    let returns = match &def.returns {
        FunctionReturns::Rows(columns) => stair_wire::FunctionReturns::Rows {
            columns: columns
                .iter()
                .map(|c| stair_wire::ReturnColumn {
                    name: c.name.as_str().to_owned(),
                    ty: c.data_type.clone(),
                })
                .collect(),
        },
        FunctionReturns::Scalar(ty) => stair_wire::FunctionReturns::Scalar {
            ty: column_type(*ty),
        },
        FunctionReturns::Void => stair_wire::FunctionReturns::Void,
    };
    let volatility = match def.volatility {
        Volatility::Immutable => stair_wire::Volatility::Immutable,
        Volatility::Stable => stair_wire::Volatility::Stable,
        Volatility::Volatile => stair_wire::Volatility::Volatile,
    };
    stair_wire::FunctionDescription {
        name: def.name.clone(),
        params,
        returns,
        volatility,
    }
}

fn describe_json(
    desc: &TableDescription,
    caps: &Capabilities,
    limits: &crate::config::Limits,
) -> String {
    let has_lookup = desc.kind == TableKind::Lake
        && desc.producer.is_none()
        && desc.write_mode == Some(WriteMode::Upsert)
        && desc.key.len() > 1;
    let write_mode = desc.write_mode.map(|mode| match mode {
        WriteMode::Upsert => stair_wire::WriteMode::Upsert,
        WriteMode::AppendOnly => stair_wire::WriteMode::AppendOnly,
    });
    let describe = stair_wire::Describe {
        name: desc.name.as_str().to_owned(),
        kind: wire_kind(desc.kind),
        write_mode,
        schema_revision: desc.schema_revision,
        key: names(&desc.key),
        producer: desc.producer.map(str::to_owned),
        lookup: has_lookup.then(|| stair_wire::Lookup {
            key: names(&desc.key),
            operators: vec![Operator::Eq, Operator::In],
        }),
        warnings: warnings(desc.kind, desc.key.len()),
        columns: desc.columns.iter().map(described_column).collect(),
        operations: operations(caps),
        limits: describe_limits(limits),
    };
    serde_json::to_string(&describe).expect("a describe serializes")
}

fn described_column(column: &stair_table::DescribedColumn) -> stair_wire::DescribedColumn {
    stair_wire::DescribedColumn {
        name: column.name.as_str().to_owned(),
        ty: column_type(column.ty),
        nullable: column.nullable,
        key: column.key,
        operators: column
            .operators
            .iter()
            .map(|name| Operator::parse(name))
            .collect(),
    }
}

fn operations(caps: &Capabilities) -> stair_wire::Operations {
    stair_wire::Operations {
        read: stair_wire::ReadOperations {
            allowed: caps.read,
            select: caps.select,
            order: caps.order,
            limit: caps.limit_offset,
            offset: caps.limit_offset,
            or: caps.or_group,
        },
        insert: caps.insert,
        upsert: stair_wire::UpsertOperation {
            allowed: caps.upsert,
            on_conflict_required: caps.upsert_needs_on_conflict,
        },
        update: caps.update,
        delete: caps.delete,
        representation: caps.representation,
        idempotency_key: caps.idempotency_key,
    }
}

fn describe_limits(limits: &crate::config::Limits) -> stair_wire::DescribeLimits {
    stair_wire::DescribeLimits {
        max_rows: limits.bounds.max_rows,
        max_body_rows: limits.max_body_rows as u64,
        max_in_list: limits.bounds.max_in_list as u64,
    }
}

fn names(names: &[ColumnName]) -> Vec<String> {
    names.iter().map(|name| name.as_str().to_owned()).collect()
}

fn wire_kind(kind: TableKind) -> stair_wire::TableKind {
    match kind {
        TableKind::Operational => stair_wire::TableKind::Operational,
        TableKind::Lake => stair_wire::TableKind::Lake,
    }
}

fn column_type(ty: LogicalType) -> ColumnType {
    match ty {
        LogicalType::Integer => ColumnType::Integer,
        LogicalType::BigInt => ColumnType::BigInt,
        LogicalType::DoublePrecision => ColumnType::DoublePrecision,
        LogicalType::Boolean => ColumnType::Boolean,
        LogicalType::Timestamp => ColumnType::Timestamp,
        LogicalType::Timestamptz => ColumnType::Timestamptz,
        LogicalType::Varchar => ColumnType::Varchar,
        LogicalType::Text => ColumnType::Text,
        LogicalType::Bytea => ColumnType::Bytea,
        LogicalType::Jsonb => ColumnType::Jsonb,
    }
}

fn json_str(text: &str) -> String {
    format!("\"{}\"", json_escape(text))
}

fn fail(error: TableError) -> Response {
    fail_refusal(plain(error))
}

fn fail_refusal(refusal: Refusal) -> Response {
    let response = to_response(
        &refusal,
        &ErrorContext {
            had_idempotency_key: false,
        },
    );
    respond(response.status, response.headers, response.body)
}

fn ok(body: String, revision: Option<u64>) -> Response {
    let mut headers = vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())];
    if let Some(revision) = revision {
        headers.push((SCHEMA_REVISION_HEADER.to_owned(), revision.to_string()));
    }
    respond(200, headers, body)
}

#[cfg(test)]
mod tests {
    use stair_table::TableDescription;

    use super::*;

    fn described(producer: Option<&'static str>) -> TableDescription {
        TableDescription {
            name: TableName::new("orders"),
            kind: TableKind::Lake,
            schema_revision: 9,
            columns: vec![],
            key: vec![ColumnName::new("a"), ColumnName::new("b")],
            write_mode: Some(WriteMode::Upsert),
            caps: no_capabilities(),
            producer,
        }
    }

    fn no_capabilities() -> Capabilities {
        Capabilities {
            read: true,
            select: true,
            order: true,
            limit_offset: true,
            or_group: true,
            insert: false,
            upsert: false,
            upsert_needs_on_conflict: false,
            update: false,
            delete: false,
            representation: false,
            idempotency_key: false,
        }
    }

    fn json_of(desc: &TableDescription) -> String {
        describe_json(desc, &desc.caps, &crate::config::Limits::default())
    }

    fn def(name: &str, returns: FunctionReturns, volatility: Volatility) -> FunctionDef {
        FunctionDef {
            name: name.to_owned(),
            params: vec![stair_table::FunctionParam {
                name: "customer".to_owned(),
                ty: LogicalType::BigInt,
                has_default: false,
            }],
            returns,
            volatility,
            locks: Vec::new(),
        }
    }

    /// V4: the three `returns` shapes, a parameter, and the three volatilities.
    #[test]
    fn functions_json_renders_returns_params_and_volatility() {
        let columns = vec![stair_table::ColumnDecl {
            name: ColumnName::new("id"),
            data_type: "bigint".to_owned(),
            nullable: false,
            column_id: 0,
        }];
        let json = functions_json(&[
            def("a", FunctionReturns::Rows(columns), Volatility::Stable),
            def(
                "b",
                FunctionReturns::Scalar(LogicalType::Text),
                Volatility::Immutable,
            ),
            def("c", FunctionReturns::Void, Volatility::Volatile),
        ]);
        let value: serde_json::Value = serde_json::from_str(&json).expect("valid json");
        assert_eq!(
            value[0],
            serde_json::json!({
                "name": "a",
                "params": [{"name": "customer", "type": "bigint", "has_default": false}],
                "returns": {"kind": "rows", "columns": [{"name": "id", "type": "bigint"}]},
                "volatility": "stable"
            })
        );
        assert_eq!(
            value[1]["returns"],
            serde_json::json!({"kind": "scalar", "type": "text"})
        );
        assert_eq!(value[1]["volatility"], "immutable");
        assert_eq!(value[2]["returns"], serde_json::json!({"kind": "void"}));
        assert_eq!(value[2]["volatility"], "volatile");
    }

    struct NoTables;

    #[async_trait::async_trait]
    impl stair_table::TableDirectory for NoTables {
        async fn resolve(
            &self,
            _: &OrgId,
            _: &TableName,
        ) -> Result<stair_table::ResolvedTable, TableError> {
            Err(TableError::NotFound)
        }

        async fn list(
            &self,
            _: &OrgId,
            _: stair_table::Page,
        ) -> Result<Vec<TableSummary>, TableError> {
            Ok(vec![])
        }
    }

    async fn functions_reply(method: &str, query: &str) -> (u16, bool) {
        use tower::ServiceExt;
        let service = stair_table::TableService::new(
            std::sync::Arc::new(NoTables),
            std::sync::Arc::new(crate::logs::SharedLog::new(
                std::sync::Arc::new(stair_log::MemLog::new(1)),
                stair_table::LogFormat::MEM_1,
            )),
            std::sync::Arc::new(stair_table::OrgDatabases::new(
                stair_bridge::SecretSource::from_env(),
                stair_table::AuthMode::Off,
            )),
            None,
            stair_table::Bounds::default(),
            std::time::Duration::from_secs(1),
        );
        let app = AppState {
            service: std::sync::Arc::new(service),
            limits: std::sync::Arc::new(crate::config::Limits::default()),
            stage: crate::rest::stage::Stage::V1,
            auth_mode: stair_table::AuthMode::Off,
        };
        let request = axum::http::Request::builder()
            .method(method)
            .uri(format!("/v1/orgs/acme/functions{query}"))
            .body(axum::body::Body::empty())
            .unwrap();
        let response = crate::rest::router(app).oneshot(request).await.unwrap();
        (
            response.status().as_u16(),
            response.headers().contains_key("link"),
        )
    }

    /// V4: only `GET`; an unknown query key and `limit=0` are 400, as `tables` answers; no `Link`.
    #[tokio::test]
    async fn functions_refuses_other_methods_and_bad_queries_with_no_link() {
        assert_eq!(functions_reply("POST", "").await, (501, false));
        assert_eq!(functions_reply("GET", "?x=1").await, (400, false));
        assert_eq!(functions_reply("GET", "?limit=x").await, (400, false));
    }

    /// V5: the bytes the pre-AM-3 `format!` code wrote for the same inputs. The `no_key` warning
    /// was `json!`-built; its keys take the struct order (PD15).
    #[test]
    fn describe_bytes_match_the_format_text() {
        const OPERATIONS: &str = r#""operations":{"read":{"allowed":true,"select":true,"order":false,"limit":true,"offset":true,"or":false},"insert":true,"upsert":{"allowed":true,"on_conflict_required":false},"update":true,"delete":false,"representation":true,"idempotency_key":true}"#;
        const LIMITS: &str = r#""limits":{"max_rows":1000,"max_body_rows":1000,"max_in_list":500}"#;
        let caps = Capabilities {
            read: true,
            select: true,
            order: false,
            limit_offset: true,
            or_group: false,
            insert: true,
            upsert: true,
            upsert_needs_on_conflict: false,
            update: true,
            delete: false,
            representation: true,
            idempotency_key: true,
        };
        let column =
            |name: &str,
             ty: LogicalType,
             nullable: bool,
             key: bool,
             operators: &'static [&'static str]| stair_table::DescribedColumn {
                name: ColumnName::new(name),
                ty,
                nullable,
                key,
                operators,
            };
        let table = |name: &str,
                     kind: TableKind,
                     write_mode: Option<WriteMode>,
                     key: &[&str],
                     producer: Option<&'static str>,
                     columns: Vec<stair_table::DescribedColumn>| {
            TableDescription {
                name: TableName::new(name),
                kind,
                schema_revision: 3,
                columns,
                key: key.iter().map(|k| ColumnName::new(*k)).collect(),
                write_mode,
                caps,
                producer,
            }
        };
        let cases = [
            (
                table(
                    "orders",
                    TableKind::Operational,
                    Some(WriteMode::Upsert),
                    &["id"],
                    None,
                    vec![
                        column(
                            "id",
                            LogicalType::BigInt,
                            false,
                            true,
                            &["eq", "neq", "in", "is"],
                        ),
                        column(
                            "price",
                            LogicalType::DoublePrecision,
                            true,
                            false,
                            &["gt", "lte"],
                        ),
                    ],
                ),
                r#"{"name":"orders","kind":"operational","write_mode":"upsert","schema_revision":3,"key":["id"],"warnings":[],"columns":[{"name":"id","type":"bigint","nullable":false,"key":true,"operators":["eq","neq","in","is"]},{"name":"price","type":"double precision","nullable":true,"key":false,"operators":["gt","lte"]}],"#,
            ),
            (
                table(
                    "events",
                    TableKind::Lake,
                    Some(WriteMode::Upsert),
                    &["a", "b"],
                    None,
                    vec![],
                ),
                r#"{"name":"events","kind":"lake","write_mode":"upsert","schema_revision":3,"key":["a","b"],"lookup":{"key":["a","b"],"operators":["eq","in"]},"warnings":[],"columns":[],"#,
            ),
            (
                table("out", TableKind::Lake, None, &[], Some("batch"), vec![]),
                r#"{"name":"out","kind":"lake","schema_revision":3,"key":[],"producer":"batch","warnings":[],"columns":[],"#,
            ),
            (
                table(
                    "log",
                    TableKind::Operational,
                    Some(WriteMode::AppendOnly),
                    &[],
                    None,
                    vec![],
                ),
                r#"{"name":"log","kind":"operational","write_mode":"append_only","schema_revision":3,"key":[],"warnings":[{"code":"no_key","message":"no key: lake copy is insert-only","hint":"declare a key to mirror updates and deletes"}],"columns":[],"#,
            ),
        ];
        for (desc, head) in cases {
            assert_eq!(
                json_of(&desc),
                format!("{head}{OPERATIONS},{LIMITS}}}"),
                "{}",
                desc.name.as_str()
            );
        }
    }

    #[test]
    fn batch_describe_json() {
        let batch = json_of(&described(Some("batch")));
        let lake = json_of(&described(None));

        assert!(batch.contains("\"producer\":\"batch\""), "{batch}");
        assert!(!batch.contains("\"lookup\""), "{batch}");
        assert!(lake.contains("\"lookup\""), "{lake}");
        assert!(!lake.contains("\"producer\""), "{lake}");
        serde_json::from_str::<serde_json::Value>(&batch).expect("valid json");
    }
}
