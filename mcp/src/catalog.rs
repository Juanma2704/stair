// SPDX-License-Identifier: Apache-2.0
//! The tool catalog: the one place that states a tool's group, write flag, annotations and function (PD2).

use futures::future::BoxFuture;
use reqwest::header::HeaderValue;
use rmcp::model::{CallToolResult, JsonObject, RequestMetaObject};

use crate::api::Api;
use crate::config::Group;
use crate::tools::{destructive, files, orgs, runs, schema_of, sources, tables};

pub struct ToolDef {
    pub name: &'static str,
    pub group: Group,
    pub writes: bool,
    /// Ignored when `!writes`.
    pub destructive: bool,
    pub description: &'static str,
    pub input: fn() -> JsonObject,
    pub run: Run,
}

pub type Run = for<'a> fn(&'a Ctx, JsonObject) -> BoxFuture<'a, CallToolResult>;

#[derive(Clone)]
pub struct Ctx {
    pub api: Api,
    pub bearer: HeaderValue,
    /// `Some(org_id)`: `list_orgs` sends `?organization=<org_id>`. The stdio server passes `None`.
    pub organization: Option<String>,
    pub inline_max_bytes: u64,
    /// The caller's trace context for this tool call, sent on every Table API call (A1-D1).
    pub traceparent: Option<HeaderValue>,
}

/// `_meta.traceparent` of a tool call. A value that cannot be a header is dropped (TR-1).
pub fn meta_traceparent(meta: &RequestMetaObject) -> Option<HeaderValue> {
    HeaderValue::from_str(meta.get_traceparent()?).ok()
}

const fn row(
    name: &'static str,
    group: Group,
    writes: bool,
    destructive: bool,
    description: &'static str,
    input: fn() -> JsonObject,
    run: Run,
) -> ToolDef {
    ToolDef {
        name,
        group,
        writes,
        destructive,
        description,
        input,
        run,
    }
}

pub static TOOLS: &[ToolDef] = &[
    row(
        "list_orgs",
        Group::Orgs,
        false,
        false,
        "List the orgs on this Stair instance. With an access token, only those its person created and still belongs to. An open installation answers 404 to a list by organization.",
        schema_of::<orgs::NoInput>,
        orgs::list_orgs,
    ),
    row(
        "get_org_document_schema",
        Group::Orgs,
        false,
        false,
        "Read the JSON Schema of the org document. It guides authoring; plan_org_config is the judge.",
        schema_of::<orgs::NoInput>,
        orgs::get_org_document_schema,
    ),
    row(
        "get_org_config",
        Group::Orgs,
        false,
        false,
        "Read an org's document. The reply starts with `revision:`; pass that value back to plan_org_config and apply_org_config. An org that does not exist answers 404: create it with revision null.",
        schema_of::<orgs::OrgInput>,
        orgs::get_org_config,
    ),
    row(
        "plan_org_config",
        Group::Orgs,
        false,
        false,
        "Preview what applying a document would do, without changing anything. `revision` is required: the string from get_org_config for an org that exists, or null only for an org that does not exist yet (null on an existing org is refused). An open installation serves one org: a plan for any other answers `instance_bound`, and `instance_over_limit` while it holds more than one.",
        schema_of::<orgs::ConfigWrite>,
        orgs::plan,
    ),
    row(
        "get_org_state",
        Group::Orgs,
        false,
        false,
        "Read an org's applied state, including table ids.",
        schema_of::<orgs::OrgInput>,
        orgs::get_org_state,
    ),
    row(
        "apply_org_config",
        Group::Orgs,
        true,
        true,
        "Apply a whole org document. A live table the document omits is refused: keep it under `tables`, or list it under `retire` with its table_id to retire it. Run plan_org_config first, with the same revision. A first apply can take minutes and may outlast the reply: if it times out, call get_org_state instead of sending it again. An open installation serves one org, bound by the first apply: an apply for any other answers `instance_bound`, and `instance_over_limit` while it holds more than one.",
        schema_of::<orgs::ConfigWrite>,
        orgs::apply,
    ),
    row(
        "whoami",
        Group::Tables,
        false,
        false,
        "Who you are in an org: your principal, role and groups. For an API key, `key` holds its id and its owner (null for a project key); otherwise `key` is null.",
        schema_of::<tables::Whoami>,
        tables::whoami,
    ),
    row(
        "list_tables",
        Group::Tables,
        false,
        false,
        "List an org's tables.",
        schema_of::<tables::ListTables>,
        tables::list_tables,
    ),
    row(
        "describe_table",
        Group::Tables,
        false,
        false,
        "Describe a table: columns, types, operators and capabilities. Call it before writing rows.",
        schema_of::<tables::DescribeTable>,
        tables::describe_table,
    ),
    row(
        "read_rows",
        Group::Tables,
        false,
        false,
        "Read rows. `query` is the REST query string without `?`, for example `qty=gt.2&order=id`.",
        schema_of::<tables::ReadRows>,
        tables::read_rows,
    ),
    row(
        "insert_rows",
        Group::Tables,
        true,
        false,
        "Insert one row or an array of rows. A timestamp value is an ISO 8601 date-time or integer microseconds since 1970.",
        schema_of::<tables::WriteRows>,
        tables::insert_rows,
    ),
    row(
        "upsert_rows",
        Group::Tables,
        true,
        true,
        "Insert rows, merging into rows that already exist. A timestamp value is an ISO 8601 date-time or integer microseconds since 1970.",
        schema_of::<tables::WriteRows>,
        tables::upsert_rows,
    ),
    row(
        "update_rows",
        Group::Tables,
        true,
        true,
        "Update the rows `query` selects with the values in `set`.",
        schema_of::<tables::UpdateRows>,
        tables::update_rows,
    ),
    row(
        "delete_rows",
        Group::Tables,
        true,
        true,
        "Delete the rows `query` selects.",
        schema_of::<tables::DeleteRows>,
        tables::delete_rows,
    ),
    row(
        "run_sql",
        Group::Tables,
        false,
        false,
        "Run one read-only SQL statement.",
        schema_of::<tables::RunSql>,
        tables::run_sql,
    ),
    row(
        "explain_sql",
        Group::Tables,
        false,
        false,
        "Show the query plan of one read-only SELECT without running it. Operational tables only; a statement over a Lake table is refused.",
        schema_of::<tables::ExplainSql>,
        tables::explain_sql,
    ),
    row(
        "list_functions",
        Group::Tables,
        false,
        false,
        "List the org functions you may call now, with their arguments and volatility.",
        schema_of::<tables::ListFunctions>,
        tables::list_functions,
    ),
    row(
        "call_function",
        Group::Tables,
        true,
        true,
        "Call an org function. It may write: the server cannot tell whether the function is volatile. Send `idempotency_key` to retry a call safely.",
        schema_of::<tables::CallFunction>,
        tables::call_function,
    ),
    row(
        "list_schedules",
        Group::Tables,
        false,
        false,
        "List the org's schedules and pipelines: cadence or watched tables, next time, skipped slots and last run. Needs org admin or `writer` on the org.",
        schema_of::<orgs::OrgInput>,
        runs::list_schedules,
    ),
    row(
        "list_runs",
        Group::Tables,
        false,
        false,
        "List function and pipeline runs, newest first, 100 a page unless `limit` says otherwise. Needs org admin or `writer` on the org.",
        schema_of::<runs::ListRuns>,
        runs::list_runs,
    ),
    row(
        "get_run",
        Group::Tables,
        false,
        false,
        "Read one run: a function run's attempts, arguments and error, or each view of a pipeline run.",
        schema_of::<runs::RunId>,
        runs::get_run,
    ),
    row(
        "cancel_run",
        Group::Tables,
        true,
        true,
        "Cancel a pending run. A run in any other status answers 409.",
        schema_of::<runs::RunId>,
        runs::cancel_run,
    ),
    row(
        "declare_table",
        Group::Schema,
        true,
        false,
        "Add one new table to an agent_ dataset. You need the creator right on that dataset, or on the org, unless you are an org admin. By default this is a dry run that answers the plan; send dry_run false to create it. Refused unless the plan creates only this table.",
        schema_of::<tables::DeclareTable>,
        tables::declare_table,
    ),
    row(
        "list_connectors",
        Group::Tables,
        false,
        false,
        "List the connectors a source can use: each one's settings schema, scope fields, fixed table shape if any, and whether you hold an allowance for it.",
        schema_of::<sources::ListConnectors>,
        sources::list_connectors,
    ),
    row(
        "list_sources",
        Group::Tables,
        false,
        false,
        "List the connector sources you may read, with each one's id, table, state and last run.",
        schema_of::<sources::ListSources>,
        sources::list_sources,
    ),
    row(
        "get_source",
        Group::Tables,
        false,
        false,
        "Read one connector source by name: settings, table, schedule, state, last run, creator and allowance.",
        schema_of::<sources::NamedSource>,
        sources::get_source,
    ),
    row(
        "preview_source",
        Group::Tables,
        false,
        false,
        "Preview what a connector would load with these settings: columns, key and at most 10 rows. Nothing is stored. An API key needs an allowance a person gave it.",
        schema_of::<sources::PreviewSource>,
        sources::preview_source,
    ),
    row(
        "create_source",
        Group::Sources,
        true,
        false,
        "Create a connector source. It creates its table and an errors table in the dataset, where you need the creator right. An API key needs an allowance a person gave it; a person sets allowances in the console. Sending the same name and body again answers the existing source, so a timed-out create is safe to retry.",
        schema_of::<sources::CreateSource>,
        sources::create_source,
    ),
    row(
        "update_source",
        Group::Sources,
        true,
        true,
        "Change a connector source's settings, schedule or allowance. Fields you leave out stay as they are.",
        schema_of::<sources::UpdateSource>,
        sources::update_source,
    ),
    row(
        "delete_source",
        Group::Sources,
        true,
        true,
        "Delete a connector source. Its tables stay, with the rows already loaded.",
        schema_of::<sources::NamedSource>,
        sources::delete_source,
    ),
    row(
        "run_source",
        Group::Sources,
        true,
        true,
        "Start a run of a connector source now. Answers the run id; outcomes land in the source's errors table.",
        schema_of::<sources::NamedSource>,
        sources::run_source,
    ),
    row(
        "list_files",
        Group::Files,
        false,
        false,
        "List files and folders under a prefix.",
        schema_of::<files::ListFiles>,
        files::list_files,
    ),
    row(
        "download_file",
        Group::Files,
        false,
        false,
        "Download a file. Small text or binary comes back inline; a large file comes back as a presigned URL.",
        schema_of::<files::DownloadFile>,
        files::download_file,
    ),
    row(
        "upload_file",
        Group::Files,
        true,
        false,
        "Upload a file. Send `content_base64` to move it inline, or `size` and `sha256` to get a presigned URL.",
        schema_of::<files::UploadFile>,
        files::upload_file,
    ),
    row(
        "register_upload",
        Group::Files,
        true,
        false,
        "Register an upload whose bytes you sent to the presigned URL.",
        schema_of::<files::RegisterUpload>,
        files::register_upload,
    ),
    row(
        "delete_file",
        Group::Files,
        true,
        true,
        "Delete a file.",
        schema_of::<files::DeleteFile>,
        files::delete_file,
    ),
    row(
        "retire_table",
        Group::Destructive,
        true,
        true,
        "Retire a table. Read `table_id` from get_org_state.",
        schema_of::<destructive::TableAction>,
        destructive::retire_table,
    ),
    row(
        "purge_table",
        Group::Destructive,
        true,
        true,
        "Purge a retired table's data. Read `table_id` from get_org_state.",
        schema_of::<destructive::TableAction>,
        destructive::purge_table,
    ),
    row(
        "delete_org",
        Group::Destructive,
        true,
        true,
        "Delete an org.",
        schema_of::<orgs::OrgInput>,
        destructive::delete_org,
    ),
    row(
        "destroy_org",
        Group::Destructive,
        true,
        true,
        "Destroy an org and its data.",
        schema_of::<orgs::OrgInput>,
        destructive::destroy_org,
    ),
];

/// Rows the hosted server never offers. The Table API refuses a delegated token on the org-config
/// plan, state and apply routes (P13.6 D7, spec AM-4), so the hosted catalog drops them rather
/// than list tools that always answer 403 (P16.3 F1, gate G2); the stdio server keeps them.
/// `declare_table` stays: a delegated person declares with their own `creator` right (P16.3 A6).
/// The run routes refuse a delegated token too (P12.46 SA10, the rule of P21.1 D7).
pub const NOT_HOSTED: &[&str] = &[
    "plan_org_config",
    "get_org_state",
    "apply_org_config",
    "list_schedules",
    "list_runs",
    "get_run",
    "cancel_run",
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosted_exclusions_name_catalog_rows() {
        for name in NOT_HOSTED {
            assert!(TOOLS.iter().any(|t| t.name == *name), "{name}");
        }
    }

    #[test]
    fn v11_the_catalog_is_the_closed_tool_set() {
        let names: Vec<&str> = TOOLS.iter().map(|t| t.name).collect();
        assert_eq!(
            names,
            [
                "list_orgs",
                "get_org_document_schema",
                "get_org_config",
                "plan_org_config",
                "get_org_state",
                "apply_org_config",
                "whoami",
                "list_tables",
                "describe_table",
                "read_rows",
                "insert_rows",
                "upsert_rows",
                "update_rows",
                "delete_rows",
                "run_sql",
                "explain_sql",
                "list_functions",
                "call_function",
                "list_schedules",
                "list_runs",
                "get_run",
                "cancel_run",
                "declare_table",
                "list_connectors",
                "list_sources",
                "get_source",
                "preview_source",
                "create_source",
                "update_source",
                "delete_source",
                "run_source",
                "list_files",
                "download_file",
                "upload_file",
                "register_upload",
                "delete_file",
                "retire_table",
                "purge_table",
                "delete_org",
                "destroy_org",
            ]
        );
    }

    #[test]
    fn v10_write_rows_carry_an_explicit_destructive_hint() {
        let additive = [
            "insert_rows",
            "declare_table",
            "create_source",
            "upload_file",
            "register_upload",
        ];
        for tool in crate::surface::Surface::new(&crate::surface::all_flags()).tools() {
            let row = TOOLS.iter().find(|t| t.name == tool.name).unwrap();
            let hints = tool.annotations.as_ref().expect("annotations");
            if row.writes {
                assert_eq!(hints.read_only_hint, Some(false), "{}", row.name);
                assert_eq!(
                    hints.destructive_hint,
                    Some(!additive.contains(&row.name)),
                    "{}",
                    row.name
                );
            } else {
                assert_eq!(hints.read_only_hint, Some(true), "{}", row.name);
            }
        }
    }
}
