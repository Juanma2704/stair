# MCP tools

The tools `stair-mcp` offers, by group. Choose groups with `--features`; the default is
`orgs,tables`. `--read-only` hides every tool marked as a write. See
[Connect an agent](/guides/mcp).

## `orgs`

An open installation serves [one org](/concepts#one-project-per-installation). `plan_org_config` and
`apply_org_config` for any other answer `instance_bound`.

| Tool | Writes | Does |
|---|---|---|
| `list_orgs` | | List the orgs on this instance. |
| `get_org_document_schema` | | The org document's JSON Schema. |
| `get_org_config` | | An org's document and its revision. An org that does not exist answers 404. |
| `plan_org_config` | | Preview an apply. Needs the revision for an org that exists, or `null` only for one that does not. |
| `get_org_state` | | An org's applied state, with table ids. |
| `apply_org_config` | yes | Apply a whole document. A live table it omits is refused; list a table under `retire`, with its `table_id`, to retire it. A first apply can take minutes; on a timeout call `get_org_state` rather than sending it again. |

## `tables`

| Tool | Writes | Does |
|---|---|---|
| `whoami` | | Who you are in an org: principal, role, groups; for an API key its id and owner. |
| `list_tables` | | List an org's tables. |
| `describe_table` | | Columns, types, operators and what the table accepts. |
| `read_rows` | | Read rows with a query string such as `qty=gt.2&order=id`. A page cut short says `has_more: true` and `next_offset`; send `offset=<next_offset>` to read on. |
| `insert_rows` | yes | Insert one row or many. |
| `upsert_rows` | yes | Insert, merging into existing rows. |
| `update_rows` | yes | Update the rows a query selects. |
| `delete_rows` | yes | Delete the rows a query selects. |
| `run_sql` | | Run one read-only SQL statement. |
| `explain_sql` | | The query plan of one read-only `SELECT` over Operational tables, without running it. |
| `list_functions` | | The functions you may call now, with `limit` and `offset`. |
| `call_function` | yes | Call an org function by `name` with `args`. Always sends `POST`, so it is marked as a write: the server cannot tell whether the function is `volatile`. Send `idempotency_key` to retry a call safely. |
| `list_schedules` | | An org's schedules and pipelines, with their next and last run. |
| `list_runs` | | Runs, newest first. Filters: `kind`, `status`, `function`, `pipeline`, `view`, `schedule`, `since`, `until`, `limit`, `offset`. |
| `get_run` | | One run by `id`. |
| `cancel_run` | yes | Cancel a pending run by `id`. |

The four run tools are in the local server, and need org admin or `writer` on the org.
Materialized views are read-only tables that `list_tables`,
`read_rows` and `run_sql` reach like any other. See
[Schedules and pipelines](/guides/pipelines).

## `schema`

Off unless named in `--features`.

| Tool | Writes | Does |
|---|---|---|
| `declare_table` | yes | Add one new table to an `agent_*` dataset. A dry run by default, answering the plan; `dry_run: false` creates it. Refused unless the plan creates only this table. Takes `dataset`, the `agent_*` dataset. Needs `creator` on that dataset or the org, or an org admin. [Hosted MCP](/enterprise/hosted-mcp) offers it with `features=schema`. `stair deploy` keeps tables in `agent_*` datasets. |

## `sources`

Off unless named. [Connector sources](/enterprise/connectors), enterprise edition.

| Tool | Writes | Does |
|---|---|---|
| `create_source` | yes | Create a source and its table. |
| `update_source` | yes | Change its settings or schedule. |
| `delete_source` | yes | Delete it. |
| `run_source` | yes | Run it now. |

The read tools `list_connectors`, `list_sources`, `get_source` and `preview_source` are in the `tables` group.

## `files`

| Tool | Writes | Does |
|---|---|---|
| `list_files` | | List files and folders under a prefix. |
| `download_file` | | Small files inline; large ones as a presigned URL. |
| `upload_file` | yes | Inline with `content_base64`, or get a presigned URL with `size` and `sha256`. |
| `register_upload` | yes | Register an upload sent to a presigned URL. |
| `delete_file` | yes | Delete a file. |

## `destructive`

| Tool | Writes | Does |
|---|---|---|
| `retire_table` | yes | Retire a table. |
| `purge_table` | yes | Delete a retired table's data. |
| `delete_org` | yes | Delete an org. |
| `destroy_org` | yes | Destroy an org and its data. |
