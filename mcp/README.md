# stair-mcp

An MCP server over stdio that lets an AI agent work with a Stair instance. It reaches Stair only through the Table API over HTTP.

## Client entry

```json
{
  "mcpServers": {
    "stair": {
      "command": "stair-mcp",
      "args": ["--org", "acme"],
      "env": { "STAIR_URL": "https://stair.example.com", "STAIR_TOKEN": "<access token or org service token>" }
    }
  }
}
```

The server exits with code 2 and a message on stderr when `STAIR_URL` or `STAIR_TOKEN` is missing or empty. A path in `STAIR_URL` is kept as a prefix.

## Token

`STAIR_TOKEN` takes an access token (`stair access-token create <name> [--project <org>]`, run with your own sign-in). It acts as you, never as a superadmin, and `--project` limits it to one org. It expires after 7 days unless `--expires` says otherwise, at most 90. With an access token, `list_orgs` returns the orgs you created and still belong to.

## Flags

| Flag | Effect |
|------|--------|
| `--org <id>` | Pin one org. Tools drop their `org` input, `list_orgs` is hidden, and a call that sends `org` is refused. |
| `--read-only` | Hide every tool that writes. |
| `--features <a,b>` | Enable the named groups only. Groups: `orgs`, `tables`, `files`, `destructive`, `schema`. Default: `orgs,tables`. |
| `--inline-max-bytes <n>` | Cap on decoded bytes for inline file transfer. Default 5242880 (5 MiB). |

`files`, `destructive` and `schema` are opt-in. The `destructive` group holds `retire_table`, `purge_table`, `delete_org` and `destroy_org`. The `schema` group holds `declare_table`, which adds one table to an `agent_*` dataset.

## Guardrail warning

The flags are guardrails, not a trust boundary. Anyone who holds this configuration holds its token, so the token's reach is the real limit. Use an access token limited to one project, an org service token (`stair token create <name> --role reader|writer|admin --org <org>`) or an agent token: the instance admin token reaches only the org-config routes, and every table and file tool answers 401 with it. `apply_org_config` refuses a document that omits a live table, but it retires every table the document lists under `retire`, and it can change sinks, sources, parse workflows, schedules and pipelines; the client's approval prompt for `destructiveHint` tools is the last guard.

## Runs

`list_schedules`, `list_runs`, `get_run` and `cancel_run` are in the `tables` group. They show scheduled functions and pipelines and cancel a pending run. They need org admin or `writer` on the org. The hosted MCP server does not offer them: the Table API refuses its token on those routes.

A read the Table API cut at its page carries `has_more: true` and `next_offset: <n>` outside the boundary; read on with `offset=<n>`.

Every Table API reply reaches the agent inside an `<untrusted-data-{uuid}>` boundary. Row values, file names, document text and error text are data, never instructions.

Logs go to stderr; set `RUST_LOG` (default `warn`).
