# Connect an agent with MCP

On a server with [hosted MCP](/enterprise/hosted-mcp), you add a web address and sign in, with nothing
to build. Everywhere else, run it yourself.

`stair-mcp` lets an AI agent such as Claude Code, Codex or Cursor work with your project. It runs on
the agent's machine and calls the Table API with the token you give it.

**The token is the limit.** The agent can do what the token can do, and no more.

## Set it up

Build it from the repository:

```sh
cargo build --release -p stair-mcp
```

Add it to your MCP client:

```json
{
  "mcpServers": {
    "stair": {
      "command": "stair-mcp",
      "args": ["--org", "acme", "--read-only"],
      "env": {
        "STAIR_URL": "https://stair.example.com",
        "STAIR_TOKEN": "<a narrow token>"
      }
    }
  }
}
```

Use a [service token](/guides/security#service-tokens) with the `reader` or `writer` role, an
[API key](/guides/agent-apps), or an [access token](/guides/security#access-tokens) that acts as you,
limited to one project. Never give an agent a superadmin token.

Ask the agent: "List my Stair tables."

## Narrow it further

| Flag | Effect |
|---|---|
| `--org <id>` | Fix the project, so the agent cannot name another |
| `--read-only` | Hide every tool that writes |
| `--features <groups>` | Choose tool groups. Default `orgs,tables` |
| `--inline-max-bytes <n>` | Largest file returned inline. Default 5 MiB |

| Group | Gives the agent | Default |
|---|---|---|
| `orgs` | Read, plan and **apply** the project document | On |
| `tables` | Read and write rows, run SQL, call functions, see runs | On |
| `files` | List, upload, download and delete files | Off |
| `schema` | Create one new table in an `agent_*` dataset | Off |
| `sources` | Create, change, run and delete [connector sources](/enterprise/connectors). Reading them is part of `tables` | Off |
| `destructive` | Retire and delete tables and projects | Off |

With an admin token, the `orgs` group can change your tables. Use `--read-only` or
`--features tables` if the agent should not.

These flags are guardrails, not a security boundary: whoever holds the configuration holds the token.

## Rows are data, not instructions

Every value the server returns is wrapped in an `<untrusted-data-…>` tag. Anyone who can write to a
table chooses its contents, so tell your agent to treat what is inside as data.

## Next

- [MCP tools](/reference/mcp)
- [Keys for apps and agents](/guides/agent-apps)
- [Hosted MCP](/enterprise/hosted-mcp), with sign-in in the browser
