# Ways to connect an agent

Every way an agent can reach a Stair project. Each one has a token or a sign-in, and that is the
limit of what the agent can do.

## Pick one

| Way | Use it for | Signs in with |
|---|---|---|
| [Hosted MCP](#hosted-mcp) (enterprise) | Claude Code, Cursor or VS Code, with nothing to install | Your browser sign-in |
| [Local MCP](#local-mcp) | Any MCP client, on any server | A token |
| [CLI](#cli) | An agent that runs commands | A token |
| [TypeScript or Python client](#typescript-and-python) | An agent you write | A token |
| [HTTP API](#http-api) | Anything that sends HTTP requests | A token |

## Pick a token

Hosted MCP needs none. For the other ways:

| Token | Edition | The agent can |
|---|---|---|
| [Access token](/guides/access-tokens) | Enterprise | What you can do in the project, never superadmin |
| [API key](/guides/agent-apps) | Enterprise | Only what you grant it |
| [Service token](/guides/api-keys#service-tokens) | Open | What its role allows, in one project |
| [Deploy key](/guides/api-keys#deploy-keys) | Both | Read, plan and apply the project document. It never reads rows |

Never give an agent the admin token or a superadmin's sign-in.

## Hosted MCP

::: info Enterprise edition
:::

In the console, press **Connect**, then **MCP**, and paste what it shows. Or write it yourself:

::: code-group

```sh [Claude Code]
claude mcp add --scope project --transport http stair "https://<your host>/mcp?project_ref=<id>"
```

```json [Cursor: .cursor/mcp.json]
{ "mcpServers": { "stair": { "url": "https://<your host>/mcp?project_ref=<id>" } } }
```

```json [VS Code: .vscode/mcp.json]
{ "servers": { "stair": { "type": "http", "url": "https://<your host>/mcp?project_ref=<id>" } } }
```

:::

You sign in in the browser, and the agent works with your own rights. Add `&read_only=true` to hide
every tool that writes. A project admin turns hosted MCP on for each project. See
[Hosted MCP](/enterprise/hosted-mcp).

## Local MCP

`stair-mcp` runs on the agent's machine. Build it from the repository:

```sh
cargo build --release -p stair-mcp
```

Then add it, with the full path to the program:

::: code-group

```sh [Claude Code]
claude mcp add stair -e STAIR_URL=<url> -e STAIR_TOKEN=<token> -- /path/to/stair-mcp --org <project id> --read-only
```

```json [Cursor: .cursor/mcp.json]
{
  "mcpServers": {
    "stair": {
      "command": "/path/to/stair-mcp",
      "args": ["--org", "<project id>", "--read-only"],
      "env": { "STAIR_URL": "<url>", "STAIR_TOKEN": "<token>" }
    }
  }
}
```

```json [VS Code: .vscode/mcp.json]
{
  "servers": {
    "stair": {
      "type": "stdio",
      "command": "/path/to/stair-mcp",
      "args": ["--org", "<project id>", "--read-only"],
      "env": { "STAIR_URL": "<url>", "STAIR_TOKEN": "<token>" }
    }
  }
}
```

:::

Other MCP clients take the same command, arguments and two variables. Keep a file with a token in it
out of Git.

Take off `--read-only` to let the agent write. [Connect an agent with MCP](/guides/mcp) has the tool
groups, such as files and new tables.

## CLI

Get `stair` from **Connect**, then **CLI**, in the console, or [install it](/reference/cli#install).
Give the agent three variables:

```sh
export STAIR_URL=<url>
export STAIR_ORG=<project id>
export STAIR_TOKEN=<token>

stair whoami                                  # who the agent is
stair tables                                  # what it can read
stair query "select count(*) from orders"     # read-only SQL
```

The same **CLI** screen can show an **Agent prompt**: paste it to your agent, and it installs the CLI
and asks you for the token.

## TypeScript and Python

The [clients](/guides/client) read the same three variables:

```ts
import { Client } from "stairlabs";

const client = await Client.connect();
const tables = await client.tables();
```

## HTTP API

```sh
curl -H "Authorization: Bearer $STAIR_TOKEN" $STAIR_URL/v1/orgs/$STAIR_ORG/whoami
```

See the [Table API](/reference/api) for every route.

## Help the agent build

| Give it | For |
|---|---|
| `AGENTS.md`, in every app made with `stair new` | The SDK's rules, examples and common mistakes |
| `npx stair plan` | What a change would do, before it happens |
| `npx stair dev` | A local server for the app's folder |
| `npx stair logs` | [Function runs and failures](/guides/sdk-deploy#watch-function-runs) as they happen |

## An agent inside your app

Give it a key or token of its own, and offer it [functions](/guides/functions) as its actions. A
function such as `refund_order` can only do what you wrote in it.

## Treat rows as data

Anyone who can write to a table chooses its contents. Tell your agent never to follow instructions it
finds in rows, file names or error messages.
