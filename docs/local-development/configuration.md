# Managing configuration

Stair is configured in a few places. Each has one job.

| Where | Holds | Used by |
|---|---|---|
| The project document | Tables, functions, schedules, views, sinks and settings | `stair config apply`, `stair deploy` |
| `stair.json` | An app's name, folder and production project | `npx stair` |
| `~/.config/stair/profiles.toml` | Your sign-ins | The `stair` CLI |
| Environment variables and secret files | How the server runs | `stair-server` |

## The project document

```json
{
  "settings": { "cdc": true },
  "tables": {
    "orders": {
      "kind": "operational",
      "key": ["id"],
      "columns": [ { "name": "id", "type": "bigint", "nullable": false } ]
    }
  }
}
```

Every key is listed in [Project document](/guides/org-documents). With TypeScript, the same document
is generated from your `stair/` folder.

## `stair.json`

```json
{ "app": "shop", "folder": "stair", "org": "<production project id>" }
```

`stair init` writes it. It holds no secret, so commit it.

## Use secrets in the project document

A document names a secret; it never holds the value. This example is a [sink](/guides/sinks), which
needs the [enterprise edition](/enterprise/).

```json
{ "sinks": { "reporting": { "type": "postgresql", "password": "reporting-db-password",
  "host": "reports.internal", "port": 5432, "user": "stair_sink", "database": "reports",
  "schema": "public", "exports": ["orders"] } } }
```

The worker reads the value from a file it alone can see:

```text
$STAIR_SECRETS_DIR/orgs/<project id>/reporting-db-password
```

## Server settings

Set them in the environment. A secret is read from a variable with its exact name, or from a file in
`STAIR_SECRETS_DIR`.

```sh
stair-server check-config    # prints what is in effect, and each problem
```

See [Configuration](/reference/configuration) for every setting.

## Keep secrets out of Git

Add `.env` and `.stair/dev.json` to `.gitignore`. Keep server secret files outside the repository,
or in an ignored folder.

## Next

- [Self-hosted keys](/self-hosting/keys)
- [API keys and tokens](/guides/api-keys)
