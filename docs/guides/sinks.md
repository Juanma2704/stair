# Copy tables out

::: info Enterprise edition
Sinks need the [enterprise edition](/enterprise/). The open edition refuses a document that has a
`sinks` entry:

```text
sink `reporting`: sinks are a Stair enterprise feature; remove the `sinks` entry to apply on this server
```
:::

A **sink** keeps a copy of chosen tables somewhere else, such as a reporting database. You declare it
in the project document, and a worker keeps it up to date.

## Postgres, TimescaleDB and Supabase

```json
{
  "sinks": {
    "reporting": {
      "type": "postgresql",
      "host": "reports.internal",
      "port": 5432,
      "user": "stair_sink",
      "password": "reporting-db-password",
      "database": "reports",
      "schema": "public",
      "ssl_mode": "required",
      "exports": ["orders"]
    }
  }
}
```

With the CLI, `stair config add sink reporting --spec - < sink.json`, then `stair config diff` and `stair config apply`.

| Field | Meaning |
|---|---|
| `type` | `postgresql`, `timescaledb` or `supabase` |
| `password` | The **name** of a secret, never the password |
| `ssl_mode` | `disabled` (default), `preferred`, `required`, `verify-ca` or `verify-full` |
| `exports` | The operational and analytical tables to copy |

Put the secret in the worker's `$STAIR_SECRETS_DIR/orgs/<org>/<name>`. One project cannot read
another's secrets.

Exporting an operational table needs [change capture](/guides/lake#copy-your-operational-tables).

A sink's host must be listed in `STAIR_SINK_ALLOW` if it is a private network address.

## Webhooks

A `webhook` sink posts signed batches of a table's changes to [the integration layer](/enterprise/connectors#integrations),
which can turn them into Gmail messages or Google Drive files.

```json
{ "sinks": { "notify": { "type": "webhook", "exports": ["alerts"] } } }
```

It takes no connection fields: the server's `STAIR_INTEGRATIONS_URL` says where it goes. An optional
`fields` object maps table columns to what is delivered.

See [Webhooks](/database/webhooks) for what is sent.

## On a server without sinks

A project that had sinks before its server became the open edition keeps them in its stored
document. Until they are removed, every plan, apply and deploy of that project is refused, and no
sink runs. Queries and writes keep working.

A project admin removes them. A [deploy key](/guides/security#deploy-keys) cannot.

```sh
stair config pull
stair config remove sink reporting   # once for each sink
stair config apply
```

Removing a sink, or leaving it in place, deletes neither its saved progress nor the destination
tables.

## After a long pause

Stair keeps about five days of a table's changes. A sink that was stopped for longer (no enterprise
server, or removed and added again under the same name) may find that the changes it still needs are
gone:

- A database sink **empties its destination table and copies the table again**.
- A `webhook` sink **stops** and reports `log: ...`. The missed changes are not sent. To start again
  from the present, give the entry a new name.
