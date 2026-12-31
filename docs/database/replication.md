# Replication

Stair can keep copies of your tables: an analytical copy for heavy queries and, in the
[enterprise edition](/enterprise/), copies in other databases. It copies what is there, then follows the changes.

## Before you start

| To copy | You need |
|---|---|
| Operational tables into analytical tables | [Analytical tables](/guides/lake) on, and [Postgres set up for change capture](/guides/postgres#change-capture) |
| A table into another database | An analytical table, or change capture on; and a secret for the password |

Replication uses replication slots, connections and storage on your Postgres.

## Analytical copy

One setting copies every operational table:

```json
{ "settings": { "cdc": true } }
```

Your analysis then reads the copy, not your app's database. The copy follows deletes, so it is not a
backup.

## Copy to another database

::: info Enterprise edition
Copies to another database are [sinks](/guides/sinks), which need the [enterprise edition](/enterprise/).
:::

Copies go to PostgreSQL, TimescaleDB or Supabase.

### 1. Prepare the destination

Create a database and a user that may create tables. Do not create the tables: Stair does.

### 2. Save the password

On the worker:

```text
$STAIR_SECRETS_DIR/orgs/<project id>/reporting-db-password
```

### 3. Declare the sink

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

List a private network host in `STAIR_SINK_ALLOW`.

### 4. Apply and check

```sh
stair config diff
stair config apply
stair config list sink
```

| Field | Meaning |
|---|---|
| `type` | `postgresql`, `timescaledb` or `supabase` |
| `password` | The **name** of a secret |
| `ssl_mode` | `disabled` (default), `preferred`, `required`, `verify-ca` or `verify-full` |
| `exports` | The tables to copy |

## Manage a copy

| To | Do |
|---|---|
| Add a table | Add it to `exports` and apply |
| Stop copying a table | Remove it from `exports` |
| Pause the sink | Set `exports` to `[]` |

## Change the source table

A new column that may be empty is carried to the destination.

## Rules

- A destination table with the same name that Stair did not create stops the copy.
- A change that cannot be written stops that copy; it is not skipped.
- Copies are made of operational and analytical tables.

## Next

- [Monitor replication](/database/replication-monitoring)
- [Webhooks](/database/webhooks)
