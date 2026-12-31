# Define your tables

The project document lists what a project should have. You edit it, read the plan, then apply it.
Stair creates the databases, roles, tables and functions to match.

With TypeScript you do not write this file by hand: [`stair deploy`](/guides/sdk-deploy) generates
it from your code.

## A small document

```json
{
  "tables": {
    "orders": {
      "kind": "operational",
      "key": ["id"],
      "columns": [
        { "name": "id",         "type": "bigint", "nullable": false },
        { "name": "customer",   "type": "text" },
        { "name": "status",     "type": "text" },
        { "name": "total",      "type": "double precision" },
        { "name": "created_at", "type": "timestamptz" }
      ],
      "indexes": [ { "columns": ["customer"] } ]
    }
  },
  "functions": [
    {
      "name": "open_orders_for",
      "params": [ { "name": "who", "type": "text" } ],
      "returns": "setof orders",
      "volatility": "stable",
      "sql": "select * from orders where customer = who and status = 'open'"
    }
  ]
}
```

## What can go in it

| Key | What it holds | Guide |
|---|---|---|
| `tables` | Tables by name | This page |
| `functions` | Named SQL actions | [Functions](/guides/functions) |
| `schedules` | Clocks that call functions | [Schedules and pipelines](/guides/pipelines) |
| `materialized_views` | Tables that hold the result of a query | [Schedules and pipelines](/guides/pipelines) |
| `pipelines` | When to refresh those views | [Schedules and pipelines](/guides/pipelines) |
| `sinks` | Other places that get a copy of tables. [Enterprise edition](/enterprise/) | [Copy tables out](/guides/sinks) |
| `retire` | Tables to take out of use | [Below](#remove-a-table) |
| `settings` | Project switches: `cdc` and `traces` | [Below](#settings) |
| `sources`, `stream` | Kafka and PgLog streams, partly built | [Schedules and pipelines](/guides/pipelines#streams) |

Unknown keys are refused. `GET /v1/org-document/schema` returns the full JSON Schema.

## Tables

Each entry under `tables` has a name (its label) and these fields:

| Field | For | Meaning |
|---|---|---|
| `kind` | all | `operational` (Postgres) or `lake` ([analytical](/guides/lake)) |
| `columns` | all | In order. Each has `name`, `type` and `nullable` (default `true`) |
| `key` | all | The columns that identify a row |
| `dataset` | all | A group of tables that grants can name. Default `default` |
| `indexes` | operational | Each has `columns` and an optional `where` for a partial index |
| `write` | lake | `upsert` (default, needs a `key`) or `append_only` (no `key`) |
| `partition` | lake | The column the data is partitioned by |
| `from` | operational | Makes a [synced table](/guides/synced-tables) from a view |
| `moveEdits` | with `from` | Moves edits from a renamed column, as `{"old": "new"}` |

Column types: `integer`, `bigint`, `double precision`, `text`, `varchar`, `boolean`, `timestamp`,
`timestamptz` and `bytea`.

## Plan and apply

With the [CLI](/reference/cli), you edit a local copy of the document and nothing is sent until you
apply.

```sh
stair link acme        # choose the project and pull its document
stair config add table orders --spec - < orders.json
stair config diff                       # what would change
stair config apply                      # shows the plan again and asks before it changes anything
```

For a project that does not exist yet, skip `link`: set `STAIR_PROJECT=acme`, then use `config add`,
`config diff --new` and `config apply --new`. Creating a project needs superadmin rights.

Over HTTP:

| Request | Does |
|---|---|
| `GET /v1/orgs/{org}/config` | The stored document. Its revision is in the `ETag` |
| `POST /v1/orgs/{org}/plan` | The plan for a document |
| `PUT /v1/orgs/{org}/config` | Apply. Send `If-Match: <revision>` |
| `GET /v1/orgs/{org}/state` | What has been created so far, with table ids |

If someone else applied since you pulled, your apply is refused and nothing changes.

An apply that takes too long answers `504`. It keeps running. Send the same apply again and it
carries on.

## Change a table

Adding a column or an index is a normal apply. Stair may refuse other changes to an existing table,
such as a new column type. The plan says so before you apply.

Stair never drops an index, and it never waits in a lock queue: if a table stays busy past the
deadline, the apply ends without changing it. Send it again.

## Remove a table

A document that leaves out a live table is refused. To take a table out of use, say so by name and
id:

```sh
stair tables retire acme old_orders <table_id>
```

or list it in the document:

```json
{ "retire": [ { "label": "old_orders", "table_id": "<table_id>" } ] }
```

The table id is in the project's state (`stair config list`). Retiring keeps the rows. To delete them for
good, purge the retired table:

```sh
stair tables purge acme old_orders <table_id> --yes
```

## Settings

```json
{ "settings": { "cdc": true, "traces": {} } }
```

| Setting | Turns on |
|---|---|
| `cdc` | Change capture: each operational table gets an [analytical copy](/guides/lake#copy-your-operational-tables) |
| `traces` | Read and write entries in the [execution log](/guides/logs#trace-an-agent-run) for traced requests |

Both are off when left out.
