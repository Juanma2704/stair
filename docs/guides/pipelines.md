# Schedules and pipelines

Stair can run work for you, on a clock or when data changes.

| You want to | Declare |
|---|---|
| Call a function every night | A **schedule** |
| Keep a summary of your data fresh | A **materialized view** in a **pipeline** |
| Run one function later | [`run_later`](/guides/functions#run-something-later) |

With the CLI, `stair config add schedule`, `materialized-view` or `pipeline` puts one in the project
document, and `stair config apply` creates it. See [CLI](/reference/cli#edit-offline).

## Schedules

A schedule calls one `volatile` function with fixed arguments.

::: code-group

```ts [TypeScript]
export const closeStaleNightly = every("1d", closeStaleOrders, {
  offset: "3h",
  args: { older_than_days: 30 },
});
```

```json [Project document]
{
  "schedules": [
    {
      "name": "nightly_cleanup",
      "every": "24h",
      "offset": "3h",
      "call": { "function": "close_stale_orders", "args": { "older_than_days": 30 } }
    }
  ]
}
```

:::

- `every` is a number and `ms`, `s`, `m`, `h` or `d`. The smallest is one minute.
- Times are in UTC. `24h` with an offset of `3h` is 03:00 every day.
- If the previous run is still pending, the new time is skipped.
- After downtime, a schedule runs once for the latest time it missed.

## Materialized views

A materialized view holds the result of one query, as an analytical table that nobody can write to.
A pipeline says when to refresh it.

```json
{
  "materialized_views": [
    {
      "name": "clicks_per_user",
      "columns": [
        { "name": "user_id", "type": "bigint" },
        { "name": "clicks",  "type": "bigint" }
      ],
      "query": "select user_id, count(*) as clicks from clicks group by user_id"
    }
  ],
  "pipelines": [
    { "name": "click_stats", "views": ["clicks_per_user"], "refresh": { "on_change": ["clicks"] } }
  ]
}
```

| `refresh` | Runs |
|---|---|
| `{ "every": "1h", "offset": "5m" }` | On the clock |
| `{ "on_change": ["clicks"] }` | After one of these tables changes, at most once a minute |

Every view is in exactly one pipeline. Put views that must agree in the same one.

A view needs analytical tables to be on. It may read analytical tables, other views, and operational
tables when [change capture](/guides/lake#copy-your-operational-tables) is on. It cannot read synced
tables or stream tables.

Queries run in DataFusion, not Postgres. `$run.time` is the run's time, so "the last 30 days" is
`at >= $run.time - interval '30 days'`.

### A refresh

- Replaces the whole view with the new result. Readers see the old rows or the new, never a mix.
- Also runs once after you add or edit a view.
- That fails keeps the last good rows. Each view gets three tries.

A new write usually shows up in an `on_change` view within about two minutes.

### Remove a view

A view you take out of the document is **retired**: its rows stay readable. A project admin deletes it
with `POST /v1/orgs/{org}/materialized-views/{name}/purge`.

## Whose rights a run has

Scheduled and delayed runs use the app's **runtime key**, never a person's rights. A project admin
sets it, and `stair init` does so for you:

```http
PUT /v1/orgs/{org}/app
{ "app": "shop", "production": false, "runtime": "service:shop-runtime" }
```

With sign-in on, a document with schedules or `run_later` is refused until the project has one.

::: warning
Whoever can apply a document can add a schedule that writes, including a
[deploy key](/guides/security#deploy-keys).
:::

## Watch your runs

```sh
stair schedules
stair runs list --status failed
stair runs get <id>
stair runs cancel <id>          # pending runs only
```

The same is at `GET /v1/orgs/{org}/schedules` and `/runs`, and in the MCP tools `list_schedules`,
`list_runs`, `get_run` and `cancel_run`. You need `writer` or admin rights on the project.

| Status | Meaning |
|---|---|
| `pending` | Waiting |
| `running` | A pipeline in progress |
| `success` | Done. A function's writes and this status commit together, once |
| `failed` | Stopped with an error |
| `refused` | The runtime key may not call the function |
| `canceled` | Canceled by a person or an apply |

A function run that hits a passing error, such as a deadlock or a timeout, is tried up to 10 times.
Finished runs are kept for 7 days.

## Limits

| Limit | Value |
|---|---|
| Smallest `every` | 1 minute |
| Runs one call may start with `run_later` | 1,000 |
| How far ahead `run_later` reaches | 1 year |
| Arguments of one run | 64 KiB |
| Time per statement of a function | 5 seconds |
| Memory for a project's view queries | 512 MB (`STAIR_BATCH_MEM_BYTES`) |

## Streams

`stream.workflows` turns Kafka or PgLog streams into Postgres tables. A `parse` entry writes a
stream's fields as columns. To aggregate them, use a materialized view.

## Coming from batch workflows

This version refuses `batch` and stream query tables, and does not upgrade an install that has them.
You must reset it: drop the catalog database and the project databases, and empty the analytical
storage. **A reset deletes all data.** Then write each workflow as a pipeline and each output as a
view.
