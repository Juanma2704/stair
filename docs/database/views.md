# Views

A view is a saved query that you read like a table. In Stair a view stores its result, so reading it
is fast however heavy the query is. These are **materialized views**.

## Declare one

Say you have `orders` and want the total per customer.

::: code-group

```ts [TypeScript]
import { every, materializedView, pipeline } from "stairlabs/declare";
import { orders } from "./tables";

export const spentByCustomer = materializedView("spent_by_customer", {
  tables: [orders],
  body: (_run, db) =>
    db
      .selectFrom("orders")
      .select((eb) => ["customer", eb.cast<number>(eb.fn.sum("total"), "double precision").as("spent")])
      .groupBy("customer"),
});

export const spending = pipeline([spentByCustomer]);
export const spendingHourly = every("1h", spending);
```

```json [Project document]
{
  "materialized_views": [
    {
      "name": "spent_by_customer",
      "columns": [
        { "name": "customer", "type": "text" },
        { "name": "spent",    "type": "double precision" }
      ],
      "query": "select customer, sum(total) as spent from orders group by customer"
    }
  ],
  "pipelines": [
    { "name": "spending", "views": ["spent_by_customer"], "refresh": { "every": "1h" } }
  ]
}
```

:::

Views need [analytical tables](/guides/lake) on. To read an operational table, as here, also turn on
[change capture](/database/replication).

Read it like any table:

```sh
stair query "select * from spent_by_customer order by spent desc limit 10"
```

## When to use a view

- **Simplicity.** A long join becomes one name.
- **Consistency.** Change the query once, and every reader gets the new rule.
- **Organization.** A good name says what the numbers mean.
- **Speed.** Heavy work runs once per refresh, not once per read.

A view can show totals to someone who has no right to read the rows behind them. Choose its columns
with that in mind.

## Refresh

A view belongs to one pipeline, which says when to refresh it:

| `refresh` | Runs |
|---|---|
| `{ "every": "1h" }` | On the clock |
| `{ "on_change": ["orders"] }` | After a table changes, at most once a minute |

Readers see the old result or the new one, never a mix. A refresh that fails keeps the last good
rows.

## View or live query?

| Use a view when | Query the tables when |
|---|---|
| The query is slow over large data | The answer must include the last write |
| A result a few minutes old is fine | The query is small and uses an index |
| Many people read the same numbers | Each caller asks something different |

## Edit the result

A view is read-only. When people need to correct or annotate its rows, fill a
[synced table](/guides/synced-tables) from it.

## Next

- [Schedules and pipelines](/guides/pipelines)
- [Synced tables](/guides/synced-tables)
