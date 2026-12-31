# Database functions

A function is a named action written in SQL, such as `close_ticket`. It lives in your database, runs
as one transaction, and your app and agents call it by name.

## Functions or your server code?

| Put it in a function when | Keep it in your server when |
|---|---|
| A change has rules or touches several tables | It calls another service |
| Several apps or agents need the same action | It is about pages or sessions |
| An agent should do one thing and no more | It needs a library |

## Create a function

Write it in the console's **Functions** page, in the project document, in TypeScript, or with the CLI.

### A first function

::: code-group

```sh [CLI]
stair config add function hello_world "select 'hello world'" --returns '"text"' --volatility immutable
stair config apply
```

```ts [TypeScript]
import { c, query } from "stairlabs/declare";
import { orders } from "./tables";

export const openOrdersFor = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who, status: "open" }),
});
```

```json [Project document]
{
  "functions": [
    { "name": "hello_world", "returns": "text", "volatility": "immutable", "sql": "select 'hello world'" }
  ]
}
```

:::

| Field | Meaning |
|---|---|
| `name` | Unique in the project, at most 63 bytes |
| `params` | Each has `name`, `type` and an optional `default` |
| `returns` | A type, `void`, `setof <table>`, or `{ "table": [columns] }` |
| `volatility` | `volatile` (may write, the default), `stable` or `immutable` (read only) |
| `sql` | One or more statements separated by `;` |

In TypeScript, `query` makes a read-only function and `write` one that can change data. The export
name becomes the function name: `openOrdersFor` is `open_orders_for`.

### Call it

::: code-group

```ts [TypeScript]
const out = await client.function("open_orders_for").call({ who: "ada" });
```

```python [Python]
out = client.function("open_orders_for").call({"who": "ada"})
```

```sh [curl]
curl -X POST $STAIR_URL/v1/orgs/acme/functions/open_orders_for \
  -H "Authorization: Bearer $STAIR_TOKEN" -H 'Content-Type: application/json' \
  -d '{"who": "ada"}'
```

:::

A read-only function can also be called with `GET ...?who=ada`. Agents use the MCP tools
`list_functions` and `call_function`.

### Return rows

Return `setof <table>`, and callers can filter the result like a table:

```json
{
  "name": "open_orders_for",
  "params": [ { "name": "who", "type": "text" } ],
  "returns": "setof orders",
  "volatility": "stable",
  "sql": "select * from orders where customer = who and status = 'open'"
}
```

```http
GET /v1/orgs/acme/functions/open_orders_for?who=ada&total=gt.10&order=total.desc
```

### Pass parameters and write

::: code-group

```ts [TypeScript]
import { c, fail, write } from "stairlabs/declare";
import { tickets } from "./tables";

export const closeTicket = write({
  args: { ticket: c.bigint() },
  body: ({ ticket }) => [
    fail("ticket is not open", {
      unless: (eb) => eb.exists(eb
        .selectFrom("tickets")
        .select("id")
        .where("id", "=", ticket)
        .where("status", "=", "open")),
    }),
    tickets.update({ status: "closed" }).where({ id: ticket }),
  ],
});
```

```sh [CLI]
stair config add function close_ticket \
  "select stair_util.fail('ticket is not open') where not exists (select 1 from tickets where id = ticket and status = 'open'); update tickets set status = 'closed' where id = ticket" \
  --params '[{"name": "ticket", "type": "bigint"}]' --returns '"void"'
stair config apply
```

:::

A parameter cannot be called `select`, `order`, `limit`, `offset`, `and`, `or`, `not`, `on_conflict`
or `columns`: those words filter the result of a call.

## What a body may do

The apply checks every body before it changes anything.

- `SELECT`, `INSERT`, `UPDATE` and `DELETE` on operational and synced tables, by name.
- Writes only in a `volatile` function.
- Built-in SQL functions that Stair allows, plus `stair_util.fail` and `stair_util.run_later`.

## Stop a call

`stair_util.fail('out of stock')` (in TypeScript, `fail`) rolls back every write and answers `400`
with code `function_failed` and your message. The message must be a plain string.

Statements run at `READ COMMITTED`. To check a limit safely, write first and check after:

```sql
update stock set on_hand = on_hand - qty where sku = item;
select stair_util.fail('out of stock')
  where not coalesce((select on_hand >= 0 from stock where sku = item), false);
select * from stock where sku = item
```

## Run something later

A `volatile` function can start another one after its own call commits:

```sql
insert into orders (order_no, status) values (order_no, 'open');
select stair_util.run_later(
  'expire_order',
  jsonb_build_object('order_no', order_no),
  now() + interval '15 minutes'
)
```

In TypeScript, use [`runAfter` or `runAt`](/guides/sdk-deploy#run-a-function-later). The later run
uses the app's [runtime key](/guides/pipelines#whose-rights-a-run-has).

## Secure a function

A function runs with the **caller's** rights, not the author's. A `POST` with an `Idempotency-Key`
runs once, however often you retry it.

| Edition | Who may call |
|---|---|
| Open | `reader` calls `stable` and `immutable` functions; `writer` and `admin` call all |
| Enterprise | [Grants per function](/guides/access-control). A caller granted a function needs no rights on the tables it touches |

## Next

- [Schedules and pipelines](/guides/pipelines)
- [Access control](/guides/access-control)
