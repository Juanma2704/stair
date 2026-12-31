# Query from your code

The TypeScript and Python clients read and write tables, call functions and run SQL. They share one
core, so they retry and report errors the same way.

Use them on your server. Anyone who holds the token can do what it allows.

## Install

::: code-group

```sh [TypeScript]
npm install stairlabs     # Node 20.19+ or 22.12+, Bun or Deno
```

```sh [Python]
# Not on PyPI yet, and TestPyPI holds an older release.
# Build it from the repository (needs Rust and maturin).
cd sdk/python
python -m venv .venv && . .venv/bin/activate
pip install maturin
maturin develop
```

:::

## Connect

Set `STAIR_URL`, `STAIR_TOKEN` and `STAIR_ORG`, then:

::: code-group

```ts [TypeScript]
import { Client } from "stairlabs";

const client = new Client();
```

```python [Python]
from stair_sdk import Client

client = Client.connect()
```

:::

In Python a wrong token or project fails right here, and there is also `AsyncClient`. In TypeScript
`new Client()` sends nothing, so it fails at the first call; `await Client.connect()` checks at once.

## Read

::: code-group

```ts [TypeScript]
const result = await client
  .table("orders")
  .select("id,customer,total")
  .eq("status", "paid")
  .gte("total", 100)
  .order("created_at", { desc: true })
  .limit(50);
```

```python [Python]
result = (
    client.table("orders")
    .select("id,customer,total")
    .eq("status", "paid")
    .gte("total", 100)
    .order("created_at", desc=True)
    .limit(50)
    .execute()
)
```

:::

Filters: `eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `like`, `ilike`, `in` (`in_` in Python) and `is`
(`is_`). A reply holds `rows` and `has_more` (`hasMore`); page with `limit`, `offset` and an `order`
on the key.

## Write

::: code-group

```ts [TypeScript]
const orders = client.table("orders");
await orders.insert([{ id: 1, customer: "ana", total: 120 }]);
await orders.upsert([{ id: 1, total: 130 }], { onConflict: ["id"] });
const n = await orders.update({ status: "shipped" }).eq("id", 1);   // rows matched
await orders.delete().eq("status", "cancelled");
```

```python [Python]
orders = client.table("orders")
orders.insert([{"id": 1, "customer": "ana", "total": 120.0}]).execute()
orders.upsert([{"id": 1, "total": 130.0}], on_conflict=["id"]).execute()
orders.update({"status": "shipped"}).eq("id", 1).execute()
orders.delete().eq("status", "cancelled").execute()
```

:::

`update` and `delete` need a filter. Large inserts are split into chunks, and each chunk commits on
its own.

## Call functions and run SQL

::: code-group

```ts [TypeScript]
const top = await client.function("top_customers").call({ n: 5 });
const spent = await client.statement(
  "SELECT customer, sum(total) AS spent FROM orders WHERE created_at >= :since GROUP BY customer",
  { since: new Date("2026-01-01T00:00:00Z") },
);
```

```python [Python]
top = client.function("top_customers").call({"n": 5})
spent = client.statement(
    "SELECT customer, sum(total) AS spent FROM orders WHERE created_at >= :since GROUP BY customer",
    {"since": date(2026, 1, 1)},
)
```

:::

## See the schema

```ts
const tables = await client.tables();                   // what this token may read
const orders = await client.table("orders").describe(); // columns, key, operators
```

## Generate types

With the [`stair` CLI](/reference/cli), for a project the token can see:

```sh
stair gen types --lang ts --out src/stair-types
stair gen types --lang py --out stair_types --check    # fails in CI if out of date
```

```ts
import type { Database } from "./stair-types/index.ts";
const client = new Client<Database>();
```

A typed table checks column names and filter values, the names in `select("id,total")` too.

Apps that [declare their tables in TypeScript](/guides/sdk-deploy) are already typed.

## Errors and retries

Every error is a `StairError` with `code`, `message`, `hint`, `retryable` and `status`. Common
subclasses: `NotFoundError`, `PermissionDeniedError`, `InvalidRequestError`, `ConflictError`,
`PartialWriteError` (some chunks of a large write committed; it lists which).

The client makes up to three attempts, and only resends when that is safe: reads, and writes with an
idempotency key. Don't add your own retry loop around it.

## Data frames (Python)

```python
df = client.table("orders").select().limit(1000).execute().to_pandas()   # or to_polars, to_arrow
```

An incomplete result raises an error instead of giving you part of a table.
