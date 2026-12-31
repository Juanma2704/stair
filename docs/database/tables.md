# Tables

Tables hold your data in rows and columns. You declare a table, and Stair creates it in Postgres,
with an API.

| id | customer | total |
|---|---|---|
| 1 | ada | 42.5 |
| 2 | grace | 18 |

## Create a table

::: code-group

```sh [CLI]
export STAIR_PROJECT=acme
stair config add table orders --spec '{"kind": "operational", "key": ["id"], "columns": [
  {"name": "id", "type": "bigint", "nullable": false},
  {"name": "customer", "type": "text"},
  {"name": "total", "type": "double precision"}]}'
stair config diff
stair config apply
```

```ts [TypeScript]
// stair/tables.ts, applied by `stair dev` or `stair deploy`
import { c, table } from "stairlabs/declare";

export const orders = table("orders", {
  id: c.bigint().key(),
  customer: c.text().notNull().index(),
  total: c.double(),
});
```

:::

For a project with no document yet, use `config diff --new` and `config apply --new`. You can also edit tables in
the console.

## Secure a table

A new table is reachable only with a token for its project. To show each person their own rows, give
your server a [function](/guides/functions) per question, and pass the person as an argument:

```ts
export const ordersOf = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who }),
});
```

To limit an app or agent to some tables, use an [enterprise grant](/guides/access-control).

## Check what you have

```sh
stair tables                 # the project's tables
stair describe orders        # columns and types
stair config list table               # the state of each table
```

## Load data

Rows are written from your code, or over HTTP.

::: code-group

```ts [TypeScript]
await client.table("orders").insert([
  { id: 1, customer: "ada", total: 42.5 },
  { id: 2, customer: "grace", total: 18 },
]);
```

```python [Python]
client.table("orders").insert([{"id": 1, "customer": "ada", "total": 42.5}]).execute()
```

```sh [curl]
curl -X POST $STAIR_URL/v1/orgs/acme/tables/orders \
  -H "Authorization: Bearer $STAIR_TOKEN" -H 'Content-Type: application/json' \
  -d '[{"id": 1, "customer": "ada", "total": 42.5}]'
```

:::

### Load many rows

One request takes up to 1,000 rows and 1 MiB by default. The SDKs split a large insert into chunks,
and each chunk commits on its own.

## Join tables

Join with SQL, from your code or your terminal:

```sh
stair query "select c.name, sum(o.total) from orders o
  join customers c on c.id = o.customer_id group by c.name"
```

The same query can be a [function](/guides/functions) that your app calls by name. For many-to-many,
add a table that holds both ids.

## Keys

The `key` names the columns that identify a row. It can be one column or several. Your app chooses
the values, so make them unique, for example with `crypto.randomUUID()` in a `text` column.

```ts
export const membership = table("membership", {
  team: c.text().key(),
  person: c.text().key(),
});
```

## Datasets

A dataset groups tables so that rights can name them together. The default is `default`.

```ts
export const salaries = table("salaries", { id: c.bigint().key() }).dataset("payroll");
```

## Choose a type

| For | Use |
|---|---|
| A moment in time | `timestamptz` |
| Words and ids | `text` |
| Whole numbers | `bigint`, or `integer` for small ones |
| Measurements | `double precision` |
| Yes or no | `boolean` |

### Column types

| Type | TypeScript | Holds |
|---|---|---|
| `integer` | `c.integer()` | 32-bit whole numbers |
| `bigint` | `c.bigint()` | 64-bit whole numbers |
| `double precision` | `c.double()` | Floating point numbers |
| `text` | `c.text()` | Text |
| `varchar` | `c.varchar()` | Text |
| `boolean` | `c.boolean()` | True or false |
| `timestamp` | `c.timestamp()` | Date and time |
| `timestamptz` | `c.timestamptz()` | Date and time with a time zone |
| `bytea` | `c.bytea()` | Bytes |

## Next

- [Read and write rows](/guides/rows)
- [Project document](/guides/org-documents)
