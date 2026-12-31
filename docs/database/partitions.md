# Partitions

Partitioning splits a large [analytical table](/guides/lake) into parts, so that a query can read the
parts it needs instead of all of them.

## Why partition

- Queries over one period or one id can skip the rest.
- Large histories stay manageable.

## How a column splits the data

| Column type | Parts |
|---|---|
| `timestamp`, `timestamptz` | One per day |
| `integer`, `bigint`, `text`, `varchar` | A fixed set of buckets, by the value |

## Create a partitioned table

::: code-group

```ts [TypeScript]
import { c, lakeTable } from "stairlabs/declare";

export const clicks = lakeTable("clicks", {
  user_id: c.bigint(),
  url: c.text(),
  at: c.timestamptz(),
}).appendOnly().partitionBy("at");
```

```json [Project document]
{
  "tables": {
    "clicks": {
      "kind": "lake",
      "write": "append_only",
      "partition": "at",
      "columns": [
        { "name": "user_id", "type": "bigint" },
        { "name": "url",     "type": "text" },
        { "name": "at",      "type": "timestamptz" }
      ]
    }
  }
}
```

:::

A table with a key is already split by it. It may add one time column:

```json
{ "kind": "lake", "key": ["id"], "partition": "updated_at", "columns": [ … ] }
```

## Query it

Query the table as a whole. Filter on the partition column:

```sql
select count(*) from clicks
where at >= timestamp '2026-12-01' and at < timestamp '2026-12-08'
```

## When to partition

Partition tables that grow without end, such as events and logs, by the column you filter on most.
A small table needs none.

## Next

- [Analytical tables](/guides/lake)
