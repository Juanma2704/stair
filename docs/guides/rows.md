# Read and write rows

Every table has one URL, `/v1/orgs/{org}/tables/{table}`, with a query language close to PostgREST's.

Send `Authorization: Bearer <token>` with every request, and `Content-Type: application/json` with a
body. The examples use a project called `acme`; use your project's id.

## Read

```http
GET /v1/orgs/acme/tables/orders?select=id,customer,total&status=eq.open&order=total.desc&limit=50
```

| Parameter | Meaning |
|---|---|
| `select` | Columns to return. Default all |
| `<column>=<op>.<value>` | A filter. Several filters must all match |
| `and=(…)`, `or=(…)`, `not.and=(…)`, `not.or=(…)` | Grouped filters, up to three deep |
| `order` | `col`, `col.asc` or `col.desc`, comma separated |
| `limit`, `offset` | Paging |

| Operator | Meaning | Example |
|---|---|---|
| `eq`, `neq` | Equal, not equal | `status=eq.open` |
| `gt`, `gte`, `lt`, `lte` | Compare | `total=gte.10` |
| `in` | One of a list | `id=in.(1,2,3)` |
| `like`, `ilike` | Text pattern, `*` matches anything | `customer=ilike.a*` |
| `is` | `null`, `true` or `false` | `deleted_at=is.null` |

One read returns at most 1,000 rows and 10 MiB by default. When there are more, the reply has a
`Link` header with `rel="next"`. Add `Prefer: count=exact` to get the total in `Content-Range`.

## Insert

```http
POST /v1/orgs/acme/tables/orders
Prefer: return=representation

[{"id": 1, "customer": "ada", "total": 42.5}]
```

The body is one row or a list of rows, up to 1,000 rows and 1 MiB by default. The reply is `201`.

## Upsert

Add `Prefer: resolution=merge-duplicates` to update rows whose key exists, or
`resolution=ignore-duplicates` to skip them. Use `on_conflict=col1,col2` when other columns decide
what a duplicate is.

## Update and delete

```http
PATCH  /v1/orgs/acme/tables/orders?id=eq.1            {"status": "paid"}
DELETE /v1/orgs/acme/tables/orders?status=eq.cancelled
```

Both need a filter, so a missing filter cannot change the whole table. On an operational table the
reply's `Content-Range: */N` says how many rows matched.

## Retry without writing twice

Send `Idempotency-Key: <unique string>` with a write. A retry with the same key returns the first
result and writes nothing new. Analytical tables do not take this header.

## Join and aggregate with SQL

```http
POST /v1/orgs/acme/statements

{
  "statement": "select customer, sum(total) as spent from orders where status = :status group by customer",
  "parameters": [ { "name": "status", "value": "paid", "type": "STRING" } ],
  "row_limit": 100
}
```

Only `SELECT` is accepted. Parameter types are `STRING`, `BOOLEAN`, `INT`, `DOUBLE`, `DATE` and
`TIMESTAMP`. The reply names the tables it read and whether each came from Postgres or Iceberg.

From a terminal, use `stair query "<sql>"`, or `stair sql` for an interactive shell.

## Look around

| Request | Returns |
|---|---|
| `GET /v1/orgs/{org}/tables` | The tables your token may read |
| `GET /v1/orgs/{org}/tables/{table}/describe` | Columns, key and allowed operators |
| `GET /v1/orgs/{org}/whoami` | Who the token is and its role |

## Synced tables

[Synced tables](/guides/synced-tables) take the same requests, with two rules: send only the columns
you mean to change, and repeat a write that answers `503` `unavailable`.

## Errors

```json
{
  "code": "…",
  "message": "…",
  "details": null,
  "hint": "…",
  "retryable": "…",
  "retry_after_ms": null
}
```

`hint` says what to change. `retryable` says whether trying again can help.

## Next

- [Call functions](/guides/functions)
- [Query from TypeScript or Python](/guides/client)
