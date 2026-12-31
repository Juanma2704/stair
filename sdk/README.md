# stair SDKs

Python and TypeScript clients for the stair Table API. Both packages share one Rust core
(`sdk/core`), so they retry, chunk and report errors the same way. The Python package wraps
the core with PyO3 and sends requests with httpx. The TypeScript package runs the core as
WebAssembly and sends requests with `fetch`, so it works on Node 20.19+ (22.12+ on Node 22), Bun and Deno.

| Package | Folder | Import |
|---|---|---|
| Python `stair-sdk` (Python 3.10+) | [`python/`](python/) | `import stair_sdk` |
| TypeScript `stairlabs` (Node 20.19+ or 22.12+, Bun, Deno) | [`typescript/`](typescript/) | `import { Client } from "stairlabs"` |

Runnable examples are in [`python/examples/`](python/examples/) and
[`typescript/examples/`](typescript/examples/). Set `STAIR_URL`, `STAIR_TOKEN` and `STAIR_ORG`
first. The TypeScript examples run as `.ts` files on Node 22.18+, Deno and Bun, after the
build in [Install from this repository](#install-from-this-repository).

## Contents

- [Install from this repository](#install-from-this-repository)
- [Connect](#connect)
- [Read a table](#read-a-table)
- [Write rows](#write-rows)
- [Call a function](#call-a-function)
- [Run a SQL statement](#run-a-sql-statement)
- [Files](#files)
- [DataFrames (Python)](#dataframes-python)
- [Typed clients with `stair gen types`](#typed-clients-with-stair-gen-types)
- [Errors and retries](#errors-and-retries)
- [Interceptors](#interceptors)
- [What is not there yet](#what-is-not-there-yet)

## Install from this repository

Neither package is published to PyPI or npm yet, so build them from this checkout.

**Python.** You need Rust and [maturin](https://www.maturin.rs/).

```sh
cd sdk/python
python -m venv .venv && . .venv/bin/activate
pip install maturin
maturin develop                    # builds the Rust core and installs stair_sdk into .venv
pip install pyarrow pandas polars  # only for the DataFrame helpers
```

`maturin build --release` writes one abi3 wheel to `target/wheels/` that installs on any
Python from 3.10 up. Once the package is published, the extras are `stair-sdk[arrow]`,
`stair-sdk[pandas]` and `stair-sdk[polars]`.

**TypeScript.** You need Rust with the `wasm32-unknown-unknown` target and `wasm-bindgen-cli`
0.2.130 (the version pinned in `sdk/typescript/wasm/Cargo.toml`).

```sh
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version 0.2.130

cargo build --manifest-path sdk/typescript/wasm/Cargo.toml --target wasm32-unknown-unknown --release
wasm-bindgen --target web --omit-default-module-path --out-name core --out-dir sdk/typescript/src \
  sdk/typescript/wasm/target/wasm32-unknown-unknown/release/stair_sdk_wasm.wasm
node sdk/typescript/wasm/inline.mjs

cd sdk/typescript
npm run build                      # writes dist/ (needs tsc on PATH)
npm install /path/to/stair/sdk/typescript   # from your own project
```

The package has no runtime dependencies.

## Connect

A client needs three settings: the Table API URL, a token, and the org. Pass them in, or
leave them out and the client reads `STAIR_URL`, `STAIR_TOKEN` and `STAIR_ORG`. A missing
value fails before any request is sent. `connect` calls `whoami` once, so a wrong token or
org fails right away.

```python
from stair_sdk import Client

client = Client.connect()  # or Client.connect(url, token, org)
print(client.server.version, sorted(client.server.features))
me = client.whoami()
print(me.principal, me.role)
client.close()  # or use `with Client.connect() as client:`
```

```ts
import { Client } from "stairlabs";

// `new Client()` sends nothing until the first call. `connect` checks the token now and reads
// the server's facts.
const client = await Client.connect(); // or Client.connect({ url, token, org })
console.log(client.server?.version, [...(client.server?.features ?? [])]);
const me = await client.whoami();
console.log(me.principal, me.role);
```

Python also has `AsyncClient` with the same methods. Its `connect`, `execute`, `call`,
`statement`, `whoami` and file methods are coroutines, and you close it with `await client.aclose()`
or `async with`.

```python
from stair_sdk import AsyncClient

async with await AsyncClient.connect() as client:
    result = await client.table("orders").select().limit(10).execute()
```

Options: `timeout` in seconds in Python (`timeoutMs` in TypeScript; 30 s by default, for each
attempt) and `interceptors` (see [Interceptors](#interceptors)). The TypeScript client also
takes a `fetch` function, for tests or for a custom agent.

On Deno, allow env, read (the client loads its `.wasm` file) and net:
`deno run --allow-env --allow-read --allow-net main.ts`.

## Read a table

`table(name).select(columns)` builds a read. Each builder method returns a new builder, so
you can keep a base query and change it. Filters: `eq`, `neq`, `gt`, `gte`, `lt`, `lte`,
`like`, `ilike`, `in_` (`in` in TypeScript), `is_` (`is`). Then `order`, `limit` and `offset`.

```python
result = (
    client.table("orders")
    .select("id,customer,total")
    .eq("status", "paid")
    .gte("total", 100)
    .order("created_at", desc=True)
    .limit(50)
    .execute()
)
for row in result.rows:
    print(row["id"], row["total"])
```

```ts
const result = await client
  .table("orders")
  .select("id,customer,total")
  .eq("status", "paid")
  .gte("total", 100)
  .order("created_at", { desc: true })
  .limit(50);
for (const row of result.rows) console.log(row.id, row.total);
```

In TypeScript a builder is awaitable; `.execute()` does the same thing.

`select()` with no argument reads every column. `order` also takes `nulls="first"` or
`"last"`. A result holds `rows`, `has_more` (`hasMore`) and `schema_revision`
(`schemaRevision`).

**Paging.** The server returns at most `server.limits.max_rows` rows per request, and
`has_more` says whether there are more. You page with `limit` and `offset`:

```python
page_size, offset = 500, 0
while True:
    page = client.table("orders").select().order("id").limit(page_size).offset(offset).execute()
    handle(page.rows)
    if not page.has_more:
        break
    offset += len(page.rows)
```

```ts
let offset = 0;
for (;;) {
  const page = await client.table("orders").select().order("id").limit(500).offset(offset);
  handle(page.rows);
  if (!page.hasMore) break;
  offset += page.rows.length;
}
```

Order by a key when you page, so the pages don't overlap.

## Write rows

```python
orders = client.table("orders")

orders.insert([{"id": 1, "customer": "ana", "total": 120.0}]).execute()
orders.upsert([{"id": 1, "total": 130.0}], on_conflict=["id"]).execute()
orders.update({"status": "shipped"}).eq("id", 1).execute()
orders.delete().eq("status", "cancelled").execute()
```

```ts
const orders = client.table("orders");

await orders.insert([{ id: 1, customer: "ana", total: 120 }]);
await orders.upsert([{ id: 1, total: 130 }], { onConflict: ["id"] });
await orders.update({ status: "shipped" }).eq("id", 1);
await orders.delete().eq("status", "cancelled");
```

- `update` and `delete` need at least one filter. Without one they fail before anything is
  sent, so a missing filter can't change the whole table.
- A large `insert` or `upsert` is split into chunks that fit the table's `max_body_rows` and
  the server's body size limit. Each chunk commits on its own; see `PartialWriteError` under
  [Errors and retries](#errors-and-retries).
- Operational writes carry an idempotency key, so a resend after a timeout doesn't write the
  rows twice.
- Rows and values must be JSON. `NaN` and `Infinity` are refused before sending.

## Call a function

```python
result = client.function("top_customers").call({"since": "2026-01-01", "n": 5})
count = client.function("count_open").call()  # no arguments sends {}
```

```ts
const result = await client.function("top_customers").call({ since: "2026-01-01", n: 5 });
const count = await client.function("count_open").call();
```

A function that returns rows gives a list of objects. A scalar function gives its value, and
a `void` function gives `None` (`null` in TypeScript). A call is one request that carries an
idempotency key, so a resend never runs a write twice. A name the server does not know raises
`NotFoundError` with code `PGRST202`.

A TypeScript app that declares its functions and tables calls them from the import instead, with no
connect step. See [calling your functions](../docs/guides/sdk-deploy.md).

## Run a SQL statement

Statements take named parameters written as `:name`.

```python
from datetime import date

result = client.statement(
    "SELECT customer, sum(total) AS spent FROM orders WHERE created_at >= :since GROUP BY customer",
    {"since": date(2026, 1, 1)},
    row_limit=100,
)
print([c.name for c in result.columns])
for row in result.rows:  # each row is a list, in column order
    print(row)
```

```ts
const result = await client.statement(
  "SELECT customer, sum(total) AS spent FROM orders WHERE created_at >= :since GROUP BY customer",
  { since: new Date("2026-01-01T00:00:00Z") },
  { rowLimit: 100 },
);
console.log(result.columns.map((c) => c.name), result.rows);
```

| Value | Sent as |
|---|---|
| `bool` / `boolean` | `BOOLEAN` |
| `int` / `bigint` (Python `int` in 64 bits) | `INT` |
| `float` / `number` | `DOUBLE` (a whole TypeScript `number` is sent as `INT`) |
| `str` / `string` | `STRING` |
| `datetime.date` | `DATE` |
| `datetime.datetime` / `Date` | `TIMESTAMP`, converted to UTC |
| `Param(value, type)` / `{ value, type }` | sent as written |

A result also has `truncated` (the `row_limit` or the server's cap cut it short) and
`sources` (the tables it read, with their engine and schema revision).

## Files

Needs the server's `files` feature; without it, file calls raise `InvalidRequestError` with
code `feature_missing` before anything is sent.

```python
info = client.files.upload("reports/q3.pdf", pdf_bytes, content_type="application/pdf")
print(info.version, info.size, info.sha256)

data = client.files.download("reports/q3.pdf")

page = client.files.list("reports/", limit=100)
for f in page.files:
    print(f.path, f.size)
print(page.folders, page.next_cursor)  # pass next_cursor as cursor= for the next page

client.files.delete("reports/q3.pdf")
```

```ts
const info = await client.files.upload("reports/q3.pdf", pdfBytes, { contentType: "application/pdf" });
const data: Uint8Array = await client.files.download("reports/q3.pdf");
const page = await client.files.list("reports/", { limit: 100 });
await client.files.delete("reports/q3.pdf");
```

The bytes go straight to the object store through a short-lived signed URL. The client
checks the size and SHA-256 with the server.

## DataFrames (Python)

`ReadResult` and `StatementResult` have `to_arrow()`, `to_pandas()` and `to_polars()`. They
convert the rows the result already holds and send no request. Install pyarrow, and pandas or
polars, first.

```python
result = client.table("orders").select().limit(1000).execute()
df = result.to_pandas()

stats = client.statement("SELECT customer, total FROM orders").to_polars()
```

A conversion raises `TruncatedResultError` when the result is incomplete (`has_more` or
`truncated`), so a partial table isn't mistaken for the whole one. Pass
`allow_truncated=True` to convert it anyway. Column types follow the table's described types;
a type with no Arrow match becomes a string column. A repeated column name becomes `name_2`,
`name_3` in pandas and polars.

## Typed clients with `stair gen types`

`stair gen types` reads your org's tables and functions and writes type definitions for
them. It uses the same `STAIR_URL`, `STAIR_TOKEN` and `STAIR_ORG` settings.

```sh
stair gen types --lang ts --out src/stair-types
stair gen types --lang py --out stair_types
stair gen types --lang py --out stair_types --check   # exits 1 if the files are out of date
```

`--check` changes nothing and names each file that differs, which makes it a CI check.

```ts
import { Client } from "stairlabs";
import type { Database } from "./stair-types/index.ts";

const client = new Client<Database>();
const { rows } = await client.table("orders").select().limit(10); // rows: OrdersRow[]
await client.function("top_customers").call({ n: 5 }); // argument names and types are checked
// client.table("ordres") is a compile error
```

```python
from stair_sdk import Client
from stair_types import typed

db = typed(Client.connect())  # the same client, with typed overloads for your tables
rows = db.table("orders").select().execute().rows  # list[OrdersRow]
```

In TypeScript a typed table checks column names, filter values and the names in
`.select("id,total")`.

`typed()` returns the client unchanged; it only gives your type checker the table and
function names. `typed(AsyncClient)` works the same way.

Rows use the types that come back from the JSON. A `double precision` column reads as
`number | string` in Operational tables (Postgres writes `NaN` and `Infinity` as strings),
as `number | null` in Lake tables, and as `number | string | null` in function results.

## Errors and retries

Every error is a `StairError` with `code`, `message`, `details`, `hint`, `retryable`,
`retry_after_ms` (`retryAfterMs`), `status` and `schema_revision` (`schemaRevision`). The
class tells you what happened:

| Class | When |
|---|---|
| `NotFoundError` | The table, function, file or org doesn't exist (or you can't see it) |
| `PermissionDeniedError` | The token is refused, or lacks the right |
| `InvalidRequestError` | The request is wrong: a bad filter or value, a missing setting, a feature the server lacks |
| `ConflictError` | A key conflict, or the schema changed |
| `RetryableError` | The server was busy or down, and retries ran out |
| `TransportError` | The network failed; `outcome_unknown` (`outcomeUnknown`) says whether the request may have arrived |
| `PartialWriteError` | A chunked write stopped partway |
| `TruncatedResultError` | A DataFrame conversion of an incomplete result (Python) |

The client retries on its own, so you don't wrap calls in your own retry loop. It makes up
to three attempts per request, waits 200 ms and doubles each time, or waits as long as the
server's `retry_after_ms` asks. It only resends when the server says that is safe, or when
the request can't change anything twice (reads, and writes with an idempotency key).

```python
from stair_sdk import ConflictError, PartialWriteError, StairError

try:
    client.table("orders").insert(rows).execute()
except PartialWriteError as e:
    resend = [rows[i] for r in [*(r for r, _ in e.failed), *e.not_sent] for i in r]
    print("committed", e.committed, "check these by hand", e.unknown)
except ConflictError as e:
    print("conflict:", e.code, e.hint)
except StairError as e:
    print(type(e).__name__, e.code, e.message)
```

```ts
import { PartialWriteError, StairError } from "stairlabs";

try {
  await client.table("orders").insert(rows);
} catch (e) {
  if (e instanceof PartialWriteError) {
    const ranges = [...e.failed.map(([range]) => range), ...e.notSent];
    const resend = ranges.flatMap(([start, end]) => rows.slice(start, end));
    console.log("committed", e.committed, "check by hand", e.unknown);
  } else if (e instanceof StairError) {
    console.log(e.name, e.code, e.message);
  } else throw e;
}
```

`PartialWriteError` sorts the input rows into four lists of ranges: `committed`, `failed`
(each with its error), `unknown` (the reply was lost, so the rows may or may not be written)
and `not_sent` (`notSent`). Python ranges are `range` objects; TypeScript ranges are
`[start, end)` pairs. The error that stopped the write is its `__cause__` (`cause`). For Lake
tables, `rows` also holds each row's own status.

## Interceptors

An interceptor sees every request and reply, including retries. Use one for logging,
metrics or tracing headers. Both methods are optional.

```python
import time
from stair_sdk import Client, ReplyView, RequestView

class Timing:
    def on_request(self, request: RequestView) -> None:
        request.headers["traceparent"] = new_traceparent()
        self.start = time.monotonic()

    def on_reply(self, request: RequestView, reply: ReplyView) -> None:
        ms = (time.monotonic() - self.start) * 1000
        print(f"{request.operation} #{request.attempt} {request.method} {reply.status} {ms:.0f} ms")

client = Client.connect(interceptors=[Timing()])
```

```ts
const timing: Interceptor = {
  onRequest(request) {
    request.headers.set("traceparent", newTraceparent());
  },
  onReply(request, reply) {
    console.log(`${request.operation} #${request.attempt} ${request.method} ${reply.status}`);
  },
};
const client = new Client({ interceptors: [timing] });
```

- `operation` names the SDK call (`read`, `insert`, `statement`, `upload`, ...) and `attempt`
  counts every request that call makes, from 1.
- The token shows as `Bearer ***`. Setting or removing `Authorization` raises
  `InvalidRequestError`. Other headers can be added, changed or removed in `on_request`.
- Requests to the object store's signed URLs have `signed` set and can't be changed. Their
  `url` carries a short-lived signature, so don't log it in full.

## What is not there yet

- **Publishing.** The packages aren't on PyPI or npm yet; build them as shown above.
- **A local server for tests** (`start_local()`). It waits on the stair server image.
- **CI** for the SDKs. GitHub Actions is the chosen host; the jobs aren't written yet.
