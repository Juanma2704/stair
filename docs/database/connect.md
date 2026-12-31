# Connection string

Each project has one Postgres connection string. Any Postgres library can use it. It reads and
writes the project's operational tables, and reads and adds to its analytical tables.

::: warning Neon and Supabase
A project on [Neon](/postgres/neon#database-connection-string) or
[Supabase](/postgres/supabase#database-connection-string) needs an extra step for its string. Both pages
describe it, and what stays open.
:::

## Get the string

You need the `admin` role in the project, or to be a superadmin. API keys and deploy keys are
refused.

```sh
stair db --org <project id>
```

The string alone goes to standard output, so you can pipe it. The console shows it on the project's
page. A new project has it from its creation. An older project gets it with its next deploy.

```text
postgresql://stair_…_login:<password>@<host>:<port>/stair_…?sslmode=verify-full
```

An address on the same machine (`localhost`) ends in `sslmode=disable`.

If there is no string, the command says why. [For the operator](#for-the-operator) explains the
settings.

### What it can reach

The string reaches the whole project and nothing outside it. Whoever holds it has full access, also
to rows that row rules protect.

- It skips the rights of API keys and people. Removing a key or a person does not end it.
- Nothing it does shows in the Logs page, refusals or agent traces, and its requests are not counted
  in usage. stair records only who looked at the string or changed its password, and when.
- The API's `Idempotency-Key` and reply limits do not apply to it.
- It also reads the names of tables and columns, table sizes and row counts, the source of every
  function and the address of the Lake front.
- It has no limit on connections or time. One app can take every connection of the Postgres server,
  and a transaction that stays open holds up deploys. Keep a small pool in each app process.

If a project must show who read what, keep its string to yourself.

### Change the password

```sh
stair db password --org <project id>     # asks first; --yes skips the question
```

The running app loses its database until it has the new string. Its open connections are ended, and
settings that the login made for itself are removed. Someone who began a sign-in just before the
change and held it back can still get in with the old password, for up to the server's
`authentication_timeout` (1 minute by default). If a change is cut off, run `stair db password`
again.

It also helps when a project's deploys hang because an app holds locks or a transaction open. The
change does not wait for them.

## What works on which table

| Table | Through the string |
|---|---|
| Operational, also synced tables and tables with row rules | Read, insert, update, delete |
| Analytical (Lake) | Read and insert. No update, no delete |
| Materialized view | Read |
| Retired table | Read |

The login cannot create, change or drop a table.

- **Your app makes its own ids.** stair's tables have no counters and no defaults.
- **Write your models by hand.** `prisma db pull` finds stair's stored tables, not the names you
  declared.
- **`COPY`** works into an analytical table, not into an operational one.
- While a column is added to an operational table, a transaction of your app that reads and then
  writes that table can be stopped by a deadlock. Run it again.

## Analytical tables

### A new row shows after about a minute

An insert is saved in your project's database, in your transaction: it is kept together with your
operational changes, or not at all. A worker then moves it to the table. Until its next commit,
about a minute later, you do not see it, not even in the same transaction.

Until a table has its first commit, a read answers `42P01` "a Lake table of this query has no data
in the Lake yet". It does not answer zero rows.

### Upsert with a plain insert

On a table with `"write": "upsert"`, a row replaces the one with the same key. It is the whole row:
a column that you leave out becomes null. On `"append_only"`, each row is new.

`ON CONFLICT` is refused in every form, with `0A000` "INSERT with ON CONFLICT clause cannot be used
with table that has INSERT or UPDATE rules". So do not call your library's upsert
(`onConflictDoNothing`, `onConflictDoUpdate`, `upsert`, `skipDuplicates`).

### After a failed commit

When the commit fails, nothing of the transaction is saved, so run it again. When the connection
drops during the commit, you do not know the outcome. On an upsert table, running the insert again
is safe. On an append-only table it can add the row twice.

### Where a query runs

Postgres decides which part of a query runs on the analytical side.

| Part of the query | Where it runs | What you do about it |
|---|---|---|
| A comparison of a column with a value | Analytical side | |
| A comparison with `now()` | Postgres, after it fetched every row | Send the time as a parameter, or write `(SELECT now() - interval '7 days')` |
| A count or a sum over one analytical table | Analytical side | |
| A group by day (`date_trunc`) | Postgres, after it fetched the rows that the filter leaves | Filter by time first, or read a materialized view for each day |
| A plain join with an operational table | Postgres, after it fetched the analytical rows that the filter leaves | Filter the analytical table |
| A lateral join, or a subquery for each row | One analytical query for **each** row. Drizzle's `with` does this | A plain join, or one query with an `IN` list |

With Drizzle's `with`, we measured 10 to 18 ms for each parent row, so about 2,000 to 2,900 rows
reach 30 seconds.

`ORDER BY` on an analytical text column puts capitals first. A comparison between an operational
text column and an analytical one does not use the operational column's index.

### A query that is refused

The analytical side answers a closed list of operators and functions, so it never answers
differently from Postgres. All else is refused:

```text
0A000  stair cannot run … on a Lake table. Put the Lake part into WITH e AS MATERIALIZED
       (SELECT … FROM <table> WHERE …) and use e.
```

Do what it says. Postgres then does the rest itself:

```sql
WITH e AS MATERIALIZED (SELECT kind FROM events WHERE task_id = 1)
SELECT lower(kind), count(*) FROM e GROUP BY 1;
```

### Limits

An answer may hold 64 MiB, and all answers that stair holds together 256 MiB. Above that:

```text
53200  stair holds at most … Filter the Lake table, select fewer columns or count in the query,
       or run it again when other queries have ended.
```

Reads also share the query slots of the project with the API (`53300` "stair runs as many Lake
queries of this project as it may; try again") and the same time limit.

## Example programs

The programs use two tables in one project: `tasks` (operational) and `events` (analytical,
upsert). With the [quickstart](/quickstart-open-source), turn
[analytical tables](/guides/lake#turn-it-on-in-the-quickstart) on, define the `stair` function
from its step 2, create a project and apply:

```sh
stair add table tasks --json '{"kind": "operational", "key": ["id"], "columns": [
  {"name": "id", "type": "bigint", "nullable": false},
  {"name": "title", "type": "text"},
  {"name": "done", "type": "boolean"}]}'
stair add table events --json '{"kind": "lake", "write": "upsert", "key": ["id"], "columns": [
  {"name": "id", "type": "bigint", "nullable": false},
  {"name": "task_id", "type": "bigint"},
  {"name": "kind", "type": "text"}]}'
stair apply --new --yes
export DATABASE_URL=$(docker compose exec -T -e STAIR_URL=http://127.0.0.1:8080 stair \
  sh -c 'STAIR_TOKEN="$(cat /var/lib/stair/admin-token)" stair db --org acme')
```

Each program writes to both tables in one transaction, then waits for the analytical row.

### Drizzle

```sh
npm install drizzle-orm@0.45.4 pg@8.23.1
```

```js
// drizzle.mjs
import { eq } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/node-postgres'
import { bigint, boolean, pgTable, text } from 'drizzle-orm/pg-core'
import pg from 'pg'

const id = (name) => bigint(name, { mode: 'number' })
const tasks = pgTable('tasks', { id: id('id').primaryKey(), title: text('title'), done: boolean('done') })
const events = pgTable('events', { id: id('id').primaryKey(), taskId: id('task_id'), kind: text('kind') })

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL })
const db = drizzle(pool)

await db.transaction(async (tx) => {
  await tx.insert(tasks).values({ id: 1, title: 'write docs', done: false })
    .onConflictDoUpdate({ target: tasks.id, set: { done: false } })
  // Analytical table: a plain insert is the upsert.
  await tx.insert(events).values({ id: 1, taskId: 1, kind: 'created' })
})
console.log(await db.select().from(tasks).where(eq(tasks.id, 1)))

for (;;) {
  try {
    const rows = await db.select().from(events).where(eq(events.taskId, 1))
    if (rows.length) { console.log(rows); break }
  } catch (error) {
    if (error.cause?.code !== '42P01') throw error // no commit yet
  }
  await new Promise((wake) => setTimeout(wake, 3000))
}
await pool.end()
```

```sh
node drizzle.mjs
```

### Prisma

```sh
npm install @prisma/client@7.10.1 @prisma/adapter-pg@7.10.1 prisma@7.10.1
```

```prisma
// schema.prisma
generator client {
  provider = "prisma-client-js"
}

datasource db {
  provider = "postgresql"
}

model Task {
  id    BigInt   @id
  title String?
  done  Boolean?

  @@map("tasks")
}

model Event {
  id     BigInt  @id
  taskId BigInt? @map("task_id")
  kind   String?

  @@map("events")
}
```

```js
// prisma.mjs
import { PrismaPg } from '@prisma/adapter-pg'
import prismaClient from '@prisma/client'

const db = new prismaClient.PrismaClient({
  adapter: new PrismaPg({ connectionString: process.env.DATABASE_URL }),
})

await db.$transaction(async (tx) => {
  await tx.task.upsert({
    where: { id: 2n },
    create: { id: 2n, title: 'ship', done: false },
    update: { done: false },
  })
  // Analytical table: a plain create is the upsert.
  await tx.event.create({ data: { id: 2n, taskId: 2n, kind: 'created' } })
})
console.log(await db.task.findMany({ where: { id: 2n } }))

for (;;) {
  try {
    const rows = await db.event.findMany({ where: { taskId: 2n } })
    if (rows.length) { console.log(rows); break }
  } catch (error) {
    if (!`${error.message}`.includes('has no data in the Lake yet')) throw error
  }
  await new Promise((wake) => setTimeout(wake, 3000))
}
await db.$disconnect()
```

```sh
npx prisma generate --schema schema.prisma
node prisma.mjs
```

### SQLAlchemy

```sh
pip install SQLAlchemy==2.1.10 'psycopg[binary]==3.3.11'
```

```python
# app.py
import os
import time

from sqlalchemy import BigInteger, create_engine, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column


class Base(DeclarativeBase):
    pass


class Task(Base):
    __tablename__ = "tasks"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    title: Mapped[str | None]
    done: Mapped[bool | None]


class Event(Base):
    __tablename__ = "events"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    task_id: Mapped[int | None] = mapped_column(BigInteger)
    kind: Mapped[str | None]


# SQLAlchemy names the driver in the scheme.
engine = create_engine(os.environ["DATABASE_URL"].replace("postgresql://", "postgresql+psycopg://", 1))

with Session(engine) as session, session.begin():
    task = insert(Task).values(id=3, title="test", done=False)
    session.execute(task.on_conflict_do_update(index_elements=["id"], set_={"done": False}))
    # Analytical table: a plain add is the upsert.
    session.add(Event(id=3, task_id=3, kind="created"))

with Session(engine) as session:
    print([task.title for task in session.scalars(select(Task).where(Task.id == 3))])

while True:
    try:
        with Session(engine) as session:
            rows = session.scalars(select(Event).where(Event.task_id == 3)).all()
        if rows:
            print([row.kind for row in rows])
            break
    except DBAPIError as error:
        if error.orig.sqlstate != "42P01":  # no commit yet
            raise
    time.sleep(3)
```

```sh
python app.py
```

### TLS in your library

A string for a remote server asks for `verify-full`. Node's `pg` checks the certificate against its
own list of trusted authorities. Libraries on libpq, such as `psql` and psycopg, look for
`~/.postgresql/root.crt` and fail without it. Point `sslrootcert` at your system's CA file, for
example `&sslrootcert=/etc/ssl/certs/ca-certificates.crt`. On Supabase, every client needs
Supabase's own root certificate instead.

## For the operator

### Give the address

`STAIR_DATABASE_LOGIN_ADDRESS` (controller) is the public `host:port` of your Postgres server
itself. The one pooler to give instead is Supabase's shared pooler in **session** mode. Behind other
poolers, a client that is already connected can stay in after an admin changes the password. **Setting it gives a string to every project of the server**, and is
your promise that the server serves one customer only. stair does not check who owns the projects.
If your server is shared between customers, leave it unset.

stair's own PgBouncer does not serve this login.

### What a login sees and can use up

On a server with several projects, a login cannot read another project's rows or queries. But:

- it sees the names of all databases and logins, which hold project ids, who is connected to which
  project and when, and each database's size and number of writes;
- it can take all connections, processor, memory and disk, so that other projects, stair's API,
  workers and deploys are refused.

Keep some connections for stair with `reserved_connections` (Postgres 16 or newer) and give
stair's account the `pg_use_reserved_connections` role:

```sql
ALTER SYSTEM SET reserved_connections = 10;          -- restart to apply
GRANT pg_use_reserved_connections TO <stair's account>;
```

### Close the other databases

stair gives a project no string while another database takes connections from every login,
`template1` included. It names the database. Its owner runs:

```sql
REVOKE CONNECT ON DATABASE "<name>" FROM PUBLIC;
```

stair closes each database that it makes. A database that someone else adds is open until its
owner closes it.

Some of a vendor's own databases cannot be closed, and stair lets them through unless it uses a
database of that name itself. See [Neon](/postgres/neon#database-connection-string) and
[Supabase](/postgres/supabase#database-connection-string).

When the destroy of a project names a database, stair could not remove what the project's login
left there. Let stair's account connect to that database, and destroy the project again.

### Analytical tables

- `STAIR_LAKE_FRONT_LISTEN` (Table API): where the Lake front listens.
- `STAIR_LAKE_FRONT_ADDRESS` (controller): the `host:port` at which **Postgres** reaches it. With a
  hosted Postgres that address is on the internet.

A load balancer in front of the front must pass TCP through: it must not end TLS. With several
Table API processes, a cancel request can reach a process that does not know the query. The query
then runs until the time limit.

`postgres_fdw` needs rights that stair's account may not have. A deploy then warns and names these,
for an administrator to run once in the project's database:

```sql
CREATE EXTENSION postgres_fdw;
GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw TO "<stair's account>";
```

Without the extension or the address, the string works with operational tables only. A front that is
down makes a query over an analytical table fail and no other.

When a table is retired, rows that an app inserted in about the last minute may not reach Iceberg.
To keep them, stop the writes and wait a minute first.
