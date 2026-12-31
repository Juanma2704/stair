# Building on stair

This app keeps its data in [stair](https://github.com/juanma2704/stair): Postgres tables and SQL
functions behind an HTTP API. You declare them in TypeScript in `stair/`. Read this before you
change anything.

## Where things go

| Path | What it holds |
|---|---|
| `stair/tables.ts` | Tables |
| `stair/*.ts` | Functions: one export each |
| `lib/data.ts` | The only file that uses the stair client |
| `stair.json` | The app's name and folder. No secrets |

## Rules

1. **Change structure in `stair/` only.** Never create or alter tables with SQL or by hand.
2. **Only `lib/data.ts` uses the client**, and it stays server only. A token never reaches the browser.
3. **stair does not know who is signed in.** Every function that reads or changes a person's rows
   takes that person as an argument and filters by it. `lib/data.ts` passes the signed-in person,
   never a value from a form, a URL or a request body.
4. **Your code sets every value**, ids and times included: `crypto.randomUUID()`,
   `new Date().toISOString()`.
5. **After a change, read what `npm run dev` prints.** It says `applied: …`, or lists each problem
   with its file and line. Then run `npx tsc --noEmit`.

## Tables

```ts
import { c, table } from "stairlabs/declare";

export const notes = table("notes", {
  id: c.text().key(),
  owner: c.text().notNull().index(),
  body: c.text().notNull(),
  created_at: c.timestamptz().notNull(),
});
```

- Column builders: `c.integer()`, `c.bigint()`, `c.double()`, `c.text()`, `c.varchar()`,
  `c.boolean()`, `c.timestamp()`, `c.timestamptz()`, `c.bytea()`. Add `.key()`, `.notNull()` or
  `.index()`.
- The string `"notes"` is the table's name. A new string is a new table.
- A new column goes last, and may be null in the rows that exist.
- To remove a table from production: `export const oldNotes = retired("old_notes");`

## Functions

`query` reads. `write` changes data, in one transaction. The export name becomes the function's name:
`notesOf` is `notes_of`.

```ts
import { c, fail, query, write } from "stairlabs/declare";

import { notes } from "./tables";

export const notesOf = query({
  args: { who: c.text() },
  body: ({ who }) => notes.where({ owner: who }),
});

export const editNoteOf = write({
  args: { who: c.text(), note: c.text(), new_body: c.text() },
  body: ({ who, note, new_body }) => [
    fail("not your note", {
      unless: (eb) =>
        eb.exists(eb.selectFrom("notes").select("id").where("id", "=", note).where("owner", "=", who)),
    }),
    notes.update({ body: new_body }).where({ id: note, owner: who }),
  ],
});
```

Short forms cover equality: `where`, `insert`, `update(…).where(…)`, `delete().where(…)`. For anything
else, use the [Kysely](https://kysely.dev) builder:

```ts
export const latestOf = query({
  args: { who: c.text() },
  body: ({ who }, db) =>
    db.selectFrom("notes").selectAll().where("owner", "=", who).orderBy("created_at", "desc").limit(20),
});
```

**A body runs once, at deploy time, to print SQL. It does not run per request.** So it can use only
its arguments, stair declarations, the builders and literal constants.

## Using them from the app

```ts
// lib/data.ts
import "server-only";

import { Client } from "stairlabs";

import * as functions from "@/stair/notes";
import { notes } from "@/stair/tables";

import { signedIn } from "./person";

const connect = async () => (await Client.connect()).register(functions);
let client: ReturnType<typeof connect> | undefined;

export async function addNote(text: string) {
  const person = await signedIn();
  if (person === null) throw new Error("Sign in first.");
  const stair = await (client ??= connect());
  await stair.table(notes).insert([
    { id: crypto.randomUUID(), owner: person.id, body: text, created_at: new Date().toISOString() },
  ]);
}

export async function listNotes() {
  const person = await signedIn();
  if (person === null) return [];
  const stair = await (client ??= connect());
  return stair.call(functions.notesOf, { who: person.id });
}
```

`Client.connect()` reads `STAIR_URL`, `STAIR_ORG` and `STAIR_TOKEN`; `npm run dev` sets them. The
client already retries what is safe to send again, so add no retry loop.

## Common mistakes

| Mistake | Do this instead |
|---|---|
| `if`, `&&`, `??` or `===` on an argument inside a body | Put the condition in `.where(…)`, or write two functions |
| `process.env`, a helper function or a computed value inside a body | Pass it as an argument, or write the literal |
| Building a statement and not returning it | Return it, in the list for a `write` |
| A parameter named like a column (`body`, `owner`) | Name it differently: `new_body`, `who` |
| A parameter named `select`, `order`, `limit`, `offset`, `and`, `or`, `not`, `on_conflict` or `columns` | Name it differently |
| A variable in a `fail` message | A plain string |
| `fail` as the last item of a list | End the list with a statement |
| `c.date()`, `c.interval()` or `c.jsonb()` in a table | `c.timestamptz()` or `c.text()` |
| A computed column with no name or type | `eb.cast<number>(eb.fn.sum("total"), "double precision").as("spent")` |
| Expecting a default value or a generated id | Set it in your code |
| Importing the client in a page or a component | Call a function of `lib/data.ts` |

## Commands

| Command | Does |
|---|---|
| `npm run dev` | Starts a local stair server and Next.js, and applies `stair/` on each save |
| `npm run build` | Plans, builds, and applies to production only if the build passes |
| `npx stair plan` | Shows what a deploy would change, and applies nothing |

- Run `npx stair` only inside this app. Elsewhere it downloads an unrelated package.
- `npm run dev` removes from the local project what you delete from the code, without asking.
- The local server runs operational tables. For `lakeTable` or `materializedView`, delete
  `.stair/dev.json` and set `STAIR_URL` and `STAIR_ADMIN_TOKEN` of a server that has them.
- On Windows the local server runs in Docker. If its image cannot be downloaded, build it in a
  checkout of stair with `docker build -f deploy/quickstart/Dockerfile -t stair:local .`, then run
  with `STAIR_IMAGE=stair:local`.