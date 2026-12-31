# Next.js quickstart

Build a Next.js app where people sign in and see only their own notes. It takes a handful of
commands.

You need Node 20.19 or later (on Node 22, 22.12 or later), on Linux or macOS. On Windows, see
[With Docker](/quickstart-open-source#with-docker).

## 1. Create the app

In the folder where you keep your projects:

```sh
npx stairlabs new notes
cd notes
npm install
```

You get the pages, a `stair/` folder with the table and functions, and `stair.json` with the app's
name.

## 2. Start it

```sh
npm run dev
```

This starts a Stair server on your machine, creates the table and the functions, and starts Next.js.
Open the address that Next.js prints and sign in as Ana or Ben. They need no account, and exist only
in development. Ctrl-C stops everything. Your rows are kept in `.stair/`.

## 3. See how the table is declared

```ts
// stair/tables.ts
import { c, table } from "stairlabs/declare";

export const notes = table("notes", {
  id: c.text().key(),
  owner: c.text().notNull().index(),
  body: c.text().notNull(),
  created_at: c.timestamptz().notNull(),
});
```

## 4. See the functions

```ts
// stair/notes.ts
import { c, query, write } from "stairlabs/declare";
import { notes } from "./tables";

export const notesOf = query({
  args: { who: c.text() },
  body: ({ who }) => notes.where({ owner: who }),
});

export const addNote = write({
  args: { note: c.text(), who: c.text(), text: c.text(), at: c.timestamptz() },
  body: ({ note, who, text, at }) => notes.insert({ id: note, owner: who, body: text, created_at: at }),
});

export const removeNoteOf = write({
  args: { who: c.text(), note: c.text() },
  body: ({ who, note }) => notes.delete().where({ id: note, owner: who }),
});
```

## 5. Query from the app

Only one file talks to Stair, and it takes the owner from the signed-in person:

```ts
// lib/data.ts (server only, shortened)
import "server-only";
import { Client } from "stairlabs";
import { api } from "@/stair/_generated/api";
import { signedIn } from "./person";

// Sends nothing until a person's request uses it.
const stair = new Client();

export async function listNotes() {
  const person = await signedIn();
  if (person === null) return [];
  return stair.query(api.notes.notesOf, { who: person.id });
}
```

`stair dev` writes `stair/_generated/api.ts` from your functions. Commit it. A `write` is called
with `stair.write`.

::: warning Keep the client in one file
Stair knows which key is calling, not which person. Code that calls the client anywhere else can
read and change every person's rows.
:::

## 6. Change something

Save a file in `stair/` or in the app, and both update. A new column goes last and may be empty in
the rows that exist.

## What is where

| Path | What it holds |
|---|---|
| `stair/` | The table and the functions, in TypeScript |
| `stair/_generated/api.ts` | The `api` object that `stair dev` writes |
| `AGENTS.md` | How a coding agent builds on Stair |
| `lib/data.ts` | Every read and write of rows |
| `lib/person.ts`, `lib/auth.ts` | Who is signed in, and the sign-in with GitHub |
| `app/` | The pages and their forms |
| `stair.json` | The app's name and its `stair/` folder. No secrets |

## Use a server you already have

```sh
STAIR_URL=https://stair.example.com STAIR_ADMIN_TOKEN=<token> npx stair dev
```

This creates your own `<app>-dev` project there and prints `STAIR_URL`, `STAIR_ORG` and
`STAIR_TOKEN`. Set them and run `npx next dev` in a second terminal. If you ran the app locally
before, delete `.stair/` first.

::: warning Run `npx stair` inside the app
There it is the SDK's command. In a folder without `stairlabs`, `npx stair` downloads an unrelated
package of that name.
:::

## Put it on Vercel

1. **Create the production project.** You need a Stair server that Vercel can reach, and an admin
   token for it. Add `--organization <id>` to create it inside an organization.

   ```sh
   STAIR_URL=https://stair.example.com STAIR_ADMIN_TOKEN=<token> npx stair init --app notes
   ```

   Commit the `stair.json` it writes, and keep the four values it prints.
2. **Import the repository into Vercel** with those four values and `BETTER_AUTH_SECRET`, a long
   random text such as `openssl rand -base64 32` prints. Give all five to production only. The first
   deploy creates the table and the functions.
3. **Create a GitHub OAuth app** in GitHub's developer settings. Its callback address is
   `https://<your site>/api/auth/callback/github`. Add `GITHUB_CLIENT_ID` and
   `GITHUB_CLIENT_SECRET` in Vercel, for production only, and deploy again.

`npm run build` compiles `stair/`, plans the change, builds Next.js, and applies the change only
after the build has passed. A preview build applies nothing.

## Before production

- Give `STAIR_DEPLOY_KEY` to production builds only.
- Keep `.env` files and `.stair/` out of Git.
- Read the [production checklist](/guides/the-stair-way#get-ready-for-real-traffic).

## Next

- [Declare and deploy](/guides/sdk-deploy)
- [Query from your code](/guides/client)
- [Files](/guides/files)
- [Build with AI tools](/guides/ai-tools)
