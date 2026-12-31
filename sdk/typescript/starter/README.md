# Notes

A [Next.js](https://nextjs.org) app on stair: people sign in and see only their own notes.

## Run it

You need Node 20.19 or later (on Node 22, 22.12 or later). On Windows you also need Docker with
Compose, running.

```sh
npm install
npm run dev
```

`npm run dev` starts a stair server on this machine, creates the table and the functions of
`stair/`, and starts Next.js. Open the address that Next.js prints and sign in as Ana or Ben. They
need no account, and exist only in development. Ctrl-C ends both. Your rows stay for the next run.

Save a file in `stair/` or in the app, and both update.

A new local server starts with the notes of `stair/seed.json`. Its files are in `.stair/`; delete
that folder to start over.

## Test it

```sh
npm test
```

`npm test` starts another stair server, creates the table and the functions of `stair/`, loads
`stair/seed.json`, runs the files that `node --test` finds, and removes the server with its rows.
It needs no token, so it can run in CI. On Windows, or in a job that runs as root, the server runs in
Docker: set `STAIR_IMAGE` to a server image that the machine has.

To work on a stair server that you already have, set its address and an admin token. Then run
Next.js in a second terminal, with the values that `stair dev` prints:

```sh
STAIR_URL=https://stair.example.com STAIR_ADMIN_TOKEN=<token> npx stair dev
npx next dev
```

In a copy of this folder, delete `.stair/` first. Both copies would use one server, and one could
remove the other's tables.

## What is where

| Path | What it holds |
|---|---|
| `stair/` | The table and the functions, in TypeScript, and the sample rows |
| `stair/_generated/api.ts` | The `api` object that `stair dev` writes; commit it |
| `test/` | Tests of the functions |
| `AGENTS.md` | How a coding agent builds on stair |
| `lib/data.ts` | Every read and write of rows, each for the signed-in person |
| `lib/person.ts`, `lib/auth.ts` | Who is signed in, and the sign-in with GitHub |
| `app/` | The pages and their forms |

**Only `lib/data.ts` may use the stair client.** stair does not know who is signed in. Code that
calls the client anywhere else can read and change every person's rows.

## Put it on Vercel

1. **Create the production project.** You need a stair server that Vercel can reach, and an admin
   token for it. Add `--organization <id>` on hosted stair.

   ```sh
   STAIR_URL=https://stair.example.com STAIR_ADMIN_TOKEN=<token> npx stair init --app <name>
   ```

   Commit the `stair.json` that it writes, and keep the four values that it prints.
2. **Import the repository into Vercel**, with those four values and `BETTER_AUTH_SECRET`, a long
   random text such as `openssl rand -base64 32` prints. Give all five to production only. The first
   deploy creates the table and the functions. The site then says that sign-in is not set up.
3. **Create a GitHub OAuth app** in GitHub's developer settings. Its callback address is
   `https://<your site>/api/auth/callback/github`. Add `GITHUB_CLIENT_ID` and `GITHUB_CLIENT_SECRET`
   in Vercel, for production only, and deploy again.

A preview build applies nothing and has no rows, because it has none of these values.

`npm run build` compiles `stair/`, plans the change, builds Next.js, and applies the change only
after the build has passed.
