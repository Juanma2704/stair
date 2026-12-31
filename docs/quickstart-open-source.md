# Quickstart: open source

The fastest way to try Stair: a small notes app on your own machine, with no account or token. On
Linux or macOS you need Node 20.19 or later (on Node 22, 22.12 or later), and nothing else.

Want it hosted instead? Use the [Cloud quickstart](/quickstart).

::: info Docker is still needed in some cases
Windows and Alpine Linux run the local server in Docker. See [With Docker](#with-docker).
:::

## 1. Create the app

```sh
npx stairlabs new notes
cd notes
npm install
```

## 2. Run it

```sh
npm run dev
```

Open the address that Next.js prints and sign in as Ana or Ben. Add a note: it is a row in your own
Postgres, which keeps its files in `.stair/`. Ctrl-C stops everything, and your rows stay.

## 3. Change something

The table is in `stair/tables.ts` and the functions are in `stair/notes.ts`. Save a file and Stair
applies it. The [Next.js quickstart](/guides/nextjs) explains each one.

## Add stair to an existing app

This needs no server, account or token. In your app's folder, which has a `package.json`, with
`STAIR_URL` unset:

```sh
npx stairlabs init
npm install                 # or your own package manager
npm run dev:stair
```

`init` only adds: `stair.json`, `stair/tables.ts` with one sample table, `.stair/` in
`.gitignore`, the `stairlabs` dependency and a `dev:stair` script. That script runs your `dev`
script beside a local Stair server and gives it `STAIR_URL`, `STAIR_ORG` and `STAIR_TOKEN`.
With no `dev` script, `init` prints the command to run instead.

Then, in server code:

```js
import { Client } from "stairlabs";

const client = await Client.connect();
const { rows } = await client.table("notes").select();
```

In a CommonJS app, use `require("stairlabs")` inside an `async` function.

Change the sample table before your first production deploy. To set up production, see
[Declare and deploy](/guides/sdk-deploy).

::: warning Stair does not know who is signed in
It knows which key is calling. Only server code may reach rows, and it must pass the signed-in person
itself.
:::

## With Docker

Where the local server runs in Docker, you need Docker with Compose 2.20 or later, running. Name the
published image in your app's folder:

```sh
STAIR_IMAGE=juanmartinvarela/stair-server:0.2.0-rc.1 npm run dev
```

In Windows PowerShell:

```powershell
$env:STAIR_IMAGE = "juanmartinvarela/stair-server:0.2.0-rc.1"
npm run dev
```

Use the image with the same version as the `stairlabs` package in your app.

## Run a server without the TypeScript app

Use this to try Stair with the command line, or from a language other than TypeScript. You need Git
and Docker with Compose 2.20 or later. In the folder that holds your `stair` clone:

### Start the server

```sh
cd stair/deploy/quickstart
echo "POSTGRES_PASSWORD=$(openssl rand -hex 16)" > .env
echo "STAIR_IMAGE=juanmartinvarela/stair-server:0.2.0-rc.1" >> .env
docker compose pull stair
docker compose up -d --wait --no-build
```

This downloads the published image. It listens on `127.0.0.1:8080` only.

### Create a table

The `stair` command line is already inside the server. Give it a short name:

```sh
stair() {
  docker compose exec -w /var/lib/stair \
    -e STAIR_URL=http://127.0.0.1:8080 -e STAIR_PROJECT=acme \
    -e STAIR_TOKEN_COMMAND='cat /var/lib/stair/admin-token' \
    stair stair "$@"
}
```

Then:

```sh
stair config add table orders --spec '{"kind": "operational", "key": ["id"], "columns": [
  {"name": "id", "type": "bigint", "nullable": false},
  {"name": "customer", "type": "text"},
  {"name": "total", "type": "double precision"}]}'

stair config apply --new     # shows what will be created, and asks
```

### Use it from your code

Hand your app the address, the project and the server's first token, without showing it:

```sh
export STAIR_URL=http://127.0.0.1:8080
export STAIR_ORG=acme
export STAIR_TOKEN=$(docker compose exec -T stair cat /var/lib/stair/admin-token)

mkdir ~/stair-app && cd ~/stair-app
npm install stairlabs
```

```js
// app.mjs
import { Client } from "stairlabs";

const client = await Client.connect();
await client.table("orders").insert([{ id: 1, customer: "ada", total: 42.5 }]);
console.log((await client.table("orders").select()).rows);
```

```sh
node app.mjs
```

You see your row. A new table can take a few seconds to appear. Back in `deploy/quickstart`, read it
with SQL:

```sh
stair query "select customer, sum(total) as spent from orders group by customer"
```

The first token is for your own machine. An app on a server gets a
[token of its own](/guides/api-keys#service-tokens).

### Connect a Postgres library

Your project also has a Postgres [connection string](/database/connect), for Drizzle, Prisma,
SQLAlchemy or `psql`:

```sh
stair db
```

It reaches Postgres at `localhost:5433` (`STAIR_PG_PORT`), from this machine only.

### Stop or reset

```sh
docker compose down        # stop, keep your data
docker compose down -v     # stop and delete your data for good
```

## Next

- [Next.js starter](/guides/nextjs)
- [Install the CLI on your machine](/local-development/cli-getting-started)
- [Add an analytical table](/guides/lake#turn-it-on-in-the-quickstart)
- [Connect an AI agent](/guides/mcp)
- [Run it for real](/self-hosting/)
