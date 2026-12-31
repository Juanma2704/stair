# Quickstart: Cloud

Create a table and use it from your code. There is no server to set up. You need Node 20.19 or later (on Node 22,
22.12 or later).

Running it yourself instead? Use the [open-source quickstart](/quickstart-open-source). There, one
installation serves [one project](/concepts#one-project-per-installation).

::: warning Stair Cloud is not open yet
[Join the waitlist](https://stairlabs.dev/waitlist). The steps below are for when you are invited.
:::

## 1. Create a project

1. Open the Stair console and **Create account**, with
   Google or your email.
2. **Create organization**, then **New project**.

## 2. Create a table

In your project, press **Create**, then **Table**, then **Operational**.

1. Name it `orders`.
2. Use **Add column** to make three: `id` `bigint`, `customer` `text`, `total` `double precision`.
3. Press **Add key** and pick `id`.
4. Press **Apply change**.

## 3. Get a key

Open **Configuration**, then **API keys**, then **Create API key**. Name it `my-app`, tick **Write**
for `orders` and create it.

In a new folder, press **Copy all** and paste into a file named `.env`. The key is shown only once.

## 4. Use it

```sh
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
node --env-file=.env app.mjs
```

You see your row. A new key can take about 30 seconds to work, so run it again if it is refused.

::: warning Keep the key on your server
Anyone who has it can do what it allows. Never put it in a browser or a mobile app, and keep `.env`
out of Git.
:::

## Or connect a Postgres library

Where the server gives one, each project has a [connection string](/database/connect) on its page,
for Drizzle, Prisma or any Postgres library. Admins of the project see it.

## Add stair to an existing app

To try Stair in an app you have, with no account or token, see
[Add stair to an existing app](/quickstart-open-source#add-stair-to-an-existing-app). It runs on
your machine, with no Docker on Linux or macOS.

## Prefer the terminal?

Press **Connect** and choose **CLI**. Run the commands it shows: one installs `stair`, one signs you
in to this project.

## Or let your coding agent in

Press **Connect**, choose **MCP**, and paste what it shows into Claude Code, Cursor or VS Code. Then
ask: "What is in my orders table?"

## Next

- [Read and write rows](/guides/rows)
- [Add a function](/guides/functions)
- [Build with AI tools](/guides/ai-tools)
- [Use the command line](/local-development/cli-getting-started)
