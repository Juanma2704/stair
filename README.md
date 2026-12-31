<p align="center">
  <a href="https://stairlabs.dev">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="docs/public/logo.svg">
      <img alt="Stair" src="docs/public/logo-black.svg" width="280">
    </picture>
  </a>
</p>

<p align="center">
  <a href="https://stairlabs.dev">Website</a> ·
  <a href="https://docs.stairlabs.dev">Docs</a> ·
  <a href="https://docs.stairlabs.dev/quickstart-open-source">Quickstart</a> ·
  <a href="https://app.stairlabs.dev/auth/sign-up">Cloud waitlist</a> ·
  <a href="https://github.com/Juanma2704/stair/issues">Issues</a>
</p>

<p align="center">
  <a href="./LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
</p>

### Your app and its analytics, in TypeScript

Stair is an open source backend. Your app runs on Postgres. Large queries
run on Apache Iceberg tables in S3.

```ts
import { c, lakeTable, materializedView, onChange } from "stairlabs/declare";

export const pageViews = lakeTable("page_views", {
  path: c.text().notNull(),
  at: c.timestamptz().notNull(),
}).appendOnly();

export const viewsPerPath = materializedView("views_per_path", {
  tables: [pageViews],
  body: (_run, db) =>
    db
      .selectFrom("page_views")
      .select((eb) => ["path", eb.cast<number>(eb.fn.countAll(), "bigint").as("views")])
      .groupBy("path"),
});

export const refreshViews = onChange(pageViews, viewsPerPath);
```

No migration files. See the plan, then apply it.

## Try it

```sh
npx stairlabs new notes
cd notes && npm install && npm run dev
```

The local server has no analytical tables. To run the example above,
[start a server with Docker Compose](#run-your-own-server) and
[turn the lake on](https://docs.stairlabs.dev/guides/lake).

## Run your own server

With Git and Docker Compose 2.20 or later, using the published image:

```sh
git clone https://github.com/Juanma2704/stair
cd stair/deploy/quickstart
echo "POSTGRES_PASSWORD=$(openssl rand -hex 16)" > .env
echo "STAIR_IMAGE=juanmartinvarela/stair-server:0.2.0-rc.1" >> .env
docker compose pull stair
docker compose up -d --wait --no-build
docker compose exec -T stair cat /var/lib/stair/admin-token
```

It listens on `127.0.0.1:8080` only. Put your HTTPS proxy in front of it, then create your
production project from your app's folder:

```sh
STAIR_URL=https://stair.example.com STAIR_ADMIN_TOKEN=<token> npx stair init --app notes
```

Read [what to do before real traffic](https://docs.stairlabs.dev/guides/deployment#before-you-expose-it).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) to build and test. Report vulnerabilities privately, as
described in [SECURITY.md](SECURITY.md).

## License

Copyright 2026 Juan Martin Varela

Licensed under [Apache-2.0](LICENSE). The Stair name and logo are covered by [TRADEMARKS.md](TRADEMARKS.md).
