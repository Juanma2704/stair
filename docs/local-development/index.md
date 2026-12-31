# Local development

Run Stair on your own machine, build against it, and apply the same project to a server when it is
ready.

## Quickstart

In an app:

```sh
npx stairlabs new notes
cd notes
npm install
npm run dev
```

This needs Node only, on Linux or macOS. For the server alone, with Docker Compose, follow the
[open-source quickstart](/quickstart-open-source#run-a-server-without-the-typescript-app).

Both keep the server on `127.0.0.1`. Do not open them to a network.

## Why work locally

- Changes are fast: save a file and it applies.
- You can try things without touching anyone's data.
- Your data stays on your machine.

## Two local servers

| | `stair dev` | Compose quickstart |
|---|---|---|
| Starts with | `npm run dev` or `npx stair dev` | `docker compose up` |
| Tables declared in | TypeScript, in `stair/` | The project document, with the CLI |
| Port | Chosen at each start | `8080` |
| Analytical tables | No | Optional, the `lake` profile |

`stair dev` runs one server for each app folder.

## What you must set

| Setup | Settings |
|---|---|
| `stair dev` | None. On Windows, Docker must be running and `STAIR_IMAGE` set |
| Compose quickstart, with analytical tables | The settings in the [lake guide](/guides/lake) |
| Compose quickstart | `POSTGRES_PASSWORD` in `.env` |
| Compose quickstart, with people signing in | `STAIR_AUTHN_ISSUER`, `STAIR_AUTHN_AUDIENCE`, `STAIR_AUTHN_JWKS_URL`, `STAIR_SUPERADMINS` |

Where `stair dev` uses Docker, set `STAIR_IMAGE=juanmartinvarela/stair-server:0.2.0-rc.1`. See [With Docker](/quickstart-open-source#with-docker).

In a second terminal, [`npx stair logs`](/guides/sdk-deploy#watch-function-runs) prints function runs
and failures as they happen.

## The command line

There are two commands with the same name:

- [`stair`](/local-development/cli-getting-started) signs in, queries, plans and applies a project
  document.
- [`npx stair`](/guides/sdk-deploy), from the TypeScript SDK, creates apps and applies the tables you
  declare in code.

## Next

- [CLI: getting started](/local-development/cli-getting-started)
- [CLI workflows](/local-development/cli-workflows)
- [Managing configuration](/local-development/configuration)
