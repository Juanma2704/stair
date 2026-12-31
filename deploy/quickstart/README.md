# Stair quick start

1. `cp .env.example .env`, fill it, then `docker compose up -d --wait`. The server's keys are made
   on the first start and kept in the `stair-secrets` volume.
2. Smoke test: `./smoke.sh` (Operational table) or `STAIR_LAKEKEEPER_ACCEPT_TERMS=true ./smoke.sh --lake`.

`smoke.sh` runs in its own throwaway Compose project, reads the bootstrap token from the
`stair-data` volume without printing it, creates an org, applies a one-table document, writes a
row and reads it back. Then it applies a second org, `beta`, expects `instance_bound` and exit 1,
and reads the row again. Then it reads the project's connection string with `stair db`, runs one
query through it with `psql` in a container on the host's network, and runs `compose down -v`. It
prints the elapsed time and exits 1 on any failed step. `--lake` repeats on a Lake table and polls
up to 180 s for the rows; it refuses to run unless you set `STAIR_LAKEKEEPER_ACCEPT_TERMS=true`
after reading Lakekeeper's terms.

## One project per installation

This stack is the open edition: it serves one project (an org), the first one you apply. Applying
another answers `instance_bound`. For a second project, run a second installation with its own
Compose project name and ports:

```sh
STAIR_PORT=8081 STAIR_PG_PORT=5434 docker compose -p stair-two up -d --wait
```

Give `-p stair-two` to every later `docker compose` command for it.
Apache-2.0 lets a fork remove the limit. Many orgs on one installation is
stair Enterprise. See [Core concepts](../../docs/concepts.md#one-project-per-installation).

## The database connection string

Each project has one, for any Postgres library. Ask for it with `stair db`, here inside the
server's container with its bootstrap token:

```sh
docker compose exec stair sh -c \
  'STAIR_URL=http://127.0.0.1:8080 STAIR_TOKEN="$(cat /var/lib/stair/admin-token)" stair db --org <org id>'
```

It reaches Postgres at `localhost:5433` (`STAIR_PG_PORT`), from this machine only. At each start
the `close-databases` step takes `CONNECT` from `PUBLIC` on the server's own databases
(`postgres`, `template1`, `lakekeeper`). A database that you add yourself is open to every login:
close it the same way, or no project gets a string.

With the `lake` profile the string also reads Lake tables and adds rows to them.
`sdk/typescript/test/orm/run.sh` runs Drizzle, Prisma and SQLAlchemy against it.
