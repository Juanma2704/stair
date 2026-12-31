# Analytical tables

An analytical table is an Apache Iceberg table in your own S3. Use it for data you add often and read
in bulk: events, logs, traces, history. In the project document its kind is `lake`.

## How a write travels

1. You `POST` rows to the Table API, as for any table.
2. They go to the project's **change log**. The default log keeps small batches in Postgres and
   larger ones in S3.
3. A worker commits them to the Iceberg table through an Iceberg REST catalog.
4. Reads come from Iceberg.

A new row shows up after a short delay. The worker commits at least once a minute by default.

## Declare one

```json
{
  "tables": {
    "clicks": {
      "kind": "lake",
      "write": "append_only",
      "columns": [
        { "name": "user_id", "type": "bigint" },
        { "name": "url",     "type": "text" },
        { "name": "at",      "type": "timestamptz" }
      ],
      "partition": "at"
    }
  }
}
```

With TypeScript, use [`lakeTable`](/guides/sdk-deploy#tables).

| `write` | Key | Each row you send |
|---|---|---|
| `append_only` | None | Is a new row |
| `upsert` (default) | Required | Replaces the row with the same key |

## What works on them

| Operation | `append_only` | `upsert` |
|---|---|---|
| Read with `select`, filters, `order`, `limit` | Yes | Yes |
| `POST` | Insert | Upsert, with `on_conflict` naming the key |
| `PATCH` | No | No |
| `DELETE` with a filter | No | Yes |
| `Prefer: return=representation` | No | No |
| `Idempotency-Key` | No | No |

A `POST` answers `200` with one status per row.

SQL statements can read analytical tables. To join one with an operational table, the operational
table needs an analytical copy.

## Copy your operational tables

With `"settings": {"cdc": true}` in the project document, Stair copies the changes of each
operational table into an analytical one. Your analysis then reads the copy, not your app's database.

Change capture needs Postgres logical replication. See
[Postgres requirements](/guides/postgres#change-capture). The copy follows deletes, so it is not a
backup.

## Turn it on in the quickstart

The quickstart has everything it needs: a local S3 (SeaweedFS) and the Lakekeeper catalog, which runs
inside the Stair image.

::: warning Lakekeeper's terms
Lakekeeper has its own terms of use. Read them at
[github.com/lakekeeper/lakekeeper](https://github.com/lakekeeper/lakekeeper). Setting
`STAIR_LAKEKEEPER_ACCEPT_TERMS=true` accepts them.
:::

Add to `deploy/quickstart/.env`, with keys of your choice:

```sh
STAIR_S3_ACCESS_KEY_ID=…
STAIR_S3_SECRET_ACCESS_KEY=…
STAIR_LAKEKEEPER_ACCEPT_TERMS=true
STAIR_LAKE=on
STAIR_S3_BUCKET=stair
STAIR_S3_ENDPOINT=http://seaweedfs:8333
STAIR_S3_REGION=us-east-1
STAIR_S3_PATH_STYLE=true
STAIR_S3_STS_ROLE_ARN=arn:aws:iam::role/LakekeeperRole
STAIR_LAKEKEEPER_PG_URL=postgres://postgres:<your Postgres password>@postgres:5432/lakekeeper?sslmode=disable
```

Then:

```sh
docker compose --profile lake up -d --wait
```

To use it from a TypeScript app, point `stair dev` at this server:

```sh
STAIR_URL=http://127.0.0.1:8080 STAIR_ADMIN_TOKEN=<token> npx stair dev
```

The token is in `/var/lib/stair/admin-token` in the `stair` container. If the app ran locally before,
delete its `.stair/` first, which removes the local rows.

## Read them over a database connection

The project's [connection string](/database/connect) reads analytical tables and adds rows to them.
It needs `STAIR_LAKE_FRONT_LISTEN` on the Table API and `STAIR_LAKE_FRONT_ADDRESS` on the
controller. The quickstart sets both.

## Turn it on in your own setup

| Setting | Process | Value |
|---|---|---|
| `STAIR_LAKE_ENGINE` | controller | `on` |
| `STAIR_ICEBERG_URI` | controller, worker | Your Iceberg REST catalog |
| `STAIR_ICEBERG_WAREHOUSE` | controller, worker | The warehouse in that catalog |
| `STAIR_ICEBERG_S3_REGION`, `STAIR_ICEBERG_S3_ENDPOINT` | controller, worker | Where the files live, if the catalog does not say |
| `STAIR_QUERY_LISTEN` | worker | The address that serves analytical reads |
| `STAIR_PGLOG_BUCKET`, `STAIR_PGLOG_PREFIX` | Table API, worker | Where the change log keeps large batches |

`stair-server` takes `STAIR_LAKE=on` with the `STAIR_S3_*` settings instead. Its change log does
not take its keys from `STAIR_S3_*`: also set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, or
large groups of rows do not move. The quickstart sets these and `STAIR_LAKE_ENGINE` for you.

Under the `dev` and `oss` [deployment kinds](/guides/deployment#deployment-kind), Stair calls the
catalog with no credential, so keep the catalog on a network only Stair can reach. Under `cloud` it
signs in to the catalog with OAuth2, with a writer and a reader client per project that you create in
your identity provider.
