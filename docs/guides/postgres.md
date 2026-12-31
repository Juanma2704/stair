# Postgres requirements

Stair uses Postgres for two things, which can be one server:

- The **catalog**: its own state (`STAIR_CATALOG_URL`).
- The **project server**: one database per project (`STAIR_ORG_PG_*`).

Use **Postgres 16 or newer**.

## The account Stair uses

`STAIR_ORG_PG_USER` must be able to create databases and roles and grant them rights, and connect to
a maintenance database (`postgres` unless `STAIR_ORG_PG_MAINTENANCE_DB` says otherwise).

Under `oss` and `cloud`, the controller checks the roles and databases it made after each apply.

## Connecting

| Setting | Meaning |
|---|---|
| `STAIR_ORG_PG_HOST`, `STAIR_ORG_PG_PORT` | The server, or its pooler |
| `STAIR_ORG_PG_DIRECT_HOST`, `STAIR_ORG_PG_DIRECT_PORT` | The server itself. **Required if the first is a pooler** |
| `STAIR_ORG_PG_PASSWORD_SECRET` | The secret holding the password |
| `STAIR_ORG_PG_SSLMODE` | `disabled` (default) or `required`, which also verifies the certificate and host name |

## Change capture

Turning on `cdc` needs:

- logical replication (`wal_level = logical`);
- at least 2 free replication slots and 2 free WAL senders;
- 3 free client connections;
- `idle_replication_slot_timeout` unset or `0`;
- the PgLog change log (`STAIR_LAKE_LOG=pg`, the default).

The controller checks all of these first and names each one that fails.
