# Neon

Use a Neon project as your project server, so Stair runs on the Postgres you already have.

::: warning Preview
Parts of this setup are not yet verified on a live Neon project. See [Not verified](#not-verified).
Neon's limits below are from its documentation on 16 December 2026.
:::

A project on Neon gets a [database connection string](#database-connection-string) once you close
your own database.

## Set up

1. **Version:** Postgres 16 or newer. Neon defaults to 18.
2. **Role:** use the project's default role, such as `neondb_owner`. It can create databases and roles.
3. **Variables:**

```sh
STAIR_ORG_PG_HOST=<the -pooler host>
STAIR_ORG_PG_DIRECT_HOST=<the host without -pooler>
STAIR_ORG_PG_MAINTENANCE_DB=neondb
STAIR_ORG_PG_SSLMODE=required
STAIR_ORG_PG_PASSWORD_MODE=plaintext
```

The direct host is required, because the pooler breaks what the controller and change capture need.

## Password mode

Neon only accepts plain passwords when a role is created, so `plaintext` is required. The password
then appears in the statement text, which Neon's server may log (`log_statement`,
`log_min_error_statement`, `pg_stat_activity`). Stair sends it again on every apply. Stair does not
log it itself; review Neon's logging.

## Change capture

- Switching on logical replication in Neon restarts computes and **cannot be undone**.
- The compute no longer suspends while change capture is connected.
- Neon drops a replication slot left inactive for about 40 hours. Stair then copies the tables again.

| Limit | Value |
|---|---|
| Replication slots and WAL senders | 10 each, so 5 projects with change capture |
| Databases and roles per branch | 500 each; a project uses 4 roles |

## Database connection string

Close your own database, then set the address:

```sql
REVOKE CONNECT ON DATABASE neondb FROM PUBLIC;
```

```sh
STAIR_DATABASE_LOGIN_ADDRESS=<the host without -pooler>:5432
```

Give the direct address, not the `-pooler` one. On the pooled address, a client that is already
connected **stays in after an admin changes the password**. The direct address disconnects it, but
apps get no Neon pooling there, so they reach the server's connection limit sooner.

Keep nothing in `postgres` and `template1`. Keep Stair's own catalog and Lakekeeper's database out
of them, on any server: project logins can get into databases of those names on Neon. Once projects
have strings, leave `STAIR_ORG_PG_MAINTENANCE_DB` at `neondb`, and do not move it to `postgres`.

Neon's own `postgres` and `template1` stay open to every login and cannot be closed. stair lets
exactly these two through, and only while Neon's `cloud_admin` owns them. It then makes project
databases from `template0`, so a session in `template1` does not block new projects. Experimental.

This exception ends for a database that stair uses itself: the maintenance database, or a database
with the same name as its catalog's, also when the catalog is on another server. The project then has
no string, and the reason is `vendor_database:<name>`. Set `STAIR_ORG_PG_MAINTENANCE_DB` to
`neondb`, or move the catalog to a database of another name, or both where both apply. Then deploy
again.

The trial ran `stair-server all` with `STAIR_ORG_PG_HOST` set to the **direct** host; the worker
and the Table API through the pooler with these settings were not tried.

::: danger Every project's login gets into Neon's own databases
Each of them takes connections from every project's login. On 29 December 2026, on a new
project, a login could see table names there, make temporary tables and large objects that use disk,
and read no rows. What it can reach depends on what you put there. Postgres lets every role run a new
function by default, so a login can call a `SECURITY DEFINER` function of yours **with its owner's
rights** (checked). Tables and schemas granted to `PUBLIC` are open to it too. The server must serve
one customer only, and you accept that whoever holds one project's string can reach this much.
:::

`psql` and psycopg need `&sslrootcert=system` (libpq 16 or later) added to the string.

Checked on 29 December 2026 on a Postgres 18 project, against the direct and the pooled address:

| What | Result |
|---|---|
| Login attributes, membership, closing a new database, ending its connections | Work |
| Password as a SCRAM verifier | Refused: "Neon only supports being given plaintext passwords". Set `plaintext` as above |
| Sign-in without TLS | Refused |
| `CREATE EXTENSION postgres_fdw` | Works |
| Analytical tables | Only a role that holds the wrapper through `neon_superuser`, as the default role does, can create the link. `GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw` to another role grants nothing |
| Drizzle and Prisma with prepared statements through the pooler, operational table | Work |
| Password change, pooled address | A connected client stays in. A client that was connected can also get "server login has been failing" for about 16 seconds with the new password |
| Password change, direct address, with a hand-made login | A connected client is disconnected, also one that had run no query |
| stair's own password change, stair and the string on the direct address, one project | A connected client is disconnected, also one that had run no query. The new password works, the old one is refused |
| A link from Neon to a Lake front outside, over a public TCP relay: analytical tables through the string | Work. See the research note for what was run |
| With this setup, through stair's controller: a string, read and write of an operational table through the pooled and the direct address, another project's database refused | Work |

## Not verified

- How Neon reports a removed slot.
- Drizzle, Prisma and other ORMs with stair's own string.
- Analytical tables with the Lake front at an address fit for production.
