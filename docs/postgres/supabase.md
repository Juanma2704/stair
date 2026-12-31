# Supabase

Use a Supabase project's Postgres as your project server.

::: warning Preview
Parts of this setup are not yet verified on a live Supabase project. See
[Not verified](#not-verified). Supabase's limits below are from its documentation on 16 December 2026.
:::

A project on Supabase gets a [database connection string](#database-connection-string) once you close
`postgres` and add these settings.

## Set up

1. **Version:** a project on Postgres 17. Use a Supabase project that only Stair uses.
2. **Role:** use `postgres`.
3. **Certificate:** download the server root certificate from the Supabase dashboard. Supabase signs
   with its own root, so Stair needs the file.
4. **SSL enforcement:** turn it on in Supabase. Without it Supabase accepts sign-ins without TLS, and
   Stair does not check this.
5. **Variables**, with the dedicated pooler (Pro plan or higher):

```sh
STAIR_ORG_PG_HOST=db.<ref>.supabase.co
STAIR_ORG_PG_PORT=6543
STAIR_ORG_PG_DIRECT_PORT=5432
STAIR_ORG_PG_SSLMODE=required
STAIR_ORG_PG_SSLROOTCERT=/path/to/prod-ca.crt
```

Without the pooler, set `STAIR_ORG_PG_PORT=5432` and leave the direct settings out. Give the
certificate to the controller, the worker and the Table API.

The **shared** pooler (Supavisor) is not supported for these variables. Only your app's
[connection string](#database-connection-string) may use it.

The direct host and dedicated pooler are reachable over IPv6 only, unless you buy Supabase's IPv4
add-on. Run Stair where it can use IPv6, or buy the add-on.

Databases that Stair creates do not appear in the Supabase dashboard, and Supabase's API and Auth do
not serve them.

## Change capture

Stair connects directly for replication. Supabase Realtime may already hold one slot.

| Compute | Replication slots | Projects with change capture |
|---|---|---|
| Nano to Medium | 5 | 2 |
| XL | 24 | 12 |
| 2XL and up | 80 | 40 |

On small computes the connection limit (60 on Micro) is tighter than the slot limit.

## Database connection string

stair gives no [connection string](/database/connect) while a database of the server takes
connections from every login. On Supabase, close `postgres`, which holds your app's data. This keeps
every role that can connect to it now, by name:

```sql
DO $$
DECLARE keep text[]; r text;
BEGIN
  SELECT array_agg(rolname) INTO keep FROM pg_roles
   WHERE rolname !~ '^(pg|stair)_' AND has_database_privilege(oid, 'postgres', 'CONNECT');
  REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
  FOREACH r IN ARRAY keep LOOP
    EXECUTE format('GRANT CONNECT ON DATABASE postgres TO %I', r);
  END LOOP;
END $$;
```

A role that you add later needs its own grant.

With `postgres` closed by this SQL, on 29 December 2026 on one new, free project, these worked: the
REST API (insert, and read with the anon key), Auth (make a user, sign in, read the user), Storage
(make a bucket, upload, download, delete), Realtime (Postgres changes of an insert) and the dashboard
(Table Editor, SQL Editor, users, Storage). The sessions of the REST API and Storage were ended
first, so that they signed in again. GraphQL was not enabled there and is not tried, and neither is a
project with more extensions or roles.

Supabase's own `template1` cannot be closed. stair lets it through, only while `supabase_admin`
owns it, and then makes project databases from `template0`. Experimental.

This exception ends for a database that stair uses itself: the maintenance database, or a database
with the same name as its catalog's, also when the catalog is on another server. When that is
`template1`, the project has no string, and the reason is `vendor_database:template1`. Set
`STAIR_ORG_PG_MAINTENANCE_DB` to another database, or move the catalog to a database of another
name, or both where both apply. Then deploy again.

stair itself connects to the direct address, which needs IPv6 or Supabase's IPv4 add-on (see
[Set up](#set-up)). Your app may use the shared **session** pooler instead:

```sh
STAIR_DATABASE_LOGIN_ADDRESS=<the pooler host>.pooler.supabase.com:5432
```

The shared pooler needs `<role>.<ref>` as the user name. stair writes it into the string, and takes
`<ref>` from `STAIR_ORG_PG_HOST=db.<ref>.supabase.co`. With any other host there is no string. This
pairing was run on 29 December 2026 on one project, with the direct address reached through a tunnel:
the app's reads and writes of an operational table, the password change and the destroy worked.

Analytical tables through the string are **not tried** on Supabase.

Port 5432 of that pooler is session mode. Do not give port 6543, which is transaction mode: a
connected client can stay in after a password change. stair does not check the port.

Keep Stair's own catalog and Lakekeeper's database out of `postgres` and `template1`, on any server.

::: warning Every project's login gets into `template1`
A login can make large objects there, which use disk. Keep nothing in `template1`, and no function:
Postgres lets every role run a new function by default.
:::

`psql` and psycopg need `&sslrootcert=<the Supabase certificate>` added to the string.

Checked on 29 December 2026 on a Postgres 17 project, through the shared **session** pooler:

| What | Result |
|---|---|
| Login attributes, membership, closing a new database, ending its connections | Work |
| Password as a SCRAM verifier | Works |
| Sign-in without TLS | Accepted. Turn on Supabase's SSL enforcement to refuse it |
| The collation of analytical text, `CREATE EXTENSION postgres_fdw`, the grant on the wrapper | Work |
| A foreign table to a second database of the same server | Works |
| Drizzle and Prisma with prepared statements, operational table | Work, with the user name `<role>.<ref>` |
| A user name without `.<ref>` | Refused by the shared pooler: "no tenant identifier provided" |
| Password change behind the pooler | The new password works at once |
| stair's own password change, on one project, with the string on the shared pooler and stair on the direct address or through a local proxy to that pooler | A connected client is disconnected, also one that had run no query. The new password works, the old one is refused |
| stair's own password change, stair and the string on the direct address, one project | The same. One last try of the old password timed out and shows nothing |
| A link from Supabase to a Lake front outside | Not tried |
| With an earlier form of this setup, stair too on the shared pooler, through stair's controller: a string, read and write of an operational table, another project's database refused | Work |

Only the runs of stair's own password change, and of stair on `db.<ref>.supabase.co`, used the
direct address. The dedicated pooler was not tried.

## Not verified

- The dedicated pooler with databases and roles that Stair creates.
- Whether Realtime holds a replication slot on a new project.
- Analytical tables through the string, and a Lake front at an address fit for production.
- GraphQL, and a project with more extensions or roles, with `postgres` closed.
- Drizzle, Prisma and other ORMs with stair's own string.
