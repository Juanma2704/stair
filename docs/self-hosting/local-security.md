# Security of the local install

The quick start runs stair for one person on their own computer. It keeps
stair off your network, but it does not guard against other people, programs
or containers on the same machine.

This covers the Compose quick start in `deploy/quickstart`.

**What it protects**

- Compose publishes one port, on `127.0.0.1` only: the Table API on `8080`
  (`STAIR_PORT`). Docker publishes nothing on your network interfaces.
- Postgres and SeaweedFS publish no port; only containers on the Compose
  network reach them.
- Inside the `stair` container, the controller (`6600`, `6601`), the worker
  (`6700`, `6800`), the metrics endpoints (`9461` to `9463`) and, when Lake is
  on, Lakekeeper (`8181`) listen on loopback. `stair-server all` refuses to
  start with a controller or worker listener on another address unless you set
  `STAIR_ALLOW_REMOTE_ROLES=true`.
- You choose the Postgres password in `.env`, which git ignores; the quick
  start ships none.
- On first start stair creates a bootstrap token (a global service token
  named `bootstrap`) and writes it to `/var/lib/stair/admin-token` in the
  `stair-data` volume, readable only by the container's user. The log names
  the file and never prints the token.
  `docker compose exec stair stair-server admin-token --rotate` replaces it.
- The `stair` container runs as an unprivileged user (uid 10001), not root.

**What it does not protect**

- **Sign-in depends on `STAIR_AUTH_MODE`.** With `off`, which also needs
  `STAIR_ALLOW_UNAUTHENTICATED=true`, the Table API checks no token: anything
  that reaches the port can read and change every org's rows, and stair logs
  a warning at every start with its address inside the container. Org
  documents then need `STAIR_TABLE_API_ADMIN_TOKEN`, and files are refused.
  `enforce` is the default. It checks a bearer token on every route except
  `/healthz` and `/v1/login-config`, and needs your identity provider's
  `STAIR_AUTHN_ISSUER`, `STAIR_AUTHN_AUDIENCE` and `STAIR_AUTHN_JWKS_URL`.
- **The bootstrap token is not a sign-in by itself.** Under `off` nothing
  checks it. Under `enforce` it works only while `service:bootstrap` is listed
  in `STAIR_SUPERADMINS`, and then it reaches every org. Anyone who can run
  `docker` on this machine can read it from the volume.
- **No TLS.** The Table API speaks plain HTTP, and stair talks to the
  quick-start Postgres without TLS (`STAIR_ORG_PG_SSLMODE=disabled`).
- **Superuser database access.** stair connects to the quick-start Postgres
  as its `postgres` superuser.
- **Lake services trust their network.** Lakekeeper runs with its access checks
  off (`allowall`), the SeaweedFS role it assumes trusts any caller, and the
  S3 keys are plain container environment that `docker inspect` shows. They
  are safe only because nothing outside the stack reaches them.
- **No rate or concurrency limits, request timeout or security headers** on
  the Table API yet (backlog B1 in [`SECURITY.md`](https://github.com/Juanma2704/stair/blob/main/SECURITY.md)).
- **No encryption at rest or backups.** Rows and stair's
  state live in the `pgdata`, `stair-data` and `seaweedfs-data` volumes;
  `docker compose down -v` deletes them for good. A copy of `stair-data`
  holds the bootstrap token and Lakekeeper's encryption key, so guard it like
  the token. Keep the `credential-key` secret with any backup: it seals each
  org's database credentials, and stair cannot open those orgs without it.

**Before you expose it**

1. Set `STAIR_AUTH_MODE=enforce`, unset `STAIR_ALLOW_UNAUTHENTICATED`, and set
   the three `STAIR_AUTHN_*` variables (the JWKS URL must be `https`). List
   your administrators in `STAIR_SUPERADMINS`, and add `service:bootstrap`
   only if the bootstrap token should work. See
   [Authentication](/guides/security).
2. Put the Table API behind a reverse proxy that terminates TLS, limits
   requests and adds `nosniff` and `no-store`.
3. Point `STAIR_CATALOG_URL` and `STAIR_ORG_PG_*` at a Postgres you run and
   back up, with a role that has `CREATEDB`, `CREATEROLE` and, for CDC,
   `REPLICATION` rather than a superuser. Turn on TLS for each connection:
   `STAIR_ORG_PG_SSLMODE=required` (with `STAIR_ORG_PG_SSLROOTCERT` for a
   private CA), and `sslmode=verify-full` in `STAIR_CATALOG_URL` and
   `STAIR_LAKEKEEPER_PG_URL`.
4. Rotate the bootstrap token, and give apps org service tokens with the `reader`
   or `writer` role.
5. For Lake tables, use object storage and an Iceberg catalog with their own
   credentials and access control, not the quick-start SeaweedFS and
   Lakekeeper settings.

To report a vulnerability, see [`SECURITY.md`](https://github.com/Juanma2704/stair/blob/main/SECURITY.md).
