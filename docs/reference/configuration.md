# Configuration

Stair is configured with environment variables. These are the ones most installs set; there are
more, mostly for tuning and Kafka. A value that is set but malformed stops the process at start.
`stair-server check-config` shows what is in effect.

## Every process

| Variable | Default | Meaning |
|---|---|---|
| `STAIR_DEPLOYMENT` | `cloud` | `dev`, `oss` or `cloud`. `stair-server` sets `oss` when it is unset. See [Deployment](/guides/deployment). |
| `STAIR_SECRETS_DIR` | `/run/secrets` | Folder holding secret files. |

## Controller addresses

`STAIR_CONTROLLER_ADDR`, `STAIR_TABLE_API_CONTROLLER_URL` and
`STAIR_TABLE_API_ORG_URL` each take one `host:port`, or a comma-separated list, with
or without `http://`. A name may resolve to several hosts. The caller asks every one
and uses the controller that leads.

## Controller

| Variable | Default | Meaning |
|---|---|---|
| `STAIR_CATALOG_URL` | required | `postgres://user@host:port/db?sslmode=…` (no password in the URL). `sqlite:` only under `dev`. |
| `STAIR_CATALOG_PASSWORD_NAME` | | Secret holding the catalog password. |
| `STAIR_CONTROL_LISTEN` | `0.0.0.0:6600` | Control port for workers and the Table API. |
| `STAIR_ORG_LISTEN` | unset | Org service for the Table API's org document routes. Unset binds nothing. |
| `STAIR_STOP_WAIT_SECS` | unset | How long, in whole seconds, a stopping controller waits for its running work, deploys included, before it aborts it and frees the lead. Unset waits without a limit. With [two controllers](/guides/deployment#run-two-controllers), set `5`: the next leader finishes a deploy that was cut. |
| `STAIR_ORG_PG_HOST` | | Org server host. |
| `STAIR_ORG_PG_PORT` | `5432` | Org server port. |
| `STAIR_ORG_PG_USER` | | Account that creates org databases and roles. |
| `STAIR_ORG_PG_PASSWORD_SECRET` | | Secret holding that account's password. |
| `STAIR_ORG_PG_SSLMODE` | `disabled` | `disabled` or `required`. |
| `STAIR_DATABASE_LOGIN_ADDRESS` | unset | Public `host:port` of the Postgres server itself, or of Supabase's shared session pooler. Setting it gives each project a [connection string](/database/connect#for-the-operator). |
| `STAIR_LAKE_FRONT_ADDRESS` | unset | `host:port` at which Postgres reaches the Lake front. Unset: the string has operational tables only. |
| `STAIR_LAKE_LOG` | `pg` | change log backend: `pg` (PgLog) or `kafka`. |
| `STAIR_LAKE_ENGINE` | `off` | `on` serves Lake tables. |
| `STAIR_FILES` | `off` | `on` turns on the file routes. |
| `STAIR_SINK_ALLOW` | | Hosts sinks may reach, outside `oss`. [Sinks](/guides/sinks) need the enterprise edition. |
| `STAIR_PROJECTS_PER_CREATOR` | `10` | Orgs one non-superadmin may create. Enterprise edition; the open edition ignores it. |
| `STAIR_PROJECT_CEILING` | `512` | Orgs on the instance. Enterprise edition; the open edition ignores it. |

No variable changes how many orgs an installation serves: the open edition serves
[one](/concepts#one-project-per-installation), and `stair-enterprise-server` serves many. With the
processes apart, the Table API's data routes answer `503 unavailable` after more than 60 seconds
without an answer from the controller, so a longer controller restart takes them down.

Secrets: `credential-key` (base64 of 32 random bytes), `control-token-worker`,
`control-token-table-api`, and the two passwords named above.

## Worker

| Variable | Default | Meaning |
|---|---|---|
| `STAIR_CONTROLLER_ADDR` | required | [Controller address](#controller-addresses), for example `http://controller:6600`. |
| `STAIR_WORKER_LISTEN` | `0.0.0.0:6700` | Worker port. |
| `STAIR_WORKER_ADVERTISE_HOST` | unset | Host name or IP address, without a port, that the controller and the Table API dial to reach this worker. Unset: the address of `STAIR_WORKER_LISTEN`, or, when the worker listens on all addresses, its local address on the route to the first controller address (loopback when the controller is on the same host). Set it when the worker has several networks, or sits behind address translation. |
| `STAIR_QUERY_LISTEN` | unset | Flight SQL address for Lake reads. Unset serves none. |
| `STAIR_WORKER_SLOTS` | | How many tasks this worker takes. |
| `STAIR_LAKE_COMMIT_INTERVAL_MS` | `60000` | How long a Lake table buffers before it commits, from `1000` to `60000` whole milliseconds. A value outside the range stops the worker at start. Shorter is fresher and writes more files and snapshots. |
| `STAIR_PGLOG_*` | | As for the Table API, below. |
| `STAIR_ICEBERG_URI`, `STAIR_ICEBERG_WAREHOUSE` | | Iceberg REST catalog, for Lake tables. |

Secret: `control-token-worker`.

## Table API

| Variable | Default | Meaning |
|---|---|---|
| `STAIR_TABLE_API_LISTEN` | `127.0.0.1:8080` | Listen address. |
| `STAIR_TABLE_API_CONTROLLER_URL` | required | [Controller address](#controller-addresses) of the control port. |
| `STAIR_LAKE_FRONT_LISTEN` | unset | `ip:port` of the Lake front, which Postgres reads analytical tables from. Unset serves none. |
| `STAIR_TABLE_API_ORG_URL` | | [Controller address](#controller-addresses) of the org service, the controller's `STAIR_ORG_LISTEN`. Required with an admin token or `enforce`; `check-config` reports it unset. |
| `STAIR_TABLE_API_ADMIN_TOKEN` | unset | Operator token for the org document routes. At least 32 bytes; no `.` under `enforce`. |
| `STAIR_APPLY_TIMEOUT_SECS` | `60` | Deadline of every org call, in whole seconds, 1 to 3600. The `stair` CLI reads the same name and waits for a reply twice that long plus 90 s; set it the same for both. See [Slow applies](/guides/deployment#slow-applies). |
| `STAIR_AUTH_MODE` | `enforce` under `oss` | `off` or `enforce`. Must be set under `dev` and `cloud`. |
| `STAIR_ALLOW_UNAUTHENTICATED` | | `true` is needed as well for `off` under `oss`. |
| `STAIR_AUTHN_ISSUER` | | IdP issuer. Required under `enforce`. |
| `STAIR_AUTHN_AUDIENCE` | | Expected audience. Required under `enforce`. |
| `STAIR_AUTHN_JWKS_URL` | | IdP signing keys, `https` only. Required under `enforce`. |
| `STAIR_SUPERADMINS` | | Comma list of `user:<subject>` and `service:<name>`. |
| `STAIR_AUTHN_CLI_DEVICE_URL`, `STAIR_AUTHN_CLI_TOKEN_URL`, `STAIR_AUTHN_CLI_CLIENT_ID` | | All three or none: device-code sign-in for `stair login`. |
| `STAIR_PGLOG_BUCKET` | required | S3 bucket for PgLog objects. |
| `STAIR_PGLOG_PREFIX` | required | Key prefix in that bucket. |
| `STAIR_PGLOG_REGION` | | Bucket region. |
| `STAIR_PGLOG_ENDPOINT` | | S3-compatible endpoint URL. |
| `STAIR_PGLOG_PATH_STYLE` | `false` | Path-style addressing, for most local S3 services. |
| `STAIR_PGLOG_INLINE_BYTES` | | Batches up to this size stay in Postgres. |

| `STAIR_TABLE_API_STATEMENT_CACHE` | on | `off` stops database sessions keeping prepared statements. Needed behind a pooler in transaction mode without protocol-level prepared statements. |
| `STAIR_METRICS_LISTEN` | loopback | Where the Prometheus metrics are served. |

Secret: `control-token-table-api`.

### Table API limits

| Variable | Default |
|---|---|
| `STAIR_TABLE_API_MAX_ROWS` | 1,000 rows per read |
| `STAIR_TABLE_API_MAX_RESULT_BYTES` | 10 MiB per reply |
| `STAIR_TABLE_API_MAX_BODY_ROWS` | 1,000 rows per write |
| `STAIR_TABLE_API_MAX_BODY_BYTES` | 1 MiB per body |
| `STAIR_TABLE_API_MAX_IN_LIST` | 500 values in an `in` filter |
| `STAIR_TABLE_API_MAX_URL_BYTES` | 8,192 bytes |
| `STAIR_TABLE_API_MAX_SQL_BYTES` | 8,192 bytes per statement |

### Files

| Variable | Meaning |
|---|---|
| `STAIR_TABLE_API_FILES_S3_BUCKET` | Bucket for org files. |
| `STAIR_TABLE_API_FILES_S3_REGION`, `…_ENDPOINT`, `…_PATH_STYLE` | As for PgLog. |
| `STAIR_TABLE_API_FILES_MAX_BYTES` | Largest file. |

## Checking a configuration

`stair-server check-config` prints the effective values, then one `problem:` line
for each thing a start would refuse, and exits non-zero when it printed any. It
never prints a secret value. It fills the loopback defaults of `stair-server all`
first, and reports a missing or invalid secret, a `STAIR_CONTROL_LISTEN` whose port
or host differs from `STAIR_CONTROLLER_ADDR` or `STAIR_TABLE_API_CONTROLLER_URL`
(a listen host of `0.0.0.0` or `[::]` matches any host), and an unset
`STAIR_TABLE_API_ORG_URL`.

`stair-server check-config --role controller|worker|table-api` fills no defaults.
It checks that role alone: its secrets, the variables its config requires, and
`STAIR_CONTROL_LISTEN` set without the dial variable (worker, Table API).

## Secrets

A deployment secret named `<name>` resolves from an environment variable with exactly
that name first, then from the file `$STAIR_SECRETS_DIR/<name>`.

You supply `credential-key`, `control-token-worker` and `control-token-table-api` as
files in that folder. `stair-server` never creates them. A start with one missing
stops and names it. A `credential-key` that is not 32 bytes of standard base64 with
padding, an empty token, or two equal tokens also stops the start and names the file.
The controller (and `all`) reads all three, the worker reads `control-token-worker`,
and the Table API reads `control-token-table-api`.

A secret that an org document names (a sink password) resolves only from
`$STAIR_SECRETS_DIR/orgs/<org>/<name>`.

S3 credentials come from the usual AWS sources (environment, profile or instance
role).

