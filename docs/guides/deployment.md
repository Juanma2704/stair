# Processes and failover

Run the controller, workers and Table API apart, so that each can restart or scale on its own.

## One process

`stair-server all` runs the controller, one worker and the Table API in one process. The
[open-source quickstart](/quickstart-open-source) runs it with Docker Compose.

On first start it writes an admin token to `/var/lib/stair/admin-token`.

The published image is `juanmartinvarela/stair-server:0.2.0-rc.1`. See [Docker Hub image](/guides/docker).

## Separate processes

| Process | Command | Listens on |
|---|---|---|
| Controller | `stair-server controller` | `STAIR_CONTROL_LISTEN` (`0.0.0.0:6600`), `STAIR_ORG_LISTEN` |
| Worker | `stair-server worker` | `STAIR_WORKER_LISTEN` (`0.0.0.0:6700`), `STAIR_QUERY_LISTEN` |
| Table API | `stair-server table-api` | `STAIR_TABLE_API_LISTEN` (`127.0.0.1:8080`) |

Only the Table API should be reachable from outside. Build from source with
`cargo build --release -p stair-server`.

## Deployment kind

`STAIR_DEPLOYMENT` on every process:

| Value | For | Effect |
|---|---|---|
| `dev` | Your own machine | Allows a SQLite catalog; skips role checks |
| `oss` | Self-hosting. `stair-server`'s default | Role checks on; open edition |
| `cloud` | A hosted, multi-tenant service. Needs the [enterprise edition](/enterprise/) | Role checks on; Iceberg catalog needs sign-in; sinks need an allow list |

## Secrets

Each is read from an environment variable with its exact name, or a file in `STAIR_SECRETS_DIR`
(default `/run/secrets`).

| Secret | Controller | Worker | Table API |
|---|---|---|---|
| `credential-key` (32 random bytes, base64) | ✓ | | |
| `control-token-worker` | ✓ | ✓ | |
| `control-token-table-api` | ✓ | | ✓ |
| Your Postgres and catalog passwords | ✓ | | |

Keep `credential-key` with your backups: without it Stair cannot open the
project databases.

## Check your settings

```sh
stair-server check-config
stair-server check-config --role worker
```

It prints every value in effect and one `problem:` line for each thing a start would refuse. It never
prints a secret.

## Run two controllers

A second controller waits and takes over when the leader stops or its server dies.
This works on any setup. The open edition does not promise failover. The enterprise
edition has a ready Kubernetes setup.

Measured on a local three-node cluster, when the leader's server lost power: the second
controller led after 10 to 13 s, and deploys, new projects and workflows worked again
within about 13 s.

- Run the controllers on different servers, against the same catalog. The catalog must
  be Postgres, reached by a direct or session-mode connection, not a transaction
  pooler.
- Give every copy of every process the same secrets and settings. That includes
  `credential-key` and the control tokens.
- Give workers and the Table API every controller, as a list or as one name that
  resolves to all of them: see [Controller addresses](/reference/configuration#controller-addresses).
- Set `STAIR_STOP_WAIT_SECS=5` on the controllers.
- A waiting controller opens its ports and answers only the gRPC health check. The
  check of the empty service name answers `SERVING` on every copy. Use it for
  readiness, so that a rolling upgrade can go on. The check of
  `stair.control.StairControl` answers `SERVING` only on the leader.
- For workers and the Table API to stay up too, run at least two of each, and put the
  Table API copies behind a load balancer that checks `GET /healthz`.

During a takeover an apply takes longer, and the command waits for it: see
[Slow applies](#slow-applies).

## Upgrade

Upgrade the controllers first, then the workers, then the Table API. A worker that is
not upgraded yet is not protected from a controller that lost the lead.

::: warning The first upgrade to failover
No deploy may run while you upgrade from a version without failover. The old
controller does not record its deploys, so the new one cannot finish them.
:::

## Check health

`GET /healthz` needs no token.

## Before you expose it

1. Keep `STAIR_AUTH_MODE=enforce` and [connect your identity provider](/guides/security#turn-sign-in-on).
2. Put a proxy that ends TLS and limits request rates in front of the Table API. It speaks plain HTTP.
3. Use a Postgres you back up, with TLS (`STAIR_ORG_PG_SSLMODE=required`) and a role with
   `CREATEDB`, `CREATEROLE` and, for change capture, `REPLICATION` rather than a superuser.
4. Rotate the first admin token and remove `service:bootstrap` from `STAIR_SUPERADMINS`.
5. For analytical tables, use object storage and an Iceberg catalog with their own access control,
   not the quickstart's.

The quickstart protects against the network, not against other users of the same machine: anyone who
can run `docker` there can read its token.

## Database connections

Each project can have a [Postgres connection string](/database/connect). It stays off until you set
`STAIR_DATABASE_LOGIN_ADDRESS`. Read [For the operator](/database/connect#for-the-operator) first:
setting it promises that the Postgres server serves one customer only.

## Slow applies

An org call that outruns `STAIR_APPLY_TIMEOUT_SECS` (default 60 s, at most 3600) answers
504 `timeout`, retry `with_care`. The apply may be partly done, and it keeps running on the
controller. Run the same `stair config apply` again: it waits for the org lock and resumes. A slow
hosted Postgres may need a larger value.

A deploy that is cut, because the controller stopped or lost the lead, is finished by the
next leader. You do not send it again: the Table API and the `stair` CLI send it again by
themselves, with the same deploy id, and it runs once. The command takes longer. The Table
API goes on for twice the limit plus 60 s, and the CLI for 30 s more. Set the same value in
the Table API and in the environment of `stair`. A proxy in front of the Table API that
gives up sooner does not stop the deploy, and `stair config apply` then sends it again. Your own
HTTP client can do the same with an [`Idempotency-Key`](/reference/api). Without one, look
at the project's state when you lose the Table API.

## Hosted Postgres

See [Postgres requirements](/guides/postgres), [Neon](/postgres/neon) and [Supabase](/postgres/supabase).
