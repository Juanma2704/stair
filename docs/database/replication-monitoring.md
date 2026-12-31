# Monitor replication

Check that copies are running, see how far behind they are, and fix the ones that stopped.

## See the state

```sh
stair config list table      # each table, its state and a detail
```

The same is at `GET /v1/orgs/{project}/state`.

| State | Meaning |
|---|---|
| `pending` | Being set up |
| `live` | Running |
| `failed` | Stopped with an error; read the detail |

## Read the logs

The [execution log](/guides/logs) records what failed:

```http
GET /v1/orgs/acme/logs?status=eq.failed
```

The server's own log names the table and the reason. It never prints a row or a secret.

## Metrics

Each process serves Prometheus metrics on its own port: Table API `9461`, controller `9462`, worker
`9463`. `deploy/observability/` has a scrape file, alert rules and a Grafana dashboard. The rules for
replication include:

| Alert | Means |
|---|---|
| `StairCdcLagHigh` | Change capture is falling behind |
| `StairCdcWalAtRisk` | Postgres may drop changes that are not read yet |
| `StairLakeFreshnessHigh` | Analytical tables are behind |
| `StairLakeCommitsFailing` | Commits to analytical tables fail |

## When a copy stops

1. Read the detail in `stair config list table` and the log.
2. Fix the cause. A passing error is retried by itself.

## When a copy lags

- Is a worker running, and does it have free slots (`STAIR_WORKER_SLOTS`)?
- For change capture, check the replication slot on your Postgres. An unread slot keeps disk in use.

## Next

- [Replication](/database/replication)
- [Self-hosting](/self-hosting/)
