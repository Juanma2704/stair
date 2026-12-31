# Self-hosting

Run Stair on your own servers. Your data stays in your Postgres and your S3, and Stair is open
source under Apache-2.0.

## Get started

| Way | Best for | Guide |
|---|---|---|
| Docker Compose | One server, quickest | [Self-hosting with Docker](/self-hosting/docker) |
| Separate processes | Failover, or scaling workers | [Processes and failover](/guides/deployment) |
| Kubernetes | The [enterprise edition](/enterprise/) | Ships with the enterprise edition |

## Self-hosting or local development?

| | Local development | Self-hosting |
|---|---|---|
| Who reaches it | Only your machine | Your apps and your team |
| Sign-in | The first admin token | Your identity provider |
| TLS | None | A proxy in front |
| Data | Can be thrown away | Backed up |

For local work, see [Local development](/local-development/).

## What is yours to do

- Run the servers and keep them updated.
- Run Postgres, and back it up.
- Keep the [keys](/self-hosting/keys) safe.
- Put TLS and rate limits in front of the Table API.
- Watch the logs and metrics.

## What you need

| Part | Needed for |
|---|---|
| Postgres 16 or later, with `CREATEDB` and `CREATEROLE` | Everything |
| `REPLICATION` on that role, and `wal_level=logical` | Change capture |
| S3 and an Iceberg REST catalog | Analytical tables |
| S3 | Files |
| An identity provider with signed JWTs | Sign-in for people |

## Guides

- [Self-hosting with Docker](/self-hosting/docker)
- [Self-hosted keys](/self-hosting/keys)
- [S3 storage](/self-hosting/s3)
- [Docker Hub image](/guides/docker)
- [Processes and failover](/guides/deployment)
- [Postgres requirements](/guides/postgres)
- [Configuration](/reference/configuration)
