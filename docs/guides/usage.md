# Usage

Stair counts what each project uses. It gives quantities, not prices.

| Unit | Counts |
|---|---|
| `storage_operational_bytes` | Operational tables, in byte-hours |
| `storage_lake_bytes` | Analytical tables, in byte-hours |
| `storage_files_bytes` | Files, in byte-hours |
| `requests` | Data, statement, function and file calls, and successful scheduled runs |
| `workflow_seconds` | Time spent refreshing materialized views |

## Read it

You need project admin rights, or the admin token.

```sh
stair usage --org acme --from 2026-12-01T00:00:00Z --to 2027-01-01T00:00:00Z --granularity month
```

```http
GET /v1/orgs/acme/usage?from=…&to=…&granularity=day&unit=requests
```

`granularity` is `hour` (at most 31 days), `day` (default) or `month`. The default range is this UTC
month so far.

## Storage in GB-months

```text
GB-months = value / 744,000,000,000
```

That is 10^9 bytes for the 744 hours of a 31-day month.

A month closes on the 3rd of the next one. Until then `closed` is `false` and numbers can move.
