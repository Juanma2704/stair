# Observability for stair (P13.9)

Every stair process serves its metrics in the Prometheus text format on a listener of its
own, apart from the API it serves, and only `GET /metrics` answers there.

| Process | Default listener |
|---------|------------------|
| stair-table-api | `127.0.0.1:9461` |
| stair-controller | `127.0.0.1:9462` |
| stair-worker | `127.0.0.1:9463` |
| stair-mcp-http | `127.0.0.1:9464` |

- `STAIR_METRICS_LISTEN=host:port` moves a listener; `STAIR_METRICS_LISTEN=off` turns it off.
- A listener off loopback refuses to start unless `STAIR_METRICS_TOKEN_NAME` names a secret
  (resolved like every other secret) of at least 32 bytes. Scrapers then send
  `Authorization: Bearer <token>`; anything else gets 401.

## Look at it

```sh
curl -s 127.0.0.1:9461/metrics | grep '^stair_http'
```

## Files here

| File | What it is |
|------|------------|
| `prometheus.yml` | Scrape configuration for one host, with the token form for a remote scraper |
| `alerts.yml` | Alerting rules: errors, latency, freshness, CDC lag, dependencies, controller, processes |
| `grafana/stair-overview.json` | One dashboard over every family; import it and pick the Prometheus data source |

Thresholds in `alerts.yml` are starting points; tune them once the P13.8 benchmark runs show
what normal looks like. Metric names and labels follow the rules in
`crates/stair-metrics/src/lib.rs`, and each crate's metrics test checks them.
