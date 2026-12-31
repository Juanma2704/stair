# Execution log

Stair records what ran in a project: functions, view refreshes, sources, webhooks, sinks and refused
requests. Read it in the console's **Logs** page or over HTTP.

```http
GET /v1/orgs/acme/logs?status=failed&limit=50
```

It returns the last 24 hours unless you give a start time, 100 entries at a time, newest first.

| Filter | Example |
|---|---|
| `time` | `time=gte.2026-12-01T00:00:00Z` |
| `kind` | `kind=eq.function` |
| `status` | `status=eq.failed` |
| `name`, `caller`, `trace_id` | `name=eq.close_ticket` |

Each entry has `id`, `time`, `kind`, `name`, `status`, `duration_ms`, `code`, `message`, `row_count`,
`run_id`, `caller`, `trace_id`, `caller_span_id` and `key_owner`.

| Kinds | Who sees them |
|---|---|
| `function`, `view`, `source`, `webhook`, `sink` | Writers and admins |
| `refused`, `read`, `write` | Project admins |

This is a record of what ran, not a complete audit trail.

## Watch in your terminal

While you build, run `npx stair logs` from your app's folder. It prints function runs and their
failure codes as they happen. See
[Watch function runs](/guides/sdk-deploy#watch-function-runs).

## Trace an agent run

With `"settings": {"traces": {}}` in the project document, a request that carries a sampled
`traceparent` header also records each table it read or wrote. Filter by `trace_id` to follow one
agent run, under the same id your tracing tool uses.
