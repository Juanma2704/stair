# Webhooks

::: info Enterprise edition
:::

A webhook sends a table's changes out as they happen. Stair posts signed batches to
[the integration layer](/enterprise/connectors#integrations), its companion service, which turns them into messages or
files, such as Gmail mails or Google Drive files.

## How it works

1. A row is inserted, updated or deleted.
2. The change reaches the project's change log.
3. A worker posts it to the integration layer, signed, in a batch.

The write itself does not wait for delivery.

## Set it up

The server needs:

| Setting | On | Meaning |
|---|---|---|
| `STAIR_INTEGRATIONS_URL` | Controller | Where batches go |
| `integrations-signing` secret | Worker | The key batches are signed with |

The table must be an analytical table, or an operational one with
[change capture](/database/replication) on.

## Create a webhook

```json
{ "sinks": { "notify": { "type": "webhook", "exports": ["alerts"] } } }
```

```sh
stair config add sink notify --spec '{"type": "webhook", "exports": ["alerts"]}'
stair config apply
```

An optional `fields` object picks what each row becomes. Put a column name in double braces to
insert its value.

## What is sent

Each batch names the project and table, and holds its events in order:

```json
{ "event_id": "…", "partition": 0, "op": "put",    "row": { "id": 7, "level": "high" }, "key": { "id": 7 } }
{ "event_id": "…", "partition": 0, "op": "delete", "key": { "id": 7 } }
```

Delivery is at least once, so the same event can arrive twice. Its `event_id` stays the same.

## Watch it

Deliveries show in the [execution log](/guides/logs) with `kind=eq.webhook`.

## Next

- [Replication](/database/replication)
- [Connector sources](/enterprise/connectors)
