# Replication

Stair can keep copies of your tables: an analytical copy for heavy queries. It copies what is there, then follows the changes.

## Before you start

| To copy | You need |
|---|---|
| Operational tables into analytical tables | [Analytical tables](/guides/lake) on, and [Postgres set up for change capture](/guides/postgres#change-capture) |

Replication uses replication slots, connections and storage on your Postgres.

## Analytical copy

One setting copies every operational table:

```json
{ "settings": { "cdc": true } }
```

Your analysis then reads the copy, not your app's database. The copy follows deletes, so it is not a
backup.

## Next

- [Monitor replication](/database/replication-monitoring)
