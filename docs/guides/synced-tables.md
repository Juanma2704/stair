# Synced tables

A synced table is filled by a pipeline and can still be edited by your app. Use it when you compute
something, such as a risk score per customer, and then people or agents need to work on it.

A [materialized view](/guides/pipelines#materialized-views) always equals its query and is read-only.
A synced table shows the view's rows in a Postgres table, and **edits survive each refresh**.

## Declare one

In TypeScript:

```ts
export const customerScore = table("customer_score", {
  key: ["customer_id"],
  from: scoreView,               // the pipeline fills the view's columns
  columns: { note: c.text() },   // your own columns
});
```

In the project document:

```json
{
  "tables": {
    "customer_score": {
      "kind": "operational",
      "key": ["customer_id"],
      "from": "score_view",
      "columns": [ { "name": "note", "type": "text" } ]
    }
  }
}
```

- The key is required and must be columns of the view.
- The view's columns are filled by the pipeline. `columns` lists only yours, and may be `[]`.
- Your own columns must allow null.
- The view must be in the same document, so analytical tables must be on.

## What happens to edits

| You do | From then on |
|---|---|
| Change a pipeline column | Your value stays. Other cells keep following the view |
| Insert a row | The row is yours. No refresh changes it |
| Delete a row | It stays deleted |

| The view does | After the refresh |
|---|---|
| Returns a key | The row shows your edits, and the view's values elsewhere |
| Stops returning a key | The row is gone. Your edits and own columns are kept aside |
| Returns it again | The row is back, with them |

A view that suddenly returns nothing removes every row it filled. A reader sees the table before a
refresh or after it, never halfway.

## Write to a synced table

::: warning Send only the columns you mean to set
Naming a pipeline column makes an edit, even if the value is the same. If you read a row and send it
back whole, every column of it stops following the view. Use `PATCH` with just the columns you
change.
:::

While a refresh changes rows, only a few writes wait. Others end at once with `503` and
`unavailable`, having changed nothing. Send them again after `Retry-After`. The SDKs try three times.

## Undo edits

An edit wins forever, until a project admin gives it back to the pipeline:

```http
POST /v1/orgs/acme/synced-tables/customer_score/give-back
Stair-By: ana

{ "scope": "rows", "preview": true }
```

| `scope` | Removes |
|---|---|
| `column` | The edits of the column named in `column` |
| `edits` | Every edit |
| `rows` | Every edit, inserted row and delete. Rows the view lacks are deleted |

With `"preview": true` nothing changes and the reply counts what would. API keys, deploy keys and
hosted MCP sessions cannot call this.

## Change columns

| Change | What happens |
|---|---|
| The view adds a column | It appears at the end and fills at the next refresh |
| The view drops a column | The column and its values stay, and stop refreshing |
| The view renames a column | Use `moveEdits` (`.moveEdits("tier", "risk")`) to carry edits over |
| A column changes type, or the key changes | Refused. Use a new column name or a new table |

Only a project admin can add or remove `from`, or change a view that feeds a synced table. A deploy
key cannot. Removing `from` keeps the rows but forgets which cells you edited.

A table that has an analytical copy, or ever had one, cannot take `from`. With change capture on,
declare a new table instead.

## Limits

- No view can read a synced table, and no pipeline can watch or copy it.
- A large refresh can need several times the table's size in free disk for a while.
- Everyone who may read the table sees the view's values, including values that came from tables
  they cannot read. The plan names the dataset.
