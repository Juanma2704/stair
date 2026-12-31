# Keys for apps and agents

::: info Enterprise edition
API keys with their own grants need the [enterprise edition](/enterprise/). In the open edition, use a
[service token](/guides/api-keys#service-tokens) with a `reader` or `writer` role.
:::

Give each app and agent its own key, with only the tables it needs. A support bot can read orders and
never see invoices.

## Create a key

Signed in as yourself:

```sh
stair token create support-bot --role reader --read orders --read customers --org acme
```

This prints the token once and grants `reader` on each table. The `--role` flag is required by the
command, but the enterprise edition ignores it: a key holds only its grants and groups.

## Use it

```sh
export STAIR_URL=https://stair.example.com
export STAIR_TOKEN=<the printed token>
export STAIR_ORG=acme
```

```ts
const client = new Client();
const tables = await client.tables();                 // only what this key may read
const page = await client.table("orders").select().limit(20);
```

A table without a grant looks the same as a table that does not exist.

## Every key has an owner

| Made by | The key |
|---|---|
| A member | Belongs to them. It never holds more than they do, and is removed when they leave |
| An admin | Belongs to the project. No cap, and it stays when the admin leaves |

A member may own up to 10 keys (an admin can change the limit), with two live secrets each.

## Change, rotate, remove

```sh
stair access table set invoices service:support-bot reader
stair access table remove invoices service:support-bot
stair token access support-bot     # what it may do
stair token add support-bot        # a second secret, to rotate
stair token secrets support-bot    # secret ids
stair token revoke <id>            # stop one secret
stair token remove support-bot     # remove the key and its grants
```

## Actions instead of tables

Grant a key `writer` on a [function](/guides/functions), such as `refund_order`, and it can do that
one thing without write access to the tables behind it. The key's owner must be able to do it too.

```sh
stair access function set refund_order service:support-bot writer
```

A key cannot manage members, grants or other keys.
