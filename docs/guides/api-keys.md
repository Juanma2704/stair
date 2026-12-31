# API keys and tokens

Every request to Stair carries a token. Which one you use depends on where the code runs.

## Which one do I use?

| You have | Use |
|---|---|
| A running app's server | A [service token](#service-tokens), `reader` or `writer` |
| A production build that applies structure | A [deploy key](#deploy-keys) |
| An agent or CI job that acts as you | An [access token](/guides/access-tokens) |
| A person in the console or CLI | Their sign-in |
| The first minutes of a new server | The [admin token](#the-first-admin-token) |

## How they work

A token says which app, agent or person is calling. It does not say which of your app's users is
using the app: your server knows that, and passes it to functions as an argument.

| Token | Reaches |
|---|---|
| Service token | One project, with its role |
| Deploy key | One project's document |
| Access token | What you can do |
| Admin token | Project document routes |
| Identity provider token | What the person's membership allows |

::: warning Every token is secret
Keep every token on your server, and call Stair from there.
:::

## Service tokens

```sh
stair token create web --role writer --org acme    # printed once
stair token list --org acme
stair token revoke <id> --org acme
```

| Role | Can |
|---|---|
| `reader` | Read rows, run `SELECT` and call read-only functions |
| `writer` | Also write rows and call functions that write |
| `admin` | Also change the project document and manage tokens |

In the [enterprise edition](/guides/agent-apps), a service token is a secret of an API key, and the
key's grants decide what it can do.

## Use one in your app

```sh
# .env, never committed
STAIR_URL=https://stair.example.com
STAIR_ORG=acme
STAIR_TOKEN=<the token>
```

```ts
import { Client } from "stairlabs";

const client = new Client();   // reads the three variables
```

Over HTTP:

```sh
curl -H "Authorization: Bearer $STAIR_TOKEN" $STAIR_URL/v1/orgs/$STAIR_ORG/whoami
```

## Deploy keys

```sh
stair deploy-key create web --org acme
stair deploy-key list --org acme
stair deploy-key revoke <id> --org acme
```

A deploy key reads the document and state, plans and applies. It never reads rows or manages members.
It can change functions, schedules and pipelines, so give it to production builds only.

## The first admin token

On first start, `stair-server` writes a token named `bootstrap` to
`/var/lib/stair/admin-token`. It works while `service:bootstrap` is in `STAIR_SUPERADMINS`. Replace
it with `stair-server admin-token --rotate`, and remove it from the list once your own sign-in works.

## If a token leaks

1. Make a new token and move your app to it.
2. Revoke the old one. It can keep working for up to 30 seconds.
3. Check what it did in the [execution log](/guides/logs).

## Keep them safe

- Keep tokens out of Git, chat, tickets and screenshots.
- Never put a token in a URL.
- One token per app or agent, with the lowest role that works.

## Next

- [Access control](/guides/access-control)
- [Sign-in settings](/guides/security)
