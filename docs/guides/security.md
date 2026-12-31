# Sign-in and tokens

The Table API is the only part of Stair that clients reach. It checks a token on every request.
Clients never receive a database password.

## Two modes

`STAIR_AUTH_MODE` on the Table API:

| Mode | Meaning |
|---|---|
| `enforce` | Every route except `/healthz` and `/v1/login-config` needs a token. The default under `oss` |
| `off` | Rows, SQL and functions accept any request. Under `oss` it also needs `STAIR_ALLOW_UNAUTHENTICATED=true` |

::: danger
With `off`, anyone who reaches the Table API can read and change every project's data. Use it only on
a machine nobody else can reach.
:::

## Kinds of token

| Token | Made for | Reaches |
|---|---|---|
| Identity provider token | People | What their membership allows. Superadmin if listed |
| [Service token](#service-tokens) | Apps, scripts, agents | One project |
| [Access token](#access-tokens) | An agent or CI acting as you | What you can do, never superadmin |
| [Deploy key](#deploy-keys) | A production build | One project's document only |
| Admin token (`STAIR_TABLE_API_ADMIN_TOKEN`) | The operator | Project document routes only |

Send any of them as `Authorization: Bearer <token>`.

## Turn sign-in on

Set these on the Table API, with any identity provider that issues signed JWTs:

```sh
STAIR_AUTH_MODE=enforce
STAIR_AUTHN_ISSUER=https://idp.example.com/
STAIR_AUTHN_AUDIENCE=stair
STAIR_AUTHN_JWKS_URL=https://idp.example.com/.well-known/jwks.json   # https only
STAIR_SUPERADMINS=user:<your subject id>
```

`STAIR_SUPERADMINS` lists `user:<subject>` and `service:<name>`, comma separated. Superadmins create
and delete projects.

A first install can use a token in place of a person: `stair-server` writes a token named
`bootstrap` to `/var/lib/stair/admin-token` on first start. It works only while
`service:bootstrap` is in `STAIR_SUPERADMINS`. The [open-source quickstart](/quickstart-open-source) does
this. Replace it with `stair-server admin-token --rotate`.

## Service tokens

```sh
stair token create ci --role writer --org acme   # printed once
stair token list --org acme
stair token revoke <id> --org acme
```

Roles are `reader`, `writer` and `admin`. In the [enterprise edition](/guides/agent-apps), a service
token is a secret of an API key, and its grants decide what it can do.

A new token works at once. A revoked one can keep working for up to 30 seconds.

## Access tokens

An [access token](/guides/access-tokens) lets an agent or a CI job act as you without your sign-in:

```sh
stair login
stair access-token create agent --project <id> --expires 30
```

It lasts 7 days unless you say otherwise, 90 at most. It can't manage access tokens and never has
superadmin rights. Without `--project` it covers all your projects.

If one leaks, revoke it, then check what it made: projects, keys and members it created stay. The
Table API logs each request with the token's id.

In the open edition, a person who is not a superadmin has no role in any project, so their access
token opens nothing.

## Sign in from the CLI

```sh
stair login --url https://stair.example.com   # sign in, then pick a project
stair project list
stair whoami
```

The console's **Connect** button shows this command for the project you are in.

`stair login` saves a profile in `~/.config/stair/profiles.toml`. For browser sign-in with a device
code, set these three on the Table API:

```sh
STAIR_AUTHN_CLI_DEVICE_URL=https://idp.example.com/oauth/device/code
STAIR_AUTHN_CLI_TOKEN_URL=https://idp.example.com/oauth/token
STAIR_AUTHN_CLI_CLIENT_ID=<public client id>
```

Or give a token with `stair login --token-stdin`.

## Deploy keys

A deploy key lets `stair deploy` apply your app's structure from a build. `stair init` makes one.

```sh
stair deploy-key create web --org acme
stair deploy-key list --org acme
stair deploy-key revoke <id> --org acme
```

It can read the document and state, plan and apply. It never reads rows, makes tokens or manages
members. It also cannot change `sinks`, `sources`, `stream` or `settings`, move a table to another
dataset, or change what fills a synced table. It **can** change functions, schedules and pipelines,
so keep it to production builds.

## Database connection

A project's [connection string](/database/connect) is a user and a password on Postgres itself. It
has full access to the project and skips stair's sign-in, roles, grants, row rules and logs. Only
an admin or a superadmin can see it; API keys are refused. Removing a person or a key does not end
it: change the password with `stair db password`.

## Secrets

Stair seals each project's database passwords with your `credential-key`. Project documents name
secrets; they never contain their values.
