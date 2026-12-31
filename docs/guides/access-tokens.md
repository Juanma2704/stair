# Access tokens

An access token lets a script, a CI job or an agent act as **you**, without your sign-in.

## When to use one

| You want | Use |
|---|---|
| An agent or CI to do what you can do | An access token |
| An app to read and write one project | A [service token](/guides/api-keys#service-tokens) |
| A build to apply structure | A [deploy key](/guides/api-keys#deploy-keys) |

## Create one

Sign in, then:

```sh
stair login
stair access-token create agent --project <id> --expires 30
```

The token is printed once. Save it where the script reads secrets.

| Option | Meaning |
|---|---|
| `--project <id>` | Works in this project only. Without it, in all your projects |
| `--expires <days>` | 1 to 90. Default 7 |

## Use it

```sh
export STAIR_URL=https://stair.example.com
export STAIR_ORG=<project id>
export STAIR_TOKEN=<the access token>

stair tables
stair query "select count(*) from orders"
```

The [local MCP server](/guides/mcp) and the SDK clients take it in the same variable.

## What it can do

| Action | Access token |
|---|---|
| What your membership of the project allows | ✓ |
| List the projects you created and still belong to | ✓ |
| Superadmin actions | ✗ |
| Create, list or revoke access tokens | ✗ |

In the open edition, only superadmins have rights as people, and an access token never has superadmin
rights. Use a [service token](/guides/api-keys#service-tokens) there. Access tokens are for the
[enterprise edition](/enterprise/), where people are members of projects.

## Manage them

```sh
stair access-token list
stair access-token revoke <id>
```

You can have 20 live tokens. Sign-in must be on.

## If one leaks

Revoke it. Then check what it made: projects, keys and members it created stay. The Table API logs
each request with the token's id.

## Next

- [API keys and tokens](/guides/api-keys)
- [Access control](/guides/access-control)
