# CLI workflows

Keep a project's structure in files, review each change as a plan, and apply it where you choose.

## Before you begin

Install the [CLI](/local-development/cli-getting-started) and sign in. For a local server, follow
[Sign in to a local server](/local-development/cli-getting-started#sign-in-to-a-local-server).

## The `.stair` folder

| File | What it is | Commit it? |
|---|---|---|
| `.stair/<project>.json` | The project document you edit | Yes, if you manage the project with the CLI |
| `.stair/<project>.json.revision` | The revision it came from | Yes, with the document |
| `.stair/org` | The project chosen in this folder | Your choice |
| `.stair/dev.json` | Written by `stair dev`. Holds a token and a password | **Never** |

The project document names secrets and never holds their values.

::: warning Using the SDK too?
`npx stair` adds `.stair/` to `.gitignore`, and your `stair/` folder is then the source of truth.
Pick one way for each project.
:::

## Bring an existing project into files

```sh
stair login
stair link acme    # pulls the stored document into .stair/
stair config list                     # what exists now
git add .stair && git commit -m "Track the acme project"
```

## Start a new project

```sh
export STAIR_PROJECT=acme
stair config add table orders --spec - < orders.json
stair config diff --new
stair config apply --new
```

Creating a project needs superadmin rights.

## The daily loop

```sh
stair config pull                   # get what others applied
# edit .stair/acme.json, or use config add and config remove
stair config diff                   # read it
stair config apply                  # asks before it goes on
git commit -am "Add a status column"
```

## Work with others

- Each apply is checked against the revision you pulled. If someone applied first, yours is refused
  and nothing changes.
- `config pull` keeps your local edits. To take the stored document instead, use `config pull --force`, which
  throws your edits away. Copy them somewhere first.

## Apply from CI

Give the job a token and the server's address, then:

```sh
stair config diff --json
stair config apply --yes
```

::: warning Without a terminal, `config apply` needs `--yes`
In a script, `config apply` without `--yes` prints the changes, sends nothing and exits 2. `--yes`
applies without asking, so run `config diff` in pull requests and `config apply --yes` only on your
main branch.
:::

For an app declared in TypeScript, use a [deploy key](/guides/api-keys#deploy-keys) with
`stair deploy` instead.

To keep generated types up to date, fail the build when they differ:

```sh
stair gen types --lang ts --out src/stair-types --check
```

## Copy a project to another server

Copy the document, without its revision file, into an empty folder, sign in to the other server, and:

```sh
mkdir -p .stair && cp /path/to/acme.json .stair/
export STAIR_PROJECT=acme
stair config diff --new
stair config apply --new
```

This copies structure, not rows. Put each secret the document names on the new server.

## Key commands

| Command | Does |
|---|---|
| `link <project>` | Choose this folder's project and pull its document |
| `config pull` | Fetch the stored document |
| `config add`, `config remove` | Edit the local document |
| `config diff` | Show what would change |
| `config apply` | Make the change |
| `config list` | What has been created |
| `query`, `sql` | Read-only SQL |
| `gen types` | Types for your code |

## Troubleshooting

| You see | Do |
|---|---|
| `no project: run stair login` | Sign in, or set `STAIR_PROJECT` |
| `the server rejected this token` | Sign in again, or check `STAIR_TOKEN`, which wins over your login |
| `already has a stored config` | Drop `--new` |
| `no revision for …: pull it first` | Run `config pull`, or use `--new` for a project with no document |
| `the working file has local edits` | `config apply` them, or `config pull --force` to discard |
| No reply in time | The apply may still be running. Run the same command again |

## Next

- [Managing configuration](/local-development/configuration)
- [CLI reference](/reference/cli)
