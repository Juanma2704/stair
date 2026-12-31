# CLI: getting started

The `stair` command line works with any Stair server: your own machine or a shared one.

## Quickstart

```sh
cargo install --path bins/stair-cli --locked   # in a checkout of the repository
stair login --url https://stair.example.com
```

## Install it

| From | How |
|---|---|
| Source | Install [Rust](https://rustup.rs), then run the `cargo install` command above |
| The console | **Connect**, then **CLI**, gives a one-line `curl` command that works for 10 minutes. Shown when the server's operator has turned downloads on |

Check it:

```sh
stair --version
stair --help
```

## Sign in

```sh
stair login                         # asks for the address, then signs you in
stair login --url https://stair.example.com
```

With several projects, you pick one from a list with the arrow keys. Then:

```sh
stair whoami      # who you are and your role
stair project list    # your projects, * on the current one
stair tables      # what is in the current one
```

## Keep several sign-ins

`--profile <name>` keeps a second sign-in, such as one for a local server:

```sh
stair login --profile local --url http://127.0.0.1:8080 --token-stdin
stair tables --profile local
```

Signing in makes that profile the current one. `stair logout <profile>` removes it.

## Sign in to a local server

Start one with the [open-source quickstart](/quickstart-open-source). Then, in `deploy/quickstart`,
pass the server's first token straight to the CLI, so it is never shown:

```sh
docker compose exec -T stair cat /var/lib/stair/admin-token |
  stair login --profile local --url http://127.0.0.1:8080 --token-stdin
```

## Update the CLI

Pull the repository and install again:

```sh
git pull
cargo install --path bins/stair-cli --locked --force
```

A release can be older than these pages. `stair --version` says what you have.

## What it talks to

The CLI talks to your Stair server, and to your identity provider when you sign in with a device
code.

## Next

- [CLI workflows](/local-development/cli-workflows)
- [Every command](/reference/cli)
