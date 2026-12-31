# Self-hosted keys

A Stair server has a few keys of its own. You make them once and keep them safe.

## What each key is

| Key | What it does | Read by |
|---|---|---|
| `credential-key` | Seals each project's database passwords | Controller |
| `control-token-worker` | Lets workers talk to the controller | Controller, worker |
| `control-token-table-api` | Lets the Table API talk to the controller | Controller, Table API |
| Postgres passwords | Open your database | Controller |
| Admin token | Manages the server before people can sign in | You |

## Make them

With [Compose](/self-hosting/docker), the server's three keys are made on the first start and kept in
the `stair-secrets` volume.

In your own setup, make them yourself:

```sh
mkdir -m 700 secrets
head -c 32 /dev/urandom | base64 | tr -d '\n' > secrets/credential-key
for name in control-token-worker control-token-table-api; do
  head -c 32 /dev/urandom | od -An -v -tx1 | tr -d ' \n' > secrets/$name
done
```

`credential-key` must be 32 random bytes in base64. The two control tokens must be different from
each other.

## Where to put them

Each is read from an environment variable with its exact name, or from a file in
`STAIR_SECRETS_DIR` (default `/run/secrets`; the Compose file uses `/run/stair-secrets`). Files are
safer. Give every copy of every process the same values.

## Check them

```sh
stair-server check-config
```

It names each key that is missing or wrong, and never prints one.

## Change them

| Key | How |
|---|---|
| Admin token | `stair-server admin-token --rotate`, then sign in again |
| Control tokens | Replace the file everywhere and restart the processes together |
| Project database passwords | Stop the controller and run `stair-controller rekey` |
| `credential-key` | Do not change it once you have projects |

With Compose, rotate the admin token with:

```sh
docker compose exec stair stair-server admin-token --rotate
```

## Keys for your apps

These are not server keys. See [API keys and tokens](/guides/api-keys).

## Next

- [Sign-in and tokens](/guides/security)
- [S3 storage](/self-hosting/s3)
