# Self-hosting with Docker

One Compose file runs Postgres and Stair on a server. Start with the defaults, then change them for
real use.

## Before you begin

You need Git, Docker with Compose 2.20 or later, and some experience running a Linux server.

## Install

```sh
git clone https://github.com/juanma2704/stair
cd stair/deploy/quickstart
cp .env.example .env
```

## Set the secrets

1. In `.env`, set `POSTGRES_PASSWORD` to a long random value.
2. In `.env`, set `STAIR_IMAGE=juanmartinvarela/stair-server:0.2.0-rc.1`, the published [image](/guides/docker).
3. To let people sign in, add your identity provider's values to `.env`:

   ```sh
   STAIR_AUTHN_ISSUER=https://idp.example.com/
   STAIR_AUTHN_AUDIENCE=stair
   STAIR_AUTHN_JWKS_URL=https://idp.example.com/.well-known/jwks.json
   STAIR_SUPERADMINS=user:<your subject id>,service:bootstrap
   ```

   [Sign-in and tokens](/guides/security#turn-sign-in-on) explains them.

The server's own keys are made on the first start and kept in the `stair-secrets` volume. After that
start, copy `credential-key` somewhere safe:

```sh
docker compose cp stair:/run/stair-secrets/credential-key ./credential-key.backup
```

::: warning Back up the key
Without `credential-key`, Stair cannot open your project databases. Move the copy off the server, and
keep it out of Git.
:::

## Start and stop

```sh
docker compose pull stair
docker compose up -d --wait --no-build
docker compose ps
docker compose logs -f stair
docker compose down           # stop, keep your data
```

## Reach your services

| Service | Address | Sign in with |
|---|---|---|
| Table API | `http://127.0.0.1:8080` | A [token](/guides/api-keys) |

It listens on the server itself only. The first admin token:

```sh
docker compose exec -T stair cat /var/lib/stair/admin-token
```

## Put HTTPS in front

The Table API speaks plain HTTP. Put a proxy in front that ends TLS and limits request rates. With [Caddy](https://caddyserver.com) on the same server:

```text
stair.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

Caddy gets the certificate. Add rate limits in your proxy or firewall.

## Use your own Postgres

The bundled Postgres is a convenience. For real use, point Stair at a Postgres you back up, in the
override file:

```yaml
services:
  stair:
    environment:
      STAIR_CATALOG_URL: postgres://stair@db.example.com:5432/stair?sslmode=require
      STAIR_ORG_PG_HOST: db.example.com
      STAIR_ORG_PG_USER: stair
      STAIR_ORG_PG_SSLMODE: required
```

Put that role's password in `POSTGRES_PASSWORD`. See [Postgres requirements](/guides/postgres).

## Update

Back up Postgres first. Then:

```sh
git pull
# set the new version in STAIR_IMAGE in .env
docker compose pull stair
docker compose up -d --wait --no-build
```

## Uninstall

```sh
docker compose down -v     # deletes the data for good
```

## Next

- [Self-hosted keys](/self-hosting/keys)
- [S3 storage](/self-hosting/s3)
- [Analytical tables](/guides/lake#turn-it-on-in-the-quickstart)
- [Docker Hub image](/guides/docker)
