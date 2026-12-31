# Docker Hub image

Download Stair as a ready-made image and skip the Rust build. One image holds the controller, the
worker and the Table API, for `amd64` and `arm64`.

## Download it

```sh
docker pull juanmartinvarela/stair-server:0.2.0-rc.1
```

Use the version number of a release, without the `v`. Pin it: while Stair is below 1.0, a
minor release may break.

## Run it

Stair needs Postgres and a few secrets beside the image. The quickstart's Compose file sets those up,
so use it with the downloaded image.

1. Get the code and set a password:

   ```sh
   git clone https://github.com/juanma2704/stair
   cd stair/deploy/quickstart
   echo "POSTGRES_PASSWORD=$(openssl rand -hex 16)" > .env
   ```
2. In `deploy/quickstart/.env`, set the image:

   ```sh
   STAIR_IMAGE=juanmartinvarela/stair-server:0.2.0-rc.1
   ```

3. Download and start it:

   ```sh
   docker compose pull stair
   docker compose up -d --wait --no-build
   curl -fsS http://127.0.0.1:8080/healthz
   ```

Then [sign in](/local-development/cli-getting-started#sign-in-to-a-local-server) with the CLI and create a project.

## Use it with `stair dev`

[`stair dev`](/guides/sdk-deploy#work-locally) runs the image you name:

```sh
STAIR_IMAGE=juanmartinvarela/stair-server:0.2.0-rc.1 npm run dev     # in an app with stairlabs
```

## What is in the image

| | |
|---|---|
| Command | `stair-server` (all roles with `stair-server all`) |
| Port | `8080`, the Table API |
| Data | `/var/lib/stair`, keep it in a volume |
| User | `10001`, not root |
| Health check | `stair-server healthcheck` |

It is the open edition. For your own setup without Compose, see [Self-hosting](/self-hosting/).
