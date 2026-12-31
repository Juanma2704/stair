# Releasing the SDK

Pushing a `v<version>` tag publishes `stairlabs` to npm from the release workflow. The script
below releases the SDKs by hand, to the npm `next` tag and to TestPyPI. Use it for
`stair-sdk`, which no workflow publishes.

## Set up once

| What | Why |
|---|---|
| An npm account (or org) that owns `stairlabs`, with two-factor authentication on for writes | `npm publish` runs under your login and asks for your two-factor code. Run `npm login` first. |
| A TestPyPI account and an API token, saved in `~/.pypirc` under `[testpypi]` (or in `TWINE_USERNAME=__token__` and `TWINE_PASSWORD`) | `twine upload --repository testpypi` reads it. The script never reads, stores or prints it. |
| Rust with the `wasm32-unknown-unknown` target | Builds the Wasm core (`rustup target add wasm32-unknown-unknown`). |
| `wasm-bindgen-cli` at the version in `sdk/typescript/wasm/Cargo.lock` | `cargo install wasm-bindgen-cli --version <that version>`. The script refuses another version. |
| Docker, running | `--publish` downloads the server image of the version and runs the starter on it. |
| Node 22 with npm, Python 3.10 or later, `maturin`, `twine` and `curl` | `pip install maturin twine`. |

The script checks each tool before it starts and names the one that is missing.

## Release a version

1. Set the version. The root `Cargo.toml` `[workspace.package].version` is the source; the
   copies in `sdk/python/Cargo.toml`, `sdk/typescript/wasm/Cargo.toml` and
   `sdk/typescript/package.json` must equal it. Check with:

   ```sh
   scripts/sdk-versions.sh            # prints the version, or names each copy that differs
   ```

   Commit the change, including the two binding lock files that `cargo` updates.

2. Release the server image of the same version, and make it public. `stair dev` on Windows
   starts the image whose tag is the SDK's own version.

3. Do a dry run. It builds, packs and tests everything and uploads nothing:

   ```sh
   scripts/release-sdk.sh
   ```

   It builds the Wasm core, packs the npm tarball, builds the Python wheel and source
   package into `target/sdk-release/`, runs the TypeScript checks and tests, and installs the
   tarball into a fresh project. There it runs `stair deploy` without a deploy key on a folder
   with a Lake table, a view with its pipeline and a synced table. It writes the starter with `stair new`, builds it with no
   server, and checks that the production build signs in no sample person. It also builds a
   Next.js route that connects during the build, and installs the wheel into a fresh virtualenv.
   With `STAIR_IMAGE=<image>` it also runs the starter in Docker on that server image: two
   people, a note, a change of the table and a second start. At the end it prints the two upload commands
   it would run.

4. Tag the commit and publish:

   ```sh
   git tag sdk-v0.1.0-rc.2
   scripts/release-sdk.sh --publish
   ```

   With `--publish` it repeats the dry run, then checks that anyone can download
   the server image of the version, runs the starter on it, then that the version is on neither registry, then runs `npm publish … --tag next --access public`, where npm asks for your
   two-factor code, and `twine upload --repository testpypi …`.

5. Push the tag: `git push origin sdk-v0.1.0-rc.2`.

CI's `sdk` job runs `scripts/release-sdk.test.sh` and this dry run on every pull request.

## What the script refuses

`scripts/release-sdk.sh --publish` stops before any upload when:

- the working tree has uncommitted changes;
- `HEAD` does not carry the tag `sdk-v<version>`;
- a version copy differs from the root version;
- a build or test step fails;
- `STAIR_IMAGE` is set, or the server image of the version is not public;
- the starter does not work on that image;
- the version is already on npm or on TestPyPI.

If the npm upload succeeds and the TestPyPI upload fails, it says that the npm package is
already published, so you can rerun the TestPyPI step by hand.

## Python platforms

Your machine builds one wheel, for its own platform, and a source package. On any other
platform `pip` builds the SDK from the source package, which needs a Rust toolchain.

## Installing a release

```sh
npm install stairlabs
pip install --pre --index-url https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple/ stair-sdk
```

The extra index lets `pip` find the SDK's dependencies, such as `httpx`, on PyPI.
