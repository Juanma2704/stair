#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Releases both SDK packages from the maintainer's machine (P19.2 D2, program § Call graph).
#
#   scripts/release-sdk.sh             build, pack and test; upload nothing
#   scripts/release-sdk.sh --publish   then upload: npm `next` (pre-release) or `latest` tag and TestPyPI
#   STAIR_IMAGE=<image> scripts/release-sdk.sh   also run the starter in Docker on that image
#
# Uploads use the maintainer's own npm login (npm asks for the two-factor code) and their
# TestPyPI token from ~/.pypirc or TWINE_USERNAME/TWINE_PASSWORD. This script never reads,
# writes or prints a token. STAIR_ROOT overrides the repository root, for tests.
set -eu
root=${STAIR_ROOT:-$(cd "$(dirname "$0")/.." && pwd)}
out=$root/target/sdk-release
publish=0
for arg in "$@"; do
  case $arg in
    --publish) publish=1 ;;
    *) printf 'usage: release-sdk.sh [--publish]\n' >&2; exit 2 ;;
  esac
done
fail() { printf 'release-sdk: %s\n' "$*" >&2; exit 1; }
step() { printf '==> %s\n' "$*"; }

# 1. Tools.
tools="git cargo rustup node npm npx python3 maturin wasm-bindgen curl"
[ "$publish" = 1 ] && tools="$tools twine docker"
for tool in $tools; do
  command -v "$tool" > /dev/null 2>&1 || fail "$tool is not installed"
done
rustup target list --installed | grep -qx wasm32-unknown-unknown ||
  fail "the wasm32-unknown-unknown target is not installed (rustup target add wasm32-unknown-unknown)"
locked=$(sed -n '/^name = "wasm-bindgen"$/{n;s/^version = "\(.*\)"$/\1/p;}' "$root/sdk/typescript/wasm/Cargo.lock" | head -n 1)
have=$(wasm-bindgen --version | sed -n 's/^wasm-bindgen \([^ ]*\).*/\1/p')
[ -n "$locked" ] && [ "$have" = "$locked" ] ||
  fail "wasm-bindgen is $have but sdk/typescript/wasm/Cargo.lock needs $locked (cargo install wasm-bindgen-cli --version $locked)"

# 2. Versions, and for a publish a clean tree tagged sdk-v<version>.
if [ "$publish" = 1 ]; then
  [ -z "$(git -C "$root" status --porcelain)" ] || fail "the working tree is not clean"
  [ -z "${STAIR_IMAGE:-}" ] || fail "STAIR_IMAGE is set; a release is checked on its own server image"
  version=$(STAIR_ROOT=$root sh "$root/scripts/sdk-versions.sh" --tag) || exit 1
else
  version=$(STAIR_ROOT=$root sh "$root/scripts/sdk-versions.sh") || exit 1
fi
# PEP 440 spelling of a pre-release: 0.1.0-rc.2 is 0.1.0rc2.
pyversion=$(printf '%s' "$version" | sed -E 's/-(alpha|a)\.?([0-9]+)$/a\2/; s/-(beta|b)\.?([0-9]+)$/b\2/; s/-rc\.?([0-9]+)$/rc\1/')
step "releasing stairlabs (npm) and stair-sdk (Python) $version (Python $pyversion)"
rm -rf "$out"
mkdir -p "$out"

# 3. The Wasm core.
step "building the Wasm core"
cargo build --manifest-path "$root/sdk/typescript/wasm/Cargo.toml" --target wasm32-unknown-unknown --release
wasm-bindgen --target web --omit-default-module-path --out-name core --out-dir "$root/sdk/typescript/src" \
  "$root/sdk/typescript/wasm/target/wasm32-unknown-unknown/release/stair_sdk_wasm.wasm"
node "$root/sdk/typescript/wasm/inline.mjs"

# 4. The npm tarball.
step "packing the npm package"
cp "$root/LICENSE" "$root/NOTICE" "$root/THIRD_PARTY_NOTICES.md" "$root/sdk/typescript/"
(cd "$root/sdk/typescript" && npm install --no-package-lock && npm run build && npm pack --pack-destination "$out")
tarball=$out/stairlabs-$version.tgz
[ -f "$tarball" ] || fail "npm pack wrote no $tarball"

# 5. The Python wheel and sdist.
step "building the Python wheel and sdist"
maturin build --release --sdist --manifest-path "$root/sdk/python/Cargo.toml" --out "$out"
ls "$out"/stair_sdk-"$pyversion"-*.whl > /dev/null 2>&1 || fail "maturin wrote no wheel for $pyversion"
ls "$out"/stair_sdk-"$pyversion".tar.gz > /dev/null 2>&1 || fail "maturin wrote no sdist for $pyversion"

# 6. Tests, on the package and on what was packed.
step "testing the TypeScript package"
(cd "$root/sdk/typescript/starter" && npm install --no-package-lock > /dev/null)
(cd "$root/sdk/typescript" && npx tsc --noEmit -p . &&
  node --test test/*.test.ts test/declare/*.test.ts test/deploy/*.test.ts test/starter/*.test.ts)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
step "installing the tarball into a fresh project"
mkdir "$scratch/app"
release_app=$root/sdk/typescript/test/fixtures/release
cp -R "$release_app/stair" "$release_app/stair.json" "$release_app/tsconfig.json" "$scratch/app/"
printf '{ "name": "release-smoke", "private": true, "type": "module" }\n' > "$scratch/app/package.json"
(cd "$scratch/app" && npm install --no-package-lock "$tarball" > /dev/null)
smoke=$(cd "$scratch/app" && env -u STAIR_DEPLOY_KEY npx --no-install stair deploy) ||
  fail "stair deploy failed in the fresh project"
printf '%s\n' "$smoke" | grep -q '^not applied:' || fail "stair deploy did not report \"not applied\""
# The starter as a developer gets it (P19.5 E5 steps 1 and 2), built with no server and no key.
step "building the starter from the tarball"
(cd "$scratch/app" && npx --no-install stair new "$scratch/starter") || fail "stair new failed"
(cd "$scratch/starter" && npm install --no-package-lock "$tarball" > /dev/null) || fail "the starter's packages did not install"
starter=$(cd "$scratch/starter" &&
  env -u STAIR_DEPLOY_KEY -u STAIR_URL -u STAIR_ORG -u STAIR_TOKEN NEXT_TELEMETRY_DISABLED=1 npm run build) ||
  fail "the starter does not build"
printf '%s\n' "$starter" | grep -q '^not applied:' || fail "the starter's build did not report \"not applied\""
step "checking that the starter's production build signs in no sample person"
site=http://127.0.0.1:${STARTER_PORT:-43117}
(cd "$scratch/starter" && exec env -u GITHUB_CLIENT_ID -u GITHUB_CLIENT_SECRET NEXT_TELEMETRY_DISABLED=1 \
  node node_modules/next/dist/bin/next start -p "${site##*:}" > "$scratch/starter.log" 2>&1) &
site_pid=$!
trap 'kill "$site_pid" 2> /dev/null || true; rm -rf "$scratch"' EXIT
page=$(curl -fsS --retry 30 --retry-delay 1 --retry-connrefused "$site/sign-in") ||
  fail "the starter's production build does not start"
printf '%s\n' "$page" | grep -q 'Sign-in is not set up' || fail "the starter's sign-in page does not say that sign-in is not set up"
if printf '%s\n' "$page" | grep -q -e 'sample:' -e '>Ana<' -e '>Ben<'; then fail "the starter's production build names a sample person"; fi
answer=$(curl -s -o /dev/null -w '%{http_code}' -d person=sample:ana "$site/api/sample")
[ "$answer" = 404 ] || fail "the starter's production build answers $answer to a sample sign-in"
kill "$site_pid" 2> /dev/null || true
# A route that runs at build time loads the Wasm core as a bundled app does. TransportError
# from a closed port proves it loaded.
step "building a Next.js app with the tarball and no Next.js settings"
mkdir -p "$scratch/next/app/probe"
printf '{ "name": "release-next", "private": true, "type": "module" }\n' > "$scratch/next/package.json"
printf '%s\n' \
  'import { Client, TransportError } from "stairlabs";' \
  'export const dynamic = "force-static";' \
  'export async function GET() {' \
  '  try {' \
  '    await Client.connect({ url: "http://127.0.0.1:1", token: "none", org: "none" });' \
  '  } catch (error) {' \
  '    if (error instanceof TransportError) return new Response("ok");' \
  '    throw error;' \
  '  }' \
  '  throw new Error("a closed port answered");' \
  '}' > "$scratch/next/app/probe/route.js"
(cd "$scratch/next" && npm install --no-package-lock "$tarball" next@16 react@19 react-dom@19 > /dev/null &&
  NEXT_TELEMETRY_DISABLED=1 npx --no-install next build > /dev/null) || fail "the Next.js smoke build failed"
step "installing the wheel into a fresh virtualenv"
python3 -m venv "$scratch/venv"
"$scratch/venv/bin/pip" install --quiet "$out"/stair_sdk-"$pyversion"-*.whl
"$scratch/venv/bin/python" -c 'import stair_sdk' || fail "the wheel does not import"

# 7. The server image, and the starter on it (P19.5 PD3). A publish takes the image of this version,
# which `stair dev` starts. The empty Docker configuration shows a private image, which the
# maintainer's own login would hide. The download replaces an image built here under the same name.
if [ "$publish" = 1 ]; then
  image=$(sed -n 's/^const IMAGE = "\(.*\)";$/\1/p' "$root/sdk/typescript/src/deploy/local.ts")
  [ -n "$image" ] || fail "local.ts names no server image"
  image=$image:$version
  step "checking that anyone can download $image"
  mkdir "$scratch/docker"
  docker --config "$scratch/docker" manifest inspect "$image" > /dev/null ||
    fail "$image is not public; release the server image of $version first"
  docker pull "$image" || fail "$image could not be downloaded"
fi
# A trial run checks the image that STAIR_IMAGE names, and none without it.
if [ "$publish" = 1 ] || [ -n "${STAIR_IMAGE:-}" ]; then
  step "running the starter in Docker"
  sh "$root/scripts/starter-check.sh" "$tarball" || fail "the starter does not work on its server image"
fi

case $version in *-*) tag=next ;; *) tag=latest ;; esac
npm_cmd="npm publish $tarball --tag $tag --access public"
twine_cmd="twine upload --repository testpypi $out/stair_sdk-$pyversion*"
if [ "$publish" = 0 ]; then
  step "built and tested; nothing uploaded"
  ls "$out"
  printf 'With --publish this would run:\n  %s\n  %s\n' "$npm_cmd" "$twine_cmd"
  exit 0
fi

# 8. Both registry checks first, then the uploads (PD4).
step "checking that $version is not published yet"
if npm view "stairlabs@$version" version > /dev/null 2>&1; then fail "stairlabs@$version is already on npm"; fi
if curl -fsS -o /dev/null "https://test.pypi.org/pypi/stair-sdk/$pyversion/json" 2> /dev/null; then
  fail "stair-sdk $pyversion is already on TestPyPI"
fi
step "publishing to npm with the $tag tag (npm asks for your two-factor code)"
npm publish "$tarball" --tag "$tag" --access public || fail "npm publish failed; nothing was uploaded"
step "uploading to TestPyPI"
twine upload --repository testpypi "$out"/stair_sdk-"$pyversion"* ||
  fail "twine upload failed; stairlabs@$version is already on npm under the $tag tag"
step "released $version: stairlabs on npm $tag, stair-sdk on TestPyPI"
