#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Tests scripts/sdk-versions.sh and scripts/release-sdk.sh against a fake repository and fake
# tools on PATH (P19.2 program § Test seams). Nothing here reaches a registry. Needs git.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

# A fake repository with the four version files at one version.
fake_repo() {
  repo=$1 v=$2
  mkdir -p "$repo/sdk/python" "$repo/sdk/typescript/wasm"
  printf '[workspace]\nmembers = []\n\n[workspace.package]\nversion = "%s"\nedition = "2024"\n' "$v" > "$repo/Cargo.toml"
  printf '[package]\nname = "stair-sdk-python"\nversion = "%s"\n' "$v" > "$repo/sdk/python/Cargo.toml"
  printf '[package]\nname = "stair-sdk-wasm"\nversion = "%s"\n' "$v" > "$repo/sdk/typescript/wasm/Cargo.toml"
  printf '{\n  "name": "stairlabs",\n  "version": "%s",\n  "type": "module"\n}\n' "$v" > "$repo/sdk/typescript/package.json"
}

# --- sdk-versions.sh ---------------------------------------------------------------------

repo=$work/versions
fake_repo "$repo" 1.2.3-rc.4
[ "$(STAIR_ROOT=$repo sh "$here/sdk-versions.sh")" = 1.2.3-rc.4 ] || fail "equal copies"

for file in sdk/python/Cargo.toml sdk/typescript/wasm/Cargo.toml sdk/typescript/package.json; do
  fake_repo "$repo" 1.2.3-rc.4
  sed -i.bak 's/1\.2\.3-rc\.4/1.2.3/' "$repo/$file" && rm -f "$repo/$file.bak"
  if STAIR_ROOT=$repo sh "$here/sdk-versions.sh" > /dev/null 2> "$work/err"; then fail "differing $file accepted"; fi
  grep -q "^$file has version \"1.2.3\"" "$work/err" || fail "message for $file"
done

fake_repo "$repo" 1.2.3-rc.4
git -C "$repo" init -q
git -C "$repo" -c user.name=t -c user.email=t@example.test commit -q --allow-empty -m init
git -C "$repo" add -A
git -C "$repo" -c user.name=t -c user.email=t@example.test commit -q -m files
if STAIR_ROOT=$repo sh "$here/sdk-versions.sh" --tag > /dev/null 2> "$work/err"; then fail "untagged HEAD accepted"; fi
grep -q 'sdk-v1.2.3-rc.4' "$work/err" || fail "tag message"
git -C "$repo" tag sdk-v1.2.3-rc.4
[ "$(STAIR_ROOT=$repo sh "$here/sdk-versions.sh" --tag)" = 1.2.3-rc.4 ] || fail "tagged HEAD"

# --- release-sdk.sh ---------------------------------------------------------------------
# The missing-tool case runs with only these system tools beside the fakes, so a fake can be
# taken away; every other case keeps the system PATH behind the fakes.
sys=$work/sys
mkdir -p "$sys"
for tool in sh sed grep git env head dirname basename printf; do
  found=$(command -v "$tool" 2> /dev/null || true)
  case $found in /*) ln -s "$found" "$sys/$tool" ;; esac
done
log=$work/log
fakes=$work/fakes
mkdir -p "$fakes"
fake() { printf '#!/bin/sh\nprintf "%%s\\n" "$(basename "$0") $*" >> "%s"\n%s\n' "$log" "$2" > "$fakes/$1"; chmod +x "$fakes/$1"; }
fake cargo 'exit 0'
fake node 'exit 0'
fake twine 'exit 0'
fake rustup '[ -n "${FAKE_NO_WASM:-}" ] || echo wasm32-unknown-unknown'
fake wasm-bindgen '[ "$1" = --version ] && echo "wasm-bindgen ${FAKE_WB:-0.2.130}"; exit 0'
fake curl 'case "$*" in
  *sign-in) [ -z "${FAKE_SITE_DOWN:-}" ] || exit 7; printf "%s" "${FAKE_SIGN_IN:-<p>Sign-in is not set up on this site.</p>}"; exit 0 ;;
  *api/sample) printf "%s" "${FAKE_SAMPLE:-404}"; exit 0 ;;
esac
[ "${FAKE_PYPI_PUBLISHED:-0}" = 1 ] && exit 0; exit 22'
fake npx 'case "$*" in
  *"stair deploy"*) [ -z "${STAIR_DEPLOY_KEY:-}" ] || echo LEAK >&2; echo "${FAKE_DEPLOY:-not applied: STAIR_DEPLOY_KEY is not set}" ;;
  *"stair new"*) [ -z "${FAKE_NEW_FAILS:-}" ] || exit 1; mkdir -p "$4" ;;
  *"next build"*) [ -z "${FAKE_PROBE_FAILS:-}" ] || exit 1 ;;
esac; exit 0'
fake npm 'case $1 in
  pack) v=$(sed -n "s/^  \"version\": *\"\(.*\)\",*$/\1/p" package.json | head -n 1); touch "$3/stairlabs-$v.tgz" ;;
  run) case $PWD in */starter)
    [ -z "${STAIR_DEPLOY_KEY:-}${STAIR_URL:-}" ] || echo LEAK >&2
    [ -z "${FAKE_BUILD_FAILS:-}" ] || exit 1
    echo "${FAKE_BUILD:-not applied: STAIR_DEPLOY_KEY is not set}" ;; esac ;;
  view) [ "${FAKE_NPM_PUBLISHED:-0}" = 1 ] && { echo published; exit 0; }; exit 1 ;;
esac
exit 0'
fake docker '[ -z "${FAKE_IMAGE_PRIVATE:-}" ] || case "$*" in *manifest*) echo denied >&2; exit 1 ;; esac
case "$*" in *manifest*) [ -d "$2" ] && [ -z "$(ls -A "$2")" ] || exit 9 ;; esac; exit 0'
fake maturin 'while [ $# -gt 0 ]; do [ "$1" = --out ] && out=$2; shift; done
touch "$out/stair_sdk-$FAKE_PYVERSION-cp310-abi3-linux_x86_64.whl" "$out/stair_sdk-$FAKE_PYVERSION.tar.gz"'
fake python3 '[ "$1" = -m ] && [ "$2" = venv ] && { mkdir -p "$3/bin"; printf "#!/bin/sh\nexit 0\n" > "$3/bin/pip"; printf "#!/bin/sh\nexit 0\n" > "$3/bin/python"; chmod +x "$3/bin/pip" "$3/bin/python"; }; exit 0'

release_repo() {
  rm -rf "$work/rel"
  repo=$work/rel
  fake_repo "$repo" 1.2.3-rc.4
  mkdir -p "$repo/scripts" "$repo/sdk/typescript/test/fixtures/release/stair" "$repo/sdk/typescript/starter" "$repo/sdk/typescript/src/deploy"
  cp "$here/sdk-versions.sh" "$here/release-sdk.sh" "$repo/scripts/"
  touch "$repo/LICENSE" "$repo/NOTICE" "$repo/THIRD_PARTY_NOTICES.md"
  printf '#!/bin/sh\nprintf "starter-check image=%%s %%s\\n" "${STAIR_IMAGE:-}" "$*" >> "%s"\nexit "${FAKE_STARTER_CHECK:-0}"\n' "$log" > "$repo/scripts/starter-check.sh"
  printf 'name = "wasm-bindgen"\nversion = "0.2.130"\n' > "$repo/sdk/typescript/wasm/Cargo.lock"
  printf 'export const x = 1;\n' > "$repo/sdk/typescript/test/fixtures/release/stair/tables.ts"
  printf 'const IMAGE = "registry.test/stair";\n' > "$repo/sdk/typescript/src/deploy/local.ts"
  printf '{ "app": "shop" }\n' > "$repo/sdk/typescript/test/fixtures/release/stair.json"
  printf '{}\n' > "$repo/sdk/typescript/test/fixtures/release/tsconfig.json"
  printf '{}\n' > "$repo/sdk/typescript/starter/package.json"
  printf 'target/\n/sdk/typescript/LICENSE\n/sdk/typescript/NOTICE\n/sdk/typescript/THIRD_PARTY_NOTICES.md\n' > "$repo/.gitignore"
  git -C "$repo" init -q
  git -C "$repo" add -A
  git -C "$repo" -c user.name=t -c user.email=t@example.test commit -q -m files
  git -C "$repo" tag sdk-v1.2.3-rc.4
}
release() {
  : > "$log"
  env PATH="$fakes:${RELEASE_PATH:-$PATH}" STAIR_ROOT="$repo" FAKE_PYVERSION=1.2.3rc4 "$@" sh "$repo/scripts/release-sdk.sh" ${PUBLISH:-} > "$work/out" 2>&1
}
uploaded() { grep -q -e '^npm publish' -e '^twine upload' "$log"; }

# Without --publish: builds, packs, tests; uploads nothing; names what it would run.
release_repo
release || { cat "$work/out" >&2; fail "dry run"; }
if uploaded; then fail "dry run uploaded"; fi
grep -q "npm publish $repo/target/sdk-release/stairlabs-1.2.3-rc.4.tgz --tag next --access public" "$work/out" || fail "dry run names the npm command"
grep -q 'twine upload --repository testpypi' "$work/out" || fail "dry run names the twine command"
[ -f "$repo/target/sdk-release/stairlabs-1.2.3-rc.4.tgz" ] || fail "tarball"
grep -q '^npx --no-install stair deploy' "$log" || fail "smoke deploy ran"
if grep -q -e '^docker' -e '^starter-check' "$log"; then fail "dry run asked for the server image"; fi
# With an image of one's own, a dry run also runs the starter on it.
release STAIR_IMAGE=stair:local || fail "dry run with an image"
grep -qx "starter-check image=stair:local $repo/target/sdk-release/stairlabs-1.2.3-rc.4.tgz" "$log" || fail "starter check in a dry run"
if release STAIR_IMAGE=stair:local FAKE_STARTER_CHECK=1; then fail "failed starter check accepted in a dry run"; fi
grep -q '^npx --no-install next build' "$log" || fail "Next.js smoke ran"

# Each check of the starter, the fixture and the probe route stops the script.
refused() { message=$1; shift; if release "$@"; then fail "accepted: $*"; fi; grep -q "$message" "$work/out" || fail "message for $*"; }
refused 'stair new failed' FAKE_NEW_FAILS=1
refused 'the starter does not build' FAKE_BUILD_FAILS=1
refused "the starter's build did not report" FAKE_BUILD='applied: create table notes'
refused 'does not start' FAKE_SITE_DOWN=1
refused 'does not say that sign-in is not set up' FAKE_SIGN_IN='<button>Sign in with GitHub</button>'
refused 'names a sample person' FAKE_SIGN_IN='Sign-in is not set up <button name="person" value="sample:ana">Ana</button>'
refused 'answers 303 to a sample sign-in' FAKE_SAMPLE=303
refused 'stair deploy did not report' FAKE_DEPLOY='applied: create table orders'
refused 'Next.js smoke build failed' FAKE_PROBE_FAILS=1

# The deploy key never reaches the smoke deploy or the starter's build.
release STAIR_DEPLOY_KEY=stair-deploy.x.y STAIR_URL=http://stair.test || fail "dry run with a key in the environment"
if grep -q LEAK "$work/out"; then fail "deploy key reached the smoke deploy"; fi

# A missing tool, a missing target, and a wasm-bindgen that differs from the lock.
mv "$fakes/maturin" "$work/maturin.off"
RELEASE_PATH=$sys
if release; then fail "missing maturin accepted"; fi
RELEASE_PATH=
grep -q 'maturin is not installed' "$work/out" || fail "missing tool message"
mv "$work/maturin.off" "$fakes/maturin"
if release FAKE_NO_WASM=1; then fail "missing wasm32 target accepted"; fi
if release FAKE_WB=0.2.999; then fail "wasm-bindgen mismatch accepted"; fi
grep -q 'needs 0.2.130' "$work/out" || fail "wasm-bindgen message"

# --publish refuses a dirty tree, a missing tag, and a version already published.
PUBLISH=--publish
release_repo
printf 'x\n' > "$repo/dirty"
if release; then fail "dirty tree accepted"; fi
if uploaded; then fail "uploaded from a dirty tree"; fi
release_repo
git -C "$repo" tag -d sdk-v1.2.3-rc.4 > /dev/null
if release; then fail "missing tag accepted"; fi
if uploaded; then fail "uploaded without a tag"; fi
release_repo
if release FAKE_NPM_PUBLISHED=1; then fail "version on npm accepted"; fi
if uploaded; then fail "uploaded a version already on npm"; fi
if release FAKE_PYPI_PUBLISHED=1; then fail "version on TestPyPI accepted"; fi
if uploaded; then fail "uploaded a version already on TestPyPI"; fi

# --publish needs this version's server image, public and downloaded, and no other image.
if release STAIR_IMAGE=stair:local; then fail "another image accepted"; fi
grep -q 'STAIR_IMAGE is set' "$work/out" || fail "STAIR_IMAGE message"
if uploaded; then fail "uploaded with another image"; fi
if release FAKE_IMAGE_PRIVATE=1; then fail "private image accepted"; fi
grep -q 'registry.test/stair:1.2.3-rc.4 is not public' "$work/out" || fail "private image message"
if uploaded; then fail "uploaded without its image"; fi

if release FAKE_STARTER_CHECK=1; then fail "failed starter check accepted"; fi
grep -q 'the starter does not work' "$work/out" || fail "starter check message"
if uploaded; then fail "uploaded a starter that does not work"; fi

# --publish on a clean tagged tree uploads to npm next and TestPyPI; no token is printed.
release TWINE_PASSWORD=marker-twine-secret NPM_TOKEN=marker-npm-secret || { cat "$work/out" >&2; fail "publish"; }
grep -qx "npm publish $repo/target/sdk-release/stairlabs-1.2.3-rc.4.tgz --tag next --access public" "$log" || fail "npm publish arguments"
grep -q '^twine upload --repository testpypi ' "$log" || fail "twine arguments"
sed -n '/^docker/p; /^starter-check/p; /^npm publish/p' "$log" | cut -d ' ' -f 1,2 | tr '\n' ' ' |
  grep -qx 'docker --config docker pull starter-check image= npm publish ' ||
  fail "the image is read, then downloaded, then the starter runs on it, then the upload"
grep -qx 'docker pull registry.test/stair:1.2.3-rc.4' "$log" || fail "image name"
if grep -q -e marker-twine-secret -e marker-npm-secret "$work/out"; then fail "a token was printed"; fi
PUBLISH=

echo ok
