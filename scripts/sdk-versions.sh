#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Checks that every SDK version copy equals the root Cargo.toml version (P19.2 D6).
# Prints the version and exits 0, or exits 1 naming each differing file. With --tag, also
# exits 1 unless HEAD carries the tag sdk-v<version> (D8). STAIR_ROOT overrides the
# repository root, for tests.
set -eu
root=${STAIR_ROOT:-$(cd "$(dirname "$0")/.." && pwd)}
tag=0
for arg in "$@"; do
  case $arg in
    --tag) tag=1 ;;
    *) printf 'usage: sdk-versions.sh [--tag]\n' >&2; exit 2 ;;
  esac
done

# The first `version = "…"` after a section header line.
toml_version() {
  sed -n "/^\\[$2\\]/,/^\\[/{s/^version *= *\"\\(.*\\)\"/\\1/p;}" "$1" | head -n 1
}

want=$(toml_version "$root/Cargo.toml" workspace.package)
[ -n "$want" ] || { printf 'no [workspace.package] version in %s\n' "$root/Cargo.toml" >&2; exit 1; }

bad=0
check() {
  if [ "$2" != "$want" ]; then
    printf '%s has version "%s", not "%s"\n' "$1" "$2" "$want" >&2
    bad=1
  fi
}
check sdk/python/Cargo.toml "$(toml_version "$root/sdk/python/Cargo.toml" package)"
check sdk/typescript/wasm/Cargo.toml "$(toml_version "$root/sdk/typescript/wasm/Cargo.toml" package)"
check sdk/typescript/package.json "$(sed -n 's/^  "version": *"\(.*\)",*$/\1/p' "$root/sdk/typescript/package.json" | head -n 1)"
[ "$bad" = 0 ] || exit 1

if [ "$tag" = 1 ]; then
  if ! git -C "$root" tag --points-at HEAD | grep -qx "sdk-v$want"; then
    printf 'HEAD does not carry the tag sdk-v%s\n' "$want" >&2
    exit 1
  fi
fi
printf '%s\n' "$want"
