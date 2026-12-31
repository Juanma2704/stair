#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Install the stair CLI. Verifies the SHA-256 from SHA256SUMS before it installs. Never uses sudo.
#   STAIR_DOWNLOAD_BASE  required: base URL holding v<version>/ and latest
#   STAIR_VERSION        pin a version, for example 0.1.0 (default: latest non -rc)
#   STAIR_INSTALL_DIR    target directory (default: $HOME/.local/bin)
#   STAIR_INSTALL_TOKEN  sent as a bearer header (console-gated downloads)
#   STAIR_URL            Table API URL saved as the default for `stair login` (https only)
set -eu

die() { printf 'install.sh: %s\n' "$*" >&2; exit 1; }

BASE=${STAIR_DOWNLOAD_BASE:-}
[ -n "$BASE" ] || die "STAIR_DOWNLOAD_BASE is not set"
case $BASE in
  https://*|http://127.0.0.1*|http://localhost*) ;;
  *) die "STAIR_DOWNLOAD_BASE must be an https URL" ;;
esac
BASE=${BASE%/}

case $(uname -s) in
  Linux) os=linux ;;
  Darwin) os=darwin ;;
  *) die "unsupported OS: $(uname -s)" ;;
esac
case $(uname -m) in
  x86_64|amd64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) die "unsupported architecture: $(uname -m)" ;;
esac

# The token goes through curl's stdin config, never the argument list.
fetch() {
  if [ -n "${STAIR_INSTALL_TOKEN:-}" ]; then
    printf 'header = "Authorization: Bearer %s"\n' "$STAIR_INSTALL_TOKEN" |
      curl -fsSL --proto '=https,http' -K - -o "$2" "$1"
  else
    curl -fsSL --proto '=https,http' -o "$2" "$1"
  fi
}

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d ' ' -f 1
  elif command -v shasum >/dev/null 2>&1; then shasum -a 256 "$1" | cut -d ' ' -f 1
  else die "need sha256sum or shasum"
  fi
}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT INT TERM

version=${STAIR_VERSION:-}
if [ -z "$version" ]; then
  fetch "$BASE/latest" "$tmp/latest" || die "could not read the latest version"
  version=$(tr -d '[:space:]' < "$tmp/latest")
fi
version=${version#v}
case $version in
  ''|*[!0-9A-Za-z.-]*|[!0-9]*) die "invalid version: $version" ;;
esac

name="stair-$version-$os-$arch.tar.gz"
fetch "$BASE/v$version/SHA256SUMS" "$tmp/SHA256SUMS" || die "could not download SHA256SUMS for $version"
fetch "$BASE/v$version/$name" "$tmp/$name" || die "could not download $name"

want=$(awk -v n="$name" '$2 == n { print $1 }' "$tmp/SHA256SUMS")
[ -n "$want" ] || die "$name is not listed in SHA256SUMS"
got=$(sha256_of "$tmp/$name")
[ "$want" = "$got" ] || die "checksum mismatch for $name"

tar -xzf "$tmp/$name" -C "$tmp" stair
dir=${STAIR_INSTALL_DIR:-$HOME/.local/bin}
mkdir -p "$dir"
mv "$tmp/stair" "$dir/stair"
chmod 755 "$dir/stair"
if [ -n "${STAIR_URL:-}" ]; then
  case $STAIR_URL in https://*[!A-Za-z0-9./:_-]*|https://) die "invalid STAIR_URL" ;; https://*) ;; *) die "STAIR_URL must be an https URL" ;; esac
  cfg=${STAIR_CONFIG_DIR:-${XDG_CONFIG_HOME:+$XDG_CONFIG_HOME/stair}}
  cfg=${cfg:-$HOME/.config/stair}
  mkdir -p "$cfg"
  printf '%s\n' "$STAIR_URL" > "$cfg/default_url"
fi
printf 'installed stair %s to %s/stair\n' "$version" "$dir"
case ":$PATH:" in *":$dir:"*) ;; *) printf 'add %s to your PATH\n' "$dir" ;; esac
