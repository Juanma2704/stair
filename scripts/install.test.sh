#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Tests scripts/install.sh against a local file server. Needs python3, curl, tar.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'kill "${srv:-0}" 2>/dev/null || true; rm -rf "$work"' EXIT
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

case $(uname -s) in Linux) os=linux ;; Darwin) os=darwin ;; *) fail "host OS" ;; esac
case $(uname -m) in x86_64|amd64) arch=amd64 ;; *) arch=arm64 ;; esac
v=9.9.9
name=stair-$v-$os-$arch.tar.gz
mkdir -p "$work/site/v$v" "$work/pkg"
printf '#!/bin/sh\necho stair\n' > "$work/pkg/stair"; chmod +x "$work/pkg/stair"
tar -C "$work/pkg" -czf "$work/site/v$v/$name" stair
printf '%s\n' "$v" > "$work/site/latest"
sum=$( (sha256sum "$work/site/v$v/$name" 2>/dev/null || shasum -a 256 "$work/site/v$v/$name") | cut -d ' ' -f 1)
printf '%s  %s\n' "$sum" "$name" > "$work/site/v$v/SHA256SUMS"

python3 -u -m http.server 0 --bind 127.0.0.1 --directory "$work/site" > "$work/log" 2>&1 &
srv=$!
port=
i=0
while [ -z "$port" ] && [ $i -lt 50 ]; do
  port=$(sed -n 's/.*port \([0-9][0-9]*\).*/\1/p' "$work/log" | head -n 1); i=$((i+1)); sleep 0.1
done
[ -n "$port" ] || fail "server did not start"
export STAIR_DOWNLOAD_BASE="http://127.0.0.1:$port"

# installs the latest version and the binary runs
STAIR_INSTALL_DIR="$work/bin" sh "$here/install.sh" > /dev/null || fail "install"
[ "$("$work/bin/stair")" = stair ] || fail "binary"

# a pinned version installs
rm -rf "$work/bin"
STAIR_VERSION=v$v STAIR_INSTALL_DIR="$work/bin" sh "$here/install.sh" > /dev/null || fail "pinned install"

# STAIR_URL is saved as the login default; a non-https one is refused
rm -rf "$work/bin"
STAIR_URL=https://api.example.test STAIR_CONFIG_DIR="$work/cfg" STAIR_INSTALL_DIR="$work/bin" sh "$here/install.sh" > /dev/null || fail "url install"
[ "$(cat "$work/cfg/default_url")" = https://api.example.test ] || fail "default_url"
if STAIR_URL=http://x STAIR_INSTALL_DIR="$work/bin2" sh "$here/install.sh" 2> /dev/null; then fail "http url accepted"; fi

# checksum mismatch fails and installs nothing
rm -rf "$work/bin"
printf '%064d  %s\n' 0 "$name" > "$work/site/v$v/SHA256SUMS"
if STAIR_INSTALL_DIR="$work/bin" sh "$here/install.sh" 2> "$work/err"; then fail "mismatch accepted"; fi
grep -q 'checksum mismatch' "$work/err" || fail "mismatch message"
[ ! -e "$work/bin/stair" ] || fail "installed on mismatch"

# unknown architecture fails
mkdir "$work/shim"
printf '#!/bin/sh\n[ "$1" = -m ] && echo riscv64 || exec /usr/bin/uname "$@"\n' > "$work/shim/uname"; chmod +x "$work/shim/uname"
if PATH="$work/shim:$PATH" STAIR_INSTALL_DIR="$work/bin" sh "$here/install.sh" 2> "$work/err"; then fail "arch accepted"; fi
grep -q 'unsupported architecture' "$work/err" || fail "arch message"

# no base URL fails; a bad version fails
if env -u STAIR_DOWNLOAD_BASE sh "$here/install.sh" 2> /dev/null; then fail "no base accepted"; fi
if STAIR_VERSION='1;rm' sh "$here/install.sh" 2> /dev/null; then fail "bad version accepted"; fi
echo ok
