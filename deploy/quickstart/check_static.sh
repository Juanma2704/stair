#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Static checks on the release Dockerfile (P13.7 V45, SC-V15). Greps only; never builds.
set -u
cd "$(dirname "$0")"
file=Dockerfile
failed=0

fail() { echo "FAIL: $1"; failed=1; }
has() { grep -Eq "$1" "$file"; }

has '^USER +[0-9]+' || fail "no numeric non-root USER"
has '^USER +(0|root)\b' && fail "runs as root"
has '^HEALTHCHECK ' || fail "no HEALTHCHECK"
has '^HEALTHCHECK .*CMD \["stair-server", *"healthcheck"\]' || fail "HEALTHCHECK is not stair-server healthcheck"
has 'org\.opencontainers\.image\.licenses="Apache-2\.0"' || fail "no OCI licenses label"
has 'cargo build --release --locked' || fail "not a locked release build"
has 'cargo build[^\n]*(--profile dev|target/debug)|target/debug' && fail "debug build"
grep -En '^COPY[^#]*(\bee[/]|integrations)' "$file" && fail "enterprise code or integrations copied"
has '^FROM quay\.io/lakekeeper/catalog:[^ @]+@sha256:[0-9a-f]{64} ' || fail "Lakekeeper source not pinned by @sha256:"
has '/usr/share/doc/stair/third-party/lakekeeper/' || fail "no Lakekeeper notices copy"
has '^VOLUME /var/lib/stair$' || fail "no /var/lib/stair volume"
has '^ENTRYPOINT \["tini"' || fail "tini is not PID 1"
exposed=$(grep -E '^EXPOSE ' "$file" | tr -s ' ' '\n' | grep -vx 'EXPOSE' | sort -u | tr '\n' ' ')
[ "$exposed" = "8080 " ] || fail "EXPOSE is not 8080 only (got: $exposed)"

[ "$failed" -eq 0 ] && echo "ok: V45, SC-V15"
exit "$failed"
