#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Quick-start smoke test (P13.7 PD14). Humans and CI run it: ./smoke.sh [--lake]
# Brings the stack up in a throwaway Compose project, creates the org `acme`, applies a one-table
# document, writes a row, reads it back and checks whoami. It then applies a second org, `beta`,
# which must be refused with `instance_bound`, and reads the row again. It then reads the project's
# database connection string with `stair db` and reads the row through it. With --lake it repeats on
# a Lake table, which needs LAKEKEEPER terms accepted: set STAIR_LAKEKEEPER_ACCEPT_TERMS=true yourself
# after reading Lakekeeper's terms. Everything is removed on exit (`compose down -v`).
[ -n "${BASH_VERSION:-}" ] || exec bash "$0" "$@" # `sh smoke.sh` too, where sh is not bash
set -euo pipefail
cd "$(dirname "$0")"

LAKE=0
case "${1:-}" in
  "") ;;
  --lake) LAKE=1 ;;
  *) echo "usage: smoke.sh [--lake]" >&2; exit 2 ;;
esac
if [ "$LAKE" = 1 ] && [ "${STAIR_LAKEKEEPER_ACCEPT_TERMS:-}" != true ]; then
  echo "FAIL: --lake needs STAIR_LAKEKEEPER_ACCEPT_TERMS=true in the environment (read Lakekeeper's terms first)" >&2
  exit 1
fi

STARTED=$SECONDS
PORT="${STAIR_PORT:-8080}"
BASE="http://127.0.0.1:${PORT}"
HEALTH_LIMIT=300
LAKE_READ_LIMIT=180
SCRATCH=$(mktemp -d)
chmod 700 "$SCRATCH"

random_hex() { head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n'; }

export COMPOSE_PROJECT_NAME="stair-smoke-$$"
export POSTGRES_PASSWORD="$(random_hex)"
export STAIR_PORT="$PORT"
export STAIR_PG_PORT="${STAIR_PG_PORT:-5433}"
profiles=()
if [ "$LAKE" = 1 ]; then
  profiles=(--profile lake)
  export STAIR_LAKE=on STAIR_S3_BUCKET=stair STAIR_S3_ENDPOINT=http://seaweedfs:8333
  export STAIR_S3_REGION=us-east-1 STAIR_S3_PATH_STYLE=true
  export STAIR_S3_STS_ROLE_ARN=arn:aws:iam::role/LakekeeperRole
  export STAIR_S3_ACCESS_KEY_ID="$(random_hex)" STAIR_S3_SECRET_ACCESS_KEY="$(random_hex)"
  export STAIR_LAKEKEEPER_PG_URL="postgres://postgres:${POSTGRES_PASSWORD}@postgres:5432/lakekeeper?sslmode=disable"
fi

compose() { docker compose "${profiles[@]}" "$@"; }

cleanup() {
  status=$?
  compose down -v >/dev/null 2>&1 || true
  rm -rf "$SCRATCH"
  echo "elapsed: $((SECONDS - STARTED))s (exit $status)"
}
trap cleanup EXIT

fail() { echo "FAIL: $1" >&2; exit 1; }

echo "step: compose up"
compose up -d --wait --wait-timeout "$HEALTH_LIMIT" >/dev/null || fail "compose up --wait"

echo "step: read bootstrap token"
# The token goes to a 0600 header file, never to argv or the terminal.
umask 077
{ printf 'Authorization: Bearer '; compose exec -T stair cat /var/lib/stair/admin-token; printf '\n'; } \
  >"$SCRATCH/auth" || fail "token file unreadable"
[ "$(wc -c <"$SCRATCH/auth")" -gt 25 ] || fail "token file empty"

# api METHOD PATH [curl args...]: prints the body; fails on a non-2xx status.
api() {
  local method=$1 path=$2; shift 2
  curl -sS --fail-with-body -X "$method" -H "@$SCRATCH/auth" "$@" "${BASE}${path}"
}

echo "step: create org"
# An open installation holds one org: the first document applied creates it (P13.7 A4-D4).
org_id=acme
api PUT "/v1/orgs/${org_id}/config" -H 'If-None-Match: *' -H 'Stair-By: smoke' \
  -H 'Content-Type: application/json' -d '{}' >/dev/null || fail "create org"

echo "step: whoami"
api GET "/v1/orgs/${org_id}/whoami" >/dev/null || fail "whoami"

# The document's tables. A new project has an empty document, and an apply replaces the whole one.
tables=""

# exercise KIND TABLE LIMIT: apply, write one row, read it back (polls up to LIMIT seconds).
exercise() {
  local kind=$1 table=$2 limit=$3 extra=$4 deadline revision
  echo "step: ${kind} table ${table}"
  tables+="${tables:+,}\"${table}\":{\"kind\":\"${kind}\",${extra}\"columns\":[{\"name\":\"id\",\"type\":\"bigint\",\"nullable\":false},{\"name\":\"note\",\"type\":\"text\"}]}"
  revision=$(api GET "/v1/orgs/${org_id}/config" -D - -o /dev/null | tr -d '\r' | sed -n 's/^etag: //Ip')
  [ -n "$revision" ] || fail "the document has no revision"
  api PUT "/v1/orgs/${org_id}/config" -H "If-Match: ${revision}" -H 'Stair-By: smoke' \
    -H 'Content-Type: application/json' -d "{\"tables\":{${tables}}}" \
    >/dev/null || fail "apply ${table}"
  deadline=$((SECONDS + limit))
  until api GET "/v1/orgs/${org_id}/tables/${table}" >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$deadline" ] || fail "${table} never became readable"
    sleep 2
  done
  # A Lake table takes no Idempotency-Key.
  local key=()
  [ "$kind" = lake ] || key=(-H "Idempotency-Key: smoke-${table}")
  api POST "/v1/orgs/${org_id}/tables/${table}" -H 'Content-Type: application/json' \
    ${key[@]+"${key[@]}"} -d '[{"id":1,"note":"hello"}]' >/dev/null \
    || fail "write ${table}"
  until api GET "/v1/orgs/${org_id}/tables/${table}" 2>/dev/null | grep -q '"hello"'; do
    [ "$SECONDS" -lt "$deadline" ] || fail "${table}: row not read back"
    sleep 2
  done
}

exercise operational smoke_ops 60 '"key":["id"],'

echo "step: a second org is refused"
# `stair link beta` would stop by itself, so a working file makes the server answer the apply.
code=0
refusal=$(compose exec -T stair sh -c 'cd "$(mktemp -d)" && mkdir .stair && echo "{}" >.stair/beta.json &&
  STAIR_URL=http://127.0.0.1:8080 STAIR_TOKEN="$(cat /var/lib/stair/admin-token)" stair config apply beta --new --yes' 2>&1) \
  || code=$?
[ "$code" = 1 ] && [[ $refusal == *instance_bound* ]] || fail "second org: exit ${code}: ${refusal}"
rows=$(api GET "/v1/orgs/${org_id}/tables/smoke_ops") || fail "read after the refusal"
[[ $rows == *'"hello"'* ]] || fail "smoke_ops: row gone after the refusal"

if [ "$LAKE" = 1 ]; then
  exercise lake smoke_lake "$LAKE_READ_LIMIT" '"write":"append_only",'
fi
echo "step: database connection string"
deadline=$((SECONDS + 60))
# `stair db` runs in the server's container, which holds the token. It prints the string alone.
until url=$(compose exec -T stair sh -c \
    'STAIR_URL=http://127.0.0.1:8080 STAIR_TOKEN="$(cat /var/lib/stair/admin-token)" stair db --org "$1"' \
    sh "$org_id" 2>"$SCRATCH/db.err"); do
  [ "$SECONDS" -lt "$deadline" ] || { cat "$SCRATCH/db.err" >&2; fail "no connection string"; }
  sleep 2
done

echo "step: query through the string"
# psql on this machine's network, as an app connects. The string is in the environment, not echoed.
table=smoke_ops
[ "$LAKE" = 1 ] && table=smoke_lake
found=$(URL="$url" docker run --rm --network host -e URL "$(compose config --images postgres)" \
  sh -c "psql \"\$URL\" -v ON_ERROR_STOP=1 -Atc 'SELECT note FROM ${table} WHERE id = 1'") \
  || fail "query through the string"
[ "$found" = hello ] || fail "the string read '${found}', not the row"
echo "ok: smoke"
