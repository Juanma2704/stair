#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Drizzle, Prisma and SQLAlchemy against the quickstart and its `lake` profile, with the string
# that `stair db` prints (P13.13 V33, B-7). Needs Docker, Node 22 and Python 3 with `pip`.
# It needs Lakekeeper's terms accepted: set STAIR_LAKEKEEPER_ACCEPT_TERMS=true yourself after
# reading them. Everything is removed on exit (`compose down -v`).
[ -n "${BASH_VERSION:-}" ] || exec bash "$0" "$@" # `sh run.sh` too, where sh is not bash
set -euo pipefail
ORM=$(cd "$(dirname "$0")" && pwd)
cd "$ORM/../../../../deploy/quickstart"

if [ "${STAIR_LAKEKEEPER_ACCEPT_TERMS:-}" != true ]; then
  echo "FAIL: needs STAIR_LAKEKEEPER_ACCEPT_TERMS=true in the environment (read Lakekeeper's terms first)" >&2
  exit 1
fi

STARTED=$SECONDS
export STAIR_PORT="${STAIR_PORT:-8080}" STAIR_PG_PORT="${STAIR_PG_PORT:-5433}"
BASE="http://127.0.0.1:${STAIR_PORT}"
SCRATCH=$(mktemp -d)
chmod 700 "$SCRATCH"

random_hex() { head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n'; }

export COMPOSE_PROJECT_NAME="stair-orm-$$"
export POSTGRES_PASSWORD="$(random_hex)"
export STAIR_LAKE=on STAIR_S3_BUCKET=stair STAIR_S3_ENDPOINT=http://seaweedfs:8333
export STAIR_S3_REGION=us-east-1 STAIR_S3_PATH_STYLE=true
export STAIR_S3_STS_ROLE_ARN=arn:aws:iam::role/LakekeeperRole
export STAIR_S3_ACCESS_KEY_ID="$(random_hex)" STAIR_S3_SECRET_ACCESS_KEY="$(random_hex)"
export STAIR_LAKEKEEPER_PG_URL="postgres://postgres:${POSTGRES_PASSWORD}@postgres:5432/lakekeeper?sslmode=disable"

compose() { docker compose --profile lake "$@"; }

cleanup() {
  status=$?
  if [ "$status" != 0 ]; then
    compose logs --no-color --tail 400 stair 2>/dev/null | grep -E 'WARN|ERROR' | tail -30 >&2 || true
  fi
  compose down -v >/dev/null 2>&1 || true
  rm -rf "$SCRATCH"
  echo "elapsed: $((SECONDS - STARTED))s (exit $status)"
}
trap cleanup EXIT
# An interrupted run must not end with the status of its last command.
trap 'exit 130' INT TERM

fail() { echo "FAIL: $1" >&2; exit 1; }

echo "step: install the three ORMs"
# Outside the tree, so that no node_modules is left in it.
mkdir "$SCRATCH/app"
cp "$ORM"/*.mjs "$ORM"/*.py "$ORM"/schema.prisma "$ORM"/package.json "$ORM"/package-lock.json \
  "$ORM"/requirements.txt "$SCRATCH/app/"
(cd "$SCRATCH/app" && npm ci --no-audit --no-fund >/dev/null && npx prisma generate --schema schema.prisma >/dev/null) \
  || fail "npm install"
python3 -m pip install -q --target "$SCRATCH/py" -r "$SCRATCH/app/requirements.txt" || fail "pip install"

echo "step: compose up"
compose up -d --wait --wait-timeout 300 >/dev/null || fail "compose up --wait"

umask 077
{ printf 'Authorization: Bearer '; compose exec -T stair cat /var/lib/stair/admin-token; printf '\n'; } \
  >"$SCRATCH/auth" || fail "token file unreadable"
api() {
  local method=$1 path=$2; shift 2
  curl -sS --fail-with-body -X "$method" -H "@$SCRATCH/auth" -H 'Stair-By: orm' "$@" "${BASE}${path}"
}

echo "step: create the project and its two tables"
org_id=$(api POST /v1/orgs -H 'Content-Type: application/json' -d "{\"name\":\"orm-$$\",\"organization\":null}" \
  | sed -n 's/.*"org_id" *: *"\([^"]*\)".*/\1/p')
[ -n "$org_id" ] || fail "create org returned no org_id"

column() { printf '{"name":"%s","type":"%s"%s}' "$1" "$2" "${3:-}"; }
id=$(column id bigint ',"nullable":false')
# Lakekeeper is bootstrapped by this first start, and a Lake table waits until it is.
deadline=$((SECONDS + 120))
# A new project has an empty document, which the apply replaces.
revision=$(api GET "/v1/orgs/${org_id}/config" -D - -o /dev/null | tr -d '\r' | sed -n 's/^etag: //Ip')
until api PUT "/v1/orgs/${org_id}/config" -H "If-Match: ${revision}" -H 'Content-Type: application/json' -d "{\"tables\":{
    \"tasks\":{\"kind\":\"operational\",\"key\":[\"id\"],\"columns\":[$id,$(column title text),$(column done boolean)]},
    \"events\":{\"kind\":\"lake\",\"write\":\"upsert\",\"key\":[\"id\"],
      \"columns\":[$id,$(column task_id bigint),$(column kind text),$(column at timestamptz)]}}}" >"$SCRATCH/apply"; do
  [ "$SECONDS" -lt "$deadline" ] || { cat "$SCRATCH/apply" >&2; fail "apply"; }
  sleep 3
done
echo "apply: $(cat "$SCRATCH/apply")"

echo "step: database connection string"
until DATABASE_URL=$(compose exec -T stair sh -c \
    'STAIR_URL=http://127.0.0.1:8080 STAIR_TOKEN="$(cat /var/lib/stair/admin-token)" stair db --org "$1"' \
    sh "$org_id" 2>"$SCRATCH/db.err"); do
  [ "$SECONDS" -lt "$deadline" ] || { cat "$SCRATCH/db.err" >&2; fail "no connection string"; }
  sleep 3
done
grep '^Lake tables are missing' "$SCRATCH/db.err" && fail "the string lacks its Lake tables"
export DATABASE_URL

cd "$SCRATCH/app"
for program in drizzle.mjs prisma.mjs; do
  echo "step: $program"
  node "$program" || fail "$program"
done
echo "step: sqlalchemy_orm.py"
PYTHONPATH="$SCRATCH/py" python3 sqlalchemy_orm.py || fail "sqlalchemy_orm.py"
echo "step: drizzle_with.mjs"
node drizzle_with.mjs || fail "drizzle_with.mjs"
echo "ok: orm"
