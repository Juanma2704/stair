#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# A2 STS-TTL gate: vended Iceberg SOURCE vs rest_rust SOURCE after Lakekeeper STS TTL.
# Never prints AWS keys, session tokens, or Lakekeeper secrets.
set -u

EXPECTED_STARTED_PREFIX="${EXPECTED_STARTED_PREFIX:-2026-08-18T18:14:00}"
PGHOST="${PGHOST:-localhost}"
PGPORT="${PGPORT:-4566}"
PGUSER="${PGUSER:-root}"
PGDATABASE="${PGDATABASE:-dev}"
export PGPASSWORD="${PGPASSWORD:-}"
LAKEKEEPER="${LAKEKEEPER:-http://localhost:8181/catalog}"
LAKEKEEPER_MGMT="${LAKEKEEPER_MGMT:-http://localhost:8181}"
WAREHOUSE="${WAREHOUSE:-syncore-warehouse}"
NS="${NS:-test}"
TABLE="${TABLE:-mode}"
CONTROL_SOURCE_HINT="${CONTROL_SOURCE:-vended_creds_refresh_probe_iceberg_src}"
RW_CONTAINER="${RW_CONTAINER:-risingwave}"
LK_CONTAINER="${LK_CONTAINER:-lakekeeper}"
INCIDENT_SLACK_SEC="${INCIDENT_SLACK_SEC:-1200}"

PROBE_SOURCE=""
GATE="VALID"
CONTROL_CLASS="FAIL"
A2_CLASS="FAIL"
CONTROL_LINE=""
A2_LINE=""
VERDICT="inconclusive"

redact() {
  python3 -c '
import re, sys
t = sys.stdin.read()
t = re.sub(r"(?i)(AWSAccessKeyId|AccessKeyId|SecretAccessKey|SessionToken|X-Amz-Security-Token|Credential|Signature|security.token|session.token|access.key|secret.key|s3\.access-key-id|s3\.secret-access-key|s3\.session-token)\s*[=:]\s*\S+", r"\1=<redacted>", t)
t = re.sub(r"\b(ASIA|AKIA|AROA|AIDA)[A-Z0-9]{12,}\b", r"\1<redacted>", t)
t = re.sub(r"\b(?:IQoJ|FwoG|AYABe)[A-Za-z0-9/+=]{40,}", "<redacted-token>", t)
t = re.sub(r"(?i)(authorization|bearer|token)\s+[A-Za-z0-9._\-+/=]{16,}", r"\1 <redacted>", t)
sys.stdout.write(t)
'
}

psql_q() {
  psql -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" -v ON_ERROR_STOP=1 -At --pset pager=off -c "$1" 2>&1 | redact
}

classify_sql() {
  local out="$1"
  if echo "$out" | grep -Eqi "ExpiredToken|InvalidToken|token has expired"; then
    echo EXPIRED
  elif echo "$out" | grep -Eqi "169\.254\.169\.254|IMDS|LoadCredential"; then
    echo FAIL
  elif echo "$out" | grep -Eqi "ERROR|FATAL|failed|panic"; then
    echo FAIL
  else
    echo PASS
  fi
}

one_line() {
  echo "$1" | tr '\n' ' ' | sed 's/[[:space:]]\+/ /g' | cut -c1-240
}

cleanup() {
  if [[ -n "$PROBE_SOURCE" ]]; then
    psql_q "DROP SOURCE IF EXISTS ${PROBE_SOURCE};" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

now_epoch=$(date -u +%s)
now_iso=$(date -u +%Y-%m-%dT%H:%M:%SZ)
now_local=$(date +%Y-%m-%dT%H:%M:%S%z)

echo "=== A2 STS-TTL gate ==="
echo "Now UTC: $now_iso"
echo "Now local: $now_local"

rw_status=$(docker inspect -f '{{.State.Status}}' "$RW_CONTAINER" 2>&1) || rw_status="missing"
rw_started=$(docker inspect -f '{{.State.StartedAt}}' "$RW_CONTAINER" 2>&1) || rw_started="missing"
lk_status=$(docker inspect -f '{{.State.Status}}' "$LK_CONTAINER" 2>&1) || lk_status="missing"

echo "RW container: $RW_CONTAINER status=$rw_status StartedAt=$rw_started"
echo "Lakekeeper container: $LK_CONTAINER status=$lk_status"

if [[ "$rw_status" != "running" || "$lk_status" != "running" ]]; then
  echo "GATE: INVALID"
  echo "reason: RisingWave or Lakekeeper down"
  GATE="INVALID"
  echo "Control (vended SOURCE): FAIL — stack down"
  echo "A2 (rest_rust SOURCE): FAIL — not run"
  echo "Verdict: inconclusive"
  echo "Script: crates/stair-bridge/examples/a2_sts_ttl_gate.sh"
  echo "RW StartedAt: $rw_started"
  echo "Now: $now_iso"
  exit 1
fi

if [[ "$rw_started" != ${EXPECTED_STARTED_PREFIX}* ]]; then
  echo "GATE: INVALID"
  echo "reason: RW StartedAt is not still ${EXPECTED_STARTED_PREFIX} (restart detected)"
  GATE="INVALID"
  echo "Control (vended SOURCE): FAIL — invalid gate"
  echo "A2 (rest_rust SOURCE): FAIL — not run"
  echo "Verdict: inconclusive"
  echo "Script: crates/stair-bridge/examples/a2_sts_ttl_gate.sh"
  echo "RW StartedAt: $rw_started"
  echo "Now: $now_iso"
  exit 1
fi

rw_start_epoch=$(date -u -d "${rw_started}" +%s)
uptime_sec=$((now_epoch - rw_start_epoch))
echo "RW uptime_sec=$uptime_sec"

wh_json=$(curl -sS -f "${LAKEKEEPER_MGMT}/management/v1/warehouse" 2>&1) || wh_json=""
ttl=$(printf '%s' "$wh_json" | python3 -c '
import json, sys
raw = sys.stdin.read()
try:
    data = json.loads(raw)
except Exception:
    print("")
    sys.exit(0)
found = []
def walk(o):
    if isinstance(o, dict):
        for k, v in o.items():
            if k in ("sts-token-validity-seconds", "sts_token_validity_seconds"):
                found.append(str(v))
            else:
                walk(v)
    elif isinstance(o, list):
        for i in o:
            walk(i)
walk(data)
print(found[0] if found else "")
')
if [[ -z "$ttl" ]]; then
  echo "warehouse sts-token-validity-seconds: (not found)"
  ttl=3600
else
  echo "warehouse sts-token-validity-seconds=$ttl"
fi

ttl_dead_epoch=$((rw_start_epoch + ttl))
incident_epoch=$((ttl_dead_epoch + INCIDENT_SLACK_SEC))
echo "cached_clock_dead_utc=$(date -u -d "@$ttl_dead_epoch" +%Y-%m-%dT%H:%M:%SZ) (StartedAt+TTL)"
echo "incident_fail_line_utc=$(date -u -d "@$incident_epoch" +%Y-%m-%dT%H:%M:%SZ) (dead+${INCIDENT_SLACK_SEC}s)"

if (( now_epoch < ttl_dead_epoch )); then
  echo "GATE: INVALID"
  echo "reason: wall clock before StartedAt+TTL"
  GATE="INVALID"
  echo "Control (vended SOURCE): FAIL — TTL not elapsed"
  echo "A2 (rest_rust SOURCE): FAIL — not run"
  echo "Verdict: inconclusive"
  echo "Script: crates/stair-bridge/examples/a2_sts_ttl_gate.sh"
  echo "RW StartedAt: $rw_started"
  echo "Now: $now_iso"
  exit 1
fi

if (( now_epoch < incident_epoch )); then
  GATE="EARLY"
  echo "GATE: EARLY (past TTL, before incident slack)"
else
  GATE="VALID"
  echo "GATE: VALID (past TTL + incident slack)"
fi

echo
echo "--- fresh load_table $NS.$TABLE (new mint; not the cached clock) ---"
load_out=$(python3 - "$LAKEKEEPER" "$WAREHOUSE" "$NS" "$TABLE" <<'PY'
import json, sys, urllib.parse, urllib.request
uri, warehouse, ns, table = sys.argv[1:5]
uri = uri.rstrip("/")

def get(url):
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)

cfg = get(f"{uri}/v1/config?warehouse={urllib.parse.quote(warehouse)}")
prefix = ""
for bag in (cfg.get("overrides") or {}, cfg.get("defaults") or {}):
    p = bag.get("prefix")
    if p:
        prefix = str(p).strip("/")
        break
path = f"{uri}/v1/"
if prefix:
    path += prefix + "/"
enc_ns = urllib.parse.quote(ns, safe="")
enc_table = urllib.parse.quote(table, safe="")
body = get(f"{path}namespaces/{enc_ns}/tables/{enc_table}")
cfg_map = body.get("config") or {}
ms = cfg_map.get("s3.session-token-expires-at-ms")
if ms is None:
    for cred in body.get("storage-credentials") or body.get("storage_credentials") or []:
        c = (cred or {}).get("config") or {}
        if "s3.session-token-expires-at-ms" in c:
            ms = c["s3.session-token-expires-at-ms"]
            break
print(ms if ms is not None else "")
PY
) || load_out=""

if [[ -z "$load_out" ]]; then
  echo "s3.session-token-expires-at-ms: (missing from load_table)"
else
  expires_iso=$(python3 -c 'import datetime,sys
ms=int(float(sys.argv[1])); print(datetime.datetime.utcfromtimestamp(ms/1000).strftime("%Y-%m-%dT%H:%M:%SZ"))' "$load_out")
  echo "s3.session-token-expires-at-ms=$load_out iso_utc=$expires_iso (fresh mint)"
fi

echo
echo "--- confirm Iceberg SOURCE names (names only) ---"
src_list=$(psql_q "SELECT name FROM rw_catalog.rw_sources ORDER BY 1;")
echo "$src_list"
CONTROL_SOURCE=""
if echo "$src_list" | grep -qx "$CONTROL_SOURCE_HINT"; then
  CONTROL_SOURCE="$CONTROL_SOURCE_HINT"
else
  CONTROL_SOURCE=$(echo "$src_list" | grep -E 'iceberg|vended' | grep -v '^probe_a2_' | head -n1 || true)
fi
if [[ -z "$CONTROL_SOURCE" ]]; then
  echo "no control Iceberg SOURCE found"
  CONTROL_CLASS="FAIL"
  CONTROL_LINE="no Iceberg SOURCE present"
else
  echo "control_source=$CONTROL_SOURCE"
fi

echo
echo "--- Control: SELECT 1 FROM ${CONTROL_SOURCE:-<missing>} LIMIT 1 ---"
if [[ -n "$CONTROL_SOURCE" ]]; then
  control_out=$(psql_q "SELECT 1 FROM ${CONTROL_SOURCE} LIMIT 1;")
  CONTROL_CLASS=$(classify_sql "$control_out")
  CONTROL_LINE="$(one_line "$control_out")"
  echo "control_class=$CONTROL_CLASS"
  echo "control_out=$CONTROL_LINE"
else
  control_out=""
fi

PROBE_SOURCE="probe_a2_ttl_$(date -u +%s)"
echo
echo "--- A2: CREATE SOURCE $PROBE_SOURCE catalog.type=rest_rust (no vending, no static keys) ---"
create_sql="CREATE SOURCE ${PROBE_SOURCE}
WITH (
    connector = 'iceberg',
    warehouse.path = '${WAREHOUSE}',
    database.name = '${NS}',
    table.name = '${TABLE}',
    catalog.type = 'rest_rust',
    catalog.name = 'syncore',
    catalog.uri = 'http://lakekeeper:8181/catalog',
    s3.region = 'sa-east-1'
);"
create_out=$(psql_q "$create_sql")
create_class=$(classify_sql "$create_out")
echo "create_class=$create_class create_out=$(one_line "$create_out")"

echo "--- A2: SELECT 1 LIMIT 1 ---"
a2_sel=$(psql_q "SELECT 1 FROM ${PROBE_SOURCE} LIMIT 1;")
a2_sel_class=$(classify_sql "$a2_sel")
echo "select1_class=$a2_sel_class select1_out=$(one_line "$a2_sel")"

echo "--- A2: SELECT COUNT(*) ---"
a2_cnt=$(psql_q "SELECT COUNT(*) FROM ${PROBE_SOURCE};")
a2_cnt_class=$(classify_sql "$a2_cnt")
echo "count_class=$a2_cnt_class count_out=$(one_line "$a2_cnt")"

if [[ "$a2_sel_class" == "EXPIRED" || "$a2_cnt_class" == "EXPIRED" ]]; then
  A2_CLASS="EXPIRED"
  A2_LINE="$(one_line "$a2_sel $a2_cnt")"
elif [[ "$create_class" != "PASS" && "$create_class" != "EXPIRED" ]]; then
  A2_CLASS="FAIL"
  A2_LINE="$(one_line "$create_out")"
elif [[ "$a2_sel_class" == "PASS" && "$a2_cnt_class" == "PASS" ]]; then
  A2_CLASS="PASS"
  A2_LINE="SELECT 1 ok; COUNT=$(one_line "$a2_cnt")"
else
  A2_CLASS="FAIL"
  A2_LINE="$(one_line "$a2_sel $a2_cnt")"
fi

if [[ "$CONTROL_CLASS" == "EXPIRED" && "$A2_CLASS" == "PASS" ]]; then
  VERDICT="A2 survives TTL"
elif [[ "$CONTROL_CLASS" == "EXPIRED" && "$A2_CLASS" == "EXPIRED" ]]; then
  VERDICT="A2 dead (cache)"
elif [[ "$CONTROL_CLASS" == "PASS" ]]; then
  VERDICT="inconclusive"
  echo "note: control still works — TTL not elapsed on RW cache, or RW refreshed; A2 not proven"
else
  VERDICT="inconclusive"
fi

echo
echo "GATE: $GATE"
echo "Control (vended SOURCE): $CONTROL_CLASS — $CONTROL_LINE"
echo "A2 (rest_rust SOURCE): $A2_CLASS — $A2_LINE"
echo "Verdict: $VERDICT"
echo "Script: crates/stair-bridge/examples/a2_sts_ttl_gate.sh"
echo "RW StartedAt: $rw_started"
echo "Now: $now_iso"
