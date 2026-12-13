#!/usr/bin/env bash
# End-to-end smoke test: PostgreSQL -> PostgreSQL backfill with a worker
# kill/restart recovery check. Requires: docker (reflow-pg on $PGPORT,
# reflow-temporal on 7233), go, python3.
#
#   PGHOST=localhost PGPORT=5433 bash scripts/e2e-postgres.sh
#
# Uses a scratch database (reflow_e2e) and API port 18080. Exits non-zero on
# any failed assertion. This is the scripted form of the manual transcript in
# docs/build-log.md.
set -euo pipefail

PGHOST="${PGHOST:-localhost}"
PGPORT="${PGPORT:-5432}"
PGUSER="${PGUSER:-postgres}"
export PGPASSWORD="${PGPASSWORD:-postgres}"
DB="${REFLOW_E2E_DB:-reflow_e2e}"
API_PORT="${REFLOW_E2E_API_PORT:-18080}"
DSN="postgres://${PGUSER}:${PGPASSWORD}@${PGHOST}:${PGPORT}/${DB}?sslmode=disable"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

fail() { echo "FAIL: $*" >&2; exit 1; }

psql_admin() { psql -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d postgres "$@"; }
psql_db()    { psql -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$DB" "$@"; }

echo "== scratch database $DB =="
psql_admin -q -c "DROP DATABASE IF EXISTS ${DB}" -c "CREATE DATABASE ${DB}" >/dev/null
psql_db -q -f examples/postgres-to-postgres/sample.sql >/dev/null
[ "$(psql_db -tAc 'SELECT count(*) FROM customers')" = "250" ] || fail "seed row count"

echo "== build =="
make build-only >/dev/null

export DATABASE_URL="$DSN" REFLOW_DATABASE_URL="$DSN"
export REFLOW_TEMPORAL_HOST_PORT="${REFLOW_TEMPORAL_HOST_PORT:-localhost:7233}"
export REFLOW_TEMPORAL_NAMESPACE=default REFLOW_TEMPORAL_TASK_QUEUE=reflow
export REFLOW_PROJECT_ID=default REFLOW_ENV=development REFLOW_AUTO_MIGRATE=true
export REFLOW_API_TOKEN= SOURCE_DB_DSN="$DSN" DESTINATION_DB_DSN="$DSN"
export REFLOW_API_URL="http://localhost:${API_PORT}"
export REFLOW_OUTPUT=json

API_PID=""; WORKER_PID=""
cleanup() {
  [ -n "$WORKER_PID" ] && kill "$WORKER_PID" 2>/dev/null || true
  [ -n "$API_PID" ] && kill "$API_PID" 2>/dev/null || true
}
trap cleanup EXIT

echo "== start api + worker =="
REFLOW_API_ADDR=":${API_PORT}" ./bin/reflow-api >/tmp/reflow-e2e-api.log 2>&1 &
API_PID=$!
for _ in $(seq 1 50); do
  curl -fsS "http://localhost:${API_PORT}/readyz" >/dev/null 2>&1 && break
  sleep 0.2
done
./bin/reflow-worker >/tmp/reflow-e2e-worker.log 2>&1 &
WORKER_PID=$!
sleep 2

assert_status() { # job expected_status
  local job="$1" want="$2" out s
  out="$(./bin/reflow job status "$job")"
  s="$(printf '%s' "$out" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("status",""))')"
  [ "$s" = "$want" ] || fail "job $job status=$s want=$want :: $out"
  printf '%s' "$out" | python3 -c '
import json,sys
d=json.load(sys.stdin)
assert d["source_count"]==250 and d["destination_count"]==250, d
assert d["checkpoint_position"]=="250", d
assert d["batches_failed"]==0, d
' || fail "job $job counters: $out"
}

mkjob() { # name dest_table batch_size [extra...]
  local name="$1" dest="$2" bs="$3"; shift 3
  ./bin/reflow job create "$name" \
    --source-connection source-db --destination-connection dest-db \
    --source-table customers --destination-table "$dest" \
    --key-column id --key-type integer "${@:1}" \
    --columns id,name,email,updated_at >/dev/null
}

echo "== connections + happy-path job =="
./bin/reflow connection add postgres --name source-db --secret-ref env://SOURCE_DB_DSN --mode dsn >/dev/null
./bin/reflow connection add postgres --name dest-db --secret-ref env://DESTINATION_DB_DSN --mode dsn >/dev/null
mkjob pg-to-pg customers_dest 50 --merge-keys id --write-semantics merge_upsert
./bin/reflow job validate pg-to-pg >/dev/null
./bin/reflow job run pg-to-pg --yes >/dev/null
sleep 5
assert_status pg-to-pg completed
[ "$(psql_db -tAc 'SELECT count(*)||chr(44)||count(DISTINCT id) FROM customers_dest')" = "250,250" ] \
  || fail "destination rows after happy path"
echo "happy path OK"

echo "== recovery job: kill worker mid-run, restart, resume =="
psql_db -q -c "CREATE TABLE IF NOT EXISTS customers_dest_recovery (LIKE customers INCLUDING ALL)" >/dev/null
mkjob pg-to-pg-recovery customers_dest_recovery 5 \
  --merge-keys id --write-semantics merge_upsert --rate-limit 40
./bin/reflow job run pg-to-pg-recovery --yes >/dev/null
sleep 2
kill "$WORKER_PID" 2>/dev/null || true
WORKER_PID=""
sleep 1
./bin/reflow-worker >>/tmp/reflow-e2e-worker.log 2>&1 &
WORKER_PID=$!
for _ in $(seq 1 60); do
  s="$(./bin/reflow job status pg-to-pg-recovery | python3 -c 'import json,sys; print(json.load(sys.stdin).get("status",""))' 2>/dev/null || true)"
  [ "$s" = "completed" ] && break
  sleep 2
done
assert_status pg-to-pg-recovery completed
[ "$(psql_db -tAc 'SELECT count(*)||chr(44)||count(DISTINCT id) FROM customers_dest_recovery')" = "250,250" ] \
  || fail "destination rows after recovery"
echo "recovery OK"

echo "E2E PASS"
