#!/usr/bin/env bash
# run-stage2.sh — executes the breakwater stage-2 measurement matrix
# against a local PostgreSQL + locally built binaries, writing one
# JSON result file per run under results/. Nothing here invents a
# number: every result file is the loadgen's own record of requests
# it actually made.
#
# Usage:
#   scripts/run-stage2.sh matrix    # 8 cells x 3 runs
#   scripts/run-stage2.sh dbkill    # failure injection A, both modes
#   scripts/run-stage2.sh failover  # failure injection B, hardened
#   scripts/run-stage2.sh smoke     # one small herd per mode
#
# Local topology (all on this VM):
#   PostgreSQL 16 on 127.0.0.1:55432 (data dir /tmp/bw-pg/data,
#   superuser "breakwater", max_connections=200 — raised from the
#   default 100 so the baseline pool of 100 is the variable under
#   test, not Postgres's connection cap).
#   breakwater service on 127.0.0.1:18087, fresh database per run.
set -u
cd "$(dirname "$0")/.."
REPO="$PWD"
RESULTS="$REPO/results"
mkdir -p "$RESULTS" /tmp/bw-logs

PGPORT=55432
PSQL="psql -h 127.0.0.1 -p $PGPORT -U breakwater -tA"
PGCTL="runuser -u postgres -- /usr/lib/postgresql/16/bin/pg_ctl -D /tmp/bw-pg/data"
PGOPTS="-p $PGPORT -k /tmp/bw-pg/run -c listen_addresses=127.0.0.1 -c max_connections=200"
DSN="postgres://breakwater@127.0.0.1:$PGPORT/breakwater?sslmode=disable"
SVC_PORT=18087
TARGET="http://127.0.0.1:$SVC_PORT"
BIN=/tmp/bw-bin
NODES="node-a:300,node-b:300"
VM_INFO="$(nproc) vCPU, $(free -m | awk '/Mem:/{print $2}') MB RAM, $(uname -sr)"
PG_VERSION="$($PSQL -d postgres -c 'select version()' | cut -d' ' -f1-2)"
COMMIT="$(git rev-parse --short HEAD)"
ENVFLAGS=(-vm-info "$VM_INFO" -pg-version "$PG_VERSION" -git-commit "$COMMIT")

SVC_PID=""
start_service() { # $1 = baseline|hardened
  $PSQL -d postgres -c "DROP DATABASE IF EXISTS breakwater WITH (FORCE)" >/dev/null
  $PSQL -d postgres -c "CREATE DATABASE breakwater" >/dev/null
  local base=0; [ "$1" = baseline ] && base=1
  DATABASE_URL="$DSN" PORT=$SVC_PORT NODES="$NODES" BASELINE=$base \
    "$BIN/breakwater" >"/tmp/bw-logs/service-$1.log" 2>&1 &
  SVC_PID=$!
  local try
  for try in $(seq 1 50); do
    curl -sf "$TARGET/healthz" >/dev/null 2>&1 && return 0
    sleep 0.2
  done
  echo "service ($1) failed to start"; tail -5 "/tmp/bw-logs/service-$1.log"; exit 1
}
stop_service() {
  [ -n "$SVC_PID" ] && kill "$SVC_PID" 2>/dev/null; wait "$SVC_PID" 2>/dev/null
  SVC_PID=""
}

run_cell() { # $1 scenario, $2 mode, $3 run idx, rest: loadgen args
  local scenario=$1 mode=$2 idx=$3; shift 3
  start_service "$mode"
  "$BIN/loadgen" -target "$TARGET" -scenario "$scenario" \
    -out "$RESULTS/$scenario-$mode-run$idx.json" "${ENVFLAGS[@]}" "$@"
  stop_service
}

matrix() {
  for mode in baseline hardened; do
    for i in 1 2 3; do
      run_cell steady "$mode" $i -clients 20 -duration 20s -hold 1s
      run_cell herd "$mode" $i -clients 1200
      run_cell herd-retry-naive "$mode" $i -clients 1200 -retries 5
      run_cell herd-retry-backoff "$mode" $i -clients 1200 -deadline 30s
    done
  done
}

dbkill() { # failure injection A: Postgres stopped ~10s mid-herd
  local mode=$1
  start_service "$mode"
  local out="$RESULTS/failover-dbkill-$mode.json"
  local t0; t0=$(date +%s%3N)
  "$BIN/loadgen" -target "$TARGET" -scenario herd-retry-backoff \
    -clients 1200 -deadline 75s -out "$out" "${ENVFLAGS[@]}" &
  local lg=$!
  sleep 6
  local t_stop; t_stop=$(date +%s%3N)
  $PGCTL -m fast stop >/dev/null 2>&1
  sleep 10
  # Restart robustly: a first start attempt can hit a transient
  # "address already in use" from the dying listener (observed in
  # practice), so retry until pg_isready confirms the server is
  # actually accepting connections; t_ready is that moment.
  local t_ready=""
  for try in $(seq 1 40); do
    if pg_isready -h 127.0.0.1 -p $PGPORT >/dev/null 2>&1; then
      t_ready=$(date +%s%3N); break
    fi
    $PGCTL -o "$PGOPTS" -l /tmp/bw-pg/server-stage2.log start >/dev/null 2>&1
    sleep 1
  done
  if [ -z "$t_ready" ]; then echo "dbkill-$mode: postgres did not come back"; exit 1; fi
  # Consistency check while the loadgen is still running and
  # admitted sessions are still held: the nodes.used counter (via
  # /stats) must equal the actual session-row count per node.
  sleep 3
  local alive=no; kill -0 "$SVC_PID" 2>/dev/null && alive=yes
  local rows used
  rows=$($PSQL -d breakwater -c "select node_id || '=' || count(*) from sessions group by node_id order by 1" | paste -sd, -)
  used=$(curl -sf "$TARGET/stats" | python3 -c "import json,sys; s=json.load(sys.stdin); print(','.join('%s=%s' % (n['id'], n['used']) for n in s['nodes']))")
  wait $lg
  local health=no; curl -sf "$TARGET/healthz" >/dev/null 2>&1 && health=yes
  python3 - "$out" <<PYEOF
import json, sys
res_path = sys.argv[1]
res = json.load(open(res_path))
start_ms = res["started_at_unix_ms"]
t_stop, t_ready = $t_stop, $t_ready
stop_off = (t_stop - start_ms) / 1000.0
ready_off_ms = t_ready - start_ms
tl = res["timeline"]
during = [a for a in tl if stop_off * 1000 <= a[0] <= ready_off_ms]
by = {}
for a in during:
    by[str(a[1])] = by.get(str(a[1]), 0) + 1
after = [a[0] for a in tl if a[0] > ready_off_ms and a[1] == 201]
res["injection"] = {
    "type": "postgres_stop_start",
    "pg_stop_at_offset_s": round(stop_off, 2),
    "pg_ready_at_offset_s": round(ready_off_ms / 1000.0, 2),
    "outage_s": round((t_ready - t_stop) / 1000.0, 2),
    "attempts_during_outage_by_status": by,
    "first_success_after_pg_ready_ms": (min(after) - ready_off_ms) if after else None,
    "service_process_survived": "$alive" == "yes",
    "healthz_after_recovery": "$health" == "yes",
    "consistency_check": "taken ~3s after pg_isready, while the loadgen was still running and admitted sessions were still held",
    "session_rows_by_node_at_check": "$rows",
    "stats_used_by_node_at_check": "$used",
}
json.dump(res, open(res_path, "w"), indent=2)
print("dbkill-$mode: outage %.1fs, first success after ready: %s ms" %
      (res["injection"]["outage_s"], res["injection"]["first_success_after_pg_ready_ms"]))
PYEOF
  stop_service
}

failover() { # failure injection B: node-a capacity -> 0 mid-herd
  start_service hardened
  local out="$RESULTS/failover-nodedrop-hardened.json"
  "$BIN/loadgen" -target "$TARGET" -scenario herd-failover \
    -clients 1200 -deadline 45s -out "$out" "${ENVFLAGS[@]}" &
  local lg=$!
  sleep 5
  local t_drop; t_drop=$(date +%s%3N)
  $PSQL -d breakwater -c "UPDATE nodes SET capacity=0 WHERE id='node-a'" >/dev/null
  wait $lg
  python3 - "$out" "$t_drop" <<'PYEOF'
import json, sys
res = json.load(open(sys.argv[1]))
drop_off = (int(sys.argv[2]) - res["started_at_unix_ms"]) / 1000.0
res["injection"] = {
    "type": "node_capacity_to_zero",
    "node": "node-a",
    "dropped_at_offset_s": round(drop_off, 2),
    "note": "clients fail over on sustained refusal (>=6 refusals over >=4s), so failover begins around the drop and becomes total after it",
}
json.dump(res, open(sys.argv[1], "w"), indent=2)
print("failover: node-a dropped at %.1fs" % drop_off)
PYEOF
  stop_service
}

smoke() {
  for mode in baseline hardened; do
    start_service "$mode"
    "$BIN/loadgen" -target "$TARGET" -scenario herd -clients 400 \
      -out "/tmp/bw-logs/smoke-herd-$mode.json" "${ENVFLAGS[@]}"
    stop_service
  done
}

case "${1:-}" in
  matrix) matrix ;;
  dbkill) dbkill baseline; dbkill hardened ;;
  failover) failover ;;
  smoke) smoke ;;
  *) echo "usage: $0 matrix|dbkill|failover|smoke"; exit 2 ;;
esac
echo "run-stage2: $1 done"
