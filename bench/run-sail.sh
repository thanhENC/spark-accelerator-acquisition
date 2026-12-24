#!/usr/bin/env bash
# Runs inside the sail container, after bench/run.sh has loaded the tables. Like a platform that
# runs one Spark Connect server per user, each identity gets its own Sail server, logged in to
# the catalog with that identity's token in a file. Sail re-reads the file on every request,
# so a loop here renews it, the way a session manager would.
#
# Storage: Sail 0.8.0 does not use the catalog's vended credentials (that is on Sail's main
# branch, not released), so it reads and writes with one static key from the environment.
# Set SAIL_VENDED=true to test a Sail build that has vended credentials.
#   RUNS (5)  WARMUP (1)  STEPS ("checks grants perf")  RUN_TIMEOUT (14400 s)  SAIL_VENDED (false)
#   OUT (/results/raw)
set -uo pipefail
RUNS="${RUNS:-5}"; WARMUP="${WARMUP:-1}"; STEPS="${STEPS:-checks grants perf}"; RUN_TIMEOUT="${RUN_TIMEOUT:-14400}"
SAIL_VENDED="${SAIL_VENDED:-false}"
OUT="${OUT:-/results/raw}"; mkdir -p "$OUT" /data/logs
B=/bench/bench.py
CAT='type="iceberg-rest", name="bench", uri="http://lakekeeper:8181/catalog", warehouse="bench"'
if [ "$SAIL_VENDED" = true ]; then
  LABEL=sail-vended; CREDS=vended; CAT="$CAT, access_delegation=\"vended-credentials\", vended_credentials=true"; STORAGE=()
else
  LABEL=sail-static; CREDS=static; STORAGE=(AWS_ACCESS_KEY_ID="$STATIC_S3_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$STATIC_S3_SECRET_KEY")
fi

start_sail() {  # start_sail <identity>
  stop_sail
  local tok="/tmp/token-$1"
  python3 "$B" token --identity "$1" > "$tok.new" && mv "$tok.new" "$tok" || return 1
  ( while sleep 1200; do python3 "$B" token --identity "$1" > "$tok.new" && mv "$tok.new" "$tok"; done ) &
  RENEW_PID=$!
  env "${STORAGE[@]}" SAIL_CATALOG__LIST="[{$CAT, bearer_access_token_file=\"$tok\"}]" \
    sail spark server --ip 127.0.0.1 --port 50051 > "/data/logs/sail-server-$1.log" 2>&1 &
  SAIL_PID=$!
  for _ in $(seq 1 60); do python3 -c "import socket; socket.create_connection(('127.0.0.1', 50051), 1)" 2>/dev/null && return; sleep 1; done
  echo "sail did not start"; tail -5 "/data/logs/sail-server-$1.log"; return 1
}
stop_sail() {
  [ -n "${RENEW_PID:-}" ] && kill "$RENEW_PID" 2>/dev/null; RENEW_PID=
  [ -n "${SAIL_PID:-}" ] && kill "$SAIL_PID" 2>/dev/null && wait "$SAIL_PID" 2>/dev/null; SAIL_PID=
}
drop_label() {  # drop this label's rows from a shared results file before a rerun
  python3 - "$1" "$LABEL" <<'PY'
import json, sys
p, label = sys.argv[1:]
try:
    rows = [l for l in open(p) if json.loads(l).get("label") != label]
except FileNotFoundError:
    rows = []
open(p, "w").writelines(rows)
PY
}
one() {  # one() <file> <prefix> <bench.py args...>
  local file=$1 prefix=$2; shift 2
  timeout "$RUN_TIMEOUT" python3 "$B" "$@" --engine sail --creds "$CREDS" --label "$LABEL" 2>>/data/logs/sail-client.log \
    | grep --line-buffered -E "^($prefix) " | sed -u 's/^[A-Z]* //' | tee -a "$file" | cut -c1-200
  [ "${PIPESTATUS[0]}" = 0 ] || { echo "{\"label\": \"$LABEL\", \"crashed\": true}" >> "$file"; tail -5 /data/logs/sail-client.log; }
}
echo "=== $(sail --version 2>/dev/null || echo sail) as $LABEL"
for step in $STEPS; do case $step in
  checks) start_sail pipeline && { drop_label "$OUT/checks.jsonl"; one "$OUT/checks.jsonl" "RESULT|WRITE|SUMMARY" run --queries 1,3,6 --warmup 0 --runs 1 --write; } ;;
  grants) drop_label "$OUT/grants.jsonl"
          for id in peter anna; do echo "=== grants $LABEL as $id"; start_sail "$id" && one "$OUT/grants.jsonl" GRANT grants --identity "$id"; done ;;
  perf)   start_sail pipeline && { rm -f "$OUT/perf-$LABEL.jsonl"; one "$OUT/perf-$LABEL.jsonl" "RESULT|WRITE|SUMMARY" run --warmup "$WARMUP" --runs "$RUNS" --write; } ;;
esac; done
stop_sail; echo "=== done"
