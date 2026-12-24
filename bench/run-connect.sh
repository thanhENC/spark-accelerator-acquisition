#!/usr/bin/env bash
# Runs inside the spark container, after bench/run.sh has loaded the tables: the grant tests and the
# timed queries again, but through Spark Connect, the way a notebook uses Spark. Each run starts a
# Spark Connect server with the engine in it and the same settings as bench/run.sh; the client is the
# same Python script that talks to Sail (bench/run-sail.sh). As on a platform with one server per user,
# each identity gets its own server, logged in to the catalog as that user.
#   RUNS (5)  WARMUP (1)  STEPS ("grants perf")  QUERIES (all)  RUN_TIMEOUT (14400 s per run)
#   PERF ("spark-vended spark-vended-ansioff comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff")
#   HEAP_PLAIN (8g)  HEAP_NATIVE (3g)  BENCH_OFFHEAP (6g)
set -uo pipefail
RUNS="${RUNS:-5}"; WARMUP="${WARMUP:-1}"; STEPS="${STEPS:-grants perf}"; QUERIES="${QUERIES:-}"
PERF="${PERF:-spark-vended spark-vended-ansioff comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff}"
HEAP_PLAIN="${HEAP_PLAIN:-8g}"; HEAP_NATIVE="${HEAP_NATIVE:-3g}"; RUN_TIMEOUT="${RUN_TIMEOUT:-14400}"
OUT=/results/raw/connect; mkdir -p "$OUT" /data/logs
GLUTEN_JAR="$(ls /opt/gluten/gluten-velox-bundle-*.jar | head -1)"
B=/bench/bench.py
export PYTHONPATH="/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*-src.zip)"
export CONNECT_REMOTE=sc://localhost:15002

# label -> bench.py flags: the same table as the normal run
eval "$(sed -n '/^flags() {/,/^}/p' /bench/run.sh)"

SERVER_PID=
stop_server() {
  [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null && wait "$SERVER_PID" 2>/dev/null; SERVER_PID=
}
trap stop_server EXIT
start_server() {  # start_server <label> <identity>
  stop_server
  local conf=/tmp/connect.conf log="/data/logs/connect-$1-$2.log" mem=(--driver-memory "$HEAP_NATIVE")
  case $1 in spark-*) mem=(--driver-memory "$HEAP_PLAIN") ;; gluten-*) mem+=(--driver-class-path "$GLUTEN_JAR") ;; esac
  # The file holds this identity's catalog login (and the static key, in static runs): owner only.
  # shellcheck disable=SC2046
  (umask 077; python3 "$B" connect-conf $(flags "$1") --identity "$2" > "$conf") || return 1
  /opt/spark/bin/spark-submit --class org.apache.spark.sql.connect.service.SparkConnectServer --name "connect-$1" \
    --properties-file "$conf" --conf spark.driver.extraJavaOptions=-Dlog4j.rootLogger=WARN "${mem[@]}" > "$log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 90); do
    python3 -c "import socket; socket.create_connection(('127.0.0.1', 15002), 1)" 2>/dev/null && return
    kill -0 "$SERVER_PID" 2>/dev/null || break
    sleep 1
  done
  echo "the Connect server did not start"; tail -5 "$log"; return 1
}
crashed() { echo "{\"label\": \"$1\", \"crashed\": true}" >> "$2"; }
one() {  # one <label> <file> <line prefix> <bench.py args...>
  local label=$1 file=$2 prefix=$3; shift 3
  # shellcheck disable=SC2046
  timeout "${LIMIT:-$RUN_TIMEOUT}" bash -c '
    # The client retries a dead server for minutes per query: stop it as soon as the server is gone.
    server=$1; shift
    python3 "$@" & client=$!
    while kill -0 "$client" 2>/dev/null; do
      kill -0 "$server" 2>/dev/null || { echo "the Connect server died" >&2; kill "$client"; break; }
      sleep 1
    done
    wait "$client"' _ "$SERVER_PID" "$B" "$@" $(flags "$label") --label "$label" 2>>/data/logs/connect-client.log \
    | grep --line-buffered -E "^($prefix) " | sed -u 's/^[A-Z]* //' | tee -a "$file" | cut -c1-220
  [ "${PIPESTATUS[0]}" = 0 ] || { crashed "$label" "$file"; tail -5 /data/logs/connect-client.log; }
}

for step in $STEPS; do case $step in
  grants)
    rm -f "$OUT/grants.jsonl"
    for l in $PERF; do [ "$l" = spark-vended-ansioff ] && continue; for id in peter anna; do
      echo "=== connect grants $l as $id"
      if start_server "$l" "$id"; then LIMIT=900 one "$l" "$OUT/grants.jsonl" GRANT grants --identity "$id"
      else crashed "$l" "$OUT/grants.jsonl"; fi
    done; done ;;
  perf)
    for l in $PERF; do
      echo "=== connect perf $l"
      rm -f "$OUT/perf-$l.jsonl"
      if start_server "$l" pipeline; then
        one "$l" "$OUT/perf-$l.jsonl" "RESULT|WRITE|SUMMARY" run --warmup "$WARMUP" --runs "$RUNS" --write ${QUERIES:+--queries "$QUERIES"}
      else crashed "$l" "$OUT/perf-$l.jsonl"; fi
    done ;;
  *) echo "unknown step $step"; exit 1 ;;
esac; done
stop_server; echo "=== done"
