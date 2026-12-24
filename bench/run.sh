#!/usr/bin/env bash
# Runs inside the spark container: data, Iceberg tables, credential checks, then the benchmark.
#   SF (10)  RUNS (5)  WARMUP (1)  STEPS ("gen load checks grants perf")
#   PERF ("spark-vended spark-vended-ansioff comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff")
#   HEAP_PLAIN (8g)  HEAP_NATIVE (3g)  BENCH_OFFHEAP (6g)  RUN_TIMEOUT (14400 s per run)
set -uo pipefail
SF="${SF:-10}"; RUNS="${RUNS:-5}"; WARMUP="${WARMUP:-1}"; STEPS="${STEPS:-gen load checks grants perf}"
PERF="${PERF:-spark-vended spark-vended-ansioff comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff}"
HEAP_PLAIN="${HEAP_PLAIN:-8g}"; HEAP_NATIVE="${HEAP_NATIVE:-3g}"; RUN_TIMEOUT="${RUN_TIMEOUT:-14400}"
OUT=/results/raw; mkdir -p "$OUT" /data/logs
GLUTEN_JAR="$(ls /opt/gluten/gluten-velox-bundle-*.jar | head -1)"
B=/bench/bench.py
submit() { /opt/spark/bin/spark-submit --conf spark.driver.extraJavaOptions=-Dlog4j.rootLogger=WARN "$@"; }

# label -> bench.py run flags
flags() {
  case $1 in
    spark-vended)               echo "--engine spark --creds vended" ;;
    spark-vended-ansioff)       echo "--engine spark --creds vended --no-ansi" ;;
    comet-vended-bridge)        echo "--engine comet --creds vended --bridge" ;;
    comet-vended)               echo "--engine comet --creds vended" ;;
    comet-static)               echo "--engine comet --creds static" ;;
    gluten-vended)              echo "--engine gluten --creds vended" ;;
    gluten-vended-ansioff)      echo "--engine gluten --creds vended --no-ansi" ;;
    gluten-vended-sparkwrite)   echo "--engine gluten --creds vended --no-ansi --no-native-write" ;;
    gluten-static)              echo "--engine gluten --creds static" ;;
    gluten-static-ansioff)      echo "--engine gluten --creds static --no-ansi" ;;
    *) echo "unknown run $1" >&2; return 1 ;;
  esac
}
one() {  # one() <label> <file> <extra bench.py args...>
  local label=$1 file=$2; shift 2
  local mem=(--driver-memory "$HEAP_NATIVE")
  case $label in spark-*) mem=(--driver-memory "$HEAP_PLAIN") ;; gluten-*) mem+=(--driver-class-path "$GLUTEN_JAR") ;; esac
  echo "=== $label $*"
  timeout "$RUN_TIMEOUT" /opt/spark/bin/spark-submit --conf spark.driver.extraJavaOptions=-Dlog4j.rootLogger=WARN \
    "${mem[@]}" "$B" run $(flags "$label") --label "$label" "$@" 2>"/data/logs/$label-$(basename "$file" .jsonl).log" \
    | grep --line-buffered -E '^(RESULT|WRITE|SUMMARY) ' | sed -u 's/^[A-Z]* //' | tee -a "$file" | cut -c1-220
  [ "${PIPESTATUS[0]}" = 0 ] || { echo "{\"label\": \"$label\", \"crashed\": true}" >> "$file"; tail -5 "/data/logs/$label-$(basename "$file" .jsonl).log"; }
}

python3 /bench/machine.py > "$OUT/machine.json"
for step in $STEPS; do case $step in
  gen)  [ -f /data/gen.json ] && [ "$(python3 -c 'import json;print(json.load(open("/data/gen.json"))["sf"])')" = "$(python3 -c "print(float($SF))")" ] \
          && echo "=== gen: SF $SF already there" || { rm -rf /data/parquet; python3 "$B" gen --sf "$SF"; } ;;
  load) echo "=== load"; submit --driver-memory "$HEAP_PLAIN" "$B" load ;;
  checks)
    # Can each engine read and write the tables with only the catalog's vended credentials?
    rm -f "$OUT/checks.jsonl"
    for l in spark-vended comet-vended comet-vended-bridge gluten-vended gluten-vended-ansioff gluten-vended-sparkwrite gluten-static gluten-static-ansioff; do
      one "$l" "$OUT/checks.jsonl" --queries 1,3,6 --warmup 0 --runs 1 --write
    done ;;
  grants)
    # Per-user grants with each engine on, as on the platform: peter may read tpch and write
    # peter_ws, anna may do neither, and nobody may read the files around the catalog.
    rm -f "$OUT/grants.jsonl"
    for l in spark-vended comet-vended comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff; do
      for id in peter anna; do
        mem=(--driver-memory "$HEAP_NATIVE"); case $l in gluten-*) mem+=(--driver-class-path "$GLUTEN_JAR") ;; esac
        echo "=== grants $l as $id"
        timeout 900 /opt/spark/bin/spark-submit --conf spark.driver.extraJavaOptions=-Dlog4j.rootLogger=WARN "${mem[@]}" \
          "$B" grants $(flags "$l") --identity "$id" --label "$l" 2>"/data/logs/grants-$l-$id.log" \
          | grep --line-buffered '^GRANT ' | sed -u 's/^GRANT //' | tee -a "$OUT/grants.jsonl" | cut -c1-200
      done
    done ;;
  perf)
    for l in $PERF; do rm -f "$OUT/perf-$l.jsonl"; one "$l" "$OUT/perf-$l.jsonl" --warmup "$WARMUP" --runs "$RUNS" --write; done ;;
  *) echo "unknown step $step"; exit 1 ;;
esac; done
echo "=== done"
