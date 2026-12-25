#!/usr/bin/env bash
# The whole benchmark job, on a running stack (docker compose up): TPC-H data and Iceberg tables,
# credential checks, per-user grants and the timed runs for the Spark engines, the same for
# Sail, then REPORT.md (scripts/report.sh). Terraform runs this; you can run it yourself too.
#   SF (10)  RUNS (5)  WARMUP (1)  SAIL (true)  RESULTS_DIR (my-results, git-ignored)
#   PERF (spark-vended spark-vended-ansioff comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff)
#   CONNECT (false): also run everything through Spark Connect servers (bench/run-connect.sh)
#   BENCH_CPUS (8)  BENCH_MEMORY (12g): size of the engine container
set -euo pipefail
cd "$(dirname "$0")/.."
SF="${SF:-10}"; RUNS="${RUNS:-5}"; WARMUP="${WARMUP:-1}"; SAIL="${SAIL:-true}"; CONNECT="${CONNECT:-false}"
PERF="${PERF:-spark-vended spark-vended-ansioff comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff}"
run() { docker compose --profile bench run --rm "$@"; }
export RESULTS_DIR="${RESULTS_DIR:-my-results}"; mkdir -p "$RESULTS_DIR/raw"
echo "== spark engines: SF $SF, $WARMUP warm-up + $RUNS timed runs per query, into $RESULTS_DIR/"
run -e SF="$SF" -e WARMUP="$WARMUP" -e RUNS="$RUNS" -e PERF="$PERF" spark bash /bench/run.sh
if [ "$SAIL" = true ]; then
  echo "== sail"
  run -e WARMUP="$WARMUP" -e RUNS="$RUNS" sail bash /bench/run-sail.sh
fi
if [ "$CONNECT" = true ]; then
  echo "== through Spark Connect"
  run -e WARMUP="$WARMUP" -e RUNS="$RUNS" -e PERF="$PERF" spark bash /bench/run-connect.sh
  if [ "$SAIL" = true ]; then
    run -e WARMUP="$WARMUP" -e RUNS="$RUNS" -e STEPS="grants perf" -e OUT=/results/raw/connect sail bash /bench/run-sail.sh
  fi
fi
[ "${REPORT:-true}" = true ] && scripts/report.sh
