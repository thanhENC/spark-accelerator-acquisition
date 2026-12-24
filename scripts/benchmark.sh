#!/usr/bin/env bash
# The whole benchmark job, on a running stack (docker compose up): TPC-H data and Iceberg tables,
# credential checks, per-user grants and the timed runs for the Spark engines, the same for
# Sail, then results/REPORT.md (scripts/report.sh). Terraform runs this; you can run it yourself too.
#   SF (10)  RUNS (2)  PERF (spark-vended comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff)  SAIL (true)
set -euo pipefail
cd "$(dirname "$0")/.."
SF="${SF:-10}"; RUNS="${RUNS:-2}"; SAIL="${SAIL:-true}"
PERF="${PERF:-spark-vended comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff}"
run() { docker compose --profile bench run --rm "$@"; }
mkdir -p results/raw
echo "== spark engines: SF $SF, $RUNS runs per query"
run -e SF="$SF" -e RUNS="$RUNS" -e PERF="$PERF" spark bash /bench/run.sh
if [ "$SAIL" = true ]; then
  echo "== sail"
  run -e RUNS="$RUNS" sail bash /bench/run-sail.sh
fi
[ "${REPORT:-true}" = true ] && scripts/report.sh
