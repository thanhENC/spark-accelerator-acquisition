#!/usr/bin/env bash
# <results dir>/raw/*.jsonl -> REPORT.md and lab-scores.json. Safe to rerun.
# The scorecard is judgement, not output: SCORECARD.md is only written where a scorecard.json with
# the scores exists. The published one is in results/; copy it to your own directory to start from it.
#   RESULTS_DIR (my-results)
set -euo pipefail
cd "$(dirname "$0")/.."
export RESULTS_DIR="${RESULTS_DIR:-my-results}"
echo "== report"
docker compose --profile bench run --rm --no-deps --entrypoint python3 spark /bench/report.py /results > /dev/null
if [ -f "$RESULTS_DIR/scorecard.json" ]; then
  docker compose --profile bench run --rm --no-deps --entrypoint python3 spark /bench/scorecard.py /results
fi
echo "== done: $RESULTS_DIR/REPORT.md"
