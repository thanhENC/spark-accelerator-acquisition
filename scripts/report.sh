#!/usr/bin/env bash
# results/raw/*.jsonl -> results/REPORT.md and lab-scores.json; results/scorecard.json -> SCORECARD.md.
# Safe to rerun.
set -euo pipefail
cd "$(dirname "$0")/.."
echo "== report"
docker compose --profile bench run --rm --no-deps --entrypoint python3 spark /bench/report.py /results > /dev/null
docker compose --profile bench run --rm --no-deps --entrypoint python3 spark /bench/scorecard.py
echo "== done: results/REPORT.md"
