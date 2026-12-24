#!/usr/bin/env bash
# The timed queries and the grant tests on Kubernetes, after scripts/benchmark.sh has loaded the
# tables. A k3d cluster (k3s in Docker) joins the lab's network; each run is a driver pod with
# executor pods, one per node. Needs k3d and python3. Sail is not included.
#   k8s/run.sh        run it, then remove the cluster (KEEP=true keeps it)
#   k8s/run.sh down   remove the cluster
#
#   RUNS (3)  WARMUP (1)  RESULTS_DIR (my-results)  QUERIES (all)  RUN_TIMEOUT (7200 s per run)
#   PERF (spark-vended comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff)
#   EXECUTORS (2)  EXECUTOR_CORES (4)  HEAP_PLAIN (3g)  HEAP_NATIVE (1536m)  OFFHEAP (2g)  OVERHEAD (1g)
set -euo pipefail
cd "$(dirname "$0")/.."
CLUSTER="${CLUSTER:-saa}"
down() { k3d cluster delete "$CLUSTER"; }
[ "${1:-}" = down ] && { down; exit; }

RUNS="${RUNS:-3}"; WARMUP="${WARMUP:-1}"; QUERIES="${QUERIES:-}"; RUN_TIMEOUT="${RUN_TIMEOUT:-7200}"
PERF="${PERF:-spark-vended comet-vended-bridge gluten-vended-sparkwrite gluten-static-ansioff}"
export EXECUTORS="${EXECUTORS:-2}" EXECUTOR_CORES="${EXECUTOR_CORES:-4}" OVERHEAD="${OVERHEAD:-1g}"
export HEAP_PLAIN="${HEAP_PLAIN:-3g}" HEAP_NATIVE="${HEAP_NATIVE:-1536m}" OFFHEAP="${OFFHEAP:-2g}"
export RESULTS_DIR="${RESULTS_DIR:-my-results}"
OUT="$RESULTS_DIR/raw/k8s"
command -v k3d > /dev/null || { echo "k3d is not installed: https://k3d.io" >&2; exit 1; }
[ -n "$(docker compose ps -q --status running lakekeeper)" ] || { echo "the lab is not running: run scripts/benchmark.sh first" >&2; exit 1; }

compose_json="$(docker compose --profile bench config --format json)"
get() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)" <<< "$compose_json"; }
network="$(get 'd["networks"]["default"]["name"]')"
data="$(get 'd["volumes"]["data"]["name"]')"
image="$(get 'd["services"]["spark"]["image"]')"
kubectl() { docker exec -i "k3d-$CLUSTER-server-0" kubectl "$@"; }

# label -> bench.py flags: the same table as the Docker run
eval "$(sed -n '/^flags() {/,/^}/p' bench/run.sh)"

if ! k3d cluster list "$CLUSTER" > /dev/null 2>&1; then
  echo "== cluster: 1 server + $((EXECUTORS - 1)) agent nodes on network $network"
  k3d cluster create "$CLUSTER" --servers 1 --agents "$((EXECUTORS - 1))" --network "$network" --no-lb \
    --api-port 127.0.0.1:6550 --kubeconfig-update-default=false --kubeconfig-switch-context=false \
    --k3s-arg '--disable=traefik,servicelb,metrics-server@server:*' \
    --volume "$PWD/bench:/lab/bench@all" --volume "$PWD/k8s:/lab/k8s@all" --volume "$data:/lab/data@all" --wait
  echo "== image into the cluster (a few minutes)"
  k3d image import "$image" --cluster "$CLUSTER"
fi
[ "${KEEP:-false}" = true ] || trap down EXIT
kubectl apply -f - < k8s/setup.yaml > /dev/null

mkdir -p "$OUT"
kubectl version -o json | python3 -c "
import json, sys
print(json.dumps({'kubernetes': json.load(sys.stdin)['serverVersion']['gitVersion'], 'nodes': $EXECUTORS,
                  'executors': $EXECUTORS, 'executor_cores': $EXECUTOR_CORES}))" > "$OUT/cluster.json"

one() {  # one <pod> <label> <file> <bench.py args...>
  local pod=$1 label=$2 file=$3 log="$RESULTS_DIR/raw/k8s/$1.log" phase; shift 3
  kubectl delete pod "$pod" --ignore-not-found > /dev/null
  python3 k8s/driver.py "$pod" "$label" "$@" <<< "$compose_json" | kubectl apply -f - > /dev/null
  for _ in $(seq 1 120); do
    phase="$(kubectl get pod "$pod" -o 'jsonpath={.status.phase}')"; [ "$phase" = Pending ] || break; sleep 1
  done
  timeout "$RUN_TIMEOUT" docker exec "k3d-$CLUSTER-server-0" kubectl logs -f "$pod" 2>&1 | tee "$log" \
    | { grep --line-buffered -E '^(RESULT|WRITE|SUMMARY|GRANT) ' || true; } | sed -u 's/^[A-Z]* //' | tee -a "$file" | cut -c1-200 || true
  for _ in $(seq 1 30); do
    phase="$(kubectl get pod "$pod" -o 'jsonpath={.status.phase}')"; [ "$phase" = Running ] || break; sleep 1
  done
  [ "$phase" = Succeeded ] || { echo "{\"label\": \"$label\", \"crashed\": true}" >> "$file"; echo "$pod: $phase"; tail -5 "$log"; }
  kubectl delete pod "$pod" --ignore-not-found > /dev/null
}

rm -f "$OUT/grants.jsonl"
for l in $PERF; do
  for id in peter anna; do
    echo "== k8s grants $l as $id"
    # shellcheck disable=SC2046
    one "grants-$l-$id" "$l" "$OUT/grants.jsonl" grants $(flags "$l") --identity "$id"
  done
done
for l in $PERF; do
  echo "== k8s perf $l: $WARMUP warm-up + $RUNS timed runs"
  rm -f "$OUT/perf-$l.jsonl"
  # shellcheck disable=SC2046
  one "perf-$l" "$l" "$OUT/perf-$l.jsonl" run $(flags "$l") --warmup "$WARMUP" --runs "$RUNS" --write ${QUERIES:+--queries "$QUERIES"}
done
scripts/report.sh
