#!/usr/bin/env bash
# Checks this machine before anything starts: tools, CPU, memory, disk.
#   preflight.sh <cpus> <memory, e.g. 12g> <scale factor>
set -euo pipefail
cpus=$1; mem=${2%g}; sf=$3
fail() { echo "preflight: $*" >&2; exit 1; }
command -v docker >/dev/null || fail "docker is not installed"
docker info >/dev/null 2>&1 || fail "cannot reach the Docker daemon (is it running? is your user in the docker group?)"
docker compose version >/dev/null 2>&1 || fail "the Docker Compose plugin (docker compose) is missing"
have_cpu=$(nproc); have_mem=$(( $(awk '/MemAvailable/ {print $2}' /proc/meminfo) / 1024 / 1024 ))
have_disk=$(( $(df -Pk "$(docker info -f '{{.DockerRootDir}}')" | awk 'NR==2 {print $4}') / 1024 / 1024 ))
# the bench container + the catalog services (already counted as used when the stack is up)
if [ -n "$(docker compose ps -q --status running lakekeeper 2>/dev/null)" ]; then need_mem=$(( mem + 1 )); else need_mem=$(( mem + 3 )); fi
need_disk=$(( sf * 3 + 15 ))     # TPC-H parquet + Iceberg copy + images
echo "preflight: $have_cpu CPUs, ${have_mem} GB free memory, ${have_disk} GB free disk"
(( have_cpu >= cpus )) || fail "bench_cpus=$cpus but this machine has $have_cpu CPUs; lower bench_cpus"
(( have_mem >= need_mem )) || fail "need about ${need_mem} GB free memory for bench_memory=${mem}g; lower bench_memory"
(( have_disk >= need_disk )) || fail "need about ${need_disk} GB free disk for scale factor $sf"
echo "preflight: ok"
