#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."
export BRIDGE_PORT=8127
project="wa-compare-$$"
network="${project}_default"
temp_dir=$(mktemp -d)
ruwa_pid=
if [[ "${1:-}" == "--callbacks" ]]; then
  export BENCH_CALLBACK_SECRET=local-benchmark-callback-signing-key
fi
compose=(docker compose -p "$project" -f compose.yaml -f benchmarks/compose.cpu.yaml -f benchmarks/head-to-head/compose.yaml)

cleanup() {
  if [[ -n "$ruwa_pid" ]]; then
    kill "$ruwa_pid" 2>/dev/null || true
    wait "$ruwa_pid" 2>/dev/null || true
  fi
  docker unpause "$project-waxum" "$project-sink" >/dev/null 2>&1 || true
  docker rm -f "$project-waxum" "$project-sink" >/dev/null 2>&1 || true
  "${compose[@]}" down --volumes >&2 || true
  rm -rf -- "$temp_dir"
}
trap cleanup EXIT

await_http() {
  for ((attempt = 0; attempt < 40; attempt++)); do
    if curl --max-time 2 -fsS "$1" >/dev/null 2>&1; then return; fi
    sleep 0.5
  done
  echo "Service did not start at $1" >&2
  return 1
}

start_bridge() {
  local build_flag=--build
  if [[ -n "${BENCH_BRIDGE_IMAGE:-}" ]]; then build_flag=--no-build; fi
  "${compose[@]}" up -d "$build_flag" db bridge >&2
  await_http http://127.0.0.1:8127/ready
}

start_waxum() {
  local database=$1
  docker run -d --name "$project-waxum" --network "$network" --cpuset-cpus 0-3 \
    -p 127.0.0.1:8130:3451 -v "$temp_dir/waxum:/opt/waxum:ro" \
    -e SUPERADMIN_TOKEN=local-benchmark-admin -e JWT_SECRET=local-benchmark-jwt-secret \
    -e "DATABASE_URL=postgres://bridge:local-dev@db:5432/$database" -e WHATSAPP_STORAGE_PATH=/tmp/waxum-sessions \
    -e WAXUM_PRIVATE_WEBHOOK_CIDRS="$WAXUM_CALLBACK_HOST/32" -e RUST_LOG=warn \
    ubuntu:26.04 /opt/waxum >&2
  await_http http://127.0.0.1:8130/health
}

run_case() {
  local target=$1 rate=$2 seconds=$3 run_id
  run_id="measure-$rate-$seconds-$(date +%s)"
  taskset -c 0-3 node scripts/benchmark-compare.mjs "$target" "$rate" "$seconds" "$run_id"
}

reset_bridge() {
  "${compose[@]}" stop bridge >&2
  # This database belongs to the disposable benchmark Compose project.
  "${compose[@]}" exec -T db psql -U bridge -d bridge -v ON_ERROR_STOP=1 \
    -c "TRUNCATE TABLE jobs, identities CASCADE" >&2
  "${compose[@]}" exec -T db psql -U bridge -d bridge -v ON_ERROR_STOP=1 >&2 <<'SQL'
SELECT 'TRUNCATE TABLE webhook_inbox' WHERE to_regclass('webhook_inbox') IS NOT NULL
\gexec
SQL
  "${compose[@]}" start bridge >&2
  await_http http://127.0.0.1:8127/ready
}

if [[ "${1:-}" == "--bridge-only" ]]; then
  start_bridge
  run_case bridge 1000 15
  run_case bridge 2500 8
  reset_bridge
  run_case bridge 1000 15
  run_case bridge 5000 8
  exit
fi

# Check exact upstream release assets before executing them.
if [[ -n "${BENCH_ASSET_DIR:-}" ]]; then
  cp "$BENCH_ASSET_DIR/ruwa-linux-x64" "$BENCH_ASSET_DIR/waxum-0.20.0-linux-amd64.tar.gz" "$temp_dir/"
else
  gh release download v0.4.0 -R oqva-digital/ruwa -p ruwa-linux-x64 -D "$temp_dir"
  gh release download v0.20.0 -R imtaqin/waxum -p waxum-0.20.0-linux-amd64.tar.gz -D "$temp_dir"
fi
(
  cd "$temp_dir"
  sha256sum -c >&2 <<'CHECKSUMS'
ce3632003e35c13d27ed24fcc6303b4a9d7eda0ccca9a2b19ca964dd5d6b49b2  ruwa-linux-x64
a042ad1e4d082dc27be610c7f85fde691c7bc188097b56a05b56b7e776f553b8  waxum-0.20.0-linux-amd64.tar.gz
CHECKSUMS
  chmod +x ruwa-linux-x64
  tar -xzf waxum-0.20.0-linux-amd64.tar.gz waxum
)

"${compose[@]}" build inventory >&2
start_bridge
"${compose[@]}" exec -T db createdb -U bridge ruwa
"${compose[@]}" exec -T db createdb -U bridge waxum

RUWA_BIND=127.0.0.1:8129 RUWA_API_TOKEN=local-benchmark-admin \
  RUWA_STORE=postgres://bridge:local-dev@127.0.0.1:8128/ruwa RUST_LOG=warn \
  taskset -c 0-3 "$temp_dir/ruwa-linux-x64" >"$temp_dir/ruwa.log" 2>&1 &
ruwa_pid=$!

docker run -d --name "$project-sink" --network "$network" --cpuset-cpus 0-3 \
  -p 127.0.0.1:8131:8131 -e BENCH_CALLBACK_SECRET -v "$PWD/scripts/benchmark-callback.mjs:/opt/sink.mjs:ro" \
  fast-whatsapp-demo:local node /opt/sink.mjs >&2
WAXUM_CALLBACK_HOST=$(docker inspect "$project-sink" --format "{{(index .NetworkSettings.Networks \"$network\").IPAddress}}")
export WAXUM_CALLBACK_HOST

if [[ "${1:-}" != "--callbacks" ]]; then start_waxum waxum; fi

await_http http://127.0.0.1:8127/ready
await_http http://127.0.0.1:8129/health
await_http http://127.0.0.1:8131/counts

if [[ "${1:-}" == "--smoke" ]]; then
  for target in bridge ruwa waxum; do run_case "$target" 100 2; done
  exit
fi

if [[ "${1:-}" == "--callbacks" ]]; then
  "${compose[@]}" exec -T -e APP_API_KEY=local-benchmark-api-key-1234 \
    -e APP_CALLBACK_SECRET="$BENCH_CALLBACK_SECRET" bridge whatsapp-bridge app ensure \
    benchmark "http://$WAXUM_CALLBACK_HOST:8131/events" >&2
  sequence=0
  for rate in ${BENCH_CALLBACK_RATES:-1000 5000 10000 15000 20000}; do
    reset_bridge
    "${compose[@]}" exec -T db psql -U bridge -d bridge -v ON_ERROR_STOP=1 >&2 < benchmarks/head-to-head/callback-fixture.sql
    "${compose[@]}" exec -T db psql -U bridge -d bridge -v ON_ERROR_STOP=1 -c "ANALYZE" >&2
    run_case bridge "$rate" 8
    "${compose[@]}" stop bridge >&2
    if [[ -z "${BENCH_SKIP_WAXUM:-}" ]]; then
      # Isolate retries and the callback circuit breaker from earlier rates.
      sequence=$((sequence + 1))
      waxum_db="waxum_callback_$sequence"
      "${compose[@]}" exec -T db createdb -U bridge "$waxum_db"
      start_waxum "$waxum_db"
      run_case waxum "$rate" 8
      docker rm -f "$project-waxum" >&2
    fi
  done
  exit
fi

if [[ "${1:-}" == "--waxum" ]]; then
  for rate in 1000 5000 10000 15000; do
    reset_bridge
    docker pause "$project-waxum" "$project-sink" >&2
    run_case bridge "$rate" 8
    "${compose[@]}" stop bridge >&2
    docker unpause "$project-waxum" "$project-sink" >&2
    run_case waxum "$rate" 8
  done
  exit
fi

for target in bridge ruwa waxum; do run_case "$target" 1000 15; done
run_case waxum 2500 8
run_case bridge 2500 8

# Keep the bridge's unprocessed jobs from consuming resources during the other runs.
"${compose[@]}" stop bridge >&2
run_case ruwa 2500 8
run_case waxum 5000 8
run_case ruwa 5000 8
run_case waxum 1000 15
run_case ruwa 1000 15

reset_bridge
run_case bridge 1000 15
run_case bridge 5000 8
