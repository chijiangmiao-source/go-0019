#!/usr/bin/env bash
set -Eeuo pipefail

project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
smoke_dir="$(mktemp -d "${TMPDIR:-/tmp}/benzhi-rotation-smoke.XXXXXX")"
server_pid=""
smoke_port="${BENZHI_SMOKE_PORT:-18080}"

cleanup() {
  if [[ -n "$server_pid" ]] && kill -0 "$server_pid" 2>/dev/null; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  if [[ -d "$smoke_dir" ]]; then
    rm -r -- "$smoke_dir"
  fi
}
trap cleanup EXIT INT TERM

cd "$project_dir"
env GOCACHE="$smoke_dir/go-build" GOPROXY=off \
  go build -o "$smoke_dir/rotation-server" ./cmd/server

"$smoke_dir/rotation-server" \
  -address "127.0.0.1:$smoke_port" \
  -db "$smoke_dir/rotation.db" \
  -test-clock -initial-slot 1 >"$smoke_dir/server.log" 2>&1 &
server_pid=$!

health_response=""
for _ in {1..50}; do
  if health_response="$(curl --silent --show-error --fail "http://127.0.0.1:$smoke_port/healthz" 2>/dev/null)"; then
    break
  fi
  if ! kill -0 "$server_pid" 2>/dev/null; then
    sed -n '1,120p' "$smoke_dir/server.log" >&2
    exit 1
  fi
  sleep 0.1
done

[[ "$health_response" == *'"status":"ok"'* ]]
clock_response="$(curl --silent --show-error --fail \
  -X POST -H 'Content-Type: application/json' -d '{"slot":2}' \
  "http://127.0.0.1:$smoke_port/v1/admin/clock/advance")"
[[ "$clock_response" == *'"logical_slot":2'* ]]

kill "$server_pid"
wait "$server_pid"
server_pid=""

echo "benzhi smoke: health and logical-clock API passed"
