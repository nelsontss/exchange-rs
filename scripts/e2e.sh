#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PROJECT="${E2E_COMPOSE_PROJECT:-exchange-rs-e2e}"
WORK_DIR="$ROOT/.dev/e2e"
LOGS_DIR="$WORK_DIR/logs"

usage() {
  cat <<'EOF'
Usage: ./scripts/e2e.sh

Runs the full-stack E2E scenario against real engine-pod + order-gateway
binaries and Docker Compose Kafka/S3 services. Uses an isolated Compose
project and resets the E2E data directory on each run. Requires ports
9092, 4566, 55432 and the test app ports to be free.
EOF
}

if [[ "${1:-}" == "help" || "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
  exit 0
fi

if ! command -v docker >/dev/null 2>&1 || ! docker compose version >/dev/null 2>&1; then
  echo "error: Docker with Compose v2+ is required" >&2
  exit 1
fi

compose() {
  docker compose -p "$PROJECT" "$@"
}

rm -rf "$WORK_DIR"
mkdir -p "$LOGS_DIR"

compose down -v --remove-orphans >/dev/null 2>&1 || true

cleanup() {
  local status=$?
  if [[ $status -ne 0 ]]; then
    echo "E2E failed; logs are under $LOGS_DIR" >&2
    for log in "$LOGS_DIR"/*; do
      if [[ -f "$log" ]]; then
        echo "----- $log (tail) -----" >&2
        tail -50 "$log" >&2 || true
      fi
    done
  fi
  compose down -v --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

echo "Starting Kafka, S3 and Postgres for E2E..."
compose up -d --wait kafka s3 postgres
compose run --rm --no-deps kafka-init
compose run --rm --no-deps s3-init

echo "Building engine-pod, order-gateway, market-data, private-market-data, identity and market-simulator..."
cargo build --locked -p engine-pod -p order-gateway -p market-data -p private-market-data -p identity -p market-simulator

export E2E_BIN_DIR="$ROOT/target/debug"
export E2E_WORK_DIR="$WORK_DIR"
export E2E_KAFKA_BROKERS="${E2E_KAFKA_BROKERS:-127.0.0.1:9092}"
export E2E_S3_ENDPOINT="${E2E_S3_ENDPOINT:-http://127.0.0.1:4566}"
export E2E_POD_ADDR="${E2E_POD_ADDR:-127.0.0.1:50061}"
export E2E_GATEWAY_ADDR="${E2E_GATEWAY_ADDR:-127.0.0.1:18081}"
export E2E_DATABASE_URL="${E2E_DATABASE_URL:-postgres://exchange:exchange@127.0.0.1:55432/identity}"

echo "Running E2E tests..."
cargo test -p e2e-tests --tests -- --ignored --test-threads=1 --nocapture
