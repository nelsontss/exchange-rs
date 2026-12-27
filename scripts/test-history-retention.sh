#!/usr/bin/env bash
# Run only against an isolated, short-lived PostgreSQL database.
set -euo pipefail
cd "$(dirname "$0")/.."
export POSTGRES_PASSWORD
POSTGRES_PASSWORD=$(openssl rand -hex 24)
db=$(docker run --rm -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD postgres:17-alpine)
trap 'docker stop -t 2 "$db" >/dev/null' EXIT
for attempt in {1..30}; do
  if docker exec "$db" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then
    break
  fi
  sleep 1
done
address=$(docker port "$db" 5432/tcp)
export PRIVATE_HISTORY_TEST_DATABASE_URL="postgres://postgres:$POSTGRES_PASSWORD@$address/postgres"
cargo test -p private-market-data --lib retention_survives_migration_restart_and_replay -- --ignored
export MARKET_HISTORY_TEST_DATABASE_URL="$PRIVATE_HISTORY_TEST_DATABASE_URL"
cargo test -p market-data --lib candle_retention_and_replay -- --ignored
