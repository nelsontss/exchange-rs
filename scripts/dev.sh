#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ENV_FILE="$ROOT/apps/engine-pod/dev.env"
GATEWAY_ENV_FILE="$ROOT/apps/order-gateway/dev.env"
MARKET_DATA_ENV_FILE="$ROOT/apps/market-data/dev.env"
PRIVATE_DATA_ENV_FILE="$ROOT/apps/private-market-data/dev.env"
IDENTITY_ENV_FILE="$ROOT/apps/identity/dev.env"
SIMULATOR_ENV_FILE="$ROOT/apps/market-simulator/dev.env"

usage() {
  cat <<'EOF'
Usage: ./scripts/dev.sh <command>

Commands:
  up          Start Kafka/S3/Postgres/Kafka UI, initialize topics/bucket, run engine-pod in foreground
  deps-up     Start dependencies and initialize topics/bucket
  pod         Run engine-pod via Cargo against local dependencies
  gateway     Run order-gateway via Cargo against the local pod
  market-data Run public market-data service via Cargo against local pod/Kafka
  private-data Run private market-data service via Cargo against local Kafka
  identity    Run identity provider service via Cargo against local Postgres
  simulator   Run synthetic market simulator bots via Cargo against local services
  ui          Run the Vite trading terminal with hot reload (npm ci in apps/exchange-ui first)
  topics      List Kafka topics
  logs        Follow dependency container logs
  down        Stop containers and keep data
  reset       Stop containers and wipe .dev/, Kafka, S3 and Postgres volumes

Host engine-pod defaults:
  ENGINE_POD_ADDR=127.0.0.1:50051
  ENGINE_POD_DATA_DIR=.dev/engine-pod/data
  ENGINE_POD_CHECKPOINT_URL=s3://exchange-checkpoints/engine-pod
  ENGINE_POD_KAFKA_BROKERS=127.0.0.1:9092
  AWS_ENDPOINT_URL_S3=http://127.0.0.1:4566

Host order-gateway defaults:
  ORDER_GATEWAY_ADDR=127.0.0.1:8081
  ORDER_GATEWAY_POD_URL=http://127.0.0.1:50051
  ORDER_GATEWAY_JWKS_URL=http://127.0.0.1:8084/.well-known/jwks.json
  ORDER_GATEWAY_JWT_ISSUER=http://127.0.0.1:8084
  ORDER_GATEWAY_SYMBOLS=BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001

Host market-data defaults:
  MARKET_DATA_ADDR=127.0.0.1:8082
  MARKET_DATA_ENGINE_URL=http://127.0.0.1:50051
  MARKET_DATA_KAFKA_BROKERS=127.0.0.1:9092
  MARKET_DATA_KAFKA_TOPIC=market.events
  MARKET_DATA_DATABASE_URL=postgres://exchange:exchange@127.0.0.1:55432/identity
  MARKET_DATA_HISTORY_GROUP_ID=market-data-history

Host identity defaults:
  IDENTITY_ADDR=127.0.0.1:8084
  IDENTITY_DATABASE_URL=postgres://exchange:exchange@127.0.0.1:55432/identity
  IDENTITY_ISSUER=http://127.0.0.1:8084

Host simulator defaults:
  MARKET_SIM_IDENTITY_URL=http://127.0.0.1:8084
  MARKET_SIM_GATEWAY_URL=http://127.0.0.1:8081
  MARKET_SIM_FEED_MODE=hybrid
  MARKET_SIM_MARKETS=BTC-USD:60000.00:0.01:0.0001,ETH-USD:3000.00:0.01:0.0001

Host private-data defaults:
  PRIVATE_DATA_ADDR=127.0.0.1:8083
  PRIVATE_DATA_KAFKA_BROKERS=127.0.0.1:9092
  PRIVATE_DATA_KAFKA_TOPIC=private.reports
  PRIVATE_DATA_DATABASE_URL=postgres://exchange:exchange@127.0.0.1:55432/identity
  PRIVATE_DATA_HISTORY_GROUP_ID=private-market-data-history
  PRIVATE_DATA_JWKS_URL=http://127.0.0.1:8084/.well-known/jwks.json
  PRIVATE_DATA_JWT_ISSUER=http://127.0.0.1:8084
EOF
}

require_docker() {
  if ! command -v docker >/dev/null 2>&1; then
    echo "error: docker is required for dependencies" >&2
    exit 1
  fi
  if ! docker compose version >/dev/null 2>&1; then
    echo "error: docker compose is required" >&2
    exit 1
  fi
}

load_env_defaults() {
  local file="$1"
  while IFS='=' read -r key value; do
    case "$key" in
      ''|\#*) continue ;;
    esac
    if ! printenv "$key" >/dev/null 2>&1; then
      export "$key=$value"
    fi
  done < "$file"
}

configure_host_pod_env() {
  load_env_defaults "$ENV_FILE"
  export ENGINE_POD_ADDR="${ENGINE_POD_ADDR:-127.0.0.1:50051}"
  export ENGINE_POD_DATA_DIR="${ENGINE_POD_DATA_DIR:-$ROOT/.dev/engine-pod/data}"
  export ENGINE_POD_CHECKPOINT_URL="${ENGINE_POD_CHECKPOINT_URL:-s3://exchange-checkpoints/engine-pod}"
  export ENGINE_POD_KAFKA_BROKERS="${ENGINE_POD_KAFKA_BROKERS:-127.0.0.1:9092}"
  export AWS_ENDPOINT_URL_S3="${AWS_ENDPOINT_URL_S3:-http://127.0.0.1:4566}"
  export AWS_ALLOW_HTTP="${AWS_ALLOW_HTTP:-true}"
}

configure_gateway_env() {
  load_env_defaults "$GATEWAY_ENV_FILE"
  export ORDER_GATEWAY_ADDR="${ORDER_GATEWAY_ADDR:-127.0.0.1:8081}"
  export ORDER_GATEWAY_POD_URL="${ORDER_GATEWAY_POD_URL:-http://127.0.0.1:50051}"
  export ORDER_GATEWAY_JWKS_URL="${ORDER_GATEWAY_JWKS_URL:-http://127.0.0.1:8084/.well-known/jwks.json}"
  export ORDER_GATEWAY_JWT_ISSUER="${ORDER_GATEWAY_JWT_ISSUER:-http://127.0.0.1:8084}"
  export ORDER_GATEWAY_JWT_AUDIENCE="${ORDER_GATEWAY_JWT_AUDIENCE:-exchange}"
  export ORDER_GATEWAY_SYMBOLS="${ORDER_GATEWAY_SYMBOLS:-BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001}"
}

configure_market_data_env() {
  load_env_defaults "$MARKET_DATA_ENV_FILE"
  export MARKET_DATA_ADDR="${MARKET_DATA_ADDR:-127.0.0.1:8082}"
  export MARKET_DATA_ENGINE_URL="${MARKET_DATA_ENGINE_URL:-http://127.0.0.1:50051}"
  export MARKET_DATA_KAFKA_BROKERS="${MARKET_DATA_KAFKA_BROKERS:-127.0.0.1:9092}"
  export MARKET_DATA_KAFKA_TOPIC="${MARKET_DATA_KAFKA_TOPIC:-market.events}"
  export MARKET_DATA_DATABASE_URL="${MARKET_DATA_DATABASE_URL:-postgres://exchange:exchange@127.0.0.1:55432/identity}"
  export MARKET_DATA_HISTORY_GROUP_ID="${MARKET_DATA_HISTORY_GROUP_ID:-market-data-history}"
  export MARKET_DATA_SYMBOLS="${MARKET_DATA_SYMBOLS:-BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001}"
}

configure_identity_env() {
  load_env_defaults "$IDENTITY_ENV_FILE"
  export IDENTITY_ADDR="${IDENTITY_ADDR:-127.0.0.1:8084}"
  export IDENTITY_DATABASE_URL="${IDENTITY_DATABASE_URL:-postgres://exchange:exchange@127.0.0.1:55432/identity}"
  export IDENTITY_ISSUER="${IDENTITY_ISSUER:-http://127.0.0.1:8084}"
  export IDENTITY_AUDIENCE="${IDENTITY_AUDIENCE:-exchange}"
}

configure_simulator_env() {
  load_env_defaults "$SIMULATOR_ENV_FILE"
  export MARKET_SIM_IDENTITY_URL="${MARKET_SIM_IDENTITY_URL:-http://127.0.0.1:8084}"
  export MARKET_SIM_GATEWAY_URL="${MARKET_SIM_GATEWAY_URL:-http://127.0.0.1:8081}"
  export MARKET_SIM_FEED_MODE="${MARKET_SIM_FEED_MODE:-hybrid}"
  export MARKET_SIM_MARKETS="${MARKET_SIM_MARKETS:-BTC-USD:60000.00:0.01:0.0001,ETH-USD:3000.00:0.01:0.0001}"
}

configure_private_data_env() {
  load_env_defaults "$PRIVATE_DATA_ENV_FILE"
  export PRIVATE_DATA_ADDR="${PRIVATE_DATA_ADDR:-127.0.0.1:8083}"
  export PRIVATE_DATA_KAFKA_BROKERS="${PRIVATE_DATA_KAFKA_BROKERS:-127.0.0.1:9092}"
  export PRIVATE_DATA_KAFKA_TOPIC="${PRIVATE_DATA_KAFKA_TOPIC:-private.reports}"
  export PRIVATE_DATA_DATABASE_URL="${PRIVATE_DATA_DATABASE_URL:-postgres://exchange:exchange@127.0.0.1:55432/identity}"
  export PRIVATE_DATA_HISTORY_GROUP_ID="${PRIVATE_DATA_HISTORY_GROUP_ID:-private-market-data-history}"
  export PRIVATE_DATA_SYMBOLS="${PRIVATE_DATA_SYMBOLS:-BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001}"
  export PRIVATE_DATA_JWKS_URL="${PRIVATE_DATA_JWKS_URL:-http://127.0.0.1:8084/.well-known/jwks.json}"
  export PRIVATE_DATA_JWT_ISSUER="${PRIVATE_DATA_JWT_ISSUER:-http://127.0.0.1:8084}"
  export PRIVATE_DATA_JWT_AUDIENCE="${PRIVATE_DATA_JWT_AUDIENCE:-exchange}"
}

deps_up() {
  require_docker
  docker compose up -d --wait kafka s3 postgres
  docker compose run --rm --no-deps kafka-init
  docker compose run --rm --no-deps s3-init
  docker compose up -d kafka-ui
}

command="${1:-}"
if [[ -z "$command" ]]; then
  usage
  exit 1
fi
shift

case "$command" in
  up)
    deps_up
    configure_host_pod_env
    echo
    echo "Dependencies ready:"
    echo "  Kafka:      127.0.0.1:9092"
    echo "  S3:         http://127.0.0.1:4566"
    echo "  Postgres:   postgres://exchange:exchange@127.0.0.1:55432/identity"
    echo "  Kafka UI:   http://127.0.0.1:8080"
    echo "  gRPC:       $ENGINE_POD_ADDR"
    echo "  State:      $ENGINE_POD_DATA_DIR"
    echo
    echo "Interact over gRPC (reflection enabled), e.g. with grpcurl/grpcui:"
    echo "  grpcurl -plaintext \$ENGINE_POD_ADDR list"
    echo "  grpcurl -plaintext -d '{\"request_id\":\"req-1\",\"participant\":\"dev\",\"symbol\":\"BTC-USD\",\"side\":\"SIDE_BUY\",\"price_ticks\":10050,\"quantity_lots\":10,\"time_in_force\":\"TIME_IN_FORCE_GTC\"}' \$ENGINE_POD_ADDR exchange.v1.SymbolService/SubmitOrder"
    echo "See docs/local-dev.md for details."
    echo
    exec cargo run -p engine-pod
    ;;
  deps-up)
    deps_up
    echo "Dependencies ready: Kafka 127.0.0.1:9092, S3 http://127.0.0.1:4566, Kafka UI http://127.0.0.1:8080"
    ;;
  pod)
    configure_host_pod_env
    exec cargo run -p engine-pod
    ;;
  gateway)
    configure_gateway_env
    exec cargo run -p order-gateway
    ;;
  market-data)
    configure_market_data_env
    exec cargo run -p market-data
    ;;
  private-data)
    configure_private_data_env
    exec cargo run -p private-market-data
    ;;
  identity)
    configure_identity_env
    exec cargo run -p identity
    ;;
  simulator)
    configure_simulator_env
    exec cargo run -p market-simulator
    ;;
  ui)
    exec npm --prefix apps/exchange-ui run dev -- "$@"
    ;;
  topics)
    require_docker
    docker compose exec kafka \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
    ;;
  logs)
    require_docker
    docker compose logs -f --tail=100 "$@"
    ;;
  down)
    require_docker
    docker compose --profile app down
    ;;
  reset)
    require_docker
    docker compose --profile app down -v --remove-orphans
    rm -rf "$ROOT/.dev"
    echo "Local dev state reset (.dev/, Kafka, S3 and Postgres volumes removed)."
    ;;
  help|-h|--help)
    usage
    ;;
  *)
    echo "error: unknown command '$command'" >&2
    echo >&2
    usage >&2
    exit 1
    ;;
esac
