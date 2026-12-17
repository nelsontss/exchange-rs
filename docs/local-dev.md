# Local development

Local dev boots `engine-pod` with Kafka, an S3-compatible checkpoint store,
Redis for gateway rate limits, and Kafka UI. Interaction is direct gRPC, or
REST through the order-gateway scaffold; WebSocket consumers are future apps.

## Prerequisites

- Rust toolchain (`stable`) and Cargo.
- Docker with Docker Compose v2+.

## Stack

`compose.yaml` defines:

| Service | Image / build | Local endpoint | Purpose |
| --- | --- | --- | --- |
| `kafka` | `apache/kafka:3.9.0` (KRaft, single node) | `127.0.0.1:9092` | Kafka topics (`engine.wal.commands`, `market.events`, `private.reports`) |
| `kafka-init` | `apache/kafka:3.9.0` | — | one-shot topic creation with `cleanup.policy=delete` |
| `s3` | `localstack/localstack:4.4` | `http://127.0.0.1:4566` | S3-compatible checkpoint objects |
| `s3-init` | `localstack/localstack:4.4` | — | one-shot bucket creation (`exchange-checkpoints`) |
| `redis` | `redis:7-alpine` | `127.0.0.1:6379` | shared gateway rate-limit store (GCRA/Lua) |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.2` | `http://127.0.0.1:8080` | topic/record browser |
| `engine-pod` | `apps/engine-pod/Dockerfile` (profile `app`) | `127.0.0.1:50051` | optional containerized pod |
| `order-gateway` | `cargo run -p order-gateway` via `dev.sh gateway` | `127.0.0.1:8081` | REST submit/cancel/health scaffold |

The pod uses the real Kafka producer/consumer client paths (`acks=all`,
idempotent producer, topic retention/fallback) and the S3 API through
`object_store`; only the deployments are single-node local containers.

## Quickstart

Start dependencies and run the pod via Cargo in one terminal:

```sh
./scripts/dev.sh up
```

In another terminal, interact with the pod over gRPC; see
[Interacting over gRPC](#interacting-over-grpc) below.

Other lifecycle commands:

```sh
./scripts/dev.sh deps-up    # Kafka, S3, Redis, Kafka UI, topics/bucket only
./scripts/dev.sh pod        # pod via Cargo against running dependencies
./scripts/dev.sh gateway    # order-gateway REST scaffold via Cargo against local pod
./scripts/dev.sh topics     # list Kafka topics
./scripts/dev.sh logs       # follow dependency logs
./scripts/dev.sh down       # stop containers, keep volumes
./scripts/dev.sh reset      # stop containers and wipe .dev + Kafka/S3 volumes
```

## REST order gateway

In another terminal, run the gateway against the local pod:

```sh
./scripts/dev.sh gateway
```

Then submit/cancel with `curl`:

```sh
curl -sS -X POST http://127.0.0.1:8081/v1/orders \
  -H 'content-type: application/json' \
  -H 'x-participant-id: acct-1' \
  -d '{
    "request_id": "req-001",
    "symbol": "BTC-USD",
    "side": "buy",
    "price": "100.50",
    "quantity": "1.5"
  }'

curl -sS -X POST http://127.0.0.1:8081/v1/orders/1/cancel \
  -H 'content-type: application/json' \
  -H 'x-participant-id: acct-1' \
  -d '{"request_id":"req-002","symbol":"BTC-USD"}'

curl -sS http://127.0.0.1:8081/v1/health
```

For now there is no OAuth: `x-participant-id` selects the participant, falling
back to `ORDER_GATEWAY_DEV_PARTICIPANT=dev`. Symbol tick/lot metadata is
temporary config in `apps/order-gateway/dev.env`; pod selection is a single
`ORDER_GATEWAY_POD_URL`. Cancel requests include `symbol` because order ids are
assigned per symbol. Successful submit/cancel responses contain order terms and
omit timestamps in this slice.

Submit/cancel are rate limited per participant through shared Redis (GCRA
middleware), so multiple gateway replicas enforce one combined quota. Defaults
and overrides live in `apps/order-gateway/dev.env`
(`ORDER_GATEWAY_RATE_LIMIT_PER_SECOND=50`, `BURST=100`, timeout `200ms`,
fail-open enabled). When Redis is unavailable, the gateway currently fails open
and logs a warning; `/v1/health` is not rate limited.

## What you can inspect

- **Kafka topics:** `http://127.0.0.1:8080` (Kafka UI). Records are binary
  protobuf/WAL frames, so keys and offsets are visible but payloads are raw
  bytes.
- **Public market events:** `market.events`, keyed by symbol.
- **Private reports:** `private.reports`, keyed by `participant:symbol`.
- **WAL frames:** `engine.wal.commands`, keyed by symbol.
- **Local WAL:** `.dev/engine-pod/data/<symbol>/wal/`.
- **Checkpoints:** bucket `exchange-checkpoints`, prefix `engine-pod/`, in the
  local S3 container. The host can inspect it through the S3 API at
  `http://127.0.0.1:4566` with dev credentials `test` / `test`; the Compose S3
  container also has `aws`/`awslocal` available.

## Interacting over gRPC

The pod registers gRPC server reflection, so `grpcurl`/`grpcui`/Postman work
without passing the proto file. Examples with `grpcurl`:

```sh
grpcurl -plaintext 127.0.0.1:50051 list

grpcurl -plaintext \
  -d '{
    "request_id": "req-001",
    "participant": "acct-1",
    "symbol": "BTC-USD",
    "side": "SIDE_BUY",
    "price_ticks": 10050,
    "quantity_lots": 10,
    "time_in_force": "TIME_IN_FORCE_GTC"
  }' \
  127.0.0.1:50051 exchange.v1.SymbolService/SubmitOrder

grpcurl -plaintext \
  -d '{
    "request_id": "req-002",
    "participant": "acct-1",
    "symbol": "BTC-USD",
    "order_id": "1"
  }' \
  127.0.0.1:50051 exchange.v1.SymbolService/CancelOrder
```

Wire values are internal integer ticks/lots; order ids come from accepted
responses. Business rejections are normal RPC responses (`rejected.code`);
malformed wire input is gRPC `INVALID_ARGUMENT`; a stopped/WAL-failed symbol is
`UNAVAILABLE`. `grpcui -plaintext 127.0.0.1:50051` opens a browser UI.

## Configuration

Shared pod defaults live in
[`apps/engine-pod/dev.env`](../apps/engine-pod/dev.env) and are loaded by
Compose's `engine-pod` service and by `scripts/dev.sh pod`. Gateway defaults
live in [`apps/order-gateway/dev.env`](../apps/order-gateway/dev.env) and are
loaded by `scripts/dev.sh gateway`. Caller environment variables override them.

Host-run pod defaults applied by `scripts/dev.sh`:

| Variable | Value |
| --- | --- |
| `ENGINE_POD_ADDR` | `127.0.0.1:50051` |
| `ENGINE_POD_SYMBOLS` | `BTC-USD,ETH-USD` |
| `ENGINE_POD_DATA_DIR` | `<repo>/.dev/engine-pod/data` |
| `ENGINE_POD_CHECKPOINT_URL` | `s3://exchange-checkpoints/engine-pod` |
| `ENGINE_POD_CHECKPOINT_INTERVAL` | `100` |
| `ENGINE_POD_KAFKA_BROKERS` | `127.0.0.1:9092` |
| `AWS_ENDPOINT_URL_S3` | `http://127.0.0.1:4566` |

Container-only overrides in Compose use service hostnames
(`kafka:29092`, `http://s3:4566`), `0.0.0.0:50051`, and a named data volume.

Host-run gateway defaults loaded from `apps/order-gateway/dev.env`:

| Variable | Value |
| --- | --- |
| `ORDER_GATEWAY_ADDR` | `127.0.0.1:8081` |
| `ORDER_GATEWAY_POD_URL` | `http://127.0.0.1:50051` |
| `ORDER_GATEWAY_DEV_PARTICIPANT` | `dev` |
| `ORDER_GATEWAY_SYMBOLS` | `BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001` |
| `ORDER_GATEWAY_RATE_LIMIT_REDIS_URL` | `redis://127.0.0.1:6379` |
| `ORDER_GATEWAY_RATE_LIMIT_PER_SECOND` | `50` |
| `ORDER_GATEWAY_RATE_LIMIT_BURST` | `100` |
| `ORDER_GATEWAY_RATE_LIMIT_TIMEOUT_MS` | `200` |
| `ORDER_GATEWAY_RATE_LIMIT_FAIL_OPEN` | `true` |

## Container parity mode

Run the pod as a container too (multi-stage build using
`apps/engine-pod/Dockerfile`):

```sh
docker compose --profile app up --build
```

Then interact from the host with `grpcurl`, `grpcui` or Postman against
`127.0.0.1:50051`. Use `docker compose --profile app logs -f engine-pod` for
pod logs. The container persists WAL in the `engine-pod-data` volume;
checkpoints still go to the S3 service. `docker compose --profile app down`
stops the stack; add `-v` (or run `./scripts/dev.sh reset`) to wipe volumes and
`.dev/`.

For faster iteration, keep using `./scripts/dev.sh pod` (host Cargo + cached
target directory) while dependencies remain in Compose.

## Testing recovery locally

**Local restart recovery:** stop the pod (Ctrl-C or compose stop), then run
`./scripts/dev.sh pod` (or compose up) again with the same state directory. The
pod reloads the checkpoint from S3 and replays the local WAL tail.

**Node-loss fallback:** with dependencies and at least one checkpoint present,
stop the pod and remove only local WAL data, keeping S3 checkpoints and Kafka:

```sh
rm -rf .dev/engine-pod/data
./scripts/dev.sh pod
```

A missing local WAL directory with Kafka configured triggers Kafka fallback
recovery from the checkpoint + `engine.wal.commands` tail. If retention gaps,
missing topics or broker unavailability break fallback, startup refuses that
symbol.

**Full reset:** `./scripts/dev.sh reset` removes `.dev/` and the Kafka/S3
volumes. Removing only `.dev/` is not a full reset: Kafka topics can still be
replayed by fallback recovery.

## Local-only without Docker

The pod still runs without Kafka or S3 for command-path work:

```sh
cargo run -p engine-pod
```

It uses local `file://<data_dir>/checkpoints` and does not spawn projectors or
run Kafka fallback.

## End-to-end tests

`./scripts/e2e.sh` runs the ignored full-stack scenario in `tests/e2e`:

```sh
./scripts/e2e.sh
```

It uses an isolated Compose project (`exchange-rs-e2e`), starts Kafka + S3 +
Redis, initializes topics/bucket, builds the debug `engine-pod` and
`order-gateway` binaries, then runs sequential scenarios covering:

- gateway `GET /v1/health` and REST input validation/error mapping,
- submit, crossing fill and cancel through REST → gRPC → WAL,
- `engine.wal.commands`, `market.events` and `private.reports` Kafka projections,
- S3 checkpoint upload,
- normal pod restart via checkpoint + local WAL tail,
- node-loss fallback from S3 checkpoint + Kafka WAL after removing local WAL data,
- shared Redis rate limiting across two gateway processes (combined quota,
  `429 rate_limited` + `Retry-After`, per-participant isolation, unthrottled
  health) and fail-open with an unreachable Redis URL.

The E2E pod/gateway listen on alternate ports (`50061`/`18081` for the main
scenario and `50062`/`18082`–`18084` for rate-limit gateways) but still use the
Compose Kafka/S3/Redis host ports (`9092`/`4566`/`6379`); stop the normal local
dev stack first if it is running. The script resets the isolated E2E volumes
and `.dev/e2e` state and tears them down on exit. With images and build cache
warm the scenarios run in roughly 15–25 seconds; cold image pulls/builds take
longer.

E2E is not part of `cargo test --workspace` or normal PR CI. The
`.github/workflows/e2e.yml` workflow runs it on manual dispatch, release
publishing, and version tags (`v*`).

## Limits

Local dev is single-node with replication factor 1, no TLS/SASL/ACLs and dev
credentials. It exercises the Kafka protocol/client path and S3 API objects,
not production HA, retention scale or security. The compose dependencies are
local-development tooling, not a production deployment definition.
