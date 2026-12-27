# exchange-rs

[Explore the project and launch the live demo](https://nelsontss.github.io/exchange-rs/)

A mock exchange in Rust, built on [`matching-engine-rs`](https://crates.io/crates/matching-engine-rs).

Status: early. The architecture and client API are in
[docs/system-design.md](docs/system-design.md) and [docs/api.md](docs/api.md).
`engine-pod` implements submit/cancel behind a unary gRPC `SymbolService`
(`SubmitOrder` / `CancelOrder`), with one actor thread, bounded mailbox,
segmented WAL, object-store checkpoints and optional Kafka WAL shipping /
node-loss fallback plus public `market.events` and private `private.reports`
projection per symbol. `order-gateway` exposes a basic REST scaffold
(`POST /v1/orders`, `POST /v1/orders/{order_id}/cancel`, `GET /v1/health`)
against one pod and requires a Bearer JWT with `trade` scope. `identity` owns
registration, password login, OAuth clients for bots (client-credentials JWT
issuance), Ed25519 JWT/JWKS, refresh rotation and logout backed by PostgreSQL. `market-data` is the public-only service: it
consumes `market.events`, lazily seeds per-symbol L2 books from engine-pod gRPC
snapshots for `GET /v1/book/{symbol}`, streams live-only public updates on
`/v1/ws/market`, and projects public trades into PostgreSQL for public
`GET /v1/candles/{symbol}` OHLCV history without authentication. `private-market-data` consumes
`private.reports` with a live WebSocket consumer and a durable PostgreSQL order
history consumer; it serves live-only participant-scoped execution reports on
`/v1/ws/private` and authenticated `GET /v1/orders*` history queries. `market-simulator` optionally
generates demo activity (external Binance/Coinbase-anchored venue bots, spread
bots and IOC flow bots over the same OAuth + gateway APIs, with synthetic
fallback). Pod selection, fills history and the other apps are still future
work.

For local development with Kafka, S3-compatible checkpoints, PostgreSQL and
Kafka UI, see [docs/local-dev.md](docs/local-dev.md):

```sh
./scripts/dev.sh up
# interact over gRPC; reflection is enabled (grpcurl/grpcui/Postman)
```

To run the entire stack, including the [trading terminal](http://localhost:3000),
stop any host-run exchange processes using the same ports and run:

```sh
docker compose --profile app up -d --build
```

For hot reload against local services, run `npm ci --prefix apps/exchange-ui`
once, then `./scripts/dev.sh ui` (Vite on port 5173). See the
[Exchange UI guide](apps/exchange-ui/README.md) for configuration and tests.

## Deployment

The [AWS demo](docs/deployment.md#aws-demo) runs on an ARM64 EC2 instance.
GitHub Actions builds and publishes the release after CI passes on `main`
or on demand. The workflow summary links to the current public terminal.

See the [deployment guide](docs/deployment.md) for AWS setup, storage,
budget controls and the alternative self-hosted Docker Compose workflow.

## Repository layout

Cargo workspace with the system design's deployables as apps (binaries) and
shared vocabulary in library crates.

```
crates/
  exchange-domain/   pure domain types, money/symbol specs
  exchange-proto/    protobuf / gRPC wire contract
  exchange-api/      shared JSON message encoding + WebSocket session helpers
  exchange-auth/     JWT claims/scopes + JWKS offline verifier
apps/
  engine-pod/        hosts symbol engines around the matching engine
                     (implementation reference: apps/engine-pod/README.md)
  order-gateway/     REST order-entry edge over engine-pod gRPC
                     (implementation reference: apps/order-gateway/README.md)
  identity/          user registry, password login, JWT/JWKS, refresh/logout
                     (implementation reference: apps/identity/README.md)
  market-data/       public Kafka consumer, lazy REST book snapshots + live WS
                     (implementation reference: apps/market-data/README.md)
  private-market-data/ private.reports consumers + private WS + PostgreSQL order history/REST
                     (implementation reference: apps/private-market-data/README.md)
  exchange-ui/       React + TypeScript trading terminal (npm, outside Cargo)
  market-simulator/  demo venue/spread/flow bots using OAuth + gateway
                     (implementation reference: apps/market-simulator/README.md)
docs/                system design, component internals, client API, local dev
compose.yaml         local Kafka + S3 + PostgreSQL + Kafka UI + optional app containers
deploy/aws/          AWS CloudShell bootstrap and ARM64 GitHub Actions release
compose.prod.yaml    single-host deployment with local or R2 checkpoints and Caddy/Tunnel ingress
scripts/dev.sh       local dev lifecycle helper
scripts/backup-prod.sh  PostgreSQL dump (+ optional R2 upload) for compose.prod.yaml
scripts/e2e.sh       isolated full-stack E2E runner
tests/e2e/           ignored E2E scenarios (manual/release workflow)
```

Implemented apps: `engine-pod`, `order-gateway`, `identity`, `market-data`,
`private-market-data`, `market-simulator` and `exchange-ui`; the control plane and remaining
consumers will be added as their slices start.

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p engine-pod
```

`engine-pod` listens on `ENGINE_POD_ADDR` (default `127.0.0.1:50051`) for
`ENGINE_POD_SYMBOLS` (comma-separated, default `BTC-USD`); each symbol's
bounded mailbox defaults to 1024 commands (`ENGINE_POD_MAILBOX_CAPACITY`) and
its segmented WAL lives under `ENGINE_POD_DATA_DIR` (default `data`).
Checkpoints are written to `ENGINE_POD_CHECKPOINT_URL` (default
`file://<data_dir>/checkpoints`; use an S3-compatible URL such as
`s3://bucket/prefix` with object-store environment credentials for node-loss
durability) every `ENGINE_POD_CHECKPOINT_INTERVAL` commands (default 10000,
and only once all WAL records, public events and private reports through the
checkpoint are acknowledged by the WAL, public and private projectors when
Kafka is enabled).

Set `ENGINE_POD_KAFKA_BROKERS` to enable Kafka; `ENGINE_POD_KAFKA_TOPIC`
defaults to `engine.wal.commands`, `ENGINE_POD_KAFKA_MARKET_TOPIC` to
`market.events` and `ENGINE_POD_KAFKA_PRIVATE_TOPIC` to `private.reports`.
`market-data` also uses `MARKET_DATA_DATABASE_URL` (schema `market_history`) and
`MARKET_DATA_HISTORY_GROUP_ID` for durable public history. Trades are kept
for 24 hours and one-minute candles for 365 days by default. Higher intervals
are derived from those minutes.

Set any of `PRIVATE_DATA_CLOSED_ORDER_RETENTION_HOURS`,
`MARKET_DATA_TRADE_RETENTION_HOURS` or `MARKET_DATA_CANDLE_RETENTION_DAYS`
to `0` to keep that PostgreSQL history indefinitely. Recreate the affected
services to apply changes. Disabling cleanup cannot restore deleted rows.
Keep `HISTORY_CLEANUP_*` values positive.

WAL records are binary frames keyed by symbol and are at-least-once
(dedupe/recover by `symbol_seq`). Market events are public-safe protobuf records
with generated contiguous public offsets (deduped by `(symbol, offset)`);
private reports carry per-participant order/report fields with globally unique
deterministic `event_id`/`fill_id` and explicit `report_index`. Public and
private publication are at-least-once: the actor appends one frame per command
to ephemeral per-symbol public and private disk spools, the Public/Private
Projectors read bounded batches of frames, retry the current batch forever
until Kafka acks every record, and
checkpoints/WAL trimming wait for all three shipped sequences; crash/recovery
replay may duplicate records, which consumers dedupe by deterministic IDs.
Private order history is projected into PostgreSQL by `private-market-data`
for REST order queries; fills history remains future work. Without brokers
configured the pod runs local-only (no projectors / spools / Kafka fallback).
With Kafka enabled, a missing local WAL directory on startup triggers
node-loss fallback from the checkpoint object + Kafka tail; retention gaps or
an unavailable broker on that path refuse startup.

## What the engine gives us

`matching-engine-rs` 0.2.0 provides price-time matching for limit orders with
GTC, post-only, IOC and FOK, synchronous per-command event collection
(`submit_with_events`/`submit_to`, `cancel_with_events`/`cancel_to`) in addition
to the ordered broadcast event stream, a read-only L2 book, and in-memory
checkpoint/restore. The exchange-rs symbol actor projects events using the
synchronous collection API so no single-command sweep can overrun a broadcast
ring.

It deliberately has no persistence, accounts, balances, fees, risk or
networking. Those are this repository's problem, if the use cases need them.

## Open questions

- What is the mock exchange for: simulation, backtesting, paper trading, a
  latency harness, teaching, or a test venue for other services?
- What wraps the engine: an account/ledger layer, an order gateway, market data
  fan-out, an admin API?
- What is the smallest version that is useful?

The [trading terminal](docs/local-dev.md#public-trading-terminal) displays public books, trades and OHLCV charts. Sign in to submit and cancel limit orders, inspect order history, follow live execution reports and manage OAuth clients for bots.
