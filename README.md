# exchange-rs

A mock exchange in Rust, built on [`matching-engine-rs`](https://crates.io/crates/matching-engine-rs).

Status: early. The architecture and client API are in
[docs/system-design.md](docs/system-design.md) and [docs/api.md](docs/api.md).
`engine-pod` implements submit/cancel behind a unary gRPC `SymbolService`
(`SubmitOrder` / `CancelOrder`), with one actor thread, bounded mailbox,
segmented WAL, object-store checkpoints and optional Kafka WAL shipping /
node-loss fallback per symbol; there is no report or market-events stream yet.

## Repository layout

Cargo workspace with the system design's deployables as apps (binaries) and
shared vocabulary in library crates.

```
crates/
  exchange-domain/   pure domain types (sides, time-in-force, ...)
  exchange-proto/    protobuf / gRPC wire contract
apps/
  engine-pod/        hosts symbol engines around the matching engine
docs/                system design and client API
```

Only `engine-pod` is being built right now; the order gateway,
market-data gateway, control plane and consumers will be added as their
slices start.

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
and only once all records through the checkpoint are Kafka-acknowledged when
Kafka is enabled).

Set `ENGINE_POD_KAFKA_BROKERS` to enable WAL shipping; `ENGINE_POD_KAFKA_TOPIC`
defaults to `engine.wal.commands`. Records are the binary WAL frames keyed by
symbol; Kafka records are at-least-once and deduped by `symbol_seq`. Without
brokers configured the pod runs local-only (no Projector / Kafka fallback).
With Kafka enabled, a missing local WAL directory on startup triggers
node-loss fallback from the checkpoint object + Kafka tail; retention gaps or
an unavailable broker on that path refuse startup.

## What the engine gives us

`matching-engine-rs` 0.1.0 provides price-time matching for limit orders with
GTC, post-only, IOC and FOK, an ordered event stream over a bounded broadcast
ring, a read-only L2 book, and in-memory checkpoint/restore.

It deliberately has no persistence, accounts, balances, fees, risk or
networking. Those are this repository's problem, if the use cases need them.

## Open questions

- What is the mock exchange for: simulation, backtesting, paper trading, a
  latency harness, teaching, or a test venue for other services?
- What wraps the engine: an account/ledger layer, an order gateway, market data
  fan-out, an admin API?
- What is the smallest version that is useful?
