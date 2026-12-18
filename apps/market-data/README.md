# market-data

Public-only market-data service: Kafka consumer for `market.events`, lazy L2
book snapshots backed by `orderbook-l2`, REST snapshot endpoint, and a live-only
public WebSocket event stream. Architecture and design rationale live in
[../../docs/components/market-data.md](../../docs/components/market-data.md);
client contract is [../../docs/api.md](../../docs/api.md).

No private reports, no authentication and no order-gateway coupling.

## Layout

```text
apps/market-data/src/
  main.rs                 tracing, config, Kafka consumer startup, axum server
  lib.rs                  module wiring + public startup helpers
  config.rs               env config defaults/validation
  hub.rs                  per-symbol lazy book state, subscribers, bounded fan-out
  api/
    mod.rs                AppState + router wiring
    http.rs               /v1/book/{symbol} lazy snapshot + /v1/health
    ws.rs                 /v1/ws/market live-only WebSocket protocol
  market/
    mod.rs
    book.rs               orderbook-l2 book projection + snapshot helpers
  engine/
    mod.rs
    snapshot.rs           engine-pod gRPC MarketDataService client
  ingest/
    mod.rs
    kafka.rs              always-on market.events consumer at end offsets
```

Shared JSON message formatting (`exchange_api::messages`) and the WebSocket
session transport (`exchange_api::ws`: bounded outbound queue, cancellation,
ping/pong, idle/write timeouts) live in `crates/exchange-api`.

## Configuration

Local defaults live in [`dev.env`](dev.env).

| Env | Default | Purpose |
| --- | --- | --- |
| `MARKET_DATA_ADDR` | `127.0.0.1:8082` | HTTP/WebSocket listen address |
| `MARKET_DATA_ENGINE_URL` | `http://127.0.0.1:50051` | engine-pod gRPC URL for lazy snapshots |
| `MARKET_DATA_KAFKA_BROKERS` | `127.0.0.1:9092` | Kafka brokers |
| `MARKET_DATA_KAFKA_TOPIC` | `market.events` | public event topic |
| `MARKET_DATA_SYMBOLS` | `BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001` | temporary `SYMBOL:TICK:LOT` metadata |
| `MARKET_DATA_MAX_SUBSCRIPTIONS` | `100` | max WS subscriptions/connection |
| `MARKET_DATA_SLOW_QUEUE` | `256` | bounded per-connection outbound queue |
| `MARKET_DATA_IDLE_TIMEOUT_SECONDS` | `60` | WS idle timeout |
| `MARKET_DATA_SNAPSHOT_TIMEOUT_MS` | `5000` | engine snapshot gRPC timeout |

## Endpoints

- `GET /v1/book/{symbol}?depth=20` — public book snapshot. First call for an
  unloaded symbol fetches an authoritative snapshot via engine-pod gRPC
  (`GetBookSnapshot`) and seeds the local `orderbook-l2` projection; subsequent
  calls serve memory.
- `GET /v1/ws/market` — live-only public event stream. Client ops:
  `subscribe {id, symbol, channels}` (`book`/`trades`), `unsubscribe`, `ping`.
  No snapshot push, no `after` replay. Works for unloaded symbols too (events
  are forwarded live regardless of book load state).
- `GET /v1/health` — `{"status":"ok","ts":"..."}`.

The Kafka consumer starts at boot assigned to all partitions at current end
offsets. Duplicate offsets are ignored; lazy book loading filters buffered
events by `command_seq`/`offset` against the engine snapshot. Slow WS consumers
are closed with `1013 slow_consumer`.

## Local dev

With the local stack (`./scripts/dev.sh up`) running, start in another
terminal:

```sh
./scripts/dev.sh market-data
```

Query the REST snapshot:

```sh
curl -sS 'http://127.0.0.1:8082/v1/book/BTC-USD?depth=20'
```

Connect WebSocket clients to `ws://127.0.0.1:8082/v1/ws/market`.

## Tests

```sh
cargo test -p market-data
```

Full-stack ignored tests (Kafka + engine-pod + gateway + market-data):

```sh
./scripts/e2e.sh
```
