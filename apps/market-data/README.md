# market-data

Public-only market-data service: Kafka consumers for `market.events`, lazy L2
book snapshots backed by `orderbook-l2`, REST snapshot and candle endpoints,
durable PostgreSQL trade history, and a live-only public WebSocket event stream. Architecture and design rationale live in
[../../docs/components/market-data.md](../../docs/components/market-data.md);
client contract is [../../docs/api.md](../../docs/api.md).

No private reports, no authentication and no order-gateway coupling.

## Layout

```text
apps/market-data/
  migrations/
    0001_market_history.sql  market_history.trades schema + time index
    0002_minute_candles.sql  minute backfill, durable offsets and expiry indexes
  src/
    retention.rs            bounded cleanup for trades and minutes
    sql/                    trade projection and OHLCV queries
    main.rs                 tracing, config, PostgreSQL init, Kafka consumers, axum server
    lib.rs                  module wiring + public startup helpers
    config.rs               env config defaults/validation
    hub.rs                  per-symbol lazy book state, subscribers, bounded fan-out
    store.rs                migrations + idempotent trade insert + candle queries
    api/
      mod.rs                AppState + router wiring
      http.rs               /v1/book/{symbol} lazy snapshot + /v1/health
      candles.rs            /v1/candles/{symbol} OHLCV query
      ws.rs                 /v1/ws/market live-only WebSocket protocol
    market/
      mod.rs
      book.rs               orderbook-l2 book projection + snapshot helpers
    engine/
      mod.rs
      snapshot.rs           engine-pod gRPC MarketDataService client
    ingest/
      mod.rs
      kafka.rs              live market.events consumer at end offsets
      history.rs            durable Trade history consumer -> PostgreSQL (commit after write)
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
| `MARKET_DATA_DATABASE_URL` | `postgres://exchange:exchange@127.0.0.1:55432/identity` | PostgreSQL URL; creates/uses schema `market_history` |
| `MARKET_DATA_HISTORY_GROUP_ID` | `market-data-history` | stable Kafka consumer group for trade history projection |
| `MARKET_DATA_SYMBOLS` | `BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001` | temporary `SYMBOL:TICK:LOT` metadata |
| `MARKET_DATA_MAX_SUBSCRIPTIONS` | `100` | max WS subscriptions/connection |
| `MARKET_DATA_SLOW_QUEUE` | `256` | bounded per-connection outbound queue |
| `MARKET_DATA_IDLE_TIMEOUT_SECONDS` | `60` | WS idle timeout |
| `MARKET_DATA_SNAPSHOT_TIMEOUT_MS` | `5000` | engine snapshot gRPC timeout |
| `MARKET_DATA_TRADE_RETENTION_HOURS` | `24` | raw public trade window |
| `MARKET_DATA_CANDLE_RETENTION_DAYS` | `365` | completed one-minute buckets |

Set either retention period to `0` to disable its expiry. When both periods
are finite, the candle window must cover the trade window. Keeping raw trades
does not extend the candle API's history. Setting both periods to `0` skips
the public cleanup worker.

Cleanup uses the same `HISTORY_CLEANUP_*` settings as private history, with
independent workers. Run `./scripts/test-history-retention.sh` from the repo
root to test both projections with disposable PostgreSQL 17.

## Endpoints

- `GET /v1/book/{symbol}?depth=20` — public book snapshot. First call for an
  unloaded symbol fetches an authoritative snapshot via engine-pod gRPC
  (`GetBookSnapshot`) and seeds the local `orderbook-l2` projection; subsequent
  calls serve memory.
- `GET /v1/candles/{symbol}?interval=1m&from=&to=&limit=` — public trade-based
  OHLCV candles. `interval`: `1m`, `5m`, `15m`, `1h`, `4h`, `1d`; `limit`
  default 200, max 1000; UTC-aligned buckets; empty buckets omitted; decimal
  price/quantity strings; `400 invalid_request`, `404 unknown_symbol`, `503
  service_unavailable`.
- `GET /v1/ws/market` — live-only public event stream. Client ops:
  `subscribe {id, symbol, channels}` (`book`/`trades`), `unsubscribe`, `ping`.
  No snapshot push, no `after` replay. Works for unloaded symbols too (events
  are forwarded live regardless of book load state).
- `GET /v1/health` — `{"status":"ok","ts":"..."}`.

The live Kafka consumer starts at boot assigned to all partitions at current
end offsets. Duplicate offsets are ignored; lazy book loading filters buffered
events by `command_seq`/`offset` against the engine snapshot. Slow WS consumers
are closed with `1013 slow_consumer`. A separate durable history consumer uses
a stable group (`MARKET_DATA_HISTORY_GROUP_ID`, earliest reset), projects
each new trade into both raw history and one-minute candles, then commits the
Kafka offset. Durable per-symbol watermarks suppress replay after expiry.

## Local dev

With the local stack (`./scripts/dev.sh up`) running, start in another
terminal:

```sh
./scripts/dev.sh market-data
```

Query the REST snapshot or candles:

```sh
curl -sS 'http://127.0.0.1:8082/v1/book/BTC-USD?depth=20'
curl -sS 'http://127.0.0.1:8082/v1/candles/BTC-USD?interval=1m&limit=200'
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
