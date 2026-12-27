# Market-data service and consumers — architectural internals

Status: public `market-data` service implemented in `apps/market-data`
(lazy REST book snapshots via engine-pod gRPC + live-only public WebSocket
event stream + durable PostgreSQL trade history and REST candles). Consumers
such as archive and replay/audit tools remain design-only future apps. Private
reports remain separate on `private.reports` and are served by
`private-market-data`.

## Boundaries and responsibility

`market-data` is a public-only read-side service, not a command gateway:

- consumes `market.events` from Kafka with live and durable history consumers,
- lazily materializes public L2 books from engine-pod snapshots for REST
  `GET /v1/book/{symbol}`,
- fans out live public events to `/v1/ws/market` subscribers,
- projects public trades idempotently into PostgreSQL and serves REST
  `GET /v1/candles/{symbol}`,
- never consumes `private.reports`, never authenticates clients and never
  sends commands to engine pods.

The engine-pod gRPC snapshot is used only on the first snapshot request for an
unloaded symbol, not per client snapshot after load and never for WebSocket
fan-out.

## Runtime topology

```text
engine-pod SymbolActor / SymbolEngine snapshot state
        │  GetBookSnapshot(symbol) -> book + latest_command_seq + last_offset
        ▼
market-data process
  ├─ Live Kafka consumer (all partitions at end offsets on boot)
  │    ├─ dedupe by public offset per symbol
  │    ├─ always fans out live events to WS subscribers
  │    └─ applies events to loaded books / buffers while loading
  ├─ Durable history consumer (stable group, earliest)
  │    └─ Trade events -> PostgreSQL trades + minute candles + watermarks
  ├─ REST GET /v1/book/{symbol}?depth=20  -> lazy gRPC snapshot + local book
  ├─ REST GET /v1/candles/{symbol}        -> OHLCV from minute candles
  ├─ WS GET /v1/ws/market                 -> live-only delta/trade/pong/error
  └─ GET /v1/health
```

## Book projection and lazy loading

- Behind the REST snapshot endpoint each symbol has a state machine:
  ```text
  Unloaded ──GET /v1/book──▶ Loading ──gRPC snapshot + buffer drain──▶ Ready
     ▲                                                                    │
     └──────────────────── offset gap / invalid event ───────────────────┘
  ```
- Books use `orderbook_l2::OrderBook<i64, u64>`:
  - `LevelChanged` → `set_level(side, price_ticks, quantity_lots)`; zero removes.
  - `Trade` / `BboChanged` advance offset without changing L2 levels.
- The Kafka consumer starts at boot assigned to all `market.events` partitions
  at their current end offsets (manual assignment, no committed offsets,
  one replica consumes all symbols). It must be active before HTTP/WS accepts
  traffic so no post-subscribe event is missed.
- For an `Unloaded` symbol, events are still forwarded to WS subscribers; they
  are not retained for the book. First REST GET:
  1. single-flight per symbol via `load_lock`; mark `Loading`; clear pending;
  2. call engine-pod `MarketDataService.GetBookSnapshot(symbol)` returning:
     - `latest_command_seq` (WAL `symbol_seq` from `SymbolEngine`),
     - `last_offset` (generated public `market.events` offset through that
       command, tracked by actor event projection),
     - public L2 bid/ask levels in ticks/lots;
  3. seed `OrderBook` at `(latest_command_seq, last_offset)`;
  4. drain events buffered while `Loading`:
     - ignore `command_seq <= snapshot.latest_command_seq` or
       `offset <= snapshot.last_offset`,
     - require `offset == last_offset + 1` for the next applied event,
     - a gap clears book/pending and retries snapshot up to 3 times, then
       returns `503 service_unavailable`;
  5. mark `Ready` and serve REST snapshot.
- Events consumed for an unloaded symbol already reflect commands `<=` the
  engine snapshot `latest_command_seq`; they are forwarded live but need not be
  buffered before `Loading` begins. The gRPC snapshot call happens after
  entering `Loading`, so any later engine commands (`command_seq > S`) are
  published after the consumer is already running and buffered while loading.
- `Ready` books dedupe and require contiguous public offsets; any gap or invalid
  event marks the book `Gap`, clearing it until the next REST request reloads
  a fresh snapshot. Public event publication is at-least-once from engine-pod
  (checkpoints wait for public acknowledgement); gaps can still appear from a
  live-only consumer starting after events were published or runtime restarts,
  and are healed by snapshot reload; WS subscribers remain connected and keep
  receiving live events while a REST symbol is unloaded/gapped.
- Duplicate Kafka records are deduplicated by `(symbol, offset)`: each symbol
  tracks its highest seen offset and records with `offset <= seen_offset` are
  dropped before WS fan-out and book application. Repeated offsets from
  producer retries or recovery replay therefore never reach subscribers or
  advance the book. Kafka `market.events` can still contain duplicates; durable
  consumers (archive/read model) must use `UNIQUE (symbol, offset)` or
  equivalent idempotent inserts.
- History replay (`after`) is intentionally not implemented in this slice; WS
  is live-only from subscription time.

## REST snapshot API

`GET /v1/book/{symbol}?depth=20`:

- no auth; depth 1–100, default 20;
- response:
  ```json
  {
    "symbol": "BTC-USD",
    "offset": 1042,
    "bids": [["100.50", "5.0"]],
    "asks": [["100.51", "3.0"]],
    "ts": "..."
  }
  ```
- `offset` is the public offset reflected by the local book;
- `404 unknown_symbol` for unconfigured symbols; `503 service_unavailable` if
  engine snapshot/load fails;
- decimal formatting comes from temporary `MARKET_DATA_SYMBOLS` tick/lot config;
  the control plane will replace this metadata source later.
- `GET /v1/health` returns `{"status":"ok","ts":"..."}`.

## Public WebSocket: live-only event stream

`GET /v1/ws/market` uses axum WebSocket and forwards live public events; no
book snapshot is pushed and no `after`/replay is supported.

Client operations:
- `subscribe {id, symbol, channels}` where channels subset of `book`, `trades`
- `unsubscribe {id, symbol?, channels?}`
- `ping {id}` → `pong {id}`

Event mapping (independent of whether local book is loaded):
- `Trade` → `trade` message with decimal price/quantity and `taker_side`
- `LevelChanged` → `delta { changes: [...], offset, ts }`
- `BboChanged` → `delta { changes: [], bbo: { bid, ask }, offset, ts }`

Behavior and isolation:
- A WS subscription works for `Unloaded`, `Loading`, `Ready` and `Gap`
  symbols; it receives events from subscribe time onward.
- A connection subscribed to both channels sees all public offsets in order;
  channel-filtered subscriptions receive that channel's offsets. Multiple
  public events from one WAL command share `command_seq` but have distinct
  contiguous public offsets.
- No participant/request/order/fill ids ever appear in public messages.
- Limits: max 100 subscriptions per connection, depth validated if supplied
  (1–100), 60s idle timeout, bounded outbound queue (`MARKET_DATA_SLOW_QUEUE`).
- Hub fan-out uses `try_send` into each connection's bounded `mpsc` queue; on
  overflow the connection's `tokio_util::sync::CancellationToken` is cancelled,
  all its subscriptions drop, and the WS handler sends Close `1013 slow_consumer`.
  A socket write blocked longer than 5s also closes `1013`.
- Because WS is live-only, a REST snapshot at offset `N` and a later WS
  subscribe are not a gapless handoff; clients correlate offsets but must
  expect events between snapshot and subscribe to be absent. A future slice can
  add `after`/history or snapshot-versioned streaming if needed.

## Kafka and scaling notes

- Each `market-data` replica runs a live consumer at end offsets on boot
  (unique consumer group, no commits) plus a shared history consumer group for
  PostgreSQL trade projection.
- The live path keeps its existing no-commit cursor; the history path starts a
  new group at `earliest` to backfill retained `market.events` and commits only
  after DB writes. Kafka retention bounds history backfill/outage recovery.
- Multiple replicas each see the same live stream and maintain independent
  lazy books; clients may land on any replica. REST snapshot offsets can differ
  between replicas by lag, and subsequent WS subscriptions on another replica
  are live-only (no cross-replica gap replay). History queries read committed
  PostgreSQL rows and reflect projection lag.
- If production needs gapless snapshot + stream handoff or shared book
  snapshots, add a durable snapshot store / history buffer or symbol-sharded
  market-data ownership; this service's modules (`book`, `hub`, `snapshot`)
  are the extension seam.

## Price history and candles

Public trade history uses a separate durable consumer and PostgreSQL read model:

- The durable consumer uses `MARKET_DATA_HISTORY_GROUP_ID`, earliest reset
  and manual offset commits. Non-trades advance Kafka offsets without a write.
  Malformed records are logged and skipped. Database failures retry the current
  report independently of the live consumer.
- One SQL statement advances `market_history.trade_watermarks` per symbol,
  inserts the trade into `market_history.trades` and updates the UTC minute
  in `market_history.candles_1m`. Repeated or lower offsets make no changes.
  This relies on ordered symbol-keyed delivery. Keep the watermark even after
  expiry. A deliberate full rebuild requires a fresh projection and source data.
- The first migration backfills all available minutes and seeds offsets before
  cleanup starts. Stop older history writers before upgrading. Back up raw
  trades first if you need to keep them beyond the retention window.
- The cleanup worker runs immediately and then every five minutes by default.
  Each table gets up to 20 batches of 1,000 rows per cycle, with 100 ms between
  batches. It skips locked rows. Raw trades become eligible 24 hours after
  their timestamps and minutes 365 days after the bucket ends. Cleanup delays
  or backlogs can extend physical retention. Set either period to `0` to
  disable its expiry. With both at `0`, the cleanup worker stays off.
- REST aggregates only nonempty minutes. Open and close follow timestamp then
  offset order within a minute. Larger buckets use the first open, maximum
  high, minimum low, last close and summed volume. All values use integer
  ticks and lots. See the [API contract](../api.md#47-price-history) for
  partially covered minutes.

## Consumer archetypes (future)

- **Archive:** consume `market.events` (and optionally `private.reports` under
  ACL) into cold DB; idempotent by `(symbol, offset)`/event id; commit offsets
  after DB write; not the engine recovery source.
- **Charts/analytics:** aggregate `Trade` downstream; venue does not compute
  candles.
- **Replay/audit tools:** consume `engine.wal.commands`, `market.events` and
  optionally `private.reports` subject to retention/ACL.

Kafka retention must cover the checkpoint interval plus maximum tolerated
consumer lag. `engine.wal.commands` uses `cleanup.policy=delete` (not
compaction) because fallback replay needs every sequential command.
