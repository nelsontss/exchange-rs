# market-simulator

Demo market-activity simulator. It creates continuous, synthetic order flow
through the **real client APIs** — OAuth client credentials (`identity`) and
REST order submit/cancel (`order-gateway`) — so the book, trades, charts,
private reports, WAL and Kafka projections are all exercised without users.

Architecture details are in
[../../docs/components/market-simulator.md](../../docs/components/market-simulator.md).

## Bots

- **Binance venue bot** — consumes Binance public best bid/ask and posts normal
  GTC limit orders at the Binance bid/ask (not post-only). It cancels quotes
  when its feed becomes stale.
- **Coinbase venue bot** — same strategy anchored to Coinbase public best
  bid/ask. When the two venues cross, their normal limit orders can match in
  the exchange, producing visible cross-venue competition.
- **Spread bots** — post-only ladder quotes around the composite reference
  price (average of fresh venue mids, falling back to synthetic reference),
  hoping to buy lower and sell higher behind the tight venue quotes.
- **Flow bots** — crossing IOC orders around the current reference to ensure
  trades and private fill reports even when external spreads stay wide.
- **Synthetic reference** — integer-ticks mean-reverting process per market
  used as a fallback and for deterministic/synthetic-only runs.

All bot activity is paper/simulated; this app never writes directly to the
engine pod, WAL or Kafka.

## Layout

```text
apps/market-simulator/src/
  main.rs       tracing, env config, run loop
  lib.rs        task orchestration, signal handling, stats
  config.rs     MARKET_SIM_* env parsing/validation (secrets redacted)
  client.rs     OAuth token cache + gateway submit/cancel client
  decimal.rs    exact decimal tick-grid floor/ceil rounding for feeds
  feeds.rs      Binance/Coinbase public WebSocket adapters + parsers
  market.rs     quote book, freshness/fallback reference, synthetic process
  bots.rs       venue/spread/flow loops, active-order reconciliation, private WS
  rng.rs        deterministic xorshift64* PRNG
```

## Configuration

Local defaults live in [`dev.env`](dev.env). Identity's dev seed
(`apps/identity/dev.env`) creates the matching demo OAuth clients.

| Env | Default | Purpose |
| --- | --- | --- |
| `MARKET_SIM_IDENTITY_URL` | `http://127.0.0.1:8084` | identity base URL for OAuth token exchange |
| `MARKET_SIM_GATEWAY_URL` | `http://127.0.0.1:8081` | order-gateway base URL |
| `MARKET_SIM_PRIVATE_WS_URL` | `ws://127.0.0.1:8083/v1/ws/private` | private report WS for fill tracking; `off` disables |
| `MARKET_SIM_FEED_MODE` | `hybrid` | `hybrid` (external + synthetic fallback), `external`, or `synthetic` |
| `MARKET_SIM_MARKETS` | `BTC-USD:60000.00:0.01:0.0001,ETH-USD:3000.00:0.01:0.0001` | `SYMBOL:ANCHOR:TICK:LOT` |
| `MARKET_SIM_BINANCE_WS_URL` | `wss://stream.binance.com:9443` | Binance public WS base |
| `MARKET_SIM_COINBASE_WS_URL` | `wss://ws-feed.exchange.coinbase.com` | Coinbase public WS URL |
| `MARKET_SIM_BINANCE_SYMBOLS` | derived (`BTC-USD` → `BTCUSDT`) | optional `LOCAL=VENUE,...` overrides |
| `MARKET_SIM_COINBASE_SYMBOLS` | local symbol unchanged | optional `LOCAL=VENUE,...` overrides |
| `MARKET_SIM_BINANCE_CLIENT` | `sim_binance:sim-binance-secret` | venue OAuth client; `off` disables |
| `MARKET_SIM_COINBASE_CLIENT` | `sim_coinbase:sim-coinbase-secret` | venue OAuth client; `off` disables |
| `MARKET_SIM_SPREAD_CLIENTS` | `sim_spread_1:... ,sim_spread_2:...` | comma-separated OAuth clients |
| `MARKET_SIM_FLOW_CLIENTS` | `sim_flow_1:sim-flow-1-secret` | comma-separated OAuth clients |
| `MARKET_SIM_TICK_MS` | `1000` | synthetic reference update interval |
| `MARKET_SIM_FLOW_MS` | `800` | flow bot base interval |
| `MARKET_SIM_REPRICE_MS` | `500` | venue/spread reconcile interval |
| `MARKET_SIM_QUOTE_STALE_MS` | `5000` | feed freshness cutoff / fallback trigger |
| `MARKET_SIM_MAX_ORDER_AGE_MS` | `5000` | periodic resting-order refresh upper bound |
| `MARKET_SIM_REPRICE_TICKS` | `1` | minimum price move to cancel/replace |
| `MARKET_SIM_VENUE_LOTS` | `1000` | venue bot order quantity (lots) |
| `MARKET_SIM_SPREAD_LEVELS` | `3` | spread ladder levels per side |
| `MARKET_SIM_SPREAD_TICKS` | `10` | spread bot base half-spread |
| `MARKET_SIM_SPREAD_LEVEL_SPACING_TICKS` | `10` | ladder spacing / extra spread per client |
| `MARKET_SIM_SPREAD_LOTS` | `500` | spread bot order quantity (lots) |
| `MARKET_SIM_FLOW_LOTS` | `500` | max flow bot quantity (lots) |
| `MARKET_SIM_VOLATILITY_BPS` | `1` | synthetic per-tick volatility |
| `MARKET_SIM_SEED` | unset (OS random) | optional deterministic seed |
| `MARKET_SIM_HTTP_TIMEOUT_MS` | `5000` | HTTP timeout |

## Local dev

With `./scripts/dev.sh deps-up` running PostgreSQL/Kafka/S3, start these in
separate terminals:

```sh
./scripts/dev.sh identity
./scripts/dev.sh pod
./scripts/dev.sh gateway
./scripts/dev.sh market-data    # optional, for REST book + public WS
./scripts/dev.sh simulator
```

Inspect the live book/trades through `market-data`:

```sh
curl -sS 'http://127.0.0.1:8082/v1/book/BTC-USD?depth=10'
```

The simulator logs connection/fallback warnings and periodic stats. External
feeds are optional: in `hybrid` mode stale/unavailable venue feeds cancel their
quotes and spread/flow bots continue from the synthetic reference. In
`synthetic` mode external feeds and venue bots are disabled entirely.

## External feed caveats

- Binance/Coinbase public feeds may be blocked, rate-limited or change format;
  third-party terms/attribution apply. They are only demo reference inputs.
- `USDT` quotes are treated as USD proxy; configure optional basis/symbol
  mappings if precision matters.
- Feed bid/ask decimals are rounded exactly to the symbol tick grid (bid down,
  ask up) before ordering; crossed/malformed/freshness-invalid quotes are
  ignored.
- This is not a production market maker; orders are paper-only and the engine
  has no account balances or risk checks yet.

## Tests

```sh
cargo test -p market-simulator
```

Ignored full-stack E2E (spawns identity/pod/gateway/market-data/simulator):

```sh
./scripts/e2e.sh
```
