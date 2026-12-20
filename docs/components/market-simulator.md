# Market simulator — demo activity actor

Status: implemented in `apps/market-simulator`. It is a **demo/paper-trading
client app**, not an authoritative exchange component and not on the order or
projection correctness path.

## Role and boundaries

The simulator keeps the venue visually/semantically active without human
users or real external connectivity:

- talks only to `identity` (`POST /v1/oauth/token`) and `order-gateway`
  (`POST /v1/orders`, cancel);
- optionally connects to `private-market-data` (`/v1/ws/private`) to track
  fills and replenish resting orders;
- receives optional public Binance/Coinbase best bid/ask feeds;
- never touches engine memory, WAL, Kafka, S3 or PostgreSQL directly.

```mermaid
flowchart LR
    subgraph EXT["Optional external feeds"]
        BIN["Binance public WS<br/>best bid/ask"]
        COIN["Coinbase public WS<br/>best bid/ask"]
    end

    subgraph SIM["market-simulator"]
        FEEDS["feeds.rs<br/>reconnect + exact tick rounding"]
        BOOK["QuoteBook<br/>fresh venue quotes + synthetic fallback"]
        SYN["synthetic reference<br/>integer ticks"]
        VENUE["venue bots<br/>GTC bid@venue bid / ask@venue ask"]
        SPREAD["spread bots<br/>post-only ladders"]
        FLOW["flow bots<br/>IOC crossing orders"]
        ACTIVE["ActiveOrders + private WS listener"]
    end

    ID["identity<br/>OAuth client credentials"]
    GW["order-gateway"]
    PWS["private-market-data"]

    BIN --> FEEDS --> BOOK
    COIN --> FEEDS --> BOOK
    SYN --> BOOK
    BOOK --> VENUE
    BOOK --> SPREAD
    BOOK --> FLOW
    VENUE --> ACTIVE
    SPREAD --> ACTIVE
    VENUE -->|"Bearer JWT + REST"| GW
    SPREAD -->|"Bearer JWT + REST"| GW
    FLOW -->|"Bearer JWT + REST"| GW
    SIM -->|"client_credentials"| ID
    ACTIVE -->|"auth JWT + WS reports"| PWS
```

## Bot behavior

### Venue bots (`binance`, `coinbase`)

- Each has its own OAuth client/participant and consumes only its venue's
  fresh best bid/ask.
- Desired quotes:
  - bid = `floor_tick(venue best bid)`
  - ask = `ceil_tick(venue best ask)`
  - normal GTC limit orders (not post-only): if another venue's quote crosses
    this venue's quote, the two venue bots can trade through the matching engine.
- If the venue feed is stale (default 5s) or missing, desired quotes are empty
  and the bot cancels its tracked resting orders; missing/stale price data
  never leaves stale resting quotes.
- Reprice loop coalesces feed bursts at `MARKET_SIM_REPRICE_MS`, only
  cancel/replacing when price moved by `MARKET_SIM_REPRICE_TICKS` or the order
  expired (`MARKET_SIM_MAX_ORDER_AGE_MS`).

### Spread bots

- One or more OAuth clients quote `post_only` ladders around the composite
  reference: average of fresh external mids when available, otherwise (unless
  `feed_mode=external`) the synthetic reference.
- Bid/ask offsets are `spread + level * spacing`; later spread clients start
  further out to create layered depth.
- `post_only` ensures they only provide liquidity and never cross; filled
  levels are replenished by the periodic reconcile/fill listener.

### Flow bots

- Crossing IOC orders at `reference +/- 2*spread` with random side and quantity
  on a jittered interval.
- Ensures continuous trades/chart/private reports even when external venue
  spreads do not overlap.

### Synthetic reference

- Per market: integer-ticks mean-reverting random walk around the configured
  anchor with a bounded band.
- Deterministic PRNG (`MARKET_SIM_SEED` optional) and exact integer arithmetic;
  decimal formatting to/from gateway uses `exchange_domain::SymbolSpec`.

## Order reconciliation and fills

- Each resting bot tracks its orders in `ActiveOrders` keyed by
  `(symbol, order_id)` (order ids are per-symbol in the engine).
- On each reprice loop it computes desired orders, cancels orders no longer
  desired (or older than max order age), and submits missing slots.
- Cancel result handling:
  - `200` or `409 order_not_active` / `404 order_not_found` → remove tracking
  - transient network/5xx → keep tracking and retry next cycle; do not place a
    duplicate order for an occupied slot.
- Private WebSocket listener per resting bot removes orders on `done` and
  `cancel_ack`, allowing prompt replenishment after fills. Reconnects with
  backoff and re-authenticates with a fresh OAuth token.
- On Ctrl-C/SIGTERM the bot loops stop and attempt to cancel all tracked
  resting orders (bounded shutdown time).

## Feed details

- Adapters parse Binance `bookTicker` messages (combined stream) and Coinbase
  `ticker` messages from public WebSockets; reconnect with exponential backoff
  (1s → 30s).
- External prices are decimal strings; exact integer tick grid rounding uses
  floor for bids and ceil for asks. Crossed (`bid >= ask`) or malformed quotes
  are ignored.
- Binance symbols default to `BASE + USDT` from `BASE-USD`; Coinbase defaults
  to the local symbol; both are overridable and USDT is treated as USD proxy.
- Feed mode:
  - `hybrid` (default): external venue bots when fresh; synthetic fallback for
    spread/flow reference.
  - `external`: no synthetic fallback for reference; stale feeds leave gaps
    rather than synthetic prices.
  - `synthetic`: external feeds and venue bots disabled; spread/flow only.

## Failure model

| Failure | Behavior |
| --- | --- |
| Identity unavailable/token expired | token provider retries on next bot cycle; 401 invalidates cache and retries once |
| Gateway unavailable/5xx | bot skips cycle, logs debug, retries; tracked orders remain for cancel retry |
| Private WS unavailable | bot still reconciles via periodic max-order refresh; WS reconnects with backoff |
| External feed down/stale | venue bot cancels its tracked quotes; hybrid falls back to synthetic reference |
| Bot process crash | graceful shutdown cancels tracked maker orders; hard crash can leave resting orders because no order-query API exists yet |
| Order filled before cancel | gateway returns `order_not_active`/`order_not_found`; treated as gone and slot replenished |

## Non-goals / future

- Per-bot inventory, balances, PnL or risk limits.
- Hard-crash order reconciliation via an order-query/read-model API.
- Guaranteed external price feed SLA or trading against real venues.
