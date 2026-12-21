# private-market-data

Authenticated private execution-report service: consumes Kafka `private.reports`,
routes each report only to connections authenticated for that participant,
serves a live-only WebSocket at `/v1/ws/private`, and projects durable order
state into PostgreSQL for authenticated REST order queries (`GET /v1/orders*`).
Architecture rationale lives in
[../../docs/components/private-market-data.md](../../docs/components/private-market-data.md);
client contract is in [../../docs/api.md](../../docs/api.md).

The service never consumes public `market.events`, never exposes order entry and
negotiates no presence/control-plane state in this slice.

## Layout

```text
apps/private-market-data/
  migrations/
    0001_private_history.sql  private_history.orders schema + list index
  src/
    main.rs                 tracing, config, PostgreSQL init, Kafka consumers, axum server
    lib.rs                  module wiring + public startup helpers
    config.rs               env config defaults/validation
    hub.rs                  participant -> broadcast sender + connection ids
    store.rs                migrations + idempotent order projection + order queries
    api/
      mod.rs                AppState + router (ws, health, GET /v1/orders*)
      auth.rs               Bearer JWT + read scope checks
      error.rs              REST error envelope
      http.rs               GET /v1/health
      orders.rs             GET /v1/orders and /v1/orders/{order_id}
      ws.rs                 auth handshake, post-auth ops, session event handling
    ingest/
      mod.rs
      kafka.rs              live private.reports consumer at end offsets
      history.rs            durable consumer -> PostgreSQL orders (commit after tx)
```

Shared JSON message formatting (`exchange_api::messages`), WebSocket session
transport (`exchange_api::ws`: `WsSession`, queue/broadcast outbound, ping/pong,
idle and write timeouts), JWT/JWKS verification (`exchange_auth`), and
decimal/symbol metadata (`exchange_domain`) live in workspace crates.

## Configuration

Local defaults live in [`dev.env`](dev.env). Authentication verifies JWTs
offline using cached identity JWKS; identity is not on the report delivery
path.

| Env | Default | Purpose |
| --- | --- | --- |
| `PRIVATE_DATA_ADDR` | `127.0.0.1:8083` | HTTP/WebSocket listen address |
| `PRIVATE_DATA_KAFKA_BROKERS` | `127.0.0.1:9092` | Kafka brokers |
| `PRIVATE_DATA_KAFKA_TOPIC` | `private.reports` | private report topic |
| `PRIVATE_DATA_DATABASE_URL` | `postgres://exchange:exchange@127.0.0.1:55432/identity` | PostgreSQL URL; creates/uses schema `private_history` |
| `PRIVATE_DATA_HISTORY_GROUP_ID` | `private-market-data-history` | stable Kafka consumer group for order history projection |
| `PRIVATE_DATA_SYMBOLS` | `BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001` | temporary `SYMBOL:TICK:LOT` metadata |
| `PRIVATE_DATA_JWKS_URL` | `http://127.0.0.1:8084/.well-known/jwks.json` | identity JWKS endpoint (keys cached) |
| `PRIVATE_DATA_JWT_ISSUER` | `http://127.0.0.1:8084` | expected JWT `iss` |
| `PRIVATE_DATA_JWT_AUDIENCE` | `exchange` | expected JWT `aud` |
| `PRIVATE_DATA_JWT_LEEWAY_SECONDS` | `30` | verifier clock-skew leeway |
| `PRIVATE_DATA_AUTH_TIMEOUT_SECONDS` | `5` | time allowed for the initial `auth` frame |
| `PRIVATE_DATA_IDLE_TIMEOUT_SECONDS` | `60` | WebSocket idle timeout without client traffic |
| `PRIVATE_DATA_SLOW_QUEUE` | `256` | per-participant broadcast buffer capacity |

## WebSocket protocol

Connect to `ws://<addr>/v1/ws/private`, send within the auth timeout:

```json
{ "op": "auth", "token": "<jwt>" }
```

Server replies:

```json
{ "type": "auth_ok", "participant": "acct_...", "ts": "..." }
```

- Invalid/missing/expired JWT, missing `read` scope, or a non-auth frame before
  auth closes `4401 unauthorized`.
- No auth before the timeout closes `4408 auth_timeout`.
- JWKS/key backend unavailable with no cached keys closes `1013 auth_unavailable`.
- JWT expiry is checked at handshake only; reconnect/auth after expiry.
- After auth the connection receives every `private.reports` message for that
  participant from JWT `sub` (all symbols, multiple connections allowed).
- Supported post-auth client ops: `ping` → `pong`. Other ops return an `error`.
- Slow consumers (broadcast lag past `PRIVATE_DATA_SLOW_QUEUE` or a blocked write) close `1013 slow_consumer`.
- Live-only: no replay or buffering for disconnected clients; reconnects can
  reconcile current order state through `GET /v1/orders*`.

Report JSON messages cover `ack`, `reject`, `cancel_ack`, `fill` and `done` as
specified in [../../docs/api.md](../../docs/api.md).

## REST order queries

Both endpoints require Bearer JWT `read` scope and expose only the caller's own
orders (`sub`):

- `GET /v1/orders/{order_id}?symbol=SYMBOL` — one order object; `symbol` is
  required because order ids are per-symbol.
- `GET /v1/orders?symbol=&status=&after=&limit=` — chronological ascending
  list with opaque keyset cursor; status `open` matches `open` and
  `partially_filled`; default limit 100, max 1000.

Order state is materialized from `private.reports`: Ack inserts an open order,
Fill updates filled/remaining aggregates, CancelAck marks cancelled, and Done
sets terminal status/authoritative quantities. Updates are guarded by
`(command_seq, report_index)` so replay is idempotent. Only `orders` is stored;
fills/raw events are not persisted, so there is no `/v1/fills` endpoint.

## Kafka and multi-replica behavior

Two consumers read `private.reports`:

- The live WebSocket consumer manually assigns all partitions at their current
  end offsets (unique consumer group per process, no offset commits). Reports
  are routed to local authenticated connections only; every replica reads the
  full topic and filters by participant.
- The history consumer uses a stable group (`PRIVATE_DATA_HISTORY_GROUP_ID`),
  starts at `earliest` for a new group, applies each report to PostgreSQL in a
  transaction, and commits the Kafka offset synchronously only after the DB
  transaction commits. DB errors retry the current record without committing;
  malformed reports are logged/skipped. Multiple replicas share the group and
  divide partitions.

A future report-router/presence architecture can avoid the duplicated live
fan-out.

## Local dev

With the local stack (`./scripts/dev.sh deps-up`) running, start `identity`
(`./scripts/dev.sh identity`) and register/login to obtain a JWT. Start the
private service in another terminal:

```sh
./scripts/dev.sh private-data
```

Connect a WebSocket client to `ws://127.0.0.1:8083/v1/ws/private` and send
`{"op":"auth","token":"<jwt>"}`. Submit orders through
`./scripts/dev.sh gateway` using the same JWT as `Authorization: Bearer` to see
`ack`, `fill`, `done` and `cancel_ack` messages.

## Tests

```sh
cargo test -p private-market-data
```

Full-stack ignored tests (PostgreSQL + identity + Kafka + engine-pod + gateway + private service):

```sh
./scripts/e2e.sh
```
