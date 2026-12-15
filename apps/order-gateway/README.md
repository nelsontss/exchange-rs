# order-gateway

REST edge for order entry. Architecture and design rationale live in
[../../docs/components/order-gateway.md](../../docs/components/order-gateway.md);
client contract is [../../docs/api.md](../../docs/api.md).

Status: first scaffold implemented with `POST /v1/orders`,
`POST /v1/orders/{order_id}/cancel` and `GET /v1/health` against one engine
pod. OAuth, control-plane symbol/placement watch, pod selection, private
WebSocket/report consumption, queries, idempotency and rate limits are future
work.

## Layout

```text
apps/order-gateway/src/
  main.rs          tracing, env config, axum server boot
  lib.rs
  config.rs        env config defaults and validation
  client.rs        PodCommandClient trait + tonic SymbolService adapter
  money.rs         exact decimal-string <-> ticks/lots conversion and symbol specs
  api/
    mod.rs         AppState and REST router
    orders.rs      submit/cancel/health handlers and DTOs
    error.rs       API error envelope and pod rejection/RPC mapping
    tests.rs       HTTP router tests with a fake pod client
```

## Configuration

| Env | Default | Purpose |
| --- | --- | --- |
| `ORDER_GATEWAY_ADDR` | `127.0.0.1:8081` | HTTP listen address |
| `ORDER_GATEWAY_POD_URL` | `http://127.0.0.1:50051` | single engine-pod gRPC URL |
| `ORDER_GATEWAY_DEV_PARTICIPANT` | `dev` | participant used when no `X-Participant-Id` header is sent |
| `ORDER_GATEWAY_SYMBOLS` | `BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001` | temporary `SYMBOL:TICK:LOT` metadata for decimal conversion |
| `ORDER_GATEWAY_REQUEST_TIMEOUT_MS` | `5000` | per-command gRPC deadline |

Temporary seams for this slice:

Local dev defaults live in [`dev.env`](dev.env) and are loaded by
`./scripts/dev.sh gateway`.

- Participant resolution reads `X-Participant-Id` or falls back to
  `ORDER_GATEWAY_DEV_PARTICIPANT`; replace with OAuth later.
- Symbol tick/lot metadata comes from `ORDER_GATEWAY_SYMBOLS`; replace with the
  control-plane symbol watch later.
- The pod URL is a direct env target; no symbol-to-pod routing/epochs yet.
- gRPC uses a lazy channel, so the gateway starts before the pod and returns
  `503 service_unavailable` while the pod is unreachable.

## Endpoints

- `POST /v1/orders` — decimal-string `price`/`quantity`, optional
  `time_in_force` (default `gtc`), returns `201` with `request_id` and `order`.
- `POST /v1/orders/{order_id}/cancel` — body `{request_id, symbol}`, returns
  `200` with `request_id` and `order`.
- `GET /v1/health` — `{"status":"ok","ts":"..."}`.

Responses currently omit timestamps; `created_at`/`updated_at` or command `ts`
can be added later additively once order lifecycle timestamps are owned by the
pod/projection.

## Local dev

With the local stack running (`./scripts/dev.sh up`), start the gateway in
another terminal:

```sh
./scripts/dev.sh gateway
```

Then call it:

```sh
curl -sS -X POST http://127.0.0.1:8081/v1/orders \
  -H 'content-type: application/json' \
  -H 'x-participant-id: acct-1' \
  -d '{"request_id":"req-001","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5"}'
```

## Tests

```sh
cargo test -p order-gateway
```
