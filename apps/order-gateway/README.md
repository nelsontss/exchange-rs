# order-gateway

REST edge for order entry. Architecture and design rationale live in
[../../docs/components/order-gateway.md](../../docs/components/order-gateway.md);
client contract is [../../docs/api.md](../../docs/api.md).

Status: first scaffold implemented with `POST /v1/orders`,
`POST /v1/orders/{order_id}/cancel` and `GET /v1/health` against one engine
pod. Trading endpoints require a Bearer JWT issued by `identity` and `trade`
scope, verified offline via `exchange-auth` cached JWKS. Order history queries
(`GET /v1/orders*`) are served by `private-market-data` from its PostgreSQL
order read model; the gateway stays command-only with no database dependency.
Control-plane symbol/placement watch, pod selection, idempotency and rate
limits are future work.

## Layout

```text
apps/order-gateway/src/
  main.rs          tracing, env config, axum server boot
  lib.rs
  config.rs        env config defaults and validation
  client.rs        PodCommandClient trait + tonic SymbolService adapter
  api/
    mod.rs         AppState and REST router
    orders.rs      submit/cancel/health handlers and DTOs
    auth.rs        Bearer JWT extraction + scope check
    error.rs       API error envelope and pod rejection/RPC mapping
    tests.rs       HTTP router tests with a fake pod client
```

## Configuration

| Env | Default | Purpose |
| --- | --- | --- |
| `ORDER_GATEWAY_ADDR` | `127.0.0.1:8081` | HTTP listen address |
| `ORDER_GATEWAY_POD_URL` | `http://127.0.0.1:50051` | single engine-pod gRPC URL |
| `ORDER_GATEWAY_JWKS_URL` | `http://127.0.0.1:8084/.well-known/jwks.json` | identity JWKS endpoint (keys cached) |
| `ORDER_GATEWAY_JWT_ISSUER` | `http://127.0.0.1:8084` | expected JWT `iss` |
| `ORDER_GATEWAY_JWT_AUDIENCE` | `exchange` | expected JWT `aud` |
| `ORDER_GATEWAY_JWT_LEEWAY_SECONDS` | `30` | verifier clock-skew leeway |
| `ORDER_GATEWAY_SYMBOLS` | `BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001` | temporary `SYMBOL:TICK:LOT` metadata for decimal conversion |
| `ORDER_GATEWAY_REQUEST_TIMEOUT_MS` | `5000` | per-command gRPC deadline |

Temporary seams for this slice:

Local dev defaults live in [`dev.env`](dev.env) and are loaded by
`./scripts/dev.sh gateway`.

- Participant resolution uses the verified JWT `sub`; missing/invalid/expired
  tokens return `401 unauthorized`, missing `trade` scope returns `403
  forbidden`, and key-backend failure with no cached JWKS returns `503
  service_unavailable`.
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

Start identity (`./scripts/dev.sh identity`), register/login to obtain a token,
then call the gateway:

```sh
curl -sS -X POST http://127.0.0.1:8084/v1/auth/register \
  -H 'content-type: application/json' \
  -d '{"username":"alice","password":"password-123"}'

TOKEN=$(curl -sS -X POST http://127.0.0.1:8084/v1/auth/login \
  -H 'content-type: application/json' \
  -d '{"username":"alice","password":"password-123"}' |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

curl -sS -X POST http://127.0.0.1:8081/v1/orders \
  -H 'content-type: application/json' \
  -H "authorization: Bearer $TOKEN" \
  -d '{"request_id":"req-001","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5"}'
```

## Tests

```sh
cargo test -p order-gateway
```
