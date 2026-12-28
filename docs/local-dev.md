# Local development

Local dev boots `engine-pod` with Kafka, an S3-compatible checkpoint store,
PostgreSQL and Kafka UI, plus the identity provider, order-gateway REST
scaffold, public market-data service, private market-data WebSocket service and
optional `market-simulator` demo bots.

## Prerequisites

- Rust toolchain (`stable`) and Cargo.
- Docker with Docker Compose v2+.

## Stack

`compose.yaml` defines:

| Service | Image / build | Local endpoint | Purpose |
| --- | --- | --- | --- |
| `kafka` | `apache/kafka:3.9.0` (KRaft, single node) | `127.0.0.1:9092` | Kafka topics (`engine.wal.commands`, `market.events`, `private.reports`) |
| `kafka-init` | `apache/kafka:3.9.0` | — | one-shot topic creation with `cleanup.policy=delete` |
| `s3` | `localstack/localstack:4.4` | `http://127.0.0.1:4566` | S3-compatible checkpoint objects |
| `s3-init` | `localstack/localstack:4.4` | — | one-shot bucket creation (`exchange-checkpoints`) |
| `postgres` | `postgres:17-alpine` | `127.0.0.1:55432` | identity users + refresh tokens |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.2` | `http://127.0.0.1:8080` | topic/record browser |
| `identity` | `Dockerfile` target `identity` (profile `app`) or `dev.sh identity` | `127.0.0.1:8084` | register/login, OAuth clients, JWT/JWKS, refresh/logout |
| `engine-pod` | `Dockerfile` target `engine-pod` (profile `app`) or `dev.sh pod` | `127.0.0.1:50051` | pod (containerized or host Cargo) |
| `order-gateway` | `Dockerfile` target `order-gateway` (profile `app`) or `dev.sh gateway` | `127.0.0.1:8081` | REST submit/cancel/health scaffold |
| `market-data` | `Dockerfile` target `market-data` (profile `app`) or `dev.sh market-data` | `127.0.0.1:8082` | public REST book snapshot + live-only WS |
| `private-market-data` | `Dockerfile` target `private-market-data` (profile `app`) or `dev.sh private-data` | `127.0.0.1:8083` | authenticated private WS + REST order history queries |
| `exchange-ui` | `apps/exchange-ui/Dockerfile` (profile `app`) or `dev.sh ui` | `http://localhost:3000` (Compose), `http://localhost:5173` (Vite) | trading terminal and same-origin API proxy |
| `market-simulator` | `Dockerfile` target `market-simulator` (profile `app`) or `dev.sh simulator` | outbound only | demo venue/spread/flow bots through OAuth + gateway |

The pod uses the real Kafka producer/consumer client paths (`acks=all`,
idempotent producer, topic retention/fallback) and the S3 API through
`object_store`; only the deployments are single-node local containers.

## Quickstart

Start dependencies and run the pod via Cargo in one terminal:

```sh
./scripts/dev.sh up
```

In another terminal, interact with the pod over gRPC; see
[Interacting over gRPC](#interacting-over-grpc) below.

Other lifecycle commands:

```sh
./scripts/dev.sh deps-up    # Kafka, S3, PostgreSQL, Kafka UI, topics/bucket only
./scripts/dev.sh pod        # pod via Cargo against running dependencies
./scripts/dev.sh identity    # identity provider via Cargo against local PostgreSQL
./scripts/dev.sh gateway    # order-gateway REST scaffold via Cargo against local pod
./scripts/dev.sh market-data # public market-data REST/WS service against local pod/Kafka
./scripts/dev.sh private-data # private market-data WS service against local Kafka + identity JWKS
./scripts/dev.sh simulator   # demo market-maker/flow bots through OAuth + gateway
./scripts/dev.sh ui         # Vite after npm ci --prefix apps/exchange-ui
./scripts/dev.sh topics     # list Kafka topics
./scripts/dev.sh logs       # follow dependency logs
./scripts/dev.sh down       # stop containers, keep volumes
./scripts/dev.sh reset      # stop containers and wipe .dev + Kafka/S3/PostgreSQL volumes
```

## Identity provider

Start PostgreSQL with `./scripts/dev.sh deps-up`, then run identity in another
terminal:

```sh
./scripts/dev.sh identity
```

Register a user and login for a JWT access token:

```sh
curl -sS -X POST http://127.0.0.1:8084/v1/auth/register \
  -H 'content-type: application/json' \
  -d '{"username":"alice","password":"password-123"}'

TOKEN=$(curl -sS -X POST http://127.0.0.1:8084/v1/auth/login \
  -H 'content-type: application/json' \
  -d '{"username":"alice","password":"password-123"}' |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
```

Inspect identity endpoints:

```sh
curl -sS http://127.0.0.1:8084/.well-known/jwks.json
curl -sS http://127.0.0.1:8084/v1/auth/me -H "authorization: Bearer $TOKEN"
```

Access tokens last 15 minutes; login also returns a rotating refresh token for
`POST /v1/auth/refresh`, and `POST /v1/auth/logout` revokes its session family.
Create an OAuth client for bots and exchange client credentials for a JWT:

```sh
CLIENT=$(curl -sS -X POST http://127.0.0.1:8084/v1/oauth/clients \
  -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"name":"bot","scopes":["read","trade"]}')
CLIENT_ID=$(printf '%s' "$CLIENT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["client_id"])')
CLIENT_SECRET=$(printf '%s' "$CLIENT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["client_secret"])')

BOT_TOKEN=$(curl -sS -X POST http://127.0.0.1:8084/v1/oauth/token \
  -u "$CLIENT_ID:$CLIENT_SECRET" \
  -H 'content-type: application/x-www-form-urlencoded' \
  -d 'grant_type=client_credentials' |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
```

Use `BOT_TOKEN` exactly like `$TOKEN` on the gateway or private WebSocket.
See [components/identity.md](components/identity.md) and
[`apps/identity/README.md`](../apps/identity/README.md).

## REST order gateway

In another terminal, run the gateway against the local pod; trading endpoints
require the identity JWT:

```sh
./scripts/dev.sh gateway
```

Then submit/cancel with `curl` using `Authorization: Bearer $TOKEN`:

```sh
curl -sS -X POST http://127.0.0.1:8081/v1/orders \
  -H 'content-type: application/json' \
  -H "authorization: Bearer $TOKEN" \
  -d '{
    "request_id": "req-001",
    "symbol": "BTC-USD",
    "side": "buy",
    "price": "100.50",
    "quantity": "1.5"
  }'

curl -sS -X POST http://127.0.0.1:8081/v1/orders/1/cancel \
  -H 'content-type: application/json' \
  -H "authorization: Bearer $TOKEN" \
  -d '{"request_id":"req-002","symbol":"BTC-USD"}'

curl -sS http://127.0.0.1:8081/v1/health
```

The gateway verifies JWTs offline against identity JWKS; missing/invalid tokens
return `401 unauthorized`, a token without `trade` scope returns `403 forbidden`,
and meeting the participant in `sub` automatically resolves the participant
(the old `x-participant-id` header is ignored). Symbol tick/lot metadata is
temporary config in `apps/order-gateway/dev.env`; pod selection is a single
`ORDER_GATEWAY_POD_URL`. Cancel requests include `symbol` because order ids are
assigned per symbol. Successful submit/cancel responses contain order terms and
omit timestamps in this slice.

## Public market-data service

Start the service against the local pod and Kafka:

```sh
./scripts/dev.sh market-data
```

Fetch a lazy public book snapshot (first call seeds from engine-pod gRPC):

```sh
curl -sS 'http://127.0.0.1:8082/v1/book/BTC-USD?depth=20'
curl -sS 'http://127.0.0.1:8082/v1/candles/BTC-USD?interval=1m&limit=200'
```

Connect a WebSocket client to `ws://127.0.0.1:8082/v1/ws/market` and send:

```json
{ "op": "subscribe", "id": "sub-1", "symbol": "BTC-USD", "channels": ["book", "trades"] }
```

The WebSocket is live-only: no snapshot push or `after` replay; subscriptions
work even before the symbol book is loaded. REST book snapshot endpoints are
loaded lazily per symbol. See [components/market-data.md](components/market-data.md).

## Private market-data service

Start the authenticated private reports WebSocket service:

```sh
./scripts/dev.sh private-data
```

Connect to `ws://127.0.0.1:8083/v1/ws/private` and authenticate with the JWT
login access token:

```json
{ "op": "auth", "token": "<jwt>" }
```

The server verifies the JWT offline via cached identity JWKS and replies
`auth_ok`, then pushes live `private.reports` only for the participant in `sub`
(no subscribe op, no replay). Submit orders through the gateway with the same
`Authorization: Bearer $TOKEN` to see `ack`, `fill`, `done` and `cancel_ack`
messages. Invalid/expired/missing-scope tokens close `4401`; missing auth within
5s closes `4408`; unavailable JWKS with no cached keys closes `1013
auth_unavailable`. See
[components/private-market-data.md](components/private-market-data.md).

### Query projected orders

`private-market-data` also projects `private.reports` into PostgreSQL
schema `private_history` (table `orders`) with a durable Kafka consumer and exposes
authenticated order queries on the same host/port:

```sh
curl -sS "http://127.0.0.1:8083/v1/orders/{order_id}?symbol=BTC-USD" \
  -H "authorization: Bearer $TOKEN"

curl -sS "http://127.0.0.1:8083/v1/orders?symbol=BTC-USD&status=open&limit=100" \
  -H "authorization: Bearer $TOKEN"
```

Queries require `read` scope and only return the caller's own orders. The
history consumer uses stable group `PRIVATE_DATA_HISTORY_GROUP_ID` and commits
Kafka offsets after each PostgreSQL transaction; `GET /v1/fills` is not part
of the contract.

## Market simulator

With PostgreSQL, identity, engine-pod, gateway and (optionally) market-data
running, start the demo bots in another terminal:

```sh
./scripts/dev.sh simulator
```

`apps/identity/dev.env` seeds demo OAuth clients (`sim_binance`,
`sim_coinbase`, `sim_spread_1/2`, `sim_flow_1`) for local dev. In default
`hybrid` mode the simulator:
- quotes at fresh Binance/Coinbase public best bid/ask through venue bots,
- runs post-only spread ladders and IOC flow bots around the composite price,
- falls back to the synthetic reference when external feeds are stale/down,
- tracks fills over `/v1/ws/private` and cancels resting orders on shutdown.

Check the live public book and trades through market-data:

```sh
curl -sS 'http://127.0.0.1:8082/v1/book/BTC-USD?depth=10'
```

Set `MARKET_SIM_FEED_MODE=synthetic` to disable external feeds/venue bots, or
`MARKET_SIM_FEED_MODE=external` to disable synthetic fallback. External public
feeds are optional demo inputs and may be blocked/rate-limited; see
[`apps/market-simulator/README.md`](../apps/market-simulator/README.md) and
[components/market-simulator.md](components/market-simulator.md).

## What you can inspect

- **Identity/private/market-history PostgreSQL:** `postgres://exchange:exchange@127.0.0.1:55432/identity` (identity tables in `public`; private order history in schema `private_history`; public trade history in schema `market_history`)
  (users and hashed refresh-token sessions).
- **Kafka topics:** `http://127.0.0.1:8080` (Kafka UI). Records are binary
  protobuf/WAL frames, so keys and offsets are visible but payloads are raw
  bytes.
- **Public market events:** `market.events`, keyed by symbol.
- **Private reports:** `private.reports`, keyed by `participant:symbol`.
- **WAL frames:** `engine.wal.commands`, keyed by symbol.
- **Local WAL:** `.dev/engine-pod/data/<symbol>/wal/`.
- **Checkpoints:** bucket `exchange-checkpoints`, prefix `engine-pod/`, in the
  local S3 container. The host can inspect it through the S3 API at
  `http://127.0.0.1:4566` with dev credentials `test` / `test`; the Compose S3
  container also has `aws`/`awslocal` available.

## Interacting over gRPC

The pod registers gRPC server reflection, so `grpcurl`/`grpcui`/Postman work
without passing the proto file. Examples with `grpcurl`:

```sh
grpcurl -plaintext 127.0.0.1:50051 list

grpcurl -plaintext \
  -d '{
    "request_id": "req-001",
    "participant": "acct-1",
    "symbol": "BTC-USD",
    "side": "SIDE_BUY",
    "price_ticks": 10050,
    "quantity_lots": 10,
    "time_in_force": "TIME_IN_FORCE_GTC"
  }' \
  127.0.0.1:50051 exchange.v1.SymbolService/SubmitOrder

grpcurl -plaintext \
  -d '{
    "request_id": "req-002",
    "participant": "acct-1",
    "symbol": "BTC-USD",
    "order_id": "1"
  }' \
  127.0.0.1:50051 exchange.v1.SymbolService/CancelOrder
```

Wire values are internal integer ticks/lots; order ids come from accepted
responses. Business rejections are normal RPC responses (`rejected.code`);
malformed wire input is gRPC `INVALID_ARGUMENT`; a stopped/WAL-failed symbol is
`UNAVAILABLE`. `grpcui -plaintext 127.0.0.1:50051` opens a browser UI.

## Configuration

Shared pod defaults live in
[`apps/engine-pod/dev.env`](../apps/engine-pod/dev.env) and are loaded by
Compose's `engine-pod` service and by `scripts/dev.sh pod`. Gateway defaults
live in [`apps/order-gateway/dev.env`](../apps/order-gateway/dev.env) and are
loaded by `scripts/dev.sh gateway`. Market-data defaults live in
[`apps/market-data/dev.env`](../apps/market-data/dev.env) and are loaded by
`scripts/dev.sh market-data`. Private market-data defaults live in
[`apps/private-market-data/dev.env`](../apps/private-market-data/dev.env) and
are loaded by `scripts/dev.sh private-data`. Identity defaults live in
[`apps/identity/dev.env`](../apps/identity/dev.env) and are loaded by
`scripts/dev.sh identity`. Simulator defaults live in
[`apps/market-simulator/dev.env`](../apps/market-simulator/dev.env) and are
loaded by `scripts/dev.sh simulator`. Caller environment variables override
them.

Host-run pod defaults applied by `scripts/dev.sh`:

| Variable | Value |
| --- | --- |
| `ENGINE_POD_ADDR` | `127.0.0.1:50051` |
| `ENGINE_POD_SYMBOLS` | `BTC-USD,ETH-USD` |
| `ENGINE_POD_DATA_DIR` | `<repo>/.dev/engine-pod/data` |
| `ENGINE_POD_CHECKPOINT_URL` | `s3://exchange-checkpoints/engine-pod` |
| `ENGINE_POD_CHECKPOINT_INTERVAL` | `100` |
| `ENGINE_POD_KAFKA_BROKERS` | `127.0.0.1:9092` |
| `AWS_ENDPOINT_URL_S3` | `http://127.0.0.1:4566` |

Host-run gateway defaults:

| Variable | Value |
| --- | --- |
| `ORDER_GATEWAY_ADDR` | `127.0.0.1:8081` |
| `ORDER_GATEWAY_POD_URL` | `http://127.0.0.1:50051` |
| `ORDER_GATEWAY_JWKS_URL` | `http://127.0.0.1:8084/.well-known/jwks.json` |
| `ORDER_GATEWAY_JWT_ISSUER` | `http://127.0.0.1:8084` |
| `ORDER_GATEWAY_JWT_AUDIENCE` | `exchange` |
| `ORDER_GATEWAY_JWT_LEEWAY_SECONDS` | `30` |
| `ORDER_GATEWAY_SYMBOLS` | `BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001` |
| `ORDER_GATEWAY_REQUEST_TIMEOUT_MS` | `5000` |

Host-run identity defaults:

| Variable | Value |
| --- | --- |
| `IDENTITY_ADDR` | `127.0.0.1:8084` |
| `IDENTITY_DATABASE_URL` | `postgres://exchange:exchange@127.0.0.1:55432/identity` |
| `IDENTITY_ISSUER` | `http://127.0.0.1:8084` |
| `IDENTITY_AUDIENCE` | `exchange` |
| `IDENTITY_ACCESS_TTL_SECONDS` | `900` |
| `IDENTITY_REFRESH_TTL_SECONDS` | `2592000` |
| `IDENTITY_LEEWAY_SECONDS` | `30` |
| `IDENTITY_DATA_DIR` | `.dev/identity` |
| `IDENTITY_SEED_CLIENTS` | unset (dev/E2E-only seeds `client_id:client_secret:participant_id:scopes;...`) |

Host-run market-data defaults:

| Variable | Value |
| --- | --- |
| `MARKET_DATA_ADDR` | `127.0.0.1:8082` |
| `MARKET_DATA_ENGINE_URL` | `http://127.0.0.1:50051` |
| `MARKET_DATA_KAFKA_BROKERS` | `127.0.0.1:9092` |
| `MARKET_DATA_KAFKA_TOPIC` | `market.events` |
| `MARKET_DATA_DATABASE_URL` | `postgres://exchange:exchange@127.0.0.1:55432/identity` |
| `MARKET_DATA_HISTORY_GROUP_ID` | `market-data-history` |
| `MARKET_DATA_SYMBOLS` | `BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001` |
| `MARKET_DATA_SLOW_QUEUE` | `256` |
| `MARKET_DATA_MAX_SUBSCRIPTIONS` | `100` |
| `MARKET_DATA_IDLE_TIMEOUT_SECONDS` | `60` |

Host-run private market-data defaults:

| Variable | Value |
| --- | --- |
| `PRIVATE_DATA_ADDR` | `127.0.0.1:8083` |
| `PRIVATE_DATA_KAFKA_BROKERS` | `127.0.0.1:9092` |
| `PRIVATE_DATA_KAFKA_TOPIC` | `private.reports` |
| `PRIVATE_DATA_DATABASE_URL` | `postgres://exchange:exchange@127.0.0.1:55432/identity` |
| `PRIVATE_DATA_HISTORY_GROUP_ID` | `private-market-data-history` |
| `PRIVATE_DATA_SYMBOLS` | `BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001` |
| `PRIVATE_DATA_JWKS_URL` | `http://127.0.0.1:8084/.well-known/jwks.json` |
| `PRIVATE_DATA_JWT_ISSUER` | `http://127.0.0.1:8084` |
| `PRIVATE_DATA_JWT_AUDIENCE` | `exchange` |
| `PRIVATE_DATA_JWT_LEEWAY_SECONDS` | `30` |
| `PRIVATE_DATA_AUTH_TIMEOUT_SECONDS` | `5` |
| `PRIVATE_DATA_IDLE_TIMEOUT_SECONDS` | `60` |
| `PRIVATE_DATA_SLOW_QUEUE` | `256` |

Host-run simulator defaults (full table in
[`apps/market-simulator/README.md`](../apps/market-simulator/README.md)):

| Variable | Value |
| --- | --- |
| `MARKET_SIM_IDENTITY_URL` | `http://127.0.0.1:8084` |
| `MARKET_SIM_GATEWAY_URL` | `http://127.0.0.1:8081` |
| `MARKET_SIM_FEED_MODE` | `hybrid` |
| `MARKET_SIM_MARKETS` | `BTC-USD:60000.00:0.01:0.0001,ETH-USD:3000.00:0.01:0.0001` |
| `MARKET_SIM_SPREAD_CLIENTS` | `sim_spread_1:sim-spread-1-secret,sim_spread_2:sim-spread-2-secret` |
| `MARKET_SIM_FLOW_CLIENTS` | `sim_flow_1:sim-flow-1-secret` |

Container-only overrides in Compose use service hostnames
(`kafka:29092`, `http://s3:4566`, `postgres:5432`, `http://identity:8084`,
`http://engine-pod:50051`), `0.0.0.0` listen addresses, and named data volumes
for the pod and identity signing key.

## Container parity mode

Run the six Rust applications and the trading terminal together. Stop any
host-run exchange binaries using the same ports first. Node and Rust are
only needed inside the build containers.

```sh
docker compose --profile app up -d --build
```

This starts PostgreSQL, Kafka, S3, Kafka UI, the initialized topics/bucket,
`identity` (seeding demo simulator clients from `apps/identity/dev.env`),
`engine-pod`, `order-gateway`, `market-data`, `private-market-data`,
`market-simulator` and `exchange-ui`. From the host:

- [trading terminal](http://localhost:3000) (Nginx)
- identity/JWKS: `http://127.0.0.1:8084` (`/.well-known/jwks.json`)
- gRPC pod: `127.0.0.1:50051`
- REST gateway: `http://127.0.0.1:8081`
- public market data: `http://127.0.0.1:8082` (`/v1/ws/market`)
- private market data: `http://127.0.0.1:8083` (`/v1/ws/private`)

The UI has a separate build context in `apps/exchange-ui`. Its Node stage
builds the Vite bundle. Nginx serves the SPA with deep-link fallback, gzip,
immutable hashed assets and a revalidated index. Its health check reads
the index. Browser API calls and both WebSocket upgrades use the same origin
and the routes listed [below](#public-trading-terminal). Compose passes
`MARKET_DATA_SYMBOLS` to the UI build, gateway and both data services.
Rebuild after changing it. Keep engine symbols and simulator markets in sync
when adding or removing pairs.

Use `docker compose --profile app logs -f identity engine-pod order-gateway
market-data private-market-data market-simulator exchange-ui` for application logs. The pod container
persists WAL in `engine-pod-data`; identity persists its signing key in
`identity-data`; users/refresh tokens, private order history and public trade history live in the
`postgres-data` volume; checkpoints still go to the S3 service. `docker compose --profile app down`
stops the stack; add `-v` (or run `./scripts/dev.sh reset`) to wipe volumes and
`.dev/`.

For faster iteration, keep using `./scripts/dev.sh pod`, `identity`, `gateway`,
`market-data`, `private-data` or `simulator` (host Cargo + cached target
directory) while dependencies remain in Compose.

## Testing recovery locally

**Local restart recovery:** stop the pod (Ctrl-C or compose stop), then run
`./scripts/dev.sh pod` (or compose up) again with the same state directory. The
pod reloads the checkpoint from S3 and replays the local WAL tail.

**Node-loss fallback:** with dependencies and at least one checkpoint present,
stop the pod and remove only local WAL data, keeping S3 checkpoints and Kafka:

```sh
rm -rf .dev/engine-pod/data
./scripts/dev.sh pod
```

A missing local WAL directory with Kafka configured triggers Kafka fallback
recovery from the checkpoint + `engine.wal.commands` tail. If retention gaps,
missing topics or broker unavailability break fallback, startup refuses that
symbol.

**Full reset:** `./scripts/dev.sh reset` removes `.dev/` and the Kafka/S3/
PostgreSQL volumes. Removing only `.dev/` is not a full reset: Kafka topics can
still be replayed by fallback recovery.

## Local-only without Docker

The pod still runs without Kafka or S3 for command-path work:

```sh
cargo run -p engine-pod
```

It uses local `file://<data_dir>/checkpoints` and does not spawn projectors or
run Kafka fallback.

## End-to-end tests

`./scripts/e2e.sh` runs the ignored full-stack scenario in `tests/e2e`:

```sh
./scripts/e2e.sh
```

It uses an isolated Compose project (`exchange-rs-e2e`), starts Kafka + S3 +
PostgreSQL, initializes topics/bucket, builds the debug `identity`, `engine-pod`,
`order-gateway`, `market-data`, `private-market-data` and `market-simulator`
binaries, then runs sequential scenarios covering:

- identity registration/login/JWKS, refresh rotation + reuse revocation, logout,
  `/me` auth, duplicate/bad-credential errors, OAuth client create/list/revoke,
  client-credentials token issuance/scope checks, and seeded dev clients,
- gateway `GET /v1/health` and REST input validation/error mapping,
- submit, crossing fill and cancel through REST → gRPC → WAL,
- `engine.wal.commands`, `market.events` and `private.reports` Kafka projections,
- S3 checkpoint upload,
- normal pod restart via checkpoint + local WAL tail,
- node-loss fallback from S3 checkpoint + Kafka WAL after removing local WAL data,
- public market-data lazy REST snapshot via engine-pod gRPC +
  live-only WebSocket delta/trade streaming, including unloaded-symbol
  subscriptions, ping/pong, errors and market-data restart,
- private market-data JWT auth (`4401`/`4408`), participant-isolated live
  report streaming (`ack`/`fill`/`done`/`cancel_ack`), read-only client checks
  and post-auth errors. Non-identity gateway/market-data/private E2E scenarios
  exchange pre-seeded E2E OAuth clients for JWTs instead of register/login.

The E2E instances listen on alternate ports (`50061`/`50063`/`50064`,
`18081`, `18086`/`18087`, `18088`/`18089`, `18082`/`18083`/`18084`/`18085`,
`18091`/`18092`/`18093`, `50065`) but still use the Compose Kafka/S3/PostgreSQL host ports
(`9092`/`4566`/`55432`); stop the normal local dev stack first if it is
running.
The script resets the isolated E2E volumes and `.dev/e2e` state and tears them
down on exit. With images and build cache warm the scenarios run in roughly
15–25 seconds; cold image pulls/builds take longer.

E2E is not part of `cargo test --workspace` or normal PR CI. The
`.github/workflows/e2e.yml` workflow runs it on manual dispatch, release
publishing, and version tags (`v*`).

## Limits

Local dev is single-node with replication factor 1, no TLS/SASL/ACLs and dev
credentials; `IDENTITY_SEED_CLIENTS` is dev/test-only and must stay unset in
production. It exercises the Kafka protocol/client path and S3 API objects,
not production HA, retention scale or security. The compose dependencies are
local-development tooling, not a production deployment definition.

## Interactive architecture preview

With Docker Compose and Python 3.9+ on macOS or Linux, start the stack
and leave the sampler running in the foreground:

```sh
docker compose -f compose.yaml -f compose.metrics.yaml --profile app up -d --build
python3 scripts/showcase_metrics.py
```

Open [the local service map](http://localhost:3000/showcase/#architecture).
Allow about 25 seconds for the first operation rates. Use the same
`--project NAME` for the sampler if you set a custom Compose project name.
Stop the sampler with Ctrl+C and run
`docker compose -f compose.yaml -f compose.metrics.yaml --profile app down`.
Run `python3 -B scripts/test_showcase_metrics.py` for the collector tests.

The map uses solid arrows from request caller to destination, including
JWKS lookups and book snapshot requests. Dashed arrows run from producer
to consumer for asynchronous delivery, including background snapshots and
recovery replay. Animation indicates the selected path, not current traffic.

The optional overlay mounts a separate output directory per Rust process.
Every ten seconds each process reports an aggregate rate measured over
elapsed time. Identity and gateway count non-health requests, the engine
counts live commands after application, the simulator counts outbound order
and cancel attempts, and each live feed counts incoming messages before
deduplication. Windows are independent. These rates are not additive.

The host disk meter measures the sampler host’s root filesystem, which can
differ from Docker Desktop’s virtual disk. The host sampler reads Docker CPU (100% per core), memory and cumulative
block I/O. It serves only numeric measurements, a timestamp and known service
names through the read-only Nginx mount at `/showcase/metrics.json`.
No Docker socket is mounted in a container. Rate files older than 25 seconds
are ignored. The browser hides snapshots older than 35 seconds. The diagram
shows the public ingress for context, even when running locally without a
tunnel. Bootstrap jobs and developer tools such as Kafka UI are outside the
trading path. The default local stack omits collection. The [AWS demo](deployment.md#github-pages-showcase) enables it.

## Public trading terminal

Use Node.js 22.12+ and npm. Start the stack and simulator as described above.
For a read-only connection to an already running stack only the public
market-data HTTP and WebSocket origin needs to be reachable from Vite.

```sh
cd apps/exchange-ui
npm ci
npm run dev
```

Open [the terminal](http://127.0.0.1:5173/trade/BTC-USD). Set
`MARKET_DATA_URL` to override the proxy target (default http://127.0.0.1:8082).
Pass the same `MARKET_DATA_SYMBOLS` to Vite and the service when changing pairs.
Vite embeds the symbol, tick and lot list at build time. For static deployment,
serve `dist/` with SPA fallback and proxy `/v1/book/`, `/v1/candles/` and
the WebSocket upgrade for `/v1/ws/market` to market-data on the same origin.

For trading, run identity, gateway and private-data alongside the pod and
market-data. Use **Sign in** or open `/register`. Authentication opens over
the selected pair and preserves the draft without submitting. Tokens are held
in memory and refresh automatically. Reloading clears the local session.
Sign out to revoke the refresh token. The Orders panel shows all pairs and
the latest 200 reports observed in this session. A reconnect refreshes open
orders and checks missing orders individually. It cannot replay missed fills.
After an ambiguous command failure, inspect orders before submitting again.

Browse `/markets` for configured pairs with four-second quotes and the
last hour of one-minute closes. Favorites are local to the browser. The
authenticated `/orders` directory pages oldest first, with market and status
filters. `/orders/{symbol}/{order_id}` opens the durable order and any reports
observed this session. Use `/account` to check your participant, scopes and
connection. At `/account/clients`, choose bot scopes (read by default), copy
the secret before closing the dialog, or revoke an active client. Revocation
stops future token issuance while existing tokens expire normally.

Use the same routes for static deployment as the Vite development proxy.

| Browser path | Vite upstream variable | Default port |
| --- | --- | --- |
| `/v1/auth/*` and `/v1/oauth/clients*` | `IDENTITY_URL` | 8084 |
| `/gateway/v1/orders*` (strip `/gateway` before forwarding) | `ORDER_GATEWAY_URL` | 8081 |
| `/v1/orders*` and `/v1/ws/private` (WebSocket upgrade) | `PRIVATE_DATA_URL` | 8083 |

The trade tape starts empty on each subscription. During WAL recovery public
projection can lag the snapshot. A quiet connection means no new offsets
for 30 seconds. Historical candles show the latest available UTC bucket.
Live candles are provisional until reconciled with REST history.
Use **View candle data** to read an exact, frozen table for the displayed
interval. Escape closes it. Keyboard selection of a bid or ask puts focus
on the ticket price. The depth bar compares displayed quantities on each side.

The UI job on pushes and pull requests runs formatting, unit tests,
TypeScript checks, a production build and Playwright accessibility smoke
tests with intercepted public data. The manual, release and version-tag E2E
workflow also runs the `@isolated` scenarios against fresh Rust services
without a simulator. Automated axe checks cover selected WCAG rules and
complement keyboard and viewport checks.

```sh
npm run format:check
npm test
npm run build
# No backend needed for this preview check on port 4173.
CHROME_CHANNEL=chrome npm run test:smoke
# Browser tests register a local account and submit/cancel a simulated order.
# Run with both default pairs, depth, trades and all trading services.
CHROME_CHANNEL=chrome npm run test:browser
# Target the running local Compose deployment instead of launching Vite.
# This includes the Nginx cache, compression and routing checks.
UI_BASE_URL=http://127.0.0.1:3000 CHROME_CHANNEL=chrome npm run test:browser
# Or install Playwright Chromium with npx playwright install chromium
# and run npm run test:browser without CHROME_CHANNEL.
# Set ISOLATED_UI_URL to a second UI backed by a disposable exchange with
# an empty BTC-USD book to also test matching, history pagination and OAuth management.
```
