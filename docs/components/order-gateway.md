# Order gateway — architectural internals

Status: basic REST command scaffold implemented in `apps/order-gateway`
(`POST /v1/orders`, `POST /v1/orders/{order_id}/cancel`, `GET /v1/health`) with
Bearer JWT verification (`exchange-auth`) and `trade` scope enforcement.
Identity is a separate service (`identity`); private WS and REST order history
queries (`GET /v1/orders*`) are implemented separately in
`private-market-data`, away from the command ack path. Control-plane
symbol/placement cache, pod selection/epochs, presence-based report routing,
idempotency and rate limits are future work. Client contract:
[../api.md](../api.md). This document covers the gateway's runtime
architecture, boundaries and event/report topology.

## Role and boundary

The order gateway is the stateless edge for trading:

```mermaid
flowchart LR
    C["Trading clients / bots"] -->|"REST + Bearer JWT (TLS)"| G["Order gateway replica(s)"]
    C -->|"register / login"| IDP["Identity provider"]
    C <-->|"private WS + REST order queries · JWT (TLS)"| PWS["Private market-data service"]
    IDP -.->|"JWKS (cached)"| G
    IDP -.->|"JWKS (cached)"| PWS

    subgraph GATEWAY["Order gateway (stateless)"]
        AUTH["JWT verify / scope / rate limit / validation"]
        ROUTE["symbol → pod/epoch router"]
    end

    G --> AUTH --> ROUTE
    ROUTE -->|"gRPC commands"| P["Engine pods"]
    P -->|"order info / reject (RPC)"| ROUTE
    ROUTE -->|"201 / 4xx"| C
    P -->|"private reports (async)"| K[(private.reports)]
    K -->|"live-only reports"| PWS -->|"fill/done/cancel_ack"| C
    CP["Control plane<br/>symbols · placement · presence"] -.->|"watch/cache"| G
    CP -.->|"presence updates"| G
```

It owns client connections and request/response translation, but **no
authoritative order state**. Caches of symbols/placement are read-mostly and
disposable; the pod/WAL owns sequencing and durability.

## Request lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant P as Engine pod
    participant K as private.reports
    participant W as Private market-data service

    C->>G: POST /v1/orders (REST, Bearer JWT)
    G->>G: verify JWT via cached JWKS + trade scope, parse/validate, decimal→ticks/lots, rate limit
    alt gateway-level invalid / rate limited / overloaded
        G-->>C: 400 / 429 / 503 (not sequenced)
    else valid
        G->>P: SubmitOrder(request_id, participant, symbol, terms, epoch future)
        P->>P: mailbox try_send; full → Overloaded
        P-->>G: accepted order terms + order_id | reject code
        G-->>C: 201 weak order info | 422/409/503
    end
    P-)K: private reports asynchronously (fill/done/reject)
    K--)W: consume/filter by participant
    W--)C: fill/done/cancel_ack (live-only)
```

### Current scaffold seams

Until the control plane exists, the implemented gateway uses explicitly
temporary boundaries:

- one `ORDER_GATEWAY_POD_URL` target (no symbol→pod selection or epochs),
- `ORDER_GATEWAY_JWKS_URL`, `ORDER_GATEWAY_JWT_ISSUER`,
  `ORDER_GATEWAY_JWT_AUDIENCE` (JWT verified offline via `exchange-auth` cached
  JWKS; identity is not on the ack path; participant comes from `sub`),
- `ORDER_GATEWAY_SYMBOLS=SYMBOL:TICK:LOT,...` for decimal conversion instead of
  a watched symbol registry,
- cancel requests carry `symbol` in the body because pod order ids are
  per-symbol.

### Validation and normalization boundary

- Gateway performs stateless validation: Bearer JWT signature/issuer/audience/
  expiry (`401 unauthorized`), required `trade` scope (`403 forbidden`), JSON
  shape, decimal-string price/quantity parsing against cached symbol metadata
  (tick, lot, limits, price band), `request_id`/identifier syntax, rate limits.
  Invalid requests never reach a pod and are not sequenced/retried as commands.
  Verifier key backend unavailable with no cached JWKS returns `503
  service_unavailable` (fail closed). JWT verification is identical for user
  access tokens and OAuth client-credentials tokens (bot tokens carry optional
  `client_id` and `sub` = owner participant).
- Internal command values are integer ticks/lots; floating point is never used
  for money.
- Symbol metadata and `symbol → pod/epoch` routing come from control-plane
  watches cached in memory. Watch loss uses cached values until reconnect.

### Command/response consistency

- Commands are synchronous gRPC request/response (`SubmitOrder`/`CancelOrder`)
  to the owning pod. A `201`/`200` means **durable and applied**, not resting:
  only order terms + assigned `order_id` are returned. Execution state arrives
  asynchronously via `private.reports`.
- The gateway forwards `request_id` unchanged and never mints a new one on
  retry. `request_id` idempotency/outcome storage belongs to the pod/WAL; a
  gateway response cache is only an optimization and cannot be the source of
  truth across replicas/restarts.
- A client session is pinned to one gateway replica so its own commands do not
  race across gateway replicas. Cross-client order is arrival order at the
  pod's mailbox.
- Gateway-level rejects (`invalid_request`, `rate_limited`, `overloaded`) are
  not sequenced or stored; clients retry with the same `request_id` once
  condition clears. Engine-level rejects are pod responses and replayable.
- Epoch fencing (future): commands carry the gateway's believed epoch; pods
  reject stale epochs with typed `StaleEpoch`; clients retry after placement
  refresh.

## Private report delivery architecture

Reports are a Kafka projection, not an RPC return stream:

- Producer: the symbol actor projects public events and private reports,
  appends one frame per command to the ephemeral per-symbol spools, and the
  Public/Private Projectors publish `market.events`/`private.reports`
  at-least-once, keyed by `symbol`/`participant:symbol`,
  with deterministic globally unique `event_id`/`fill_id` and ordering per
  participant/symbol. It retries the current report forever until Kafka acks
  and checkpoints/WAL trimming wait for private acknowledgement; retries or
  recovery replay may repeat reports, so consumers dedupe by ID.
- Consumer: `private-market-data` consumes `private.reports`, verifies the
  client's JWT at WebSocket handshake and pushes live `api.md` JSON over
  `/v1/ws/private` only to that participant's connections. (A presence-based
  report router could later replace the fan-out consumer.)
- **Multi-replica routing problem:** a consumer group assigns each partition to
  one gateway replica, while the participant may be connected to a different
  replica. Two acceptable architectures:
  1. **Report router** consumes all private partitions, looks up
     `participant → gateway` via the presence service, and forwards only to the
     owning gateway over an authenticated internal channel.
  2. **Fan-out consumer per replica:** every gateway replica consumes the full
     private topic in its own consumer group and filters against its local
     connection map. Simpler, at the cost of duplicated read/network fan-out.
- Presence only maps participant to gateway/connection; stale presence may
  deliver to a gateway without the socket, in which case the report is dropped
  as live-only and the client recovers via REST reconciliation.
- Private topic requires separate ACLs/encryption/retention; public consumers
  must not read it. Never merge private fields into `market.events`.

### Live-only and reconciliation

`private.reports` is a durable transport, but the client's private stream is
**live-only**: reconnect does not replay missed Kafka records as a guaranteed
resume stream. On connect, client authenticates, reconciles via
`GET /v1/orders` (served by `private-market-data` from its PostgreSQL order
projection) from the last cursor you processed, then consume live reports.
Duplicate/overlapping reports are expected and deduped by `event_id`/
`fill_id`. Fills may arrive before the REST `201`; correlate by `request_id`
then `order_id`. Individual historical fills are not a persisted REST resource;
the order resource exposes filled/remaining aggregate state.

## Backpressure and failure model

- **Gateway → pod:** pod mailboxes are bounded and non-blocking; full mailbox
  is an immediate typed `Overloaded` for that symbol. Gateway returns `503`
  and does not queue indefinitely.
- **Kafka lag/down:** matching is unaffected; private reports lag. Clients
  reconnect/reconcile; gateway/apps alert on consumer lag. Unlike direct pod
  report streams, there is no per-gateway outbound report queue disconnect
  policy from the pod; gateway consumer lag is the backpressure point.
- **Slow WebSocket client:** bounded per-connection queue; disconnect/resync
  policy (market data closes `1013`; private stream live-only reconnect).
- **Gateway replica crash:** sessions drop; clients reconnect elsewhere; pods
  keep matching and projecting; gateway holds no authoritative state.
- **Control plane unavailable:** use cached routing/config; pod remains
  authoritative and epoch fencing prevents stale ownership after recovery.

## Non-goals and open items

- No engine reads, no authoritative order book/order sequencing, no WAL.
- Implemented: REST submit/cancel/health scaffold, Bearer JWT verification and
  `trade` scope checks against `exchange-auth` cached JWKS, decimal tick/lot
  conversion with temporary symbol config, pod outcome/error mapping, lazy gRPC
  channel.
- Not yet implemented: control-plane symbol/place watch, pod/symbol routing,
  request-id idempotency storage, rate limits, epoch fencing. Private WS and
  REST order queries are implemented in the separate `private-market-data` app,
  which owns the PostgreSQL order read model; the gateway has no database
  dependency and stays off the query path. Presence-based report routing is
  future.
- Private WS is implemented in `private-market-data` consuming
  `private.reports`; a future report-router/presence architecture can replace
  its per-replica fan-out.
