# Order gateway — architectural internals

Status: basic REST scaffold implemented in `apps/order-gateway` (`POST
/v1/orders`, `POST /v1/orders/{order_id}/cancel`, `GET /v1/health`). OAuth,
control-plane symbol/placement cache, pod selection/epochs, private WS/report
routing, query endpoints, idempotency and rate limits are future work. Client
contract: [../api.md](../api.md). This document covers the gateway's runtime
architecture, boundaries and event/report topology.

## Role and boundary

The order gateway is the stateless edge for trading:

```mermaid
flowchart LR
    C["Trading clients / bots"] -->|"REST + private WS (TLS)"| G["Order gateway replica(s)"]

    subgraph GATEWAY["Order gateway (stateless)"]
        AUTH["Auth / rate limit / validation"]
        ROUTE["symbol → pod/epoch router"]
        WS["Private WS sessions"]
        RPATH["private.reports consumer<br/>or report router"]
    end

    G --> AUTH --> ROUTE
    ROUTE -->|"gRPC commands"| P["Engine pods"]
    P -->|"order info / reject (RPC)"| ROUTE
    ROUTE -->|"201 / 4xx"| C
    K[(private.reports)] --> RPATH --> WS -->|"fill/done/cancel_ack"| C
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
    participant W as Private WS

    C->>G: POST /v1/orders (REST, Bearer token)
    G->>G: authn/scope, parse/validate, decimal→ticks/lots, rate limit
    alt gateway-level invalid / rate limited / overloaded
        G-->>C: 400 / 429 / 503 (not sequenced)
    else valid
        G->>P: SubmitOrder(request_id, participant, symbol, terms, epoch future)
        P->>P: mailbox try_send; full → Overloaded
        P-->>G: accepted order terms + order_id | reject code
        G-->>C: 201 weak order info | 422/409/503
    end
    P-)K: private reports asynchronously (fill/done/reject)
    K--)G: consume/filter/dedupe
    G--)W: push report JSON
    W--)C: fill/done/cancel_ack (live-only)
```

### Rate limiting architecture

Order commands are rate limited per participant before body parsing/handler
execution:

- `tower-rate-limit-fred` enforces GCRA atomically in Redis via Lua; multiple
  gateway replicas share one `order-gateway:rate-limit:orders:{participant}` key
  so quotas are global across replicas.
- The temporary key extractor uses `X-Participant-Id` (fallback dev
  participant); OAuth will replace it without changing the limiter.
- Submit and cancel share the order-entry budget; `GET /v1/health` is not
  limited.
- Quota: configurable `per_second` (1–1000, mapped to GCRA emission interval)
  and `burst` (`u16` capacity).
- Fred pool sets a per-command timeout so Redis stalls cannot hang requests.
- Failure policy is currently **fail-open**: `fail_open(true)` allows commands
  and logs limiter errors when Redis is unavailable. Startup also fails open
  with a warning. This prioritizes availability over strict quota during a
  Redis outage; add alerting/monitoring and later consider a local fallback
  limiter or circuit breaker.
- `429` responses are rewritten to the standard JSON error envelope while
  preserving `Retry-After`; `request_id` is omitted because the JSON body has
  not been parsed yet.

### Current scaffold seams

Until the control plane exists, the implemented gateway uses explicitly
temporary boundaries:

- one `ORDER_GATEWAY_POD_URL` target (no symbol→pod selection or epochs),
- `X-Participant-Id` header or `ORDER_GATEWAY_DEV_PARTICIPANT` fallback instead
  of OAuth,
- `ORDER_GATEWAY_SYMBOLS=SYMBOL:TICK:LOT,...` for decimal conversion instead of
  a watched symbol registry,
- cancel requests carry `symbol` in the body because pod order ids are
  per-symbol.

### Validation and normalization boundary

- Gateway performs stateless validation: JSON shape, decimal-string price/
  quantity parsing against cached symbol metadata (tick, lot, limits, price
  band), `request_id`/identifier syntax, auth scope, rate limits. Invalid
  requests never reach a pod and are not sequenced/retried as commands.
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

- Producer: per-symbol Event Projector writes `private.reports` keyed by
  `participant:symbol`, with deterministic `event_id`/`fill_id`, ordering per
  participant/symbol, and at-least-once delivery.
- Consumer: private WS gateway/report router consumes `private.reports`, adds
  target participant-only information, dedupes, and pushes live `api.md` JSON
  over the authenticated WS.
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
`GET /v1/orders` and `GET /v1/fills` from its last cursor, then consumes live
reports. Duplicate/overlapping reports are expected and deduped by `event_id`/
`fill_id`. Fills may arrive before the REST `201`; correlate by `request_id`
then `order_id`.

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
- Implemented: REST submit/cancel/health scaffold, decimal tick/lot conversion
  with temporary symbol config, dev participant seam, pod outcome/error
  mapping, lazy gRPC channel, shared Redis GCRA rate limits with fail-open.
- Not yet implemented: OAuth token format/provider, control-plane symbol/placement
  watch, pod/symbol routing, REST query endpoints, private WS/report-router
  consumption, request-id idempotency storage, epoch fencing, distributed
  observability/metrics for limiter fail-open alerts.
- Private WS may be a separate app consuming `private.reports`; the routing
  architecture above is independent of whether it shares the REST gateway
  process.
