# Communication — architectural internals

Companion to [../system-design.md](../system-design.md) §5. Client-facing
REST/WebSocket behavior remains [../api.md](../api.md). This document covers
the communication architecture: which paths carry commands versus events, how
ownership and backpressure flow across each link, and where the wire contract
can evolve.

## Two planes: commands and projections

```mermaid
flowchart LR
    subgraph CLIENT["Client edge"]
        C["Trading / market-data clients"]
        OG["Order gateway<br/>stateless REST routing edge"]
        MD["Public market-data service<br/>public WS"]
        PMD["Private market-data service<br/>authenticated private WS"]
    end

    subgraph PODS["Engine pods — one writer per symbol"]
        A["Symbol actor<br/>bounded mailbox + WAL"]
        WP["WAL Projector"]
        EP["Public + Private Projectors<br/>reliable per-symbol spools"]
    end

    subgraph BUS["Kafka — projection and recovery backbone"]
        WC[("engine.wal.commands<br/>key = symbol")]
        EV[("market.events<br/>key = symbol")]
        PR[("private.reports<br/>key = participant:symbol")]
    end

    CP["Control plane<br/>placement · epochs · presence"]
    IDP["Identity provider<br/>JWT + JWKS"]

    C -->|"register/login/client_credentials<br/>Bearer JWT / auth frame"| IDP
    IDP -.->|"JWKS"| OG
    IDP -.->|"JWKS"| PMD
    C -->|"REST commands · Bearer JWT"| OG
    C <-->|"private WS · JWT"| PMD
    OG -->|"gRPC SubmitOrder / CancelOrder"| A
    A -->|"sync order info / reject"| OG
    OG -->|"201 / typed error"| C
    PR -->|"private reports"| PMD
    PMD -->|"live-only reports"| C
    A -.->|"committed frames"| WP --> WC
    WC -.->|"node-loss fallback only"| A
    A -.->|"public/private frames (ephemeral disk spools)"| EP
    EP -.-> EV
    EP -.-> PR
    EV --> MD --> C
    CP -.->|"watch: symbol→pod, epoch, config"| OG
    CP -.->|"watch: leases, config"| A
    CP -.->|"presence lookup"| OG
```

The **command plane** is synchronous request/response from gateway to the
owning symbol actor. Its only durability boundary is the actor's local WAL:
fsync then apply before the RPC reply. The **projection plane** is asynchronous
Kafka traffic carrying public market events, private participant reports and
WAL frames for node-loss fallback. A slow or unavailable broker never sits on
the command/ack path; it only stalls projection progress, checkpoints and WAL
trimming.

Ownership follows the same split: gateways own client sessions and stateless
routing; symbol actors own sequencing, WAL and matching; Kafka consumers own
projected views. No component reads another component's mutable state.

## Links and protocols

| Link | Protocol | Transport | Notes |
| --- | --- | --- | --- |
| Client ↔ identity provider | register/login/refresh/logout/me + OAuth client management/token REST + public JWKS | TLS | issues Ed25519 JWT access tokens + rotating refresh tokens; bots use client_credentials and no refresh token |
| Client ↔ order gateway | REST submit/cancel with Bearer JWT | TLS | order entry is REST + `trade` scope; session pinned to one gateway |
| Client ↔ private market-data service | REST order queries + private WebSocket with `auth` JWT frame | TLS | `read` scope; order queries use Bearer JWT; WS JWT checked at handshake; live-only reports |
| Client ↔ public market-data service | public REST + WebSocket | TLS | book snapshots, candle history, deltas/trades; unauthenticated; no order entry |
| Identity → gateway/private market-data | JWKS HTTP(S) | TCP | verifiers cache keys offline; identity not on ack path |
| Bot/OAuth client → identity → protected APIs | client_credentials JWT Bearer | TLS | same JWT verifier and scopes as user tokens; OAuth tokens carry `client_id` but resolve participant from owner `sub` |
| Gateway → pod | gRPC unary or bidi stream, protobuf (`SymbolService`) | HTTP/2 over TCP, Unix socket when co-located | commands + RPC response; `try_send`, returns `Overloaded` |
| Pod → Kafka | Kafka protocol, protobuf (`market.events`, `private.reports`, `engine.wal.commands`) | TCP | async projections/WAL fallback; `acks=all`, idempotent producer |
| Kafka → private market-data service | Kafka protocol, `private.reports` | TCP | ACL-isolated private reports for live WS delivery and durable PostgreSQL order projection |
| Private market-data → PostgreSQL | SQLx/PostgreSQL protocol | TCP | `private_history.orders` read model queried by REST `GET /v1/orders*`; not on order command path |
| Kafka → market-data/archive/replay | Kafka protocol, `market.events`, `engine.wal.commands` | TCP | live public consumer + durable Trade history consumer, archive/replay, fallback |
| Market data → PostgreSQL | SQLx/PostgreSQL protocol | TCP | trades, minute candles and symbol watermarks projected atomically from `market.events`; candle queries read committed rows |
| Control plane → gateway/pods | gRPC or HTTP watch | TCP | symbol→pod map, epoch, config; cached |

## Transport rationale and evolution seam

**Why gRPC for commands.** Tonic (0.14) provides typed protobuf services,
HTTP/2 flow control, deadlines, bidirectional streaming and mTLS/tracing with
little code. Its loopback overhead is on the order of local fsync and does not
dominate the ack path. Tonic supports Unix domain sockets through
`connect_with_connector` when gateway and pod share a node.

**Why not mix directions on one stream.** Commands and events have opposite
backpressure. A command must either be accepted into the mailbox or rejected
immediately with `Overloaded`; reports/market events can lag and be retried.
Keeping commands on gRPC and events on Kafka prevents a slow client or broker
from stalling command acknowledgements.

**Transport fallback.** If measurements show gRPC is a large fraction of the
ack path, the command data plane can be replaced behind a `Transport` trait
with a length-prefixed binary frame over TCP or a Unix socket:

```text
[u32 len][u16 version][u8 op][u8 flags][u64 symbol_seq][i64 ts][payload][u32 crc32c]
```

This removes HTTP/2 framing and tonic at the cost of owning reconnect, flow
control, versioning and schema evolution. Do not use REST/JSON, per-request
HTTP/1.1, Kafka, or NATS on this link.

**Co-location.** A central gateway tier routes across pods over TCP with mTLS.
A sidecar gateway per pod can use a Unix socket to skip the network stack, at
the cost of clients needing per-symbol endpoints and more connections.

## Backpressure model

Backpressure propagates differently on each plane:

- **Command plane (gateway → pod):** the pod's gRPC handler performs a
  non-blocking `try_send` into the symbol's bounded mailbox. A full mailbox
  immediately returns `Overloaded` for that symbol; the handler never awaits
  mailbox space, so a hot symbol cannot stall the RPC stream or other symbols.
- **Actor isolation:** the actor performs only local WAL append/fsync/apply,
  then replies. It never awaits network, Kafka or object-store I/O.
- **Projection plane (pod → Kafka):** the per-symbol WAL, Public and Private
  Projectors retry indefinitely and pause checkpoints/WAL trimming on failure
  (WAL and the corresponding spools grow) while matching continues. Public and
  private paths hand actor-projected frames to local disk spools without
  blocking on Kafka; each projector publishes sequentially and retries the
  current record forever until acknowledged.
- **Client delivery (Kafka → edge):** private reports are consumed by
  `private-market-data` and routed only to authenticated connections for the
  report participant; slow public/private WebSocket consumers are disconnected
  (`1013`). Gateway/private `/v1/ws` verification uses cached identity JWKS;
  identity outages fail closed only on auth/key-miss paths and never block the
  order data plane.

## Ordering and consistency

- **Command order:** one command stream per `(gateway, pod)` preserves arrival
  order; the actor assigns `symbol_seq` on dequeue. Client sessions are pinned
  to one gateway so a client's own commands do not race across replicas.
  Cross-client order is arrival order at the pod.
- **Per-symbol independence:** no venue-wide order exists; cross-symbol audit
  merges by `(ts, pod, symbol_seq)`.
- **Kafka ordering:** `market.events` and `engine.wal.commands` are keyed by
  `symbol`; `private.reports` is keyed by `participant:symbol`, ordering reports
  per participant and symbol. Producers use `acks=all` and idempotence. WAL
  shipping, public market events and private report publication are
  at-least-once (dedupe by `symbol_seq`, `(symbol, offset)`, and globally unique
  `event_id`/`fill_id`).
- **Derived identities:** private `event_id` and `fill_id` are deterministic
  and globally unique; retries/recovery may repeat private reports and clients
  dedupe by those IDs. Public `offset` is generated contiguously per symbol
  (checkpointed as `last_public_offset`); retries/recovery can repeat offsets,
  which `market-data` dedupes.
- **Epoch fencing (future):** commands and produced records will carry the
  epoch the sender believes owns the symbol. A pod refuses stale epochs with a
  typed `StaleEpoch` rejection, and produce/fallback paths are fenced so an old
  owner cannot write after a symbol moves. In-flight commands fail cleanly and
  clients retry.

## Wire contract

`exchange-proto` package `exchange.v1` currently defines:

- `SymbolService` unary `SubmitOrder` / `CancelOrder`,
- `MarketEventEnvelope` (`Trade`/`LevelChanged`/`BboChanged`),
- `PrivateReportEnvelope` (`Ack`/`Reject`/`CancelAck`/`Fill`/`Done`),
- supporting enums/messages (`Side`, `TimeInForce`, `OrderInfo`, reject codes).

Protobuf field numbers are the versioning mechanism; breaking changes get a
new service/package version, never silent field reuse. Proto3 unknown fields
are ignored by clients.

## Failure behavior

| Failure | Command plane | Projection plane |
| --- | --- | --- |
| Pod mailbox full | immediate `Overloaded` for that symbol | unaffected |
| Pod down / WAL failure | gRPC `UNAVAILABLE`; client retries with same `request_id` | other pods continue; pod recovers from checkpoint + WAL/Kafka |
| Kafka down/lag | matching/acks continue | WAL/public/private projectors retry; checkpoints/trimming pause; WAL and spools grow; client streams lag |
| Control plane unavailable | cached routing/config used | consumers unaffected |
| Gateway/private-market-data crash | sessions reconnect; no authoritative state lost | private WS reconnects/auth and reconciles via REST |
| Identity unavailable | new logins/refreshes fail; cached JWKS tokens verify offline | existing private sockets stay connected; reconnects fail closed if no cached keys |
| Stale symbol ownership | typed `StaleEpoch` (future fencing) | stale owner cannot produce after fence |

Open items: epoch fencing on command and produce paths, the `Transport`
fallback trait extraction, and choosing between a presence-aware report router
and per-replica fan-out consumers for private report delivery.
