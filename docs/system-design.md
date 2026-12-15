# exchange-rs — system design

Status: draft, decisions as of 2026-12-14. Scope: the venue core (N1).

## 1. What this is

A real exchange with synthetic liquidity and synthetic symbols. Only market data
and participants are fabricated; sequencing, durability, recovery, market-data
integrity and client semantics are production machinery.

The test for every design question: *would a real venue do this?* If not, it
belongs in the simulator, not the venue.

## 2. Invariants

1. **Log before ack.** Nothing is acknowledged that is not in the symbol's local
   WAL and fsynced; state never runs ahead of the log.
2. **One writer per symbol.** Every mutation of a symbol's book happens on that
   symbol's actor. No symbol waits for another symbol's commit or apply.
3. **Every state change is a command**, including administrative ones. Replay is
   deterministic.
4. **Every output is derived from an applied command**, carries that command's
   identifier, and belongs to a contiguous per-symbol sequence.
5. **Kafka is a projection, never the ack path.** It can lag or fail without
   stopping matching.
6. **Fail-stop over guess.** Engine panic, fsync failure, or corruption beyond
   the tail stops the symbol; it never continues on uncertain state.

## 3. Architecture

```mermaid
flowchart LR
    accTitle: exchange-rs architecture
    accDescr: Clients reach an order gateway that routes by symbol to the owning engine pod. Each pod runs one actor per symbol with a local WAL and engine, sends reports back directly, and projects events asynchronously to Kafka, which feeds market data gateways, charts, archive and replay.

    classDef client fill:#0f172a,stroke:#94a3b8,color:#e2e8f0
    classDef edge fill:#111827,stroke:#6b7280,color:#e5e7eb
    classDef pod fill:#0b1220,stroke:#38bdf8,color:#e2e8f0
    classDef bus fill:#1f2937,stroke:#f59e0b,color:#f9fafb
    classDef consumer fill:#0b3d2e,stroke:#34d399,color:#ecfdf5
    classDef store fill:#1c1917,stroke:#a8a29e,color:#e7e5e4
    classDef control fill:#2e1065,stroke:#c084fc,color:#f5f3ff

    subgraph CLIENTS["Clients"]
        TRADE["Trading clients"]
        BOTS["Bots / synthetic liquidity"]
        MDC["Market data clients"]
    end

    subgraph EDGE["Edge"]
        OG["Order gateway<br/>auth · rate limit · validation<br/>symbol router"]
        WS["Market data gateways<br/>WebSocket / SSE"]
    end

    subgraph CONTROL["Control plane"]
        CP["Symbol registry · config<br/>symbol → pod map · epochs"]
        PRES["Client presence<br/>client → gateway connection"]
    end

    subgraph PODS["Engine pods — symbols sharded"]
        PA["Pod A<br/>symbols 1…200"]
        PB["Pod B<br/>symbols 201…400"]
        PC["Pod C<br/>…"]
    end

    subgraph BUS["Kafka"]
        EV[("market.events<br/>partition = symbol")]
        AU[("audit.reports<br/>optional mirror")]
    end

    subgraph CONS["Consumers"]
        BOOK["Book builders<br/>snapshot + deltas"]
        CHART["Charts / analytics"]
        ARCH["Archive consumer"]
        REPLAY["Replay / audit tools"]
    end

    subgraph STORE["Storage"]
        OBJ[("Object store<br/>engine checkpoints")]
        COLD[("Cold DB<br/>full history")]
    end

    TRADE -->|"REST + private WS · TLS"| OG
    BOTS -->|"REST + private WS · TLS"| OG
    OG -->|"gRPC commands<br/>HTTP/2 · mTLS · TCP or UDS"| PA
    OG --> PB
    OG --> PC
    PA -->|"gRPC reports<br/>separate stream"| OG
    PB -->|"gRPC reports"| OG
    PC -->|"gRPC reports"| OG
    OG -->|"201 ack (REST)<br/>fills (private WS)"| TRADE
    OG --> BOTS

    PA -->|"protobuf events (async)"| EV
    PB --> EV
    PC --> EV
    PA -.->|"audit mirror"| AU
    PB -.-> AU
    PC -.-> AU

    EV --> BOOK
    EV --> CHART
    EV --> ARCH
    EV --> REPLAY
    AU --> REPLAY
    BOOK --> WS
    WS -->|"public WS"| MDC

    ARCH --> COLD
    PA -->|"checkpoint"| OBJ
    PB --> OBJ
    PC --> OBJ
    OBJ -.->|"recovery"| PA
    EV -.->|"recovery fallback"| PA

    CP -.->|"watch: symbol → pod, epoch"| OG
    CP -.->|"leases, config"| PODS
    PRES -.->|"presence lookup"| OG
    PRES -.->|"presence lookup"| PODS

    class TRADE,BOTS,MDC client
    class OG,WS edge
    class PA,PB,PC pod
    class EV,AU bus
    class BOOK,CHART,ARCH,REPLAY consumer
    class OBJ,COLD store
    class CP,PRES control
```

## 4. Components

| Component | Owns | Must not |
| --- | --- | --- |
| Order gateway | connections, auth, rate limit, stateless validation, symbol routing | read engines, hold authoritative order state |
| Symbol actor | its WAL, engine, sequence, order registry, checkpoint | touch another symbol's state |
| Projector | event batches to Kafka per symbol | block the actor when Kafka is slow |
| Snapshotter | versioned checkpoint sets in object store | mutate live state |
| Control plane | symbol registry, symbol → pod assignment, epochs/leases | be on the order path |
| Book builders | per-symbol L2 state for subscribers | feed anything back into matching |
| Archive consumer | durable full history in the cold DB | be the recovery source |

## 5. Communication

| Link | Protocol | Transport | Notes |
| --- | --- | --- | --- |
| Client ↔ order gateway | REST for submit/cancel/queries, private WebSocket for reports | TLS | order entry is REST; session pinned to one gateway |
| Client ↔ market data gateway | public WebSocket | TLS | snapshots, deltas, trades; no order entry |
| Gateway → pod | gRPC unary or bidi stream, protobuf | HTTP/2 over TCP, or Unix socket when co-located | commands only; `try_send`, returns `Overloaded` |
| Pod → gateway | separate gRPC stream, protobuf | same connection | reports only; bounded outbound queue |
| Control plane → gateway and pods | gRPC or HTTP watch | TCP | symbol → pod map, epoch, config; cached |
| Pod → Kafka | Kafka protocol, protobuf payloads | TCP | market events and audit mirror; async |
| Kafka → consumers | Kafka protocol | TCP | market data, charts, archive, replay |

The client-facing contract — endpoints, messages, error codes and idempotency —
is specified in [api.md](api.md).

**Why gRPC.** Tonic (0.14) gives bidirectional streaming, HTTP/2 flow
control, deadlines, a typed schema and mTLS and tracing with little extra
work. Its loopback overhead is on the order of the local fsync, so it does
not dominate the ack path. Tonic supports Unix sockets through
`connect_with_connector` when the gateway and pod share a node.

**Two streams, never one.** Commands and reports have opposite backpressure
directions. Sharing a stream means a slow gateway stalls commands for every
symbol on the connection. The gateway opens one command stream and one report
stream per pod.

**Backpressure is per symbol, at the application level.** The pod's gRPC
handler does a non-blocking send into the symbol's bounded mailbox and returns
`Overloaded` for that symbol when it is full. It never awaits a full mailbox,
so one hot symbol cannot stall the stream. The actor never awaits a network
write: reports go into a bounded outbound queue; if the gateway is too slow,
it is disconnected and its clients resync by query.

**Ordering.** One command stream per (gateway, pod) preserves arrival order;
the actor assigns `symbol_seq` on dequeue. A client session is pinned to one
gateway so its own commands do not race across replicas. Cross-client order is
arrival order.

**Epoch fencing.** Every command carries the epoch the gateway believes owns
the symbol. The pod refuses a stale epoch with a typed `StaleEpoch` rejection.
After a symbol moves, in-flight commands fail cleanly and the client retries.

**Wire contract.** A shared `exchange-proto` crate defines `Command`, `Ack`,
`Report`, `MarketEvent` and the control-plane messages. Protobuf field numbers
are the versioning mechanism; breaking changes get a new service version, not
a silent field reuse. The first slice defines `exchange.v1.SymbolService` with
unary `SubmitOrder` and `CancelOrder`; report and market-data messages are
added as those paths are built.

**Fallback if gRPC overhead matters.** The data plane sits behind a
`Transport` trait. If measurement shows gRPC is a large fraction of the ack
path, replace it with a length-prefixed binary frame over TCP, or over a Unix
socket when co-located:

```text
[u32 len][u16 version][u8 op][u8 flags][u64 symbol_seq][i64 ts][payload][u32 crc32c]
```

That removes HTTP/2 framing and the tonic dependency, at the cost of owning
reconnect, flow control, versioning and schema evolution. Do not use REST or
JSON, per-request HTTP/1.1, Kafka or NATS on this link.

**Co-location.** A central gateway tier routes across pods over TCP with
mTLS. A sidecar gateway per pod can use a Unix socket and skip the network
stack, at the cost of clients needing per-symbol endpoints and more
connections.

## 6. Order path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Order gateway
    participant A as Symbol actor
    participant W as WAL · symbol
    participant E as Engine
    participant P as Projector
    participant K as Kafka
    participant F as Market data gateway

    C->>G: POST /v1/orders (REST · TLS)
    Note over G: auth · validate · route by symbol
    G->>A: command (gRPC · epoch)
    A->>A: assign symbol_seq + ts
    A->>W: append
    W->>W: fsync
    A->>E: apply
    E-->>A: events (collected, held)
    A-->>G: ack (gRPC)
    G-->>C: 201 {order_id, status}
    A-->>G: reports (gRPC report stream)
    G--)C: fill / done / cancel_ack (private WS)
    A-)P: event batch (bounded)
    P-)K: produce (protobuf · acks=all, off the ack path)
    K-)F: consume
    F--)C: market data (public WS)
```

1. Gateway authenticates, validates statelessly, and routes by symbol to the
   pod currently holding the lease for that symbol.
2. The symbol actor assigns `symbol_seq` and `ts`, appends to its WAL, fsyncs,
   applies, and only then acks.
3. The `201` is returned after apply. Reports go back to the gateway on the
   report stream and are pushed to the client's private WebSocket; they do not
   pass through Kafka. Fills may arrive before the `201`; clients correlate by
   `request_id`, then by `order_id`.
4. Events are handed to the projector asynchronously. If Kafka lags, the
   projector falls back to replaying the WAL; the actor never blocks.

An ack means *durable and applied*, not *resting*.

## 7. Pod internals

```mermaid
flowchart TB
    subgraph POD["Engine pod (symbols S1 … S200)"]
        INGRESS["gRPC command server<br/>try_send · never awaits"]
        ROUTER["Per-symbol mailboxes<br/>bounded"]
        subgraph ACTOR["Symbol actor — one thread per symbol"]
            SEQ["assign symbol_seq + ts"]
            WAL[("WAL · symbol<br/>append + fsync")]
            ENG["Engine · symbol<br/>in-memory book"]
            REP["Report emitter"]
            PROJ["Event projector"]
            CPK[("Checkpoint · symbol")]
        end
        OBJ[("Object store")]
    end

    INGRESS -->|"command"| ROUTER
    ROUTER --> SEQ
    SEQ --> WAL
    WAL -->|"durable"| ENG
    ENG --> REP
    ENG -->|"bounded batch"| PROJ
    ENG -.-> CPK
    CPK --> OBJ
    REP -->|"gRPC report stream"| GW["Order gateway"]
    PROJ -->|"protobuf · async"| K[("Kafka partition · symbol")]
    WAL -.->|"replay tail"| ENG
    OBJ -.->|"restore"| ENG
```

- One OS thread per symbol; the fsync blocks that symbol only.
- The WAL is short-lived: it covers the unshipped tail plus the checkpoint
  interval, then it is trimmed.
- The checkpoint holds the engine `Checkpoint`, the order registry (participant,
  request id, idempotency outcomes), `last_symbol_seq` and the last shipped
  Kafka offset.
- A full mailbox returns `Overloaded` for that symbol only.

## 8. Ordering

| Sequence | Scope | Meaning |
| --- | --- | --- |
| `symbol_seq` | contiguous per symbol | causality and WAL position |
| `client_seq` | contiguous per (client, symbol) | report delivery; gaps mean loss |
| Kafka offset | per partition | market-data resume point |
| `command_id` | client-supplied or generated | idempotency and ack/report correlation |

There is no venue-wide order. Symbols are independent, and cross-symbol audit
merges by `(ts, pod, symbol_seq)`.

## 9. Durability and recovery

- **WAL record**: version, length, CRC, `symbol_seq`, `ts`, participant,
  `request_id`, operation, payload.
- **Group commit** inside the symbol: drain the mailbox, append the batch, one
  `fdatasync`, apply, ack.
- **Ack after fsync and apply.** Never before.
- **Checkpoint** per symbol at a barrier in that actor: engine state, registry,
  sequence, shipped offset. Written atomically and pushed to object storage.
- **Recovery**: claim the symbol lease with a new epoch, load the newest
  checkpoint, replay the local WAL tail, resume. First slice: per-symbol WALs
  are segmented; at a checkpoint barrier the actor rotates the segment and
  hands an immutable state snapshot to an in-process async Snapshotter, which
  uploads a versioned, CRC-checked checkpoint object containing engine state,
  order registry, `last_symbol_seq` and the Kafka position `{topic, partition,
  offset}` of that sequence when Kafka is enabled. A per-symbol Projector
  ships committed WAL frames through a shared pod-level `rdkafka` producer to
  an internal command topic (`engine.wal.commands`, key = symbol, value =
  WAL frame); this is separate from the future `market.events` projection.
  Checkpoints/segment deletion are gated on Kafka shipping through the barrier;
  Kafka lag pauses trimming and grows the WAL without affecting matching.
  Kafka is at-least-once across restarts, so recovery skips duplicate
  `symbol_seq` values and requires contiguous records. On node loss, a pod
  with missing local WAL storage loads the checkpoint object and replays
  Kafka records after the stored position to the committed end, then
  materializes that tail into fresh local WAL before serving; unshipped
  commands are the node-loss RPO.
- **Kafka fallback**: if the local WAL is lost with the node, rebuild to the
  last shipped offset from the event stream. The gap between the last shipped
  offset and the crash is the RPO.

Crash windows:

| Crash point | Acked? | Result |
| --- | --- | --- |
| before fsync | no | nothing durable; retry is a new attempt |
| after fsync, before apply | no | replay applies it; retry deduped |
| after apply, before ack | no | replay reproduces it; retry deduped |
| after ack | yes | durable on local disk; async-shipped later |
| during checkpoint write | no | previous checkpoint survives |
| torn WAL tail | no | truncate to last valid CRC; unacked by construction |

RPO on node loss equals the projector lag, unless you add synchronous
replication and pay milliseconds. That is the explicit trade.

## 10. Market data and reports

- **Market data** goes to `market.events`, partition key = symbol. It carries
  lifecycle events (`Accepted`, `Fill`, `Rested`, `Done`) and aggregate deltas
  (`LevelChanged`, `BboChanged`).
- **Book builders** consume a partition from a snapshot offset, apply deltas,
  serve snapshot + delta to WebSocket clients, and detect gaps by offset.
- **Reports** (`ack`, `fill`, `done`, `rejected`) are projected by each
  symbol's shadow Event Projector to Kafka `private.reports` (keyed by
  participant + symbol), ordered per `(participant, symbol)`, with
  deterministic event ids; the WS gateway/report router consumes them for the
  client's private WebSocket. Public-safe `Trade`/`LevelChanged`/`BboChanged`
  events go to `market.events` with a contiguous per-symbol public offset.
  Reports/events are at-least-once and deduped by event id/offset; the live
  WebSocket is still live-only and clients reconcile missed reports through
  the REST queries in [api.md](api.md).
- **Rejects** are logged in the local WAL and mirrored for audit, even though
  the engine emits no event for them.
- **Archive** consumes `market.events` (and the audit mirror) into the cold DB.
  It is idempotent and commits offsets after the DB write.
- **Charts** aggregate trades downstream. The venue does not compute candles.

Kafka retention must cover the checkpoint interval plus the maximum tolerated
consumer lag. It is not the engine's recovery source beyond the shipped offset.

## 11. Failure model

| Failure | Policy |
| --- | --- |
| Client disconnect | private stream is live-only; reconnect and reconcile via REST |
| Slow market-data consumer | bounded queue; disconnect with `1013`, client resubscribes for a snapshot |
| Kafka down or lagging | matching continues; market data lags; WAL grows; alert |
| Kafka event loss | archive gap; recovery falls back to the local WAL |
| Symbol actor panic | fail-stop that symbol; replay from checkpoint + WAL |
| Pod crash | restart, restore checkpoints, replay tails |
| Node loss | local WAL lost; recover from checkpoint + Kafka to the shipped offset |
| Disk full / fsync error | fail-stop the symbol, no acks, unhealthy |
| Split ownership | epoch fencing on produce and apply; stale epoch is refused |
| Corrupt WAL tail | truncate at the last valid CRC |
| Corruption before the tail | refuse to start that symbol; operator intervention |

## 12. Sizing

- fsync p50 on local NVMe: 50–150 µs. At 200 symbols × 50 commands/s, that is
  10k fsync/s unbatched; batching per symbol cuts it by the batch size.
- The pod's ceiling is device sync IOPS, not CPU: the engine is 110–230 ns/op.
- Kafka retention is sized from the checkpoint interval, not from a round
  number: a few hours is enough for recovery, days are for replay.
- Event volume in Kafka is O(fills), not O(commands): a 1,000-level sweep emits
  thousands of records. Archive and retention budgets must use that number.

## 13. Extension seams

- `Transport` — gRPC over HTTP/2 (TCP or Unix socket) now; binary framing behind
  the same trait if measurement asks for it.
- `LogStore` — per-symbol WAL implementation, memory-backed for tests.
- `Projector` — Kafka now, another bus later.
- `Clock` — injected; stub for replay.
- `SymbolConfig` — tick, lot, max size, price band.
- `CommandFilter` — future accounts, balances and risk.
- `SnapshotStore` — object store now, anything later.

## 14. Deliberately not designed

Automatic failover and HA orchestration, cross-symbol atomicity, accounts,
balances, fees, margin, risk checks, FIX, authentication specifics, real feed
ingestion, a UI or chart renderer, market orders, modify/replace, expiry and
stop orders.

## 15. Positions worth challenging

- One actor, one WAL per symbol; no symbol waits for another.
- Kafka is a projection; the local WAL is the durability boundary.
- Reports are direct; market data is eventual.
- Admin actions are commands, so halt, resume and config changes replay.
- Fail-stop per symbol, never best-effort recovery.
- Mock liquidity is a participant, not a venue mode.
