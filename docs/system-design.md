# exchange-rs — system design

Status: draft, decisions as of 2026-12-15. Scope: the venue core (N1).
Detailed component internals live in [docs/components/](components/).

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
    accDescr: Clients reach an order gateway that routes commands to engine pods. Each pod runs one actor per symbol with a segmented WAL, checkpoint objects in object storage, and async Kafka projectors. Kafka carries public market events, private participant reports, and WAL command frames for node-loss fallback. Market-data and order gateways consume Kafka.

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
        OG["Order gateway<br/>auth · rate limit · validation<br/>symbol router · private WS"]
        WS["Market data gateways<br/>WebSocket / SSE"]
    end

    subgraph CONTROL["Control plane"]
        CP["Symbol registry · config<br/>symbol → pod map · epochs/leases"]
        PRES["Client presence<br/>client → gateway connection"]
    end

    subgraph PODS["Engine pods — symbols sharded"]
        PA["Pod A<br/>symbols 1…200"]
        PB["Pod B<br/>symbols 201…400"]
        PC["Pod C<br/>…"]
    end

    subgraph BUS["Kafka"]
        EV[("market.events<br/>public · key = symbol")]
        PR[("private.reports<br/>key = participant:symbol")]
        WC[("engine.wal.commands<br/>WAL frames · key = symbol")]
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
    OG -->|"201 ack (REST)<br/>private WS reports"| TRADE
    OG --> BOTS

    PR -->|"private reports"| OG

    PA -->|"public protobuf events (async)"| EV
    PA -->|"private protobuf reports (async)"| PR
    PA -->|"WAL frames (async)"| WC
    PB --> EV
    PB --> PR
    PB --> WC
    PC --> EV
    PC --> PR
    PC --> WC

    EV --> BOOK
    EV --> CHART
    EV --> ARCH
    EV --> REPLAY
    PR -.-> REPLAY
    WC -.->|"node-loss recovery fallback"| PA
    WC -.->|"node-loss recovery fallback"| PB
    WC -.->|"node-loss recovery fallback"| PC
    BOOK --> WS
    WS -->|"public WS"| MDC

    ARCH --> COLD
    PA -->|"checkpoint objects"| OBJ
    PB --> OBJ
    PC --> OBJ
    OBJ -.->|"recovery"| PA

    CP -.->|"watch: symbol → pod, epoch, config"| OG
    CP -.->|"leases, config"| PODS
    PRES -.->|"presence lookup"| OG
    PRES -.->|"presence lookup"| PODS

    class TRADE,BOTS,MDC client
    class OG,WS edge
    class PA,PB,PC pod
    class EV,PR,WC bus
    class BOOK,CHART,ARCH,REPLAY consumer
    class OBJ,COLD store
    class CP,PRES control
```

## 4. Components

| Component | Owns | Must not |
| --- | --- | --- |
| [Order gateway](components/order-gateway.md) | client REST/private WS, auth, rate limit, stateless validation, symbol/epoch routing, private report fan-out | read engines, hold authoritative order state |
| [Engine pod](components/engine-pod.md) | per-symbol actor threads/mailboxes, engine + order registry, segmented WAL, checkpoints/Snapshotter, WAL/Event projectors | touch another symbol's state, block the actor on Kafka or network I/O |
| [Control plane](components/control-plane.md) | symbol registry/config, symbol→pod assignment, epochs/leases, presence | be on the order path |
| [Market data and consumers](components/market-data.md) | book builders/public market-data WS, charts, archive, replay tools | feed anything back into matching |

## 5. Communication

| Link | Protocol | Transport | Notes |
| --- | --- | --- | --- |
| Client ↔ order gateway | REST submit/cancel/queries + private WS reports | TLS | order entry REST; session pinned to one gateway |
| Client ↔ market-data gateway | public WebSocket | TLS | snapshots, deltas, trades; no order entry |
| Gateway → pod | gRPC unary or bidi stream, protobuf (`SymbolService`) | HTTP/2 over TCP, or Unix socket when co-located | commands only; `try_send`, returns `Overloaded` |
| Pod → Kafka | Kafka protocol, protobuf (`market.events`, `private.reports`, `engine.wal.commands`) | TCP | async projections and WAL fallback; acks=all, idempotent |
| Kafka → order/private WS gateway | Kafka protocol, `private.reports` | TCP | private reports for live WS delivery; ACL-isolated |
| Kafka → market-data consumers | Kafka protocol, `market.events` / `engine.wal.commands` | TCP | public market data, charts, archive, replay |
| Control plane → gateway/pods | gRPC or HTTP watch | TCP | symbol→pod map, epoch, config; cached |

The client-facing contract is [api.md](api.md). Command and event paths are
separate: synchronous gRPC command RPCs carry requests/order-info responses;
public/private events go asynchronously to Kafka and are consumed by edge and
projection apps. Per-symbol bounded mailboxes reject full with `Overloaded`;
actors never await network/broker I/O; checkpoints gate trimming on projection
acks. Transport rationale, backpressure, ordering, epoch fencing, wire
contract and binary-fallback framing are in
[communication.md](components/communication.md).

## 6. Order path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Order gateway
    participant A as Symbol actor
    participant W as WAL segments · symbol
    participant E as SymbolEngine
    participant WP as WAL Projector
    participant EP as Event Projector (shadow)
    participant K as Kafka
    participant PG as Private WS gateway
    participant F as Market data gateway

    C->>G: POST /v1/orders (REST · TLS)
    Note over G: auth · validate · route by symbol
    G->>A: SubmitOrder/CancelOrder (gRPC · epoch future)
    A->>A: assign symbol_seq + ts
    A->>W: append batch
    W->>W: fsync
    A->>E: apply command
    E-->>A: events (synchronous collection)
    A-->>G: accepted order info / reject (RPC response)
    G-->>C: 201 weak order info / error
    A-)WP: committed_seq + Notify (async)
    WP-)K: WAL frames to engine.wal.commands (acks=all)
    A-)EP: committed_seq + Notify (async)
    EP->>EP: shadow engine replay + build events
    EP-)K: market.events (public) + private.reports (private)
    K-)PG: private.reports
    PG--)C: fill / done / cancel_ack (private WS)
    K-)F: market.events
    F--)C: snapshot / delta / trade (public WS)
    A-)OBJ: checkpoint via Snapshotter (async, gated on projections)
```

1. Gateway authenticates, validates statelessly (including decimal tick/lot
   conversion), and routes by symbol to the pod currently holding the symbol
   lease/epoch.
2. The symbol actor assigns `symbol_seq` and `ts` on dequeue, appends the
   command batch to its segmented WAL, fsyncs, applies to the engine, and only
   then replies. An ack means *durable and applied*, not *resting*.
3. The REST response (`201` accepted / `200` cancel / typed rejection)
   carries only order terms + `order_id` (weak ack), not execution state.
   Private `ack`/`fill`/`done`/`reject` reports are projected by the Event
   Projector to Kafka `private.reports` and consumed by the private WS
   gateway. Fills may arrive before the `201`; clients correlate by
   `request_id`, then `order_id`.
4. The WAL Projector and shadow Event Projector run asynchronously per symbol
   from committed WAL records. Kafka lag/failure retries and never blocks the
   actor, but checkpoints and WAL trimming wait for both projectors to
   acknowledge through the barrier; WAL grows while Kafka is behind.
5. On node loss, recovery loads the latest checkpoint object and replays
   Kafka WAL records after its stored position (or from sequence 1 without a
   checkpoint); unshipped tail is the RPO. Details are in
   [engine-pod.md](components/engine-pod.md).

## 7. Component internals

Component details are split out so this document stays an architecture
overview:

- [Engine pod](components/engine-pod.md) — per-symbol OS actor/mailbox,
  group-commit WAL segments, checkpoint v3 + async Snapshotter, WAL/Event
  projectors, `matching-engine-rs` 0.2 synchronous collection, `SymbolService`,
  fallback recovery, error taxonomy.
- [Order gateway](components/order-gateway.md) — REST/private WS edge, auth,
  validation/routing, response mapping, private-report consumer/routing,
  reconciliation.
- [Control plane](components/control-plane.md) — symbol registry/config,
  symbol→pod assignment, epochs/leases, presence.
- [Market data and consumers](components/market-data.md) — `market.events`
  schema, book builders/public WS, archive/charts/replay, retention.
- [Communication internals](components/communication.md) — protocols, gRPC
  transport rationale/fallback, backpressure, ordering, wire contract.

## 8. Ordering

| Sequence / id | Scope | Meaning |
| --- | --- | --- |
| `symbol_seq` | contiguous per symbol | WAL position and causality (`command_seq` on projected events) |
| public `offset` | contiguous per symbol | public market-data record order (`last_public_offset` in checkpoints) |
| `client_seq` | future contiguous per (participant, symbol) | private report delivery ordering; currently deterministic `event_id`/`fill_id` |
| Kafka offset | per partition | transport resume position; Kafka positions for checkpoints in `KafkaPosition` |
| `request_id` / `order_id` | client key / venue id | idempotency key (future dedupe table) and ack/report correlation |

There is no venue-wide order. Symbols are independent, and cross-symbol audit
merges by `(ts, pod, symbol_seq)`.

## 9. Durability and recovery

- **WAL record**: version, length, CRC, `symbol_seq`, `ts`, participant,
  `request_id`, operation, payload. Only business commands are logged.
- **Group commit** inside the symbol: drain up to 256 mailbox commands, append
  a batch to the active WAL segment, one `sync_data`, apply, reply.
- **Ack after fsync and apply.** Never before.
- **Checkpoint** per symbol at an actor barrier (format v3): engine state,
  order registry, `last_symbol_seq`, `last_public_offset`, and the Kafka
  position `{topic, partition, offset}` of the checkpointed sequence. The actor
  rotates the WAL segment and hands an immutable snapshot to the async
  Snapshotter, which atomically PUTs a versioned/CRC-checked object to the
  object store without blocking the actor.
- **Trimming is projection-aware**: checkpoints/trim require both WAL and
  Event Projectors to acknowledge through the barrier; Kafka lag pauses
  trimming and grows WAL. Details: [engine-pod.md](components/engine-pod.md).
- **Local recovery**: load the newest checkpoint, replay local WAL records
  after `last_symbol_seq`, truncate torn tail, refuse corruption/gaps.
- **Node-loss fallback**: when local WAL storage is missing and Kafka is
  configured, load the checkpoint and replay Kafka WAL records after the
  stored position (or from sequence 1 without a checkpoint) to the committed
  high watermark, then materialize the tail into fresh local WAL. Retention
  gaps/partition mismatch/corruption refuse startup. RPO is the unshipped tail.

Crash windows:

| Crash point | Acked? | Result |
| --- | --- | --- |
| before fsync | no | nothing durable; retry is a new attempt |
| after fsync, before apply | no | replay applies it; retry reuses `request_id` (dedupe table future) |
| after apply, before ack | no | replay reproduces it; retry reuses `request_id` (dedupe table future) |
| after ack | yes | durable on local disk; async-shipped later |
| during checkpoint upload | yes | old checkpoint + all WAL segments recover |
| after checkpoint durable, before trim | yes | new checkpoint covers; old segments skipped |
| torn WAL tail | no | truncate to last valid CRC; unacked by construction |
| corrupt checkpoint object | no | refuse startup for that symbol |

RPO on node loss equals the unshipped tail after the last durable checkpoint /
Kafka acknowledgement, unless synchronous replication is added and paid for.
That is the explicit trade.

## 10. Market data and reports

- **Market data** goes to `market.events`, partition key = symbol. The current
  public schema carries public-safe `Trade` (from `Fill`), `LevelChanged` and
  `BboChanged` records with a contiguous per-symbol public `offset` and
  `command_seq`/`ts`; public events contain no participant, request, or order
  ids. See [market-data.md](components/market-data.md).
- **Book builders** consume a partition from a snapshot offset, apply deltas,
  serve snapshot + delta to WebSocket clients, and detect gaps by offset.
- **Reports** (`ack`, `reject`, `fill`, `done`, `cancel_ack`) are projected by
  each symbol's shadow Event Projector to Kafka `private.reports` (key =
  `participant:symbol`, ordered per participant/symbol, deterministic event
  ids); the order/private WS gateway or report router consumes them for the
  client's private WebSocket. Reports/events are at-least-once and deduped by
  event id/offset; the live WebSocket is live-only and clients reconcile missed
  reports through REST queries in [api.md](api.md).
- **Rejects** are logged in the local WAL before apply; engine-level rejections
  are projected as private `Reject` reports to `private.reports` and produce no
  public event.
- **Archive** consumes `market.events` (and optionally `private.reports` under
  ACL) into the cold DB. It is idempotent and commits offsets after the DB
  write.
- **Charts** aggregate trades downstream. The venue does not compute candles.

Kafka retention must cover the checkpoint interval plus the maximum tolerated
consumer lag. It is not the engine's recovery source beyond the shipped offset.

## 11. Failure model

| Failure | Policy |
| --- | --- |
| Client disconnect | private stream is live-only; reconnect and reconcile via REST |
| Slow market-data consumer | bounded queue; disconnect with `1013`, client resubscribes for a snapshot |
| Kafka down or lagging | matching continues; WAL projectors/event projectors retry; checkpoints/trimming pause; WAL grows; alert |
| Fatal projection error (WAL read/sequence/metadata) | logged via `tracing`; projection stops, checkpoints/trimming pause, matching continues |
| Checkpoint upload failure | fail-stop that symbol; all WAL segments remain; old checkpoint survives |
| Kafka event/WAL loss and local WAL intact | local checkpoint + WAL recovery; Kafka projection re-ships/duplicates deduped |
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
- Event Projector replays each committed command through a shadow engine and
  collects all events synchronously via `matching-engine-rs` 0.2 (no broadcast
  ring capacity limit). Memory/CPU are proportional to per-command event count
  plus the one in-flight batch; it never blocks the matching actor.

## 13. Extension seams

- `Transport` — gRPC over HTTP/2 (TCP or Unix socket) now; binary framing behind
  the same trait if measurement asks for it.
- `LogStore` — per-symbol segmented WAL implementation, test mocks; single
  writer owned by the actor.
- `CheckpointStore` — object_store implementation (S3-compatible or local URL);
  test mocks.
- `WalPublisher` / `EventPublisher` / `KafkaWalSource` — Kafka adapters behind
  traits, test fake/`rdkafka` MockCluster.
- `Clock` — injected; stub for replay/tests.
- `SymbolConfig` — tick, lot, max size, price band (future).
- `CommandFilter` — future accounts, balances and risk.
- `matching-engine-rs` 0.2 synchronous collection (`submit_with_events`/
  `submit_to`) is the event-source seam used by the Event Projector.

## 14. Deliberately not designed

Automatic failover and HA orchestration, cross-symbol atomicity, accounts,
balances, fees, margin, risk checks, FIX, authentication specifics, real feed
ingestion, a UI or chart renderer, market orders, modify/replace, expiry and
stop orders.

## 15. Positions worth challenging

- One actor, one WAL per symbol; no symbol waits for another.
- Kafka is a projection; the local WAL is the durability boundary.
- Both public market events and private reports are Kafka projections, while
  checkpoints wait for WAL and event projection acknowledgements before
  trimming history.
- Event Projector uses a shadow `SymbolEngine` replay and synchronous
  `matching-engine-rs` collection so it never blocks matching and never loses
  events to a broadcast ring; the cost is duplicated matching CPU/memory.
- Admin actions are commands, so halt, resume and config changes replay.
- Fail-stop per symbol, never best-effort recovery.
- Mock liquidity is a participant, not a venue mode.
