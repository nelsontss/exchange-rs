# Engine pod — architectural internals

See [../../apps/engine-pod/README.md](../../apps/engine-pod/README.md) for
source layout, configuration env vars, startup sequence and gRPC wire mapping.
This document focuses on the pod's runtime architecture, ownership boundaries,
concurrency, durability and failure semantics.

## Boundary and ownership

The engine pod is the venue's durable per-symbol state machine host:

- It is the **single writer** for each configured symbol's matching engine and
  order registry.
- It owns the symbol's local segmented WAL, checkpoint materialization and
  outbound Kafka projection tasks.
- It speaks gRPC `exchange.v1.SymbolService` for client commands and returns
  synchronous command dispositions; all execution/projection results leave
  asynchronously through Kafka topics.
- It knows nothing about client connections, WebSocket sessions, presence,
  other pods or gateway replicas. Cross-symbol coordination does not exist
  inside a pod; symbols are independent actors in one deployable process.

Boundaries to external systems:

```text
order gateway ──gRPC commands/responses──▶ engine-pod
engine-pod ──object_store PUT/GET──▶ checkpoints bucket/dir
engine-pod ──Kafka──▶ market.events (public)
engine-pod ──Kafka──▶ private.reports (private)
engine-pod ──Kafka──▶ engine.wal.commands (WAL fallback)
engine-pod ◀──Kafka (recovery only)── engine.wal.commands
```

## Runtime topology

```mermaid
flowchart TB
    subgraph POD["Engine pod process"]
        RPC["SymbolService (tonic)<br/>SubmitOrder / CancelOrder"]
        MAP["Symbol → mailbox map"]

        subgraph ACTOR["Symbol actor OS thread (one per symbol)"]
            INBOX["bounded mailbox<br/>try_send / Overloaded"]
            COMMIT["group commit loop<br/>symbol_seq + ts"]
            ENG["SymbolEngine<br/>matching Engine + registry"]
            LOG["FileSegmentLog<br/>active/closed segments"]
        end

        subgraph TASKS["Per-symbol tokio tasks"]
            SNAP["Snapshotter<br/>encode + PUT"]
            WALPROJ["WAL Projector<br/>engine.wal.commands"]
            EVPROJ["Event Projector<br/>shadow SymbolEngine"]
        end

        CTRL["control channel<br/>CheckpointDurable/Failed<br/>ProjectorShipped<br/>EventsShipped"]
        CTRLC["committed_seq + Notify"]
    end

    STORE[("checkpoint object store")]
    K[("Kafka")]
    GW["order gateway"]

    GW -->|"gRPC"| RPC
    RPC --> MAP
    MAP -->|"try_send"| INBOX
    INBOX --> COMMIT
    COMMIT -->|"append + sync_data"| LOG
    COMMIT -->|"apply"| ENG
    COMMIT -->|"snapshot job"| SNAP
    COMMIT -.->|"committed_seq + notify"| WALPROJ
    COMMIT -.->|"committed_seq + notify"| EVPROJ
    LOG -.->|"read committed records"| WALPROJ
    LOG -.->|"read committed records"| EVPROJ
    SNAP -->|"PUT atomic"| STORE
    SNAP --> CTRL
    WALPROJ --> K
    WALPROJ --> CTRL
    EVPROJ --> K
    EVPROJ --> CTRL
    CTRL -->|"trim/update watermarks"| COMMIT
```

## Symbol actor concurrency model

Each symbol is a single-threaded state machine:

```text
dequeue batch (up to 256 commands)
  → assign symbol_seq + ts_micros
  → append batch to WAL segment, one fsync
  → apply each command to SymbolEngine
  → reply to each waiting caller
  → record committed_seq and notify projectors
  → maybe rotate WAL / hand checkpoint snapshot to Snapshotter
```

Key properties:

- **One OS thread per symbol.** A slow fsync or engine operation blocks only
  that symbol's actor; no other symbol waits for its commit/apply.
- **Bounded mailbox.** The gRPC handler only does `try_send`; a full mailbox
  immediately returns `Overloaded` for that symbol. The handler never awaits
  mailbox space and a hot symbol cannot stall the gRPC stream or other
  symbols.
- **Group commit.** Up to 256 already-queued commands share one WAL append and
  one `sync_data`; the actor does not delay a command waiting for a batch.
- **No actor awaits.** The actor never waits on gRPC, Kafka, object storage or
  projectors. It sends snapshots/jobs to async tasks and wakes projectors with
  atomic watermark + `Notify`; acks return to the actor through a separate
  control channel.
- **Single-writer state.** `SymbolEngine` controls all mutation of the book and
  order registry. Shadow/projection state lives in separate tasks and is never
  authoritative.

### Actor control state

The actor tracks watermarks that gate checkpointing and trimming:

| State | Meaning |
| --- | --- |
| `last_seq` | last committed `symbol_seq` |
| `last_checkpoint_seq` | last durable checkpoint barrier |
| `wal_shipped_seq` / `wal_shipped_position` | WAL Projector acknowledged through this command / Kafka position |
| `event_shipped_seq` / `last_public_offset` | Event Projector acknowledged all events through this command / last public offset |
| `checkpoint_in_flight` | one snapshot upload pending |
| `event_projector_failed` | fatal projection error; block checkpoints but keep matching |

Checkpoint barriers require `wal_shipped_seq >= last_seq`,
`event_shipped_seq >= last_seq`, no upload in flight, and interval reached.
The actor captures an immutable snapshot, rotates the WAL segment, hands the
snapshot off, and immediately resumes command processing.

## Symbol state and consistency boundary

`SymbolEngine` is the per-symbol consistency boundary:

- wraps the matching engine (`Engine<i64, u64>`, prices in ticks, quantities in
  lots) and an order registry of accepted orders (including terminal ones):
  `order_id → participant, request_id, symbol, side, price, quantity, TIF`.
- Submit/cancel return a weak disposition: accepted/cancelled order terms or a
  typed reject. Execution state (fills/done/remaining) is **not** part of the
  command response; it is derived asynchronously by the Event Projector and
  delivered over Kafka/private WS.
- Engine-level rejections are still sequenced commands. The command is logged
  before apply; deterministic replay produces the same rejection and no state
  change. Gateway-level validation failures never reach the actor/WAL.
- The registry remains authoritative for ownership, cancel state, private
  report attribution and checksums at checkpoint boundaries.
- All state transitions are commands; replaying committed commands through a
  fresh `SymbolEngine` yields identical engine and registry state.

## WAL architecture

Per-symbol segmented append-only files:

```text
<data_dir>/<encoded-symbol>/wal/<first_seq:020>.wal

frame: [version u16][body_len u32][crc32 u32][body]
body:  symbol_seq u64 | ts i64 | participant str | request_id str |
       operation u8 (submit=1/cancel=2) | payload
```

- Append-only; `FileSegmentLog` writes complete frames and `sync_data`s the
  active segment before apply/ack.
- A checkpoint barrier rotates the WAL: the old segment is closed/synced and
  the next append opens a fresh segment starting at `N+1`.
- `trim(N)` deletes only closed segments with `last_seq <= N` after a durable
  checkpoint; the active segment is never removed.
- Projectors read committed records without mutating segments through
  `FileWalReader`/`read_committed_records`, bounded by the actor's
  `committed_seq` watermark.
- Recovery scans segments in first-sequence order, validates CRC/length/
  contiguous `symbol_seq`, truncates a torn final frame, and refuses corruption
  before the tail or any sequence gap. Records `<= checkpoint_seq` are skipped
  and may be cleaned up.
- WAL records contain business commands only — operational/projection errors
  are logged to tracing and never encoded into the log.

Current hardening caveats are operational rather than architectural: no file
locking, whole-segment read during scan, no preallocation/platform-specific
full-fsync policy, and no segment deletion policy beyond checkpoint trim.

## Checkpoint, Snapshotter and trimming

A checkpoint is an immutable snapshot at a symbol command barrier `N`:

```text
Checkpoint v3 {
  last_symbol_seq: N,
  last_public_offset: u64,
  kafka_position: Option<{topic, partition, offset}>,
  state: {
    symbol,
    Engine Checkpoint,
    order registry records,
  },
}
```

- Encoded as a versioned, CRC32-checked binary object and stored through the
  `CheckpointStore` seam (object_store URL: S3-compatible/MinIO for durable
  deployment, local filesystem for dev/tests).
- At the barrier the actor rotates the WAL and hands the snapshot to an
  in-process async Snapshotter. Upload is off the actor thread; the actor keeps
  matching while the object PUT is in progress.
- Snapshotter reports `CheckpointDurable(N)` or `CheckpointFailed` on the
  actor control channel. Only after `CheckpointDurable` does the actor trim
  segments covered by `N`.
- Checkpoint gating is projection-aware: all records through `N` must have
  been acknowledged by both the WAL Projector and the Event Projector.
  Kafka lag/failure pauses checkpoints and trimming; WAL grows; matching/acks
  continue unaffected.
- Failure behavior: checkpoint upload failure or trim failure fail-stops that
  symbol; old checkpoint + all WAL segments remain recoverable. Fatal Event
  Projector failure is logged and stops checkpoints/trimming while matching
  continues.

## Projection architecture

Kafka is a projection, never the ack path. One shared pod Kafka producer
(`rdkafka`, `acks=all`, idempotence) serves one async projector task pair per
symbol. Both projectors read committed WAL records independently and report
progress through the actor control channel.

### WAL Projector

- Ships encoded WAL frames to `engine.wal.commands`, key = symbol, in
  `symbol_seq` order; one in-flight batch per symbol.
- Advances `shipped_seq`/Kafka position only after all delivery acks; retries
  the same batch with backoff on failure.
- At-least-once semantics; recovery skips duplicate `symbol_seq`.
- Used as node-loss fallback log (with checkpoint Kafka position). Fatal read
  errors fail-stop the symbol.

### Event Projector

Why a shadow engine instead of actor event draining:

- The actor must never block on Kafka/backpressure; the shadow projector can
  lag independently and replay committed WAL at its own pace.
- WAL commands are deterministic, so events are always reproducible after a
  crash without a durable event outbox.
- Private report attribution needs the order registry (participant,
  request_id, order ID, side, role); the shadow is a full `SymbolEngine`
  restored from checkpoint state + registry.

Pipeline:

```text
checkpoint shadow state (or empty) + processed_seq/public_offset
        │
        ▼
read committed WAL records (processed_seq .. committed_seq)
        │
        ▼
for each command:
  SymbolEngine::submit_collecting / cancel_collecting
    └─ matching-engine-rs 0.2 submit_to/cancel_to synchronous event collection
       (no broadcast ring, no Lagged possibility)
  command result + ordered engine events
        │
        ├─▶ public market.events: Trade (from Fill), LevelChanged, BboChanged
        │     contiguous per-symbol public offset; no participant/order ids
        └─▶ private.reports: Ack/Reject/CancelAck, taker+maker Fill, Done
              key = participant:symbol; deterministic event_id/fill_id;
              registry-derived private fields + public trade fields
        │
        ▼
one pending batch (up to 64 commands) → publish public + private → await acks
        │ success: advance processed_seq/public_offset, send EventsShipped
        │ failure: retain pending batch, backoff/retry (do not re-apply shadow)
        ▼
checkpoint gating waits for EventsShipped through last_seq
```

- `matching-engine-rs` 0.2 synchronous collection removes the old bounded-ring
  failure mode for large single-command sweeps (e.g. 1,024 levels / 4,098
  events). Sequence continuity is still validated as defense in depth.
- Engine events are derived per command and paired with `command_seq`/WAL `ts`.
  Public offsets are contiguous per symbol (checkpointed as
  `last_public_offset`); private report ids are deterministic across replay.
- At-least-once duplicates are allowed on retry/restart: public consumers
  dedupe by offset; private consumers dedupe by `event_id`/`fill_id`.
- Fatal projection errors (WAL read failure, event sequence gap, missing order
  metadata) are logged via `tracing`, send `EventProjectorFailed`, and pause
  checkpoints/trimming without stopping matching.
- Private and public topics are separate schemas/ACLs: public `market.events`
  never carries participant/request/order IDs; `private.reports` carries
  participant-scoped fields.
- Tradeoff: shadow replay duplicates matching CPU/memory work per symbol. It
  is acceptable for the current slice and can be optimized with a live actor
  event fast path later while keeping synchronous collection.

## Recovery model

Two recovery paths at startup:

1. **Local recovery (normal crash/restart):**
   - load latest checkpoint object (state at `N`),
   - open local segmented WAL, replay records `> N` into `SymbolEngine`,
   - restore projection state from checkpoint (shadow engine + public offset),
   - start actor/projectors; WAL tail after `N` is replayed by Event Projector
     too (duplicate offsets may be re-produced; consumers dedupe).
2. **Node-loss fallback (local symbol WAL directory absent, Kafka configured):**
   - load checkpoint state/`KafkaPosition` (or base 0 without checkpoint),
   - consume Kafka `engine.wal.commands` records for the symbol after position
     → validate/decode/contiguous/dedupe → replay into fresh engine,
   - materialize recovered tail into a new local WAL segment + sync,
   - start actor/projectors from recovered sequence.
   - Retention gaps, partition/topic mismatch, corrupt frames and Kafka
     unavailability refuse startup for that symbol.

Failure/consistency windows:

| Point | Acked? | Recovery |
| --- | --- | --- |
| before WAL fsync | no | nothing durable; retry new attempt |
| after WAL fsync before apply | no | replay applies; retry dedup (future idempotency) |
| after apply before reply | no | reconnect/retry; replay reproduces |
| after reply | yes | durable local WAL; async projection/checkpoint later |
| during checkpoint upload | yes | old checkpoint + full WAL segments |
| after checkpoint durable before trim | yes | new checkpoint; covered segments skipped/trimmed |
| torn WAL tail | no | truncate to last valid CRC |
| corrupt WAL before tail / checkpoint | — | refuse symbol startup; operator intervention |

Node-loss RPO is the unshipped tail after the last durable checkpoint/Kafka
position; local process/disk loss with intact WAL loses no acknowledged data.
Kafka projection is at-least-once; recovery relies on contiguous `symbol_seq`
and consumer dedupe by public offset/private event id.

## Failure isolation

- **Per-symbol fail-stop:** actor panic, WAL append/fsync error, snapshot
  upload failure, or WAL Projector fatal error stops only that symbol; other
  symbols and the gRPC server continue. Pending callers receive `Unavailable`.
- **Projection degradation:** Kafka publish failures retry forever with one
  retained batch; matching continues, checkpoints stop, WAL grows. Fatal Event
  Projector errors log and pause checkpoints/trimming but do not stop matching.
- **Mailbox overload:** per-symbol `Overloaded`; no unbounded waiting in gRPC.
- **Node loss:** checkpoint + Kafka fallback recovery; unshipped tail is RPO.
- **Protocol-level corruption:** invalid wire values return gRPC
  `INVALID_ARGUMENT`; business rejects are typed payloads, not transport
  errors. Operational/projection errors are never written to WAL.

## Extension seams and evolution

- `LogStore` and `CheckpointStore` traits isolate WAL/file and object-store
  backends (production object_store; test mocks).
- `WalPublisher`, `EventPublisher`, `KafkaWalSource` isolate Kafka adapters
  (rdkafka production; fake/MockCluster tests).
- `Clock` injection for deterministic timestamps; `SymbolEngine` wrapper keeps
  matching-engine coupling inside engine-pod only.
- Planned: `(participant, request_id)` idempotency/outcome table in WAL/
  checkpoint, epoch/lease fencing, private report routing/WS gateway, gateway
  query endpoints, WAL locking/preallocation/streaming recovery, optional
  split of shadow projection CPU if measurements require it.
