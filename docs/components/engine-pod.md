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
    subgraph EXT["External systems"]
        OG["order-gateway"]
        MD["market-data"]
        K[("Kafka<br/>engine.wal.commands / market.events / private.reports")]
        OBJ[("checkpoint object store")]
    end

    subgraph POD["engine-pod process"]
        MAIN["main.rs<br/>config + tonic server"]
        SS["grpc/symbol_service.rs<br/>SymbolService<br/>SubmitOrder / CancelOrder"]
        MDS["grpc/market_data_service.rs<br/>MarketDataGrpcService<br/>GetBookSnapshot"]
        PODF["engine/pod.rs<br/>Pod: symbol map<br/>startup/recovery + dispatch"]
        WALMOD["wal/<br/>record.rs frame codec<br/>file.rs FileSegmentLog<br/>LogStore trait"]
        CPR["checkpoint/<br/>Checkpoint / CheckpointStore trait<br/>codec.rs v3 codec<br/>store.rs ObjectStoreCheckpointStore"]
        KMOD["kafka/mod.rs<br/>KafkaRuntime + traits<br/>rdkafka.rs adapters<br/>FileWalReader"]
        EMODEL["engine/<br/>symbol_engine/mod.rs: SymbolEngine trait<br/>symbol_engine/symbol_engine.rs: MatchingSymbolEngine<br/>order.rs / clock.rs / snapshot.rs"]
        EC["kafka/event_collector.rs<br/>EventProjection / EventCollector / EventBatch"]

        subgraph PER["one per symbol"]
            H["symbol_actor/actor/handle.rs<br/>SymbolActorHandle<br/>mailbox Sender + snapshot Sender<br/>task/thread handles"]
            A["symbol_actor/actor.rs<br/>SymbolActor&lt;E&gt; on dedicated OS thread<br/>owns engine + EventProjection<br/>per-command WAL loop + replay_records"]
            P["ActorProgress<br/>Arc&lt;Mutex&lt;shipped / public_shipped / private_shipped / checkpoint / failed&gt;&gt;<br/>+ bounded(1) wake signal"]
            T1["Snapshotter task<br/>checkpoint encode + PUT"]
            T2["wal_projector.rs task<br/>read committed WAL -&gt; ship"]
            T3["public_spool + public_projector.rs<br/>per-command spool -&gt; market.events"]
            T4["private_spool + private_projector.rs<br/>per-command spool -&gt; private.reports"]
        end
    end

    OG -->|"gRPC SubmitOrder/CancelOrder"| SS
    MD -->|"gRPC GetBookSnapshot"| MDS
    SS -->|"Pod::submit / cancel"| PODF
    MDS -->|"Pod::book_snapshot"| PODF
    MAIN --> PODF
    MAIN --> SS
    MAIN --> MDS

    PODF -->|"spawn SymbolActorHandle"| H
    PODF -->|"load/restore checkpoint"| CPR
    PODF -->|"open WAL / replay tail"| WALMOD
    PODF -->|"node-loss fallback read"| KMOD
    PODF -->|"SymbolEngine restore/replay"| EMODEL

    H -->|"bounded mailbox ActorCommand<br/>+ oneshot reply"| A
    H -->|"snapshot request + oneshot reply<br/>(on demand, between commands)"| A
    H -->|"owns; abort on drop"| T1
    H -->|"owns; abort on drop"| T2
    H -->|"owns; abort on drop"| T3
    H -->|"owns; abort on drop"| T4

    A -->|"append + sync"| WALMOD
    A -->|"rotate / trim"| WALMOD
    A -->|"exclusive owner: apply + checkpoint capture"| EMODEL
    A -->|"project via EventProjection"| EC
    EC -->|"engine metadata + public offset"| A
    A -->|"one public frame per command<br/>append to ephemeral disk spool"| T3
    A -->|"one private frame per command<br/>append to ephemeral disk spool"| T4
    T3 -->|"EventPublisher (retry current event forever)"| KMOD
    T4 -->|"EventPublisher (retry current report forever)"| KMOD
    KMOD -->|"market.events / private.reports"| K
    T3 -->|"public_shipped seq or failure"| P
    T4 -->|"private_shipped seq or failure"| P

    A -->|"committed_seq AtomicU64 + Notify"| T2
    T2 -->|"WalReader"| WALMOD
    T2 -->|"WalPublisher"| KMOD
    KMOD -->|"WAL frames"| K
    T2 -->|"shipped seq/position or failure"| P

    A -->|"Checkpoint job via mpsc(1)"| T1
    T1 -->|"CheckpointStore PUT"| CPR
    CPR --> OBJ
    T1 -->|"durable/failed result"| P
    P -->|"wake try_send(())"| A
    A -->|"polls shared progress"| P

    KMOD -->|"KafkaWalSource node-loss recovery only"| PODF
```

### Which paths use channels vs shared state

| Path | Mechanism | Direction | Notes |
| --- | --- | --- | --- |
| gRPC → Pod | direct method call | sync/async call | `SymbolService`/`MarketDataGrpcService` adapters over `Arc<Pod>` |
| Submit/Cancel → actor | **bounded crossbeam mailbox** of `ActorCommand` + oneshot reply | gRPC/tokio → actor OS thread | only command queue; full mailbox → `Overloaded`; WAL fsync/apply/ack in actor |
| Snapshot read | `SnapshotRequest` request channel + oneshot reply | gRPC/handle → actor OS thread | actor computes book + `last_public_offset` on demand between commands; no engine mutex and no cached snapshot |
| Actor public events → Public Spool → Public Projector | per-symbol append-only disk spool; one frame per command | actor → local disk → async task | synchronous local append updates notification; lossless handoff; projector reads sequentially, retries forever, compacts once consumed |
| Actor private reports → Private Spool → Private Projector | per-symbol append-only disk spool; one frame per command | actor → local disk → async task | synchronous local append updates notification; lossless handoff; projector reads sequentially, retries forever, compacts once consumed |
| Actor → Snapshotter | **tokio mpsc(1)** of `Checkpoint` jobs | actor → async task | one checkpoint in flight |
| Actor → WAL Projector wake | `Arc<AtomicU64>` `committed_seq` + `Notify` | actor → async task | shared watermark, not a payload channel |
| WAL Projector / Public Projector / Private Projector / Snapshotter → actor | **shared `ActorProgress` mutex** + bounded(1) `()` wake signal | async tasks → actor OS thread | tasks write latest shipped/public/private shipped seq, checkpoint result or failure; actor polls state on wake |
| WAL / spools / checkpoint persistence | `LogStore` / local public/private spools / `CheckpointStore` traits | actor/async tasks → local disk/object store | `FileSegmentLog`, ephemeral `public-spool`/`private-spool`, `ObjectStoreCheckpointStore` |
| Kafka outbound | `WalPublisher` / `EventPublisher` traits | async tasks → Kafka | WAL, public and private projectors retry indefinitely and gate checkpoints |
| Kafka recovery | `KafkaWalSource` trait | Kafka → Pod startup | only when local symbol WAL directory is missing |

There is no `ActorControl` message channel: background-task completion is
shared state (`ActorProgress`) plus a wake signal. The engine and
`EventProjection` are owned exclusively by the actor OS thread with no mutex;
snapshots ask the actor through a request/reply channel so the actor bundles
book and offset at a command boundary without locking matching. The
`ActorCommand` mailbox remains because it is the command queue that decouples
gRPC callers from the single-writer actor and provides non-blocking
`Overloaded` backpressure.

## Symbol actor concurrency model

Each symbol is a single-threaded state machine:

```text
dequeue one command
  → assign symbol_seq + ts_micros
  → append one record to WAL segment + fsync
  → apply via collecting SymbolEngine and project events
  → append one public frame and one private frame to per-symbol spools
    (including empty frames when a path has no items)
  → reply to waiting caller
  → record committed_seq and notify WAL projector
  → maybe rotate WAL / hand checkpoint snapshot to Snapshotter
```

Key properties:

- **One OS thread per symbol.** A slow fsync or engine operation blocks only
  that symbol's actor; no other symbol waits for its commit/apply.
- **Bounded mailbox.** The gRPC handler only does `try_send`; a full mailbox
  immediately returns `Overloaded` for that symbol. The handler never awaits
  mailbox space and a hot symbol cannot stall the gRPC stream or other
  symbols.
- **Per-command durability.** Each command gets its own WAL append and
  `sync_data` before apply/ack; group commit is deferred as a future throughput
  optimization.
- **No actor awaits.** The actor never waits on gRPC, Kafka, object storage or
  projectors. It sends jobs to async tasks, appends small non-fsynced public
  and private frames to local disk, writes the committed watermark + `Notify`
  for the WAL projector, and polls background completion from shared
  `ActorProgress` after a unit wake signal.
- **Single-writer state.** `SymbolEngine` controls all mutation of the book and
  order registry. Public and private projectors consume the actor-written
  spools in separate async tasks; neither owns or mutates matching state.

### Actor control state

The actor tracks watermarks that gate checkpointing and trimming:

| State | Meaning |
| --- | --- |
| `last_seq` | last committed `symbol_seq` |
| `last_checkpoint_seq` | last durable checkpoint barrier |
| `wal_shipped_seq` / `wal_shipped_position` | WAL Projector acknowledged through this command / Kafka position |
| `public_shipped_seq` | Public Projector acknowledged all public events through this command |
| `private_shipped_seq` | Private Projector acknowledged all private reports through this command |
| `public_offset` | last generated public event offset through `last_seq` (stored as checkpoint `last_public_offset`) |
| `checkpoint_in_flight` | one snapshot upload pending |

Checkpoint barriers require `wal_shipped_seq >= last_seq`,
`public_shipped_seq >= last_seq`, and `private_shipped_seq >= last_seq`, no
upload in flight, and interval reached. The actor captures an immutable
snapshot, rotates the WAL segment, hands the snapshot off, and immediately
resumes command processing.

## Symbol state and consistency boundary

`SymbolEngine` is the per-symbol consistency boundary:

- wraps the matching engine (`Engine<i64, u64>`, prices in ticks, quantities in
  lots) and a registry of live orders:
  `order_id → participant, request_id, symbol, side, price, quantity, TIF`.
- Submit/cancel return a weak disposition: accepted/cancelled order terms or a
  typed reject. Execution state (fills/done/remaining) is **not** part of the
  command response; it is projected by the actor and published at-least-once
  on `market.events` and `private.reports`.
- Engine-level rejections are still sequenced commands. The command is logged
  before apply; deterministic replay produces the same rejection and no state
  change. Gateway-level validation failures never reach the actor/WAL.
- Keep metadata for both sides until the command’s fill and done reports are
  built. In live processing and replay, remove every order with a matching
  engine `Done` event after projection, before the next command. This includes
  IOC remainders. Cancel of a completed order returns `order_not_found`.
- Checkpoints retain only live metadata. Older checkpoints may include
  terminal records. Restore validates duplicate IDs and all live records,
  discards records outside the book and preserves engine counters.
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
- Snapshotter reports the checkpoint result into shared `ActorProgress` and
  wakes the actor. Only after a durable `Ok(N)` result does the actor trim
  segments covered by `N`.
- Checkpoint gating waits for WAL shipping and both event paths: all records
  through `N` must have been acknowledged by the WAL Projector, Public
  Projector and Private Projector. Kafka WAL/public/private lag or failure
  pauses checkpoints and trimming; WAL and the corresponding spools grow;
  matching/acks continue unaffected.
- Failure behavior: checkpoint upload failure or trim failure fail-stops that
  symbol; old checkpoint + all WAL segments remain recoverable.

## Projection architecture

Kafka is a projection, never the ack path. One shared pod Kafka producer
(`rdkafka`, `acks=all`, idempotence, batching) serves one async WAL Projector
and reliable public/private projector tasks backed by per-symbol disk spools.
All three projectors report progress/failure through shared `ActorProgress`;
the actor projects events inline and appends one frame per command to the
public and private spools.

### WAL Projector

- Ships encoded WAL frames to `engine.wal.commands`, key = symbol, in
  `symbol_seq` order; one in-flight batch per symbol.
- Advances `shipped_seq`/Kafka position only after all delivery acks; retries
  the same batch with backoff on failure.
- At-least-once semantics; recovery skips duplicate `symbol_seq`.
- Used as node-loss fallback log (with checkpoint Kafka position). Fatal read
  errors fail-stop the symbol.

### Projection mapping

- The authoritative symbol actor applies commands with
  `matching-engine-rs` 0.2 synchronous collection
  (`submit_collecting`/`cancel_collecting`, built on `submit_with_events`/
  `cancel_with_events`) and builds public/private envelopes inline via
  `EventCollector`/`EventProjection` during both live apply and recovery replay.
- Mapping:
  - `SubmitAck::Accepted` -> private `Ack`; `Rejected` -> private `Reject`.
  - `CancelAck::Cancelled` -> private `CancelAck`; `Rejected` -> private `Reject`.
  - `Fill` -> one public `Trade` + two private `Fill` reports (taker/maker;
    registry metadata from the authoritative engine; deterministic `fill_id`).
  - `Done` -> private `Done` report.
  - `LevelChanged` / `BboChanged` -> public deltas.
  - Public events carry a generated contiguous per-symbol `offset` (reset from
    checkpoint `last_public_offset` on recovery), `command_seq`, `ts_micros`,
    symbol and public-only payload; private reports carry a deterministic,
    globally unique `event_id = evt-{symbol_hex}-{command_seq}-{report_index}`
    and `fill_id = fill-{symbol_hex}-{command_seq}-{fill_index}`, keyed by
    `participant:symbol`, with monotonic `report_index` on the envelope.
  - Deterministic identities make retries/replays idempotent: public consumers
    dedupe by `(symbol, offset)`; private consumers dedupe by globally unique
    `event_id`/`fill_id`.
- Projection errors (event sequence gap, missing metadata) are logged; the
  affected command appends empty public/private frames so shipped progress can
  advance; they never fail the actor.

### Public and Private Spools and Projectors

`kafka/event_spool.rs` provides the ephemeral per-symbol disk spool used by
both reliable projection paths; `kafka/public_projector.rs` and
`kafka/private_projector.rs` consume their respective spools.

- Each spool is an ephemeral append-only file under
  `<data_dir>/<encoded-symbol>/public-spool/events.spool` or
  `<data_dir>/<encoded-symbol>/private-spool/events.spool`, recreated at
  startup. It bridges the actor and Kafka without blocking the actor on broker
  I/O and without a bounded in-memory drop point.
- The actor appends one length/CRC-framed frame per command containing
  `command_seq` and that path's `MarketEventEnvelope` or `PrivateReportEnvelope`
  items (empty frames included for zero-item commands or projection errors).
  Appends are local sequential writes without fsync; WAL + checkpoint replay is
  the durability boundary. A spool append failure fail-stops the symbol.
- Each projector tails its spool in bounded batches (up to 1024 frames /
  4096 items), publishes all records in a batch together, and retries the
  current batch forever with backoff on Kafka failure, never skipping or
  dropping it. After every record in the batch is acknowledged it marks each
  frame consumed, advances `public_shipped_seq` or `private_shipped_seq` in
  `ActorProgress` through the last frame, and wakes the actor. Each spool
  compacts back to offset zero once fully consumed.
- A fatal spool read/ack/projector error records a public/private failure in
  `ActorProgress`, causing the actor to fail-stop that symbol.
- At-least-once contract: Kafka retries/recovery/restarts can repeat public
  events or private reports; deterministic public offsets and globally unique
  `event_id`/`fill_id` let consumers dedupe. Checkpoints and WAL trimming
  require `wal_shipped_seq`, `public_shipped_seq`, and `private_shipped_seq`
  through `last_seq`, so Kafka outages grow WAL and spools instead of dropping
  unacknowledged records. Public `market-data` dedupes by `(symbol, offset)`
  and recovers books via snapshots; the private WS hub drops duplicate/stale
  live reports by per-`(participant, symbol)` monotonic
  `(command_seq, report_index)` watermarks. Order history is projected into
  PostgreSQL by `private-market-data`; fills history remains future work.

## Public snapshot gRPC

Engine-pod also serves `exchange.v1.MarketDataService.GetBookSnapshot`:

- returns `symbol`, `latest_command_seq` (last applied WAL `symbol_seq`),
  `last_offset` (public event offset generated through that command), and
  public L2 bid/ask levels in ticks/lots;
- `SymbolActorHandle` sends a `SnapshotRequest` with a oneshot reply to the
  actor; the actor owns the engine and `EventProjection` exclusively and, at a
  command boundary between commands, bundles the authoritative book snapshot
  and public offset into one `PublicBookSnapshot` response;
- no engine mutex is taken on the matching path, no book snapshot is
  precomputed/cached per command, and readers never see a partial command;
- unknown symbol returns gRPC `NOT_FOUND`; stopped/lock-unavailable symbol
  returns `UNAVAILABLE`;
- used only for market-data lazy boot/recovery seeding, not per public client;
- no participant/request/order ids are included.

## Recovery model

Two recovery paths at startup:

1. **Local recovery (normal crash/restart):**
   - load latest checkpoint object (state at `N`),
   - open local segmented WAL, replay records `> N` into `SymbolEngine`,
   - restore actor projection offset from checkpoint `last_public_offset`,
   - create fresh per-symbol public and private spools and replay the WAL tail
     through the authoritative actor engine during startup, appending one
     frame per recovered command to each spool,
   - initialize `public_shipped_seq = N` and `private_shipped_seq = N`, then
     start actor/projectors; recovered public events and private reports are
     republished at-least-once, and deterministic offsets/IDs let consumers
     dedupe.
2. **Node-loss fallback (local symbol WAL directory absent, Kafka configured):**
   - load checkpoint state/`KafkaPosition` (or base 0 without checkpoint),
   - consume Kafka `engine.wal.commands` records for the symbol after position
     → validate/decode/contiguous/dedupe → replay into fresh engine,
   - materialize recovered tail into a new local WAL segment + sync, rebuild
     both spools from the recovered tail, and start actor/projectors from the
     recovered sequence with `public_shipped_seq = N` and
     `private_shipped_seq = N`.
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
WAL, public and private projections are at-least-once through spool retry and
the checkpoint gates; crash/recovery replay can duplicate public events or
private reports, and deterministic offsets/`event_id`/`fill_id` identities let
consumers dedupe.

## Failure isolation

- **Per-symbol fail-stop:** actor panic, WAL append/fsync error, public/private
  spool append/read failure, snapshot upload failure, or WAL Projector fatal
  error stops only that symbol; other symbols and the gRPC server continue.
  Pending callers receive `Unavailable`.
- **Projection degradation:** WAL, Public and Private Projector publish
  failures retry forever and pause checkpoints/trimming (WAL and the matching
  spool grow) while matching continues. Projection errors are logged and append
  empty frames to both spools so progress can advance without stopping
  matching or checkpoints.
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
  checkpoint, epoch/lease fencing, WAL locking/preallocation/streaming
  recovery.
