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
            P["ActorProgress<br/>Arc&lt;Mutex&lt;shipped / private_shipped / checkpoint / failed&gt;&gt;<br/>+ bounded(1) wake signal"]
            T1["Snapshotter task<br/>checkpoint encode + PUT"]
            T2["wal_projector.rs task<br/>read committed WAL -&gt; ship"]
            T3["event_projector.rs task<br/>public best-effort publish"]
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
    A -->|"public events via bounded mpsc(1024)<br/>try_send; drop if full"| T3
    A -->|"one private frame per command<br/>append to ephemeral disk spool"| T4
    T3 -->|"EventPublisher"| KMOD
    T4 -->|"EventPublisher (retry current record forever)"| KMOD
    KMOD -->|"market.events / private.reports"| K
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
| Actor public events → Event Projector | **bounded tokio mpsc(1024)** of `Vec<MarketEventEnvelope>` | actor → async task | fire-and-forget `try_send`; full/closed drops public events (best effort) |
| Actor private reports → Private Spool → Private Projector | per-symbol append-only disk spool; one frame per command | actor → local disk → async task | synchronous local append updates notification; lossless handoff; projector reads sequentially, retries forever, compacts once consumed |
| Actor → Snapshotter | **tokio mpsc(1)** of `Checkpoint` jobs | actor → async task | one checkpoint in flight |
| Actor → WAL Projector wake | `Arc<AtomicU64>` `committed_seq` + `Notify` | actor → async task | shared watermark, not a payload channel |
| WAL Projector / Private Projector / Snapshotter → actor | **shared `ActorProgress` mutex** + bounded(1) `()` wake signal | async tasks → actor OS thread | tasks write latest shipped/private_shipped seq, checkpoint result or failure; actor polls state on wake |
| WAL / spool / checkpoint persistence | `LogStore` / local private spool / `CheckpointStore` traits | actor/async tasks → local disk/object store | `FileSegmentLog`, ephemeral `private-spool`, `ObjectStoreCheckpointStore` |
| Kafka outbound | `WalPublisher` / `EventPublisher` traits | async tasks → Kafka | WAL and private retry indefinitely and gate checkpoints; public events sequential per-record bounded attempts then drop |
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
  → append one private frame to the per-symbol spool (including empty frames)
  → offer public events to the bounded best-effort channel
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
  projectors. It sends jobs to async tasks, appends small non-fsynced private
  frames to local disk, writes the committed watermark + `Notify` for the WAL
  projector, and polls background completion from shared `ActorProgress` after
  a unit wake signal.
- **Single-writer state.** `SymbolEngine` controls all mutation of the book and
  order registry. Public event publication is best-effort; private projection
  consumes the actor-written spool in a separate async task. Neither owns or
  mutates matching state.

### Actor control state

The actor tracks watermarks that gate checkpointing and trimming:

| State | Meaning |
| --- | --- |
| `last_seq` | last committed `symbol_seq` |
| `last_checkpoint_seq` | last durable checkpoint barrier |
| `wal_shipped_seq` / `wal_shipped_position` | WAL Projector acknowledged through this command / Kafka position |
| `private_shipped_seq` | Private Projector acknowledged all private reports through this command |
| `public_offset` | last generated public event offset through `last_seq` (stored as checkpoint `last_public_offset`) |
| `checkpoint_in_flight` | one snapshot upload pending |

Checkpoint barriers require `wal_shipped_seq >= last_seq` and
`private_shipped_seq >= last_seq`, no upload in flight, and interval reached.
Public event publication is best-effort and does not gate checkpoints.
The actor captures an immutable snapshot, rotates the WAL segment, hands the
snapshot off, and immediately resumes command processing.

## Symbol state and consistency boundary

`SymbolEngine` is the per-symbol consistency boundary:

- wraps the matching engine (`Engine<i64, u64>`, prices in ticks, quantities in
  lots) and an order registry of accepted orders (including terminal ones):
  `order_id → participant, request_id, symbol, side, price, quantity, TIF`.
- Submit/cancel return a weak disposition: accepted/cancelled order terms or a
  typed reject. Execution state (fills/done/remaining) is **not** part of the
  command response; it is projected by the actor, published best-effort on
  `market.events` and at-least-once on `private.reports` for private WS
  delivery.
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
- Snapshotter reports the checkpoint result into shared `ActorProgress` and
  wakes the actor. Only after a durable `Ok(N)` result does the actor trim
  segments covered by `N`.
- Checkpoint gating waits for WAL shipping and private publication: all
  records through `N` must have been acknowledged by the WAL Projector and the
  Private Projector. Kafka WAL or private lag/failure pauses checkpoints and
  trimming; WAL and the private spool grow; matching/acks continue unaffected.
  Public best-effort event publication does not gate checkpoints.
- Failure behavior: checkpoint upload failure or trim failure fail-stops that
  symbol; old checkpoint + all WAL segments remain recoverable.

## Projection architecture

Kafka is a projection, never the ack path. One shared pod Kafka producer
(`rdkafka`, `acks=all`, idempotence, batching) serves one async WAL Projector,
one best-effort public Event Projector task, and one reliable Private Projector
task backed by a per-symbol disk spool. The WAL Projector and Private Projector
report progress/failure through shared `ActorProgress`; the actor projects
events inline, appends private frames to the spool, and sends public events
fire-and-forget over a bounded channel.

### WAL Projector

- Ships encoded WAL frames to `engine.wal.commands`, key = symbol, in
  `symbol_seq` order; one in-flight batch per symbol.
- Advances `shipped_seq`/Kafka position only after all delivery acks; retries
  the same batch with backoff on failure.
- At-least-once semantics; recovery skips duplicate `symbol_seq`.
- Used as node-loss fallback log (with checkpoint Kafka position). Fatal read
  errors fail-stop the symbol.

### Public Event Projector

The public Event Projector is an async best-effort Kafka publisher for
`market.events`:

- The authoritative symbol actor applies commands with
  `matching-engine-rs` 0.2 synchronous collection
  (`submit_collecting`/`cancel_collecting`, built on `submit_with_events`/
  `cancel_with_events`) and builds public/private envelopes inline via
  `EventCollector`/`EventProjection` during both live apply and recovery replay.
- Each command's public events are offered fire-and-forget to a bounded `mpsc`
  channel (capacity 1024). A full/closed channel drops those public events with
  a `tracing` warning so the actor never blocks.
- The public projector publishes records sequentially per symbol and retries
  only the current record with exponential backoff, dropping a record after
  `MAX_PUBLISH_ATTEMPTS = 6` failed attempts. It has no shadow `SymbolEngine`,
  WAL reader, checkpoint state or actor control acks.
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
- Projection errors (event sequence gap, missing metadata) are logged and the
  affected command's projected events are dropped; never fail the actor.
- Best-effort contract: Kafka outages may lose `market.events` records and
  retries/recovery may repeat public offsets. Market-data dedupes by
  `(symbol, offset)` and recovers from snapshots.

### Private Spool and Private Projector (`kafka/private_spool.rs`, `kafka/private_projector.rs`)

- The spool is an ephemeral per-symbol append-only file under
  `<data_dir>/<encoded-symbol>/private-spool/private.spool`, recreated at
  startup. It bridges the actor and Kafka without blocking the actor on broker
  I/O and without a bounded in-memory drop point.
- The actor appends one length/CRC-framed spool frame per command containing
  `command_seq` and that command's private reports (empty frames included for
  zero-report commands or projection errors). Appends are local sequential
  writes without fsync; WAL + checkpoint replay is the durability boundary.
  A spool append failure fail-stops the symbol.
- The async Private Projector tails the spool sequentially. It publishes one
  report at a time and retries the current report forever with backoff on
  Kafka failure, never skipping or dropping it. After all reports in a frame
  are acknowledged it marks the frame consumed, advances
  `private_shipped_seq` in `ActorProgress`, and wakes the actor. The spool
  compacts its file back to offset zero once the projector has consumed
  everything.
- A fatal spool read/ack/projector error records a private failure in
  `ActorProgress`, causing the actor to fail-stop that symbol.
- At-least-once contract: Kafka retries/recovery/restarts can repeat private
  reports; deterministic globally unique `event_id`/`fill_id` let consumers
  dedupe. Checkpoints and WAL trimming require both `wal_shipped_seq` and
  `private_shipped_seq` through `last_seq`, so Kafka outages grow WAL and
  spool instead of dropping unacked private reports. The private WS hub drops
  duplicate/stale live reports by per-`(participant, symbol)` monotonic
  `(command_seq, report_index)` watermarks; persisted private report resources
  are a future slice.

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
   - create a fresh per-symbol private spool and replay the WAL tail through
     the authoritative actor engine during startup, appending one private frame
     per recovered command and collecting recovered public events for the
     best-effort public projector,
   - initialize `private_shipped_seq = N`, then start actor/projectors;
     recovered private reports are published at-least-once, recovered public
     events may duplicate or be dropped, and deterministic offsets/IDs let
     consumers dedupe.
2. **Node-loss fallback (local symbol WAL directory absent, Kafka configured):**
   - load checkpoint state/`KafkaPosition` (or base 0 without checkpoint),
   - consume Kafka `engine.wal.commands` records for the symbol after position
     → validate/decode/contiguous/dedupe → replay into fresh engine,
   - materialize recovered tail into a new local WAL segment + sync, rebuild
     the private spool from the recovered tail, and start actor/projectors from
     the recovered sequence with `private_shipped_seq = N`.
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
WAL projection is at-least-once and recovery relies on contiguous `symbol_seq`.
Private projection is at-least-once to Kafka through spool retry and the
checkpoint gate; crash/recovery replay can duplicate reports, and deterministic
`event_id`/`fill_id` identities let consumers dedupe. Public event projection
remains best-effort and may drop during Kafka outages.

## Failure isolation

- **Per-symbol fail-stop:** actor panic, WAL append/fsync error, private spool
  append/read failure, snapshot upload failure, or WAL Projector fatal error
  stops only that symbol; other symbols and the gRPC server continue. Pending
  callers receive `Unavailable`.
- **Projection degradation:** WAL Projector and Private Projector publish
  failures retry forever and pause checkpoints/trimming (WAL and private spool
  grow) while matching continues. Public Event Projector publish failures
  retry the current record for bounded attempts then drop it; projection errors
  are logged and drop the affected command's projected events (private spool
  still appends an empty frame so sequence progress can advance) without
  stopping matching or checkpoints.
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
  checkpoint, epoch/lease fencing and persisted private report resources,
  gateway query endpoints, WAL locking/preallocation/streaming recovery.
