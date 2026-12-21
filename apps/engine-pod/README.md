# engine-pod

Implementation, configuration and developer reference for the engine pod.
Architecture and design rationale live in
[../../docs/components/engine-pod.md](../../docs/components/engine-pod.md);
client-facing behavior is in [../../docs/api.md](../../docs/api.md).

Status: implemented command handling, WAL, checkpoints, at-least-once WAL
shipping, at-least-once private report publication with a per-symbol spool and
checkpoint gate, best-effort public market-event projection and WAL-fallback
recovery; private order history/REST queries live in `private-market-data`;
epoch fencing is future work. For the local Kafka/S3 dev stack and direct gRPC
interaction, see [../../docs/local-dev.md](../../docs/local-dev.md); local pod
env defaults live in [`dev.env`](dev.env).

## Process layout

```text
apps/engine-pod/src/
  main.rs                   tracing, env config, tonic server boot
  engine/
    pod.rs                  Pod open/recovery/startup, PodConfig, PodError
    symbol_actor/
      mod.rs                module declarations and re-exports
      actor.rs              SymbolActor thread state + WAL commit/checkpoint loop
      actor/handle.rs       SymbolActorHandle spawn + try_submit/try_cancel/book_snapshot
      actor_command.rs      ActorCommand + CommandReply
      mailbox_drain.rs      MailboxDrain
      progress.rs           ActorProgress shared completion state
      replay.rs             replay_records startup recovery helper
      snapshot_request.rs   SnapshotRequest on-demand snapshot request
    symbol_engine/
      mod.rs                SymbolEngine trait + checkpoint/order-metadata types
      symbol_engine.rs      MatchingSymbolEngine: matching engine + order registry
    snapshot.rs             public-safe book snapshot types/errors
    order.rs                Order, CancelRequest, SubmitAck/CancelAck, rejects
    clock.rs                injected Clock for WAL timestamps
  grpc/
    symbol_service.rs       unary SymbolService rpc SubmitOrder/CancelOrder
    market_data_service.rs  MarketDataService.GetBookSnapshot public snapshot RPC
  wal/
    record.rs               frame codec (version/CRC/record), parse/truncate
    file.rs                 FileSegmentLog (segments, rotation, trim, recovery)
    mod.rs                  LogStore trait, read_committed_records, WalError
  checkpoint/
    mod.rs                  Checkpoint, KafkaPosition, CheckpointStore, CheckpointError
    codec.rs                versioned CRC-checked checkpoint encoding
    store.rs                ObjectStoreCheckpointStore (object_store crate)
  kafka/
    mod.rs                  KafkaConfig, WalPublisher, EventPublisher, KafkaWalSource,
                            KafkaRuntime, KafkaError
    wal_projector.rs        WalProjector: WAL frame shipping to engine.wal.commands
    event_projector.rs      public EventProjector: best-effort bounded-retry publishing
    private_spool.rs        ephemeral per-symbol disk spool for private report frames
    private_projector.rs    reliable PrivateProjector: spool -> private.reports forever retry
    event_collector.rs      EventProjection/EventCollector: engine events -> public/private reports
    rdkafka.rs              rdkafka producer/consumer adapters
```

## Configuration

| Env | Default | Purpose |
| --- | --- | --- |
| `ENGINE_POD_ADDR` | `127.0.0.1:50051` | gRPC listen address |
| `ENGINE_POD_SYMBOLS` | `BTC-USD` | comma-separated symbols to host |
| `ENGINE_POD_DATA_DIR` | `data` | local per-symbol WAL directory root |
| `ENGINE_POD_MAILBOX_CAPACITY` | `1024` | bounded command mailbox per symbol |
| `ENGINE_POD_CHECKPOINT_URL` | `file://<data_dir>/checkpoints` | object-store URL for checkpoints (`s3://bucket/prefix` for durable deployments) |
| `ENGINE_POD_CHECKPOINT_INTERVAL` | `10000` | command interval between checkpoint barriers |
| `ENGINE_POD_KAFKA_BROKERS` | unset | enables Kafka projectors/fallback when set |
| `ENGINE_POD_KAFKA_TOPIC` | `engine.wal.commands` | WAL-frame fallback topic |
| `ENGINE_POD_KAFKA_MARKET_TOPIC` | `market.events` | public-safe market events topic |
| `ENGINE_POD_KAFKA_PRIVATE_TOPIC` | `private.reports` | private per-participant reports topic |

Without `ENGINE_POD_KAFKA_BROKERS`, the pod runs local-only: matching, WAL and
checkpoints still work; no Kafka projectors or private spool are created and
checkpoint trimming does not wait for Kafka. With Kafka enabled, checkpoints
and WAL trimming wait for both the WAL Projector and Private Projector to
acknowledge through the barrier; public Event Projector publication is
best-effort and does not gate checkpoints.

## Startup and recovery

`Pod::open_with_config` runs asynchronously before serving. For each symbol:

1. Load the latest checkpoint object from the configured `CheckpointStore`
   (NotFound => `None`).
2. Restore a `SymbolEngine` (matching engine checkpoint + order registry) or
   create a fresh one. `last_symbol_seq` is the checkpoint base sequence `N`
   (0 when no checkpoint). The checkpoint's `last_public_offset` seeds the
   actor's event projection public offset.
3. Open the segmented local WAL under
   `<data_dir>/<encoded-symbol>/wal/`.
   - Records with `symbol_seq <= N` are filtered as checkpoint-covered.
   - A torn final frame is truncated; corruption before the tail or sequence
     gaps refuse startup for that symbol.
4. When Kafka is configured, clear/recreate the ephemeral private spool under
   `<data_dir>/<encoded-symbol>/private-spool/`. If the symbol WAL directory
   was **absent** (fresh node after node loss), run Kafka fallback recovery
   (below). Otherwise replay the local WAL tail `> N` through the authoritative
   `SymbolEngine`, collecting recovered public events for the best-effort
   public projector and appending one private frame per recovered command to
   the fresh spool (empty frames included).
5. Spawn, for the symbol:
   - one actor OS thread + bounded command mailbox,
   - the Snapshotter tokio task (checkpoint upload),
   - the async WAL Projector when Kafka is enabled,
   - the async best-effort public Event Projector when Kafka is enabled,
   - the reliable Private Projector reading the fresh spool when Kafka is
     enabled, with `private_shipped_seq` initialized to `N`.

`PodError` aggregates startup/recovery failures: `Wal(WalError)`,
`Checkpoint(String)`, `Kafka(String)`, `Spool(String)`, or `Config(String)`.
Failures from a single symbol fail pod startup rather than serving uncertain
state.

## Symbol actor and mailbox

```text
gRPC SubmitOrder/CancelOrder
        │
        ▼
 Pod::submit/cancel ── try_send (bounded crossbeam channel) ──▶ symbol actor thread
   (unknown symbol rejected immediately)          │
                                                  ▼
                                  dequeue one command
                                  assign symbol_seq + ts
                                  WAL append + fsync
                                  apply via collecting SymbolEngine
                                  project events
                                  reply to oneshot
                                  fire-and-forget EventBatch
                                  publish committed_seq + Notify
                                  maybe rotate WAL / emit checkpoint
```

- Every symbol owns one OS thread; `fsync` blocks only that symbol's thread.
- The gRPC handler never waits for mailbox space: `try_send` returns
  `Overloaded` immediately when full (mapped to gRPC/proto `Overloaded`);
  a stopped symbol returns `Unavailable`.
- Per-command durability: each dequeued command appends one WAL record and
  calls `sync_data` before apply/ack. Group commit is a future throughput
  optimization.
- Sequence/timestamp assignment (`symbol_seq`, `ts_micros`) happens on dequeue
  before WAL append. Rejected engine commands are still sequenced/logged and
  replay deterministically to the same rejection.
- `committed_seq` (atomic) + `Notify` wakes the WAL Projector after a command
  is durable/applied. Public events are offered to a bounded fire-and-forget
  channel (capacity 1024); a full or closed channel drops public events. The
  actor appends one private frame per command to the per-symbol spool and
  notifies the Private Projector. The actor never awaits Kafka or network I/O.
- Background task completion is shared `ActorProgress` state plus a bounded(1)
  wake signal (no `ActorControl` message channel): Snapshotter writes
  checkpoint durable/failed, WAL Projector writes shipped seq/position or
  failure, Private Projector writes private shipped seq or failure; the actor
  polls on wake. Public Event Projector publication is best-effort and never
  acks to the actor.
- `MatchingSymbolEngine` implements the `SymbolEngine` trait and keeps the matching `Engine<i64,u64>` plus an order registry
  (`order_id -> participant, request_id, symbol, side, price, quantity, TIF`).
  Accepted orders (including terminal ones) remain in the registry for
  cancel-state/ownership checks, private report attribution and checkpoints.

## WAL

Per-symbol segmented append-only files:
`<data_dir>/<encoded-symbol>/wal/<first_seq:020>.wal`.

Record frame:

```text
[version u16][body_len u32][crc32 u32][body]
```

Body (little-endian, length-prefixed strings):

```text
symbol_seq u64 | ts i64 | participant | request_id |
operation u8 (1 submit / 2 cancel) | payload
```

- Version 1; max body 64 KiB; CRC32 covers version + length + body.
- Submit payload: symbol, side, price ticks, quantity lots, time-in-force.
- Cancel payload: symbol, order_id.
- Only business commands are stored — no operational/projection errors.
- `FileSegmentLog::append` writes complete frames and updates the active
  segment; `sync` calls `sync_data` on the active segment.
- `rotate(next_seq)` closes/syncs the active segment and starts the next
  segment lazily on the next append.
- `trim(checkpoint_seq)` deletes closed segments with `last_seq <=
  checkpoint_seq`; active segments are never removed.
- `LogStore` is the trait seam (`FileSegmentLog` production, test mocks in
  tests).
- Recovery/readers scan `.wal` segments in first-sequence order, parse
  contiguous frames, truncate torn tails, and refuse corruption/sequence gaps.
  `read_committed_records(after_seq, up_to_seq)` lets projectors read only
  already-committed records without mutating the WAL.

Known hardening opportunities for later: file locking/single-writer guard,
streaming recovery rather than whole-segment read, directory fsync on
segment creation/deletion, WAL preallocation and platform-full-fsync policy.

## Checkpoints and Snapshotter

Checkpoint object (format version 3) contains:

- `last_symbol_seq: u64`,
- `last_public_offset: u64` (last public market-events offset covered),
- optional `KafkaPosition { topic, partition, offset }` for the checkpointed
  `symbol_seq` (offset of the last shipped WAL record at that sequence),
- `SymbolCheckpoint { symbol, Engine Checkpoint, order registry records }`.

The encoded object is a versioned CRC32-checked frame. Checkpoint loading
validates CRC/version, `Engine::restore`, registry/engine consistency (every
live engine order has matching registry metadata and quantity) and symbol
identity.

- Storage is the async `CheckpointStore` trait. The implemented backend is
  `ObjectStoreCheckpointStore` backed by the `object_store` crate, configured by
  URL (S3-compatible/MinIO for node-loss durability; `file://` for local/dev).
  `store` uses atomic object PUT; `load` treats NotFound as `None`.
- Trigger gate in the actor (Kafka enabled):
  - command interval reached since `last_checkpoint_seq`,
  - WAL projector acknowledged through `last_seq`,
  - private projector acknowledged through `last_seq` (all private reports
    for commands `<= last_seq` acked by Kafka),
  - no checkpoint upload in flight.
- At the barrier:
  1. Actor captures the immutable `Checkpoint` state (engine checkpoint +
     registry clone + sequence/position/offset metadata).
  2. Actor rotates the WAL segment.
  3. Actor sends the snapshot to the in-process async **Snapshotter** task and
     continues immediately (never awaits object-store I/O).
  4. Snapshotter encodes + PUTs; on success records durable `seq` in shared
     `ActorProgress`; on failure records checkpoint failure.
  5. Actor trims closed WAL segments covered by the durable checkpoint. Any
     trim failure fail-stops the symbol.
- Checkpoint failure or successful-then-trim failure fail-stops that symbol;
  old checkpoint + all WAL segments remain recoverable.
- Checkpoints only occur after WAL shipping and private publication have acked
  through the barrier, so trimming always preserves commands needed for
  node-loss fallback and for replaying unacked private reports. Kafka WAL or
  private lag pauses checkpoints/trimming and grows WAL and the private spool;
  matching continues. Public best-effort event publication does not gate
  checkpoints.
- `last_public_offset` in the checkpoint is the actor's generated public event
  offset through `last_seq`; public event drops do not prevent checkpoint
  progress. Event IDs are deterministic across replay: public events dedupe by
  `(symbol, offset)`, private reports by globally unique `event_id`/`fill_id`.

## Kafka projections

Kafka is a projection, never the ack path. One shared pod producer
(`rdkafka` `FutureProducer`, `acks=all`, idempotence, batched) is used by
per-symbol projector tasks.

### WAL Projector (`kafka/wal_projector.rs`)

- Async task per symbol reading committed WAL records after `shipped_seq` via
  `FileWalReader`; publishes binary WAL frames to `engine.wal.commands`
  keyed by symbol.
- On success advances `shipped_seq` to the batch's last `symbol_seq`, records
  shipped `{seq, position}` in shared `ActorProgress`, and wakes the actor; on
  failure retries the same batch with backoff. One in-flight batch per symbol.
- At-least-once across restarts; duplicates are skipped by `symbol_seq` on
  fallback recovery.
- Fatal projector errors (WAL read/lag) record WAL-projector failure in `ActorProgress`; the actor fail-stops that symbol.

### Public Event Projector (`kafka/event_projector.rs`)

- Best-effort Kafka publisher for `market.events` only: no shadow
  `SymbolEngine`, no WAL reader, no checkpoint state and no actor feedback
  channel.
- Each command's public events are offered fire-and-forget through a bounded
  `mpsc` channel (capacity 1024). If the channel is full or closed, those
  public events are dropped with a warning so the actor never blocks.
- The public projector publishes records sequentially for its symbol and
  retries only the current record (never a whole multi-record batch after
  partial success) with exponential backoff up to
  `MAX_PUBLISH_ATTEMPTS = 6`, dropping that record on exhaustion.
- The authoritative symbol actor uses `matching-engine-rs` 0.2 synchronous
  collection (`submit_collecting`/`cancel_collecting`, built on
  `submit_with_events`/`cancel_with_events`) during live apply and recovery
  replay. `EventProjection`/`EventCollector` build public/private envelopes
  inline from the command result, ordered engine events and authoritative order
  registry metadata.
- Projection mapping (public and private paths):
  - `SubmitAck::Accepted` -> private `Ack`; `Rejected` -> private `Reject`.
  - `CancelAck::Cancelled` -> private `CancelAck`; `Rejected` -> private `Reject`.
  - `Fill` -> public `Trade` + taker+maker private `Fill` reports (deterministic
    `fill_id`, registry-derived participant/request/order/side/role).
  - `Done` -> private `Done` report.
  - `LevelChanged` / `BboChanged` -> public deltas.
  - Public events carry a generated per-symbol `offset` (seeded from checkpoint
    `last_public_offset`), `command_seq`, `ts_micros`, symbol and public-only
    payload. Private reports use globally unique deterministic `event_id =
    evt-{symbol_hex}-{command_seq}-{report_index}` and `fill_id =
    fill-{symbol_hex}-{command_seq}-{fill_index}`, keyed by
    `participant:symbol`, with explicit monotonic `report_index` on the
    envelope.
- Public publish failures may duplicate a single record on retry or drop
  records after exhausting attempts; consumers tolerate best-effort delivery
  using deterministic identities.
- Projection errors (event sequence gap, missing metadata) are logged and the
  affected command's projected events are dropped; they never fail the actor.
  The private spool still appends an empty frame for the command so progress
  can advance.
- Public best-effort contract: Kafka outages may lose `market.events`. Public
  market data recovers via engine snapshots and dedupes repeated records by
  `(symbol, offset)`.

### Private Spool and Projector (`kafka/private_spool.rs`, `kafka/private_projector.rs`)

- The actor appends one length/CRC-framed private spool frame per command
  containing `command_seq` and the command's private reports (empty frames
  included when there are no reports or projection failed). Writes are local
  sequential appends without fsync; WAL + checkpoint replay is the durability
  boundary. A spool append failure fail-stops the symbol.
- The spool is ephemeral under
  `<data_dir>/<encoded-symbol>/private-spool/private.spool`, cleared/recreated
  at startup and compacted back to offset zero once fully consumed. It bridges
  the actor and Kafka without blocking the actor on network I/O and without a
  bounded drop point.
- `PrivateProjector` tails the spool sequentially, publishes one report at a
  time, and retries the current report forever with exponential backoff on
  Kafka failure. After all reports in a frame are acknowledged it marks the
  frame consumed, advances `private_shipped_seq` in `ActorProgress`, and wakes
  the actor. A fatal spool read/ack error records a private failure so the
  actor fail-stops that symbol.
- At-least-once contract: Kafka retries/recovery/restarts can repeat private
  reports; deterministic globally unique `event_id`/`fill_id` let consumers
  dedupe. Checkpoints and WAL trimming require both `wal_shipped_seq` and
  `private_shipped_seq` through `last_seq`, so Kafka outages grow WAL and the
  spool instead of dropping private reports. The private WS hub drops
  duplicate/stale live reports by per-`(participant, symbol)` monotonic
  `(command_seq, report_index)` watermarks; private consumers still dedupe by
  `event_id`/`fill_id`; order history is projected into PostgreSQL by
  `private-market-data` for REST reconciliation, while fills history remains
  future work.

## Node-loss fallback

If a symbol's local WAL directory does not exist at startup and Kafka is
configured:

1. Load the latest checkpoint (`N`, optional `KafkaPosition`).
2. Read the symbol's Kafka records with `KafkaWalSource`:
   - with a checkpoint position: validate topic/partition and consume that
     partition from `offset + 1`;
   - without a position (or no checkpoint): consume retained partitions from
     earliest (base sequence 0);
   - filter by symbol key, decode WAL frames, skip duplicates `<= N`, require
     contiguous `N+1, N+2, …`, stop at the committed high watermark.
3. Replay recovered records into the fresh engine, rebuilding the fresh
   private spool with one frame per recovered command and collecting public
   events for the best-effort public projector, materialize them into a new
   local WAL segment and sync it, then start the actor, public Event Projector
   and Private Projector from recovered sequence with `private_shipped_seq = N`.
4. Retention gaps, partition/topic mismatch, corrupt frames or Kafka
   unavailability on this node-loss path refuse startup rather than guess.

RPO on node loss = commands after the last durable checkpoint/Kafka shipped
position; local process crash with intact WAL loses no acked data. WAL records
are at-least-once, so recovered tail commands may be duplicated with identical
`symbol_seq`; recovered projections reuse the same deterministic public
offsets and private event/fill IDs so consumers can dedupe duplicates. Private
projection is at-least-once to Kafka through spool retry and checkpoint gating;
public event projection remains best-effort and may still be dropped during
Kafka outages.

## gRPC command surface

`SymbolService` (`exchange.v1.SymbolService`) exposes unary:

- `SubmitOrder(SubmitOrderRequest) -> SubmitOrderResponse`
  (`accepted OrderInfo` or `SubmitRejection.Code`),
- `CancelOrder(CancelOrderRequest) -> CancelOrderResponse`
  (`cancelled OrderInfo` or `CancelRejection.Code`).

Wire values are internal integer ticks/lots, strings for participant/symbol/
request/order id. Invalid wire enums or non-numeric order id map to gRPC
`INVALID_ARGUMENT`; business mailbox overload maps to `Overloaded` response
code; stopped/WAL-failed symbol maps to gRPC `UNAVAILABLE`. `201`/`4xx` mapping
belongs to the order gateway. `201` is weak: accepted order terms + assigned
`order_id` only, no execution state; fills/cancels/done are asynchronous
events.

## Public book snapshot gRPC

`exchange.v1.MarketDataService.GetBookSnapshot(symbol)` returns a public-safe
L2 snapshot plus `latest_command_seq` and `last_offset`:

- On-demand snapshot comes from the authoritative `SymbolEngine` book
  (aggregated ticks/lots), `latest_command_seq` (last applied WAL `symbol_seq`,
  not the matching engine internal event sequence) and `last_offset` (generated
  public event offset through that command).
- `SymbolActorHandle` sends a snapshot request/reply message to the actor; the
  actor exclusively owns the engine and event projection (no engine mutex) and
  at a command boundary between commands bundles the authoritative book snapshot
  and public offset on demand. Snapshots may be ahead of best-effort Kafka
  publication but reflect a coherent command boundary.
- Snapshot gRPC is for lazy market-data seeding/recovery only; it does not add
  public load to the matching path per client request.
- Unknown symbol returns gRPC `NOT_FOUND`; stopped/unavailable snapshot returns
  `UNAVAILABLE`.

## Error taxonomy

- `WalError` — WAL I/O, frame corruption, sequence gaps, oversized records.
- `CheckpointError` — checkpoint encode/decode/restore corruption or object
  store/config failures.
- `KafkaError` — Kafka producer/consumer/broker/retention/fallback record
  failures.
- `SpoolError` — private spool I/O, framing/CRC corruption or sequence gaps.
- `ProjectionError` — event projection failures (event sequence gap, missing
  order metadata); logged and batch-dropped, never written to WAL.
- `PodError` — public pod-open error aggregating Wal/Checkpoint/Kafka/Spool/
  Config.

## Future work

- `request_id` `(participant, request_id)` idempotency table and stored
  outcomes (WAL/checkpoint).
- Private report routing/WS gateway consumer and presence lookup.
- Epoch fencing/ownership leases in pod command gating and Kafka produce.
- WAL/checkpoint hardening: locking, directory fsync, streaming recovery,
  retention/checkpoint config tuning.
- Optional fills history persistence in `private-market-data` if clients later
  need per-fill REST reconciliation.
- Public event publish retry limits/queue capacity and private spool retention
  settings can become configurable if outage tolerances differ from the
  built-in constants.
