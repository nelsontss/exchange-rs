# engine-pod

Implementation, configuration and developer reference for the engine pod.
Architecture and design rationale live in
[../../docs/components/engine-pod.md](../../docs/components/engine-pod.md);
client-facing behavior is in [../../docs/api.md](../../docs/api.md).

Status: implemented command handling, WAL, checkpoints, Kafka event/report
projection and WAL-fallback recovery; private-report routing/WS and epoch
fencing are future work. For the local Kafka/S3 dev stack and direct gRPC
interaction, see [../../docs/local-dev.md](../../docs/local-dev.md); local pod
env defaults live in [`dev.env`](dev.env).

## Process layout

```text
apps/engine-pod/src/
  main.rs                   tracing, env config, tonic server boot
  engine/
    pod.rs                  Pod open/recovery/startup, PodConfig, PodError
    symbol_actor.rs         per-symbol OS actor thread, mailbox, WAL commit loop
    symbol_engine.rs        SymbolEngine: matching engine + order registry + checkpoint
    order.rs                Order, CancelRequest, SubmitAck/CancelAck, rejects
    clock.rs                injected Clock for WAL timestamps
  grpc/
    symbol_service.rs       unary SymbolService rpc SubmitOrder/CancelOrder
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
    wal_projector.rs        per-symbol WAL frame shipping to engine.wal.commands
    event_projector.rs      shadow SymbolEngine replay -> market.events/private.reports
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
checkpoints still work; no Kafka projectors are spawned and checkpoint trimming
does not wait for Kafka. With Kafka enabled, checkpoints and WAL trimming wait
for both WAL and event projections to acknowledge through the barrier.

## Startup and recovery

`Pod::open_with_config` runs asynchronously before serving. For each symbol:

1. Load the latest checkpoint object from the configured `CheckpointStore`
   (NotFound => `None`).
2. Restore a `SymbolEngine` (matching engine checkpoint + order registry) or
   create a fresh one. `last_symbol_seq` is the checkpoint base sequence `N`
   (0 when no checkpoint). The checkpoint's `last_public_offset` seeds the
   event projector.
3. Open the segmented local WAL under
   `<data_dir>/<encoded-symbol>/wal/`.
   - Records with `symbol_seq <= N` are filtered as checkpoint-covered.
   - A torn final frame is truncated; corruption before the tail or sequence
     gaps refuse startup for that symbol.
4. If the symbol WAL directory was **absent** (fresh node after node loss) and
   Kafka is configured, run Kafka fallback recovery (below). Otherwise replay
   the local WAL tail `> N` through `SymbolEngine`.
5. Spawn, for the symbol:
   - one actor OS thread + bounded command mailbox,
   - the Snapshotter tokio task (checkpoint upload),
   - the async WAL Projector when Kafka is enabled,
   - the async Event Projector + shadow `SymbolEngine` when Kafka is enabled.

`PodError` aggregates startup/recovery failures: `Wal(WalError)`,
`Checkpoint(String)`, `Kafka(String)`, or `Config(String)`. Failures from a
single symbol fail pod startup rather than serving uncertain state.

## Symbol actor and mailbox

```text
gRPC SubmitOrder/CancelOrder
        │
        ▼
 Pod::submit/cancel ── try_send (bounded crossbeam channel) ──▶ symbol actor thread
   (unknown symbol rejected immediately)          │
                                                  ▼
                                  drain up to 256 queued commands
                                  assign symbol_seq + ts
                                  WAL append batch + fsync
                                  apply each command to SymbolEngine
                                  reply to each oneshot
                                  publish committed_seq + Notify
                                  maybe rotate WAL / emit checkpoint
```

- Every symbol owns one OS thread; `fsync` blocks only that symbol's thread.
- The gRPC handler never waits for mailbox space: `try_send` returns
  `Overloaded` immediately when full (mapped to gRPC/proto `Overloaded`);
  a stopped symbol returns `Unavailable`.
- Group commit: up to 256 commands dequeue together; one WAL batch write and
  one `sync_data` precedes applying the batch.
- Sequence/timestamp assignment (`symbol_seq`, `ts_micros`) happens on dequeue
  before WAL append. Rejected engine commands are still sequenced/logged and
  replay deterministically to the same rejection.
- `committed_seq` (atomic) + per-projector `Notify` wakes the WAL and Event
  projectors after a batch is durable/applied. The actor never awaits Kafka or
  network I/O.
- A second control channel brings checkpoint/projector acks back to the actor
  (`CheckpointDurable`, `CheckpointFailed`, `ProjectorShipped`,
  `ProjectorFailed`, `EventsShipped`, `EventProjectorFailed`).
- `SymbolEngine` keeps the matching `Engine<i64,u64>` plus an order registry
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
  - Event Projector acknowledged through `last_seq`,
  - no checkpoint upload in flight,
  - Event Projector has not failed.
- At the barrier:
  1. Actor captures the immutable `Checkpoint` state (engine checkpoint +
     registry clone + sequence/position/offset metadata).
  2. Actor rotates the WAL segment.
  3. Actor sends the snapshot to the in-process async **Snapshotter** task and
     continues immediately (never awaits object-store I/O).
  4. Snapshotter encodes + PUTs; on success sends `CheckpointDurable(seq)`;
     on failure sends `CheckpointFailed`.
  5. Actor trims closed WAL segments covered by the durable checkpoint. Any
     trim failure fail-stops the symbol.
- Checkpoint failure or successful-then-trim failure fail-stops that symbol;
  old checkpoint + all WAL segments remain recoverable.
- Checkpoints only occur after both WAL and event projections have acked
  through the barrier, so trimming never discards commands needed for
  projection. Kafka lag pauses checkpoints/trimming and grows WAL; matching
  continues.

## Kafka projections

Kafka is a projection, never the ack path. One shared pod producer
(`rdkafka` `FutureProducer`, `acks=all`, idempotence, batched) is used by
per-symbol projector tasks.

### WAL Projector (`kafka/wal_projector.rs`)

- Async task per symbol reading committed WAL records after `shipped_seq` via
  `FileWalReader`; publishes binary WAL frames to `engine.wal.commands`
  keyed by symbol.
- On success advances `shipped_seq` to the batch's last `symbol_seq` and sends
  `ProjectorShipped { seq, position }` to the actor; on failure retries the
  same batch with backoff. One in-flight batch per symbol.
- At-least-once across restarts; duplicates are skipped by `symbol_seq` on
  fallback recovery.
- Fatal projector errors (WAL read/lag) fail-stop that symbol (`ProjectorFailed`).

### Event Projector (`kafka/event_projector.rs`)

- Owns a **shadow `SymbolEngine`** restored from the checkpoint (engine +
  registry) or fresh when no checkpoint. Starting cursor is the checkpoint
  sequence; it replays committed WAL tail commands `> processed_seq`.
- Uses `matching-engine-rs` 0.2 synchronous collection
  (`submit_collecting`/`cancel_collecting`, built on `submit_with_events`/
  `cancel_with_events`) so one command's complete event stream is returned in
  order without a broadcast ring/Lagged failure mode. Event sequence
  continuity is still validated against the shadow engine sequence.
- Command result mapping:
  - `SubmitAck::Accepted` -> private `Ack`;
    `Rejected` -> private `Reject` (engine rejection code).
  - `CancelAck::Cancelled` -> private `CancelAck`;
    `Rejected` -> private `Reject`.
  - Engine events:
    - `Fill` -> one public `Trade` (price, quantity, taker side) + two private
      `Fill` reports (taker and maker, registry-derived participant,
      request_id, order_id, side, role, taker side; deterministic `fill_id`).
    - `Done` -> private `Done` report for the order owner (filled/cancelled,
      filled/remaining).
    - `LevelChanged` / `BboChanged` -> public market events.
    - `Accepted` / `Rested` are consumed for sequence continuity only; public
      lifecycle events are not emitted, private Ack/CancelAck cover them.
- Public events go to `market.events` keyed by symbol, with a contiguous
  per-symbol public `offset` (stored in checkpoints as `last_public_offset`),
  `command_seq`, `ts_micros`, symbol, and public-only payload
  (`Trade`/`LevelChanged`/`BboChanged`). No participant, request, or order ids.
- Private reports go to `private.reports` keyed by `participant:symbol`, with
  deterministic `event_id = evt-{command_seq}-{index}`, `command_seq`,
  `ts_micros`, symbol, participant, and `Ack`/`Reject`/`CancelAck`/`Fill`/
  `Done` payloads (including public trade fields on fills).
- Keeps one pending batch in memory (up to 64 commands per chunk). On publish
  failure it retains the pending batch and retries without re-applying the
  shadow engine. Public and private both must ack before `EventsShipped { seq,
  public_offset }` is sent to the actor.
- Fatal projection errors (WAL read fail, event sequence gap, missing registry
  metadata) are logged via `tracing`, send `EventProjectorFailed`, and pause
  checkpoints/trimming but do not stop matching. Kafka publish failures are
  warnings + retries, not fatal.
- At-least-once duplicate semantics on restart/retry: public consumers dedupe
  by `offset`; private consumers dedupe by `event_id`/`fill_id`.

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
3. Replay recovered records into the fresh engine, materialize them into a new
   local WAL segment and sync it, then start the actor/Event Projector.
4. Retention gaps, partition/topic mismatch, corrupt frames or Kafka
   unavailability on this node-loss path refuse startup rather than guess.

RPO on node loss = commands after the last durable checkpoint/Kafka shipped
position; local process crash with intact WAL loses no acked data. Kafka
records are at-least-once, so recovered tail/events may be duplicated with
identical sequence/offset; consumers dedupe.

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

## Error taxonomy

- `WalError` — WAL I/O, frame corruption, sequence gaps, oversized records.
- `CheckpointError` — checkpoint encode/decode/restore corruption or object
  store/config failures.
- `KafkaError` — Kafka producer/consumer/broker/retention/fallback record
  failures.
- `ProjectionError` — Event Projector operational failures (WAL read, event
  sequence gap, missing order metadata); logged, never written to WAL.
- `PodError` — public pod-open error aggregating Wal/Checkpoint/Kafka/Config.

## Future work

- `request_id` `(participant, request_id)` idempotency table and stored
  outcomes (WAL/checkpoint).
- Private report routing/WS gateway consumer and presence lookup.
- Epoch fencing/ownership leases in pod command gating and Kafka produce.
- WAL/checkpoint hardening: locking, directory fsync, streaming recovery,
  retention/checkpoint config tuning.
- If shadow replay CPU becomes significant, consider live actor event capture
  or extracting projection work, while keeping synchronous per-command event
  collection.
