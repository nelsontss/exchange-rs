# Market data and consumers — architectural internals

Status: designed; engine-pod already produces the public/private topics and
WAL command log. Book builders, public WebSocket gateways, charts, archive and
replay apps are future work.

## Dataflow architecture

```mermaid
flowchart LR
    subgraph POD["Engine pods"]
        EP["Event Projector (shadow SymbolEngine)"]
        WP["WAL Projector"]
    end

    subgraph KAFKA["Kafka"]
        EV[("market.events<br/>key = symbol · public")]
        PR[("private.reports<br/>key = participant:symbol")]
        WC[("engine.wal.commands<br/>key = symbol · WAL frames")]
    end

    BB["Book builders<br/>L2 state per symbol"] --> WS["Public market-data WS gateways"]
    WS --> C["Market data clients"]
    EV --> BB
    EV --> CH["Charts / analytics"]
    EV --> AR["Archive consumer"] --> COLD[("Cold DB")]
    EV --> RP["Replay / audit tools"]
    PR --> PG["Order/private WS gateway or report router"] --> PC["Private clients"]
    PR -.->|"ACL-controlled"| RP
    WC -.->|"node-loss recovery"| EP
    WC --> RP

    EP --> EV
    EP --> PR
    WP --> WC
```

## Public event stream architecture

`market.events` is an at-least-once, per-symbol ordered public projection:

- Partition key = `symbol`; one Kafka partition per symbol maps consumer
  parallelism to symbol independence (no cross-symbol ordering).
- Value: protobuf `MarketEventEnvelope`:
  - `offset` — contiguous per-symbol public market-data offset,
  - `command_seq` — originating WAL command sequence,
  - `ts_micros`, `symbol`,
  - `kind`: `Trade {price_ticks, quantity_lots, taker_side}`,
    `LevelChanged {side, price_ticks, quantity_lots}`,
    `BboChanged {bid: Option<BookLevel>, ask: Option<BookLevel>}`.
- Public-safe by schema: **no participant, request, client or order ids**.
  Engine `Fill` becomes a public `Trade`; engine `Accepted`/`Rested` are
  internal lifecycle only and do not appear publicly; private reports live on
  `private.reports` with separate ACLs.
- `offset` is the public per-symbol record sequence and is persisted in
  checkpoints (`last_public_offset`). Kafka partition offsets are the
  transport/resume position for consumers; do not confuse the two.
- Producer retries/restarts can duplicate records; consumers apply the rule
  `ignore offset <= last_applied`, require `offset == last_applied + 1` for
  normal progress, and treat gaps as resync triggers.

## Book builder and public WebSocket architecture

A book builder consumes one or more symbol partitions and maintains per-symbol
L2 state:

```text
consume market.events (partition = symbol)
  snapshot/backfill state at offset O
  apply LevelChanged/BboChanged deltas in offset order
  aggregate Trade records for trade channel
  periodically snapshot state for fast subscriber catch-up
  detect gaps/retention loss → resync/rebuild
```

Public WebSocket gateways serve `api.md` §5:

- On `subscribe` with channels `book`/`trades`, optional `depth`, optional
  `after`: if `after` is within retained offsets, send deltas/trades after it;
  otherwise send fresh `snapshot` (book) or `gap` (trades) and continue from
  current offset.
- Guarantees: per-symbol offsets are contiguous and strictly increasing across
  `snapshot`/`delta`/`trade` seen by a subscriber; a book subscriber gets
  snapshot at `N` then deltas `N+1…` without gaps. A gap means retention/slow
  consumer; resubscribe for a fresh snapshot.
- Public WS messages never expose participant or order IDs, even though
  internal WAL commands/private reports carry them.
- **Offset framing for public WS:** lifecycle reports live on
  `private.reports`; public WS offsets must be contiguous for messages actually
  sent on the public subscription. The book builder owns mapping public event
  offsets into subscriber-visible offset progress; it must not leave holes for
  records that are not emitted publicly.
- Slow consumer policy: bounded per-connection queue; overflow closes with
  `1013` (`slow_consumer`), client resubscribes for a fresh snapshot.

## Private report stream

Private reports are strictly separated from public market data:

- Topic `private.reports`, key `participant:symbol`, protobuf
  `PrivateReportEnvelope` (`Ack`/`Reject`/`CancelAck`/`Fill`/`Done`).
- Ordered per participant/symbol by partition key; deterministic `event_id`
  and `fill_id` enable dedupe across at-least-once delivery.
- Consumed by the order/private WS gateway or a presence-aware report router,
  never by public book builders/charts. ACLs and encryption must isolate it;
  retention/PII policy is stricter than public market data.

## Consumer archetypes

- **Book builders/public WS:** stateful per-symbol L2 projection; snapshot +
  delta fan-out; gap detection; slow-consumer disconnect/resync.
- **Charts/analytics:** stateless/aggregating consumers of `Trade`; compute
  candles downstream; venue does not compute candles.
- **Archive:** idempotent history into cold DB keyed by `(symbol, offset)`/
  event id; commit consumer offsets only after DB write; not a recovery source
  for engine state. Can consume `private.reports` under strict ACL for audit.
- **Replay/audit tools:** use `engine.wal.commands` WAL frames (deterministic
  command replay), `market.events`, and optionally `private.reports` subject
  to retention/ACL.

## Retention, ordering and failure

- Kafka retention must cover the checkpoint interval plus maximum tolerated
  consumer lag. `engine.wal.commands` must use `cleanup.policy=delete` (not
  compaction) because fallback replay needs every sequential command.
- Kafka down/lag: engine matching continues; pods retry projections, pause
  checkpoints/WAL trimming and grow local WAL; market data/reports lag.
- Consumer lag beyond retention: offset gap; book builder/public WS resyncs
  from latest snapshot; archive gap is operator-visible; replay uses retained
  range.
- Node loss: engine pod recovers checkpoint + Kafka WAL fallback; public
  consumers independent.
- Cross-symbol ordering does not exist; audit merges by `(ts, pod, symbol_seq)`.
