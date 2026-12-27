# Private market-data service — architectural internals

Status: implemented in `apps/private-market-data` (live-only JWT-authenticated
`/v1/ws/private` over Kafka `private.reports`, verified offline via
`exchange-auth` + cached identity JWKS, plus a durable PostgreSQL order-history
consumer and authenticated REST order queries). Presence-based report routing
and fills-history persistence are future work.

## Boundaries and responsibility

`private-market-data` is a private-only read-side service, separate from the
public `market-data` service and order entry:

- consumes only `private.reports`,
- verifies a client's Bearer JWT (`read` scope) and resolves its `sub` to one
  `ParticipantId`,
- routes reports only to authenticated connections for that participant,
- projects private reports idempotently into PostgreSQL order state for REST
  reconciliation,
- serves the private WebSocket JSON protocol and REST order queries from
  [../../docs/api.md](../../docs/api.md),
- never consumes `market.events`, never serves public snapshots and never sends
  commands to engine pods.

## Runtime topology

```mermaid
flowchart TB
    subgraph EXT["External"]
        K[("Kafka<br/>private.reports")]
        C["Trading client / bot"]
    end

    subgraph SVC["private-market-data process"]
        MAIN["main.rs<br/>config + JwksTokenVerifier + PostgreSQL init + axum server"]
        ING["ingest/kafka.rs<br/>live consumer: all partitions at end offsets"]
        HIST["ingest/history.rs<br/>history consumer: stable group, earliest"]
        STORE["store.rs<br/>idempotent order projection + SQLx queries"]
        PG[("PostgreSQL<br/>private_history.orders")]
        HUB["hub.rs<br/>participant → broadcast sender<br/>+ connection ids"]
        API["api/<br/>router: ws, health + GET /v1/orders*"]
        WS["api/ws.rs<br/>auth handshake + op handling"]
        ORDERS["api/orders.rs<br/>JWT read scope + cursors + formatting"]
        MSG["exchange_api::messages<br/>PrivateReportEnvelope → JSON"]
        SESS["exchange_api::ws<br/>WsSession / broadcast or mpsc outbound"]
        AUTH["exchange-auth<br/>JwksTokenVerifier / JWKS cache"]

        subgraph PER["per client connection"]
            CONN["authenticated connection<br/>participant + broadcast::Receiver"]
        end
    end

    MAIN --> ING
    MAIN --> HIST
    MAIN --> API
    MAIN --> AUTH
    ING -->|"decode PrivateReportEnvelope"| HUB
    HIST -->|"apply_report tx + commit offset"| STORE
    STORE --> PG
    C -->|"WSS /v1/ws/private<br/>auth + ping/pong"| API
    C -->|"REST GET /v1/orders*<br/>Bearer JWT"| API
    API --> WS
    API --> ORDERS
    ORDERS -->|"verify(token) read scope"| AUTH
    ORDERS -->|"find/list orders"| STORE
    WS -->|"verify(token)"| AUTH
    WS -->|"after auth: register(participant, conn_id)"| HUB
    HUB -->|"broadcast per participant<br/>serialize once via exchange_api"| CONN
    WS --> SESS
    CONN -->|"broadcast::Receiver"| SESS
    HUB --> MSG
```

## Authentication

- Handshake: `/v1/ws/private` upgrade, then client sends
  `{"op":"auth","token":"..."}` within `PRIVATE_DATA_AUTH_TIMEOUT_SECONDS`
  (default 5s).
- Success: server verifies the JWT offline against cached identity JWKS,
  requires `read` scope, writes `auth_ok` first, then registers the connection
  in the hub under the resolved `ParticipantId`.
- Failure: invalid/missing/bad/non-auth frame or insufficient scope closes
  `4401 unauthorized`; deadline expires closes `4408 auth_timeout`; verifier
  key backend unavailable with no cached JWKS closes `1013 auth_unavailable`
  and never registers the connection.
- The token is never read from URLs, query strings or client-controlled
  participant fields, and never logged. JWT expiry is checked only at the
  handshake; an authenticated socket stays live until disconnect/idle/slow
  close (reconnect/auth handles expiry).
- Verification uses `exchange_auth::JwksTokenVerifier` configured with
  `PRIVATE_DATA_JWKS_URL`, `PRIVATE_DATA_JWT_ISSUER`,
  `PRIVATE_DATA_JWT_AUDIENCE`; keys are cached and refreshed on unknown `kid`.

## Participant isolation and routing

- A connection cannot choose a participant. After auth its participant is fixed
  in the connection task; a second `auth` frame is rejected as
  `invalid_request`.
- The hub map is `HashMap<ParticipantId, ParticipantSubscribers>` where each
  participant owns one bounded `tokio::sync::broadcast` channel plus its
  registered connection ids. `route_report` reads
  `PrivateReportEnvelope.participant`, looks up only that participant, and
  broadcasts there.
- Each authenticated connection owns a `broadcast::Receiver` and receives all
  reports for its participant. Multiple connections for the same participant
  share the participant channel; connections for other participants subscribe
  to a different channel and never receive those reports. There is no global
  broadcast across participants.
- Unknown participants or symbols are dropped with a warning; malformed report
  enums/formatting are dropped before any send.
- The hub keeps a monotonic `(command_seq, report_index)` watermark per
  `(participant, symbol)` and drops duplicate or stale reports before fan-out.
  Watermarks live with the participant's active subscriber map and are removed
  when its last connection disconnects.
- The serialized JSON never includes the internal `participant` field.

## Kafka consumption

Two independent consumers read `PRIVATE_DATA_KAFKA_TOPIC` (`private.reports`):

1. **Live WebSocket consumer** (`ingest/kafka.rs`)
   - Manual assignment to all partitions at their current high watermark on
     boot; unique consumer group id per process, `enable.auto.commit=false`, no
     offset commits.
   - Consumer starts before the HTTP listener accepts traffic.
   - Every replica reads the full private topic and filters locally by
     participant. Streams are live-only: there is no replay for
     disconnected/unauthenticated clients, and a service that boots after
     reports were published starts at current end offsets and does not see
     those earlier reports.
   - Within a running process, duplicate/stale reports are filtered by the hub
     watermarks before broadcast.

2. **Durable order-history consumer** (`ingest/history.rs`)
   - Subscribes with a stable consumer group
     (`PRIVATE_DATA_HISTORY_GROUP_ID`, default `private-market-data-history`),
     `enable.auto.commit=false`, `enable.auto.offset.store=false`,
     `auto.offset.reset=earliest`.
   - Multiple replicas share the group and divide partitions; each record is
     applied to PostgreSQL in a transaction and its Kafka offset is committed
     with `CommitMode::Sync` only after the transaction commits.
   - Database errors retry the current record with backoff without committing
     the offset, so Kafka lag grows instead of dropping reports.
   - Malformed/undecodable records and structurally invalid reports are logged
     and skipped (offset committed) so they cannot poison the consumer.
   - Starting a new group with `earliest` backfills retained
     `private.reports`; retention gaps can leave holes until a future rebuild
     from Kafka/archive.
   - It is independent from the live WebSocket consumer; a PostgreSQL outage
     stalls history projection and query freshness but does not block live WS
     delivery.

Upstream engine-pod publication is at-least-once to `private.reports`: it
retries the current report until Kafka acknowledges it and gates checkpoints/WAL
trimming on private acknowledgement. Ordering per participant/symbol follows
Kafka key `participant:symbol` partitioning; there is no global ordering across
symbols.

## PostgreSQL order history

Schema migrations live under `apps/private-market-data/migrations/` and are
applied idempotently on startup (`sqlx::raw_sql`) into schema `private_history`.
The order read model is stored in `private_history.orders`. The separate
`private_history.projection_watermarks` table tracks the highest applied
`(command_seq, report_index)` per `(participant_id, symbol)` in the same
transaction. The migration seeds these positions once from existing orders
before cleanup. Preserve the watermarks across restarts and Kafka offset
resets. A full rebuild requires a fresh projection including fresh watermarks.
Stop older history writers before upgrading so they cannot bypass these checks.

```text
private_history.orders
  participant_id, symbol, order_id (primary key)
  request_id, side, price_ticks, quantity_lots, time_in_force
  status, filled_lots, remaining_lots
  created_ts_micros, updated_ts_micros, closed_ts_micros
  last_command_seq, last_report_index
```

Materialization rules (one transaction per report):

- `Ack`: insert order (`status=open`, `filled=0`, `remaining=quantity`) with
  `ON CONFLICT DO NOTHING`.
- `Fill`: increment the parent order's fill aggregates using the report's
  quantity; status becomes `partially_filled`, or `filled` when remaining
  reaches zero. No fills table is stored.
- `CancelAck`: mark the order `cancelled` and compute remaining from filled.
- `Done`: set terminal status (`filled`/`cancelled`) and authoritative
  filled/remaining quantities.
- `Reject`: no materialized change (no order resource).
- Every update is guarded by strictly increasing `(command_seq, report_index)`,
  so duplicate/replayed reports cannot double-apply or regress state.
- Individual fills and raw private reports are not persisted; `GET /v1/fills`
  is not part of the contract. `fill_id` remains in live WS `fill` messages for
  client correlation/dedupe.

## Private history retention

A worker starts immediately and then sleeps between cycles. Each cycle uses
one database-clock cutoff. The first terminal report sets the closure time.
Existing terminal rows use their final update timestamp. An indexed query
locks eligible filled and cancelled rows with `FOR UPDATE SKIP LOCKED` and
deletes each batch in one statement. Open and partially filled orders never
qualify. Locks, outages or a backlog can delay cleanup. Errors retry next cycle.
Deletion covers all participants and is permanent for the read model.
Back up history before the first deployment if older rows are needed.

| Setting | Default |
| --- | ---: |
| `PRIVATE_DATA_CLOSED_ORDER_RETENTION_HOURS` | 24 |
| `HISTORY_CLEANUP_INTERVAL_SECONDS` | 300 |
| `HISTORY_CLEANUP_BATCH_SIZE` | 1000 |
| `HISTORY_CLEANUP_BATCH_DELAY_MS` | 100 |
| `HISTORY_CLEANUP_MAX_BATCHES` | 20 |

Set `PRIVATE_DATA_CLOSED_ORDER_RETENTION_HOURS=0` to retain closed orders
indefinitely and skip the private cleanup worker. Active orders never expire.

## REST order queries

Served by the same Axum router and `exchange-auth` verifier as the WebSocket,
requiring `read` scope:

- `GET /v1/orders/{order_id}?symbol={symbol}` — one order; `symbol` is required
  because order ids are per-symbol; another participant's order returns
  `404 order_not_found`.
- `GET /v1/orders?symbol=&status=&after=&limit=` — participant-scoped list;
  chronological ascending by `(created_at, symbol, order_id)`; opaque keyset
  cursor; status `open` includes `partially_filled`; default limit 100, max
  1000.
- Prices/quantities are formatted from ticks/lots using `PRIVATE_DATA_SYMBOLS`;
  timestamps are RFC3339 UTC from `ts_micros`; the standard error envelope is
  used (`400 invalid_request`, `401 unauthorized`, `403 forbidden`,
  `404 order_not_found`/`unknown_symbol`, `503 service_unavailable` if
  PostgreSQL is unavailable).
- Queries read committed PostgreSQL state and may trail the live WS by
  projection/consumer lag; owner isolation comes from the JWT `sub` predicate,
  never a request parameter.

## WebSocket behavior and backpressure

- Post-auth client op: `ping` → `pong`; invalid JSON / unknown op returns an
  `error` message without closing.
- The participant broadcast buffer is bounded by `PRIVATE_DATA_SLOW_QUEUE`.
  A receiver that falls behind gets `RecvError::Lagged`; the handler closes
  `1013 slow_consumer`. A socket write blocked longer than 5s also closes
  `1013`.
- Idle connections close after `PRIVATE_DATA_IDLE_TIMEOUT_SECONDS` (default 60s)
  without a client text/ping/pong message.
- On disconnect `hub.unregister(participant, conn_id)` removes the subscriber;
  no report buffering occurs.
- Message mapping:
  - `AckReport` → `ack` with formatted `order`
  - `RejectReport` → `reject` with `symbol`, `order_id: null`, `code`,
    client-safe `message`
  - `CancelAckReport` → `cancel_ack` with formatted `order`
  - `FillReport` → `fill` with decimal price/quantity, side/role/taker_side
  - `DoneReport` → `done` with reason and filled/remaining decimals
  - All messages carry globally unique deterministic `event_id` and RFC3339
    `ts`; fills carry globally unique deterministic `fill_id`. The internal
    envelope also carries monotonic `report_index` used for live dedupe.

## Failure model

| Failure | Behavior |
| --- | --- |
| Invalid/expired token or missing `read` scope | close `4401 unauthorized` |
| No auth within timeout | close `4408 auth_timeout` |
| JWKS unavailable with no cached keys | close `1013 auth_unavailable` |
| Kafka down/lagging at boot | startup fails; if running, consumer lag delays reports and history projection |
| Upstream private publish failure | engine-pod retries the current report and pauses checkpoints/WAL trimming; reports arrive once Kafka recovers |
| Malformed/unknown report | live WS drops it; history logs and skips the record; service continues |
| Duplicate/stale report | live WS drops via `(command_seq, report_index)` watermark; history projection is idempotent via monotonic order guards |
| PostgreSQL unavailable at startup | `private-market-data` fails startup after reporting the DB error |
| PostgreSQL unavailable while running | history consumer retries current record without committing; REST queries return `503 service_unavailable`; live WS routing continues |
| Slow WebSocket client | broadcast receiver lags or write blocks → close `1013 slow_consumer` |
| Client disconnect | connection removed; live-only reports not replayed; reconnect and reconcile via `GET /v1/orders` |
| Private service restart | existing sockets disconnect; history resumes from committed consumer offsets; clients reconnect/auth and reconcile via `GET /v1/orders` |

## Future work

- Token expiry mid-connection/re-auth policy, key rotation, and identity HA.
- Optional fills/trade history persistence if clients later need per-fill REST
  reconciliation.
- Presence/report-router architecture to avoid per-replica full-topic fan-out.
- Optional per-participant symbol filters and rate limits.
