# Private market-data service — architectural internals

Status: implemented in `apps/private-market-data` (live-only JWT-authenticated
`/v1/ws/private` over Kafka `private.reports`, verified offline via
`exchange-auth` + cached identity JWKS). Persisted report queries/REST
reconciliation and presence-based report routing are future work.

## Boundaries and responsibility

`private-market-data` is a private-only read-side service, separate from the
public `market-data` service and order entry:

- consumes only `private.reports`,
- verifies a client's Bearer JWT (`read` scope) and resolves its `sub` to one
  `ParticipantId`,
- routes reports only to authenticated connections for that participant,
- serves the private WebSocket JSON protocol from [../../docs/api.md](../../docs/api.md),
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
        MAIN["main.rs<br/>config + JwksTokenVerifier + axum server"]
        ING["ingest/kafka.rs<br/>all partitions assigned at end offsets"]
        HUB["hub.rs<br/>participant → broadcast sender<br/>+ connection ids"]
        API["api/<br/>router + http health + ws"]
        WS["api/ws.rs<br/>auth handshake + op handling"]
        MSG["exchange_api::messages<br/>PrivateReportEnvelope → JSON"]
        SESS["exchange_api::ws<br/>WsSession / broadcast or mpsc outbound"]
        AUTH["exchange-auth<br/>JwksTokenVerifier / JWKS cache"]

        subgraph PER["per client connection"]
            CONN["authenticated connection<br/>participant + broadcast::Receiver"]
        end
    end

    MAIN --> ING
    MAIN --> API
    MAIN --> AUTH
    ING -->|"decode PrivateReportEnvelope"| HUB
    C -->|"WSS /v1/ws/private<br/>auth + ping/pong"| API
    API --> WS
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

- Manual assignment to all partitions of `PRIVATE_DATA_KAFKA_TOPIC`
  (`private.reports`) at their current high watermark on boot; unique consumer
  group id per process, `enable.auto.commit=false`, no offset commits.
- Consumer starts before the HTTP listener accepts traffic.
- Every replica reads the full private topic and filters locally by
  participant. Streams are live-only: there is no replay for
  disconnected/unauthenticated clients, and a service that boots after reports
  were published starts at current end offsets and does not see those earlier
  reports. Upstream engine-pod publication is at-least-once to
  `private.reports`: it retries the current report until Kafka acknowledges it
  and gates checkpoints/WAL trimming on private acknowledgement.
- Within a running process, duplicate/stale reports are filtered by the hub
  watermarks before broadcast. Across restarts/reconnects the watermarks reset;
  Kafka replay/retry can still repeat reports, so the client dedupe contract is
  by globally unique `event_id` and `fill_id`.
- Ordering per participant/symbol follows Kafka key `participant:symbol`
  partitioning; there is no global ordering across symbols.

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
| Kafka down/lagging at boot | startup fails; if running, consumer lag delays reports |
| Upstream private publish failure | engine-pod retries the current report and pauses checkpoints/WAL trimming; reports arrive once Kafka recovers |
| Malformed/unknown report | logged and dropped; service continues |
| Duplicate/stale report | dropped by per-`(participant, symbol)` `(command_seq, report_index)` watermark |
| Slow WebSocket client | broadcast receiver lags or write blocks → close `1013 slow_consumer` |
| Client disconnect | connection removed; live-only reports not replayed |
| Private service restart | existing sockets disconnect; clients reconnect/auth and reconcile via future REST report resources |

## Future work

- Token expiry mid-connection/re-auth policy, key rotation, and identity HA.
- Persist private reports as queryable resources for REST reconciliation.
- Presence/report-router architecture to avoid per-replica full-topic fan-out.
- Optional per-participant symbol filters and rate limits.
