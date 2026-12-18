# Private market-data service — architectural internals

Status: implemented in `apps/private-market-data` (live-only authenticated
`/v1/ws/private` over Kafka `private.reports`, dev token verifier). Persisted
report queries/REST reconciliation and presence-based report routing are future
work.

## Boundaries and responsibility

`private-market-data` is a private-only read-side service, separate from the
public `market-data` service and order entry:

- consumes only `private.reports`,
- resolves a client's auth token to one `ParticipantId`,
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
        MAIN["main.rs<br/>config + DevTokenVerifier + axum server"]
        ING["ingest/kafka.rs<br/>all partitions assigned at end offsets"]
        HUB["hub.rs<br/>participant → broadcast sender<br/>+ connection ids"]
        API["api/<br/>router + http health + ws"]
        WS["api/ws.rs<br/>auth handshake + op handling"]
        MSG["exchange_api::messages<br/>PrivateReportEnvelope → JSON"]
        SESS["exchange_api::ws<br/>WsSession / broadcast or mpsc outbound"]
        AUTH["auth.rs<br/>TokenVerifier / DevTokenVerifier"]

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
- Success: server writes `auth_ok` first, then registers the connection in the
  hub under the resolved `ParticipantId`.
- Failure: invalid/missing/bad/non-auth frame closes `4401 unauthorized`;
  deadline expires closes `4408 auth_timeout`; verifier backend failure closes a
  service-unavailable code and never registers the connection.
- The token is never read from URLs, query strings or client-controlled
  participant fields, and never logged.
- `TokenVerifier` is the production seam. The first slice ships
  `DevTokenVerifier` from `PRIVATE_DATA_DEV_TOKENS=token=participant,...`;
  production should replace it with an OAuth/OIDC JWT/JWKS or introspection
  verifier resolving the same participant identity used by the order gateway.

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
- The serialized JSON never includes the internal `participant` field.

## Kafka consumption

- Manual assignment to all partitions of `PRIVATE_DATA_KAFKA_TOPIC`
  (`private.reports`) at their current high watermark on boot; unique consumer
  group id per process, `enable.auto.commit=false`, no offset commits.
- Consumer starts before the HTTP listener accepts traffic.
- Every replica reads the full private topic and filters locally by
  participant. Streams are live-only and best-effort: there is no replay for
  disconnected/unauthenticated clients, and upstream engine-pod projection can
  drop reports during Kafka outages.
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
  - All messages carry deterministic `event_id` and RFC3339 `ts`.

## Failure model

| Failure | Behavior |
| --- | --- |
| Invalid/expired token | close `4401 unauthorized` |
| No auth within timeout | close `4408 auth_timeout` |
| Kafka down/lagging at boot | startup fails; if running, consumer lag delays reports |
| Malformed/unknown report | logged and dropped; service continues |
| Slow WebSocket client | broadcast receiver lags or write blocks → close `1013 slow_consumer` |
| Client disconnect | connection removed; live-only reports not replayed |
| Private service restart | existing sockets disconnect; clients reconnect/auth and reconcile via future REST report resources |

## Future work

- OAuth/JWT/introspection `TokenVerifier` and token expiry/re-auth policy.
- Persist private reports as queryable resources for REST reconciliation.
- Presence/report-router architecture to avoid per-replica full-topic fan-out.
- Optional per-participant symbol filters and rate limits.
