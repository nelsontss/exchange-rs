# exchange-rs — client API v1

Status: draft, 2026-12-14. Scope: the public client-facing API. The internal
gateway ↔ pod protocol is in [system-design.md](system-design.md).

## 1. Conventions

- **REST base**: `https://api.exchange.local/v1`
- **Market data WebSocket**: `wss://api.exchange.local/v1/ws/market`
- **Private WebSocket**: `wss://api.exchange.local/v1/ws/private`
- **Encoding**: JSON, UTF-8. Unknown fields are ignored.
- **Prices and quantities** are decimal strings in human units (`"100.50"`,
  `"0.001"`), never floating point numbers. The venue validates them against
  the symbol's tick and lot and converts to integer ticks/lots internally.
- **Identifiers** (`order_id`, `fill_id`, `request_id`, `event_id`,
  `next_cursor`) are strings. Clients use `request_id` for retries and the
  venue-assigned `order_id` for all later operations; there are no
  client-chosen order ids in v1. `event_id` and `fill_id` are globally unique
  deterministic opaque strings (including a symbol encoding) and are the
  dedupe keys for private reports; `order_id` is assigned per symbol, so any
  persistence key must include the symbol (for example `(participant, symbol,
  order_id)`).
- **Offsets** are non-negative JSON integers, per symbol, generated contiguously
  and increasing by one per projected market-data record. Public event
  publication is at-least-once: the engine retries the current event until
  Kafka acknowledges it and only advances checkpoints once public and private
  projection are acknowledged, so Kafka outages pause checkpoints instead of
  dropping events. Kafka `market.events` can still contain repeated records
  from retries or recovery replay; the live service deduplicates by
  `(symbol, offset)` and never forwards a duplicate offset to WebSocket
  subscribers. A live subscription is from subscribe time; refetch the REST
  book snapshot to resynchronize the book if needed.
- **Timestamps** (`ts`) are RFC 3339 in UTC with microseconds, e.g.
  `"2026-12-14T12:00:00.123456Z"`.
- **Order entry is REST.** Fills, cancels and rejects are pushed on the private
  WebSocket. There is no WebSocket order-entry endpoint in v1.
- **Versioning**: the path carries `/v1`. Additive fields are allowed; breaking
  changes require `/v2` and a new WebSocket endpoint.

## 2. Authentication and limits

- REST sends `Authorization: Bearer <jwt-access-token>`. The token resolves to
  a `participant` through its `sub` claim; tokens carry `read` and/or `trade`
  scopes. Missing/invalid/expired tokens return `401 unauthorized`; missing
  required scope returns `403 forbidden`. Both user access tokens and OAuth
  client-credentials tokens work on protected APIs.
- The private WebSocket authenticates with an `auth` frame carrying the JWT
  within 5 seconds of connecting (Section 6) and requires `read` scope. JWT
  expiry is checked at the handshake; an authenticated socket remains live
  until disconnect/idle/slow close.
- The public market-data REST and WebSocket are unauthenticated in v1.
- Rate limits are per participant and per connection. REST returns `429` with
  `Retry-After`. WebSocket returns an error and may close with `4429`.
- Maximum subscriptions per market-data connection: 100 symbols. Maximum
  `depth`: 100. Idle connections are closed after 60 seconds without a ping.

### 2.1 Identity endpoints

Identity issues short-lived JWT access tokens (default 15 minutes) signed with
Ed25519 (`EdDSA`), plus opaque rotating refresh tokens. It is a separate
service/endpoint from the order gateway; it is not required on every order
request because gateways verify JWTs offline using cached JWKS keys.

- `POST /v1/auth/register`

  ```json
  { "username": "alice", "password": "password-123" }
  ```

  Returns `201`:

  ```json
  { "participant_id": "acct_...", "username": "alice" }
  ```

  Usernames are 3–32 chars `[A-Za-z0-9_.-]`, normalized lowercase for
  uniqueness. Passwords are 8–128 bytes and stored only as Argon2id hashes.
  Duplicate username returns `409 username_taken`.

- `POST /v1/auth/login`

  ```json
  { "username": "alice", "password": "password-123" }
  ```

  Returns `200`:

  ```json
  {
    "participant_id": "acct_...",
    "access_token": "<jwt>",
    "token_type": "Bearer",
    "expires_in": 900,
    "refresh_token": "<opaque>"
  }
  ```

  Bad credentials return `401 invalid_credentials`. Refresh tokens are stored
  only as hashes and are rotated on every refresh.

- `POST /v1/auth/refresh`

  ```json
  { "refresh_token": "<opaque>" }
  ```

  Returns the same token response shape with a new access JWT and refresh
  token. The old refresh token is invalidated; replaying an already-rotated
  token returns `401 unauthorized` and revokes the whole refresh-token family.

- `POST /v1/auth/logout`

  ```json
  { "refresh_token": "<opaque>" }
  ```

  Returns `204` and revokes that refresh-token family. Access JWTs remain
  statelessly valid until `exp`.

- `GET /v1/auth/me` (Bearer JWT) returns:

  ```json
  {
    "participant_id": "acct_...",
    "username": "alice",
    "scopes": ["read", "trade"]
  }
  ```

  With an OAuth client token, `scopes` reflect the token's granted scope and
  `client_id` is included. Client tokens cannot use OAuth client management
  endpoints (`403 forbidden`).

- `GET /.well-known/jwks.json` returns the public Ed25519 JWKS (`kty=OKP`,
  `crv=Ed25519`, `alg=EdDSA`, `use=sig`, `kid`, `x`). Access JWTs carry `iss`,
  `sub` (participant ID), `aud` (`exchange`), `scope`, `exp`, `iat`, `jti`.

### 2.2 OAuth clients for bots

Registered users can create OAuth clients for bots; bots use OAuth 2.0
Client Credentials instead of interactive login. Manage clients with a user
Bearer JWT (`POST/GET/DELETE /v1/oauth/clients*`); OAuth client tokens are
rejected from client management with `403 forbidden`.

- `POST /v1/oauth/clients`

  ```json
  { "name": "market-maker-bot", "scopes": ["read", "trade"] }
  ```

  `scopes` is optional and defaults to all owner scopes; explicit scopes must be
  a non-empty subset of the owner's scopes. Returns `201` with the secret shown
  once:

  ```json
  {
    "client_id": "cli_...",
    "client_secret": "<opaque>",
    "name": "market-maker-bot",
    "scopes": ["read", "trade"],
    "created_at": "2026-12-14T12:00:00Z"
  }
  ```

- `GET /v1/oauth/clients` returns `{"clients": [...]}` for active clients owned
  by the caller, without secrets.
- `DELETE /v1/oauth/clients/{client_id}` returns `204`; unknown/not-owned
  clients return `404 client_not_found`.
- `POST /v1/oauth/token` (HTTP Basic `client_id:client_secret`,
  `application/x-www-form-urlencoded`):

  ```text
  grant_type=client_credentials&scope=read+trade
  ```

  `scope` is optional and must be a subset of the client's allowed scopes.
  Returns:

  ```json
  {
    "access_token": "<jwt>",
    "token_type": "Bearer",
    "expires_in": 900,
    "scope": "read trade"
  }
  ```

  No `refresh_token` is returned for client credentials; bots request a new JWT
  with the same client credentials. Client tokens have `sub` = owning user's
  participant ID and `client_id` = OAuth client id; they work with
  `Authorization: Bearer` on the gateway and `auth` frames on `/v1/ws/private`.
  Revoking a client stops future token issuance; issued JWTs stay valid until
  `exp` (15 minutes default).

  Token endpoint errors use OAuth JSON (`{"error": "...",
  "error_description": "..."}`) with `400 invalid_request`,
  `400 unsupported_grant_type`, `400 invalid_scope`, or `401 invalid_client`
  (with `WWW-Authenticate: Basic`).

- `GET /.well-known/jwks.json` returns the public Ed25519 JWKS (`kty=OKP`,
  `crv=Ed25519`, `alg=EdDSA`, `use=sig`, `kid`, `x`). Access JWTs carry `iss`,
  `sub` (participant ID), `aud` (`exchange`), `scope`, `exp`, `iat`, `jti`, and
  optional `client_id` for OAuth client tokens.

## 3. Errors

REST errors always use one envelope:

```json
{
  "error": {
    "code": "would_cross",
    "message": "post-only order would cross the book",
    "request_id": "req-001"
  }
}
```

`request_id` is echoed when the request carried one.

| HTTP | `code` | Meaning |
| --- | --- | --- |
| 400 | `invalid_request` | malformed JSON, missing or invalid field |
| 401 | `unauthorized` | missing/invalid/expired token or invalid refresh token |
| 401 | `invalid_credentials` | wrong username or password |
| 403 | `forbidden` | token lacks the required scope |
| 404 | `order_not_found` | no visible order with that ID, or no live order for cancellation |
| 404 | `client_not_found` | OAuth client does not exist or is not owned by the caller |
| 404 | `unknown_symbol` | symbol does not exist (path endpoints) |
| 409 | `username_taken` | registration username already exists |
| 409 | `request_id_conflict` | same `request_id` reused with a different payload |
| 422 | `unknown_symbol` | submit for a symbol that does not exist |
| 422 | `symbol_halted` | symbol is not accepting orders |
| 422 | `invalid_price` | price is malformed, off-tick or out of range |
| 422 | `invalid_quantity` | quantity is malformed, off-lot or out of range |
| 422 | `quantity_not_positive` | quantity is zero |
| 422 | `would_cross` | post-only order would trade immediately |
| 422 | `insufficient_liquidity` | fill-or-kill order cannot fill completely |
| 422 | `quantity_overflow` | level total would overflow the quantity type |
| 422 | `id_exhausted` | no order ids remain |
| 429 | `rate_limited` | slow down; see `Retry-After` |
| 500 | `internal_error` | unexpected gateway failure |
| 503 | `overloaded` | this symbol's mailbox is full; retry |
| 503 | `service_unavailable` | engine pod, identity service, private history store, or JWT key verification unavailable; retry |
| 503 | `stale_epoch` | symbol moved to another pod; retry |
| 504 | `timeout` | outcome unknown; retry with the same `request_id` |

A rejected command changes nothing and creates no order.

## 4. REST

### 4.1 Symbol metadata

Planned, currently unavailable. `GET /v1/symbols` and `GET /v1/symbols/{symbol}` (scope `read`).

```json
{
  "symbol": "BTC-USD",
  "base": "BTC",
  "quote": "USD",
  "status": "trading",
  "tick_size": "0.01",
  "lot_size": "0.0001",
  "min_quantity": "0.0001",
  "max_quantity": "1000",
  "price_min": "0.01",
  "price_max": "1000000.00"
}
```

`status` is `trading` or `halted`. `GET /v1/symbols` returns
`{"symbols": [ ... ]}`.

### 4.2 Submit an order

`POST /v1/orders` (scope `trade`).

```json
{
  "request_id": "req-001",
  "symbol": "BTC-USD",
  "side": "buy",
  "price": "100.50",
  "quantity": "1.5",
  "time_in_force": "gtc"
}
```

| Field | Required | Notes |
| --- | --- | --- |
| `request_id` | yes | 1–64 chars `[A-Za-z0-9_.:-]`; idempotency key |
| `symbol` | yes | must exist and be `trading` |
| `side` | yes | `buy` or `sell` |
| `price` | yes | decimal string; on tick and in band |
| `quantity` | yes | decimal string; on lot and within limits |
| `time_in_force` | no | `gtc` (default), `post_only`, `ioc`, `fok` |

Response `201 Created`:

```json
{
  "request_id": "req-001",
  "order": {
    "order_id": "12",
    "symbol": "BTC-USD",
    "side": "buy",
    "price": "100.50",
    "quantity": "1.5",
    "time_in_force": "gtc"
  }
}
```

The `201` confirms that the order was accepted. It returns the submitted terms
and the assigned `order_id`, not execution state. Status, fills, cancellations
and done are delivered on the private WebSocket (Section 6) and can be queried
later; a marketable or IOC order that trades immediately still gets the same
accepted response.

The `201` is returned only after the command is in the WAL, fsynced, and
applied. A `504` or a dropped connection means the outcome is unknown. Reconcile
orders and reports before resubmitting. Gateway idempotency is pending.

### 4.3 Cancel an order

`POST /v1/orders/{order_id}/cancel` (scope `trade`).

```json
{ "request_id": "req-002", "symbol": "BTC-USD" }
```

`symbol` is required because order ids are assigned per symbol.

Response `200 OK`:

```json
{
  "request_id": "req-002",
  "order": {
    "order_id": "12",
    "symbol": "BTC-USD",
    "side": "buy",
    "price": "100.50",
    "quantity": "1.5",
    "time_in_force": "gtc"
  }
}
```

The `200` confirms that the live order was cancelled and carries the order's
submitted terms, not execution state. The cancelled quantity and cancel `done`
report are delivered on the private WebSocket.

Cancel requires a live order owned by the caller. Filled, cancelled, unknown
and other participants’ orders all return `404 order_not_found`. The private
reject report uses the same code. This includes repeat cancellations until
gateway idempotency is implemented. A partially filled resting order can still
be cancelled. Completed orders remain queryable under the history retention policy.

### 4.4 Query orders

Order query endpoints are served by `private-market-data` and require the
`read` scope. Only the authenticated participant's own orders are visible;
another participant's order id returns `404 order_not_found`.

Open and partially filled orders remain available. Filled and cancelled orders
are eligible for cleanup 24 hours after closure by default, including user and
simulator orders. They can remain visible until the next cleanup batch.
Removed orders disappear from lists and return `404 order_not_found` by ID.

`GET /v1/orders/{order_id}?symbol={symbol}` returns one order object. `symbol`
is required because order ids are assigned per symbol.

`GET /v1/orders?symbol=&status=&after=&limit=` returns:

```json
{ "orders": [ ... ], "next_cursor": "opaque-or-null" }
```

Order object:

```json
{
  "order_id": "12",
  "request_id": "req-001",
  "symbol": "BTC-USD",
  "side": "buy",
  "price": "100.50",
  "quantity": "1.5",
  "time_in_force": "gtc",
  "status": "partially_filled",
  "filled_quantity": "0.5",
  "remaining_quantity": "1.0",
  "created_at": "2026-12-14T12:00:00.123456Z",
  "updated_at": "2026-12-14T12:00:03.000000Z"
}
```

- `status`: `open` (matches `open` and `partially_filled`), `filled`,
  `cancelled`, or omitted for all.
- `symbol`: optional filter on the list endpoint; must be a known symbol.
- `after`: the previous `next_cursor`; strictly later rows are returned.
- `limit`: default 100, maximum 1000.
- Ordering is chronological ascending by `(created_at, symbol, order_id)`;
  `next_cursor` is `null` when no more rows remain.
- Missing/invalid query fields return `400 invalid_request`; an unknown
  `symbol` returns `404 unknown_symbol`.
- Order state is a projection of private reports and may lag the live private
  WebSocket by consumer lag. Rejected submits create no order.

### 4.5 Book snapshot

`GET /v1/book/{symbol}?depth=20` is public. Depth defaults to 20 and accepts 1–100.

```json
{
  "symbol": "BTC-USD",
  "offset": 1042,
  "bids": [["100.50", "5.0"], ["100.49", "2.0"]],
  "asks": [["100.51", "3.0"]],
  "ts": "2026-12-14T12:00:00.123456Z"
}
```

`offset` is the per-symbol market-data offset the snapshot reflects. The public
WebSocket is a live-only stream from subscribe time, so fetch the snapshot and
remember its offset; events are also offset-tagged so clients can correlate
state.
`depth` defaults to 20 and is capped at 100; each side is truncated to it.

### 4.6 Health

`GET /v1/health` returns `{"status": "ok", "ts": "..."}` without
authentication.

### 4.7 Price history

Public trade-based OHLCV history is served by `market-data` and built from the
at-least-once `market.events` stream:

`GET /v1/candles/{symbol}?interval=1m&from=&to=&limit=`

- Public, no authentication.
- `interval`: default `1m`; supported `1m`, `5m`, `15m`, `1h`, `4h`, `1d`.
- `from`: optional inclusive RFC3339 lower bound; if omitted, defaults to
  `limit` buckets before `to`.
- `to`: optional exclusive RFC3339 upper bound; defaults to now.
- `limit`: default 200, maximum 1000; if the range contains more buckets, the
  latest `limit` buckets are returned.
- Returns chronologically ascending candles:

```json
{
  "symbol": "BTC-USD",
  "interval": "1m",
  "candles": [
    {
      "ts": "2026-12-21T12:00:00.000000Z",
      "open": "100.50",
      "high": "100.60",
      "low": "100.40",
      "close": "100.55",
      "volume": "1.5000"
    }
  ]
}
```

- `open`/`close` are first/last trade prices ordered by `(ts, offset)`;
  `high`/`low` are bucket extremes; `volume` is summed quantity in decimal
  units. Empty buckets are omitted.
- Query errors: `400 invalid_request` (bad interval/timestamp/limit or
  `from >= to`), `404 unknown_symbol`, `503 service_unavailable` if the
  history store is unavailable.
- PostgreSQL retains trades for 24 hours and one-minute candles for 365 days
  by default. Larger intervals are calculated from UTC minutes. Candles can
  lag live trades by consumer lag. The current minute can change.
- For bounds that cut through a minute's trades, only retained raw trades
  within the requested range contribute to that boundary minute. For older
  history, use minute-aligned bounds to avoid losing a partial minute.

## 5. Public market-data WebSocket

`wss://api.exchange.local/v1/ws/market`. No authentication in v1. This is a
live-only event stream; snapshots come from `GET /v1/book/{symbol}`.

### 5.1 Client operations

Subscribe to channels for a symbol:

```json
{
  "op": "subscribe",
  "id": "sub-1",
  "symbol": "BTC-USD",
  "channels": ["book", "trades"]
}
```

- `channels`: subset of `book`, `trades`.
- Subscriptions receive public events consumed from that point onward. There is
  no snapshot push, no `after` replay and no gap/resync message on the stream.
  Fetch `GET /v1/book/{symbol}` separately for book state; events between the
  REST snapshot and WS subscription are not replayed.
- `book` receives `delta` messages; `trades` receives `trade` messages. A
  connection subscribed to both receives every public event in offset order.
- Maximum 100 subscriptions per connection; idle connections close after 60
  seconds without a message/ping.

Unsubscribe:

```json
{ "op": "unsubscribe", "id": "sub-2", "symbol": "BTC-USD", "channels": ["trades"] }
```

Omitting `channels` removes the whole subscription.

Ping:

```json
{ "op": "ping", "id": "p-1" }
```

### 5.2 Server messages

Book delta (from `LevelChanged` records):

```json
{
  "type": "delta",
  "symbol": "BTC-USD",
  "channel": "book",
  "offset": 1043,
  "changes": [
    { "side": "buy", "price": "100.50", "quantity": "4.0" }
  ],
  "ts": "2026-12-14T12:00:00.123456Z"
}
```

Top-of-book delta (from `BboChanged` records):

```json
{
  "type": "delta",
  "symbol": "BTC-USD",
  "channel": "book",
  "offset": 1044,
  "changes": [],
  "bbo": { "bid": ["100.50", "4.0"], "ask": null },
  "ts": "2026-12-14T12:00:00.123456Z"
}
```

`quantity: "0"` removes the level. `bbo` is present on BBO-change deltas; plain
level-change deltas contain only `changes`.

Trade:

```json
{
  "type": "trade",
  "symbol": "BTC-USD",
  "channel": "trades",
  "offset": 1043,
  "price": "100.51",
  "quantity": "0.25",
  "taker_side": "buy",
  "ts": "2026-12-14T12:00:00.123456Z"
}
```

Pong and error:

```json
{ "type": "pong", "id": "p-1" }
{ "type": "error", "id": "sub-1", "code": "unknown_symbol", "message": "..." }
```

Guarantees:

- Public event offsets are strictly increasing per connection; channel-filtered
  subscriptions receive only that channel's event offsets.
- Public market-data messages never expose participant, request, order or fill
  ids.
- Live public events are deduplicated by `(symbol, offset)`: repeated Kafka
  records or replayed offsets never produce duplicate WebSocket messages or
  book updates within a process lifetime. Publication is at-least-once (Kafka
  outages pause checkpoints instead of dropping events), so duplicates are
  possible on retry/recovery but publication no longer drops under normal
  Kafka outages. Reconnect/refetch `GET /v1/book/{symbol}` to resynchronize the
  book after a restart or live-stream gap.
- A slow consumer is disconnected with `1013` (`slow_consumer`); reconnect and
  refetch `GET /v1/book/{symbol}` if needed.

## 6. Private WebSocket

`wss://api.exchange.local/v1/ws/private`. After connecting, the client must
send within 5 seconds:

```json
{ "op": "auth", "token": "..." }
```

The server replies:

```json
{ "type": "auth_ok", "participant": "acct-7", "ts": "2026-12-14T12:00:00.000000Z" }
```

or closes with `4401` (`unauthorized`, which also covers missing `read` scope),
`4408` (auth timeout), or `1013` (`auth_unavailable` if JWKS keys cannot be
loaded).

### 6.1 Server messages

All messages carry a globally unique deterministic `event_id` and a `ts`;
fills additionally carry a globally unique deterministic `fill_id`. Reports
for one symbol are delivered in order; there is no ordering across symbols.
`private-market-data` drops duplicate or stale live reports per
`(participant, symbol)` using the envelope's monotonic
`(command_seq, report_index)` watermark. Clients must still treat
`event_id` and `fill_id` as globally unique idempotency keys: the live
watermarks reset on service restart/reconnect and Kafka replay can repeat
reports, so dedupe by these IDs across reconnects and restarts.

Accepted submit:

```json
{
  "type": "ack",
  "event_id": "evt-...",
  "request_id": "req-001",
  "order": {
    "order_id": "12",
    "symbol": "BTC-USD",
    "side": "buy",
    "price": "100.50",
    "quantity": "1.5000",
    "time_in_force": "gtc"
  },
  "ts": "2026-12-14T12:00:00.123456Z"
}
```

Rejected submit or cancel:

```json
{
  "type": "reject",
  "event_id": "evt-...",
  "request_id": "req-003",
  "symbol": "BTC-USD",
  "order_id": null,
  "code": "would_cross",
  "message": "post-only order would cross the book",
  "ts": "2026-12-14T12:00:00.123456Z"
}
```

Accepted cancel:

```json
{
  "type": "cancel_ack",
  "event_id": "evt-...",
  "request_id": "req-002",
  "order": {
    "order_id": "12",
    "symbol": "BTC-USD",
    "side": "buy",
    "price": "100.50",
    "quantity": "1.5000",
    "time_in_force": "gtc"
  },
  "ts": "2026-12-14T12:00:02.000000Z"
}
```

Fill:

```json
{
  "type": "fill",
  "event_id": "evt-4254432d555344-12-0",
  "fill_id": "fill-4254432d555344-12-0",
  "request_id": "req-001",
  "order_id": "12",
  "symbol": "BTC-USD",
  "price": "100.50",
  "quantity": "0.5",
  "side": "buy",
  "role": "taker",
  "taker_side": "buy",
  "ts": "2026-12-14T12:00:00.123456Z"
}
```

Order finished:

```json
{
  "type": "done",
  "event_id": "evt-...",
  "order_id": "12",
  "symbol": "BTC-USD",
  "reason": "filled",
  "filled_quantity": "1.5",
  "remaining_quantity": "0",
  "ts": "2026-12-14T12:00:00.123456Z"
}
```

`reason` is `filled` or `cancelled`. Ping/pong uses the same
`{"op":"ping","id":...}` / `{"type":"pong","id":...}` pair as the market socket.

### 6.2 Delivery and reconciliation

- Authentication must complete within 5 seconds; invalid/expired tokens or a
  token without `read` scope close `4401 unauthorized`, auth timeout closes
  `4408 auth_timeout`, and key-backend unavailability with no cached JWKS
  closes `1013 auth_unavailable`.
- JWT expiry is validated at the handshake only; an authenticated socket stays
  live until disconnect/idle/slow close. Reconnect and authenticate again after
  expiry.
- After authentication the connection is bound to one participant (`sub`) and
  receives only that participant's reports. There is no subscribe/unsubscribe
  op; a second `auth` frame is rejected as `invalid_request`.
- The private stream is **live-only**: reports are not retained for a
  disconnected client.
- On disconnect, reconnect, authenticate, and reconcile with `GET /v1/orders`
  from the last cursor you processed; then consume the live stream. Overlapping
  and replayed reports are expected because publication is at-least-once under
  retries/recovery; dedupe by the globally unique `event_id` and `fill_id`. The
  engine retries each private report until Kafka acknowledges it and only
  advances checkpoints once private reports through a command are
  acknowledged, so Kafka outages pause checkpoints instead of dropping reports.
  `private-market-data` projects private reports into PostgreSQL order state
  (filled/remaining quantities and terminal status) for REST reconciliation;
  individual historical fills are not persisted as a REST resource (`fill_id`
  is available on live `fill` reports).
- Slow consumers (`1013 slow_consumer`) and idle connections (60s without
  client traffic) are closed; reconnect and resynchronize.
- The stream carries `ack`, `reject` and `cancel_ack` for commands submitted
  over REST. A REST caller that already has the HTTP response may ignore `ack`
  and `cancel_ack`; they exist so a WebSocket-first client can observe the same
  events, and so a retry/reconnect has a consistent view.
- Fills may arrive before the REST response returns. Correlate by
  `request_id` (including for a fill that arrives before the `201`) and
  `order_id` thereafter, never by arrival order.

## 7. Order lifecycle and idempotency

```mermaid
stateDiagram-v2
    [*] --> Open: accepted, rests
    [*] --> PartiallyFilled: marketable, partially fills and rests
    [*] --> Filled: fully fills on submit
    [*] --> Cancelled: IOC remainder cancelled
    Open --> PartiallyFilled: partial fill
    PartiallyFilled --> PartiallyFilled: partial fill
    PartiallyFilled --> Filled: remainder fills
    Open --> Filled: fills in full
    Open --> Cancelled: cancel
    PartiallyFilled --> Cancelled: cancel
    Filled --> [*]
    Cancelled --> [*]
```

- A rejected submit creates no order and leaves no state.
- `remaining_quantity` is the unexecuted quantity; for a `cancelled` order it is
  the quantity that was cancelled.
- The gateway does not yet enforce idempotency. Avoid automatic write
  retries until it does. In the target contract, `request_id` is the idempotency
  key for both submit and cancel, scoped to the participant:
  - same `request_id` and same payload → the original response, including after
    the order is terminal;
  - same `request_id` and a different payload → `409 request_id_conflict`;
  - a new `request_id` is a new order. Clients that retry after an unknown
    outcome must reuse the original `request_id`.
- Gateway-level rejections (`invalid_request`, `rate_limited`, `overloaded`)
  are not sequenced and are not stored; retry them with the same `request_id`
  once the condition clears.
- There are no market orders in v1. An aggressive limit order with `ioc` is the
  market-equivalent.

## 8. Versioning and out of scope

- `/v1` covers the endpoints above. Additive response fields and new message
  types are non-breaking; clients must ignore unknown fields and message types.
- Breaking changes ship as `/v2` endpoints and new WebSocket paths; `/v1` stays
  available for a deprecation window.
- Out of scope for v1: WebSocket order entry, batch submit/cancel, cancel-all,
  modify/replace, market orders, expiry and stop orders, FIX, admin endpoints,
  private market-data feeds.
