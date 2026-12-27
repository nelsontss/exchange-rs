# AGENTS.md

Guide for coding agents working in this repository.

## Project summary

`exchange-rs` is a mock exchange in Rust built around the
[`matching-engine-rs`](https://crates.io/crates/matching-engine-rs) crate. Only
market data and participants are synthetic; sequencing, durability, recovery,
market-data integrity and client semantics are meant to behave like a real
venue.

The system is a set of independent deployable processes (apps) sharing domain
vocabulary and a wire contract (crates):

- **Identity provider** — user registry, password login, OAuth clients for bots
  (client-credentials), JWT/JWKS issuance, refresh tokens and logout backed by
  PostgreSQL.
- **Order gateway** — client REST, JWT auth/scope checks, validation, routing.
- **Engine pods** — symbols sharded across pods; one actor, engine, WAL and
  checkpoint per symbol. One writer per symbol.
- **Public market-data service / book builders** — consume `market.events`,
  serve public WebSocket snapshots and deltas.
- **Private market-data service** — consume `private.reports`, authenticate
  participants and stream live private execution reports.
- **Control plane** — symbol registry, symbol-to-pod assignment, epochs/leases.
- **Consumers** — archive, charts/analytics, replay/audit.

Core invariants (log before ack, one writer per symbol, every state change is a
replayed command, Kafka is a projection not the ack path, fail-stop over guess)
are defined in the system design.

## Sources of truth

Read these before designing or changing behaviour:

- [`docs/system-design.md`](docs/system-design.md) — architecture, invariants,
  protocols, order path, durability, failure model, extension seams.
- [`docs/api.md`](docs/api.md) — client-facing REST and WebSocket contract v1,
  error codes, ordering and idempotency rules.
- [`docs/components/`](docs/components/) — extracted component internals:
  engine pod, order gateway, control plane, market data and communication.
- [`docs/local-dev.md`](docs/local-dev.md) — local Kafka/S3/PostgreSQL dev
  stack, identity/gateway flow, gRPC reflection and dev client.
- [`docs/deployment.md`](docs/deployment.md) — AWS and self-hosted
  deployment (`compose.prod.yaml`, local or R2 checkpoints, Caddy/Cloudflare Tunnel,
  backups). See [AWS deployment](deploy/aws/README.md) for the ARM64 demo.
- [`README.md`](README.md) — short overview and repository layout.

If code and docs disagree, flag it and resolve the discrepancy rather than
silently following one.

## Repository layout

```
Cargo.toml            virtual workspace (edition 2024, resolver 3, shared lints/deps)
crates/               reusable library crates
  exchange-domain/    pure domain types, no I/O, no async runtime, no wire types
  exchange-proto/     protobuf / gRPC wire contract shared across apps
  exchange-api/       client JSON message builders + shared WebSocket session helpers
  exchange-auth/      JWT claims/scopes + JWKS offline verifier
apps/                 deployable binaries (one process per app)
  engine-pod/         symbol actors with WAL around the matching engine + gRPC services
  order-gateway/      REST submit/cancel/health edge over engine-pod gRPC
  identity/           PostgreSQL users, Argon2id login, JWT/JWKS, refresh/logout
  market-data/        public-only market.events consumers + REST snapshot/candles + live WS
  private-market-data/ private.reports consumers + private WS + PostgreSQL order history/REST
  exchange-ui/       React + TypeScript trading terminal (npm, outside Cargo)
  market-simulator/   demo OAuth/gateway bots: Binance/Coinbase venue quotes,
                      spread ladders, IOC flow, synthetic fallback
tests/
  e2e/                ignored full-stack E2E crate (identity + gateway + pod + market-data + private-market-data + Kafka + S3 + Postgres)
docs/                 system design and client API
```

The standalone `apps/exchange-ui` browser app uses npm and Vite. The terminal reads public market data, authenticates with identity, sends orders through the gateway and reads private orders and live reports from private-market-data. The markets directory uses configured symbols. Order history uses oldest-first opaque cursors. Keep one-time OAuth secrets out of caches, keep tokens in memory, scope order state to the session and symbol, and never retry writes automatically. Compose builds the UI from its own Dockerfile. Keep the Nginx proxy routes aligned with Vite and rebuild after changing `MARKET_DATA_SYMBOLS`. See [local setup](docs/local-dev.md#public-trading-terminal).

Current state: `exchange-domain`, `exchange-proto`, `exchange-api`,
`exchange-auth`, `engine-pod`, `order-gateway`, `identity`, `market-data` and
`private-market-data` exist.
`engine-pod` has a transport-free `Pod` that routes each symbol to its own
actor thread and bounded mailbox; each actor exclusively owns a `MatchingSymbolEngine`
(the `SymbolEngine` impl: matching engine + order registry) and a segmented per-symbol WAL. Each command is
sequenced, appended to the per-symbol WAL and fsynced before apply, then acked
(group commit is a future optimization if fsync throughput becomes a
bottleneck). On checkpoint
intervals the actor rotates the WAL segment, hands an immutable state snapshot
to an in-process async Snapshotter, and keeps serving; the Snapshotter uploads
a versioned/CRC checkpoint to object storage (`object_store`: S3-compatible or
local dev URL) plus the acknowledged Kafka position for the checkpointed
sequence. When Kafka is configured (`ENGINE_POD_KAFKA_BROKERS`,
`ENGINE_POD_KAFKA_TOPIC` default `engine.wal.commands`), a per-symbol async
Projector ships committed WAL frames keyed by symbol through a shared
`rdkafka` producer; the actor notifies via `committed_seq` + `Notify` and never
waits on Kafka. Checkpoints are gated on `shipped_seq >= last_seq`; only then
does the actor delete covered WAL segments after durable upload. On node-loss
startup (missing local symbol WAL dir) recovery loads the checkpoint and
replays Kafka records after its stored `{topic, partition, offset}` (or from
sequence 1 when there is no checkpoint), materializing the tail into fresh
local WAL. Kafka outages pause checkpoints/trimming and grow WAL and the
per-symbol public/private spools; matching continues. The authoritative symbol
actor applies committed commands with `matching-engine-rs` 0.2 synchronous
event collection (`submit_collecting`/`cancel_collecting`) and projects
public-safe events (Trade/LevelChanged/BboChanged, contiguous generated public
offset) and per-participant private reports (Ack/Reject/CancelAck/Fill/Done,
globally unique deterministic `event_id`/`fill_id`, explicit monotonic
`report_index`) in-process during live apply and recovery replay. Public events
and private reports are appended as one framed frame per command (empty frames
included) to ephemeral per-symbol disk spools under
`<data_dir>/<symbol>/public-spool/` and `<data_dir>/<symbol>/private-spool/`;
the Public/Private Projectors read bounded batches of frames, retry the current
batch forever until Kafka acks every record, and advance
`public_shipped_seq`/`private_shipped_seq` only after all batches/frames up to
the command are acked (spools compact when fully consumed). Checkpoints and WAL trimming wait for WAL, public and private
acknowledgement (`shipped_seq >= last_seq`, `public_shipped_seq >= last_seq`
and `private_shipped_seq >= last_seq`); startup recreates both spools and
replays the WAL/Kafka tail per command from the checkpoint. Public consumers
dedupe by `(symbol, offset)`; the private WS hub drops duplicate/stale reports
using per-`(participant, symbol)` monotonic `(command_seq, report_index)`
watermarks, and clients still dedupe by global `event_id`/`fill_id` across
restarts. Recovery replay can duplicate public events and private reports
(at-least-once to Kafka). Public snapshots are computed on demand by the actor at a command boundary
(authoritative `SymbolEngine` book + `latest_command_seq` + actor
`public_offset`) and bundled into one `PublicBookSnapshot` response; snapshot
requests go through a request/reply channel to the actor, which exclusively
owns the engine and `EventProjection` with no mutex on the matching path.
Operational/projection errors are never written to the WAL; WAL records contain
business commands only. The gRPC
`SymbolService` adapter exposes unary `SubmitOrder`/`CancelOrder`, uses
non-blocking mailbox `try_send`, and returns `Overloaded` when a symbol's
mailbox is full. `order-gateway` is a basic REST scaffold (`POST /v1/orders`,
`POST /v1/orders/{order_id}/cancel` with `symbol` in the body, `GET
/v1/health`) targeting one pod URL. Trading endpoints require `Authorization:
Bearer <jwt>` and `trade` scope verified offline via `exchange-auth`; participant
comes from the JWT `sub`. Symbol tick/lot config remains temporary and pod
error mapping/decimal conversion are implemented. `identity` registers users
(username + Argon2id password hash in PostgreSQL), logs in, issues 15-minute
Ed25519 JWT access tokens with `iss`/`sub`/`aud`/`scope`/`exp`/`iat`/`jti` and
serves JWKS. Refresh tokens are opaque, stored hashed, rotated in a token
family, reuse-revoked, and revoked on logout; `/v1/auth/me` verifies Bearer
tokens. Registered users manage OAuth clients (`POST/GET/DELETE
/v1/oauth/clients*` with user JWT) for bots; bots exchange client credentials at
`POST /v1/oauth/token` (Basic auth + client_credentials, scoped subset, no
refresh token) for JWTs with owner `sub` and `client_id`, accepted by the same
protected-API verifiers. Client tokens cannot manage clients. Revoking a client
blocks future token issuance while issued JWTs expire normally.
`IDENTITY_SEED_CLIENTS` is dev/E2E-only and seeds clients without login.
Signing keys persist in `IDENTITY_DATA_DIR` for dev or come from
`IDENTITY_SIGNING_KEY`; non-dev must inject secrets.
`market-data` is a public-only read service consuming at-least-once
`market.events`: it lazily seeds `orderbook-l2` books via engine-pod
`MarketDataService.GetBookSnapshot` (authoritative `SymbolEngine` book + WAL
`latest_command_seq` + actor `last_offset`) on `GET /v1/book/{symbol}`, serves
cached snapshots from memory, and streams live-only public `delta`/`trade`
WebSocket events on `/v1/ws/market` (dedupes repeated Kafka records by
`(symbol, offset)`; unloaded symbols work; live-only subscriptions may need
snapshot resync after restart/gaps; no snapshot push/`after` replay; slow
consumers close `1013`). A separate durable consumer group
(`MARKET_DATA_HISTORY_GROUP_ID`, `MARKET_DATA_DATABASE_URL`) projects `Trade`
events atomically into PostgreSQL `market_history.trades` (24h) and
`market_history.candles_1m` (365 days) with durable per-symbol
`trade_watermarks`. Larger intervals derive from minutes. The service applies schema
migrations in `apps/market-data/migrations/` and serves public OHLCV queries at
`GET /v1/candles/{symbol}?interval=&from=&to=&limit=` (interval 1m/5m/15m/1h/4h/1d,
UTC buckets, empty buckets omitted, no fills/raw event table).
`market-simulator` is an optional paper/demo client app that uses only OAuth
client credentials and gateway REST/cancel plus private WS for fill tracking:
venue bots quote Binance/Coinbase public best bid/ask as normal GTC orders
(stale feeds cancel quotes), spread bots post post-only ladders around
composite/synthetic reference, and flow bots send crossing IOC orders. Default
feed mode is hybrid (external when fresh, synthetic fallback); integer exact
tick rounding; active orders keyed by `(symbol, order_id)` with periodic
max-age refresh and graceful-shutdown cancel. No engine/WAL/Kafka direct
access; no balances/risk.
`private-market-data` consumes `private.reports` (upstream at-least-once from
engine-pod's spool/projector) with two consumers and serves authenticated
`/v1/ws/private` plus REST order history: the live consumer reads at current end
offsets and routes reports via per-participant bounded broadcast channels with
per-symbol `(command_seq, report_index)` dedupe watermarks (JWT `read` at
handshake, resolving participant from `sub`, slow-consumer close `1013`,
live-only); a separate durable history consumer uses a stable consumer group
(`PRIVATE_DATA_HISTORY_GROUP_ID`, earliest reset), applies each report to
PostgreSQL in a transaction, commits offsets after DB commit, and projects
`private_history.orders` (Ack/Fill/CancelAck/Done aggregate order state guarded
by monotonic `(command_seq, report_index)`; Reject ignored; no fills/raw tables).
Filled and cancelled orders expire after 24 hours by default. Keep
`private_history.projection_watermarks` per participant and symbol across cleanup.
Each PostgreSQL retention period accepts zero for unlimited history.
Skip the cleanup worker when all policies for its service are disabled.
Run `./scripts/test-history-retention.sh` for the disposable PostgreSQL test.
REST `GET /v1/orders/{order_id}?symbol=...` and
`GET /v1/orders?symbol=&status=&after=&limit=` are served by
`private-market-data` with JWT `read` scope, participant isolation, opaque
cursors and symbol formatting; schema migrations live in
`apps/private-market-data/migrations/`. `GET /v1/fills` is not part of the
contract. `order-gateway` remains command-only with no database dependency.
Public `market-data` stays unauthenticated. Password reset/email, key
rotation, MFA/OIDC, idempotency table, pod selection, presence-based report
routing, optional fills-history persistence and epoch fencing are still future
work. Public/private JSON message formatting and
shared WebSocket transport (`WsSession`, cancellation/queue/broadcast outbound,
write/idle timeouts) live in `exchange-api`; JWT claims/scopes/JWKS
verification live in `exchange-auth`; decimal/symbol specs live in
`exchange-domain::money`. New apps and crates should be added only when their
first slice is actually being built.

## Conventions

- `app` = deployable binary with `src/main.rs`; `crate` = reusable library.
  Apps can expose a `src/lib.rs` for testing and internals.
- Apps never depend on other apps; cross-app contracts go through shared crates
  (such as `exchange-proto`).
- Only the engine-pod side may depend on `matching-engine-rs` and WAL code.
  Keep `exchange-domain` free of infrastructure dependencies.
- Avoid generic dumping-ground crates such as `common` or `utils`; name crates
  by domain concept.
- Services are workspace packages; use `[workspace.dependencies]` and
  `[workspace.package]` inheritance.
- No `unsafe` (workspace lint forbids it).
- Prices and quantities crossing the client API are decimal strings, converted
  to integer ticks/lots internally. Never use floating point for money.
- Never log passwords, refresh tokens, signing keys or Authorization headers;
  store passwords only as Argon2id PHC hashes and refresh tokens only as hashes.
- JWT verification in gateways/services uses `exchange-auth` with cached JWKS;
  identity is not on the order ack path. OAuth client secrets are shown once and
  stored only hashed; client tokens use the same verifier and carry `client_id`.

## Commands

```sh
./scripts/dev.sh ui         # Vite on 5173 after npm ci --prefix apps/exchange-ui
docker compose --profile app up -d --build  # full stack with Nginx UI on 3000
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all
cargo run -p engine-pod
./scripts/dev.sh up          # local Kafka + S3 + PostgreSQL + Kafka UI + pod (Docker required)
./scripts/dev.sh identity    # local identity provider (PostgreSQL + JWT/JWKS)
./scripts/dev.sh gateway     # local order-gateway REST scaffold
./scripts/dev.sh market-data # local public market-data REST/WS service
./scripts/dev.sh private-data # local private reports WS service
./scripts/dev.sh simulator   # local demo venue/spread/flow bots (OAuth + gateway)
./scripts/e2e.sh             # full-stack ignored E2E (Docker Kafka/S3/PostgreSQL + real binaries)
```

Local dev details are in [`docs/local-dev.md`](docs/local-dev.md). gRPC
reflection is enabled for direct interaction with `grpcurl`/`grpcui`/Postman.
The E2E workflow runs manually, on releases, and on version tags, not on every
PR.

GitHub Actions jobs are restricted to `nelsontss` (ID 36697946) on repository
1496737177. Check the original actor and rerun initiator on every job, including
upstream actors for deployment. Keep approval required for all external forks.

CI runs fmt check, clippy with `-D warnings`, and the workspace tests.
In `apps/exchange-ui`, CI runs `npm ci`, `npm run format:check`, `npm test`,
`npm run build` and `npm run test:smoke` with Playwright Chromium. Keep smoke
tests independent of backend services. Only run `@isolated` browser tests
against a disposable exchange without simulator traffic.

## Keeping docs and this file current

- When a conversation with the user resolves a design question, naming
  decision, convention, or scope change, update the relevant doc:
  architecture/protocol/design → `docs/system-design.md`; client-facing
  contract → `docs/api.md`; layout/commands/working rules → this file and
  `README.md` as needed.
- Keep `AGENTS.md` current with improvements gathered from conversations with
  the user: new conventions, preferences, commands, pitfall warnings, and
  changes to project state. Update the "Current state" and layout sections as
  the repo grows; remove guidance that becomes obsolete.
- Keep changes to docs small and surgical; do not rewrite unrelated sections.
- Record decisions in the docs, not just in chat, so the next agent or
  contributor can find them.
