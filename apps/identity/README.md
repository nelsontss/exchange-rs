# identity

Identity provider for exchange clients: user registration, password login,
short-lived Ed25519 JWT access tokens, JWKS, rotating refresh tokens, logout,
and OAuth clients for bots using the OAuth 2.0 client-credentials grant. Architecture rationale lives in
[../../docs/components/identity.md](../../docs/components/identity.md); the
client API is in [../../docs/api.md](../../docs/api.md).

## Layout

```text
apps/identity/
  migrations/
    0001_init.sql         PostgreSQL users + refresh_tokens schema
    0002_oauth_clients.sql OAuth client ownership/secret hashes/scopes
  src/
    main.rs                 tracing, env config, state init, axum server
    lib.rs                  module wiring + public startup API
    config.rs               IDENTITY_* env config defaults/validation
    keys.rs                 Ed25519 signing key load/persist, JWKS, JWT issue
    security.rs             Argon2id password hashing, tokens, validation
    store.rs                PostgreSQL queries + schema setup
    state.rs                shared AppState + startup initialization
    api/
      mod.rs                router (/v1/auth/*, JWKS, /v1/health)
      auth.rs               register/login/refresh/logout/me + user auth helper
      oauth.rs              client create/list/revoke + client_credentials token
      http.rs               JWKS + health JSON
      error.rs              API error envelope
```

Shared JWT claims/scopes/JWKS verification live in `crates/exchange-auth` and
are used by `order-gateway` and `private-market-data`.

## Configuration

Local defaults live in [`dev.env`](dev.env).

| Env | Default | Purpose |
| --- | --- | --- |
| `IDENTITY_ADDR` | `127.0.0.1:8084` | HTTP listen address |
| `IDENTITY_DATABASE_URL` | `postgres://exchange:exchange@127.0.0.1:55432/identity` | PostgreSQL connection string |
| `IDENTITY_ISSUER` | `http://127.0.0.1:8084` | JWT `iss` and expected verifier issuer |
| `IDENTITY_AUDIENCE` | `exchange` | JWT `aud` |
| `IDENTITY_ACCESS_TTL_SECONDS` | `900` | access JWT lifetime |
| `IDENTITY_REFRESH_TTL_SECONDS` | `2592000` | refresh-token lifetime |
| `IDENTITY_LEEWAY_SECONDS` | `30` | verifier clock skew |
| `IDENTITY_DATA_DIR` | `.dev/identity` | local signing-key persistence directory |
| `IDENTITY_SIGNING_KEY` | unset | optional base64url 32-byte Ed25519 seed override |
| `IDENTITY_KEY_ID` | derived from public key | optional JWT/JWKS `kid` |
| `IDENTITY_SEED_CLIENTS` | unset | dev/test-only seeded OAuth clients (`client_id:client_secret:participant_id:scopes;...`) |

In Compose, `IDENTITY_DATA_DIR=/var/lib/identity` uses the `identity-data`
volume and `IDENTITY_DATABASE_URL` targets the Compose `postgres` service.
Non-dev deployments should supply `IDENTITY_SIGNING_KEY` from secrets instead
of relying on a generated file, and leave `IDENTITY_SEED_CLIENTS` unset.

## HTTP API

- `POST /v1/auth/register` `{username, password}` -> `201 {participant_id, username}`
- `POST /v1/auth/login` `{username, password}` -> `200 {participant_id, access_token, token_type, expires_in, refresh_token}`
- `POST /v1/auth/refresh` `{refresh_token}` -> rotated access + refresh tokens
- `POST /v1/auth/logout` `{refresh_token}` -> `204`, revokes the refresh-token family
- `GET /v1/auth/me` (Bearer JWT) -> `{participant_id, username, scopes}`
- `POST /v1/oauth/clients` (user Bearer JWT) `{name, scopes?}` -> `201`
  with one-time `client_secret`
- `GET /v1/oauth/clients` (user Bearer JWT) -> active clients without secrets
- `DELETE /v1/oauth/clients/{client_id}` (user Bearer JWT) -> `204`, revokes client
- `POST /v1/oauth/token` (HTTP Basic `client_id:client_secret`, form
  `grant_type=client_credentials&scope=...`) -> JWT access token; no refresh token
- `GET /.well-known/jwks.json` -> EdDSA/Ed25519 public JWKS
- `GET /v1/health`

Usernames are 3–32 ASCII characters `[A-Za-z0-9_.-]`, normalized lowercase for
uniqueness. Passwords are 8–128 bytes and stored only as Argon2id PHC hashes.

## Local dev

Start PostgreSQL and the other local dependencies, then run identity:

```sh
./scripts/dev.sh deps-up
./scripts/dev.sh identity
```

Register and login to get a bearer token:

```sh
curl -sS -X POST http://127.0.0.1:8084/v1/auth/register \
  -H 'content-type: application/json' \
  -d '{"username":"alice","password":"password-123"}'

TOKEN=$(curl -sS -X POST http://127.0.0.1:8084/v1/auth/login \
  -H 'content-type: application/json' \
  -d '{"username":"alice","password":"password-123"}' |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
```

Use `Authorization: Bearer $TOKEN` on the order gateway and
`{"op":"auth","token":"$TOKEN"}` on `/v1/ws/private`.

Create an OAuth client for a bot with the user token, then exchange its
credentials for a bot JWT:

```sh
CLIENT=$(curl -sS -X POST http://127.0.0.1:8084/v1/oauth/clients \
  -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"name":"market-maker-bot","scopes":["read","trade"]}')
CLIENT_ID=$(printf '%s' "$CLIENT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["client_id"])')
CLIENT_SECRET=$(printf '%s' "$CLIENT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["client_secret"])')

BOT_TOKEN=$(curl -sS -X POST http://127.0.0.1:8084/v1/oauth/token \
  -u "$CLIENT_ID:$CLIENT_SECRET" \
  -H 'content-type: application/x-www-form-urlencoded' \
  -d 'grant_type=client_credentials' |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
```

Local dev/E2E can optionally pre-seed dev-only clients with
`IDENTITY_SEED_CLIENTS`; leave it unset in production.

## Tests

```sh
cargo test -p identity
cargo test -p exchange-auth
```

Full-stack ignored tests (Docker Kafka/S3/PostgreSQL and built binaries):

```sh
./scripts/e2e.sh
```
