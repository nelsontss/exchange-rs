# Identity provider — architectural internals

Status: implemented in `apps/identity` with PostgreSQL, Argon2id credentials,
Ed25519 JWT access tokens, JWKS, rotating refresh tokens, logout, `/me`, and
OAuth 2.0 client-credentials clients for bots. No email dependency, password
recovery, MFA, key-rotation UI, or OIDC provider surface yet.

## Role and boundaries

The identity service issues and manages client credentials. It is the
authoritative store for users and refresh-token sessions, but it is **not on
the order path**:

- Clients register/login directly with `identity` (port `8084`).
- `order-gateway` and `private-market-data` verify JWTs locally through
  `exchange-auth` using cached JWKS keys.
- An identity outage does not invalidate an already-issued access token while
  verifiers have cached keys; it prevents new logins/refreshes and key cache
  misses. `market-data` remains public/unauthenticated.

```mermaid
flowchart LR
    C["Trading client / bot"] -->|"register / login / refresh"| ID["identity service"]
    C -->|"Bearer JWT"| OG["order-gateway"]
    C -->|"JWT in auth frame"| PWS["private-market-data"]
    C -->|"public, no auth"| MD["market-data"]

    subgraph IDSVC["identity"]
        API["axum /v1/auth/* · /v1/oauth/* · /.well-known/jwks.json"]
        KEYS["Ed25519 signing key + JWKS"]
        SEC["Argon2id passwords · client/refresh hashes"]
        DB[("PostgreSQL<br/>users · refresh_tokens · oauth_clients")]
    end

    ID --> API --> SEC --> DB
    API --> KEYS
    KEYS -.->|"JWKS fetch + cache"| AH["exchange-auth<br/>JWT verifier"]
    OG --> AH
    PWS --> AH
```

## Credentials and tokens

### Users and passwords

- Users have `participant_id` (opaque `acct_...`, JWT `sub`), unique username
  (normalized lowercase), scopes (`read trade`), and an Argon2id PHC hash.
- Passwords are never stored or logged; registration hashes in Tokio's
  blocking pool and login verifies in the blocking pool with a dummy hash for
  unknown usernames and one generic `401 invalid_credentials` response.
- Usernames are 3–32 chars `[A-Za-z0-9_.-]`; passwords are 8–128 bytes.

### Access JWT

- Algorithm: EdDSA (Ed25519), signed by a key persisted under
  `IDENTITY_DATA_DIR/signing.key` or supplied by `IDENTITY_SIGNING_KEY`.
- Header carries `kid`; JWKS exposes `kty=OKP`, `crv=Ed25519`, `alg=EdDSA`,
  `use=sig`, `x`, `kid`.
- Claims: `iss`, `sub` (participant), `aud=exchange`, `scope="read trade"`,
  `exp`, `iat`, `jti`, and optional `client_id` for OAuth client tokens.
- User login/refresh tokens omit `client_id`; OAuth client tokens set `sub` to
  the owning user's participant ID and include `client_id`.
- Default access TTL: 15 minutes. Verifiers enforce issuer, audience, expiry,
  allowed algorithm, and a default 30s leeway.
- Access JWTs are stateless; logout/revocation invalidates refresh tokens, not
  already-issued access tokens (short TTL bounds the window).

### OAuth clients (client credentials)

- A registered user creates clients with their user Bearer JWT:
  - `POST /v1/oauth/clients {name, scopes?}` -> `201` with
    `client_id` (`cli_...`), one-time `client_secret`, name, scopes,
    `created_at`. Omitted scopes inherit the owner's scopes; explicit scopes
    must be a non-empty subset of owner scopes (`read`, `trade`).
  - `GET /v1/oauth/clients` lists active clients without secrets.
  - `DELETE /v1/oauth/clients/{client_id}` soft-revokes an owned client.
  - Client-issued JWTs are rejected on management endpoints (`403 forbidden`);
    only user tokens manage clients.
- Bots obtain an access JWT at `POST /v1/oauth/token`:
  - HTTP Basic `client_id:client_secret` (RFC 7617) plus
    `application/x-www-form-urlencoded` `grant_type=client_credentials` and
    optional `scope` subset.
  - Successful response: `access_token`, `token_type=Bearer`, `expires_in`,
    `scope`; no `refresh_token` per RFC 6749 §4.4.3.
  - Standard OAuth errors: `invalid_request`, `invalid_client`,
    `unsupported_grant_type`, `invalid_scope`.
- Secrets are 256-bit random values shown once; only SHA-256 hashes are stored
  and compared with constant-time equality.
- Revocation blocks future token issuance immediately; already-issued JWTs stay
  valid until `exp` (15 minutes default).

### Refresh tokens and logout

- Refresh tokens are opaque 256-bit random strings; only SHA-256 hashes are
  stored in PostgreSQL.
- Each login creates a token family. `POST /v1/auth/refresh` locks the token
  row, issues a new access JWT + refresh token, marks the old row revoked and
  points `replaced_by` at its successor.
- Presenting a rotated token again is treated as reuse: the entire family is
  revoked and `401 unauthorized` is returned.
- `POST /v1/auth/logout` revokes the family for that refresh token (idempotent
  `204`).

## Persistence

PostgreSQL tables from `apps/identity/migrations/0001_init.sql`:

- `users(participant_id PK, username, username_normalized UNIQUE,
  password_hash, scopes, created_at)`
- `refresh_tokens(id PK, family_id, participant_id FK, token_hash UNIQUE,
  expires_at, revoked_at, replaced_by, created_at)` plus family/participant
  indexes.
- `oauth_clients(client_id PK, owner_participant_id FK, name, secret_hash,
  scopes, created_at, revoked_at)` plus owner index.

Migrations run idempotently on startup. Refresh operations use a transaction
with `SELECT ... FOR UPDATE` so concurrent rotation/reuse cannot race.

For local dev/E2E only, optional `IDENTITY_SEED_CLIENTS` bootstraps OAuth
clients and their non-login owner users at startup (secrets are hashed, never
logged). It is empty/unset in production; E2E uses it so app scenarios exchange
seeded client credentials instead of registering/logging in users.

## Service verification and failure model

`exchange-auth` defines `Claims`, `Scopes` (`read`, `trade`), `Principal`,
`TokenVerifier`, `StaticTokenVerifier`, and `JwksTokenVerifier`:

- Verifiers fetch JWKS lazily, cache keys in memory, and refresh on an unknown
  `kid` with a 30s cooldown.
- No network call is required per request once keys are cached.
- User and OAuth client JWTs use the same signature/issuer/audience/scopes
  checks; `Principal.client_id` distinguishes client tokens for management
  endpoints.
- Missing/invalid/expired token → `AuthError::InvalidToken`; JWKS unavailable
  with no cached keys → `AuthError::Unavailable`.
- Gateway maps these to `401 unauthorized` / `503 service_unavailable` and
  checks `trade` for submit/cancel (`403 forbidden` if missing).
- Private WS maps invalid token or missing `read` to `4401 unauthorized`,
  timeout to `4408 auth_timeout`, and unavailable verifier keys to
  `1013 auth_unavailable`. JWT expiry is checked only at handshake; an
  authenticated socket stays live until disconnect/idle/slow close.

| Failure | Behavior |
| --- | --- |
| Bad credentials / duplicate username | `401 invalid_credentials` / `409 username_taken` |
| Reused/revoked/expired refresh | `401 unauthorized`; reuse revokes family |
| Identity unavailable during login/refresh | request fails; no new tokens |
| Identity unavailable to verifier with cached JWKS | existing tokens still verify offline |
| Identity unavailable to verifier with no cached keys | gateway `503`; private WS `1013 auth_unavailable`; fail closed |
| OAuth client revoked | future `/v1/oauth/token` requests get `401 invalid_client`; existing JWT valid until `exp` |
| OAuth scope escalation | `400 invalid_scope` / `400 invalid_request` when creating client or requesting token |
| Identity signing key file missing | local dev generates and persists; non-dev should inject secret |
| Identity service restart | key persists via data volume; existing sessions/refresh rows survive via PostgreSQL |

## Future work

- Key rotation with multiple JWKS keys and overlap window.
- Password-change/reset/account-recovery flow (would eventually need email or
  admin workflow), login throttling, MFA.
- OIDC/OAuth discovery endpoints and external verifier compatibility.
- High-availability PostgreSQL/identity deployment and secret manager
  integration.
