# Auth Methods, Tokens & Keys

RedDB supports six authentication paths, each suited to a different
deployment shape:

| Method | Best fit | Wire transports | RTT cost |
|--------|----------|-----------------|----------|
| API key (`rdb_k_*`) | service accounts, CI | HTTP, gRPC, RedWire | 0 (header) |
| Session token (`rdb_s_*`) | interactive logins | HTTP, gRPC, RedWire | 1 RTT to mint |
| SCRAM-SHA-256 | drivers wanting RFC 5802 challenge/response without TLS | RedWire, PG wire | 3 RTTs |
| OAuth / OIDC JWT | external IdP federation | HTTP, gRPC, RedWire | 0 (header) |
| HMAC-signed request | tamper-evident replay-protected calls | HTTP, gRPC, RedWire | 0 (header) |
| Client certificate (mTLS) | zero-trust mesh | HTTPS, RedWire + TLS | 0 (TLS handshake) |

The RedWire handshake (`Hello` → `HelloAck`) advertises the
methods the server has enabled, so drivers pick the strongest one
without an extra probe round-trip.

## API Keys

API keys are persistent credentials tied to a user and role. They don't expire until revoked.

### Create an API Key

```bash
# Via CLI
red auth create-api-key alice --name "ci-token" --role write

# Via HTTP
curl -X POST http://127.0.0.1:5000/auth/api-keys \
  -H 'content-type: application/json' \
  -H 'Authorization: Bearer <admin-token>' \
  -d '{"username": "alice", "name": "ci-token", "role": "write"}'
```

Response:

```json
{
  "ok": true,
  "key": "rdb_k_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
  "name": "ci-token",
  "role": "write",
  "username": "alice"
}
```

> [!WARNING]
> The full API key is only shown once. Store it securely.

### Using an API Key

```bash
curl http://127.0.0.1:5000/collections/users/scan \
  -H 'Authorization: Bearer rdb_k_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'
```

### Revoking an API Key

```bash
grpcurl -plaintext \
  -H 'Authorization: Bearer <admin-token>' \
  -d '{"payloadJson": "{\"key\":\"rdb_k_xxxx\"}"}' \
  127.0.0.1:55055 reddb.v1.RedDb/AuthRevokeApiKey
```

## Session Tokens

Session tokens are obtained by logging in and expire after the session ends.

### Login

```bash
# Via CLI
red auth login alice --password secret

# Via HTTP
curl -X POST http://127.0.0.1:5000/auth/login \
  -H 'content-type: application/json' \
  -d '{"username": "alice", "password": "secret"}'
```

Response:

```json
{
  "ok": true,
  "token": "rdb_s_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
  "username": "alice",
  "role": "admin"
}
```

### Login rate limiting

Every password login runs an Argon2id verification (about 20 ms of CPU) and
records an auth event in the control-event ledger. To keep a looping client or
a password-guessing run from starving the engine, each attempt first takes a
token from two buckets. A refused attempt costs no hash and no ledger append.

| Bucket | Key | Default burst | Default refill |
|:-------|:----|:--------------|:---------------|
| principal | 16-byte BLAKE3 digest of `(tenant, username)` as sent | 10 | 1 per second |
| source | TCP peer address; IPv6 masked to its /64, IPv4-mapped IPv6 as IPv4 | 0 (off) | 2 per second |

Successful and failed attempts both spend a token. A refused attempt spends
nothing and nothing is ever locked out: the bucket refills on its own. The
source bucket is checked first, so an attempt it refuses creates no principal
bucket.

The source bucket is off by default. Its key is the TCP peer, never
`X-Forwarded-For`. Behind a gateway that does not preserve client addresses
(no PROXY protocol), every caller has the gateway's address, and one client
spraying usernames would block every login to the database. Enable it only
where the engine sees real client addresses, for example with
`REDDB_AUTH_LOGIN_SOURCE_BURST=20`. Trusting forwarded addresses from known
proxies is not supported yet.

A login whose username is longer than 256 bytes or whose tenant id is longer
than 128 bytes is refused as invalid credentials before it reaches the
buckets.

The buckets cover HTTP `POST /auth/login` and `/auth/browser/login` (and their
`/v1/` aliases), gRPC `AuthLogin` (principal and source), and the MCP
`reddb_auth_login` tool and the PostgreSQL wire cleartext password login
(principal only). RedWire has no password login: it authenticates with SCRAM
or a bearer token.

A throttled HTTP login answers `429 Too Many Requests` with a `Retry-After`
header in whole seconds (rounded up, at least 1):

```json
{
  "ok": false,
  "error": "too many login attempts; retry after 2 s",
  "error_code": "AUTH_LOGIN_RATE_LIMITED",
  "scope": "principal",
  "retry_after_secs": 2
}
```

gRPC answers `RESOURCE_EXHAUSTED` with `retry-after` metadata, and the
PostgreSQL wire answers SQLSTATE `53400`. Each refusal increments
`reddb_auth_login_rate_limited_total{scope="principal"|"source"}`. The engine
logs one `reddb::security` warning per key per minute, with the count of
refusals since the previous warning.

| Environment variable | Default | Meaning |
|:---------------------|:--------|:--------|
| `REDDB_AUTH_LOGIN_PRINCIPAL_BURST` | `10` | Principal bucket size; `0` disables it |
| `REDDB_AUTH_LOGIN_PRINCIPAL_REFILL_PER_SEC` | `1` | Principal tokens per second; `0` disables it |
| `REDDB_AUTH_LOGIN_SOURCE_BURST` | `0` | Source bucket size; `0` (the default) disables it |
| `REDDB_AUTH_LOGIN_SOURCE_REFILL_PER_SEC` | `2` | Source tokens per second; `0` disables it |
| `REDDB_AUTH_LOGIN_RATE_MAX_KEYS` | `10000` | Buckets kept per scope; refilled buckets are dropped first |

The variables are read when the server starts. An invalid value keeps the
default and logs a warning.

Services should not log in per request or per connection. A session token is
valid for one hour (`expires_at` in the login response is a Unix timestamp in
milliseconds) and can be reused until then. Long-lived service principals
should use an API key instead: it is checked with one SHA-256 and a map lookup,
not Argon2, and works as `Authorization: Bearer` over HTTP and as the
`bearer` method over RedWire.

### Using a Session Token

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'Authorization: Bearer rdb_s_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx' \
  -H 'content-type: application/json' \
  -d '{"query": "SELECT * FROM users"}'
```

## Token Prefixes

| Prefix | Type |
|:-------|:-----|
| `rdb_k_` | API Key |
| `rdb_s_` | Session Token |

## SCRAM-SHA-256

RFC 5802 SCRAM is wired both at the PG-wire listener and inside the
RedWire handshake. Useful when a driver wants a challenge/response
flow without forcing TLS — the password never crosses the wire and a
replay can't steal future sessions.

Server-side primitives: `src/auth/scram.rs`. Client-side primitives:
`crates/reddb-client/src/redwire/scram.rs`. The `ScramServer` / `ScramClient`
state machines pair with the user-vault entry stored as
`SCRAM-SHA-256$<iterations>:<salt-b64>:<stored-key-b64>:<server-key-b64>`.

```bash
# Provision a SCRAM credential for an existing user
red auth set-scram alice --password 'changeme' --iterations 4096
```

```rust
// Driver-side, abstracted by `connect()`
use reddb::redwire::scram::{ScramClient, ScramConfig};
let mut client = ScramClient::new("alice", "changeme")?;
let client_first = client.client_first_message();
// ... server-first → client-final → server-final exchange happens
//     transparently inside the RedWire Hello/AuthStart/AuthChallenge frames.
```

## OAuth / OIDC JWT

Bearer tokens minted by an external identity provider (Auth0,
Keycloak, Cognito, Azure AD, Google Identity, …). The server mounts
a pluggable `JwtVerifier` so the operator picks the signing
algorithm and key source (JWKS URL, shared secret, KMS).

Server config (`AuthConfig.oauth`):

```toml
[auth.oauth]
issuer  = "https://auth.example.com/"
audience = "reddb"
username_claim = "preferred_username"      # default; falls back to `sub`
role_claim = "https://reddb/role"           # optional, otherwise lookup user
jwks_url = "https://auth.example.com/.well-known/jwks.json"
```

The validator enforces `iss`, `aud`, `exp`, and `nbf`. Every
transport that already understands `Authorization: Bearer …`
(HTTP, gRPC, RedWire) accepts JWTs without further config.

```bash
curl http://reddb:5000/collections/users/scan \
  -H "Authorization: Bearer ${OIDC_JWT}"
```

## HMAC-signed requests

When you want tamper-evidence and replay protection (e.g. cross-org
webhook traffic), the HMAC scheme signs the canonical request and
travels alongside the standard bearer header.

Headers expected on the request:

| Header | Description |
|--------|-------------|
| `X-RedDB-Key-Id` | API key ID (the bearer half) |
| `X-RedDB-Timestamp` | RFC 3339 timestamp; rejected outside ±5 min window |
| `X-RedDB-Nonce` | Single-use 128-bit random; replay cache keyed by `(key_id, nonce)` |
| `X-RedDB-Signature` | `base64(HMAC-SHA-256(secret, "{method}\n{path}\n{timestamp}\n{nonce}\n{sha256(body)}"))` |

The shared secret is the same value shown once at API-key creation
time (`rdb_k_…`). The server resolves it via the auth store, then
recomputes the signature against the canonical string. A mismatch is
a 401; a stale timestamp or replayed nonce is a 401 as well.

```bash
KEY_ID="rdb_k_xxxx"
SECRET="<from key creation>"
TS=$(date -u +%Y-%m-%dT%H:%M:%SZ)
NONCE=$(openssl rand -hex 16)
BODY='{"query":"SELECT 1"}'
BODY_HASH=$(printf '%s' "$BODY" | openssl dgst -sha256 -binary | base64)
CANONICAL="POST\n/query\n$TS\n$NONCE\n$BODY_HASH"
SIG=$(printf "$CANONICAL" | openssl dgst -sha256 -hmac "$SECRET" -binary | base64)
curl -X POST https://reddb:55555/query \
  -H "X-RedDB-Key-Id: $KEY_ID" \
  -H "X-RedDB-Timestamp: $TS" \
  -H "X-RedDB-Nonce: $NONCE" \
  -H "X-RedDB-Signature: $SIG" \
  -H 'content-type: application/json' \
  -d "$BODY"
```

## Client certificate (mTLS)

Issue every workload a client cert from your private CA, configure
the server with that CA bundle, and the TLS handshake itself proves
identity. Two server-side identity-mapping modes:

- **`CommonName`** — the cert's CN is looked up against the user vault.
- **`SanRfc822Name`** — the cert's `subjectAltName rfc822Name` is the username.

Optional X.509 OID-to-role mapping lets the cert carry the RedDB
role inline, skipping the vault lookup. Configure via
`AuthConfig.cert`. Drivers connecting to RedWire + TLS pass
`cert`, `key`, and `ca` either through the URL or via the
`tls: { ca, cert, key }` options object documented in
[`/clients/connection-strings`](../clients/connection-strings.md).

## Where each method is checked

| Surface | API key | Session | SCRAM | OAuth | HMAC | mTLS |
|---------|---------|---------|-------|-------|------|------|
| HTTP `/auth/*` | ✅ | mints | ❌ | ✅ | ✅ | via TLS |
| HTTP `/collections/*`, `/query` | ✅ | ✅ | ❌ | ✅ | ✅ | via TLS |
| HTTP `/admin/*` (audit logged) | ✅ | ✅ | ❌ | ✅ | ✅ | via TLS |
| gRPC | ✅ | ✅ | ❌ | ✅ | ✅ | n/a |
| RedWire handshake | ✅ | mints | ✅ | ✅ | ✅ | ✅ |
| PG wire | ❌ | ❌ | ✅ | ❌ | ❌ | ✅ |

## See also

- [Auth & Security Overview](overview.md) — RBAC, vault, RLS
- [Connection Strings](/clients/connection-strings.md) — driver-side wiring
- [Wire Protocol Comparison](/clients/wire-protocol-comparison.md) — handshake diagrams
- ADR 0001 — RedWire wire protocol spec
