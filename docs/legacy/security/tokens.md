# Auth Methods, Tokens & Keys

RedDB supports six authentication paths, each suited to a different
deployment shape:

| Method | Best fit | Wire transports | RTT cost |
|--------|----------|-----------------|----------|
| API key (`rk_*`) | service accounts, CI | HTTP, gRPC, RedWire | 0 (header) |
| Session token (`rs_*`) | interactive logins | HTTP, gRPC, RedWire | 1 RTT to mint |
| SCRAM-SHA-256 | challenge/response with a password | RedWire, PG wire | 3 RTTs |
| OAuth / OIDC JWT | external IdP federation | HTTP, gRPC, RedWire | 0 (header) |
| HMAC-signed request | tamper-evident replay-protected calls | HTTP, gRPC, RedWire | 0 (header) |
| Client certificate (mTLS) | zero-trust mesh | HTTPS, RedWire + TLS | 0 (TLS handshake) |

The RedWire handshake (`Hello` → `HelloAck`) advertises the
methods the server has enabled, so drivers pick the strongest one
without an extra probe round-trip.

The local examples use curl with `--json` support on loopback. Use HTTPS for remote requests. Work in
a private directory with owner-only files. Keep passwords, headers and
responses out of source control and logs. Remove temporary files after
transferring credentials to your secret manager.

## API Keys

Use a key for an application that needs to authenticate without a password
login on each request. Enable the [vault](vault.md) to keep keys across restarts.

### Create an API Key

[Log in](#login) as an administrator. Put the single line
`Authorization: Bearer <admin-session-token>` in `admin.headers`, replacing
the placeholder with the returned `token`. For an existing `write` account
named `alice`, this request issues a key valid for one day.

```bash
curl --fail-with-body -sS -H @admin.headers \
  --json '{"username":"alice","name":"ci-token","role":"write","expires_in_secs":86400}' \
  http://127.0.0.1:5000/auth/api-keys --output key.json
```

Check for HTTP 201 and `ok` set to `true` in `key.json`. Store the `key`
immediately. This is the only response that shows the bearer secret.
The response also includes `key_id`, `name`, `role` and `expires_at` in Unix milliseconds.
If you omit `expires_in_secs`, the key has no scheduled expiration.

### Using an API Key

Put `Authorization: Bearer <key>` in `app.headers` using the value of `key`
from the response. Check that the returned username and role match the
application account.

```bash
curl --fail-with-body -sS -H @app.headers http://127.0.0.1:5000/auth/whoami
```

### Revoking an API Key

Issuing a replacement leaves the old key active. Set an expiration when
issuing the key and switch clients before the deadline. Verify that the
old key receives HTTP 401 from `/auth/whoami` after expiry.

Immediate HTTP revocation has a known limitation. The delete endpoint
can return 404 for `key_id` even while the key works. A timeout also
leaves the outcome uncertain. Keep bearer secrets out of request URLs
and treat the key as active until a fresh authentication check rejects it.

## Session Tokens

### Login

Use the credentials of an existing account. For the first login use
the administrator created by [red bootstrap](../api/cli.md#red-bootstrap).
Create a protected `login.json` with the actual username and password.

```json
{"username":"alice","password":"<password>"}
```

```bash
curl --fail-with-body -sS --json @login.json \
  http://127.0.0.1:5000/auth/login --output session.json
```

On HTTP 200, `session.json` contains `ok`, `username`, `role`, `token`
and `expires_at` in Unix milliseconds. Put one line in `session.headers`
with `Authorization: Bearer <token>`, replacing `<token>` with the returned
value. [Check the session](#using-a-session-token) before using it.

For password changes and administrator resets, see
[Change a password](../operations/secrets.md#change-a-password).

### Login rate limiting

Every password login runs an Argon2id verification (about 20 ms of CPU) and
records an auth event in the control-event ledger. To keep a looping client or
a password-guessing run from starving the engine, each attempt first takes a
token from two buckets. A refused attempt costs no hash and no ledger append.

| Bucket | Key | Default burst | Default refill |
|:-------|:----|:--------------|:---------------|
| principal | 16-byte keyed BLAKE3 digest of `(tenant, username)` as sent | 10 | 1 per second |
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
`/v1/` aliases), gRPC `AuthLogin` and the PostgreSQL wire cleartext password
login (principal and source), and the MCP `reddb_auth_login` tool (principal
only).

SCRAM logins over RedWire and the PostgreSQL wire take a token from their own
per-principal bucket instead: 100 burst, refilled at 1 per second. A
successful exchange gives its token back, so a connection pool can open all
its connections at once and as often as it likes; only failed proofs drain
the bucket. The source bucket does not apply to SCRAM, whose server side is a
few HMACs rather than Argon2.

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
| `REDDB_AUTH_LOGIN_SCRAM_BURST` | `100` | SCRAM bucket size per principal; `0` disables it |
| `REDDB_AUTH_LOGIN_SCRAM_REFILL_PER_SEC` | `1` | SCRAM tokens per second; `0` disables it |
| `REDDB_AUTH_LOGIN_RATE_MAX_KEYS` | `10000` | Buckets kept per scope; refilled buckets are dropped first |

Every variable has a `red.config` key (`auth.login.*`, listed in
[Configuration](../getting-started/configuration.md#auth-auth)) that an admin
can change with `SET CONFIG` or the HTTP config API, without a restart:

```sql
SET CONFIG auth.login.principal.burst = 20;
SHOW CONFIG auth.login;   -- key, effective value, source (env | config | default)
```

An environment variable **locks** its key: the key takes the environment
value whatever `red.config` says, so a platform operator can pin a setting
that a database admin cannot change. It is a lock, not a floor: the
environment value wins even when `red.config` asks for stricter protection,
so pin the values you want enforced. A `red.config` value out of range is
refused when it is written. An environment variable with an invalid value
keeps its key locked at the built-in default (never at the `red.config`
value), logs an error at every reload, shows as `env-invalid` in
`SHOW CONFIG auth.login`, and sets
`reddb_auth_login_settings_invalid_env{key}` to 1. Changing a limit keeps
existing buckets, bans and delays: a bucket keeps its tokens (capped at the
new burst), and a ban keeps its end time.

Lowering `auth.session_ttl_secs` only applies to sessions issued after the
change; a session already issued keeps its `expires_at`. To end existing
sessions early, revoke a token with `POST /auth/logout`, or run
`ALTER USER <name> DISABLE` (which drops every session and persistent grant
of that user) followed by `ALTER USER <name> ENABLE`. There is no command
that shortens every live session at once.

### Failed-login guard: source bans and account delay

The rate limit above counts every attempt. A second layer counts only failed
logins (wrong password or SCRAM proof, unknown or disabled account) and
punishes repeated failure. A successful login is never counted against
anyone. The guard refuses before the Argon2 verification, the SCRAM exchange
and the ledger append, and it is consulted before the rate limit, so a
refused attempt spends no rate-limit token either.

Almost everything here depends on whether the engine sees the real client
address. Behind a load balancer or gateway that does not preserve it, every
client has the gateway's address. `REDDB_AUTH_BAN_SOURCE=on` declares that
peer addresses are real clients. Forwarded headers (`X-Forwarded-For`) are
never trusted, and PROXY protocol is not supported yet.

**Source ban** (with `REDDB_AUTH_BAN_SOURCE=on`, after fail2ban). 5 failures
from one source within 10 minutes ban that source for 10 minutes. Each
further ban of the same source within a day lasts twice as long as the
previous one (fail2ban `bantime.increment`), up to 24 hours. The 5th ban
within a day is the recidive ban, which also lasts 24 hours unless
`REDDB_AUTH_BAN_RECIDIVE_BANTIME_SECS` sets it (fail2ban uses a week). The
source is the TCP peer address, with IPv6 masked to its /64. A successful
login from the source does not clear its failures, so a valid account cannot
be used to launder failures against other accounts. Loopback is never
banned. Behind a carrier-grade NAT or a corporate proxy, one address is many
users and one of them can get all of them banned: add such ranges to
`REDDB_AUTH_BAN_IGNORE_CIDRS`.

**Account delay** (with `REDDB_AUTH_BAN_SOURCE=on`, after MySQL
`connection_control`). The delay is kept per account and source. From the
5th consecutive failure of one account from one source, the next attempt
from that source is admitted only after a delay that grows by 1 second per
failure, capped at 30 seconds. An early attempt is refused with
`Retry-After` instead of being held open, so a delayed login costs no
thread, lock or connection slot. Once the account has failed from that
source, an attempt still in flight counts as a failure until its outcome is
known, so parallel connections cannot run ahead of the delay. An attempt that
ends without a verdict (refused by the rate limit, account expired,
connection limit, client gone) stops counting. Before any failure, nothing
counts as in flight, so a pool logging in with the right password is never
delayed; the first burst of guesses is bounded by the rate limit. A
successful login clears it. Failures are
forgotten after 15 minutes without a new one. Because the delay belongs to
the source, an attacker slows only their own attempts; the owner logging in
from elsewhere is not affected.

A distributed attacker gets 5 attempts per address. Once one account has 50
consecutive failures from all sources together, the delay also applies to
every source that has not logged in to that account successfully in the last
30 days, one admission at a time. Addresses that have logged in successfully
keep working; they are remembered apart from failures, so a spray of failures
cannot make the engine forget them.

Without `REDDB_AUTH_BAN_SOURCE=on` the account delay is off. Keyed by account
alone, it would let anyone who knows a username keep its owner out by taking
each admission slot the moment it opens. `REDDB_AUTH_ACCOUNT_DELAY=on` turns
it on anyway, keyed by account alone, for deployments that accept that
trade-off. `off` disables it everywhere.

**Account lock** (off by default, after MySQL `FAILED_LOGIN_ATTEMPTS` /
`PASSWORD_LOCK_TIME`). With `REDDB_AUTH_ACCOUNT_LOCK_FAILURES=N`, N
consecutive failures lock the account for `REDDB_AUTH_ACCOUNT_LOCK_SECS`, and
even the right password is refused until the lock expires. Enable it only if
you accept that anyone who knows a username can lock its owner out.

Accounts are tracked by a keyed BLAKE3 digest of `(tenant, username)` as
sent, with a per-process random key. Existing and unknown accounts behave the
same, so no refusal reveals whether an account exists, and a digest in a log
or in the admin listing cannot be reversed with a dictionary.

The guard and the rate limit cover these transports:

| Transport | Rate limit | Failed-login guard |
|:----------|:-----------|:-------------------|
| HTTP `POST /auth/login`, `/auth/browser/login` | principal, source | all |
| gRPC `AuthLogin` | principal, source | all |
| PostgreSQL wire, cleartext password | principal, source | all |
| PostgreSQL wire, SCRAM | SCRAM bucket | all |
| RedWire SCRAM (TCP and TLS listeners) | SCRAM bucket | all |
| RedWire over the WebSocket bridge, Unix sockets | SCRAM bucket | account only (no peer address) |
| MCP `reddb_auth_login` | principal | account only (no peer address) |

API keys, session tokens, OAuth JWTs and client certificates are not
passwords and are not counted.

A refused login answers like a rate-limited one: HTTP `429` with
`Retry-After` and `error_code` `AUTH_LOGIN_RATE_LIMITED`, gRPC
`RESOURCE_EXHAUSTED` with `retry-after`, PostgreSQL SQLSTATE `53400`, and a
RedWire `AuthFail`. The `scope` field is `source_ban`, `account_delay` or
`account_lock`. A `429` is used rather than `403` because the refusal is
temporary and the client is expected to retry after `Retry-After`.

Each ban (a source ban or an account lock, not a delay) logs one
`reddb::security` warning and writes one `auth.login_ban` event to the
control-event ledger. Ban events share a global limit of 30 in a burst and
then one per 10 seconds, so a flood of bans cannot flood the ledger; the next
event that is written carries the number skipped. Refused attempts are only
counted in metrics:

| Metric | Meaning |
|:-------|:--------|
| `reddb_auth_login_guard_refused_total{scope}` | Refusals: `source_ban`, `account_delay`, `account_lock` |
| `reddb_auth_login_failures_total` | Failed logins recorded |
| `reddb_auth_login_bans_total{kind}` | Bans started: `source`, `source_recidive`, `account_lock` |
| `reddb_auth_login_bans_active{scope}` | Bans in force: `source`, `account` |
| `reddb_auth_login_guard_tracked_keys{scope}` | Entries held: `source`, `account` |
| `reddb_auth_login_ban_audits_suppressed_total` | Bans not written to the ledger |

Operators can list and lift bans with the admin token or an admin bearer.
Each release writes an `auth.login_ban_release` ledger event naming the
actor:

```bash
# Tracked sources and accounts (accounts by digest, with their source)
curl -H "Authorization: Bearer $RED_ADMIN_TOKEN" \
  http://127.0.0.1:5000/admin/auth/login-guard

# Lift a source ban, an account's delays and lock, or everything
curl -X POST -H "Authorization: Bearer $RED_ADMIN_TOKEN" \
  -d '{"source": "203.0.113.7"}' http://127.0.0.1:5000/admin/auth/login-guard/release
curl -X POST -H "Authorization: Bearer $RED_ADMIN_TOKEN" \
  -d '{"username": "alice", "tenant_id": "acme"}' http://127.0.0.1:5000/admin/auth/login-guard/release
curl -X POST -H "Authorization: Bearer $RED_ADMIN_TOKEN" \
  -d '{"all": true}' http://127.0.0.1:5000/admin/auth/login-guard/release
```

Each setting below also has a `red.config` key under `auth.login.*`, with the
same precedence and live reload as the rate limit (see above); the admin
listing shows the effective value of each and its source under `settings`.

The guard keeps its state in memory on each node. A restart clears it, and
each node of a cluster counts on its own. Persisting failures would let an
attacker turn every guess into a durable write. At most 10,000 entries are
kept per map. Expired entries go first, then entries without a ban or delay
in force, then those with the fewest failures. Durations are capped at a
year.

| Environment variable | Default | Meaning |
|:---------------------|:--------|:--------|
| `REDDB_AUTH_BAN_SOURCE` | `off` | `on` declares peer addresses real clients: enables source bans and the per-source account delay |
| `REDDB_AUTH_BAN_MAXRETRY` | `5` | Failures within the find time that ban a source |
| `REDDB_AUTH_BAN_FINDTIME_SECS` | `600` | Window for counting failures |
| `REDDB_AUTH_BAN_BANTIME_SECS` | `600` | First ban |
| `REDDB_AUTH_BAN_FACTOR` | `1` | Multiplier on the doubling ban time |
| `REDDB_AUTH_BAN_MAXTIME_SECS` | `86400` | Cap on the doubling ban time and default recidive ban |
| `REDDB_AUTH_BAN_RECIDIVE_MAXBANS` | `5` | Bans within the recidive window that trigger the recidive ban; `0` disables it |
| `REDDB_AUTH_BAN_RECIDIVE_FINDTIME_SECS` | `86400` | Recidive window; past bans are remembered this long |
| `REDDB_AUTH_BAN_RECIDIVE_BANTIME_SECS` | unset (= max time) | Recidive ban |
| `REDDB_AUTH_BAN_IGNORE_CIDRS` | `127.0.0.0/8,::1/128` | Sources never banned, comma-separated |
| `REDDB_AUTH_ACCOUNT_DELAY` | `auto` | `auto`: per source, only with `REDDB_AUTH_BAN_SOURCE=on`; `on`: also keyed by account alone; `off` |
| `REDDB_AUTH_ACCOUNT_DELAY_THRESHOLD` | `5` | Consecutive failures from one source before the delay; `0` disables it |
| `REDDB_AUTH_ACCOUNT_DELAY_MIN_MS` | `1000` | Delay added per failure from the threshold on |
| `REDDB_AUTH_ACCOUNT_DELAY_MAX_MS` | `30000` | Delay cap |
| `REDDB_AUTH_ACCOUNT_FAILURE_RESET_SECS` | `900` | Failures forgotten after this long without one |
| `REDDB_AUTH_ACCOUNT_DELAY_ALL_SOURCES_THRESHOLD` | `50` | Consecutive failures from all sources before unknown sources are delayed; `0` disables it |
| `REDDB_AUTH_KNOWN_SOURCE_TTL_SECS` | `2592000` | How long a source stays known after a successful login |
| `REDDB_AUTH_ACCOUNT_LOCK_FAILURES` | `0` | Consecutive failures that lock the account; `0` (the default) disables it |
| `REDDB_AUTH_ACCOUNT_LOCK_SECS` | `900` | Lock duration |
| `REDDB_AUTH_LOGIN_GUARD_MAX_KEYS` | `10000` | Entries kept per map |

Services should not log in per request or per connection. A session token is
valid for one hour (`expires_at` in the login response is a Unix timestamp in
milliseconds) and can be reused until then. Long-lived service principals
should use an API key instead: it is checked with one SHA-256 and a map lookup,
not Argon2, and works as `Authorization: Bearer` over HTTP and as the
`bearer` method over RedWire.

### Using a Session Token

Use the header file from [Login](#login). The response identifies the
authenticated user and role.

```bash
curl --fail-with-body -sS -H @session.headers http://127.0.0.1:5000/auth/whoami
```

## Token Prefixes

| Prefix | Type |
|:-------|:-----|
| `rk_` | API Key |
| `rs_` | Session Token |

## SCRAM-SHA-256

The server derives a SCRAM verifier when it creates a password user.
[Changing the account password](../operations/secrets.md#change-a-password)
updates the verifier automatically. There is no separate SCRAM password
or CLI command to set the iteration count.

For PostgreSQL connections, set `REDDB_PG_AUTH_METHOD=scram-sha-256`
on the server with a PostgreSQL listener enabled. Reconnect with a
SCRAM-capable client and the current account password. RedWire also
supports SCRAM during its handshake. Use TLS to protect traffic after
authentication.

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

## Open connections

A RedWire or PostgreSQL connection, and an open gRPC stream, keeps the login it
started with. The server ends it at once, with an error, when:

- the user is deleted or disabled, or its `VALID UNTIL` time passes;
- the user gets another password or role;
- the API key that it logged in with is revoked or expires.

A statement that is already running can finish. An open transaction is rolled
back. If you delete a user and create it again with the same name, it has to log
in again. Connection pools reconnect, so give them the new password before you
change it on the server.

Grants, policies and row policies don't end a connection. The next statement
follows them, and so do the next message of an open queue wait and the next
change of a gRPC `KvWatch`. Without the right to read, the wait or watch ends
with an error.

A session token, an OIDC token and a client certificate only count at login. The
connection stays open when they expire, or after `POST /auth/logout`. To end the
access of a user at once, delete or disable it.

HTTP requests, including MCP over HTTP, and gRPC calls that aren't streams check
the login every time.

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
