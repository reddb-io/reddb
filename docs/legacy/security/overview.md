# Auth & Security Overview

RedDB includes a built-in authentication and authorization system. The
canonical authorization mechanism is **JSON policies** (IAM-style; see
[Policies](policies.md) and the [Permissioning Handbook](permissions.md)).
API keys, session tokens, mTLS, OAuth/OIDC,
SCRAM, and HMAC handle authentication; an encrypted vault protects secrets
at rest. The legacy three-role RBAC model (`read` / `write` / `admin`)
remains as a fast-path fallback for clusters that have never created a
policy — the moment any policy is defined, evaluation switches to
deny-by-default and only [Policies](policies.md) are honored.

## Architecture

```mermaid
flowchart TB
    C[Client Request] --> A{Auth Enabled?}
    A -->|No| E[Execute]
    A -->|Yes| B{Token/Key?}
    B -->|API Key| D[Validate Key]
    B -->|Session Token| F[Validate Session]
    B -->|None| G[401 Unauthorized]
    D --> H{Role Check}
    F --> H
    H -->|Allowed| E
    H -->|Denied| I[403 Forbidden]
```

## Enabling Auth

Auth and the vault are separate knobs:

- `--auth` enables authentication.
- `--require-auth` rejects anonymous requests and implies auth.
- `--vault` stores auth and secret state in the encrypted vault.

Without the vault, users, passwords, roles, API keys and access rights exist
only in memory and are lost when the server stops. The server says so when you
change an account over HTTP, gRPC or SQL, even with auth off: in its log, in the
`warning` field of the HTTP or gRPC answer, and in the `notice` field of the SQL
result. The MCP account tools don't show this warning yet. With auth on, the
server also says so in its log at startup. To keep accounts, start the server
with `--vault` and `REDDB_VAULT_PASSPHRASE` before you create them.

Production-style first boot can use all three explicitly, or use
`--bootstrap-preset production` / `REDDB_BOOTSTRAP_PRESET=production`
which enables them unless `--no-auth` is set.

The first-boot presets are `simple` (default, creates nothing), `production`
(one policy-governed admin with an allow-all policy), `cloud` (a head admin
plus a customer admin), and `regulated` (no admin; installs audit/evidence
guardrails and enables query-audit infrastructure). `production` and `cloud`
auto-enable auth and the vault. Every preset is policy-first — see
[First Boot Contract](../deployment/first-boot.md#bootstrap-presets) for the
per-preset behavior and credential flags.

### Login on, but not required

With `--auth` and without `--require-auth`, anyone who can reach the server can
use every table without logging in. **Table and column permissions don't stop
them; only row policies and tenancy do.** A user who is refused something can
simply not log in. A server with private data needs `--require-auth`. The server
says this in its log at startup.

A request without a login has no role and no tenant: only row policies without
a `TO` role apply to it, and `CURRENT_TENANT()` is `NULL`. It can't:

- name a tenant, user or role with `SET TENANT` or `WITHIN TENANT`;
- write settings, or read or write secrets;
- do administrator work: users, grants, access policies, schemas, migrations,
  version control, forks, maintenance, `COPY FROM`, foreign servers and tables,
  AI models, backups, and the `/v1/ops/physical/` routes that change something,
  rebuilding an index included;
- create, change or drop a [stored function](../query/stored-functions.md) or a
  row policy;
- change, empty or drop a table that has
  [row policies or tenancy](rls.md#who-can-change-a-protected-table).

It can still create, change and drop other tables. It can also call `/tick` and
the `/serverless/` routes, over gRPC too, which start the server's normal
cleanup and show its state and file paths, but no rows. With `--require-auth`
they need a login.

## What the administrator of a tenant can't do

Some work reaches beyond one tenant. It needs a user with the `admin` role and
**no** tenant, whatever the access policies are:

- reading files of the host: `COPY FROM` and foreign servers;
- `APPLY MIGRATION`, `ROLLBACK MIGRATION`, version control and forks;
- the routes that work on the files of the server: checkpoints, snapshots,
  exports, retention, repair, index rebuilds and backups. A user without a
  tenant needs only the `write` role for these;
- downloading or deleting AI models on the server;
- `VACUUM`, `ANALYZE`, `SCRUB`, `EVENTS BACKFILL`, `CREATE SCHEMA` and
  `DROP SCHEMA`;
- the [settings](../getting-started/configuration.md) that only an admin may
  write, such as `backup.*` and `ai.*`.

## Bootstrap

On a new database, [create the first administrator](../api/cli.md#red-bootstrap)
before starting the server. Save the vault certificate and supply it when
opening the same file. [Log in](tokens.md#login) and verify the returned
identity before provisioning application accounts.

## Authorization model

RedDB's authorization is policy-driven. See [Policies](policies.md) for the
policy JSON reference and [Permissioning Handbook](permissions.md) for how
to model permissions across users, groups, tenants, collections, tables,
documents, KV, graphs, vectors, time-series, and queues.

Recommended reading path:

| If you need to... | Start with |
|---|---|
| Create users, service accounts, and groups | [Users, Groups, and Legacy Roles](rbac.md) |
| Understand policy JSON, conditions, evaluation, SQL, and HTTP API | [Policies](policies.md) |
| Design permissions across every RedDB data model | [Permissioning Handbook](permissions.md) |
| Copy a production pattern for tables, KV, graphs, vectors, queues, or tenants | [Permission Recipes](/guides/permissions-cookbook.md) |
| Filter rows, documents, graph entities, vectors, points, or messages | [Row Level Security](rls.md) |
| Build a SaaS-style tenant boundary | [Multi-Tenancy](multi-tenancy.md) |

### Legacy roles (fallback only)

These three roles still map every action when **no policies exist anywhere
in the cluster**. Define a single policy and the system commits to
deny-by-default — the table below stops applying. Plan migration to named
policies for any production deployment.

| Role | Read | Write | Admin |
|:-----|:-----|:------|:------|
| `read` | Yes | No | No |
| `write` | Yes | Yes | No |
| `admin` | Yes | Yes | Yes |

## Auth Methods

| Method | Header | Persistence |
|:-------|:-------|:------------|
| API Key | `Authorization: Bearer <key>` | Optional expiration (`expires_in_secs`) |
| Session Token | `Authorization: Bearer <token>` | Valid until `expires_at` or earlier invalidation |
| Client Certificate (mTLS) | TLS handshake | Per-connection |
| OAuth / OIDC JWT | `Authorization: Bearer <jwt>` | Token lifetime |
| SCRAM-SHA-256 | RedWire handshake / PG SASL | Per-connection |
| HMAC-signed request | `X-RedDB-Key-Id` + `-Timestamp` + `-Nonce` + `-Signature` | Per-request, ±5 min window, single-use nonce |

## Transport posture

Every authentication method above runs on top of an in-flight
encryption layer. The matrix below summarises which TLS / auth
surface each transport exposes; the canonical reference (with flags,
env vars, and reverse-proxy patterns) is
[Transport TLS](transport-tls.md).

| Transport | TLS termination | mTLS | OAuth-JWT | Bearer | SCRAM | HMAC-signed | Replay-resistant |
|-----------|-----------------|------|-----------|--------|-------|-------------|------------------|
| RedWire (`red://`, `reds://`)  | tokio-rustls + ALPN `redwire/1`  | no | programmatic auth path | yes | yes | no  | yes (SCRAM nonce) |
| HTTP (`http://`, `https://`)   | rustls in the HTTP server        | yes | programmatic auth path | yes | no  | yes | yes (HMAC ts skew) |
| gRPC                           | tonic `ServerTlsConfig`          | yes | programmatic auth path | yes | no | no | application-level |
| PG wire                        | per-protocol `SSLRequest` upgrade| yes | no  | no  | yes | no  | n/a |
| Embedded (`red:///path`)       | n/a (no socket)                  | n/a | n/a | n/a | n/a | n/a | n/a |

See [Transport TLS](transport-tls.md) for the full matrix, HTTP/RedWire CLI
flags, gRPC TLS env settings, `*_FILE` secret companions, mTLS deployment,
OAuth configuration, and reverse-proxy patterns.

### mTLS client certificates

Enable the cert authenticator via `AuthConfig.cert`. Two modes map
the certificate to a RedDB identity:

- **`CommonName`** — the subject's CN is looked up against the user
  registry
- **`SanRfc822Name`** — the certificate's `subjectAltName rfc822Name`
  extension is used as the username

Optional OID-to-role mapping lets custom X.509 extensions carry the
caller's RedDB role directly, avoiding a user-registry lookup.

### OAuth / OIDC

Enable the OAuth validator via `AuthConfig.oauth`. The validator
accepts a pluggable `JwtVerifier` closure so you pick the signing
algorithm and key source (JWKS, shared secret, HSM). Validates the
standard `iss`, `aud`, `exp`, and `nbf` claims and maps a claim
(default `preferred_username`) onto a RedDB identity. The same
validator path is used by HTTP, gRPC, and the RedWire handshake.

### SCRAM-SHA-256

Creating a password user also creates the SCRAM verifier. Changing or
resetting that password replaces it. Use the same password for SCRAM
on RedWire or a PostgreSQL listener configured for SCRAM. A verifier
does not enable SCRAM on the listener by itself.

See [password rotation](../operations/secrets.md#change-a-password) and
[SCRAM connections](tokens.md#scram-sha-256).

### HMAC-signed requests

Tamper-evident, replay-protected request signing for cross-org
webhooks and high-trust automation. Canonical string is
`{method}\n{path}\n{timestamp}\n{nonce}\n{sha256(body)}`, signed
with the shared secret minted at API-key creation. Nonces are
remembered server-side for the validity window (±5 min default).
Details: [`tokens.md`](tokens.md#hmac-signed-requests).

### Row-level security & tenancy

Per-row authorization on top of authentication:

- [Row Level Security](rls.md) — `CREATE POLICY` with USING
  predicates, ENABLE / DISABLE ROW LEVEL SECURITY
- [Multi-Tenancy](multi-tenancy.md) — `SET TENANT`, declarative
  `TENANT BY (col)`, auto-RLS

## Security Features

- **RBAC**: Role-based access control (admin, write, read)
- **API Keys**: Persistent tokens for service accounts
- **Session Tokens**: Time-limited tokens from login
- **mTLS**: Client certificate authentication (CN / SAN / OID roles)
- **OAuth / OIDC**: JWT bearer-token validation with pluggable verifier
- **SCRAM-SHA-256**: RFC 5802 challenge/response in RedWire + PG wire
- **HMAC-signed requests**: timestamped + nonce-protected request signatures
- **Row-Level Security**: Per-row predicates via CREATE POLICY
- **Multi-Tenancy**: Declarative `TENANT BY` + session tenant handle
- **Encrypted Vault / Secret values**: Auth secrets and `Secret` values use the vault/secret encryption pipeline when configured
- **At-rest posture**: Use infrastructure encryption to protect complete database files.
- **Password Hashing**: Secure password storage
- **`Secret` column type**: Transparent AES-256-GCM field-level encryption, keyed by the vault
- **`Password` column type**: argon2id hashing with `VERIFY_PASSWORD()` comparator
- **`_FILE` secrets convention**: every sensitive env var (`RED_ADMIN_TOKEN`, `RED_S3_SECRET_KEY`, `RED_BACKEND_HTTP_AUTH`, …) honours an `*_FILE` companion that wins over the inline value. Pairs with Kubernetes Secrets, Docker secrets, and systemd `LoadCredential`.
- **Live secret rotation via SIGHUP**: sending `SIGHUP` records a reload event and re-reads per-request `*_FILE` secrets on their next use. TLS listener certs are loaded at listener start; rotate those with a restart or rolling restart.
