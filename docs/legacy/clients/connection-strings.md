# RedDB Connection Strings

Single URL covers every transport. The driver parses, picks the
right adapter, and falls back when needed. mTLS is wired through
the URL or via the `options.tls` object.

## Transports — quick matrix

| URL                                                                     | Transport          | Wire shape                  | Auth path                |
|-------------------------------------------------------------------------|--------------------|-----------------------------|--------------------------|
| `red://`                                                                | embedded           | spawn → stdio JSON-RPC      | n/a (process privileges) |
| `red://:memory` / `red://:memory:`                                      | embedded           | spawn → stdio JSON-RPC      | n/a                      |
| `red:///path/to/data.rdb`                                               | embedded persistent| spawn → stdio JSON-RPC      | n/a                      |
| `red://host:5000?proto=http` / `http://host:5000`                       | HTTP/1.1           | fetch() → REST              | bearer / basic / login   |
| `red://host:55555?proto=https` / `https://host:55555`                     | HTTPS              | fetch() → REST + TLS        | bearer / basic / login / OAuth-JWT |
| `red://host:55055?proto=grpc` / `grpc://host:55055`                     | gRPC plain         | HTTP/2 framed protobuf      | bearer / OAuth-JWT       |
| `red://host:55555?proto=grpcs` / `grpcs://host:55555`                   | gRPC + TLS         | HTTP/2 + TLS                | bearer / mTLS / OAuth-JWT |
| `red://host:5050` / `red://host:5050` / `grpc://host:5050`          | RedWire plain      | TCP framed binary           | bearer / anonymous       |
| `reds://host:5443` / `red://host:5443?proto=redwires`                | RedWire + TLS      | TLS-wrapped framed binary   | bearer / mTLS            |
| `ws://host` / `red+ws://host`                                        | RedWire WebSocket  | WS binary frames            | bearer / anonymous       |
| `wss://host` / `red+wss://host`                                      | RedWire WebSocket + TLS | WSS binary frames       | bearer / login           |
| `red://host:5443?tls=true&cert=/c.pem&key=/k.pem&ca=/ca.pem`             | RedWire + mTLS     | TLS + client cert           | mTLS (CN→user) + bearer  |
| `red://host:5432?proto=pg`                                              | PostgreSQL wire    | PG F+B v3 (via psql / node-pg) | SCRAM or password   |

PostgreSQL clients connect directly to the PG listener with a URI such as
`postgres://alice@localhost:5432/reddb?sslmode=verify-full`. See the
[PG listener guide](../api/postgres-wire.md) for TLS and channel binding.

## Examples

### Embedded (in-memory or file)

```js
import { connect } from '@reddb-io/sdk'
const a = await connect('red://')                      // memory, ephemeral
const b = await connect('red://:memory:')              // SQLite-style alias
const c = await connect('red:///var/lib/db.rdb')       // persistent
```

### HTTP / HTTPS

```js
const db = await connect('https://reddb.example.com:55555', {
  auth: { username: 'admin', password: 'secret' },     // → /auth/login
})
// Or bearer:
const db = await connect('https://reddb.example.com:55555', {
  auth: { token: 'sk-abc' },
})
```

### RedWire (binary TCP)

```js
const db = await connect('red://reddb.example.com:5050', {
  auth: { token: 'sk-abc' },                            // bearer
})
// Or anonymous (server has auth.enabled=false):
const db = await connect('red://reddb.example.com:5050')
```

### RedWire over WebSocket (browser)

Browsers cannot open raw TCP sockets, so browser bundles use RedWire over a
binary WebSocket. Use `wss://` for production browser clients; `ws://` is for
plaintext local development origins.

```js
import { connect } from '@reddb-io/client/browser'

const db = await connect('wss://reddb.example.com', {
  auth: { token: 'sk-abc' },
})
```

`wss://reddb.example.com` is equivalent to `red+wss://reddb.example.com` and
upgrades to `/redwire` internally. The plaintext aliases are `ws://host` and
`red+ws://host`.

### RedWire + mTLS (production)

URL form (paths read from disk):
```js
const db = await connect(
  'reds://reddb.example.com:5050'
  + '?cert=/etc/reddb/client.pem'
  + '&key=/etc/reddb/client.key'
  + '&ca=/etc/reddb/ca.pem',
)
```

Programmatic form (PEM strings or file paths):
```js
const db = await connect('reds://reddb.example.com:5050', {
  tls: {
    ca: pemCaBuffer,
    cert: pemClientCert,
    key: pemClientKey,
    servername: 'reddb.example.com',
    rejectUnauthorized: true,                          // default
  },
})
```

### gRPC + TLS (`grpcs://`)

```js
const db = await connect('grpcs://reddb.example.com:55555', {
  auth: { token: 'sk-abc' },
  tls: {
    ca: fs.readFileSync('/etc/reddb/ca.pem'),       // pinned internal CA
    servername: 'reddb.example.com',
    rejectUnauthorized: true,
  },
})
```

Add `cert` / `key` for mTLS:

```js
const db = await connect('grpcs://reddb.example.com:55555', {
  tls: {
    ca:   fs.readFileSync('/etc/reddb/ca.pem'),
    cert: fs.readFileSync('/etc/reddb/client.pem'),
    key:  fs.readFileSync('/etc/reddb/client.key'),
  },
})
```

Server side (Agent B in this round):

```bash
red server \
  --grpc-tls-bind      0.0.0.0:55555 \
  --grpc-tls-cert      /run/secrets/grpc.crt \
  --grpc-tls-key       /run/secrets/grpc.key \
  --grpc-tls-client-ca /run/secrets/clients-ca.pem    # optional, enables mTLS
```

Full flag / env-var reference:
[`docs/security/transport-tls.md`](../security/transport-tls.md#grpc-agent-b-this-round).

### Topology discovery (primary + read replicas)

The JS/TS remote client and Rust `Reddb::connect` discover protocol-specific
membership and route reads over RedWire, gRPC, HTTP, and WebSocket, including
their TLS variants. See [Topology discovery and replica routing](./topology-routing.md)
for server address configuration, authentication, refresh, and consistency.

The Rust gRPC URI also accepts explicit bootstrap hosts:

The `reddb-io-client` Rust driver accepts a comma-separated host list
in the URI authority. The first entry is the primary; subsequent
entries are read replicas. Writes and arbitrary `query()` calls always go to
the primary. Replica routing is opt-in through `query_with_options`, because
RedDB has effectful statements that a client cannot safely classify from their
first SQL keyword.

```rust
// Rust — built into `reddb_client::Reddb::connect` under `--features grpc`.
use reddb_client::QueryOptions;

let db = Reddb::connect(
    "grpc://primary.svc:55055,replica1.svc:55055,replica2.svc:55055",
).await?;

db.insert("users", &payload).await?; // → primary
db.query("SELECT * FROM users").await?; // → primary (safe default)
db.query_with_options(
    "SELECT * FROM users",
    QueryOptions::local(),
).await?; // → health-aware replica selection
```

Each entry can carry its own `:port`. Entries without a port inherit
the scheme default (`grpc://` → 55055, `red://` → 5050). At least one
host is required.

To force every operation back onto the primary (debugging, strict
read-your-own-writes), append `?route=primary`:

```rust
let strict = Reddb::connect(
    "grpc://primary.svc,replica1.svc,replica2.svc?route=primary",
).await?;
```

The router observes endpoint latency and failures. Strong, causal, bounded
staleness, and local reads must be requested explicitly; a transport that
cannot enforce the option fails closed instead of silently weakening it.

### gRPC (legacy bridge — explicit opt-out)

The `grpc://` scheme uses native gRPC. To explicitly select the legacy
stdio→gRPC bridge in the Node client:

```js
const db = await connect('grpc://reddb.example.com:5051?proto=spawn-grpc')
```

## URL parameters reference

| Param                | Values                  | Notes |
|----------------------|-------------------------|-------|
| `proto`              | `red` (default), `redwires`, `grpc`, `grpcs`, `http`, `https`, `pg`, `spawn-grpc` | Picks transport |
| `tls`                | `true` / `1` / `false`  | Force-on TLS for `red://` |
| `cert`               | path or PEM             | Client certificate (mTLS) |
| `key`                | path or PEM             | Client private key (mTLS) |
| `ca`                 | path or PEM             | Trusted CA bundle |
| `servername`         | hostname                | SNI override |
| `rejectUnauthorized` | `true` / `false`        | Skip server cert verify (dev only) |
| `token`              | string                  | Bearer / API-key token |
| `apiKey`             | string                  | Alias for `token` |
| `loginUrl`           | absolute URL            | Override `/auth/login` for username/password flow |

## Server-side requirements

| Transport | Engine listener           | Wired in `service_cli` |
|-----------|----------------------------|------------------------|
| HTTP / HTTPS | `start_http_server`     | yes                   |
| gRPC      | `start_grpc_server`        | yes                   |
| RedWire plain    | `spawn_wire_listeners`              | yes |
| RedWire + TLS    | `start_wire_tls_listener`           | yes when TLS configured |
| PG wire   | `start_pg_wire_listener`   | yes                   |

## Auth methods supported

| Method         | HTTP | gRPC (Bearer) | RedWire    | PG wire |
|----------------|------|---------------|------------|---------|
| Username + password (login → token) | ✅ | ✅ via `/auth/login` then bearer | ✅ same path | ❌ |
| Bearer token / API key             | ✅ | ✅            | ✅         | ❌ |
| mTLS client cert                   | ✅ via TLS | n/a    | ✅         | ✅ |
| OAuth / OIDC JWT                   | ✅ | ✅            | ✅         | ❌ |
| SCRAM-SHA-256                      | ❌ | ❌            | ✅         | ✅ |
| HMAC-signed request                | ✅ | ✅            | ✅         | ❌ |
| SQL-cleartext                      | ❌ | ❌            | ❌         | ✅ |
| Anonymous (auth disabled)          | ✅ | ✅            | ✅         | ✅ |

The RedWire handshake advertises supported methods inline in the
server `Hello` frame, so the driver picks the strongest method
without an extra probe round-trip. SCRAM-SHA-256 follows RFC 5802
(client-first → server-first → client-final → server-final);
OAuth/JWT validates via the server's pluggable `JwtVerifier`.

## Reference drivers

| Driver | Transports landed | Auth methods |
|--------|--------------------|--------------|
| `@reddb-io/sdk` (JS / TS) — `drivers/js` | embedded, HTTP, HTTPS, RedWire (TCP / TLS / mTLS), PG wire | bearer, login, mTLS, OAuth/JWT, SCRAM (via RedWire) |
| `reddb-io-client` (Rust) — `crates/reddb-client` | embedded, HTTP, HTTPS, RedWire (TCP / TLS / mTLS), PG wire | bearer, login, mTLS, OAuth/JWT, SCRAM (via RedWire) |
| `reddb` (Python) — `drivers/python` | embedded (PyO3), HTTP | bearer, login |

The JS and Rust drivers share the **6-transport matrix** (embedded,
HTTP, HTTPS, RedWire-TCP, RedWire-TLS, RedWire-mTLS) plus a PG-wire
fallback. The Python driver exposes the embedded engine and HTTP
adapter only — RedWire bindings live behind the `redwire` extra.

## See also

- `.red/adr/0001-redwire-tcp-protocol.md` — wire protocol spec
- `docs/clients/wire-protocol-comparison.md` — vs Postgres / Mongo
- `docs/clients/sdk-compatibility.md` — driver feature matrix
- `docs/security/overview.md` — server-side auth config
- `docs/security/tokens.md` — bearer / SCRAM / OAuth / HMAC token reference
- `docs/security/transport-tls.md` — full TLS posture for `https://`, `grpcs://`, `reds://`: server flags, env vars, mTLS, OAuth/JWT, reverse-proxy patterns
