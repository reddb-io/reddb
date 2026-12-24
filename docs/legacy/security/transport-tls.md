# Transport TLS

> Canonical reference for TLS posture across every RedDB transport.
> Pairs with [Vault](vault.md) (state at rest) and
> [Encryption at Rest](encryption.md) (data files at rest); this page
> is everything in flight.

## Why this doc

RedDB ships four transports — RedWire (TCP framed binary), HTTP/1.1
(REST + admin), gRPC, and embedded — and TLS works slightly
differently on each. The same cluster typically exposes three of them
in parallel, often on different ports, often behind different L4 / L7
load balancers, often with different cert lifecycles. This page is
the single source of truth on how to harden each, what env-vars and
flags exist, and which features (client certificates, bearer tokens, SCRAM)
are wired on each transport.

> [!IMPORTANT]
> Plaintext transports are for `localhost` and trusted lab networks
> only. Every production cluster MUST terminate TLS — either at the
> RedDB engine (using the flags below) or at a proxy in the same
> trust zone (nginx, Envoy, ALB; see [Reverse proxy patterns](#reverse-proxy-patterns)).

Quick navigation:

- [Posture matrix](#posture-matrix) — the one-glance comparison
- [CLI surface](#cli-surface) — flags and env vars per transport
- [Cert lifecycle](#cert-lifecycle) — issuance, rotation, file modes
- [Require client certificates](#require-client-certificates) — when and how
- [OAuth in your own Rust program](#oauth-in-your-own-rust-program) — not available in `red server`
- [Driver compatibility](#driver-compatibility) — TLS / JWT / mTLS support per language
- [Reverse proxy patterns](#reverse-proxy-patterns) — terminate at LB vs engine
- [Threat-model coverage](#threat-model-coverage) — what TLS does and doesn't defend
- [FAQ](#faq)

---

## Posture matrix

| Transport | TLS termination | Can require a client certificate | Bearer auth | SCRAM |
|-----------|-----------------|--------------------|-------------|-------|
| RedWire (`red://`, `reds://`)         | tokio-rustls + ALPN `redwire/1`              | no                                   | yes | yes |
| HTTP (`http://`, `https://`)          | rustls in the HTTP server                    | yes — optional `--http-tls-client-ca`| yes | no  |
| gRPC                                  | tonic `ServerTlsConfig`                      | yes — `REDDB_GRPC_TLS_CLIENT_CA`     | yes | no  |
| Embedded (`red:///path`)              | n/a (no network)                              | n/a                                  | n/a | n/a |

**Reading the matrix**

- "TLS termination" — where the certificate is presented and the
  TLS handshake completes. RedDB always supports terminating in-process;
  you may choose to terminate at a proxy and run RedDB with plaintext
  inside the trust zone.
- Client certificates are optional. With a client CA, the listener only accepts
  connections with a certificate from that CA. **Each request still needs a bearer
  token.** Without a client CA, the listener doesn't ask for a certificate.

---

## CLI surface

Every TLS-capable transport follows the same operational pattern, with one
surface difference: HTTP and RedWire expose CLI flags; gRPC TLS is configured
through env vars today.

1. A plaintext bind selects the non-TLS listener.
2. A TLS bind selects a parallel TLS-only listener.
3. Cert and key settings point at PEM files.
4. Optional client-CA settings enable mTLS on HTTP and gRPC.
5. Env settings support the `*_FILE` companion convention for
   Kubernetes/Docker secrets where the runtime reads the env variant.
6. Dev cert generation exists for HTTP, gRPC, and RedWire, but production
   deployments should mount explicit cert/key files.

You can run all three TLS-capable transports concurrently on
distinct ports — this is the recommended production posture.

### RedWire (shipped today)

```bash
red server \
  --wire-bind     0.0.0.0:5050 \
  --wire-tls-bind 0.0.0.0:5443 \
  --wire-tls-cert /run/secrets/wire.crt \
  --wire-tls-key  /run/secrets/wire.key
```

RedWire TLS is configured by CLI flags today:

| Flag | Purpose |
|---|---|
| `--wire-tls-bind` | TLS RedWire listener address |
| `--wire-tls-cert` | Path to cert PEM |
| `--wire-tls-key` | Path to key PEM |

> [!NOTE]
> Auto-generation kicks in when `--wire-tls-bind` is set but
> `--wire-tls-cert` and `--wire-tls-key` are both omitted. The
> generated cert is written next to the data path and reused on restart.
> The RedWire listener doesn't ask for a client certificate. Use HTTPS or gRPC when
> the server must verify one.

### HTTP

```bash
red server \
  --http-bind     0.0.0.0:5000 \
  --http-tls-bind 0.0.0.0:55555 \
  --http-tls-cert /run/secrets/http.crt \
  --http-tls-key  /run/secrets/http.key
```

With mTLS:

```bash
red server \
  --http-tls-bind      0.0.0.0:55555 \
  --http-tls-cert      /run/secrets/http.crt \
  --http-tls-key       /run/secrets/http.key \
  --http-tls-client-ca /run/secrets/clients-ca.pem
```

Flags and env companions:

| Setting | Purpose |
|---|---|
| `--http-tls-bind` / `REDDB_HTTP_TLS_BIND` | HTTPS listener address |
| `--http-tls-cert` / `REDDB_HTTP_TLS_CERT` | Path to cert PEM |
| `--http-tls-key` / `REDDB_HTTP_TLS_KEY` | Path to key PEM |
| `--http-tls-client-ca` / `REDDB_HTTP_TLS_CLIENT_CA` | Trusted client-CA bundle — enables mTLS |
| `RED_HTTP_TLS_DEV` | `1` to allow an auto-generated self-signed cert when cert/key are omitted |

#### Optional post-quantum key exchange

Build the pilot binary with `cargo build --locked --release --features
http-tls-pq --bin red`. Set `REDDB_HTTP_TLS_PROFILE` on a node with a native
HTTPS listener (`--http-tls-bind`).

| Profile | Versions and key exchange |
|---|---|
| Unset or `default` | Existing TLS 1.2 and 1.3 configuration and classical key exchange |
| `hybrid` | TLS 1.3 with standard `X25519MLKEM768` and classical TLS 1.3 groups for compatibility. Use a client that prefers the hybrid group to negotiate it. |
| `hybrid-required` | TLS 1.3 with `X25519MLKEM768` as the only permitted group |

Both hybrid profiles retain the configured certificate chain, client CA
requirements, and HTTP/2 and HTTP/1.1 support. The hybrid group from
[RFC 10024](https://www.rfc-editor.org/rfc/rfc10024.html) protects key exchange. Certificate authentication still uses the algorithms in the
configured chain. An unknown profile, a binary built without support, or
an HTTPS listener that cannot bind prevents startup for the hybrid
profiles. Roll back by removing the setting and restarting.

This setting applies to native HTTPS. Configure TLS separately on any
proxy that terminates the client connection. Plain HTTP binds are
independent, so keep any plaintext listener confined to the intended
trusted network.

### gRPC

```bash
REDDB_GRPC_TLS_BIND=0.0.0.0:55555 \
REDDB_GRPC_TLS_CERT=/run/secrets/grpc.crt \
REDDB_GRPC_TLS_KEY=/run/secrets/grpc.key \
red server --grpc --grpc-bind 0.0.0.0:55055
```

With mTLS:

```bash
REDDB_GRPC_TLS_BIND=0.0.0.0:55555 \
REDDB_GRPC_TLS_CERT=/run/secrets/grpc.crt \
REDDB_GRPC_TLS_KEY=/run/secrets/grpc.key \
REDDB_GRPC_TLS_CLIENT_CA=/run/secrets/clients-ca.pem \
red server --grpc --grpc-bind 0.0.0.0:55055
```

Env settings:

| Variable | Purpose |
|---|---|
| `REDDB_GRPC_TLS_BIND` | TLS gRPC listener address |
| `REDDB_GRPC_TLS_CERT` | Path to cert PEM |
| `REDDB_GRPC_TLS_KEY` | Path to key PEM |
| `REDDB_GRPC_TLS_CLIENT_CA` | Trusted client-CA bundle — enables mTLS |
| `RED_GRPC_TLS_DEV` | `1` to allow an auto-generated self-signed cert when cert/key are omitted |

### Run all three TLS transports together

```bash
red server \
  --vault --require-auth \
  --path /var/lib/reddb/data.rdb \
  --http-tls-bind 0.0.0.0:55555 --http-tls-cert /etc/reddb/http.crt --http-tls-key /etc/reddb/http.key \
  --wire-tls-bind 0.0.0.0:5443  --wire-tls-cert /etc/reddb/wire.crt --wire-tls-key /etc/reddb/wire.key
```

Set gRPC TLS env vars alongside that command when exposing gRPCS:

```bash
export REDDB_GRPC_TLS_BIND=0.0.0.0:55555
export REDDB_GRPC_TLS_CERT=/etc/reddb/grpc.crt
export REDDB_GRPC_TLS_KEY=/etc/reddb/grpc.key
```

You usually want a wildcard or SAN-multi cert that covers all three
hostnames, so a single PEM pair fits all three flags.

### Embedded mode

Embedded mode (`red:///path/to/data.rdb`, the JS / Rust / Python
PyO3 drivers) doesn't use TLS — there's no socket. The driver speaks
to the engine via stdio JSON-RPC inside the same process tree. Trust
boundary is the OS process, so confidentiality is delegated to the
filesystem (LUKS, KMS-backed volumes, vault for the seal cert).

---

## Cert lifecycle

### Where certs come from

| Source                | When to use                                       |
|-----------------------|---------------------------------------------------|
| **cert-manager (K8s)**| Default for any cluster — automatic renewal       |
| **Let's Encrypt** (certbot) | Public hostname, no Kubernetes                    |
| **Internal CA** (step-ca, Vault PKI) | Private clusters, mesh, banking compliance |
| **AWS ACM**           | Termination at ALB / NLB only — RedDB sees plaintext from the trust zone |
| **Cloudflare**        | Edge termination only — RedDB sees plaintext     |

> [!NOTE]
> ACM-issued certs cannot be exported in PEM form — they only attach to
> AWS load balancers. If you need TLS to terminate inside the RedDB
> engine on AWS, use ACM Private CA (PCA) and issue exportable certs,
> or use cert-manager + Let's Encrypt.

### File conventions

For Kubernetes Secrets and Docker secrets, mount each cert as three
sibling files under `/run/secrets/<name>/` or `/etc/reddb/<name>/`:

```
/run/secrets/http/
  ├── tls.crt          0444   server certificate (chain OK)
  ├── tls.key          0400   private key (only the engine UID can read)
  └── ca.crt           0444   trusted client-CA bundle (mTLS only)
```

| File          | Mode  | Owner          | Notes                                     |
|---------------|-------|----------------|-------------------------------------------|
| `*.crt`       | 0444  | reddb:reddb    | Public — readable by anyone in the pod    |
| `*.key`       | 0400  | reddb:reddb    | Private — engine UID only, never world-readable |
| `*.ca`        | 0444  | reddb:reddb    | Public — pinned issuer for client certs   |

For auto-generated development certificates, keep the data directory
private. On Unix, RedDB creates the TLS key with mode `0600` and refuses to
reuse a key accessible to group or other users. If an existing key was
exposed, replace the development certificate and key and update any client
pins. On Windows, restrict the directory ACL to the service account and
administrators before generating keys, since the files inherit that ACL.

### Rotation

The recommended pattern uses an external secret manager that renews the cert
in place, then performs a rolling restart of RedDB listeners:

```bash
# After cert-manager has rewritten the secret in /run/secrets/...
systemctl restart reddb
```

or, in Kubernetes, roll the deployment and let readiness checks drain old pods.

The server loads certificates and keys only when it starts. `SIGHUP` doesn't load
them again, so every new certificate needs a restart or a rolling restart.

### Validity windows

| Cert type      | Recommended validity | Renewal trigger        |
|----------------|----------------------|------------------------|
| Server cert    | 90 days              | 30 days before expiry  |
| Client cert    | 30 days              | 7 days before expiry   |
| Internal CA    | 10 years             | Manual, every 5 years  |
| Self-signed dev| 365 days             | Re-generated each boot |

Expired server certs cause handshake failure (`certificate has expired`
or `unknown issuer`); clients reconnect cleanly after rotation.

---

## Require client certificates

With a client CA, both sides present a certificate and verify the other one (mTLS). A
client without a certificate from your CA can't open a connection.

**The certificate isn't a login.** The server doesn't compare its name with your users, so
each request still needs an [API key or a session token](tokens.md).

### When to use it

- **Networks that you don't trust** — only your own services can connect.
- **Service mesh** (Istio, Linkerd, Consul Connect) — mesh issues
  short-lived per-pod certs; RedDB is just another peer.
- **Traffic between networks or accounts** — the server refuses clients that your CA
  didn't approve.

### Provisioning client certs

| Approach          | How it works                                            |
|-------------------|---------------------------------------------------------|
| **SPIFFE / SPIRE**| Workload identity API; per-workload SVIDs auto-rotated  |
| **Istio**         | Sidecar receives a cert from `istiod` every ~24h        |
| **Manual CA**     | One CA → one cert per service; rotate on a calendar     |
| **Vault PKI**     | Vault is the CA; clients fetch certs via `vault read pki/issue/...` |

### Verifying server certs from the client side

Clients verify the server's cert in three ways:

1. **System root store** — default; works when the server cert is
   signed by a public CA (Let's Encrypt, ACM, DigiCert).
2. **Pinned CA bundle** — `--ca` (RedWire URL) / `tls.ca` (driver
   options) points at a custom CA bundle. Required for internal CAs.
3. **SHA-256 fingerprint pinning** — pin the expected cert fingerprint
   directly. Useful in dev with self-signed certs and in air-gapped
   environments.

```js
// JS driver: pinned CA + servername
const db = await connect('reds://reddb.example.com:5443', {
  tls: {
    ca: fs.readFileSync('/etc/reddb/ca.pem'),
    cert: fs.readFileSync('/etc/reddb/client.pem'),
    key: fs.readFileSync('/etc/reddb/client.key'),
    servername: 'reddb.example.com',
    rejectUnauthorized: true,                 // default — never disable in prod
  },
})
```

> [!NOTE]
> Client-side SHA-256 fingerprint pinning for HTTP and gRPC is on the roadmap
> but not in v1.0. Track in [v1.0 gate](../release/v1.0-gate.md) and the
> [Reference Features matrix](../reference/features.md).

### Trust flow

```mermaid
sequenceDiagram
  participant Client
  participant Engine as RedDB engine (rustls)
  participant CA as Internal CA / SPIRE

  CA->>Client: issue client.crt + client.key (short-lived)
  CA->>Engine: issue server.crt + server.key
  Note over Client,Engine: TLS handshake with mTLS
  Client->>Engine: ClientHello (ALPN: h2 or http/1.1)
  Engine->>Client: ServerHello + server.crt (verified against system roots OR --ca)
  Engine->>Client: CertificateRequest (mTLS)
  Client->>Engine: client.crt
  Engine->>Engine: verify chain against --*-tls-client-ca
  Engine-->>Client: handshake complete
  Client->>Engine: request with a bearer token (gRPC / HTTPS)
```

---

## OAuth in your own Rust program

`red server` has no option, variable or configuration entry for OAuth. Use
[API keys or users with passwords](tokens.md).

A Rust program that embeds the server can accept tokens of an identity provider:

1. Create an `OAuthValidator` with `OAuthValidator::with_verifier`. You supply the
   configuration and the function that verifies the signature.
2. Load the public keys of your provider, and pass them with `set_jwks`. The server
   doesn't download them from `jwks_url`, so repeat this when the provider changes its
   keys.
3. Give the validator to the runtime with `set_oauth_validator`, and to a gRPC server with
   `with_oauth_validator`.

A token is accepted only when:

- `iss` is the same as `OAuthConfig.issuer`
- `aud` contains `OAuthConfig.audience`
- `exp` is in the future and `nbf` is in the past
- your function accepts the signature for the key with the same `kid` and `alg`

The fields are described in
[`oauth.rs`](../../../crates/reddb-server/src/auth/oauth.rs).

---

## Driver compatibility

These are the abilities of the drivers. What the server accepts is in the
[posture matrix](#posture-matrix).

| Driver                     | TLS         | mTLS | OAuth-JWT | Notes                                                                          |
|----------------------------|-------------|------|-----------|--------------------------------------------------------------------------------|
| `crates/reddb-client`      | yes         | yes  | yes       | tokio-rustls; full ALPN support                                                |
| `drivers/js` (Node, Bun)   | yes         | yes  | yes       | Native `node:tls`; ALPN fully supported                                        |
| `drivers/bun`              | yes         | yes  | yes       | Same engine as `drivers/js`                                                    |
| `drivers/python-asyncio`   | yes         | yes  | yes       | `asyncio + ssl`                                                                |
| `drivers/python` (PyO3)    | yes         | yes  | yes       | TLS via embedded engine bridge                                                 |
| `drivers/go`               | yes         | yes  | yes       | `crypto/tls`                                                                   |
| `drivers/java`             | yes         | yes  | yes       | JSSE + Bouncy Castle                                                           |
| `drivers/kotlin`           | yes (partial) | yes | yes       | ktor 2.3.12: ALPN works on JDK 11+, falls back to no-ALPN on 8                 |
| `drivers/cpp`              | yes         | yes  | yes       | OpenSSL 1.1.1+ / 3.0+                                                          |
| `drivers/dotnet`           | yes         | yes  | yes       | `SslStream`                                                                    |
| `drivers/php`              | yes         | yes  | yes       | `stream_socket_client` + `streamcontext`                                        |
| `drivers/zig`              | yes (partial) | no  | partial   | Zig 0.14.1 client TLS works without ALPN; custom CA and mTLS remain planned     |
| `drivers/dart`             | yes         | yes  | yes       | `dart:io` `SecureSocket`                                                       |

> [!NOTE]
> Where ALPN support is partial, the driver still works against the
> engine on `https://` and `reds://` — it just cannot negotiate
> protocol upgrades inside a single port. Stick to one explicit
> `proto=` per URL when targeting partial drivers.

---

## Reverse proxy patterns

You have two choices: terminate TLS at a proxy in the same trust zone
(simpler ops, single cert), or terminate at the engine (one less hop,
mTLS to the engine). Both are supported.

### Terminate at the proxy (recommended for single-tenant clusters)

```
   public DNS                  trust zone
┌──────────────┐            ┌──────────────┐
│ TLS-aware LB │ HTTPS/H2   │  RedDB engine│  HTTP
│ (ALB / nginx │ ───TLS───▶ │  HTTP / gRPC │  on plaintext
│  / Envoy)    │            │  ports       │  ports
└──────────────┘            └──────────────┘
```

The proxy holds the cert. RedDB binds plaintext on a private interface.
Clients always speak TLS, and the trust zone (VPC, namespace) is the
authentication boundary for plaintext.

### Terminate at the engine (recommended for zero-trust + mTLS)

```
   public DNS                  trust zone
┌──────────────┐            ┌──────────────┐
│ L4 LB (NLB)  │ TCP        │  RedDB engine│  HTTPS
│              │ ──passthrough── ▶          │  gRPCS
│              │            │  reds://     │  reds://
└──────────────┘            └──────────────┘
```

L4 forwards TCP to the engine, which terminates TLS itself. Required
for mTLS (the LB doesn't see the client cert in L7 mode unless you
re-encrypt). Uses `--http-tls-bind`, `--wire-tls-bind`, or
`REDDB_GRPC_TLS_BIND`.

### nginx — HTTP + gRPC

```nginx
server {
  listen 443 ssl http2;
  server_name reddb.example.com;

  ssl_certificate     /etc/letsencrypt/live/reddb.example.com/fullchain.pem;
  ssl_certificate_key /etc/letsencrypt/live/reddb.example.com/privkey.pem;
  ssl_protocols       TLSv1.2 TLSv1.3;
  ssl_prefer_server_ciphers off;

  # HTTP REST API
  location / {
    proxy_pass         http://127.0.0.1:5000;
    proxy_http_version 1.1;
    proxy_set_header   Host              $host;
    proxy_set_header   X-Forwarded-For   $proxy_add_x_forwarded_for;
    proxy_set_header   X-Forwarded-Proto $scheme;
  }

  # gRPC
  location /reddb.v1. {
    grpc_pass          grpc://127.0.0.1:55055;
    grpc_set_header    Host $host;
  }
}
```

### Traefik — IngressRoute (Kubernetes)

```yaml
apiVersion: traefik.io/v1alpha1
kind: IngressRoute
metadata:
  name: reddb
spec:
  entryPoints: [websecure]
  routes:
    - match: Host(`reddb.example.com`)
      kind: Rule
      services:
        - name: reddb-http
          port: 5000
    - match: Host(`reddb.example.com`) && PathPrefix(`/reddb.v1.`)
      kind: Rule
      services:
        - name: reddb-grpc
          port: 55055
          scheme: h2c            # gRPC needs HTTP/2 cleartext to upstream
  tls:
    secretName: reddb-tls
```

### AWS ALB vs NLB

| Use case                                  | Pick |
|-------------------------------------------|------|
| HTTP only, ACM cert, L7 routing rules     | ALB  |
| HTTP + gRPC + mTLS at engine              | NLB  |
| RedWire (`reds://`) — non-HTTP            | NLB  |
| You want WAF / OIDC at the edge           | ALB  |

> [!IMPORTANT]
> ALB does **not** transparently forward client certificates — if you
> need mTLS to the engine, use NLB in pass-through (TCP) mode and let
> the engine terminate.

---

## Threat-model coverage

| Threat                              | Defence                                                    |
|-------------------------------------|------------------------------------------------------------|
| Eavesdropping on the wire           | TLS 1.2+ ciphers (rustls defaults; AEAD-only)              |
| Active MITM                         | Server cert validation (system roots or pinned `--ca`)     |
| Downgrade to plaintext              | rustls rejects pre-TLS-1.2; never accepts SSLv3 / TLS 1.0  |
| Cipher downgrade                    | rustls supports TLS 1.3 + secure TLS 1.2 suites only       |
| SNI-based routing failures          | SNI required for HTTPS; optional but supported on RedWire  |
| 0-RTT replay                        | 0-RTT not enabled (rustls server config opts out)          |
| Renegotiation attacks               | TLS 1.3 has no renegotiation; TLS 1.2 uses RFC 5746 secure renegotiation |
| Stolen API key                      | TLS confidentiality + short-lived session tokens + audit   |
| Replayed HTTP request               | TLS confidentiality |
| Compromised CA in chain             | Pinned `*-tls-client-ca` for mTLS; SHA-256 pinning roadmap |

> [!NOTE]
> TLS terminates at the engine or the proxy — it does not protect
> against compromised credentials or compromised hosts. Pair TLS
> with **at-rest encryption** ([encryption.md](encryption.md)),
> **vault sealing** ([vault.md](vault.md)), and **audit logging**
> ([logging.md](../operations/logging.md#21-audit-log-operator-grade-events)) for defense in depth.

---

## FAQ

### Can I run all four transports on TLS simultaneously?

Yes. They listen on independent ports and don't share state in the TLS
config. The recommended posture is HTTP + gRPC + RedWire all on TLS;
embedded mode has no socket and is exempt.

### Do I need a separate cert for each transport?

Usually no. A single cert that covers your hostname (CN or SAN) works
for all three TLS listeners. A wildcard cert (`*.reddb.example.com`)
or a SAN-multi cert (`reddb.example.com,api.reddb.example.com`) lets
you split DNS per transport later without re-issuing.

### What happens if a cert expires?

The TLS handshake fails closed: clients see
`certificate has expired` (or, for self-signed, `unknown issuer`),
and the connection drops before the application protocol starts. No
data leaks. Once you rotate the cert and restart the listener, clients
reconnect transparently. Set up cert-manager renewal at 30-days-out to avoid
surprises.

### Can I use ACM / Cloudflare?

Yes — but they terminate at the edge. RedDB sees plaintext from the
trust zone. This is fine for HTTP + gRPC; it does NOT work for RedWire
(`reds://`) because most edge providers don't proxy arbitrary TCP. For
`reds://`, use NLB pass-through to a RedDB-terminated TLS port.

### Can I disable TLS verification on the client side?

The drivers expose `rejectUnauthorized: false` (JS) /
`tls.danger_accept_invalid_certs(true)` (Rust) for **dev only**. Never
ship that flag to production. If you need to trust a self-signed
internal cert, pin the CA bundle (`--ca`) or the SHA-256 fingerprint
instead.

### What about HTTP/3 (QUIC)?

Not supported in v1.0. HTTP/2 over TLS 1.3 covers the same use cases
for now. HTTP/3 is on the [v1.1 roadmap](../release/v1.0-gate.md).

### What about TLS for the PostgreSQL wire?

The PG wire listener supports SSL request negotiation per the PG
protocol — clients send the `SSLRequest` packet, server responds `S` to
upgrade. Configure with the same `--wire-tls-cert` / `--wire-tls-key`
flags. SCRAM-SHA-256 inside
TLS gives both confidentiality and replay-resistant auth on a single
port. See [postgres-wire.md](../api/postgres-wire.md).

### How do I generate a dev cert manually?

`mkcert` is the easiest path:

```bash
mkcert -install
mkcert reddb.local localhost 127.0.0.1 ::1
# produces reddb.local.pem and reddb.local-key.pem
red server \
  --http-tls-bind 0.0.0.0:55555 \
  --http-tls-cert ./reddb.local.pem \
  --http-tls-key  ./reddb.local-key.pem
```

Or use `RED_HTTP_TLS_DEV=1` to let the engine generate one and print
the fingerprint to stderr — copy that into your driver's `tls.pin`.

### How do I rotate a leaked private key right now?

1. Stop accepting connections on the affected port (drain the LB or
   set the engine's `*-tls-bind` to a closed address).
2. Issue a new cert + key from your CA.
3. Replace `*.crt` and `*.key` on disk.
4. Restart the server. Until then, it keeps using the old key.
5. Audit-log and rotate any bearer tokens that traversed the
   compromised window — a leaked key implies a leaked session.

See the [vault incident playbook](vault.md#13-recovery-from-a-lost-or-leaked-certificate) for the
full recovery flow.

---

## See also

- [Policies](policies.md) — policies cover authorization; TLS covers transport.
- [Vault (Certificate Seal)](vault.md) — auth state encryption at rest
- [Encryption at Rest](encryption.md) — pager-level + infrastructure encryption
- [Auth & Security Overview](overview.md) — RBAC, roles and login methods
- [API Keys & Tokens](tokens.md) — bearer tokens, SCRAM and client certificates
- [Connection Strings](../clients/connection-strings.md) — `https://`, `grpcs://`, `reds://` URL syntax
- [Secret Inventory](../operations/secrets.md) — every secret in the stack, rotation matrix
- [Operator Runbook](../operations/runbook.md) — day-2 operations
- [PostgreSQL Wire](../api/postgres-wire.md) — `SSLRequest` upgrade and SCRAM
- [v1.0 Gate](../release/v1.0-gate.md) — what's wired, what's roadmap
