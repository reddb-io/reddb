# reddb-kotlin

Coroutine-first Kotlin/JVM driver for [RedDB](https://github.com/reddb-io/reddb). Speaks the
same RedWire binary protocol and HTTP REST API as the Rust / Go / Java / JS
drivers shipped in this repo.

## Highlights

- **Suspend-fun-first.** Every operation is a `suspend fun`; uses
  `kotlinx-coroutines-core` and `Dispatchers.IO` for non-blocking I/O.
- **Two transports under one `connect()`** — picks RedWire-over-TCP/TLS or
  HTTP/HTTPS automatically from the URL scheme.
- **One conn = one socket.** Concurrent calls serialise through a `Mutex`
  so a single connection always reads exactly one response per request.
- **SCRAM-SHA-256, bearer, anonymous** auth methods; auto-login over HTTP
  when credentials are supplied.

## Install

This package is not published yet. Use the source: clone the repository next to your project,

```bash
git clone --depth 1 https://github.com/reddb-io/reddb.git ../reddb
```

include the driver in `settings.gradle.kts`:

```kotlin
includeBuild("../reddb/drivers/kotlin")
```

and add it in `build.gradle.kts`:

```kotlin
dependencies {
    implementation("dev.reddb:reddb-kotlin")
}
```

Gradle then builds the driver together with your project. The build needs JDK 17.

## Usage

```kotlin
import dev.reddb.connect
import dev.reddb.Options
import kotlinx.coroutines.runBlocking

fun main() = runBlocking {
    connect("red://localhost:5050").use { conn ->
        conn.ping()
        conn.insert("users", mapOf("name" to "alice", "age" to 30))
        val rows = conn.query(
            "SELECT * FROM users WHERE age = \$1 AND name = \$2",
            30,
            "alice",
        )
        println(String(rows))
    }
}
```

With credentials:

```kotlin
connect(
    "red://example.com:5050",
    Options(username = "alice", password = "hunter2"),
)
```

HTTP transport with bearer token:

```kotlin
connect("https://reddb.example.com:5050?token=tok-abc")
```

### Android document picker

When a user chooses a folder with `ACTION_OPEN_DOCUMENT_TREE`, persist the granted
read/write access with `takePersistableUriPermission`. Use `ContentResolver` to
copy the selected folder's `.rdb` document into a new file under `context.filesDir`.
Open that local copy with `connect(Uri.fromFile(localFile).toString())`.

To save a snapshot in the chosen folder, close the database first, create a new
document in the tree, and copy the closed file to its output stream. The app can
reopen the saved document using the persisted grant after a restart.
See the [Android document picker guide](https://developer.android.com/training/data-storage/shared/documents-files).

## Parameterized queries

`query(sql, vararg params)` binds positional `$N` placeholders. The
original `query(sql)` call is unchanged, and empty params keep using the
legacy RedWire `Query` frame.

```kotlin
val hits = conn.query(
    "SEARCH SIMILAR \$1 COLLECTION docs LIMIT \$2",
    floatArrayOf(0.1f, 0.2f, 0.3f),
    5,
)

val prepared = conn.prepare("SELECT * FROM users WHERE id = \$1")
    .bind(42)
    .query()
```

Native Kotlin/JVM mapping:

| Kotlin/JVM type | RedDB value |
| --- | --- |
| `null` | `Null` |
| `Boolean` | `Bool` |
| `Byte`, `Short`, `Int`, `Long` | `Int` |
| `Float`, `Double` | `Float` |
| `String` | `Text` |
| `ByteArray` | `Bytes` |
| `FloatArray`, `List<Float>` | `Vector` |
| `Map`, `List`, Jackson `JsonNode` | `Json` |
| `Instant` | `Timestamp` |
| `UUID` | `Uuid` |

RedWire parameterized queries require the server to advertise
`FEATURE_PARAMS`; otherwise the driver throws
`RedDBException.ParamsUnsupported`. HTTP sends the canonical `/query`
body with `query` and adds typed `params` only for non-empty varargs.

## Rich helpers (SDK Helper Spec v0.1)

`dev.reddb.helpers.Helpers` wraps a `Conn` (or any `Querier`) with
typed namespaces — `documents`, `kv`, `queue` — that mirror the
helper surface in `drivers/go/helpers.go`.

```kotlin
import dev.reddb.connect
import dev.reddb.helpers.Helpers
import kotlinx.coroutines.runBlocking

fun main() = runBlocking {
    connect("red://localhost:5050").use { conn ->
        val h = Helpers.of(conn)

        // Documents
        val inserted = h.documents().insert("people", mapOf("name" to "alice"))
        h.documents().patch("people", inserted.rid, mapOf("age" to 30))

        // KV
        h.kv().set("characters:hansel", "ok")
        val v = h.kv().get("characters:hansel")

        // Queue
        h.queue().push("jobs", mapOf("id" to 1))
        val popped = h.queue().pop("jobs", 1)
    }
}
```

Typed errors (caller can `catch` each):

| Type | When |
| --- | --- |
| `HelperException.InvalidArgument` | Bad identifier, negative limit, JSON-pointer patch path |
| `HelperException.NotFound` | `documents.get` / `documents.patch` on missing rid |
| `HelperException.InvalidResponse` | Insert response missing `rid` |

Transactions are not exposed as a helper — use
`conn.query("BEGIN" / "COMMIT" / "ROLLBACK")` directly.

## URL shapes

| URL                                    | Transport      | TLS |
| -------------------------------------- | -------------- | --- |
| `red://host[:port]`                    | RedWire (TCP)  | no  |
| `reds://host[:port]`                   | RedWire        | yes |
| `http://host[:port]`                   | HTTP           | no  |
| `https://host[:port]`                  | HTTP           | yes |
| `red://[user[:pass]@]host[:port]?...`  | any            | —   |

Default port is **5050** for every scheme.

## Building

```sh
./gradlew test
```

The smoke test (`SmokeTest`) is gated on `RED_SMOKE=1` and spawns the
`red server` binary via `cargo run --release`. Set `RED_BIN=/path/to/red`
to reuse an existing binary. Leave it off for ordinary test runs.

## Layout

```
src/main/kotlin/dev/reddb/
  Reddb.kt              connect() entry point
  Conn.kt               common interface
  Options.kt
  Url.kt                URL parser
  RedDBException.kt     sealed error hierarchy
  redwire/
    Frame.kt            16-byte LE header, MAX 16 MiB
    Codec.kt            zstd-jni reflective bridge
    Scram.kt            SCRAM-SHA-256 client
    RedwireConn.kt      ktor-network socket + TLS
  http/
    HttpConn.kt         ktor-client (CIO), bearer header
```

## Production deploy

When you're ready to point this driver at a production RedDB cluster:

- **Run RedDB with the encrypted vault** so auth state and
  `red.secret.*` values are protected at rest. See
  [`docs/legacy/security/vault.md`](../../docs/legacy/security/vault.md).
- **Use Docker secrets or your cloud secret manager** to inject the
  certificate — never bake it into an image. See
  [`docs/legacy/getting-started/docker.md`](../../docs/legacy/getting-started/docker.md).
- **Track every secret** the driver consumes (bearer tokens, mTLS
  cert + key, OAuth JWTs) in
  [`docs/legacy/operations/secrets.md`](../../docs/legacy/operations/secrets.md).
- **Use `reds://` (TLS)** or `red://...?tls=true` for any traffic
  crossing the network — never plain `red://` outside localhost.
- **TLS posture, mTLS, OAuth/JWT and reverse-proxy patterns** are
  covered in [`docs/legacy/security/transport-tls.md`](../../docs/legacy/security/transport-tls.md).
- See [Policies](../../docs/legacy/security/policies.md) for IAM-style authorization.

<!-- contract-matrix:begin -->
## Public-surface support

> Generated from [`docs/legacy/conformance/public-surface-contract-matrix.json`](/docs/legacy/conformance/public-surface-contract-matrix.json) by `scripts/docs/gen-docs-from-matrix.mjs`. Do not edit between the markers by hand — run `node scripts/docs/gen-docs-from-matrix.mjs --write`. The matrix is the source of truth; this block can never claim more than it, and CI (`docs-matrix`) fails on drift.
>
> Driver-helper (SDK Helper Spec v1.0) support for every public promise. A helper not marked supported here is not promised by this driver.

| Promise | driver_helpers |
| --- | --- |
| **PSC-001** — RedDB is one multi-model database (tables, graph, KV, timeseries, probabilistic, vector, queue, documents) backed by a single file. | ✅ supported |
| **PSC-002** — MATCH supports node, edge, label, property, and LIMIT projections. | ✅ supported |
| **PSC-003** — GRAPH algorithms accept semantic identifiers, limits, ordering, and return stable rich rows. | ❌ unsupported |
| **PSC-004** — INSERT creates rows, documents, and native timeseries points. | ✅ supported |
| **PSC-005** — HLL/SKETCH/FILTER expose write and read commands for cardinality, frequency, and membership. | ⚠️ partial |
| **PSC-006** — Timeseries stores timestamped metrics with tags and supports query/readback. | ⚠️ partial |
| **PSC-007** — Documents are first-class: create, read, update, delete, and SQL analytics over JSON. | ✅ supported |
| **PSC-008** — KV helpers expose get/put/delete; get of a missing key returns null, delete reports affected. | ✅ supported |
| **PSC-009** — Queue helpers expose create/push/peek/pop/len/purge with FIFO semantics; empty pop is not an error. | ✅ supported |
| **PSC-010** — Transactions are imperative (begin/commit/rollback) plus a run(callback) form; empty SQL rejects with INVALID_ARGUMENT. | ✅ supported |
| **PSC-011** — SQL aggregate, projection, expression, and mutation behaviour matches ordinary SQL expectations where advertised. | ✅ supported |
| **PSC-012** — Server transports expose the same query contract as embedded (HTTP, RedWire, gRPC parity). | ✅ supported |
| **PSC-013** — Official drivers implement the SDK Helper Spec v1.0 conformance suite (all 22 §12 case IDs). | ✅ supported |
| **PSC-014** — ASK / SEARCH semantic surfaces return ranked results with stable shape. | ⚠️ partial |

_Status legend: ✅ supported · ⚠️ partial (known gaps) · ❌ unsupported._
<!-- contract-matrix:end -->

## SQL quotation compatibility

SQL double quotes delimit identifiers; single quotes delimit text. For example,
`SELECT "title" FROM articles WHERE author = 'alice'` reads the `title` column.
Bind application values as parameters. JSON object/array strings keep double
quotes. See the [SQL quotation migration guide](../../docs/legacy/query/sql-quoting.md)
before upgrading applications that used double-quoted SQL text literals.

## Topology and replica reads

Remote `connect` discovers advertised primary/replica endpoints on the driver's supported transports. Generic SQL and writes stay on the primary; transactions and session commands pin their connection.

Use `db.queryWithOptions(sql, ReadOptions(ReadConsistency.LOCAL))` for explicit replica reads. Strong and bounded-staleness options are also available. Ambiguous writes are never replayed automatically.

See [the routing contract and transport matrix](../../docs/legacy/clients/topology-routing.md) for configuration, consistency and failover behavior.
