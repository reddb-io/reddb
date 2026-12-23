# reddb (Dart driver)

For local Rust/WASM execution in a browser, see the [Browser/Flutter Web runtime](BROWSER.md).
That separate adapter supports local table SQL, positional parameters and durable transactions through the shared WASM Worker.

Pure-Dart driver for [RedDB](https://github.com/reddb-io/reddb). Speaks
the RedWire binary protocol over TCP / TLS and the REST/HTTP transport.
Works on the Dart VM (server, CLI) and Flutter (mobile / desktop / web — HTTP
only on the browser since `dart:io` is not available there).

## Install

This package is not published yet. Install it from the source. Clone the repository next to your project, then run in your project:

```bash
git clone --depth 1 https://github.com/reddb-io/reddb.git ../reddb
dart pub add reddb --path ../reddb/drivers/dart
```

## Quickstart

```dart
import 'package:reddb/reddb.dart';

Future<void> main() async {
  final db = await connect('red://localhost:5050');
  try {
    final res = await db.query('SELECT 1');
    print(res);
  } finally {
    await db.close();
  }
}
```

## URI cheat-sheet

```
red://host:5050                       # RedWire plain TCP, port 5050 default
reds://host                           # RedWire over TLS, ALPN redwire/1
red://host?proto=https                # HTTP transport (auto port 55555)
http://host:5000                      # HTTP transport
red://user:pass@host                  # auto /auth/login → bearer token
red://host?token=sk-...               # static bearer token
```

## Parameterized queries

`query` accepts an optional named `params` list. With no params it keeps
emitting the legacy `Query` frame; with params it uses the typed parameter
codec.

```dart
import 'dart:typed_data';

final rows = await db.query(
  r'SELECT * FROM users WHERE age > $1 AND name = $2 AND nick IS $3',
  params: [18, 'alice', null],
);

final embedding = Float32List.fromList([0.12, -0.45, 0.88]);
final hits = await db.query(
  r'SELECT id FROM docs SEARCH SIMILAR embedding TO $1 LIMIT 10',
  params: [embedding],
);
```

Native Dart type mapping:

| Dart type | Wire `Value` |
| --- | --- |
| `null` | `Null` |
| `bool` | `Bool` |
| `int` | `Int` (i64) |
| `double` | `Float` (f64) |
| `String` | `Text` |
| `Uint8List` | `Bytes` |
| `Float32List`, `List<double>` | `Vector` (f32 on-wire) |
| `Map`, `List`, `Value.json(...)` | `Json` (canonical) |
| `DateTime` | `Timestamp` (unix seconds) |
| `Value.uuid(...)` | `Uuid` |

RedWire parameterized queries require the server to advertise `FEATURE_PARAMS`.
Older servers raise `ParamsUnsupported`.

## Layout

```
lib/
  reddb.dart                  public API
  src/
    reddb_base.dart           connect() + Reddb facade
    conn.dart                 Conn abstract base
    options.dart              ConnectOptions / RedwireOptions
    errors.dart               typed RedDBError + subclasses
    value.dart                explicit JSON / UUID parameter wrappers
    url.dart                  parser, default port 5050
    redwire/
      frame.dart              header / encode / decode / 16 MiB cap
      codec.dart              zstd shim (dart-only fallback)
      scram.dart              RFC 5802 + PBKDF2-HMAC-SHA256
      conn.dart               Socket + SecureSocket Conn
    http/
      client.dart             HTTP transport (package:http)
    helpers.dart                rich SDK Helper namespaces
test/
  url_test.dart
  scram_test.dart
  frame_test.dart
  value_codec_test.dart
  http_client_test.dart
  redwire_conn_test.dart
  helpers_test.dart           SDK Helper Spec conformance (fake Querier)
  smoke_test.dart             gated on RED_SMOKE=1
```

## SDK Helper Spec

The driver implements **SDK Helper Spec v1.0**
([`docs/legacy/spec/sdk-helpers.md`](../../docs/legacy/spec/sdk-helpers.md)). The
constant `Helpers.helperSpecVersion` exposes the version for cross-driver
CI assertions:

```dart
assert(Helpers.helperSpecVersion == '1.0');
```

Rich namespaces hang off `Reddb.helpers`:

```dart
final db = await connect('http://localhost:5000');
final h = db.helpers;

// Documents
final res = await h.documents.insert('people', {'name': 'alice'});
final row = await h.documents.get('people', res.rid);
await h.documents.patch('people', res.rid, {'name': 'bob'});
final bulk = await h.documents.bulkInsert('events', [
  {'kind': 'login'},
  {'kind': 'logout'},
]);
final del = await h.documents.delete('people', res.rid);
assert(del.deleted);

// KV (default collection: kv_default)
await h.kv.set('characters:hansel', 'baker');
final v = await h.kv.get('characters:hansel');
final page = await h.kv.list(prefix: 'characters:');

// Queues (spec-canonical plural; `queue` is kept as a singular alias)
await h.queues.create('jobs');
await h.queues.push('jobs', {'id': 1}, priority: 5);
final n = await h.queues.len('jobs');
final next = await h.queues.pop('jobs', count: 1);

// Transactions (imperative + callback form)
final tx = h.tx();
await tx.begin();
await h.documents.insert('events', {'kind': 'commit'});
await tx.commit();

await h.tx().run((t) async {
  await h.documents.insert('events', {'kind': 'callback'});
}); // commits on success; rolls back + rethrows on error
```

### Return envelopes

| Envelope            | Required fields                                            |
|---------------------|-------------------------------------------------------------|
| `InsertResult`      | `affected` (always 1), `rid`, optional `item`               |
| `BulkInsertResult`  | `affected`, `rids` in input order                           |
| `DeleteResult`      | `affected`, `deleted` (`affected > 0`)                      |
| `ExistsResult`      | `exists`                                                    |
| `ListResult`        | `items`, optional `nextCursor`                              |

Errors are typed (`InvalidArgument`, `NotFound`, `InvalidResponse`) and
match the wording used by the Go / Python / JS drivers.

### Transaction support

Imperative `begin()`/`commit()`/`rollback()` **and** a callback form
`tx.run(body)`. Nested `tx.run` rejects with `INVALID_ARGUMENT` — callers
who need savepoints should issue them directly via `db.query`. Same
decision as the Rust and Java drivers (spec §7.2).

### Conformance matrix (spec §12)

| Case ID                              | Status |
|--------------------------------------|--------|
| `generic.query.no_params`            | ✅ |
| `generic.query_with.params`          | ✅ |
| `generic.insert.rid`                 | ✅ |
| `generic.bulk_insert.rids`           | ✅ |
| `generic.delete`                     | ✅ |
| `documents.crud_nested_patch`        | ✅ |
| `documents.delete_missing_no_error`  | ✅ |
| `documents.patch_empty_rejects`      | ✅ |
| `kv.exact_key_round_trip`            | ✅ |
| `kv.missing_get_returns_none`        | ✅ |
| `kv.delete_returns_envelope`         | ✅ |
| `queues.fifo_peek_pop_len`           | ✅ |
| `queues.empty_pop_returns_empty`     | ✅ |
| `queues.purge_resets_len`            | ✅ |
| `tx.commit_persists`                 | ✅ |
| `tx.rollback_discards`               | ✅ |
| `errors.invalid_argument.empty_sql`  | ✅ (helper-level via `patch_empty_rejects`) |
| `errors.not_found.document_get`      | ✅ |
| `wire.probabilistic.hll_round_trip`  | ✅ |
| `wire.vectors.sql_round_trip`        | reachable via `db.query` (provisional in v1.0) |
| `wire.graph.sql_round_trip`          | reachable via `db.query` (provisional in v1.0) |
| `wire.timeseries.sql_round_trip`     | reachable via `db.query` (provisional in v1.0) |

The four provisional namespaces (`vectors`, `graph`, `timeseries`,
`probabilistic.*`) have **no first-class helpers** in v1.0 — drivers
surface them via raw `db.query` per spec §1. v1.1 will lift the most
common operations into helpers without breaking v1.0 callers.

Run the conformance suite against a real `red` server:

```
RED_SMOKE=1 RED_BIN=/path/to/red \
  dart test test/conformance_test.dart
```

Skipped by default and when `RED_SKIP_SMOKE=1` is set.

## Limitations

* zstd compression on the wire path: not supported in pure Dart. If a peer
  sends a frame with the COMPRESSED flag the driver throws
  `CompressedButNoZstd`. The driver never sets that flag on outbound
  frames, so connections to a server with default config work fine.
* On native Dart and Flutter targets, `memory://` and `file://` load the
  version-matched shared RedDB ABI. Set `REDDB_FFI_LIBRARY` when it is not on
  the platform library path. Browser builds keep returning
  `EmbeddedUnsupported` because browsers cannot load native libraries.

## Running the tests

```
cd drivers/dart
dart pub get
dart analyze
dart test                         # unit tests only
RED_SMOKE=1 dart test test/smoke_test.dart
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

> Generated from [`docs/legacy/conformance/public-surface-contract-matrix.json`](/docs/legacy/conformance/public-surface-contract-matrix.json) by `scripts/gen-docs-from-matrix.mjs`. Do not edit between the markers by hand — run `node scripts/gen-docs-from-matrix.mjs --write`. The matrix is the source of truth; this block can never claim more than it, and CI (`docs-matrix`) fails on drift.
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

Use `db.queryWithOptions(sql, const ReadOptions(ReadConsistency.local))` for explicit replica reads. Strong and bounded-staleness options are also available. Ambiguous writes are never replayed automatically.

See [the routing contract and transport matrix](../../docs/legacy/clients/topology-routing.md) for configuration, consistency and failover behavior.
