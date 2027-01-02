# @reddb-io/sdk

## 1.67.0

## 1.66.0

### Minor Changes

- [#4556](https://github.com/reddb-io/reddb/pull/4556) [`af5eff8`](https://github.com/reddb-io/reddb/commit/af5eff87094ef62840b1fe2252d5e232c4a9286f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add atomic `runManySync(rows)` for prepared writes in the native Node driver. Reduce work for unique-key reads and short ordered pages, and lower initial memory use for automatically sized embedded databases on Linux.

- [#4531](https://github.com/reddb-io/reddb/pull/4531) [`6e69eda`](https://github.com/reddb-io/reddb/commit/6e69eda12e310abce9d0bf79c909024e8ccfc6c2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add `NativeStatement` with `better-sqlite3`-style `all`/`get`/`run`/`raw` sync & async methods, `db.transactionSync(fn)`, full TypeScript declarations (`querySync`, `executeSync`, `prepare`, `PreparedStatement`, `transactionSync`), zero-clone prepared execution (`Arc<PreparedStatement>` and `execute_prepared_direct`), fast prepared `UPDATE` / range-limit wiring, and selective `opt-level = 3` for hot Node addon decode crates.

- [#4541](https://github.com/reddb-io/reddb/pull/4541) [`94e3e86`](https://github.com/reddb-io/reddb/commit/94e3e86b33f799b65b390afcbf1e4c00c995df25) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add support for partial indexes (`CREATE [UNIQUE] INDEX ... WHERE <predicate>`), including `ON CONFLICT (...) WHERE` inference, deterministic predicate validation, RBAC/masking enforcement on predicate columns, zero-heap-fetch partial covering B-tree scans, and full MVCC/checkpoint/reopen maintenance with zero `.rdb` format changes.

- [#4542](https://github.com/reddb-io/reddb/pull/4542) [`3a88c92`](https://github.com/reddb-io/reddb/commit/3a88c92604ff097ee22d5597c24222c93c82bef3) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Persist the full-text `ContextIndex` inverted index on disk as a paged secondary B-tree (`\0reddb/fts-tokens-v1`) merged with a lightweight in-memory delta overlay so cold `SEARCH TEXT` executes directly from disk in milliseconds without scanning the table, with zero `.rdb` format version changes and full MVCC/RLS/masking/WAL-replay parity.

### Patch Changes

- [#4530](https://github.com/reddb-io/reddb/pull/4530) [`c54ce9a`](https://github.com/reddb-io/reddb/commit/c54ce9aac8741f67c90bb916a269f931ba37756b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up cold database `open()` by skipping unused B-tree descents on `CatalogResume` (including lazy `BackingRead.max_entity_id`), demand-zeroing `PageCache` shard metadata via `TAG_EMPTY = 0` (`page_id + 1` tags), and skipping open-time `fsync` and redundant WAL scans on clean empty WAL files while preserving crash-recovery durability on first subsequent commit.

- [#4543](https://github.com/reddb-io/reddb/pull/4543) [`024d64a`](https://github.com/reddb-io/reddb/commit/024d64ab5e30293c21f13a53a0551841ddd98183) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate redundant boot superblock reads, file format probes, hardware envelope detections, `red.config` full scans, and eager B-tree proof-state allocations on cold `open()`, and defer background index/count worker wakeup past initial startup.

- [#4537](https://github.com/reddb-io/reddb/pull/4537) [`2e8bb65`](https://github.com/reddb-io/reddb/commit/2e8bb65c13f549b96fc86f89d258ce1129c25983) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Support bounded multi-probe `IN (...)` and same-column equality `OR` predicates (up to 64 probes) in `covering_btree_scan` (including K-way merge for trailing `ORDER BY`) and multi-prefix `OrderedEnd`.

- [#4571](https://github.com/reddb-io/reddb/pull/4571) [`2081e57`](https://github.com/reddb-io/reddb/commit/2081e57ad2571389e1e69ccbc5c321718f9041db) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Eliminate the global audit-sink thread leak, lazily start audit and deferred count-projection workers, merge embedded retention sweeping into the maintenance loop, consolidate fresh single-file database bootstrap into one metadata publication, and raise small-batch Rayon thresholds so embedded open/close stays fast and thread-clean.

- [#4581](https://github.com/reddb-io/reddb/pull/4581) [`23402b9`](https://github.com/reddb-io/reddb/commit/23402b91a2278a094e161c44d8defec4e79e67e4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up embedded Node.js ordered range scans, point lookups, inside-transaction reads, and in-memory DML via batched resident segment visitation, shard-grouped and B-tree leaf range lookups, atomic segment mutation epochs, in-memory update WAL bypass, and a shared packed TypedArray N-API scratch buffer with cached JS row unpackers and automatic fallbacks.

- [#4564](https://github.com/reddb-io/reddb/pull/4564) [`83b90c3`](https://github.com/reddb-io/reddb/commit/83b90c31b145254dea13d0e6ac749a9892588621) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Route native Node `runManySync` prepared inserts directly through the columnar batch path with rollback on secondary-index errors, and reduce per-row allocations on prepared point lookups and short ordered pages while preserving MVCC, durability, and policy guards.

- [#4566](https://github.com/reddb-io/reddb/pull/4566) [`de3dd17`](https://github.com/reddb-io/reddb/commit/de3dd17d73093e3514a5349065c37c55956f6768) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add a default-enabled `server` feature to `reddb-io-server` so embedded native builds (`drivers/node`) compile directly against the core storage and query engine without server transports, cluster coordination, gRPC/HTTP/TLS stacks, or CLI layers, shrinking the release Node addon binary and dependency graph.

- [#4550](https://github.com/reddb-io/reddb/pull/4550) [`a125f50`](https://github.com/reddb-io/reddb/commit/a125f50845650ce0dd3e9c05cf9833da17a5a037) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Read small ordered integer pages through eligible indexes and reduce in-memory result cache bookkeeping. The native Node driver reuses prepared point reads in eligible SQL transactions, shares background maintenance, and reports checkpoint errors on close.

- [#4592](https://github.com/reddb-io/reddb/pull/4592) [`f05b841`](https://github.com/reddb-io/reddb/commit/f05b84123d6f7c0619bb313e4b9d656567b99a74) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Modularize `reddb-io-server` feature boundaries so embedded consumers (`drivers/node`, `reddb-io-ffi`, and `reddb-io-client` with `embedded`) compile without `cluster`, `reddb-io-topology`, `ec`, `edge_sync`, `backup_bootstrap`, server-only `presentation`/`replication` modules, `ai`, or outbound TLS/HTTP stacks (`ureq`, `rustls`, `ring`, `http`, `prost`, `snap`, `flate2`, `tracing-subscriber`, heavy `tokio` features).

- [#4598](https://github.com/reddb-io/reddb/pull/4598) [`d03d6e9`](https://github.com/reddb-io/reddb/commit/d03d6e93357643090b045c779de2ec170ada5204) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add optional `url-parse` / `async-io` features on `reddb-io-wire` and optional `geo-h3` / `signed-writes` features on `reddb-io-server` (enabled by default under `server`), and gate server-only modules so embedded builds (`drivers/node`, `reddb-io-ffi`, `reddb-io-client --features embedded`) drop `geo`/`h3o`, `ed25519-dalek`, `url`/`idna`/`icu_*`, and `tokio/io-util`.

- [#4529](https://github.com/reddb-io/reddb/pull/4529) [`ec2cdd7`](https://github.com/reddb-io/reddb/commit/ec2cdd7394d3b77b7984ad7e1653ef59e7aa4b9f) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up cold `ContextIndex` hydration for `SEARCH TEXT` by honoring declared `context_index_fields`, lazily building `field_values` only when field search is used, and parallelizing entity tokenization with Rayon.

- [#4532](https://github.com/reddb-io/reddb/pull/4532) [`95e12ba`](https://github.com/reddb-io/reddb/commit/95e12ba2d6bd945f0ba6dce0484afe5f0557aa6e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Unlock `covering_btree_scan`, covering B-tree aggregates, and `execute_fast_point_lookup_core` (plus fast int-IN and range-limit lookups) for `BEGIN READ ONLY` and non-dirtying `SnapshotIsolation`/`ReadCommitted` transactions using per-table MVCC proofs while keeping `BEGIN READ ONLY` out of global active-writer atomics and preserving full Snapshot Isolation and Serializable (SSI) guarantees.

- [#4523](https://github.com/reddb-io/reddb/pull/4523) [`03040e8`](https://github.com/reddb-io/reddb/commit/03040e82de2e38d2e001e344622bfcc1bbaddfa1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Pool thread-local Zstd decompressors and remove double-copy text decoding, enable projected column decode on unfiltered scans and streaming Top-K, and emit shared-schema columnar records from batch runtime projections.

- [#4544](https://github.com/reddb-io/reddb/pull/4544) [`99d062b`](https://github.com/reddb-io/reddb/commit/99d062b0464320e367d232d0669e5516b667afdd) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Speed up serial numeric aggregations grouped by text on tables with an elastic SQL projection.

## 1.65.0

## 1.64.4

## 1.64.3

### Patch Changes

- [#4491](https://github.com/reddb-io/reddb/pull/4491) [`1416a87`](https://github.com/reddb-io/reddb/commit/1416a879cc6d56f6fb3981409b7cdbbfcc29532a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix N-API `queryDirect` eagerly parsing 36-character UUID-shaped JavaScript strings as `Value::Uuid` (which broke `TEXT` column inserts/updates and missed `TEXT` indexes while `UUID` columns already coerce strings to 16-byte binary UUIDs), add SQLite-compatible variadic `JSON_REMOVE(json, path1, ...)`, stop optimizer-attached `index_hint` from disabling `projected_decode`, `covering_scan`, and indexed fast paths, project narrow columns and honor bounded `LIMIT` early stops inside `execute_fast_point_lookup_core` / `paged_hash_index`, and extend `OrderedEnd` to composite B-tree prefix equality + trailing `ORDER BY ... LIMIT`.

- [#4493](https://github.com/reddb-io/reddb/pull/4493) [`b3dfdfb`](https://github.com/reddb-io/reddb/commit/b3dfdfb141f55bb47048f8225f409ba4412114ba) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Split the embedded Node addon (`reddb.node`) into dedicated per-platform optional npm packages (`@reddb-io/red-addon-<platform>`) separate from the CLI binary packages (`@reddb-io/red-<platform>`). This keeps every npm platform package well below the 95 MiB unpacked budget and avoids downloading `reddb.node` when installing `@reddb-io/cli`.

## 1.64.2

## 1.64.1

### Patch Changes

- [#4460](https://github.com/reddb-io/reddb/pull/4460) [`c449331`](https://github.com/reddb-io/reddb/commit/c4493319af77e1f5267a35d69aa517d9a9fcd0c8) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Build the embedded Node addon for size again so it fits alongside the RedDB executable in the platform npm packages. The direct query API is unchanged.

## 1.64.0

### Minor Changes

- [#4408](https://github.com/reddb-io/reddb/pull/4408) [`851660a`](https://github.com/reddb-io/reddb/commit/851660ab5185e98b2e3b769ba4575f1a3dce405e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add typed time-series batch writes, tag-filtered range and latest reads, and paginated async iteration with exact nanosecond timestamps to the JavaScript SDK.

### Patch Changes

- [#4444](https://github.com/reddb-io/reddb/pull/4444) [`924bbdd`](https://github.com/reddb-io/reddb/commit/924bbdd83b28c52e26ac6abe25840ab06afe5877) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accelerate embedded SQLite-parity workloads: fix aliased/`rid` index-seek bypass and truthful parameterized `EXPLAIN`, add cardinality-aware multi-predicate index selection and paged hash intersection, skip Zstd decompression on narrow paged projections, add lossless covering paged B-tree scans, wire the persisted BM25 inverted index and `$1` parameters to `SEARCH TEXT`, add zero-JSON binary N-API `queryDirect`/`querySync`/`prepare` with concurrent reads, coalesce bulk checkpoints and advance `SERIAL` on `bulkInsert`, and optimize `WHERE rid IN (...)` + expression hash joins.

## 1.63.0

## 1.62.37

## 1.62.36

## 1.62.35

## 1.62.34

## 1.62.33

## 1.62.32

## 1.62.31

## 1.62.30

### Patch Changes

- 97db3dc: Make `SELECT COUNT(*), SUM(column)` answer while a large `UPDATE` or a checkpoint runs, instead of waiting for its end.

  No statement waits for that end any more because it reads a setting first.

- f73b3e4: A time series refuses a `value` that is no number, also `NULL`. It stored 1 for it before, also for a `DECIMAL`, which is now stored as its number. A point that leaves `value` out still counts as 1. (B-983)

## 1.62.29

### Patch Changes

- 4354f24: A killed primary that was writing to a `SKETCH`, an `HLL` or a `FILTER` starts again, and their changes count once. A `FILTER` that refuses an element because it is full keeps all the others. (B-974, B-975, B-981)

## 1.62.28

### Patch Changes

- 8f52c83: When many clients load large `INSERT`s at once, the changed rows between two checkpoints no longer pass what a checkpoint can write as changes. Then it copied the whole table, with every writer waiting. An `INSERT` without room now also waits for the rows that other running `INSERT`s have announced.
- 5d139a1: `INSERT INTO <graph> EDGE` finds nodes by their label again after the restart of a primary. It was refused with "no graph node with label" for every node written before the restart.

## 1.62.27

### Patch Changes

- 9f23ef8: Add an opt-in factual ASK review that can cite additional read-only queries and trace each added source to the original question.

  Use `ASK '...' EFFORT LOW` through `EFFORT XXHIGH` to choose a plan budget under the server's step limit. Factual answers report the effective budget and steps used.

  Add an optional `BUDGET` in USD for estimated per-turn model spending, independent of `EFFORT` or `STEPS`. Budgeted answers report the limit and cumulative estimate.

- cad6478: Look up the index for an equality condition once per statement instead of up to three times.
- 722204f: A `DELETE` or another statement with `$secret` in its condition could block for good when another client wrote to the same table at that moment, and every later statement on that table waited too. A statement now looks its secrets up once, before it reads a row, and writes one entry to the audit log. If the lookup fails, the statement fails and changes nothing.

  `EMBED()` with a constant text asks the AI provider once for each statement and no longer keeps rows locked while it waits.

  On large tables, and for clients that use RedWire, a condition with `$secret` no longer misses rows.

- 766c8e0: A `QUEUE PUSH` could stop the whole server when other clients read from the same queue at that moment. The same fault could give two messages the same place in the queue, so that their order was wrong and a group of a `FANOUT` queue could miss one of them. Each place is now given out once.
- 6c5d470: A consumer group of a `FANOUT` queue no longer misses new messages:

  - after `QUEUE POP` or the `TTL` had removed the messages that the group had finished, also after a restart. This works for existing databases too;
  - when a transaction, or an event of a table, pushed a message and the group acknowledged later messages before the `COMMIT`;
  - when a transaction took a message with `QUEUE POP` and ended with `ROLLBACK`;
  - after `QUEUE LPUSH`. If a group has already finished a message, the new message goes behind the others instead of in front of them.

  A read at the moment of a `COMMIT` can no longer hide the committed messages from later reads, in every kind of queue.

- 3aaeac7: A database with an `HLL`, `SKETCH` or `FILTER` from v1.61 or older starts again. The first writable start moves each one to `red.sketches` with its value and removes its old collection. A read-only server or a replica reads them where they are.

  A start that is refused because of an unknown collection model no longer writes to the files, so the version that wrote them can still open them.

- fe1bec4: Keep the rows without a match in a `LEFT`, `RIGHT` or `FULL` join when the other table has a row policy. A row that the policy hides now gives the same answer as a row that does not exist.

## 1.62.26

### Patch Changes

- b9e2980: **In a cluster, writes from every client now go to all servers that own the rows.** Before, plain statements over PostgreSQL (`psql`), `insert`, `bulkInsert` and `delete` over RedWire, and rows sent with `inputStream`, changed only the rows of the server that got them, and the answer was still "ok". Create a table with `CREATE TABLE` before you write to it: the first `insert` over RedWire into a table that does not exist still creates it on one server only.

  Calls without SQL are refused in a cluster, with a message that names `query()` and `POST /query`: the HTTP and gRPC calls that create, change or delete single rows, documents, nodes, edges, vectors and keys, PostgreSQL `COPY ... FROM`, and bulk streams over RedWire.

  **A `SELECT` on one table over PostgreSQL in a cluster now gives every row or an error.** Before, it showed only the rows that the asked server held, without an error. Outside a transaction and in `BEGIN ISOLATION LEVEL READ COMMITTED` it is now complete. **A plain `BEGIN` uses `REPEATABLE READ`:** in it, and in `SERIALIZABLE`, a server can only read rows that it can show in one common state. If it holds a copy of the whole table, as in a cluster of three servers with three copies, statements without parameters work in every transaction; with parameters, use `READ COMMITTED`. If it doesn't, as with two copies, the read is refused, and the message names the two ways that work.

  A write between `BEGIN` and `COMMIT` over PostgreSQL is refused in a cluster, as it already was over HTTP. Nothing changes for a single server or for a primary with replicas.

## 1.62.25

## 1.62.24

## 1.62.23

## 1.62.22

## 1.62.21

## 1.62.20

## 1.62.19

## 1.62.18

## 1.62.17

## 1.62.16

## 1.62.15

## 1.62.14

## 1.62.13

## 1.62.12

## 1.62.11

## 1.62.10

## 1.62.9

## 1.62.8

## 1.62.7

## 1.62.6

## 1.62.5

## 1.62.4

## 1.62.3

## 1.62.2

## 1.62.1

## 1.62.0

## 1.61.15

## 1.61.14

## 1.61.13

## 1.61.12

## 1.61.11

## 1.61.10

## 1.61.9

## 1.61.8

## 1.61.7

## 1.61.6

## 1.61.5

## 1.61.4

## 1.61.3

## 1.61.2

## 1.61.1

## 1.61.0

## 1.60.6

## 1.60.5

## 1.60.4

## 1.60.3

## 1.60.2

## 1.60.1

## 1.60.0

## 1.59.1

## 1.59.0

### Patch Changes

- [#3368](https://github.com/reddb-io/reddb/pull/3368) [`ac5d38d`](https://github.com/reddb-io/reddb/commit/ac5d38dc2aab05d1ef0ed54eadd0dcf497b8f093) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Assemble fragmented RedWire responses directly into the client's owned payload.
  The legacy SDK reader also avoids repeatedly joining incomplete frames and
  rejects truncated reads when the connection closes. Wire bytes are unchanged.

## 1.58.0

## 1.57.1

## 1.57.0

## 1.56.1

## 1.56.0

## 1.55.0

## 1.54.0

## 1.53.1

## 1.53.0

## 1.52.0

## 1.51.5

## 1.51.4

## 1.51.3

## 1.51.2

## 1.51.1

## 1.51.0

## 1.50.2

## 1.50.1

## 1.50.0

## 1.49.4

## 1.49.3

## 1.49.2

## 1.49.1

## 1.49.0

### Minor Changes

- [#3173](https://github.com/reddb-io/reddb/pull/3173) [`64b044e`](https://github.com/reddb-io/reddb/commit/64b044eaeafa98ba8518672a460272b6fd1af631) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Require Node.js 22 or newer for the RedDB npm packages.

### Patch Changes

- [#3177](https://github.com/reddb-io/reddb/pull/3177) [`27cf969`](https://github.com/reddb-io/reddb/commit/27cf9697e0a1428104edef8afed8bb0922340aac) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Explain how to open a local database copy when the Kotlin driver receives an Android document URI.

## 1.48.10

### Patch Changes

- [#3168](https://github.com/reddb-io/reddb/pull/3168) [`c7ddf82`](https://github.com/reddb-io/reddb/commit/c7ddf82a48ac64ad58a6ca8382f9522db5150bcf) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore the in-process Node addon in supported platform packages by updating its Cargo lockfile.

## 1.48.9

## 1.48.8

## 1.48.7

## 1.48.6

## 1.48.5

## 1.48.4

## 1.48.3

## 1.48.2

## 1.48.1

## 1.48.0

## 1.47.0

## 1.46.4

## 1.46.3

## 1.46.2

## 1.46.1

## 1.46.0

### Minor Changes

- [#3099](https://github.com/reddb-io/reddb/pull/3099) [`bd491f6`](https://github.com/reddb-io/reddb/commit/bd491f673005102f59eb0be10651da8a64f9adb7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Expose atomic KV increments with optional expiry in the JavaScript and TypeScript embedded SDK and remote client.

## 1.45.0

## 1.44.0

### Minor Changes

- [#3085](https://github.com/reddb-io/reddb/pull/3085) [`7fd10b7`](https://github.com/reddb-io/reddb/commit/7fd10b77b40d52364f2134407a076bae137bad8b) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Run `memory://` databases entirely in RAM and use `tmp://` for the previous temporary-file behavior. Temporary databases are removed when their runtime closes. The `file://` scheme continues to provide durable storage.

## 1.43.21

## 1.43.20

## 1.43.19

## 1.43.18

## 1.43.17

## 1.43.16

## 1.43.15

## 1.43.14

## 1.43.13

## 1.43.12

## 1.43.11

## 1.43.10

## 1.43.9

## 1.43.8

## 1.43.7

## 1.43.6

## 1.43.5

## 1.43.4

## 1.43.3

## 1.43.2

## 1.43.1

## 1.43.0

## 1.42.0

## 1.41.0

## 1.40.10

## 1.40.9

## 1.40.8

## 1.40.7

## 1.40.6

## 1.40.5

## 1.40.4

## 1.40.3

## 1.40.2

## 1.40.1

## 1.40.0

## 1.39.21

## 1.39.20

## 1.39.19

## 1.39.18

## 1.39.17

## 1.39.16

## 1.39.15

## 1.39.14

## 1.39.13

## 1.39.12

## 1.39.11

## 1.39.10

## 1.39.9

## 1.39.8

## 1.39.7

## 1.39.6

## 1.39.5

## 1.39.4

## 1.39.3

## 1.39.2

## 1.39.1

## 1.39.0

## 1.38.0

### Minor Changes

- [#2860](https://github.com/reddb-io/reddb/pull/2860) [`015220b`](https://github.com/reddb-io/reddb/commit/015220b5c8070279770da85a38fdb392cb750a65) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add Queue Consumer v2 lifecycle controls, bounded receive backoff, optional
  concurrency, cooperative handler timeouts, and server-backed delivery lease
  heartbeats.

## 1.37.0

### Minor Changes

- [#2858](https://github.com/reddb-io/reddb/pull/2858) [`d73c445`](https://github.com/reddb-io/reddb/commit/d73c4459c77a8484d932a0a0cf0d99eae1ae8017) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add application-scoped queue, KV, cache, and secrets clients plus sequential
  background queue workers with server-side wait and delivery-ID ACK/NACK.

## 1.36.11

## 1.36.10

## 1.36.9

## 1.36.8

## 1.36.7

## 1.36.6

## 1.36.5

## 1.36.4

## 1.36.3

## 1.36.2

## 1.36.0

### Minor Changes

- [#2820](https://github.com/reddb-io/reddb/pull/2820) [`a1a11a8`](https://github.com/reddb-io/reddb/commit/a1a11a8659fb58996f3af2af31487d7cabec66ec) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add optional graph contracts with one concrete type per vertex and relation-aware hybrid search. Complete branch-isolated VCS data merges, autocommit history and recovery across all 14 collection models, with atomic metadata publication and contract/authorization enforcement. Enabling graph contracts or VCS upgrades native storage to V14; readers retain V1–V13 compatibility.

## 1.35.0

## 1.34.1

## 1.34.0

## 1.33.5

## 1.33.4

## 1.33.3

## 1.33.2

## 1.33.1

## 1.33.0

## 1.32.1

## 1.32.0

## 1.31.0

## 1.30.1

## 1.30.0

## 1.29.3

## 1.29.2

## 1.29.1

## 1.29.0

## 1.28.28

## 1.28.27

## 1.28.26

## 1.28.25

## 1.28.24

## 1.28.23

## 1.28.22

## 1.28.21

## 1.28.20

## 1.28.19

## 1.28.18

## 1.28.17

## 1.28.16

## 1.28.15

## 1.28.14

## 1.28.13

## 1.28.12

## 1.28.11

## 1.28.10

## 1.28.9

## 1.28.8

## 1.28.7

## 1.28.6

## 1.28.5

## 1.28.4

## 1.28.3

## 1.28.2

## 1.28.1

## 1.28.0

## 1.27.13

## 1.27.12

## 1.27.11

## 1.27.10

### Patch Changes

- [#2564](https://github.com/reddb-io/reddb/pull/2564) [`9e2dadb`](https://github.com/reddb-io/reddb/commit/9e2dadb7b40195ec8fa02e679799775a779a6593) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix memory ownership through query results, binary encoders and RedWire sends; admit index candidates before allocation and release completed transport buffers.

  Fix checkpoint progress and cold MVCC reclamation so committed data can outgrow the resident arena, active transactions remain visible, and paused cleanup does not retain page generations that force full-history copies. Preserve cold catalog models, counts and audit visibility.

  Add explicit opt-in disk residency for standalone local single-file stores, generation-bound native HASH/BTREE projections, and an offline compactor that verifies persisted records while preserving its source. Preparing disk-resident files fences older writers; retain an independent unconverted backup for rollback. Replicated, remote and serverless profiles remain rejected by the explicit disk-residency option.

  Keep the feature disabled by default. Historical-copy and workload measurements describe the tested scenarios and do not establish a global process-memory ceiling. CI now reports the first test failure without automatic retries and isolates client release-size artifacts from test runners.

## 1.27.9

## 1.27.8

## 1.27.7

## 1.27.6

## 1.27.5

## 1.27.4

## 1.27.3

## 1.27.2

## 1.27.1

## 1.27.0

## 1.26.8

## 1.26.7

## 1.26.6

## 1.26.5

## 1.26.4

## 1.26.3

## 1.26.2

## 1.26.1

## 1.26.0

## 1.25.7

## 1.25.6

## 1.25.5

## 1.25.4

## 1.25.3

## 1.25.2

## 1.25.1

## 1.25.0

## 1.24.15

## 1.24.14

## 1.24.13

## 1.24.12

## 1.24.11

## 1.24.10

## 1.24.9

## 1.24.8

## 1.24.7

## 1.24.6

## 1.24.5

## 1.24.4

## 1.24.3

## 1.24.2

## 1.24.1

## 1.24.0

### Minor Changes

- [#2357](https://github.com/reddb-io/reddb/pull/2357) [`88dfc21`](https://github.com/reddb-io/reddb/commit/88dfc2183a40f462557694e476cab1ca83513d53) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Drop the `postinstall` download from `@reddb-io/cli` and `@reddb-io/sdk`. The `red` binary now ships as per-platform npm packages (`@reddb-io/red-linux-x64`, `-linux-x64-musl`, `-linux-arm64`, `-linux-arm64-musl`, `-linux-arm`, `-darwin-x64`, `-darwin-arm64`, `-win32-x64`) declared as `optionalDependencies`, so the package manager installs only the one for your OS/CPU/libc. Installs run no script and need no network beyond the registry, and work with `--ignore-scripts`. Don't install with `--omit=optional`. `REDDB_BIN` still overrides; `REDDB_SKIP_POSTINSTALL`, `REDDB_POSTINSTALL_VERSION` and `REDDB_POSTINSTALL_REPO` are gone.

- [#2391](https://github.com/reddb-io/reddb/pull/2391) [`a88cab4`](https://github.com/reddb-io/reddb/commit/a88cab431df12fc720ca9cff377fdc3cfb53dae2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Expose the native Blob Cache over authenticated HTTP with tenant-scoped namespaces, hard TTL, binary values, existence probes and key/prefix/tag/namespace invalidation. The remote JavaScript client now uses application-authorized endpoints for tag invalidation and namespace flush, without requiring an operator credential. Align cache policy types with the implemented HTTP contract.

- [#2360](https://github.com/reddb-io/reddb/pull/2360) [`302cb07`](https://github.com/reddb-io/reddb/commit/302cb0758c2db1c5e9e27ef12c577ae9b5873e86) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Embedded mode can now run the engine in process. On platforms whose `@reddb-io/red-*` package ships `reddb.node`, `connect('memory://')` / `connect('file://…')` load it instead of spawning `red rpc --stdio` — same API and transaction semantics, no subprocess. Platforms without an addon, and calls that pass `options.binary`, keep the subprocess path. `REDDB_NATIVE_ADDON=/path/to/reddb.node` overrides the lookup. The addon aborts the process on an engine panic, like `red`.

## 1.23.4

## 1.23.3

## 1.23.2

## 1.23.1

## 1.23.0

## 1.22.0

## 1.21.0

## 1.20.0

## 1.18.0

## 1.17.0

### Minor Changes

- [#1517](https://github.com/reddb-io/reddb/pull/1517) [`f1f286d`](https://github.com/reddb-io/reddb/commit/f1f286ddfa034ad07826cd1bf75ab8941c21b2ac) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Harden release provenance with aggregate checksum manifests, GitHub Artifact
  Attestations, GHCR provenance/SBOM attestations, expanded release verification
  notes, and public support/release policy docs.

## 1.16.0

## 1.13.0

## 1.12.0

## 1.11.0

## 1.10.1

### Patch Changes

- [#1065](https://github.com/reddb-io/reddb/pull/1065) [`3bed23b`](https://github.com/reddb-io/reddb/commit/3bed23b9fe7fc6124fdf2090e05b032c8a9d0478) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix `reds://` and `grpc(s)://` connection strings dropping userinfo and query params: `reds://user:pass@host:5050` parsed host as `user` and port as `NaN`, so credentials never reached the server and the HTTPS auto-login leg never fired. The legacy branch now decodes userinfo, host, port and `token`/`apiKey`/`loginUrl` with standard URL rules; bare-host shapes keep their previous behaviour.

## 1.10.0

## 1.5.0

## 1.4.0

## 1.3.1

## 1.3.0

## 1.1.0

### Minor Changes

- [`9bef862`](https://github.com/reddb-io/reddb/commit/9bef862babe56cfbc75850c94c2b8f863a6fd8de) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prepare the 1.1 line with parameterized query coverage across engine, transports, and drivers; ASK citation, streaming, cache, failover, audit, and gRPC/MCP surfaces; MVCC transaction recovery improvements; graph/vector/probabilistic query fixes; SDK helper APIs; and release asset hardening.

## 1.0.8

### Patch Changes

- [`c92f9e7`](https://github.com/reddb-io/reddb/commit/c92f9e7d386b459107a60a0796a25fce2c23ffc5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bundle of work that landed since `v1.0.7`.

  **Query / engine**

  - `SELECT … LIMIT $N OFFSET $N` parameterized — completes the `$N` bind sweep (`closes [#361](https://github.com/reddb-io/reddb/issues/361)`).
  - ASK responses now include inline `[^N]` citation markers, parsed by a dedicated `CitationParser` (`closes [#393](https://github.com/reddb-io/reddb/issues/393)`).

  **Drivers**

  - **Go.** `c.Query(ctx, sql, params...)` accepts variadic `any` bind values, routed through the binary `QueryWithParams` frame when the server advertises `FEATURE_PARAMS`. Full Go → engine type mapping documented in the driver hub page (`closes [#363](https://github.com/reddb-io/reddb/issues/363)`).
  - **JS / TS.** RedWire `QueryWithParams` frame emit + `FEATURE_PARAMS` capability negotiation in the SDK and thin client.

  **Infrastructure**

  - `lru` bumped from `0.12` → `0.16`, picking up the upstream fix for the `IterMut` Stacked Borrows UB flagged by Dependabot (alerts [#19](https://github.com/reddb-io/reddb/issues/19), [#20](https://github.com/reddb-io/reddb/issues/20)).
  - CI workflows replace `arduino/setup-protoc@v3` (Node 20-deprecated) with a local `install-protoc` composite action that downloads protoc 28.3 directly. Eliminates the deprecation warning on every job.
  - Dropped the unsupported `save-always: true` input from `Swatinem/rust-cache@v2` (silently ignored but emitted a warning per build).

## 1.0.7

### Patch Changes

- [`da708d9`](https://github.com/reddb-io/reddb/commit/da708d979ed3a2289dd5da985db48879504d6b94) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Skips the stalled `v1.0.6` release. This bundles everything that landed since `v1.0.5` plus the infrastructure that makes future releases atomic.

  **Query / engine**

  - `$N` positional parameters across the query language (INSERT VALUES, SEARCH SIMILAR, SEARCH HYBRID, SEARCH TEXT, SEARCH MULTIMODAL, SEARCH SPATIAL, SEARCH INDEX — `LIMIT $N`, `MIN_SCORE $N`, `K $N`).
  - `?` positional placeholders in the parser, with mixing detection.
  - HTTP `/query` now accepts a `params` JSON array.

  **Distribution & docs**

  - Workspace crates published under the `reddb-io-*` namespace on crates.io (`reddb-io`, `reddb-io-client`, `reddb-io-server`, `reddb-io-wire`, `reddb-io-grpc-proto`, `reddb-io-client-connector`). Rust library import paths (`use reddb::…`, `use reddb_client::…`, etc.) are unchanged.
  - Per-language driver pages under `docs/clients/drivers/` (rust, python, python-asyncio, go, php, dart, cpp, zig, bun) plus a hub matrix at `docs/clients/drivers.md`.

  **Release pipeline**

  - macOS Intel binaries (`red-macos-x86_64`, `red_client-macos-x86_64`) are now produced by the release matrix.
  - Adopted [Changesets](https://github.com/changesets/changesets) for atomic version + release: the version bump and the GitHub Release tag are now produced by CI in a single step, eliminating the race that caused `@reddb-io/sdk`'s postinstall to 404 in the window between a local `pnpm version` and the release workflow finishing.
  - `postinstall` scripts now (a) print actionable recovery paths when an asset 404s and (b) skip cleanly when running from a workspace checkout (`pnpm install` in the monorepo no longer surfaces a download error).
