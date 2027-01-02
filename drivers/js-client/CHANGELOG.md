# @reddb-io/client

## 1.67.0

## 1.66.0

## 1.65.0

## 1.64.4

## 1.64.3

## 1.64.2

## 1.64.1

## 1.64.0

### Patch Changes

- [#4401](https://github.com/reddb-io/reddb/pull/4401) [`bad39e5`](https://github.com/reddb-io/reddb/commit/bad39e5313d02bda7c47091ec65db6cae15f1df7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve the grouping of each condition in chained `where()` calls so an `OR` cannot change which rows the other filters select. Accept `bigint` query parameters in the Node and browser TypeScript declarations. Return large integer values in gRPC query rows as `bigint` without rounding them.

  The gRPC server uses exponent notation for large whole-valued floats so clients can distinguish them from integer tokens. Upgrade the server before the JavaScript client when reading these floats. Convert `bigint` values to decimal strings before serializing rows as JSON.

- [#4399](https://github.com/reddb-io/reddb/pull/4399) [`43bcf19`](https://github.com/reddb-io/reddb/commit/43bcf19014b8141aea36d5fe9dd2e880ecbca7a9) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Resume HTTP key and prefix watches after pages with no matching changes. The JavaScript client exposes the scanned position through an optional `onCursor` callback after the page is consumed. Invalid `since_lsn` values now return HTTP 400.

## 1.63.0

## 1.62.37

## 1.62.36

## 1.62.35

## 1.62.34

## 1.62.33

## 1.62.32

## 1.62.31

## 1.62.30

## 1.62.29

## 1.62.28

## 1.62.27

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

### Patch Changes

- [#3356](https://github.com/reddb-io/reddb/pull/3356) [`0e83840`](https://github.com/reddb-io/reddb/commit/0e83840ea055f79da7f7e5843989e76f012e0dc6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Fix the remote driver's scoped cache result types and the embedded URI error type so strict TypeScript applications can use the client with the offline Browser SDK.

## 1.56.1

## 1.56.0

## 1.55.0

## 1.54.0

## 1.53.1

## 1.53.0

## 1.52.0

## 1.51.5

## 1.51.4

### Patch Changes

- [#3274](https://github.com/reddb-io/reddb/pull/3274) [`defaaa8`](https://github.com/reddb-io/reddb/commit/defaaa80a38692945e04409f2f0a2f04e2a0189e) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Back off when the server rejects a session token right after issuing it: the first rejection still logs in again at once, but a replacement rejected before it was ever accepted now waits with exponential backoff and jitter instead of logging in on every operation (50 operations previously cost 51 logins). The session lifetime is measured against the server's `Date` header when it is readable, so a skewed client clock no longer shortens or stretches it; `login()` returns it as `serverDateMs`.

## 1.51.3

### Patch Changes

- [#3269](https://github.com/reddb-io/reddb/pull/3269) [`f066e61`](https://github.com/reddb-io/reddb/commit/f066e61079589d46477a06ac78a25f259396df48) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Stop routed connections from repeating password logins. A connection now exchanges `username`/`password` for a session token once and reuses it for topology discovery, endpoints, replicas and streams until shortly before it expires (renewal is single-flight, and an auth rejection triggers at most one re-login). Discovery reuses the open connection instead of dialing a new authenticated one every 30 seconds, and failed refreshes back off exponentially with jitter. `login()` maps HTTP 429 to `AUTH_LOGIN_RATE_LIMITED` with `status` and `retryAfterMs` (from `Retry-After`), and no new login is attempted before that window ends.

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

## 1.48.10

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

### Patch Changes

- [#2855](https://github.com/reddb-io/reddb/pull/2855) [`66ae92b`](https://github.com/reddb-io/reddb/commit/66ae92b949f03123a1b6b29521f45d2170f8bcf0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Use the native RedWire queue-wait frame for single-message `readWait` calls so idle consumers no longer occupy engine execution workers, and expose `readWaitEntries` for delivery metadata.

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

### Patch Changes

- [#2476](https://github.com/reddb-io/reddb/pull/2476) [`8fff87a`](https://github.com/reddb-io/reddb/commit/8fff87aeea7c313773e67178b1c4c877c3e697b6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accumulate fragmented RedWire frames without repeatedly copying incomplete payloads,
  release consumed receive buffers, and reject pending reads when a connection ends
  mid-frame or framing fails. Wire bytes and public APIs remain unchanged.

## 1.26.4

### Patch Changes

- [#2475](https://github.com/reddb-io/reddb/pull/2475) [`fced2ab`](https://github.com/reddb-io/reddb/commit/fced2ab5149ed8e7a97ee67e1142530479bfee52) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Preserve typed vectors and byte buffers through RedWire query normalization to avoid redundant array and base64 conversions. Fill canonical Rust vector payloads in one pre-sized region. Keep JSON transports and wire bytes unchanged, and compare the complete encoding path with canonical Rust/WASM codecs.

## 1.26.3

## 1.26.2

## 1.26.1

## 1.26.0

## 1.25.7

## 1.25.6

## 1.25.5

## 1.25.4

## 1.25.3

### Patch Changes

- [#2445](https://github.com/reddb-io/reddb/pull/2445) [`ac5f61d`](https://github.com/reddb-io/reddb/commit/ac5f61d90d596ff5a3bed0b442475660c7e01135) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bound collection-scan payload allocation to the requested page. Traverse physical
  entities in stable ID order without cloning the whole collection, preserve owned
  row schemas, and pass HTTP offsets directly as runtime cursors instead of
  materializing the skipped prefix. Retain total counts, next cursors and empty
  beyond-end pages, including maximum-size offsets. Add allocation regressions over
  the runtime and real HTTP transport.

## 1.25.2

### Patch Changes

- [#2443](https://github.com/reddb-io/reddb/pull/2443) [`c9a92f4`](https://github.com/reddb-io/reddb/commit/c9a92f4db670e4eeddaaf2165a6fc5ac63c97f18) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Defer reuse of physically removed B-tree and overflow pages until their removal
  from the collection catalog is durable. Preserve pending reclamation across
  reopen with an optional paged-metadata ledger, and publish physical delete
  batches without serializing unchanged survivors. Add crash/reuse, tree-shrink
  and repeated-reopen storage regressions. Older readers can ignore the new
  ledger; older writers do not preserve its reclamation state, so writer
  downgrades require a separately qualified recovery procedure.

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

- [#2357](https://github.com/reddb-io/reddb/pull/2357) [`46b9e15`](https://github.com/reddb-io/reddb/commit/46b9e15078c324422b4fae3dc0f0c670601decfc) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Drop the `postinstall` script from `@reddb-io/client`. The package is pure JavaScript and never needed the `red_client` binary it downloaded, so installs no longer touch the network, no longer depend on the platform/architecture, and work with `--ignore-scripts`. The `REDDB_CLIENT_BIN`, `REDDB_SKIP_POSTINSTALL`, `REDDB_POSTINSTALL_VERSION` and `REDDB_POSTINSTALL_REPO` overrides are gone; install `@reddb-io/cli` if you want the `red_client` CLI.

- [#2391](https://github.com/reddb-io/reddb/pull/2391) [`a88cab4`](https://github.com/reddb-io/reddb/commit/a88cab431df12fc720ca9cff377fdc3cfb53dae2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Expose the native Blob Cache over authenticated HTTP with tenant-scoped namespaces, hard TTL, binary values, existence probes and key/prefix/tag/namespace invalidation. The remote JavaScript client now uses application-authorized endpoints for tag invalidation and namespace flush, without requiring an operator credential. Align cache policy types with the implemented HTTP contract.

### Patch Changes

- [#2372](https://github.com/reddb-io/reddb/pull/2372) [`bf1a41c`](https://github.com/reddb-io/reddb/commit/bf1a41cb234c2641e74441a61793fd1b726a228a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - `query()` now returns the documented `{ statement, affected, columns, rows }` over every transport. Over HTTP it returned the server envelope's bare `result` (`{ columns, records, stats }`, no `rows`, and `affected`/`statement` dropped); over RedWire a parameterized query returned the raw envelope. `rows` are plain objects keyed by column, so `kv`, `documents` and the quickstart now work. RedWire sends every query as `QueryWithParams` (with an empty list when nothing is bound): the legacy `Query` frame returned only a summary and `QueryBinary` returned all-NULL columns for a one-row table on 1.23.4. HTTP `insert()` now sends the row under `fields`, as the server requires. `bookmark` and `stats` are passed through when the server sends them.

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

### Minor Changes

- [`9650677`](https://github.com/reddb-io/reddb/commit/9650677d83265068383d568cfbb2d3f00a3749de) Thanks [@filipeforattini](https://github.com/filipeforattini)! - feat(js-client): Node-native streaming surface ([#770](https://github.com/reddb-io/reddb/issues/770) / PRD [#759](https://github.com/reddb-io/reddb/issues/759) S11)

  Expose the streaming wire from the JS driver:

  - `db.collection(name).stream(sql)` / `db.stream(sql)` — a Node `Readable`
    in object mode that also conforms to `AsyncIterable<Row>`. Backpressure
    flows via `read()` / `pause()` / `resume()`; errors surface as `'error'`
    events and rejected iterations.
  - `db.collection(name).inputStream()` / `db.inputStream(target)` — a Node
    `Writable` in object mode. Backpressure via `write()` + `'drain'`; the
    server's terminal envelope resolves a `.completion()` promise.
  - `.cancel(reason?)` on both — `StreamCancel` over RedWire,
    `AbortController.abort()` over HTTP NDJSON.
  - `splitNdjson()` transform for piping NDJSON files into `inputStream()`.

  Transport is chosen by the connection (RedWire when available, HTTP NDJSON
  otherwise) with an identical caller-facing surface. `db.query()` stays a
  one-shot Promise — no streaming-surface leakage.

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
