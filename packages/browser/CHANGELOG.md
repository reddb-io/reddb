# @reddb-io/browser

## 1.67.0

### Patch Changes

- [#4608](https://github.com/reddb-io/reddb/pull/4608) [`2f48f9d`](https://github.com/reddb-io/reddb/commit/2f48f9d1e007f8bced373d1747a96b0f6e3e4492) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Re-enable `reddb-server`'s `ai` and `geo-h3` features on the `target_os = "wasi"` target of `reddb-io-ffi` so `@reddb-io/browser` and the docs playground retain `ASK`, `AUTO EMBED`, and `H3_*` functions while keeping native embedded FFI builds slim.

## 1.66.0

## 1.65.0

## 1.64.4

## 1.64.3

## 1.64.2

## 1.64.1

## 1.64.0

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

### Patch Changes

- [#3607](https://github.com/reddb-io/reddb/pull/3607) [`b0c9bc9`](https://github.com/reddb-io/reddb/commit/b0c9bc9e6561471d5b478b2c65be4f7c7adee634) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore the WebAssembly build by checking the hash index posting list size against the target platform layout.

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

### Patch Changes

- [#3502](https://github.com/reddb-io/reddb/pull/3502) [`b0b7907`](https://github.com/reddb-io/reddb/commit/b0b79075e7b461700138a41bbec7bf3de916f76a) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Gate cluster range-owner sweep guards behind `#[cfg(not(target_family = "wasm"))]` so `reddb-io-ffi` and `@reddb-io/browser` build cleanly for `wasm32-wasip1`, and update browser parity assertions for ADR 0087 (`CollectionModel::Stream`).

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

### Patch Changes

- [#3415](https://github.com/reddb-io/reddb/pull/3415) [`31668d3`](https://github.com/reddb-io/reddb/commit/31668d313528d94d791b53c2d9c49e974cfccff1) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Allow an embedded browser session to use a temporary credential for parameterized ASK queries against a single OpenAI-compatible model. Clear access without closing the database or ending a transaction.

## 1.60.4

## 1.60.3

## 1.60.2

## 1.60.1

## 1.60.0

### Minor Changes

- [#3386](https://github.com/reddb-io/reddb/pull/3386) [`3390419`](https://github.com/reddb-io/reddb/commit/33904197b74769546f3c298f3ad709372b8dd635) Thanks [@filipeforattini](https://github.com/filipeforattini)! - PostgreSQL connections can create private temporary tables with declared columns or populate them from a scalar or single-table SELECT. Temporary tables are scoped to one connection. Explicit transactions and queries mixing temporary and persistent tables remain unsupported.

  RQL can join vector search results to graph matches. Paged graph reads now see checkpointed nodes. Signed integer assignments and casts accept surrounding whitespace, and a failed PostgreSQL Bind clears the previous unnamed portal.

  Short primary-key UPDATE ranges can use paged hash postings. RedDB also compresses eligible small vector rows, reports checkpoint phase timings, and persists singleton replica relay data with the replay cursor. Standalone databases check legacy UUID uniqueness on open and protect tables with conflicting keys from writes.

## 1.59.1

### Patch Changes

- [#3384](https://github.com/reddb-io/reddb/pull/3384) [`66bfef8`](https://github.com/reddb-io/reddb/commit/66bfef83985c5a77d5b05cf1226b8ecbd5f81859) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep the native HTTP and gRPC connection wrapper out of WebAssembly builds so RedDB Browser compiles without Tokio TCP sockets.

## 1.59.0

### Patch Changes

- [#3370](https://github.com/reddb-io/reddb/pull/3370) [`fc73aa8`](https://github.com/reddb-io/reddb/commit/fc73aa8314fd3637fc9a2266e2a2d9227799a64d) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse the query norm during cosine searches and index construction.
  Growing vector segments now copy only the vectors and metadata selected for the result.

- [#3379](https://github.com/reddb-io/reddb/pull/3379) [`cb6259e`](https://github.com/reddb-io/reddb/commit/cb6259e34ce0c1c0d2cabac7881490a5d5360261) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Borrow unescaped SQL text during lexing and avoid temporary string copies in INSERT VALUES on native and WebAssembly builds.

- [#3380](https://github.com/reddb-io/reddb/pull/3380) [`6be91ac`](https://github.com/reddb-io/reddb/commit/6be91aca2ee4360fdbeb38aac640e78fc8f00de4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse INSERT table and column buffers and reduce short-text cache collisions in native and WebAssembly builds.

## 1.58.0

### Patch Changes

- [#3374](https://github.com/reddb-io/reddb/pull/3374) [`919fefc`](https://github.com/reddb-io/reddb/commit/919fefc33b9df42f5c71cbc21f4b1db749454a22) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Avoid allocating a lowercase copy of each query during language detection in native and WebAssembly builds.

- [#3376](https://github.com/reddb-io/reddb/pull/3376) [`98d23ac`](https://github.com/reddb-io/reddb/commit/98d23aca31b01ebd7a3107bc7ff83098679d97e2) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce allocations when parsing SQL identifiers, text literals, and multi-row INSERT statements in native and WebAssembly builds.

- [#3375](https://github.com/reddb-io/reddb/pull/3375) [`7f5e60b`](https://github.com/reddb-io/reddb/commit/7f5e60b6f60a26ad9394f1147575444563dd1331) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reduce memory allocations when tokenizing numbers, string literals, and identifiers in native and WebAssembly builds.

- [#3372](https://github.com/reddb-io/reddb/pull/3372) [`8525761`](https://github.com/reddb-io/reddb/commit/8525761cc95b9cb5e70ec04972e1f5b1a8035cc4) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Keep SQL queries on the SQL path when comments or whitespace precede or separate keywords.
  Preserve WITH clauses when binding parameters on native and WebAssembly runtimes.

- [#3377](https://github.com/reddb-io/reddb/pull/3377) [`3854ec4`](https://github.com/reddb-io/reddb/commit/3854ec4210af758639d459ad1cce7481f4da7bc0) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reuse empty INSERT row buffers across local SQL calls on native and WebAssembly builds while preserving owned query results.

## 1.57.1

### Patch Changes

- [#3364](https://github.com/reddb-io/reddb/pull/3364) [`c5de10b`](https://github.com/reddb-io/reddb/commit/c5de10ba27983bfe51bec504d29749ad6e9ebaa7) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Build the embedded WebAssembly engine without the native cluster coordinator. Native cluster members continue to schedule incremental checkpoints.

## 1.57.0

### Minor Changes

- [#3353](https://github.com/reddb-io/reddb/pull/3353) [`7d2ec4f`](https://github.com/reddb-io/reddb/commit/7d2ec4f005597c941f8ba59e74169a16930bf6ba) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Check browser storage before opening a database with `probeBrowser()`. Run isolated, in-memory RedDB sessions from the same WASM package on Node.js, Bun and Deno with `connectMemory()` from `@reddb-io/browser/portable`. Hosts can supply a precompiled module.

- [#3356](https://github.com/reddb-io/reddb/pull/3356) [`0e83840`](https://github.com/reddb-io/reddb/commit/0e83840ea055f79da7f7e5843989e76f012e0dc6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Reconcile selected text rows with `syncTable` from `@reddb-io/browser/sync`. Resume pending edits from the local database, retry lost acknowledgements and explicitly resolve conflicting revisions.

### Patch Changes

- [#3355](https://github.com/reddb-io/reddb/pull/3355) [`831e9e8`](https://github.com/reddb-io/reddb/commit/831e9e80357cc55ad6bf8201bbd1e233ff2f1fc6) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Shrink both browser WASM binaries by stripping debug names. Portable connections reuse the bundled compiled module and release their private WASM instances on close.

## 1.56.1

### Patch Changes

- [#3346](https://github.com/reddb-io/reddb/pull/3346) [`b6b541e`](https://github.com/reddb-io/reddb/commit/b6b541e3f2a877a37712f0d0db43a7a8d05b5d09) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Restore embedded WebAssembly builds and ship the browser package with the same
  engine version as the native drivers. Verify local persistence and the embedded
  engine version in Chromium before releasing.
