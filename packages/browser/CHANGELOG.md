# @reddb-io/browser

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
