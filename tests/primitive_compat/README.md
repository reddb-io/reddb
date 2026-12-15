# Shared primitive compatibility

The database owns the production code. This independent Cargo workspace builds the same source files in release mode and uses the four upstream crates only as test references. Its manifest pins exact versions and its lockfile records checksums. No test reference belongs in the main workspace dependency list.

Run the comparison and boundary tests from the repository root.

```sh
cargo test --release --locked --manifest-path tests/primitive_compat/Cargo.toml
```

Quick checks run this command on changes to these tests, the lockfile and the corresponding production modules. The independent module tests run on every PR. Dependabot checks the reference versions weekly and groups updates in a single PR. Updates never rewrite production code.

- `compat.rs` compares bytes, malformed inputs, partial writes, numeric output and Unicode distances to the original libraries.
- `limits.rs` tests fixed contracts independently of upstream changes. It covers all Unicode scalar values via JSON UTF-16 escapes, lone surrogates, invalid UTF-8, storage of raw UTF-16 bytes, typed integer boundaries and nesting limits.
- Run `cargo test --locked -p reddb-io-server --test primitive_wire_compat` for the actual PostgreSQL, RedWire and replication adapters.

If an update changes behavior, identify the smallest differing input and add it to the fixed tests before deciding whether RedDB should follow the change. An upstream API rename may only require adapting the comparison code. Passing these tests does not measure performance or establish that all upstream fixes apply. For speed comparisons, use `cargo bench -p reddb-io-types --bench primitives` on the same hardware and toolchain across revisions.
