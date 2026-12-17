# Shared primitive compatibility

The database owns the production code. This independent Cargo workspace builds the same source files in release mode and uses the four upstream crates only as test references. Its manifest pins exact versions and its lockfile records checksums. No test reference belongs in the main workspace dependency list.

Run the comparison and boundary tests from the repository root.

```sh
cargo test --release --locked --manifest-path scripts/primitive_compat/Cargo.toml
```

Quick checks run this command on changes to these tests, the lockfile and the corresponding production modules. The independent module tests run on every PR. Dependabot checks the reference versions weekly and groups updates in a single PR. Updates never rewrite production code.

- `compat.rs` compares bytes, malformed inputs, partial writes, numeric output and Unicode distances to the original libraries.
- `limits.rs` tests fixed contracts independently of upstream changes. It covers all Unicode scalar values via JSON UTF-16 escapes, lone surrogates, invalid UTF-8, storage of raw UTF-16 bytes, typed integer boundaries and nesting limits.
- [Upstream regression tests](upstream/README.md) exercise the production routines with fixed expectations from the releases we replaced. Their cases remain fixed even when Dependabot updates the reference crates.
- `make test-fast` also runs two database targets. Run `cargo test --locked -p reddb-io-types --test legacy_row` for byte compatibility with a 63-column row written by the pre-change codec. Run `cargo test --locked -p reddb-io-server --test primitive_wire_compat` for PostgreSQL, RedWire, replication, a database from 1.46.0 and checkpoint/reopen tests.

## RedDB JSON v1

Use `reddb_types::json::canonicalize_v1(&bytes)` to request a deterministic document explicitly. The function returns a complete UTF-8 document or an error. The version is part of the function name. It adds no prefix to stored JSON or RedWire frames.

- Parse one document, with at most 128 nested containers. Reject invalid UTF-8, unpaired surrogates, unescaped C0 controls, trailing data and duplicate **decoded** object keys at any depth.
- Sort decoded keys by their UTF-8 bytes, including inside arrays. Keep array order, case, distinct Unicode sequences and literal strings such as `:base64:Zm9v`. Use compact punctuation. Escape quotes, backslashes and C0 controls with the standard short escapes or lowercase `\u00xx`. Keep other characters in UTF-8.
- Use RedDB's existing numeric parser and compact writer. Keep integer precision, including values above 2^53. A native numeric negative zero becomes `0`. Exact decimals retained by the parser keep their token, including scale and exponent. For example, `1e20` expands to `100000000000000000000`, while `1e-400` and `1.0000000000000000` retain their spelling. This keeps the decimal scale visible in the document. For example, the last token stays distinct from `1`.
- The normal form must be idempotent. Changing any pinned bytes requires a new version and compatibility review. Driver frames may differ in escaping, whitespace or key order. Canonicalization cannot recover digits rounded by a client.

### Historical JSON keys

RedDB compares stored JSON keys by bytes. For example, `{"z":2,"a":1}` and `{"a":1,"z":2}` can already identify two different rows. Re-encoding a predicate can silently redirect an UPDATE or DELETE. Never retry a miss with another spelling.

- RedWire queries and typed inserts, PostgreSQL JSON/JSONB and embedded Rust parameters validate the document with the same parser and retain its original encoding. PostgreSQL binary JSONB strips the protocol version byte. The Rust client keeps the original field order and long escapes for backspace and form feed. The corrected writer no longer saturates large integral floats to i64 bounds. An already truncated number cannot be recovered automatically.
- HTTP and gRPC continue to serialize decoded documents with the shared compact writer. Typed envelopes, legacy RQL literals and the outer time-series tag map keep their existing input rules.
- For a new key space that needs deterministic spelling, apply v1 **before both writes and lookups**. For existing keys keep sending the exact original bytes. Switching an existing key space to v1 requires checking for collisions and resolving them before changing any keys. There is no automatic migration, fallback scan, WAL rewrite or index rebuild.
- Invalid documents, including duplicate decoded keys, are rejected at strict parameter boundaries. This does not remove old rows. Use a separate identifier to address a row containing invalid JSON.

The regression suite checks all 5,040 permutations of a seven-key object. The driver test sends query payloads through the real JavaScript, JS client and Python asyncio encoders and the Rust RedWire decoder. The server tests compare PostgreSQL and RedWire parameters, gRPC and HTTP parameters, and the JSON bytes read back from inserts. The embedded client has its own database test.

```sh
python -m pip install "httpx[http2]==0.28.1"
python -B scripts/primitive_compat/driver_json.py
cargo test --locked -p reddb-io-server --lib json_v1
cargo test --locked -p reddb-io-server --lib pgwire_parity
cargo test --locked -p reddb-io-client --test embedded_query_with
```

## Source mutations

```sh
python -B scripts/primitive_compat/mutations.py
```

Quick checks run this gate alongside per-file coverage. The runner copies the six production sources into a temporary directory, builds a clean baseline and changes one expression per build. It runs the same named tests in `regressions.rs` each time. Every selected edit must cause a test failure. A missing source, stale edit, failed build, timeout, process crash, incomplete run or surviving edit fails the gate. No source in the checkout is edited.

The fixed edits cover Base64 lanes and padding, hex nibbles and error positions, decimal groups and signs, Unicode edit distance, and JSON parsing and writing. These are selected fault models. The score counts these edits only. Add a regression for each surviving behavior change, then run the original and mutated builds again. If a refactor removes an edit site, replace it with an equivalent fault in the new implementation.

## Replaying differential fuzzing

Every Quick checks run uses its GitHub run ID as a new seed. Replay a run locally by replacing 3408 in both commands. The original fixed vectors and exhaustive comparisons still run independently.

```sh
python scripts/primitive_compat/fuzz_json.py --seed 3408 --cases 5000
PRIMITIVE_FUZZ_SEED=3408 cargo test --release --locked --manifest-path scripts/primitive_compat/Cargo.toml --test compat differential_mutations
```

Python generates nested JSON, Unicode escapes, malformed bytes and decimal boundaries, then mutates each document. Both JSON APIs must agree with Python's standard JSON decoder on acceptance and preserve values through serialization. Their outputs must be byte-identical and stable after a second pass through v1. The reference rejects duplicate keys, non-finite literals and lone surrogates. It compares numbers with Decimal and requires unchanged text for exponents outside Decimal's range. RQL literals and time-series tags have separate compatibility rules. Promote a failing input to a fixed regression before changing production code.

The Rust test compares randomized bytes, mutated encodings, integer widths and Unicode distances with the four pinned upstream libraries. The fuzzing jobs use the independent test workspace and introduce no server dependencies.

For storage compatibility, `primitive_wire_compat` opens copies of a 1.46.0 database and terminates a child after one committed and one pending transaction. It verifies the legacy UUID text, native UUID, wide integer, Unicode and NULL after recovery and after another checkpoint under strict and grouped WAL durability. The `legacy_pager_v117` target verifies that the unsupported 1.17.0 format is refused without any file changes.

## Coverage and bug fixes

Run the same checks as CI with Python 3.10+ and the pinned Rust toolchain.

```sh
rustup toolchain install 1.95.0 --profile minimal --component llvm-tools-preview
python -B scripts/primitive_compat/test_coverage.py
rustup run 1.95.0 python scripts/primitive_compat/check_coverage.py
```

Each file must reach **98% lines, 98% LLVM regions and 100% functions**. This includes the four replacement modules and both JSON modules. A missing file or empty counter fails. Regions record executable spans and do not prove every branch combination. Add new replacement sources to SOURCES and the workflow path filter.

The coverage run builds the optimized comparison, boundary, Base64 table and regression targets. It uses a fresh profile directory and counts only production files. The private Base64 const builders also run at runtime against all symbols and lanes. The full upstream vectors run separately. No instrumentation ships with RedDB.

For each fix, first reproduce the failure with a fixed expected result, then keep the test alongside the fix. Include the failing input and test name in the PR. Never update expected bytes solely to accept changed output.

| Failure | Permanent checks |
| --- | --- |
| Wide integer digits rounded or clamped | compat.rs compares JSON to itoa. regressions.rs checks both writers, usize and limited buffers. |
| Typed integer truncation, wrapping or saturation | limits.rs checks every width boundary. regressions.rs checks the float on each side of the signed and unsigned limits and invalid nested elements. |
| Nonzero tiny numbers read as integer zero | regressions.rs distinguishes exponent underflow from true zero. |
| Raw control characters accepted inside keys or strings | regressions.rs rejects all 32 control bytes. limits.rs checks the escaped forms for every Unicode scalar. |
| Scientific integer rounding and subnormal decimal drift | regressions.rs checks both writers and typed reads against exact decimal strings. |
| Duplicate keys with different spellings | regressions.rs rejects equal decoded keys in external JSON, including surrogate pairs, and preserves distinct Unicode sequences. |
| Existing RQL literals and series tags rejected by stricter parsing | json_literal_table.rs checks exact bytes after normalization. integration_queue_timeseries.rs checks last-write-wins series identity. regressions.rs confines these exceptions to the intended inputs. |
| Non-finite output and malformed decimal strings | regressions.rs checks error returns for compact, pretty, byte and bounded output. |
| Narrowing a vector coordinate to infinity or zero | regressions.rs and primitive_wire_compat.rs check float boundaries and valid subnormals. |
| Invalid Base64 in query parameters | primitive_wire_compat.rs distinguishes strict typed parameters from the legacy document fallback. |
| Metadata references losing digits and tiny fractions becoming integers | application/entity.rs checks the patch representation and both storage conversions. |
| Repeated validation of the remaining UTF-8 input | limits.rs parses a 336 KiB mixed string and checks both exact output and a coarse timeout for quadratic growth. |
| Missing gzip negotiation after the runtime upgrade | crates/reddb-server/tests/grpc_compression_smoke.rs checks identity, gzip and zstd. |

## Historical bytes

The historical row came from the type registry examples plus boundary values in `crates/reddb-types/tests/legacy_row.rs`. We compiled the original `crates/reddb-types/src` from aedc001ce with jiff 0.2.41 and zstd 0.14.3 and saved `original_row().to_bytes()`. Do not regenerate the fixture with the current implementation to resolve a mismatch.

If an update changes behavior, identify the smallest differing input and add it to the fixed tests before deciding whether RedDB should follow the change. An upstream API rename may only require adapting the comparison code. Passing these tests does not measure performance or establish that all upstream fixes apply. For speed comparisons, use `cargo bench -p reddb-io-types --bench primitives` on the same hardware and toolchain across revisions.
