# Checked RQL and SQL read paths

## Parser timings and allocations

Run from a clean checkout with the pinned Rust toolchain and Node 22. The
native measurements need no npm packages. For browsers, install the workspace
dependencies and the Playwright browsers. The runner uses the embedded
browser package's WASI SDK helper and its pinned WASI shim.

```sh
node packages/browser/scripts/bench-rql.mjs --target native --out native.json
rustup target add wasm32-wasip1
pnpm install --frozen-lockfile
pnpm --filter @reddb-io/browser exec playwright install chromium firefox
node packages/browser/scripts/bench-rql.mjs --check --out check.json
node packages/browser/scripts/bench-rql.mjs --out rql.json
```

The default runs native, Chromium and Firefox sequentially. Use
`--target wasm` for browsers only or set `REDDB_BROWSER_BROWSERS` to a
comma-separated subset of `chromium,firefox,webkit`. To run either native
binary directly, use `cargo bench --locked -p reddb-io-rql --bench parsing`
or `--bench allocations`.

Both binaries validate SQL routing and AST shape against the same ten inputs.
Each stage starts with SQL text. The lexer consumes tokens through EOF.
`parse` retains the WITH clause, `parse_multi` returns its body, and
`parse_frontend` does not support this prelude, giving 49 case/stage pairs.
Each measurement includes dropping its output. The benchmarks isolate the Rust
front end from JS argument conversion, planning, storage and query execution.

* `--check` exercises all cases and the allocation checks without timing.
* The timing binary warms up and calibrates each batch to amortize clock
  resolution. `batch_ns` holds 13 raw batch durations. Divide by `iterations`
  for per-call means. `p25_ns`, `median_ns` and `p75_ns` summarize those means.
  Compare repeated runs on an idle host. No speed threshold gates tests.
* A separate binary counts Rust allocator requests per call, checking five
  consecutive calls after warmup. It also asserts zero heap requests for
  `detect_mode` on the SQL corpus and examples of all seven query modes.
  Lexer checks cover allocation-free numeric tokens and at most one allocation
  per unescaped text or identifier token, including long and UTF-8 inputs.
  `allocs` includes zeroed allocations.
  `requested_bytes` sums allocated sizes and the full new size of each
  `realloc`. It does not measure peak memory, RSS or the browser's JS heap.
  Byte counts can differ between 32-bit WASM and 64-bit native builds.

## Persistent HTTP read paths

`read_paths.py` measures persistent HTTP `/query` requests with result caching
disabled. It validates every returned value, row count and ordering before
counting a completed request. SQL point reads use a hash index; setup retains
the actual `EXPLAIN` response. The other SQL cases return 100 or 1,000 ordered
rows with two selected fields. KV values are deterministic 100-byte strings.

The default dataset has 10,000 KV keys and 10,000 SQL rows. Prepare the KV
collection `kv_diag_10000` with `bench/kv/compare.py --prepare-only`, then run:

```sh
python3 bench/query/read_paths.py --host SERVER --setup --out setup.json
python3 bench/query/read_paths.py --host SERVER --case kv --workers 1 --out kv.json
python3 bench/query/read_paths.py --host SERVER --case sql-point --workers 8 --out point.json
python3 bench/query/read_paths.py --host SERVER --case sql-1000 --out rows.json
python3 bench/query/read_paths.py --host SERVER --verify-only --out verification.json
python3 -m unittest discover -s bench/query -p test_read_paths.py -v
```

Use equivalent engine, dataset, durability and cache settings on both sides.
The SQL table is named `query_perf`; setup deliberately fails if it already
exists. Verification checks all 10,000 rows. An invalid response persists an
invalid artifact and exits with an error. Five two-second rounds reuse one
process; they are not five independent engine runs. Request completion latency
includes Python JSON decoding and validation, and the Python/GIL client can
limit throughput.

`local_matrix.py` drives pre-created Docker containers. Mount this repository's
`bench` directory at `/bench:ro` in the client and the chosen output directory
at `/results`. Provide before/after server names, a Python client container,
engine revisions and binary SHA256s. It runs before/after/after/before, with
1/8/32 connections for KV and SQL point reads, and one for multirow reads.
After each process run, it kills/reopens the server and verifies the entire
SQL and KV datasets. It saves container identities, limits and resource traces.

```sh
python3 bench/query/local_matrix.py --client CLIENT --before BEFORE --after AFTER \
  --before-revision BEFORE_SHA --after-revision AFTER_SHA \
  --before-sha256 BEFORE_BINARY_HASH --after-sha256 AFTER_BINARY_HASH --out RESULTS
python3 bench/query/summarize.py RESULTS
```

`--prepared-data` checks existing SQL and KV datasets before sampling rather
than creating SQL data again. Use a fresh output directory for a new experiment.
`--resume` preserves completed cells and the original failure manifest; it
refuses changed engine identities, changed measured workload or replacement of
an invalid cell. It was introduced to repair a missing verifier port in the
first capture, whose error and original measurements remain available.

Summaries retain all process samples and unfavorable cells. They aggregate
round medians within a process, then two process medians per version. No
confidence interval or competitive capacity claim is inferred from this small
shared-host sample. Resource statistics cover warmup and verification too.
Normalize text artifacts to LF before generating hashes; CI verifies the
committed bytes and exercises response-validation and syscall-parser guards.

`write_profile.py` is a separate syscall diagnostic. Its server needs `strace`,
`SYS_PTRACE`, `seccomp=unconfined` and a writable `/results` mount. It attaches
only to the isolated server PID 1, captures `fsync`/`fdatasync`, checks every
write/readback and verifies persisted values after process termination. The
GET control should issue no syncs. `--stack-traces` records eight writes with
userspace stacks. Interrupted calls are joined by thread; failed or incomplete
traces invalidate the profile. Traced timings include instrumentation overhead
and are not throughput results. Supply `--engine-revision` and `--binary-sha256`
for the exact binary being profiled; identity is never inferred from a prior run.

The [original report](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf/rql-sql-projection-2026-10-20.md) records the
experiments, engine hashes, limits, negative results and remaining write work.

## Table and document joins

`multimodal_join.py` compares three RQL statements against one checkpointed
fixture in bounded paged storage. The baseline joins whole documents. A
subquery projects the two necessary fields, and a third case adds a filter on
the indexed field using the fixture's known table keys. Every response is
checked against the expected ordered rows, including duplicate document keys.
The benchmark restarts the server between cases and rotates their order. This gives a
first-query measurement with a fresh RedDB cache and warm repeats within the
same process. The OS file cache is shared.

```sh
python3 -m pip install psutil
python3 bench/query/multimodal_join.py --binary /path/to/red \
  --revision COMMIT --out /path/to/new-output-directory
```

The output contains the exact statements, plans, process read bytes, sampled
RSS and individual observations. Process read bytes can include cached reads
and non-database I/O. RSS includes the entire server process. Use a local
benchmark instance with no other clients.

The separate known-RID diagnostic measures a batch of point reads once the
benchmark has found the matching document RIDs. It excludes the work of
discovering those RIDs. The join timings above include all statement work.

`paged_hash_join.py` runs the same direct join on two binaries. Pass the
completed `multimodal_join.py` output directory as the fixture. The driver
checkpoints one copy per binary, checks that the candidate used the published
postings in a separate process, then alternates the binaries for the timed
restarts. It validates all rows in every response.

```sh
python3 bench/query/paged_hash_join.py --fixture /path/to/fixture \
  --before /path/to/red-before --before-revision BEFORE \
  --after /path/to/red-after --after-revision AFTER --out /path/to/new-output
```

Generate the text variant of the same fixture with:

```sh
python3 bench/query/multimodal_join.py --binary /path/to/red-before \
  --revision BEFORE --key-type text --fixture-only --out /path/to/fixture
```

Add `--dirty` to the paired benchmark to commit an insert, two updates,
and a delete after each preparation checkpoint. It checks the join with
both live writes and WAL replay. It records one live join and times six
pairs after replay by default.

With the default 16,000-document fixture, add `--dirty --pending-updates 1024`
to also update 1,024 nonmatching documents in the WAL. The driver checks
the additional updates before and after replay and verifies that the paged
join examined the resident rows.

Use `--matches-per-key 64` when generating a fixture to get 512 matching
documents across the eight populated keys. Run the paired benchmark with
`--dirty` to exercise dense postings and WAL replay on the same fixture.
